package collaboration

import (
	"context"
	"errors"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
)

type deviceDeliveryWorker struct {
	handler *Handler
	courier deviceCourier
}

type deviceLease struct {
	id, notice, device, user, locator string
	epoch, revision, lease            int64
	until, releasedAt                 time.Time
	grant                             *pushAccess
	credentials                       deviceCredentials
}

func (h *Handler) runDeviceDeliveries(ctx context.Context) {
	if !h.cfg.WorkItemsOn() || !h.cfg.WorkNoticesEnabled || h.cfg.WorkNextFeature("push") != "on" {
		return
	}
	if _, err := newPushAccess(h.cfg); err != nil {
		return
	}
	w := deviceDeliveryWorker{handler: h}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			step, stop := context.WithTimeout(ctx, 16*time.Second)
			did, err := w.step(step)
			stop()
			switch {
			case err != nil:
				timer.Reset(2 * time.Second)
			case did:
				timer.Reset(0)
			default:
				timer.Reset(time.Second)
			}
		}
	}
}

func (w deviceDeliveryWorker) step(ctx context.Context) (bool, error) {
	l, err := w.claim(ctx)
	if err != nil || l == nil {
		return false, err
	}
	if ok, err := w.authorize(ctx, l, false); err != nil || !ok {
		return true, err
	}
	conn, state := w.courier.open(ctx, l.grant, l.credentials)
	if state != "" {
		return true, w.finish(ctx, l, state)
	}
	defer conn.close()
	if ok, err := w.authorize(ctx, l, true); err != nil || !ok {
		return true, err
	}
	return true, w.finish(ctx, l, conn.send(ctx, l.locator, l.releasedAt, l.until))
}

func (w deviceDeliveryWorker) transact(ctx context.Context, fn func(*command) error) error {
	h := w.handler
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := workauthority.CheckWrite(ctx, tx); err != nil {
			return err
		}
		c := &command{ctx: ctx, pool: h.pool, tx: tx, cfg: h.cfg, realm: "work", nextInstance: h.nextID}
		if err := c.loadMode(" FOR SHARE", false); err != nil {
			return err
		}
		if err := c.resample(); err != nil {
			return err
		}
		return fn(c)
	})
}

func deviceExpireLeases(c *command) error {
	_, err := c.tx.Exec(c.ctx, `UPDATE work_delivery_queue SET
	 state=CASE WHEN state='sending' THEN 'unknown' ELSE 'suppressed' END,
	 completed_at=$1,lease_until=NULL
	 WHERE delivery_id IN (SELECT delivery_id FROM work_delivery_queue
	 WHERE (state='sending' AND (lease_until<=$1 OR not_after<=$1))
	    OR (state IN ('queued','leased') AND not_after<=$1)
	 ORDER BY not_after,delivery_id LIMIT 128 FOR UPDATE SKIP LOCKED)`, c.now)
	return err
}

func (w deviceDeliveryWorker) claim(ctx context.Context) (*deviceLease, error) {
	var claimed *deviceLease
	err := w.transact(ctx, func(c *command) error {
		if c.mode != "on" || !c.notices {
			return nil
		}
		if ok, err := deviceTables(c); err != nil || !ok {
			return err
		}
		if err := deviceExpireLeases(c); err != nil {
			return err
		}
		l := &deviceLease{}
		err := c.tx.QueryRow(ctx, `WITH selected AS (
		  SELECT delivery_id FROM work_delivery_queue
		  WHERE ((state='queued' AND next_at<=$1) OR (state='leased' AND lease_until<=$1))
		    AND not_after>$1 AND attempts<4
		  ORDER BY next_at,delivery_id LIMIT 1 FOR UPDATE SKIP LOCKED)
		UPDATE work_delivery_queue q SET state='leased',lease_epoch=q.lease_epoch+1,
		  lease_until=LEAST(q.not_after,$1::timestamptz+interval '20 seconds')
		FROM selected s,work_device_intents i WHERE q.delivery_id=s.delivery_id AND i.notice_ref=q.notice_ref
		RETURNING q.delivery_id::text,q.notice_ref::text,q.device_id::text,i.user_id::text,i.user_epoch,
		  q.subscription_version,q.lease_epoch,q.not_after`, c.now).
			Scan(&l.id, &l.notice, &l.device, &l.user, &l.epoch, &l.revision, &l.lease, &l.until)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err == nil {
			claimed = l
		}
		return err
	})
	return claimed, err
}

type deliveryAccess struct {
	binding                    deviceBinding
	ciphertext                 []byte
	quietStart, quietEnd, zone string
}

func (l *deviceLease) access(c *command, g *pushAccess) (deliveryAccess, bool, error) {
	var a deliveryAccess
	b := &a.binding
	err := c.tx.QueryRow(c.ctx, `SELECT d.device_id::text,d.login_ref::text,d.user_id::text,d.site,d.endpoint_digest,
	  d.key_digest,d.user_epoch,d.login_generation,d.token_version,d.incarnation,d.credential_generation,
	  d.expires_at,d.credentials,d.quiet_start,d.quiet_end,d.quiet_zone
	  FROM work_device_subscriptions d
	  JOIN web_login_instances l ON l.login_ref=d.login_ref AND l.state='active' AND l.absolute_end>=d.expires_at
	  JOIN users u ON u.id=d.user_id AND u.token_version=d.token_version AND u.disabled_at IS NULL AND u.deleted_at IS NULL
	  JOIN work_accounts a ON a.user_id=d.user_id AND a.epoch=d.user_epoch AND a.eligible AND a.pilot AND NOT a.erased AND a.invalidated_at IS NULL
	  JOIN work_device_authority k ON k.singleton AND k.deployment=d.deployment AND k.key_digest=d.key_digest AND k.credential_generation=d.credential_generation
	  WHERE d.device_id=$1 AND d.user_id=$2 AND d.user_epoch=$3 AND d.revision=$4 AND d.state='active'
	    AND d.credential_generation=$5 AND d.key_digest=$6 AND d.deployment=$7 AND d.incarnation=$8
	  FOR SHARE OF u,a,l,k,d`, l.device, l.user, l.epoch, l.revision, g.generation, deviceKeyDigest(c, g), c.deployment, c.incarnation).
		Scan(&b.device, &b.login, &b.actor, &b.site, &b.endpoint, &b.key, &b.epoch, &b.generation,
			&b.version, &b.incarnation, &b.credential, &b.expiry, &a.ciphertext, &a.quietStart, &a.quietEnd, &a.zone)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, false, nil
	}
	if err != nil {
		return a, false, err
	}
	if config.WebLoginOrigin(b.site, c.cfg.FrontendURL, c.cfg.WorkLoginAllowedOrigins) != b.site {
		return a, false, nil
	}
	return a, true, nil
}

func (l *deviceLease) suppress(c *command) error {
	_, err := c.tx.Exec(c.ctx, `UPDATE work_delivery_queue SET state='suppressed',lease_until=NULL,completed_at=clock_timestamp()
	 WHERE delivery_id=$1 AND lease_epoch=$2 AND state='leased' AND lease_until>clock_timestamp()`, l.id, l.lease)
	return err
}

func (w deviceDeliveryWorker) authorize(ctx context.Context, l *deviceLease, release bool) (bool, error) {
	authorized := false
	err := w.transact(ctx, func(c *command) error {
		c.actor, c.epoch, c.eligible = l.user, l.epoch, true
		g, err := newPushAccess(c.cfg)
		if err != nil || !c.notices {
			return l.suppress(c)
		}
		if err = c.loadNextPolicy(); err != nil {
			return err
		}
		if c.nextMode("push") != "on" {
			return l.suppress(c)
		}
		a, allowed, err := l.access(c, g)
		if err != nil {
			return err
		}
		if !allowed {
			return l.suppress(c)
		}
		sub, ok := a.binding.open(c, g, a.ciphertext)
		if !ok || release && (l.grant == nil || l.credentials != sub || l.grant.generation != g.generation || l.grant.public != g.public) {
			return l.suppress(c)
		}
		var entry string
		err = c.tx.QueryRow(ctx, `SELECT o.legacy_id::text FROM work_next_notices n
		 JOIN work_desk_occurrences o ON o.action_ref=n.action_ref AND o.user_id=n.user_id AND o.epoch=n.epoch
		 JOIN work_inbox_users u ON u.user_id=n.user_id AND u.epoch=n.epoch
		 JOIN work_inbox_entries e ON e.id=o.legacy_id AND e.user_id=n.user_id AND e.epoch=n.epoch
		 CROSS JOIN work_inbox_state s
		 WHERE n.notice_ref=$1 AND n.user_id=$2 AND n.epoch=$3 AND o.ended_at IS NULL AND s.singleton
		 FOR SHARE OF s,u,e,o,n`, l.notice, l.user, l.epoch).Scan(&entry)
		if errors.Is(err, pgx.ErrNoRows) {
			return l.suppress(c)
		}
		if err != nil {
			return err
		}
		var expires time.Time
		err = c.tx.QueryRow(ctx, `SELECT not_after,lease_until FROM work_delivery_queue
		 WHERE delivery_id=$1 AND lease_epoch=$2 AND state='leased' AND action_completed_at IS NULL
		 AND subscription_version=$3 AND device_id=$4 AND notice_ref=$5 FOR UPDATE`, l.id, l.lease, l.revision, l.device, l.notice).Scan(&l.until, &expires)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = c.resample(); err != nil {
			return err
		}
		allowed, err = deskNoticeAllowed(c, l.notice)
		if err != nil {
			return err
		}
		if err = c.resample(); err != nil {
			return err
		}
		if !c.now.Before(expires) {
			return nil
		}
		quiet, err := deviceQuiet(c.now, a.quietStart, a.quietEnd, a.zone)
		if err != nil || quiet || !allowed || !c.now.Before(a.binding.expiry) || !c.now.Before(l.until) {
			return l.suppress(c)
		}
		if !release {
			l.grant, l.credentials = g, sub
			authorized = true
			return nil
		}
		l.locator = randomKey()
		l.releasedAt = c.now
		tag, err := c.tx.Exec(ctx, `UPDATE work_delivery_queue SET state='sending',attempts=attempts+1,
		 last_attempt_at=$3,released_at=$3,locator_digest=$4,locator_until=LEAST(not_after,$3::timestamptz+interval '5 minutes')
		 WHERE delivery_id=$1 AND lease_epoch=$2 AND state='leased' AND lease_until>clock_timestamp()
		   AND not_after>clock_timestamp() AND action_completed_at IS NULL`, l.id, l.lease, c.now, c.digest("device.locator", l.locator))
		authorized = err == nil && tag.RowsAffected() == 1
		return err
	})
	return authorized && err == nil, err
}

func (w deviceDeliveryWorker) finish(ctx context.Context, l *deviceLease, outcome string) error {
	return w.transact(ctx, func(c *command) error {
		if outcome == "invalid" {
			if _, err := c.tx.Exec(ctx, "SELECT device_id FROM work_device_subscriptions WHERE device_id=$1 FOR UPDATE", l.device); err != nil {
				return err
			}
		}
		var state string
		var attempts int
		var deadline, expires time.Time
		err := c.tx.QueryRow(ctx, `SELECT state,attempts,not_after,lease_until FROM work_delivery_queue
		 WHERE delivery_id=$1 AND lease_epoch=$2 AND state IN ('leased','sending') FOR UPDATE`, l.id, l.lease).Scan(&state, &attempts, &deadline, &expires)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = c.resample(); err != nil {
			return err
		}
		if !c.now.Before(expires) {
			return nil
		}
		if state == "leased" {
			if outcome == "retry" {
				if next, ok := deviceRetry(c.now, attempts+1, deadline); ok {
					_, err = c.tx.Exec(ctx, `UPDATE work_delivery_queue SET state='queued',attempts=attempts+1,
					 last_attempt_at=$2,next_at=$3,lease_until=NULL WHERE delivery_id=$1`, l.id, c.now, next)
					return err
				}
			}
			_, err = c.tx.Exec(ctx, `UPDATE work_delivery_queue SET state='failed',attempts=attempts+1,
			 last_attempt_at=$2,completed_at=$2,lease_until=NULL WHERE delivery_id=$1`, l.id, c.now)
			return err
		}
		invalid := outcome == "invalid"
		switch outcome {
		case "accepted", "suppressed", "failed":
		case "invalid":
			outcome = "failed"
		default:
			outcome = "unknown"
		}
		if _, err = c.tx.Exec(ctx, `UPDATE work_delivery_queue SET state=$2,completed_at=$3,lease_until=NULL,
		 accepted_at=CASE WHEN $2='accepted' THEN $3::timestamptz END,
		 locator_digest=CASE WHEN $2 IN ('accepted','unknown') THEN locator_digest END,
		 locator_until=CASE WHEN $2 IN ('accepted','unknown') THEN locator_until END
		 WHERE delivery_id=$1`, l.id, outcome, c.now); err != nil {
			return err
		}
		if invalid {
			_, err = c.tx.Exec(ctx, `UPDATE work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=$3
			 WHERE device_id=$1 AND revision=$2 AND state='active'`, l.device, l.revision, c.now)
		}
		return err
	})
}
