package collaboration

import (
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
)

func (h *Handler) registerDeviceObservations(api *echo.Group, web echo.MiddlewareFunc) {
	api.POST("/device-observations", web(h.nextHandle(endpoint{realm: "next", kind: "device.observe", fn: deviceObservation})))
}

func deviceObservation(c *command) (M, error) {
	locator := str(c.input, "locator")
	if !exact(c.input, "locator", "event") || str(c.input, "event") != "clicked" {
		return nil, fail(400, "invalid_observation")
	}
	if _, err := deviceBytes(locator, 32); err != nil {
		return nil, fail(400, "invalid_observation")
	}
	c.status = http.StatusNoContent
	p := devicePrincipal(c)
	if p == nil || c.nextMode("push") != "on" {
		return nil, nil
	}
	grant, err := newPushAccess(c.cfg)
	if err != nil {
		return nil, nil
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_delivery_queue q SET clicked_at=clock_timestamp()
	 FROM work_device_subscriptions d JOIN work_device_authority a ON a.singleton
	   AND a.deployment=d.deployment AND a.credential_generation=d.credential_generation AND a.key_digest=d.key_digest
	 WHERE q.device_id=d.device_id AND q.subscription_version=d.revision AND d.state='active'
	   AND q.locator_digest=$1 AND q.clicked_at IS NULL AND q.state IN ('sending','accepted','unknown')
	   AND q.locator_until>clock_timestamp() AND q.released_at<=clock_timestamp()
	   AND d.user_id=$2 AND d.user_epoch=$3 AND d.login_ref=$4 AND d.login_generation=$5
	   AND d.token_version=$6 AND d.site=$7 AND d.incarnation=$8 AND d.deployment=$9
	   AND d.key_digest=$10 AND d.credential_generation=$11 AND d.expires_at>clock_timestamp()`,
		c.digest("device.locator", locator), c.actor, c.epoch, p.LoginRef, p.LoginGeneration, c.loginVersion,
		p.LoginSite, c.incarnation, c.deployment, deviceKeyDigest(c, grant), grant.generation)
	return nil, err
}

func deviceSweep(c *command) error {
	var login bool
	if err := c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.web_login_instances') IS NOT NULL").Scan(&login); err != nil || !login {
		return err
	}
	for _, stmt := range []string{
		`UPDATE web_login_instances SET state='revoked',revoked_at=$1 WHERE login_ref IN
		(SELECT login_ref FROM web_login_instances WHERE state='active' AND absolute_end<=$1 ORDER BY absolute_end,login_ref LIMIT 256 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM login_revocations WHERE login_ref IN
		(SELECT login_ref FROM login_revocations WHERE expires_at<=$1 ORDER BY expires_at,login_ref LIMIT 256 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM web_login_handoffs WHERE code_hash IN
		(SELECT code_hash FROM web_login_handoffs WHERE expires_at<=$1 ORDER BY expires_at,code_hash LIMIT 256 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM web_login_instances WHERE login_ref IN
		(SELECT login_ref FROM web_login_instances WHERE state='revoked' AND absolute_end<=$1::timestamptz-interval '7 days'
		 ORDER BY absolute_end,login_ref LIMIT 256 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, err := c.tx.Exec(c.ctx, stmt, c.now); err != nil {
			return err
		}
	}
	if ok, err := deviceTables(c); err != nil || !ok {
		return err
	}
	if err := deviceExpireLeases(c); err != nil {
		return err
	}
	for _, stmt := range []string{
		`UPDATE work_device_subscriptions SET state='disabled',disabled_at=$1,revision=revision+1 WHERE device_id IN
		(SELECT device_id FROM work_device_subscriptions WHERE state='active' AND expires_at<=$1 ORDER BY expires_at,device_id LIMIT 256 FOR UPDATE SKIP LOCKED)`,
		`UPDATE work_delivery_queue SET locator_digest=NULL,locator_until=NULL WHERE delivery_id IN
		(SELECT delivery_id FROM work_delivery_queue WHERE locator_until<=$1 ORDER BY locator_until,delivery_id LIMIT 256 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_delivery_queue WHERE delivery_id IN
		(SELECT delivery_id FROM work_delivery_queue WHERE completed_at<=$1::timestamptz-interval '7 days'
		 ORDER BY completed_at,delivery_id LIMIT 256 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, err := c.tx.Exec(c.ctx, stmt, c.now); err != nil {
			return err
		}
	}
	rows, err := c.tx.Query(c.ctx, `UPDATE work_delivery_queue SET metric_recorded=true WHERE delivery_id IN
	 (SELECT delivery_id FROM work_delivery_queue WHERE state IN ('accepted','unknown') AND NOT metric_recorded
	  ORDER BY completed_at,delivery_id LIMIT 128 FOR UPDATE SKIP LOCKED)
	 RETURNING delivery_id::text,subscription_version,state,completed_at`)
	if err != nil {
		return err
	}
	type event struct {
		ref, state string
		version    int64
		at         time.Time
	}
	var events []event
	for rows.Next() {
		var x event
		if err := rows.Scan(&x.ref, &x.version, &x.state, &x.at); err != nil {
			rows.Close()
			return err
		}
		events = append(events, x)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, e := range events {
		c.nextMetric("device_"+e.state, "push", "", e.ref, e.version, e.at, e.at.Add(7*day))
	}
	return nil
}
