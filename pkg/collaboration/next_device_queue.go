package collaboration

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func deviceSites(cfg *config.Config) []string {
	var sites []string
	for raw := range strings.SplitSeq(cfg.FrontendURL+","+cfg.WorkLoginAllowedOrigins, ",") {
		if site := config.WebLoginOrigin(strings.TrimSpace(raw), cfg.FrontendURL, cfg.WorkLoginAllowedOrigins); site != "" {
			sites = append(sites, site)
		}
	}
	return sites
}

func queueDeviceNotice(c *command, noticeRef string) error {
	if !isID(noticeRef) || !c.notices || c.cfg == nil {
		return nil
	}
	if ok, err := deviceTables(c); err != nil || !ok {
		return err
	}
	owner := *c
	owner.nextState, owner.http, owner.realm = nil, nil, "work"
	err := c.tx.QueryRow(c.ctx, `INSERT INTO public.work_device_intents(notice_ref,user_id,user_epoch,action_ref,stage,created_at)
        SELECT notice_ref,user_id,epoch,action_ref,stage,created_at FROM public.work_next_notices
        WHERE notice_ref=$1 AND read_at IS NULL AND incarnation=$2 AND expires_at>clock_timestamp()
        ON CONFLICT DO NOTHING RETURNING user_id::text,user_epoch`, noticeRef, c.incarnation).Scan(&owner.actor, &owner.epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	owner.eligible = true
	if owner.nextMode("push") != "on" {
		return nil
	}
	grant, err := newPushAccess(owner.cfg)
	if err != nil {
		return nil
	}
	if err = owner.resample(); err != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `INSERT INTO public.work_delivery_queue(notice_ref,device_id,subscription_version,created_at,next_at,not_after)
        SELECT n.notice_ref,d.device_id,d.revision,$2,$2,LEAST(n.expires_at,d.expires_at,l.absolute_end)
        FROM public.work_next_notices n
        JOIN public.work_device_subscriptions d ON d.user_id=n.user_id AND d.user_epoch=n.epoch
        JOIN public.web_login_instances l ON l.login_ref=d.login_ref
        JOIN public.work_device_authority k ON k.singleton AND k.deployment=d.deployment
            AND k.credential_generation=d.credential_generation AND k.key_digest=d.key_digest
        JOIN public.users u ON u.id=d.user_id AND u.token_version=d.token_version AND u.disabled_at IS NULL AND u.deleted_at IS NULL
        JOIN public.work_accounts a ON a.user_id=d.user_id AND a.epoch=d.user_epoch AND a.eligible AND a.pilot AND NOT a.erased
        WHERE n.notice_ref=$1 AND n.created_at<=$2 AND n.read_at IS NULL AND n.expires_at>$2 AND d.created_at<=n.created_at
            AND d.deployment=$3 AND d.incarnation=$4 AND d.credential_generation=$5 AND d.key_digest=$6 AND d.site=ANY($7::text[])
            AND d.state='active' AND l.state='active' AND d.expires_at>$2 AND l.absolute_end>$2
        ORDER BY d.device_id FOR SHARE OF l,d,k ON CONFLICT DO NOTHING`, noticeRef, owner.now, c.deployment, c.incarnation,
		grant.generation, deviceKeyDigest(c, grant), deviceSites(c.cfg))
	return err
}

func deviceActionCompleted(c *command, refs []string) error {
	if len(refs) == 0 || c.actor == "" || c.epoch <= 0 {
		return nil
	}
	if ok, err := deviceTables(c); err != nil || !ok {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `UPDATE public.work_delivery_queue q SET action_completed_at=$1,
        state=CASE WHEN q.state IN ('queued','leased') THEN 'suppressed' ELSE q.state END,
        completed_at=CASE WHEN q.state IN ('queued','leased') THEN $1 ELSE q.completed_at END,
        lease_until=CASE WHEN q.state='leased' THEN NULL ELSE q.lease_until END
        FROM public.work_device_intents i WHERE i.notice_ref=q.notice_ref AND i.user_id=$2 AND i.user_epoch=$3
          AND i.action_ref=ANY($4::uuid[]) AND q.action_completed_at IS NULL AND q.created_at<=$1`, c.now, c.actor, c.epoch, refs)
	return err
}
