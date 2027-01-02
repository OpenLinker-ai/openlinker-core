package collaboration

import "time"

func init() {
	nextTick(nextSnapshotTick)
}

const nextSnapshotStopInvitations = `WITH people AS (` + nextSnapshotPeople + `),
	due AS (
		SELECT i.id FROM work_share_invitations i
		JOIN work_next_policies f ON f.feature='snapshots'
		JOIN work_source_policy p ON p.singleton
		LEFT JOIN people sender ON sender.user_id=i.author_id AND sender.epoch=i.author_epoch AND sender.member_generation=i.member_generation
		LEFT JOIN work_share_applications a ON a.invitation_id=i.id
		LEFT JOIN people recipient ON recipient.user_id=a.recipient_id AND recipient.epoch=a.recipient_epoch AND recipient.member_generation=a.member_generation
		WHERE i.deployment=$1 AND i.closed_at IS NULL AND
			(i.expires_at<=$2 OR i.incarnation<>$3 OR NOT p.allowed OR i.policy_generation<>p.generation
			 OR f.mode<>'on' OR i.feature_generation<>f.generation OR sender.user_id IS NULL
			 OR i.state='pending' AND recipient.user_id IS NULL)
		ORDER BY i.expires_at,i.id LIMIT 500 FOR UPDATE OF i SKIP LOCKED
	), closed AS (
		UPDATE work_share_invitations i SET state=CASE WHEN i.expires_at<=$2 THEN 'expired' ELSE 'closed' END,
			code_digest=NULL,closed_at=$2,revision=revision+1 FROM due
			WHERE i.id=due.id AND i.closed_at IS NULL RETURNING i.id
	)
	UPDATE work_share_applications a SET revision=revision+1 FROM closed WHERE closed.id=a.invitation_id AND revision=1`

const nextSnapshotDeletePreviews = `, due AS (
	SELECT p.id FROM work_share_previews p
	JOIN work_share_applications a ON a.id=p.application_id
	JOIN work_share_invitations i ON i.id=a.invitation_id
	JOIN work_next_policies f ON f.feature='snapshots'
	LEFT JOIN origins o ON o.declaration_id=p.declaration_id
	LEFT JOIN people recipient ON recipient.user_id=p.recipient_id AND recipient.epoch=p.recipient_epoch
		AND recipient.member_generation=a.member_generation
	WHERE p.deployment=$1 AND (p.expires_at<=$2 OR p.incarnation<>$4 OR i.state<>'pending' OR i.expires_at<=$2
		OR p.feature_generation<>f.generation OR f.mode<>'on' OR recipient.user_id IS NULL
		OR recipient.display_revision<>p.display_revision OR o.declaration_id IS NULL OR o.changed_at IS NOT NULL)
	ORDER BY p.expires_at,p.id LIMIT 500 FOR UPDATE OF p SKIP LOCKED
) DELETE FROM work_share_previews p USING due WHERE due.id=p.id`

const nextSnapshotDeleteBodies = `, due AS (
	SELECT s.id FROM work_share_snapshots s WHERE s.deployment=$1 AND s.closed_at IS NULL
		AND NOT EXISTS (SELECT FROM live v WHERE v.id=s.id)
	ORDER BY s.expires_at,s.id LIMIT 500 FOR UPDATE OF s SKIP LOCKED
) UPDATE work_share_snapshots s SET revision=revision+1,body=NULL,body_bytes=0,closed_at=$2,
	end_reason=CASE WHEN s.expires_at<=$2 THEN 'expired' ELSE 'lost' END
	FROM due WHERE s.id=due.id AND s.closed_at IS NULL`

func nextSnapshotTick(c *command) error {
	var permitted bool
	err := c.tx.QueryRow(c.ctx, `SELECT ready AND verified AND mode<>'blocked'
		AND coalesce(has_table_privilege(to_regclass('public.work_share_snapshots'),'UPDATE'),false)
		AND coalesce(has_table_privilege(to_regclass('public.work_share_snapshots'),'DELETE'),false)
		AND coalesce(has_table_privilege(to_regclass('public.work_share_previews'),'DELETE'),false)
		AND coalesce(has_table_privilege(to_regclass('public.work_share_invitations'),'UPDATE'),false)
		AND coalesce(has_table_privilege(to_regclass('public.work_source_rights'),'UPDATE'),false)
		FROM work_mode WHERE singleton FOR SHARE`).Scan(&permitted)
	if err != nil || !permitted {
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	var invitations, previews, snapshots, rights, expired bool
	err = c.tx.QueryRow(c.ctx, `SELECT
		EXISTS(SELECT FROM work_share_invitations WHERE deployment=$1 AND closed_at IS NULL),
		EXISTS(SELECT FROM work_share_previews WHERE deployment=$1),
		EXISTS(SELECT FROM work_share_snapshots WHERE deployment=$1 AND closed_at IS NULL),
		EXISTS(SELECT FROM work_source_rights WHERE deployment=$1 AND revoked_at IS NULL),
		EXISTS(SELECT FROM work_share_snapshots WHERE deployment=$1 AND closed_at<=$2)
		OR EXISTS(SELECT FROM work_share_invitations WHERE deployment=$1 AND closed_at<=$2)
		OR EXISTS(SELECT FROM work_source_declarations WHERE deployment=$1 AND least(expires_at,revoked_at)<=$2)
		OR EXISTS(SELECT FROM work_source_rights WHERE deployment=$1 AND least(expires_at,revoked_at)<=$2)`,
		c.deployment, c.now.Add(-720*time.Hour)).Scan(&invitations, &previews, &snapshots, &rights, &expired)
	if err != nil {
		return err
	}
	if invitations {
		if _, err = c.tx.Exec(c.ctx, nextSnapshotStopInvitations, c.deployment, c.now, c.incarnation); err != nil {
			return err
		}
	}
	if previews || snapshots {
		live, err := nextSnapshotLive(c)
		if err != nil {
			return err
		}
		if previews {
			if _, err = c.tx.Exec(c.ctx, live+nextSnapshotDeletePreviews, c.deployment, c.now, "*", c.incarnation); err != nil {
				return err
			}
		}
		if snapshots {
			if _, err = c.tx.Exec(c.ctx, live+nextSnapshotDeleteBodies, c.deployment, c.now, "*"); err != nil {
				return err
			}
		}
	}
	if rights {
		if _, err = c.tx.Exec(c.ctx, `UPDATE work_source_rights SET revoked_at=$2 WHERE source_ref IN (
			SELECT r.source_ref FROM work_source_rights r JOIN work_source_policy p ON p.singleton
			WHERE r.deployment=$1 AND r.revoked_at IS NULL AND (r.expires_at<=$2 OR NOT p.allowed OR r.policy_generation<>p.generation)
			ORDER BY r.expires_at,r.source_ref LIMIT 500 FOR UPDATE OF r SKIP LOCKED)`, c.deployment, c.now); err != nil {
			return err
		}
	}
	if !expired {
		return nil
	}
	for _, stmt := range []string{
		`DELETE FROM work_share_snapshots WHERE id IN (
			SELECT id FROM work_share_snapshots WHERE deployment=$1 AND closed_at<=$2::timestamptz-interval '720 hours'
			ORDER BY closed_at,id LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_share_invitations WHERE id IN (
			SELECT i.id FROM work_share_invitations i WHERE i.deployment=$1 AND i.closed_at<=$2::timestamptz-interval '720 hours'
			AND NOT EXISTS (SELECT FROM work_share_applications a JOIN work_share_snapshots s ON s.application_id=a.id WHERE a.invitation_id=i.id)
			ORDER BY i.closed_at,i.id LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_source_declarations WHERE id IN (
			SELECT d.id FROM work_source_declarations d WHERE d.deployment=$1 AND least(d.expires_at,d.revoked_at)<=$2::timestamptz-interval '720 hours'
			AND NOT EXISTS (SELECT FROM work_share_snapshots s WHERE s.declaration_id=d.id)
			ORDER BY d.expires_at,d.id LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_source_rights WHERE source_ref IN (
			SELECT r.source_ref FROM work_source_rights r WHERE r.deployment=$1 AND least(r.expires_at,r.revoked_at)<=$2::timestamptz-interval '720 hours'
			AND NOT EXISTS (SELECT FROM work_source_declarations d WHERE d.source_ref=r.source_ref)
			ORDER BY r.expires_at,r.source_ref LIMIT 500 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, err = c.tx.Exec(c.ctx, stmt, c.deployment, c.now); err != nil {
			return err
		}
	}
	return nil
}
