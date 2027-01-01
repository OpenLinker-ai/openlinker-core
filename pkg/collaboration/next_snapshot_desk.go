package collaboration

import (
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() { deskSource("snapshots", nextSnapshotDesk) }

const nextSnapshotDuties = `WITH people AS NOT MATERIALIZED (` + nextSnapshotPeople + `),
	responsibilities AS (
		SELECT 'i.'||i.id::text AS key,'invitation' AS subject,i.id::text AS object,
			coalesce(a.id,i.id)::text AS occurrence,i.revision,coalesce(a.created_at,i.created_at) AS since,i.expires_at,
			i.state='pending' AND p.allowed AND i.policy_generation=p.generation AND i.feature_generation=f.generation
				AND i.incarnation=$5 AND sender.user_id IS NOT NULL AND applicant.user_id IS NOT NULL
				AND ($6::text='*' OR a.recipient_id::text=ANY(string_to_array($6,','))) AS valid
		FROM work_share_invitations i
		LEFT JOIN work_share_applications a ON a.invitation_id=i.id
		JOIN work_source_policy p ON p.singleton JOIN work_next_policies f ON f.feature='snapshots'
		LEFT JOIN people sender ON sender.user_id=i.author_id AND sender.epoch=i.author_epoch AND sender.member_generation=i.member_generation
		LEFT JOIN people applicant ON applicant.user_id=a.recipient_id AND applicant.epoch=a.recipient_epoch AND applicant.member_generation=a.member_generation
		WHERE i.deployment=$1 AND i.author_id=$2 AND i.author_epoch=$3 AND i.closed_at IS NULL AND i.expires_at>$4
			AND ($7 OR i.state='pending')
		UNION ALL
		SELECT 'a.'||a.id::text,'application',a.id::text,a.id::text,a.revision,a.created_at,i.expires_at,false
		FROM work_share_applications a JOIN work_share_invitations i ON i.id=a.invitation_id
		WHERE $7 AND a.deployment=$1 AND a.recipient_id=$2 AND a.recipient_epoch=$3 AND i.state='pending' AND i.expires_at>$4
		UNION ALL
		SELECT 'd.'||d.id::text,'declaration',d.id::text,d.id::text,d.revision,d.created_at,d.expires_at,false
		FROM work_source_declarations d WHERE $7 AND d.deployment=$1 AND d.author_id=$2 AND d.author_epoch=$3
			AND d.revoked_at IS NULL AND d.expires_at>$4
		UNION ALL
		SELECT 's.'||s.id::text,CASE WHEN s.author_id=$2 THEN 'sent' ELSE 'received' END,s.id::text,s.id::text,
			s.revision,s.created_at,s.expires_at,false
		FROM work_share_snapshots s WHERE $7 AND s.deployment=$1 AND s.closed_at IS NULL AND s.expires_at>$4
			AND ((s.author_id=$2 AND s.author_epoch=$3) OR (s.recipient_id=$2 AND s.recipient_epoch=$3))
	)
	SELECT key,subject,object,occurrence,revision,since,expires_at,valid FROM responsibilities
	WHERE ($7 OR valid) AND (CASE WHEN cardinality($8::text[])>0 THEN key=ANY($8) ELSE key>$9 END)
	ORDER BY key LIMIT $10`

func nextSnapshotDesk(c *command, q deskQuery) ([]deskAction, string, error) {
	if c.nextState == nil || !c.nextState.coherent {
		return nil, "", fail(503, "source_unavailable")
	}
	var ready bool
	if err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_share_snapshots') IS NOT NULL`).Scan(&ready); err != nil {
		return nil, "", err
	}
	if !ready {
		return nil, "", fail(503, "source_unavailable")
	}
	closeout := q.Purpose == "closeout" || q.Purpose == "handover"
	disabled := !c.nextState.eligible || c.nextMode("snapshots") == "disabled"
	if disabled && !closeout {
		return nil, "", nil
	}
	canPreview := nextSnapshotNew(c)
	limit := q.Limit
	if len(q.Keys) > 0 {
		limit = len(q.Keys)
	}
	if limit < 1 || limit > 100 {
		return nil, "", fail(422, "narrow_scope")
	}
	rows, err := c.tx.Query(c.ctx, nextSnapshotDuties, c.deployment, c.actor, c.epoch, c.now, c.incarnation, c.cfg.WorkNextPilotUsers,
		closeout, q.Keys, q.After, limit)
	if err != nil {
		return nil, "", err
	}
	actions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var subject string
		var revision int64
		var valid bool
		var since, hard time.Time
		if err := row.Scan(&a.Key, &subject, &a.Object, &a.Occurrence, &revision, &since, &hard, &valid); err != nil {
			return a, err
		}
		a.Occurrence += "." + strconv.FormatInt(c.epoch, 10)
		a.Since, a.Hard = since.UTC(), hard.UTC()
		a.Version = sessionVersion("Y", revision)
		a.Route, a.Lane, a.Role = "sharing", "mine", "author"
		switch subject {
		case "invitation":
			a.Kind, a.Target, a.Allowed = "snapshot_invitation", M{"invitation_id": a.Object}, []string{"snapshot.close"}
			if valid && canPreview {
				a.Kind = "snapshot_verify"
				a.Allowed = append(a.Allowed, "snapshot.preview")
			}
		case "application":
			a.Kind, a.Role, a.Target, a.Allowed = "snapshot_application", "other", M{"application_ref": a.Object}, []string{"snapshot.withdraw"}
		case "declaration":
			a.Version = sessionVersion("T", revision)
			a.Kind, a.Target, a.Allowed = "snapshot_declaration", M{"declaration_ref": a.Object}, []string{"snapshot.undeclare"}
		case "sent":
			a.Kind, a.Target, a.Allowed = "snapshot_sent", M{"snapshot_id": a.Object}, []string{"snapshot.revoke"}
		case "received":
			a.Kind, a.Role, a.Target, a.Allowed = "snapshot_received", "other", M{"snapshot_id": a.Object}, []string{"snapshot.dismiss"}
		default:
			return a, fail(503, "source_unavailable")
		}
		a.Condition = a.Version
		return a, nil
	})
	if err != nil {
		return nil, "", err
	}
	if disabled && len(actions) != 0 {
		return nil, "", fail(503, "source_unavailable")
	}
	after := ""
	if len(q.Keys) == 0 && len(actions) == limit {
		after = actions[len(actions)-1].Key
	}
	return actions, after, nil
}
