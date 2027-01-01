package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	nextRead("/snapshots", "snapshots", nextSnapshotList)
	nextRead("/snapshots/:snapshot_id", "snapshots", nextSnapshotDetail)
	for _, kind := range []string{"snapshot.revoke", "snapshot.dismiss"} {
		nextAction(kind, nextSnapshotEnd, nextSnapshotEndGuard)
	}
}

func nextSnapshotLive(c *command) (string, error) {
	scope, err := nextSnapshotScopeFilter(c)
	if err != nil {
		return "", err
	}
	return `WITH people AS (` + nextSnapshotPeople + `),
		origins AS MATERIALIZED (SELECT d.id AS declaration_id,d.source_ref,d.expires_at,r.changed_at,r.member_generation
			` + nextSnapshotOrigin + scope + ` AND d.id IS NOT NULL AND d.expires_at>$2),
		live AS (
			SELECT snap.id FROM work_share_snapshots snap
			JOIN origins o ON o.declaration_id=snap.declaration_id
			JOIN work_share_applications a ON a.id=snap.application_id
			JOIN work_share_invitations i ON i.id=a.invitation_id AND i.state='created' AND i.member_generation=o.member_generation
			JOIN work_share_recipients x ON x.snapshot_id=snap.id AND x.recipient_id=a.recipient_id AND x.recipient_epoch=a.recipient_epoch
			JOIN people recipient ON recipient.user_id=x.recipient_id AND recipient.epoch=x.recipient_epoch AND recipient.member_generation=a.member_generation
			WHERE snap.closed_at IS NULL AND snap.expires_at>$2 AND snap.deployment=$1
			AND ($3::text='*' OR x.recipient_id::text=ANY(string_to_array($3,','))))`, nil
}

func nextSnapshotList(c *command) (M, error) {
	if sessionQuery(c, "limit", "cursor", "direction") != nil {
		return nil, fail(400, "invalid_query")
	}
	direction := c.query.Get("direction")
	if direction != "sent" && direction != "received" {
		return nil, fail(400, "invalid_query")
	}
	items, err := nextSnapshotRecords(c, direction, "")
	if err != nil {
		return nil, err
	}
	return nextSnapshotPage(c, items)
}

func nextSnapshotDetail(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	key := str(c.target, "snapshot_id")
	if !isID(key) {
		return nil, fail(404, "unavailable")
	}
	items, err := nextSnapshotRecords(c, "", key)
	if err != nil {
		return nil, err
	}
	if len(items) != 1 {
		return nil, fail(404, "unavailable")
	}
	delete(items[0], "id")
	return items[0], nil
}

func nextSnapshotRecords(c *command, direction, key string) ([]M, error) {
	live, err := nextSnapshotLive(c)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	allowed := c.feature("sessions") != "disabled"
	filter := `s.author_id=$4 AND s.author_epoch=$5`
	if direction == "received" {
		filter = `s.recipient_id=$4 AND s.recipient_epoch=$5 AND v.id IS NOT NULL AND $7`
	}
	if key != "" {
		filter = `((s.author_id=$4 AND s.author_epoch=$5) OR (s.recipient_id=$4 AND s.recipient_epoch=$5))
		AND v.id IS NOT NULL AND $7`
	}
	rows, err := c.tx.Query(c.ctx, live+` SELECT s.id::text,s.author_id=$4,s.revision,s.expires_at,
		CASE WHEN $6::uuid IS NOT NULL AND v.id IS NOT NULL AND $7::boolean THEN s.body ELSE NULL END
		FROM work_share_snapshots s LEFT JOIN live v ON v.id=s.id WHERE s.deployment=$1
		AND s.closed_at IS NULL AND s.expires_at>$2 AND ($6::uuid IS NULL OR s.id=$6) AND `+filter+`
		ORDER BY s.created_at DESC,s.id DESC`, c.deployment, c.now, c.cfg.WorkNextPilotUsers, c.actor, c.epoch, nullableID(key), allowed)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var snapshot string
		var author bool
		var version int64
		var expires time.Time
		var body *string
		if err := row.Scan(&snapshot, &author, &version, &expires, &body); err != nil {
			return nil, err
		}
		operation := "snapshot.dismiss"
		if author {
			operation = "snapshot.revoke"
		}
		out := M{"id": snapshot, "snapshot_id": snapshot, "Y": sessionVersion("Y", version), "expires_at": expires.UTC(), "allowed": []string{operation}}
		if key != "" {
			if body == nil {
				return nil, fail(404, "unavailable")
			}
			out["text"] = *body
		}
		return out, nil
	})
}

func nextSnapshotEndGuard(c *command, result M) error {
	key := str(c.target, "snapshot_id")
	if !isID(key) {
		return fail(404, "unavailable")
	}
	filter, reason := "author_id=$3 AND author_epoch=$4", "revoked"
	if c.kind == "snapshot.dismiss" {
		filter, reason = "recipient_id=$3 AND recipient_epoch=$4", "dismissed"
	}
	var version int64
	var end string
	var expires time.Time
	err := c.tx.QueryRow(c.ctx, `SELECT revision,coalesce(end_reason,''),expires_at FROM work_share_snapshots
		WHERE deployment=$1 AND id=$2 AND `+filter+" FOR UPDATE", c.deployment, key, c.actor, c.epoch).Scan(&version, &end, &expires)
	if err != nil {
		return nextSnapshotError(err)
	}
	if err = c.resample(); err != nil {
		return err
	}
	if result != nil && end == reason {
		return nil
	}
	if end != "" || !c.now.Before(expires) {
		return nextSnapshotChanged()
	}
	return c.match("Y", version)
}

func nextSnapshotEnd(c *command) (M, error) {
	if err := nextSnapshotEndGuard(c, nil); err != nil {
		return nil, err
	}
	reason, field := "revoked", "closed"
	if c.kind == "snapshot.dismiss" {
		reason, field = "dismissed", "dismissed"
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_share_snapshots SET revision=revision+1,body=NULL,body_bytes=0,closed_at=$2,end_reason=$3
		WHERE id=$1 AND closed_at IS NULL`, c.target["snapshot_id"], c.now, reason)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, nextSnapshotChanged()
	}
	return M{field: true}, nil
}
