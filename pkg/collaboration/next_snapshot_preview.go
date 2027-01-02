package collaboration

import (
	"crypto/hmac"
	"time"
)

func init() {
	nextAction("snapshot.preview", nextSnapshotPreview, nextSnapshotPreviewGuard)
	nextAction("snapshot.create", nextSnapshotCreate, nextSnapshotCreateGuard)
	nextFinal(nextSnapshotFinal)
}

type nextSnapshotDraft struct {
	id, text       string
	invite         *nextSnapshotClaim
	source         nextSnapshotSource
	selection      M
	mask           []any
	until, expires time.Time
}

func nextSnapshotFence(c *command, until time.Time) {
	if c.metadata == nil {
		c.metadata = M{}
	}
	c.metadata["snapshot_fence"] = until
}

func nextSnapshotFinal(c *command) error {
	if until, ok := c.metadata["snapshot_fence"].(time.Time); ok && !c.now.Before(until) {
		return nextSnapshotChanged()
	}
	return nil
}

func (p *nextSnapshotDraft) digest(c *command) string {
	i, s := p.invite, p.source
	recipient := i.people[i.recipient]
	return c.digest("snapshot.disclosure", []any{nextShareTextRule, p.id, c.deployment, c.incarnation, c.modeEpoch,
		c.nextState.versions["desk"], i.feature, i.policy, i.id, i.revision, i.application, i.applicationRevision,
		i.author, i.authorEpoch, i.authorMember, i.recipient, i.recipientEpoch, i.recipientMember, recipient.account,
		recipient.revision, recipient.display, s.ref, s.version, s.digest, s.declaration, s.declarationRevision,
		p.selection, p.mask, p.text, p.until.UnixMicro(), p.expires.UnixMicro()})
}

func nextSnapshotPrepare(c *command, preview string) (*nextSnapshotDraft, error) {
	app, ref := str(c.input, "application_ref"), str(c.input, "source_ref")
	p := &nextSnapshotDraft{id: preview}
	if preview != "" {
		if !isID(preview) {
			return nil, fail(404, "unavailable")
		}
		err := c.tx.QueryRow(c.ctx, `SELECT p.application_id::text,d.source_ref::text FROM work_share_previews p
			JOIN work_source_declarations d ON d.id=p.declaration_id
			WHERE p.id=$1 AND p.deployment=$2 AND p.author_id=$3 AND p.author_epoch=$4`, preview, c.deployment, c.actor, c.epoch).Scan(&app, &ref)
		if err != nil {
			return nil, nextSnapshotError(err)
		}
	}
	if !isID(app) || !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	i, err := nextSnapshotLockInvite(c, "application", app)
	if err != nil {
		return nil, err
	}
	if i.author != c.actor || !nextSnapshotSameEpoch(i.authorEpoch, c.epoch) {
		return nil, fail(404, "unavailable")
	}
	if i.state != "pending" || !i.active(c) {
		return nil, nextSnapshotChanged()
	}
	p.invite = i
	sources, err := nextSnapshotLoadSources(c, ref)
	if err != nil {
		return nil, err
	}
	if len(sources) != 1 || sources[0].declaration == "" || sources[0].policy != i.policy {
		if preview != "" {
			return nil, nextSnapshotChanged()
		}
		return nil, fail(404, "unavailable")
	}
	p.source = sources[0]
	recipient := i.people[i.recipient]
	if recipient.account == "" || recipient.revision < 1 {
		return nil, nextSnapshotChanged()
	}
	var binding string
	if preview == "" {
		if num(c.input, "source_version") != p.source.version {
			return nil, nextSnapshotChanged()
		}
		p.id = id()
		p.selection, p.mask = obj(c.input, "selection"), list(c.input, "mask")
		requested, ok := nextSnapshotDeadline(c.now, c.input["expires_at"], 7*24*time.Hour)
		if !ok {
			return nil, fail(422, "invalid_expiry")
		}
		p.until = nextSnapshotUntil(requested, p.source.expires)
		p.expires = nextSnapshotUntil(c.now.Add(5*time.Minute), p.until, i.expires)
	} else {
		err = c.tx.QueryRow(c.ctx, `SELECT selection,mask,snapshot_until,expires_at,binding FROM work_share_previews
			WHERE id=$1 AND deployment=$2 AND application_id=$3 AND declaration_id=$4 AND author_id=$5 AND author_epoch=$6
			AND recipient_id=$7 AND recipient_epoch=$8 AND display_revision=$9 AND incarnation=$10 AND feature_generation=$11
			AND rule_version=$12 FOR UPDATE`, preview, c.deployment, i.application, p.source.declaration, c.actor, c.epoch,
			i.recipient, i.recipientEpoch, recipient.revision, c.incarnation, i.feature, nextShareTextRule).Scan(&p.selection, &p.mask, &p.until, &p.expires, &binding)
		if err != nil {
			return nil, nextSnapshotError(err)
		}
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(p.expires) || !i.active(c) || p.until.After(p.source.expires) || p.expires.After(p.until) || p.expires.After(i.expires) {
		return nil, nextSnapshotChanged()
	}
	var ok bool
	p.text, ok = nextSnapshotExcerpt(p.source.body, p.selection, p.mask)
	if !ok {
		return nil, fail(422, "invalid_ranges")
	}
	if preview != "" && !hmac.Equal([]byte(binding), []byte(p.digest(c))) {
		return nil, nextSnapshotChanged()
	}
	return p, nil
}

func nextSnapshotPreviewGuard(c *command, result M) error {
	if result != nil {
		ref := str(result, "preview_ref")
		if !isID(ref) {
			return fail(404, "unavailable")
		}
		_, err := nextSnapshotPrepare(c, ref)
		return err
	}
	_, err := nextSnapshotPrepare(c, "")
	return err
}

func nextSnapshotPreview(c *command) (M, error) {
	if err := c.lockSubject("snapshot.preview", c.actor); err != nil {
		return nil, err
	}
	p, err := nextSnapshotPrepare(c, "")
	if err != nil {
		return nil, err
	}
	var count int
	if err = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_share_previews
		WHERE author_id=$1 AND author_epoch=$2 AND expires_at>$3`, c.actor, c.epoch, c.now).Scan(&count); err != nil {
		return nil, err
	}
	if count >= 5 {
		return nil, fail(409, "capacity_limit")
	}
	i := p.invite
	recipient := i.people[i.recipient]
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_share_previews
		(id,deployment,author_id,author_epoch,recipient_id,recipient_epoch,display_revision,application_id,declaration_id,
			incarnation,feature_generation,selection,mask,rule_version,binding,created_at,expires_at,snapshot_until)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`, p.id, c.deployment, c.actor, c.epoch,
		i.recipient, i.recipientEpoch, recipient.revision, i.application, p.source.declaration, c.incarnation, i.feature, p.selection,
		p.mask, nextShareTextRule, p.digest(c), c.now, p.expires, p.until)
	if err != nil {
		return nil, err
	}
	nextSnapshotFence(c, p.expires)
	c.once("display")
	display := M{"text": p.text, "recipient": recipient.applicant(c, i.application), "expires_at": p.until, "allowed": []string{"snapshot.create"}}
	return M{"preview_ref": p.id, "expires_at": p.expires, "display": display}, nil
}

func nextSnapshotCreateGuard(c *command, result M) error {
	if result != nil {
		ref := str(result, "snapshot_id")
		if !isID(ref) {
			return fail(404, "unavailable")
		}
		var owned bool
		err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_share_snapshots WHERE id=$1 AND deployment=$2
			AND operation_id=$3 AND author_id=$4 AND author_epoch=$5)`, ref, c.deployment, c.opRef, c.actor, c.epoch).Scan(&owned)
		if err != nil {
			return err
		}
		if !owned {
			return fail(404, "unavailable")
		}
		return nil
	}
	ref := str(c.input, "preview_ref")
	if !isID(ref) {
		return fail(404, "unavailable")
	}
	_, err := nextSnapshotPrepare(c, ref)
	return err
}

func nextSnapshotCharge(c *command, size int64) error {
	if _, err := c.tx.Exec(c.ctx, "SELECT pg_advisory_xact_lock(182086,102)"); err != nil {
		return err
	}
	var total, user int64
	err := c.tx.QueryRow(c.ctx, `SELECT coalesce(sum(bytes),0),coalesce(sum(bytes) FILTER(WHERE user_id=$1),0)
		FROM work_usage WHERE NOT reserved`, c.actor).Scan(&total, &user)
	if err != nil {
		return err
	}
	if total >= workCreationThreshold || size > workOrdinaryLimit-total || size > workAccountLimit-user {
		return fail(409, "capacity_limit")
	}
	if err = c.resample(); err != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_usage(user_id,op_ref,bytes,reserved) VALUES($1,$2,$3,false)`, c.actor, c.opRef, size)
	return err
}

func nextSnapshotCreate(c *command) (M, error) {
	ref := str(c.input, "preview_ref")
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	p, err := nextSnapshotPrepare(c, ref)
	if err != nil {
		return nil, err
	}
	if err = nextSnapshotCharge(c, int64(len(p.text))); err != nil {
		return nil, err
	}
	if !c.now.Before(p.expires) {
		return nil, nextSnapshotChanged()
	}
	i, key := p.invite, id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_share_snapshots
		(id,deployment,author_id,author_epoch,recipient_id,recipient_epoch,application_id,declaration_id,preview_id,
		operation_id,body,body_bytes,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`, key, c.deployment, c.actor, c.epoch,
		i.recipient, i.recipientEpoch, i.application, p.source.declaration, p.id, c.opRef, p.text, len(p.text), c.now, p.until)
	if err != nil {
		return nil, err
	}
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_share_recipients(snapshot_id,recipient_id,recipient_epoch,created_at)
		VALUES($1,$2,$3,$4)`, key, i.recipient, i.recipientEpoch, c.now)
	if err != nil {
		return nil, err
	}
	if err = i.finish(c, "created"); err != nil {
		return nil, err
	}
	nextSnapshotFence(c, p.expires)
	return M{"snapshot_id": key, "revision": int64(1)}, nil
}
