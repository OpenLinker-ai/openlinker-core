package collaboration

import (
	"crypto/rand"
	"encoding/base64"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	nextRead("/snapshot-invitations", "snapshots", func(c *command) (M, error) { return nextSnapshotInvitations(c, true) })
	nextRead("/snapshot-applications", "snapshots", func(c *command) (M, error) { return nextSnapshotInvitations(c, false) })
	nextAction("snapshot.issue", nextSnapshotIssue, nextSnapshotIssueGuard)
	nextAction("snapshot.apply", nextSnapshotApply, nextSnapshotApplyGuard)
	nextAdmission("snapshot.apply", nextSnapshotAdmission)
	for _, kind := range []string{"snapshot.close", "snapshot.withdraw"} {
		nextAction(kind, nextSnapshotClose, nextSnapshotCloseGuard)
	}
}

type nextSnapshotInvitation struct {
	id, author, state, application, recipient                         string
	authorEpoch, authorMember, revision, policy, feature, incarnation int64
	recipientEpoch, recipientMember, applicationRevision              int64
	created, expires                                                  time.Time
}

type nextSnapshotClaim struct {
	nextSnapshotInvitation
	policyNow nextSnapshotPolicy
	people    map[string]nextSnapshotPerson
}

const nextSnapshotInvitationFields = `i.id::text,i.author_id::text,i.author_epoch,i.member_generation,i.state,i.revision,
	i.policy_generation,i.feature_generation,i.incarnation,i.created_at,i.expires_at,
	coalesce(a.id::text,''),coalesce(a.recipient_id::text,''),coalesce(a.recipient_epoch,0),coalesce(a.member_generation,0),coalesce(a.revision,0)`

func (i *nextSnapshotInvitation) fields() []any {
	return []any{&i.id, &i.author, &i.authorEpoch, &i.authorMember, &i.state, &i.revision, &i.policy, &i.feature, &i.incarnation,
		&i.created, &i.expires, &i.application, &i.recipient, &i.recipientEpoch, &i.recipientMember, &i.applicationRevision}
}

func (i *nextSnapshotClaim) active(c *command) bool {
	return nextSnapshotNew(c) && i.policyNow.allowed && nextSnapshotSameEpoch(i.policy, i.policyNow.generation) &&
		nextSnapshotSameEpoch(i.feature, i.policyNow.feature) && nextSnapshotSameEpoch(i.incarnation, c.incarnation) && c.now.Before(i.expires) &&
		i.people[i.author].matches(i.authorEpoch, i.authorMember) &&
		(i.state == "issued" && i.application == "" || i.state == "pending" && i.application != "" && i.people[i.recipient].matches(i.recipientEpoch, i.recipientMember))
}

func nextSnapshotLockInvite(c *command, by, ref string) (*nextSnapshotClaim, error) {
	if by != "code" && !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	var filter string
	switch by {
	case "code":
		filter = "i.code_digest=$2 AND i.state='issued'"
	case "application":
		filter = "a.id=$2"
	case "invitation":
		filter = "i.id=$2"
	default:
		return nil, fail(404, "unavailable")
	}
	from := ` FROM work_share_invitations i LEFT JOIN work_share_applications a ON a.invitation_id=i.id
		WHERE i.deployment=$1 AND ` + filter
	var key, author, recipient string
	err := c.tx.QueryRow(c.ctx, `SELECT i.id::text,i.author_id::text,coalesce(a.recipient_id::text,'')`+from, c.deployment, ref).Scan(&key, &author, &recipient)
	if err != nil {
		return nil, nextSnapshotError(err)
	}
	if by == "code" {
		if author == c.actor {
			return nil, fail(404, "unavailable")
		}
		recipient = c.actor
	} else if c.actor != author && c.actor != recipient {
		return nil, fail(404, "unavailable")
	}
	actors := []string{author}
	if recipient != "" {
		actors = append(actors, recipient)
	}
	policy, people, err := nextSnapshotAuthorize(c, actors...)
	if err != nil {
		return nil, err
	}
	if _, err = c.tx.Exec(c.ctx, "SELECT id FROM work_share_invitations WHERE id=$1 FOR UPDATE", key); err != nil {
		return nil, err
	}
	if _, err = c.tx.Exec(c.ctx, "SELECT id FROM work_share_applications WHERE invitation_id=$1 FOR UPDATE", key); err != nil {
		return nil, err
	}
	i := &nextSnapshotClaim{policyNow: policy, people: people}
	if err = c.tx.QueryRow(c.ctx, "SELECT "+nextSnapshotInvitationFields+from+" AND i.id=$3", c.deployment, ref, key).Scan(i.fields()...); err != nil {
		return nil, nextSnapshotError(err)
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	return i, nil
}

func nextSnapshotIssueCheck(c *command) (nextSnapshotPolicy, nextSnapshotPerson, time.Time, error) {
	policy, people, err := nextSnapshotAuthorize(c, c.actor)
	person := people[c.actor]
	if err != nil {
		return policy, person, time.Time{}, err
	}
	if !nextSnapshotNew(c) || !policy.allowed || !nextSnapshotSameEpoch(c.epoch, person.epoch) {
		return policy, person, time.Time{}, fail(403, "feature_unavailable")
	}
	expires, ok := nextSnapshotDeadline(c.now, c.input["expires_at"], 24*time.Hour)
	if !ok {
		return policy, person, time.Time{}, fail(422, "invalid_expiry")
	}
	return policy, person, expires, nil
}

func nextSnapshotIssueGuard(c *command, result M) error {
	if result != nil {
		i, err := nextSnapshotLockInvite(c, "invitation", str(result, "invitation_id"))
		if err != nil {
			return err
		}
		if i.author != c.actor || !nextSnapshotSameEpoch(c.epoch, i.authorEpoch) {
			return fail(404, "unavailable")
		}
		return nil
	}
	_, _, _, err := nextSnapshotIssueCheck(c)
	return err
}

func nextSnapshotIssue(c *command) (M, error) {
	if err := c.limit("invitation.owner", c.actor, time.Hour, 60); err != nil {
		return nil, err
	}
	policy, author, expires, err := nextSnapshotIssueCheck(c)
	if err != nil {
		return nil, err
	}
	var seed [32]byte
	if _, err = rand.Read(seed[:]); err != nil {
		return nil, err
	}
	code, key := base64.RawURLEncoding.EncodeToString(seed[:]), id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_share_invitations
		(id,deployment,author_id,author_epoch,member_generation,policy_generation,feature_generation,incarnation,code_digest,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, key, c.deployment, c.actor, c.epoch, author.member, policy.generation,
		policy.feature, c.incarnation, c.digest("snapshot.application.code", code), c.now, expires)
	if err != nil {
		return nil, err
	}
	c.once("invitation_code")
	return M{"invitation_id": key, "invitation_code": code}, nil
}

func nextSnapshotApplicant(c *command) (*nextSnapshotClaim, error) {
	code := str(c.input, "invitation_code")
	if len(code) != 43 {
		return nil, fail(404, "unavailable")
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(code)
	if err != nil || len(raw) != 32 {
		return nil, fail(404, "unavailable")
	}
	i, err := nextSnapshotLockInvite(c, "code", c.digest("snapshot.application.code", code))
	if err != nil {
		return nil, err
	}
	if i.state != "issued" || !i.active(c) || !nextSnapshotSameEpoch(c.epoch, i.people[c.actor].epoch) {
		return nil, fail(404, "unavailable")
	}
	return i, nil
}

func nextSnapshotApplyGuard(c *command, result M) error {
	if result != nil {
		i, err := nextSnapshotLockInvite(c, "application", str(result, "application_ref"))
		if err != nil {
			return err
		}
		if i.recipient != c.actor || !nextSnapshotSameEpoch(c.epoch, i.recipientEpoch) {
			return fail(404, "unavailable")
		}
		return nil
	}
	_, err := nextSnapshotApplicant(c)
	return err
}

func nextSnapshotAdmission(c *command) error {
	return c.limit("intent.snapshot.apply", c.actor, time.Minute, 10)
}

func nextSnapshotApply(c *command) (M, error) {
	i, err := nextSnapshotApplicant(c)
	if err != nil {
		return nil, err
	}
	app := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_share_applications
		(id,deployment,invitation_id,author_id,author_epoch,recipient_id,recipient_epoch,member_generation,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, app, c.deployment, i.id, i.author, i.authorEpoch, c.actor, c.epoch, i.people[c.actor].member, c.now)
	if err != nil {
		return nil, err
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_share_invitations SET state='pending',code_digest=NULL,revision=revision+1
		WHERE id=$1 AND state='issued' AND expires_at>clock_timestamp()`, i.id)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, nextSnapshotChanged()
	}
	c.nextMetric("obligation_opened", "snapshots", "", app, 1, c.now, i.expires)
	return M{"application_ref": app}, nil
}

func nextSnapshotCloseCheck(c *command, result M) (*nextSnapshotClaim, error) {
	by, ref := "invitation", str(c.target, "invitation_id")
	if c.kind == "snapshot.withdraw" {
		by, ref = "application", str(c.target, "application_ref")
	}
	i, err := nextSnapshotLockInvite(c, by, ref)
	if err != nil {
		return nil, err
	}
	owner, epoch, revision := i.author, i.authorEpoch, i.revision
	if by == "application" {
		owner, epoch, revision = i.recipient, i.recipientEpoch, i.applicationRevision
	}
	if owner != c.actor || !nextSnapshotSameEpoch(c.epoch, epoch) {
		return nil, fail(404, "unavailable")
	}
	if result != nil && i.state == "closed" {
		return i, nil
	}
	if i.state != "pending" && i.state != "issued" || !c.now.Before(i.expires) {
		return nil, nextSnapshotChanged()
	}
	return i, c.match("Y", revision)
}

func nextSnapshotCloseGuard(c *command, result M) error {
	_, err := nextSnapshotCloseCheck(c, result)
	return err
}

func (i *nextSnapshotClaim) finish(c *command, state string) error {
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_share_invitations SET state=$2,closed_at=$3,code_digest=NULL,revision=revision+1
		WHERE id=$1 AND revision=$4 AND state IN ('issued','pending') AND expires_at>clock_timestamp()`, i.id, state, c.now, i.revision)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return nextSnapshotChanged()
	}
	if i.application != "" {
		tag, err = c.tx.Exec(c.ctx, `UPDATE work_share_applications SET revision=revision+1 WHERE id=$1 AND revision=$2`, i.application, i.applicationRevision)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return nextSnapshotChanged()
		}
		_, err = c.tx.Exec(c.ctx, "DELETE FROM work_share_previews WHERE application_id=$1", i.application)
	}
	return err
}

func nextSnapshotClose(c *command) (M, error) {
	i, err := nextSnapshotCloseCheck(c, nil)
	if err != nil {
		return nil, err
	}
	if err = i.finish(c, "closed"); err != nil {
		return nil, err
	}
	return M{"closed": true}, nil
}

func nextSnapshotInvitations(c *command, issuer bool) (M, error) {
	if err := c.reviewPageQuery(); err != nil {
		return nil, err
	}
	filter := "i.author_id=$2 AND i.author_epoch=$3"
	if !issuer {
		filter = "a.recipient_id=$2 AND a.recipient_epoch=$3"
	}
	canOpen := nextSnapshotNew(c)
	rows, err := c.tx.Query(c.ctx, `WITH people AS (`+nextSnapshotPeople+`) SELECT `+nextSnapshotInvitationFields+`,
		p.allowed AND p.generation=i.policy_generation AND f.generation=i.feature_generation
			AND sender.user_id IS NOT NULL AND recipient.user_id IS NOT NULL,
		coalesce(recipient.applicant_ref,''),coalesce(recipient.display_name,''),coalesce(recipient.display_revision,0)
		FROM work_share_invitations i LEFT JOIN work_share_applications a ON a.invitation_id=i.id
		JOIN work_source_policy p ON p.singleton JOIN work_next_policies f ON f.feature='snapshots'
		LEFT JOIN people sender ON sender.user_id=i.author_id AND sender.epoch=i.author_epoch AND sender.member_generation=i.member_generation
		LEFT JOIN people recipient ON recipient.user_id=a.recipient_id AND recipient.epoch=a.recipient_epoch AND recipient.member_generation=a.member_generation
		WHERE i.deployment=$1 AND `+filter+` ORDER BY i.created_at DESC,i.id DESC`, c.deployment, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var i nextSnapshotInvitation
		var valid bool
		var person nextSnapshotPerson
		if err := row.Scan(append(i.fields(), &valid, &person.account, &person.display, &person.revision)...); err != nil {
			return nil, err
		}
		allowed := []string{}
		if (i.state == "issued" || i.state == "pending") && !c.now.Before(i.expires) {
			i.state = "expired"
		}
		out := M{"state": i.state, "expires_at": i.expires.UTC(), "application_ref": nullableID(i.application), "applicant": nil}
		person.user, person.epoch = i.recipient, i.recipientEpoch
		if issuer {
			out["id"], out["invitation_id"], out["Y"] = i.id, i.id, sessionVersion("Y", i.revision)
			if i.state == "issued" || i.state == "pending" {
				allowed = append(allowed, "snapshot.close")
			}
			if i.state == "pending" && canOpen && valid && c.incarnation == i.incarnation && nextSnapshotConfigured(c, i.recipient) {
				out["applicant"] = person.applicant(c, i.application)
				allowed = append(allowed, "snapshot.preview")
			}
		} else {
			out["id"], out["Y"] = i.application, sessionVersion("Y", i.applicationRevision)
			if i.state == "pending" {
				allowed = append(allowed, "snapshot.withdraw")
			}
			if person.account != "" {
				out["applicant"] = person.applicant(c, i.application)
			}
		}
		out["allowed"] = allowed
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return nextSnapshotPage(c, items)
}

func nextSnapshotPage(c *command, items []M) (M, error) {
	page, err := c.page(items)
	if err != nil {
		return nil, err
	}
	for _, item := range page["items"].([]M) {
		delete(item, "id")
	}
	return page, nil
}
