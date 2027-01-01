package collaboration

import (
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type nextSnapshotPolicy struct {
	allowed             bool
	generation, feature int64
}

type nextSnapshotPerson struct {
	user, display, account  string
	epoch, member, revision int64
}

const nextSnapshotPeople = `SELECT a.user_id,a.epoch,a.applicant_ref,a.display_revision,coalesce(u.display_name,'') AS display_name,
	CASE WHEN m.user_id IS NULL THEN 2*k.generation-1 ELSE 2*m.generation END AS member_generation
	FROM work_accounts a
	JOIN users u ON u.id=a.user_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL
	JOIN work_next_control k ON k.singleton AND k.initialized
	LEFT JOIN work_next_members m ON m.user_id=a.user_id
	WHERE a.eligible AND a.pilot AND NOT a.erased AND a.invalidated_at IS NULL AND a.epoch>0
		AND coalesce(m.enabled,k.all_users)`

func nextSnapshotConfigured(c *command, user string) bool {
	if c.cfg == nil || !isID(user) {
		return false
	}
	raw := c.cfg.WorkNextPilotUsers
	return raw == "*" || strings.Contains(","+raw+",", ","+user+",")
}

func nextSnapshotAuthorize(c *command, users ...string) (nextSnapshotPolicy, map[string]nextSnapshotPerson, error) {
	var policy nextSnapshotPolicy
	err := c.tx.QueryRow(c.ctx, `SELECT p.allowed,p.generation,f.generation FROM work_source_policy p
		JOIN work_next_policies f ON f.feature='snapshots' WHERE p.singleton FOR SHARE OF p,f`).Scan(&policy.allowed, &policy.generation, &policy.feature)
	if err != nil {
		return policy, nil, err
	}
	if _, err = c.tx.Exec(c.ctx, `SELECT user_id FROM work_accounts WHERE user_id=ANY($1::uuid[]) ORDER BY user_id FOR SHARE`, users); err != nil {
		return policy, nil, err
	}
	if _, err = c.tx.Exec(c.ctx, `SELECT user_id FROM work_next_members WHERE user_id=ANY($1::uuid[]) ORDER BY user_id FOR SHARE`, users); err != nil {
		return policy, nil, err
	}
	rows, err := c.tx.Query(c.ctx, nextSnapshotPeople+" AND a.user_id=ANY($1::uuid[])", users)
	if err != nil {
		return policy, nil, err
	}
	people := map[string]nextSnapshotPerson{}
	defer rows.Close()
	for rows.Next() {
		var person nextSnapshotPerson
		if err = rows.Scan(&person.user, &person.epoch, &person.account, &person.revision, &person.display, &person.member); err != nil {
			return policy, nil, err
		}
		if nextSnapshotConfigured(c, person.user) {
			people[person.user] = person
		}
	}
	if err = rows.Err(); err != nil {
		return policy, nil, err
	}
	return policy, people, c.resample()
}

func (person nextSnapshotPerson) matches(epoch, member int64) bool {
	return nextSnapshotSameEpoch(epoch, person.epoch) && nextSnapshotSameEpoch(member, person.member)
}

func (person nextSnapshotPerson) applicant(c *command, application string) M {
	return M{"display_name": person.display, "account_ref": c.digest("snapshot.applicant", []any{application, person.account, person.epoch})}
}

func nextSnapshotNew(c *command) bool {
	return c.mode == "on" && c.feature("sessions") == "on" && c.nextMode("snapshots") == "on"
}

func nextSnapshotReady(c *command) (bool, error) {
	var ok bool
	err := c.tx.QueryRow(c.ctx, `SELECT coalesce(has_table_privilege(to_regclass('public.work_source_policy'),'SELECT'),false)
		AND coalesce(has_table_privilege(to_regclass('public.work_source_rights'),'SELECT,INSERT'),false)
		AND to_regclass('public.work_share_snapshots') IS NOT NULL`).Scan(&ok)
	return ok, err
}

func nextSnapshotScopeFilter(c *command) (string, error) {
	var installed bool
	if err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_session_scopes') IS NOT NULL`).Scan(&installed); err != nil {
		return "", err
	}
	if installed {
		return " AND NOT EXISTS (SELECT FROM work_session_scopes protected WHERE protected.session_id=s.id)", nil
	}
	return "", nil
}

func nextSnapshotError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fail(404, "unavailable")
	}
	return err
}

func nextSnapshotChanged() error { return fail(409, "stale_revision") }

func nextSnapshotUntil(until time.Time, others ...time.Time) time.Time {
	for _, other := range others {
		if other.Before(until) {
			until = other
		}
	}
	return until.UTC()
}

var nextSnapshotCredential = regexp.MustCompile(`(?i)(?:-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(?:authorization|proxy-authorization|access[_-]?token|refresh[_-]?token|api[_-]?key|client[_-]?secret|password|passwd|private[_-]?key|set-cookie|cookie)\s*[:=]|\bbearer\s+[a-z0-9._~+/-]{8,}|\b(?:sk-[a-z0-9_-]{16,}|gh[pousr]_[a-z0-9]{24,}|eyJ[a-z0-9_-]+\.[a-z0-9_-]+\.[a-z0-9_-]+)\b)`)

func nextSnapshotRecord(c *command, s *sessionRecord, l *sessionLaunch) error {
	if c.realm != "work" || c.kind != "session.send" || !s.Reserved || s.State != "active" || s.Role != "owner" || c.actor != s.Owner ||
		!nextSnapshotSameEpoch(c.epoch, s.OwnerEpoch) || l.adopt != nil || l.reference != nil || l.resend != "" || l.files != nil ||
		!exact(c.input, "text", "reference") || c.input["reference"] != nil || l.body != str(c.input, "text") ||
		!sessionPlain(l.body, 4000) || nextSnapshotCredential.MatchString(l.body) || !nextSnapshotNew(c) {
		return nil
	}
	installed, err := nextSnapshotReady(c)
	if err != nil || !installed {
		return err
	}
	policy, people, err := nextSnapshotAuthorize(c, s.Owner)
	if err != nil {
		return err
	}
	author := people[s.Owner]
	if !policy.allowed || !nextSnapshotSameEpoch(s.OwnerEpoch, author.epoch) {
		return nil
	}
	scope, err := nextSnapshotScopeFilter(c)
	if err != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_source_rights
		(source_ref,deployment,session_id,run_id,author_id,author_epoch,member_generation,policy_generation,
		basis,grant_id,grant_version,body_digest,rule_version,created_at,expires_at)
		SELECT t.id,$1,s.id,t.run_id,s.owner_id,s.owner_epoch,$2,p.generation,b.basis,b.grant_id,b.grant_version,
			$3,$4,t.created_at,t.created_at+make_interval(secs=>p.validity_seconds)
		FROM work_session_turns t
		JOIN work_sessions s ON s.id=t.session_id AND s.reserved AND s.owner_id=t.executor_id AND s.state='active'
		JOIN runs run ON run.id=t.run_id AND run.agent_id=s.agent_id AND run.user_id=s.owner_id
		JOIN run_authorization_basis b ON b.run_id=t.run_id AND b.basis IN ('owner','grant','public','unlisted')
		JOIN work_source_policy p ON p.singleton AND p.allowed AND p.generation=$5
		WHERE t.id=$6 AND t.session_id=$7 AND s.owner_id=$8 AND s.owner_epoch=$9 AND t.created_at>=p.updated_at
			AND t.created_at>=transaction_timestamp() AND NOT t.legacy
			AND num_nonnulls(t.proposer_id,t.proposal_id,t.proposal_version,t.confirmer_id,t.reference_id,t.resend_of)=0
			AND run.input=jsonb_build_object('message',$10::text)`+scope,
		c.deployment, author.member, nextSnapshotDigest(c, l.turn, l.body), nextShareTextRule, policy.generation,
		l.turn, s.ID, s.Owner, s.OwnerEpoch, l.body)
	return err
}

func nextSnapshotDigest(c *command, ref, body string) string {
	return c.digest("snapshot.source", []any{nextShareTextRule, ref, nextShareText(body)})
}
