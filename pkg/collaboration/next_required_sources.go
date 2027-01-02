package collaboration

import (
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func requiredScopes(c *command, ref string, lock bool) ([]string, error) {
	query := `SELECT scope_id FROM work_proof_dependencies WHERE proof_ref=$1 ORDER BY scope_id COLLATE "C"`
	if lock {
		query += " FOR SHARE"
	}
	rows, err := c.tx.Query(c.ctx, query, ref)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func requiredRegisterScope(c *command, scope string) error {
	tag, err := c.tx.Exec(c.ctx, "INSERT INTO work_proof_guards(scope_id) VALUES($1) ON CONFLICT DO NOTHING", scope)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		_, err = c.tx.Exec(c.ctx, "INSERT INTO work_proof_sources(scope_id,external,gaps) VALUES($1,$2,$2)", scope, strings.HasPrefix(scope, "external:"))
		return err
	}
	var current bool
	err = c.tx.QueryRow(c.ctx, "SELECT EXISTS(SELECT 1 FROM work_proof_sources WHERE scope_id=$1)", scope).Scan(&current)
	if err != nil {
		return err
	}
	if !current {
		return fail(503, "proof_unavailable")
	}
	return nil
}

func nextRegisterProof(c *command, proofRef string, scopes []string) error {
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return err
	}
	if !isID(proofRef) || len(scopes) < 2 || len(scopes) > 32 || !slices.Contains(scopes, "local:proof:"+proofRef) {
		return fail(503, "proof_unavailable")
	}
	chosen := slices.Clone(scopes)
	slices.Sort(chosen)
	seen := false
	for n, scope := range chosen {
		if n > 0 && scope == chosen[n-1] {
			return fail(503, "proof_unavailable")
		}
		switch {
		case strings.HasPrefix(scope, "local:disclosure:") && !seen && isID(strings.TrimPrefix(scope, "local:disclosure:")):
			seen = true
		case strings.HasPrefix(scope, "external:") && len(scope) > 9:
		case scope == "local:proof:"+proofRef:
		default:
			return fail(503, "proof_unavailable")
		}
	}
	if !seen {
		return fail(503, "proof_unavailable")
	}
	saved, err := requiredScopes(c, proofRef, true)
	if err != nil {
		return err
	}
	if len(saved) != 0 {
		if !slices.Equal(saved, chosen) {
			return fail(503, "proof_unavailable")
		}
		return nil
	}
	for _, scope := range chosen {
		if err = requiredRegisterScope(c, scope); err != nil {
			return err
		}
		if _, err = c.tx.Exec(c.ctx, "INSERT INTO work_proof_dependencies(proof_ref,scope_id) VALUES($1,$2)", proofRef, scope); err != nil {
			return err
		}
	}
	return nil
}

func requiredLockSources(c *command, scopes []string, exclusive bool) (bool, error) {
	query := `SELECT scope_id FROM work_proof_guards WHERE scope_id=ANY($1) ORDER BY scope_id COLLATE "C" FOR SHARE`
	if exclusive {
		query = strings.TrimSuffix(query, "SHARE") + "UPDATE"
	}
	rows, err := c.tx.Query(c.ctx, query, scopes)
	if err != nil {
		return false, err
	}
	locked, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return slices.Equal(locked, scopes), err
}

func requiredLossReason(reason string) bool {
	return reason == "proof_error" || reason == "proof_revoked" || reason == "disclosure_revoked"
}

func nextProofLoss(c *command, scope string, at time.Time, reason string) error {
	if !requiredLossReason(reason) || at.IsZero() || !strings.HasPrefix(scope, "local:") {
		return fail(503, "proof_unavailable")
	}
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return err
	}
	if err = requiredRegisterScope(c, scope); err != nil {
		return err
	}
	ok, err = requiredLockSources(c, []string{scope}, true)
	if err != nil {
		return err
	}
	if !ok {
		return fail(503, "proof_unavailable")
	}
	if err = c.resample(); err != nil {
		return err
	}
	if c.now.Before(at) {
		return fail(503, "clock_unavailable")
	}
	_, err = c.tx.Exec(c.ctx, `WITH advance AS (
  UPDATE work_proof_sources s SET contiguous_seq=contiguous_seq+1,last_observed_at=$4,covered_through=$4
   WHERE s.scope_id=$1 AND NOT external AND NOT EXISTS(
   SELECT 1 FROM work_proof_losses l WHERE l.scope_id=s.scope_id AND l.reason=$2 AND l.proof_ref IS NULL)
  RETURNING s.source_generation,s.contiguous_seq
 ) INSERT INTO work_proof_losses(scope_id,source_generation,seq,reason,effective_at,confirmed_at)
 SELECT $1,source_generation,contiguous_seq,$2,$3,$4 FROM advance`, scope, reason, at, c.now)
	return err
}

func requiredProofState(c *command, ref string, scopes []string, lock bool) (string, error) {
	if !isID(ref) || len(scopes) == 0 {
		return "pending", nil
	}
	complete := true
	if lock {
		current, err := requiredScopes(c, ref, true)
		if err != nil {
			return "", err
		}
		ok, err := requiredLockSources(c, scopes, false)
		if err != nil {
			return "", err
		}
		complete = ok && slices.Equal(current, scopes)
	}
	var invalid, continuous bool
	var coverage, observed *time.Time
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(
   SELECT 1 FROM work_proof_losses WHERE scope_id=ANY($2) AND (proof_ref IS NULL OR proof_ref=$1)),
   (SELECT array_agg(scope_id ORDER BY scope_id COLLATE "C") FROM work_proof_dependencies WHERE proof_ref=$1) IS NOT DISTINCT FROM $2::text[]
   AND count(*)=cardinality($2) AND COALESCE(bool_and(NOT gaps AND source_generation>0 AND (NOT external OR covered_through IS NOT NULL)),false),
   min(covered_through) FILTER (WHERE external),max(last_observed_at)
  FROM work_proof_sources WHERE scope_id=ANY($2)`, ref, scopes).Scan(&invalid, &continuous, &coverage, &observed)
	if err != nil {
		return "", err
	}
	if lock {
		if err = c.resample(); err != nil {
			return "", err
		}
	}
	return requiredSourceStatus(c.now, ref, scopes, invalid, complete && continuous, coverage, observed), nil
}

func requiredSourceStatus(now time.Time, ref string, scopes []string, invalid, continuous bool, coverage, observed *time.Time) string {
	if invalid {
		return "invalid"
	}
	if !continuous || len(scopes) < 2 || len(scopes) > 32 || !slices.IsSorted(scopes) || !slices.Contains(scopes, "local:proof:"+ref) ||
		observed != nil && observed.After(now) || coverage != nil && (observed == nil || !requiredCovered(now, *coverage, *observed, false)) {
		return "pending"
	}
	return "ok"
}

func requiredProofStates(c *command, refs map[string][]string) (map[string]string, error) {
	states := make(map[string]string, len(refs))
	input := make([]M, 0, len(refs))
	for ref, scopes := range refs {
		states[ref] = "pending"
		if isID(ref) && len(scopes) != 0 {
			input = append(input, M{"ref": ref, "scopes": scopes})
		}
	}
	if len(input) == 0 {
		return states, nil
	}
	rows, err := c.tx.Query(c.ctx, `SELECT r.ref::text,
  EXISTS(SELECT 1 FROM work_proof_losses l WHERE l.scope_id=ANY(r.scopes) AND (l.proof_ref IS NULL OR l.proof_ref=r.ref)),
  (SELECT array_agg(d.scope_id ORDER BY d.scope_id COLLATE "C") FROM work_proof_dependencies d WHERE d.proof_ref=r.ref)
   IS NOT DISTINCT FROM r.scopes AND s.complete,
  s.covered,s.observed
 FROM jsonb_to_recordset($1::jsonb) r(ref uuid,scopes text[])
 CROSS JOIN LATERAL (
  SELECT count(*)=cardinality(r.scopes) AND COALESCE(bool_and(NOT gaps AND source_generation>0 AND (NOT external OR covered_through IS NOT NULL)),false) AS complete,
   min(covered_through) FILTER (WHERE external) AS covered,max(last_observed_at) AS observed
  FROM work_proof_sources WHERE scope_id=ANY(r.scopes)
 ) s`, input)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ref string
		var invalid, continuous bool
		var coverage, observed *time.Time
		if err = rows.Scan(&ref, &invalid, &continuous, &coverage, &observed); err != nil {
			return nil, err
		}
		states[ref] = requiredSourceStatus(c.now, ref, refs[ref], invalid, continuous, coverage, observed)
	}
	return states, rows.Err()
}

func requiredInvalidations(c *command, i *item) ([]loss, error) {
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT GREATEST(l.effective_at,a.disclosed_at),l.fact_order,
 l.scope_id||':'||l.source_generation||':'||l.seq,l.reason
 FROM work_delivery_attestations a
 JOIN work_reviews q ON q.delivery_id=a.delivery_id AND q.status='pending'
 JOIN work_proof_losses l ON l.scope_id=ANY(a.scopes) AND (l.proof_ref IS NULL OR l.proof_ref=a.proof_ref)
 WHERE a.item_id=$1`, i.ID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (loss, error) {
		x := loss{slot: "proof"}
		err := row.Scan(&x.at, &x.order, &x.ref, &x.reason)
		return x, err
	})
}
