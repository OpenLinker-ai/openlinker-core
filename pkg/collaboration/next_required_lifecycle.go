package collaboration

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func requiredChange(c *command, i *item, event string) error {
	if event != "body_removed" && event != "expired" {
		return nil
	}
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return err
	}
	for _, query := range []string{
		"DELETE FROM work_required_previews WHERE item_id=$1",
		"DELETE FROM work_required_eligibilities WHERE item_id=$1",
	} {
		if _, err = c.tx.Exec(c.ctx, query, i.ID); err != nil {
			return err
		}
	}
	if event == "body_removed" {
		_, err = c.tx.Exec(c.ctx, `UPDATE work_delivery_attestations SET cleared_at=$2,projection=NULL,binding=NULL,manifest_ref=NULL
  WHERE item_id=$1 AND cleared_at IS NULL`, i.ID, c.now)
	}
	return err
}

const requiredLossAffected = `(
 SELECT a.item_id FROM work_delivery_attestations a JOIN work_reviews q ON q.delivery_id=a.delivery_id
 WHERE l.scope_id=ANY(a.scopes) AND (l.proof_ref IS NULL OR l.proof_ref=a.proof_ref)
 AND (q.status='pending' OR q.status IN ('accepted','changes_requested') AND a.corrected_at IS NULL)
 UNION ALL
 SELECT a.item_id FROM work_protected_assemblies a
 WHERE l.scope_id=ANY(a.scopes) AND (l.proof_ref IS NULL OR l.proof_ref=a.proof_ref) AND a.closed_at IS NULL
)`

func requiredCorrect(c *command, i *item) error {
	if err := c.resample(); err != nil {
		return err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT a.draft_id::text FROM work_protected_assemblies a
 WHERE a.item_id=$1 AND a.closed_at IS NULL AND EXISTS(
  SELECT 1 FROM work_proof_losses l WHERE l.scope_id=ANY(a.scopes) AND (l.proof_ref IS NULL OR l.proof_ref=a.proof_ref))
 ORDER BY a.draft_id`, i.ID)
	if err != nil {
		return err
	}
	drafts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, draft := range drafts {
		if err = partsSeal(c, draft, "invalidated", c.now); err != nil {
			return err
		}
	}
	rows, err = c.tx.Query(c.ctx, `UPDATE work_delivery_attestations a SET corrected_at=$2
 FROM work_reviews q WHERE a.item_id=$1 AND q.delivery_id=a.delivery_id AND q.status IN ('accepted','changes_requested') AND a.corrected_at IS NULL
 AND EXISTS(SELECT 1 FROM work_proof_losses l WHERE l.scope_id=ANY(a.scopes) AND (l.proof_ref IS NULL OR l.proof_ref=a.proof_ref))
 RETURNING a.delivery_id::text,a.version`, i.ID, c.now)
	if err != nil {
		return err
	}
	type correction struct {
		delivery string
		version  int64
	}
	corrections, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (correction, error) {
		var a correction
		err := row.Scan(&a.delivery, &a.version)
		return a, err
	})
	if err != nil {
		return err
	}
	for _, v := range corrections {
		until := c.now.Add(90 * day)
		if i.HoldUntil != nil {
			until = partsEarlier(until, *i.HoldUntil)
		}
		c.nextMetric("delivery_corrected", requiredFeature, i.ID, v.delivery, v.version, c.now, until)
	}
	return nil
}

func requiredTick(c *command) error {
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT DISTINCT affected.item_id::text
 FROM work_proof_losses l CROSS JOIN LATERAL `+requiredLossAffected+` affected
 WHERE l.applied_at IS NULL ORDER BY 1 LIMIT 64`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, itemID := range ids {
		i, e := c.item(itemID)
		if e != nil {
			if requiredAbsent(e) {
				continue
			}
			if p := knownProblem(e); p != nil && p.reason == "unavailable" {
				continue
			}
			return e
		}
		if e = requiredCorrect(c, i); e != nil {
			return e
		}
	}
	if err = c.resample(); err != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_proof_losses l SET applied_at=$1 WHERE l.applied_at IS NULL AND l.confirmed_at<=$1
 AND NOT EXISTS`+requiredLossAffected, c.now)
	if err != nil {
		return err
	}
	for _, query := range []string{
		"DELETE FROM work_required_previews WHERE expires_at<=$1",
		"DELETE FROM work_required_eligibilities WHERE expires_at<=$1",
		`DELETE FROM work_proof_guards WHERE scope_id IN (
   SELECT g.scope_id FROM work_proof_guards g WHERE g.scope_id LIKE 'local:proof:%' AND g.created_at<=$1
    AND NOT EXISTS(SELECT 1 FROM work_proof_dependencies d WHERE d.scope_id=g.scope_id)
    AND NOT EXISTS(SELECT 1 FROM work_regression_runs r WHERE 'local:proof:'||r.proof_ref::text=g.scope_id)
    AND NOT EXISTS(SELECT 1 FROM work_proof_losses l WHERE l.scope_id=g.scope_id AND l.applied_at IS NULL)
   ORDER BY g.scope_id COLLATE "C" LIMIT 500 FOR UPDATE OF g SKIP LOCKED)`,
	} {
		if _, err = c.tx.Exec(c.ctx, query, c.now); err != nil {
			return err
		}
	}
	return nil
}

func nextProofRestore(ctx context.Context, tx pgx.Tx) error {
	for _, query := range []string{
		"DELETE FROM work_required_previews",
		"DELETE FROM work_required_eligibilities",
		`UPDATE work_proof_sources SET gaps=true,lease_until=NULL,lease_generation=lease_generation+1,next_check_at=clock_timestamp()
   WHERE external`,
	} {
		if _, err := tx.Exec(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func nextProofRecoveryCheck(ctx context.Context, tx pgx.Tx, now time.Time) error {
	const mismatch = `EXISTS(
  SELECT 1 FROM work_required_items i FULL OUTER JOIN (SELECT id,item_id FROM work_check_groups WHERE required) g
  ON i.group_id=g.id AND i.item_id=g.item_id WHERE g.id IS NULL OR i.item_id IS NULL
 ) OR EXISTS(
  SELECT 1 FROM work_proof_dependencies d LEFT JOIN work_proof_sources s ON s.scope_id=d.scope_id
  WHERE s.scope_id IS NULL OR s.gaps OR s.last_observed_at>$1
   OR s.external AND (s.covered_through IS NULL OR s.covered_through<=$1::timestamptz-interval '300 seconds')
 ) OR EXISTS(SELECT 1 FROM work_proof_losses WHERE applied_at IS NULL)
 OR EXISTS(
  SELECT 1 FROM work_required_items i JOIN work_deliveries d USING(item_id) LEFT JOIN work_delivery_attestations a ON a.delivery_id=d.id
  WHERE a.delivery_id IS NULL OR a.version<>d.version OR a.manifest_ref IS DISTINCT FROM d.manifest_ref OR a.group_id<>i.group_id
   OR a.scopes IS DISTINCT FROM (SELECT array_agg(scope_id ORDER BY scope_id COLLATE "C") FROM work_proof_dependencies WHERE proof_ref=a.proof_ref)
 ) OR EXISTS(
  SELECT 1 FROM work_required_items i JOIN assembly_drafts d USING(item_id) LEFT JOIN work_protected_assemblies a ON a.draft_id=d.id
  WHERE d.closed_at IS NULL AND (a.draft_id IS NULL OR a.closed_at IS NOT NULL OR a.content_rev<>d.content_rev OR a.original_version<>d.version
   OR a.lead_term<>d.coordinator_term OR a.group_id<>i.group_id OR a.scopes IS DISTINCT FROM
   (SELECT array_agg(scope_id ORDER BY scope_id COLLATE "C") FROM work_proof_dependencies WHERE proof_ref=a.proof_ref))
 ) OR EXISTS(
  SELECT 1 FROM work_regression_runs r JOIN work_required_items i USING(group_id)
  WHERE r.proof_ref IS NOT NULL AND (r.dependencies IS DISTINCT FROM
   (SELECT array_agg(scope_id ORDER BY scope_id COLLATE "C") FROM work_proof_dependencies WHERE proof_ref=r.proof_ref)
  OR NOT EXISTS(SELECT 1 FROM work_proof_dependencies WHERE proof_ref=r.proof_ref AND scope_id='local:proof:'||r.proof_ref::text)
  OR NOT EXISTS(SELECT 1 FROM work_proof_dependencies WHERE proof_ref=r.proof_ref AND scope_id LIKE 'local:disclosure:%'))
 )`
	var unsafe bool
	if err := tx.QueryRow(ctx, "SELECT "+mismatch, now).Scan(&unsafe); err != nil {
		return err
	}
	if unsafe || now.IsZero() {
		return errors.New("required checks awaiting reconciliation")
	}
	return nil
}
