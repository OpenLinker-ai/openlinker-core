package collaboration

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

type governanceSession struct {
	*command
	store    *governanceStore
	anchor   M
	verified bool
	catalog  *nextInventoryCatalog
}

func WorkAdminError(err error) string {
	if p := knownProblem(err); p != nil {
		switch p.reason {
		case "invalid_input", "access_denied", "authority_unavailable", "deployment_mismatch", "evidence_unavailable", "evidence_rejected",
			"old_generation", "unverified", "stale_confirmation", "drain_incomplete", "incomplete_inventory",
			"unavailable", "reconciliation_failed", "mode_rejected", "clock_unavailable", "stale_revision", "already_closed", "capacity_limit",
			"connection_conflict", "delivery_conflict", "invalid_event", "cohort_changed", "report_period_closed", "report_sealed":
			return p.reason
		}
	}
	return ""
}

func RunWorkAdmin(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config, directory, action string, raw []byte) (M, error) {
	if pool == nil || cfg == nil || len(strings.TrimSpace(cfg.WorkBindingSecret)) < 32 {
		return nil, fail(403, "access_denied")
	}
	opt := pgx.TxOptions{}
	readOnly := action == "inventory" || action == "capacity-check"
	if readOnly {
		opt = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	}
	var input M
	switch action {
	case "inventory", "restore-checkpoint", "restore-isolate", "restore-check", "restore-proof-sync":
		if len(raw) > 0 {
			return nil, fail(400, "invalid_input")
		}
	case "capacity-check", "mode", "pilot-impact", "pilot-confirm", "close-impact", "close", "restore-begin", "restore-finish",
		"plan-register", "plan-revoke", "plan-deliver", "roster-approval", "roster-report", "next-mode", "next-member", "next-native", "next-delegation", "next-retire", "next-custody", "next-delegation-stop":
		var err error
		if len(raw) > 65536 {
			return nil, fail(400, "invalid_input")
		}
		input, err = decodeObject(raw)
		if err != nil {
			return nil, fail(400, "invalid_input")
		}
	default:
		return nil, fail(400, "invalid_input")
	}
	store, err := openGovernanceStore(directory)
	if err != nil {
		return nil, fail(403, "evidence_unavailable")
	}
	defer store.root.Close()
	if cfg.WorkDeploymentID != "" && cfg.WorkDeploymentID != store.deployment {
		return nil, fail(403, "deployment_mismatch")
	}
	settings := *cfg
	settings.WorkDeploymentID = store.deployment
	var result M
	err = pgx.BeginTxFunc(ctx, pool, opt, func(tx pgx.Tx) error {
		if _, e := tx.Exec(ctx, "SET LOCAL search_path = pg_catalog, public"); e != nil {
			return e
		}
		var allowed bool
		if e := tx.QueryRow(ctx, `SELECT current_user=session_user AND NOT pg_is_in_recovery() AND
		  count(*)=4 AND bool_and(pg_has_role(current_user,c.relowner,'USAGE'))
		  FROM pg_catalog.pg_class c WHERE c.relnamespace='public'::regnamespace
		  AND c.relkind='r' AND c.relname IN ('work_mode','work_items','work_accounts','work_operations')`).Scan(&allowed); e != nil {
			return e
		}
		if !allowed {
			return fail(403, "access_denied")
		}
		lock := ""
		if !readOnly {
			if _, e := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('openlinker/work-admin/'||current_database(),0))`); e != nil {
				return e
			}
			lock = " FOR UPDATE"
		}
		if action == "restore-isolate" || action == "restore-checkpoint" {
			if e := workauthority.Isolate(ctx, tx); e != nil {
				return e
			}
		}
		var ready, verified bool
		if e := tx.QueryRow(ctx, "SELECT ready,verified FROM public.work_mode WHERE singleton"+lock).Scan(&ready, &verified); e != nil {
			return e
		}
		if !ready && action != "restore-isolate" {
			return fail(503, "authority_unavailable")
		}
		c, e := governanceCommand(ctx, tx, pool, &settings)
		if e != nil {
			return e
		}
		a := &governanceSession{command: c, store: store, verified: verified}
		a.anchor, e = store.loadAnchor(c)
		if e != nil {
			return fail(403, "evidence_unavailable")
		}
		if action != "restore-isolate" && num(a.anchor, "incarnation") != c.incarnation {
			return fail(403, "old_generation")
		}
		var system string
		var timeline int64
		if e = tx.QueryRow(ctx, `SELECT system_identifier::text,timeline_id
		 FROM pg_catalog.pg_control_system() CROSS JOIN pg_catalog.pg_control_checkpoint()`).Scan(&system, &timeline); e != nil {
			return e
		}
		candidate := action == "restore-isolate" || action == "restore-begin"
		if system != store.system || timeline < num(a.anchor, "timeline") ||
			!candidate && (timeline != num(a.anchor, "timeline") || c.modeEpoch < num(a.anchor, "mode_epoch")) {
			return fail(403, "old_generation")
		}
		if (!strings.HasPrefix(action, "restore-") || action == "restore-checkpoint") && (!verified || str(a.anchor, "phase") != "released") {
			return fail(403, "unverified")
		}
		switch action {
		case "inventory", "capacity-check":
			catalog, err := a.inventoryCatalog()
			if err != nil {
				return err
			}
			if err = a.verifyNextRecords(catalog); err != nil {
				return err
			}
			counts, at, err := governanceCounts(ctx, tx)
			if err != nil {
				return err
			}
			capacity, err := a.capacityReport(at)
			if err != nil {
				return err
			}
			if action == "capacity-check" {
				result, e = a.checkCapacity(input, capacity, at)
				break
			}
			balance, err := catalog.inventory(ctx, tx, at, nil)
			if err != nil {
				return err
			}
			result = a.modeReport()
			result["next"] = balance.report
			result["as_of"], result["drained"], result["categories"] = at, counts.drained() && balance.drained(""), counts
			result["capacity"] = capacity
		case "mode":
			result, e = a.changeMode(input)
		case "next-custody":
			result, e = a.nextCustody(input)
		case "next-delegation-stop":
			result, e = a.nextDelegationStop(input)
		case "next-mode", "next-member", "next-native", "next-delegation", "next-retire":
			result, e = a.nextChange(input, action)
		case "pilot-impact", "pilot-confirm":
			result, e = a.pilot(input, action == "pilot-confirm")
		case "plan-register", "plan-revoke", "plan-deliver":
			result, e = a.planSource(action, input)
		case "roster-approval", "roster-report":
			result, e = a.rosterReporting(action, input)
		case "close-impact":
			result, e = a.closureImpact(input)
		case "close":
			result, e = a.closeItem(input)
		case "restore-checkpoint":
			result, e = a.checkpoint()
		case "restore-isolate", "restore-begin", "restore-check", "restore-finish", "restore-proof-sync":
			result, e = a.restore(action, input)
		}
		return e
	})
	if err != nil {
		return nil, err
	}
	if action == "restore-proof-sync" {
		if err = NewHandler(pool, &settings, nil).ReconcileRestoredProofSources(ctx, 64); err != nil {
			return nil, fail(409, "reconciliation_failed")
		}
		var isolated bool
		if err = pool.QueryRow(ctx, `SELECT ready AND NOT verified AND mode='blocked' AND incarnation=$1 AND mode_epoch=$2
		    AND deployment=$3 FROM public.work_mode WHERE singleton`, result["incarnation"], result["mode_epoch"], store.deployment).Scan(&isolated); err != nil || !isolated {
			return nil, fail(409, "old_generation")
		}
	}
	return result, nil
}
