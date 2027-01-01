package collaboration

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/migrationinit"
)

type nextInventoryCatalog struct {
	version int64
	digest  string
	tables  []string
}

func nextInspectCatalog(ctx context.Context, tx pgx.Tx) (*nextInventoryCatalog, error) {
	missing := fail(503, "incomplete_inventory")
	snapshot, err := migrationinit.InspectConn(ctx, tx.Conn())
	if err != nil || snapshot.Core.Version < 118 {
		return nil, missing
	}
	if _, err = snapshot.ValidateCoreUp(); err != nil {
		return nil, missing
	}
	catalog := &nextInventoryCatalog{version: snapshot.Core.Version, digest: snapshot.CoreShape.Digest}
	for v := int64(119); v <= catalog.version; v++ {
		source, ok := nextInventorySources[v]
		if !ok {
			return nil, missing
		}
		catalog.tables = append(catalog.tables, source.tables...)
	}
	slices.Sort(catalog.tables)
	if len(slices.Compact(catalog.tables)) != len(catalog.tables) {
		return nil, missing
	}
	if len(catalog.tables) > 0 {
		var n int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM pg_catalog.pg_class
		 WHERE relnamespace='public'::regnamespace AND relkind='r' AND relname=ANY($1::text[])
		 AND NOT relrowsecurity AND pg_has_role(current_user,relowner,'USAGE')`, catalog.tables).Scan(&n); err != nil || n != len(catalog.tables) {
			return nil, missing
		}
	}
	return catalog, nil
}

func (a *governanceSession) inventoryCatalog() (*nextInventoryCatalog, error) {
	if a.catalog == nil {
		catalog, err := nextInspectCatalog(a.ctx, a.tx)
		if err != nil {
			return nil, err
		}
		a.catalog = catalog
	}
	return a.catalog, nil
}

type nextInventoryBalance struct {
	report  M
	blocks  map[string]int64
	unsafe  int64
	missing int64
}

func (b *nextInventoryBalance) drained(feature string) bool {
	for domain, count := range b.blocks {
		if count == 0 {
			continue
		}
		if domain == feature {
			return false
		}
		switch domain {
		case "interactions", "delegation", "login", "metrics":
			continue
		}
		if feature == "" || domain == "governance" {
			return false
		}
		if feature == "desk" {
			continue
		}
		for parent := config.WorkNextParent(domain); parent != ""; parent = config.WorkNextParent(parent) {
			if parent == feature {
				return false
			}
		}
	}
	return true
}

func nextCheckDrain(ctx context.Context, tx pgx.Tx, feature string) error {
	catalog, err := nextInspectCatalog(ctx, tx)
	if err != nil {
		return err
	}
	if catalog.version == 118 && feature == "" {
		return nil
	}
	if err = catalog.lock(ctx, tx); err != nil {
		return err
	}
	if feature != "" {
		if _, ok := (&config.Config{}).WorkNextModes()[feature]; !ok || catalog.version < 119 {
			return fail(503, "incomplete_inventory")
		}
	}
	var at time.Time
	if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&at); err != nil {
		return err
	}
	balance, err := catalog.inventory(ctx, tx, at, nil)
	if err != nil {
		return err
	}
	if !balance.drained(feature) {
		return fail(409, "drain_incomplete")
	}
	return nil
}

func (catalog *nextInventoryCatalog) inventory(ctx context.Context, tx pgx.Tx, at time.Time, reviewer any) (*nextInventoryBalance, error) {
	packages := M{}
	report := M{"state": "legacy", "version": catalog.version, "catalog_sha256": catalog.digest, "packages": packages}
	balance := &nextInventoryBalance{report: report, blocks: map[string]int64{}}
	if catalog.version < 119 {
		return balance, nil
	}
	report["state"] = "installed"
	var incarnation int64
	if err := tx.QueryRow(ctx, "SELECT incarnation FROM public.work_mode WHERE singleton").Scan(&incarnation); err != nil {
		return nil, fail(503, "incomplete_inventory")
	}
	if err := balance.instances(ctx, tx, at); err != nil {
		return nil, err
	}
	var jit bool
	if err := tx.QueryRow(ctx, "SELECT current_setting('jit')::boolean").Scan(&jit); err != nil {
		return nil, fail(503, "incomplete_inventory")
	}
	if jit {
		if _, err := tx.Exec(ctx, "SET LOCAL jit = off"); err != nil {
			return nil, fail(503, "incomplete_inventory")
		}
	}
	err := catalog.collectPackages(ctx, tx, at, reviewer, balance, packages, incarnation)
	if jit {
		if _, reset := tx.Exec(ctx, "SET LOCAL jit = on"); reset != nil && err == nil {
			return nil, fail(503, "incomplete_inventory")
		}
	}
	if err != nil {
		return nil, err
	}
	report["drained"] = balance.drained("")
	report["missing_evidence"] = balance.missing
	report["recovery_conflicts"] = balance.unsafe
	return balance, nil
}

func (catalog *nextInventoryCatalog) collectPackages(ctx context.Context, tx pgx.Tx, at time.Time, reviewer any, balance *nextInventoryBalance, packages M, incarnation int64) error {
	for v := int64(119); v <= catalog.version; v++ {
		source := nextInventorySources[v]
		row, err := balance.summarize(ctx, tx, source, at)
		if err != nil {
			return err
		}
		row["package"], row["incarnation"], row["reviewer"] = source.name, incarnation, reviewer
		packages[strconv.FormatInt(v, 10)] = row
	}
	return nil
}

func (b *nextInventoryBalance) summarize(ctx context.Context, tx pgx.Tx, source nextInventorySource, at time.Time) (M, error) {
	parts := make([]string, len(source.tables))
	for i, name := range source.tables {
		parts[i] = "(SELECT count(*) FROM " + pgx.Identifier{"public", name}.Sanitize() + ")"
	}
	var total int64
	if err := tx.QueryRow(ctx, "SELECT "+strings.Join(parts, "+")).Scan(&total); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, source.aggregate(), at)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var oldest *time.Time
	var blocked, missing, delta, unsafe int64
	result := M{"rows": total}
	for _, s := range []string{"active", "frozen", "pending", "unknown", "executable", "in_flight", "retained", "cleared"} {
		result[s] = int64(0)
	}
	for rows.Next() {
		var domain, state string
		var n, open, gaps, bytes, hazards int64
		var since *time.Time
		var invalid bool
		if err = rows.Scan(&domain, &state, &n, &since, &open, &gaps, &bytes, &hazards, &invalid); err != nil {
			return nil, err
		}
		if invalid || open > 0 && since == nil || num(result, state) < 0 || state == "rows" || !nextKnownInventoryDomain(domain) {
			return nil, fail(503, "incomplete_inventory")
		}
		result[state] = num(result, state) + n
		if open > 0 && (oldest == nil || since.Before(*oldest)) {
			t := since.UTC()
			oldest = &t
		}
		blocked += open
		missing += gaps
		delta += bytes
		unsafe += hazards
		b.blocks[domain] += open
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	b.unsafe += unsafe
	b.missing += missing
	state := "clear"
	if blocked > 0 {
		state = "unresolved"
	}
	if missing > 0 {
		state = "missing_evidence"
	}
	result["state"] = state
	result["unresolved"], result["oldest_at"] = blocked, oldest
	result["missing_evidence"], result["byte_difference"], result["recovery_conflicts"] = missing, delta, unsafe
	return result, nil
}

func nextKnownInventoryDomain(name string) bool {
	switch name {
	case "governance", "interactions", "delegation", "login", "sessions", "metrics":
		return true
	default:
		return name == "desk" || config.WorkNextParent(name) != ""
	}
}

func (b *nextInventoryBalance) instances(ctx context.Context, tx pgx.Tx, at time.Time) error {
	var policies M
	var initialized, verified bool
	var instances, expired, incompatible, retired, split int64
	err := tx.QueryRow(ctx, `SELECT c.initialized,m.verified,
	 (SELECT jsonb_object_agg(feature,jsonb_build_object('generation',generation,'mode',mode,
	    'required_protocol',required_protocol,'config_version',config_version)) FROM public.work_next_policies),
	 count(*) FILTER(WHERE i.instance_id IS NOT NULL AND i.retired_at IS NULL),
	 count(*) FILTER(WHERE i.retired_at IS NULL AND (i.heartbeat_at<=$1::timestamptz-interval '30 seconds' OR i.heartbeat_at>$1)),
	 count(*) FILTER(WHERE i.retired_at IS NULL AND i.instance_id IS NOT NULL AND
	   (i.protocol<>2 OR (SELECT count(*) FROM jsonb_each(i.features))<>10 OR EXISTS (SELECT FROM public.work_next_policies p WHERE
	     i.protocol<p.required_protocol OR i.config_version<p.config_version OR coalesce(i.features->>p.feature,'') NOT IN ('on','finishing','disabled')
	     OR p.mode='on' AND i.features->>p.feature IS DISTINCT FROM 'on'))),
	 count(i.retired_at),count(DISTINCT (i.pilot_digest,i.config_version,i.features))
	   FILTER(WHERE i.instance_id IS NOT NULL AND i.retired_at IS NULL)
	 FROM public.work_next_control c CROSS JOIN public.work_mode m LEFT JOIN public.work_next_instances i ON true
	 WHERE c.singleton AND m.singleton GROUP BY c.initialized,m.verified`, at).Scan(
		&initialized, &verified, &policies, &instances, &expired, &incompatible, &retired, &split)
	if err != nil || len(policies) != len((&config.Config{}).WorkNextModes()) {
		return fail(503, "incomplete_inventory")
	}
	for feature := range policies {
		if feature != "desk" && config.WorkNextParent(feature) == "" {
			return fail(503, "incomplete_inventory")
		}
	}
	b.report["features"] = policies
	b.report["instances"] = M{"serving": instances, "expired": expired, "incompatible": incompatible,
		"retired": retired, "split": split > 1, "ready": initialized && instances > 0 && expired == 0 && incompatible == 0 && split == 1 && verified}
	return nil
}

func (catalog *nextInventoryCatalog) qualifiedTables() []string {
	tables := make([]string, len(catalog.tables))
	for i, table := range catalog.tables {
		tables[i] = pgx.Identifier{"public", table}.Sanitize()
	}
	return tables
}

func (catalog *nextInventoryCatalog) lock(ctx context.Context, tx pgx.Tx) error {
	if len(catalog.tables) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, fmt.Sprintf("LOCK TABLE %s IN SHARE MODE", strings.Join(catalog.qualifiedTables(), ",")))
	return err
}
