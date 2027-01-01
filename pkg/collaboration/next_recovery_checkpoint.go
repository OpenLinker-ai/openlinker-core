package collaboration

import (
	"crypto/hmac"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/migrationinit"
)

type checkpointChain struct {
	head, current, prepared M
	hash, writer            string
	present                 bool
}

func (a *governanceSession) readCheckpoint(incarnation int64) (M, string, error) {
	chain, err := a.checkpointHistory(incarnation, false)
	if err != nil {
		return nil, "", err
	}
	return chain.current, chain.hash, nil
}

func (a *governanceSession) checkpointHistory(incarnation int64, writer bool) (*checkpointChain, error) {
	bad := fail(403, "evidence_unavailable")
	names, err := fsGovernanceNames(a.store.root)
	if err != nil {
		return nil, bad
	}
	prefix := fmt.Sprintf("checkpoint-%d-", incarnation)
	var count int64
	for _, name := range names {
		if strings.HasPrefix(name, prefix) {
			count++
		}
	}
	chain := &checkpointChain{head: M{}}
	if writer {
		err = a.tx.QueryRow(a.ctx, "SELECT oid::text FROM pg_catalog.pg_database WHERE datname=current_database()").Scan(&chain.writer)
		if err != nil || chain.writer == "" {
			return nil, bad
		}
	}
	head, err := a.store.read(governanceRecordName("watermark", incarnation))
	if errors.Is(err, os.ErrNotExist) && count == 0 {
		return chain, nil
	}
	if err != nil {
		return nil, bad
	}
	if writer && exact(head, "previous", "prepared", "binding") {
		before, pending := obj(head, "previous"), obj(head, "prepared")
		if before == nil || pending == nil || !hmac.Equal([]byte(str(head, "binding")), []byte(a.checkpointPreparation(chain.writer, before, pending))) {
			return nil, bad
		}
		head, chain.prepared = before, pending
	}
	var committed int64
	if chain.prepared == nil || len(head) > 0 {
		committed = num(head, "sequence")
		if !exact(head, "sequence", "sha256", "binding") || committed < 1 || committed > count || !governanceHash(str(head, "sha256")) {
			return nil, bad
		}
		matches := func(purpose string) bool {
			return hmac.Equal([]byte(str(head, "binding")), []byte(a.digest(purpose, []any{incarnation, committed, head["sha256"]})))
		}
		if !matches("recovery-watermark-v1") && (chain.prepared == nil || !matches("recovery-superseded-v1")) {
			return nil, bad
		}
		chain.head = head
	}
	if count != committed && (chain.prepared == nil || count != committed+1) {
		return nil, bad
	}
	for seq := int64(1); seq <= committed; seq++ {
		entry, e := a.store.read(fmt.Sprintf("%s%d.json", prefix, seq))
		if e != nil || !a.validCheckpoint(entry, chain, incarnation, seq) {
			return nil, bad
		}
		chain.current, chain.hash = obj(entry, "checkpoint"), governanceSHA(canonical(entry))
	}
	if chain.hash != str(head, "sha256") {
		return nil, bad
	}
	if chain.prepared != nil {
		if !a.validCheckpoint(chain.prepared, chain, incarnation, committed+1) {
			return nil, bad
		}
		if count > committed {
			entry, e := a.store.read(fmt.Sprintf("%s%d.json", prefix, count))
			if e != nil || !hmac.Equal(canonical(entry), canonical(chain.prepared)) {
				return nil, bad
			}
			chain.present = true
		}
	}
	return chain, nil
}

func (a *governanceSession) validCheckpoint(entry M, chain *checkpointChain, incarnation, seq int64) bool {
	current := obj(entry, "checkpoint")
	if !exact(entry, "checkpoint", "binding") ||
		!exact(current, "sequence", "prior_sha256", "version", "catalog_sha256", "incarnation", "mode_epoch", "timeline", "source_lsn", "facts_sha256", "sealed_at") ||
		num(current, "sequence") != seq || seq > maxInteger || current["prior_sha256"] != chain.hash || num(current, "incarnation") != incarnation ||
		num(current, "timeline") < a.store.timeline || num(current, "version") < 118 || num(current, "version") > migrationinit.CoreVersion ||
		!governanceHash(str(current, "catalog_sha256")) || !governanceHash(str(current, "facts_sha256")) ||
		!hmac.Equal([]byte(str(entry, "binding")), []byte(a.digest("recovery-checkpoint-v1", current))) {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, str(current, "sealed_at"))
	return err == nil && checkpointFollows(chain.current, current)
}

func checkpointFollows(previous, current M) bool {
	position, ok := governanceLSN(str(current, "source_lsn"))
	if !ok {
		return false
	}
	if previous == nil {
		return true
	}
	last, ok := governanceLSN(str(previous, "source_lsn"))
	return ok && num(current, "version") >= num(previous, "version") && num(current, "mode_epoch") >= num(previous, "mode_epoch") &&
		num(current, "timeline") == num(previous, "timeline") && position >= last
}

func (a *governanceSession) recoveryFacts(catalog *nextInventoryCatalog, tables []string) (string, error) {
	return a.checkDigest(M{"version": catalog.version, "catalog": catalog.digest, "system": a.store.system, "deployment": a.deployment}, tables)
}

func (a *governanceSession) checkpoint() (M, error) {
	catalog, err := a.inventoryCatalog()
	if err != nil {
		return nil, err
	}
	tables, err := a.lockRecoveryFacts()
	if err != nil {
		return nil, err
	}
	if err = a.verifyNextRecords(catalog); err != nil {
		return nil, err
	}
	chain, err := a.checkpointHistory(a.incarnation, true)
	if err != nil {
		return nil, err
	}
	sequence := int64(1)
	if chain.current != nil {
		sequence += num(chain.current, "sequence")
	}
	if sequence > maxInteger {
		return nil, fail(409, "capacity_limit")
	}
	facts, err := a.recoveryFacts(catalog, tables)
	if err != nil {
		return nil, err
	}
	var position string
	var sealed time.Time
	if err = a.tx.QueryRow(a.ctx, "SELECT pg_current_wal_lsn()::text,clock_timestamp()").Scan(&position, &sealed); err != nil {
		return nil, err
	}
	value := M{"sequence": sequence, "prior_sha256": chain.hash, "version": catalog.version, "catalog_sha256": catalog.digest,
		"incarnation": a.incarnation, "mode_epoch": a.modeEpoch, "timeline": a.anchor["timeline"], "source_lsn": position,
		"facts_sha256": facts, "sealed_at": sealed.UTC().Format(time.RFC3339Nano)}
	if !checkpointFollows(chain.current, value) {
		return nil, fail(409, "reconciliation_failed")
	}
	if chain.prepared != nil {
		pending := obj(chain.prepared, "checkpoint")
		when, e := time.Parse(time.RFC3339Nano, str(pending, "sealed_at"))
		if e != nil || when.After(sealed) || !checkpointFollows(pending, value) ||
			num(pending, "version") != catalog.version || str(pending, "catalog_sha256") != catalog.digest {
			return nil, fail(409, "reconciliation_failed")
		}
		if num(pending, "mode_epoch") == a.modeEpoch && str(pending, "facts_sha256") == facts {
			value, sealed = pending, when
		} else {
			if sequence == maxInteger {
				return nil, fail(409, "capacity_limit")
			}
			value["sequence"] = sequence + 1
			value["prior_sha256"] = governanceSHA(canonical(chain.prepared))
		}
	}
	hash, err := a.publishCheckpoint(chain, value)
	if err != nil {
		return nil, err
	}
	return M{"version": catalog.version, "incarnation": a.incarnation, "source_lsn": value["source_lsn"],
		"checkpoint_sha256": hash, "sealed_at": sealed.UTC()}, nil
}

func (a *governanceSession) candidateSource() M {
	source := M{"state": "unverified"}
	err := pgx.BeginFunc(a.ctx, a.tx, func(pgx.Tx) error {
		catalog, err := a.inventoryCatalog()
		if err != nil {
			return err
		}
		value, digest, err := a.readCheckpoint(a.incarnation)
		if err != nil {
			return err
		}
		if catalog.version == 118 && value == nil && (str(a.anchor, "phase") == "released" || str(obj(a.anchor, "source"), "state") == "legacy") {
			source["state"] = "legacy"
			return nil
		}
		if value == nil || num(value, "version") != catalog.version || str(value, "catalog_sha256") != catalog.digest ||
			num(value, "timeline") != num(a.anchor, "timeline") || num(value, "incarnation") != a.incarnation {
			return fail(403, "evidence_rejected")
		}
		tables, err := a.lockRecoveryFacts()
		if err != nil {
			return err
		}
		if err = a.verifyNextRecords(catalog); err != nil {
			return err
		}
		found, err := a.recoveryFacts(catalog, tables)
		if err != nil {
			return err
		}
		phase := str(a.anchor, "phase")
		prior := obj(a.anchor, "source")
		replacement := phase == "isolated" && str(prior, "state") == "unverified" && num(a.anchor, "incarnation") == a.incarnation
		match := (phase == "released" || replacement) && a.verified && num(value, "mode_epoch") == a.modeEpoch && found == str(value, "facts_sha256")
		if phase == "isolated" && !a.verified {
			match = str(prior, "state") == "matched" && str(prior, "checkpoint_sha256") == digest && str(prior, "isolated_sha256") == found
		}
		if !match {
			return fail(409, "reconciliation_failed")
		}
		source = M{"state": "matched", "checkpoint_sha256": digest, "source_lsn": value["source_lsn"], "source_incarnation": a.incarnation}
		return nil
	})
	if err != nil {
		return M{"state": "unverified"}
	}
	return source
}

func (a *governanceSession) isolateSource(source M) M {
	if str(source, "state") != "matched" {
		return source
	}
	err := pgx.BeginFunc(a.ctx, a.tx, func(pgx.Tx) error {
		tables, err := a.lockRecoveryFacts()
		if err != nil {
			return err
		}
		source["isolated_sha256"], err = a.recoveryFacts(a.catalog, tables)
		return err
	})
	if err != nil {
		return M{"state": "unverified"}
	}
	return source
}

func (a *governanceSession) validateSource(scope M) error {
	bad := fail(403, "evidence_rejected")
	source := obj(a.anchor, "source")
	catalog, err := a.inventoryCatalog()
	if err != nil {
		return err
	}
	if str(source, "state") == "legacy" && catalog.version == 118 {
		if _, hash, e := a.readCheckpoint(a.incarnation); e != nil || hash != "" {
			return bad
		}
		return nil
	}
	if str(source, "state") != "matched" {
		return bad
	}
	inc := num(source, "source_incarnation")
	value, digest, err := a.readCheckpoint(inc)
	if err != nil || value == nil || digest != str(source, "checkpoint_sha256") || num(value, "version") != catalog.version ||
		str(value, "catalog_sha256") != catalog.digest || str(value, "source_lsn") != str(source, "source_lsn") {
		return bad
	}
	if err = a.verifyNextRecords(catalog); err != nil {
		return err
	}
	if scope == nil {
		if inc+1 != a.incarnation {
			return bad
		}
		return nil
	}
	if inc != a.incarnation || str(scope, "checkpoint_sha256") != digest {
		return bad
	}
	start, ok := governanceLSN(str(value, "source_lsn"))
	finish, valid := governanceLSN(str(scope, "replayed_lsn"))
	if !ok || !valid || finish < start {
		return bad
	}
	if str(scope, "coverage") == "archive" {
		last, ok := governanceLSN(str(scope, "last_commit_lsn"))
		if !ok || last < start {
			return bad
		}
	}
	tables, err := a.lockRecoveryFacts()
	if err != nil {
		return err
	}
	found, err := a.recoveryFacts(catalog, tables)
	if err != nil {
		return err
	}
	if found != str(source, "isolated_sha256") {
		return fail(409, "reconciliation_failed")
	}
	return nil
}
