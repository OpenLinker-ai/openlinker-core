package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type checkpointPublication struct {
	*nextRecoveryFixture
	path, page                string
	entry, prior, reply, head doc
}

func TestNextRecoveryCheckpointPublicationPostgres(t *testing.T) {
	cases := map[string]func(*nextRecoveryFixture){
		"replay_first_before_page":  func(f *nextRecoveryFixture) { f.publication(1).retry(false) },
		"replay_first_after_page":   func(f *nextRecoveryFixture) { f.publication(1).retry(true) },
		"replay_next_before_page":   func(f *nextRecoveryFixture) { f.publication(2).retry(false) },
		"replay_next_after_page":    func(f *nextRecoveryFixture) { f.publication(2).retry(true) },
		"wrong_or_missing_evidence": func(f *nextRecoveryFixture) { f.publication(2).corrupt() },
		"unauthorized_after_crash":  func(f *nextRecoveryFixture) { f.publication(2).authority() },
		"isolated_while_prepared":   func(f *nextRecoveryFixture) { f.publication(2).isolated() },
		"writer_behind":             func(f *nextRecoveryFixture) { f.publication(2).future() },
		"unmarked_tail":             func(f *nextRecoveryFixture) { f.publication(2).unmarked() },
		"concurrent_retry":          func(f *nextRecoveryFixture) { f.publication(2).concurrent() },
		"rolled_back_preparation":   func(f *nextRecoveryFixture) { f.publication(2).rollback() },
		"prepared_scope":            func(f *nextRecoveryFixture) { f.publication(2).scope() },
		"rolling_before_page":       func(f *nextRecoveryFixture) { f.publication(1).rollingChange(false) },
		"rolling_after_page":        func(f *nextRecoveryFixture) { f.publication(2).rollingChange(true) },
		"rolling_wrong_database":    func(f *nextRecoveryFixture) { f.publication(2).rollingClone() },
		"rolling_legacy_intent":     func(f *nextRecoveryFixture) { f.publication(2).rollingLegacy() },
		"rolling_interrupted_twice": func(f *nextRecoveryFixture) { f.publication(1).rollingKill("retry") },
		"rolling_candidate":         func(f *nextRecoveryFixture) { f.publication(1).rollingKill("candidate") },
		"rolling_advanced_again":    func(f *nextRecoveryFixture) { f.publication(1).rollingKill("advance") },
	}
	nextRecoverySuite(t, cases)
}

func (f *nextRecoveryFixture) publication(sequence int) *checkpointPublication {
	t := f.t
	p := &checkpointPublication{nextRecoveryFixture: f,
		path:  filepath.Join(f.root, fmt.Sprintf("watermark-%d.json", f.incarnation)),
		page:  filepath.Join(f.root, fmt.Sprintf("checkpoint-%d-%d.json", f.incarnation, sequence)),
		prior: doc{},
	}
	if sequence == 2 {
		f.checkpoint()
		p.prior = p.read(p.path)
	}
	f.operation(f.user(), "work", "committed")
	p.reply = f.checkpoint()
	p.entry = p.read(p.page)
	p.head = p.read(p.path)
	require.EqualValues(t, sequence, p.head["sequence"])
	require.Equal(t, p.reply["checkpoint_sha256"], checksum(encoded(t, p.entry)))
	return p
}

func (p *checkpointPublication) bind(purpose string, value any) string {
	key := hmac.New(sha256.New, []byte(p.secret))
	fmt.Fprintf(key, "openlinker/work/v1\x00%s\x00%s", p.deployment, purpose)
	mac := hmac.New(sha256.New, key.Sum(nil))
	mac.Write(encoded(p.t, value))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (p *checkpointPublication) read(name string) doc {
	t := p.t
	t.Helper()
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	var result doc
	require.NoError(t, json.Unmarshal(raw, &result))
	return result
}

func (p *checkpointPublication) write(name string, content doc) {
	p.t.Helper()
	require.NoError(p.t, os.WriteFile(name, encoded(p.t, content), 0600))
}

func (p *checkpointPublication) prepare() doc {
	var writer string
	require.NoError(p.t, p.db.QueryRow(p.ctx, "SELECT oid::text FROM pg_catalog.pg_database WHERE datname=current_database()").Scan(&writer))
	prepared := doc{"previous": p.prior, "prepared": p.entry,
		"binding": p.bind("recovery-prepare-v2", []any{p.system, writer, p.prior, p.entry})}
	p.write(p.path, prepared)
	return prepared
}

func (p *checkpointPublication) retry(withTail bool) {
	t := p.t
	p.prepare()
	if !withTail {
		require.NoError(t, os.Remove(p.page))
	}
	require.Equal(t, p.reply, p.checkpoint())
	require.Equal(t, p.head, p.read(p.path))
	require.Equal(t, p.entry, p.read(p.page))
	next := p.checkpoint()
	require.NotEqual(t, next["checkpoint_sha256"], p.reply["checkpoint_sha256"])
	require.EqualValues(t, p.head["sequence"].(float64)+1, p.read(p.path)["sequence"])
	isolation := p.invoke("restore-isolate", nil, true)
	require.Equal(t, "matched", isolation["source_state"])
	p.begin(isolation, p.reply, false)
	p.begin(isolation, next, true)
}

func (p *checkpointPublication) deny() {
	p.t.Helper()
	before := p.read(p.path)
	reply := p.invoke("restore-checkpoint", nil, false)
	require.Contains(p.t, []string{"evidence_unavailable", "evidence_rejected", "reconciliation_failed", "old_generation", "unverified"}, reply["error"])
	require.Equal(p.t, before, p.read(p.path))
}

func (p *checkpointPublication) corrupt() {
	t := p.t
	before := filepath.Join(p.root, fmt.Sprintf("checkpoint-%d-1.json", p.incarnation))
	prepared := p.prepare()
	invalid := copyDoc(prepared)
	invalid["binding"] = "wrong"
	p.write(p.path, invalid)
	p.deny()
	p.write(p.path, prepared)
	require.NoError(t, os.Rename(before, before+".missing"))
	p.deny()
	require.NoError(t, os.Rename(before+".missing", before))
	require.NoError(t, os.Rename(before, filepath.Join(p.root, "kept.json")))
	p.deny()
	require.NoError(t, os.Rename(filepath.Join(p.root, "kept.json"), before))
	p.write(p.page, p.read(before))
	p.deny()
	p.write(p.page, p.entry)
	p.write(p.page+".extra", p.entry)
	p.deny()
	require.NoError(t, os.Remove(p.page+".extra"))
	require.NoError(t, os.Remove(p.page))
	require.NoError(t, os.Symlink(before, p.page))
	p.deny()
	require.NoError(t, os.Remove(p.page))
	require.NoError(t, os.Mkdir(p.page, 0700))
	p.deny()
	require.NoError(t, os.Remove(p.page))
	p.write(p.page, p.entry)
	require.NoError(t, os.Chmod(p.page, 0644))
	p.deny()
	require.NoError(t, os.Chmod(p.page, 0600))
	key := p.deployment
	p.deployment = uuid.NewString()
	p.prepare()
	p.deployment = key
	p.deny()
	p.write(p.path, prepared)
	require.Equal(t, p.reply, p.checkpoint())
}

func (p *checkpointPublication) authority() {
	t := p.t
	p.prepare()
	p.writePolicy(doc{})
	p.deny()
	p.writePolicy(p.policy)
	p.exec("UPDATE work_mode SET verified=false WHERE singleton")
	p.deny()
	p.exec("UPDATE work_mode SET verified=true WHERE singleton")
	p.operation(p.user(), "work", "open")
	p.advanced(p.entry, p.checkpoint())
	require.Equal(t, p.entry, p.read(p.page))
}

func (p *checkpointPublication) rollback() {
	t := p.t
	older := p.prepare()
	require.Equal(t, p.reply, p.checkpoint())
	latest := p.checkpoint()
	require.NotEqual(t, p.reply, latest)
	head := p.read(p.path)
	p.write(p.path, older)
	p.deny()
	p.write(p.path, head)
	isolation := p.invoke("restore-isolate", nil, true)
	require.Equal(t, "matched", isolation["source_state"])
	p.begin(isolation, p.reply, false)
	p.begin(isolation, latest, true)
}

func (p *checkpointPublication) scope() {
	t := p.t
	value := p.entry["checkpoint"].(doc)
	for field, replacement := range (doc{"version": p.version + 1, "catalog_sha256": checksum([]byte("wrong")),
		"incarnation": p.incarnation + 1, "mode_epoch": p.modeEpoch + 1, "timeline": p.timeline + 1, "prior_sha256": checksum([]byte("different"))}) {
		old := value[field]
		value[field] = replacement
		p.entry["binding"] = p.bind("recovery-checkpoint-v1", value)
		p.write(p.page, p.entry)
		p.prepare()
		p.deny()
		value[field] = old
	}
	p.entry["binding"] = p.bind("recovery-checkpoint-v1", value)
	p.write(p.page, p.entry)
	p.prepare()
	require.Equal(t, p.reply, p.checkpoint())
}

func (p *checkpointPublication) isolated() {
	t := p.t
	pending := p.prepare()
	isolation := p.invoke("restore-isolate", nil, true)
	require.Equal(t, "unverified", isolation["source_state"])
	p.begin(isolation, p.reply, false)
	p.deny()
	require.Equal(t, pending, p.read(p.path))
	p.status("blocked", false)
}

func (p *checkpointPublication) unmarked() {
	t := p.t
	p.write(p.path, p.prior)
	p.deny()
	require.NoError(t, os.Remove(p.path))
	require.Equal(t, "evidence_unavailable", p.invoke("restore-checkpoint", nil, false)["error"])
	_, err := os.Lstat(p.path)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Equal(t, p.entry, p.read(p.page))
	p.write(p.path, p.head)
	require.NotEqual(t, p.reply, p.checkpoint())
}

func (p *checkpointPublication) future() {
	t := p.t
	value := p.entry["checkpoint"].(doc)
	value["source_lsn"] = "FFFFFFFE/FFFFFFFE"
	p.entry["binding"] = p.bind("recovery-checkpoint-v1", value)
	p.write(p.page, p.entry)
	p.head["sha256"] = checksum(encoded(t, p.entry))
	p.head["binding"] = p.bind("recovery-watermark-v1", []any{p.incarnation, 2, p.head["sha256"]})
	p.write(p.path, p.head)
	p.deny()
	p.prepare()
	p.deny()
	require.Equal(t, p.entry, p.read(p.page))
}

func (p *checkpointPublication) concurrent() {
	t := p.t
	p.prepare()
	type result struct {
		out, diag string
		err       error
	}
	replies := make(chan result, 2)
	gate := make(chan struct{})
	for range 2 {
		go func() {
			<-gate
			out, diag, err := p.call("restore-checkpoint", nil)
			replies <- result{out, diag, err}
		}()
	}
	close(gate)
	hashes := map[any]bool{}
	for range 2 {
		r := <-replies
		require.NoError(t, r.err)
		require.Empty(t, r.diag)
		var reply doc
		require.NoError(t, json.Unmarshal([]byte(r.out), &reply))
		hashes[reply["checkpoint_sha256"]] = true
	}
	head := p.read(p.path)
	require.EqualValues(t, 3, head["sequence"])
	require.Len(t, hashes, 2)
	require.True(t, hashes[p.reply["checkpoint_sha256"]] && hashes[head["sha256"]])
	require.Equal(t, p.entry, p.read(p.page))
	require.Equal(t, "matched", p.invoke("restore-isolate", nil, true)["source_state"])
}
