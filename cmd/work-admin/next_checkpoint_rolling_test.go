package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	"github.com/stretchr/testify/require"
)

func (p *checkpointPublication) pageAt(n int) string {
	return filepath.Join(p.root, fmt.Sprintf("checkpoint-%d-%d.json", p.incarnation, n))
}

func (p *checkpointPublication) advanced(prior, latest doc) {
	t := p.t
	t.Helper()
	n := int(prior["checkpoint"].(doc)["sequence"].(float64))
	head := p.read(p.path)
	require.EqualValues(t, n+1, head["sequence"])
	require.Equal(t, prior, p.read(p.pageAt(n)))
	require.Equal(t, latest["checkpoint_sha256"], head["sha256"])
	page := p.read(p.pageAt(n + 1))
	require.Equal(t, latest["checkpoint_sha256"], checksum(encoded(t, page)))
	current := page["checkpoint"].(doc)
	require.Equal(t, checksum(encoded(t, prior)), current["prior_sha256"])
	require.Equal(t, latest["source_lsn"], current["source_lsn"])
	require.NotEqual(t, prior["checkpoint"].(doc)["facts_sha256"], current["facts_sha256"])
	require.NoFileExists(t, p.pageAt(n+2))
}

func (p *checkpointPublication) rollingChange(withPage bool) {
	t := p.t
	old := nextRecoveryDatabase(t, p.db, p.dsn)
	p.prepare()
	if !withPage {
		require.NoError(t, os.Remove(p.page))
	}
	p.operation(p.user(), "work", "committed")
	if withPage {
		p.invoke("mode", doc{"mode": "drain"}, true)
	}
	latest := p.checkpoint()
	p.advanced(p.entry, latest)
	current := nextRecoveryDatabase(t, p.db, p.dsn)
	p.switchCopy(old)
	isolation := p.invoke("restore-isolate", nil, true)
	require.Equal(t, "unverified", isolation["source_state"])
	p.begin(isolation, p.reply, false)
	p.begin(isolation, latest, false)
	p.db.Close()
	p.switchCopy(current)
	isolation = p.invoke("restore-isolate", nil, true)
	require.Equal(t, "matched", isolation["source_state"])
	p.begin(isolation, p.reply, false)
	p.begin(isolation, latest, true)
}

func (p *checkpointPublication) rollingClone() {
	t := p.t
	original := p.dsn
	clone := nextRecoveryDatabase(t, p.db, original)
	p.prepare()
	p.operation(p.user(), "work", "open")
	p.switchCopy(clone)
	require.Equal(t, 1, p.count("SELECT count(*) FROM pg_control_system() WHERE system_identifier::text=$1 AND pg_current_wal_lsn()>=$2::pg_lsn", p.system, p.reply["source_lsn"]))
	p.deny()
	p.db.Close()
	p.switchCopy(original)
	p.advanced(p.entry, p.checkpoint())
}

func (p *checkpointPublication) rollingLegacy() {
	legacy := doc{"previous": p.prior, "prepared": p.entry, "binding": p.bind("recovery-prepare-v1", []any{p.system, p.prior, p.entry})}
	p.write(p.path, legacy)
	p.deny()
}

func (p *checkpointPublication) interrupted(n int) doc {
	t := p.t
	t.Helper()
	page := p.pageAt(n)
	require.NoFileExists(t, page)
	ctx, cancel := context.WithTimeout(p.ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, p.bin, "restore-checkpoint")
	cmd.Env = []string{"WORK_ADMIN_DATABASE_URL=" + p.dsn, "WORK_ADMIN_DIR=" + p.root, "WORK_BINDING_SECRET=" + p.secret, "AGENT_SHARING_MODE=" + p.sharing, "WORK_ITEMS_MODE=" + p.localMode, "WORK_EXTENSIONS=" + p.localFeatures, "WORK_DEPLOYMENT_ID=" + p.localID, "GOMAXPROCS=2"}
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	for {
		select {
		case err := <-done:
			require.NoError(t, err)
			require.EqualValues(t, n, p.read(p.path)["sequence"])
			return nil
		default:
		}
		if info, err := os.Stat(page); err == nil && info.Size() > 0 {
			break
		}
		runtime.Gosched()
	}
	killed := cmd.Process.Kill()
	wait := <-done
	head := p.read(p.path)
	if head["sequence"] == float64(n) {
		return nil
	}
	require.NoError(t, killed)
	require.Error(t, wait)
	require.Equal(t, p.read(page), head["prepared"])
	require.EqualValues(t, n, head["prepared"].(doc)["checkpoint"].(doc)["sequence"])
	fmt.Printf("KILL_WITNESS after_page sequence=%d head=prepared\n", n)
	return head
}

func (p *checkpointPublication) rollingKill(test string) {
	t := p.t
	for attempt := 0; attempt < 8; attempt++ {
		n := int(p.read(p.path)["sequence"].(float64)) + 1
		p.operation(p.user(), "work", "committed")
		first := p.interrupted(n)
		if first == nil {
			continue
		}
		old := first["prepared"].(doc)
		p.operation(p.user(), "work", "open")
		next := p.interrupted(n + 1)
		if next == nil {
			continue
		}
		prior := next["previous"].(doc)
		current := next["prepared"].(doc)
		hash := checksum(encoded(t, current))
		require.Equal(t, old, p.read(p.pageAt(n)))
		require.Equal(t, prior["sha256"], checksum(encoded(t, old)))
		require.Equal(t, prior["sha256"], current["checkpoint"].(doc)["prior_sha256"])
		require.NotEqual(t, p.bind("recovery-watermark-v1", []any{p.incarnation, n, prior["sha256"]}), prior["binding"])
		if test == "candidate" {
			isolation := p.invoke("restore-isolate", nil, true)
			require.Equal(t, "unverified", isolation["source_state"])
			for _, digest := range []any{hash, prior["sha256"], p.reply["checkpoint_sha256"]} {
				p.begin(isolation, doc{"checkpoint_sha256": digest}, false)
			}
			p.deny()
			return
		}
		if test == "advance" {
			p.operation(p.user(), "work", "committed")
			latest := p.checkpoint()
			p.advanced(current, latest)
			isolation := p.invoke("restore-isolate", nil, true)
			require.Equal(t, "matched", isolation["source_state"])
			p.begin(isolation, doc{"checkpoint_sha256": hash}, false)
			p.begin(isolation, latest, true)
			return
		}
		p.write(p.path, first)
		p.deny()
		p.write(p.path, next)
		saved := filepath.Join(p.root, "moved-page")
		require.NoError(t, os.Rename(p.pageAt(n), saved))
		p.deny()
		require.NoError(t, os.Rename(saved, p.pageAt(n)))
		require.NoError(t, os.Remove(p.pageAt(n+1)))
		p.write(p.path, prior)
		p.deny()
		p.write(p.path, next)
		resumed := p.interrupted(n + 1)
		if resumed == nil {
			require.Equal(t, hash, p.read(p.path)["sha256"])
			continue
		}
		require.Equal(t, next, resumed)
		latest := p.checkpoint()
		require.Equal(t, hash, latest["checkpoint_sha256"])
		p.advanced(old, latest)
		require.Equal(t, "matched", p.invoke("restore-isolate", nil, true)["source_state"])
		fmt.Printf("KILL_WITNESS resumed sequence=%d head=committed\n", n+1)
		return
	}
	t.Fatal("publication interruption window missed")
}
