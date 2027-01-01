package collaboration

import (
	"crypto/hmac"
	"fmt"
)

func (a *governanceSession) checkpointPreparation(writer string, previous, entry M) string {
	return a.digest("recovery-prepare-v2", []any{a.store.system, writer, previous, entry})
}

func (a *governanceSession) checkpointFile(name string, value, previous M) error {
	bad := fail(503, "evidence_unavailable")
	file := ".watermark-" + id()
	if err := a.store.record(file, value); err != nil {
		return err
	}
	temporary := true
	defer func() {
		if temporary && a.store.root.Remove(file) == nil {
			_ = a.store.sync()
		}
	}()
	if len(previous) == 0 {
		if err := a.store.root.Link(file, name); err != nil {
			return bad
		}
		if err := a.store.root.Remove(file); err != nil {
			return bad
		}
	} else {
		prior, err := a.store.read(name)
		if err != nil || !hmac.Equal(canonical(prior), canonical(previous)) {
			return bad
		}
		if err = a.store.root.Rename(file, name); err != nil {
			return bad
		}
	}
	temporary = false
	if err := a.store.sync(); err != nil {
		return bad
	}
	return nil
}

func (a *governanceSession) checkpointPage(entry M, present bool, purpose string) (M, error) {
	bad := fail(503, "evidence_unavailable")
	sequence := num(obj(entry, "checkpoint"), "sequence")
	page := fmt.Sprintf("checkpoint-%d-%d.json", a.incarnation, sequence)
	if !present {
		if err := a.checkpointFile(page, entry, nil); err != nil {
			return nil, err
		}
	}
	staged, err := a.checkpointHistory(a.incarnation, true)
	if err != nil || !staged.present || !hmac.Equal(canonical(staged.prepared), canonical(entry)) {
		return nil, bad
	}
	hash := governanceSHA(canonical(entry))
	return M{"sequence": sequence, "sha256": hash, "binding": a.digest(purpose, []any{a.incarnation, sequence, hash})}, nil
}

func (a *governanceSession) publishCheckpoint(chain *checkpointChain, value M) (string, error) {
	name := governanceRecordName("watermark", a.incarnation)
	prepare := func(previous, page M) M {
		return M{"previous": previous, "prepared": page, "binding": a.checkpointPreparation(chain.writer, previous, page)}
	}
	entry := M{"checkpoint": value, "binding": a.digest("recovery-checkpoint-v1", value)}
	previous, expected, present := chain.head, chain.head, chain.present
	if chain.prepared != nil {
		expected = prepare(previous, chain.prepared)
		if !hmac.Equal(canonical(chain.prepared), canonical(entry)) {
			superseded, err := a.checkpointPage(chain.prepared, present, "recovery-superseded-v1")
			if err != nil {
				return "", err
			}
			if num(value, "sequence") != num(superseded, "sequence")+1 || value["prior_sha256"] != superseded["sha256"] {
				return "", fail(503, "evidence_unavailable")
			}
			previous, present = superseded, false
		}
	}
	pending := prepare(previous, entry)
	if !hmac.Equal(canonical(expected), canonical(pending)) {
		if err := a.checkpointFile(name, pending, expected); err != nil {
			return "", err
		}
	}
	head, err := a.checkpointPage(entry, present, "recovery-watermark-v1")
	if err != nil {
		return "", err
	}
	if err = a.checkpointFile(name, head, pending); err != nil {
		return "", err
	}
	return str(head, "sha256"), nil
}
