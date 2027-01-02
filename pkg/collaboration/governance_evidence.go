package collaboration

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type governanceKey struct {
	role string
	key  ed25519.PublicKey
}

type governanceStore struct {
	root                  *os.Root
	deployment, system    string
	incarnation, timeline int64
	keys                  map[string]governanceKey
}

var errGovernanceEvidence = errors.New("unavailable governance evidence")

func governanceBytes(s string, limit int) ([]byte, bool) {
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	return b, err == nil && len(b) > 0 && len(b) <= limit && base64.StdEncoding.EncodeToString(b) == s
}

func governanceSHA(raw []byte) string {
	v := sha256.Sum256(raw)
	return hex.EncodeToString(v[:])
}

func governanceHash(s string) bool {
	if len(s) != 64 || s == strings.Repeat("0", 64) {
		return false
	}
	b, err := hex.DecodeString(s)
	return err == nil && hex.EncodeToString(b) == s
}

func openGovernanceStore(dir string) (*governanceStore, error) {
	if !filepath.IsAbs(dir) {
		return nil, errGovernanceEvidence
	}
	info, err := os.Lstat(filepath.Clean(dir))
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errGovernanceEvidence
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	store := &governanceStore{root: root, keys: map[string]governanceKey{}}
	if e := store.loadPolicy(); e != nil {
		_ = root.Close()
		return nil, e
	}
	return store, nil
}

func (s *governanceStore) loadPolicy() error {
	policy, err := s.read("trust.json")
	if err != nil || !exact(policy, "deployment", "incarnation", "system_identifier", "timeline", "keys") {
		return errGovernanceEvidence
	}
	s.deployment, s.system = str(policy, "deployment"), str(policy, "system_identifier")
	s.incarnation, s.timeline = num(policy, "incarnation"), num(policy, "timeline")
	system, err := strconv.ParseUint(s.system, 10, 64)
	if !isID(s.deployment) || s.incarnation < 1 || s.timeline < 1 || err != nil || system == 0 || strconv.FormatUint(system, 10) != s.system {
		return errGovernanceEvidence
	}
	seen := map[string]bool{}
	for _, entry := range list(policy, "keys") {
		m, ok := entry.(M)
		if !ok || !exact(m, "key_id", "role", "ed25519") {
			return errGovernanceEvidence
		}
		keyID, role, encoded := str(m, "key_id"), str(m, "role"), str(m, "ed25519")
		key, valid := governanceBytes(encoded, ed25519.PublicKeySize)
		if !isID(keyID) || s.keys[keyID].key != nil || !valid || len(key) != ed25519.PublicKeySize || seen[encoded] {
			return errGovernanceEvidence
		}
		switch role {
		case "governance", "recovery", "reviewer":
		default:
			return errGovernanceEvidence
		}
		s.keys[keyID] = governanceKey{role: role, key: key}
		seen[encoded] = true
	}
	if len(s.keys) < 2 {
		return errGovernanceEvidence
	}
	return nil
}

func (s *governanceStore) read(name string) (M, error) {
	linkInfo, err := s.root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !linkInfo.Mode().IsRegular() || linkInfo.Mode().Perm()&0077 != 0 || linkInfo.Size() > maxJSON {
		return nil, errGovernanceEvidence
	}
	f, err := s.root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !os.SameFile(linkInfo, info) {
		return nil, errGovernanceEvidence
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxJSON+1))
	if err != nil {
		return nil, err
	}
	return decodeObject(raw)
}

func (s *governanceStore) sync() error {
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (s *governanceStore) record(name string, record M) error {
	raw := canonical(record)
	if len(raw) == 0 || len(raw) > maxJSON {
		return fail(503, "evidence_unavailable")
	}
	f, err := s.root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fail(503, "evidence_unavailable")
	}
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err != nil || closeErr != nil || s.sync() != nil {
		return fail(503, "evidence_unavailable")
	}
	return nil
}

func (s *governanceStore) loadAnchor(c *command) (M, error) {
	m, err := s.read("anchor.json")
	if errors.Is(err, os.ErrNotExist) {
		entries, e := fsGovernanceNames(s.root)
		if e != nil {
			return nil, e
		}
		for _, name := range entries {
			if strings.HasPrefix(name, "restore-") || strings.HasPrefix(name, ".anchor-") {
				return nil, errGovernanceEvidence
			}
		}
		return M{"deployment": s.deployment, "incarnation": s.incarnation, "timeline": s.timeline, "phase": "released"}, nil
	}
	if err != nil || !exact(m, "value", "binding") {
		return nil, errGovernanceEvidence
	}
	v := obj(m, "value")
	if !hmac.Equal([]byte(str(m, "binding")), []byte(c.digest("admin-anchor-v1", v))) ||
		str(v, "deployment") != s.deployment || num(v, "incarnation") < s.incarnation || num(v, "timeline") < s.timeline {
		return nil, errGovernanceEvidence
	}
	incarnation := num(v, "incarnation")
	for _, action := range []string{"restore-begin", "restore-finish"} {
		if _, e := s.root.Lstat(governanceRecordName(action, incarnation+1)); !errors.Is(e, os.ErrNotExist) {
			return nil, errGovernanceEvidence
		}
	}
	switch str(v, "phase") {
	case "isolated":
		if !isID(str(v, "isolation_ref")) {
			return nil, errGovernanceEvidence
		}
	case "cleaned", "released":
		for _, action := range []string{"restore-begin", "restore-finish"} {
			if action == "restore-finish" && str(v, "phase") == "cleaned" {
				if _, e := s.root.Lstat(governanceRecordName(action, incarnation)); !errors.Is(e, os.ErrNotExist) {
					return nil, errGovernanceEvidence
				}
				continue
			}
			entry, e := s.read(governanceRecordName(action, num(v, "incarnation")))
			if e != nil || !hmac.Equal([]byte(str(v, action)), []byte(c.digest("admin-record-v1", entry))) {
				return nil, errGovernanceEvidence
			}
		}
	default:
		return nil, errGovernanceEvidence
	}
	return v, nil
}

func fsGovernanceNames(root *os.Root) ([]string, error) {
	f, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.Readdirnames(-1)
}

func governanceRecordName(action string, incarnation int64) string {
	return action + "-" + strconv.FormatInt(incarnation, 10) + ".json"
}

func (a *governanceSession) saveAnchor(value M) error {
	name := ".anchor-" + id()
	value["deployment"] = a.deployment
	if err := a.store.record(name, M{"value": value, "binding": a.digest("admin-anchor-v1", value)}); err != nil {
		return err
	}
	if err := a.store.root.Rename(name, "anchor.json"); err != nil || a.store.sync() != nil {
		return fail(503, "evidence_unavailable")
	}
	return nil
}

type governanceApproval struct {
	caseRef, digest  string
	reviewer         string
	scope, statement M
}

func governanceWindow(m M, now time.Time) bool {
	issued, expires := str(m, "issued_at"), str(m, "expires_at")
	start, e := time.Parse(time.RFC3339Nano, issued)
	end, e2 := time.Parse(time.RFC3339Nano, expires)
	return e == nil && e2 == nil && strings.HasSuffix(issued, "Z") && strings.HasSuffix(expires, "Z") &&
		!now.Before(start) && now.Before(end) && end.Sub(start) <= time.Hour
}

func (a *governanceSession) approval(input M, action string) (governanceApproval, error) {
	bad := func() (governanceApproval, error) { return governanceApproval{}, fail(403, "evidence_rejected") }
	if !exact(input, "statement", "approvals") || len(list(input, "approvals")) != 2 {
		return bad()
	}
	raw, ok := governanceBytes(str(input, "statement"), 32768)
	if !ok {
		return bad()
	}
	roles := map[string]bool{}
	reviewer := ""
	for _, v := range list(input, "approvals") {
		claim, ok := v.(M)
		if !ok || !exact(claim, "key_id", "signature") {
			return bad()
		}
		key, known := a.store.keys[str(claim, "key_id")]
		sig, valid := governanceBytes(str(claim, "signature"), ed25519.SignatureSize)
		if !known || !valid || !ed25519.Verify(key.key, raw, sig) {
			return bad()
		}
		roles[key.role] = true
		if key.role == "reviewer" {
			reviewer = a.digest("governance-reviewer-v1", str(claim, "key_id"))
		}
	}
	duty := "recovery"
	if action == "close" || action == "roster-approval" || action == "roster-report" || action == "next-mode" || action == "next-member" || action == "next-native" || action == "next-delegation" || action == "next-retire" || action == "next-custody" || action == "next-delegation-stop" {
		duty = "governance"
	}
	if !roles[duty] || !roles["reviewer"] {
		return bad()
	}
	m, err := decodeObject(raw)
	if err != nil || !exact(m, "action", "deployment", "mode_epoch", "incarnation", "case_ref", "scope", "issued_at", "expires_at") ||
		str(m, "action") != action || str(m, "deployment") != a.deployment || num(m, "incarnation") != a.incarnation ||
		num(m, "mode_epoch") != a.modeEpoch || !isID(str(m, "case_ref")) || obj(m, "scope") == nil || !governanceWindow(m, a.now) {
		return bad()
	}
	return governanceApproval{caseRef: str(m, "case_ref"), digest: governanceSHA(raw), scope: obj(m, "scope"), statement: m, reviewer: reviewer}, nil
}
