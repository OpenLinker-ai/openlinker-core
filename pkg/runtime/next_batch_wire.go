package runtime

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	RuntimeNativeIsolationFeature = "native_isolation.v1"
	RuntimeNativeBindingPrefix    = "native_binding.v1."
	batchFeature                  = "delegation_batch.v1"
	joinFeature                   = "delegation_join_pending.v1"
	batchReadonlyFeature          = "delegation_readonly.v1"
	batchParentFeature            = "delegation_parent.v1"
	batchBodyLimit                = 1 << 20
	batchMaxCursor                = 9007199254740991
)

var (
	errBatchDenied   = errors.New("delegation no longer available")
	errBatchNotFound = errors.New("delegation unavailable")
	errBatchExpired  = errors.New("delegation expired")
	errBatchLimit    = errors.New("delegation budget unavailable")
	batchSlotName    = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)
)

func NativeIsolationBinding(features []string) (string, bool) {
	var proof string
	var isolated bool
	for _, feature := range features {
		reserved := strings.ToLower(strings.TrimSpace(feature))
		switch {
		case strings.HasPrefix(reserved, "native_isolation"):
			if isolated || feature != RuntimeNativeIsolationFeature {
				return "", false
			}
			isolated = true
		case strings.HasPrefix(reserved, "native_binding"):
			value, ok := strings.CutPrefix(feature, RuntimeNativeBindingPrefix)
			if !ok || proof != "" || !validSHA256Hex(value) || strings.Trim(value, "0") == "" {
				return "", false
			}
			proof = feature
		}
	}
	if !isolated || proof == "" {
		return "", false
	}
	return proof, true
}

func nativeIsolationCapable(features []string) bool {
	_, ok := NativeIsolationBinding(features)
	return ok
}

func runtimeGenerationFeatures(digest string, features []string) []string {
	if digest == RuntimeContractDigest {
		return features
	}
	return slices.DeleteFunc(slices.Clone(features), func(feature string) bool {
		switch feature {
		case "fresh_session.v1", "readonly_input.v1", batchFeature, joinFeature, batchParentFeature, batchReadonlyFeature, RuntimeNativeIsolationFeature:
			return true
		}
		return strings.HasPrefix(feature, RuntimeNativeBindingPrefix)
	})
}

func batchCapable(features []string, child bool) bool {
	return slices.Contains(features, RuntimeDelegatedRunReadFeature) && slices.Contains(features, batchFeature) &&
		slices.Contains(features, joinFeature) && ((child && slices.Contains(features, batchReadonlyFeature) && nativeIsolationCapable(features)) ||
		(!child && (!slices.Contains(features, batchReadonlyFeature) || slices.Contains(features, batchParentFeature))))
}

func negotiatedRuntimeFeatures(required, offered []string) []string {
	result := slices.Clone(required)
	if art := artifactTextFeature(offered); art != "" {
		result = append(result, art)
	}
	binding, isolated := NativeIsolationBinding(offered)
	fresh := isolated && slices.Contains(offered, "fresh_session.v1")
	child := batchCapable(offered, true)
	if fresh || child {
		result = append(result, RuntimeNativeIsolationFeature, binding)
	}
	if fresh {
		result = append(result, "fresh_session.v1")
		if slices.Contains(offered, "readonly_input.v1") {
			result = append(result, "readonly_input.v1")
		}
	}
	if slices.Contains(offered, RuntimeDelegatedRunReadFeature) {
		result = append(result, RuntimeDelegatedRunReadFeature)
	}
	if batchCapable(offered, false) || child {
		result = append(result, batchFeature, joinFeature)
		if child {
			result = append(result, batchReadonlyFeature)
		}
		if slices.Contains(offered, batchParentFeature) {
			result = append(result, batchParentFeature)
		}
	}
	return result
}

type batchInput struct {
	Message string `json:"message"`
}

func (i batchInput) valid(max int) bool {
	return strings.TrimSpace(i.Message) != "" && !strings.ContainsRune(i.Message, 0) && utf8.RuneCountInString(i.Message) <= max
}
func (i batchInput) value() map[string]any { return map[string]any{"message": i.Message} }

type batchLaunchInput struct {
	AgentID uuid.UUID  `json:"agent_id"`
	Input   batchInput `json:"input"`
}

type batchChild struct {
	Slot   string     `json:"slot"`
	Target uuid.UUID  `json:"target_ref"`
	Input  batchInput `json:"input"`
}
type batchPlanSlot struct {
	batchChild
	Cost int64 `json:"cost_cap"`
}
type batchPlan struct {
	Intent   uuid.UUID        `json:"launch_intent"`
	Launch   batchLaunchInput `json:"launch_input"`
	Join     string           `json:"join"`
	Min      int              `json:"min_parallel"`
	Max      int              `json:"max_parallel"`
	Start    string           `json:"start_by"`
	Finish   string           `json:"finish_by"`
	Cost     int64            `json:"cost_cap"`
	Children []batchPlanSlot  `json:"children"`
}

type batchApproval struct {
	Preview uuid.UUID `json:"preview_ref"`
	Plan    batchPlan `json:"plan"`
}
type batchLaunch struct {
	Intent uuid.UUID        `json:"launch_intent"`
	Ref    uuid.UUID        `json:"authorization_ref"`
	Launch batchLaunchInput `json:"launch_input"`
}
type batchMachineRequest struct {
	Identity AttemptIdentity `json:"attempt_identity"`
	Action   string          `json:"action"`
	Request  json.RawMessage `json:"request"`
}
type batchSubmission struct {
	Key      string       `json:"request_key"`
	Min      int          `json:"min_parallel"`
	Max      int          `json:"max_parallel"`
	Join     string       `json:"join"`
	Children []batchChild `json:"children"`
}
type batchCursor struct {
	Ref   uuid.UUID `json:"batch_ref"`
	After int64     `json:"after_seq"`
}
type batchWait struct {
	batchCursor
	Timeout int `json:"timeout_ms"`
}

func (p batchPlan) submission() batchSubmission {
	req := batchSubmission{Min: p.Min, Max: p.Max, Join: p.Join}
	for _, c := range p.Children {
		req.Children = append(req.Children, c.batchChild)
	}
	return req
}
func (r batchSubmission) valid() bool {
	if r.Join != "all" || len(r.Children) < 2 || len(r.Children) > 4 || r.Min < 1 || r.Max < r.Min || r.Max > len(r.Children) {
		return false
	}
	slots := map[string]bool{}
	targets := map[uuid.UUID]bool{}
	for _, c := range r.Children {
		if !batchSlotName.MatchString(c.Slot) || slots[c.Slot] || c.Target == uuid.Nil || targets[c.Target] || !c.Input.valid(4000) {
			return false
		}
		slots[c.Slot] = true
		targets[c.Target] = true
	}
	return true
}
func (p batchPlan) bounds(now time.Time) (time.Time, time.Time, error) {
	start, e1 := time.Parse(time.RFC3339Nano, p.Start)
	finish, e2 := time.Parse(time.RFC3339Nano, p.Finish)
	if e1 != nil || e2 != nil || !strings.HasSuffix(p.Start, "Z") || !strings.HasSuffix(p.Finish, "Z") ||
		!start.After(now) || !finish.After(start) || finish.After(now.Add(24*time.Hour)) ||
		p.Intent == uuid.Nil || p.Launch.AgentID == uuid.Nil || !p.Launch.Input.valid(32000) || !p.submission().valid() {
		return time.Time{}, time.Time{}, errBatchDenied
	}
	var cost int64
	for _, c := range p.Children {
		if c.Target == p.Launch.AgentID || c.Cost < 1 || c.Cost > 1000000000 {
			return time.Time{}, time.Time{}, errBatchDenied
		}
		cost += c.Cost
	}
	if p.Cost != cost {
		return time.Time{}, time.Time{}, errBatchDenied
	}
	return start, finish, nil
}

func (s *Service) batchDigest(purpose string, value any) []byte {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	digest := hmac.New(sha256.New, []byte(s.cfg.EffectiveRuntimeMasterSecret()))
	digest.Write([]byte("openlinker.runtime.delegation.v1\x00" + purpose + "\x00"))
	digest.Write(encoded)
	return digest.Sum(nil)
}

func batchReadBody(r *http.Request, v any) bool {
	if len(r.Header.Values("Content-Type")) != 1 || r.ContentLength > batchBodyLimit {
		return false
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, batchBodyLimit+1))
	return err == nil && len(raw) <= batchBodyLimit && batchDecode(raw, v)
}

func batchDecode(raw []byte, v any) bool {
	if !utf8.Valid(raw) || decodeRuntimeJSON(raw, v) != nil {
		return false
	}
	encoded, err := json.Marshal(v)
	if err != nil {
		return false
	}
	var received, canonical any
	a, b := json.NewDecoder(bytes.NewReader(raw)), json.NewDecoder(bytes.NewReader(encoded))
	a.UseNumber()
	b.UseNumber()
	if a.Decode(&received) != nil || b.Decode(&canonical) != nil || !reflect.DeepEqual(received, canonical) {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return batchUniqueFields(dec, 0)
}

func batchUniqueFields(dec *json.Decoder, depth int) bool {
	if depth > 12 {
		return false
	}
	token, err := dec.Token()
	if err != nil || token == nil {
		return false
	}
	if token != json.Delim('{') && token != json.Delim('[') {
		return true
	}
	keys := map[string]bool{}
	for dec.More() {
		if token == json.Delim('{') {
			k, err := dec.Token()
			key, ok := k.(string)
			if err != nil || !ok || keys[key] {
				return false
			}
			keys[key] = true
		}
		if !batchUniqueFields(dec, depth+1) {
			return false
		}
	}
	_, err = dec.Token()
	return err == nil
}

func batchUUID(v string) (uuid.UUID, bool) {
	id, err := uuid.Parse(v)
	return id, err == nil && id != uuid.Nil && id.String() == v
}
