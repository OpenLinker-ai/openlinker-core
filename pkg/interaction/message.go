package interaction

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const maxMessageBytes = 65536

func Decode(r io.Reader, dst any) error {
	data, err := io.ReadAll(io.LimitReader(r, maxMessageBytes+1))
	if err != nil || len(data) > maxMessageBytes || !utf8.Valid(data) {
		return ErrInvalid
	}
	tokens := json.NewDecoder(bytes.NewReader(data))
	tokens.UseNumber()
	if !checkValue(tokens, reflect.TypeOf(dst), 0) {
		return ErrInvalid
	}
	if _, err = tokens.Token(); err != io.EOF {
		return ErrInvalid
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if dec.Decode(dst) != nil {
		return ErrInvalid
	}
	return nil
}

func fieldType(typ reflect.Type, key string) reflect.Type {
	if typ == nil || typ.Kind() != reflect.Struct {
		return nil
	}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.Anonymous {
			if child := fieldType(field.Type, key); child != nil {
				return child
			}
		}
		if tag, _, _ := strings.Cut(field.Tag.Get("json"), ","); tag != "" && tag != "-" && tag == key {
			return field.Type
		}
	}
	return nil
}

func checkValue(dec *json.Decoder, typ reflect.Type, depth int) bool {
	if depth > 32 {
		return false
	}
	if typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	if tok == nil {
		return typ == nil
	}
	if str, ok := tok.(string); ok {
		return !strings.ContainsRune(str, 0)
	}
	if tok != json.Delim('{') && tok != json.Delim('[') {
		return true
	}
	object := tok == json.Delim('{')
	schema := typ != nil && typ.Kind() == reflect.Struct
	seen := make(map[string]struct{})
	for dec.More() {
		var child reflect.Type
		if object {
			k, err := dec.Token()
			key, ok := k.(string)
			if err != nil || !ok || strings.ContainsRune(key, 0) {
				return false
			}
			if _, exists := seen[key]; exists {
				return false
			}
			seen[key] = struct{}{}
			if schema {
				child = fieldType(typ, key)
				if child == nil {
					return false
				}
			}
		}
		if !checkValue(dec, child, depth+1) {
			return false
		}
	}
	if typ == reflect.TypeOf(Policy{}) {
		if _, ok := seen["enabled"]; !ok {
			return false
		}
		if _, ok := seen["version"]; !ok {
			return false
		}
	}
	if typ == reflect.TypeOf(Rule{}) {
		if _, ok := seen["question"]; !ok {
			return false
		}
	}
	_, err = dec.Token()
	return err == nil
}

type Request struct {
	Kind          string         `json:"kind"`
	Tool          string         `json:"tool"`
	Environment   string         `json:"environment"`
	Prompt        string         `json:"prompt,omitempty"`
	Arguments     map[string]any `json:"arguments"`
	TargetAgentID string         `json:"target_agent_id,omitempty"`
	BindingID     string         `json:"binding_id,omitempty"`
	BindingDigest string         `json:"binding_digest,omitempty"`
	CallKey       string         `json:"call_key,omitempty"`
}

type Message struct {
	Action          string    `json:"action"`
	AttemptIdentity Identity  `json:"attempt_identity"`
	RequestID       uuid.UUID `json:"request_id"`
	PolicyVersion   int64     `json:"policy_version"`
	RemainingMS     int64     `json:"remaining_ms,omitempty"`
	Request         *Request  `json:"request,omitempty"`
	ArgsBinding     string    `json:"args_binding,omitempty"`
}

type Origin struct {
	CredentialID uuid.UUID
	AttachmentID uuid.UUID
}

type Reply struct {
	RequestID   uuid.UUID `json:"request_id"`
	ArgsBinding string    `json:"args_binding"`
	Deadline    time.Time `json:"deadline"`
	Status      string    `json:"status"`
	Decision    string    `json:"decision,omitempty"`
	Answer      string    `json:"answer,omitempty"`
}

type Answer struct {
	Decision      string `json:"decision"`
	Answer        string `json:"answer,omitempty"`
	ArgsBinding   string `json:"args_binding"`
	PolicyVersion int64  `json:"policy_version"`
}

func (a Answer) validFor(kind string) bool {
	switch a.Decision {
	case "deny":
		return a.Answer == ""
	case "approve":
		return kind == "approval" && a.Answer == ""
	case "answer":
		return kind == "question" && strings.TrimSpace(a.Answer) != "" && len(a.Answer) <= 8192
	}
	return false
}

func hexDigest(d string) bool {
	if len(d) != 64 || d != strings.ToLower(d) {
		return false
	}
	_, err := hex.DecodeString(d)
	return err == nil
}

func validUUID(id string) bool {
	parsed, err := uuid.Parse(id)
	return err == nil && parsed != uuid.Nil && parsed.String() == id
}

func (r Request) valid() bool {
	bound := r.TargetAgentID != "" || r.BindingID != "" || r.BindingDigest != "" || r.CallKey != ""
	if r.Kind == "question" {
		return !bound && r.Environment == "sandbox" && r.Tool == "ask_user" && r.Arguments == nil && strings.TrimSpace(r.Prompt) != "" && len(r.Prompt) <= 8192
	}
	if r.Kind != "approval" || r.Prompt != "" || r.Arguments == nil || len(r.Tool) > 128 || r.Tool == "ask_user" || r.Tool == "" || strings.ContainsAny(r.Tool, "\t\r\n ") {
		return false
	}
	if r.Environment == "sandbox" {
		return !bound
	}
	return r.Environment == "owner_credentials" && validUUID(r.TargetAgentID) && validUUID(r.BindingID) && hexDigest(r.BindingDigest) &&
		len(r.CallKey) > 0 && len(r.CallKey) <= 200 && strings.TrimSpace(r.CallKey) == r.CallKey
}

func (m Message) valid() bool {
	id := m.AttemptIdentity
	if m.RequestID == uuid.Nil || m.PolicyVersion < 1 || id.RunID == uuid.Nil || id.AttemptID == uuid.Nil || id.FencingToken < 1 || id.LeaseID == uuid.Nil || id.WorkerID == "" ||
		id.NodeID == uuid.Nil || id.AgentID == uuid.Nil || id.RuntimeSessionID == uuid.Nil {
		return false
	}
	switch m.Action {
	case "submit":
		return m.Request != nil && m.Request.valid() && m.ArgsBinding == ""
	case "ack", "wait", "abandon":
		return m.Request == nil && hexDigest(m.ArgsBinding) && m.RemainingMS == 0
	}
	return false
}

func binding(id Identity, requestID, actor, credential, owner uuid.UUID, version int64, request Request) (string, error) {
	raw, err := json.Marshal([]any{"interaction.v1", id, requestID, actor, credential, owner, version, request})
	if err != nil {
		return "", ErrInvalid
	}
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:]), nil
}
