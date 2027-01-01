package runtime

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

const artifactDeltaType = "run.artifact.delta"

type artifactInput struct {
	key, name, text, reason string
	append, last            bool
	digest, fingerprint     [sha256.Size]byte
}

func artifactStableKey(raw map[string]any) string {
	var key string
	for _, alias := range []string{"artifact_id", "source_artifact_id", "id"} {
		value, exists := raw[alias]
		if !exists {
			continue
		}
		s, ok := value.(string)
		if !ok || s == "" || s == "default" || strings.TrimSpace(s) != s || !utf8.ValidString(s) ||
			utf8.RuneCountInString(s) > 200 || strings.ContainsRune(s, 0) || key != "" && key != s {
			return ""
		}
		key = s
	}
	return key
}

func explicitTextArtifact(raw map[string]any) bool {
	t, first := raw["artifact_type"]
	u, second := raw["type"]
	return (first || second) && (!first || t == "text") && (!second || u == "text")
}

func pureArtifactParts(raw any) (string, bool) {
	parts, ok := raw.([]any)
	if !ok || len(parts) == 0 {
		return "", false
	}
	var b strings.Builder
	for _, part := range parts {
		switch v := part.(type) {
		case string:
			b.WriteString(v)
		case map[string]any:
			s, ok := v["text"].(string)
			if !ok || !(len(v) == 1 || len(v) == 2 && v["type"] == "text") {
				return "", false
			}
			b.WriteString(s)
		default:
			return "", false
		}
	}
	return b.String(), true
}

func artifactBody(raw map[string]any, stream bool) (string, string) {
	var body string
	found := false
	for _, field := range []string{"content", "text", "parts"} {
		value, exists := raw[field]
		if !exists {
			continue
		}
		s, ok := value.(string)
		if field == "content" {
			if v, object := value.(map[string]any); object && len(v) == 1 {
				s, ok = v["text"].(string)
			}
		}
		if field == "parts" {
			if !stream {
				return "", "invalid_shape"
			}
			s, ok = pureArtifactParts(value)
		}
		if !ok || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			return "", "invalid_shape"
		}
		if len(s) > MaxRuntimeEventPayloadBytes {
			return "", "too_large"
		}
		if found && s != body {
			return "", "conflict"
		}
		found, body = true, s
	}
	if !found {
		return "", "invalid_shape"
	}
	return body, "ok"
}

func validateArtifactShape(raw map[string]any, stream bool) string {
	if _, bad := raw["visibility"].(invalidArtifactVisibility); bad {
		return "invalid_shape"
	}
	if !explicitTextArtifact(raw) {
		return "invalid_shape"
	}
	if raw["visibility"] != "shared" {
		return "not_shared"
	}
	var partsSHA string
	for key, value := range raw {
		switch key {
		case "artifact_type", "type", "artifact_id", "source_artifact_id", "id", "visibility", "text", "content":
		case "title":
			if s, ok := value.(string); !ok || !utf8.ValidString(s) || utf8.RuneCountInString(s) > 200 {
				return "invalid_shape"
			}
		case "complete":
			if stream || value != true {
				return "missing_tail"
			}
		case "append", "last_chunk":
			if _, ok := value.(bool); !ok || !stream {
				return "invalid_shape"
			}
		case "parts":
			if !stream {
				return "invalid_shape"
			}
		case "parts_sha256", "partsSha256", "chunk_sha256", "chunkSha256", "chunk_parts_sha256", "chunkPartsSha256":
			s, ok := value.(string)
			if !stream || !ok || normalizeSHA256(s) == "" {
				return "invalid_shape"
			}
			if partsSHA == "" {
				parts, err := json.Marshal(artifactDeltaPartsFromPayload(raw))
				if err != nil {
					return "invalid_shape"
				}
				partsSHA = sha256Hex(parts)
			}
			if normalizeSHA256(s) != partsSHA {
				return "conflict"
			}
		default:
			return "invalid_shape"
		}
	}
	return "ok"
}

func parseArtifactInput(raw map[string]any, name string, stream bool) artifactInput {
	x := artifactInput{
		key: artifactStableKey(raw), name: normalizeArtifactTitle(coalesceArtifactString(raw, "title", name)),
		append: stream, last: !stream,
	}
	if stream {
		if v, ok := raw["append"].(bool); ok {
			x.append = v
		}
		x.last, _ = raw["last_chunk"].(bool)
	}
	canonical, err := CanonicalizeRFC8785(raw)
	x.fingerprint = sha256.Sum256(canonical)
	x.reason = validateArtifactShape(raw, stream)
	if err != nil {
		x.reason = "invalid_shape"
	} else if x.key == "" {
		x.reason = "missing_id"
	} else if x.reason == "ok" {
		x.text, x.reason = artifactBody(raw, stream)
	}
	x.digest = sha256.Sum256([]byte(x.text))
	return x
}

func artifactItems(output map[string]any) []any {
	if items, ok := output["artifacts"].([]any); ok && len(items) > 0 {
		return items
	}
	if item, ok := output["artifact"].(map[string]any); ok {
		return []any{item}
	}
	return nil
}

func distinctArtifactOutput(output map[string]any) map[string]any {
	items, ok := output["artifacts"].([]any)
	if !ok || len(items) < 2 {
		return output
	}
	seen := make(map[string]bool, len(items))
	unique := make([]any, 0, len(items))
	for _, v := range items {
		if raw, ok := v.(map[string]any); ok {
			key := artifactDraftFromMap(raw, "").SourceArtifactID
			if key != "" && seen[key] {
				continue
			}
			seen[key] = true
		}
		unique = append(unique, v)
	}
	if len(unique) == len(items) {
		return output
	}
	return map[string]any{"artifacts": unique}
}
