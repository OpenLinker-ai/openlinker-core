package collaboration

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"golang.org/x/text/unicode/norm"
)

type M = map[string]any

const (
	maxJSON    = 256 * 1024
	maxInput   = 240 * 1024
	maxInteger = 1<<53 - 1
)

var datePattern = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$`)
var opaquePattern = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.:-]{0,511}$`)

func id() string { return uuid.NewString() }
func isID(v string) bool {
	if len(v) != 36 {
		return false
	}
	u, e := uuid.Parse(v)
	return e == nil && u != uuid.Nil && u.String() == v
}
func str(m M, key string) string { s, _ := m[key].(string); return s }
func num(m M, key string) int64 {
	switch v := m[key].(type) {
	case int:
		return int64(v)
	case int64:
		return v
	case int32:
		return int64(v)
	case float64:
		if math.Trunc(v) == v && v >= -maxInteger && v <= maxInteger {
			return int64(v)
		}
	case json.Number:
		if n, e := v.Int64(); e == nil {
			return n
		}
	}
	return -1
}
func obj(m M, key string) M { v, _ := m[key].(M); return v }
func list(m M, key string) []any {
	switch a := m[key].(type) {
	case []any:
		return a
	case []M:
		out := make([]any, len(a))
		for ix, x := range a {
			out[ix] = x
		}
		return out
	case []string:
		out := make([]any, len(a))
		for ix, x := range a {
			out[ix] = x
		}
		return out
	}
	return nil
}
func exact(m M, keys ...string) bool {
	if m == nil || len(m) != len(keys) {
		return false
	}
	for _, key := range keys {
		if _, ok := m[key]; !ok {
			return false
		}
	}
	return true
}
func validText(s string, max int) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && utf8.RuneCountInString(s) <= max && safeRunes(s)
}
func safeRunes(s string) bool {
	for _, r := range s {
		if r < 32 && r != '\t' && r != '\n' && r != '\r' || r == 127 || r >= 0x80 && r <= 0x9f {
			return false
		}
	}
	return true
}
func canonical(v any) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil
	}
	return bytes.TrimSuffix(b.Bytes(), []byte{'\n'})
}
func validEscapes(buf []byte) bool {
	for i := 0; i < len(buf); i++ {
		if buf[i] != '\\' {
			continue
		}
		i++
		if i >= len(buf) {
			return false
		}
		if buf[i] != 'u' {
			continue
		}
		if i+4 >= len(buf) {
			return false
		}
		u, e := strconv.ParseUint(string(buf[i+1:i+5]), 16, 16)
		if e != nil || u >= 0xdc00 && u <= 0xdfff {
			return false
		}
		i += 4
		if u < 0xd800 || u > 0xdbff {
			continue
		}
		if i+6 >= len(buf) || buf[i+1] != '\\' || buf[i+2] != 'u' {
			return false
		}
		v, e := strconv.ParseUint(string(buf[i+3:i+7]), 16, 16)
		if e != nil || v < 0xdc00 || v > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}

func decodeObject(raw []byte) (M, error) {
	return decodeBoundedObject(raw, maxJSON, false)
}

func decodeNextObject(raw []byte) (M, error) {
	return decodeBoundedObject(raw, 1<<20, true)
}

func decodeBoundedObject(raw []byte, maximum int, verbatim bool) (M, error) {
	if len(raw) > maximum {
		return nil, fail(413, "too_large")
	}
	if !utf8.Valid(raw) || !validEscapes(raw) {
		return nil, fail(400, "invalid_json")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	v, err := decodeJSONField(d, 0, "", verbatim)
	if err != nil {
		return nil, err
	}
	m, ok := v.(M)
	if !ok {
		return nil, fail(400, "invalid_json")
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, fail(400, "invalid_json")
	}
	return m, nil
}

func decodeValue(d *json.Decoder, depth int, field string) (any, error) {
	return decodeJSONField(d, depth, field, false)
}
func decodeJSONField(d *json.Decoder, depth int, field string, verbatim bool) (any, error) {
	if depth > 64 {
		return nil, fail(400, "invalid_json")
	}
	token, e := d.Token()
	if e != nil {
		return nil, fail(400, "invalid_json")
	}
	switch v := token.(type) {
	case json.Delim:
		switch v {
		case '{':
			m := M{}
			for d.More() {
				tok, err := d.Token()
				k, ok := tok.(string)
				if err != nil || !ok || k == "" || !safeRunes(k) {
					return nil, fail(400, "invalid_json")
				}
				if _, exists := m[k]; exists {
					return nil, fail(400, "duplicate_field")
				}
				val, err := decodeJSONField(d, depth+1, k, verbatim)
				if err != nil {
					return nil, err
				}
				m[k] = val
			}
			if end, err := d.Token(); err != nil || end != json.Delim('}') {
				return nil, fail(400, "invalid_json")
			}
			return m, nil
		case '[':
			a := []any{}
			for d.More() {
				if verbatim && len(a) >= 1024 {
					return nil, fail(400, "invalid_array")
				}
				x, err := decodeJSONField(d, depth+1, field, verbatim)
				if err != nil {
					return nil, err
				}
				a = append(a, x)
			}
			if end, err := d.Token(); err != nil || end != json.Delim(']') {
				return nil, fail(400, "invalid_json")
			}
			return a, nil
		}
	case string:
		if !safeRunes(v) {
			return nil, fail(400, "invalid_text")
		}
		if verbatim || strings.HasSuffix(field, "_id") || strings.HasSuffix(field, "_term") || strings.HasSuffix(field, "_ref") && field != "external_ref" && field != "evidence_ref" || field == "token" || field == "check_code" || field == "key" || field == "condition" {
			return v, nil
		}
		return norm.NFC.String(strings.ReplaceAll(strings.ReplaceAll(v, "\r\n", "\n"), "\r", "\n")), nil
	case json.Number:
		n, err := v.Int64()
		if err != nil || n > maxInteger || n < -maxInteger || v.String() == "-0" {
			return nil, fail(400, "invalid_number")
		}
		return v, nil
	case bool, nil:
		return token, nil
	}
	return nil, fail(400, "invalid_json")
}

func dueTime(value, zone string) (time.Time, error) {
	bad := fail(422, "invalid_due_at")
	if zone == "" || zone == "Local" || !datePattern.MatchString(value) || strings.HasSuffix(value, "-00:00") {
		return time.Time{}, bad
	}
	t, e := time.Parse(time.RFC3339Nano, value)
	if e != nil || t.Year() < 1 {
		return time.Time{}, bad
	}
	loc, e := time.LoadLocation(zone)
	if e != nil {
		return time.Time{}, bad
	}
	_, offset := t.Zone()
	_, actual := t.In(loc).Zone()
	if actual != offset {
		return time.Time{}, bad
	}
	return t.UTC(), nil
}

func conditionOK(prefix, s string) bool {
	if prefix == "" {
		return s == ""
	}
	if len(s) < 2 || !strings.HasPrefix(s, prefix) {
		return false
	}
	value := s[len(prefix):]
	n, err := strconv.ParseUint(value, 10, 53)
	return err == nil && strconv.FormatUint(n, 10) == value && (prefix != "J" || n > 0)
}
