package collaboration

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"strconv"
	"time"

	"github.com/google/uuid"
)

type deskSignatures struct {
	c      *command
	keys   map[string]hash.Hash
	input  []byte
	prefix int
	sum    [sha256.Size]byte
}

func (s *deskSignatures) begin() []byte {
	if s.prefix == 0 {
		s.keys = make(map[string]hash.Hash)
		s.input = canonical([]any{s.c.actor, s.c.epoch})
		s.prefix = len(s.input)
		s.input[s.prefix-1] = ','
	}
	return s.input[:s.prefix]
}

func (s *deskSignatures) sign(purpose string, fields []byte) []byte {
	mac := s.keys[purpose]
	if mac == nil {
		mac = s.c.digestMAC("desk." + purpose)
		s.keys[purpose] = mac
	} else {
		mac.Reset()
	}
	s.input = append(fields, ']')
	mac.Write(s.input)
	return mac.Sum(s.sum[:0])
}

func appendDeskString(dst []byte, value string) []byte {
	for i := 0; i < len(value); i++ {
		if c := value[i]; c < 0x20 || c > 0x7e || c == '"' || c == '\\' {
			return append(dst, canonical(value)...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, value...)
	return append(dst, '"')
}

func (s *deskSignatures) opaque(purpose string, parts ...any) string {
	input := s.begin()
	if parts == nil {
		input = append(input, "null"...)
	} else {
		input = append(input, '[')
		for i, part := range parts {
			if i != 0 {
				input = append(input, ',')
			}
			switch v := part.(type) {
			case string:
				input = appendDeskString(input, v)
			case int:
				input = strconv.AppendInt(input, int64(v), 10)
			default:
				input = append(input, canonical(v)...)
			}
		}
		input = append(input, ']')
	}
	raw := s.sign(purpose, input)
	value := uuid.UUID(raw[:16])
	value[6] = value[6]&0x0f | 0x40
	value[8] = value[8]&0x3f | 0x80
	return value.String()
}

func deskOpaque(c *command, purpose string, parts ...any) string {
	s := deskSignatures{c: c}
	return s.opaque(purpose, parts...)
}

func appendDeskTime(dst []byte, t time.Time) ([]byte, error) {
	buf, err := t.AppendText(append(dst, '"'))
	if err != nil {
		return nil, err
	}
	return append(buf, '"'), nil
}

func (s *deskSignatures) revision(r *deskRow) (string, error) {
	buf := appendDeskString(s.begin(), r.ref)
	buf = appendDeskString(append(buf, ','), r.Version)
	for _, stamp := range []time.Time{r.Due, r.Hard} {
		var err error
		buf, err = appendDeskTime(append(buf, ','), stamp)
		if err != nil {
			return "", fail(503, "source_unavailable")
		}
	}
	buf = strconv.AppendInt(append(buf, ','), r.preference, 10)
	buf = strconv.AppendInt(append(buf, ','), r.policy, 10)
	buf = appendDeskString(append(buf, ','), r.Role)
	buf = appendDeskString(append(buf, ','), r.Kind)
	buf = append(buf, ',', '[')
	for i, action := range r.Allowed {
		if i != 0 {
			buf = append(buf, ',')
		}
		buf = appendDeskString(buf, action)
	}
	buf = appendDeskString(append(buf, ']', ','), r.Condition)
	buf = appendDeskString(append(buf, ','), r.recipient)
	d := s.sign("revision", buf)
	return "D" + strconv.FormatUint((binary.BigEndian.Uint64(d[:8])>>12)+1, 10), nil
}
