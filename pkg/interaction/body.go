package interaction

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"strings"
)

type storedRequest struct {
	Request
	Forms map[int]string `json:"_number_forms,omitempty"`
}

func walkNumbers(v any, visit func(json.Number) json.Number) any {
	switch x := v.(type) {
	case json.Number:
		return visit(x)
	case map[string]any:
		for _, key := range slices.Sorted(maps.Keys(x)) {
			child := walkNumbers(x[key], visit)
			if n, ok := child.(json.Number); ok && n != x[key] {
				x[key] = n
			}
		}
	case []any:
		for i, value := range x {
			child := walkNumbers(value, visit)
			if n, ok := child.(json.Number); ok && n != value {
				x[i] = n
			}
		}
	}
	return v
}

func storedBody(r Request) storedRequest {
	body := storedRequest{Request: r}
	index := 0
	walkNumbers(r.Arguments, func(number json.Number) json.Number {
		value := number.String()
		if strings.ContainsAny(value, "Ee") || strings.HasPrefix(value, "-0") && strings.Trim(value[1:], "0.") == "" {
			if body.Forms == nil {
				body.Forms = make(map[int]string)
			}
			body.Forms[index] = value
		}
		index++
		return number
	})
	return body
}

func (i *record) loadBody(raw []byte) error {
	var body storedRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&body); err != nil {
		return err
	}
	i.body = body.Request
	if len(body.Forms) > 0 {
		index := 0
		walkNumbers(i.body.Arguments, func(number json.Number) json.Number {
			if form, ok := body.Forms[index]; ok {
				number = json.Number(form)
				delete(body.Forms, index)
			}
			index++
			return number
		})
		if len(body.Forms) != 0 {
			return ErrStale
		}
	}
	return nil
}
