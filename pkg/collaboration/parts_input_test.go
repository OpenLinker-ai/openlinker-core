package collaboration

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartsInputsAreClosed(t *testing.T) {
	good := M{"field": "summary", "criterion_id": nil, "start": json.Number("0"), "end": json.Number("2")}
	evidence := M{"field": "evidence", "criterion_id": "K1", "start": 1, "end": 3}
	parsed, err := partsParseRanges([]any{good, evidence})
	require.NoError(t, err)
	require.Equal(t, []partsRange{{"summary", "", 0, 2}, {"evidence", "K1", 1, 3}}, parsed)
	for _, field := range []string{"start", "end", "criterion_id", "field"} {
		for _, bad := range []any{true, M{}, []any{}, json.Number("1.23")} {
			entry := M{}
			for k, v := range good {
				entry[k] = v
			}
			entry[field] = bad
			_, err := partsParseRanges([]any{entry})
			require.Error(t, err)
		}
	}
	for _, v := range []any{nil, "", M{}, []any{nil}, []any{M{}}, []any{M{"field": "summary", "start": 1, "end": 2}}, []any{M{"field": "summary", "criterion_id": nil, "start": 1, "end": 2, "text": "copy"}}, []any{M{"field": "evidence", "criterion_id": nil, "start": 1, "end": 2}}} {
		_, err := partsParseRanges(v)
		require.Error(t, err)
	}
	empty, err := partsParseRanges([]any{})
	require.NoError(t, err)
	require.Empty(t, empty)
	for _, tc := range []struct{ sole, disclose, ok bool }{{true, true, true}, {true, false, false}, {false, true, false}, {false, false, false}} {
		input := M{"link_ref": "bound", "ranges": []any{good}, "sole_author": tc.sole, "can_disclose": tc.disclose}
		_, err := partsChildRanges(input, "bound", true)
		require.Equal(t, tc.ok, err == nil)
		_, err = partsChildRanges(input, "wrong", true)
		require.Error(t, err)
		_, err = partsChildRanges(input, "bound", false)
		require.Error(t, err)
		input["coauthors"] = []any{"other"}
		_, err = partsChildRanges(input, "bound", true)
		require.Error(t, err)
	}
	_, err = partsChildRanges(M{"link_ref": "standalone", "ranges": []any{}, "sole_author": false, "can_disclose": false}, "standalone", false)
	require.NoError(t, err)
}

func TestPartsDraftShapeAndCriteria(t *testing.T) {
	criteria := []string{"K7", "K1"}
	raw := M{"summary": "summary", "findings": []any{
		M{"criterion_id": "K7", "result": "met", "evidence": "first", "evidence_ref": nil},
		M{"criterion_id": "K1", "result": "unchecked", "evidence": "second", "evidence_ref": "X"},
	}, "source_ref": nil, "extensions": M{}}
	require.NoError(t, partsValidateDraft(raw, criteria))
	for _, change := range []func(M){
		func(m M) { delete(m, "source_ref") },
		func(m M) { m["summary"] = "  " },
		func(m M) { m["summary"] = strings.Repeat("仓", 4001) },
		func(m M) { m["body"] = "anything" },
		func(m M) { m["extensions"] = M{"assembly": M{}} },
		func(m M) { m["extensions"] = M{"unknown": nil} },
		func(m M) { m["extensions"] = M{"files": []any{M{"file_id": id(), "version": 1, "criterion_id": "K9"}}} },
		func(m M) {
			m["extensions"] = M{"files": []any{M{"file_id": id(), "version": 1, "criterion_id": "K1", "injected": "extra"}}}
		},
		func(m M) { m["findings"] = []any{} },
		func(m M) { list(m, "findings")[0].(M)["criterion_id"] = "K1" },
		func(m M) { list(m, "findings")[0].(M)["evidence_ref"] = true },
		func(m M) { list(m, "findings")[1].(M)["result"] = "accepted" },
		func(m M) { list(m, "findings")[1].(M)["evidence"] = strings.Repeat("a", 2001) },
	} {
		var trial M
		require.NoError(t, json.Unmarshal(canonical(raw), &trial))
		change(trial)
		require.Error(t, partsValidateDraft(trial, criteria))
	}
}
