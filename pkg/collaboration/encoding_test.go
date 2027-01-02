package collaboration

import (
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestCommandEncodingRejectsAmbiguity(t *testing.T) {
	for _, raw := range []string{
		`{"x":1,"x":2}`, `{"x":{"a":null,"\u0061":null}}`, `{"title":"\uD800"}`, `{"q":"\udffe"}`,
		`{"a":1.0}`, `{"n":1e1}`, `{"n":9007199254740992}`, `{"z":01}`, `{"x":"\u0000"}`, `{"x":-0}`, "[]", "{}{}", "null", "{", "{\"x\":\"\xff\"}", `{"a":` + strings.Repeat("[", 70) + strings.Repeat("]", 70) + "}",
	} {
		_, err := decodeObject([]byte(raw))
		require.Error(t, err, raw)
	}
	m, e := decodeObject([]byte(`{"x":"a\r\nb\rc","u":"e\u0301","emoji":"\ud83d\ude00","z":" \u003c&","items":[{},17]}`))
	require.NoError(t, e)
	require.Equal(t, `{"emoji":"😀","items":[{},17],"u":"é","x":"a\nb\nc","z":" <&"}`, string(canonical(m)))
	require.Equal(t, int64(17), num(M{"n": list(m, "items")[1]}, "n"))
	require.False(t, validText(" \t\n ", 8))
	require.True(t, validText("😀😀", 2))
	require.False(t, validText("😀😀", 1))
}
func TestCommandDueDatesFollowRealOffsets(t *testing.T) {
	for _, pair := range [][2]string{{"2027-02-20T10:00:00.1234567Z", "UTC"}, {"2027-03-14T02:30:00-05:00", "America/New_York"}, {"2027-05-01T12:00:00+07:00", "Asia/Singapore"}, {"2027-05-01T12:00:00Z", "Local"}} {
		_, err := dueTime(pair[0], pair[1])
		require.Error(t, err)
	}
	for _, s := range []string{"2027-11-07T01:30:00-04:00", "2027-11-07T01:30:00-05:00"} {
		_, err := dueTime(s, "America/New_York")
		require.NoError(t, err)
	}
}
func TestCommandConditionsAndShape(t *testing.T) {
	for _, s := range []string{"J", "J01", "j5", "J-1", "J0", "J1,J2", "J9007199254740992", "*", "J 1"} {
		require.False(t, conditionOK("J", s), s)
	}
	for _, s := range []string{"J1", "J10", "J9007199254740991"} {
		require.True(t, conditionOK("J", s), s)
	}
	require.True(t, conditionOK("P", "P0"))
	require.True(t, exact(M{"a": nil}, "a"))
	require.False(t, exact(M{"b": nil}, "a"))
}
