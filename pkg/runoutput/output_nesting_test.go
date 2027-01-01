package runoutput

import (
	"strings"
	"testing"
)

func TestTextBeyondNestingLimitHidesSourceIP(t *testing.T) {
	wrap := func(member string) string {
		return strings.Repeat("[", maxEmbeddedJSONNesting+1) + member + strings.Repeat("]", maxEmbeddedJSONNesting+1)
	}
	if got := Redact(map[string]any{"data": wrap(`{"origin":"203.0.113.7"}`)}); got["data"] != redactedText {
		t.Fatal("source IP beyond the nesting limit is still visible")
	}
	business := wrap(`{"origin":"Shanghai"}`)
	if got := Redact(map[string]any{"data": business}); got["data"] != business {
		t.Fatal("business text beyond the nesting limit was changed")
	}
}
