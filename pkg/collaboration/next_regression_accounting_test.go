package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRegressionUnknownOccurrencesStayApart(t *testing.T) {
	at := time.Date(2027, 1, 1, 8, 0, 0, 123456789, time.FixedZone("z", 8*3600))
	r := &regressionRun{key: "run"}
	r.unknown = &at
	first := r.unknownOccurrence()
	stored := at.UTC().Truncate(time.Microsecond)
	r.unknown = &stored
	require.Equal(t, first, r.unknownOccurrence())
	later := stored.Add(time.Microsecond)
	r.unknown = &later
	require.NotEqual(t, first, r.unknownOccurrence())
}
