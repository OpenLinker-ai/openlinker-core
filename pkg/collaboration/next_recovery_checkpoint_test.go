package collaboration

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestRecoveryCheckpointChain(t *testing.T) {
	for _, tc := range []struct {
		name, first, later string
		accepted           bool
	}{
		{"same", "A/1", "A/1", true},
		{"carry", "A/FFFFFFFE", "B/1", true},
		{"numeric", "1/F", "1/10", true},
		{"rewind", "2/3", "2/2", false},
		{"segment_rewind", "10/1", "F/FFFFFFFF", false},
		{"first_invalid", "0/0", "1/1", false},
		{"last_invalid", "1/1", "invalid", false},
		{"overflow", "1/1", "1/100000000", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := os.OpenRoot(t.TempDir())
			require.NoError(t, err)
			defer root.Close()
			a := &governanceSession{
				store:   &governanceStore{root: root, timeline: 1, system: "1"},
				command: &command{deployment: id(), cfg: &config.Config{WorkBindingSecret: id()}, incarnation: 1},
				anchor:  M{"timeline": 1},
			}
			prior := ""
			for i, pos := range []string{tc.first, tc.later} {
				value := M{"sequence": i + 1, "prior_sha256": prior, "version": 119, "catalog_sha256": governanceSHA([]byte("catalog")),
					"incarnation": 1, "mode_epoch": 1, "timeline": 1, "source_lsn": pos, "facts_sha256": governanceSHA([]byte("facts")),
					"sealed_at": time.Now().UTC()}
				entry := M{"checkpoint": value, "binding": a.digest("recovery-checkpoint-v1", value)}
				require.NoError(t, a.store.record(fmt.Sprintf("checkpoint-1-%d.json", i+1), entry))
				prior = governanceSHA(canonical(entry))
			}
			require.NoError(t, a.store.record("watermark-1.json", M{"sequence": 2, "sha256": prior,
				"binding": a.digest("recovery-watermark-v1", []any{1, 2, prior})}))
			current, hash, err := a.readCheckpoint(1)
			if !tc.accepted {
				require.Error(t, err)
				require.Equal(t, "evidence_unavailable", WorkAdminError(err))
				require.Empty(t, hash)
				require.Nil(t, current)
				return
			}
			require.NoError(t, err)
			require.Equal(t, prior, hash)
			require.Equal(t, tc.later, current["source_lsn"])
		})
	}
}
