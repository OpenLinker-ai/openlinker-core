package runtime_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextBatchNativeHostPlan(t *testing.T) {
	cases := map[string]bool{}
	ids := map[int]bool{}
	for _, p := range batchNativeHosts() {
		require.Contains(t, []string{"NODE", "PLUGIN"}, p.product)
		require.Contains(t, []string{"ws", "pull"}, p.transport)
		require.Contains(t, []int{1, 2}, p.parallel)
		require.Contains(t, []string{"codex", "claude"}, p.child)
		require.Contains(t, []string{"codex", "claude"}, p.parent)
		require.Equal(t, p.parallel == 1, p.child == p.parent)
		key := fmt.Sprintf("%s_%s_%d", p.product, p.transport, p.parallel)
		if p.child == "claude" {
			key += "_claude"
		}
		require.Equal(t, key, p.key)
		require.False(t, cases[key])
		cases[key] = true
		for _, mode := range []string{"workspace", "isolated"} {
			id := p.measurementID(mode)
			require.True(t, id >= 1 && id <= 32)
			require.Equal(t, p.child == "claude", id > 16)
			require.Equal(t, p.product == "PLUGIN", (id-1)&4 != 0)
			require.Equal(t, p.transport == "pull", (id-1)&2 != 0)
			require.Equal(t, mode == "isolated", (id-1)&8 != 0)
			require.Equal(t, p.parallel == 2, id%2 == 0)
			require.False(t, ids[id])
			ids[id] = true
		}
	}
	require.Len(t, cases, 16)
	require.Len(t, ids, 32)
}

func TestNextBatchNativeDelivery(t *testing.T) {
	for provider, label := range map[string]string{"codex": "Codex", "claude": "Claude Code"} {
		t.Run(provider, func(t *testing.T) {
			prompt := "You are " + label + " running as an OpenLinker Runtime Agent.\nOpenLinker run context:\n"
			body := "{" + "\"input\":{\"message\":\"batch-input-0\"}}"
			var seen batchNativeRequests
			for _, leak := range []string{"batch-input-0", "batch-input-1", "batch-parent", "batch-secret"} {
				_, ok := seen.accept(false, &nativeTestTurn{provider: provider, input: prompt + body, instructions: leak})
				require.False(t, ok)
			}
			for _, input := range []string{
				"", body, prompt + "batch-input-0", prompt + body + "x", prompt + body + body,
				prompt + strings.ReplaceAll(body, "batch-input-0", "batch-input-1 batch-input-0"),
				prompt + strings.ReplaceAll(body, "batch-input-0", "batch-input-2"),
				prompt + strings.ReplaceAll(body, "batch-input-0", "batch-input-0\",\"history\":null"),
				prompt + "batch-parent\n" + body, strings.ReplaceAll(prompt, label, "unapproved") + body,
				strings.ReplaceAll(prompt, "OpenLinker run", "batch-input-1\nOpenLinker run") + body,
			} {
				_, ok := seen.accept(false, &nativeTestTurn{provider: provider, input: input})
				require.False(t, ok)
			}
			for _, revoke := range []bool{false, true} {
				for index := 1; index >= 0; index-- {
					turn := &nativeTestTurn{provider: provider, input: prompt + strings.ReplaceAll(body, "input-0", fmt.Sprintf("input-%d", index))}
					require.False(t, seen.complete())
					slot, ok := seen.accept(revoke, turn)
					require.True(t, ok)
					require.Equal(t, index, slot)
					_, ok = seen.accept(revoke, turn)
					require.False(t, ok)
				}
			}
			require.True(t, seen.complete())
		})
	}
}
