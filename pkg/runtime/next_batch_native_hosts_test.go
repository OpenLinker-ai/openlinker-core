package runtime_test

import (
	"fmt"
	"strings"
	"sync"
)

type batchNativeHost struct {
	key, product, transport, parent, child string
	parallel                               int
}

func batchNativeHosts() []batchNativeHost {
	var hosts []batchNativeHost
	for _, product := range []string{"NODE", "PLUGIN"} {
		for _, transport := range []string{"ws", "pull"} {
			for _, parallel := range []int{1, 2} {
				for _, child := range []string{"codex", "claude"} {
					key := fmt.Sprintf("%s_%s_%d", product, transport, parallel)
					if child == "claude" {
						key += "_claude"
					}
					parent := child
					if parallel == 2 {
						if child == "claude" {
							parent = "codex"
						} else {
							parent = "claude"
						}
					}
					hosts = append(hosts, batchNativeHost{key: key, product: product, transport: transport, child: child, parent: parent, parallel: parallel})
				}
			}
		}
	}
	return hosts
}

func (p batchNativeHost) measurementID(mode string) int {
	id := p.parallel
	if p.transport == "pull" {
		id += 2
	}
	if p.product == "PLUGIN" {
		id += 4
	}
	if mode == "isolated" {
		id += 8
	}
	if p.child == "claude" {
		id += 16
	}
	return id
}

type batchNativeRequests struct {
	mu   sync.Mutex
	seen [2][2]bool
}

func (b *batchNativeRequests) accept(revoking bool, turn *nativeTestTurn) (int, bool) {
	for _, bad := range []string{"batch-input-", "batch-parent", "batch-secret"} {
		if strings.Contains(turn.instructions, bad) {
			return 0, false
		}
	}
	provider := map[string]string{"codex": "Codex", "claude": "Claude Code"}[turn.provider]
	prefix, body, ok := strings.Cut(turn.input, "OpenLinker run context:\n")
	if !ok || provider == "" || !strings.HasPrefix(prefix, "You are "+provider+" running as an OpenLinker Runtime Agent.\n") || strings.Contains(prefix, "batch-") {
		return 0, false
	}
	phase := 0
	if revoking {
		phase = 1
	}
	for i := range b.seen[phase] {
		if body != fmt.Sprintf(`{"input":{"message":"batch-input-%d"}}`, i) {
			continue
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.seen[phase][i] {
			return 0, false
		}
		b.seen[phase][i] = true
		return i, true
	}
	return 0, false
}

func (b *batchNativeRequests) complete() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seen == [2][2]bool{{true, true}, {true, true}}
}
