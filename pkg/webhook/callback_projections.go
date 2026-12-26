package webhook

import (
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"

	runtimepkg "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const (
	callbackProjectionTTL        = 2 * time.Second
	maxCachedCallbackProjections = 256
)

type callbackProjectionKey struct {
	run, viewer uuid.UUID
}

type cachedCallbackProjection struct {
	projection runtimepkg.RunProjection
	expires    time.Time
}

type callbackProjectionCache struct {
	mu      sync.Mutex
	entries map[callbackProjectionKey]cachedCallbackProjection
}

type cachedCallbackLookup struct {
	taskCallbackAgentLookup
	projections *callbackProjectionCache
}

func (s *Service) callbackLookup(q taskCallbackAgentLookup) taskCallbackAgentLookup {
	return cachedCallbackLookup{taskCallbackAgentLookup: q, projections: &s.callbackProjections}
}

func (c *callbackProjectionCache) get(
	key callbackProjectionKey, own map[string]interface{}, load func() (runtimepkg.RunProjection, error),
) (runtimepkg.RunProjection, error) {
	c.mu.Lock()
	entry, ok := c.entries[key]
	c.mu.Unlock()
	if !ok || time.Now().After(entry.expires) {
		projection, err := load()
		if err != nil {
			return runtimepkg.RunProjection{}, err
		}
		entry = cachedCallbackProjection{projection: projection, expires: time.Now().Add(callbackProjectionTTL)}
	} else if own == nil {
		return entry.projection, nil
	}
	if own != nil {
		entry.projection.Output = entry.projection.Output.WithOwnOutput(own)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[callbackProjectionKey]cachedCallbackProjection{}
	}
	if len(c.entries) >= maxCachedCallbackProjections {
		now := time.Now()
		maps.DeleteFunc(c.entries, func(_ callbackProjectionKey, cached cachedCallbackProjection) bool { return now.After(cached.expires) })
	}
	if _, present := c.entries[key]; present || len(c.entries) < maxCachedCallbackProjections {
		c.entries[key] = entry
	}
	return entry.projection, nil
}
