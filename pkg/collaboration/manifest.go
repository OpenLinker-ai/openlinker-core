package collaboration

import (
	"context"

	"github.com/OpenLinker-ai/openlinker-core/pkg/discovery"
	"github.com/jackc/pgx/v5"
)

func (h *Handler) Manifest(ctx context.Context) discovery.OpenLinkerManifest {
	v := discovery.NewManifest(h.cfg)
	if h.pool == nil || (!h.cfg.WorkItemsOn() && !h.cfg.AgentSharingOn() && h.cfg.WorkExtension("interactions") == "disabled") {
		return v
	}
	active := v.Features
	v.Features = discovery.ManifestFeatures{AgentPresence: active.AgentPresence}
	tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return v
	}
	defer tx.Rollback(context.Background())
	c := command{ctx: ctx, tx: tx, cfg: h.cfg}
	if err = c.loadMode("", false); err != nil {
		return v
	}
	v.Features.AgentSharing = active.AgentSharing
	if mode := c.feature("interactions"); mode != "disabled" {
		v.Features.WorkExtensions = map[string]string{"interactions": mode}
	}
	if !h.cfg.WorkItemsOn() || c.mode != "on" && c.mode != "drain" {
		return v
	}
	v.Features.WorkItems = c.mode
	v.Features.WorkSources = c.sources
	v.Features.WorkP1Sources = c.p1Sources
	v.Features.WorkNotices = c.notices
	v.Features.WorkExtensions = map[string]string{}
	for k := range active.WorkExtensions {
		if mode := c.feature(k); mode != "disabled" {
			v.Features.WorkExtensions[k] = mode
		}
	}
	return v
}
