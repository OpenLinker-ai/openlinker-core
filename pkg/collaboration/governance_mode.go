package collaboration

import (
	"slices"
	"strings"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

var governanceExtensions = []string{"parts", "files", "consensus", "sessions", "interactions", "flows", "plans", "rosters"}

func (a *governanceSession) modeReport() M {
	extensions := M{}
	for _, name := range governanceExtensions {
		extensions[name] = a.feature(name)
	}
	features := M{"sources": a.sources, "p1_sources": a.p1Sources, "notices": a.notices, "extensions": extensions}
	return M{"mode": a.mode, "mode_epoch": a.modeEpoch, "incarnation": a.incarnation, "features": features}
}

func (a *governanceSession) modeConfig(input M) (*config.Config, error) {
	invalid := fail(400, "invalid_input")
	desired := str(input, "mode")
	switch desired {
	case "on", "drain", "off", "blocked":
	default:
		return nil, invalid
	}
	features := obj(input, "features")
	if !exact(input, "mode") {
		if !exact(input, "mode", "mode_epoch", "incarnation") &&
			(!exact(input, "mode", "mode_epoch", "incarnation", "features") || len(features) == 0) {
			return nil, invalid
		}
		if num(input, "mode_epoch") != a.modeEpoch || num(input, "incarnation") != a.incarnation {
			return nil, fail(409, "old_generation")
		}
	}
	cfg := *a.cfg
	cfg.WorkItemsMode = desired
	cfg.WorkSourcesEnabled = a.sources && desired == "on"
	cfg.WorkP1SourcesEnabled = a.p1Sources && desired == "on"
	cfg.WorkNoticesEnabled = a.notices && (desired == "on" || desired == "drain")
	flags := map[string]*bool{"sources": &cfg.WorkSourcesEnabled, "p1_sources": &cfg.WorkP1SourcesEnabled, "notices": &cfg.WorkNoticesEnabled}
	for key, raw := range features {
		if key == "extensions" {
			if len(obj(features, key)) == 0 {
				return nil, invalid
			}
			continue
		}
		value, ok := raw.(bool)
		if !ok || flags[key] == nil {
			return nil, invalid
		}
		*flags[key] = value
	}
	if _, explicit := features["p1_sources"]; !explicit {
		cfg.WorkP1SourcesEnabled = cfg.WorkP1SourcesEnabled && cfg.WorkSourcesEnabled
		if cfg.WorkP1SourcesEnabled {
			cfg.AgentSharingMode = "on"
		}
	}
	if cfg.WorkSourcesEnabled && desired != "on" ||
		cfg.WorkP1SourcesEnabled && (!cfg.WorkSourcesEnabled || cfg.AgentSharingMode != "on") ||
		cfg.WorkNoticesEnabled && desired != "on" && desired != "drain" {
		return nil, invalid
	}
	changes := obj(features, "extensions")
	for name, state := range changes {
		if !slices.Contains(governanceExtensions, name) || state != "on" && state != "finishing" && state != "disabled" {
			return nil, invalid
		}
		if name != "interactions" && desired != "on" && state == "on" && a.feature(name) != "on" {
			return nil, invalid
		}
	}
	var entries []string
	for _, name := range governanceExtensions {
		state := a.feature(name)
		if _, provided := changes[name]; provided {
			state = str(changes, name)
		}
		if state != "disabled" {
			entries = append(entries, name+":"+state)
		}
	}
	cfg.WorkExtensions = strings.Join(entries, ",")
	if (len(features) != 0 || desired == "on") && cfg.ValidateWorkFlowMode() != nil {
		return nil, invalid
	}
	return &cfg, nil
}

func (a *governanceSession) changeMode(input M) (M, error) {
	cfg, err := a.modeConfig(input)
	if err != nil {
		return nil, err
	}
	if a.mode == "blocked" && cfg.WorkItemsMode != "blocked" && cfg.WorkItemsMode != "drain" ||
		cfg.WorkItemsMode == "off" && a.mode != "off" && a.mode != "drain" {
		return nil, fail(409, "mode_rejected")
	}
	if len(obj(input, "features")) > 0 {
		if _, err = governanceInstalled(a.ctx, a.tx, cfg.WorkFeatureModes(), cfg.WorkNoticesEnabled); err != nil {
			return nil, err
		}
	}
	if cfg.WorkItemsMode == "off" && a.mode != "off" {
		catalog, err := a.inventoryCatalog()
		if err != nil {
			return nil, err
		}
		if err = a.verifyNextRecords(catalog); err != nil {
			return nil, err
		}
	}
	if err = applyModeTx(a.ctx, a.pool, a.tx, cfg); err != nil {
		return nil, err
	}
	if err = a.loadMode("", true); err != nil {
		return nil, err
	}
	return a.modeReport(), nil
}
