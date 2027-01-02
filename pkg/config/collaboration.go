package config

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

func (cfg *Config) AgentSharingOn() bool {
	return cfg != nil && (cfg.AgentSharingMode == "on" || cfg.AgentSharingMode == "drain")
}

func (cfg *Config) WorkItemsOn() bool {
	return cfg != nil && (cfg.WorkItemsMode == "on" || cfg.WorkItemsMode == "drain")
}

func (cfg *Config) WorkExtension(name string) string {
	if cfg != nil {
		for _, entry := range strings.Split(cfg.WorkExtensions, ",") {
			k, v, found := strings.Cut(entry, ":")
			if found && k == name && (v == "on" || v == "finishing") {
				return v
			}
		}
	}
	return "disabled"
}

func (cfg *Config) WorkFeatureModes() map[string]string {
	result := map[string]string{}
	for _, name := range []string{"parts", "files", "consensus", "sessions", "interactions", "flows", "plans", "rosters"} {
		if v := cfg.WorkExtension(name); v != "disabled" {
			result[name] = v
		}
	}
	return result
}

func (cfg *Config) CollaborationOff() bool {
	if cfg == nil || cfg.WorkSourcesEnabled || cfg.WorkP1SourcesEnabled || cfg.WorkNoticesEnabled ||
		cfg.WorkDeploymentID != "" || len(cfg.WorkFeatureModes()) > 0 {
		return false
	}
	for _, mode := range []string{cfg.AgentSharingMode, cfg.WorkItemsMode} {
		if mode != "" && mode != "off" {
			return false
		}
	}
	for _, mode := range cfg.WorkNextModes() {
		if mode != "disabled" {
			return false
		}
	}
	return true
}

func (cfg *Config) ValidateWorkFlowMode() error {
	if cfg.WorkExtension("flows") == "on" && cfg.WorkExtension("sessions") != "on" {
		return fmt.Errorf("WORK_EXTENSIONS flows:on requires sessions:on")
	}
	return nil
}

func (cfg *Config) ValidateCollaboration() error {
	if !cfg.AgentSharingOn() && cfg.AgentSharingMode != "off" {
		return fmt.Errorf("AGENT_SHARING_MODE must be off, on or drain")
	}
	if !cfg.WorkItemsOn() && cfg.WorkItemsMode != "off" && cfg.WorkItemsMode != "blocked" {
		return fmt.Errorf("invalid WORK_ITEMS_MODE")
	}
	if cfg.WorkP1SourcesEnabled && (!cfg.WorkSourcesEnabled || cfg.AgentSharingMode != "on") {
		return fmt.Errorf("WORK_P1_SOURCES_ENABLED requires WORK_SOURCES_ENABLED and AGENT_SHARING_MODE=on")
	}
	if cfg.WorkPilotUsers != "" && cfg.WorkPilotUsers != "*" {
		for _, s := range strings.Split(cfg.WorkPilotUsers, ",") {
			u, err := uuid.Parse(s)
			if err != nil || u.String() != s || u == uuid.Nil {
				return fmt.Errorf("WORK_PILOT_USERS requires exact user identifiers")
			}
		}
	}
	if cfg.WorkExtensions != "" {
		seen := map[string]bool{}
		for _, entry := range strings.Split(cfg.WorkExtensions, ",") {
			k, v, found := strings.Cut(entry, ":")
			switch k {
			case "parts", "files", "consensus", "sessions", "interactions", "flows", "plans", "rosters":
			default:
				return fmt.Errorf("WORK_EXTENSIONS contains unknown feature")
			}
			if !found || seen[k] || (v != "on" && v != "finishing" && v != "disabled") {
				return fmt.Errorf("invalid WORK_EXTENSIONS mode or duplicated feature")
			}
			seen[k] = true
		}
	}
	if cfg.WorkBindingSecret != "" && len(cfg.WorkBindingSecret) < 32 {
		return fmt.Errorf("WORK_BINDING_SECRET must contain at least 32 bytes")
	}
	if err := cfg.validateWorkNext(); err != nil {
		return err
	}
	return cfg.ValidateWorkFlowMode()
}
