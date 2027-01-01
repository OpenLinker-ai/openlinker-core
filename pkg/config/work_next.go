package config

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

var nextParent = map[string]string{
	"desk":            "",
	"handover":        "desk",
	"tracking":        "desk",
	"regression":      "tracking",
	"required_checks": "regression",
	"snapshots":       "desk",
	"fresh_sessions":  "snapshots",
	"proposal_files":  "fresh_sessions",
	"annotations":     "desk",
	"push":            "desk",
}

func WorkNextParent(name string) string {
	return nextParent[name]
}

func (cfg *Config) WorkNextFeature(name string) string {
	if _, ok := nextParent[name]; !ok || cfg == nil {
		return "disabled"
	}
	for entry := range strings.SplitSeq(cfg.WorkNextFeatures, ",") {
		key, mode, found := strings.Cut(entry, ":")
		if found && key == name && (mode == "on" || mode == "finishing") {
			return mode
		}
	}
	return "disabled"
}

func (cfg *Config) WorkNextModes() map[string]string {
	result := make(map[string]string, len(nextParent))
	for feature := range nextParent {
		result[feature] = cfg.WorkNextFeature(feature)
	}
	return result
}

func (cfg *Config) validateWorkNext() error {
	if cfg.WorkPushGeneration < 0 {
		return fmt.Errorf("invalid WORK_PUSH_GENERATION")
	}
	if raw := cfg.WorkNextPilotUsers; raw != "" && raw != "*" {
		seen := map[string]bool{}
		for value := range strings.SplitSeq(raw, ",") {
			u, err := uuid.Parse(value)
			if err != nil || u == uuid.Nil || u.String() != value || seen[value] {
				return fmt.Errorf("WORK_NEXT_PILOT_USERS requires unique exact user identifiers")
			}
			seen[value] = true
		}
	}
	if cfg.WorkNextFeatures == "" {
		return nil
	}
	seen := map[string]bool{}
	for entry := range strings.SplitSeq(cfg.WorkNextFeatures, ",") {
		name, mode, ok := strings.Cut(entry, ":")
		parent, known := nextParent[name]
		if !ok || !known || seen[name] || (mode != "on" && mode != "finishing" && mode != "disabled") {
			return fmt.Errorf("invalid or duplicated WORK_NEXT_FEATURES entry")
		}
		seen[name] = true
		if mode == "on" {
			if cfg.WorkNextPilotUsers == "" {
				return fmt.Errorf("WORK_NEXT_FEATURES requires WORK_NEXT_PILOT_USERS")
			}
			if parent != "" && cfg.WorkNextFeature(parent) != "on" {
				return fmt.Errorf("WORK_NEXT_FEATURES %s:on requires %s:on", name, parent)
			}
		}
	}
	return nil
}
