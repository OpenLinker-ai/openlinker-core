package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

const usage = `work-admin COMMAND < request.json

  inventory         Show anonymous drain, cleanup and storage counts
  capacity-check    Rehearse a capacity budget from declared evidence
  mode              Apply an explicit mode through the Core controller
  next-mode         Apply an approved feature mode at an exact generation
  next-member       Change an approved rollout membership at an exact epoch
  next-native       Approve or suspend an exact native execution binding
  next-delegation   Approve a delegation policy, pilot or target at an exact generation
  next-retire       Verify an approved instance withdrawal
  next-custody      Verify independent receipt of an external stop obligation
  next-delegation-stop  Record independently verified stop evidence for a delegated attempt
  pilot-impact      Inspect one pilot membership change
  pilot-confirm     Confirm a fresh, unchanged impact
  plan-register     Register one plan source object and its verification key
  plan-revoke       Revoke one exact plan source object
  plan-deliver      Accept a signed external event for existing bindings
  roster-approval   Apply or withdraw signed approval for delayed project reports
  roster-report     Seal a signed fixed-month snapshot without returning its contents
  close-impact      Inspect the revision for a restricted closure
  close             Apply a dual-approved whole-item closure
  restore-checkpoint  Seal the verified source inventory outside the database
  restore-isolate   Fence the restored database and issue a challenge
  restore-begin     Verify signed evidence, advance generation and clean
  restore-proof-sync  Read registered proof watermarks while isolated
  restore-check     Reconcile the isolated generation
  restore-finish    Admit only drain after independent signed controls

WORK_ADMIN_DATABASE_URL, WORK_ADMIN_DIR and WORK_BINDING_SECRET are required.
Enabling p1_sources also requires AGENT_SHARING_MODE=on.
plan-register and plan-deliver require WORK_ITEMS_MODE=on and plans:on in WORK_EXTENSIONS.
Enabling roster reports and sealing a month require WORK_ITEMS_MODE=on and rosters:on.
inventory, restore-checkpoint, restore-isolate, restore-proof-sync and restore-check take no input. See README.md.
capacity-check cannot verify physical reservations or grant admission.
Simulated samples are for drills only and never prove available space.
`

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr, os.Getenv))
}

func run(parent context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	stop := func(code string, status int) int {
		_ = json.NewEncoder(stderr).Encode(map[string]string{"error": code})
		return status
	}
	if len(args) != 1 {
		return stop("invalid_command", 2)
	}
	action := args[0]
	switch action {
	case "help", "--help", "-h":
		if _, err := io.WriteString(stdout, usage); err != nil {
			return stop("output_failed", 1)
		}
		return 0
	case "inventory", "capacity-check", "mode", "pilot-impact", "pilot-confirm", "plan-register", "plan-revoke", "plan-deliver",
		"roster-approval", "roster-report", "next-mode", "next-member", "next-native", "next-delegation", "next-retire", "next-custody", "next-delegation-stop", "restore-checkpoint", "restore-proof-sync",
		"close-impact", "close", "restore-isolate", "restore-begin", "restore-check", "restore-finish":
	default:
		return stop("invalid_command", 2)
	}
	dsn, dir, secret := getenv("WORK_ADMIN_DATABASE_URL"), getenv("WORK_ADMIN_DIR"), getenv("WORK_BINDING_SECRET")
	if dsn == "" || dir == "" || len(secret) < 32 {
		return stop("configuration_required", 2)
	}
	empty := action == "inventory" || action == "restore-isolate" || action == "restore-check" || action == "restore-checkpoint" || action == "restore-proof-sync"
	var raw []byte
	var err error
	if file, ok := stdin.(*os.File); ok && empty {
		if st, e := file.Stat(); e == nil && st.Mode()&os.ModeCharDevice != 0 {
			stdin = nil
		}
	}
	if stdin != nil {
		raw, err = io.ReadAll(io.LimitReader(stdin, 65537))
	}
	if err != nil || len(raw) > 65536 || empty != (len(raw) == 0) {
		return stop("invalid_input", 2)
	}
	db, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return stop("database_unavailable", 1)
	}
	db.MinConns = 0
	db.MaxConns = 1
	db.ConnConfig.RuntimeParams["application_name"] = "openlinker-work-admin"
	db.ConnConfig.RuntimeParams["search_path"] = "pg_catalog, public"
	db.ConnConfig.RuntimeParams["lock_timeout"] = "5s"
	db.ConnConfig.RuntimeParams["statement_timeout"] = "60s"
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, db)
	if err != nil {
		return stop("database_unavailable", 1)
	}
	defer pool.Close()
	cfg := &config.Config{WorkBindingSecret: secret, AgentSharingMode: getenv("AGENT_SHARING_MODE"), WorkPilotUsers: getenv("WORK_PILOT_USERS")}
	if action == "restore-proof-sync" {
		cfg.WorkCheckRegistry = getenv("WORK_CHECK_REGISTRY")
	}
	if action == "next-mode" || action == "next-member" || action == "next-native" || action == "next-delegation" || action == "next-retire" || action == "next-custody" || action == "next-delegation-stop" || action == "restore-proof-sync" || action == "restore-checkpoint" {
		cfg.WorkDeploymentID = getenv("WORK_DEPLOYMENT_ID")
	}
	if action == "capacity-check" || action == "plan-register" || action == "plan-deliver" || action == "plan-revoke" ||
		action == "roster-approval" || action == "roster-report" {
		cfg.WorkDeploymentID = getenv("WORK_DEPLOYMENT_ID")
		cfg.WorkItemsMode = getenv("WORK_ITEMS_MODE")
		if cfg.WorkItemsMode == "" {
			cfg.WorkItemsMode = "off"
		}
		if cfg.AgentSharingMode == "" {
			cfg.AgentSharingMode = "off"
		}
		cfg.WorkExtensions = getenv("WORK_EXTENSIONS")
	}
	result, err := collaboration.RunWorkAdmin(ctx, pool, cfg, dir, action, raw)
	if err != nil {
		if code := collaboration.WorkAdminError(err); code != "" {
			return stop(code, 3)
		}
		return stop("unconfirmed", 1)
	}
	if err = json.NewEncoder(stdout).Encode(result); err != nil {
		return stop("output_failed", 1)
	}
	return 0
}
