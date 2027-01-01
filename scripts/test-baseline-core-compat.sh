#!/usr/bin/env bash
set -euo pipefail

baseline_commit=${BASELINE_COMMIT:-148f4709f7c67792af8cc400de751956feaaef41}
admin_url=${COMPAT_ADMIN_DATABASE_URL:?COMPAT_ADMIN_DATABASE_URL must be an administrative PostgreSQL URL}
baseline_packages=${BASELINE_TEST_PACKAGES:-./pkg/runtime ./pkg/agent ./pkg/a2a ./pkg/mcp ./pkg/task ./pkg/workflow ./pkg/externalexecution ./pkg/webhook ./pkg/delivery ./pkg/usertoken ./pkg/userdash ./pkg/db/generated}
baseline_test_timeout=${BASELINE_TEST_TIMEOUT:-25m}

repository_root=$(cd "$(dirname "$0")/.." && pwd)
output_dir=${COMPAT_OUTPUT_DIR:-$repository_root/.baseline-compat}
mkdir -p "$output_dir"
output_dir=$(cd "$output_dir" && pwd)
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/openlinker-baseline-compat.XXXXXX")
summary=$output_dir/summary.txt
: > "$summary"

run_id=$(date -u +%Y%m%d%H%M%S)$$
database_names="compat_rejected_$run_id compat_runtime_$run_id compat_runtime_lease_$run_id compat_others_$run_id compat_others_lease_$run_id compat_identity_$run_id compat_identity_lease_$run_id compat_api_$run_id"
api_pid=
suite_pids=

record() {
  printf '%s\n' "$*" | tee -a "$summary"
}

cleanup() {
  status=$?
  if [ -n "$api_pid" ] && kill -0 "$api_pid" 2>/dev/null; then
    kill "$api_pid" 2>/dev/null || true
    wait "$api_pid" 2>/dev/null || true
  fi
  for pid in $suite_pids; do
    if kill -0 "$pid" 2>/dev/null; then
      pkill -TERM -P "$pid" 2>/dev/null || true
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [ -x "$work_dir/probe" ]; then
    for database in $database_names; do
      "$work_dir/probe" drop-database -admin "$admin_url" -name "$database" >/dev/null 2>&1 || true
    done
  fi
  rm -rf "$work_dir"
  if [ "$status" -eq 0 ]; then
    record "result: PASS"
  else
    record "result: FAIL (exit $status)"
  fi
  exit "$status"
}
trap cleanup EXIT

cd "$repository_root"
if ! git cat-file -e "$baseline_commit^{commit}" 2>/dev/null; then
  record "baseline commit $baseline_commit is not in this clone; fetch the full history"
  exit 1
fi
baseline_commit=$(git rev-parse "$baseline_commit^{commit}")
candidate_commit=$(git rev-parse HEAD)
candidate_dirty=$(git status --porcelain | wc -l | tr -d ' ')

record "baseline commit: $baseline_commit"
record "candidate commit: $candidate_commit (uncommitted paths: $candidate_dirty)"
record "go: $(go version)"
record "baseline packages: $baseline_packages"

mkdir -p "$work_dir/baseline"
git archive "$baseline_commit" | tar -x -C "$work_dir/baseline"

go build -o "$work_dir/probe" ./cmd/core-compat-probe
go build -o "$work_dir/candidate-api" ./cmd/api

runtime_identity() {
  sed -nE \
    -e 's/^[[:space:]]*RuntimeSchemaVersion[[:space:]]+int32[[:space:]]*=[[:space:]]*([0-9]+)$/\1/p' \
    -e 's/^[[:space:]]*RuntimeSchemaMigrationName[[:space:]]*=[[:space:]]*"([^"]+)"$/\1/p' \
    -e 's/^[[:space:]]*RuntimeSchemaChecksum[[:space:]]*=[[:space:]]*"([0-9a-f]{64})"$/\1/p' "$1" | tr '\n' ' '
}

read -r baseline_version baseline_migration baseline_checksum <<< "$(runtime_identity "$work_dir/baseline/pkg/runtime/cluster.go")"
read -r candidate_version candidate_migration candidate_checksum <<< "$(runtime_identity "$repository_root/pkg/runtime/cluster.go")"
if [ -z "$baseline_checksum" ] || [ -z "$candidate_checksum" ]; then
  record "could not read the Runtime schema identity from pkg/runtime/cluster.go"
  exit 1
fi
record "runtime schema identity: baseline=$baseline_migration candidate=$candidate_migration"

expected_failures=
readiness_reasons=
if [ "$baseline_version $baseline_migration $baseline_checksum" != "$candidate_version $candidate_migration $candidate_checksum" ]; then
  expected_failures=$repository_root/scripts/baseline-compat/runtime-identity-$baseline_version-to-$candidate_version.txt
  readiness_reasons=schema_contract_mismatch,member_not_ready
  if [ ! -s "$expected_failures" ]; then
    record "the Runtime schema identity advanced without a reviewed $expected_failures"
    exit 1
  fi
  record "reviewed identity failures: ${expected_failures#"$repository_root"/}"
fi

prepare_database() {
  local database_url
  database_url=$("$work_dir/probe" create-database -admin "$admin_url" -name "$1") || return 1
  DATABASE_URL="$database_url" JWT_SECRET=baseline-compat-migrate MIGRATIONS_DIR="${2:-$repository_root/migrations}" \
    "$work_dir/candidate-api" migrate up >> "$output_dir/candidate-migrate-$1.log" 2>&1 || return 1
  printf '%s\n' "$database_url"
}

mkdir "$work_dir/no-migrations"
if rejected_url=$(prepare_database "compat_rejected_$run_id" "$work_dir/no-migrations"); then
  record "a failed candidate migration was accepted: $rejected_url"
  exit 1
fi
if [ ! -s "$output_dir/candidate-migrate-compat_rejected_$run_id.log" ]; then
  record "the candidate migration check never ran"
  exit 1
fi
record "a failing candidate migration stops this check"

run_suites() {
  local label=$1 expected=$2 suite_url lease_url suite_status=0
  shift 2
  suite_url=$(prepare_database "compat_${label}_$run_id")
  lease_url=$(prepare_database "compat_${label}_lease_$run_id")
  (
    cd "$work_dir/baseline"
    GOWORK=off \
      TEST_DATABASE_URL="$suite_url" \
      RUNTIME_V2_TEST_DATABASE_URL="$lease_url" \
      RUNTIME_NODE_UPGRADE_CAPACITY=1 \
      go test -json -p 1 -count=1 -timeout "$baseline_test_timeout" "$@"
  ) > "$output_dir/$label-suites.json" 2> "$output_dir/$label-suites.stderr" || suite_status=$?
  echo "go test exit: $suite_status"
  "$work_dir/probe" check-suites -log "$output_dir/$label-suites.json" ${expected:+-expected "$expected"}
  if [ -z "$expected" ]; then
    [ "$suite_status" -eq 0 ]
  else
    [ "$suite_status" -eq 1 ]
  fi
}

start_suites() {
  local label=$1
  record "command: (baseline, $label) GOWORK=off RUNTIME_NODE_UPGRADE_CAPACITY=1 go test -json -p 1 -count=1 -timeout $baseline_test_timeout ${*:3}"
  (set -e; run_suites "$@") > "$output_dir/$label-result.log" 2>&1 &
  suite_pids="$suite_pids $!"
}

finish_suites() {
  local label=$1 pid=$2 result=0
  wait "$pid" || result=$?
  while IFS= read -r line; do
    record "$label suites: $line"
  done < "$output_dir/$label-result.log"
  if [ "$result" -ne 0 ]; then
    record "$label suites: FAIL"
    return 1
  fi
}

runtime_packages=
other_packages=
for package in $baseline_packages; do
  if [ "$package" = ./pkg/runtime ]; then
    runtime_packages=$package
  else
    other_packages="$other_packages $package"
  fi
done
read -r -a other_list <<< "$other_packages"

labels=
if [ -n "$runtime_packages" ]; then
  start_suites runtime "$expected_failures" ./pkg/runtime
  labels="$labels runtime"
fi
if [ "${#other_list[@]}" -gt 0 ]; then
  start_suites others "" "${other_list[@]}"
  labels="$labels others"
fi
if [ -z "$labels" ]; then
  record "no baseline package was selected"
  exit 1
fi
if [ -n "$expected_failures" ]; then
  sed -E \
    -e "s/^([[:space:]]*RuntimeSchemaVersion[[:space:]]+int32[[:space:]]*=[[:space:]]*)[0-9]+$/\\1$candidate_version/" \
    -e "s/^([[:space:]]*RuntimeSchemaMigrationName[[:space:]]*=[[:space:]]*)\"[^\"]+\"$/\\1\"$candidate_migration\"/" \
    -e "s/^([[:space:]]*RuntimeSchemaChecksum[[:space:]]*=[[:space:]]*)\"[0-9a-f]{64}\"$/\\1\"$candidate_checksum\"/" \
    "$work_dir/baseline/pkg/runtime/cluster.go" > "$work_dir/cluster.go"
  printf '{"Replace":{"%s":"%s"}}\n' "$work_dir/baseline/pkg/runtime/cluster.go" "$work_dir/cluster.go" > "$work_dir/overlay.json"
  identity_tests=$(awk '{print $2}' "$expected_failures" | paste -sd '|' -)
  start_suites identity "" -overlay "$work_dir/overlay.json" -run "^($identity_tests)\$" ./pkg/runtime
  labels="$labels identity"
fi

suites_failed=0
read -r -a pid_list <<< "$suite_pids"
index=0
for label in $labels; do
  finish_suites "$label" "${pid_list[$index]}" || suites_failed=1
  index=$((index + 1))
done
suite_pids=
if [ "$suites_failed" -ne 0 ]; then
  exit 1
fi
if [ -n "$expected_failures" ]; then
  identity_passed=$(grep -cE '"Action":"pass".*"Test":"Test[A-Za-z0-9_]+"' "$output_dir/identity-suites.json" || true)
  identity_wanted=$(wc -l < "$expected_failures" | tr -d ' ')
  if [ "$identity_passed" -ne "$identity_wanted" ]; then
    record "only $identity_passed of $identity_wanted reviewed tests passed with the candidate identity"
    exit 1
  fi
  record "every reviewed failure passes once the baseline carries the candidate identity"
fi

api_url=$(prepare_database "compat_api_$run_id")
record "migrated schema: $("$work_dir/probe" database-version -database "$api_url")"

(
  cd "$work_dir/baseline"
  GOWORK=off go build -o "$work_dir/baseline-api" ./cmd/api
)
record "command: (baseline) GOWORK=off go build ./cmd/api"

"$work_dir/probe" open-cluster -database "$api_url"
record "fixture: runtime_cluster_control set to normal on the API database, as the test suites do"

api_port=$("$work_dir/probe" free-port)
(
  cd "$work_dir/baseline"
  DATABASE_URL="$api_url" \
    JWT_SECRET=baseline-compat-jwt-secret-0123456789abcdef \
    PORT="$api_port" \
    ENV=development \
    ALLOW_LOCAL_HTTP_ENDPOINTS=true \
    AVAILABILITY_MONITOR_ENABLED=false \
    FRONTEND_URL="http://127.0.0.1:$api_port" \
    API_URL="http://127.0.0.1:$api_port" \
    exec "$work_dir/baseline-api"
) > "$output_dir/baseline-api.log" 2>&1 &
api_pid=$!
record "command: (baseline) api serving on 127.0.0.1:$api_port against the migrated database"

ready=0
for _ in $(seq 1 120); do
  if ! kill -0 "$api_pid" 2>/dev/null; then
    break
  fi
  if curl -fsS -o /dev/null "http://127.0.0.1:$api_port/healthz" 2>/dev/null; then
    ready=1
    break
  fi
  sleep 0.5
done
if [ "$ready" -ne 1 ]; then
  record "the baseline api did not become healthy"
  tail -n 40 "$output_dir/baseline-api.log" | tee -a "$summary" || true
  exit 1
fi

record "command: core-compat-probe readiness -reasons '$readiness_reasons'"
if ! "$work_dir/probe" readiness -api "http://127.0.0.1:$api_port" -reasons "$readiness_reasons" > "$output_dir/readiness.log" 2>&1; then
  tee -a "$summary" < "$output_dir/readiness.log"
  exit 1
fi
tee -a "$summary" < "$output_dir/readiness.log"

record "command: core-compat-probe ordinary-run -api http://127.0.0.1:$api_port"
probe_status=0
"$work_dir/probe" ordinary-run -api "http://127.0.0.1:$api_port" -out "$output_dir/ordinary-run.json" \
  > "$output_dir/ordinary-run.log" 2>&1 || probe_status=$?
tee -a "$summary" < "$output_dir/ordinary-run.log"
if [ "$probe_status" -ne 0 ]; then
  exit 1
fi
if ! kill -0 "$api_pid" 2>/dev/null; then
  record "the baseline api exited during the probe"
  exit 1
fi
record "schema after the baseline ran: $("$work_dir/probe" database-version -database "$api_url")"
