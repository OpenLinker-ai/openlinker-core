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
suite_database=compat_suite_$run_id
lease_database=compat_lease_$run_id
api_database=compat_api_$run_id
api_pid=

record() {
  printf '%s\n' "$*" | tee -a "$summary"
}

cleanup() {
  status=$?
  if [ -n "$api_pid" ] && kill -0 "$api_pid" 2>/dev/null; then
    kill "$api_pid" 2>/dev/null || true
    wait "$api_pid" 2>/dev/null || true
  fi
  if [ -x "$work_dir/probe" ]; then
    for database in "$suite_database" "$lease_database" "$api_database"; do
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

suite_url=$("$work_dir/probe" create-database -admin "$admin_url" -name "$suite_database")
lease_url=$("$work_dir/probe" create-database -admin "$admin_url" -name "$lease_database")
api_url=$("$work_dir/probe" create-database -admin "$admin_url" -name "$api_database")

for database_url in "$suite_url" "$lease_url" "$api_url"; do
  DATABASE_URL="$database_url" JWT_SECRET=baseline-compat-migrate MIGRATIONS_DIR="$repository_root/migrations" \
    "$work_dir/candidate-api" migrate up >> "$output_dir/candidate-migrate.log" 2>&1
done
record "command: candidate api migrate up (three fresh databases)"
record "migrated schema: $("$work_dir/probe" database-version -database "$api_url")"

record "command: (baseline) GOWORK=off RUNTIME_NODE_UPGRADE_CAPACITY=1 go test -p 1 -count=1 -v -timeout $baseline_test_timeout $baseline_packages"
read -r -a package_list <<< "$baseline_packages"
suite_status=0
(
  cd "$work_dir/baseline"
  GOWORK=off \
    TEST_DATABASE_URL="$suite_url" \
    RUNTIME_V2_TEST_DATABASE_URL="$lease_url" \
    RUNTIME_NODE_UPGRADE_CAPACITY=1 \
    go test -p 1 -count=1 -v -timeout "$baseline_test_timeout" "${package_list[@]}"
) > "$output_dir/baseline-suites.log" 2>&1 || suite_status=$?

suite_passed=$(grep -c -- '^--- PASS' "$output_dir/baseline-suites.log" || true)
suite_failed=$(grep -c -- '^--- FAIL' "$output_dir/baseline-suites.log" || true)
suite_skipped=$(grep -c -- '--- SKIP' "$output_dir/baseline-suites.log" || true)
packages_ok=$(grep -c -- '^ok ' "$output_dir/baseline-suites.log" || true)
packages_failed=$(grep -c -- '^FAIL' "$output_dir/baseline-suites.log" || true)
packages_without_tests=$(grep -c -- 'no test files' "$output_dir/baseline-suites.log" || true)
record "baseline suites: exit=$suite_status packages_ok=$packages_ok packages_failed=$packages_failed top_level_passed=$suite_passed top_level_failed=$suite_failed skipped=$suite_skipped packages_without_tests=$packages_without_tests"
if [ "$suite_status" -ne 0 ] || [ "$suite_failed" -ne 0 ] || [ "$packages_failed" -ne 0 ]; then
  grep -- '--- FAIL' "$output_dir/baseline-suites.log" | tee -a "$summary" || true
  exit 1
fi
if [ "$suite_skipped" -ne 0 ] || [ "$packages_without_tests" -ne 0 ]; then
  grep -e '--- SKIP' -e 'no test files' "$output_dir/baseline-suites.log" | tee -a "$summary" || true
  record "baseline suites must run every selected test"
  exit 1
fi
if [ "$suite_passed" -eq 0 ] || [ "$packages_ok" -eq 0 ]; then
  record "baseline suites ran no tests"
  exit 1
fi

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
