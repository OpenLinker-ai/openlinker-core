# Core Current-Schema Initialization

Core 135 is the current schema, pinned as `CoreVersion` in
`pkg/migrationinit/state.go`. A new database starts with
`086_current_schema_init.up.sql` and applies every numbered forward migration
through `135_runtime_delegation_execution.up.sql`. Supported clean
predecessors are 086, 088 and each version from 091 through 134.
Versions 087, 089 and 090 are intermediate steps only.
`086_current_schema_init_verify.sql` checks the final Core-only catalog before
Cloud is installed. Use the Core and Cloud migration commands to inspect an
existing shared database.

The ordered filenames and SHA-256 checksums of all forward SQL files are
pinned in `pkg/migrationinit/source.go` and `pkg/migrationinit/next_catalog.go`.
A pending upgrade checks the source
before the driver can create bookkeeping. Live catalog fingerprints and seed
contracts in `pkg/migrationinit/catalog.go` are checked before migration and
again after it finishes. A clean target can be inspected and reconciled
without reapplying SQL. Every new version needs a fresh PostgreSQL measurement.

Migration `093` adds private skill packages, immutable versions, Agent bindings
and per-Run references to pinned versions. Payloads are joined only for authenticated
assignment delivery; foreign keys prevent deleting referenced versions, with a
`(package_id, version_id)` snapshot index for those reference checks. This
migration was included in the v0.2.0 baseline.

Migration `091` also adds an Owner-only
`runtime_agent_browser_policy_intents` staging row for a private Runtime Agent
that has not yet been classified by its first Browser Session. The row is not
dispatch authority: the first matching Browser Session consumes it while
creating `runtime_agent_execution_profiles` under the same per-Agent advisory
lock and transaction. Staging marks the Agent Browser-declared, and catalog
constraints keep both declared and classified Browser Agents in Runtime mode;
standard Sessions, publication and connection-mode changes therefore cannot
race past the initial policy decision.

The migration command accepts an empty database, one of the supported clean
predecessors or the exact current catalog.
Exactness is enforced with catalog object counts and a SHA-256 fingerprint over
table, column/default, constraint, index, trigger, and function definitions.
Legacy, dirty, partial, or malformed databases are rejected before the
migration driver is created. `api migrate check` reports `fresh`,
`upgradeable`, or `current` without mutation. The CLI authorization migration includes an explicit down script for disposable test
databases; the production migration command remains forward-only. Rolling it back
removes pending CLI authorizations and rate counters, but does not revoke already
issued User Tokens. No previous migration is rewritten.

Migration `090` uses `CREATE INDEX CONCURRENTLY`. If PostgreSQL interrupts that
build, it can retain `public.idx_task_callback_subscriptions_owner` with
`pg_index.indisvalid = false`. Do not retry `090` while that relation exists:
the replay will fail with `relation already exists`. On a reviewed maintenance
connection, first confirm that the index is invalid, then run:

```sql
DROP INDEX CONCURRENTLY IF EXISTS public.idx_task_callback_subscriptions_owner;
```

After the invalid relation is gone, use the same pinned `golang-migrate`
version as the deployment to force the dirty migration state back to version
`089`, rerun exactly one migration, and finish with `api migrate check`. Never
force the version or mark the rollout complete while the invalid index still
exists. Both the production migration inspector and the current-schema SQL
verifier require the version-090 index to have `indisvalid = true`.

Version `090` postflight also fails while any Agent with historical
`browser_execution_profile.v1` Runtime Sessions is missing a reviewed durable
profile row. Follow `docs/58-browser-agent-execution-profile-runbook.md` before
enabling the new Core read path.

Migration `094` adds expiring CLI authorization grants and shared rate counters.
It stores hashes of device codes, user codes and browser authorization codes;
User Token plaintext is returned only once at redemption. Exact `094` and `093`
predecessors retain their prior fingerprints.

Migration `095` adds immutable Node upgrade operations, revision state and
successor admissions with database enforcement. It changes Runtime schema
readiness identity and is forward-only. Use coordinated Core maintenance; see
[controlled Node upgrades](../docs/runtime-node-upgrade.md) before upgrading.

Migration `096` adds skill package `visibility` (default `private`), per-version
`published_at`, and import provenance (`source_package_id`, `source_version_id`)
without foreign keys, plus partial indexes. It adds no tables and changes no
Runtime schema identity. It is forward-only: its down script fails because
dropping the columns would silently unpublish packages and erase provenance.

The exact clean `095` predecessor keeps its measured shape: 84 tables, 691
constraints, 290 indexes and 75 triggers, digest
`f9f50c587f496bcc49be97b8cc76a3efa637563c7b2ca08705cb9e6fff5195ae`. After the full
chain through `096`, its preserved predecessor shape is 84 tables, 692 constraints,
293 indexes and 75 triggers, with digest
`2b590df0df297136ce8a8f9949dd23fb86cc9e2f8e87d41c2f15148b48a39720`.

Migration `097` adds optional Skill version publication declarations and the
`mcp_service_metadata` table. Currently published legacy versions get frozen `{}`;
private and previously withdrawn versions retain NULL until a new publication.
No bundle bytes, digest, runtime schema/wire seeds, owner identity, or visibility
are rewritten. Public declarations cannot be NULL on a published version.
The down script refuses rollback to avoid discarding frozen declarations.

The measured PostgreSQL 16 preserved predecessor shape after `086..097` is 85 tables, 698
constraints, 294 indexes and 75 triggers. Digest:
`29615da16e86f5b0ab50dbc798ef008862184300431a339b620e40476d30d033`.
The exact `096` predecessor retains 84/692/293/75 and digest
`2b590df0df297136ce8a8f9949dd23fb86cc9e2f8e87d41c2f15148b48a39720`.
The migration tests exercise fresh and every supported predecessor, plus a
populated 096 database containing published, private and withdrawn versions.

## Agent MCP bindings (098)

Migration `098` adds owner-private MCP tool grants, immutable Run tool snapshots,
and child-Run grant references. It does not copy endpoint credentials or alter
Runtime wire/schema identity. Deleting a binding revokes subsequent calls from
existing snapshots; historical snapshots remain auditable with their parent Run.
The measured PostgreSQL 16 current shape is 88 tables, 713 constraints, 303
indexes and 75 triggers; digest
`5c4521286adb6b335916aaaa0e6386fb3a7109bdbf9e74099fe326bb5f5c2e70`.
The exact `097` predecessor retains 85/698/294/75 and its digest above.

## Exact Node upgrade features (099)

Migration `099` records the administrator-approved before/after feature sets on
immutable upgrade operations. Historical operations retain NULL pairs and the
existing exact-feature behavior. New successor Sessions must match the authorized
set; required wire features, identity, credentials, epoch, drain and expiry fences
remain enforced. Same-version restarts cannot change features. No historical
Session is rewritten. Runtime readiness advances to schema identity 99, requiring
a coordinated Core upgrade; old Core cannot serve against this schema. Rollback
is refused to preserve authorization history.

PostgreSQL 16 measured shape: 88 tables, 714 constraints, 303 indexes, 75 triggers,
12 Runtime schema records; digest
`d7ec84e9ffe0aa26261b73a98cd03e4006ecedd7e40005299649d330ea0281c2`.
The exact 098 predecessor retains its 88/713/303/75 fingerprint above.

## Controlled Runtime authentication transition (100)

Migration `100` adds controlled token-to-mTLS authorizations, certificate receipts,
and cluster authentication policy evidence as separate tables. Original Node,
Agent, credential, Worker and stable serial anchor are retained. An authorization
permanently fences the old token-only mode even if its deadline expires before
issuance. The down script is permitted only before any authentication operation
exists; exact 099 rollback and 100 reapplication are tested. After authorization,
keep the history and recover forward using a new exact administrative operation.
See [controlled authentication migration](../docs/runtime-mtls-transition.md).

PostgreSQL 16 measured shape: 91 tables, 728 constraints, 308 indexes, 80 triggers,
13 Runtime schema records; digest
`64a634ba38a93340806555751838772e0534341d4306920eb1ccbb7b0ab4910a`.
The exact 099 predecessor retains its 88/714/303/75 fingerprint above.

## Runtime signal outbox retention index (101)

Migration `101` adds `idx_runtime_signal_outbox_published_retention`, a partial
index on `runtime_signal_outbox (published_at, id) WHERE status = 'published'`.
Core uses it to delete published signals older than seven days in batches of at
most 1,000 rows, oldest first, with `FOR UPDATE SKIP LOCKED` so every replica can
run retention. `pending` and `processing` rows are never deleted. Until the
index exists and is valid, Core skips each pass with a warning instead of
scanning the table. The migration
adds no table, column or constraint and leaves the Runtime schema contract at
`100`, so Runtime readiness, Nodes and cutover identity are unchanged. Core
releases that predate the retention worker run unchanged against this schema;
their `api migrate` preflight rejects version `101`, so roll back the schema with
the down script before running an older migration command.

Like `090`, it uses `CREATE INDEX CONCURRENTLY`, so it does not block signal
inserts on a large table. If PostgreSQL interrupts the build, the index remains
with `pg_index.indisvalid = false`, `schema_migrations` is dirty at `101`, and both
`api migrate check` and the current-schema verifier reject the database (the
verifier now rejects any invalid index). On a reviewed maintenance connection,
confirm the index is invalid, then run:

```sql
DROP INDEX CONCURRENTLY IF EXISTS public.idx_runtime_signal_outbox_published_retention;
```

Then force the migration state back to version `100` with the deployment's pinned
`golang-migrate`, rerun exactly one migration, and finish with `api migrate check`.
A version forced to `100` while the leftover index still exists does not match
the `100` fingerprint and is rejected. The down script drops only this index and
restores the exact `100` fingerprint; rollback and reapplication are tested.

PostgreSQL 16 measured shape: 91 tables, 728 constraints, 309 indexes, 80 triggers,
13 Runtime schema records; digest
`d85f44ea4e5381bf8708bc6d3f1a0f14c10dc42206270e6da2da8858a70ceb7a`.
The exact 100 predecessor retains its 91/728/308/80 fingerprint above.

Migration `102` adds `agents.mcp_transport` (`legacy_json` default,
`streamable_http`, `legacy_sse`) and the nullable
`agents.endpoint_auth_header_name` with an HTTP token CHECK. Existing Agents
keep the single JSON-RPC POST and the existing credential routing. The down
script refuses while any Agent uses a non-default transport or a header name,
because dropping either column would silently change how that Agent is called.
The fingerprint numbers live columns by their relative order, so reapplying
`102` after an accepted rollback from an exact `102` database restores the
measured `102` schema and passes the preflight.

Migration `103` adds the `workflow_admission` singleton (`open` or `draining`)
and `requested_by` / `requested_via` on `workflow_run_cancellations`. Existing
cancellations are backfilled: `requested_by` is the recorded actor (the run
owner) and `requested_via` is `owner` for `OWNER_CANCEL_REQUESTED`, `external`
otherwise. `actor_user_id` keeps its meaning as the authorization subject. The
down script refuses while admission is draining or administrator cancellations
exist. Exact `102`, `101` and `100` predecessors are one table short of `103`.

Migration `104` adds what the new workflow execution engine needs: run lease
columns (`lease_owner`, `lease_expires_at`, `lease_epoch`, `lease_mode`,
`recovery_count`), attempts on `workflow_run_steps` (`attempt`, `deadline_at`,
`not_before`, `legacy_unfinished`, unique per run, node and attempt), attempts
on `workflow_step_launches` (`attempt` in the primary key, `legacy_orphan`),
and the `workflow_run_nodes` and `workflow_step_stops` tables. It refuses
while any workflow run is pending, running or paused: drain with migration
`103`'s admission switch first. The backfill handles history only: steps are
numbered in listing order without touching their timestamps, an interrupted
`running` step is kept as `legacy_unfinished`, a launch whose step was deleted
points at the node's effective step, a launch whose node has no step is a
`legacy_orphan`, and only nodes whose effective attempt finished get a logical
row. The down script refuses once the new engine produced data. `103` is two
tables short of `104`; `102`, `101` and `100` are three short.


Migration `107` adds the Registry source columns of `skill_package_versions`
(`source_kind`, the GitHub and Registry locator columns, license, check time
and `source_redistributable`) with CHECK constraints that require every key
field of a recorded source and forbid publishing a version whose source may
not be redistributed, an index on the Registry source, and
`agent_catalog_sources` for Agents registered from a Registry MCP entry.
Existing rows keep `NULL` sources and are unchanged. The down script refuses
while any source record exists.

## Agent presence and notifications (109)

Migration `109` adds `agent_owner_settings` (one row per Agent, created on the
first owner write) and `notifications`, plus the trigger
`agent_availability_alerts_mirror_notification` on `agent_availability_alerts`
and its function. The trigger keeps one notification per alert id, so alerts
written by a Core release that predates `109` are mirrored too. No existing
table gains a column and no existing trigger function or constraint changes,
so Core releases that read these tables with fixed column lists keep working.
The Runtime schema contract stays at `100` with 13 records.

The migration installs schema only and writes no rows; it holds its locks on
`users`, `agents` and `agent_availability_alerts` for one short transaction.
Alerts that already exist are mirrored by a backfill outside the migration
(`pkg/alertmirror`): batches of 500 alerts, one statement and one transaction
per batch, idempotent and resumable, safe to run from several replicas and
while alerts are being written. `api migrate up` runs it on every invocation
once the schema is current, including when nothing was migrated, and exits
non-zero if it fails; the API runs it again at startup. `api migrate check`,
the verifier and the fingerprint below do not depend on it.

The down script refuses while `agent_owner_settings` has rows or while
notifications that do not come from an alert exist. Rollback to the exact `108`
fingerprint and reapplication are tested; reapplying the migration does not
backfill, the next `api migrate up` or API start does.

PostgreSQL 16 measured shape: 106 tables, 829 constraints, 339 indexes,
86 triggers, 80 functions, 13 Runtime schema records; digest
`7c3480b9bb47b269d2f9281e27df1596746be6de8919b9f5194c0017ca654ca7`.
The exact `108` predecessor retains 104/817/333/85 and digest
`ec366f14eb5007a3b94e0ffffb6623c7e85a88ffce225b5a043583d8e6c91ca7`.

## Collaboration 110 through 118

Upgrade Core before installing or upgrading Cloud. Keep user traffic off the
new features until every account writer, consumer and replica understands
the active account epoch. Runtime and Core schema versions advance separately.
Migration 110 activates Runtime schema 110, and 112 activates Runtime schema
112 while retaining all earlier records. The current wire digest remains
`4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481`.

### Measured PostgreSQL 16 catalogs

The following counts exclude migration bookkeeping and Cloud relations.
These measurements used PostgreSQL 16.15 on aarch64 Alpine Linux. Triggers
exclude PostgreSQL internal triggers. The checks also require valid and ready
indexes and ordinary trigger enablement.

| Core | Change | Tables | Columns | Constraints | Indexes | Triggers | Functions | Runtime current / total | SHA-256 catalog digest |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 109 | Agent presence | 106 | 1207 | 829 | 339 | 86 | 80 | 100 / 13 | `7c3480b9bb47b269d2f9281e27df1596746be6de8919b9f5194c0017ca654ca7` |
| 110 | Agent grants | 112 | 1257 | 877 | 357 | 95 | 87 | 110 / 14 | `c7a5b308496bb98f3dc6cd8626a0f9342ea8de028475570ca9536b0ab3862950` |
| 111 | Work items and account epochs | 136 | 1498 | 1026 | 442 | 103 | 91 | 110 / 14 | `bb2a57638d0f15c4775acb2d1972a09c01117490b8ec59e766e15c9326365b1d` |
| 112 | Interaction requests | 140 | 1540 | 1077 | 454 | 109 | 96 | 112 / 15 | `ff76447a0ecc35b3cc9e888f99dd1f3e7db9e60a4a91d1ce51a5c4b1d0db2975` |
| 113 | Shared sessions | 147 | 1605 | 1151 | 483 | 126 | 109 | 112 / 15 | `52fd9ea74180563fafb777f4f4294330edda4bfbd2a89b208bf57d15b8e7fa64` |
| 114 | Workflows | 157 | 1706 | 1230 | 521 | 145 | 119 | 112 / 15 | `f4bcf2cc138d961f2758415782646ee4216fe31bceb8baac26fd9979d79ccd81` |
| 115 | Parts and assembly | 167 | 1794 | 1323 | 559 | 147 | 121 | 112 / 15 | `79912d6b4f15a1eb6732465ebd772d5cbc498746df3c5a2a0801918aebc162e1` |
| 116 | Files | 172 | 1849 | 1383 | 576 | 155 | 127 | 112 / 15 | `f6991dc21401c9788a02e77383dd35cc8497ef0d5b6dd82e521b56e5b777a756` |
| 117 | Plans and rosters | 186 | 1979 | 1494 | 624 | 156 | 128 | 112 / 15 | `aab67fe2ec8f4c5872062be1d9deb89c4d1b849972936840262c645b6346ec4b` |
| 118 | Inbox and aggregate metrics | 198 | 2069 | 1586 | 651 | 159 | 130 | 112 / 15 | `a67e646fd77712b8dcf4bb3217b62b662976a70b4e08ed87b9ca9d0fe5202545` |

## Collaboration 119 through 135

This release adds governance and metrics at 119, artifacts and receipts at
120–121, the desk, preferences and handovers at 122–124, tracking, regression
and required checks at 125–127, collaboration snapshots, scoped sessions,
proposal files and review annotations at 128–131, web logins and devices at
132–133 and delegation authority and execution at 134–135. Each new relation is
private to Core. The migrations add 90 tables to the 198-table Core 118
catalog. Cloud continues to use the existing six references to users.
Runtime schema 112 remains current with all 15 records intact.

Use `pkg/migrationinit/next_catalog.go` for the exact per-version source names,
forward and rollback SHA-256 hashes, added table names, object counts and
catalog fingerprints. The target fingerprint is `CoreSchemaDigest` in
`pkg/migrationinit/state.go`. The registered 118 fingerprint above remains an
independent predecessor. The numbered SQL files from 110 through 118 are
frozen in both directions. New SQL files alone cannot authorize an upgrade.
An incomplete candidate directory fails the release gate.

The migration inspector requires the control row and the exact ten policy
keys from 119, the receipt control row for this deployment from 121, the
preference policy from 123 and the source policy from 128.
After initial installation all ten features are disabled. Subsequent inspections
preserve operator choices. Inventory and recovery can call
`migrationinit.InspectConn(ctx, tx.Conn())` and `ValidateCoreUp` in the same
transaction. The caller owns the connection, isolation level and transaction
outcome. A supported predecessor passes with `current=false`. A fresh database
also returns false, so check the bookkeeping and version before reading any
version-specific tables. A valid catalog does not certify business recovery.

### Reproducing the measurements

From the parent checkout, set `TEST_DATABASE_URL` to a disposable PostgreSQL 16
instance with database creation privileges. Use loopback TCP or an owner-only
Unix socket directory in the parent checkout's `.openlinker-dev` directory.
The latter requires an explicit port and `sslmode=disable`. The tool stages the
SQL in a temporary directory, creates its own random database, starts at the
exact 118 catalog and applies each subsequent pair in order. It then runs the
empty down chain back to 118, compares each earlier catalog again and checks
the original SQL for changes. A prefix measurement only reports that prefix.

```sh
python3 -B scripts/measure-collaboration-migrations.py --through 119
python3 -B scripts/measure-collaboration-migrations.py --patch
```

Only a complete chain through 135 can produce a registration patch. Review
the proposed changes to the Go manifest, the target constants, the standalone
Core verifier and the parent database ownership list before applying them
from the parent checkout. The tool only prints the patch. After applying it
run a separate measurement and the command-level acceptance suite.

```sh
python3 -B scripts/measure-collaboration-migrations.py --check
sh scripts/validate-collaboration-migrations.sh
```

The check fails on any difference and prints the measured JSON on success.
If a file changes while the tool is running, finish the change and measure
again from the same clean predecessor. The report identifies the PostgreSQL
build and lists each migration's two file hashes and catalog fingerprint.
The acceptance directory includes `measured-catalogs.json`, the frozen input
hashes and test logs. The tests preserve 118 account and inbox data, reject
per-version definition drift and missing tables, and verify that occupied
rollback attempts preserve the protected records. Always discard databases
used for down tests. Production recovery remains forward-only.

### Operational checks

1. Run Core `api migrate check` on the intended database. A fresh or upgradeable
   database also needs the complete forward SQL directory for `api migrate up`.
   A dirty version, unsupported version, unexpected relation, changed definition,
   invalid index, disabled trigger, missing singleton or wrong seed must be
   investigated before another attempt.
2. Run Core `api migrate up` and require a zero exit. The command validates
   the catalog, mirrors availability alerts and reconciles accounts in batches
   of 500. Account triggers already cover new writes during the backfill.
   A successful reconciliation marks the account set ready. The initial
   work mode remains `off` and both source switches and notices remain disabled.
   Read-only `check` reports schema state and does not certify backfill progress.
   Retry `up` after repairing an interrupted or inconsistent backfill. Do not
   truncate accounts, tombstones or invalidations to force a restart.
3. Verify Core `api migrate check` reports `current`. For shared deployments
   run Cloud `api migrate up` and require both owners to report `current`.
   Cloud uses its own 055 and 056 bookkeeping. The six existing Cloud foreign
   keys still target Core `users`. Account insertion, rename and password
   updates need no access to the new tables. Account suspension, recovery and
   deletion retain the projection permissions introduced in 108. The restricted
   role fixture grants `SELECT` and `UPDATE(singleton)` on
   `registry_projection_settings`, plus `SELECT` on `skill_packages` and
   `agents` in addition to account DML. No collaboration grant is needed.
4. Use the normal controlled Runtime cutover. A fresh database remains in
   `hard_maintenance` after migration. Check `/readyz` before routing traffic.
   Old Core 109 may still answer `/healthz` while rejecting readiness with
   `schema_contract_mismatch`. A live mixed cluster also reports
   `member_contract_mismatch`. Retire old processes and verify only compatible
   members remain. Cloud account endpoints can still be live on the previous
   binary. An old migration command rejecting the new database does not prove
   old API processes have stopped.

Production migration is forward-only. The down files are for isolated
fixtures. Recover production by restoring a reviewed consistent backup or
by applying a new forward fix. Dropped and re-added columns can change the
physical catalog and invalidate the pinned digest.

## Collaboration migration acceptance matrix

Run on disposable PostgreSQL 16 databases. Keep an isolated 109 build for
compatibility checks. Do not point any destructive test at an existing service.

| Input | Required outcome |
| --- | --- |
| Empty database, an exact 109 database, and each supported intermediate version | The real Core command applies every pending migration, validates the final catalog, preserves user, token grant, Agent, Run, pending signal and notification data, and leaves collaboration disabled on first installation. |
| Version 108 or 109 | Keep the measured catalog and 13 Runtime schema records with 100 current. |
| Version 110 or newer | Retain the historical Runtime records and check the expected current contract separately from the Core migration number. |
| Repeated upgrade | The catalog, records, active account epochs and prior decisions stay unchanged. Repeating an interrupted backfill only fills missing rows. |
| Missing migration, mislabeled version, dirty bookkeeping, changed definition with identical counts, missing constraint, disabled guard, invalid index, or incorrect seed | Fail before the migration driver mutates a predecessor. Reject drift on the target as well. Record the unchanged state and exit code. |
| Interrupted concurrent index creation, orphaned function, changed file chunk storage, missing file quota or missing inbox state | Reject before writes even if the bookkeeping table and other counters are intact. Verify each guard with a disposable database. |
| Missing publication or waiting-time relation, changed pilot generation default, or disabled metric cleanup | Reject before writes. The standalone verifier also requires pilot generation tracking and cleanup triggers. Cloud has no direct access to the metrics tables. |
| Restricted shared account writer | Support signup, rename, password change and existing 108 account lifecycle writes without adding any collaboration privileges. Re-enabling an account never restores a retired epoch or a deleted identity. |
| Existing compatible Cloud catalog | Check both owners and their six approved references to users. An empty Cloud installation must wait for the current Core. A wrong Cloud catalog or disabled guard cannot pass the Cloud preflight. |
| Cloud bookkeeping with absent tables, partial tables or a legacy credentials relation | Reject the Core preflight before writing, regardless of whether the Core version is current. Cloud owns its exact version and catalog digest. |
| Older migration binaries on a newer database | Refuse the unknown version without writing. Verify ordinary startup and account updates separately. |


From the parent workspace, set `TEST_DATABASE_URL` to a loopback PostgreSQL 16
test instance with database creation and test role management privileges, then
run `sh scripts/validate-collaboration-migrations.sh`. The runner creates unique
databases and removes them after each test. It archives the local pre-change
root revision `7761c863f2e0c30f9b77a925e3fbac206a674f76` and its Core
gitlink `e5066f9b27891885d21a768fe2af460f3e4a0214`. Migration binaries use the
unmodified sources. For HTTP probes a Go build overlay changes only the bind
address to `127.0.0.1`. The mixed-replica fixture explicitly switches its
disposable Runtime control to normal. It keeps collaboration off. Test output,
catalog evidence and revision details are written under
`.openlinker-dev/v3/db/acceptance.*` in the parent workspace.

## Disposable PostgreSQL lifecycle

The parent workspace provides `scripts/collaboration-postgres.py`. The test
must fail without Docker, with a remote daemon or with a missing local
PostgreSQL 16 image. Never reuse a session identifier, an occupied database,
a foreign container, a host-mounted volume or a public port. Reject unsafe
names, changed ownership records, a wrong image, changed port mappings and
stale sessions before operating on a container. Startup failures must remove
the newly created container. Closing a session must destroy its in-memory
databases and remove local connection details while retaining test evidence.
Concurrent requests for different databases must retain every connection
entry. Cleanup must wait for active migrations and validation to finish.
If building a command or applying a migration fails, keep that database
visible in the status report only. Do not publish its test connection.
Cleanup must also remove settings from interrupted atomic writes.
An interrupted migration or a skipped required case is a failed acceptance.

Use a local Docker Unix socket with a cached `postgres:16-alpine` image,
Python 3.9 or later, the repository's Go toolchain and cached build
dependencies. The runner disables dependency downloads and image pulls.
From the parent workspace run the complete migration suite in one session.

```sh
python3 -B scripts/collaboration-postgres.py run
```

For parallel module tests create a separate session. The session identifier
is safe to record. Load the private connection file only in the test shell.

```sh
(
  set -eu
  script=scripts/collaboration-postgres.py
  session=$(python3 -B "$script" start)
  trap 'python3 -B "$script" stop "$session"' EXIT
  python3 -B "$script" prepare "$session"
  python3 -B "$script" status "$session"
  set -a
  . ".openlinker-dev/v3/db/$session/connection"
  set +a
  python3 -B "$script" validate "$session"
)
```

`prepare` keeps `DB_MIGRATE` empty. It creates independent Core databases
for main, grants, p2, p3, parts, files, flows, plans, inbox, reviews, ops,
accept, web and wire, plus a shared Core and Cloud database for cloud.
Each database uses the corresponding uppercase `DB_` variable. To add a
database to an open session run `python3 -B scripts/collaboration-postgres.py
create "$session" example shared`, then reload the connection file.
The accepted profiles are `empty`, `core` and `shared`.

Check the session directory under `.openlinker-dev/v3/db` for the container
identity, migration log, inventory and validation log. The last log gives
the exact acceptance directory. If the shell is interrupted before cleanup,
use the recorded identifier with `python3 -B scripts/collaboration-postgres.py
stop "$session"`. This command checks the container identity and removes the
temporary credentials. A closed session cannot be reused.
