# Core Current-Schema Initialization

`086_current_schema_init.up.sql` initializes the foundational Core schema and
canonical seed data for a fresh database. The migration runner then applies
`087_browser_agent_execution_profile.up.sql`,
`088_browser_human_control.up.sql`, `089_user_jwt_token_version.up.sql`,
`090_task_callback_owner_index.up.sql`,
`091_browser_interaction_policy.up.sql`,
`092_browser_observation_audit.up.sql`,
`093_skill_packages.up.sql`, `094_cli_login.up.sql`, `095_runtime_node_upgrade.up.sql`,
`096_skill_package_publication.up.sql` `097_resource_metadata.up.sql` `098_agent_mcp_bindings.up.sql` `099_runtime_node_upgrade_features.up.sql`, `100_runtime_mtls_transition.up.sql`, `101_runtime_signal_outbox_retention.up.sql`, `102_agent_mcp_transport.up.sql`, `103_workflow_admission_drain.up.sql`, `104_workflow_execution_attempts.up.sql`, `105_workflow_versions.up.sql`, `106_workflow_run_revision.up.sql` and `107_registry_catalog_sources.up.sql`. Supported exact clean predecessors are
`106`, `105`, `104`, `103`, `102`, `101`, `100`, `099`, `098`, `097`, `096`, `095`, `094`, `093`, `092`, `091`, `088` and `086`; the current version is `107`.
`086_current_schema_init_verify.sql` is the PostgreSQL 16 current-catalog and
seed fingerprint used after the complete migration chain. Fresh and predecessor
paths therefore execute the same `107` DDL and converge on one version `107`
catalog fingerprint without an idempotent duplicate schema definition.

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

The migration command accepts only a truly empty database, an exact clean
supported predecessor (`106`, `105`, `104`, `103`, `102`, `101`, `100`, `099`, `098`, `097`, `096`, `095`, `094`, `093`, `092`, `091`, `088` or `086`), or the exact clean
version `107` current schema.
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
dropping the columns would silently unpublish packages, erase provenance and
change catalog column ordinals covered by the fingerprint.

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
Re-adding the columns after a rollback assigns new attribute numbers, so the
reapplied catalog does not match the measured `102` fingerprint and the
preflight fails closed; the rollback is for disposable databases only.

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
