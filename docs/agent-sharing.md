# Private Agent sharing

Core decides who can call a private Agent and which Worker can claim the Run.
An owner can grant access to a caller or a manager. Both roles may call the
Agent. A manager can also review limited Run and availability summaries.

## Deployment

Apply the complete Core migration chain. Migration `110_agent_collaboration`
adds grants, Token snapshots, immutable Run authorization records and the
Worker claim checks. Later migrations advance the active Runtime contract.
Keep the deployment's Core replicas on a compatible schema and retire old
claiming replicas before admitting invited callers.

The `features.agent_sharing` field in `GET /.well-known/openlinker.json`
reports `AGENT_SHARING_MODE`. Treat a missing field as `off`.

| Mode | New invitations, applications, confirmations and private grant Runs | Queries, declines and revocations |
|---|---|---|
| `off` (default) | Disabled | Disabled |
| `on` | Enabled | Enabled |
| `drain` | Disabled | Enabled |

To turn sharing off, first switch **every** Core replica to `drain`. Allow
previously admitted transactions to finish. Wait for the existing Runs to
finish or revoke their grants. Verify that the following query returns zero
before moving every replica to `off`. Startup with `off` fails while a
grant-authorized Run is still running.

```sql
SELECT count(*) FROM run_authorization_basis b
JOIN runs r ON r.id=b.run_id
WHERE b.basis='grant' AND r.status='running'
```

For Runtime Agents, only Sessions advertising `collab_callers.v1` are
eligible. The Node opt-in is `OPENLINKER_AGENT_NODE_ACCEPT_INVITED_CALLERS`.
Verify isolation on the execution host before enabling it. Change a registered
feature set through the supported Node upgrade or registration procedure.
Before removing the feature, disable invitations for that Agent and drain or
revoke outstanding grants. HTTP and remote MCP executions handled directly by
Core need no Worker feature. Browser Agents are excluded.

[Agent presence](agent-presence.md) has a separate switch. The two features
share the owner settings and notification endpoints. Only presence enables
the offline wait setting and ordinary offline, full and draining Run reasons.
Only sharing enables the invitation fields and `missing_feature` reason.

## Invitation lifecycle

All paths below are relative to `/api/v1`. Users sign in with a Web session.
A User Token with `agent-collaborators:manage` may perform the owner's
sharing actions for an Agent that user owns. The permission excludes the
offline wait setting.

1. The owner confirms that invited input reaches the Agent endpoint or opted-in
   execution host, and that isolation depends on its configuration. Send
   `PUT /creator/agents/:id/owner-settings` with
   `{"invitations_enabled":true,"risks_confirmed":true}`.
2. The owner sends `POST /creator/agents/:id/collaborators/invitations` with
   `{"role":"caller"}` or `{"role":"manager"}`. A 201 response contains
   `grant` and the one-time `token`. Only the hash of the token is stored.
   Keep the token out of request URLs, logs and analytics.
3. The recipient signs in and sends `{"token":"…"}` to
   `POST /collaboration/invitations/preview` to see the target and role.
   `POST /collaboration/invitations/apply` consumes that token and returns
   the pending record with a six-digit `short_code`. These routes require
   a Web session. The owner and applicant verify the code independently.
4. The owner lists `GET /creator/agents/:id/collaborators`. Check the
   applicant's account ID, name and code. Treat email as unverified. Send
   the displayed `{"version":2}` to
   `POST /creator/agents/:id/collaborators/:grantId/confirm` or
   `.../:grantId/decline`. A conflict requires refreshing the list.
5. The owner can send the current version to `.../:grantId/revoke` for an
   invitation, an application or an active grant. Disabling invitations via
   owner settings blocks new grant-based Runs without canceling existing ones.

Both unclaimed and pending invitations expire seven days after creation.
An Agent can have 20 outstanding invitations and 50 active grants. Hourly
creation limits are 20 per Agent and 60 per owner, shared across replicas.

## Calling and managing shared Agents

| Route | User Token permissions | Additional checks |
|---|---|---|
| `GET /collaboration/shared-agents` | `agents:read` | Current grant and matching snapshot |
| `GET /collaboration/shared-agents/by-slug/:slug` | `agents:read` | Current grant and matching snapshot |
| `POST /run`, `POST /runs` and `POST /runs/:id/replay` | `agents:run` plus `shared-agents:run` | Active private grant for new calls, enabled invitations and matching snapshot |
| `GET /collaboration/shared-agents/:agentId/runs` | `agents:read` and `runs:read` | Current manager grant and matching snapshot |
| `GET /collaboration/shared-agents/:agentId/alerts` | `agents:read` and `runs:read` | Current manager grant and matching snapshot |

To constrain access to another user's private Agent, use `agents:run` and
bind `shared-agents:run` to the target Agent ID. The original `agents:run`
resource restriction still rejects someone else's private Agent.

Web-created Tokens capture up to 256 active grant IDs and versions at
issuance. Updating scopes leaves that snapshot unchanged. Tokens issued
before a grant cannot use it. [CLI login](../CLI_AUTH.md) binds consent to
the displayed grant set and exchanges only grants still valid at redemption.

The shared directory returns `can_run` for current call authority. Runtime
`connection_status` is one of `offline`, `missing_feature`, `draining`,
`full` or `available`. For a private grant this calculation considers only
eligible workers. A synchronous call with online Workers lacking the feature
returns 409 `RUNTIME_FEATURE_REQUIRED`. An asynchronous call can wait and
notify the owner. Public and unlisted access keep their ordinary rules.

Run summaries exclude private workflow children and expose status, times,
caller ID, duration and error code.
Alert summaries expose type, recovery status, times and occurrence count.
Managers cannot read other callers' inputs, outputs, error bodies or full
Run details through these routes.

## Execution and revocation

Use the ordinary A2A or MCP call paths with the caller's authenticated
credentials. Private Agent cards remain hidden on public discovery routes.
An authenticated Agent Runtime proxy keeps its own Agent and creator
identity. Ordinary delegation and MCP tool bindings retain their existing
authorization checks.

Reuse the original idempotency key with the same request to recover an
already committed Run. For each new Run Core checks the creator, public
or unlisted visibility, existing MCP binding, then eligible private grant.
A replay evaluates the current authority. Grant ID, version and required
feature stay in Core. The Worker receives the normal Runtime assignment.

Revocation locks the grant, cancels affected Runs and traverses every
delegation layer, including finished intermediate Runs, in one transaction.
Owner views report `requested`, `stopped` or `unknown` from physical
cancellation evidence. A logical canceled status alone gives no assurance
that a process has stopped.

Only eligible first-party Web creations on `/run` or `/runs` can produce
a work-item origin. The deployment must enable work items and
`WORK_SOURCES_ENABLED`. Private grants additionally require
`WORK_P1_SOURCES_ENABLED`. Source eligibility is recorded at first insert.
Retries cannot create missing evidence. A qualifying success contributes
only its success status and finish time to a shared delivery. Revocation or
loss of eligibility closes the private mapping. The original Run keeps its
own retention and read rules.

An origin has a maximum lifetime of 180 days from Run creation. If a
qualifying request encounters a lock conflict or a local write failure
while saving the origin, the Run can still proceed. That Run remains
ineligible. The process-local `runtime.RunOriginLosses()` counter records
these failures without account or Run identifiers. Failure to persist
the required authorization record aborts Run creation.

## Reproduction

Use a disposable, fully migrated PostgreSQL database exclusively for this test
process. The integration suite truncates its fixtures. Set `TEST_DATABASE_URL`
and `RUNTIME_V2_TEST_DATABASE_URL` to that database and run the following
from the Core checkout.

```sh
go test -p 1 -count=1 -race -run 'TestCollaboration|TestAgentOwnerSettingsEndpoint' -v ./pkg/runtime
```

The [PostgreSQL CI job](../.github/workflows/ci.yml) runs the
`TestCollaboration` cases with the race detector. It rejects skipped
tests and checks each named scenario for a passing result.
