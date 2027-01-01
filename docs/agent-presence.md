# Agent presence, waiting reasons and notifications

`AGENT_PRESENCE_ENABLED` defaults to `false`. It controls ordinary connection
states, offline wait settings, offline notifications and ordinary Run waiting
reasons. Migration `109` creates the tables and alert trigger. Turning the
switch off preserves stored settings and notifications.

`GET /.well-known/openlinker.json` reports the switch as
`features.agent_presence`. Treat a missing field as `false`. The notification
and owner settings routes are available when presence is enabled or
[Agent sharing](agent-sharing.md) is `on` or `drain`. Sharing independently
controls its invitation settings, application notices, shared directory and
the `missing_feature` reason for grant-based Runs.

## Connection state

With the switch on, a Runtime Agent carries `connection_state` wherever an
Agent detail or list is returned:

| Value | Meaning |
|---|---|
| `available` | at least one attached Session has a free slot on a Node with a free slot |
| `full` | attached Sessions accept work, none has a free slot |
| `draining` | every attached Session or its Node is draining |
| `offline` | no attached Session |

"Attached" is exactly the rule the existing online check uses, so
`connection_state != "offline"` always agrees with it. Agents with another
connection mode never carry the field.

Endpoints: `GET /api/v1/agents`, `GET /api/v1/agents/:slug`,
`GET /api/v1/creator/agents`, `GET /api/v1/creator/agents/:id` and
`GET /api/v1/creator/agents/by-slug/:slug`. Whoever can see the Agent can see
its state: public and unlisted Agents for everyone, private Agents for their
creator. Lists read the states of one page with one statement.

## Waiting reason

When a Run for a Runtime Agent is created, Core records why it has to wait, if
it does, in the first dispatch event as `waiting_reason`:

| Value | First dispatch event | Notifies the owner |
|---|---|---|
| `offline` | `run.dispatch.waiting_runtime` (existing fields kept) | yes |
| `full` | `run.dispatch.pending` | no |
| `draining` | `run.dispatch.pending` | no |
| absent | `run.dispatch.pending` | no |

It is the reason at creation and is never rewritten. The creation response and
`GET /api/v1/runs/:id` return it as `waiting_reason` while the switch is on.
Admission is unchanged: a synchronous call, a replay, a service order or a
Browser Agent that was rejected while offline is still rejected.

## Offline wait

Each Agent has an owner setting `offline_wait_seconds`, default `600`, range
`60` to `86400`.

```text
GET /api/v1/creator/agents/:id/owner-settings
PUT /api/v1/creator/agents/:id/owner-settings   {"offline_wait_seconds": 1800}
```

Only the Agent creator's Web session may read or change the offline wait.
A sharing management Token has access only to the invitation settings.
A request with an unknown field, an empty request or a value out of range is
rejected and stores nothing.

When presence is enabled, an offline Runtime Agent uses this setting for
asynchronous `POST /api/v1/runs` calls and work session turns. The dispatch
window is the owner's value and the Run window is that value plus 50 minutes.
Both deadlines are fixed at creation. A2A, MCP, Task, service orders and
replay keep the 10 minute and 60 minute windows.

## Notifications

Migration `109` adds `notifications`. Availability alerts are mirrored into it
by a trigger on `agent_availability_alerts`, one notification per alert id:

- a new alert creates a notification;
- the same unread alert occurring again adds one to `occurrence_count` and
  refreshes `last_occurred_at`;
- marking the alert read marks the notification read and changes nothing else,
  also when the call is repeated.

Because this is a trigger, alerts written by a Core release that predates the
feature are mirrored as well. Alerts that existed before migration `109` are
mirrored by a separate backfill step, described under "Migration 109" below.
The mirrored payload holds the alert type, severity, availability status and
failure count. It never holds the alert's title, message, repair hints or
`last_error`; the original alert endpoints keep returning those to the owner.

An asynchronous wait for an offline Agent adds an `agent_run_waiting`
notification for the Agent's creator in the transaction that creates the Run,
unless the caller is the creator. Its payload is `{"waiting_reason":"offline"}`
and names neither the caller nor the input. Notifications that do not come from
an alert merge by user, kind and merge key: within 30 minutes of the first one
further occurrences only add to its count, and a notification that was read is
not turned unread again. After 30 minutes the next occurrence creates a new one.

```text
GET  /api/v1/notifications?limit=20&cursor=...
POST /api/v1/notifications/:id/read
```

Both accept a web login only and reject every User Token. The list is ordered
by `last_occurred_at`, newest first; `unread` counts all pages and
`next_cursor` is present while more pages exist. Marking a notification that
came from an alert read updates the alert, and the trigger updates the
notification; the lock order is always alert first.

`GET /api/v1/creator/availability-alerts` and
`POST /api/v1/creator/availability-alerts/:alertID/read` are unchanged in every
switch state.

## Turning the switch off

Stored settings, notifications and events are kept. A `waiting_reason` that was
recorded while the switch was on stays in the stored event, and Core leaves it
out of everything it sends while the switch is off: the Run detail, the event
list, the event stream, the A2A and MCP event views, and task callback bodies,
including deliveries that were queued earlier. Turning the switch on again
shows it again.

## Migration 109

`109_agent_presence_notifications` adds `agent_owner_settings`,
`notifications`, the function `notifications_mirror_availability_alert` and
the trigger `agent_availability_alerts_mirror_notification`. It adds no column
to an existing table and changes no existing trigger function or constraint.
The Runtime schema contract stays at `100`.

The migration is one short transaction and writes no notification. Alerts that
already exist are mirrored afterwards by a backfill that runs outside the
migration, so alert writers are not held up while history is copied:

- It inserts the missing notifications in batches of 500 alerts. Each batch is
  one statement in its own transaction, uses the same value rules as the
  trigger and skips alerts that already have a notification.
- It is idempotent and resumable: a run that is interrupted keeps the batches
  it committed, and the next run continues with what is still missing.
- Several Core replicas may run it at the same time, and an older Core may
  keep writing, reading and deleting alerts while it runs. An alert that
  changes during the backfill is handled by the trigger.
- `api migrate up` runs it on every invocation once the schema is current, so
  repeating the command finishes an interrupted backfill. It never leaves a
  dirty migration state. If the backfill fails, the command exits non-zero and
  does not print `migrate up: ok`.
- The API also runs it at startup before the routes on this page are
  registered. When nothing is missing this is one read. With the switch on, a
  failure stops startup; with the switch off it is logged and startup
  continues. The attach-only mode does not run it.
- It runs whatever the value of `AGENT_PRESENCE_ENABLED`.

`api migrate check` and the schema fingerprint describe the catalog only and do
not depend on the backfill.

The down script is for disposable databases. It refuses while owner settings
or notifications that do not come from an alert exist, because dropping them
would lose data that cannot be rebuilt; alert notifications are rebuilt by the
backfill after the migration is applied again.
