# Agent presence, waiting reasons and notifications

Everything on this page is controlled by one deployment switch:

```bash
AGENT_PRESENCE_ENABLED=false   # default
```

While the switch is off, every existing response, Run event, deadline window
and route is the same as before this feature existed. Migration `109` always
creates the tables and the alert trigger, and turning the switch off never
deletes stored settings or notifications.

`GET /.well-known/openlinker.json` reports the switch as
`features.agent_presence`. A client that does not find the field must treat it
as `false` and must not call the routes below.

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

Both use the credential rule of the existing update-Agent endpoint (web login,
creator only). A request with an unknown field, an empty request or a value out
of range is rejected and stores nothing.

The setting is used only when all of these hold: the switch is on, the Agent is
a Runtime Agent, the waiting reason is `offline`, and the Run was created by the
asynchronous REST entry `POST /api/v1/runs`. Then the dispatch window is the
owner's value and the run window is that value plus 50 minutes. Both deadlines
are fixed at creation. A2A, MCP, Task, service orders and replay keep the
10 minute and 60 minute windows.

## Notifications

Migration `109` adds `notifications`. Availability alerts are mirrored into it
by a trigger on `agent_availability_alerts`, one notification per alert id:

- a new alert creates a notification;
- the same unread alert occurring again adds one to `occurrence_count` and
  refreshes `last_occurred_at`;
- marking the alert read marks the notification read and changes nothing else,
  also when the call is repeated.

Because this is a trigger, alerts written by a Core release that predates the
feature are mirrored as well. Existing alerts are backfilled by the migration.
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

## Migration 109

`109_agent_presence_notifications` adds `agent_owner_settings`,
`notifications`, the function `notifications_mirror_availability_alert` and
the trigger `agent_availability_alerts_mirror_notification`, then backfills
existing alerts. It adds no column to an existing table and changes no
existing trigger function or constraint. The Runtime schema contract stays at
`100`.

The down script is for disposable databases. It refuses while owner settings
or notifications that do not come from an alert exist, because dropping them
would lose data that cannot be rebuilt; alert notifications are rebuilt by the
backfill when the migration is applied again.
