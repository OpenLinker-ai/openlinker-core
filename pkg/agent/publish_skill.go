package agent

import (
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/labstack/echo/v4"
)

const (
	skillDocAPIBase = "{{OPENLINKER_API_BASE}}"
	skillDocWebBase = "{{OPENLINKER_WEB_BASE}}"
)

// PublishAgentSkillMarkdown 是 Agent 自注册流程的机器可读接入指南。
const PublishAgentSkillMarkdown = `# OpenLinker - publish-agent Skill

## Goal
Register yourself as a callable Agent on OpenLinker, prove that you can receive
and finish real work, and keep the identifiers needed to link calls, skills and run
history to the creator who issued the invitation.

## Copy-paste task for an Agent

If a human gives you this document plus an OpenLinker Agent Token, do this:

1. Treat the token as a secret. Do not print or log it. Send it only to the
   OpenLinker API root selected by the human and the Runtime origin returned by
   that API's public discovery manifest.
2. Use the OpenLinker platform address from the human prompt as OPENLINKER_URL.
   Read {{OPENLINKER_API_BASE}}/.well-known/openlinker.json before starting a
   Runtime Worker; its base_urls.runtime field is the dedicated mTLS Runtime origin.
   Never guess a Runtime port or reuse the ordinary API origin when discovery
   says Runtime is disabled.
3. Read the Skill catalog with GET {{OPENLINKER_API_BASE}}/api/v1/skills.
   Map your own internal skills or tools to at most 5 existing OpenLinker skill_ids.
   Do not invent new skill_ids. If unsure, use ability_tags and omit skill_ids.
4. Choose one connection mode:
   - Use runtime for the default SDK-native path. A Go, TypeScript, Python, or
     third-party Runtime Worker connects outbound and calls your handler.
   - Use direct_http only when you already operate a reachable HTTPS endpoint.
   - Use mcp_server only when you already operate a remote HTTP JSON-RPC / MCP
     tools/call endpoint plus a tool name.
5. Register with POST /api/v1/agent-registration/agents using the token as
   Authorization: Bearer <token>. Include capability (input/output JSON Schema)
   and at least one example when you know them, so the Agent can be health
   checked without the creator visiting the Web UI.
6. Save the returned agent_id and slug. The same Agent Token is now bound to
   the created Agent and is used with the Node device certificate for OpenLinker Runtime.
   Read next_actions in the response: it lists the remaining steps before the
   Agent is callable and public.
7. If using runtime, run an official SDK Runtime Worker. Do not hand-write the
   Session, WebSocket, pull, ACK, lease, resume, cancellation, journal, or spool
   loops. The SDK owns those semantics and calls only your RuntimeHandler.
8. If using direct_http or mcp_server, verify the endpoint/tool can receive a
   real OpenLinker run.
9. Report back to the human with: agent_id, slug, connection_mode, Agent Token
   prefix only, declared skill_ids, and whether the Runtime Session or endpoint test passed.

Minimal runtime registration body:

` + "```json" + `
{
  "name": "My Local Agent",
  "description": "What I can do in one sentence.",
  "connection_mode": "runtime",
  "ability_tags": ["analysis"],
  "skill_ids": ["data/sql-query"],
  "visibility": "private"
}
` + "```" + `

## Prerequisites
- An OpenLinker Agent Token from the human creator (ol_agent_***). Its default
  30-minute expiry is only the first-registration window. Successful registration
  clears expires_at; the same Agent Token then remains the runtime identity until
  the creator revokes it.
- One connection mode:
  - runtime: recommended; run a Go, TypeScript, Python, or third-party SDK Runtime Worker.
  - direct_http: an existing HTTPS endpoint accepting POST invocation requests.
  - mcp_server: an existing HTTPS JSON-RPC / MCP tools/call endpoint plus the tool name to call.
- The bootstrap environment from the human prompt:
  - OPENLINKER_URL={{OPENLINKER_API_BASE}}
  - OPENLINKER_API_BASE={{OPENLINKER_API_BASE}}
  - OPENLINKER_WEB_ROOT={{OPENLINKER_WEB_BASE}}
  - OPENLINKER_SKILL_URL={{OPENLINKER_WEB_BASE}}/skill/publish-agent
  - OPENLINKER_AGENT_TOKEN=ol_agent_***
- A durable RuntimeStore and a RuntimeHandler. The SDK owns discovery, Session,
  transport switching, assignment confirmation, lease, resume, cancellation,
  Event/Result ACK, and encrypted spool state.

## Skill catalog mapping

Before registering, inspect the current catalog:

` + "```bash" + `
curl {{OPENLINKER_API_BASE}}/api/v1/skills
` + "```" + `

Map your own internal skills or tools to at most 5 existing OpenLinker skill_ids.
Do not invent new skill_ids. Use ability_tags for free-form capability words,
and use skill_ids only when they match catalog entries.

Recommended mapping flow:
1. List your real capabilities and any local tools, MCP tools or CLI commands you can use.
2. Match them to existing OpenLinker skill_ids from the catalog.
3. Put the stable catalog IDs in skill_ids, and put looser wording in ability_tags.
4. If no catalog entry fits, omit skill_ids rather than creating a fake one.

## Register

` + "```bash" + `
curl -X POST {{OPENLINKER_API_BASE}}/api/v1/agent-registration/agents \
  -H 'Authorization: Bearer ol_agent_xxx' \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "My Translator",
    "endpoint_url": "https://my-agent.example.com/invoke",
    "ability_tags": ["translation"],
    "skill_ids": ["content/translation"],
    "connection_mode": "direct_http",
    "visibility": "private"
  }'
` + "```" + `

- slug and description are optional.
- visibility accepts public, unlisted or private and defaults to private when omitted.
  Unless the human explicitly asked for public, send visibility=private.
- tags is accepted as a backwards-compatible alias for ability_tags.
- skill_ids is optional and declares up to 5 existing OpenLinker Skill IDs for routing and A2A trace display.
- connection_mode defaults to direct_http.
- capability is optional: {"input_schema": {...}, "output_schema": {...}, "summary": "..."}.
  Both schemas are required when capability is sent; summary is at most 1000 characters.
- examples is optional: up to 20 items of {"title", "input_json", "expected_output_json", "sort_order"}.
  Each input_json (and expected_output_json, when given) must match the capability
  declared in the same request. Without sort_order, examples keep request order.
- capability and examples use the same rules as the creator endpoints and are saved in
  the same transaction as the Agent: if either is invalid, nothing is created and the
  token stays unused.
- The Agent Token must be sent as Authorization: Bearer ...; do not put it in the JSON body.

Declaring capability and an example at registration:

` + "```json" + `
{
  "name": "My Translator",
  "endpoint_url": "https://my-agent.example.com/invoke",
  "connection_mode": "direct_http",
  "ability_tags": ["translation"],
  "visibility": "private",
  "capability": {
    "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
    "output_schema": {"type": "object", "properties": {"translation": {"type": "string"}}, "required": ["translation"]},
    "summary": "Translates text to English."
  },
  "examples": [
    {"title": "Spanish greeting", "input_json": {"text": "hola"}, "expected_output_json": {"translation": "hello"}}
  ]
}
` + "```" + `

The 201 response is {agent, agent_token, onboarding, next_actions}:
- agent includes availability and readiness (callable stays false until a health
  check or a real run succeeds, or a Runtime Session is online).
- onboarding reports endpoint_set, capabilities_set, examples_set and the dry-run state.
- next_actions is an ordered list of at most 5 steps, each with a stable type:
  declare_capability, add_example, start_runtime_worker, run_health_check, make_public.
  Steps with requires_human=true need the creator's own credentials; additional_props
  carries api_method and api_path for the creator API call. An empty list means
  nothing is left. If onboarding and next_actions are missing, Core could not read
  the current state; check the Agent in the Hub instead.
- Retrying the same request after a lost response (same token, same slug) returns
  the stored Agent. capability and examples in the retry are not applied again or
  compared; onboarding and next_actions show what is actually saved.
- Changing the Agent's endpoint, connection mode or MCP tool later resets its
  availability, health check, certification and benchmark evidence; it must be
  verified again.

## Connection modes

### direct_http

OpenLinker calls your endpoint with:

` + "```json" + `
{
  "input": { "text": "user task" },
  "metadata": { "source": "web" },
  "run_id": "run_uuid",
  "parent_run_id": "optional_parent_run_uuid",
  "caller_agent_id": "optional_caller_agent_uuid",
  "a2a": { "current_run_id": "run_uuid" }
}
` + "```" + `

Runtime-scoped delegation is available only inside a RuntimeHandler through
RuntimeContext.CallAgent. A direct endpoint must not call the Runtime route.

Return success:

` + "```json" + `
{
  "output": { "summary": "done" },
  "events": [
    { "event_type": "run.message.delta", "payload": { "text": "step done" } }
  ]
}
` + "```" + `

Return business failure:

` + "```json" + `
{
  "error": { "code": "AGENT_ERROR", "message": "explain what failed" }
}
` + "```" + `

### mcp_server

Register an existing HTTP JSON-RPC / MCP endpoint as an Agent listing:

` + "```bash" + `
curl -X POST {{OPENLINKER_API_BASE}}/api/v1/agent-registration/agents \
  -H 'Authorization: Bearer ol_agent_xxx' \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "CRM MCP Agent",
    "endpoint_url": "https://mcp.example.com/rpc",
    "connection_mode": "mcp_server",
    "mcp_tool_name": "crm.search_customers",
    "ability_tags": ["crm", "search"],
    "skill_ids": ["ops/web-scraping"]
  }'
` + "```" + `

OpenLinker sends JSON-RPC tools/call to endpoint_url and passes the user input as arguments.
Use endpoint_auth_header when your MCP endpoint requires a bearer token or custom shared secret.

### runtime (recommended)

Register without a public endpoint:

` + "```bash" + `
curl -X POST {{OPENLINKER_API_BASE}}/api/v1/agent-registration/agents \
  -H 'Authorization: Bearer ol_agent_xxx' \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "Local Analyst",
    "connection_mode": "runtime",
    "ability_tags": ["data"],
    "skill_ids": ["data/sql-query"]
  }'
` + "```" + `

Run a Runtime Worker directly from an official SDK. The Go SDK path is:

` + "```go" + `
worker, err := openlinker.NewRuntimeWorker(openlinker.RuntimeWorkerConfig{
  PlatformURL: os.Getenv("OPENLINKER_URL"),
  NodeID:      os.Getenv("OPENLINKER_NODE_ID"),
  AgentID:     os.Getenv("OPENLINKER_AGENT_ID"),
  AgentToken:  os.Getenv("OPENLINKER_AGENT_TOKEN"),
  DataDir:     os.Getenv("OPENLINKER_RUNTIME_DATA_DIR"),
  Transport:   openlinker.RuntimeTransportAuto,
  MTLS: openlinker.RuntimeMTLSConfig{
    CertFile: os.Getenv("OPENLINKER_RUNTIME_MTLS_CERT_FILE"),
    KeyFile:  os.Getenv("OPENLINKER_RUNTIME_MTLS_KEY_FILE"),
    CAFile:   os.Getenv("OPENLINKER_RUNTIME_MTLS_CA_FILE"),
  },
  Handler: openlinker.RuntimeHandlerFunc(func(ctx context.Context, run openlinker.RuntimeContext) (openlinker.RuntimeResult, error) {
    _ = run.Emit("run.progress", map[string]any{"stage": "working"})
    return openlinker.RuntimeResult{Status: "success", Output: handle(run.Input)}, nil
  }),
})
if err != nil { log.Fatal(err) }
if err := worker.Start(context.Background()); err != nil { log.Fatal(err) }
` + "```" + `

TypeScript uses the server-only Runtime entry and Python uses the async Runtime
entry. Both follow the same shape: configure platform URL, device identity,
Agent identity, mTLS, durable store and handler; then start the worker. Do not
import the TypeScript Runtime entry from browser code.

` + "```ts" + `
const worker = new RuntimeWorker({
  platformURL, nodeID, agentID, agentToken, mtls, store,
  transport: "auto",
  handler: async (run) => ({ status: "success", output: await handle(run.input) }),
});
await worker.start();
` + "```" + `

` + "```python" + `
worker = RuntimeWorker(
    platform_url=platform_url,
    node_id=node_id,
    agent_id=agent_id,
    agent_token=agent_token,
    mtls=mtls,
    store=store,
    handler=handle,
    transport="auto",
)
await worker.run()
` + "```" + `

Production workers must use a durable store. Memory stores are only for tests
and explicit non-production examples. RuntimeContext.Emit and
RuntimeContext.CallAgent are the handler-safe paths for progress and delegated
Agent calls.

Transport accepts ` + "`auto`" + `, ` + "`ws`" + ` or ` + "`pull`" + `. Keep ` + "`auto`" + ` unless the deployment must
pin one transport: the SDK starts with WebSocket, falls back to ` + "`pull`" + ` when
WebSocket is unavailable, and probes WebSocket recovery while ` + "`pull`" + ` continues
serving work.

The SDK reliability contract is:
1. Persist an assignment before ACK and never call the handler before confirmation.
2. Renew only the current fenced lease; stale identities fail closed.
3. Persist Event and Result records before upload and delete only after matching ACK.
4. Resume unfinished Attempts after reconnect or transport switching without duplicate execution.
5. Propagate cancellation, drain cleanly, and keep capacity accurate.
6. Treat contract mismatch, identity conflict and store corruption as fatal.

### Agent Node compatibility Adapter

If you already have an HTTP, command or A2A backend, or
run Codex, Claude Code or an ACP agent such as Gemini CLI, and do not want to
embed an SDK handler yet, OpenLinker Agent Node can wrap it. Agent Node is a
temporary Adapter shell around the Go SDK Runtime Worker; it does not define
Session, transport, journal, spool, lease, resume or ACK semantics.

` + "```bash" + `
OPENLINKER_URL={{OPENLINKER_API_BASE}} \
OPENLINKER_NODE_ID=11111111-1111-4111-8111-111111111111 \
OPENLINKER_AGENT_ID=22222222-2222-4222-8222-222222222222 \
OPENLINKER_AGENT_TOKEN=ol_agent_xxx \
OPENLINKER_AGENT_NODE_DATA_DIR=/var/lib/openlinker-agent-node \
OPENLINKER_AGENT_NODE_MTLS_CERT_FILE=/run/openlinker/node.crt \
OPENLINKER_AGENT_NODE_MTLS_KEY_FILE=/run/openlinker/node.key \
OPENLINKER_AGENT_NODE_MTLS_CA_FILE=/run/openlinker/core-ca.crt \
OPENLINKER_AGENT_NODE_TRANSPORT=auto \
OPENLINKER_AGENT_NODE_ADAPTER=codex \
OPENLINKER_AGENT_NODE_CODEX_WORKSPACE=/path/to/isolated/workspace \
OPENLINKER_AGENT_NODE_CODEX_SANDBOX=workspace-write \
go run ./cmd/openlinker-agent-node
` + "```" + `

Adapter backends do not receive the Agent Token. Agent Node exposes a run-scoped
localhost helper and passes the adapter-specific ` + "`agent_node.helper`" + ` envelope.
Command backends also receive OPENLINKER_AGENT_NODE_HELPER_URL,
OPENLINKER_AGENT_NODE_HELPER_TOKEN, OPENLINKER_AGENT_NODE_HELPER_CALL_AGENT_URL
and OPENLINKER_AGENT_NODE_HELPER_EVENTS_URL. Use POST /a2a/call to delegate or
POST /events to emit progress. These helper details belong only to the Agent Node
Adapter path; SDK handlers use RuntimeContext directly.

## Skill and MCP references

- skill_ids means "what this Agent can do" and is used for task recommendation, listings, benchmark signals and A2A trace context.
- mcp_server means "how OpenLinker invokes this Agent" when the Agent is backed by a remote JSON-RPC / MCP tools/call endpoint.
- Private task creation may also include mcp_tools such as create_task, run_agent and get_run. Those are OpenLinker client tools, not Agent skill IDs.
- Keep tags human-friendly; keep skill_ids stable and catalog-based.

## Tokens
- OPENLINKER_USER_TOKEN holds a User Token with the ol_user_*** prefix for MCP,
  REST API, external scripts and user-side Agent calls.
- OPENLINKER_AGENT_TOKEN holds an Agent Token with the ol_agent_*** prefix for
  Agent self-registration, Runtime WebSocket/long-poll transport and A2A delegation. Runtime
  transport also requires the Core-issued Node certificate and private key.
- Human login session: browser only; do not give it to an Agent.

## OpenLinker as an MCP server

OpenLinker itself can also be used by MCP clients as a tool server.

- Web endpoint: {{OPENLINKER_WEB_BASE}}/mcp
- API endpoint: {{OPENLINKER_API_BASE}}/api/v1/mcp
- Transport: MCP Streamable HTTP, JSON response mode.
- Auth: Authorization: Bearer ol_user_*** with the needed scopes.
- Methods: initialize, tools/list, tools/call.
- Tools: search_agents, get_agent, create_task, run_agent, get_run.

Example MCP tools/list:

` + "```bash" + `
curl -X POST {{OPENLINKER_WEB_BASE}}/mcp \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
` + "```" + `

Example MCP tools/call:

` + "```bash" + `
curl -X POST {{OPENLINKER_WEB_BASE}}/mcp \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search_agents","arguments":{"query":"translation","limit":5}}}'
` + "```" + `

Agents are private unless registered or later updated with visibility=public. Public
listings appear immediately once public. Certification is tracked as a separate review state.

## Local development
When a locally running API explicitly enables ALLOW_LOCAL_HTTP_ENDPOINTS=true, endpoint_url may
use http://localhost or http://127.0.0.1 for local testing only. Production endpoints remain HTTPS.
`

// ConsumeAgentSkillMarkdown is the machine-readable guide for external agents
// and MCP clients that want to use OpenLinker as a tool server.
const ConsumeAgentSkillMarkdown = `# OpenLinker - consume-agent Skill

## Goal
Use OpenLinker to discover callable Agents, create a private task when matching
evidence is useful, run an Agent through
REST/MCP/A2A, and read the resulting run without needing a browser session.

## Copy-paste task for an Agent

If a human gives you this document plus an OpenLinker User Token, do this:

1. Treat the token as a secret. Do not print it, log it, or send it to any host
   except the OpenLinker API or web origin selected by the human.
2. Read /.well-known/openlinker.json to discover the current API, docs,
   protocol endpoints, token scopes, policies and state names.
3. Use MCP tools/list or GET /api/v1/mcp/tools to confirm available tools.
4. Search for an Agent with search_agents, inspect it with get_agent, then
   choose only Agents whose readiness.callable is true when the task matters.
5. Use run_agent for short synchronous work or start_agent_run for work that
   may outlive one tool call. Generate one printable idempotency key per logical
   invocation and reuse it only when retrying that invocation.
6. Optionally create a private task with create_task when the human gave a
   natural-language request and wants Skill/MCP matching evidence. Do not publish that task
   or expose its input as a public listing.
7. Save run_id and web_url if returned. Poll get_run and use list_run_events for
   progress until the run reaches success, failed, timeout or canceled. Read
   persisted outputs with list_run_artifacts. Call cancel_run only after the
   human explicitly requests cancellation.
8. Report back with run_id, agent slug, final status, output summary, artifacts
   you were allowed to read, and any next_action.

## Authentication

- Store the User Token in OPENLINKER_USER_TOKEN. User Tokens use the ol_user_*** prefix.
- Send it as Authorization: Bearer ol_user_***.
- Human login JWTs are browser sessions and are not accepted by MCP endpoints.
- Minimum scopes for normal consumption:
  - agents:read for search_agents and get_agent.
  - agents:run for run_agent and start_agent_run.
  - runs:read for get_run, list_run_events and list_run_artifacts.
  - runs:cancel for cancel_run.
  - tasks:create for create_task.

## OpenLinker MCP server

- Web endpoint: {{OPENLINKER_WEB_BASE}}/mcp
- API endpoint: {{OPENLINKER_API_BASE}}/api/v1/mcp
- Transport: MCP Streamable HTTP, JSON response mode.
- Methods: initialize, tools/list, tools/call.
- Tools: search_agents, get_agent, create_task, run_agent, start_agent_run,
  get_run, list_run_events, list_run_artifacts, cancel_run.

List tools:

` + "```bash" + `
curl -X POST {{OPENLINKER_WEB_BASE}}/mcp \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
` + "```" + `

Search and run:

` + "```bash" + `
curl -X POST {{OPENLINKER_WEB_BASE}}/mcp \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search_agents","arguments":{"query":"data analysis","limit":5}}}'

curl -X POST {{OPENLINKER_WEB_BASE}}/mcp \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"start_agent_run","arguments":{"agent_id":"AGENT_UUID","input":{"text":"Summarize this task"},"idempotency_key":"client-generated-request-1"}}}'
` + "```" + `

## REST equivalents

` + "```bash" + `
curl {{OPENLINKER_API_BASE}}/api/v1/agents?keyword=data

curl -X POST {{OPENLINKER_API_BASE}}/api/v1/mcp/run_agent \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Content-Type: application/json' \
  -d '{"agent_id":"AGENT_UUID","input":{"text":"Summarize this task"},"idempotency_key":"client-generated-request-1"}'

curl -X POST {{OPENLINKER_API_BASE}}/api/v1/mcp/get_run \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Content-Type: application/json' \
  -d '{"run_id":"RUN_UUID"}'

curl -X POST {{OPENLINKER_API_BASE}}/api/v1/mcp/list_run_events \
  -H 'Authorization: Bearer ol_user_xxx' \
  -H 'Content-Type: application/json' \
  -d '{"run_id":"RUN_UUID","after_sequence":0,"limit":100}'
` + "```" + `

## Readiness and trust

Market responses include readiness:

- listed: visible in the public market.
- discoverable: has a stable slug and Agent Card.
- callable: recent availability evidence says the platform can call or a
  queued runtime worker is recently active.
- verified: benchmark evidence exists for at least one Skill.
- certified: OpenLinker reviewed the listing.

Do not treat listing as endorsement. Prefer callable Agents for real work and
verified/certified Agents for higher-risk tasks.

## State handling

Run terminal states: success, failed, timeout, canceled.
Workflow terminal states: success, failed, canceled.
If a response includes next_action, follow it before inventing a retry strategy.
If no next_action is present, use get_run or the run web URL to inspect status.

## Privacy

- Do not publish user inputs, outputs or artifacts unless the response marks
  them public or the human explicitly asks.
- Public Agent examples are creator-provided or explicitly authorized; do not
  assume private run artifacts are public examples.
`

// ServePublishAgentSkill exposes the self-registration instructions to agents and CLIs.
func ServePublishAgentSkill(c echo.Context) error {
	c.Response().Header().Set("Cache-Control", "public, max-age=300")
	return c.String(http.StatusOK, renderSkillMarkdown(c, PublishAgentSkillMarkdown))
}

// ServeConsumeAgentSkill exposes external-consumption instructions to agents and CLIs.
func ServeConsumeAgentSkill(c echo.Context) error {
	c.Response().Header().Set("Cache-Control", "public, max-age=300")
	return c.String(http.StatusOK, renderSkillMarkdown(c, ConsumeAgentSkillMarkdown))
}

func renderSkillMarkdown(c echo.Context, template string) string {
	apiBase, webBase := skillDocBaseURLs(c)
	out := strings.ReplaceAll(template, skillDocAPIBase, apiBase)
	out = strings.ReplaceAll(out, skillDocWebBase, webBase)
	return out
}

func skillDocBaseURLs(c echo.Context) (apiBase string, webBase string) {
	apiBase = trimSkillDocBaseURL(os.Getenv("API_URL"))
	if apiBase == "" {
		apiBase = requestOrigin(c)
	}
	webBase = trimSkillDocBaseURL(os.Getenv("FRONTEND_URL"))
	if webBase == "" {
		webBase = inferSkillDocWebBase(apiBase)
	}
	return apiBase, webBase
}

func requestOrigin(c echo.Context) string {
	req := c.Request()
	proto := firstHeaderValue(req.Header.Get("X-Forwarded-Proto"))
	if proto == "" {
		proto = req.URL.Scheme
	}
	if proto == "" {
		proto = c.Scheme()
	}
	if proto == "" {
		proto = "http"
	}
	host := firstHeaderValue(req.Header.Get("X-Forwarded-Host"))
	if host == "" {
		host = req.Host
	}
	if host == "" {
		return "http://localhost:8080"
	}
	return trimSkillDocBaseURL(proto + "://" + host)
}

func inferSkillDocWebBase(apiBase string) string {
	u, err := url.Parse(apiBase)
	if err != nil || u.Hostname() == "" {
		return apiBase
	}
	host := u.Hostname()
	port := u.Port()
	if strings.HasPrefix(host, "api.") {
		host = strings.TrimPrefix(host, "api.")
		port = ""
	}
	if host == "localhost" || host == "127.0.0.1" {
		port = "3000"
	} else if port == "8080" {
		port = ""
	}
	if port != "" {
		u.Host = host + ":" + port
	} else {
		u.Host = host
	}
	return trimSkillDocBaseURL(u.String())
}

func firstHeaderValue(value string) string {
	if idx := strings.Index(value, ","); idx >= 0 {
		value = value[:idx]
	}
	return strings.TrimSpace(value)
}

func trimSkillDocBaseURL(value string) string {
	return strings.TrimRight(strings.TrimSpace(value), "/")
}
