package catalogregistry

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agent"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
)

type skillBindRequest struct {
	AgentID           uuid.UUID `json:"agent_id"`
	Digest            string    `json:"digest"`
	ExpectedBindingID *string   `json:"expected_binding_id"`
}

type mcpBindRequest struct {
	AgentID            uuid.UUID `json:"agent_id"`
	ToolName           string    `json:"tool_name"`
	Remote             *int      `json:"remote"`
	EndpointAuthHeader string    `json:"endpoint_auth_header"`
	Acknowledged       bool      `json:"acknowledged"`
	ExpectedBindingID  string    `json:"expected_binding_id"`
}

func (h *Handler) signedIn(c echo.Context) (caller, error) {
	who, err := h.caller(c)
	if err != nil {
		return caller{}, err
	}
	if !who.present {
		return caller{}, httpx.Unauthorized("authentication required")
	}
	return who, nil
}

func (h *Handler) requireRuntimeAgent(ctx context.Context, owner, agentID uuid.UUID) error {
	var mode string
	err := h.pool.QueryRow(ctx, `SELECT connection_mode FROM agents WHERE id=$1 AND creator_id=$2`, agentID, owner).Scan(&mode)
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.NotFound("Agent not found")
	}
	if err != nil {
		return httpx.Internal("Agent lookup failed")
	}
	if mode != "runtime" {
		return catalogError(http.StatusBadRequest, "CATALOG_BIND_TARGET_INVALID", "only Runtime Agents can load skills and MCP tools")
	}
	return nil
}

func (h *Handler) bindSkill(c echo.Context) error {
	reg, who, err := h.registryFor(c)
	if err != nil {
		return err
	}
	if !who.present {
		return httpx.Unauthorized("authentication required")
	}
	ns, name, _, err := entryPath(c, "skills")
	if err != nil {
		return err
	}
	ver, err := version(c, "skills")
	if err != nil {
		return err
	}
	var req skillBindRequest
	if err := decodeBody(c, &req); err != nil {
		return err
	}
	if req.AgentID == uuid.Nil || !digestPattern.MatchString(req.Digest) {
		return catalogError(http.StatusBadRequest, "SKILL_PACKAGE_REQUEST_INVALID", "an Agent and a sha256 digest are required")
	}
	ctx := c.Request().Context()
	if err := h.requireRuntimeAgent(ctx, who.user.ID, req.AgentID); err != nil {
		return err
	}
	entry, err := h.fetchSkillVersion(ctx, reg, who, ns, name, ver, req.Digest)
	if err != nil {
		return err
	}
	imported, sourceDigest, found, err := h.packages.FindRegistryImport(ctx, who.user.ID, reg.URL, ns+"/"+name, ver)
	if err != nil {
		return err
	}
	if found && sourceDigest != req.Digest {
		return catalogError(http.StatusConflict, "SKILL_PACKAGE_SOURCE_CHANGED", "the catalog version differs from the copy imported earlier")
	}
	if !found {
		providers, err := h.packages.HostProviders(ctx, req.AgentID)
		if err != nil {
			return err
		}
		if len(providers) == 0 {
			providers = []string{"codex"}
		}
		imported, _, err = h.importSkillVersion(ctx, reg, who, entry, importRequest{Registry: reg.Name, Namespace: ns, Name: name, Version: ver, Digest: req.Digest}, providers)
		if err != nil {
			return err
		}
	}
	binding, err := h.packages.BindVersion(ctx, who.user.ID, req.AgentID, imported.PackageID, imported.VersionID, req.ExpectedBindingID)
	if err != nil {
		return err
	}
	status := http.StatusOK
	if binding.Created {
		status = http.StatusCreated
	}
	return c.JSON(status, map[string]any{"package_id": imported.PackageID, "version_id": imported.VersionID, "digest": imported.Digest, "binding": binding})
}

func (h *Handler) bindMCP(c echo.Context) error {
	who, err := h.signedIn(c)
	if err != nil {
		return err
	}
	var req mcpBindRequest
	if err := decodeBody(c, &req); err != nil {
		return err
	}
	req.ToolName = strings.TrimSpace(req.ToolName)
	if req.AgentID == uuid.Nil || req.ToolName == "" || len(req.ToolName) > 120 {
		return httpx.BadRequest("an Agent and a tool name are required")
	}
	if !req.Acknowledged {
		return httpx.BadRequest("Confirm that callers may use this tool through your Agent")
	}
	remote := -1
	if req.Remote != nil {
		if *req.Remote < 0 || *req.Remote > 32 {
			return httpx.BadRequest("invalid remote")
		}
		remote = *req.Remote
	}
	ctx := c.Request().Context()
	if err := h.requireRuntimeAgent(ctx, who.user.ID, req.AgentID); err != nil {
		return err
	}
	d, reg, who, err := h.loadDraft(ctx, c, remote)
	if err != nil {
		return err
	}
	if d.PlatformTool != nil {
		if req.ToolName != d.PlatformTool.Name {
			return catalogError(http.StatusUnprocessableEntity, "CATALOG_MCP_TOOL_UNKNOWN", "this MCP server does not offer the tool "+req.ToolName)
		}
		return h.grantMCP(c, who.user.ID, req, uuid.MustParse(d.PlatformAgentID))
	}
	if req.EndpointAuthHeader == "" {
		var existing uuid.UUID
		err := h.pool.QueryRow(ctx, `SELECT a.id FROM agents a JOIN agent_catalog_sources s ON s.agent_id=a.id
 WHERE a.creator_id=$1 AND a.connection_mode='mcp_server' AND a.lifecycle_status='active' AND a.mcp_tool_name=$2 AND a.endpoint_url=$3
 AND s.registry_url=$4 AND s.server_name=$5 AND s.server_version=$6 ORDER BY a.created_at DESC,a.id LIMIT 1`,
			who.user.ID, req.ToolName, d.EndpointURL, reg.URL, d.Server, d.Version).Scan(&existing)
		if err == nil {
			return h.grantMCP(c, who.user.ID, req, existing)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return httpx.Internal("MCP Agent lookup failed")
		}
		if d.EndpointAuthHeaderName != "" {
			return catalogError(http.StatusUnprocessableEntity, "CATALOG_MCP_CREDENTIAL_REQUIRED", "this MCP server needs a credential in "+d.EndpointAuthHeaderName)
		}
	}
	found, err := h.agents.DiscoverMCPTools(ctx, who.user.ID, &agent.DiscoverMCPToolsRequest{EndpointURL: d.EndpointURL, MCPTransport: d.MCPTransport,
		EndpointAuthHeader: req.EndpointAuthHeader, EndpointAuthHeaderName: d.EndpointAuthHeaderName})
	if err != nil {
		return err
	}
	var tool *agent.DiscoveredMCPTool
	for i := range found.Tools {
		if found.Tools[i].Name == req.ToolName {
			tool = &found.Tools[i]
			break
		}
	}
	if tool == nil {
		return catalogError(http.StatusUnprocessableEntity, "CATALOG_MCP_TOOL_UNKNOWN", "this MCP server does not offer the tool "+req.ToolName)
	}
	if tool.InputSchemaError != "" {
		return catalogError(http.StatusUnprocessableEntity, "CATALOG_MCP_TOOL_SCHEMA_INVALID", tool.InputSchemaError)
	}
	schema, err := json.Marshal(tool.InputSchema)
	if err != nil {
		return httpx.Internal("MCP tool schema could not be stored")
	}
	description := strings.TrimSpace(tool.Description)
	if description == "" {
		description = d.Description
	}
	if len([]rune(description)) > 500 {
		description = string([]rune(description)[:500])
	}
	slug := d.Slug
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
	if len(slug) > 80-len(suffix)-1 {
		slug = strings.Trim(slug[:80-len(suffix)-1], "-")
	}
	create := &agent.CreateAgentRequest{Slug: slug + "-" + suffix, Name: d.Name, Description: description, EndpointURL: d.EndpointURL,
		EndpointAuthHeader: req.EndpointAuthHeader, Tags: []string{"mcp"}, Visibility: "private", ConnectionMode: "mcp_server",
		MCPToolName: req.ToolName, MCPTransport: d.MCPTransport, EndpointAuthHeaderName: d.EndpointAuthHeaderName}
	if err := validateCreate(create); err != nil {
		return err
	}
	var granted mcpbinding.Tool
	resp, err := h.agents.CreateAgentWithin(ctx, who.user.ID, create, func(ctx context.Context, tx pgx.Tx, agentID uuid.UUID) error {
		if _, err := tx.Exec(ctx, `INSERT INTO agent_catalog_sources(agent_id,registry_url,server_name,server_version) VALUES($1,$2,$3,$4)`, agentID, reg.URL, d.Server, d.Version); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO agent_capabilities(agent_id,input_schema,output_schema,summary) VALUES($1,$2,'{"type":"object"}'::jsonb,$3)`, agentID, schema, tool.Title); err != nil {
			return err
		}
		var err error
		granted, _, err = h.bindings.Grant(ctx, tx, who.user.ID, req.AgentID, agentID, req.ExpectedBindingID)
		return bindingError(err)
	})
	if err != nil {
		return err
	}
	return c.JSON(http.StatusCreated, map[string]any{"mcp_agent_id": resp.ID, "binding": granted})
}

func (h *Handler) grantMCP(c echo.Context, owner uuid.UUID, req mcpBindRequest, target uuid.UUID) error {
	ctx := c.Request().Context()
	var granted mcpbinding.Tool
	var created bool
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		var err error
		granted, created, err = h.bindings.Grant(ctx, tx, owner, req.AgentID, target, req.ExpectedBindingID)
		return err
	})
	if err != nil {
		return bindingError(err)
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	return c.JSON(status, map[string]any{"mcp_agent_id": target, "binding": granted})
}

func bindingError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.NotFound("Agent not found")
	}
	var he *httpx.HTTPError
	if errors.As(err, &he) {
		return he
	}
	return httpx.Internal("MCP binding could not be saved")
}
