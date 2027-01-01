package runtime

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/labstack/echo/v4"
)

type interactionWaitKey struct{}

func WithInteractionWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, interactionWaitKey{}, true)
}

func interactionCanWait(ctx context.Context, opts createRunOptions, req *RunRequest, source string) bool {
	if req == nil || source == "mcp" || !opts.allowOfflineQueuedRuntime || opts.workSession != nil || opts.delegation != nil || opts.mcpGrant != nil || opts.replayOfRunID != nil || opts.singleAcceptedExecution {
		return false
	}
	if opts.caller.entry == restAsync && req.CreationProtocol == "rest" && req.CreationMethod == "runs.create" {
		return true
	}
	trusted, _ := ctx.Value(interactionWaitKey{}).(bool)
	return trusted && source == "web" && opts.caller.entry == "" && req.CreationProtocol == "session" && req.CreationMethod == "session.send" && req.A2AContext == nil
}

func interactionFeatures(features []string) []string {
	if !slices.Contains(features, interaction.Feature) {
		return nil
	}
	result := make([]string, 0, 6)
	for _, feature := range features {
		if strings.HasPrefix(feature, "interaction.") || feature == RuntimeDelegatedRunReadFeature || feature == "mcp_bindings.v1" {
			result = append(result, feature)
		}
	}
	slices.Sort(result)
	return result
}

func (s *RuntimeLeaseService) attachInteraction(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, offer *RunAssignedPayload, newOffer bool) error {
	delete(offer.Metadata, interaction.MetadataKey)
	if authority, ok := offer.Metadata["_openlinker_runtime_authority"].(map[string]any); ok && authority["delegation_role"] != nil {
		delete(authority, "interaction_policy_version")
		return nil
	}
	if !slices.Contains(p.Features, interaction.Feature) {
		return nil
	}
	dbtx, ok := tx.(*postgresRuntimeLeaseTransaction)
	if !ok {
		return interaction.ErrStale
	}
	declaration, err := s.interactions.Declaration(ctx, dbtx.tx, interaction.Identity(offer.AttemptIdentity), p.Features, newOffer)
	if err != nil {
		return err
	}
	if offer.Metadata == nil {
		offer.Metadata = map[string]any{}
	}
	if declaration["mode"] == "configured" {
		authority, ok := offer.Metadata["_openlinker_runtime_authority"].(map[string]any)
		if !ok || authority["source"] != "core" || authority["execution_profile"] != runtimeExecutionProfileStandard {
			return interaction.ErrStale
		}
		authority["interaction_policy_version"] = declaration["version"]
	}
	offer.Metadata[interaction.MetadataKey] = declaration
	return nil
}

func (h *Handler) RegisterInteractions(ctx context.Context, api *echo.Group, jwt echo.MiddlewareFunc, modes ...string) {
	service, ok := h.svc.(*Service)
	if !ok || service.cfg == nil || jwt == nil {
		return
	}
	mode := "on"
	if len(modes) > 0 {
		mode = modes[0]
	}
	var leases *RuntimeLeaseService
	options := interaction.Options{DeploymentID: service.cfg.WorkDeploymentID, HeartbeatTTL: defaultRuntimeHeartbeatTTL}
	if h.runtime != nil {
		leases, _ = h.runtime.dependencies.Leases.(*RuntimeLeaseService)
		if leases != nil {
			options.HeartbeatTTL = leases.config.HeartbeatTTL
		}
	}
	interactions := interaction.NewService(service.pool, service.cfg.EffectiveRuntimeMasterSecret(), mode, options)
	service.interactions = interactions
	if leases != nil {
		leases.interactions = interactions
	}
	interactions.Register(api, jwt)
	if interactions.Enabled() {
		exchange := h.runtime.exchangeInteraction(interactions)
		if service.pool == nil || h.runtime == nil {
			exchange = func(c echo.Context) error { return writeRuntimeError(c, runtimeUnavailableError()) }
		}
		api.POST("/agent-runtime/runs/:id/interactions", exchange)
	}
	if service.pool != nil && ctx != nil {
		go interactions.Run(ctx)
	}
}

func (h *RuntimeHTTPController) exchangeInteraction(service *interaction.Service) echo.HandlerFunc {
	return func(c echo.Context) error {
		c.Response().Header().Set("Cache-Control", "private, no-store")
		principal, authErr := h.authenticate(c)
		if authErr != nil {
			return writeRuntimeError(c, authErr)
		}
		if !h.allowRuntimeHTTP(principal) {
			return writeRuntimeError(c, runtimeRateLimitedError())
		}
		if h.dependencies.Sessions == nil {
			return writeRuntimeError(c, runtimeUnavailableError())
		}
		var msg interaction.Message
		if err := interaction.Decode(c.Request().Body, &msg); err != nil || msg.AttemptIdentity.RunID.String() != c.Param("id") {
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorBadRequest, "invalid interaction"))
		}
		id := msg.AttemptIdentity
		p, err := h.resolveSession(c, principal, id.RuntimeSessionID)
		if err != nil {
			return writeRuntimeError(c, mapRuntimeHTTPError(err))
		}
		if p.AgentID != id.AgentID || p.NodeID != id.NodeID || p.WorkerID != id.WorkerID || !slices.Contains(p.Features, interaction.Feature) {
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorConflict, "interaction unavailable"))
		}
		reply, err := service.Exchange(c.Request().Context(), interaction.Origin{CredentialID: p.CredentialID, AttachmentID: p.AttachmentID}, msg)
		switch {
		case err == nil:
			return c.JSON(http.StatusOK, reply)
		case errors.Is(err, interaction.ErrInvalid):
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorBadRequest, "invalid interaction"))
		case errors.Is(err, interaction.ErrStale):
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorConflict, "interaction unavailable"))
		case errors.Is(err, interaction.ErrConflict):
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorIdempotencyKeyReused, "interaction request identity conflict"))
		default:
			return writeRuntimeError(c, runtimeUnavailableError())
		}
	}
}
