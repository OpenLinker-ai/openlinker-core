package notification

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type service interface {
	List(context.Context, uuid.UUID, int32, string) (*ListResponse, error)
	MarkRead(context.Context, uuid.UUID, uuid.UUID) (*Response, error)
}

type Handler struct {
	svc service
}

func NewHandler(svc service) *Handler {
	return &Handler{svc: svc}
}

func (h *Handler) Register(api *echo.Group, jwtMiddleware echo.MiddlewareFunc) {
	api.GET("/notifications", h.List, jwtMiddleware, requireWebSession)
	api.POST("/notifications/:id/read", h.MarkRead, jwtMiddleware, requireWebSession)
}

func requireWebSession(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		if httpx.AuthMethodFrom(c) != auth.AuthMethodJWT {
			return httpx.Unauthorized("通知只支持网页登录访问")
		}
		return next(c)
	}
}

func (h *Handler) List(c echo.Context) error {
	userID, err := userIDFromContext(c)
	if err != nil {
		return err
	}
	limit := int32(DefaultPageSize)
	if raw := strings.TrimSpace(c.QueryParam("limit")); raw != "" {
		parsed, parseErr := strconv.ParseInt(raw, 10, 32)
		if parseErr != nil || parsed < 1 {
			return httpx.BadRequest("limit 不是合法数字")
		}
		limit = int32(parsed)
	}
	response, err := h.svc.List(c.Request().Context(), userID, limit, strings.TrimSpace(c.QueryParam("cursor")))
	if err != nil {
		return err
	}
	c.Response().Header().Set(echo.HeaderCacheControl, "private, no-store")
	return c.JSON(http.StatusOK, response)
}

func (h *Handler) MarkRead(c echo.Context) error {
	userID, err := userIDFromContext(c)
	if err != nil {
		return err
	}
	notificationID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		return httpx.BadRequest("id 不是合法 uuid")
	}
	response, err := h.svc.MarkRead(c.Request().Context(), userID, notificationID)
	if err != nil {
		return err
	}
	c.Response().Header().Set(echo.HeaderCacheControl, "private, no-store")
	return c.JSON(http.StatusOK, response)
}

func userIDFromContext(c echo.Context) (uuid.UUID, error) {
	raw := httpx.UserIDFrom(c)
	if raw == "" {
		return uuid.Nil, httpx.Unauthorized("")
	}
	userID, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, httpx.Unauthorized("token 无效")
	}
	return userID, nil
}
