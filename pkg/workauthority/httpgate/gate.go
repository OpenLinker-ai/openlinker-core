package httpgate

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

func RequireVerified(pool *pgxpool.Pool, unavailableReadiness any) echo.MiddlewareFunc {
	return RequireFence(workauthority.NewFence(pool), unavailableReadiness)
}

func RequireFence(fence *workauthority.Fence, unavailableReadiness any) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			switch c.Path() {
			case "", "/healthz", "/healthz/db", "/.well-known/openlinker.json":
				return next(c)
			}
			req := c.Request()
			ctx, err := fence.Admit(req.Context())
			if err != nil {
				c.Response().Header().Set(echo.HeaderCacheControl, "private, no-store")
				if req.Method == http.MethodHead {
					return c.NoContent(http.StatusServiceUnavailable)
				}
				if c.Path() == "/readyz" && unavailableReadiness != nil {
					return c.JSON(http.StatusServiceUnavailable, unavailableReadiness)
				}
				return httpx.SendError(c, httpx.ServiceUnavailable(""))
			}
			c.SetRequest(req.WithContext(ctx))
			return next(c)
		}
	}
}
