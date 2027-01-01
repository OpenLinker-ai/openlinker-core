package interaction

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestInteractionMiddlewareOnlyCoversRegisteredPaths(t *testing.T) {
	for _, mode := range []string{"disabled", "finishing", "on"} {
		t.Run(mode, func(t *testing.T) {
			router := echo.New()
			router.HTTPErrorHandler = func(err error, c echo.Context) {
				if !c.Response().Committed {
					_ = httpx.SendError(c, err)
				}
			}
			api := router.Group("/api/v1")
			api.GET("/health", func(c echo.Context) error { return c.NoContent(204) })
			authentications := 0
			s := NewService(nil, "synthetic", mode, Options{})
			s.Register(api, func(echo.HandlerFunc) echo.HandlerFunc {
				return func(echo.Context) error {
					authentications++
					return httpx.Unauthorized("authentication required")
				}
			})
			for _, route := range []struct {
				method, path string
				status       int
				private      bool
				calls        int
			}{
				{"GET", "/health", 204, false, 0},
				{"GET", "/notifications", 404, false, 0},
				{"GET", "/missing", 404, false, 0},
				{"POST", "/missing/nested", 404, false, 0},
				{"GET", "/interactions/receipts", 401, true, 1},
				{"GET", "/interactions/a/receipt", 401, true, 1},
				{"GET", "/creator/agents/a/interaction-policy", 503, true, 0},
				{"PUT", "/creator/agents/a/interaction-policy", 503, true, 0},
				{"GET", "/interactions", 503, true, 0},
				{"GET", "/interactions/pending-page", 503, true, 0},
				{"GET", "/interactions/a", 503, true, 0},
				{"POST", "/interactions/a/answer", 503, true, 0},
				{"GET", "/runs/a/interactions", 503, true, 0},
			} {
				t.Run(route.method+route.path, func(t *testing.T) {
					before := authentications
					recorder := httptest.NewRecorder()
					router.ServeHTTP(recorder, httptest.NewRequest(route.method, "/api/v1"+route.path, http.NoBody))
					want, private := route.status, route.private
					if !s.Enabled() && want == 503 {
						want, private = 404, false
					}
					require.Equal(t, want, recorder.Code)
					require.Equal(t, route.calls, authentications-before)
					require.Equal(t, private, recorder.Header().Get("Referrer-Policy") == "no-referrer")
					if private {
						require.Equal(t, "private, no-store", recorder.Header().Get("Cache-Control"))
					}
				})
			}
		})
	}
}
