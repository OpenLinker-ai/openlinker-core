package webtransport

import (
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	emw "github.com/labstack/echo/v4/middleware"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func privatePath(path string) bool {
	path = strings.ToLower(path)
	if suffix, ok := strings.CutPrefix(path, "/api/v1/auth/"); ok {
		provider, _, _ := strings.Cut(suffix, "/")
		if provider == "google" || provider == "github" {
			return true
		}
	}
	for segment := range strings.SplitSeq(path, "/") {
		switch segment {
		case "collaboration", "interactions", "collaborators", "interaction-policy", "connection-links",
			"login-revocations", "logout", "logout-all", "delegation-options", "delegation-previews",
			"delegation-authorizations", "authorized-runs", "delegation-batches", "session-start", "readonly-inputs":
			return true
		}
	}
	return false
}

func privateRequest(c echo.Context) bool {
	return privatePath(c.Request().URL.Path) || privatePath(c.Path())
}

func LogRoute(c echo.Context, fallback string) (string, string, bool) {
	if !privateRequest(c) {
		return fallback, c.Response().Header().Get(echo.HeaderXRequestID), false
	}
	route := c.Path()
	if route == "" {
		route = "/api/v1/:private"
	}
	return route, "", true
}

func Protect(next echo.HandlerFunc) echo.HandlerFunc {
	public := emw.Recover()(next)
	private := emw.RecoverWithConfig(emw.RecoverConfig{
		DisablePrintStack: true,
		LogErrorFunc: func(c echo.Context, _ error, _ []byte) error {
			route, _, _ := LogRoute(c, "")
			c.Logger().Errorf("panic handling %s", route)
			return echo.ErrInternalServerError
		},
	})(next)
	return func(c echo.Context) error {
		if !privateRequest(c) {
			return public(c)
		}
		c.Request().Header.Del(echo.HeaderXRequestID)
		c.Response().Before(func() {
			h := c.Response().Header()
			h.Set("Cache-Control", "private, no-store")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("X-Robots-Tag", "noindex, nofollow")
			h.Del("CDN-Cache-Control")
			h.Del("Vercel-CDN-Cache-Control")
			h.Del("Surrogate-Control")
		})
		return private(c)
	}
}

func workSiteRoute(path string) bool {
	rest, ok := strings.CutPrefix(path, "/api/v1/")
	if !ok {
		return false
	}
	root, subpath, _ := strings.Cut(rest, "/")
	action, _, _ := strings.Cut(subpath, "/")
	switch root {
	case "collaboration", "interactions", "connection-links":
		return true
	case "runtime":
		switch action {
		case "delegation-options", "delegation-previews", "delegation-authorizations", "authorized-runs":
			return true
		}
	case "auth":
		switch action {
		case "login-revocations", "logout", "logout-all":
			return true
		}
	}
	return false
}

func serviceRoute(path string) bool {
	if suffix, ok := strings.CutPrefix(path, "/api/v1/connection-links/"); ok {
		_, action, _ := strings.Cut(suffix, "/")
		return action == "events"
	}
	if suffix, ok := strings.CutPrefix(path, "/api/v1/agent-runtime/runs/"); ok {
		_, action, _ := strings.Cut(suffix, "/")
		switch action {
		case "delegation-batches", "session-start", "readonly-inputs":
			return true
		}
	}
	return false
}

func preflightMethod(c echo.Context) string {
	req := c.Request()
	methods := req.Header.Values(echo.HeaderAccessControlRequestMethod)
	if len(methods) != 1 {
		return ""
	}
	method := methods[0]
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return ""
	}
	if allowed, _ := c.Get(echo.ContextKeyHeaderAllow).(string); allowed != "" {
		for token := range strings.SplitSeq(allowed, ",") {
			if strings.TrimSpace(token) == method {
				return method
			}
		}
		return ""
	}
	e := c.Echo()
	probe := e.AcquireContext()
	defer e.ReleaseContext(probe)
	probe.Reset(req, nil)
	e.Router().Find(method, echo.GetPath(req), probe)
	if probe.Path() == "" || probe.Path() == c.Path() || strings.HasSuffix(probe.Path(), "*") || probe.Get(echo.ContextKeyHeaderAllow) != nil {
		return ""
	}
	return method
}

func CORS(base emw.CORSConfig, extra string) echo.MiddlewareFunc {
	public := emw.CORSWithConfig(base)
	work := base
	work.AllowOriginFunc = func(origin string) (bool, error) {
		for _, site := range base.AllowOrigins {
			if config.WebLoginOrigin(origin, site, "") != "" {
				return true, nil
			}
		}
		return config.WebLoginOrigin(origin, "", extra) != "", nil
	}
	work.ExposeHeaders = append(work.ExposeHeaders, "Retry-After", "X-Collaboration-Schema", "Content-Disposition",
		"X-Login-End", "X-Server-Time", "X-Revocation-State")
	private := emw.CORSWithConfig(work)
	work.AllowHeaders = append(work.AllowHeaders, "X-Collaboration-Descriptor")
	chunks := emw.CORSWithConfig(work)
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		regular, protected, upload := public(next), private(next), chunks(next)
		return func(c echo.Context) error {
			req := c.Request()
			if serviceRoute(req.URL.Path) {
				if req.Method == http.MethodOptions {
					return c.NoContent(http.StatusNoContent)
				}
				return next(c)
			}
			if !workSiteRoute(req.URL.Path) {
				return regular(c)
			}
			if len(req.Header.Values(echo.HeaderOrigin)) > 1 {
				c.Response().Header().Add(echo.HeaderVary, echo.HeaderOrigin)
				if req.Method == http.MethodOptions {
					return c.NoContent(http.StatusNoContent)
				}
				return next(c)
			}
			if req.Method == http.MethodOptions {
				method := preflightMethod(c)
				if method == "" {
					return c.NoContent(http.StatusNoContent)
				}
				c.Set(echo.ContextKeyHeaderAllow, method)
			}
			if strings.HasPrefix(req.URL.Path, "/api/v1/collaboration/next/proposal-uploads/") && strings.Contains(req.URL.Path, "/chunks/") {
				return upload(c)
			}
			return protected(c)
		}
	}
}
