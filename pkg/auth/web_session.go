package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type loginContextKey struct{}
type refreshContextKey struct{}

func WebLoginContext(ctx context.Context, origin, frontend, extra string) context.Context {
	if origin == "" {
		origin = strings.TrimSpace(frontend)
	}
	return context.WithValue(ctx, loginContextKey{}, config.WebLoginOrigin(origin, frontend, extra))
}

func WebRequestContext(c echo.Context, frontend, extra string) context.Context {
	req := c.Request()
	c.Response().Header().Set("Cache-Control", "private, no-store")
	if len(req.Header.Values("Origin")) != 1 || req.Header.Get("Origin") == "" {
		return req.Context()
	}
	return WebLoginContext(req.Context(), req.Header.Get("Origin"), frontend, extra)
}

func WebRefreshContext(c echo.Context) context.Context {
	c.Response().Header().Set("Cache-Control", "private, no-store")
	p := PrincipalFrom(c)
	if !p.WebSession() {
		return c.Request().Context()
	}
	return context.WithValue(c.Request().Context(), refreshContextKey{}, p)
}

func (claims *Claims) validLogin() bool {
	if claims.LoginRef == "" {
		return claims.LoginGeneration == 0 && claims.LoginSite == "" && claims.LoginEnd == 0
	}
	ref, err := uuid.Parse(claims.LoginRef)
	return err == nil && ref != uuid.Nil && ref.String() == claims.LoginRef && claims.LoginGeneration > 0 &&
		claims.LoginSite != "" && config.WebLoginOrigin(claims.LoginSite, claims.LoginSite, "") == claims.LoginSite &&
		claims.ID != "" && claims.ExpiresAt != nil && claims.IssuedAt != nil && claims.LoginEnd >= claims.ExpiresAt.Unix() &&
		claims.LoginEnd > claims.IssuedAt.Unix() && claims.LoginEnd-claims.IssuedAt.Unix() <= 86400
}

type loginVerifier interface {
	ensureLogin(context.Context, *Claims) error
}

func EnsureJWTSession(ctx context.Context, users UserStatusChecker, uid uuid.UUID, claims *Claims) error {
	if claims == nil || claims.Subject != uid.String() || !claims.validLogin() {
		return httpx.Unauthorized("")
	}
	var loginErr error
	if db, ok := users.(*DBUserStatusChecker); ok && db != nil && db.users != nil && claims.LoginRef != "" && claims.TokenVersion >= 0 {
		loginErr = db.ensureLogin(ctx, claims)
		if loginErr == nil {
			return nil
		}
	}
	if err := users.EnsureJWTUserVersion(ctx, uid, claims.TokenVersion); err != nil {
		return err
	}
	if claims.LoginRef == "" || loginErr != nil {
		return loginErr
	}
	verifier, ok := users.(loginVerifier)
	if !ok {
		return httpx.Unauthorized("")
	}
	return verifier.ensureLogin(ctx, claims)
}

func verifiedWebPrincipal(c echo.Context, users UserStatusChecker, uid uuid.UUID, claims *Claims) (*AuthPrincipal, error) {
	req := c.Request()
	if claims.LoginRef != "" && (!originBound(req, claims.LoginSite) || len(req.Header.Values("Authorization")) != 1) {
		return nil, httpx.Unauthorized("")
	}
	if err := EnsureJWTSession(req.Context(), users, uid, claims); err != nil {
		return nil, err
	}
	p := &AuthPrincipal{UserID: uid, AuthMethod: AuthMethodJWT, Source: SourceWeb, UserStatusVerified: true, Grants: []Grant{}, JWTTokenVersion: &claims.TokenVersion}
	if claims.LoginRef != "" {
		p.LoginRef, p.LoginGeneration, p.LoginSite, p.LoginEnd = claims.LoginRef, claims.LoginGeneration, claims.LoginSite, time.Unix(claims.LoginEnd, 0).UTC()
	}
	return p, nil
}

func originBound(req *http.Request, site string) bool {
	origins := req.Header.Values("Origin")
	return len(origins) == 0 || len(origins) == 1 && config.WebLoginOrigin(origins[0], site, "") == site
}

func (c *DBUserStatusChecker) ensureLogin(ctx context.Context, claims *Claims) error {
	if c == nil || c.dbtx == nil {
		return httpx.ServiceUnavailable("")
	}
	var valid bool
	err := c.dbtx.QueryRow(ctx, `SELECT EXISTS (
        SELECT 1 FROM public.web_login_instances l
        JOIN public.users u ON u.id=l.user_id AND u.token_version=l.token_version
        JOIN public.work_accounts a ON a.user_id=l.user_id AND a.epoch=l.user_epoch
        JOIN public.work_mode m ON m.singleton AND m.deployment=l.deployment AND m.incarnation=l.incarnation
        WHERE l.login_ref=$1 AND l.user_id=$2 AND l.token_version=$3 AND l.generation=$4 AND l.site=$5
          AND l.state='active' AND l.absolute_end=$6 AND l.absolute_end>clock_timestamp()
          AND u.disabled_at IS NULL AND u.deleted_at IS NULL AND m.verified AND NOT a.erased
        )`, claims.LoginRef, claims.Subject, claims.TokenVersion, claims.LoginGeneration, claims.LoginSite, time.Unix(claims.LoginEnd, 0)).Scan(&valid)
	if err != nil {
		return httpx.ServiceUnavailable("")
	}
	if !valid {
		return httpx.Unauthorized("")
	}
	return nil
}

func LockWebLogin(ctx context.Context, tx pgx.Tx, p *AuthPrincipal) error {
	return lockLogin(ctx, tx, p, " FOR SHARE")
}

func lockLogin(ctx context.Context, tx pgx.Tx, p *AuthPrincipal, lock string) error {
	if !p.WebSession() || p.LoginRef == "" {
		return httpx.Unauthorized("")
	}
	var end time.Time
	err := tx.QueryRow(ctx, `SELECT absolute_end FROM public.web_login_instances
        WHERE login_ref=$1 AND user_id=$2 AND generation=$3 AND site=$4 AND token_version=$5
          AND state='active' AND absolute_end=$6`+lock,
		p.LoginRef, p.UserID, p.LoginGeneration, p.LoginSite, *p.JWTTokenVersion, p.LoginEnd).Scan(&end)
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.Unauthorized("")
	}
	if err != nil {
		return httpx.ServiceUnavailable("")
	}
	var alive bool
	if err = tx.QueryRow(ctx, "SELECT clock_timestamp()<$1", end).Scan(&alive); err != nil {
		return httpx.ServiceUnavailable("")
	}
	if !alive {
		return httpx.Unauthorized("")
	}
	return nil
}
