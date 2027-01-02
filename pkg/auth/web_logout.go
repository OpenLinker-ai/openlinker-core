package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const revocationCookiePrefix = "__Secure-ol-revoke-"
const revocationPath = "/api/v1/auth/login-revocations/consume"

func (s *Service) RegisterLoginControls(api *echo.Group, mw echo.MiddlewareFunc, frontend, extra string) {
	api.POST("/auth/logout", func(c echo.Context) error { return s.logout(c, false) }, mw)
	api.POST("/auth/logout-all", func(c echo.Context) error { return s.logout(c, true) }, mw)
	api.POST("/auth/login-revocations/prepare", func(c echo.Context) error { return s.prepareRevocation(c, frontend, extra) }, mw)
	api.POST("/auth/login-revocations/consume", func(c echo.Context) error { return s.consumeRevocation(c, frontend, extra) })
}

func logoutInput(c echo.Context, consume bool) (string, error) {
	r := c.Request()
	c.Response().Header().Set("Cache-Control", "private, no-store")
	bad := httpx.BadRequest("")
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" || len(r.Header.Values("Content-Type")) != 1 || r.URL.RawQuery != "" || r.URL.ForceQuery || r.Header.Get("Content-Encoding") != "" {
		return "", bad
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 513))
	if err != nil || len(body) > 512 {
		return "", bad
	}
	d := json.NewDecoder(bytes.NewReader(body))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return "", bad
	}
	var ref string
	if consume {
		if key, err := d.Token(); err != nil || key != "login_ref" {
			return "", bad
		}
		if d.Decode(&ref) != nil {
			return "", bad
		}
		id, err := uuid.Parse(ref)
		if err != nil || id == uuid.Nil || ref != id.String() {
			return "", bad
		}
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') {
		return "", bad
	}
	if _, err := d.Token(); err != io.EOF {
		return "", bad
	}
	return ref, nil
}

func (s *Service) logout(c echo.Context, all bool) error {
	if _, err := logoutInput(c, false); err != nil {
		return err
	}
	p := PrincipalFrom(c)
	if !p.WebSession() || p.LoginRef == "" {
		return httpx.Forbidden("")
	}
	ctx := c.Request().Context()
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := loginWrite(ctx, tx); err != nil {
			return err
		}
		if all {
			var one int
			err := tx.QueryRow(ctx, `SELECT 1 FROM public.users WHERE id=$1 AND token_version=$2
                AND disabled_at IS NULL AND deleted_at IS NULL FOR UPDATE`, p.UserID, *p.JWTTokenVersion).Scan(&one)
			if errors.Is(err, pgx.ErrNoRows) {
				return httpx.Unauthorized("")
			}
			if err != nil {
				return err
			}
		}
		if err := lockLogin(ctx, tx, p, " FOR UPDATE"); err != nil {
			return err
		}
		if all {
			_, err := tx.Exec(ctx, "UPDATE public.users SET token_version=token_version+1 WHERE id=$1", p.UserID)
			return err
		}
		return revokeLogin(ctx, tx, p.LoginRef)
	})
	if err != nil {
		return loginError(err)
	}
	return c.NoContent(http.StatusNoContent)
}

func revokeLogin(ctx context.Context, tx pgx.Tx, ref string) error {
	_, err := tx.Exec(ctx, `UPDATE public.web_login_instances SET state='revoked',revoked_at=clock_timestamp()
        WHERE login_ref=$1 AND state='active'`, ref)
	return err
}

func revocationOrigin(req *http.Request, frontend, extra string) string {
	if len(req.Header.Values("Origin")) != 1 || len(req.Header.Values("Sec-Fetch-Site")) > 1 {
		return ""
	}
	if site := req.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" {
		return ""
	}
	return config.WebLoginOrigin(req.Header.Get("Origin"), frontend, extra)
}

func revocationCookie(ref, secret string, end time.Time, age int) *http.Cookie {
	return &http.Cookie{Name: revocationCookiePrefix + ref, Value: secret, Path: revocationPath, Expires: end.UTC(), MaxAge: age, HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode}
}

func (s *Service) prepareRevocation(c echo.Context, frontend, extra string) error {
	if _, err := logoutInput(c, false); err != nil {
		return err
	}
	p := PrincipalFrom(c)
	if !p.WebSession() || p.LoginRef == "" || revocationOrigin(c.Request(), frontend, extra) != p.LoginSite {
		return httpx.Forbidden("")
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return httpx.ServiceUnavailable("")
	}
	digest := sha256.Sum256(raw)
	ctx := c.Request().Context()
	var age int
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := loginWrite(ctx, tx); err != nil {
			return err
		}
		if err := lockLogin(ctx, tx, p, " FOR UPDATE"); err != nil {
			return err
		}
		var at time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&at); err != nil {
			return err
		}
		left := int(p.LoginEnd.Sub(at) / time.Second)
		if left <= 0 || left > 86400 {
			return httpx.Unauthorized("")
		}
		tag, err := tx.Exec(ctx, `INSERT INTO public.login_revocations(login_ref,secret_hash,created_at,expires_at)
            VALUES($1,$2,$3,$4) ON CONFLICT(login_ref) DO NOTHING`, p.LoginRef, digest[:], at, p.LoginEnd)
		if err == nil && tag.RowsAffected() == 1 {
			age = left
		}
		return err
	})
	if err != nil {
		return loginError(err)
	}
	c.Response().Header().Set("X-Login-End", p.LoginEnd.UTC().Format(time.RFC3339))
	if age > 0 {
		c.SetCookie(revocationCookie(p.LoginRef, base64.RawURLEncoding.EncodeToString(raw), p.LoginEnd, age))
	}
	return c.NoContent(http.StatusNoContent)
}

func (s *Service) consumeRevocation(c echo.Context, frontend, extra string) error {
	ref, err := logoutInput(c, true)
	if err != nil {
		return err
	}
	req := c.Request()
	site := revocationOrigin(req, frontend, extra)
	if site == "" || len(req.Header.Values("Authorization")) != 0 {
		return httpx.Forbidden("")
	}
	var secret []byte
	cookies := req.CookiesNamed(revocationCookiePrefix + ref)
	if len(cookies) == 1 && !cookies[0].Quoted && len(cookies[0].Value) == 43 {
		if data, err := base64.RawURLEncoding.Strict().DecodeString(cookies[0].Value); err == nil && len(data) == 32 {
			secret = data
		}
	}
	ctx := req.Context()
	var now time.Time
	confirmed := false
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := loginWrite(ctx, tx); err != nil {
			return err
		}
		var end time.Time
		if len(secret) > 0 {
			digest := sha256.Sum256(secret)
			err := tx.QueryRow(ctx, `SELECT l.absolute_end FROM public.web_login_instances l
                JOIN public.login_revocations r ON r.login_ref=l.login_ref AND r.expires_at=l.absolute_end
                WHERE l.login_ref=$1 AND l.site=$2 AND r.secret_hash=$3 FOR UPDATE OF l`, ref, site, digest[:]).Scan(&end)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			return err
		}
		if !now.Before(end) {
			return nil
		}
		if err := revokeLogin(ctx, tx, ref); err != nil {
			return err
		}
		confirmed = true
		return nil
	})
	if err != nil {
		return loginError(err)
	}
	state := "unconfirmed"
	if confirmed {
		state = "confirmed"
		c.SetCookie(revocationCookie(ref, "", time.Unix(1, 0), -1))
	}
	c.Response().Header().Set("X-Server-Time", now.UTC().Format(time.RFC3339Nano))
	c.Response().Header().Set("X-Revocation-State", state)
	return c.NoContent(http.StatusNoContent)
}
