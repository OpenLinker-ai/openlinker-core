package auth_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority/httpgate"
)

const loginTestOrigin = "https://self.example.invalid"

type loginFixture struct {
	t                              *testing.T
	pool                           *pgxpool.Pool
	sites                          [2]*httptest.Server
	service                        *auth.Service
	secret, actor, email, password string
}

type loginResult struct {
	status  int
	headers http.Header
	body    []byte
	cookies []*http.Cookie
}

func newLoginFixture(t *testing.T) *loginFixture {
	t.Helper()
	dsn := os.Getenv("WORK_LOGIN_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("WORK_LOGIN_TEST_DATABASE_URL requires a disposable Core database")
	}
	pg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(pg.ConnConfig.Host, "/") || pg.ConnConfig.Host == "127.0.0.1" || pg.ConnConfig.Host == "::1")
	require.Contains(t, pg.ConnConfig.Database, "device")
	f := &loginFixture{t: t, secret: uuid.NewString(), actor: uuid.NewString(), email: uuid.NewString() + "@example.invalid", password: uuid.NewString()}
	ctx := t.Context()
	for n := range f.sites {
		pool, err := pgxpool.New(ctx, dsn)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		svc := auth.NewService(pool, f.secret, time.Hour)
		if n == 0 {
			f.pool, f.service = pool, svc
			f.sql("UPDATE work_mode SET ready=true,verified=true,mode='on',notices_enabled=true WHERE singleton")
			var present bool
			require.NoError(t, pool.QueryRow(ctx, "SELECT to_regclass('public.work_next_policies') IS NOT NULL").Scan(&present))
			if present {
				f.sql("UPDATE work_next_control SET initialized=true,all_users=true WHERE singleton")
				f.sql("UPDATE work_next_policies SET mode='on' WHERE feature='desk'")
			}
			hash, err := bcrypt.GenerateFromPassword([]byte(f.password), bcrypt.MinCost)
			require.NoError(t, err)
			f.sql("INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'device test',$3)", f.actor, f.email, string(hash))
			t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DELETE FROM users WHERE id=$1", f.actor) })
		}
		e := echo.New()
		e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
		e.Use(httpgate.RequireVerified(pool, nil))
		api := e.Group("/api/v1")
		h := auth.NewHandler(svc, &config.Config{JWTSecret: f.secret, FrontendURL: loginTestOrigin, WorkLoginAllowedOrigins: "https://second.example.invalid"})
		h.Register(api)
		status := auth.NewDBUserStatusChecker(pool)
		h.RegisterProtected(api, auth.JWTMiddlewareWithUserStatus(f.secret, status))
		api.GET("/hybrid", func(c echo.Context) error { return c.NoContent(http.StatusNoContent) }, auth.HybridAuthMiddlewareWithUserStatus(f.secret, nil, status))
		h.RegisterRuntimeAttachOnly(e.Group("/runtime"))
		f.sites[n] = httptest.NewServer(e)
		t.Cleanup(f.sites[n].Close)
	}
	return f
}

func (f *loginFixture) sql(q string, args ...any) {
	f.t.Helper()
	_, err := f.pool.Exec(f.t.Context(), q, args...)
	require.NoError(f.t, err)
}

func (f *loginFixture) request(n int, path, token, origin string, body any, cookie *http.Cookie) loginResult {
	method := "POST"
	var b bytes.Buffer
	if body == nil {
		method = "GET"
	} else if raw, ok := body.(string); ok {
		b.WriteString(raw)
	} else {
		if err := json.NewEncoder(&b).Encode(body); err != nil {
			return loginResult{}
		}
	}
	prefix := "/api/v1"
	if strings.HasPrefix(path, "/runtime/") {
		prefix = ""
	}
	r, err := http.NewRequestWithContext(f.t.Context(), method, f.sites[n].URL+prefix+path, &b)
	if err != nil {
		return loginResult{}
	}
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if cookie != nil {
		r.AddCookie(cookie)
	}
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	r.Header.Set("X-Login-Ref", uuid.NewString())
	response, err := f.sites[n].Client().Do(r)
	if err != nil {
		return loginResult{}
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return loginResult{}
	}
	return loginResult{response.StatusCode, response.Header, data, response.Cookies()}
}

func (f *loginFixture) post(path, token string, body any, status int) loginResult {
	f.t.Helper()
	r := f.request(0, path, token, loginTestOrigin, body, nil)
	require.Equal(f.t, status, r.status, path)
	return r
}

func (f *loginFixture) token(r loginResult) string {
	f.t.Helper()
	var response auth.AuthResponse
	require.Equal(f.t, 200, r.status)
	require.NoError(f.t, json.Unmarshal(r.body, &response))
	require.NotEmpty(f.t, response.JWT)
	return response.JWT
}

func (f *loginFixture) claims(token string) map[string]any {
	f.t.Helper()
	c, err := auth.ParseTokenClaims(token, f.secret)
	require.NoError(f.t, err)
	data, err := json.Marshal(c)
	require.NoError(f.t, err)
	var v map[string]any
	require.NoError(f.t, json.Unmarshal(data, &v))
	return v
}

func (f *loginFixture) login() string {
	f.t.Helper()
	return f.token(f.post("/auth/login", "", map[string]string{"email": f.email, "password": f.password}, 200))
}

func (f *loginFixture) signedIn(token string, valid bool) {
	f.t.Helper()
	for path, want := range map[string]int{"/me": 200, "/hybrid": 204} {
		if !valid {
			want = 401
		}
		require.Equal(f.t, want, f.request(1, path, token, loginTestOrigin, nil, nil).status, path)
	}
}

func TestWebLoginDirectSessionsAndLegacyHTTP(t *testing.T) {
	f := newLoginFixture(t)
	a, b := f.login(), f.login()
	ac, bc := f.claims(a), f.claims(b)
	require.NotEmpty(t, ac["login_ref"], "direct login needs a server-side identity")
	require.NotEqual(t, ac["login_ref"], bc["login_ref"])
	require.Equal(t, loginTestOrigin, ac["login_site"])
	require.Positive(t, ac["login_generation"])
	require.Greater(t, ac["login_end"].(float64), ac["iat"].(float64))
	require.LessOrEqual(t, ac["login_end"].(float64)-ac["iat"].(float64), float64(86400))
	require.Equal(t, 401, f.request(1, "/me", a, "https://untrusted.example.invalid", nil, nil).status)
	next := f.token(f.post("/auth/refresh", a, "{}", 200))
	nc := f.claims(next)
	require.True(t, a != next, "refresh rotates the short-lived credential")
	for _, field := range []string{"login_ref", "login_generation", "login_end", "token_version", "login_site"} {
		require.Equal(t, ac[field], nc[field], field)
	}
	f.signedIn(next, true)
	f.post("/auth/logout", a, "{}", 204)
	f.post("/auth/refresh", next, "{}", 401)
	f.signedIn(a, false)
	f.signedIn(next, false)
	f.signedIn(b, true)
	raw, err := auth.GenerateToken(f.actor, f.secret, time.Hour)
	require.NoError(t, err)
	f.signedIn(raw, true)
	legacy := f.token(f.post("/auth/refresh", raw, "{}", 200))
	require.Empty(t, f.claims(legacy)["login_ref"])
	f.post("/auth/login-revocations/prepare", raw, "{}", 403)
	before := f.token(f.post("/runtime/auth/login", "", map[string]string{"email": f.email, "password": f.password}, 200))
	require.Empty(t, f.claims(before)["login_ref"])
	f.post("/auth/logout-all", b, "{}", 204)
	for _, token := range []string{b, legacy, before} {
		f.signedIn(token, false)
	}
	f.signedIn(f.login(), true)
}

func TestWebLoginOfflineWithdrawalHTTP(t *testing.T) {
	f := newLoginFixture(t)
	a, b := f.login(), f.login()
	ref := f.claims(a)["login_ref"]
	prepared := f.post("/auth/login-revocations/prepare", a, "{}", 204)
	require.Empty(t, prepared.body)
	require.Equal(t, "private, no-store", prepared.headers.Get("Cache-Control"))
	end, err := time.Parse(time.RFC3339, prepared.headers.Get("X-Login-End"))
	require.NoError(t, err)
	require.EqualValues(t, f.claims(a)["login_end"], end.Unix())
	require.Len(t, prepared.cookies, 1)
	cookie := prepared.cookies[0]
	require.True(t, cookie.HttpOnly && cookie.Secure && cookie.SameSite == http.SameSiteStrictMode)
	require.Equal(t, "__Secure-ol-revoke-"+ref.(string), cookie.Name)
	require.Equal(t, "/api/v1/auth/login-revocations/consume", cookie.Path)
	require.Positive(t, cookie.MaxAge)
	require.LessOrEqual(t, cookie.MaxAge, 86400)
	require.Empty(t, cookie.Domain)
	require.Len(t, cookie.Value, 43)
	f.signedIn(cookie.Value, false)
	path := "/auth/login-revocations/consume"
	payload := map[string]any{"login_ref": ref}
	for _, site := range []string{"", "https://other.example.invalid", "null"} {
		require.Equal(t, 403, f.request(1, path, "", site, payload, cookie).status)
	}
	for _, raw := range []string{`{}`, `{"login_ref":"x"}`, `{"login_ref":"` + ref.(string) + `","other":true}`, `{"login_ref":"` + ref.(string) + `","login_ref":"` + ref.(string) + `"}`, `{"login_ref":"` + ref.(string) + `"}{}`} {
		require.Equal(t, 400, f.request(1, path, "", loginTestOrigin, raw, cookie).status)
	}
	for _, bad := range []*http.Cookie{nil, {Name: cookie.Name, Value: strings.Repeat("A", 43)}} {
		r := f.request(1, path, "", loginTestOrigin, payload, bad)
		require.Equal(t, 204, r.status)
		require.Equal(t, "unconfirmed", r.headers.Get("X-Revocation-State"))
		_, err := time.Parse(time.RFC3339Nano, r.headers.Get("X-Server-Time"))
		require.NoError(t, err)
	}
	wrong := f.request(1, path, "", loginTestOrigin, map[string]any{"login_ref": f.claims(b)["login_ref"]}, cookie)
	require.Equal(t, "unconfirmed", wrong.headers.Get("X-Revocation-State"))
	f.signedIn(a, true)
	f.signedIn(b, true)
	for j := range 2 {
		r := f.request(j, path, "", loginTestOrigin, payload, cookie)
		require.Equal(t, 204, r.status)
		require.Equal(t, "confirmed", r.headers.Get("X-Revocation-State"))
		require.Empty(t, r.body)
		require.Len(t, r.cookies, 1)
		require.Negative(t, r.cookies[0].MaxAge)
	}
	f.signedIn(a, false)
	f.signedIn(b, true)
	f.post("/auth/refresh", a, "{}", 401)
}

func TestWebLoginFederationOneUseAndRollbackHTTP(t *testing.T) {
	f := newLoginFixture(t)
	for _, mode := range []auth.OAuthCodeStorageMode{auth.OAuthCodeStorageModeLegacyJWT, auth.OAuthCodeStorageModeSubjectOnly} {
		require.NoError(t, f.service.SetOAuthCodeStorageMode(mode))
		result, err := f.service.FindOrCreateOAuthUser(t.Context(), "github", uuid.NewString(), uuid.NewString()+"@example.invalid", "Synthetic", "")
		require.NoError(t, err)
		require.Empty(t, f.claims(result.JWT)["login_ref"])
		code, err := f.service.IssueOAuthCode(auth.WebLoginContext(t.Context(), loginTestOrigin, loginTestOrigin, ""), result)
		require.NoError(t, err)
		var exists bool
		require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT to_regclass('public.web_login_instances') IS NOT NULL").Scan(&exists))
		if exists {
			f.sql(`CREATE FUNCTION login_refuse_commit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'synthetic commit failure'; END;$$;
                CREATE CONSTRAINT TRIGGER login_refuse_commit AFTER INSERT ON web_login_instances DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION login_refuse_commit()`)
			blocked := f.request(0, "/auth/oauth/exchange", "", loginTestOrigin, map[string]string{"code": code}, nil)
			f.sql("DROP TRIGGER login_refuse_commit ON web_login_instances; DROP FUNCTION login_refuse_commit()")
			require.GreaterOrEqual(t, blocked.status, 500)
		}
		request := map[string]string{"code": code}
		session := f.token(f.post("/auth/oauth/exchange", "", request, 200))
		require.NotEmpty(t, f.claims(session)["login_ref"], "OAuth exchange needs a separate login for each completion")
		f.post("/auth/oauth/exchange", "", request, 401)
		f.signedIn(session, true)
		f.post("/auth/logout", session, "{}", 204)
		f.signedIn(session, false)
		f.sql("DELETE FROM users WHERE id=$1", result.UserID)
	}
}

func TestWebLoginFederationOldEpochCannotGrantHTTP(t *testing.T) {
	f := newLoginFixture(t)
	ctx := auth.WebLoginContext(t.Context(), loginTestOrigin, loginTestOrigin, "")
	for _, mode := range []auth.OAuthCodeStorageMode{auth.OAuthCodeStorageModeLegacyJWT, auth.OAuthCodeStorageModeSubjectOnly} {
		require.NoError(t, f.service.SetOAuthCodeStorageMode(mode))
		result, err := f.service.FindOrCreateOAuthUser(t.Context(), "github", uuid.NewString(), uuid.NewString()+"@example.invalid", "Synthetic", "")
		require.NoError(t, err)
		code, err := f.service.IssueOAuthCode(ctx, result)
		require.NoError(t, err)
		f.sql("UPDATE users SET token_version=token_version+1 WHERE id=$1", result.UserID)
		f.post("/auth/oauth/exchange", "", map[string]string{"code": code}, 401)
		var count int
		require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM oauth_login_codes WHERE user_id=$1 AND consumed_at IS NULL", result.UserID).Scan(&count))
		require.Equal(t, 1, count)
		f.sql("DELETE FROM users WHERE id=$1", result.UserID)
	}
}

func TestWebLoginConcurrentRefreshOrExitHTTP(t *testing.T) {
	f := newLoginFixture(t)
	sibling := f.login()
	accepted, denied := 0, 0
	for j := range 100 {
		token := f.login()
		start := make(chan struct{})
		var refresh, exit loginResult
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			refresh = f.request(j%2, "/auth/refresh", token, loginTestOrigin, "{}", nil)
		}()
		go func() {
			defer wg.Done()
			<-start
			exit = f.request(1-j%2, "/auth/logout", token, loginTestOrigin, "{}", nil)
		}()
		close(start)
		wg.Wait()
		require.Equal(t, 204, exit.status)
		switch refresh.status {
		case 200:
			accepted++
			f.signedIn(f.token(refresh), false)
		case 401:
			denied++
		default:
			t.Fatalf("unexpected status %d", refresh.status)
		}
		f.signedIn(token, false)
	}
	f.signedIn(sibling, true)
	t.Logf("races=100 refresh_ok_then_revoked=%d exit_then_denied=%d", accepted, denied)
}

func TestWebLoginAccountRotationAndRecoveryHTTP(t *testing.T) {
	f := newLoginFixture(t)
	for _, change := range []string{"version", "epoch", "restore", "disabled"} {
		a, b := f.login(), f.login()
		require.NotEmpty(t, f.claims(a)["login_ref"])
		switch change {
		case "version":
			f.sql("UPDATE users SET token_version=token_version+1 WHERE id=$1", f.actor)
		case "epoch":
			f.sql("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", f.actor)
			f.sql("UPDATE work_accounts SET pilot=true,eligible=true WHERE user_id=$1", f.actor)
		case "restore":
			f.sql("UPDATE work_mode SET verified=false WHERE singleton")
			require.Equal(t, 503, f.request(1, "/me", a, loginTestOrigin, nil, nil).status)
			f.sql("UPDATE work_mode SET incarnation=incarnation+1,verified=true WHERE singleton")
		case "disabled":
			f.sql("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.actor)
			f.sql("UPDATE users SET disabled_at=NULL WHERE id=$1", f.actor)
		}
		for _, token := range []string{a, b} {
			f.signedIn(token, false)
			f.post("/auth/refresh", token, "{}", 401)
		}
		var active int
		require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM web_login_instances WHERE user_id=$1 AND state='active'", f.actor).Scan(&active))
		require.Zero(t, active)
	}
}

func TestWebLoginSiteAndReadOnlyCompatibilityHTTP(t *testing.T) {
	f := newLoginFixture(t)
	input := map[string]string{"email": f.email, "password": f.password}
	for _, origin := range []string{"", "null", "https://untrusted.example.invalid", loginTestOrigin + "/", loginTestOrigin + ", https://second.example.invalid"} {
		r := f.request(0, "/auth/login", "", origin, input, nil)
		j := f.token(r)
		require.Empty(t, f.claims(j)["login_ref"])
		f.signedIn(j, true)
	}
	b := f.token(f.request(0, "/auth/login", "", "https://second.example.invalid", input, nil))
	require.Equal(t, "https://second.example.invalid", f.claims(b)["login_site"])
	f.post("/auth/refresh", b, "{}", 401)
	a := f.login()
	f.sql("UPDATE work_next_policies SET mode='disabled' WHERE feature='desk'")
	require.Empty(t, f.claims(f.login())["login_ref"])
	f.signedIn(a, true)
	require.Equal(t, 204, f.request(0, "/auth/logout", a, "", "{}", nil).status)
	f.signedIn(a, false)
	require.Equal(t, 200, f.request(0, "/me", b, "https://second.example.invalid", nil, nil).status)
}

func TestWebLoginHandoffSiteAndControlEpochHTTP(t *testing.T) {
	f := newLoginFixture(t)
	ctx := auth.WebLoginContext(t.Context(), loginTestOrigin, loginTestOrigin, "")
	result, err := f.service.FindOrCreateOAuthUser(t.Context(), "github", uuid.NewString(), uuid.NewString()+"@example.invalid", "Synthetic", "")
	require.NoError(t, err)
	defer f.sql("DELETE FROM users WHERE id=$1", result.UserID)
	code, err := f.service.IssueOAuthCode(ctx, result)
	require.NoError(t, err)
	input := map[string]string{"code": code}
	for _, origin := range []string{"", "null", "https://second.example.invalid", "https://untrusted.example.invalid"} {
		require.Equal(t, 401, f.request(0, "/auth/oauth/exchange", "", origin, input, nil).status)
	}
	f.sql("UPDATE work_mode SET verified=false WHERE singleton")
	f.sql("UPDATE work_mode SET verified=true WHERE singleton")
	f.post("/auth/oauth/exchange", "", input, 401)
}

func TestWebLoginRevocationHandleScopeHTTP(t *testing.T) {
	f := newLoginFixture(t)
	first, other := f.login(), f.login()
	path := "/auth/login-revocations/prepare"
	require.Equal(t, 403, f.request(0, path, first, "", "{}", nil).status)
	f.post(path, first, "{\"login_ref\":true}", 400)
	r := f.post(path, first, "{}", 204)
	require.Len(t, r.cookies, 1)
	require.Empty(t, f.post(path, first, "{}", 204).cookies)
	payload := map[string]any{"login_ref": f.claims(first)["login_ref"]}
	for _, origin := range []string{"https://second.example.invalid", loginTestOrigin} {
		token := ""
		if origin == loginTestOrigin {
			token = other
		}
		r := f.request(1, "/auth/login-revocations/consume", token, origin, payload, r.cookies[0])
		require.NotEqual(t, "confirmed", r.headers.Get("X-Revocation-State"))
	}
	f.signedIn(first, true)
	f.signedIn(other, true)
	f.post("/auth/logout-all", first, "{\"user_id\":true}", 400)
	f.signedIn(other, true)
}
