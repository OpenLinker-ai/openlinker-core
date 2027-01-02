package auth_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func TestWebLoginRegistrationLifecycle(t *testing.T) {
	account := func(t *testing.T, f *loginFixture) map[string]any {
		email := uuid.NewString() + "@example.invalid"
		t.Cleanup(func() {
			_, err := f.pool.Exec(context.Background(), "DELETE FROM users WHERE email=$1", email)
			require.NoError(t, err)
		})
		return map[string]any{"email": email, "password": uuid.NewString(), "display_name": "  Tester  "}
	}
	count := func(t *testing.T, f *loginFixture, email any, total, active int) {
		t.Helper()
		var rows, live int
		require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT count(*),count(*) FILTER (WHERE l.state='active')
            FROM web_login_instances l JOIN users u ON l.user_id=u.id WHERE u.email=$1`, email).Scan(&rows, &live))
		require.Equal(t, total, rows)
		require.Equal(t, active, live)
	}
	checkLogin := func(t *testing.T, f *loginFixture, data []byte, email any) {
		t.Helper()
		var out auth.AuthResponse
		require.NoError(t, json.Unmarshal(data, &out))
		require.NotEmpty(t, out.JWT)
		claims := f.claims(out.JWT)
		require.Equal(t, loginTestOrigin, claims["login_site"])
		require.NotEmpty(t, claims["login_ref"])
		require.Equal(t, out.UserID, claims["sub"])
		count(t, f, email, 1, 1)
		f.signedIn(out.JWT, true)
		f.post("/auth/logout", out.JWT, "{}", http.StatusNoContent)
		count(t, f, email, 1, 0)
		f.signedIn(out.JWT, false)
	}

	t.Run("account only then credentials", func(t *testing.T) {
		f := newLoginFixture(t)
		body := account(t, f)
		body["register_only"] = true
		r := f.post("/auth/register", "", body, http.StatusCreated)
		require.Empty(t, r.cookies)
		require.Contains(t, r.headers.Get("Cache-Control"), "no-store")
		var registered map[string]any
		require.NoError(t, json.Unmarshal(r.body, &registered))
		_, issued := registered["jwt"]
		require.False(t, issued)
		require.Len(t, registered, 3)
		require.NotEmpty(t, registered["user_id"])
		require.Equal(t, "Tester", registered["display_name"])
		require.Equal(t, body["email"], registered["email"])
		count(t, f, body["email"], 0, 0)
		credentials := map[string]any{"email": body["email"], "password": uuid.NewString()}
		f.post("/auth/login", "", credentials, http.StatusUnauthorized)
		count(t, f, body["email"], 0, 0)
		credentials["password"] = body["password"]
		login := f.post("/auth/login", "", credentials, http.StatusOK)
		checkLogin(t, f, login.body, body["email"])
	})
	t.Run("discarded response and duplicate", func(t *testing.T) {
		f := newLoginFixture(t)
		body := account(t, f)
		body["register_only"] = true
		f.post("/auth/register", "", body, http.StatusCreated)
		f.post("/auth/register", "", body, http.StatusConflict)
		count(t, f, body["email"], 0, 0)
	})
	t.Run("invalid request", func(t *testing.T) {
		f := newLoginFixture(t)
		body := account(t, f)
		body["register_only"] = "true"
		f.post("/auth/register", "", body, http.StatusBadRequest)
		body["register_only"] = true
		body["password"] = "short"
		f.post("/auth/register", "", body, http.StatusUnprocessableEntity)
		var registered bool
		require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT EXISTS (SELECT 1 FROM users WHERE email=$1)", body["email"]).Scan(&registered))
		require.False(t, registered)
	})
	for _, name := range []string{"omitted", "false", "non-web"} {
		t.Run(name, func(t *testing.T) {
			f := newLoginFixture(t)
			body := account(t, f)
			if name == "false" {
				body["register_only"] = false
			}
			if name != "non-web" {
				r := f.post("/auth/register", "", body, http.StatusCreated)
				checkLogin(t, f, r.body, body["email"])
				return
			}
			r := f.request(0, "/auth/register", "", "", body, nil)
			require.Equal(t, http.StatusCreated, r.status)
			var out auth.AuthResponse
			require.NoError(t, json.Unmarshal(r.body, &out))
			claims := f.claims(out.JWT)
			require.Empty(t, claims["login_ref"])
			require.Equal(t, out.UserID, claims["sub"])
			count(t, f, body["email"], 0, 0)
		})
	}
}
