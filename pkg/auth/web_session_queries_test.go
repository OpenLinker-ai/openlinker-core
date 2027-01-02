package auth_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type statusReads struct {
	db.DBTX
	reads int
}

func (s *statusReads) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	s.reads++
	return s.DBTX.QueryRow(ctx, sql, args...)
}

type restrictedStatus struct {
	*auth.DBUserStatusChecker
	called bool
}

func (s *restrictedStatus) EnsureJWTUserVersion(context.Context, uuid.UUID, int64) error {
	s.called = true
	return httpx.Forbidden("restricted")
}

func TestWebLoginStatusSingleReadAndFreshness(t *testing.T) {
	f := newLoginFixture(t)
	ctx := t.Context()
	a, b := f.login(), f.login()
	uid := uuid.MustParse(f.actor)
	first, err := auth.ParseTokenClaims(a, f.secret)
	require.NoError(t, err)
	second, err := auth.ParseTokenClaims(b, f.secret)
	require.NoError(t, err)
	require.NotEmpty(t, first.LoginRef)
	traced := &statusReads{DBTX: f.pool}
	users := auth.NewDBUserStatusChecker(traced)
	check := func(claims *auth.Claims) error {
		traced.reads = 0
		return auth.EnsureJWTSession(ctx, users, uid, claims)
	}
	deny := func(claims *auth.Claims, expected string) {
		t.Helper()
		var result *httpx.HTTPError
		require.ErrorAs(t, check(claims), &result)
		require.Equal(t, 401, result.Status)
		if expected != "" {
			require.Equal(t, expected, result.Message)
		}
	}
	t.Run("current login and current user share one read", func(t *testing.T) {
		require.NoError(t, check(first))
		require.Equal(t, 1, traced.reads)
	})
	t.Run("legacy", func(t *testing.T) {
		legacy := *first
		legacy.LoginRef, legacy.LoginGeneration, legacy.LoginSite, legacy.LoginEnd = "", 0, "", 0
		require.NoError(t, check(&legacy))
		require.Equal(t, 1, traced.reads)
	})
	t.Run("custom status restriction", func(t *testing.T) {
		custom := &restrictedStatus{DBUserStatusChecker: users}
		require.EqualError(t, auth.EnsureJWTSession(ctx, custom, uid, first), "restricted")
		require.True(t, custom.called)
	})
	wrong := *first
	wrong.Subject = uuid.NewString()
	deny(&wrong, "")
	require.Zero(t, traced.reads)
	wrong = *first
	wrong.TokenVersion = -1
	deny(&wrong, "token 无效或已过期")
	wrong = *first
	wrong.LoginGeneration++
	deny(&wrong, "")
	wrong = *first
	wrong.LoginSite = "https://second.example.invalid"
	deny(&wrong, "")
	f.post("/auth/logout", a, "{}", 204)
	deny(first, "")
	require.NoError(t, check(second))
	f.sql("UPDATE users SET token_version=token_version+1 WHERE id=$1", f.actor)
	deny(second, "token 无效或已过期")
	f.sql("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.actor)
	deny(second, "账号已禁用")
	f.sql("UPDATE users SET deleted_at=clock_timestamp() WHERE id=$1", f.actor)
	deny(second, "用户不存在或会话已失效")
}
