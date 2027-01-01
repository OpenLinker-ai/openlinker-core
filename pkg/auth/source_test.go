package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

type sourceVerifier struct{ p *AuthPrincipal }

func TestWebUserStatusLogsAreAnonymous(t *testing.T) {
	var lines bytes.Buffer
	before := log.Logger
	log.Logger = zerolog.New(&lines)
	t.Cleanup(func() { log.Logger = before })
	u := uuid.New()
	_, err := loadEnabledUser(t.Context(), &fakeUserByIDQuerier{err: context.Canceled}, u)
	require.Error(t, err)
	require.Empty(t, lines.String())
	_, err = loadEnabledUser(t.Context(), &fakeUserByIDQuerier{err: errors.New("private request data")}, u)
	require.Error(t, err)
	require.NotEmpty(t, lines.String())
	require.NotContains(t, lines.String(), u.String())
	require.NotContains(t, lines.String(), "private request data")
}

func (s sourceVerifier) Verify(context.Context, string) (uuid.UUID, []string, error) {
	return s.p.UserID, nil, nil
}
func (s sourceVerifier) VerifyPrincipal(context.Context, string) (*AuthPrincipal, error) {
	return s.p, nil
}

func TestCollaborationSourceRequiresVerifiedWeb(t *testing.T) {
	u := uuid.New()
	token, err := GenerateToken(u.String(), testMWSecret, time.Hour)
	require.NoError(t, err)
	v := sourceVerifier{&AuthPrincipal{UserID: u, AuthMethod: AuthMethodUserToken, Source: SourceWeb, CollaborationGrants: map[uuid.UUID]int64{uuid.New(): 2}}}
	mw := HybridAuthMiddlewareWithUserStatus(testMWSecret, v, allowingUserStatusChecker{})
	for _, tc := range []struct {
		mid   echo.MiddlewareFunc
		token string
		want  PrincipalSource
	}{
		{JWTMiddlewareWithUserStatus(testMWSecret, allowingUserStatusChecker{}), token, SourceWeb},
		{mw, token, SourceWeb}, {mw, "ol_user_test", SourceUserToken},
	} {
		req := httptest.NewRequest("GET", "/", nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		req.Header.Set("X-Source", "web")
		c := echo.New().NewContext(req, httptest.NewRecorder())
		require.NoError(t, tc.mid(func(c echo.Context) error {
			p := PrincipalFrom(c)
			require.Equal(t, tc.want, p.Source)
			require.Equal(t, tc.want == SourceWeb, p.WebSession())
			raw, e := json.Marshal(p)
			require.NoError(t, e)
			require.NotContains(t, string(raw), "Source")
			require.NotContains(t, string(raw), "CollaborationGrants")
			return nil
		})(c))
	}
	require.False(t, (&AuthPrincipal{AuthMethod: AuthMethodJWT, UserID: u}).WebSession())
	require.False(t, (*AuthPrincipal)(nil).WebSession())
}
