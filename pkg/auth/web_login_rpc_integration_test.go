package auth_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/OpenLinker-ai/openlinker-core/pkg/a2a"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func TestWebLoginA2ARevocationHTTP(t *testing.T) {
	f := newLoginFixture(t)
	a, b := f.login(), f.login()
	check, err := a2a.NewBearerGRPCAuthenticatorWithUserStatus(f.secret, nil, auth.NewDBUserStatusChecker(f.pool))
	require.NoError(t, err)
	verify := func(token string, valid bool) {
		t.Helper()
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token))
		_, err = check.AuthenticateA2AGRPC(ctx)
		require.Equal(t, valid, err == nil, "gRPC must honor the same session revocation")
	}
	verify(a, true)
	fresh := f.token(f.post("/auth/refresh", a, "{}", 200))
	f.post("/auth/logout", a, "{}", 204)
	verify(a, false)
	verify(fresh, false)
	verify(b, true)
	f.post("/auth/logout-all", b, "{}", 204)
	verify(b, false)
}
