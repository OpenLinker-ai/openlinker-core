package coreapi

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority/httpgate"
)

func registerRecoveryGate(e *echo.Echo, pool *pgxpool.Pool) {
	if pool == nil {
		return
	}
	e.Use(httpgate.RequireVerified(pool, runtime.RuntimeClusterReadiness{
		Status: "not_ready", Reasons: []string{"authority_unavailable"},
	}))
}

func (s *Services) admitUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	bound, err := workauthority.Admit(ctx, s.authorityPool)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "service unavailable")
	}
	return next(bound, req)
}

type verifiedStream struct {
	grpc.ServerStream
	bound context.Context
	pool  *pgxpool.Pool
}

func (s *verifiedStream) Context() context.Context {
	return s.bound
}

func (s *verifiedStream) SendMsg(message any) error {
	if _, err := workauthority.Admit(s.bound, s.pool); err != nil {
		return status.Error(codes.Unavailable, "service unavailable")
	}
	return s.ServerStream.SendMsg(message)
}

func (s *Services) admitStream(server any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	bound, err := workauthority.Admit(stream.Context(), s.authorityPool)
	if err != nil {
		return status.Error(codes.Unavailable, "service unavailable")
	}
	return next(server, &verifiedStream{ServerStream: stream, bound: bound, pool: s.authorityPool})
}
