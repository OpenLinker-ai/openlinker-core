package coreapi

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority/httpgate"
)

func newRecoveryFence(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config) *workauthority.Fence {
	fence := workauthority.NewFence(pool)
	if cfg.CollaborationOff() {
		fence.RelaxWhileOff(ctx)
	}
	return fence
}

func registerRecoveryGate(e *echo.Echo, fence *workauthority.Fence) {
	if fence == nil {
		return
	}
	e.Use(httpgate.RequireFence(fence, runtime.RuntimeClusterReadiness{
		Status: "not_ready", Reasons: []string{"authority_unavailable"},
	}))
}

func (s *Services) admitUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	bound, err := s.recovery.Admit(ctx)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "service unavailable")
	}
	return next(bound, req)
}

type verifiedStream struct {
	grpc.ServerStream
	bound context.Context
	fence *workauthority.Fence
}

func (s *verifiedStream) Context() context.Context {
	return s.bound
}

func (s *verifiedStream) SendMsg(message any) error {
	if _, err := s.fence.Admit(s.bound); err != nil {
		return status.Error(codes.Unavailable, "service unavailable")
	}
	return s.ServerStream.SendMsg(message)
}

func (s *Services) admitStream(server any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	bound, err := s.recovery.Admit(stream.Context())
	if err != nil {
		return status.Error(codes.Unavailable, "service unavailable")
	}
	return next(server, &verifiedStream{ServerStream: stream, bound: bound, fence: s.recovery})
}
