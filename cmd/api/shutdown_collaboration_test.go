package main

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestShutdownRetiresCollaborationOnlyAfterAllIngress(t *testing.T) {
	for _, failure := range []string{"", "worker", "http", "mtls", "grpc", "cluster", "retire"} {
		t.Run("failure-"+failure, func(t *testing.T) {
			var calls []string
			injected := errors.New("injected stop failure")
			phase := func(name string) coreShutdownFunc {
				return func(ctx context.Context) error {
					if _, ok := ctx.Deadline(); !ok {
						t.Fatal("missing shutdown deadline")
					}
					calls = append(calls, name)
					if failure == name {
						return injected
					}
					return nil
				}
			}
			_, err := runCoreShutdown(coreShutdownPlan{ShutdownRuntimeController: phase("worker"), ShutdownHTTP: phase("http"),
				ShutdownRuntimeMTLS: phase("mtls"), ShutdownA2AGRPC: phase("grpc"), CloseRuntimeCluster: phase("cluster"),
				RetireCollaboration: phase("retire")})
			want := []string{"worker", "http", "mtls", "grpc", "cluster"}
			if failure == "" || failure == "retire" {
				want = append(want, "retire")
			}
			if !slices.Equal(calls, want) || (failure == "") != (err == nil) || failure != "" && !errors.Is(err, injected) {
				t.Fatalf("unexpected shutdown calls %v and error %v", calls, err)
			}
		})
	}
}
