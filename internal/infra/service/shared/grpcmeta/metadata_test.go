package grpcmeta

import (
	"context"
	"testing"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestUnaryClientCorrelationInterceptor_AddsHeader(t *testing.T) {
	interceptor := UnaryClientCorrelationInterceptor(appshared.CorrelationIDFromContext)
	ctx := appshared.WithCorrelationID(context.Background(), "job-123")

	err := interceptor(ctx, "/database.Media/UpdateRecording", nil, nil, nil, func(callCtx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		md, ok := metadata.FromOutgoingContext(callCtx)
		if !ok {
			t.Fatalf("expected outgoing metadata")
		}
		if got := md.Get(correlationIDHeader); len(got) != 1 || got[0] != "job-123" {
			t.Fatalf("x-correlation-id=%v want [job-123]", got)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("interceptor() err=%v", err)
	}
}
