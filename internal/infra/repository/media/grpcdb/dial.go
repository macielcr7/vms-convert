package grpcdb

import (
	"context"
	"fmt"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	grpcmeta "github.com/macielcr7/vms-convert/internal/infra/service/shared/grpcmeta"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type DialResult struct {
	Conn   *grpc.ClientConn
	Media  mediapb.VmsDatabaseMediaServiceClient
	System systempb.VmsDatabaseSystemServiceClient
}

func Dial(ctx context.Context, addr string, dialTimeout, rpcTimeout time.Duration) (DialResult, error) {
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(
		dialCtx,
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithChainUnaryInterceptor(
			grpcmeta.UnaryClientTimeout(rpcTimeout),
			grpcmeta.UnaryClientCorrelationInterceptor(appshared.CorrelationIDFromContext),
		),
	)
	if err != nil {
		return DialResult{}, fmt.Errorf("dial vms-database media: %w", err)
	}

	return DialResult{
		Conn:   conn,
		Media:  mediapb.NewVmsDatabaseMediaServiceClient(conn),
		System: systempb.NewVmsDatabaseSystemServiceClient(conn),
	}, nil
}
