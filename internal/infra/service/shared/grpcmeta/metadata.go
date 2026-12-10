package grpcmeta

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const correlationIDHeader = "x-correlation-id"

func UnaryClientCorrelationInterceptor(extract func(context.Context) string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if extract == nil {
			return invoker(ctx, method, req, reply, cc, opts...)
		}

		correlationID := strings.TrimSpace(extract(ctx))
		if correlationID == "" {
			return invoker(ctx, method, req, reply, cc, opts...)
		}

		md, ok := metadata.FromOutgoingContext(ctx)
		if ok {
			md = md.Copy()
		} else {
			md = metadata.New(nil)
		}
		md.Set(correlationIDHeader, correlationID)

		return invoker(metadata.NewOutgoingContext(ctx, md), method, req, reply, cc, opts...)
	}
}
