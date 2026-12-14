package grpcdb

import (
	"google.golang.org/grpc/status"

	"github.com/macielcr7/vms-convert/internal/infra/service/shared/grpcmeta"
)

func mapGRPCError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	return grpcmeta.DatabaseError(st)
}
