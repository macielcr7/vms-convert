package grpcdb

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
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

	switch st.Code() {
	case codes.NotFound:
		return mediarepo.ErrMediaNotFound
	case codes.Aborted, codes.FailedPrecondition:
		return mediarepo.ErrConversionStateConflict
	default:
		return grpcmeta.DatabaseError(st)
	}
}
