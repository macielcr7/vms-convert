package grpcdb

import (
	"errors"

	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	case codes.InvalidArgument:
		return errors.New(st.Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		return errors.New("vms-database unavailable")
	default:
		return errors.New(st.Message())
	}
}
