package grpcdb

import (
	"errors"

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
	case codes.InvalidArgument, codes.NotFound:
		return errors.New(st.Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		return errors.New("vms-database unavailable")
	default:
		return errors.New(st.Message())
	}
}
