package grpcdb

import (
	"errors"
	"testing"

	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMapGRPCError(t *testing.T) {
	t.Parallel()

	rawErr := errors.New("boom")
	cases := []struct {
		name string
		err  error
		want error
		msg  string
	}{
		{name: "nil", err: nil},
		{name: "raw", err: rawErr, want: rawErr},
		{name: "not_found", err: status.Error(codes.NotFound, "missing"), want: mediarepo.ErrMediaNotFound},
		{name: "failed_precondition", err: status.Error(codes.FailedPrecondition, "stale state"), want: mediarepo.ErrConversionStateConflict},
		{name: "aborted", err: status.Error(codes.Aborted, "stale state"), want: mediarepo.ErrConversionStateConflict},
		{name: "invalid_argument", err: status.Error(codes.InvalidArgument, "bad input"), msg: "bad input"},
		{name: "unavailable", err: status.Error(codes.Unavailable, "transport"), msg: "vms-database unavailable"},
		{name: "deadline_exceeded", err: status.Error(codes.DeadlineExceeded, "timeout"), msg: "vms-database unavailable"},
		{name: "other", err: status.Error(codes.Internal, "internal"), msg: "internal"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := mapGRPCError(tc.err)
			switch {
			case tc.want != nil:
				if !errors.Is(got, tc.want) {
					t.Fatalf("got=%v want=%v", got, tc.want)
				}
			case tc.msg != "":
				if got == nil || got.Error() != tc.msg {
					t.Fatalf("got=%v want=%q", got, tc.msg)
				}
				if status.Code(got) != status.Code(tc.err) || status.Convert(got).Message() != tc.msg {
					t.Fatalf("unexpected mapped status: %v", status.Convert(got))
				}
			default:
				if got != nil {
					t.Fatalf("got=%v want=nil", got)
				}
			}
		})
	}
}
