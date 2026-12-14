package grpcmeta

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type databaseError struct {
	status *status.Status
}

func (e databaseError) Error() string              { return e.status.Message() }
func (e databaseError) GRPCStatus() *status.Status { return e.status }

// DatabaseError keeps the code for diagnostics without forwarding transport
// details or changing the message used by conversion records and alerts.
func DatabaseError(st *status.Status) error {
	message := st.Message()
	if st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded {
		message = "vms-database unavailable"
	}
	return databaseError{status: status.New(st.Code(), message)}
}
