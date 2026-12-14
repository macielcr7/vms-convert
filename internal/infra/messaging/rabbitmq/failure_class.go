package rabbitmq

import (
	"context"
	"errors"
	"io/fs"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

// Only fixed labels belong in DLQ headers. Raw error messages can include
// file paths, malformed payload fields and upstream request details.
func failureClass(reason string, cause error) string {
	switch {
	case errors.Is(cause, conversionjob.ErrInvalidTargetFilePath), errors.Is(cause, usecaseconversion.ErrTargetPathMismatch):
		return "target_path_mismatch"
	case errors.Is(cause, conversionjob.ErrInvalidSourceFilePath), errors.Is(cause, usecaseconversion.ErrSourcePathMismatch):
		return "source_path_mismatch"
	case reason == "invalid_payload":
		return "invalid_payload"
	case reason == "invalid_retry_count":
		return "invalid_retry_count"
	case errors.Is(cause, mediarepo.ErrMediaNotFound):
		return "media_not_found"
	case errors.Is(cause, mediarepo.ErrConversionStateConflict):
		return "conversion_state_conflict"
	case errors.Is(cause, fs.ErrPermission):
		return "permission_denied"
	case errors.Is(cause, fs.ErrNotExist):
		return "file_not_found"
	case errors.Is(cause, mediasvc.ErrInvalidArtifact):
		return "invalid_artifact"
	case errors.Is(cause, mediasvc.ErrSizeLimit):
		return "size_limit"
	case errors.Is(cause, mediasvc.ErrStagingCapacity):
		return "staging_capacity"
	case errors.Is(cause, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(cause, context.Canceled):
		return "canceled"
	}
	switch status.Code(cause) {
	case codes.InvalidArgument:
		return "grpc_invalid_argument"
	case codes.Unavailable:
		return "grpc_unavailable"
	case codes.DeadlineExceeded:
		return "deadline_exceeded"
	case codes.PermissionDenied:
		return "permission_denied"
	}
	if errors.Is(cause, usecaseconversion.ErrCompletionFinalizationPending) {
		return "completion_pending"
	}
	return "unclassified"
}
