package grpcdb

import (
	"context"
	"fmt"
	"math"
	"path"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const sourceService = "vms-convert"

type mediaClient interface {
	GetRecording(ctx context.Context, in *mediapb.GetRecordingRequest, opts ...grpc.CallOption) (*mediapb.GetRecordingResponse, error)
	GetReplaySession(ctx context.Context, in *mediapb.GetReplaySessionRequest, opts ...grpc.CallOption) (*mediapb.GetReplaySessionResponse, error)
	UpdateRecording(ctx context.Context, in *mediapb.UpdateRecordingRequest, opts ...grpc.CallOption) (*mediapb.UpdateRecordingResponse, error)
	UpdateReplaySession(ctx context.Context, in *mediapb.UpdateReplaySessionRequest, opts ...grpc.CallOption) (*mediapb.UpdateReplaySessionResponse, error)
}

type Repository struct {
	client mediaClient
}

func New(client mediaClient) *Repository {
	return &Repository{client: client}
}

func (r *Repository) Get(ctx context.Context, mediaType conversionjob.MediaType, mediaID uint64) (mediarepo.Record, error) {
	if r.client == nil {
		return mediarepo.Record{}, fmt.Errorf("media client is required")
	}

	switch mediaType {
	case conversionjob.MediaTypeRecording:
		resp, err := r.client.GetRecording(ctx, &mediapb.GetRecordingRequest{
			Context:     requestContext(ctx),
			RecordingId: mediaID,
		})
		if err != nil {
			return mediarepo.Record{}, mapGRPCError(err)
		}
		if resp.GetRecording() == nil {
			return mediarepo.Record{}, fmt.Errorf("missing recording in response")
		}
		return mapRecording(resp.GetRecording()), nil
	case conversionjob.MediaTypeReplay:
		resp, err := r.client.GetReplaySession(ctx, &mediapb.GetReplaySessionRequest{
			Context:         requestContext(ctx),
			ReplaySessionId: mediaID,
		})
		if err != nil {
			return mediarepo.Record{}, mapGRPCError(err)
		}
		if resp.GetReplaySession() == nil {
			return mediarepo.Record{}, fmt.Errorf("missing replay_session in response")
		}
		return mapReplaySession(resp.GetReplaySession()), nil
	default:
		return mediarepo.Record{}, fmt.Errorf("%w: %q", conversionjob.ErrInvalidMediaType, mediaType)
	}
}

func (r *Repository) MarkConverting(ctx context.Context, input mediarepo.MarkConvertingInput) error {
	if r.client == nil {
		return fmt.Errorf("media client is required")
	}

	switch input.MediaType {
	case conversionjob.MediaTypeRecording:
		statusValue := commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING
		expectedStatus := mapConversionStatusToProto(input.ExpectedStatus)
		resp, err := r.client.UpdateRecording(ctx, &mediapb.UpdateRecordingRequest{
			Context:                      requestContext(ctx),
			RecordingId:                  input.MediaID,
			ConversionStatus:             &statusValue,
			ConversionStartedAt:          timestamppb.New(input.StartedAt.UTC()),
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionStartedAt:  optionalTimestamp(input.ExpectedStartedAt),
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	case conversionjob.MediaTypeReplay:
		statusValue := commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING
		expectedStatus := mapConversionStatusToProto(input.ExpectedStatus)
		resp, err := r.client.UpdateReplaySession(ctx, &mediapb.UpdateReplaySessionRequest{
			Context:                      requestContext(ctx),
			ReplaySessionId:              input.MediaID,
			ConversionStatus:             &statusValue,
			ConversionStartedAt:          timestamppb.New(input.StartedAt.UTC()),
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionStartedAt:  optionalTimestamp(input.ExpectedStartedAt),
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	default:
		return fmt.Errorf("%w: %q", conversionjob.ErrInvalidMediaType, input.MediaType)
	}
}

func (r *Repository) MarkCompleted(ctx context.Context, input mediarepo.MarkCompletedInput) error {
	if r.client == nil {
		return fmt.Errorf("media client is required")
	}

	fileName := input.Result.TargetFileName
	if strings.TrimSpace(fileName) == "" {
		fileName = path.Base(input.Result.TargetFilePath)
	}
	filePath := input.Result.TargetFilePath
	fileSize := input.Result.TargetFileSize
	duration := float32(input.Result.DurationSeconds)
	statusValue := commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED
	completedAt := timestamppb.New(input.CompletedAt.UTC())
	clearError := ""
	originalDeleted := input.OriginalDeleted
	expectedStatus := commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING

	switch input.MediaType {
	case conversionjob.MediaTypeRecording:
		resp, err := r.client.UpdateRecording(ctx, &mediapb.UpdateRecordingRequest{
			Context:                      requestContext(ctx),
			RecordingId:                  input.MediaID,
			ConversionStatus:             &statusValue,
			Mp4FileName:                  &fileName,
			Mp4FilePath:                  &filePath,
			Mp4FileSize:                  &fileSize,
			Mp4DurationSeconds:           &duration,
			ConversionCompletedAt:        completedAt,
			ConversionError:              &clearError,
			OriginalDeleted:              &originalDeleted,
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	case conversionjob.MediaTypeReplay:
		resp, err := r.client.UpdateReplaySession(ctx, &mediapb.UpdateReplaySessionRequest{
			Context:                      requestContext(ctx),
			ReplaySessionId:              input.MediaID,
			ConversionStatus:             &statusValue,
			Mp4FileName:                  &fileName,
			Mp4FilePath:                  &filePath,
			Mp4FileSize:                  &fileSize,
			Mp4DurationSeconds:           &duration,
			ConversionCompletedAt:        completedAt,
			ConversionError:              &clearError,
			OriginalDeleted:              &originalDeleted,
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	default:
		return fmt.Errorf("%w: %q", conversionjob.ErrInvalidMediaType, input.MediaType)
	}
}

func (r *Repository) MarkOriginalDeleted(ctx context.Context, input mediarepo.MarkOriginalDeletedInput) error {
	if r.client == nil {
		return fmt.Errorf("media client is required")
	}

	originalDeleted := true
	expectedStatus := commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED
	switch input.MediaType {
	case conversionjob.MediaTypeRecording:
		resp, err := r.client.UpdateRecording(ctx, &mediapb.UpdateRecordingRequest{
			Context:                      requestContext(ctx),
			RecordingId:                  input.MediaID,
			OriginalDeleted:              &originalDeleted,
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	case conversionjob.MediaTypeReplay:
		resp, err := r.client.UpdateReplaySession(ctx, &mediapb.UpdateReplaySessionRequest{
			Context:                      requestContext(ctx),
			ReplaySessionId:              input.MediaID,
			OriginalDeleted:              &originalDeleted,
			ExpectedConversionStatus:     &expectedStatus,
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	default:
		return fmt.Errorf("%w: %q", conversionjob.ErrInvalidMediaType, input.MediaType)
	}
}

func (r *Repository) MarkFailed(ctx context.Context, input mediarepo.MarkFailedInput) error {
	if r.client == nil {
		return fmt.Errorf("media client is required")
	}

	statusValue := commonpb.ConversionStatus_CONVERSION_STATUS_FAILED
	errorMessage := mediarepo.NormalizeErrorMessage(input.ErrorMessage)
	expectedStatus := optionalConversionStatus(input.ExpectedStatus)
	expectedStartedAt := optionalTimestamp(input.ExpectedStartedAt)

	switch input.MediaType {
	case conversionjob.MediaTypeRecording:
		resp, err := r.client.UpdateRecording(ctx, &mediapb.UpdateRecordingRequest{
			Context:                      requestContext(ctx),
			RecordingId:                  input.MediaID,
			ConversionStatus:             &statusValue,
			ConversionError:              &errorMessage,
			ExpectedConversionStatus:     expectedStatus,
			ExpectedConversionStartedAt:  expectedStartedAt,
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	case conversionjob.MediaTypeReplay:
		resp, err := r.client.UpdateReplaySession(ctx, &mediapb.UpdateReplaySessionRequest{
			Context:                      requestContext(ctx),
			ReplaySessionId:              input.MediaID,
			ConversionStatus:             &statusValue,
			ConversionError:              &errorMessage,
			ExpectedConversionStatus:     expectedStatus,
			ExpectedConversionStartedAt:  expectedStartedAt,
			ExpectedConversionGeneration: &input.ExpectedGeneration,
		})
		return updateResult(resp.GetUpdated(), err)
	default:
		return fmt.Errorf("%w: %q", conversionjob.ErrInvalidMediaType, input.MediaType)
	}
}

func requestContext(ctx context.Context) *commonpb.RequestContext {
	return &commonpb.RequestContext{
		CorrelationId: appshared.CorrelationIDFromContext(ctx),
		SourceService: sourceService,
	}
}

func mapRecording(in *mediapb.Recording) mediarepo.Record {
	return mediarepo.Record{
		MediaType:            conversionjob.MediaTypeRecording,
		MediaID:              in.GetId(),
		CaptureCompleted:     in.GetStatus() == commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED,
		RecordingWindow:      recordingWindow(in),
		CaptureDuration:      captureDuration(in),
		SourceFilePath:       strings.TrimSpace(in.GetFilePath()),
		TargetFilePath:       strings.TrimSpace(in.GetMp4FilePath()),
		ConversionStatus:     mapConversionStatus(in.GetConversionStatus()),
		ConversionGeneration: in.GetConversionGeneration(),
		ConversionStartedAt:  optionalTime(in.GetConversionStartedAt()),
		OriginalDeleted:      in.GetOriginalDeleted(),
	}
}

func captureDuration(in *mediapb.Recording) time.Duration {
	ms := in.GetCapturedDurationMs()
	if in.GetStatus() != commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED || ms > math.MaxInt64/uint64(time.Millisecond) {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

// Keep the requested window as an independent guard against a truncated capture.
// Only a completed recording with consistent timing can use it as a reference.
func recordingWindow(in *mediapb.Recording) time.Duration {
	start, end := in.GetStartTime(), in.GetEndTime()
	if in.GetStatus() != commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED ||
		!start.IsValid() || !end.IsValid() || start.AsTime().IsZero() {
		return 0
	}
	window := end.AsTime().Sub(start.AsTime())
	if window <= 0 {
		return 0
	}
	// Legacy rows can omit duration_seconds. Allow timestamps rounded to seconds.
	if duration := time.Duration(in.GetDurationSeconds()) * time.Second; duration > 0 && (duration-window).Abs() > time.Second {
		return 0
	}
	return window
}

func mapReplaySession(in *mediapb.ReplaySession) mediarepo.Record {
	return mediarepo.Record{
		MediaType:            conversionjob.MediaTypeReplay,
		MediaID:              in.GetId(),
		CaptureCompleted:     in.GetStatus() == commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED,
		SourceFilePath:       strings.TrimSpace(in.GetFilePath()),
		TargetFilePath:       strings.TrimSpace(in.GetMp4FilePath()),
		ConversionStatus:     mapConversionStatus(in.GetConversionStatus()),
		ConversionGeneration: in.GetConversionGeneration(),
		ConversionStartedAt:  optionalTime(in.GetConversionStartedAt()),
		OriginalDeleted:      in.GetOriginalDeleted(),
	}
}

func updateResult(updated bool, err error) error {
	if err != nil {
		return mapGRPCError(err)
	}
	if !updated {
		return mediarepo.ErrConversionStateConflict
	}
	return nil
}

func mapConversionStatus(status commonpb.ConversionStatus) mediarepo.ConversionStatus {
	switch status {
	case commonpb.ConversionStatus_CONVERSION_STATUS_PENDING:
		return mediarepo.ConversionStatusPending
	case commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED:
		return mediarepo.ConversionStatusQueued
	case commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING:
		return mediarepo.ConversionStatusConverting
	case commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED:
		return mediarepo.ConversionStatusCompleted
	case commonpb.ConversionStatus_CONVERSION_STATUS_FAILED:
		return mediarepo.ConversionStatusFailed
	case commonpb.ConversionStatus_CONVERSION_STATUS_SKIPPED:
		return mediarepo.ConversionStatusSkipped
	default:
		return ""
	}
}

func mapConversionStatusToProto(status mediarepo.ConversionStatus) commonpb.ConversionStatus {
	switch status {
	case mediarepo.ConversionStatusPending:
		return commonpb.ConversionStatus_CONVERSION_STATUS_PENDING
	case mediarepo.ConversionStatusQueued:
		return commonpb.ConversionStatus_CONVERSION_STATUS_QUEUED
	case mediarepo.ConversionStatusConverting:
		return commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING
	case mediarepo.ConversionStatusCompleted:
		return commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED
	case mediarepo.ConversionStatusFailed:
		return commonpb.ConversionStatus_CONVERSION_STATUS_FAILED
	case mediarepo.ConversionStatusSkipped:
		return commonpb.ConversionStatus_CONVERSION_STATUS_SKIPPED
	default:
		return commonpb.ConversionStatus_CONVERSION_STATUS_UNSPECIFIED
	}
}

func optionalTimestamp(value *time.Time) *timestamppb.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}
	return timestamppb.New(value.UTC())
}

func optionalConversionStatus(value mediarepo.ConversionStatus) *commonpb.ConversionStatus {
	if value == "" {
		return nil
	}
	status := mapConversionStatusToProto(value)
	return &status
}

func optionalTime(value *timestamppb.Timestamp) *time.Time {
	if value == nil {
		return nil
	}
	parsed := value.AsTime().UTC()
	return &parsed
}
