package grpcdb

import (
	"context"
	"errors"
	"testing"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	mediapb "github.com/macielcr7/vms-proto-go/gen/database/media"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeMediaClient struct {
	getRecordingResp *mediapb.GetRecordingResponse
	getReplayResp    *mediapb.GetReplaySessionResponse
	updateRecording  *mediapb.UpdateRecordingRequest
	updateReplay     *mediapb.UpdateReplaySessionRequest
	updateErr        error
	updatedOverride  *bool
}

func (f *fakeMediaClient) CreateRecording(context.Context, *mediapb.CreateRecordingRequest, ...grpc.CallOption) (*mediapb.CreateRecordingResponse, error) {
	return nil, nil
}

func (f *fakeMediaClient) GetRecording(context.Context, *mediapb.GetRecordingRequest, ...grpc.CallOption) (*mediapb.GetRecordingResponse, error) {
	return f.getRecordingResp, nil
}

func (f *fakeMediaClient) UpdateRecording(_ context.Context, in *mediapb.UpdateRecordingRequest, _ ...grpc.CallOption) (*mediapb.UpdateRecordingResponse, error) {
	f.updateRecording = in
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	updated := true
	if f.updatedOverride != nil {
		updated = *f.updatedOverride
	}
	return &mediapb.UpdateRecordingResponse{Updated: updated}, nil
}

func (f *fakeMediaClient) CreateReplaySession(context.Context, *mediapb.CreateReplaySessionRequest, ...grpc.CallOption) (*mediapb.CreateReplaySessionResponse, error) {
	return nil, nil
}

func (f *fakeMediaClient) GetReplaySession(context.Context, *mediapb.GetReplaySessionRequest, ...grpc.CallOption) (*mediapb.GetReplaySessionResponse, error) {
	return f.getReplayResp, nil
}

func (f *fakeMediaClient) UpdateReplaySession(_ context.Context, in *mediapb.UpdateReplaySessionRequest, _ ...grpc.CallOption) (*mediapb.UpdateReplaySessionResponse, error) {
	f.updateReplay = in
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	updated := true
	if f.updatedOverride != nil {
		updated = *f.updatedOverride
	}
	return &mediapb.UpdateReplaySessionResponse{Updated: updated}, nil
}

func TestConditionalUpdatesCheckResultAndGeneration(t *testing.T) {
	updated := false
	for _, kind := range []conversionjob.MediaType{conversionjob.MediaTypeRecording, conversionjob.MediaTypeReplay} {
		client := &fakeMediaClient{updatedOverride: &updated}
		repo := New(client)
		if err := repo.MarkConverting(context.Background(), mediarepo.MarkConvertingInput{MediaType: kind, MediaID: 1, StartedAt: time.Now(), ExpectedStatus: mediarepo.ConversionStatusQueued, ExpectedGeneration: 19}); !errors.Is(err, mediarepo.ErrConversionStateConflict) {
			t.Fatalf("%s claim: %v", kind, err)
		}
		if kind == conversionjob.MediaTypeRecording && (client.updateRecording.ExpectedConversionGeneration == nil || *client.updateRecording.ExpectedConversionGeneration != 19) {
			t.Fatal("recording generation not sent")
		}
		if kind == conversionjob.MediaTypeReplay && (client.updateReplay.ExpectedConversionGeneration == nil || *client.updateReplay.ExpectedConversionGeneration != 19) {
			t.Fatal("replay generation not sent")
		}
		if err := repo.MarkCompleted(context.Background(), mediarepo.MarkCompletedInput{MediaType: kind, MediaID: 1, ExpectedGeneration: 20}); !errors.Is(err, mediarepo.ErrConversionStateConflict) {
			t.Fatalf("%s complete: %v", kind, err)
		}
		if err := repo.MarkFailed(context.Background(), mediarepo.MarkFailedInput{MediaType: kind, MediaID: 1, ExpectedStatus: mediarepo.ConversionStatusConverting, ExpectedGeneration: 20}); !errors.Is(err, mediarepo.ErrConversionStateConflict) {
			t.Fatalf("%s fail: %v", kind, err)
		}
	}
}

func (f *fakeMediaClient) CreateLiveStreamSession(context.Context, *mediapb.CreateLiveStreamSessionRequest, ...grpc.CallOption) (*mediapb.CreateLiveStreamSessionResponse, error) {
	return nil, nil
}

func (f *fakeMediaClient) RenewLiveStreamSession(context.Context, *mediapb.RenewLiveStreamSessionRequest, ...grpc.CallOption) (*mediapb.RenewLiveStreamSessionResponse, error) {
	return nil, nil
}

func (f *fakeMediaClient) DeleteLiveStreamSession(context.Context, *mediapb.DeleteLiveStreamSessionRequest, ...grpc.CallOption) (*mediapb.DeleteLiveStreamSessionResponse, error) {
	return nil, nil
}

func (f *fakeMediaClient) CountActiveLiveStreamSessionsByCamera(context.Context, *mediapb.CountActiveLiveStreamSessionsByCameraRequest, ...grpc.CallOption) (*mediapb.CountActiveLiveStreamSessionsByCameraResponse, error) {
	return nil, nil
}

func (f *fakeMediaClient) ListExpiredLiveStreamSessions(context.Context, *mediapb.ListExpiredLiveStreamSessionsRequest, ...grpc.CallOption) (*mediapb.ListExpiredLiveStreamSessionsResponse, error) {
	return nil, nil
}

func TestRepositoryGetRecording(t *testing.T) {
	startedAt := time.Date(2026, 3, 7, 11, 59, 0, 0, time.UTC)
	client := &fakeMediaClient{
		getRecordingResp: &mediapb.GetRecordingResponse{
			Recording: &mediapb.Recording{
				Id:                  91,
				Status:              commonpb.RecordingStatus_RECORDING_STATUS_COMPLETED,
				FilePath:            "recordings/2026/03/07/recording_91.dav",
				Mp4FilePath:         "recordings/2026/03/07/recording_91.mp4",
				ConversionStatus:    commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED,
				ConversionStartedAt: timestamppb.New(startedAt),
				OriginalDeleted:     true,
			},
		},
	}

	repo := New(client)
	item, err := repo.Get(context.Background(), conversionjob.MediaTypeRecording, 91)
	if err != nil {
		t.Fatalf("Get() err=%v", err)
	}
	if item.MediaID != 91 {
		t.Fatalf("MediaID=%d want=91", item.MediaID)
	}
	if !item.CaptureCompleted {
		t.Fatal("expected CaptureCompleted=true")
	}
	if item.SourceFilePath != "recordings/2026/03/07/recording_91.dav" {
		t.Fatalf("SourceFilePath=%q", item.SourceFilePath)
	}
	if item.ConversionStatus != mediarepo.ConversionStatusCompleted {
		t.Fatalf("ConversionStatus=%q want=%q", item.ConversionStatus, mediarepo.ConversionStatusCompleted)
	}
	if item.ConversionStartedAt == nil || !item.ConversionStartedAt.Equal(startedAt) {
		t.Fatalf("ConversionStartedAt=%v want=%v", item.ConversionStartedAt, startedAt)
	}
	if !item.OriginalDeleted {
		t.Fatalf("expected OriginalDeleted=true")
	}
}

func TestRepositoryGetReplayCaptureCompleted(t *testing.T) {
	for _, test := range []struct {
		status commonpb.ReplayStatus
		want   bool
	}{
		{status: commonpb.ReplayStatus_REPLAY_STATUS_DOWNLOADING},
		{status: commonpb.ReplayStatus_REPLAY_STATUS_FAILED},
		{status: commonpb.ReplayStatus_REPLAY_STATUS_COMPLETED, want: true},
	} {
		t.Run(test.status.String(), func(t *testing.T) {
			repo := New(&fakeMediaClient{getReplayResp: &mediapb.GetReplaySessionResponse{
				ReplaySession: &mediapb.ReplaySession{Id: 92, Status: test.status},
			}})
			item, err := repo.Get(context.Background(), conversionjob.MediaTypeReplay, 92)
			if err != nil || item.CaptureCompleted != test.want {
				t.Fatalf("Get() CaptureCompleted=%v, err=%v; want %v, nil", item.CaptureCompleted, err, test.want)
			}
		})
	}
}

func TestRepositoryMarkConvertingUsesExpectedState(t *testing.T) {
	client := &fakeMediaClient{}
	repo := New(client)
	expectedStartedAt := time.Date(2026, 3, 7, 11, 0, 0, 0, time.UTC)

	err := repo.MarkConverting(context.Background(), mediarepo.MarkConvertingInput{
		MediaType:         conversionjob.MediaTypeRecording,
		MediaID:           10,
		StartedAt:         time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC),
		ExpectedStatus:    mediarepo.ConversionStatusConverting,
		ExpectedStartedAt: &expectedStartedAt,
	})
	if err != nil {
		t.Fatalf("MarkConverting() err=%v", err)
	}
	if client.updateRecording == nil {
		t.Fatalf("expected update recording request")
	}
	if got := client.updateRecording.GetExpectedConversionStatus(); got != commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING {
		t.Fatalf("ExpectedConversionStatus=%v", got)
	}
	if client.updateRecording.GetExpectedConversionStartedAt() == nil || !client.updateRecording.GetExpectedConversionStartedAt().AsTime().Equal(expectedStartedAt) {
		t.Fatalf("ExpectedConversionStartedAt=%v want=%v", client.updateRecording.GetExpectedConversionStartedAt(), expectedStartedAt)
	}
}

func TestRepositoryMarkCompletedRecording(t *testing.T) {
	client := &fakeMediaClient{}
	repo := New(client)
	result, err := conversionresult.New("recordings/2026/03/07/recording_10.mp4", 4096, 32.5)
	if err != nil {
		t.Fatalf("conversionresult.New() err=%v", err)
	}

	err = repo.MarkCompleted(context.Background(), mediarepo.MarkCompletedInput{
		MediaType:       conversionjob.MediaTypeRecording,
		MediaID:         10,
		Result:          result,
		CompletedAt:     time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC),
		OriginalDeleted: true,
	})
	if err != nil {
		t.Fatalf("MarkCompleted() err=%v", err)
	}
	if client.updateRecording == nil {
		t.Fatalf("expected update recording request")
	}
	if got := client.updateRecording.GetMp4FilePath(); got != "recordings/2026/03/07/recording_10.mp4" {
		t.Fatalf("Mp4FilePath=%q", got)
	}
	if got := client.updateRecording.GetConversionStatus(); got != commonpb.ConversionStatus_CONVERSION_STATUS_COMPLETED {
		t.Fatalf("ConversionStatus=%v", got)
	}
	if !client.updateRecording.GetOriginalDeleted() {
		t.Fatalf("expected OriginalDeleted=true")
	}
}

func TestRepositoryMarkFailedReplay(t *testing.T) {
	client := &fakeMediaClient{}
	repo := New(client)

	err := repo.MarkFailed(context.Background(), mediarepo.MarkFailedInput{
		MediaType:    conversionjob.MediaTypeReplay,
		MediaID:      55,
		ErrorMessage: "ffmpeg failed",
	})
	if err != nil {
		t.Fatalf("MarkFailed() err=%v", err)
	}
	if client.updateReplay == nil {
		t.Fatalf("expected update replay request")
	}
	if got := client.updateReplay.GetConversionStatus(); got != commonpb.ConversionStatus_CONVERSION_STATUS_FAILED {
		t.Fatalf("ConversionStatus=%v", got)
	}
	if got := client.updateReplay.GetConversionError(); got != "ffmpeg failed" {
		t.Fatalf("ConversionError=%q", got)
	}
	if client.updateReplay.ExpectedConversionStatus != nil {
		t.Fatalf("expected ExpectedConversionStatus to be omitted")
	}
}

func TestRepositoryMarkFailedUsesExpectedState(t *testing.T) {
	client := &fakeMediaClient{}
	repo := New(client)
	expectedStartedAt := time.Date(2026, 3, 7, 11, 45, 0, 0, time.UTC)

	err := repo.MarkFailed(context.Background(), mediarepo.MarkFailedInput{
		MediaType:         conversionjob.MediaTypeRecording,
		MediaID:           33,
		ErrorMessage:      "ffmpeg failed",
		ExpectedStatus:    mediarepo.ConversionStatusConverting,
		ExpectedStartedAt: &expectedStartedAt,
	})
	if err != nil {
		t.Fatalf("MarkFailed() err=%v", err)
	}
	if client.updateRecording == nil {
		t.Fatalf("expected update recording request")
	}
	if got := client.updateRecording.GetExpectedConversionStatus(); got != commonpb.ConversionStatus_CONVERSION_STATUS_CONVERTING {
		t.Fatalf("ExpectedConversionStatus=%v", got)
	}
	if client.updateRecording.GetExpectedConversionStartedAt() == nil || !client.updateRecording.GetExpectedConversionStartedAt().AsTime().Equal(expectedStartedAt) {
		t.Fatalf("ExpectedConversionStartedAt=%v want=%v", client.updateRecording.GetExpectedConversionStartedAt(), expectedStartedAt)
	}
}

func TestRepositoryMarkOriginalDeletedReplay(t *testing.T) {
	client := &fakeMediaClient{}
	repo := New(client)

	err := repo.MarkOriginalDeleted(context.Background(), mediarepo.MarkOriginalDeletedInput{
		MediaType: conversionjob.MediaTypeReplay,
		MediaID:   55,
	})
	if err != nil {
		t.Fatalf("MarkOriginalDeleted() err=%v", err)
	}
	if client.updateReplay == nil {
		t.Fatalf("expected update replay request")
	}
	if !client.updateReplay.GetOriginalDeleted() {
		t.Fatalf("expected OriginalDeleted=true")
	}
}
