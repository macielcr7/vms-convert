package conversion

import (
	"context"
	"errors"
	"testing"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

type markConvertingRepoStub struct {
	input *mediarepo.MarkConvertingInput
	err   error
}

func (s *markConvertingRepoStub) Get(context.Context, conversionjob.MediaType, uint64) (mediarepo.Record, error) {
	return mediarepo.Record{}, nil
}

func (s *markConvertingRepoStub) MarkConverting(_ context.Context, input mediarepo.MarkConvertingInput) error {
	s.input = &input
	return s.err
}

func (s *markConvertingRepoStub) MarkCompleted(context.Context, mediarepo.MarkCompletedInput) error {
	return nil
}

func (s *markConvertingRepoStub) MarkOriginalDeleted(context.Context, mediarepo.MarkOriginalDeletedInput) error {
	return nil
}

func (s *markConvertingRepoStub) MarkFailed(context.Context, mediarepo.MarkFailedInput) error {
	return nil
}

type markConvertingClock struct{ now time.Time }

func (c markConvertingClock) Now() time.Time { return c.now }

func newMarkConvertingJob(t *testing.T) conversionjob.Job {
	t.Helper()

	job, err := conversionjob.New(
		"job-converting",
		conversionjob.MediaTypeRecording,
		42,
		"recordings/2026/03/14/camera_42.dav",
		"recordings/2026/03/14/camera_42.mp4",
		"",
		time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatalf("conversionjob.New() err=%v", err)
	}
	return job
}

func TestMarkConvertingExecute_RequiresRepository(t *testing.T) {
	err := (MarkConverting{}).Execute(context.Background(), MarkConvertingInput{})
	if !errors.Is(err, ErrMediaRepositoryRequired) {
		t.Fatalf("expected ErrMediaRepositoryRequired, got %v", err)
	}
}

func TestMarkConvertingExecute_ValidatesJob(t *testing.T) {
	repo := &markConvertingRepoStub{}

	err := (MarkConverting{MediaRepository: repo}).Execute(context.Background(), MarkConvertingInput{
		ExpectedStatus: mediarepo.ConversionStatusPending,
		Job:            conversionjob.Job{},
	})
	if !errors.Is(err, conversionjob.ErrInvalidJobID) {
		t.Fatalf("expected ErrInvalidJobID, got %v", err)
	}
	if repo.input != nil {
		t.Fatalf("expected repository not to be called")
	}
}

func TestMarkConvertingExecute_UsesClockAndRepository(t *testing.T) {
	job := newMarkConvertingJob(t)
	repo := &markConvertingRepoStub{}
	now := time.Date(2026, 3, 14, 15, 4, 5, 0, time.FixedZone("x", -3*3600))
	expectedStartedAt := time.Date(2026, 3, 14, 14, 0, 0, 0, time.UTC)

	err := (MarkConverting{
		MediaRepository: repo,
		Clock:           markConvertingClock{now: now},
	}).Execute(context.Background(), MarkConvertingInput{
		Job:               job,
		ExpectedStatus:    mediarepo.ConversionStatusQueued,
		ExpectedStartedAt: &expectedStartedAt,
	})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if repo.input == nil {
		t.Fatalf("expected repository input")
	}
	if repo.input.MediaType != job.MediaType || repo.input.MediaID != job.MediaID {
		t.Fatalf("input=%+v", repo.input)
	}
	if !repo.input.StartedAt.Equal(now.UTC()) {
		t.Fatalf("StartedAt=%v want=%v", repo.input.StartedAt, now.UTC())
	}
	if repo.input.ExpectedStatus != mediarepo.ConversionStatusQueued {
		t.Fatalf("ExpectedStatus=%q want=%q", repo.input.ExpectedStatus, mediarepo.ConversionStatusQueued)
	}
	if repo.input.ExpectedStartedAt == nil || !repo.input.ExpectedStartedAt.Equal(expectedStartedAt) {
		t.Fatalf("ExpectedStartedAt=%v want=%v", repo.input.ExpectedStartedAt, expectedStartedAt)
	}
}

func TestMarkConvertingExecute_RequiresExpectedStatus(t *testing.T) {
	job := newMarkConvertingJob(t)
	repo := &markConvertingRepoStub{}

	err := (MarkConverting{MediaRepository: repo}).Execute(context.Background(), MarkConvertingInput{Job: job})
	if !errors.Is(err, ErrExpectedConversionStatusRequired) {
		t.Fatalf("expected ErrExpectedConversionStatusRequired, got %v", err)
	}
}

var _ mediarepo.Repository = (*markConvertingRepoStub)(nil)
var _ conversionresult.Result
