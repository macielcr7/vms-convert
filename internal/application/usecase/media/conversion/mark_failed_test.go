package conversion

import (
	"context"
	"errors"
	"testing"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

type markFailedRepoStub struct {
	input *mediarepo.MarkFailedInput
	err   error
}

func (s *markFailedRepoStub) Get(context.Context, conversionjob.MediaType, uint64) (mediarepo.Record, error) {
	return mediarepo.Record{}, nil
}

func (s *markFailedRepoStub) MarkConverting(context.Context, mediarepo.MarkConvertingInput) error {
	return nil
}

func (s *markFailedRepoStub) MarkCompleted(context.Context, mediarepo.MarkCompletedInput) error {
	return nil
}

func (s *markFailedRepoStub) MarkOriginalDeleted(context.Context, mediarepo.MarkOriginalDeletedInput) error {
	return nil
}

func (s *markFailedRepoStub) MarkFailed(_ context.Context, input mediarepo.MarkFailedInput) error {
	s.input = &input
	return s.err
}

func newMarkFailedJob(t *testing.T) conversionjob.Job {
	t.Helper()

	job, err := conversionjob.New(
		"job-failed",
		conversionjob.MediaTypeReplay,
		7,
		"replays/2026/03/14/replay_7.dav",
		"replays/2026/03/14/replay_7.mp4",
		"",
		time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatalf("conversionjob.New() err=%v", err)
	}
	return job
}

func TestMarkFailedExecute_RequiresRepository(t *testing.T) {
	err := (MarkFailed{}).Execute(context.Background(), MarkFailedInput{})
	if !errors.Is(err, ErrMediaRepositoryRequired) {
		t.Fatalf("expected ErrMediaRepositoryRequired, got %v", err)
	}
}

func TestMarkFailedExecute_RequiresErrorMessage(t *testing.T) {
	repo := &markFailedRepoStub{}

	err := (MarkFailed{MediaRepository: repo}).Execute(context.Background(), MarkFailedInput{
		Job:          newMarkFailedJob(t),
		ErrorMessage: "   ",
	})
	if !errors.Is(err, ErrConversionMessageRequired) {
		t.Fatalf("expected ErrConversionMessageRequired, got %v", err)
	}
	if repo.input != nil {
		t.Fatalf("expected repository not to be called")
	}
}

func TestMarkFailedExecute_NormalizesMessage(t *testing.T) {
	repo := &markFailedRepoStub{}
	job := newMarkFailedJob(t)
	expectedStartedAt := time.Date(2026, 3, 14, 12, 15, 0, 0, time.UTC)

	err := (MarkFailed{MediaRepository: repo}).Execute(context.Background(), MarkFailedInput{
		Job:               job,
		ErrorMessage:      "  ffmpeg failed  ",
		ExpectedStatus:    mediarepo.ConversionStatusConverting,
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
	if repo.input.ErrorMessage != "ffmpeg failed" {
		t.Fatalf("ErrorMessage=%q", repo.input.ErrorMessage)
	}
	if repo.input.ExpectedStatus != mediarepo.ConversionStatusConverting {
		t.Fatalf("ExpectedStatus=%q", repo.input.ExpectedStatus)
	}
	if repo.input.ExpectedStartedAt == nil || !repo.input.ExpectedStartedAt.Equal(expectedStartedAt) {
		t.Fatalf("ExpectedStartedAt=%v want=%v", repo.input.ExpectedStartedAt, expectedStartedAt)
	}
}

var _ mediarepo.Repository = (*markFailedRepoStub)(nil)
