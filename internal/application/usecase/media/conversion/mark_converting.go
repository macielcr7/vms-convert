package conversion

import (
	"context"
	"errors"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

var (
	// ErrMediaRepositoryRequired indicates the use case is missing the repository dependency.
	ErrMediaRepositoryRequired = errors.New("media repository is required")
	// ErrRemuxerRequired indicates the use case is missing the remuxer dependency.
	ErrRemuxerRequired = errors.New("remuxer is required")
	// ErrFileStoreRequired indicates the use case is missing the filesystem dependency.
	ErrFileStoreRequired = errors.New("file store is required")
	// ErrExpectedConversionStatusRequired indicates the compare-and-set transition is missing its expected state.
	ErrExpectedConversionStatusRequired = errors.New("expected conversion status is required")
)

// MarkConverting marks a media row as converting.
type MarkConverting struct {
	MediaRepository mediarepo.Repository
	Clock           appshared.Clock
}

// MarkConvertingInput is the input for the mark converting transition.
type MarkConvertingInput struct {
	Job                conversionjob.Job
	StartedAt          *time.Time
	ExpectedStatus     mediarepo.ConversionStatus
	ExpectedStartedAt  *time.Time
	ExpectedGeneration uint64
}

// Execute applies the converting transition in the repository.
func (u MarkConverting) Execute(ctx context.Context, input MarkConvertingInput) error {
	if u.MediaRepository == nil {
		return ErrMediaRepositoryRequired
	}
	if err := input.Job.Validate(); err != nil {
		return err
	}
	if input.ExpectedStatus == "" {
		return ErrExpectedConversionStatusRequired
	}

	startedAt := useClock(u.Clock).Now().UTC()
	if input.StartedAt != nil && !input.StartedAt.IsZero() {
		startedAt = input.StartedAt.UTC()
	}

	return u.MediaRepository.MarkConverting(ctx, mediarepo.MarkConvertingInput{
		MediaType:          input.Job.MediaType,
		MediaID:            input.Job.MediaID,
		StartedAt:          startedAt,
		ExpectedStatus:     input.ExpectedStatus,
		ExpectedStartedAt:  input.ExpectedStartedAt,
		ExpectedGeneration: input.ExpectedGeneration,
	})
}
