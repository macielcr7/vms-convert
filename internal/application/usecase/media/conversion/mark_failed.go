package conversion

import (
	"context"
	"errors"
	"strings"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

var (
	// ErrConversionMessageRequired indicates a terminal failure was recorded without a message.
	ErrConversionMessageRequired = errors.New("conversion error message is required")
)

// MarkFailed marks a media row as failed.
type MarkFailed struct {
	MediaRepository mediarepo.Repository
}

// MarkFailedInput is the input for the mark failed transition.
type MarkFailedInput struct {
	Job                conversionjob.Job
	ErrorMessage       string
	ExpectedStatus     mediarepo.ConversionStatus
	ExpectedStartedAt  *time.Time
	ExpectedGeneration uint64
}

// Execute applies the failed transition in the repository.
func (u MarkFailed) Execute(ctx context.Context, input MarkFailedInput) error {
	if u.MediaRepository == nil {
		return ErrMediaRepositoryRequired
	}
	if err := input.Job.Validate(); err != nil {
		return err
	}

	errorMessage := mediarepo.NormalizeErrorMessage(input.ErrorMessage)
	if strings.TrimSpace(errorMessage) == "" {
		return ErrConversionMessageRequired
	}

	return u.MediaRepository.MarkFailed(ctx, mediarepo.MarkFailedInput{
		MediaType:          input.Job.MediaType,
		MediaID:            input.Job.MediaID,
		ErrorMessage:       errorMessage,
		ExpectedStatus:     input.ExpectedStatus,
		ExpectedStartedAt:  input.ExpectedStartedAt,
		ExpectedGeneration: input.ExpectedGeneration,
	})
}
