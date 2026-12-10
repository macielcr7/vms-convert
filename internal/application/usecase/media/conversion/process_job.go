package conversion

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	systemrepo "github.com/macielcr7/vms-convert/internal/domain/repository/system"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

var (
	// ErrSourcePathMismatch indicates the job source path differs from the persisted media.
	ErrSourcePathMismatch = errors.New("source file path mismatch")
	// ErrTargetPathMismatch indicates the job target path differs from the persisted media.
	ErrTargetPathMismatch = errors.New("target file path mismatch")
	// ErrCompletionFinalizationPending indicates the `.mp4` was persisted but original cleanup still needs retry.
	ErrCompletionFinalizationPending = errors.New("conversion completion finalization pending")
)

// ProcessOutcome identifies the terminal outcome of a ProcessJob execution.
type ProcessOutcome string

const (
	// ProcessOutcomeConverted indicates the remux completed and the DB was updated.
	ProcessOutcomeConverted ProcessOutcome = "converted"
	// ProcessOutcomeAlreadyCompleted indicates the job was skipped because the DB is already completed.
	ProcessOutcomeAlreadyCompleted ProcessOutcome = "already_completed"
	// ProcessOutcomeAlreadyProcessing indicates another worker already owns the active conversion.
	ProcessOutcomeAlreadyProcessing ProcessOutcome = "already_processing"
	// ProcessOutcomeAlreadyTerminal indicates the job was skipped because the DB is already in a non-retriable terminal state.
	ProcessOutcomeAlreadyTerminal ProcessOutcome = "already_terminal"
	// ProcessOutcomeCaptureNotCompleted indicates conversion was skipped until capture succeeds.
	ProcessOutcomeCaptureNotCompleted ProcessOutcome = "capture_not_completed"
	// ProcessOutcomeCompletionPending indicates completion metadata is durable but original cleanup still needs retry.
	ProcessOutcomeCompletionPending ProcessOutcome = "completion_pending"
	// ProcessOutcomeFailed indicates the job reached a terminal failed state in the DB.
	ProcessOutcomeFailed ProcessOutcome = "failed"
)

const (
	defaultConvertingLeaseTTL = 15 * time.Minute
	maxAcquireAttempts        = 3
)

// ProcessJob coordinates the conversion workflow in the application layer.
type ProcessJob struct {
	MediaRepository    mediarepo.Repository
	AlertRepository    systemrepo.AlertRepository
	Remuxer            mediasvc.Remuxer
	FileStore          mediasvc.FileStore
	Clock              appshared.Clock
	ConvertingLeaseTTL time.Duration
}

// ProcessJobInput contains the validated conversion job.
type ProcessJobInput struct {
	Job             conversionjob.Job
	LeaseStartedAt  *time.Time
	LeaseGeneration *uint64
}

// ProcessJobOutput contains the workflow result for one job.
type ProcessJobOutput struct {
	Outcome ProcessOutcome
	Result  *conversionresult.Result
}

// Execute validates the job, checks idempotency in the repository and runs the remux.
func (u ProcessJob) Execute(ctx context.Context, input ProcessJobInput) (ProcessJobOutput, error) {
	if u.MediaRepository == nil {
		return ProcessJobOutput{}, ErrMediaRepositoryRequired
	}
	if u.Remuxer == nil {
		return ProcessJobOutput{}, ErrRemuxerRequired
	}
	if u.FileStore == nil {
		return ProcessJobOutput{}, ErrFileStoreRequired
	}
	if err := input.Job.Validate(); err != nil {
		return ProcessJobOutput{}, err
	}
	leaseStartedAt := cloneTime(input.LeaseStartedAt)
	leaseGeneration := cloneGeneration(input.LeaseGeneration)
	legacyTarget := false
	acquired := false
	for attempt := 0; attempt < maxAcquireAttempts; attempt++ {
		current, err := u.MediaRepository.Get(ctx, input.Job.MediaType, input.Job.MediaID)
		if err != nil {
			return ProcessJobOutput{}, err
		}
		if !current.CaptureCompleted {
			// Leave conversion state intact so reconciliation can publish after capture completes.
			return ProcessJobOutput{Outcome: ProcessOutcomeCaptureNotCompleted}, nil
		}
		if err := ensureJobMatchesRecord(input.Job, current); err != nil {
			return ProcessJobOutput{}, err
		}

		output, proceed, err := u.evaluateCurrentState(ctx, input.Job, current, leaseGeneration)
		if err != nil {
			return ProcessJobOutput{}, err
		}
		if !proceed {
			return output, nil
		}
		if current.ConversionStatus == mediarepo.ConversionStatusConverting && sameGeneration(current.ConversionGeneration, leaseGeneration) {
			acquired = true
			break
		}

		startedAt := normalizeLeaseTimestamp(useClock(u.Clock).Now().UTC())
		err = (MarkConverting{
			MediaRepository: u.MediaRepository,
			Clock:           u.Clock,
		}).Execute(ctx, MarkConvertingInput{
			Job:                input.Job,
			StartedAt:          &startedAt,
			ExpectedStatus:     current.ConversionStatus,
			ExpectedStartedAt:  current.ConversionStartedAt,
			ExpectedGeneration: current.ConversionGeneration,
		})
		if errors.Is(err, mediarepo.ErrConversionStateConflict) {
			continue
		}
		if err != nil {
			return ProcessJobOutput{}, err
		}
		leaseStartedAt = cloneTime(&startedAt)
		generation := current.ConversionGeneration + 1
		leaseGeneration = &generation
		legacyTarget = current.ConversionGeneration == 0
		acquired = true
		break
	}
	if !acquired {
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyProcessing}, nil
	}

	targetPath := generationTarget(input.Job.TargetFilePath, *leaseGeneration)
	// An earlier call under the same claim may have stored the generation's
	// output before its completion RPC failed.
	exists, err := u.FileStore.Exists(ctx, targetPath)
	if err != nil {
		return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, leaseGeneration)
	}
	if exists {
		result, err := u.Remuxer.Inspect(ctx, targetPath)
		if err == nil {
			output, err := u.complete(ctx, input.Job, result, *leaseGeneration)
			if errors.Is(err, mediarepo.ErrConversionStateConflict) {
				return u.resolveOwnedLeaseFailure(ctx, input.Job, leaseGeneration)
			}
			return output, wrapLeaseError(err, leaseStartedAt, leaseGeneration)
		}
	}
	if !exists && legacyTarget {
		legacyExists, err := u.FileStore.Exists(ctx, input.Job.TargetFilePath)
		if err != nil {
			return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, leaseGeneration)
		}
		if legacyExists {
			if err := u.FileStore.Copy(ctx, input.Job.TargetFilePath, targetPath); err != nil {
				return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, leaseGeneration)
			}
			if result, err := u.Remuxer.Inspect(ctx, targetPath); err == nil {
				output, err := u.complete(ctx, input.Job, result, *leaseGeneration)
				if errors.Is(err, mediarepo.ErrConversionStateConflict) {
					return u.resolveOwnedLeaseFailure(ctx, input.Job, leaseGeneration)
				}
				return output, wrapLeaseError(err, leaseStartedAt, leaseGeneration)
			}
		}
	}
	result, err := u.Remuxer.Remux(ctx, mediasvc.RemuxInput{
		SourceFilePath:  input.Job.SourceFilePath,
		TargetFilePath:  targetPath,
		SourceFrameRate: input.Job.SourceFrameRate,
	})
	if err != nil {
		return u.failOwnedLease(ctx, input.Job, err, leaseStartedAt, *leaseGeneration)
	}

	output, err := u.complete(ctx, input.Job, result, *leaseGeneration)
	if errors.Is(err, mediarepo.ErrConversionStateConflict) {
		return u.resolveOwnedLeaseFailure(ctx, input.Job, leaseGeneration)
	}
	return output, wrapLeaseError(err, leaseStartedAt, leaseGeneration)
}

// HandleFailure records a terminal failure after retry exhaustion in the consumer runtime.
func (u ProcessJob) HandleFailure(ctx context.Context, input ProcessJobInput, cause error) error {
	if u.MediaRepository == nil {
		return ErrMediaRepositoryRequired
	}
	if err := input.Job.Validate(); err != nil {
		return err
	}
	if cause == nil {
		return ErrConversionMessageRequired
	}
	// Without a successful claim this delivery has no authority to fail a
	// later attempt. Leave it eligible for reconciliation instead.
	if input.LeaseGeneration == nil {
		return nil
	}
	current, err := u.MediaRepository.Get(ctx, input.Job.MediaType, input.Job.MediaID)
	switch {
	case err == nil:
		if !current.CaptureCompleted {
			return nil
		}
		if err := ensureJobMatchesRecord(input.Job, current); err != nil {
			return err
		}
		if current.ConversionStatus != mediarepo.ConversionStatusConverting || !sameGeneration(current.ConversionGeneration, input.LeaseGeneration) {
			return nil
		}
	case err != nil && !errors.Is(err, mediarepo.ErrMediaNotFound):
		return err
	}

	err = (MarkFailed{MediaRepository: u.MediaRepository}).Execute(ctx, MarkFailedInput{
		Job:                input.Job,
		ErrorMessage:       cause.Error(),
		ExpectedStatus:     mediarepo.ConversionStatusConverting,
		ExpectedStartedAt:  input.LeaseStartedAt,
		ExpectedGeneration: *input.LeaseGeneration,
	})
	if errors.Is(err, mediarepo.ErrConversionStateConflict) {
		return u.handleFailureConflict(ctx, input.Job, input.LeaseGeneration)
	}
	if err != nil {
		return err
	}
	u.emitConversionFailedAlert(ctx, input.Job, cause)
	return nil
}

func (u ProcessJob) complete(ctx context.Context, job conversionjob.Job, result conversionresult.Result, generation uint64) (ProcessJobOutput, error) {
	if err := result.Validate(); err != nil {
		return ProcessJobOutput{}, err
	}
	if result.TargetFilePath != generationTarget(job.TargetFilePath, generation) {
		return ProcessJobOutput{}, fmt.Errorf("%w: result=%q", ErrTargetPathMismatch, result.TargetFilePath)
	}
	if err := u.MediaRepository.MarkCompleted(ctx, mediarepo.MarkCompletedInput{
		MediaType:          job.MediaType,
		MediaID:            job.MediaID,
		Result:             result,
		CompletedAt:        useClock(u.Clock).Now().UTC(),
		OriginalDeleted:    false,
		ExpectedGeneration: generation,
	}); err != nil {
		return ProcessJobOutput{}, err
	}
	if err := u.finalizeOriginalDeletion(ctx, job, false, generation); err != nil {
		return ProcessJobOutput{}, markCompletionFinalizationPending(err)
	}

	return ProcessJobOutput{
		Outcome: ProcessOutcomeConverted,
		Result:  &result,
	}, nil
}

func (u ProcessJob) failOwnedLease(ctx context.Context, job conversionjob.Job, cause error, leaseStartedAt *time.Time, generation uint64) (ProcessJobOutput, error) {
	failErr := (MarkFailed{MediaRepository: u.MediaRepository}).Execute(ctx, MarkFailedInput{
		Job:                job,
		ErrorMessage:       cause.Error(),
		ExpectedStatus:     mediarepo.ConversionStatusConverting,
		ExpectedStartedAt:  cloneTime(leaseStartedAt),
		ExpectedGeneration: generation,
	})
	if errors.Is(failErr, mediarepo.ErrConversionStateConflict) {
		return u.resolveOwnedLeaseFailure(ctx, job, &generation)
	}
	if failErr != nil {
		return ProcessJobOutput{}, wrapLeaseError(errors.Join(cause, failErr), leaseStartedAt, &generation)
	}

	u.emitConversionFailedAlert(ctx, job, cause)
	return ProcessJobOutput{Outcome: ProcessOutcomeFailed}, nil
}

func (u ProcessJob) evaluateCurrentState(ctx context.Context, job conversionjob.Job, current mediarepo.Record, leaseGeneration *uint64) (ProcessJobOutput, bool, error) {
	if current.ConversionStatus == mediarepo.ConversionStatusCompleted {
		if err := u.finalizeOriginalDeletion(ctx, job, current.OriginalDeleted, current.ConversionGeneration); err != nil {
			return ProcessJobOutput{}, false, markCompletionFinalizationPending(err)
		}
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyCompleted}, false, nil
	}

	switch current.ConversionStatus {
	case mediarepo.ConversionStatusPending, mediarepo.ConversionStatusQueued:
		return ProcessJobOutput{}, true, nil
	case mediarepo.ConversionStatusConverting:
		if sameGeneration(current.ConversionGeneration, leaseGeneration) {
			return ProcessJobOutput{}, true, nil
		}
		if u.isConvertingLeaseStale(current) {
			return ProcessJobOutput{}, true, nil
		}
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyProcessing}, false, nil
	case mediarepo.ConversionStatusFailed, mediarepo.ConversionStatusSkipped:
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyTerminal}, false, nil
	default:
		return ProcessJobOutput{}, false, fmt.Errorf("unsupported conversion status %q", current.ConversionStatus)
	}
}

func (u ProcessJob) finalizeOriginalDeletion(ctx context.Context, job conversionjob.Job, alreadyDeleted bool, generation uint64) error {
	if alreadyDeleted {
		return nil
	}
	originalDeleted, err := u.ensureOriginalDeleted(ctx, job.SourceFilePath)
	if err != nil {
		return err
	}
	if !originalDeleted {
		return errors.New("original file still exists after delete")
	}
	return u.MediaRepository.MarkOriginalDeleted(ctx, mediarepo.MarkOriginalDeletedInput{
		MediaType:          job.MediaType,
		MediaID:            job.MediaID,
		ExpectedGeneration: generation,
	})
}

func (u ProcessJob) handleFailureConflict(ctx context.Context, job conversionjob.Job, generation *uint64) error {
	current, err := u.MediaRepository.Get(ctx, job.MediaType, job.MediaID)
	if err != nil {
		return err
	}
	if !current.CaptureCompleted {
		return nil
	}
	if err := ensureJobMatchesRecord(job, current); err != nil {
		return err
	}
	if current.ConversionStatus != mediarepo.ConversionStatusConverting || !sameGeneration(current.ConversionGeneration, generation) {
		return nil
	}
	return mediarepo.ErrConversionStateConflict
}

func (u ProcessJob) ensureOriginalDeleted(ctx context.Context, sourceFilePath string) (bool, error) {
	exists, err := u.FileStore.Exists(ctx, sourceFilePath)
	if err != nil {
		return false, err
	}
	if !exists {
		return true, nil
	}

	if err := u.FileStore.Delete(ctx, sourceFilePath); err != nil {
		return false, err
	}

	exists, err = u.FileStore.Exists(ctx, sourceFilePath)
	if err != nil {
		return false, err
	}
	return !exists, nil
}

func ensureJobMatchesRecord(job conversionjob.Job, record mediarepo.Record) error {
	if record.SourceFilePath != "" && record.SourceFilePath != job.SourceFilePath {
		return fmt.Errorf("%w: db=%q job=%q", ErrSourcePathMismatch, record.SourceFilePath, job.SourceFilePath)
	}
	if record.TargetFilePath != "" && record.TargetFilePath != job.TargetFilePath && record.TargetFilePath != generationTarget(job.TargetFilePath, record.ConversionGeneration) {
		return fmt.Errorf("%w: db=%q job=%q", ErrTargetPathMismatch, record.TargetFilePath, job.TargetFilePath)
	}
	return nil
}

func (u ProcessJob) emitConversionFailedAlert(ctx context.Context, job conversionjob.Job, cause error) {
	if u.AlertRepository == nil || cause == nil {
		return
	}
	_ = u.AlertRepository.Upsert(ctx, systemrepo.UpsertAlertInput{
		AlertType:    "CONVERSION_FAILED",
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        "Conversion failed",
		Message:      buildConversionFailedMessage(job, cause),
		Source:       "vms-convert",
		ResourceType: resourceTypeFromMediaType(job.MediaType),
		ResourceID:   job.MediaID,
	})
}

func buildConversionFailedMessage(job conversionjob.Job, cause error) string {
	return fmt.Sprintf("conversion failed for %s %d: %s", resourceTypeFromMediaType(job.MediaType), job.MediaID, strings.TrimSpace(cause.Error()))
}

func resourceTypeFromMediaType(mediaType conversionjob.MediaType) string {
	switch mediaType {
	case conversionjob.MediaTypeRecording:
		return "recording"
	case conversionjob.MediaTypeReplay:
		return "replay"
	default:
		return ""
	}
}

func useClock(clock appshared.Clock) appshared.Clock {
	if clock == nil {
		return appshared.SystemClock{}
	}
	return clock
}

func (u ProcessJob) resolveOwnedLeaseFailure(ctx context.Context, job conversionjob.Job, generation *uint64) (ProcessJobOutput, error) {
	current, err := u.MediaRepository.Get(ctx, job.MediaType, job.MediaID)
	if err != nil {
		return ProcessJobOutput{}, err
	}
	if !current.CaptureCompleted {
		return ProcessJobOutput{Outcome: ProcessOutcomeCaptureNotCompleted}, nil
	}
	if err := ensureJobMatchesRecord(job, current); err != nil {
		return ProcessJobOutput{}, err
	}

	switch current.ConversionStatus {
	case mediarepo.ConversionStatusCompleted:
		if err := u.finalizeOriginalDeletion(ctx, job, current.OriginalDeleted, current.ConversionGeneration); err != nil {
			return ProcessJobOutput{}, markCompletionFinalizationPending(err)
		}
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyCompleted}, nil
	case mediarepo.ConversionStatusFailed, mediarepo.ConversionStatusSkipped:
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyTerminal}, nil
	case mediarepo.ConversionStatusConverting:
		if sameGeneration(current.ConversionGeneration, generation) {
			return ProcessJobOutput{}, mediarepo.ErrConversionStateConflict
		}
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyProcessing}, nil
	default:
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyProcessing}, nil
	}
}

func (u ProcessJob) isConvertingLeaseStale(record mediarepo.Record) bool {
	if record.ConversionStatus != mediarepo.ConversionStatusConverting {
		return false
	}
	if record.ConversionStartedAt == nil || record.ConversionStartedAt.IsZero() {
		return true
	}
	return useClock(u.Clock).Now().UTC().Sub(record.ConversionStartedAt.UTC()) >= u.convertingLeaseTTL()
}

func (u ProcessJob) convertingLeaseTTL() time.Duration {
	if u.ConvertingLeaseTTL <= 0 {
		return defaultConvertingLeaseTTL
	}
	return u.ConvertingLeaseTTL
}

type leaseAwareError struct {
	err             error
	leaseStartedAt  *time.Time
	leaseGeneration *uint64
}

func (e *leaseAwareError) Error() string {
	return e.err.Error()
}

func (e *leaseAwareError) Unwrap() error {
	return e.err
}

func (e *leaseAwareError) LeaseStartedAt() *time.Time {
	return cloneTime(e.leaseStartedAt)
}

func (e *leaseAwareError) LeaseGeneration() *uint64 { return cloneGeneration(e.leaseGeneration) }

func LeaseGenerationFromError(err error) *uint64 {
	var carrier interface{ LeaseGeneration() *uint64 }
	if !errors.As(err, &carrier) {
		return nil
	}
	return cloneGeneration(carrier.LeaseGeneration())
}

func LeaseStartedAtFromError(err error) *time.Time {
	type leaseCarrier interface {
		LeaseStartedAt() *time.Time
	}

	var carrier leaseCarrier
	if !errors.As(err, &carrier) {
		return nil
	}
	return cloneTime(carrier.LeaseStartedAt())
}

func wrapLeaseError(err error, leaseStartedAt *time.Time, leaseGeneration *uint64) error {
	if err == nil || leaseGeneration == nil {
		return err
	}
	return &leaseAwareError{
		err:             err,
		leaseStartedAt:  cloneTime(leaseStartedAt),
		leaseGeneration: cloneGeneration(leaseGeneration),
	}
}

func cloneGeneration(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func sameGeneration(current uint64, expected *uint64) bool {
	return expected != nil && current == *expected
}

func generationTarget(target string, generation uint64) string {
	return path.Join(path.Dir(target), ".conversion", fmt.Sprint(generation), path.Base(target))
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	cloned := value.UTC()
	return &cloned
}

func normalizeLeaseTimestamp(value time.Time) time.Time {
	return value.UTC().Round(time.Second)
}

func markCompletionFinalizationPending(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrCompletionFinalizationPending, err)
}
