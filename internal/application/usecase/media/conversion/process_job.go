package conversion

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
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
	errCompletedArtifactMissing      = errors.New("completed MP4 is missing")
	errUnsupportedConversionStatus   = errors.New("unsupported conversion status")
)

// IsPermanentDeliveryError identifies stale or inconsistent messages for quarantine.
func IsPermanentDeliveryError(err error) bool {
	return errors.Is(err, mediarepo.ErrMediaNotFound) || errors.Is(err, ErrSourcePathMismatch) ||
		errors.Is(err, ErrTargetPathMismatch) || errors.Is(err, errUnsupportedConversionStatus)
}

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
	// ProcessOutcomeRepairRequired indicates a completed artifact with a persisted repair alert.
	ProcessOutcomeRepairRequired ProcessOutcome = "repair_required"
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
	var claimed *mediarepo.Record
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

		output, proceed, err := u.evaluateCurrentState(ctx, input.Job, current, input.LeaseGeneration)
		if err != nil {
			return ProcessJobOutput{}, err
		}
		if !proceed {
			return output, nil
		}
		var expectedStartedAt *time.Time
		if current.ConversionStatus == mediarepo.ConversionStatusConverting {
			if sameGeneration(current.ConversionGeneration, input.LeaseGeneration) {
				claimed = &current
				break
			}
			expectedStartedAt = current.ConversionStartedAt
		}

		startedAt := normalizeLeaseTimestamp(useClock(u.Clock).Now().UTC())
		err = (MarkConverting{
			MediaRepository: u.MediaRepository,
			Clock:           u.Clock,
		}).Execute(ctx, MarkConvertingInput{
			Job:                input.Job,
			StartedAt:          &startedAt,
			ExpectedStatus:     current.ConversionStatus,
			ExpectedStartedAt:  expectedStartedAt,
			ExpectedGeneration: current.ConversionGeneration,
		})
		if errors.Is(err, mediarepo.ErrConversionStateConflict) {
			continue
		}
		if err != nil {
			return ProcessJobOutput{}, err
		}
		leaseStartedAt = cloneTime(&startedAt)
		current.ConversionGeneration++
		if err := u.cleanupPreviousArtifacts(ctx, input.Job, current.ConversionGeneration); err != nil {
			slog.WarnContext(ctx, "could not remove superseded MP4 artifacts", "media_id", input.Job.MediaID, "generation", current.ConversionGeneration, "err", err)
		}
		claimed = &current
		break
	}
	if claimed == nil {
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyProcessing}, nil
	}

	generation := claimed.ConversionGeneration
	targetPath := generationTarget(input.Job.TargetFilePath, generation)
	stored, err := u.findReusableArtifact(ctx, targetPath, input.Job.TargetFilePath, generation)
	if err != nil {
		return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, &generation)
	}
	if stored != nil {
		return u.completeOwnedLease(ctx, input.Job, *stored, leaseStartedAt, *claimed)
	}

	result, err := u.Remuxer.Remux(ctx, mediasvc.RemuxInput{
		SourceFilePath:  input.Job.SourceFilePath,
		TargetFilePath:  targetPath,
		SourceFrameRate: input.Job.SourceFrameRate,
	})
	if err != nil {
		if errors.Is(err, mediasvc.ErrInvalidArtifact) || errors.Is(err, mediasvc.ErrSizeLimit) {
			return u.failOwnedLease(ctx, input.Job, err, leaseStartedAt, generation)
		}
		return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, &generation)
	}
	return u.completeOwnedLease(ctx, input.Job, result, leaseStartedAt, *claimed)
}

// A retry under the same claim may find the output before its completion RPC
// succeeded. Only the first generation can migrate an unversioned artifact.
func (u ProcessJob) findReusableArtifact(ctx context.Context, targetPath, legacyPath string, generation uint64) (*conversionresult.Result, error) {
	exists, err := u.FileStore.Exists(ctx, targetPath)
	if err != nil {
		return nil, err
	}
	if exists {
		return u.inspectReusableArtifact(ctx, targetPath)
	}
	if generation != 1 {
		return nil, nil
	}

	exists, err = u.FileStore.Exists(ctx, legacyPath)
	if err != nil || !exists {
		return nil, err
	}
	legacy, err := u.inspectReusableArtifact(ctx, legacyPath)
	if err != nil || legacy == nil {
		return nil, err
	}
	if err := u.FileStore.Copy(ctx, legacyPath, targetPath); err != nil {
		return nil, err
	}

	// Inspect the snapshot as well. The legacy object is outside the generation.
	return u.inspectReusableArtifact(ctx, targetPath)
}

func (u ProcessJob) inspectReusableArtifact(ctx context.Context, targetPath string) (*conversionresult.Result, error) {
	result, err := u.inspectArtifact(ctx, targetPath)
	if errors.Is(err, mediasvc.ErrInvalidArtifact) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// HandleFailure resolves the durable outcome after local retry exhaustion.
func (u ProcessJob) HandleFailure(ctx context.Context, input ProcessJobInput, cause error) (ProcessJobOutput, error) {
	if u.MediaRepository == nil {
		return ProcessJobOutput{}, ErrMediaRepositoryRequired
	}
	if err := input.Job.Validate(); err != nil {
		return ProcessJobOutput{}, err
	}
	if cause == nil {
		return ProcessJobOutput{}, ErrConversionMessageRequired
	}
	if input.LeaseGeneration == nil {
		return ProcessJobOutput{}, cause
	}
	current, err := u.MediaRepository.Get(ctx, input.Job.MediaType, input.Job.MediaID)
	if err != nil {
		return ProcessJobOutput{}, err
	}
	if !current.CaptureCompleted || current.ConversionStatus != mediarepo.ConversionStatusConverting ||
		!sameGeneration(current.ConversionGeneration, input.LeaseGeneration) {
		return u.recoverAfterLeaseChange(ctx, input.Job, current, input.LeaseGeneration)
	}
	if err := ensureJobMatchesRecord(input.Job, current); err != nil {
		return ProcessJobOutput{}, err
	}
	return u.failOwnedLease(ctx, input.Job, cause, input.LeaseStartedAt, *input.LeaseGeneration)
}

func (u ProcessJob) completeOwnedLease(ctx context.Context, job conversionjob.Job, result conversionresult.Result, leaseStartedAt *time.Time, current mediarepo.Record) (ProcessJobOutput, error) {
	generation := current.ConversionGeneration
	if err := result.Validate(); err != nil {
		return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, &generation)
	}
	if result.TargetFilePath != generationTarget(job.TargetFilePath, generation) {
		err := fmt.Errorf("%w: result=%q", ErrTargetPathMismatch, result.TargetFilePath)
		return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, &generation)
	}
	err := u.MediaRepository.MarkCompleted(ctx, mediarepo.MarkCompletedInput{
		MediaType:          job.MediaType,
		MediaID:            job.MediaID,
		Result:             result,
		CompletedAt:        useClock(u.Clock).Now().UTC(),
		OriginalDeleted:    false,
		ExpectedGeneration: generation,
	})
	if errors.Is(err, mediarepo.ErrConversionStateConflict) {
		return u.resolveOwnedLeaseFailure(ctx, job, &generation)
	}
	if err != nil {
		return ProcessJobOutput{}, wrapLeaseError(err, leaseStartedAt, &generation)
	}

	current.TargetFilePath = result.TargetFilePath
	current.OriginalDeleted = false
	output, err := u.finishCompleted(ctx, job, current, &result)
	return output, wrapLeaseError(err, leaseStartedAt, &generation)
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
		output, err := u.finishCompleted(ctx, job, current, nil)
		return output, false, err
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
		return ProcessJobOutput{}, false, fmt.Errorf("%w %q", errUnsupportedConversionStatus, current.ConversionStatus)
	}
}

func (u ProcessJob) finishCompleted(ctx context.Context, job conversionjob.Job, current mediarepo.Record, validated *conversionresult.Result) (ProcessJobOutput, error) {
	if current.OriginalDeleted {
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyCompleted}, nil
	}

	// The worker that published this generation has already validated its result.
	// A later delivery must inspect the artifact referenced by the persisted row.
	if err := u.checkCompletedArtifact(ctx, current, validated); err != nil {
		return u.handleCompletedArtifactError(ctx, job, current.ConversionGeneration, err)
	}
	// A retry published before a repair alert may see a replacement MP4.
	// Inspection alone does not release the original from operator review.
	if validated == nil {
		if u.AlertRepository == nil {
			return ProcessJobOutput{}, markCompletionFinalizationPending(errors.New("repair alert repository is required"))
		}
		held, err := u.AlertRepository.HasOpenRepair(ctx, resourceTypeFromMediaType(job.MediaType), job.MediaID)
		if err != nil {
			return ProcessJobOutput{}, markCompletionFinalizationPending(err)
		}
		if held {
			return ProcessJobOutput{Outcome: ProcessOutcomeRepairRequired}, nil
		}
	}
	if err := u.finalizeOriginalDeletion(ctx, job, current.ConversionGeneration); err != nil {
		return ProcessJobOutput{}, markCompletionFinalizationPending(err)
	}
	if validated == nil {
		return ProcessJobOutput{Outcome: ProcessOutcomeAlreadyCompleted}, nil
	}
	return ProcessJobOutput{Outcome: ProcessOutcomeConverted, Result: validated}, nil
}

func (u ProcessJob) checkCompletedArtifact(ctx context.Context, current mediarepo.Record, validated *conversionresult.Result) error {
	targetPath := current.TargetFilePath
	if targetPath == "" {
		return fmt.Errorf("%w: persisted MP4 path is empty", errCompletedArtifactMissing)
	}
	exists, err := u.FileStore.Exists(ctx, targetPath)
	if err != nil {
		return fmt.Errorf("check completed MP4 %q: %w", targetPath, err)
	}
	if !exists {
		return fmt.Errorf("%w: %q", errCompletedArtifactMissing, targetPath)
	}
	if validated == nil {
		inspected, err := u.inspectArtifact(ctx, targetPath)
		if err != nil {
			return err
		}
		validated = &inspected
	}
	if err := validated.CheckRecordingWindow(current.CaptureDuration); err != nil {
		return fmt.Errorf("measured capture: %w", err)
	}
	return validated.CheckRecordingWindow(current.RecordingWindow)
}

func (u ProcessJob) inspectArtifact(ctx context.Context, targetPath string) (conversionresult.Result, error) {
	result, err := u.Remuxer.Inspect(ctx, targetPath)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("inspect MP4 %q: %w", targetPath, err)
	}
	if err := result.Validate(); err != nil {
		return conversionresult.Result{}, fmt.Errorf("inspect MP4 %q: %w: %v", targetPath, mediasvc.ErrInvalidArtifact, err)
	}
	if result.TargetFilePath != targetPath {
		return conversionresult.Result{}, fmt.Errorf("inspect MP4 %q: %w: inspected path %q", targetPath, mediasvc.ErrInvalidArtifact, result.TargetFilePath)
	}
	return result, nil
}

func (u ProcessJob) handleCompletedArtifactError(ctx context.Context, job conversionjob.Job, generation uint64, cause error) (ProcessJobOutput, error) {
	var alertType string
	switch {
	case errors.Is(cause, errCompletedArtifactMissing):
		alertType = systemrepo.AlertMediaMissing
	case errors.Is(cause, mediasvc.ErrInvalidArtifact), errors.Is(cause, conversionresult.ErrRecordingDurationMismatch):
		alertType = systemrepo.AlertStorageWarning
	default:
		return ProcessJobOutput{}, markCompletionFinalizationPending(cause)
	}

	if u.AlertRepository == nil {
		return ProcessJobOutput{}, markCompletionFinalizationPending(fmt.Errorf("%w: alert repository is required", cause))
	}
	resourceType := resourceTypeFromMediaType(job.MediaType)
	if err := u.AlertRepository.Upsert(ctx, systemrepo.UpsertAlertInput{
		AlertType:    alertType,
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        systemrepo.RepairAlertTitle,
		Message:      mediarepo.NormalizeErrorMessage(fmt.Sprintf("The MP4 for %s %d, generation %d, requires repair. %v", resourceType, job.MediaID, generation, cause)),
		Source:       "vms-convert",
		ResourceType: resourceType,
		ResourceID:   job.MediaID,
	}); err != nil {
		return ProcessJobOutput{}, markCompletionFinalizationPending(fmt.Errorf("persist artifact repair alert after %v: %w", cause, err))
	}
	return ProcessJobOutput{Outcome: ProcessOutcomeRepairRequired}, nil
}

func (u ProcessJob) finalizeOriginalDeletion(ctx context.Context, job conversionjob.Job, generation uint64) error {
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
	return mediarepo.NormalizeErrorMessage(fmt.Sprintf("conversion failed for %s %d: %s", resourceTypeFromMediaType(job.MediaType), job.MediaID, cause.Error()))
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
	return u.recoverAfterLeaseChange(ctx, job, current, generation)
}

func (u ProcessJob) recoverAfterLeaseChange(ctx context.Context, job conversionjob.Job, current mediarepo.Record, generation *uint64) (ProcessJobOutput, error) {
	if !current.CaptureCompleted {
		return ProcessJobOutput{Outcome: ProcessOutcomeCaptureNotCompleted}, nil
	}
	if err := ensureJobMatchesRecord(job, current); err != nil {
		return ProcessJobOutput{}, err
	}
	if generation != nil && *generation < current.ConversionGeneration {
		if err := u.cleanupSupersededArtifact(ctx, job, *generation); err != nil {
			slog.WarnContext(ctx, "could not remove superseded MP4 artifact", "media_id", job.MediaID, "generation", *generation, "err", err)
		}
	}

	switch current.ConversionStatus {
	case mediarepo.ConversionStatusCompleted:
		return u.finishCompleted(ctx, job, current, nil)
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
