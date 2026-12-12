package conversion

import (
	"context"
	"fmt"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

// cleanupSupersededArtifact removes only an explicitly identified earlier
// generation after a fresh, successful read establishes that it lost the
// lease and is not the persisted output. Errors leave the artifact untouched.
func (u ProcessJob) cleanupSupersededArtifact(ctx context.Context, job conversionjob.Job, generation uint64) error {
	if generation == 0 || u.FileStore == nil || u.MediaRepository == nil {
		return nil
	}
	current, err := u.MediaRepository.Get(ctx, job.MediaType, job.MediaID)
	if err != nil {
		return fmt.Errorf("read media before artifact cleanup: %w", err)
	}
	return u.deleteSupersededArtifact(ctx, job, current, generation)
}

func (u ProcessJob) deleteSupersededArtifact(ctx context.Context, job conversionjob.Job, current mediarepo.Record, generation uint64) error {
	if !current.CaptureCompleted || current.SourceFilePath != job.SourceFilePath || current.ConversionGeneration <= generation {
		return nil
	}
	candidate := generationTarget(job.TargetFilePath, generation)
	if current.TargetFilePath == candidate {
		return nil
	}
	// An unexpected stored path may belong to a different record or an older
	// format. Fail closed instead of inferring authority to delete anything.
	if current.TargetFilePath != "" && current.TargetFilePath != job.TargetFilePath && current.TargetFilePath != generationTarget(job.TargetFilePath, current.ConversionGeneration) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	exists, err := u.FileStore.Exists(ctx, candidate)
	if err != nil {
		return fmt.Errorf("check superseded artifact %q: %w", candidate, err)
	}
	if !exists {
		return nil
	}
	if err := u.FileStore.Delete(ctx, candidate); err != nil {
		return fmt.Errorf("delete superseded artifact %q: %w", candidate, err)
	}
	return nil
}

// cleanupPreviousArtifacts bounds recovery work when a previous worker died
// after publication. The scheduler and the claim may each advance generation.
func (u ProcessJob) cleanupPreviousArtifacts(ctx context.Context, job conversionjob.Job, generation uint64) error {
	if generation < 2 || u.FileStore == nil || u.MediaRepository == nil {
		return nil
	}
	current, err := u.MediaRepository.Get(ctx, job.MediaType, job.MediaID)
	if err != nil {
		return fmt.Errorf("read media before artifact cleanup: %w", err)
	}
	for offset := uint64(1); offset <= 2 && offset < generation; offset++ {
		if err := u.deleteSupersededArtifact(ctx, job, current, generation-offset); err != nil {
			return err
		}
	}
	return nil
}
