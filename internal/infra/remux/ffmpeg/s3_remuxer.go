package ffmpeg

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

type objectStore interface {
	DownloadLimited(ctx context.Context, relativePath, localPath string, maxBytes int64) error
	Upload(ctx context.Context, relativePath, localPath string) error
}

type S3Remuxer struct {
	store          objectStore
	workDir        string
	ffmpegBin      string
	ffprobeBin     string
	convertTimeout time.Duration
	limits         Limits
	staging        *localfs.StageManager
}

func NewS3Remuxer(store objectStore, workDir, ffmpegBin, ffprobeBin string, convertTimeout time.Duration, options ...Limits) (*S3Remuxer, error) {
	if store == nil {
		return nil, fmt.Errorf("object store is required")
	}
	if strings.TrimSpace(workDir) == "" {
		workDir = "/tmp/vms-convert"
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir workdir: %w", err)
	}
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	if strings.TrimSpace(ffprobeBin) == "" {
		ffprobeBin = "ffprobe"
	}
	if convertTimeout <= 0 {
		convertTimeout = 2 * time.Minute
	}

	limits := effectiveLimits(options)
	if err := limits.validate(); err != nil {
		return nil, err
	}
	return &S3Remuxer{
		store:          store,
		workDir:        workDir,
		ffmpegBin:      ffmpegBin,
		ffprobeBin:     ffprobeBin,
		convertTimeout: convertTimeout,
		limits:         limits,
		staging:        localfs.NewStageManager(workDir, limits.MaxPodBytes),
	}, nil
}

func (r *S3Remuxer) Remux(ctx context.Context, input mediasvc.RemuxInput) (conversionresult.Result, error) {
	stage, err := r.staging.Acquire(ctx, r.limits.MaxJobBytes)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("reserve staging: %w", err)
	}
	defer stage.Close()

	sourcePath := filepath.Join(stage.Path, "input.dav")
	targetPath := filepath.Join(stage.Path, "output.mp4")

	if err := r.store.DownloadLimited(ctx, input.SourceFilePath, sourcePath, r.limits.MaxInputBytes); err != nil {
		return conversionresult.Result{}, err
	}
	source, err := checkSource(sourcePath, r.limits.MaxInputBytes)
	if err != nil {
		return conversionresult.Result{}, err
	}
	outputLimit, err := remuxOutputLimit(r.limits, source.Size())
	if err != nil {
		return conversionresult.Result{}, err
	}

	convertCtx, cancel := context.WithTimeout(ctx, r.convertTimeout)
	defer cancel()

	args := planFFmpegRemuxArgs(convertCtx, r.ffprobeBin, sourcePath, targetPath, input.SourceFrameRate, stage)
	if err := runRemux(convertCtx, r.ffmpegBin, args, targetPath, outputLimit, stage); err != nil {
		return conversionresult.Result{}, err
	}
	result, err := inspectArtifact(convertCtx, r.ffprobeBin, input.TargetFilePath, targetPath, stage)
	if err != nil {
		return conversionresult.Result{}, err
	}

	if err := convertCtx.Err(); err != nil {
		return conversionresult.Result{}, err
	}
	if err := r.store.Upload(ctx, input.TargetFilePath, targetPath); err != nil {
		return conversionresult.Result{}, err
	}

	return result, nil
}

func (r *S3Remuxer) Inspect(ctx context.Context, targetFilePath string) (conversionresult.Result, error) {
	stage, err := r.staging.Acquire(ctx, r.limits.MaxOutputBytes)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("reserve inspect staging: %w", err)
	}
	defer stage.Close()

	targetPath := filepath.Join(stage.Path, "output.mp4")
	if err := r.store.DownloadLimited(ctx, targetFilePath, targetPath, r.limits.MaxOutputBytes); err != nil {
		return conversionresult.Result{}, err
	}

	inspectCtx, cancel := context.WithTimeout(ctx, r.convertTimeout)
	defer cancel()
	return inspectArtifact(inspectCtx, r.ffprobeBin, targetFilePath, targetPath, stage)
}
