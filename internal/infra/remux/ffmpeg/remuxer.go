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

// Remuxer executes ffmpeg/ffprobe over files stored in MEDIA_BASE_PATH.
type Remuxer struct {
	resolver       localfs.Resolver
	ffmpegBin      string
	ffprobeBin     string
	convertTimeout time.Duration
	limits         Limits
	staging        *localfs.StageManager
}

// NewRemuxer creates a new ffmpeg remux adapter.
func NewRemuxer(resolver localfs.Resolver, ffmpegBin, ffprobeBin string, convertTimeout time.Duration, options ...Limits) *Remuxer {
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
	stagingRoot, _ := resolver.Resolve(".vms-convert-staging")
	return &Remuxer{
		resolver:       resolver,
		ffmpegBin:      ffmpegBin,
		ffprobeBin:     ffprobeBin,
		convertTimeout: convertTimeout,
		limits:         limits,
		staging:        localfs.NewStageManager(stagingRoot, limits.MaxPodBytes),
	}
}

// Remux converts a `.dav` into `.mp4` using `ffmpeg -c copy`.
func (r *Remuxer) Remux(ctx context.Context, input mediasvc.RemuxInput) (conversionresult.Result, error) {
	if err := r.limits.validate(); err != nil {
		return conversionresult.Result{}, err
	}
	sourcePath, err := r.resolver.Resolve(input.SourceFilePath)
	if err != nil {
		return conversionresult.Result{}, err
	}
	targetPath, err := r.resolver.Resolve(input.TargetFilePath)
	if err != nil {
		return conversionresult.Result{}, err
	}
	if err := r.resolver.EnsureParentDir(targetPath); err != nil {
		return conversionresult.Result{}, fmt.Errorf("ensure target dir: %w", err)
	}
	before, err := checkSource(sourcePath, r.limits.MaxInputBytes)
	if err != nil {
		return conversionresult.Result{}, err
	}
	outputLimit, err := remuxOutputLimit(r.limits, before.Size())
	if err != nil {
		return conversionresult.Result{}, err
	}
	stage, err := r.staging.Acquire(ctx, outputLimit)
	if err != nil {
		return conversionresult.Result{}, err
	}
	defer stage.Close()
	tempTargetPath := filepath.Join(stage.Path, "output.mp4")

	convertCtx, cancel := context.WithTimeout(ctx, r.convertTimeout)
	defer cancel()

	args := planFFmpegRemuxArgs(convertCtx, r.ffprobeBin, sourcePath, tempTargetPath, input.SourceFrameRate, stage)
	if err := runRemux(convertCtx, r.ffmpegBin, args, tempTargetPath, outputLimit, stage); err != nil {
		return conversionresult.Result{}, err
	}
	result, err := inspectArtifact(convertCtx, r.ffprobeBin, input.TargetFilePath, tempTargetPath, stage)
	if err != nil {
		return conversionresult.Result{}, err
	}
	if err := convertCtx.Err(); err != nil {
		return conversionresult.Result{}, err
	}
	after, err := os.Stat(sourcePath)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("restat source: %w", err)
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return conversionresult.Result{}, fmt.Errorf("source changed during remux")
	}
	if err := os.Rename(tempTargetPath, targetPath); err != nil {
		return conversionresult.Result{}, fmt.Errorf("publish target: %w", err)
	}

	return result, nil
}

// Inspect loads size and duration metadata for an already-generated `.mp4`.
func (r *Remuxer) Inspect(ctx context.Context, targetFilePath string) (conversionresult.Result, error) {
	targetPath, err := r.resolver.Resolve(targetFilePath)
	if err != nil {
		return conversionresult.Result{}, err
	}

	inspectCtx, cancel := context.WithTimeout(ctx, r.convertTimeout)
	defer cancel()
	return inspectArtifact(inspectCtx, r.ffprobeBin, targetFilePath, targetPath)
}
