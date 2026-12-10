package ffmpeg

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
}

// NewRemuxer creates a new ffmpeg remux adapter.
func NewRemuxer(resolver localfs.Resolver, ffmpegBin, ffprobeBin string, convertTimeout time.Duration) *Remuxer {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	if strings.TrimSpace(ffprobeBin) == "" {
		ffprobeBin = "ffprobe"
	}
	if convertTimeout <= 0 {
		convertTimeout = 2 * time.Minute
	}

	return &Remuxer{
		resolver:       resolver,
		ffmpegBin:      ffmpegBin,
		ffprobeBin:     ffprobeBin,
		convertTimeout: convertTimeout,
	}
}

// Remux converts a `.dav` into `.mp4` using `ffmpeg -c copy`.
func (r *Remuxer) Remux(ctx context.Context, input mediasvc.RemuxInput) (conversionresult.Result, error) {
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
	tempTargetPath, cleanupTemp, err := prepareTempTarget(targetPath)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("prepare temp target: %w", err)
	}
	defer cleanupTemp()

	convertCtx, cancel := context.WithTimeout(ctx, r.convertTimeout)
	defer cancel()

	command := exec.CommandContext(
		convertCtx,
		r.ffmpegBin,
		planFFmpegRemuxArgs(convertCtx, r.ffprobeBin, sourcePath, tempTargetPath, input.SourceFrameRate)...,
	)
	if output, err := command.CombinedOutput(); err != nil {
		return conversionresult.Result{}, fmt.Errorf("ffmpeg remux: %w: %s", err, strings.TrimSpace(string(output)))
	}
	if err := os.Rename(tempTargetPath, targetPath); err != nil {
		return conversionresult.Result{}, fmt.Errorf("publish target: %w", err)
	}

	return r.inspectTarget(ctx, input.TargetFilePath, targetPath)
}

// Inspect loads size and duration metadata for an already-generated `.mp4`.
func (r *Remuxer) Inspect(ctx context.Context, targetFilePath string) (conversionresult.Result, error) {
	targetPath, err := r.resolver.Resolve(targetFilePath)
	if err != nil {
		return conversionresult.Result{}, err
	}

	return r.inspectTarget(ctx, targetFilePath, targetPath)
}

func (r *Remuxer) inspectTarget(ctx context.Context, targetFilePath, resolvedTargetPath string) (conversionresult.Result, error) {
	info, err := os.Stat(resolvedTargetPath)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("stat target: %w", err)
	}

	duration, err := r.probeDuration(ctx, resolvedTargetPath)
	if err != nil {
		return conversionresult.Result{}, err
	}

	return conversionresult.New(targetFilePath, uint64(info.Size()), duration)
}

func (r *Remuxer) probeDuration(ctx context.Context, targetPath string) (float64, error) {
	command := exec.CommandContext(
		ctx,
		r.ffprobeBin,
		"-v", "error",
		"-show_entries", "format=duration",
		"-of", "default=noprint_wrappers=1:nokey=1",
		targetPath,
	)
	output, err := command.CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("ffprobe duration: %w: %s", err, strings.TrimSpace(string(output)))
	}

	duration, err := strconv.ParseFloat(strings.TrimSpace(string(output)), 64)
	if err != nil {
		return 0, fmt.Errorf("parse ffprobe duration: %w", err)
	}
	return duration, nil
}

func prepareTempTarget(targetPath string) (string, func(), error) {
	pattern := fmt.Sprintf(".%s.tmp-*", filepath.Base(targetPath))
	file, err := os.CreateTemp(filepath.Dir(targetPath), pattern)
	if err != nil {
		return "", nil, err
	}
	tempPath := file.Name()
	if err := file.Close(); err != nil {
		_ = os.Remove(tempPath)
		return "", nil, err
	}
	if err := os.Remove(tempPath); err != nil && !os.IsNotExist(err) {
		return "", nil, err
	}

	return tempPath, func() {
		_ = os.Remove(tempPath)
	}, nil
}
