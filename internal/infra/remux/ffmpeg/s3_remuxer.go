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
)

type objectStore interface {
	Download(ctx context.Context, relativePath, localPath string) error
	Upload(ctx context.Context, relativePath, localPath string) error
}

type S3Remuxer struct {
	store          objectStore
	workDir        string
	ffmpegBin      string
	ffprobeBin     string
	convertTimeout time.Duration
}

func NewS3Remuxer(store objectStore, workDir, ffmpegBin, ffprobeBin string, convertTimeout time.Duration) (*S3Remuxer, error) {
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

	return &S3Remuxer{
		store:          store,
		workDir:        workDir,
		ffmpegBin:      ffmpegBin,
		ffprobeBin:     ffprobeBin,
		convertTimeout: convertTimeout,
	}, nil
}

func (r *S3Remuxer) Remux(ctx context.Context, input mediasvc.RemuxInput) (conversionresult.Result, error) {
	workDir, err := os.MkdirTemp(r.workDir, "remux-*")
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("mktemp: %w", err)
	}
	defer os.RemoveAll(workDir)

	sourcePath := filepath.Join(workDir, filepath.Base(input.SourceFilePath))
	targetPath := filepath.Join(workDir, filepath.Base(input.TargetFilePath))

	if err := r.store.Download(ctx, input.SourceFilePath, sourcePath); err != nil {
		return conversionresult.Result{}, err
	}

	convertCtx, cancel := context.WithTimeout(ctx, r.convertTimeout)
	defer cancel()

	command := exec.CommandContext(
		convertCtx,
		r.ffmpegBin,
		planFFmpegRemuxArgs(convertCtx, r.ffprobeBin, sourcePath, targetPath, input.SourceFrameRate)...,
	)
	if output, err := command.CombinedOutput(); err != nil {
		return conversionresult.Result{}, fmt.Errorf("ffmpeg remux: %w: %s", err, strings.TrimSpace(string(output)))
	}

	if err := r.store.Upload(ctx, input.TargetFilePath, targetPath); err != nil {
		return conversionresult.Result{}, err
	}

	return r.inspectTarget(ctx, input.TargetFilePath, targetPath)
}

func (r *S3Remuxer) Inspect(ctx context.Context, targetFilePath string) (conversionresult.Result, error) {
	workDir, err := os.MkdirTemp(r.workDir, "inspect-*")
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("mktemp: %w", err)
	}
	defer os.RemoveAll(workDir)

	targetPath := filepath.Join(workDir, filepath.Base(targetFilePath))
	if err := r.store.Download(ctx, targetFilePath, targetPath); err != nil {
		return conversionresult.Result{}, err
	}

	return r.inspectTarget(ctx, targetFilePath, targetPath)
}

func (r *S3Remuxer) inspectTarget(ctx context.Context, targetFilePath, resolvedTargetPath string) (conversionresult.Result, error) {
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

func (r *S3Remuxer) probeDuration(ctx context.Context, targetPath string) (float64, error) {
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
