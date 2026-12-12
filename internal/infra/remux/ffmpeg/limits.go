package ffmpeg

import (
	"context"
	"fmt"
	"os"
	"strconv"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

// Limits bounds input, output, total job staging, and concurrent pod staging.
type Limits struct {
	MaxInputBytes  int64
	MaxOutputBytes int64
	MaxJobBytes    int64
	MaxPodBytes    int64
}

func effectiveLimits(options []Limits) Limits {
	limits := Limits{MaxInputBytes: 2 << 30, MaxOutputBytes: 2 << 30, MaxJobBytes: 4 << 30, MaxPodBytes: 8 << 30}
	if len(options) > 0 {
		limits = options[0]
	}
	return limits
}

func (l Limits) validate() error {
	if l.MaxInputBytes <= 0 || l.MaxOutputBytes < 512 || l.MaxJobBytes <= 0 || l.MaxPodBytes < l.MaxJobBytes || l.MaxInputBytes > l.MaxJobBytes || l.MaxOutputBytes > l.MaxJobBytes {
		return fmt.Errorf("invalid media staging limits")
	}
	return nil
}

func checkSource(path string, maxBytes int64) (os.FileInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat source: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("source is not a regular file")
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("input: %w", mediasvc.ErrSizeLimit)
	}
	return info, nil
}

func remuxOutputLimit(l Limits, inputSize int64) (int64, error) {
	remaining := l.MaxJobBytes - inputSize
	if remaining > l.MaxOutputBytes {
		remaining = l.MaxOutputBytes
	}
	// The Linux subprocess limit is expressed in 512-byte blocks.
	remaining -= remaining % 512
	if remaining < 512 {
		return 0, fmt.Errorf("job staging: %w", mediasvc.ErrSizeLimit)
	}
	return remaining, nil
}

func runRemux(ctx context.Context, ffmpegBin string, args []string, target string, limit int64, stage *localfs.Stage) (err error) {
	finish := telemetry.StartStage(ctx, "remux")
	defer func() { finish(err) }()

	// FFmpeg may report success after -fs stops early. A size at the limit is
	// rejected explicitly below, before validation or publication.
	args = append(args[:len(args)-1], "-fs", strconv.FormatInt(limit, 10), args[len(args)-1])
	command := limitedCommand(ctx, ffmpegBin, args, limit, stage)
	diagnostic := diagnosticOutput{limit: diagnosticOutputLimit}
	runErr := runCommand(command, &diagnostic, &diagnostic)
	info, statErr := os.Stat(target)
	if statErr == nil && info.Size() >= limit {
		return fmt.Errorf("output: %w", mediasvc.ErrSizeLimit)
	}
	if runErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return withSubprocessDiagnostic(fmt.Errorf("ffmpeg remux: %w", runErr), &diagnostic)
	}
	if statErr != nil {
		return fmt.Errorf("stat remux output: %w", statErr)
	}
	return nil
}
