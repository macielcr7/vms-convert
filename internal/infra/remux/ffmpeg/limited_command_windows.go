package ffmpeg

import (
	"context"
	"os/exec"

	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

func limitedCommand(ctx context.Context, binary string, args []string, _ int64, _ *localfs.Stage) *exec.Cmd {
	return exec.CommandContext(ctx, binary, args...)
}

func inheritStageLock(*exec.Cmd, *localfs.Stage) {}
