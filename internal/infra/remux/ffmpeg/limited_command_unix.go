//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package ffmpeg

import (
	"context"
	"os/exec"
	"strconv"

	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

func limitedCommand(ctx context.Context, binary string, args []string, limit int64, stage *localfs.Stage) *exec.Cmd {
	// Debian's POSIX shell uses 512-byte blocks for ulimit -f. The resource
	// limit is inherited by ffmpeg and also bounds a single oversized packet.
	wrapper := []string{"-c", `ulimit -f "$1" || exit 125; shift; exec "$@"`, "vms-convert", strconv.FormatInt(limit/512, 10), binary}
	wrapper = append(wrapper, args...)
	cmd := exec.CommandContext(ctx, "/bin/sh", wrapper...)
	inheritStageLock(cmd, stage)
	return cmd
}

func inheritStageLock(cmd *exec.Cmd, stage *localfs.Stage) {
	if stage != nil {
		cmd.ExtraFiles = append(cmd.ExtraFiles, stage.LockFile())
	}
}
