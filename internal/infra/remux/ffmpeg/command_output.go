package ffmpeg

import (
	"fmt"
	"io"
	"os/exec"
	"time"

	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

const (
	probeOutputLimit       = 64 * 1024
	diagnosticOutputLimit  = 4 * 1024
	outputTruncated        = "[output truncated]"
	subprocessDrainTimeout = time.Second
)

func runCommand(command *exec.Cmd, stdout, stderr io.Writer) error {
	command.Stdout, command.Stderr = stdout, stderr
	// A child can leave pipe descriptors open in a descendant after exiting.
	command.WaitDelay = subprocessDrainTimeout
	return command.Run()
}

type boundedProbeOutput struct {
	data      []byte
	truncated bool
}

func (b *boundedProbeOutput) Write(p []byte) (int, error) {
	kept := min(len(p), probeOutputLimit-len(b.data))
	b.data = appendOutput(b.data, p[:kept], probeOutputLimit)
	b.truncated = b.truncated || kept < len(p)
	return len(p), nil
}

// diagnosticOutput keeps the tail in a circular buffer to preserve final errors.
// Both writers report the original byte count so exec keeps draining the child.
type diagnosticOutput struct {
	data      []byte
	limit     int
	next      int
	truncated bool
}

func (b *diagnosticOutput) Write(p []byte) (int, error) {
	n := len(p)
	if n > b.limit {
		b.truncated = true
		p = p[n-b.limit:]
	}
	fill := min(len(p), b.limit-len(b.data))
	b.data = appendOutput(b.data, p[:fill], b.limit)
	p = p[fill:]
	if len(p) > 0 {
		b.truncated = true
		copied := copy(b.data[b.next:], p)
		copy(b.data, p[copied:])
		b.next = (b.next + len(p)) % b.limit
	}
	return n, nil
}

func (b *diagnosticOutput) message() string {
	n := len(b.data)
	if n == 0 {
		return ""
	}
	if !b.truncated && n <= diagnosticOutputLimit {
		return mediarepo.NormalizeErrorMessage(string(b.data))
	}

	// Include the marker in the diagnostic byte limit.
	marker := outputTruncated + " "
	keep := min(n, diagnosticOutputLimit-len(marker))
	start := (b.next + n - keep) % n
	contiguous := min(keep, n-start)
	tail := mediarepo.NormalizeErrorMessage(string(b.data[start:start+contiguous]) + string(b.data[:keep-contiguous]))
	if tail == "" {
		return outputTruncated
	}
	return marker + tail
}

func appendOutput(data, p []byte, limit int) []byte {
	required := len(data) + len(p)
	if required > cap(data) {
		grown := make([]byte, len(data), min(limit, max(required, 2*cap(data))))
		copy(grown, data)
		data = grown
	}
	return append(data, p...)
}

func withSubprocessDiagnostic(err error, output *diagnosticOutput) error {
	if diagnostic := output.message(); diagnostic != "" {
		return fmt.Errorf("%w: %s", err, diagnostic)
	}
	return err
}
