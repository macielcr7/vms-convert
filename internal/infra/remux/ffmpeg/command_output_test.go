package ffmpeg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

const (
	verboseChunkBytes    = 32 * 1024
	verboseChunksPerPipe = 256
	verboseExitCode      = 23
)

func TestRemuxDrainsVerboseSubprocess(t *testing.T) {
	t.Setenv("VMS_CONVERT_TEST_REMUX_HELPER", "verbose")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	target := filepath.Join(t.TempDir(), "test.mp4")
	args := []string{"-test.run=^TestRemuxOutputHelperProcess$", "--", target}
	err = runRemux(ctx, executable, args, target, 1<<20, nil)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != verboseExitCode {
		t.Fatalf("expected the helper to finish writing both pipes, got %v", err)
	}
	message := err.Error()
	if !strings.Contains(message, outputTruncated) || !strings.HasSuffix(message, "Error writing trailer: No space left on device") {
		t.Fatalf("missing truncation marker or final diagnostic: %q", message)
	}
	if len(message) > diagnosticOutputLimit+64 {
		t.Fatalf("error retained %d bytes", len(message))
	}
	t.Logf("drained %d MiB from both pipes, retained %d bytes including error context",
		2*verboseChunksPerPipe*verboseChunkBytes/(1024*1024), len(message))
}

func TestRemuxCancelsWhileDrainingSubprocess(t *testing.T) {
	t.Setenv("VMS_CONVERT_TEST_REMUX_HELPER", "cancel")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	target := filepath.Join(t.TempDir(), "test.mp4")
	args := []string{"-test.run=^TestRemuxOutputHelperProcess$", "--", target}
	done := make(chan error, 1)
	go func() { done <- runRemux(ctx, executable, args, target, 1<<20, nil) }()

	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("subprocess stopped before cancellation: %v", err)
		case <-ctx.Done():
			t.Fatal("subprocess did not signal readiness")
		case <-poll.C:
			if _, err := os.Stat(target); err == nil {
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("expected context.Canceled, got %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("subprocess remained blocked after cancellation")
				}
				return
			}
		}
	}
}

func TestRemuxOutputHelperProcess(t *testing.T) {
	mode := os.Getenv("VMS_CONVERT_TEST_REMUX_HELPER")
	if mode == "" {
		return
	}
	stdout := bytes.Repeat([]byte("x"), verboseChunkBytes)
	stderr := bytes.Repeat([]byte("y"), verboseChunkBytes)
	for i := 0; i < verboseChunksPerPipe; i++ {
		if _, err := os.Stdout.Write(stdout); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stderr.Write(stderr); err != nil {
			t.Fatal(err)
		}
		if i == 0 && mode == "cancel" {
			if err := os.WriteFile(os.Args[len(os.Args)-1], []byte("partial"), 0o600); err != nil {
				t.Fatal(err)
			}
			// Give the parent a stable window to cancel while the pipes are open.
			time.Sleep(30 * time.Second)
		}
	}
	_, _ = fmt.Fprintln(os.Stderr, "\nError writing trailer: No space left on device")
	os.Exit(verboseExitCode)
}

func TestDiagnosticOutputRetainsTail(t *testing.T) {
	output := diagnosticOutput{limit: 8}
	for _, chunk := range []string{"01234", "56789", "abcdefghijk", "L", "MN"} {
		n, err := output.Write([]byte(chunk))
		if err != nil || n != len(chunk) {
			t.Fatalf("Write(%q) returned %d, %v", chunk, n, err)
		}
	}
	if len(output.data) != 8 || cap(output.data) != 8 || output.message() != outputTruncated+" ghijkLMN" {
		t.Fatalf("unexpected retained diagnostic %q", output.message())
	}
}

type probeStageRecorder struct {
	stage string
	err   error
}

func (r *probeStageRecorder) ObserveStage(stage string, _ time.Duration, err error) {
	r.stage, r.err = stage, err
}

func TestProbesRejectOversizedJSON(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses POSIX shell")
	}
	root := t.TempDir()
	probe := filepath.Join(root, "ffprobe")
	// A complete JSON document followed by excess whitespace must still be rejected.
	script := append(validProbeScript("1"), fmt.Sprintf("printf '%%*s' %d ''\nprintf 'probe stopped\\n' >&2\n", probeOutputLimit)...)
	if err := os.WriteFile(probe, script, 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "target.mp4")
	if err := os.WriteFile(target, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	observer := &probeStageRecorder{}
	ctx, cancel := context.WithTimeout(telemetry.WithObserver(context.Background(), observer), 5*time.Second)
	defer cancel()

	args := planFFmpegRemuxArgs(ctx, probe, target, target, "25")
	if !strings.Contains(strings.Join(args, " "), "-c copy") || observer.stage != "probe_source" {
		t.Fatalf("expected default remux and a recorded source probe, got %q and %q", args, observer.stage)
	}
	assertProbeOverflow(t, observer.err)
	_, err := inspectArtifact(ctx, probe, target, target)
	assertProbeOverflow(t, err)
	if observer.stage != "probe_target" || observer.err != err {
		t.Fatalf("target stage did not report its returned error: %q, %v", observer.stage, observer.err)
	}
}

func assertProbeOverflow(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, mediasvc.ErrInvalidArtifact) ||
		!strings.Contains(err.Error(), "JSON output exceeded") ||
		!strings.Contains(err.Error(), outputTruncated) ||
		!strings.Contains(err.Error(), "probe stopped") {
		t.Fatalf("expected a marked operational overflow with the final diagnostic, got %v", err)
	}
}

func TestArtifactClassifiesBeforeLimitingReportedDiagnostic(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses POSIX shell")
	}
	for _, tc := range []struct {
		name      string
		first     string
		padding   int
		isCorrupt bool
	}{
		{"confirmed corrupt", "reading file", 8 * 1024, true},
		{"operation failed early", "permission denied", 8 * 1024, false},
		{"diagnostic incomplete", "reading file", probeOutputLimit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			probe := filepath.Join(root, "ffprobe")
			script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' '{\"error\":{\"code\":%d}}'\nprintf '%%s\\n' '%s' >&2\nprintf '%%*s' %d '' >&2\nprintf 'invalid data found when processing input\\n' >&2\nexit 1\n",
				avErrorInvalidData, tc.first, tc.padding)
			if err := os.WriteFile(probe, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(root, "target.mp4")
			if err := os.WriteFile(target, []byte("fixture"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := inspectArtifact(ctx, probe, target, target)
			if err == nil || errors.Is(err, mediasvc.ErrInvalidArtifact) != tc.isCorrupt {
				t.Fatalf("expected invalid artifact=%t, got %v", tc.isCorrupt, err)
			}
			if !strings.Contains(err.Error(), outputTruncated) || !strings.HasSuffix(err.Error(), "invalid data found when processing input") {
				t.Fatalf("missing the truncation marker or final diagnostic: %v", err)
			}
			if tc.first == "permission denied" && !strings.Contains(err.Error(), tc.first) {
				t.Fatalf("lost the operational cause after truncation: %v", err)
			}
		})
	}
}

func BenchmarkDiagnosticOutput(b *testing.B) {
	chunk := bytes.Repeat([]byte("x"), verboseChunkBytes)
	b.ReportAllocs()
	b.ResetTimer()
	var retained int
	for i := 0; i < b.N; i++ {
		output := diagnosticOutput{limit: diagnosticOutputLimit}
		for range 2 * verboseChunksPerPipe {
			_, _ = output.Write(chunk)
		}
		retained = len(output.data)
	}
	b.ReportMetric(float64(retained), "retained-B/op")
}
