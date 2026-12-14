package conversionresult

import (
	"errors"
	"fmt"
	"math"
	"path"
	"strings"
	"time"
)

var (
	// ErrInvalidTargetFilePath indicates an invalid generated mp4 path.
	ErrInvalidTargetFilePath = errors.New("invalid target file path")
	// ErrInvalidFileSize indicates an invalid generated file size.
	ErrInvalidFileSize = errors.New("invalid file size")
	// ErrInvalidDuration indicates an invalid generated duration.
	ErrInvalidDuration = errors.New("invalid duration")
	// ErrRecordingDurationMismatch requires manual review before discarding the source.
	ErrRecordingDurationMismatch = errors.New("recording duration mismatch")
)

// Result represents the terminal output of a successful remux.
type Result struct {
	TargetFilePath  string
	TargetFileName  string
	TargetFileSize  uint64
	DurationSeconds float64
}

// New creates a validated conversion result.
func New(targetFilePath string, targetFileSize uint64, durationSeconds float64) (Result, error) {
	result := Result{
		TargetFilePath:  strings.TrimSpace(targetFilePath),
		TargetFileSize:  targetFileSize,
		DurationSeconds: durationSeconds,
	}

	if err := result.Validate(); err != nil {
		return Result{}, err
	}

	result.TargetFilePath = normalizeTargetPath(result.TargetFilePath)
	result.TargetFileName = path.Base(result.TargetFilePath)

	return result, nil
}

// Validate enforces the invariants of a successful conversion result.
func (r Result) Validate() error {
	targetPath := normalizeTargetPath(r.TargetFilePath)
	if targetPath == "" || !strings.EqualFold(path.Ext(targetPath), ".mp4") {
		return fmt.Errorf("%w: %q", ErrInvalidTargetFilePath, r.TargetFilePath)
	}
	if r.TargetFileSize == 0 {
		return ErrInvalidFileSize
	}
	if r.DurationSeconds <= 0 || math.IsNaN(r.DurationSeconds) || math.IsInf(r.DurationSeconds, 0) {
		return ErrInvalidDuration
	}
	return nil
}

// CheckRecordingWindow compares an inspected MP4 with the recording window.
// Allow two seconds for short clips and 10% for longer captures.
func (r Result) CheckRecordingWindow(window time.Duration) error {
	if window <= 0 {
		return nil
	}
	expected := window.Seconds()
	tolerance := math.Max(2, expected/10)
	if r.DurationSeconds < expected-tolerance || r.DurationSeconds > expected+tolerance {
		return fmt.Errorf("%w: MP4 %.3fs, recording window %.3fs, tolerance %.3fs",
			ErrRecordingDurationMismatch, r.DurationSeconds, expected, tolerance)
	}
	return nil
}

func normalizeTargetPath(value string) string {
	cleaned := path.Clean(strings.TrimSpace(value))
	if cleaned == "." || cleaned == ".." || path.IsAbs(cleaned) || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return cleaned
}
