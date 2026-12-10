package conversionjob

import (
	"errors"
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	requestedAt := time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC)

	job, err := New(
		"job-1",
		MediaTypeRecording,
		10,
		"recordings/2026/03/07/recording_10.dav",
		"recordings/2026/03/07/recording_10.mp4",
		"",
		requestedAt,
	)
	if err != nil {
		t.Fatalf("New() err=%v", err)
	}

	if got, want := job.ExpectedTargetFilePath(), "recordings/2026/03/07/recording_10.mp4"; got != want {
		t.Fatalf("ExpectedTargetFilePath()=%q want=%q", got, want)
	}
	if got, want := job.SourceFileName(), "recording_10.dav"; got != want {
		t.Fatalf("SourceFileName()=%q want=%q", got, want)
	}
	if got, want := job.TargetFileName(), "recording_10.mp4"; got != want {
		t.Fatalf("TargetFileName()=%q want=%q", got, want)
	}
}

func TestNew_InvalidTargetPath(t *testing.T) {
	_, err := New(
		"job-1",
		MediaTypeRecording,
		10,
		"recordings/2026/03/07/recording_10.dav",
		"recordings/2026/03/07/other.mp4",
		"",
		time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC),
	)
	if !errors.Is(err, ErrInvalidTargetFilePath) {
		t.Fatalf("expected ErrInvalidTargetFilePath, got %v", err)
	}
}

func TestNew_InvalidSourcePath(t *testing.T) {
	_, err := New(
		"job-1",
		MediaTypeReplay,
		11,
		"/tmp/replay_11.dav",
		"replays/2026/03/07/replay_11.mp4",
		"",
		time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC),
	)
	if !errors.Is(err, ErrInvalidSourceFilePath) {
		t.Fatalf("expected ErrInvalidSourceFilePath, got %v", err)
	}
}

func TestParseMediaType(t *testing.T) {
	mediaType, err := ParseMediaType("REPLAY")
	if err != nil {
		t.Fatalf("ParseMediaType() err=%v", err)
	}
	if mediaType != MediaTypeReplay {
		t.Fatalf("mediaType=%q want=%q", mediaType, MediaTypeReplay)
	}
}
