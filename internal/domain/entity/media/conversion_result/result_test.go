package conversionresult

import (
	"errors"
	"testing"
)

func TestNew(t *testing.T) {
	result, err := New("recordings/2026/03/07/recording_10.mp4", 1024, 30.5)
	if err != nil {
		t.Fatalf("New() err=%v", err)
	}
	if got, want := result.TargetFileName, "recording_10.mp4"; got != want {
		t.Fatalf("TargetFileName=%q want=%q", got, want)
	}
}

func TestNew_InvalidFileSize(t *testing.T) {
	_, err := New("recordings/2026/03/07/recording_10.mp4", 0, 30)
	if !errors.Is(err, ErrInvalidFileSize) {
		t.Fatalf("expected ErrInvalidFileSize, got %v", err)
	}
}

func TestNew_InvalidDuration(t *testing.T) {
	_, err := New("recordings/2026/03/07/recording_10.mp4", 1, -1)
	if !errors.Is(err, ErrInvalidDuration) {
		t.Fatalf("expected ErrInvalidDuration, got %v", err)
	}
}
