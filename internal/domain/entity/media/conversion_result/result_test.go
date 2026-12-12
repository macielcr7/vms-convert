package conversionresult

import (
	"errors"
	"math"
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
	for _, duration := range []float64{-1, 0, math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := New("recordings/2026/03/07/recording_10.mp4", 1, duration)
		if !errors.Is(err, ErrInvalidDuration) {
			t.Fatalf("duration %v: expected ErrInvalidDuration, got %v", duration, err)
		}
	}
}
