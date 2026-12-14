package conversionresult

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestCheckRecordingWindow(t *testing.T) {
	for _, tt := range []struct {
		seconds  int
		mp4      float64
		mismatch bool
	}{
		{0, 9.04, false},
		{15, 9.04, true},
		{15, 15.48, false},
		{15, 13, false},
		{15, 17, false},
		{15, 17.001, true},
		{21, 23.1, false},
		{60, 54, false},
		{60, 66, false},
		{60, 53.999, true},
		{60, 66.001, true},
	} {
		err := (Result{DurationSeconds: tt.mp4}).CheckRecordingWindow(time.Duration(tt.seconds) * time.Second)
		if errors.Is(err, ErrRecordingDurationMismatch) != tt.mismatch || (!tt.mismatch && err != nil) {
			t.Errorf("window=%ds MP4=%fs: err=%v, want mismatch=%v", tt.seconds, tt.mp4, err, tt.mismatch)
		}
	}
}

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
