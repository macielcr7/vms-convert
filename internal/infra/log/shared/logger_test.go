package shared

import (
	"log/slog"
	"testing"
)

func TestNew_ReturnsLogger(t *testing.T) {
	if logger := New("debug"); logger == nil {
		t.Fatalf("New() = nil")
	}
}

func TestParseLevel_MapsKnownValues(t *testing.T) {
	if got := parseLevel("debug"); got != slog.LevelDebug {
		t.Fatalf("debug = %v", got)
	}
	if got := parseLevel("warning"); got != slog.LevelWarn {
		t.Fatalf("warning = %v", got)
	}
	if got := parseLevel("error"); got != slog.LevelError {
		t.Fatalf("error = %v", got)
	}
	if got := parseLevel("unknown"); got != slog.LevelInfo {
		t.Fatalf("unknown = %v", got)
	}
}
