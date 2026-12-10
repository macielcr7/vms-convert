package otel

import (
	"context"
	"testing"
)

func TestEnabled_RecognizesTruthyValues(t *testing.T) {
	t.Setenv("OTEL_ENABLED", "true")
	if !enabled() {
		t.Fatalf("enabled() = false")
	}
}

func TestSetup_DisabledReturnsNoopShutdown(t *testing.T) {
	t.Setenv("OTEL_ENABLED", "false")

	shutdown, err := Setup(context.Background(), "vms-convert")
	if err != nil {
		t.Fatalf("Setup() error = %v", err)
	}
	if shutdown == nil {
		t.Fatalf("shutdown = nil")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown() error = %v", err)
	}
}
