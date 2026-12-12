package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	"github.com/macielcr7/vms-convert/internal/config"
)

type fakeComponent struct {
	started atomic.Bool
}

type blockedComponent struct {
	started chan struct{}
	release chan struct{}
}

func (*blockedComponent) Name() string { return "blocked" }

func (b *blockedComponent) Run(context.Context) error {
	close(b.started)
	<-b.release
	return nil
}

func TestAppRunBoundsShutdownWhenComponentIsBlocked(t *testing.T) {
	component := &blockedComponent{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(func() { close(component.release) })
	app, err := New(config.Config{ShutdownTimeout: 30 * time.Millisecond}, slog.Default(), http.NewServeMux(), component)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	<-component.started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected a shutdown timeout, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown exceeded its timeout")
	}
}

func (f *fakeComponent) Name() string {
	return "fake"
}

func (f *fakeComponent) Run(ctx context.Context) error {
	f.started.Store(true)
	<-ctx.Done()
	return nil
}

func TestRun_Shutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := Run(ctx, config.Config{HTTPPort: 18090}); err != nil {
		t.Fatalf("Run() err=%v", err)
	}
}

func TestAppRun_ShutdownWithComponent(t *testing.T) {
	component := &fakeComponent{}

	app, err := New(
		config.Config{HTTPPort: 0, ShutdownTimeout: 100 * time.Millisecond},
		slog.Default(),
		http.NewServeMux(),
		[]appshared.RuntimeComponent{component}...,
	)
	if err != nil {
		t.Fatalf("New() err=%v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx)
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting app shutdown")
	}

	if !component.started.Load() {
		t.Fatalf("expected component to start")
	}
}
