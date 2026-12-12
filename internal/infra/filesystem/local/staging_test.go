package local

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

func TestStageCapacityAndOrphanRecovery(t *testing.T) {
	root := t.TempDir()
	first := NewStageManager(root, 100)
	second := NewStageManager(root, 100)
	active, err := first.Acquire(context.Background(), 60)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(active.Path, "input"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Acquire(context.Background(), 50); !errors.Is(err, mediasvc.ErrStagingCapacity) {
		t.Fatalf("expected pod capacity error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(active.Path, "input")); err != nil {
		t.Fatalf("active stage removed: %v", err)
	}
	// Closing the owner descriptor without Close simulates abrupt process death.
	if err := active.lock.Close(); err != nil {
		t.Fatal(err)
	}
	replacement, err := second.Acquire(context.Background(), 50)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if _, err := os.Stat(active.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned stage still exists: %v", err)
	}
}

func TestStageWaitRespectsContext(t *testing.T) {
	root := t.TempDir()
	m := NewStageManager(root, 100)
	lock, err := m.lockRoot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer releaseLock(lock)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := m.Acquire(ctx, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
}
