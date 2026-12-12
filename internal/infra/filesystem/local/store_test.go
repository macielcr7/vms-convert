package local

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

func TestStoreExistsAndDelete(t *testing.T) {
	baseDir := t.TempDir()
	relativePath := "recordings/2026/03/07/recording_1.dav"
	absolutePath := filepath.Join(baseDir, filepath.FromSlash(relativePath))
	if err := os.MkdirAll(filepath.Dir(absolutePath), 0o755); err != nil {
		t.Fatalf("MkdirAll() err=%v", err)
	}
	if err := os.WriteFile(absolutePath, []byte("dav-data"), 0o644); err != nil {
		t.Fatalf("WriteFile() err=%v", err)
	}

	store := NewStore(NewResolver(baseDir))

	exists, err := store.Exists(context.Background(), relativePath)
	if err != nil {
		t.Fatalf("Exists() err=%v", err)
	}
	if !exists {
		t.Fatalf("expected file to exist")
	}

	if err := store.Delete(context.Background(), relativePath); err != nil {
		t.Fatalf("Delete() err=%v", err)
	}

	exists, err = store.Exists(context.Background(), relativePath)
	if err != nil {
		t.Fatalf("Exists() after delete err=%v", err)
	}
	if exists {
		t.Fatalf("expected file to be deleted")
	}
}

type noSpaceWriter struct{}

func (noSpaceWriter) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

func TestCopyWithContextHandlesCancellationLimitAndENOSPC(t *testing.T) {
	if _, err := copyWithContext(context.Background(), noSpaceWriter{}, strings.NewReader("abc"), 10); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("ENOSPC: %v", err)
	}
	if _, err := copyWithContext(context.Background(), io.Discard, strings.NewReader("abcd"), 3); !errors.Is(err, mediasvc.ErrSizeLimit) {
		t.Fatalf("size limit: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := copyWithContext(ctx, io.Discard, strings.NewReader("abc"), 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestStoreCopySnapshotsLegacyTarget(t *testing.T) {
	base := t.TempDir()
	store := NewStore(NewResolver(base))
	legacy, target := "recordings/old.mp4", "recordings/.conversion/7/old.mp4"
	if err := os.MkdirAll(filepath.Join(base, "recordings"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, filepath.FromSlash(legacy)), []byte("winner"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := store.Copy(context.Background(), legacy, target); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, filepath.FromSlash(legacy)), []byte("later writer"), 0644); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(base, filepath.FromSlash(target)))
	if err != nil || string(data) != "winner" {
		t.Fatalf("copied data=%q err=%v", data, err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(base, filepath.FromSlash(target)))
		if err != nil || info.Mode().Perm()&0444 != 0444 {
			t.Fatalf("copied permissions=%v err=%v", info, err)
		}
	}
	if err := store.Copy(context.Background(), "missing.mp4", "recordings/.conversion/8/missing.mp4"); err == nil {
		t.Fatal("missing source copied")
	}
	if exists, err := store.Exists(context.Background(), "recordings/.conversion/8/missing.mp4"); err != nil || exists {
		t.Fatalf("partial destination exists=%v err=%v", exists, err)
	}
}
