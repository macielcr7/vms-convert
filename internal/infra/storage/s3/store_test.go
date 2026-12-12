package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

func TestBoundedWriterAtRejectsOutOfRangeAndCancellation(t *testing.T) {
	file, err := os.Create(filepath.Join(t.TempDir(), "output"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	w := &boundedWriterAt{ctx: context.Background(), file: file, limit: 8}
	if _, err := w.WriteAt([]byte("1234"), 5); !errors.Is(err, mediasvc.ErrSizeLimit) {
		t.Fatalf("got %v", err)
	}
	if info, _ := file.Stat(); info.Size() != 0 {
		t.Fatalf("wrote beyond bound: %d", info.Size())
	}
	if _, err := w.WriteAt([]byte("1234"), 4); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.ctx = ctx
	if _, err := w.WriteAt([]byte("a"), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestBoundedReaderDetectsExcess(t *testing.T) {
	for _, tc := range []struct {
		data    string
		wantErr bool
	}{{"abcd", false}, {"abcde", true}} {
		r := &boundedReader{ctx: context.Background(), reader: bytes.NewBufferString(tc.data), remaining: 4}
		_, err := io.ReadAll(r)
		if errors.Is(err, mediasvc.ErrSizeLimit) != tc.wantErr {
			t.Fatalf("data %q: %v", tc.data, err)
		}
	}
}

func TestDownloadLimitedRejectsOversizeObjectAndRemovesPartial(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Range", "bytes 0-2047/2048")
		w.Header().Set("Content-Length", "2048")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(bytes.Repeat([]byte("x"), 2048))
	}))
	defer server.Close()
	store := newTestStore(t, server.URL, time.Second, 1024)
	target := filepath.Join(t.TempDir(), "partial.dav")
	err := store.DownloadLimited(context.Background(), "source.dav", target, 1024)
	if !errors.Is(err, mediasvc.ErrSizeLimit) {
		t.Fatalf("expected size error, got %v", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial file remains: %v", err)
	}
}

func TestStorageDeadlineCancelsSlowRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer server.Close()
	store := newTestStore(t, server.URL, 40*time.Millisecond, 1024)
	start := time.Now()
	_, err := store.Exists(context.Background(), "source.dav")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline, got %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("storage request ignored deadline")
	}
}

func TestNewConfiguresMultipartTransfers(t *testing.T) {
	for _, test := range []struct {
		name                         string
		partSize, wantPartSize       int64
		concurrency, wantConcurrency int
	}{
		{name: "default", wantPartSize: 5 << 20, wantConcurrency: 2},
		{name: "configured", partSize: 8 << 20, concurrency: 4, wantPartSize: 8 << 20, wantConcurrency: 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newConfiguredTestStore(t, Config{
				Bucket:                 "test-bucket",
				Region:                 "us-east-1",
				MultipartPartSizeBytes: test.partSize,
				MultipartConcurrency:   test.concurrency,
			})
			if store.uploader.PartSize != test.wantPartSize || store.uploader.Concurrency != test.wantConcurrency {
				t.Errorf("uploader part size = %d, concurrency = %d", store.uploader.PartSize, store.uploader.Concurrency)
			}
			if store.downloader.PartSize != test.wantPartSize || store.downloader.Concurrency != test.wantConcurrency {
				t.Errorf("downloader part size = %d, concurrency = %d", store.downloader.PartSize, store.downloader.Concurrency)
			}
		})
	}
}

func newTestStore(t *testing.T, endpoint string, timeout time.Duration, limit int64) *Store {
	t.Helper()
	return newConfiguredTestStore(t, Config{Bucket: "test-bucket", Region: "us-east-1", Endpoint: strings.TrimSuffix(endpoint, "/"), ForcePathStyle: true, OperationTimeout: timeout, MaxObjectBytes: limit})
}

func newConfiguredTestStore(t *testing.T, config Config) *Store {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	store, err := New(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestObjectKey(t *testing.T) {
	store := &Store{prefix: "media/prod"}
	got, err := store.objectKey("recordings/2026/03/09/recording_1.dav")
	if err != nil {
		t.Fatalf("objectKey() err=%v", err)
	}
	if want := "media/prod/recordings/2026/03/09/recording_1.dav"; got != want {
		t.Fatalf("objectKey()=%q want %q", got, want)
	}
}

func TestCleanRelativePathRejectsEscape(t *testing.T) {
	if _, err := cleanRelativePath("../escape"); err == nil {
		t.Fatalf("expected escape path to fail")
	}
}
