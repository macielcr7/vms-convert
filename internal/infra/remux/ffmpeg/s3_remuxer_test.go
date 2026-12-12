package ffmpeg

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

type fakeObjectStore struct {
	downloads map[string][]byte
	uploads   map[string][]byte
}

func (f *fakeObjectStore) Download(_ context.Context, relativePath, localPath string) error {
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(localPath, f.downloads[relativePath], 0o644)
}

func (f *fakeObjectStore) DownloadLimited(ctx context.Context, relativePath, localPath string, maxBytes int64) error {
	if int64(len(f.downloads[relativePath])) > maxBytes {
		return mediasvc.ErrSizeLimit
	}
	return f.Download(ctx, relativePath, localPath)
}

func (f *fakeObjectStore) Upload(_ context.Context, relativePath, localPath string) error {
	content, err := os.ReadFile(localPath)
	if err != nil {
		return err
	}
	if f.uploads == nil {
		f.uploads = map[string][]byte{}
	}
	f.uploads[relativePath] = content
	return nil
}

func TestS3RemuxerRemux(t *testing.T) {
	workDir := t.TempDir()
	ffmpegScript := filepath.Join(workDir, "ffmpeg.sh")
	ffprobeScript := filepath.Join(workDir, "ffprobe.sh")
	if err := os.WriteFile(ffmpegScript, []byte("#!/bin/sh\nsrc=\"\"\nout=\"\"\nprev=\"\"\nfor arg in \"$@\"; do\n  if [ \"$prev\" = \"-i\" ]; then src=\"$arg\"; fi\n  prev=\"$arg\"\n  out=\"$arg\"\ndone\ncp \"$src\" \"$out\"\n"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffmpeg) err=%v", err)
	}
	if err := os.WriteFile(ffprobeScript, validProbeScript("7.25"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	store := &fakeObjectStore{downloads: map[string][]byte{
		"recordings/2026/03/09/recording_1.dav": []byte("dav-data"),
	}}
	remuxer, err := NewS3Remuxer(store, workDir, ffmpegScript, ffprobeScript, 2*time.Second)
	if err != nil {
		t.Fatalf("NewS3Remuxer() err=%v", err)
	}

	result, err := remuxer.Remux(context.Background(), mediasvc.RemuxInput{
		SourceFilePath: "recordings/2026/03/09/recording_1.dav",
		TargetFilePath: "recordings/2026/03/09/recording_1.mp4",
	})
	if err != nil {
		t.Fatalf("Remux() err=%v", err)
	}
	if result.DurationSeconds != 7.25 {
		t.Fatalf("DurationSeconds=%v", result.DurationSeconds)
	}
	if string(store.uploads["recordings/2026/03/09/recording_1.mp4"]) != "dav-data" {
		t.Fatalf("unexpected uploaded payload")
	}
}

func TestS3RemuxerInspect(t *testing.T) {
	workDir := t.TempDir()
	ffprobeScript := filepath.Join(workDir, "ffprobe.sh")
	if err := os.WriteFile(ffprobeScript, validProbeScript("4.5"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	store := &fakeObjectStore{downloads: map[string][]byte{
		"recordings/2026/03/09/recording_2.mp4": []byte("mp4-data"),
	}}
	remuxer, err := NewS3Remuxer(store, workDir, "ffmpeg", ffprobeScript, 2*time.Second)
	if err != nil {
		t.Fatalf("NewS3Remuxer() err=%v", err)
	}

	result, err := remuxer.Inspect(context.Background(), "recordings/2026/03/09/recording_2.mp4")
	if err != nil {
		t.Fatalf("Inspect() err=%v", err)
	}
	if result.DurationSeconds != 4.5 {
		t.Fatalf("DurationSeconds=%v", result.DurationSeconds)
	}
}
