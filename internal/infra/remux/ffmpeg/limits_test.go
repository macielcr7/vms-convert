package ffmpeg

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

func TestRealFFmpegSizeLimitDoesNotPublish(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	root := t.TempDir()
	generateVideo(t, ffmpegBin, filepath.Join(root, "source.dav"), "mp4")
	limits := Limits{MaxInputBytes: 1 << 20, MaxOutputBytes: 4096, MaxJobBytes: 2 << 20, MaxPodBytes: 2 << 20}
	r := NewRemuxer(localfs.NewResolver(root), ffmpegBin, ffprobeBin, 15*time.Second, limits)
	_, err := r.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"})
	if !errors.Is(err, mediasvc.ErrSizeLimit) {
		t.Fatalf("expected explicit limit error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "target.mp4")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial output was published: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "source.dav")); err != nil {
		t.Fatalf("source lost: %v", err)
	}
}

func TestJobOutputBudget(t *testing.T) {
	limits := Limits{MaxInputBytes: 8192, MaxOutputBytes: 8192, MaxJobBytes: 10240, MaxPodBytes: 20480}
	got, err := remuxOutputLimit(limits, 7500)
	if err != nil || got != 2560 {
		t.Fatalf("limit=%d err=%v", got, err)
	}
	if _, err := remuxOutputLimit(limits, 10000); !errors.Is(err, mediasvc.ErrSizeLimit) {
		t.Fatalf("got %v", err)
	}
}

func TestS3LimitsDoNotUploadOrDeleteSource(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	root := t.TempDir()
	fixture := filepath.Join(root, "fixture.mp4")
	generateVideo(t, ffmpegBin, fixture, "mp4")
	video, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                string
		maxInput, maxOutput int64
	}{
		{"input", 1024, 8192}, {"output", 1 << 20, 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeObjectStore{downloads: map[string][]byte{"source.dav": video}}
			limits := Limits{MaxInputBytes: tc.maxInput, MaxOutputBytes: tc.maxOutput, MaxJobBytes: 2 << 20, MaxPodBytes: 2 << 20}
			r, err := NewS3Remuxer(store, t.TempDir(), ffmpegBin, ffprobeBin, 15*time.Second, limits)
			if err != nil {
				t.Fatal(err)
			}
			_, err = r.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"})
			if !errors.Is(err, mediasvc.ErrSizeLimit) {
				t.Fatalf("expected limit, got %v", err)
			}
			if len(store.uploads) != 0 || len(store.downloads["source.dav"]) != len(video) {
				t.Fatal("published partial output or lost source")
			}
		})
	}
}

func TestLocalRemuxRejectsSourceChangedBeforePublication(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses POSIX shell")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "source.dav"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	ffmpegBin := filepath.Join(root, "ffmpeg")
	probeBin := filepath.Join(root, "ffprobe")
	script := "#!/bin/sh\nprev=''\nfor arg in \"$@\"; do if [ \"$prev\" = '-i' ]; then src=\"$arg\"; fi; prev=\"$arg\"; out=\"$arg\"; done\ncp \"$src\" \"$out\"\nprintf x >> \"$src\"\n"
	if err := os.WriteFile(ffmpegBin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(probeBin, validProbeScript("1"), 0700); err != nil {
		t.Fatal(err)
	}
	r := NewRemuxer(localfs.NewResolver(root), ffmpegBin, probeBin, 5*time.Second)
	_, err := r.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"})
	if err == nil {
		t.Fatal("expected error for changed source")
	}
	if _, err := os.Stat(filepath.Join(root, "target.mp4")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target published: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "source.dav")); err != nil {
		t.Fatalf("source lost: %v", err)
	}
}

func TestLocalRemuxDiskFullLeavesNoPublishedOutput(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses POSIX shell")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "source.dav"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	ffmpegBin := filepath.Join(root, "ffmpeg")
	probeBin := filepath.Join(root, "ffprobe")
	script := "#!/bin/sh\nfor arg in \"$@\"; do out=\"$arg\"; done\nprintf partial > \"$out\"\necho 'No space left on device' >&2\nexit 1\n"
	if err := os.WriteFile(ffmpegBin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(probeBin, validProbeScript("1"), 0700); err != nil {
		t.Fatal(err)
	}
	r := NewRemuxer(localfs.NewResolver(root), ffmpegBin, probeBin, 5*time.Second)
	_, err := r.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"})
	if err == nil {
		t.Fatal("expected disk error")
	}
	if _, err := os.Stat(filepath.Join(root, "target.mp4")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target published: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "source.dav")); err != nil {
		t.Fatalf("source lost: %v", err)
	}
	stages, err := filepath.Glob(filepath.Join(root, ".vms-convert-staging", "job-*"))
	if err != nil || len(stages) != 0 {
		t.Fatalf("partial stages left: %v %v", stages, err)
	}
}
