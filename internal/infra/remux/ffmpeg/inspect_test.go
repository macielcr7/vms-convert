package ffmpeg

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

type failingArtifactStore struct{}

func (failingArtifactStore) Download(context.Context, string, string) error {
	return errors.New("object store unavailable")
}

func (failingArtifactStore) DownloadLimited(context.Context, string, string, int64) error {
	return errors.New("object store unavailable")
}

func (failingArtifactStore) Upload(context.Context, string, string) error {
	return errors.New("object store unavailable")
}

func testMediaTools(t *testing.T) (string, string) {
	t.Helper()
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe is not installed")
	}
	return ffmpegBin, ffprobeBin
}

func generateVideo(t *testing.T, ffmpegBin, destination, format string) {
	t.Helper()
	command := exec.Command(ffmpegBin, "-v", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10:duration=2", "-c:v", "mpeg4", "-movflags", "+faststart", "-f", format, destination)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("generate video: %v: %s", err, output)
	}
}

func generateAudioOnly(t *testing.T, ffmpegBin, destination string) {
	t.Helper()
	command := exec.Command(ffmpegBin, "-v", "error", "-y", "-f", "lavfi", "-i", "sine=frequency=440:duration=1", "-c:a", "aac", "-f", "mp4", destination)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("generate audio: %v: %s", err, output)
	}
}

func generateAudioWithCover(t *testing.T, ffmpegBin, audio, destination string) {
	t.Helper()
	cover := filepath.Join(filepath.Dir(destination), "cover.jpg")
	image := exec.Command(ffmpegBin, "-v", "error", "-y", "-f", "lavfi", "-i", "color=c=blue:s=64x64", "-frames:v", "1", "-threads", "1", cover)
	if output, err := image.CombinedOutput(); err != nil {
		t.Fatalf("generate cover: %v: %s", err, output)
	}
	command := exec.Command(ffmpegBin, "-v", "error", "-y", "-i", audio, "-i", cover, "-map", "0:a", "-map", "1:v", "-c", "copy", "-disposition:v", "attached_pic", "-f", "mp4", destination)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("attach cover: %v: %s", err, output)
	}
}

func copyTestFile(t *testing.T, source, target string) {
	t.Helper()
	in, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(target)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactInspectionWithRealFFprobe(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	root := t.TempDir()
	valid := filepath.Join(root, "valid.mp4")
	generateVideo(t, ffmpegBin, valid, "mp4")
	generateVideo(t, ffmpegBin, filepath.Join(root, "wrong-container.mp4"), "matroska")
	generateVideo(t, ffmpegBin, filepath.Join(root, "quicktime.mp4"), "mov")
	generateAudioOnly(t, ffmpegBin, filepath.Join(root, "audio-only.mp4"))
	generateAudioWithCover(t, ffmpegBin, filepath.Join(root, "audio-only.mp4"), filepath.Join(root, "audio-cover.mp4"))
	if err := os.WriteFile(filepath.Join(root, "empty.mp4"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "invalid.mp4"), []byte("not a video file"), 0o644); err != nil {
		t.Fatal(err)
	}
	truncated := filepath.Join(root, "truncated.mp4")
	copyTestFile(t, valid, truncated)
	file, err := os.OpenFile(truncated, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(info.Size() * 3 / 4); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	remuxer := NewRemuxer(localfs.NewResolver(root), ffmpegBin, ffprobeBin, 10*time.Second)
	result, err := remuxer.Inspect(context.Background(), "valid.mp4")
	if err != nil || result.TargetFileSize == 0 || result.DurationSeconds <= 0 {
		t.Fatalf("valid MP4: result=%+v err=%v", result, err)
	}
	for _, name := range []string{"empty.mp4", "invalid.mp4", "wrong-container.mp4", "quicktime.mp4", "audio-only.mp4", "audio-cover.mp4", "truncated.mp4"} {
		t.Run(name, func(t *testing.T) {
			_, err := remuxer.Inspect(context.Background(), name)
			if !errors.Is(err, mediasvc.ErrInvalidArtifact) {
				t.Fatalf("expected invalid artifact, got %v", err)
			}
		})
	}

	missingProbe := NewRemuxer(localfs.NewResolver(root), ffmpegBin, filepath.Join(root, "missing-ffprobe"), time.Second)
	if _, err := missingProbe.Inspect(context.Background(), "valid.mp4"); err == nil || errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("missing tool must be operational, got %v", err)
	}
	wrongProbe := NewRemuxer(localfs.NewResolver(root), ffmpegBin, ffmpegBin, time.Second)
	if _, err := wrongProbe.Inspect(context.Background(), "valid.mp4"); err == nil || errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("tool invocation failure must be operational, got %v", err)
	}
	if _, err := remuxer.Inspect(context.Background(), "missing.mp4"); err == nil || errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("missing file must be operational, got %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := remuxer.Inspect(canceled, "valid.mp4"); !errors.Is(err, context.Canceled) || errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("cancellation must remain cancellation, got %v", err)
	}
}

func TestArtifactValidationPrecedesLocalPublication(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	root := t.TempDir()
	generateAudioOnly(t, ffmpegBin, filepath.Join(root, "source.dav"))
	target := filepath.Join(root, "target.mp4")
	if err := os.WriteFile(target, []byte("existing target"), 0o644); err != nil {
		t.Fatal(err)
	}
	remuxer := NewRemuxer(localfs.NewResolver(root), ffmpegBin, ffprobeBin, 10*time.Second)
	_, err := remuxer.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"})
	if !errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("expected invalid artifact, got %v", err)
	}
	content, err := os.ReadFile(target)
	if err != nil || string(content) != "existing target" {
		t.Fatalf("previous target changed: %q, %v", content, err)
	}
}

func TestArtifactValidationPrecedesS3Upload(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	root := t.TempDir()
	source := filepath.Join(root, "audio.mp4")
	generateAudioOnly(t, ffmpegBin, source)
	data, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeObjectStore{downloads: map[string][]byte{"source.dav": data}}
	remuxer, err := NewS3Remuxer(store, root, ffmpegBin, ffprobeBin, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = remuxer.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"})
	if !errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("expected invalid artifact, got %v", err)
	}
	if len(store.uploads) != 0 {
		t.Fatalf("invalid output uploaded: %v", store.uploads)
	}
	store.downloads["target.mp4"] = data
	if _, err := remuxer.Inspect(context.Background(), "target.mp4"); !errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("invalid existing S3 target must be identified, got %v", err)
	}
	failing, err := NewS3Remuxer(failingArtifactStore{}, root, ffmpegBin, ffprobeBin, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failing.Inspect(context.Background(), "target.mp4"); err == nil || errors.Is(err, mediasvc.ErrInvalidArtifact) {
		t.Fatalf("download failure must be operational, got %v", err)
	}
}

func TestArtifactValidRemuxPublishesLocallyAndToS3(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	root := t.TempDir()
	original := filepath.Join(root, "original.mp4")
	generateVideo(t, ffmpegBin, original, "mp4")
	copyTestFile(t, original, filepath.Join(root, "source.dav"))
	input := mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4"}

	local := NewRemuxer(localfs.NewResolver(root), ffmpegBin, ffprobeBin, 10*time.Second)
	result, err := local.Remux(context.Background(), input)
	if err != nil || result.TargetFileSize == 0 || result.DurationSeconds <= 0 {
		t.Fatalf("local remux: result=%+v err=%v", result, err)
	}
	if _, err := local.Inspect(context.Background(), input.TargetFilePath); err != nil {
		t.Fatalf("published local target: %v", err)
	}

	data, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeObjectStore{downloads: map[string][]byte{input.SourceFilePath: data}}
	remote, err := NewS3Remuxer(store, root, ffmpegBin, ffprobeBin, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	result, err = remote.Remux(context.Background(), input)
	if err != nil || result.TargetFileSize == 0 || result.DurationSeconds <= 0 || len(store.uploads[input.TargetFilePath]) == 0 {
		t.Fatalf("S3 remux: result=%+v err=%v", result, err)
	}
	store.downloads[input.TargetFilePath] = store.uploads[input.TargetFilePath]
	if _, err := remote.Inspect(context.Background(), input.TargetFilePath); err != nil {
		t.Fatalf("published S3 target: %v", err)
	}
}

func TestArtifactProbeOutputBound(t *testing.T) {
	var output boundedProbeOutput
	message := make([]byte, probeOutputLimit+1)
	n, err := output.Write(message)
	if err != nil || n != len(message) || len(output.data) != probeOutputLimit || !output.truncated {
		t.Fatalf("unexpected bounded output: n=%d len=%d truncated=%v err=%v", n, len(output.data), output.truncated, err)
	}
}

func TestArtifactRawH264Remux(t *testing.T) {
	ffmpegBin, ffprobeBin := testMediaTools(t)
	encoders, err := exec.Command(ffmpegBin, "-hide_banner", "-encoders").CombinedOutput()
	if err != nil || !bytes.Contains(encoders, []byte("libx264")) {
		t.Skip("libx264 encoder is unavailable for the synthetic fixture")
	}
	root := t.TempDir()
	command := exec.Command(ffmpegBin, "-v", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10:duration=2", "-c:v", "libx264", "-threads", "1", "-preset", "ultrafast", "-f", "h264", filepath.Join(root, "source.dav"))
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("generate raw H264: %v: %s", err, output)
	}
	remuxer := NewRemuxer(localfs.NewResolver(root), ffmpegBin, ffprobeBin, 10*time.Second)
	result, err := remuxer.Remux(context.Background(), mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "target.mp4", SourceFrameRate: "10"})
	if err != nil || result.TargetFileSize == 0 || result.DurationSeconds <= 0 {
		t.Fatalf("H264 remux: result=%+v err=%v", result, err)
	}
}
