package ffmpeg

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

func validProbeScript(duration string) []byte {
	return []byte("#!/bin/sh\ncat <<'EOF'\n" +
		`{"streams":[{"codec_type":"video","nb_read_packets":"1","nb_frames":"1"}],"format":{"format_name":"mov,mp4,m4a,3gp,3g2,mj2","duration":"` + duration + `","tags":{"major_brand":"isom","compatible_brands":"isommp42"}}}` + "\nEOF\n")
}

func TestRemuxerRemux(t *testing.T) {
	baseDir := t.TempDir()
	sourceRel := "recordings/2026/03/07/recording_1.dav"
	targetRel := "recordings/2026/03/07/recording_1.mp4"
	sourceAbs := filepath.Join(baseDir, filepath.FromSlash(sourceRel))
	if err := os.MkdirAll(filepath.Dir(sourceAbs), 0o755); err != nil {
		t.Fatalf("MkdirAll() err=%v", err)
	}
	if err := os.WriteFile(sourceAbs, []byte("dav-data"), 0o644); err != nil {
		t.Fatalf("WriteFile() err=%v", err)
	}

	ffmpegScript := filepath.Join(baseDir, "ffmpeg.sh")
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	if err := os.WriteFile(ffmpegScript, []byte("#!/bin/sh\nsrc=\"\"\nout=\"\"\nprev=\"\"\nfor arg in \"$@\"; do\n  if [ \"$prev\" = \"-i\" ]; then src=\"$arg\"; fi\n  prev=\"$arg\"\n  out=\"$arg\"\ndone\ncp \"$src\" \"$out\"\n"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffmpeg) err=%v", err)
	}
	if err := os.WriteFile(ffprobeScript, validProbeScript("12.5"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	remuxer := NewRemuxer(localfs.NewResolver(baseDir), ffmpegScript, ffprobeScript, 2*time.Second)
	result, err := remuxer.Remux(context.Background(), mediasvc.RemuxInput{
		SourceFilePath: sourceRel,
		TargetFilePath: targetRel,
	})
	if err != nil {
		t.Fatalf("Remux() err=%v", err)
	}
	if result.TargetFilePath != targetRel {
		t.Fatalf("TargetFilePath=%q", result.TargetFilePath)
	}
	if result.TargetFileSize == 0 {
		t.Fatalf("expected TargetFileSize > 0")
	}
	if result.DurationSeconds != 12.5 {
		t.Fatalf("DurationSeconds=%v", result.DurationSeconds)
	}
	if _, err := os.Stat(filepath.Join(baseDir, filepath.FromSlash(targetRel))); err != nil {
		t.Fatalf("expected final target to exist: %v", err)
	}
	matches, err := filepath.Glob(filepath.Join(filepath.Dir(filepath.Join(baseDir, filepath.FromSlash(targetRel))), ".recording_1.mp4.tmp-*"))
	if err != nil {
		t.Fatalf("Glob() err=%v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("expected temp targets to be cleaned up, got %v", matches)
	}
}

func TestRemuxerRemux_PublishesAtomically(t *testing.T) {
	baseDir := t.TempDir()
	sourceRel := "recordings/2026/03/07/recording_3.dav"
	targetRel := "recordings/2026/03/07/recording_3.mp4"
	sourceAbs := filepath.Join(baseDir, filepath.FromSlash(sourceRel))
	targetAbs := filepath.Join(baseDir, filepath.FromSlash(targetRel))
	if err := os.MkdirAll(filepath.Dir(sourceAbs), 0o755); err != nil {
		t.Fatalf("MkdirAll() err=%v", err)
	}
	if err := os.WriteFile(sourceAbs, []byte("dav-data"), 0o644); err != nil {
		t.Fatalf("WriteFile() err=%v", err)
	}

	ffmpegScript := filepath.Join(baseDir, "ffmpeg.sh")
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	ffmpegBody := "#!/bin/sh\nsrc=\"\"\nout=\"\"\nprev=\"\"\nfor arg in \"$@\"; do\n  if [ \"$prev\" = \"-i\" ]; then src=\"$arg\"; fi\n  prev=\"$arg\"\n  out=\"$arg\"\ndone\nif [ \"$out\" = \"" + targetAbs + "\" ]; then\n  echo expected temp output >&2\n  exit 1\nfi\ncp \"$src\" \"$out\"\n"
	if err := os.WriteFile(ffmpegScript, []byte(ffmpegBody), 0o755); err != nil {
		t.Fatalf("WriteFile(ffmpeg) err=%v", err)
	}
	if err := os.WriteFile(ffprobeScript, validProbeScript("5.25"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	remuxer := NewRemuxer(localfs.NewResolver(baseDir), ffmpegScript, ffprobeScript, 2*time.Second)
	if _, err := remuxer.Remux(context.Background(), mediasvc.RemuxInput{
		SourceFilePath: sourceRel,
		TargetFilePath: targetRel,
	}); err != nil {
		t.Fatalf("Remux() err=%v", err)
	}
}

func TestRemuxerRemux_UsesExplicitMp4FormatForTempTarget(t *testing.T) {
	baseDir := t.TempDir()
	sourceRel := "replays/2026/03/20/replay_17.dav"
	targetRel := "replays/2026/03/20/replay_17.mp4"
	sourceAbs := filepath.Join(baseDir, filepath.FromSlash(sourceRel))
	if err := os.MkdirAll(filepath.Dir(sourceAbs), 0o755); err != nil {
		t.Fatalf("MkdirAll() err=%v", err)
	}
	if err := os.WriteFile(sourceAbs, []byte("dav-data"), 0o644); err != nil {
		t.Fatalf("WriteFile() err=%v", err)
	}

	ffmpegScript := filepath.Join(baseDir, "ffmpeg.sh")
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	ffmpegBody := `#!/bin/sh
src=""
out=""
prev=""
format=""
for arg in "$@"; do
  if [ "$prev" = "-i" ]; then src="$arg"; fi
  if [ "$prev" = "-f" ]; then format="$arg"; fi
  prev="$arg"
  out="$arg"
done
case "$out" in
  *.tmp-*)
    if [ "$format" != "mp4" ]; then
      echo expected mp4 output format >&2
      exit 1
    fi
    ;;
esac
cp "$src" "$out"
`
	if err := os.WriteFile(ffmpegScript, []byte(ffmpegBody), 0o755); err != nil {
		t.Fatalf("WriteFile(ffmpeg) err=%v", err)
	}
	if err := os.WriteFile(ffprobeScript, validProbeScript("12.5"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	remuxer := NewRemuxer(localfs.NewResolver(baseDir), ffmpegScript, ffprobeScript, 2*time.Second)
	if _, err := remuxer.Remux(context.Background(), mediasvc.RemuxInput{
		SourceFilePath: sourceRel,
		TargetFilePath: targetRel,
	}); err != nil {
		t.Fatalf("Remux() err=%v", err)
	}
}

func TestRemuxerInspect(t *testing.T) {
	baseDir := t.TempDir()
	targetRel := "recordings/2026/03/07/recording_2.mp4"
	targetAbs := filepath.Join(baseDir, filepath.FromSlash(targetRel))
	if err := os.MkdirAll(filepath.Dir(targetAbs), 0o755); err != nil {
		t.Fatalf("MkdirAll() err=%v", err)
	}
	if err := os.WriteFile(targetAbs, []byte("mp4-data"), 0o644); err != nil {
		t.Fatalf("WriteFile() err=%v", err)
	}

	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	if err := os.WriteFile(ffprobeScript, validProbeScript("9.75"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	remuxer := NewRemuxer(localfs.NewResolver(baseDir), "ffmpeg", ffprobeScript, 2*time.Second)
	result, err := remuxer.Inspect(context.Background(), targetRel)
	if err != nil {
		t.Fatalf("Inspect() err=%v", err)
	}
	if result.TargetFilePath != targetRel {
		t.Fatalf("TargetFilePath=%q", result.TargetFilePath)
	}
	if result.TargetFileSize == 0 {
		t.Fatalf("expected TargetFileSize > 0")
	}
	if result.DurationSeconds != 9.75 {
		t.Fatalf("DurationSeconds=%v", result.DurationSeconds)
	}
}

func TestPlanFFmpegRemuxArgs_RawH264UsesGeneratedPTS(t *testing.T) {
	baseDir := t.TempDir()
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	ffprobeBody := `#!/bin/sh
cat <<'EOF'
{"streams":[{"codec_name":"h264","codec_type":"video","avg_frame_rate":"25/1"}],"format":{"format_name":"h264"}}
EOF
`
	if err := os.WriteFile(ffprobeScript, []byte(ffprobeBody), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	args := planFFmpegRemuxArgs(context.Background(), ffprobeScript, "/tmp/source.dav", "/tmp/target.mp4", "")
	got := strings.Join(args, " ")
	wantParts := []string{
		"-y",
		"-fflags +genpts",
		"-r 25/1",
		"-i /tmp/source.dav",
		"-c copy",
		"-f mp4",
		"/tmp/target.mp4",
	}
	for _, want := range wantParts {
		if !strings.Contains(got, want) {
			t.Fatalf("args=%q missing %q", got, want)
		}
	}
}

func TestPlanFFmpegRemuxArgs_RawH264PrefersJobFrameRate(t *testing.T) {
	baseDir := t.TempDir()
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	ffprobeBody := `#!/bin/sh
cat <<'EOF'
{"streams":[{"codec_name":"h264","codec_type":"video","avg_frame_rate":"25/1"}],"format":{"format_name":"h264"}}
EOF
`
	if err := os.WriteFile(ffprobeScript, []byte(ffprobeBody), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	args := planFFmpegRemuxArgs(context.Background(), ffprobeScript, "/tmp/source.dav", "/tmp/target.mp4", "15000/1001")
	got := strings.Join(args, " ")
	if !strings.Contains(got, "-r 15000/1001") {
		t.Fatalf("args=%q missing explicit source frame rate override", got)
	}
	if strings.Contains(got, "-r 25/1") {
		t.Fatalf("args=%q should not fall back to ffprobe avg_frame_rate when job override is set", got)
	}
}

func TestPlanFFmpegRemuxArgs_ContainerInputKeepsDefaultCopyRemux(t *testing.T) {
	baseDir := t.TempDir()
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	ffprobeBody := `#!/bin/sh
cat <<'EOF'
{"streams":[{"codec_name":"h264","codec_type":"video","avg_frame_rate":"15000/1001"}],"format":{"format_name":"mpeg"}}
EOF
`
	if err := os.WriteFile(ffprobeScript, []byte(ffprobeBody), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	args := planFFmpegRemuxArgs(context.Background(), ffprobeScript, "/tmp/source.dav", "/tmp/target.mp4", "")
	got := strings.Join(args, " ")
	if strings.Contains(got, "-fflags +genpts") {
		t.Fatalf("expected container input to skip genpts, args=%q", got)
	}
	if strings.Contains(got, "-r 15000/1001") {
		t.Fatalf("expected container input to skip input frame rate override, args=%q", got)
	}
	if got != "-y -i /tmp/source.dav -c copy -f mp4 /tmp/target.mp4" {
		t.Fatalf("unexpected args=%q", got)
	}
}

func TestPlanFFmpegRemuxArgs_FallsBackWhenProbeFails(t *testing.T) {
	baseDir := t.TempDir()
	ffprobeScript := filepath.Join(baseDir, "ffprobe.sh")
	if err := os.WriteFile(ffprobeScript, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatalf("WriteFile(ffprobe) err=%v", err)
	}

	args := planFFmpegRemuxArgs(context.Background(), ffprobeScript, "/tmp/source.dav", "/tmp/target.mp4", "")
	got := strings.Join(args, " ")
	if got != "-y -i /tmp/source.dav -c copy -f mp4 /tmp/target.mp4" {
		t.Fatalf("unexpected args=%q", got)
	}
}
