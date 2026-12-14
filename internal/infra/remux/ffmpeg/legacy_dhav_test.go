package ffmpeg

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
)

func legacyAVC() []byte {
	return []byte{
		0, 0, 0, 1, 0x67, 0x4d, 0, 0x1f, 0x95, 0xa8, 0x14, 0x01, 0x6e, 0x40,
		0, 0, 0, 1, 0x68, 0xee, 0x3c, 0x80,
	}
}

func legacyHEVC() []byte {
	return []byte{
		0, 0, 1, 0x40, 1, 0x0c, 0x01, 0xff, 0xff,
		0, 0, 0, 1, 0x42, 1, 0x01, 0x01, 0x80,
		0, 0, 1, 0x44, 1, 0xc0, 0x73, 0xc0,
	}
}

func dhavPacket(size int) []byte {
	packet := make([]byte, size)
	copy(packet, "DHAV")
	packet[4] = 0xfd
	binary.LittleEndian.PutUint32(packet[12:], uint32(size))
	packet[22] = 8
	copy(packet[32:], []byte{0, 0, 0, 1, 0x65, 0x88})
	copy(packet[size-8:], "dhav")
	binary.LittleEndian.PutUint32(packet[size-4:], uint32(size))
	return packet
}

type countedReaderAt struct {
	io.ReaderAt
	read int
}

func (r *countedReaderAt) ReadAt(buf []byte, offset int64) (int, error) {
	r.read += len(buf)
	return r.ReaderAt.ReadAt(buf, offset)
}

func TestLegacyDHAVOffset(t *testing.T) {
	for _, tc := range []struct {
		codec  string
		prefix []byte
		size   int
	}{
		{"h264", legacyAVC(), 6422},
		{"hevc", legacyHEVC(), 1 << 20},
	} {
		t.Run(tc.codec, func(t *testing.T) {
			packet := dhavPacket(tc.size)
			if tc.codec == "hevc" {
				copy(packet[32:], []byte{0, 0, 1, 0x26, 1, 0x80})
			}
			src := append(tc.prefix, packet...)
			src = append(src, packet...)
			reader := &countedReaderAt{ReaderAt: bytes.NewReader(src)}
			if offset := findLegacyDHAV(reader, int64(len(src)), tc.codec); offset != len(tc.prefix) {
				t.Fatalf("offset = %d, want %d", offset, len(tc.prefix))
			}
			if reader.read > 3*4096+24+6+8 {
				t.Fatalf("read %d bytes", reader.read)
			}

			path := filepath.Join(t.TempDir(), "legacy.DAV")
			if err := os.WriteFile(path, src, 0600); err != nil {
				t.Fatal(err)
			}
			info := sourceMediaInfo{FormatName: tc.codec, VideoCodec: tc.codec}
			info.legacyDHAVOffset = legacyDHAVOffset(path, info)
			got := buildFFmpegRemuxArgs(path, "output.mp4", info, "30")
			want := []string{"-y", "-skip_initial_bytes", strconv.Itoa(len(tc.prefix)), "-f", "dhav",
				"-i", path, "-c", "copy", "-f", "mp4", "output.mp4"}
			if !slices.Equal(got, want) {
				t.Fatalf("args = %q", got)
			}
			for _, other := range []sourceMediaInfo{
				{FormatName: "dhav", VideoCodec: tc.codec},
				{FormatName: "mpeg", VideoCodec: tc.codec},
				{FormatName: tc.codec, VideoCodec: "unknown"},
				{FormatName: "h264,hevc", VideoCodec: tc.codec},
			} {
				if legacyDHAVOffset(path, other) != 0 {
					t.Errorf("accepted ambiguous probe %+v", other)
				}
			}
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, src) {
				t.Fatal("the input was changed during probing")
			}
		})
	}
}

func TestLegacyDHAVRejectsNonRegularFiles(t *testing.T) {
	dir := t.TempDir()
	info := sourceMediaInfo{FormatName: "h264", VideoCodec: "h264"}
	path := filepath.Join(dir, "source.dav")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if legacyDHAVOffset(path, info) != 0 {
		t.Fatal("accepted directory")
	}
	src := filepath.Join(dir, "real.dav")
	if err := os.WriteFile(src, append(legacyAVC(), dhavPacket(80)...), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.dav")
	if err := os.Symlink(src, link); err != nil {
		t.Skipf("symlink not available: %v", err)
	}
	if legacyDHAVOffset(link, info) != 0 {
		t.Fatal("followed a symlink")
	}
}

func TestLegacyDHAVRejectsAmbiguousPrefixes(t *testing.T) {
	packet := dhavPacket(80)
	for _, tc := range []struct {
		name, codec string
		prefix      []byte
	}{
		{"plain DHAV", "h264", nil},
		{"arbitrary bytes", "h264", []byte("other")},
		{"missing PPS", "h264", legacyAVC()[:14]},
		{"missing VPS", "hevc", legacyHEVC()[9:]},
		{"wrong codec", "hevc", legacyAVC()},
		{"AVC forbidden bit", "h264", append([]byte{0, 0, 0, 1, 0xe7}, legacyAVC()[5:]...)},
		{"invalid HEVC temporal ID", "hevc", append([]byte{0, 0, 1, 0x40, 0}, legacyHEVC()[5:]...)},
		{"wrong order", "h264", append(legacyAVC()[14:], legacyAVC()[:14]...)},
		{"AVC frame", "h264", append(legacyAVC(), 0, 0, 1, 0x65, 0x80)},
		{"HEVC frame", "hevc", append(legacyHEVC(), 0, 0, 0, 1, 0x26, 1, 0x80)},
		{"SEI", "h264", append(legacyAVC(), 0, 0, 1, 0x06, 0x80)},
		{"empty final NAL", "h264", legacyAVC()[:19]},
		{"embedded false marker", "h264", append(legacyAVC(), []byte("DHAVgarbage")...)},
		{"oversize PPS", "h264", append(legacyAVC(), bytes.Repeat([]byte{0xaa}, 4096)...)},
		{"outside scan window", "h264", append(legacyAVC(), make([]byte, 3*4096)...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := append(tc.prefix, packet...)
			if offset := findLegacyDHAV(bytes.NewReader(src), int64(len(src)), tc.codec); offset != 0 {
				t.Fatalf("unexpected offset %d", offset)
			}
		})
	}
}

func TestLegacyDHAVRejectsInvalidPackets(t *testing.T) {
	for name, change := range map[string]func([]byte){
		"bad magic":                func(b []byte) { b[0] = 'X' },
		"non video":                func(b []byte) { b[4] = 0xf1 },
		"too short":                func(b []byte) { binary.LittleEndian.PutUint32(b[12:], 31) },
		"extension exceeds length": func(b []byte) { b[22] = 200 },
		"empty payload":            func(b []byte) { b[22] = byte(len(b) - 32) },
		"one byte payload":         func(b []byte) { b[22] = byte(len(b) - 33) },
		"missing start code":       func(b []byte) { b[35] = 0 },
		"forbidden bit":            func(b []byte) { b[36] |= 0x80 },
		"invalid NAL type":         func(b []byte) { b[36] = 0 },
		"too long":                 func(b []byte) { binary.LittleEndian.PutUint32(b[12:], 0xffffffff) },
		"wrong trailer":            func(b []byte) { b[len(b)-8] = 'D' },
		"length mismatch":          func(b []byte) { b[len(b)-4]++ },
	} {
		t.Run(name, func(t *testing.T) {
			packet := dhavPacket(100)
			change(packet)
			src := append(legacyAVC(), packet...)
			if got := findLegacyDHAV(bytes.NewReader(src), int64(len(src)), "h264"); got != 0 {
				t.Fatalf("invalid packet accepted at %d", got)
			}
		})
	}
	src := append(legacyAVC(), dhavPacket(80)...)
	for n := 0; n < len(src); n++ {
		if got := findLegacyDHAV(bytes.NewReader(src[:n]), int64(n), "h264"); got != 0 {
			t.Fatalf("truncated input of %d bytes accepted at %d", n, got)
		}
	}
}

func TestLegacyDHAVRemuxUsesSharedPlan(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test doubles depend on POSIX shell")
	}
	dir := t.TempDir()
	probe := filepath.Join(dir, "ffprobe.sh")
	ffmpeg := filepath.Join(dir, "ffmpeg.sh")
	// The input is misidentified as raw AVC. The generated artifact still
	// has to pass the normal output inspection before publishing.
	probeBody := `#!/bin/sh
for arg in "$@"; do last="$arg"; done
case "$last" in
  *.dav) echo '{"streams":[{"codec_name":"h264","codec_type":"video"}],"format":{"format_name":"h264"}}'; exit 0;;
esac
` + string(validProbeScript("3.5"))
	ffmpegBody := `#!/bin/sh
set -eu
[ "$1 $2 $3 $4 $5 $6" = "-y -skip_initial_bytes 22 -f dhav -i" ]
[ "$8 $9" = "-c copy" ]
for arg in "$@"; do last="$arg"; done
cp "$7" "$last"
`
	if err := os.WriteFile(probe, []byte(probeBody), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ffmpeg, []byte(ffmpegBody), 0700); err != nil {
		t.Fatal(err)
	}
	input := mediasvc.RemuxInput{SourceFilePath: "source.dav", TargetFilePath: "result.mp4", SourceFrameRate: "30"}
	raw := append(legacyAVC(), dhavPacket(6422)...)
	if err := os.WriteFile(filepath.Join(dir, input.SourceFilePath), raw, 0600); err != nil {
		t.Fatal(err)
	}
	local := NewRemuxer(localfs.NewResolver(dir), ffmpeg, probe, 5*time.Second)
	if _, err := local.Remux(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	store := &fakeObjectStore{downloads: map[string][]byte{input.SourceFilePath: raw}}
	remote, err := NewS3Remuxer(store, t.TempDir(), ffmpeg, probe, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Remux(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(store.uploads[input.TargetFilePath], raw) {
		t.Fatal("missing output")
	}
}
