package ffmpeg

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	// Match the Engine's codec cache and DHAV assembly limits.
	maxParameterSet = 4096
	maxDHAVPacket   = 4 << 20
	dhavHeader      = 24
	dhavTrailer     = 8
)

// Older Engine versions could prepend a cached Annex B bootstrap to a
// complete DHAV capture, misleading FFprobe into reporting a raw stream.
// This is an optional hint: preserve the original plan on any ambiguity.
func legacyDHAVOffset(path string, info sourceMediaInfo) int {
	codec := strings.ToLower(info.FormatName)
	if (codec != "h264" && codec != "hevc") || !strings.EqualFold(info.VideoCodec, codec) ||
		!strings.EqualFold(filepath.Ext(path), ".dav") {
		return 0
	}
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() {
		return 0
	}
	file, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || !os.SameFile(before, stat) {
		return 0
	}
	return findLegacyDHAV(file, stat.Size(), codec)
}

func findLegacyDHAV(file io.ReaderAt, size int64, codec string) int {
	if size <= dhavHeader+dhavTrailer {
		return 0
	}
	// Read a bounded prefix, the first NAL header and the packet trailer.
	var buf [3*maxParameterSet + dhavHeader]byte
	head := buf[:min(size, int64(len(buf)))]
	if _, err := file.ReadAt(head, 0); err != nil {
		return 0
	}
	offset := bytes.Index(head, []byte("DHAV"))
	if offset <= 0 || offset+dhavHeader > len(head) || !isCodecBootstrap(head[:offset], codec) {
		return 0
	}
	header := head[offset:]
	if header[4] != 0xfd && header[4] != 0xfc {
		return 0
	}
	length := int64(binary.LittleEndian.Uint32(header[12:16]))
	payload := dhavHeader + int64(header[22])
	if length <= payload+dhavTrailer || length > maxDHAVPacket || length > size-int64(offset) {
		return 0
	}
	var first [6]byte
	video := first[:min(length-payload-dhavTrailer, int64(len(first)))]
	if _, err := file.ReadAt(video, int64(offset)+payload); err != nil || !hasVideoHeader(video, codec) {
		return 0
	}
	var trailer [dhavTrailer]byte
	if _, err := file.ReadAt(trailer[:], int64(offset)+length-dhavTrailer); err != nil ||
		string(trailer[:4]) != "dhav" || int64(binary.LittleEndian.Uint32(trailer[4:])) != length {
		return 0
	}
	return offset
}

func hasVideoHeader(video []byte, codec string) bool {
	switch {
	case bytes.HasPrefix(video, []byte{0, 0, 0, 1}):
		video = video[4:]
	case bytes.HasPrefix(video, []byte{0, 0, 1}):
		video = video[3:]
	default:
		return false
	}
	if len(video) == 0 || video[0]&0x80 != 0 {
		return false
	}
	if codec == "hevc" {
		return len(video) >= 2 && video[1]&7 != 0 && video[0]>>1 <= 40
	}
	typ := video[0] & 0x1f
	return typ >= 1 && typ <= 23
}

// Only the exact set and order produced by CameraStream::CurrentCodecBootstrap
// may be skipped. In particular, never skip a slice, SEI or access unit delimiter.
func isCodecBootstrap(data []byte, codec string) bool {
	types := []byte{7, 8} // AVC SPS, PPS
	if codec == "hevc" {
		types = []byte{32, 33, 34} // HEVC VPS, SPS, PPS
	}
	for _, typ := range types {
		start := 3
		if bytes.HasPrefix(data, []byte{0, 0, 0, 1}) {
			start = 4
		} else if !bytes.HasPrefix(data, []byte{0, 0, 1}) {
			return false
		}
		nal := data[start:]
		if next := bytes.Index(nal, []byte{0, 0, 1}); next >= 0 {
			if next > 0 && nal[next-1] == 0 {
				next--
			}
			nal = nal[:next]
		}
		if start+len(nal) > maxParameterSet {
			return false
		}
		if codec == "hevc" {
			// Base layer parameter sets, temporal_id_plus1 = 1.
			if len(nal) < 3 || nal[0] != typ<<1 || nal[1] != 1 {
				return false
			}
		} else if len(nal) < 2 || nal[0]&0x9f != typ || nal[0]&0x60 == 0 {
			return false
		}
		data = data[start+len(nal):]
	}
	return len(data) == 0
}
