package ffmpeg

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"

	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

const defaultRawVideoFrameRate = "25"

type sourceMediaInfo struct {
	FormatName       string
	VideoCodec       string
	AvgFrameRate     string
	legacyDHAVOffset int
}

type ffprobeSourcePayload struct {
	Streams []struct {
		CodecName    string `json:"codec_name"`
		CodecType    string `json:"codec_type"`
		AvgFrameRate string `json:"avg_frame_rate"`
	} `json:"streams"`
	Format struct {
		FormatName string `json:"format_name"`
	} `json:"format"`
}

func planFFmpegRemuxArgs(ctx context.Context, ffprobeBin, sourcePath, targetPath, sourceFrameRate string, stages ...*localfs.Stage) []string {
	info, err := detectSourceMediaInfo(ctx, ffprobeBin, sourcePath, stages...)
	if err != nil {
		return defaultFFmpegRemuxArgs(sourcePath, targetPath)
	}

	if ctx.Err() == nil && requiresGeneratedPTS(info) {
		info.legacyDHAVOffset = legacyDHAVOffset(sourcePath, info)
	}
	return buildFFmpegRemuxArgs(sourcePath, targetPath, info, sourceFrameRate)
}

func defaultFFmpegRemuxArgs(sourcePath, targetPath string) []string {
	return []string{"-y", "-i", sourcePath, "-c", "copy", "-f", "mp4", targetPath}
}

func buildFFmpegRemuxArgs(sourcePath, targetPath string, info sourceMediaInfo, sourceFrameRate string) []string {
	args := []string{"-y"}
	if info.legacyDHAVOffset > 0 {
		// DHAV carries the original packet timestamps. Keep them even when
		// the job supplies a frame rate for elementary streams.
		args = append(args, "-skip_initial_bytes", strconv.Itoa(info.legacyDHAVOffset), "-f", "dhav")
	} else if requiresGeneratedPTS(info) {
		args = append(args, "-fflags", "+genpts", "-r", resolveInputFrameRate(info, sourceFrameRate))
	}
	args = append(args, "-i", sourcePath, "-c", "copy", "-f", "mp4", targetPath)
	return args
}

func detectSourceMediaInfo(ctx context.Context, ffprobeBin, sourcePath string, stages ...*localfs.Stage) (_ sourceMediaInfo, err error) {
	finish := telemetry.StartStage(ctx, "probe_source")
	defer func() { finish(err) }()

	command := exec.CommandContext(
		ctx,
		ffprobeBin,
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "format=format_name:stream=codec_name,codec_type,avg_frame_rate",
		"-of", "json",
		sourcePath,
	)
	if len(stages) > 0 {
		inheritStageLock(command, stages[0])
	}
	var stdout boundedProbeOutput
	stderr := diagnosticOutput{limit: diagnosticOutputLimit}
	runErr := runCommand(command, &stdout, &stderr)
	if err := ctx.Err(); err != nil {
		return sourceMediaInfo{}, fmt.Errorf("ffprobe source: %w", err)
	}
	if stdout.truncated {
		err := fmt.Errorf("ffprobe source JSON output exceeded %d bytes %s", probeOutputLimit, outputTruncated)
		return sourceMediaInfo{}, withSubprocessDiagnostic(err, &stderr)
	}
	if runErr != nil {
		return sourceMediaInfo{}, withSubprocessDiagnostic(fmt.Errorf("ffprobe source: %w", runErr), &stderr)
	}

	var payload ffprobeSourcePayload
	if err := json.Unmarshal(stdout.data, &payload); err != nil {
		return sourceMediaInfo{}, fmt.Errorf("decode ffprobe source payload: %w", err)
	}

	info := sourceMediaInfo{FormatName: strings.TrimSpace(payload.Format.FormatName)}
	for _, stream := range payload.Streams {
		if stream.CodecType != "video" {
			continue
		}
		info.VideoCodec = strings.TrimSpace(stream.CodecName)
		info.AvgFrameRate = strings.TrimSpace(stream.AvgFrameRate)
		break
	}
	return info, nil
}

func requiresGeneratedPTS(info sourceMediaInfo) bool {
	for _, part := range strings.Split(info.FormatName, ",") {
		switch strings.TrimSpace(strings.ToLower(part)) {
		case "h264", "hevc":
			return true
		}
	}
	return false
}

func resolveInputFrameRate(info sourceMediaInfo, sourceFrameRate string) string {
	if value := strings.TrimSpace(sourceFrameRate); value != "" {
		return value
	}
	frameRate := strings.TrimSpace(info.AvgFrameRate)
	if frameRate == "" || frameRate == "0/0" {
		return defaultRawVideoFrameRate
	}
	return frameRate
}
