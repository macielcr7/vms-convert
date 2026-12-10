package ffmpeg

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
)

const defaultRawVideoFrameRate = "25"

type sourceMediaInfo struct {
	FormatName   string
	VideoCodec   string
	AvgFrameRate string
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

func planFFmpegRemuxArgs(ctx context.Context, ffprobeBin, sourcePath, targetPath, sourceFrameRate string) []string {
	info, err := detectSourceMediaInfo(ctx, ffprobeBin, sourcePath)
	if err != nil {
		return defaultFFmpegRemuxArgs(sourcePath, targetPath)
	}

	return buildFFmpegRemuxArgs(sourcePath, targetPath, info, sourceFrameRate)
}

func defaultFFmpegRemuxArgs(sourcePath, targetPath string) []string {
	return []string{"-y", "-i", sourcePath, "-c", "copy", "-f", "mp4", targetPath}
}

func buildFFmpegRemuxArgs(sourcePath, targetPath string, info sourceMediaInfo, sourceFrameRate string) []string {
	args := []string{"-y"}
	if requiresGeneratedPTS(info) {
		args = append(args, "-fflags", "+genpts", "-r", resolveInputFrameRate(info, sourceFrameRate))
	}
	args = append(args, "-i", sourcePath, "-c", "copy", "-f", "mp4", targetPath)
	return args
}

func detectSourceMediaInfo(ctx context.Context, ffprobeBin, sourcePath string) (sourceMediaInfo, error) {
	command := exec.CommandContext(
		ctx,
		ffprobeBin,
		"-v", "error",
		"-show_entries", "format=format_name:stream=codec_name,codec_type,avg_frame_rate",
		"-of", "json",
		sourcePath,
	)
	output, err := command.Output()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			return sourceMediaInfo{}, fmt.Errorf("ffprobe source: %w: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return sourceMediaInfo{}, fmt.Errorf("ffprobe source: %w", err)
	}

	var payload ffprobeSourcePayload
	if err := json.Unmarshal(output, &payload); err != nil {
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
