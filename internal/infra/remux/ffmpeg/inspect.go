package ffmpeg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"

	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

// AVERROR_INVALIDDATA is the stable libav error for invalid input content.
const avErrorInvalidData = -1094995529

type artifactProbe struct {
	Error *struct {
		Code int `json:"code"`
	} `json:"error"`
	Streams []struct {
		CodecType  string `json:"codec_type"`
		Packets    string `json:"nb_read_packets"`
		FrameCount string `json:"nb_frames"`
	} `json:"streams"`
	Format struct {
		Name     string `json:"format_name"`
		Duration string `json:"duration"`
		Tags     struct {
			MajorBrand       string `json:"major_brand"`
			CompatibleBrands string `json:"compatible_brands"`
		} `json:"tags"`
	} `json:"format"`
}

// inspectArtifact checks the MP4 container, duration, and the first video
// stream by reading its packets. It does not decode every frame.
func inspectArtifact(ctx context.Context, ffprobeBin, targetFilePath, resolvedPath string, stages ...*localfs.Stage) (_ conversionresult.Result, err error) {
	finish := telemetry.StartStage(ctx, "probe_target")
	defer func() { finish(err) }()

	if err := ctx.Err(); err != nil {
		return conversionresult.Result{}, fmt.Errorf("inspect artifact: %w", err)
	}
	before, err := os.Stat(resolvedPath)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("stat target: %w", err)
	}
	if !before.Mode().IsRegular() {
		return conversionresult.Result{}, fmt.Errorf("target is not a regular file")
	}
	if before.Size() == 0 {
		return conversionresult.Result{}, fmt.Errorf("%w: empty MP4", mediasvc.ErrInvalidArtifact)
	}

	command := exec.CommandContext(ctx, ffprobeBin,
		"-v", "error", "-count_packets", "-select_streams", "V:0", "-show_error",
		"-show_entries", "format=format_name,duration:format_tags=major_brand,compatible_brands:stream=codec_type,nb_read_packets,nb_frames",
		"-of", "json", resolvedPath,
	)
	if len(stages) > 0 {
		inheritStageLock(command, stages[0])
	}
	var stdout boundedProbeOutput
	// Inspect the complete diagnostic up to the probe limit before classifying
	// invalid media. An operational error anywhere in it takes precedence.
	stderr := diagnosticOutput{limit: probeOutputLimit}
	runErr := runCommand(command, &stdout, &stderr)
	if err := ctx.Err(); err != nil {
		return conversionresult.Result{}, fmt.Errorf("ffprobe artifact: %w", err)
	}
	// A changing target cannot be classified as corrupt based on this read.
	after, err := os.Stat(resolvedPath)
	if err != nil {
		return conversionresult.Result{}, fmt.Errorf("restat target: %w", err)
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return conversionresult.Result{}, fmt.Errorf("target changed during inspection")
	}
	if stdout.truncated {
		err := fmt.Errorf("ffprobe artifact JSON output exceeded %d bytes %s", probeOutputLimit, outputTruncated)
		return conversionresult.Result{}, withSubprocessDiagnostic(err, &stderr)
	}
	if stderr.truncated {
		err := fmt.Errorf("ffprobe artifact diagnostic output exceeded %d bytes", probeOutputLimit)
		return conversionresult.Result{}, withSubprocessDiagnostic(err, &stderr)
	}

	var probe artifactProbe
	decodeErr := json.Unmarshal(stdout.data, &probe)
	diagnostic := strings.TrimSpace(string(stderr.data))
	operational := operationalMediaDiagnostic(diagnostic)
	description := "ffprobe artifact"
	if operational != "" && len(stderr.data) > diagnosticOutputLimit {
		// The diagnostic tail can omit the message that made the probe inconclusive.
		description += " (" + operational + ")"
	}
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) && decodeErr == nil && probe.Error != nil && probe.Error.Code == avErrorInvalidData && operational == "" {
			err := fmt.Errorf("%w: ffprobe rejected invalid input", mediasvc.ErrInvalidArtifact)
			return conversionresult.Result{}, withSubprocessDiagnostic(err, &stderr)
		}
		return conversionresult.Result{}, withSubprocessDiagnostic(fmt.Errorf("%s: %w", description, runErr), &stderr)
	}
	if decodeErr != nil {
		return conversionresult.Result{}, fmt.Errorf("decode ffprobe artifact response: %w", decodeErr)
	}
	if diagnostic != "" {
		if operational == "" && hasInvalidMediaDiagnostic(diagnostic) {
			err := fmt.Errorf("%w: ffprobe reported invalid input", mediasvc.ErrInvalidArtifact)
			return conversionresult.Result{}, withSubprocessDiagnostic(err, &stderr)
		}
		return conversionresult.Result{}, withSubprocessDiagnostic(fmt.Errorf("%s reported an error", description), &stderr)
	}
	if probe.Format.Name == "" {
		return conversionresult.Result{}, fmt.Errorf("ffprobe artifact response is missing format information")
	}
	if !isMP4Container(probe.Format.Name, probe.Format.Tags.MajorBrand, probe.Format.Tags.CompatibleBrands) {
		return conversionresult.Result{}, fmt.Errorf("%w: target is not an MP4 container", mediasvc.ErrInvalidArtifact)
	}
	duration, err := strconv.ParseFloat(strings.TrimSpace(probe.Format.Duration), 64)
	if err != nil || duration <= 0 || math.IsNaN(duration) || math.IsInf(duration, 0) {
		return conversionresult.Result{}, fmt.Errorf("%w: invalid MP4 duration %.128q", mediasvc.ErrInvalidArtifact, probe.Format.Duration)
	}
	if len(probe.Streams) != 1 || probe.Streams[0].CodecType != "video" {
		return conversionresult.Result{}, fmt.Errorf("%w: MP4 has no video stream", mediasvc.ErrInvalidArtifact)
	}
	stream := probe.Streams[0]
	packets, err := strconv.ParseUint(stream.Packets, 10, 64)
	if err != nil || packets == 0 {
		return conversionresult.Result{}, fmt.Errorf("%w: video has no readable packets", mediasvc.ErrInvalidArtifact)
	}
	if frames, err := strconv.ParseUint(stream.FrameCount, 10, 64); err == nil && frames > packets {
		return conversionresult.Result{}, fmt.Errorf("%w: video is truncated (%d packets, %d indexed frames)", mediasvc.ErrInvalidArtifact, packets, frames)
	}
	return conversionresult.New(targetFilePath, uint64(before.Size()), duration)
}

func hasInvalidMediaDiagnostic(message string) bool {
	message = strings.ToLower(message)
	for _, invalid := range []string{"partial file", "invalid nal unit", "missing picture in access unit", "corrupt input packet", "invalid data found when processing input"} {
		if strings.Contains(message, invalid) {
			return true
		}
	}
	return false
}

func operationalMediaDiagnostic(message string) string {
	message = strings.ToLower(message)
	for _, operational := range []string{"input/output error", "permission denied", "no such file", "operation not permitted"} {
		if strings.Contains(message, operational) {
			return operational
		}
	}
	return ""
}

func isMP4Container(formatName, majorBrand, compatibleBrands string) bool {
	found := false
	for _, name := range strings.Split(formatName, ",") {
		if strings.TrimSpace(name) == "mp4" {
			found = true
			break
		}
	}
	if !found {
		return false
	}
	if isMP4Brand(majorBrand) {
		return true
	}
	for i := 0; i+4 <= len(compatibleBrands); i += 4 {
		if isMP4Brand(compatibleBrands[i : i+4]) {
			return true
		}
	}
	return false
}

func isMP4Brand(brand string) bool {
	brand = strings.TrimSpace(brand)
	return strings.HasPrefix(brand, "iso") || strings.HasPrefix(brand, "mp4") ||
		strings.HasPrefix(brand, "M4V") || brand == "avc1" || brand == "hvc1" ||
		brand == "hev1" || brand == "dash" || brand == "MSNV" || brand == "XAVC"
}
