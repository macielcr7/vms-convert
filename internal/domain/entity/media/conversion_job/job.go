package conversionjob

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

var (
	// ErrInvalidMediaType indicates an unsupported media type.
	ErrInvalidMediaType = errors.New("invalid media type")
	// ErrInvalidMediaID indicates a missing or zero media id.
	ErrInvalidMediaID = errors.New("invalid media id")
	// ErrInvalidJobID indicates a missing job id.
	ErrInvalidJobID = errors.New("invalid job id")
	// ErrInvalidRequestedAt indicates a missing request timestamp.
	ErrInvalidRequestedAt = errors.New("invalid requested at")
	// ErrInvalidSourceFilePath indicates an invalid source file path.
	ErrInvalidSourceFilePath = errors.New("invalid source file path")
	// ErrInvalidTargetFilePath indicates an invalid target file path.
	ErrInvalidTargetFilePath = errors.New("invalid target file path")
)

// MediaType identifies the media aggregate the job refers to.
type MediaType string

const (
	// MediaTypeRecording represents a recording conversion.
	MediaTypeRecording MediaType = "recording"
	// MediaTypeReplay represents a replay conversion.
	MediaTypeReplay MediaType = "replay"
)

// Job represents a conversion request consumed from RabbitMQ.
type Job struct {
	JobID           string
	MediaType       MediaType
	MediaID         uint64
	SourceFilePath  string
	TargetFilePath  string
	SourceFrameRate string
	RequestedAt     time.Time
}

// New creates a validated conversion job.
func New(jobID string, mediaType MediaType, mediaID uint64, sourceFilePath, targetFilePath, sourceFrameRate string, requestedAt time.Time) (Job, error) {
	job := Job{
		JobID:           strings.TrimSpace(jobID),
		MediaType:       mediaType,
		MediaID:         mediaID,
		SourceFilePath:  sourceFilePath,
		TargetFilePath:  targetFilePath,
		SourceFrameRate: strings.TrimSpace(sourceFrameRate),
		RequestedAt:     requestedAt,
	}

	if err := job.Validate(); err != nil {
		return Job{}, err
	}

	job.SourceFilePath = normalizeRelativeMediaPath(sourceFilePath)
	job.TargetFilePath = normalizeRelativeMediaPath(targetFilePath)
	job.RequestedAt = requestedAt.UTC()

	return job, nil
}

// ParseMediaType parses a raw media type string into the domain enum.
func ParseMediaType(value string) (MediaType, error) {
	mediaType := MediaType(strings.TrimSpace(strings.ToLower(value)))
	switch mediaType {
	case MediaTypeRecording, MediaTypeReplay:
		return mediaType, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidMediaType, value)
	}
}

// Validate enforces the invariants of a conversion job.
func (j Job) Validate() error {
	if strings.TrimSpace(j.JobID) == "" {
		return ErrInvalidJobID
	}
	if _, err := ParseMediaType(string(j.MediaType)); err != nil {
		return err
	}
	if j.MediaID == 0 {
		return ErrInvalidMediaID
	}
	if j.RequestedAt.IsZero() {
		return ErrInvalidRequestedAt
	}

	sourcePath, err := validateSourcePath(j.SourceFilePath)
	if err != nil {
		return err
	}
	targetPath, err := validateTargetPath(j.TargetFilePath)
	if err != nil {
		return err
	}

	expectedTarget := targetFromSource(sourcePath)
	if targetPath != expectedTarget {
		return fmt.Errorf("%w: expected %q, got %q", ErrInvalidTargetFilePath, expectedTarget, targetPath)
	}

	return nil
}

// ExpectedTargetFilePath returns the canonical `.mp4` path for the job source.
func (j Job) ExpectedTargetFilePath() string {
	return targetFromSource(normalizeRelativeMediaPath(j.SourceFilePath))
}

// SourceFileName returns the `.dav` file name of the job.
func (j Job) SourceFileName() string {
	return path.Base(j.SourceFilePath)
}

// TargetFileName returns the `.mp4` file name of the job.
func (j Job) TargetFileName() string {
	return path.Base(j.TargetFilePath)
}

func validateSourcePath(value string) (string, error) {
	cleaned := normalizeRelativeMediaPath(value)
	if cleaned == "" || !strings.EqualFold(path.Ext(cleaned), ".dav") {
		return "", fmt.Errorf("%w: %q", ErrInvalidSourceFilePath, value)
	}
	return cleaned, nil
}

func validateTargetPath(value string) (string, error) {
	cleaned := normalizeRelativeMediaPath(value)
	if cleaned == "" || !strings.EqualFold(path.Ext(cleaned), ".mp4") {
		return "", fmt.Errorf("%w: %q", ErrInvalidTargetFilePath, value)
	}
	return cleaned, nil
}

func targetFromSource(source string) string {
	if source == "" {
		return ""
	}
	return strings.TrimSuffix(source, path.Ext(source)) + ".mp4"
}

func normalizeRelativeMediaPath(value string) string {
	cleaned := path.Clean(strings.TrimSpace(value))
	if cleaned == "." || cleaned == ".." || path.IsAbs(cleaned) || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return cleaned
}
