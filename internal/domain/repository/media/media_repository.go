package media

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
)

var (
	// ErrMediaNotFound indicates the target media record does not exist.
	ErrMediaNotFound = errors.New("media not found")
	// ErrConversionStateConflict indicates the persisted conversion state changed before the update was applied.
	ErrConversionStateConflict = errors.New("conversion state conflict")
)

// ConversionStatus represents the conversion lifecycle persisted in the database.
type ConversionStatus string

const (
	ConversionStatusPending    ConversionStatus = "pending"
	ConversionStatusQueued     ConversionStatus = "queued"
	ConversionStatusConverting ConversionStatus = "converting"
	ConversionStatusCompleted  ConversionStatus = "completed"
	ConversionStatusFailed     ConversionStatus = "failed"
	ConversionStatusSkipped    ConversionStatus = "skipped"
)

// Record is the current persisted state of a recording or replay session.
type Record struct {
	MediaType        conversionjob.MediaType
	MediaID          uint64
	CaptureCompleted bool
	// CaptureDuration is measured by the Engine and absent on older records.
	CaptureDuration time.Duration
	// RecordingWindow is the expected length of a completed recording.
	// Zero means there is no reliable reference, including all replay requests.
	RecordingWindow      time.Duration
	SourceFilePath       string
	TargetFilePath       string
	ConversionStatus     ConversionStatus
	ConversionGeneration uint64
	ConversionStartedAt  *time.Time
	OriginalDeleted      bool
}

// MarkConvertingInput represents the patch applied before remux starts.
type MarkConvertingInput struct {
	MediaType          conversionjob.MediaType
	MediaID            uint64
	StartedAt          time.Time
	ExpectedStatus     ConversionStatus
	ExpectedStartedAt  *time.Time
	ExpectedGeneration uint64
}

// MarkCompletedInput represents the patch applied after a successful remux.
type MarkCompletedInput struct {
	MediaType          conversionjob.MediaType
	MediaID            uint64
	Result             conversionresult.Result
	CompletedAt        time.Time
	OriginalDeleted    bool
	ExpectedGeneration uint64
}

// MarkOriginalDeletedInput represents the patch applied after the source file was removed.
type MarkOriginalDeletedInput struct {
	MediaType          conversionjob.MediaType
	MediaID            uint64
	ExpectedGeneration uint64
}

// MarkFailedInput represents the patch applied after retry exhaustion or terminal remux failure.
type MarkFailedInput struct {
	MediaType          conversionjob.MediaType
	MediaID            uint64
	ErrorMessage       string
	ExpectedStatus     ConversionStatus
	ExpectedStartedAt  *time.Time
	ExpectedGeneration uint64
}

// Repository abstracts read/write operations for recording and replay media rows.
type Repository interface {
	Get(ctx context.Context, mediaType conversionjob.MediaType, mediaID uint64) (Record, error)
	MarkConverting(ctx context.Context, input MarkConvertingInput) error
	MarkCompleted(ctx context.Context, input MarkCompletedInput) error
	MarkOriginalDeleted(ctx context.Context, input MarkOriginalDeletedInput) error
	MarkFailed(ctx context.Context, input MarkFailedInput) error
}

// IsTerminal reports whether the conversion is already in a terminal state.
func (s ConversionStatus) IsTerminal() bool {
	return s == ConversionStatusCompleted || s == ConversionStatusFailed || s == ConversionStatusSkipped
}

const (
	maxErrorMessageBytes  = 8 * 1024
	errorMessageTruncated = " [message truncated] "
)

// NormalizeErrorMessage returns a bounded, single-line UTF-8 diagnostic.
func NormalizeErrorMessage(message string) string {
	message = strings.TrimSpace(message)
	if len(message) > maxErrorMessageBytes {
		keep := (maxErrorMessageBytes - len(errorMessageTruncated)) / 2
		head, tail := keep, len(message)-keep
		for head > 0 && !utf8.RuneStart(message[head]) {
			head--
		}
		for tail < len(message) && !utf8.RuneStart(message[tail]) {
			tail++
		}
		message = message[:head] + errorMessageTruncated + message[tail:]
	}
	message = strings.ToValidUTF8(message, "?")
	message = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return ' '
		}
		return r
	}, message)
	return strings.TrimSpace(message)
}
