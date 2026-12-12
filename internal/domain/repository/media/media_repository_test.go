package media

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
)

type repositoryStub struct{}

func (repositoryStub) Get(context.Context, conversionjob.MediaType, uint64) (Record, error) {
	return Record{}, nil
}

func (repositoryStub) MarkConverting(context.Context, MarkConvertingInput) error {
	return nil
}

func (repositoryStub) MarkCompleted(context.Context, MarkCompletedInput) error {
	return nil
}

func (repositoryStub) MarkOriginalDeleted(context.Context, MarkOriginalDeletedInput) error {
	return nil
}

func (repositoryStub) MarkFailed(context.Context, MarkFailedInput) error {
	return nil
}

func TestConversionStatusIsTerminal(t *testing.T) {
	t.Parallel()

	cases := map[ConversionStatus]bool{
		ConversionStatusPending:    false,
		ConversionStatusQueued:     false,
		ConversionStatusConverting: false,
		ConversionStatusCompleted:  true,
		ConversionStatusFailed:     true,
		ConversionStatusSkipped:    true,
		ConversionStatus("other"):  false,
	}

	for statusValue, want := range cases {
		if got := statusValue.IsTerminal(); got != want {
			t.Fatalf("status=%q got=%v want=%v", statusValue, got, want)
		}
	}
}

func TestNormalizeErrorMessage(t *testing.T) {
	t.Parallel()

	if got := NormalizeErrorMessage("  ffmpeg failed  "); got != "ffmpeg failed" {
		t.Fatalf("NormalizeErrorMessage()=%q", got)
	}
	if got := NormalizeErrorMessage(" \r\n ffmpeg\tinvalid\xff\x00input\u2028file \n "); got != "ffmpeg invalid? input file" {
		t.Fatalf("unexpected normalized message %q", got)
	}
}

func TestNormalizeErrorMessagePreservesContextAndFinalDiagnostic(t *testing.T) {
	t.Parallel()

	start := "FFmpeg remux failed "
	end := " No space left on device"
	message := start + strings.Repeat("á📹", maxErrorMessageBytes) + end
	got := NormalizeErrorMessage(message)
	if len(got) > maxErrorMessageBytes || !utf8.ValidString(got) {
		t.Fatalf("expected bounded UTF-8, got %d bytes, valid=%v", len(got), utf8.ValidString(got))
	}
	if !strings.HasPrefix(got, start) || !strings.HasSuffix(got, end) || !strings.Contains(got, errorMessageTruncated) {
		t.Fatal("normalization lost the context, truncation marker or final diagnostic")
	}
	if NormalizeErrorMessage(got) != got {
		t.Fatal("normalization adjusted an already normalized message")
	}
}

var _ Repository = (*repositoryStub)(nil)
