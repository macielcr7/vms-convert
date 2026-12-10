package media

import (
	"context"
	"testing"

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
}

var _ Repository = (*repositoryStub)(nil)
