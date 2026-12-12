package media

import (
	"context"
	"errors"

	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
)

// ErrInvalidArtifact indicates media content that was positively verified as invalid.
// Tool failures, missing files, and cancellation must not wrap this sentinel.
var ErrInvalidArtifact = errors.New("invalid media artifact")

// ErrSizeLimit means a configured per-media staging limit was exceeded.
var ErrSizeLimit = errors.New("media size limit exceeded")

// ErrStagingCapacity indicates that active work currently occupies the pod budget.
var ErrStagingCapacity = errors.New("staging capacity exhausted")

// RemuxInput contains the paths required to convert a source `.dav` into `.mp4`.
type RemuxInput struct {
	SourceFilePath  string
	TargetFilePath  string
	SourceFrameRate string
}

// Remuxer abstracts the technical remux implementation.
type Remuxer interface {
	Remux(ctx context.Context, input RemuxInput) (conversionresult.Result, error)
	Inspect(ctx context.Context, targetFilePath string) (conversionresult.Result, error)
}
