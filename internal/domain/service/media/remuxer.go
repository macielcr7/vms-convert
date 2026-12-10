package media

import (
	"context"

	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
)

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
