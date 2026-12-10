package media

import "context"

// FileStore abstracts local media filesystem operations used by the conversion workflow.
type FileStore interface {
	Exists(ctx context.Context, relativePath string) (bool, error)
	Delete(ctx context.Context, relativePath string) error
	Copy(ctx context.Context, sourcePath, targetPath string) error
}
