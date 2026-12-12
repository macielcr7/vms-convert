package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

// Store implements media.FileStore over the local filesystem rooted at MEDIA_BASE_PATH.
type Store struct {
	resolver     Resolver
	maxCopyBytes int64
	staging      *StageManager
}

// Copy snapshots a legacy target into a generation-specific path.
func (s *Store) Copy(ctx context.Context, sourcePath, targetPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	source, err := s.resolver.Resolve(sourcePath)
	if err != nil {
		return err
	}
	target, err := s.resolver.Resolve(targetPath)
	if err != nil {
		return err
	}
	if err := s.resolver.EnsureParentDir(target); err != nil {
		return err
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > s.maxCopyBytes {
		return fmt.Errorf("legacy source: %w", mediasvc.ErrSizeLimit)
	}
	stage, err := s.staging.Acquire(ctx, s.maxCopyBytes)
	if err != nil {
		return err
	}
	defer stage.Close()
	temp := filepath.Join(stage.Path, "copy.mp4")
	out, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, copyErr := copyWithContext(ctx, out, in, s.maxCopyBytes)
	if copyErr == nil {
		// Gateway runs as a different UID and must be able to serve this MP4.
		copyErr = out.Chmod(0644)
	}
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil {
		return errors.Join(copyErr, closeErr)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(temp, target)
}

func copyWithContext(ctx context.Context, out io.Writer, in io.Reader, limit int64) (int64, error) {
	buf := make([]byte, 128*1024)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		n, readErr := in.Read(buf)
		if int64(n) > limit-total {
			return total, mediasvc.ErrSizeLimit
		}
		if n > 0 {
			written, err := out.Write(buf[:n])
			total += int64(written)
			if err != nil {
				return total, err
			}
			if written != n {
				return total, io.ErrShortWrite
			}
		}
		if readErr == io.EOF {
			return total, nil
		}
		if readErr != nil {
			return total, readErr
		}
	}
}

// NewStore creates a new local filesystem store.
func NewStore(resolver Resolver, maxCopyBytes ...int64) *Store {
	limit := int64(2 << 30)
	podLimit := int64(8 << 30)
	if len(maxCopyBytes) > 0 && maxCopyBytes[0] > 0 {
		limit = maxCopyBytes[0]
	}
	if len(maxCopyBytes) > 1 && maxCopyBytes[1] > 0 {
		podLimit = maxCopyBytes[1]
	}
	root, _ := resolver.Resolve(".vms-convert-staging")
	return &Store{resolver: resolver, maxCopyBytes: limit, staging: NewStageManager(root, podLimit)}
}

// Exists reports whether a media-relative path currently exists in the local filesystem.
func (s *Store) Exists(ctx context.Context, relativePath string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	resolvedPath, err := s.resolver.Resolve(relativePath)
	if err != nil {
		return false, err
	}

	_, err = os.Stat(resolvedPath)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("stat %q: %w", relativePath, err)
}

// Delete removes a media-relative file from the local filesystem.
func (s *Store) Delete(ctx context.Context, relativePath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	resolvedPath, err := s.resolver.Resolve(relativePath)
	if err != nil {
		return err
	}

	if err := os.Remove(resolvedPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("remove %q: %w", relativePath, err)
	}
	return nil
}
