package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Store implements media.FileStore over the local filesystem rooted at MEDIA_BASE_PATH.
type Store struct {
	resolver Resolver
}

// Copy snapshots a legacy target into a generation-specific path.
func (s *Store) Copy(_ context.Context, sourcePath, targetPath string) error {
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
	out, err := os.CreateTemp(filepath.Dir(target), ".conversion-copy-*")
	if err != nil {
		return err
	}
	temp := out.Name()
	defer os.Remove(temp)
	_, copyErr := io.Copy(out, in)
	if copyErr == nil {
		// Gateway runs as a different UID and must be able to serve this MP4.
		copyErr = out.Chmod(0644)
	}
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil {
		return errors.Join(copyErr, closeErr)
	}
	return os.Rename(temp, target)
}

// NewStore creates a new local filesystem store.
func NewStore(resolver Resolver) *Store {
	return &Store{resolver: resolver}
}

// Exists reports whether a media-relative path currently exists in the local filesystem.
func (s *Store) Exists(_ context.Context, relativePath string) (bool, error) {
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
func (s *Store) Delete(_ context.Context, relativePath string) error {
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
