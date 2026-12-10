package local

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Resolver resolves media-relative paths inside MEDIA_BASE_PATH.
type Resolver struct {
	basePath string
}

// NewResolver creates a local filesystem resolver rooted at MEDIA_BASE_PATH.
func NewResolver(basePath string) Resolver {
	cleaned := filepath.Clean(strings.TrimSpace(basePath))
	return Resolver{basePath: cleaned}
}

// Resolve converts a relative media path into an absolute local filesystem path.
func (r Resolver) Resolve(relativePath string) (string, error) {
	if strings.TrimSpace(relativePath) == "" {
		return "", fmt.Errorf("relative path is required")
	}
	if strings.TrimSpace(r.basePath) == "" {
		return "", fmt.Errorf("base path is required")
	}

	base := filepath.Clean(r.basePath)
	resolved := filepath.Clean(filepath.Join(base, filepath.FromSlash(relativePath)))
	prefix := base + string(filepath.Separator)
	if resolved != base && !strings.HasPrefix(resolved, prefix) {
		return "", fmt.Errorf("path escapes base path: %q", relativePath)
	}
	return resolved, nil
}

// EnsureParentDir makes sure the parent directory for a resolved file path exists.
func (r Resolver) EnsureParentDir(resolvedPath string) error {
	parent := filepath.Dir(resolvedPath)
	return os.MkdirAll(parent, 0o755)
}
