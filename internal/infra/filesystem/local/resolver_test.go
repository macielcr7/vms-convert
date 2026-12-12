package local

import (
	"path/filepath"
	"testing"
)

func TestResolverResolve(t *testing.T) {
	base := t.TempDir()
	resolver := NewResolver(base)

	resolved, err := resolver.Resolve("recordings/2026/03/07/recording_1.dav")
	if err != nil {
		t.Fatalf("Resolve() err=%v", err)
	}
	if resolved != filepath.Join(base, "recordings", "2026", "03", "07", "recording_1.dav") {
		t.Fatalf("resolved=%q", resolved)
	}
}

func TestResolverRejectsEscape(t *testing.T) {
	resolver := NewResolver("/data/media")
	if _, err := resolver.Resolve("../etc/passwd"); err == nil {
		t.Fatalf("expected error")
	}
}
