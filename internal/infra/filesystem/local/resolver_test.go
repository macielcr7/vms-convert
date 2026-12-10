package local

import "testing"

func TestResolverResolve(t *testing.T) {
	resolver := NewResolver("/data/media")

	resolved, err := resolver.Resolve("recordings/2026/03/07/recording_1.dav")
	if err != nil {
		t.Fatalf("Resolve() err=%v", err)
	}
	if resolved != "/data/media/recordings/2026/03/07/recording_1.dav" {
		t.Fatalf("resolved=%q", resolved)
	}
}

func TestResolverRejectsEscape(t *testing.T) {
	resolver := NewResolver("/data/media")
	if _, err := resolver.Resolve("../etc/passwd"); err == nil {
		t.Fatalf("expected error")
	}
}
