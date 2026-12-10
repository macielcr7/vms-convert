package media

import (
	"context"
	"testing"
)

type fileStoreStub struct {
	exists map[string]bool
}

func (s *fileStoreStub) Exists(context.Context, string) (bool, error) {
	return s.exists["recordings/2026/03/14/camera_42.dav"], nil
}

func (s *fileStoreStub) Delete(context.Context, string) error {
	delete(s.exists, "recordings/2026/03/14/camera_42.dav")
	return nil
}

func (s *fileStoreStub) Copy(_ context.Context, source, target string) error {
	s.exists[target] = s.exists[source]
	return nil
}

func TestFileStore_InterfaceContract(t *testing.T) {
	var store FileStore = &fileStoreStub{
		exists: map[string]bool{"recordings/2026/03/14/camera_42.dav": true},
	}

	ok, err := store.Exists(context.Background(), "recordings/2026/03/14/camera_42.dav")
	if err != nil {
		t.Fatalf("Exists error: %v", err)
	}
	if !ok {
		t.Fatalf("expected file to exist")
	}

	if err := store.Delete(context.Background(), "recordings/2026/03/14/camera_42.dav"); err != nil {
		t.Fatalf("Delete error: %v", err)
	}
}
