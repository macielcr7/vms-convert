package s3

import "testing"

func TestObjectKey(t *testing.T) {
	store := &Store{prefix: "media/prod"}
	got, err := store.objectKey("recordings/2026/03/09/recording_1.dav")
	if err != nil {
		t.Fatalf("objectKey() err=%v", err)
	}
	if want := "media/prod/recordings/2026/03/09/recording_1.dav"; got != want {
		t.Fatalf("objectKey()=%q want %q", got, want)
	}
}

func TestCleanRelativePathRejectsEscape(t *testing.T) {
	if _, err := cleanRelativePath("../escape"); err == nil {
		t.Fatalf("expected escape path to fail")
	}
}
