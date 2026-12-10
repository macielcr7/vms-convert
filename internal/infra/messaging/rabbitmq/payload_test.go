package rabbitmq

import "testing"

func TestDecodeJob(t *testing.T) {
	body := []byte(`{
		"job_id":"job-1",
		"media_type":"recording",
		"media_id":15,
		"source_file_path":"recordings/2026/03/07/recording_15.dav",
		"target_file_path":"recordings/2026/03/07/recording_15.mp4",
		"requested_at":"2026-03-07T12:00:00Z"
	}`)

	job, err := decodeJob(body)
	if err != nil {
		t.Fatalf("decodeJob() err=%v", err)
	}
	if job.MediaID != 15 {
		t.Fatalf("MediaID=%d", job.MediaID)
	}
}

func TestDecodeJob_InvalidJSON(t *testing.T) {
	if _, err := decodeJob([]byte(`{`)); err == nil {
		t.Fatalf("expected error")
	}
}
