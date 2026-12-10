package rabbitmq

import (
	"encoding/json"
	"fmt"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
)

type payload struct {
	JobID           string `json:"job_id"`
	MediaType       string `json:"media_type"`
	MediaID         uint64 `json:"media_id"`
	SourceFilePath  string `json:"source_file_path"`
	TargetFilePath  string `json:"target_file_path"`
	SourceFrameRate string `json:"source_frame_rate,omitempty"`
	RequestedAt     string `json:"requested_at"`
}

func decodeJob(body []byte) (conversionjob.Job, error) {
	var payload payload
	if err := json.Unmarshal(body, &payload); err != nil {
		return conversionjob.Job{}, fmt.Errorf("unmarshal payload: %w", err)
	}

	requestedAt, err := time.Parse(time.RFC3339, payload.RequestedAt)
	if err != nil {
		return conversionjob.Job{}, fmt.Errorf("parse requested_at: %w", err)
	}

	mediaType, err := conversionjob.ParseMediaType(payload.MediaType)
	if err != nil {
		return conversionjob.Job{}, err
	}

	return conversionjob.New(
		payload.JobID,
		mediaType,
		payload.MediaID,
		payload.SourceFilePath,
		payload.TargetFilePath,
		payload.SourceFrameRate,
		requestedAt,
	)
}
