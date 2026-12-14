package conversion

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

func TestRecordingDurationMismatchKeepsBothArtifactsAcrossRedelivery(t *testing.T) {
	for _, tc := range []struct {
		name              string
		legacy            bool
		alertFailure      bool
		measured, planned time.Duration
	}{
		{name: "new generation"},
		{name: "MP4 matches plan only", measured: 15 * time.Second, planned: 9 * time.Second},
		{name: "MP4 matches shortened capture only", measured: 9 * time.Second, planned: 15 * time.Second},
		{name: "existing legacy artifact", legacy: true},
		{name: "alert temporarily unavailable", alertFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := newJob(t)
			target := generationTarget(job.TargetFilePath, 1)
			files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true, job.TargetFilePath: tc.legacy}}
			row := mediarepo.Record{MediaType: job.MediaType, MediaID: job.MediaID, SourceFilePath: job.SourceFilePath,
				CaptureCompleted: true, RecordingWindow: 15 * time.Second, ConversionStatus: mediarepo.ConversionStatusQueued}
			if tc.measured > 0 {
				row.CaptureDuration = tc.measured
				row.RecordingWindow = tc.planned
			}
			repo := &fakeRepository{records: []mediarepo.Record{row}}
			repo.afterMarkCompleted = func(input mediarepo.MarkCompletedInput) {
				if input.Result.TargetFilePath != target || input.OriginalDeleted || input.ExpectedGeneration != 1 {
					t.Fatalf("unexpected completed generation: %+v", input)
				}
				row.ConversionStatus = mediarepo.ConversionStatusCompleted
				row.ConversionGeneration = input.ExpectedGeneration
				row.TargetFilePath = input.Result.TargetFilePath
				repo.records = append(repo.records, row)
			}
			short := newResult(t)
			short.DurationSeconds = 9.04
			remux := &fakeRemuxer{fileStore: files, result: short, inspectResult: short}
			alerts := &fakeAlertRepository{}
			if tc.alertFailure {
				alerts.err = errors.New("alert unavailable")
			}
			worker := ProcessJob{MediaRepository: repo, AlertRepository: alerts, FileStore: files, Remuxer: remux}
			for attempt := 0; attempt < 2; attempt++ {
				out, err := worker.Execute(context.Background(), ProcessJobInput{Job: job})
				if attempt == 0 && tc.alertFailure {
					if !errors.Is(err, ErrCompletionFinalizationPending) || out.Outcome != "" {
						t.Fatalf("failed to persist alert, outcome=%q err=%v", out.Outcome, err)
					}
				} else if err != nil || out.Outcome != ProcessOutcomeRepairRequired {
					t.Fatalf("attempt %d outcome=%q err=%v", attempt, out.Outcome, err)
				}
				if got := alerts.input; got == nil || got.AlertType != "STORAGE_WARNING" || got.Source != "vms-convert" ||
					got.ResourceType != "recording" || got.ResourceID != job.MediaID || !strings.Contains(got.Message, "generation 1") ||
					!strings.Contains(got.Message, "recording duration mismatch") || !strings.Contains(got.Message, "9.040s") || !strings.Contains(got.Message, "15.000s") {
					t.Fatalf("wrong alert: %+v", got)
				}
				if !files.exists[job.SourceFilePath] || !files.exists[target] || len(files.deleted) != 0 ||
					!slices.Equal(repo.callOrder, []string{"mark_converting", "mark_completed"}) {
					t.Fatalf("files=%v deleted=%v writes=%v", files.exists, files.deleted, repo.callOrder)
				}
				if (remux.input != nil) != (attempt == 0 && !tc.legacy) {
					t.Fatalf("unexpected remux on attempt %d: %+v", attempt, remux.input)
				}
				if attempt == 1 && !slices.Equal(remux.inspectPaths, []string{target}) {
					t.Fatalf("redelivery inspected %v, want only %s", remux.inspectPaths, target)
				}
				remux.input, remux.inspectPaths = nil, nil
				alerts.input, alerts.err = nil, nil
			}
		})
	}
}

func TestLostCompletionReplyUsesCurrentRecordingWindow(t *testing.T) {
	job := newJob(t)
	target := generationTarget(job.TargetFilePath, 4)
	repo := &fakeRepository{records: []mediarepo.Record{{
		MediaType: job.MediaType, CaptureCompleted: true, RecordingWindow: 15 * time.Second,
		ConversionStatus: mediarepo.ConversionStatusCompleted, ConversionGeneration: 4,
		SourceFilePath: job.SourceFilePath, TargetFilePath: target,
	}}}
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true, target: true}}
	remux := &fakeRemuxer{inspectResult: newResult(t)}
	alerts := &fakeAlertRepository{}
	worker := ProcessJob{MediaRepository: repo, AlertRepository: alerts, FileStore: files, Remuxer: remux}
	generation := uint64(4)
	out, err := worker.HandleFailure(context.Background(), ProcessJobInput{Job: job, LeaseGeneration: &generation}, errors.New("completion reply lost"))
	if err != nil || out.Outcome != ProcessOutcomeRepairRequired || alerts.input == nil || alerts.input.AlertType != "STORAGE_WARNING" ||
		len(files.deleted) != 0 || len(repo.callOrder) != 0 || !slices.Equal(remux.inspectPaths, []string{target}) {
		t.Fatalf("outcome=%q err=%v alert=%+v deletes=%v writes=%v", out.Outcome, err, alerts.input, files.deleted, repo.callOrder)
	}
}

func TestDurationGuardAllowsNormalRecordingAndPartialReplay(t *testing.T) {
	for _, kind := range []conversionjob.MediaType{conversionjob.MediaTypeRecording, conversionjob.MediaTypeReplay} {
		t.Run(string(kind), func(t *testing.T) {
			job := newJob(t)
			job.MediaType = kind
			window := 15 * time.Second
			result := newResult(t)
			result.DurationSeconds = 15.48
			if kind == conversionjob.MediaTypeReplay {
				window = 0
				result.DurationSeconds = 1
			}
			repo := &fakeRepository{records: []mediarepo.Record{{MediaType: kind, CaptureCompleted: true,
				RecordingWindow: window, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued}}}
			files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true}}
			worker := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: &fakeRemuxer{result: result, fileStore: files}}
			out, err := worker.Execute(context.Background(), ProcessJobInput{Job: job})
			if err != nil || out.Outcome != ProcessOutcomeConverted || repo.markOriginalDeletedInput == nil ||
				!slices.Equal(files.deleted, []string{job.SourceFilePath}) {
				t.Fatalf("outcome=%q err=%v writes=%v deletes=%v", out.Outcome, err, repo.callOrder, files.deleted)
			}
		})
	}
}
