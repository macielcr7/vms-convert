package conversion

import (
	"context"
	"errors"
	"slices"
	"testing"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

func TestCompletedRedeliveryHonorsRepairUntilResolutionAndFreshInspection(t *testing.T) {
	for _, kind := range []conversionjob.MediaType{conversionjob.MediaTypeRecording, conversionjob.MediaTypeReplay} {
		t.Run(string(kind), func(t *testing.T) {
			job := newJob(t)
			job.MediaType = kind
			winner := generationTarget(job.TargetFilePath, 5)
			repo := &fakeRepository{records: []mediarepo.Record{{
				MediaType: kind, MediaID: job.MediaID, CaptureCompleted: true,
				SourceFilePath: job.SourceFilePath, TargetFilePath: winner,
				ConversionStatus: mediarepo.ConversionStatusCompleted, ConversionGeneration: 5,
			}}}
			files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true, winner: true}}
			remux := &fakeRemuxer{inspectResult: newResult(t)}
			alerts := &fakeAlertRepository{openRepair: true}
			worker := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: remux, AlertRepository: alerts}
			run := func() (ProcessJobOutput, error) {
				t.Helper()
				return worker.Execute(context.Background(), ProcessJobInput{Job: job})
			}
			checkHeld := func() {
				t.Helper()
				if !files.exists[job.SourceFilePath] || !files.exists[winner] || len(files.deleted) != 0 ||
					len(repo.callOrder) != 0 || remux.input != nil {
					t.Fatalf("files=%v deletes=%v writes=%v remux=%v", files.exists, files.deleted, repo.callOrder, remux.input)
				}
			}

			// The operator has replaced the MP4 but has not released the hold.
			out, err := run()
			if err != nil || out.Outcome != ProcessOutcomeRepairRequired || alerts.input != nil ||
				alerts.repairChecks != 1 || alerts.repairType != string(kind) || alerts.repairID != job.MediaID {
				t.Fatalf("outcome=%q err=%v alerts=%+v", out.Outcome, err, alerts)
			}
			checkHeld()

			alerts.openRepair = false
			alerts.repairErr = errors.New("repair query unavailable")
			out, err = run()
			if !errors.Is(err, ErrCompletionFinalizationPending) || out.Outcome != "" || alerts.input != nil {
				t.Fatalf("query failed: outcome=%q err=%v alerts=%+v", out.Outcome, err, alerts)
			}
			checkHeld()
			worker.AlertRepository = nil
			if _, err := run(); !errors.Is(err, ErrCompletionFinalizationPending) {
				t.Fatalf("missing repository err=%v", err)
			}
			checkHeld()

			// Resolution alone is insufficient when the MP4 was damaged meanwhile.
			worker.AlertRepository, alerts.repairErr = alerts, nil
			remux.inspectErr = mediasvc.ErrInvalidArtifact
			out, err = run()
			if err != nil || out.Outcome != ProcessOutcomeRepairRequired || alerts.input == nil ||
				alerts.input.AlertType != "STORAGE_WARNING" {
				t.Fatalf("invalid replacement: outcome=%q err=%v alert=%+v", out.Outcome, err, alerts.input)
			}
			checkHeld()

			alerts.input, remux.inspectErr, remux.inspectPaths = nil, nil, nil
			out, err = run()
			if err != nil || out.Outcome != ProcessOutcomeAlreadyCompleted || alerts.input != nil ||
				!slices.Equal(remux.inspectPaths, []string{winner}) || !slices.Equal(files.deleted, []string{job.SourceFilePath}) ||
				!slices.Equal(repo.callOrder, []string{"mark_original_deleted"}) || repo.markOriginalDeletedInput.ExpectedGeneration != 5 {
				t.Fatalf("released: outcome=%q err=%v inspect=%v deletes=%v writes=%v", out.Outcome, err, remux.inspectPaths, files.deleted, repo.callOrder)
			}
		})
	}
}
