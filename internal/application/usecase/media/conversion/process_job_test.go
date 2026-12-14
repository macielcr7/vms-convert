package conversion

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	systemrepo "github.com/macielcr7/vms-convert/internal/domain/repository/system"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time {
	return c.now
}

type fakeRepository struct {
	records                  []mediarepo.Record
	getErr                   error
	getCalls                 int
	markConvertingInputs     []mediarepo.MarkConvertingInput
	markConvertingErrs       []error
	markCompletedInputs      []mediarepo.MarkCompletedInput
	markCompletedErr         error
	afterMarkCompleted       func(mediarepo.MarkCompletedInput)
	markOriginalDeletedInput *mediarepo.MarkOriginalDeletedInput
	markOriginalDeletedErr   error
	markFailedInput          *mediarepo.MarkFailedInput
	markFailedErr            error
	callOrder                []string
}

func (f *fakeRepository) Get(_ context.Context, _ conversionjob.MediaType, _ uint64) (mediarepo.Record, error) {
	if f.getErr != nil {
		return mediarepo.Record{}, f.getErr
	}
	if len(f.records) == 0 {
		return mediarepo.Record{}, nil
	}
	index := f.getCalls
	if index >= len(f.records) {
		index = len(f.records) - 1
	}
	f.getCalls++
	return f.records[index], nil
}

func (f *fakeRepository) MarkConverting(_ context.Context, input mediarepo.MarkConvertingInput) error {
	f.callOrder = append(f.callOrder, "mark_converting")
	f.markConvertingInputs = append(f.markConvertingInputs, input)
	if len(f.markConvertingErrs) == 0 {
		return nil
	}
	err := f.markConvertingErrs[0]
	f.markConvertingErrs = f.markConvertingErrs[1:]
	return err
}

func (f *fakeRepository) MarkCompleted(_ context.Context, input mediarepo.MarkCompletedInput) error {
	f.callOrder = append(f.callOrder, "mark_completed")
	f.markCompletedInputs = append(f.markCompletedInputs, input)
	if f.markCompletedErr == nil && f.afterMarkCompleted != nil {
		f.afterMarkCompleted(input)
	}
	return f.markCompletedErr
}

func (f *fakeRepository) MarkOriginalDeleted(_ context.Context, input mediarepo.MarkOriginalDeletedInput) error {
	f.callOrder = append(f.callOrder, "mark_original_deleted")
	f.markOriginalDeletedInput = &input
	return f.markOriginalDeletedErr
}

func (f *fakeRepository) MarkFailed(_ context.Context, input mediarepo.MarkFailedInput) error {
	f.callOrder = append(f.callOrder, "mark_failed")
	f.markFailedInput = &input
	return f.markFailedErr
}

type fakeRemuxer struct {
	input           *mediasvc.RemuxInput
	inspectPaths    []string
	result          conversionresult.Result
	err             error
	inspectResult   conversionresult.Result
	inspectErr      error
	keepInspectPath bool
	fileStore       *fakeFileStore
}

func (f *fakeRemuxer) Remux(_ context.Context, input mediasvc.RemuxInput) (conversionresult.Result, error) {
	f.input = &input
	result := f.result
	if result.TargetFilePath != "" {
		result.TargetFilePath = input.TargetFilePath
	}
	if f.err == nil && f.fileStore != nil {
		if f.fileStore.exists == nil {
			f.fileStore.exists = make(map[string]bool)
		}
		f.fileStore.exists[input.TargetFilePath] = true
	}
	return result, f.err
}

func (f *fakeRemuxer) Inspect(_ context.Context, targetFilePath string) (conversionresult.Result, error) {
	f.inspectPaths = append(f.inspectPaths, targetFilePath)
	result := f.inspectResult
	if result.TargetFilePath != "" && !f.keepInspectPath {
		result.TargetFilePath = targetFilePath
	}
	return result, f.inspectErr
}

type fakeFileStore struct {
	exists    map[string]bool
	existsErr map[string]error
	checked   []string
	deleteErr error
	deleted   []string
	copied    []string
}

type fakeAlertRepository struct {
	input        *systemrepo.UpsertAlertInput
	err          error
	openRepair   bool
	repairErr    error
	repairChecks int
	repairType   string
	repairID     uint64
}

func (f *fakeAlertRepository) HasOpenRepair(_ context.Context, kind string, id uint64) (bool, error) {
	f.repairChecks++
	f.repairType, f.repairID = kind, id
	return f.openRepair, f.repairErr
}

func (f *fakeAlertRepository) Upsert(_ context.Context, input systemrepo.UpsertAlertInput) error {
	f.input = &input
	return f.err
}

func (f *fakeFileStore) Exists(_ context.Context, relativePath string) (bool, error) {
	f.checked = append(f.checked, relativePath)
	return f.exists[relativePath], f.existsErr[relativePath]
}

func (f *fakeFileStore) Delete(_ context.Context, relativePath string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.deleted = append(f.deleted, relativePath)
	if f.exists != nil {
		delete(f.exists, relativePath)
	}
	return nil
}

func (f *fakeFileStore) Copy(_ context.Context, sourcePath, targetPath string) error {
	if f.exists == nil {
		f.exists = make(map[string]bool)
	}
	f.copied = append(f.copied, sourcePath)
	f.exists[targetPath] = f.exists[sourcePath]
	return nil
}

type generationRepo struct {
	mediarepo.Repository
	record    mediarepo.Record
	completed []mediarepo.MarkCompletedInput
}

func (r *generationRepo) Get(context.Context, conversionjob.MediaType, uint64) (mediarepo.Record, error) {
	return r.record, nil
}
func (r *generationRepo) MarkConverting(_ context.Context, input mediarepo.MarkConvertingInput) error {
	if input.ExpectedGeneration != r.record.ConversionGeneration || input.ExpectedStatus != r.record.ConversionStatus {
		return mediarepo.ErrConversionStateConflict
	}
	r.record.ConversionStatus = mediarepo.ConversionStatusConverting
	r.record.ConversionGeneration++
	r.record.ConversionStartedAt = &input.StartedAt
	return nil
}
func (r *generationRepo) MarkCompleted(_ context.Context, input mediarepo.MarkCompletedInput) error {
	r.completed = append(r.completed, input)
	if r.record.ConversionStatus != mediarepo.ConversionStatusConverting || input.ExpectedGeneration != r.record.ConversionGeneration {
		return mediarepo.ErrConversionStateConflict
	}
	r.record.ConversionStatus = mediarepo.ConversionStatusCompleted
	r.record.TargetFilePath = input.Result.TargetFilePath
	return nil
}

type losingRemuxer struct {
	repo   *generationRepo
	target string
}

func (r *losingRemuxer) Remux(_ context.Context, in mediasvc.RemuxInput) (conversionresult.Result, error) {
	r.target = in.TargetFilePath
	// The winner has already claimed a newer generation and persisted its MP4.
	r.repo.record.ConversionGeneration++
	r.repo.record.ConversionStatus = mediarepo.ConversionStatusCompleted
	r.repo.record.TargetFilePath = generationTarget(newJobPath, r.repo.record.ConversionGeneration)
	r.repo.record.OriginalDeleted = true
	return conversionresult.New(in.TargetFilePath, 11, 2)
}
func (r *losingRemuxer) Inspect(context.Context, string) (conversionresult.Result, error) {
	return conversionresult.Result{}, errors.New("unexpected inspect")
}

const newJobPath = "recordings/2026/03/07/recording_15.mp4"

func TestProcessJobStaleCompletionCannotReplaceWinningMP4(t *testing.T) {
	job := newJob(t)
	repo := &generationRepo{record: mediarepo.Record{MediaID: job.MediaID, CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued, ConversionGeneration: 8}}
	remux := &losingRemuxer{repo: repo}
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true}}
	out, err := (ProcessJob{MediaRepository: repo, Remuxer: remux, FileStore: files}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil || out.Outcome != ProcessOutcomeAlreadyCompleted {
		t.Fatalf("outcome=%v err=%v", out.Outcome, err)
	}
	if remux.target != generationTarget(job.TargetFilePath, 9) || repo.record.TargetFilePath != generationTarget(job.TargetFilePath, 10) {
		t.Fatalf("old target %q, winner %q", remux.target, repo.record.TargetFilePath)
	}
	if len(repo.completed) != 1 || repo.completed[0].ExpectedGeneration != 9 || len(files.deleted) != 0 {
		t.Fatalf("stale completion=%v deleted=%v", repo.completed, files.deleted)
	}
}

func TestProcessJobStaleFailureWithSameTimestampDoesNotTouchNewClaim(t *testing.T) {
	job := newJob(t)
	started := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	old := uint64(4)
	repo := &fakeRepository{records: []mediarepo.Record{{MediaID: job.MediaID, CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusConverting, ConversionStartedAt: &started, ConversionGeneration: 5}}}
	_, err := (ProcessJob{MediaRepository: repo, FileStore: &fakeFileStore{}}).HandleFailure(context.Background(), ProcessJobInput{Job: job, LeaseStartedAt: &started, LeaseGeneration: &old}, errors.New("old worker"))
	if err != nil || repo.markFailedInput != nil {
		t.Fatalf("old failure: err=%v mark=%+v", err, repo.markFailedInput)
	}
}

func newJob(t *testing.T) conversionjob.Job {
	t.Helper()

	job, err := conversionjob.New(
		"job-1",
		conversionjob.MediaTypeRecording,
		15,
		"recordings/2026/03/07/recording_15.dav",
		"recordings/2026/03/07/recording_15.mp4",
		"",
		time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatalf("conversionjob.New() err=%v", err)
	}
	return job
}

func newResult(t *testing.T) conversionresult.Result {
	t.Helper()

	result, err := conversionresult.New("recordings/2026/03/07/recording_15.mp4", 2048, 30)
	if err != nil {
		t.Fatalf("conversionresult.New() err=%v", err)
	}
	return result
}

func TestProcessJobExecute_AcknowledgesStaleJobsWithoutAccessingCapture(t *testing.T) {
	for _, status := range []mediarepo.ConversionStatus{
		mediarepo.ConversionStatusQueued,
		mediarepo.ConversionStatusConverting,
		mediarepo.ConversionStatusCompleted,
	} {
		t.Run(string(status), func(t *testing.T) {
			job := newJob(t)
			repo := &fakeRepository{records: []mediarepo.Record{{
				MediaType:        job.MediaType,
				MediaID:          job.MediaID,
				SourceFilePath:   job.SourceFilePath,
				TargetFilePath:   job.TargetFilePath,
				ConversionStatus: status,
			}}}
			fileStore := &fakeFileStore{exists: map[string]bool{
				job.SourceFilePath: true,
				job.TargetFilePath: true,
			}}
			remuxer := &fakeRemuxer{result: newResult(t), fileStore: fileStore}
			alerts := &fakeAlertRepository{}
			usecase := ProcessJob{MediaRepository: repo, Remuxer: remuxer, FileStore: fileStore, AlertRepository: alerts}
			input := ProcessJobInput{Job: job}

			output, err := usecase.Execute(context.Background(), input)
			if err != nil || output.Outcome != ProcessOutcomeCaptureNotCompleted {
				t.Fatalf("Execute() = %q, %v; want %q, nil", output.Outcome, err, ProcessOutcomeCaptureNotCompleted)
			}
			cause := errors.New("transient database error")
			if _, err := usecase.HandleFailure(context.Background(), input, cause); !errors.Is(err, cause) {
				t.Fatalf("HandleFailure() err=%v", err)
			}
			if len(repo.callOrder) != 0 || len(fileStore.checked) != 0 || len(fileStore.deleted) != 0 ||
				len(remuxer.inspectPaths) != 0 || remuxer.input != nil || alerts.input != nil {
				t.Fatal("capture job touched storage, conversion state or alerts before capture completed")
			}

			if status == mediarepo.ConversionStatusQueued {
				repo.records[0].CaptureCompleted = true
				delete(fileStore.exists, job.TargetFilePath)
				output, err = usecase.Execute(context.Background(), input)
				if err != nil || output.Outcome != ProcessOutcomeConverted || remuxer.input == nil {
					t.Fatalf("Execute() after capture completed = %q, %v; want remux and %q", output.Outcome, err, ProcessOutcomeConverted)
				}
			}
		})
	}
}

func TestProcessJobExecute_SkipsCompleted(t *testing.T) {
	job := newJob(t)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusCompleted,
			OriginalDeleted:  true,
		}},
	}
	remuxer := &fakeRemuxer{}
	files := &fakeFileStore{}

	usecase := ProcessJob{
		MediaRepository: repo,
		Remuxer:         remuxer,
		FileStore:       files,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 30, 0, 0, time.UTC)},
	}

	output, err := usecase.Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeAlreadyCompleted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeAlreadyCompleted)
	}
	if remuxer.input != nil {
		t.Fatalf("expected remuxer not to run")
	}
	if repo.markOriginalDeletedInput != nil || len(files.checked) != 0 || len(remuxer.inspectPaths) != 0 {
		t.Fatalf("expected cleanup not to run for already deleted original")
	}
}

func TestProcessJobExecute_ResumesCompletedCleanup(t *testing.T) {
	job := newJob(t)
	generation := uint64(4)
	winner := generationTarget(job.TargetFilePath, generation)
	remuxer := &fakeRemuxer{inspectResult: newResult(t)}
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:            job.MediaType,
			MediaID:              job.MediaID,
			SourceFilePath:       job.SourceFilePath,
			TargetFilePath:       winner,
			ConversionGeneration: generation,
			CaptureCompleted:     true,
			ConversionStatus:     mediarepo.ConversionStatusCompleted,
		}},
	}
	fileStore := &fakeFileStore{
		exists: map[string]bool{
			job.SourceFilePath: true,
			winner:             true,
		},
	}

	output, err := (ProcessJob{
		AlertRepository: &fakeAlertRepository{},
		MediaRepository: repo,
		Remuxer:         remuxer,
		FileStore:       fileStore,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 30, 0, 0, time.UTC)},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeAlreadyCompleted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeAlreadyCompleted)
	}
	if applied := repo.markOriginalDeletedInput; applied == nil || applied.ExpectedGeneration != generation {
		t.Fatalf("expected original_deleted update on generation %d, got %+v", generation, applied)
	}
	if remuxer.input != nil || !slices.Equal(remuxer.inspectPaths, []string{winner}) {
		t.Fatalf("expected inspection of the stored winner, got %v, remux=%+v", remuxer.inspectPaths, remuxer.input)
	}
	if len(fileStore.deleted) != 1 || fileStore.deleted[0] != job.SourceFilePath {
		t.Fatalf("unexpected deleted files: %+v", fileStore.deleted)
	}
}

func TestProcessJobExecute_Converts(t *testing.T) {
	job := newJob(t)
	result := newResult(t)
	now := time.Date(2026, 3, 7, 12, 30, 0, 0, time.UTC)

	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusPending,
		}},
	}
	fileStore := &fakeFileStore{
		exists: map[string]bool{
			job.SourceFilePath: true,
		},
	}

	remuxer := &fakeRemuxer{result: result, fileStore: fileStore}

	usecase := ProcessJob{
		MediaRepository: repo,
		Remuxer:         remuxer,
		FileStore:       fileStore,
		Clock:           fixedClock{now: now},
	}

	output, err := usecase.Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeConverted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeConverted)
	}
	if output.Result == nil {
		t.Fatalf("expected result")
	}
	if len(remuxer.inspectPaths) != 0 {
		t.Fatalf("fresh remux was inspected again: %v", remuxer.inspectPaths)
	}
	if len(repo.markConvertingInputs) != 1 {
		t.Fatalf("markConvertingCalls=%d want=1", len(repo.markConvertingInputs))
	}
	if repo.markConvertingInputs[0].ExpectedStatus != mediarepo.ConversionStatusPending {
		t.Fatalf("ExpectedStatus=%q want=%q", repo.markConvertingInputs[0].ExpectedStatus, mediarepo.ConversionStatusPending)
	}
	if len(repo.markCompletedInputs) != 1 {
		t.Fatalf("markCompletedCalls=%d want=1", len(repo.markCompletedInputs))
	}
	if repo.markCompletedInputs[0].CompletedAt != now {
		t.Fatalf("CompletedAt=%s want=%s", repo.markCompletedInputs[0].CompletedAt, now)
	}
	if repo.markCompletedInputs[0].OriginalDeleted {
		t.Fatalf("expected MarkCompleted OriginalDeleted=false before cleanup")
	}
	if repo.markOriginalDeletedInput == nil {
		t.Fatalf("expected original_deleted update")
	}
	if remuxer.input == nil || remuxer.input.SourceFilePath != job.SourceFilePath {
		t.Fatalf("unexpected remux input: %+v", remuxer.input)
	}
	if len(fileStore.deleted) != 1 || fileStore.deleted[0] != job.SourceFilePath {
		t.Fatalf("unexpected deleted files: %+v", fileStore.deleted)
	}
	if got, want := repo.callOrder, []string{"mark_converting", "mark_completed", "mark_original_deleted"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("callOrder=%v want=%v", got, want)
	}
}

func TestProcessJobExecute_ClaimsRequeuedRecordingWithPreviousStartTime(t *testing.T) {
	job := newJob(t)
	previousStart := time.Date(2026, 3, 7, 11, 0, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:            job.MediaType,
			MediaID:              job.MediaID,
			SourceFilePath:       job.SourceFilePath,
			CaptureCompleted:     true,
			ConversionStatus:     mediarepo.ConversionStatusQueued,
			ConversionStartedAt:  &previousStart,
			ConversionGeneration: 3,
		}},
	}
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true}}
	output, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{result: newResult(t), fileStore: files},
		FileStore:       files,
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil || output.Outcome != ProcessOutcomeConverted {
		t.Fatalf("Execute() outcome=%q err=%v", output.Outcome, err)
	}
	if len(repo.markConvertingInputs) != 1 {
		t.Fatalf("markConvertingCalls=%d want=1", len(repo.markConvertingInputs))
	}
	claim := repo.markConvertingInputs[0]
	if claim.ExpectedStatus != mediarepo.ConversionStatusQueued || claim.ExpectedGeneration != 3 || claim.ExpectedStartedAt != nil {
		t.Fatalf("unexpected claim for requeued recording: %+v", claim)
	}
}

func TestProcessJobExecute_RemuxFailureMarksFailed(t *testing.T) {
	job := newJob(t)
	remuxErr := fmt.Errorf("ffmpeg failed: %w", mediasvc.ErrInvalidArtifact)
	now := time.Date(2026, 3, 7, 12, 45, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusQueued,
		}},
	}
	remuxer := &fakeRemuxer{err: remuxErr}
	alerts := &fakeAlertRepository{}

	usecase := ProcessJob{
		MediaRepository: repo,
		AlertRepository: alerts,
		Remuxer:         remuxer,
		FileStore:       &fakeFileStore{},
		Clock:           fixedClock{now: now},
	}

	output, err := usecase.Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if output.Outcome != ProcessOutcomeFailed {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeFailed)
	}
	if repo.markFailedInput == nil {
		t.Fatalf("expected mark failed input")
	}
	if repo.markFailedInput.ErrorMessage != remuxErr.Error() {
		t.Fatalf("ErrorMessage=%q want=%q", repo.markFailedInput.ErrorMessage, remuxErr.Error())
	}
	if repo.markFailedInput.ExpectedStatus != mediarepo.ConversionStatusConverting {
		t.Fatalf("ExpectedStatus=%q want=%q", repo.markFailedInput.ExpectedStatus, mediarepo.ConversionStatusConverting)
	}
	if repo.markFailedInput.ExpectedStartedAt == nil || !repo.markFailedInput.ExpectedStartedAt.Equal(now) {
		t.Fatalf("ExpectedStartedAt=%v want=%v", repo.markFailedInput.ExpectedStartedAt, now)
	}
	if alerts.input == nil {
		t.Fatalf("expected alert to be emitted")
	}
}

func TestProcessJobExecute_RemuxFailureConflictReturnsCurrentCompletedState(t *testing.T) {
	job := newJob(t)
	remuxErr := fmt.Errorf("ffmpeg failed: %w", mediasvc.ErrInvalidArtifact)
	now := time.Date(2026, 3, 7, 12, 45, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{
			{
				MediaType:        job.MediaType,
				MediaID:          job.MediaID,
				SourceFilePath:   job.SourceFilePath,
				TargetFilePath:   job.TargetFilePath,
				CaptureCompleted: true,
				ConversionStatus: mediarepo.ConversionStatusQueued,
			},
			{
				MediaType:        job.MediaType,
				MediaID:          job.MediaID,
				SourceFilePath:   job.SourceFilePath,
				TargetFilePath:   job.TargetFilePath,
				CaptureCompleted: true,
				ConversionStatus: mediarepo.ConversionStatusCompleted,
				OriginalDeleted:  true,
			},
		},
		markFailedErr: mediarepo.ErrConversionStateConflict,
	}

	output, err := (ProcessJob{
		MediaRepository: repo,
		AlertRepository: &fakeAlertRepository{},
		Remuxer:         &fakeRemuxer{err: remuxErr},
		FileStore:       &fakeFileStore{},
		Clock:           fixedClock{now: now},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeAlreadyCompleted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeAlreadyCompleted)
	}
}

func TestProcessJobExecute_PathMismatch(t *testing.T) {
	job := newJob(t)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   "other/file.dav",
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusPending,
		}},
	}

	usecase := ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{},
		FileStore:       &fakeFileStore{},
	}

	_, err := usecase.Execute(context.Background(), ProcessJobInput{Job: job})
	if !errors.Is(err, ErrSourcePathMismatch) {
		t.Fatalf("expected ErrSourcePathMismatch, got %v", err)
	}
}

func TestProcessJobExecute_ReconcilesExistingTarget(t *testing.T) {
	job := newJob(t)
	result := newResult(t)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusPending,
		}},
	}
	remuxer := &fakeRemuxer{inspectResult: result}
	fileStore := &fakeFileStore{
		exists: map[string]bool{
			job.TargetFilePath: true,
		},
	}

	usecase := ProcessJob{
		MediaRepository: repo,
		Remuxer:         remuxer,
		FileStore:       fileStore,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 13, 0, 0, 0, time.UTC)},
	}

	output, err := usecase.Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeConverted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeConverted)
	}
	if remuxer.input != nil {
		t.Fatalf("expected remux not to run")
	}
	if len(repo.markConvertingInputs) != 1 {
		t.Fatalf("expected target recovery to acquire a claim")
	}
	if len(repo.markCompletedInputs) != 1 {
		t.Fatalf("expected mark completed input")
	}
	published := generationTarget(job.TargetFilePath, 1)
	if got := repo.markCompletedInputs[0].Result.TargetFilePath; got != published {
		t.Fatalf("legacy output path=%q", got)
	}
	if !slices.Equal(remuxer.inspectPaths, []string{job.TargetFilePath, published}) {
		t.Fatalf("inspected=%v", remuxer.inspectPaths)
	}
	if !slices.Equal(fileStore.copied, []string{job.TargetFilePath}) {
		t.Fatalf("copied=%v", fileStore.copied)
	}
}

func TestProcessJobExecute_DeleteSourceFailureReturnsCompletionPending(t *testing.T) {
	job := newJob(t)
	result := newResult(t)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusPending,
		}},
	}
	fileStore := &fakeFileStore{
		exists: map[string]bool{
			job.SourceFilePath: true,
		},
		deleteErr: errors.New("remove failed"),
	}

	remuxer := &fakeRemuxer{result: result, fileStore: fileStore}

	_, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         remuxer,
		FileStore:       fileStore,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 14, 0, 0, 0, time.UTC)},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if !errors.Is(err, ErrCompletionFinalizationPending) {
		t.Fatalf("expected ErrCompletionFinalizationPending, got %v", err)
	}
	if len(repo.markCompletedInputs) != 1 {
		t.Fatalf("expected mark completed to run before cleanup failure")
	}
	if repo.markOriginalDeletedInput != nil {
		t.Fatalf("expected original_deleted update not to run")
	}
}

func TestProcessJobExecute_SkipsFreshConvertingLease(t *testing.T) {
	job := newJob(t)
	startedAt := time.Date(2026, 3, 7, 12, 20, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:           job.MediaType,
			MediaID:             job.MediaID,
			SourceFilePath:      job.SourceFilePath,
			TargetFilePath:      job.TargetFilePath,
			CaptureCompleted:    true,
			ConversionStatus:    mediarepo.ConversionStatusConverting,
			ConversionStartedAt: &startedAt,
		}},
	}

	output, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{},
		FileStore:       &fakeFileStore{},
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 25, 0, 0, time.UTC)},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeAlreadyProcessing {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeAlreadyProcessing)
	}
	if len(repo.markConvertingInputs) != 0 {
		t.Fatalf("expected mark converting not to run")
	}
}

func TestProcessJobExecute_ReacquiresStaleConvertingLease(t *testing.T) {
	job := newJob(t)
	result := newResult(t)
	startedAt := time.Date(2026, 3, 7, 11, 0, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:           job.MediaType,
			MediaID:             job.MediaID,
			SourceFilePath:      job.SourceFilePath,
			TargetFilePath:      job.TargetFilePath,
			CaptureCompleted:    true,
			ConversionStatus:    mediarepo.ConversionStatusConverting,
			ConversionStartedAt: &startedAt,
		}},
	}
	fileStore := &fakeFileStore{
		exists: map[string]bool{
			job.SourceFilePath: true,
		},
	}

	output, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{result: result, fileStore: fileStore},
		FileStore:       fileStore,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 0, 0, 0, time.UTC)},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeConverted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeConverted)
	}
	if len(repo.markConvertingInputs) != 1 {
		t.Fatalf("markConvertingCalls=%d want=1", len(repo.markConvertingInputs))
	}
	if repo.markConvertingInputs[0].ExpectedStatus != mediarepo.ConversionStatusConverting {
		t.Fatalf("ExpectedStatus=%q want=%q", repo.markConvertingInputs[0].ExpectedStatus, mediarepo.ConversionStatusConverting)
	}
	if repo.markConvertingInputs[0].ExpectedStartedAt == nil || !repo.markConvertingInputs[0].ExpectedStartedAt.Equal(startedAt) {
		t.Fatalf("ExpectedStartedAt=%v want=%v", repo.markConvertingInputs[0].ExpectedStartedAt, startedAt)
	}
}

func TestProcessJobExecute_RetriesOwnedLeaseWithoutReacquiring(t *testing.T) {
	job := newJob(t)
	result := newResult(t)
	generation := uint64(7)
	leaseStartedAt := time.Date(2026, 3, 7, 12, 0, 1, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:            job.MediaType,
			MediaID:              job.MediaID,
			SourceFilePath:       job.SourceFilePath,
			TargetFilePath:       job.TargetFilePath,
			CaptureCompleted:     true,
			ConversionStatus:     mediarepo.ConversionStatusConverting,
			ConversionStartedAt:  &leaseStartedAt,
			ConversionGeneration: generation,
		}},
	}
	fileStore := &fakeFileStore{
		exists: map[string]bool{
			job.SourceFilePath: true,
		},
	}

	output, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{result: result, fileStore: fileStore},
		FileStore:       fileStore,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 0, 1, 600_000_000, time.UTC)},
	}).Execute(context.Background(), ProcessJobInput{
		Job:             job,
		LeaseStartedAt:  &leaseStartedAt,
		LeaseGeneration: &generation,
	})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeConverted {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeConverted)
	}
	if len(repo.markConvertingInputs) != 0 {
		t.Fatalf("expected owned lease retry not to reacquire converting state")
	}
}

func TestProcessJobExecute_RefreshesAfterStateConflict(t *testing.T) {
	job := newJob(t)
	startedAt := time.Date(2026, 3, 7, 12, 1, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{
			{
				MediaType:        job.MediaType,
				MediaID:          job.MediaID,
				SourceFilePath:   job.SourceFilePath,
				TargetFilePath:   job.TargetFilePath,
				CaptureCompleted: true,
				ConversionStatus: mediarepo.ConversionStatusPending,
			},
			{
				MediaType:           job.MediaType,
				MediaID:             job.MediaID,
				SourceFilePath:      job.SourceFilePath,
				TargetFilePath:      job.TargetFilePath,
				CaptureCompleted:    true,
				ConversionStatus:    mediarepo.ConversionStatusConverting,
				ConversionStartedAt: &startedAt,
			},
		},
		markConvertingErrs: []error{mediarepo.ErrConversionStateConflict},
	}

	output, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{},
		FileStore:       &fakeFileStore{},
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 2, 0, 0, time.UTC)},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeAlreadyProcessing {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeAlreadyProcessing)
	}
	if len(repo.markConvertingInputs) != 1 {
		t.Fatalf("markConvertingCalls=%d want=1", len(repo.markConvertingInputs))
	}
}

func TestProcessJobExecute_SkipsTerminalFailedState(t *testing.T) {
	job := newJob(t)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusFailed,
		}},
	}

	output, err := (ProcessJob{
		MediaRepository: repo,
		Remuxer:         &fakeRemuxer{},
		FileStore:       &fakeFileStore{},
	}).Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil {
		t.Fatalf("Execute() err=%v", err)
	}
	if output.Outcome != ProcessOutcomeAlreadyTerminal {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, ProcessOutcomeAlreadyTerminal)
	}
}

func TestProcessJobHandleFailure_EmitsAlert(t *testing.T) {
	job := newJob(t)
	generation := uint64(7)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:            job.MediaType,
			MediaID:              job.MediaID,
			SourceFilePath:       job.SourceFilePath,
			TargetFilePath:       job.TargetFilePath,
			CaptureCompleted:     true,
			ConversionStatus:     mediarepo.ConversionStatusConverting,
			ConversionGeneration: generation,
		}},
	}
	alerts := &fakeAlertRepository{}
	usecase := ProcessJob{
		MediaRepository: repo,
		AlertRepository: alerts,
	}

	_, err := usecase.HandleFailure(context.Background(), ProcessJobInput{Job: job, LeaseGeneration: &generation}, errors.New("database unavailable"))
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if repo.markFailedInput == nil {
		t.Fatalf("expected mark failed input")
	}
	if repo.markFailedInput.ExpectedStatus != mediarepo.ConversionStatusConverting {
		t.Fatalf("ExpectedStatus=%q want=%q", repo.markFailedInput.ExpectedStatus, mediarepo.ConversionStatusConverting)
	}
	if alerts.input == nil {
		t.Fatalf("expected alert to be emitted")
	}
}

func TestProcessJobHandleFailure_UsesOwnedLeaseCAS(t *testing.T) {
	job := newJob(t)
	generation := uint64(7)
	leaseStartedAt := time.Date(2026, 3, 7, 12, 20, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:            job.MediaType,
			MediaID:              job.MediaID,
			SourceFilePath:       job.SourceFilePath,
			TargetFilePath:       job.TargetFilePath,
			CaptureCompleted:     true,
			ConversionStatus:     mediarepo.ConversionStatusConverting,
			ConversionStartedAt:  &leaseStartedAt,
			ConversionGeneration: generation,
		}},
	}

	_, err := (ProcessJob{MediaRepository: repo, FileStore: &fakeFileStore{}}).HandleFailure(context.Background(), ProcessJobInput{
		Job:             job,
		LeaseStartedAt:  &leaseStartedAt,
		LeaseGeneration: &generation,
	}, errors.New("cleanup failed"))
	if err != nil {
		t.Fatalf("HandleFailure() err=%v", err)
	}
	if repo.markFailedInput == nil {
		t.Fatalf("expected mark failed input")
	}
	if repo.markFailedInput.ExpectedStatus != mediarepo.ConversionStatusConverting {
		t.Fatalf("ExpectedStatus=%q want=%q", repo.markFailedInput.ExpectedStatus, mediarepo.ConversionStatusConverting)
	}
	if repo.markFailedInput.ExpectedStartedAt == nil || !repo.markFailedInput.ExpectedStartedAt.Equal(leaseStartedAt) {
		t.Fatalf("ExpectedStartedAt=%v want=%v", repo.markFailedInput.ExpectedStartedAt, leaseStartedAt)
	}
}

func TestProcessJobHandleFailure_DoesNotDowngradeCompletedState(t *testing.T) {
	job := newJob(t)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:        job.MediaType,
			MediaID:          job.MediaID,
			SourceFilePath:   job.SourceFilePath,
			TargetFilePath:   job.TargetFilePath,
			CaptureCompleted: true,
			ConversionStatus: mediarepo.ConversionStatusCompleted,
			OriginalDeleted:  true,
		}},
	}

	generation := uint64(0)
	output, err := (ProcessJob{MediaRepository: repo}).HandleFailure(context.Background(), ProcessJobInput{Job: job, LeaseGeneration: &generation}, errors.New("cleanup failed"))
	if err != nil || output.Outcome != ProcessOutcomeAlreadyCompleted {
		t.Fatalf("HandleFailure() err=%v", err)
	}
	if repo.markFailedInput != nil {
		t.Fatalf("expected completed media not to be downgraded to failed")
	}
}

func TestProcessJobHandleFailure_SkipsAnotherWorkerFreshLease(t *testing.T) {
	job := newJob(t)
	currentLease := time.Date(2026, 3, 7, 12, 20, 0, 0, time.UTC)
	otherLease := time.Date(2026, 3, 7, 12, 10, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			MediaType:           job.MediaType,
			MediaID:             job.MediaID,
			SourceFilePath:      job.SourceFilePath,
			TargetFilePath:      job.TargetFilePath,
			CaptureCompleted:    true,
			ConversionStatus:    mediarepo.ConversionStatusConverting,
			ConversionStartedAt: &currentLease,
		}},
	}

	cause := errors.New("cleanup failed")
	_, err := (ProcessJob{
		MediaRepository: repo,
		Clock:           fixedClock{now: time.Date(2026, 3, 7, 12, 25, 0, 0, time.UTC)},
	}).HandleFailure(context.Background(), ProcessJobInput{
		Job:            job,
		LeaseStartedAt: &otherLease,
	}, cause)
	if !errors.Is(err, cause) {
		t.Fatalf("HandleFailure() err=%v", err)
	}
	if repo.markFailedInput != nil {
		t.Fatalf("expected foreign fresh lease not to be downgraded")
	}
}

func TestProcessJobHandleFailure_IgnoresConflictAfterConcurrentCompletion(t *testing.T) {
	job := newJob(t)
	leaseStartedAt := time.Date(2026, 3, 7, 12, 20, 0, 0, time.UTC)
	repo := &fakeRepository{
		records: []mediarepo.Record{
			{
				MediaType:           job.MediaType,
				MediaID:             job.MediaID,
				SourceFilePath:      job.SourceFilePath,
				TargetFilePath:      job.TargetFilePath,
				CaptureCompleted:    true,
				ConversionStatus:    mediarepo.ConversionStatusConverting,
				ConversionStartedAt: &leaseStartedAt,
			},
			{
				MediaType:        job.MediaType,
				MediaID:          job.MediaID,
				SourceFilePath:   job.SourceFilePath,
				TargetFilePath:   job.TargetFilePath,
				CaptureCompleted: true,
				ConversionStatus: mediarepo.ConversionStatusCompleted,
				OriginalDeleted:  true,
			},
		},
		markFailedErr: mediarepo.ErrConversionStateConflict,
	}

	generation := uint64(0)
	output, err := (ProcessJob{MediaRepository: repo}).HandleFailure(context.Background(), ProcessJobInput{
		Job:             job,
		LeaseStartedAt:  &leaseStartedAt,
		LeaseGeneration: &generation,
	}, errors.New("cleanup failed"))
	if err != nil || output.Outcome != ProcessOutcomeAlreadyCompleted {
		t.Fatalf("HandleFailure() err=%v", err)
	}
}

func TestProcessJobExecute_PreservesOriginalWhenCompletedArtifactNeedsAttention(t *testing.T) {
	job := newJob(t)
	const generation = 4
	winner := generationTarget(job.TargetFilePath, generation)
	invalid := fmt.Errorf("no video packets: %w", mediasvc.ErrInvalidArtifact)
	dependencyErr := errors.New("storage temporarily unavailable")
	tests := []struct {
		name            string
		path            string
		exists          bool
		existsErr       error
		inspectErr      error
		keepInspectPath bool
		alertErr        error
		noAlertRepo     bool
		alertType       string
		outcome         ProcessOutcome
	}{
		{name: "missing", path: winner, alertType: "MEDIA_MISSING", outcome: ProcessOutcomeRepairRequired},
		{name: "unset persisted path", alertType: "MEDIA_MISSING", outcome: ProcessOutcomeRepairRequired},
		{name: "invalid", path: winner, exists: true, inspectErr: invalid, alertType: "STORAGE_WARNING", outcome: ProcessOutcomeRepairRequired},
		{name: "inspection reported a different path", path: winner, exists: true, keepInspectPath: true, alertType: "STORAGE_WARNING", outcome: ProcessOutcomeRepairRequired},
		{name: "storage unavailable", path: winner, existsErr: dependencyErr},
		{name: "inspection interrupted", path: winner, exists: true, inspectErr: context.Canceled},
		{name: "alert not confirmed", path: winner, alertErr: dependencyErr, alertType: "MEDIA_MISSING"},
		{name: "alert repository unavailable", path: winner, noAlertRepo: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			repo := &fakeRepository{records: []mediarepo.Record{{
				CaptureCompleted:     true,
				SourceFilePath:       job.SourceFilePath,
				TargetFilePath:       test.path,
				ConversionStatus:     mediarepo.ConversionStatusCompleted,
				ConversionGeneration: generation,
			}}}
			files := &fakeFileStore{
				exists:    map[string]bool{job.SourceFilePath: true, job.TargetFilePath: true, winner: test.exists},
				existsErr: map[string]error{winner: test.existsErr},
			}
			remuxer := &fakeRemuxer{
				inspectResult: newResult(t), inspectErr: test.inspectErr, keepInspectPath: test.keepInspectPath,
			}
			alerts := &fakeAlertRepository{err: test.alertErr}
			processor := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: remuxer}
			if !test.noAlertRepo {
				processor.AlertRepository = alerts
			}

			output, err := processor.Execute(context.Background(), ProcessJobInput{Job: job})
			if test.outcome == "" {
				if !errors.Is(err, ErrCompletionFinalizationPending) || output.Outcome != "" {
					t.Fatalf("transient error=%v outcome=%q", err, output.Outcome)
				}
			} else if err != nil || output.Outcome != test.outcome {
				t.Fatalf("error=%v outcome=%q want=%q", err, output.Outcome, test.outcome)
			}
			if len(files.deleted) != 0 || repo.markOriginalDeletedInput != nil || repo.markFailedInput != nil || remuxer.input != nil {
				t.Fatalf("original=%+v failed=%+v deleted=%v remux=%+v", repo.markOriginalDeletedInput, repo.markFailedInput, files.deleted, remuxer.input)
			}
			if test.path == "" && len(files.checked) != 0 {
				t.Fatalf("unexpected fallback to a different path: %v", files.checked)
			}
			if test.alertType != "" {
				if got := alerts.input; got == nil || got.AlertType != test.alertType || got.ResourceType != "recording" || got.ResourceID != job.MediaID || got.Severity != systemrepo.AlertSeverityHigh {
					t.Fatalf("alert=%+v want=%s for recording %d", got, test.alertType, job.MediaID)
				}
			} else if alerts.input != nil {
				t.Fatalf("unexpected alert: %+v", alerts.input)
			}
		})
	}
}

func TestProcessJobExecute_MissingOutputAfterCommitPreservesOriginal(t *testing.T) {
	job := newJob(t)
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true}}
	repo := &fakeRepository{
		records: []mediarepo.Record{{
			CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued,
		}},
		afterMarkCompleted: func(input mediarepo.MarkCompletedInput) {
			if !files.exists[input.Result.TargetFilePath] {
				t.Fatalf("artifact was never present at commit: %q", input.Result.TargetFilePath)
			}
			delete(files.exists, input.Result.TargetFilePath)
		},
	}
	alerts := &fakeAlertRepository{}
	remuxer := &fakeRemuxer{result: newResult(t), fileStore: files}
	processor := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: remuxer, AlertRepository: alerts}

	output, err := processor.Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil || output.Outcome != ProcessOutcomeRepairRequired || alerts.input == nil || alerts.input.AlertType != "MEDIA_MISSING" {
		t.Fatalf("outcome=%q err=%v alert=%+v", output.Outcome, err, alerts.input)
	}
	if len(remuxer.inspectPaths) != 0 || len(files.deleted) != 0 || repo.markOriginalDeletedInput != nil || !files.exists[job.SourceFilePath] {
		t.Fatalf("inspect=%v deleted=%v flag=%+v present=%t", remuxer.inspectPaths, files.deleted, repo.markOriginalDeletedInput, files.exists[job.SourceFilePath])
	}
}

func TestProcessJobExecute_LostClaimInspectsWinningArtifactBeforeCleaning(t *testing.T) {
	job := newJob(t)
	winner := generationTarget(job.TargetFilePath, 10)
	repo := &fakeRepository{
		records: []mediarepo.Record{
			{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued, ConversionGeneration: 8},
			{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusCompleted, ConversionGeneration: 10, TargetFilePath: winner},
		},
		markCompletedErr: mediarepo.ErrConversionStateConflict,
	}
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true, winner: true}}
	remuxer := &fakeRemuxer{result: newResult(t), fileStore: files, inspectErr: mediasvc.ErrInvalidArtifact}
	alerts := &fakeAlertRepository{}
	processor := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: remuxer, AlertRepository: alerts}

	output, err := processor.Execute(context.Background(), ProcessJobInput{Job: job})
	if err != nil || output.Outcome != ProcessOutcomeRepairRequired || alerts.input == nil || alerts.input.AlertType != "STORAGE_WARNING" {
		t.Fatalf("outcome=%q err=%v alert=%+v", output.Outcome, err, alerts.input)
	}
	if !slices.Equal(remuxer.inspectPaths, []string{winner}) || repo.markOriginalDeletedInput != nil ||
		!slices.Equal(files.deleted, []string{generationTarget(job.TargetFilePath, 9)}) || !files.exists[winner] || !files.exists[job.SourceFilePath] {
		t.Fatalf("inspect=%v original_deleted=%+v deleted=%v", remuxer.inspectPaths, repo.markOriginalDeletedInput, files.deleted)
	}
}

func TestProcessJobHandleFailure_RecoversCleanupAfterLostCompletionReply(t *testing.T) {
	job := newJob(t)
	target := generationTarget(job.TargetFilePath, 1)
	commitErr := errors.New("completion reply lost")
	repo := &fakeRepository{
		records: []mediarepo.Record{
			{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued},
			{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusCompleted, ConversionGeneration: 1, TargetFilePath: target},
		},
		markCompletedErr: commitErr,
	}
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true}}
	remuxer := &fakeRemuxer{result: newResult(t), inspectResult: newResult(t), fileStore: files}
	processor := ProcessJob{MediaRepository: repo, AlertRepository: &fakeAlertRepository{}, FileStore: files, Remuxer: remuxer}

	_, err := processor.Execute(context.Background(), ProcessJobInput{Job: job})
	if !errors.Is(err, commitErr) || LeaseGenerationFromError(err) == nil {
		t.Fatalf("error=%v lease=%v", err, LeaseGenerationFromError(err))
	}
	if len(files.deleted) != 0 || !files.exists[job.SourceFilePath] {
		t.Fatalf("original was removed before the completion was rechecked: %v", files.deleted)
	}
	output, err := processor.HandleFailure(context.Background(), ProcessJobInput{Job: job, LeaseGeneration: LeaseGenerationFromError(err)}, err)
	if err != nil || output.Outcome != ProcessOutcomeAlreadyCompleted || repo.markFailedInput != nil || repo.markOriginalDeletedInput == nil ||
		!slices.Equal(files.deleted, []string{job.SourceFilePath}) || !slices.Equal(remuxer.inspectPaths, []string{target}) {
		t.Fatalf("error=%v failed=%+v original_deleted=%+v deleted=%v", err, repo.markFailedInput, repo.markOriginalDeletedInput, files.deleted)
	}
}

func TestProcessJobExecute_InvalidLegacyArtifactIsNotCopied(t *testing.T) {
	job := newJob(t)
	repo := &fakeRepository{records: []mediarepo.Record{{
		CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued,
	}}}
	files := &fakeFileStore{exists: map[string]bool{job.SourceFilePath: true, job.TargetFilePath: true}}
	remuxer := &fakeRemuxer{result: newResult(t), fileStore: files, inspectErr: mediasvc.ErrInvalidArtifact}
	processor := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: remuxer}

	output, err := processor.Execute(context.Background(), ProcessJobInput{Job: job})
	published := generationTarget(job.TargetFilePath, 1)
	if err != nil || output.Outcome != ProcessOutcomeConverted || output.Result == nil || output.Result.TargetFilePath != published {
		t.Fatalf("outcome=%q result=%+v err=%v", output.Outcome, output.Result, err)
	}
	if len(files.copied) != 0 || !slices.Equal(remuxer.inspectPaths, []string{job.TargetFilePath}) || remuxer.input == nil || remuxer.input.TargetFilePath != published {
		t.Fatalf("copies=%v inspection=%v remux=%+v", files.copied, remuxer.inspectPaths, remuxer.input)
	}
}

func TestProcessJobExecute_RetriesTransientLegacyInspectionUnderSameClaim(t *testing.T) {
	job := newJob(t)
	repo := &fakeRepository{records: []mediarepo.Record{
		{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusQueued},
		{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionStatus: mediarepo.ConversionStatusConverting, ConversionGeneration: 1},
	}}
	files := &fakeFileStore{exists: map[string]bool{job.TargetFilePath: true}}
	probeErr := errors.New("temporary download error")
	remuxer := &fakeRemuxer{inspectErr: probeErr, inspectResult: newResult(t)}
	processor := ProcessJob{MediaRepository: repo, FileStore: files, Remuxer: remuxer}

	_, err := processor.Execute(context.Background(), ProcessJobInput{Job: job})
	if !errors.Is(err, probeErr) || len(files.copied) != 0 || remuxer.input != nil {
		t.Fatalf("err=%v copies=%v remux=%+v", err, files.copied, remuxer.input)
	}
	generation, startedAt := LeaseGenerationFromError(err), LeaseStartedAtFromError(err)
	if generation == nil || *generation != 1 || startedAt == nil {
		t.Fatalf("retry lost lease: generation=%v started=%v", generation, startedAt)
	}

	remuxer.inspectErr = nil
	output, err := processor.Execute(context.Background(), ProcessJobInput{Job: job, LeaseGeneration: generation, LeaseStartedAt: startedAt})
	if err != nil || output.Outcome != ProcessOutcomeConverted || len(repo.markConvertingInputs) != 1 ||
		remuxer.input != nil || !slices.Equal(files.copied, []string{job.TargetFilePath}) {
		t.Fatalf("outcome=%q err=%v claims=%v remux=%+v copies=%v", output.Outcome, err, repo.markConvertingInputs, remuxer.input, files.copied)
	}
}
