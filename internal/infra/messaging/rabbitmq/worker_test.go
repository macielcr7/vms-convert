package rabbitmq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeProcessor struct {
	output           usecaseconversion.ProcessJobOutput
	err              error
	calls            int
	handleFailureErr error
	failureInput     *usecaseconversion.ProcessJobInput
	failureCause     error
	executeCID       string
}

type leaseError struct {
	err             error
	leaseStartedAt  *time.Time
	leaseGeneration *uint64
}

func (e leaseError) LeaseGeneration() *uint64 { return e.leaseGeneration }

func (e leaseError) Error() string {
	return e.err.Error()
}

func (e leaseError) Unwrap() error {
	return e.err
}

func (e leaseError) LeaseStartedAt() *time.Time {
	if e.leaseStartedAt == nil {
		return nil
	}
	cloned := e.leaseStartedAt.UTC()
	return &cloned
}

func (f *fakeProcessor) Execute(ctx context.Context, _ usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
	f.calls++
	f.executeCID = appshared.CorrelationIDFromContext(ctx)
	return f.output, f.err
}

func (f *fakeProcessor) HandleFailure(_ context.Context, input usecaseconversion.ProcessJobInput, cause error) error {
	f.failureInput = &input
	f.failureCause = cause
	return f.handleFailureErr
}

type fakeAcknowledger struct {
	acked       bool
	rejected    bool
	nacked      bool
	requeueFlag bool
}

func (f *fakeAcknowledger) Ack(uint64, bool) error {
	f.acked = true
	return nil
}

func (f *fakeAcknowledger) Nack(uint64, bool, bool) error {
	f.nacked = true
	f.requeueFlag = true
	return nil
}

func (f *fakeAcknowledger) Reject(uint64, bool) error {
	f.rejected = true
	return nil
}

type observedJob struct {
	mediaType string
	status    string
}

type fakeObserver struct {
	mu           sync.Mutex
	jobs         []observedJob
	retryTypes   []string
	connectedSet []bool
}

func (f *fakeObserver) RecordJob(mediaType, status string, _ time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs = append(f.jobs, observedJob{mediaType: mediaType, status: status})
}

func (f *fakeObserver) RecordRetry(mediaType string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retryTypes = append(f.retryTypes, mediaType)
}

func (f *fakeObserver) SetConnected(connected bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connectedSet = append(f.connectedSet, connected)
}

func TestHandleDelivery_AckOnSuccess(t *testing.T) {
	ack := &fakeAcknowledger{}
	observer := &fakeObserver{}
	processor := &fakeProcessor{output: usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeConverted}}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   1,
		RetryDelay: time.Millisecond,
		Processor:  processor,
		Observer:   observer,
	}, nil)

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body: []byte(`{
			"job_id":"job-1",
			"media_type":"recording",
			"media_id":15,
			"source_file_path":"recordings/2026/03/07/recording_15.dav",
			"target_file_path":"recordings/2026/03/07/recording_15.mp4",
			"requested_at":"2026-03-07T12:00:00Z"
		}`),
	}

	if err := worker.handleDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("handleDelivery() err=%v", err)
	}
	if !ack.acked {
		t.Fatalf("expected ack")
	}
	if len(observer.jobs) != 1 || observer.jobs[0].status != string(usecaseconversion.ProcessOutcomeConverted) {
		t.Fatalf("unexpected observer jobs: %#v", observer.jobs)
	}
	if processor.executeCID != "job-1" {
		t.Fatalf("executeCID=%q want=%q", processor.executeCID, "job-1")
	}
}

func TestHandleDelivery_RejectOnInvalidPayload(t *testing.T) {
	ack := &fakeAcknowledger{}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   1,
		RetryDelay: time.Millisecond,
	}, nil)

	delivery := amqp.Delivery{Acknowledger: ack, Body: []byte(`{`)}
	if err := worker.handleDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("handleDelivery() err=%v", err)
	}
	if !ack.rejected {
		t.Fatalf("expected reject")
	}
}

func TestProcessWithRetry_Retries(t *testing.T) {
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

	processor := &fakeProcessor{err: errors.New("temporary")}
	observer := &fakeObserver{}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   3,
		RetryDelay: time.Millisecond,
		Processor:  processor,
		Observer:   observer,
	}, nil)

	_, err = worker.processWithRetry(context.Background(), job)
	if !errors.Is(err, processor.err) {
		t.Fatalf("err=%v want original failure", err)
	}
	if processor.calls != 3 {
		t.Fatalf("calls=%d want=3", processor.calls)
	}
	if processor.failureInput != nil {
		t.Fatal("a delivery without a claim must not mark a newer attempt failed")
	}
	if len(observer.retryTypes) != 2 {
		t.Fatalf("retryTypes=%d want=2", len(observer.retryTypes))
	}
}

func TestProcessWithRetry_PassesLeaseToFailureHandler(t *testing.T) {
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
	leaseStartedAt := time.Date(2026, 3, 7, 12, 5, 0, 0, time.UTC)
	generation := uint64(23)

	processor := &fakeProcessor{
		err: leaseError{
			err:             errors.New("temporary"),
			leaseStartedAt:  &leaseStartedAt,
			leaseGeneration: &generation,
		},
	}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   1,
		RetryDelay: time.Millisecond,
		Processor:  processor,
	}, nil)

	output, err := worker.processWithRetry(context.Background(), job)
	if err != nil {
		t.Fatalf("processWithRetry() err=%v", err)
	}
	if output.Outcome != usecaseconversion.ProcessOutcomeFailed {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, usecaseconversion.ProcessOutcomeFailed)
	}
	if processor.failureInput == nil || processor.failureInput.LeaseStartedAt == nil {
		t.Fatalf("expected HandleFailure to receive lease")
	}
	if !processor.failureInput.LeaseStartedAt.Equal(leaseStartedAt) {
		t.Fatalf("LeaseStartedAt=%v want=%v", processor.failureInput.LeaseStartedAt, leaseStartedAt)
	}
	if processor.failureInput.LeaseGeneration == nil || *processor.failureInput.LeaseGeneration != generation {
		t.Fatalf("generation=%v want=%v", processor.failureInput.LeaseGeneration, generation)
	}
}

func TestHandleDelivery_NackOnFailureHandlerError(t *testing.T) {
	ack := &fakeAcknowledger{}
	generation := uint64(3)
	processor := &fakeProcessor{
		err:              leaseError{err: errors.New("temporary"), leaseGeneration: &generation},
		handleFailureErr: errors.New("mark failed unavailable"),
	}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   1,
		RetryDelay: time.Millisecond,
		Processor:  processor,
	}, nil)

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body: []byte(`{
			"job_id":"job-1",
			"media_type":"recording",
			"media_id":15,
			"source_file_path":"recordings/2026/03/07/recording_15.dav",
			"target_file_path":"recordings/2026/03/07/recording_15.mp4",
			"requested_at":"2026-03-07T12:00:00Z"
		}`),
	}

	if err := worker.handleDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("handleDelivery() err=%v", err)
	}
	if !ack.nacked {
		t.Fatalf("expected nack")
	}
}

func TestProcessWithRetry_ReturnsCompletionPendingAfterCleanupRetries(t *testing.T) {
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

	processor := &fakeProcessor{err: usecaseconversion.ErrCompletionFinalizationPending}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   2,
		RetryDelay: time.Millisecond,
		Processor:  processor,
	}, nil)

	output, err := worker.processWithRetry(context.Background(), job)
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if output.Outcome != usecaseconversion.ProcessOutcomeCompletionPending {
		t.Fatalf("Outcome=%q want=%q", output.Outcome, usecaseconversion.ProcessOutcomeCompletionPending)
	}
	if processor.failureInput != nil {
		t.Fatalf("expected HandleFailure not to run for completion pending")
	}
}

func TestHandleDelivery_NackOnCompletionPending(t *testing.T) {
	ack := &fakeAcknowledger{}
	observer := &fakeObserver{}
	processor := &fakeProcessor{output: usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeCompletionPending}}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   1,
		RetryDelay: time.Millisecond,
		Processor:  processor,
		Observer:   observer,
	}, nil)

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body: []byte(`{
			"job_id":"job-1",
			"media_type":"recording",
			"media_id":15,
			"source_file_path":"recordings/2026/03/07/recording_15.dav",
			"target_file_path":"recordings/2026/03/07/recording_15.mp4",
			"requested_at":"2026-03-07T12:00:00Z"
		}`),
	}

	if err := worker.handleDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("handleDelivery() err=%v", err)
	}
	if !ack.nacked {
		t.Fatalf("expected nack")
	}
	if len(observer.jobs) != 1 || observer.jobs[0].status != string(usecaseconversion.ProcessOutcomeCompletionPending) {
		t.Fatalf("unexpected observer jobs: %#v", observer.jobs)
	}
}

func TestHandleDelivery_NackOnUnknownOutcome(t *testing.T) {
	ack := &fakeAcknowledger{}
	observer := &fakeObserver{}
	processor := &fakeProcessor{output: usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcome("mystery")}}
	worker := NewWorker(Config{
		URL:        "amqp://guest:guest@rabbitmq:5672/",
		Prefetch:   1,
		RetryMax:   1,
		RetryDelay: time.Millisecond,
		Processor:  processor,
		Observer:   observer,
	}, nil)

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body: []byte(`{
			"job_id":"job-1",
			"media_type":"recording",
			"media_id":15,
			"source_file_path":"recordings/2026/03/07/recording_15.dav",
			"target_file_path":"recordings/2026/03/07/recording_15.mp4",
			"requested_at":"2026-03-07T12:00:00Z"
		}`),
	}

	if err := worker.handleDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("handleDelivery() err=%v", err)
	}
	if !ack.nacked {
		t.Fatalf("expected nack")
	}
	if len(observer.jobs) != 1 || observer.jobs[0].status != "unknown_outcome" {
		t.Fatalf("unexpected observer jobs: %#v", observer.jobs)
	}
}
