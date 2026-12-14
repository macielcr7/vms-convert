package rabbitmq

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
)

type fakeProcessor struct {
	execute  func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error)
	finalize func(context.Context, usecaseconversion.ProcessJobInput, error) (usecaseconversion.ProcessJobOutput, error)
}

func (f fakeProcessor) Execute(ctx context.Context, input usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
	return f.execute(ctx, input)
}

func (f fakeProcessor) HandleFailure(ctx context.Context, input usecaseconversion.ProcessJobInput, cause error) (usecaseconversion.ProcessJobOutput, error) {
	if f.finalize == nil {
		return usecaseconversion.ProcessJobOutput{}, errors.New("unexpected terminal finalization")
	}
	return f.finalize(ctx, input, cause)
}

type leaseError struct {
	err             error
	leaseStartedAt  *time.Time
	leaseGeneration *uint64
}

func (e leaseError) LeaseGeneration() *uint64   { return e.leaseGeneration }
func (e leaseError) LeaseStartedAt() *time.Time { return e.leaseStartedAt }
func (e leaseError) Error() string              { return e.err.Error() }
func (e leaseError) Unwrap() error              { return e.err }

type fakeAcknowledger struct {
	acked    bool
	rejected bool
	nacked   bool
}

func (f *fakeAcknowledger) Ack(uint64, bool) error {
	f.acked = true
	return nil
}

func (f *fakeAcknowledger) Nack(uint64, bool, bool) error {
	f.nacked = true
	return nil
}

func (f *fakeAcknowledger) Reject(uint64, bool) error {
	f.rejected = true
	return nil
}

type fakeObserver struct {
	jobs    []string
	retries int
}

func (f *fakeObserver) RecordJob(_ string, status string, _ time.Duration) {
	f.jobs = append(f.jobs, status)
}

func (f *fakeObserver) RecordRetry(_ string) { f.retries++ }
func (f *fakeObserver) SetConnected(bool)    {}

func TestHandleDelivery_AcksHandledOutcome(t *testing.T) {
	for _, outcome := range []usecaseconversion.ProcessOutcome{
		usecaseconversion.ProcessOutcomeConverted,
		usecaseconversion.ProcessOutcomeRepairRequired,
	} {
		t.Run(string(outcome), func(t *testing.T) {
			observer := &fakeObserver{}
			processor := fakeProcessor{
				execute: func(ctx context.Context, _ usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
					if cid := appshared.CorrelationIDFromContext(ctx); cid != "job-1" {
						t.Fatalf("correlation ID=%q, want job-1", cid)
					}
					return usecaseconversion.ProcessJobOutput{Outcome: outcome}, nil
				},
			}
			worker := NewWorker(Config{Processor: processor, Observer: observer}, nil)
			ack := &fakeAcknowledger{}
			if err := worker.handleDelivery(context.Background(), testDeliverySession(t, nil), testDelivery(ack)); err != nil {
				t.Fatal(err)
			}
			assertAckOnly(t, ack)
			assertStatus(t, observer, string(outcome))
		})
	}
}

func TestHandleDelivery_DeadLettersPoison(t *testing.T) {
	for reason, wantClass := range map[string]string{
		"invalid_payload":     "invalid_payload",
		"invalid_retry_count": "invalid_retry_count",
		"permanent_error":     "source_path_mismatch",
	} {
		t.Run(reason, func(t *testing.T) {
			calls := 0
			processor := fakeProcessor{
				execute: func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
					calls++
					return usecaseconversion.ProcessJobOutput{}, usecaseconversion.ErrSourcePathMismatch
				},
			}
			observer := &fakeObserver{}
			worker := NewWorker(Config{RetryMax: 3, Processor: processor, Observer: observer}, nil)
			ack := &fakeAcknowledger{}
			delivery := testDelivery(ack)
			wantCalls := 0
			switch reason {
			case "invalid_payload":
				delivery.Body = []byte("{")
			case "invalid_retry_count":
				delivery.Headers = amqp.Table{retryCountHeader: int64(-1)}
			case "permanent_error":
				wantCalls = 1
			}
			session := testDeliverySession(t, func(_ context.Context, msg publication) error {
				if ack.acked {
					t.Fatal("original acknowledged before dead-letter publication was confirmed")
				}
				if msg.routingKey != deadLetterQueue || msg.exchange != "" || msg.message.Expiration != "" ||
					msg.message.Headers[failureReasonHeader] != reason || msg.message.Headers[failureClassHeader] != wantClass ||
					msg.message.DeliveryMode != amqp.Persistent ||
					msg.message.Headers[originalRoutingKeyHeader] != delivery.RoutingKey || !bytes.Equal(msg.message.Body, delivery.Body) {
					t.Fatalf("unexpected dead letter: %+v", msg)
				}
				return nil
			})
			if err := worker.handleDelivery(context.Background(), session, delivery); err != nil {
				t.Fatal(err)
			}
			assertAckOnly(t, ack)
			assertStatus(t, observer, "dead_lettered")
			if calls != wantCalls {
				t.Fatalf("processor called %d times, want %d", calls, wantCalls)
			}
		})
	}
}

func TestHandleDelivery_RetriesOwnedGenerationBeforeSuccess(t *testing.T) {
	observer := &fakeObserver{}
	leaseStartedAt := time.Date(2026, 3, 7, 12, 5, 0, 0, time.UTC)
	generation := uint64(23)
	calls := 0
	processor := fakeProcessor{
		execute: func(_ context.Context, input usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
			calls++
			if calls > 1 && (input.LeaseGeneration == nil || *input.LeaseGeneration != generation ||
				input.LeaseStartedAt == nil || !input.LeaseStartedAt.Equal(leaseStartedAt)) {
				t.Fatalf("retry lost its owned lease: %+v", input)
			}
			if calls <= 2 {
				return usecaseconversion.ProcessJobOutput{}, leaseError{
					err: errors.New("temporary remux error"), leaseStartedAt: &leaseStartedAt, leaseGeneration: &generation,
				}
			}
			return usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeConverted}, nil
		},
	}
	worker := NewWorker(Config{RetryMax: 3, RetryDelay: time.Millisecond, Processor: processor, Observer: observer}, nil)
	ack := &fakeAcknowledger{}
	if err := worker.handleDelivery(context.Background(), testDeliverySession(t, nil), testDelivery(ack)); err != nil {
		t.Fatal(err)
	}
	assertAckOnly(t, ack)
	assertStatus(t, observer, "converted")
	if calls != 3 || observer.retries != 2 {
		t.Fatalf("got %d attempts and %d retries", calls, observer.retries)
	}
}

func TestHandleDelivery_RetryCountSurvivesNewWorkers(t *testing.T) {
	ack := &fakeAcknowledger{}
	delivery := testDelivery(ack)
	delivery.Headers = amqp.Table{"traceparent": "test-trace", "x-death": []interface{}{"old"}, "CC": []interface{}{"extra"}}
	calls := 0
	for retry := int64(0); retry <= 2; retry++ {
		*ack = fakeAcknowledger{}
		worker := NewWorker(Config{
			RetryMax: 3, BrokerRetryMax: 2, BrokerRetryDelay: 1200 * time.Millisecond,
			Processor: fakeProcessor{
				execute: func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
					calls++
					return usecaseconversion.ProcessJobOutput{}, errors.New("database unavailable")
				},
			},
		}, nil)
		var next amqp.Table
		session := testDeliverySession(t, func(_ context.Context, msg publication) error {
			if ack.acked {
				t.Fatal("original acknowledged before retry publication was confirmed")
			}
			if msg.message.DeliveryMode != amqp.Persistent || msg.message.Headers["traceparent"] != "test-trace" ||
				msg.message.Headers["x-death"] != nil || msg.message.Headers["CC"] != nil ||
				msg.message.CorrelationId != delivery.CorrelationId || !bytes.Equal(msg.message.Body, delivery.Body) {
				t.Fatalf("unexpected replacement: %+v", msg)
			}
			next = msg.message.Headers
			if retry < 2 {
				if msg.exchange != retryExchange || msg.routingKey != delivery.RoutingKey ||
					msg.message.Expiration != "1200" || next[retryCountHeader] != retry+1 {
					t.Fatalf("unexpected retry: %+v", msg)
				}
			} else if msg.routingKey != deadLetterQueue || msg.message.Expiration != "" ||
				next[retryCountHeader] != retry || next[failureReasonHeader] != "retry_exhausted" {
				t.Fatalf("unexpected dead letter: %+v", msg)
			}
			return nil
		})
		if err := worker.handleDelivery(context.Background(), session, delivery); err != nil {
			t.Fatal(err)
		}
		assertAckOnly(t, ack)
		delivery.Headers = next
	}
	if calls != 3 {
		t.Fatalf("processor called %d times, want one attempt per delivery", calls)
	}
}

func TestHandleDelivery_UsesActualFinalizationOutcome(t *testing.T) {
	for _, outcome := range []usecaseconversion.ProcessOutcome{
		usecaseconversion.ProcessOutcomeAlreadyCompleted, usecaseconversion.ProcessOutcomeCompletionPending, usecaseconversion.ProcessOutcomeFailed,
	} {
		t.Run(string(outcome), func(t *testing.T) {
			observer := &fakeObserver{}
			generation := uint64(3)
			cause := errors.New("response to completion lost")
			processor := fakeProcessor{
				execute: func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
					return usecaseconversion.ProcessJobOutput{}, leaseError{err: cause, leaseGeneration: &generation}
				},
				finalize: func(_ context.Context, input usecaseconversion.ProcessJobInput, err error) (usecaseconversion.ProcessJobOutput, error) {
					if !errors.Is(err, cause) || input.LeaseGeneration == nil || *input.LeaseGeneration != generation {
						t.Fatalf("finalization cause=%v, input=%+v", err, input)
					}
					return usecaseconversion.ProcessJobOutput{Outcome: outcome}, nil
				},
			}
			worker := NewWorker(Config{Processor: processor, Observer: observer}, nil)
			ack := &fakeAcknowledger{}
			session := testDeliverySession(t, nil)
			if outcome == usecaseconversion.ProcessOutcomeCompletionPending {
				session.publish = func(_ context.Context, msg publication) error {
					if msg.exchange != retryExchange {
						t.Fatalf("unexpected completion retry: %+v", msg)
					}
					return nil
				}
			}
			if err := worker.handleDelivery(context.Background(), session, testDelivery(ack)); err != nil {
				t.Fatal(err)
			}
			assertAckOnly(t, ack)
			assertStatus(t, observer, string(outcome))
		})
	}
}

func TestHandleDelivery_LeavesOriginalUnsettledWhenPublicationFails(t *testing.T) {
	for _, cause := range []error{errors.New("broker nacked publish"), errors.New("mandatory message returned"), context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			generation := uint64(3)
			processor := fakeProcessor{
				execute: func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
					return usecaseconversion.ProcessJobOutput{}, leaseError{err: errors.New("temporary"), leaseGeneration: &generation}
				},
				finalize: func(context.Context, usecaseconversion.ProcessJobInput, error) (usecaseconversion.ProcessJobOutput, error) {
					return usecaseconversion.ProcessJobOutput{}, errors.New("database unavailable during finalization")
				},
			}
			worker := NewWorker(Config{Processor: processor}, nil)
			ack := &fakeAcknowledger{}
			session := testDeliverySession(t, func(_ context.Context, msg publication) error {
				if msg.exchange != retryExchange {
					t.Fatalf("unexpected retry: %+v", msg)
				}
				return cause
			})
			err := worker.handleDelivery(context.Background(), session, testDelivery(ack))
			if !errors.Is(err, cause) || ack.acked || ack.rejected || ack.nacked {
				t.Fatalf("err=%v, ack=%+v", err, ack)
			}
		})
	}
}

func TestHandleDelivery_ReservesTimeForFinalizationAndSettlement(t *testing.T) {
	generation := uint64(3)
	var workDeadline time.Time
	var finalizationDeadline time.Time
	processor := fakeProcessor{
		execute: func(ctx context.Context, _ usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
			workDeadline, _ = ctx.Deadline()
			<-ctx.Done()
			return usecaseconversion.ProcessJobOutput{}, leaseError{err: ctx.Err(), leaseGeneration: &generation}
		},
		finalize: func(ctx context.Context, _ usecaseconversion.ProcessJobInput, cause error) (usecaseconversion.ProcessJobOutput, error) {
			finalizationDeadline, _ = ctx.Deadline()
			if ctx.Err() != nil || !errors.Is(cause, context.DeadlineExceeded) || !finalizationDeadline.After(workDeadline) {
				t.Fatalf("finalization ctx=%v, cause=%v, deadline=%v", ctx.Err(), cause, finalizationDeadline)
			}
			<-ctx.Done()
			return usecaseconversion.ProcessJobOutput{}, ctx.Err()
		},
	}
	worker := NewWorker(Config{
		JobTimeout: 900 * time.Millisecond, FinalizationTimeout: 400 * time.Millisecond, Processor: processor,
	}, nil)
	ack := &fakeAcknowledger{}
	session := testDeliverySession(t, func(ctx context.Context, msg publication) error {
		deadline, _ := ctx.Deadline()
		if ctx.Err() != nil || !deadline.After(finalizationDeadline) ||
			deadline.After(workDeadline.Add(400*time.Millisecond)) || msg.exchange != retryExchange {
			t.Fatalf("settlement ctx=%v, deadline=%v, msg=%+v", ctx.Err(), deadline, msg)
		}
		return nil
	})
	if err := worker.handleDelivery(context.Background(), session, testDelivery(ack)); err != nil {
		t.Fatal(err)
	}
	assertAckOnly(t, ack)
}

func TestHandleDelivery_ClosesTransportWhenPublicationBlocks(t *testing.T) {
	processor := fakeProcessor{
		execute: func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
			return usecaseconversion.ProcessJobOutput{}, errors.New("database unavailable")
		},
	}
	worker := NewWorker(Config{
		JobTimeout: time.Second, FinalizationTimeout: 100 * time.Millisecond, Processor: processor,
	}, nil)
	ack := &fakeAcknowledger{}
	transportClosed := make(chan struct{})
	session := consumerSession{
		closeTransport: sync.OnceFunc(func() { close(transportClosed) }),
		publish: func(ctx context.Context, _ publication) error {
			await(t, transportClosed)
			return ctx.Err()
		},
	}
	err := worker.handleDelivery(context.Background(), session, testDelivery(ack))
	if !errors.Is(err, context.DeadlineExceeded) || ack.acked || ack.rejected || ack.nacked {
		t.Fatalf("err=%v, ack=%+v", err, ack)
	}
}

func testDelivery(ack *fakeAcknowledger) amqp.Delivery {
	return amqp.Delivery{
		Acknowledger:  ack,
		RoutingKey:    "convert.recording",
		CorrelationId: "test-correlation",
		Body:          sessionTestJobBody,
	}
}

func testDeliverySession(t *testing.T, publish confirmedPublisher) consumerSession {
	t.Helper()
	if publish == nil {
		publish = func(_ context.Context, msg publication) error {
			t.Fatalf("unexpected publication: %+v", msg)
			return nil
		}
	}
	return consumerSession{publish: publish, closeTransport: func() {}}
}

func assertAckOnly(t *testing.T, ack *fakeAcknowledger) {
	t.Helper()
	if !ack.acked || ack.nacked || ack.rejected {
		t.Fatalf("expected only ACK, got %+v", ack)
	}
}

func assertStatus(t *testing.T, observer *fakeObserver, status string) {
	t.Helper()
	if len(observer.jobs) != 1 || observer.jobs[0] != status {
		t.Fatalf("statuses=%v, want %s", observer.jobs, status)
	}
}
