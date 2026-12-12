package rabbitmq

import (
	"bytes"
	"context"
	"testing"
	"time"

	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
	amqp "github.com/rabbitmq/amqp091-go"
)

type deliveryMetricsObserver struct {
	fakeObserver
	active, starts, finishes int
	age                      time.Duration
	ages, stages             int
	retry                    bool
}

func (o *deliveryMetricsObserver) JobStarted()  { o.active++; o.starts++ }
func (o *deliveryMetricsObserver) JobFinished() { o.active--; o.finishes++ }
func (o *deliveryMetricsObserver) ObserveDeliveryAge(age time.Duration, retry bool) {
	o.age, o.retry = age, retry
	o.ages++
}
func (o *deliveryMetricsObserver) ObserveStage(stage string, _ time.Duration, err error) {
	if stage == "remux" && err == nil {
		o.stages++
	}
}

func TestDeliveryObservesAgeAndActivity(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		headers                        amqp.Table
		redelivered, future, wantRetry bool
	}{
		{name: "initial"},
		{name: "retry", headers: amqp.Table{retryCountHeader: int64(1)}, wantRetry: true},
		{name: "broker redelivery", redelivered: true, wantRetry: true},
		{name: "future timestamp", future: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observer := &deliveryMetricsObserver{}
			worker := NewWorker(Config{Observer: observer, Processor: fakeProcessor{execute: func(ctx context.Context, _ usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
				if observer.active != 1 {
					t.Fatalf("active=%d during processing", observer.active)
				}
				telemetry.StartStage(ctx, "remux")(nil)
				return usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeConverted}, nil
			}}}, nil)
			delivery := testDelivery(&fakeAcknowledger{})
			stamp := time.Now().Add(-time.Minute)
			if tc.future {
				stamp = time.Now().Add(time.Hour)
			}
			delivery.Body = bytes.Replace(sessionTestJobBody, []byte("2026-03-07T12:00:00Z"), []byte(stamp.UTC().Format(time.RFC3339)), 1)
			delivery.Headers, delivery.Redelivered = tc.headers, tc.redelivered
			if err := worker.handleDelivery(context.Background(), testDeliverySession(t, nil), delivery); err != nil {
				t.Fatal(err)
			}
			if observer.starts != 1 || observer.finishes != 1 || observer.active != 0 || observer.stages != 1 {
				t.Fatalf("unexpected observation: %+v", observer)
			}
			if tc.future {
				if observer.ages != 0 {
					t.Fatalf("future timestamp observed: %+v", observer)
				}
			} else if observer.ages != 1 || observer.retry != tc.wantRetry || observer.age < time.Minute || observer.age > 62*time.Second {
				t.Fatalf("unexpected delivery age: %+v", observer)
			}
		})
	}
}

func TestInvalidDeliveryFinishesActivityWithoutAge(t *testing.T) {
	o := &deliveryMetricsObserver{}
	worker := NewWorker(Config{Observer: o}, nil)
	delivery := testDelivery(&fakeAcknowledger{})
	delivery.Body = []byte("{")
	if err := worker.handleDelivery(context.Background(), testDeliverySession(t, func(context.Context, publication) error { return nil }), delivery); err != nil {
		t.Fatal(err)
	}
	if o.active != 0 || o.starts != 1 || o.finishes != 1 || o.ages != 0 {
		t.Fatalf("unexpected observation: %+v", o)
	}
}
