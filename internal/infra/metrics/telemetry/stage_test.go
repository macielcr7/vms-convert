package telemetry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

type observer struct {
	stage    string
	duration time.Duration
	err      error
	reserved int64
}

func (o *observer) ObserveStage(stage string, duration time.Duration, err error) {
	o.stage, o.duration, o.err = stage, duration, err
}
func (o *observer) AdjustStagingBytes(delta int64) { o.reserved += delta }

func TestStageAndStagingPropagateThroughContext(t *testing.T) {
	telemetry.StartStage(context.Background(), "remux")(nil)
	telemetry.ReserveStaging(context.Background(), 10)()
	o := &observer{}
	ctx := telemetry.WithObserver(context.Background(), o)
	wantErr := errors.New("failed")
	telemetry.StartStage(ctx, "remux")(wantErr)
	if o.stage != "remux" || o.duration < 0 || o.err != wantErr {
		t.Fatalf("unexpected stage: %+v", o)
	}
	manager := local.NewStageManager(t.TempDir(), 100)
	stage, err := manager.Acquire(ctx, 60)
	if err != nil {
		t.Fatal(err)
	}
	if o.reserved != 60 {
		t.Fatalf("reserved=%d", o.reserved)
	}
	if _, err := manager.Acquire(ctx, 50); err == nil || o.reserved != 60 {
		t.Fatalf("failed reservation changed metric: %v, %d", err, o.reserved)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	if o.reserved != 0 {
		t.Fatalf("reserved after close=%d", o.reserved)
	}
	release := telemetry.ReserveStaging(ctx, 10)
	release()
	release()
	if o.reserved != 0 {
		t.Fatalf("release not idempotent: %d", o.reserved)
	}
}
