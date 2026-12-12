// Package telemetry passes optional instrumentation through the job context.
package telemetry

import (
	"context"
	"sync"
	"time"
)

// StageObserver receives durations without requiring a particular metrics backend.
type StageObserver interface {
	ObserveStage(stage string, duration time.Duration, err error)
}

// StagingObserver tracks reservations held by this process.
type StagingObserver interface {
	AdjustStagingBytes(delta int64)
}

type observerKey struct{}

// WithObserver attaches an optional stage observer to a job context.
func WithObserver(ctx context.Context, observer StageObserver) context.Context {
	if observer == nil {
		return ctx
	}
	return context.WithValue(ctx, observerKey{}, observer)
}

// StartStage returns a function that records a stage's duration and outcome.
// With no observer in the context it returns a no-op.
func StartStage(ctx context.Context, stage string) func(error) {
	observer, ok := ctx.Value(observerKey{}).(StageObserver)
	if !ok {
		return func(error) {}
	}
	start := time.Now()
	return func(err error) { observer.ObserveStage(stage, time.Since(start), err) }
}

// ReserveStaging records a reservation until its returned release is called.
func ReserveStaging(ctx context.Context, bytes int64) func() {
	observer, ok := ctx.Value(observerKey{}).(StagingObserver)
	if !ok || bytes <= 0 {
		return func() {}
	}
	observer.AdjustStagingBytes(bytes)
	var once sync.Once
	return func() { once.Do(func() { observer.AdjustStagingBytes(-bytes) }) }
}
