package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

// Optional extensions leave existing worker observers usable without metrics.
type deliveryObserver interface {
	JobStarted()
	JobFinished()
	ObserveDeliveryAge(age time.Duration, retry bool)
}

func (w *Worker) handleDelivery(ctx context.Context, session consumerSession, delivery amqp.Delivery) error {
	start := time.Now()
	if observer, ok := w.observer.(deliveryObserver); ok {
		observer.JobStarted()
		defer observer.JobFinished()
	}
	if observer, ok := w.observer.(telemetry.StageObserver); ok {
		ctx = telemetry.WithObserver(ctx, observer)
	}
	ctx, cancel := context.WithTimeout(ctx, w.jobTimeout)
	stopClosingOnDeadline := context.AfterFunc(ctx, session.closeTransport)
	defer func() {
		stopClosingOnDeadline()
		cancel()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}

	job, err := decodeJob(delivery.Body)
	if err != nil {
		return w.deadLetter(ctx, session, delivery, "unknown", 0, "invalid_payload", err, start)
	}
	retries, err := deliveryRetryCount(delivery.Headers)
	if err != nil {
		return w.deadLetter(ctx, session, delivery, job.MediaType, 0, "invalid_retry_count", err, start)
	}
	if observer, ok := w.observer.(deliveryObserver); ok {
		if age := start.Sub(job.RequestedAt); age >= 0 {
			observer.ObserveDeliveryAge(age, retries > 0 || delivery.Redelivered)
		}
	}

	logger := w.jobLogger(job).With("routing_key", delivery.RoutingKey, "broker_retries", retries)
	logger.Info("conversion job received")
	ctx = appshared.WithCorrelationID(ctx, job.JobID)
	ctx, span := otel.Tracer("vms-convert/rabbitmq").Start(ctx, "convert_job")
	span.SetAttributes(
		attribute.String("correlation_id", job.JobID),
		attribute.String("messaging.system", "rabbitmq"),
		attribute.String("messaging.destination", defaultQueue),
		attribute.String("messaging.rabbitmq.routing_key", delivery.RoutingKey),
		attribute.String("vms.job_id", job.JobID),
		attribute.String("vms.media_type", string(job.MediaType)),
		attribute.String("vms.media_id", strconv.FormatUint(job.MediaID, 10)),
	)
	defer span.End()

	output, cause := w.processWithRetry(ctx, job)
	if err := ctx.Err(); err != nil {
		return err
	}
	if output.Outcome != "" {
		span.SetAttributes(attribute.String("vms.process_outcome", string(output.Outcome)))
	}
	if cause == nil && handledOutcome(output.Outcome) {
		if err := w.settleDelivery(ctx, session, delivery, nil); err != nil {
			return err
		}
		w.recordJob(job.MediaType, string(output.Outcome), time.Since(start))
		logger.Info("conversion job acknowledged", "outcome", output.Outcome)
		return nil
	}

	status := "retry_scheduled"
	if output.Outcome == usecaseconversion.ProcessOutcomeCompletionPending {
		status = string(output.Outcome)
		if cause == nil {
			cause = usecaseconversion.ErrCompletionFinalizationPending
		}
	}
	if cause == nil {
		status = "unknown_outcome"
		cause = fmt.Errorf("unknown process outcome %q", output.Outcome)
	}
	span.RecordError(cause)
	span.SetStatus(otelcodes.Error, cause.Error())
	if usecaseconversion.IsPermanentDeliveryError(cause) {
		return w.deadLetter(ctx, session, delivery, job.MediaType, retries, "permanent_error", cause, start)
	}
	if retries >= int64(w.brokerRetryMax) {
		return w.deadLetter(ctx, session, delivery, job.MediaType, retries, "retry_exhausted", cause, start)
	}

	msg := retryPublication(delivery, job.MediaType, retries+1, w.brokerRetryDelay)
	if err := w.settleDelivery(ctx, session, delivery, &msg); err != nil {
		return err
	}
	w.recordRetry(job.MediaType)
	w.recordJob(job.MediaType, status, time.Since(start))
	logger.Warn("conversion job scheduled for retry", "delay", w.brokerRetryDelay, "err", cause)
	return nil
}

func handledOutcome(outcome usecaseconversion.ProcessOutcome) bool {
	switch outcome {
	case usecaseconversion.ProcessOutcomeConverted,
		usecaseconversion.ProcessOutcomeAlreadyCompleted,
		usecaseconversion.ProcessOutcomeAlreadyProcessing,
		usecaseconversion.ProcessOutcomeAlreadyTerminal,
		usecaseconversion.ProcessOutcomeCaptureNotCompleted,
		usecaseconversion.ProcessOutcomeRepairRequired,
		usecaseconversion.ProcessOutcomeFailed:
		return true
	default:
		return false
	}
}

func (w *Worker) processWithRetry(ctx context.Context, job conversionjob.Job) (usecaseconversion.ProcessJobOutput, error) {
	if w.processor == nil {
		return usecaseconversion.ProcessJobOutput{}, errors.New("processor is required")
	}

	deadline, _ := ctx.Deadline()
	processDeadline := deadline.Add(-w.finalizationTimeout)
	processCtx, cancelProcess := context.WithDeadline(ctx, processDeadline)
	defer cancelProcess()

	logger := w.jobLogger(job)
	input := usecaseconversion.ProcessJobInput{Job: job}
	var cause error
	for attempt := 1; attempt <= w.retryMax && processCtx.Err() == nil; attempt++ {
		if attempt > 1 {
			if time.Until(processDeadline) <= w.retryDelay || !waitForNextAttempt(processCtx, w.retryDelay) || processCtx.Err() != nil {
				break
			}
			w.recordRetry(job.MediaType)
		}
		logger.Info("processing conversion job", "attempt", attempt, "retry_max", w.retryMax)
		output, err := w.processor.Execute(processCtx, input)
		if ctx.Err() != nil {
			return usecaseconversion.ProcessJobOutput{}, ctx.Err()
		}
		if err == nil {
			return output, nil
		}

		cause = err
		if generation := usecaseconversion.LeaseGenerationFromError(err); generation != nil {
			input.LeaseGeneration = generation
			input.LeaseStartedAt = usecaseconversion.LeaseStartedAtFromError(err)
		}
		if errors.Is(err, usecaseconversion.ErrCompletionFinalizationPending) {
			return usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeCompletionPending}, err
		}
		if input.LeaseGeneration == nil || usecaseconversion.IsPermanentDeliveryError(err) {
			return usecaseconversion.ProcessJobOutput{}, err
		}
		logger.Warn("conversion attempt failed", "attempt", attempt, "err", err)
	}

	if cause == nil {
		return usecaseconversion.ProcessJobOutput{}, processCtx.Err()
	}
	if ctx.Err() != nil {
		return usecaseconversion.ProcessJobOutput{}, ctx.Err()
	}
	// Preserve some of the remaining delivery budget for AMQP settlement.
	settlementBudget := w.settlementBudget()
	finalizationDeadline := time.Now().Add(w.finalizationTimeout - settlementBudget)
	if latest := deadline.Add(-settlementBudget); latest.Before(finalizationDeadline) {
		finalizationDeadline = latest
	}
	finalizationCtx, cancelFinalization := context.WithDeadline(ctx, finalizationDeadline)
	defer cancelFinalization()

	output, err := w.processor.HandleFailure(finalizationCtx, input, cause)
	if err != nil {
		return output, errors.Join(cause, err)
	}
	return output, nil
}
