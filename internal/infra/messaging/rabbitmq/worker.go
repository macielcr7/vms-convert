package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
)

const (
	defaultExchange    = "vms.convert"
	defaultQueue       = "vms.convert"
	defaultConsumerTag = "vms-convert"
)

var defaultRoutingKeys = []string{"convert.recording", "convert.replay"}

// Processor abstracts the conversion job processor invoked by the consumer.
type Processor interface {
	Execute(ctx context.Context, input usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error)
	HandleFailure(ctx context.Context, input usecaseconversion.ProcessJobInput, cause error) error
}

type Observer interface {
	RecordJob(mediaType, status string, duration time.Duration)
	RecordRetry(mediaType string)
	SetConnected(connected bool)
}

// Config groups the RabbitMQ runtime settings for the worker.
type Config struct {
	URL            string
	ReconnectDelay time.Duration
	Prefetch       int
	RetryMax       int
	RetryDelay     time.Duration
	Processor      Processor
	Observer       Observer
}

// Worker mantém a conexão base com o RabbitMQ e consome a fila de conversão.
type Worker struct {
	url            string
	reconnectDelay time.Duration
	prefetch       int
	retryMax       int
	retryDelay     time.Duration
	logger         *slog.Logger
	processor      Processor
	observer       Observer

	mu      sync.RWMutex
	conn    *amqp.Connection
	lastErr string
}

// NewWorker cria o componente de runtime responsável pela conexão e consumo no RabbitMQ.
func NewWorker(cfg Config, logger *slog.Logger) *Worker {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 2 * time.Second
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 1
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 1
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 250 * time.Millisecond
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Worker{
		url:            cfg.URL,
		reconnectDelay: cfg.ReconnectDelay,
		prefetch:       cfg.Prefetch,
		retryMax:       cfg.RetryMax,
		retryDelay:     cfg.RetryDelay,
		logger:         logger,
		processor:      cfg.Processor,
		observer:       cfg.Observer,
	}
}

func (w *Worker) Name() string {
	return "rabbitmq"
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			w.disconnect()
			return nil
		}

		conn, err := amqp.Dial(w.url)
		if err != nil {
			w.setDisconnected(err)
			w.logger.Warn("rabbitmq connection failed", "err", err)
			if !waitForNextAttempt(ctx, w.reconnectDelay) {
				return nil
			}
			continue
		}

		if err := w.runConnected(ctx, conn); err != nil {
			w.logger.Warn("rabbitmq worker cycle failed", "err", err)
			w.setDisconnected(err)
		}
		w.disconnect()

		if !waitForNextAttempt(ctx, w.reconnectDelay) {
			return nil
		}
	}
}

func (w *Worker) Check(_ context.Context) error {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.conn != nil && !w.conn.IsClosed() {
		return nil
	}
	if w.lastErr == "" {
		return errors.New("not connected")
	}
	return fmt.Errorf("not connected: %s", w.lastErr)
}

func (w *Worker) runConnected(ctx context.Context, conn *amqp.Connection) error {
	channel, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() { _ = channel.Close() }()

	if err := w.setupTopology(channel); err != nil {
		return err
	}

	deliveries, err := channel.Consume(defaultQueue, defaultConsumerTag, false, false, false, false, nil)
	if err != nil {
		return err
	}

	w.setConnected(conn)
	w.logger.Info("rabbitmq consumer connected", "queue", defaultQueue, "prefetch", w.prefetch)

	connCloseCh := conn.NotifyClose(make(chan *amqp.Error, 1))
	channelCloseCh := channel.NotifyClose(make(chan *amqp.Error, 1))
	consumeDone := make(chan error, 1)

	go func() {
		consumeDone <- w.consume(ctx, deliveries)
	}()

	select {
	case <-ctx.Done():
		_ = channel.Cancel(defaultConsumerTag, false)
		return nil
	case err := <-consumeDone:
		return err
	case amqpErr := <-connCloseCh:
		if amqpErr == nil {
			return errors.New("connection closed")
		}
		return amqpErr
	case amqpErr := <-channelCloseCh:
		if amqpErr == nil {
			return errors.New("channel closed")
		}
		return amqpErr
	}
}

func (w *Worker) setupTopology(channel *amqp.Channel) error {
	if err := channel.ExchangeDeclare(defaultExchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := channel.QueueDeclare(defaultQueue, true, false, false, false, nil); err != nil {
		return err
	}
	for _, key := range defaultRoutingKeys {
		if err := channel.QueueBind(defaultQueue, key, defaultExchange, false, nil); err != nil {
			return err
		}
	}
	return channel.Qos(w.prefetch, 0, false)
}

func (w *Worker) consume(ctx context.Context, deliveries <-chan amqp.Delivery) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			if err := w.handleDelivery(ctx, delivery); err != nil {
				w.logger.Warn("rabbitmq delivery handling error", "err", err)
			}
		}
	}
}

func (w *Worker) handleDelivery(ctx context.Context, delivery amqp.Delivery) error {
	job, err := decodeJob(delivery.Body)
	if err != nil {
		w.logger.Warn("invalid conversion payload", "routing_key", delivery.RoutingKey, "err", err)
		return delivery.Reject(false)
	}

	logger := w.jobLogger(job).With("routing_key", delivery.RoutingKey)
	logger.Info("conversion job received")
	start := time.Now()
	jobCtx := appshared.WithCorrelationID(ctx, job.JobID)
	jobCtx, span := otel.Tracer("vms-convert/rabbitmq").Start(jobCtx, "convert_job")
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

	output, err := w.processWithRetry(jobCtx, job)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		w.recordJob(job.MediaType, "requeued", time.Since(start))
		logger.Warn("conversion job failed and will be requeued", "err", err)
		return delivery.Nack(false, true)
	}

	switch output.Outcome {
	case usecaseconversion.ProcessOutcomeConverted,
		usecaseconversion.ProcessOutcomeAlreadyCompleted,
		usecaseconversion.ProcessOutcomeAlreadyProcessing,
		usecaseconversion.ProcessOutcomeAlreadyTerminal,
		usecaseconversion.ProcessOutcomeCaptureNotCompleted,
		usecaseconversion.ProcessOutcomeFailed:
		span.SetAttributes(attribute.String("vms.process_outcome", string(output.Outcome)))
		w.recordJob(job.MediaType, string(output.Outcome), time.Since(start))
		logger.Info("conversion job acknowledged", "outcome", output.Outcome)
		return delivery.Ack(false)
	case usecaseconversion.ProcessOutcomeCompletionPending:
		pendingErr := errors.New("conversion completion cleanup pending")
		span.RecordError(pendingErr)
		span.SetStatus(otelcodes.Error, pendingErr.Error())
		span.SetAttributes(attribute.String("vms.process_outcome", string(output.Outcome)))
		w.recordJob(job.MediaType, string(output.Outcome), time.Since(start))
		logger.Warn("conversion job requeued with completion pending", "outcome", output.Outcome)
		return delivery.Nack(false, true)
	default:
		outcomeErr := fmt.Errorf("unknown process outcome %q", output.Outcome)
		span.RecordError(outcomeErr)
		span.SetStatus(otelcodes.Error, outcomeErr.Error())
		w.recordJob(job.MediaType, "unknown_outcome", time.Since(start))
		logger.Error("conversion job returned unknown outcome", "outcome", output.Outcome)
		return delivery.Nack(false, true)
	}
}

func (w *Worker) processWithRetry(ctx context.Context, job conversionjob.Job) (usecaseconversion.ProcessJobOutput, error) {
	if w.processor == nil {
		return usecaseconversion.ProcessJobOutput{}, errors.New("processor is required")
	}

	var lastErr error
	var leaseStartedAt *time.Time
	var leaseGeneration *uint64
	for attempt := 1; attempt <= w.retryMax; attempt++ {
		attemptLogger := w.jobLogger(job).With("attempt", attempt, "retry_max", w.retryMax)
		attemptLogger.Info("processing conversion job")

		output, err := w.processor.Execute(ctx, usecaseconversion.ProcessJobInput{
			Job:             job,
			LeaseStartedAt:  leaseStartedAt,
			LeaseGeneration: leaseGeneration,
		})
		if err == nil {
			attemptLogger.Info("conversion job attempt completed", "outcome", output.Outcome)
			return output, nil
		}

		lastErr = err
		if currentLease := usecaseconversion.LeaseStartedAtFromError(err); currentLease != nil {
			leaseStartedAt = currentLease
		}
		if currentGeneration := usecaseconversion.LeaseGenerationFromError(err); currentGeneration != nil {
			leaseGeneration = currentGeneration
		}
		if attempt == w.retryMax {
			break
		}

		attemptLogger.Warn("conversion job attempt failed", "err", err)
		w.recordRetry(job.MediaType)
		if !waitForNextAttempt(ctx, w.retryDelay) {
			return usecaseconversion.ProcessJobOutput{}, ctx.Err()
		}
	}

	if lastErr == nil {
		lastErr = errors.New("conversion job failed")
	}
	if errors.Is(lastErr, usecaseconversion.ErrCompletionFinalizationPending) {
		w.jobLogger(job).Warn("conversion job completed but original cleanup is still pending", "retry_max", w.retryMax, "err", lastErr)
		return usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeCompletionPending}, nil
	}
	if leaseGeneration == nil {
		// No claim means this delivery cannot mark a possibly newer attempt failed.
		return usecaseconversion.ProcessJobOutput{}, lastErr
	}
	if err := w.processor.HandleFailure(ctx, usecaseconversion.ProcessJobInput{
		Job:             job,
		LeaseStartedAt:  leaseStartedAt,
		LeaseGeneration: leaseGeneration,
	}, lastErr); err != nil {
		return usecaseconversion.ProcessJobOutput{}, errors.Join(lastErr, err)
	}
	w.jobLogger(job).Warn("conversion job marked failed after retry exhaustion", "retry_max", w.retryMax, "err", lastErr)

	return usecaseconversion.ProcessJobOutput{Outcome: usecaseconversion.ProcessOutcomeFailed}, nil
}

func (w *Worker) jobLogger(job conversionjob.Job) *slog.Logger {
	return w.logger.With(
		"job_id", job.JobID,
		"media_type", job.MediaType,
		"media_id", job.MediaID,
		"source_file_path", job.SourceFilePath,
		"target_file_path", job.TargetFilePath,
	)
}

func (w *Worker) setConnected(conn *amqp.Connection) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.conn = conn
	w.lastErr = ""
	if w.observer != nil {
		w.observer.SetConnected(true)
	}
}

func (w *Worker) setDisconnected(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.conn = nil
	if err != nil {
		w.lastErr = err.Error()
		if w.observer != nil {
			w.observer.SetConnected(false)
		}
		return
	}
	w.lastErr = "disconnected"
	if w.observer != nil {
		w.observer.SetConnected(false)
	}
}

func (w *Worker) disconnect() {
	w.mu.Lock()
	conn := w.conn
	w.conn = nil
	w.mu.Unlock()

	if conn != nil && !conn.IsClosed() {
		_ = conn.Close()
	}
	if w.observer != nil {
		w.observer.SetConnected(false)
	}
}

func (w *Worker) recordJob(mediaType conversionjob.MediaType, status string, duration time.Duration) {
	if w.observer == nil {
		return
	}
	w.observer.RecordJob(string(mediaType), status, duration)
}

func (w *Worker) recordRetry(mediaType conversionjob.MediaType) {
	if w.observer == nil {
		return
	}
	w.observer.RecordRetry(string(mediaType))
}

func waitForNextAttempt(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
