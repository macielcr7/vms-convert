package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	"github.com/macielcr7/vms-convert/internal/config"
	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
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
	HandleFailure(ctx context.Context, input usecaseconversion.ProcessJobInput, cause error) (usecaseconversion.ProcessJobOutput, error)
}

type Observer interface {
	RecordJob(mediaType, status string, duration time.Duration)
	RecordRetry(mediaType string)
	SetConnected(connected bool)
}

// Config groups the RabbitMQ runtime settings for the worker.
type Config struct {
	URL                 string
	ReconnectDelay      time.Duration
	DialTimeout         time.Duration
	DrainTimeout        time.Duration
	JobTimeout          time.Duration
	FinalizationTimeout time.Duration
	Prefetch            int
	RetryMax            int
	RetryDelay          time.Duration
	BrokerRetryMax      int
	BrokerRetryDelay    time.Duration
	Processor           Processor
	Observer            Observer
}

// Worker mantém a conexão base com o RabbitMQ e consome a fila de conversão.
type Worker struct {
	url                 string
	reconnectDelay      time.Duration
	dialTimeout         time.Duration
	drainTimeout        time.Duration
	jobTimeout          time.Duration
	finalizationTimeout time.Duration
	prefetch            int
	retryMax            int
	retryDelay          time.Duration
	brokerRetryMax      int
	brokerRetryDelay    time.Duration
	logger              *slog.Logger
	processor           Processor
	observer            Observer

	mu      sync.RWMutex
	conn    *amqp.Connection
	lastErr string
}

// NewWorker cria o componente de runtime responsável pela conexão e consumo no RabbitMQ.
func NewWorker(cfg Config, logger *slog.Logger) *Worker {
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 2 * time.Second
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 10 * time.Second
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 5 * time.Minute
	}
	if cfg.FinalizationTimeout <= 0 || cfg.FinalizationTimeout >= cfg.JobTimeout {
		cfg.FinalizationTimeout = min(5*time.Second, cfg.JobTimeout/4)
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
	if cfg.BrokerRetryMax <= 0 {
		cfg.BrokerRetryMax = 5
	}
	if cfg.BrokerRetryDelay <= 0 {
		cfg.BrokerRetryDelay = 15 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Worker{
		url:                 cfg.URL,
		reconnectDelay:      cfg.ReconnectDelay,
		dialTimeout:         cfg.DialTimeout,
		drainTimeout:        cfg.DrainTimeout,
		jobTimeout:          cfg.JobTimeout,
		finalizationTimeout: cfg.FinalizationTimeout,
		prefetch:            cfg.Prefetch,
		retryMax:            cfg.RetryMax,
		retryDelay:          cfg.RetryDelay,
		brokerRetryMax:      cfg.BrokerRetryMax,
		brokerRetryDelay:    cfg.BrokerRetryDelay,
		logger:              logger,
		processor:           cfg.Processor,
		observer:            cfg.Observer,
	}
}

func (w *Worker) Name() string {
	return "rabbitmq"
}

func (w *Worker) Run(ctx context.Context) error {
	if w.prefetch > config.MaxRabbitMQPrefetch {
		return fmt.Errorf("RabbitMQ prefetch exceeds %d", config.MaxRabbitMQPrefetch)
	}
	for ctx.Err() == nil {
		err := w.runSession(ctx)
		w.setDisconnected(err)
		if errors.Is(err, errSessionDrainTimeout) {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		w.logger.Warn("rabbitmq worker cycle failed", "err", err)
		if !waitForNextAttempt(ctx, w.reconnectDelay) {
			return nil
		}
	}
	return nil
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
	if err := setupRetryTopology(channel); err != nil {
		return err
	}
	return channel.Qos(w.prefetch, 0, false)
}

func (w *Worker) consume(ctx context.Context, session consumerSession) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case delivery, ok := <-session.deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := w.handleDelivery(ctx, session, delivery); err != nil {
				return fmt.Errorf("handle delivery: %w", err)
			}
		}
	}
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
