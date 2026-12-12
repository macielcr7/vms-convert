package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	"github.com/macielcr7/vms-convert/internal/config"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	"github.com/macielcr7/vms-convert/internal/infra/api/httpapi"
	localfs "github.com/macielcr7/vms-convert/internal/infra/filesystem/local"
	"github.com/macielcr7/vms-convert/internal/infra/messaging/rabbitmq"
	prometheusmetrics "github.com/macielcr7/vms-convert/internal/infra/metrics/prometheus"
	ffmpegremux "github.com/macielcr7/vms-convert/internal/infra/remux/ffmpeg"
	mediagrpcdb "github.com/macielcr7/vms-convert/internal/infra/repository/media/grpcdb"
	alertgrpcdb "github.com/macielcr7/vms-convert/internal/infra/repository/system/alert/grpcdb"
	dependencyshared "github.com/macielcr7/vms-convert/internal/infra/service/shared/dependency"
	s3store "github.com/macielcr7/vms-convert/internal/infra/storage/s3"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type App struct {
	cfg        config.Config
	logger     *slog.Logger
	httpServer *http.Server
	components []appshared.RuntimeComponent
}

func New(cfg config.Config, logger *slog.Logger, handler http.Handler, components ...appshared.RuntimeComponent) (*App, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	if handler == nil {
		return nil, fmt.Errorf("handler is required")
	}

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	return &App{
		cfg:        cfg,
		logger:     logger,
		httpServer: server,
		components: components,
	}, nil
}

func Run(ctx context.Context, cfg config.Config) error {
	select {
	case <-ctx.Done():
		return nil
	default:
	}

	logger := slog.Default()
	dbDial, err := mediagrpcdb.Dial(ctx, cfg.DatabaseGRPCAddr, cfg.DatabaseGRPCDialTimeout, cfg.DatabaseGRPCRPCTimeout)
	if err != nil {
		return err
	}
	defer func() { _ = dbDial.Conn.Close() }()

	mediaRepository := mediagrpcdb.New(dbDial.Media)
	alertRepository := alertgrpcdb.New(dbDial.System)
	fileStore, remuxer, err := buildStorageRuntime(ctx, cfg)
	if err != nil {
		return err
	}
	processor := usecaseconversion.ProcessJob{
		MediaRepository: mediaRepository,
		AlertRepository: alertRepository,
		Remuxer:         remuxer,
		FileStore:       fileStore,
		Clock:           appshared.SystemClock{},
	}
	metricsRegistry, err := prometheusmetrics.New()
	if err != nil {
		return err
	}
	rabbitWorker := rabbitmq.NewWorker(rabbitmq.Config{
		URL:                 cfg.RabbitMQURL,
		ReconnectDelay:      cfg.RabbitMQReconnectDelay,
		DialTimeout:         cfg.RabbitMQDialTimeout,
		DrainTimeout:        cfg.ShutdownTimeout,
		JobTimeout:          cfg.ConvertJobTimeout,
		FinalizationTimeout: cfg.ConvertFinalizationTimeout,
		Prefetch:            cfg.RabbitMQPrefetch,
		RetryMax:            cfg.ConvertRetryMax,
		RetryDelay:          cfg.ConvertRetryDelay,
		BrokerRetryMax:      cfg.RabbitMQRetryMax,
		BrokerRetryDelay:    cfg.RabbitMQRetryDelay,
		Processor:           processor,
		Observer:            metricsRegistry,
	}, logger)
	readiness := appshared.NewReadinessService(
		cfg.DepsTimeout,
		dependencyshared.NewTCPChecker("vms-database", cfg.DatabaseGRPCAddr),
		dependencyshared.NewBinaryChecker("ffmpeg", cfg.FFmpegBin),
		dependencyshared.NewBinaryChecker("ffprobe", cfg.FFprobeBin),
		rabbitWorker,
	)
	handler := otelhttp.NewHandler(httpapi.NewRouter(readiness, metricsRegistry.Handler()), "vms-convert-http")
	app, err := New(cfg, logger, handler, rabbitWorker)
	if err != nil {
		return err
	}

	return app.Run(ctx)
}

func buildStorageRuntime(ctx context.Context, cfg config.Config) (mediasvc.FileStore, mediasvc.Remuxer, error) {
	limits := ffmpegremux.Limits{
		MaxInputBytes:  cfg.MediaMaxInputBytes,
		MaxOutputBytes: cfg.MediaMaxOutputBytes,
		MaxJobBytes:    cfg.MediaMaxJobBytes,
		MaxPodBytes:    cfg.MediaMaxPodBytes,
	}
	switch cfg.MediaStorageDriver {
	case "", "local":
		resolver := localfs.NewResolver(cfg.MediaBasePath)
		return localfs.NewStore(resolver, cfg.MediaMaxOutputBytes, cfg.MediaMaxPodBytes), ffmpegremux.NewRemuxer(
			resolver,
			cfg.FFmpegBin,
			cfg.FFprobeBin,
			cfg.ConvertTimeout,
			limits,
		), nil
	case "s3":
		store, err := s3store.New(ctx, s3store.Config{
			Bucket:                 cfg.MediaBucket,
			Prefix:                 cfg.MediaPrefix,
			Region:                 cfg.AWSRegion,
			Endpoint:               cfg.AWSS3Endpoint,
			ForcePathStyle:         cfg.AWSS3PathStyle,
			OperationTimeout:       cfg.MediaOperationTimeout,
			MaxObjectBytes:         cfg.MediaMaxOutputBytes,
			MultipartPartSizeBytes: cfg.MediaS3MultipartPartSizeBytes,
			MultipartConcurrency:   cfg.MediaS3MultipartConcurrency,
		})
		if err != nil {
			return nil, nil, err
		}
		remuxer, err := ffmpegremux.NewS3Remuxer(store, cfg.MediaWorkDir, cfg.FFmpegBin, cfg.FFprobeBin, cfg.ConvertTimeout, limits)
		if err != nil {
			return nil, nil, err
		}
		return store, remuxer, nil
	default:
		return nil, nil, fmt.Errorf("unsupported MEDIA_STORAGE_DRIVER: %q", cfg.MediaStorageDriver)
	}
}

func (a *App) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, len(a.components)+1)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := a.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()

	for _, component := range a.components {
		component := component
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := component.Run(runCtx); err != nil {
				errCh <- fmt.Errorf("%s: %w", component.Name(), err)
			}
		}()
	}

	select {
	case <-runCtx.Done():
		return a.shutdown(&wg, nil)
	case err := <-errCh:
		cancel()
		return a.shutdown(&wg, err)
	}
}

func (a *App) shutdown(wg *sync.WaitGroup, runErr error) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()

	shutdownErr := a.httpServer.Shutdown(shutdownCtx)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-shutdownCtx.Done():
		return errors.Join(runErr, fmt.Errorf("drain runtime: %w", shutdownCtx.Err()))
	}

	if runErr != nil {
		return runErr
	}
	if shutdownErr != nil && !errors.Is(shutdownErr, http.ErrServerClosed) && !errors.Is(shutdownErr, context.Canceled) {
		return shutdownErr
	}
	return nil
}
