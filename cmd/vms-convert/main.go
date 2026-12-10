package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/macielcr7/vms-convert/internal/app"
	"github.com/macielcr7/vms-convert/internal/config"
	logshared "github.com/macielcr7/vms-convert/internal/infra/log/shared"
	otelsetup "github.com/macielcr7/vms-convert/internal/infra/observability/otel"
)

func main() {
	logger := logshared.New(os.Getenv("LOG_LEVEL"))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		logger.Error("config load failed", "err", err)
		os.Exit(1)
	}

	shutdownOTEL, err := otelsetup.Setup(context.Background(), "vms-convert")
	if err != nil {
		logger.Error("otel setup failed", "err", err)
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownOTEL(shutdownCtx); err != nil {
			logger.Error("otel shutdown failed", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := app.Run(ctx, cfg); err != nil {
		logger.Error("app run failed", "err", err)
		os.Exit(1)
	}
}
