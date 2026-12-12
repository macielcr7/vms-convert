package config

import (
	"strings"
	"testing"
)

const testRabbitMQURL = "amqp://broker.example.test:5672/"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("RABBITMQ_URL", "  "+testRabbitMQURL+"  ")
	t.Setenv("RABBITMQ_PREFETCH", "")
	t.Setenv("MEDIA_S3_MULTIPART_PART_SIZE_BYTES", "")
	t.Setenv("MEDIA_S3_MULTIPART_CONCURRENCY", "")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() err=%v", err)
	}
	if cfg.DatabaseGRPCAddr == "" {
		t.Fatalf("expected default DatabaseGRPCAddr")
	}
	if cfg.LogLevel == "" {
		t.Fatalf("expected default LogLevel")
	}
	if cfg.RabbitMQURL != testRabbitMQURL {
		t.Fatal("expected configured RabbitMQ URL with surrounding spaces removed")
	}
	if cfg.DatabaseGRPCDialTimeout <= 0 {
		t.Fatalf("expected positive DatabaseGRPCDialTimeout")
	}
	if cfg.RabbitMQPrefetch != 1 {
		t.Fatalf("expected prefetch=1, got %d", cfg.RabbitMQPrefetch)
	}
	if cfg.MediaS3MultipartPartSizeBytes != 5<<20 || cfg.MediaS3MultipartConcurrency != 2 {
		t.Fatalf("expected 5 MiB parts with concurrency 2, got part size %d and concurrency %d", cfg.MediaS3MultipartPartSizeBytes, cfg.MediaS3MultipartConcurrency)
	}
	if cfg.FFmpegBin == "" || cfg.FFprobeBin == "" {
		t.Fatalf("expected ffmpeg binaries defaults")
	}
	if cfg.ConvertTimeout <= 0 {
		t.Fatalf("expected positive ConvertTimeout")
	}
	if cfg.ShutdownTimeout <= 0 {
		t.Fatalf("expected positive ShutdownTimeout")
	}
	if cfg.RabbitMQReconnectDelay <= 0 {
		t.Fatalf("expected positive RabbitMQReconnectDelay")
	}
	if cfg.ConvertRetryDelay <= 0 {
		t.Fatalf("expected positive ConvertRetryDelay")
	}
}

func TestLoadRequiresRabbitMQURL(t *testing.T) {
	t.Setenv("RABBITMQ_URL", " ")
	if _, err := Load(); err == nil {
		t.Fatal("expected a configuration error for a blank RabbitMQ URL")
	}
}

func TestLoadAcceptsOperationalLimits(t *testing.T) {
	t.Setenv("RABBITMQ_URL", testRabbitMQURL)
	for _, fixture := range []struct {
		name        string
		prefetch    string
		partSize    string
		concurrency string
		wantCount   int
		wantSize    int64
		wantWorkers int
	}{
		{"minimum", "1", "5242880", "1", 1, 5 << 20, 1},
		{"maximum", "64", "67108864", "8", 64, 64 << 20, 8},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			t.Setenv("RABBITMQ_PREFETCH", fixture.prefetch)
			t.Setenv("MEDIA_S3_MULTIPART_PART_SIZE_BYTES", fixture.partSize)
			t.Setenv("MEDIA_S3_MULTIPART_CONCURRENCY", fixture.concurrency)
			cfg, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			if cfg.RabbitMQPrefetch != fixture.wantCount || cfg.MediaS3MultipartPartSizeBytes != fixture.wantSize || cfg.MediaS3MultipartConcurrency != fixture.wantWorkers {
				t.Fatalf("unexpected limits: prefetch=%d, part size=%d, concurrency=%d", cfg.RabbitMQPrefetch, cfg.MediaS3MultipartPartSizeBytes, cfg.MediaS3MultipartConcurrency)
			}
		})
	}
}

func TestLoadRejectsInvalidOperationalLimits(t *testing.T) {
	t.Setenv("RABBITMQ_URL", testRabbitMQURL)
	for key, values := range map[string][]string{
		"RABBITMQ_PREFETCH":                  {"-1", "0", "65", "65536", "18446744073709551616", "invalid"},
		"MEDIA_S3_MULTIPART_PART_SIZE_BYTES": {"0", "5242879", "67108865", "18446744073709551616", "5MiB"},
		"MEDIA_S3_MULTIPART_CONCURRENCY":     {"0", "9", "4294967297", "invalid"},
	} {
		for _, value := range values {
			t.Run(key+"/"+value, func(t *testing.T) {
				t.Setenv(key, value)
				if _, err := Load(); err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("expected %s error, got %v", key, err)
				}
			})
		}
	}
}

func TestLoadRejectsInconsistentBudgets(t *testing.T) {
	t.Setenv("RABBITMQ_URL", testRabbitMQURL)
	for _, fixture := range []struct {
		key     string
		value   string
		message string
	}{
		{"CONVERT_JOB_TIMEOUT", "15m", "CONVERT_JOB_TIMEOUT"},
		{"CONVERT_FINALIZATION_TIMEOUT", "5m", "CONVERT_FINALIZATION_TIMEOUT"},
		{"MEDIA_MAX_JOB_BYTES", "-1", "media limits"},
		{"MEDIA_MAX_POD_BYTES", "invalid", "media limits"},
		{"RABBITMQ_RETRY_DELAY", "0s", "RABBITMQ_RETRY_DELAY"},
	} {
		t.Run(fixture.key, func(t *testing.T) {
			t.Setenv(fixture.key, fixture.value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), fixture.message) {
				t.Fatalf("expected %s error, got %v", fixture.message, err)
			}
		})
	}
}
