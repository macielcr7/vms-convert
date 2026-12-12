package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// MaxRabbitMQPrefetch caps reservations for a worker that handles one delivery at a time.
const MaxRabbitMQPrefetch = 64

type Config struct {
	HTTPPort int
	LogLevel string

	DatabaseGRPCAddr        string
	DatabaseGRPCDialTimeout time.Duration
	DatabaseGRPCRPCTimeout  time.Duration
	RabbitMQURL             string
	RabbitMQPrefetch        int
	RabbitMQDialTimeout     time.Duration
	RabbitMQRetryMax        int
	RabbitMQRetryDelay      time.Duration

	MediaStorageDriver         string
	MediaBasePath              string
	MediaBucket                string
	MediaPrefix                string
	MediaWorkDir               string
	MediaMaxInputBytes         int64
	MediaMaxOutputBytes        int64
	MediaMaxJobBytes           int64
	MediaMaxPodBytes           int64
	MediaOperationTimeout      time.Duration
	AWSRegion                  string
	AWSS3Endpoint              string
	AWSS3PathStyle             bool
	FFmpegBin                  string
	FFprobeBin                 string
	ConvertTimeout             time.Duration
	ConvertJobTimeout          time.Duration
	ConvertFinalizationTimeout time.Duration

	MediaS3MultipartPartSizeBytes int64
	MediaS3MultipartConcurrency   int

	ConvertRetryMax        int
	ConvertRetryDelay      time.Duration
	DepsTimeout            time.Duration
	ShutdownTimeout        time.Duration
	RabbitMQReconnectDelay time.Duration
}

func Load() (Config, error) {
	rabbitMQURL := strings.TrimSpace(os.Getenv("RABBITMQ_URL"))
	if rabbitMQURL == "" {
		return Config{}, errors.New("RABBITMQ_URL is required")
	}

	const mib = int64(1 << 20)
	const gib = int64(1 << 30)
	prefetch := envInt64("RABBITMQ_PREFETCH", 1)
	if prefetch < 1 || prefetch > MaxRabbitMQPrefetch {
		return Config{}, fmt.Errorf("RABBITMQ_PREFETCH must be an integer between 1 and %d", MaxRabbitMQPrefetch)
	}
	multipartConcurrency := envInt64("MEDIA_S3_MULTIPART_CONCURRENCY", 2)
	if multipartConcurrency < 1 || multipartConcurrency > 8 {
		return Config{}, fmt.Errorf("MEDIA_S3_MULTIPART_CONCURRENCY must be an integer between 1 and 8")
	}
	cfg := Config{
		HTTPPort:                   envInt("PORT", 8090),
		LogLevel:                   envString("LOG_LEVEL", "info"),
		DatabaseGRPCAddr:           envString("DATABASE_GRPC_ADDR", "vms-database:50051"),
		DatabaseGRPCDialTimeout:    envDuration("DATABASE_GRPC_DIAL_TIMEOUT", 5*time.Second),
		DatabaseGRPCRPCTimeout:     envDuration("DATABASE_GRPC_RPC_TIMEOUT", 5*time.Second),
		RabbitMQURL:                rabbitMQURL,
		RabbitMQPrefetch:           int(prefetch),
		RabbitMQDialTimeout:        envDuration("RABBITMQ_DIAL_TIMEOUT", 5*time.Second),
		RabbitMQRetryMax:           envInt("RABBITMQ_RETRY_MAX", 5),
		RabbitMQRetryDelay:         envDuration("RABBITMQ_RETRY_DELAY", 15*time.Second),
		MediaStorageDriver:         envString("MEDIA_STORAGE_DRIVER", "local"),
		MediaBasePath:              envString("MEDIA_BASE_PATH", "/data/media"),
		MediaBucket:                envString("MEDIA_BUCKET", ""),
		MediaPrefix:                envString("MEDIA_PREFIX", ""),
		MediaWorkDir:               envString("MEDIA_WORKDIR", "/tmp/vms-convert"),
		MediaMaxInputBytes:         envInt64("MEDIA_MAX_INPUT_BYTES", 2*gib),
		MediaMaxOutputBytes:        envInt64("MEDIA_MAX_OUTPUT_BYTES", 2*gib),
		MediaMaxJobBytes:           envInt64("MEDIA_MAX_JOB_BYTES", 4*gib),
		MediaMaxPodBytes:           envInt64("MEDIA_MAX_POD_BYTES", 8*gib),
		MediaOperationTimeout:      envDuration("MEDIA_OPERATION_TIMEOUT", 2*time.Minute),
		AWSRegion:                  envString("AWS_REGION", ""),
		AWSS3Endpoint:              envString("AWS_S3_ENDPOINT", ""),
		AWSS3PathStyle:             envBool("AWS_S3_FORCE_PATH_STYLE", false),
		FFmpegBin:                  envString("FFMPEG_BIN", "ffmpeg"),
		FFprobeBin:                 envString("FFPROBE_BIN", "ffprobe"),
		ConvertTimeout:             envDuration("CONVERT_TIMEOUT", 2*time.Minute),
		ConvertJobTimeout:          envDuration("CONVERT_JOB_TIMEOUT", 5*time.Minute),
		ConvertFinalizationTimeout: envDuration("CONVERT_FINALIZATION_TIMEOUT", 5*time.Second),
		ConvertRetryMax:            envInt("CONVERT_RETRY_MAX", 3),
		ConvertRetryDelay:          envDuration("CONVERT_RETRY_DELAY", 250*time.Millisecond),
		DepsTimeout:                envDuration("DEPS_TIMEOUT", 250*time.Millisecond),
		ShutdownTimeout:            envDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
		RabbitMQReconnectDelay:     envDuration("RABBITMQ_RECONNECT_DELAY", 2*time.Second),

		MediaS3MultipartPartSizeBytes: envInt64("MEDIA_S3_MULTIPART_PART_SIZE_BYTES", 5*mib),
		MediaS3MultipartConcurrency:   int(multipartConcurrency),
	}

	// Leave time for coordinator handoff before the 15-minute Database lease.
	if cfg.ConvertJobTimeout <= 0 || cfg.ConvertJobTimeout > 14*time.Minute {
		return Config{}, fmt.Errorf("CONVERT_JOB_TIMEOUT must be positive and at most 14m")
	}
	if cfg.ConvertFinalizationTimeout <= 0 || cfg.ConvertFinalizationTimeout >= cfg.ConvertJobTimeout {
		return Config{}, fmt.Errorf("CONVERT_FINALIZATION_TIMEOUT must be positive and shorter than CONVERT_JOB_TIMEOUT")
	}
	if cfg.DatabaseGRPCRPCTimeout <= 0 || cfg.MediaOperationTimeout <= 0 || cfg.RabbitMQDialTimeout <= 0 || cfg.ShutdownTimeout <= 0 {
		return Config{}, fmt.Errorf("Database RPC, storage, RabbitMQ dial and shutdown timeouts must be positive")
	}
	if cfg.RabbitMQRetryMax <= 0 || cfg.RabbitMQRetryDelay < time.Millisecond || cfg.RabbitMQRetryDelay > 24*time.Hour {
		return Config{}, fmt.Errorf("RABBITMQ_RETRY_MAX must be positive and RABBITMQ_RETRY_DELAY must be between 1ms and 24h")
	}
	if cfg.MediaMaxInputBytes <= 0 || cfg.MediaMaxOutputBytes < 512 ||
		max(cfg.MediaMaxInputBytes, cfg.MediaMaxOutputBytes) > cfg.MediaMaxJobBytes || cfg.MediaMaxJobBytes > cfg.MediaMaxPodBytes {
		return Config{}, fmt.Errorf("media limits require positive input, at least 512 output bytes, file limits at most MEDIA_MAX_JOB_BYTES and job limit at most MEDIA_MAX_POD_BYTES")
	}
	if cfg.MediaS3MultipartPartSizeBytes < 5*mib || cfg.MediaS3MultipartPartSizeBytes > 64*mib {
		return Config{}, fmt.Errorf("MEDIA_S3_MULTIPART_PART_SIZE_BYTES must be an integer between %d and %d", 5*mib, 64*mib)
	}
	return cfg, nil
}

func envString(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return strings.TrimSpace(v)
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return i
}

func envInt64(key string, def int64) int64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return n
		}
		return 0
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func envBool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	switch v {
	case "1", "true", "TRUE", "yes", "YES", "y", "Y":
		return true
	case "0", "false", "FALSE", "no", "NO", "n", "N":
		return false
	default:
		return def
	}
}
