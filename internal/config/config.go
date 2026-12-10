package config

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPPort int
	LogLevel string

	DatabaseGRPCAddr        string
	DatabaseGRPCDialTimeout time.Duration
	RabbitMQURL             string
	RabbitMQPrefetch        int

	MediaStorageDriver string
	MediaBasePath      string
	MediaBucket        string
	MediaPrefix        string
	MediaWorkDir       string
	AWSRegion          string
	AWSS3Endpoint      string
	AWSS3PathStyle     bool
	FFmpegBin          string
	FFprobeBin         string
	ConvertTimeout     time.Duration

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
	return Config{
		HTTPPort:                envInt("PORT", 8090),
		LogLevel:                envString("LOG_LEVEL", "info"),
		DatabaseGRPCAddr:        envString("DATABASE_GRPC_ADDR", "vms-database:50051"),
		DatabaseGRPCDialTimeout: envDuration("DATABASE_GRPC_DIAL_TIMEOUT", 5*time.Second),
		RabbitMQURL:             rabbitMQURL,
		RabbitMQPrefetch:        envInt("RABBITMQ_PREFETCH", 1),
		MediaStorageDriver:      envString("MEDIA_STORAGE_DRIVER", "local"),
		MediaBasePath:           envString("MEDIA_BASE_PATH", "/data/media"),
		MediaBucket:             envString("MEDIA_BUCKET", ""),
		MediaPrefix:             envString("MEDIA_PREFIX", ""),
		MediaWorkDir:            envString("MEDIA_WORKDIR", "/tmp/vms-convert"),
		AWSRegion:               envString("AWS_REGION", ""),
		AWSS3Endpoint:           envString("AWS_S3_ENDPOINT", ""),
		AWSS3PathStyle:          envBool("AWS_S3_FORCE_PATH_STYLE", false),
		FFmpegBin:               envString("FFMPEG_BIN", "ffmpeg"),
		FFprobeBin:              envString("FFPROBE_BIN", "ffprobe"),
		ConvertTimeout:          envDuration("CONVERT_TIMEOUT", 2*time.Minute),
		ConvertRetryMax:         envInt("CONVERT_RETRY_MAX", 3),
		ConvertRetryDelay:       envDuration("CONVERT_RETRY_DELAY", 250*time.Millisecond),
		DepsTimeout:             envDuration("DEPS_TIMEOUT", 250*time.Millisecond),
		ShutdownTimeout:         envDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
		RabbitMQReconnectDelay:  envDuration("RABBITMQ_RECONNECT_DELAY", 2*time.Second),
	}, nil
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
