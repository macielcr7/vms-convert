package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

const (
	defaultOperationTimeout = 2 * time.Minute
	defaultMaxObjectBytes   = 2 << 30
	defaultPartSizeBytes    = manager.MinUploadPartSize
	maxPartSizeBytes        = 64 << 20
	defaultPartConcurrency  = 2
	maxPartConcurrency      = 8
)

// Config holds the bucket and transfer settings for the media store.
type Config struct {
	Bucket                 string
	Prefix                 string
	Region                 string
	Endpoint               string
	ForcePathStyle         bool
	OperationTimeout       time.Duration
	MaxObjectBytes         int64
	MultipartPartSizeBytes int64
	MultipartConcurrency   int
}

// Store transfers media objects in the configured bucket.
type Store struct {
	client           *s3.Client
	downloader       *manager.Downloader
	uploader         *manager.Uploader
	bucket           string
	prefix           string
	operationTimeout time.Duration
	maxObjectBytes   int64
}

// New configures media storage and the S3 transfer managers.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("MEDIA_BUCKET is required for s3 storage")
	}
	if cfg.MultipartPartSizeBytes == 0 {
		cfg.MultipartPartSizeBytes = defaultPartSizeBytes
	}
	if cfg.MultipartPartSizeBytes < manager.MinUploadPartSize || cfg.MultipartPartSizeBytes > maxPartSizeBytes {
		return nil, fmt.Errorf("MEDIA_S3_MULTIPART_PART_SIZE_BYTES must be between %d and %d", manager.MinUploadPartSize, maxPartSizeBytes)
	}
	if cfg.MultipartConcurrency == 0 {
		cfg.MultipartConcurrency = defaultPartConcurrency
	}
	if cfg.MultipartConcurrency < 1 || cfg.MultipartConcurrency > maxPartConcurrency {
		return nil, fmt.Errorf("MEDIA_S3_MULTIPART_CONCURRENCY must be between 1 and %d", maxPartConcurrency)
	}

	loaders := make([]func(*awsconfig.LoadOptions) error, 0, 1)
	if strings.TrimSpace(cfg.Region) != "" {
		loaders = append(loaders, awsconfig.WithRegion(strings.TrimSpace(cfg.Region)))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loaders...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(options *s3.Options) {
		options.UsePathStyle = cfg.ForcePathStyle
		if strings.TrimSpace(cfg.Endpoint) != "" {
			options.BaseEndpoint = &cfg.Endpoint
		}
	})

	if cfg.OperationTimeout <= 0 {
		cfg.OperationTimeout = defaultOperationTimeout
	}
	if cfg.MaxObjectBytes <= 0 {
		cfg.MaxObjectBytes = defaultMaxObjectBytes
	}
	return &Store{
		client: client,
		downloader: manager.NewDownloader(client, func(downloader *manager.Downloader) {
			downloader.PartSize = cfg.MultipartPartSizeBytes
			downloader.Concurrency = cfg.MultipartConcurrency
		}),
		uploader: manager.NewUploader(client, func(uploader *manager.Uploader) {
			uploader.PartSize = cfg.MultipartPartSizeBytes
			uploader.Concurrency = cfg.MultipartConcurrency
		}),
		bucket:           strings.TrimSpace(cfg.Bucket),
		prefix:           strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
		operationTimeout: cfg.OperationTimeout,
		maxObjectBytes:   cfg.MaxObjectBytes,
	}, nil
}

func (s *Store) operationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := s.operationTimeout
	if timeout <= 0 {
		timeout = defaultOperationTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func (s *Store) objectSizeLimit() int64 {
	if s.maxObjectBytes <= 0 {
		return defaultMaxObjectBytes
	}
	return s.maxObjectBytes
}

func (s *Store) Exists(ctx context.Context, relativePath string) (bool, error) {
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	key, err := s.objectKey(relativePath)
	if err != nil {
		return false, err
	}

	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: &s.bucket,
		Key:    &key,
	})
	if err == nil {
		return true, nil
	}
	if isNotFound(err) {
		return false, nil
	}
	return false, fmt.Errorf("head s3 object %q: %w", relativePath, err)
}

func (s *Store) Delete(ctx context.Context, relativePath string) error {
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	key, err := s.objectKey(relativePath)
	if err != nil {
		return err
	}

	_, err = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &s.bucket,
		Key:    &key,
	})
	if err != nil {
		return fmt.Errorf("delete s3 object %q: %w", relativePath, err)
	}
	return nil
}

func (s *Store) Download(ctx context.Context, relativePath, localPath string) error {
	return s.DownloadLimited(ctx, relativePath, localPath, s.objectSizeLimit())
}

// DownloadLimited prevents every ranged download write from exceeding maxBytes.
func (s *Store) DownloadLimited(ctx context.Context, relativePath, localPath string, maxBytes int64) (err error) {
	finish := telemetry.StartStage(ctx, "s3_download")
	defer func() { finish(err) }()
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	if maxBytes <= 0 {
		return fmt.Errorf("invalid download limit")
	}
	key, err := s.objectKey(relativePath)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", filepath.Dir(localPath), err)
	}

	file, err := os.Create(localPath)
	if err != nil {
		return fmt.Errorf("create %q: %w", localPath, err)
	}
	defer file.Close()

	if _, err := s.downloader.Download(ctx, &boundedWriterAt{ctx: ctx, file: file, limit: maxBytes}, &s3.GetObjectInput{
		Bucket: &s.bucket,
		Key:    &key,
	}); err != nil {
		_ = file.Close()
		_ = os.Remove(localPath)
		return fmt.Errorf("download s3 object %q: %w", relativePath, err)
	}
	if err := ctx.Err(); err != nil {
		_ = file.Close()
		_ = os.Remove(localPath)
		return err
	}
	return nil
}

type boundedWriterAt struct {
	ctx   context.Context
	file  io.WriterAt
	limit int64
}

func (w *boundedWriterAt) WriteAt(p []byte, off int64) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if off < 0 || off > w.limit || int64(len(p)) > w.limit-off {
		return 0, mediasvc.ErrSizeLimit
	}
	return w.file.WriteAt(p, off)
}

func (s *Store) Upload(ctx context.Context, relativePath, localPath string) (err error) {
	finish := telemetry.StartStage(ctx, "s3_upload")
	defer func() { finish(err) }()
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	key, err := s.objectKey(relativePath)
	if err != nil {
		return err
	}

	file, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("open %q: %w", localPath, err)
	}
	defer file.Close()

	if _, err := s.uploader.Upload(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket,
		Key:    &key,
		Body:   file,
	}); err != nil {
		return fmt.Errorf("upload s3 object %q: %w", relativePath, err)
	}
	return nil
}

func (s *Store) objectKey(relativePath string) (string, error) {
	cleaned, err := cleanRelativePath(relativePath)
	if err != nil {
		return "", err
	}
	if s.prefix == "" {
		return cleaned, nil
	}
	return s.prefix + "/" + cleaned, nil
}

func cleanRelativePath(relativePath string) (string, error) {
	trimmed := strings.TrimSpace(relativePath)
	if trimmed == "" {
		return "", fmt.Errorf("relative path is required")
	}
	normalized := path.Clean(strings.ReplaceAll(trimmed, "\\", "/"))
	if normalized == "." || normalized == "/" || strings.HasPrefix(normalized, "../") || normalized == ".." || path.IsAbs(normalized) {
		return "", fmt.Errorf("invalid relative path: %q", relativePath)
	}
	return normalized, nil
}

func isNotFound(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NotFound", "NoSuchKey", "404":
			return true
		}
	}

	var noSuchKey *s3types.NoSuchKey
	return errors.As(err, &noSuchKey)
}
