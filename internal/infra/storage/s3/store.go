package s3

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

type Config struct {
	Bucket         string
	Prefix         string
	Region         string
	Endpoint       string
	ForcePathStyle bool
}

type Store struct {
	client     *s3.Client
	downloader *manager.Downloader
	uploader   *manager.Uploader
	bucket     string
	prefix     string
}

func New(ctx context.Context, cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("MEDIA_BUCKET is required for s3 storage")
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

	return &Store{
		client:     client,
		downloader: manager.NewDownloader(client),
		uploader:   manager.NewUploader(client),
		bucket:     strings.TrimSpace(cfg.Bucket),
		prefix:     strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
	}, nil
}

func (s *Store) Exists(ctx context.Context, relativePath string) (bool, error) {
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

// Copy snapshots a legacy object into the current conversion generation.
func (s *Store) Copy(ctx context.Context, sourcePath, targetPath string) error {
	source, err := s.objectKey(sourcePath)
	if err != nil {
		return err
	}
	target, err := s.objectKey(targetPath)
	if err != nil {
		return err
	}
	object, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &source})
	if err != nil {
		return fmt.Errorf("get legacy s3 object %q: %w", sourcePath, err)
	}
	defer object.Body.Close()
	_, err = s.uploader.Upload(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: &target, Body: object.Body})
	if err != nil {
		return fmt.Errorf("copy legacy s3 object %q: %w", sourcePath, err)
	}
	return nil
}

func (s *Store) Download(ctx context.Context, relativePath, localPath string) error {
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

	if _, err := s.downloader.Download(ctx, file, &s3.GetObjectInput{
		Bucket: &s.bucket,
		Key:    &key,
	}); err != nil {
		return fmt.Errorf("download s3 object %q: %w", relativePath, err)
	}
	return nil
}

func (s *Store) Upload(ctx context.Context, relativePath, localPath string) error {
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
