package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

const (
	// S3 allows up to 5 GiB in one CopyObject request.
	maxBackendCopyBytes = 5 << 30

	// The uploader buffers parts from the non-seekable copy stream.
	maxStreamingCopyPartSizeBytes = 16 << 20
	maxStreamingCopyConcurrency   = 2
)

// Copy snapshots a legacy object into the current conversion generation.
func (s *Store) Copy(ctx context.Context, sourcePath, targetPath string) error {
	ctx, cancel := s.operationContext(ctx)
	defer cancel()
	source, err := s.objectKey(sourcePath)
	if err != nil {
		return err
	}
	target, err := s.objectKey(targetPath)
	if err != nil {
		return err
	}

	limit := s.objectSizeLimit()
	input := &s3.GetObjectInput{Bucket: &s.bucket, Key: &source}
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: input.Bucket, Key: input.Key})
	if err != nil && (ctx.Err() != nil || !copyFallbackAllowed(err)) {
		return fmt.Errorf("head legacy s3 object %q: %w", sourcePath, err)
	}
	if head != nil {
		if overCopyLimit(head.ContentLength, limit) {
			return fmt.Errorf("copy legacy s3 object %q: %w", sourcePath, mediasvc.ErrSizeLimit)
		}
		// A strong ETag pins the current object using its regular read permission.
		if head.ETag != nil && *head.ETag != "" && *head.ETag != "*" && !strings.HasPrefix(*head.ETag, "W/") {
			input.IfMatch = head.ETag
		} else if head.VersionId != nil && *head.VersionId != "" && *head.VersionId != "null" {
			// The null version can be overwritten while versioning is suspended.
			input.VersionId = head.VersionId
		}

		// CopyObject can enforce the quota only when the inspected source is pinned.
		if head.ContentLength != nil && *head.ContentLength <= maxBackendCopyBytes && (input.IfMatch != nil || input.VersionId != nil) {
			err = s.copyInBackend(ctx, input, target)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil || !copyFallbackAllowed(err) {
				return fmt.Errorf("copy legacy s3 object %q in backend: %w", sourcePath, err)
			}
		}
	}
	return s.copyWithTransfer(ctx, input, sourcePath, target, limit)
}

func (s *Store) copyInBackend(ctx context.Context, source *s3.GetObjectInput, target string) error {
	finish := telemetry.StartStage(ctx, "s3_copy_backend")
	// Keep the path separators and encode reserved characters in the object key.
	key := strings.NewReplacer("%2F", "/", "+", "%20").Replace(url.QueryEscape(*source.Key))
	copySource := *source.Bucket + "/" + key
	if source.VersionId != nil {
		copySource += "?versionId=" + url.QueryEscape(*source.VersionId)
	}
	// Use the binary content type of a streaming PUT and create fresh metadata.
	contentType := "application/octet-stream"
	_, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:            &s.bucket,
		Key:               &target,
		CopySource:        &copySource,
		CopySourceIfMatch: source.IfMatch,
		ContentType:       &contentType,
		MetadataDirective: s3types.MetadataDirectiveReplace,
		TaggingDirective:  s3types.TaggingDirectiveReplace,
	})
	finish(err)
	return err
}

func (s *Store) copyWithTransfer(ctx context.Context, source *s3.GetObjectInput, sourcePath, target string, limit int64) (err error) {
	finish := telemetry.StartStage(ctx, "s3_copy_transfer")
	defer func() { finish(err) }()
	object, err := s.client.GetObject(ctx, source)
	if err != nil {
		return fmt.Errorf("get legacy s3 object %q: %w", sourcePath, err)
	}
	defer object.Body.Close()
	if overCopyLimit(object.ContentLength, limit) {
		return fmt.Errorf("copy legacy s3 object %q: %w", sourcePath, mediasvc.ErrSizeLimit)
	}
	if _, err := s.uploader.Upload(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket,
		Key:    &target,
		Body:   &boundedReader{ctx: ctx, reader: object.Body, remaining: limit},
	}, limitStreamingCopy); err != nil {
		return fmt.Errorf("copy legacy s3 object %q: %w", sourcePath, err)
	}
	return nil
}

func limitStreamingCopy(uploader *manager.Uploader) {
	uploader.PartSize = min(uploader.PartSize, maxStreamingCopyPartSizeBytes)
	uploader.Concurrency = min(uploader.Concurrency, maxStreamingCopyConcurrency)
}

func overCopyLimit(size *int64, limit int64) bool {
	return size != nil && (*size < 0 || *size > limit)
}

func copyFallbackAllowed(err error) bool {
	var status int
	var responseErr interface{ HTTPStatusCode() int }
	if errors.As(err, &responseErr) {
		status = responseErr.HTTPStatusCode()
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusConflict, http.StatusPreconditionFailed:
		return false
	}
	// Only recover from explicit rejections. Transport errors and unclassified
	// server errors leave the outcome of the copy unknown.
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		switch status {
		case http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge, http.StatusTooManyRequests, http.StatusNotImplemented:
			return true
		default:
			return false
		}
	}
	switch apiErr.ErrorCode() {
	case "NotImplemented", "XNotImplemented", "MethodNotAllowed", "UnsupportedOperation", "501", "405":
		return true
	case "EntityTooLarge", "RequestEntityTooLarge", "PayloadTooLarge", "413":
		return true
	case "SlowDown", "Throttling", "ThrottlingException", "TooManyRequests", "TooManyRequestsException", "429":
		return true
	case "InvalidRequest", "InvalidArgument":
		return strings.Contains(strings.ToLower(apiErr.ErrorMessage()), "copy source is larger than the maximum allowable size")
	default:
		return false
	}
}

type boundedReader struct {
	ctx       context.Context
	reader    io.Reader
	remaining int64
}

func (r *boundedReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.remaining < int64(len(p)) {
		p = p[:r.remaining+1]
	}
	n, err := r.reader.Read(p)
	if int64(n) > r.remaining {
		return 0, mediasvc.ErrSizeLimit
	}
	r.remaining -= int64(n)
	return n, err
}
