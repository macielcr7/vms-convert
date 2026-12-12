package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	smithy "github.com/aws/smithy-go"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

func TestStreamingCopyLimitsMultipartBuffers(t *testing.T) {
	for _, test := range []struct {
		name                         string
		partSize, wantPartSize       int64
		concurrency, wantConcurrency int
	}{
		{name: "maximum", partSize: 64 << 20, concurrency: 8, wantPartSize: 16 << 20, wantConcurrency: 2},
		{name: "below caps", partSize: 5 << 20, concurrency: 1, wantPartSize: 5 << 20, wantConcurrency: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			options := manager.Uploader{PartSize: test.partSize, Concurrency: test.concurrency}
			limitStreamingCopy(&options)
			if options.PartSize != test.wantPartSize || options.Concurrency != test.wantConcurrency {
				t.Errorf("streaming copy part size = %d, concurrency = %d", options.PartSize, options.Concurrency)
			}
		})
	}
}

func TestCopyUsesBackendWithEscapedSourceAndIdentity(t *testing.T) {
	for _, fixture := range []struct {
		name, etag, suffix string
	}{
		{name: "current object in versioned bucket", etag: `"legacy"`},
		{name: "no strong ETag", suffix: "?versionId=version%2F%2B%3F%3D"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			calls := make(chan string, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls <- r.Method
				switch r.Method {
				case http.MethodHead:
					if r.URL.Path != "/test-bucket/media/legacy/a +#?%=é.mp4" {
						t.Errorf("HEAD path = %q", r.URL.Path)
					}
					w.Header().Set("Content-Length", "10")
					if fixture.etag != "" {
						w.Header().Set("ETag", fixture.etag)
					}
					w.Header().Set("X-Amz-Version-Id", "version/+?=")
					w.Header().Set("Content-Type", "video/mp4")
					w.Header().Set("X-Amz-Meta-Old", "metadata")
				case http.MethodPut:
					if r.URL.Path != "/test-bucket/media/generation/new.mp4" {
						t.Errorf("COPY destination = %q", r.URL.Path)
					}
					for name, want := range map[string]string{
						"X-Amz-Copy-Source":          "test-bucket/media/legacy/a%20%2B%23%3F%25%3D%C3%A9.mp4" + fixture.suffix,
						"X-Amz-Copy-Source-If-Match": fixture.etag,
						"X-Amz-Metadata-Directive":   "REPLACE",
						"X-Amz-Tagging-Directive":    "REPLACE",
						"X-Amz-Meta-Old":             "",
						"Content-Type":               "application/octet-stream",
					} {
						if got := r.Header.Get(name); got != want {
							t.Errorf("COPY %s = %q, want %q", name, got, want)
						}
					}
					if n, err := io.Copy(io.Discard, r.Body); err != nil || n != 0 {
						t.Errorf("copy request read %d object bytes, %v", n, err)
					}
					_, _ = io.WriteString(w, `<CopyObjectResult><ETag>"target"</ETag></CopyObjectResult>`)
				default:
					t.Errorf("unexpected %s request", r.Method)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			store := newTestStore(t, server.URL, time.Second, 1024)
			store.prefix = "media"
			if err := store.Copy(context.Background(), "legacy/a +#?%=é.mp4", "generation/new.mp4"); err != nil {
				t.Fatal(err)
			}
			assertCopyRequests(t, calls, "HEAD", "PUT")
		})
	}
}

func TestCopyFallsBackOnlyAfterDefiniteRejection(t *testing.T) {
	const payload = "legacy bytes"
	for _, test := range []struct {
		name         string
		headSize     int64
		headStatus   int
		copyStatus   int
		copyCode     string
		copyMessage  string
		copyBody     string
		getStatus    int
		limit        int64
		wantCode     string
		wantSizeErr  bool
		wantRequests string
	}{
		{name: "unsupported copy", copyStatus: 501, wantRequests: "HEAD COPY GET PUT"},
		{name: "incompatible proxy", copyStatus: 501, copyBody: "copy not supported", wantRequests: "HEAD COPY GET PUT"},
		{name: "unsupported head", headStatus: 405, wantRequests: "HEAD GET PUT"},
		{name: "server copy size limit", copyStatus: 400, copyCode: "InvalidRequest", copyMessage: "The specified copy source is larger than the maximum allowable size for a copy source: 5368709120", wantRequests: "HEAD COPY GET PUT"},
		{name: "embedded throttle", copyStatus: 200, copyCode: "SlowDown", wantRequests: "HEAD COPY GET PUT"},
		{name: "source changed", copyStatus: 412, copyCode: "PreconditionFailed", wantCode: "PreconditionFailed", wantRequests: "HEAD COPY"},
		{name: "source changed before fallback", copyStatus: 501, getStatus: 412, wantCode: "PreconditionFailed", wantRequests: "HEAD COPY GET"},
		{name: "source removed", copyStatus: 404, copyCode: "NoSuchVersion", wantCode: "NoSuchVersion", wantRequests: "HEAD COPY"},
		{name: "access denied", copyStatus: 403, copyCode: "AccessDenied", wantCode: "AccessDenied", wantRequests: "HEAD COPY"},
		{name: "unknown server failure", copyStatus: 500, copyCode: "InternalError", wantCode: "InternalError", wantRequests: "HEAD COPY"},
		{name: "generic invalid request", copyStatus: 400, copyCode: "InvalidRequest", copyMessage: "unrelated request error", wantCode: "InvalidRequest", wantRequests: "HEAD COPY"},
		{name: "above copy limit", headSize: maxBackendCopyBytes + 1, limit: maxBackendCopyBytes + 1, getStatus: 412, wantCode: "PreconditionFailed", wantRequests: "HEAD GET"},
		{name: "above store quota", headSize: 2048, wantSizeErr: true, wantRequests: "HEAD"},
		{name: "unreported length", headSize: -1, wantRequests: "HEAD GET PUT"},
		{name: "stream above quota", headSize: -1, limit: 8, wantSizeErr: true, wantRequests: "HEAD GET"},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Restrict SDK retries here so every response is deterministic.
			t.Setenv("AWS_MAX_ATTEMPTS", "1")
			calls := make(chan string, 8)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" {
					calls <- "COPY"
					if test.copyStatus == 0 {
						t.Error("unexpected backend copy attempt")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					w.WriteHeader(test.copyStatus)
					if test.copyCode != "" {
						_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", test.copyCode, test.copyMessage)
					} else if test.copyBody != "" {
						_, _ = io.WriteString(w, test.copyBody)
					}
					return
				}
				calls <- r.Method
				switch r.Method {
				case http.MethodHead:
					if test.headStatus != 0 {
						w.WriteHeader(test.headStatus)
						return
					}
					w.Header().Set("ETag", `"legacy"`)
					w.Header().Set("X-Amz-Version-Id", "test-version")
					size := test.headSize
					if size >= 0 {
						if size == 0 {
							size = int64(len(payload))
						}
						w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
					}
					w.(http.Flusher).Flush()
				case http.MethodGet:
					if test.headStatus == 0 && (r.Header.Get("If-Match") != `"legacy"` || r.URL.Query().Has("versionId")) {
						t.Errorf("GET lost source conditions: If-Match = %q, query = %q", r.Header.Get("If-Match"), r.URL.RawQuery)
					}
					if test.getStatus != 0 {
						w.WriteHeader(test.getStatus)
						_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
						return
					}
					w.(http.Flusher).Flush()
					_, _ = io.WriteString(w, payload)
				case http.MethodPut:
					if data, err := io.ReadAll(r.Body); err != nil || string(data) != payload {
						t.Errorf("PUT payload = %q, err = %v", data, err)
					}
					if got := r.Header.Get("Content-Type"); got != "application/octet-stream" {
						t.Errorf("PUT content type = %q", got)
					}
				default:
					t.Errorf("unexpected method %q", r.Method)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			limit := test.limit
			if limit == 0 {
				limit = 1024
			}
			store := newTestStore(t, server.URL, time.Second, limit)
			err := store.Copy(context.Background(), "source.mp4", "target.mp4")
			switch {
			case test.wantSizeErr:
				if !errors.Is(err, mediasvc.ErrSizeLimit) {
					t.Errorf("copy error = %v, want size limit", err)
				}
			case test.wantCode != "":
				var apiErr smithy.APIError
				if !errors.As(err, &apiErr) || apiErr.ErrorCode() != test.wantCode {
					t.Errorf("copy error = %v, want %q", err, test.wantCode)
				}
			case err != nil:
				t.Errorf("copy failed: %v", err)
			}
			assertCopyRequests(t, calls, strings.Fields(test.wantRequests)...)
		})
	}
}

func assertCopyRequests(t *testing.T, calls chan string, want ...string) {
	t.Helper()
	var got []string
	for len(calls) > 0 {
		got = append(got, <-calls)
	}
	if !slices.Equal(got, want) {
		t.Errorf("requests = %v, want %v", got, want)
	}
}
