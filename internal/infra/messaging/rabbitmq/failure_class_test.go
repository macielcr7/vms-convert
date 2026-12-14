package rabbitmq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	usecaseconversion "github.com/macielcr7/vms-convert/internal/application/usecase/media/conversion"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	"github.com/macielcr7/vms-convert/internal/infra/service/shared/grpcmeta"
)

func TestFailureClass(t *testing.T) {
	for _, tc := range []struct {
		cause error
		want  string
	}{
		{fmt.Errorf("acquire: %w", mediarepo.ErrConversionStateConflict), "conversion_state_conflict"},
		{mediarepo.ErrMediaNotFound, "media_not_found"},
		{usecaseconversion.ErrTargetPathMismatch, "target_path_mismatch"},
		{errors.Join(usecaseconversion.ErrCompletionFinalizationPending, fs.ErrPermission), "permission_denied"},
		{usecaseconversion.ErrCompletionFinalizationPending, "completion_pending"},
		{fs.ErrNotExist, "file_not_found"},
		{mediasvc.ErrInvalidArtifact, "invalid_artifact"},
		{mediasvc.ErrSizeLimit, "size_limit"},
		{mediasvc.ErrStagingCapacity, "staging_capacity"},
		{context.DeadlineExceeded, "deadline_exceeded"},
		{context.Canceled, "canceled"},
		{grpcmeta.DatabaseError(status.New(codes.DeadlineExceeded, "timeout")), "deadline_exceeded"},
		{grpcmeta.DatabaseError(status.New(codes.Unavailable, "transport")), "grpc_unavailable"},
		{grpcmeta.DatabaseError(status.New(codes.PermissionDenied, "access denied")), "permission_denied"},
		{errors.New("permission denied"), "unclassified"},
	} {
		if got := failureClass("retry_exhausted", tc.cause); got != tc.want {
			t.Errorf("failureClass(%v) = %q, want %q", tc.cause, got, tc.want)
		}
	}
}

func TestHandleDelivery_ExhaustedRetriesKeepSafeCauseAndJobIdentity(t *testing.T) {
	var log bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelWarn}))
	processor := fakeProcessor{execute: func(context.Context, usecaseconversion.ProcessJobInput) (usecaseconversion.ProcessJobOutput, error) {
		cause := grpcmeta.DatabaseError(status.New(codes.InvalidArgument, "private details"))
		return usecaseconversion.ProcessJobOutput{}, fmt.Errorf("mark converting: %w", cause)
	}}
	worker := NewWorker(Config{Processor: processor, BrokerRetryMax: 5}, logger)
	ack := &fakeAcknowledger{}
	delivery := testDelivery(ack)
	delivery.Headers = amqp.Table{retryCountHeader: int64(5), failureClassHeader: "spoofed"}
	session := testDeliverySession(t, func(_ context.Context, msg publication) error {
		h := msg.message.Headers
		if ack.acked || msg.routingKey != deadLetterQueue || !bytes.Equal(msg.message.Body, delivery.Body) ||
			h[failureReasonHeader] != "retry_exhausted" || h[failureClassHeader] != "grpc_invalid_argument" ||
			h[originalRoutingKeyHeader] != delivery.RoutingKey || h[retryCountHeader] != int64(5) || len(h) != 4 {
			t.Fatalf("unexpected DLQ publication: %+v", msg)
		}
		return nil
	})
	if err := worker.handleDelivery(context.Background(), session, delivery); err != nil {
		t.Fatal(err)
	}
	assertAckOnly(t, ack)
	var event map[string]any
	if err := json.Unmarshal(log.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	if event["job_id"] != "job-1" || event["media_id"] != float64(15) || event["media_type"] != "recording" ||
		event["failure_class"] != "grpc_invalid_argument" || event["reason"] != "retry_exhausted" ||
		bytes.Contains(log.Bytes(), []byte("private details")) || bytes.Contains(log.Bytes(), []byte("recordings/")) {
		t.Fatalf("unexpected DLQ log: %s", log.String())
	}
}
