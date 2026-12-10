package grpcdb

import (
	"context"
	"testing"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	systemrepo "github.com/macielcr7/vms-convert/internal/domain/repository/system"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	"google.golang.org/grpc"
)

type fakeSystemClient struct {
	request *systempb.UpsertSystemAlertRequest
	err     error
}

func (f *fakeSystemClient) UpsertSystemAlert(_ context.Context, in *systempb.UpsertSystemAlertRequest, _ ...grpc.CallOption) (*systempb.UpsertSystemAlertResponse, error) {
	f.request = in
	return &systempb.UpsertSystemAlertResponse{}, f.err
}

func TestNew_AssignsClient(t *testing.T) {
	client := &fakeSystemClient{}
	repo := New(client)
	if repo == nil || repo.client != client {
		t.Fatalf("repo=%+v", repo)
	}
}

func TestRepositoryUpsert_RequiresClient(t *testing.T) {
	err := New(nil).Upsert(context.Background(), systemrepo.UpsertAlertInput{})
	if err == nil || err.Error() != "system client is required" {
		t.Fatalf("err=%v", err)
	}
}

func TestRepositoryUpsert_MapsRequest(t *testing.T) {
	client := &fakeSystemClient{}
	repo := New(client)
	ctx := appshared.WithCorrelationID(context.Background(), "corr-123")

	err := repo.Upsert(ctx, systemrepo.UpsertAlertInput{
		AlertType:    "CONVERSION_FAILED",
		Severity:     systemrepo.AlertSeverityCritical,
		Title:        "Conversão falhou",
		Message:      "ffmpeg failed",
		Source:       "worker",
		ResourceType: "recording",
		ResourceID:   15,
	})
	if err != nil {
		t.Fatalf("Upsert() err=%v", err)
	}
	if client.request == nil {
		t.Fatalf("expected request")
	}
	if client.request.GetContext().GetCorrelationId() != "corr-123" {
		t.Fatalf("correlation_id=%q", client.request.GetContext().GetCorrelationId())
	}
	if client.request.GetContext().GetSourceService() != sourceService {
		t.Fatalf("source_service=%q", client.request.GetContext().GetSourceService())
	}
	if client.request.GetSeverity() != systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_CRITICAL {
		t.Fatalf("severity=%v", client.request.GetSeverity())
	}
	if client.request.GetResourceType() != "recording" || client.request.GetResourceId() != 15 {
		t.Fatalf("resource_type=%q resource_id=%d", client.request.GetResourceType(), client.request.GetResourceId())
	}
}

func TestRepositoryUpsert_SkipsResourceWhenIncomplete(t *testing.T) {
	client := &fakeSystemClient{}
	repo := New(client)

	err := repo.Upsert(context.Background(), systemrepo.UpsertAlertInput{
		AlertType:    "CONVERSION_FAILED",
		Severity:     systemrepo.AlertSeverityHigh,
		Title:        "Conversão falhou",
		Message:      "ffmpeg failed",
		Source:       "worker",
		ResourceType: "recording",
	})
	if err != nil {
		t.Fatalf("Upsert() err=%v", err)
	}
	if client.request == nil {
		t.Fatalf("expected request")
	}
	if client.request.ResourceType != nil || client.request.ResourceId != nil {
		t.Fatalf("expected resource fields to be nil")
	}
}
