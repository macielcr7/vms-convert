package grpcdb

import (
	"context"
	"errors"
	"testing"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	systemrepo "github.com/macielcr7/vms-convert/internal/domain/repository/system"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	"google.golang.org/grpc"
)

type fakeSystemClient struct {
	systempb.VmsDatabaseSystemServiceClient
	request      *systempb.UpsertSystemAlertRequest
	listRequest  *systempb.ListSystemAlertsRequest
	listResponse *systempb.ListSystemAlertsResponse
	err          error
}

func (f *fakeSystemClient) ListSystemAlerts(_ context.Context, in *systempb.ListSystemAlertsRequest, _ ...grpc.CallOption) (*systempb.ListSystemAlertsResponse, error) {
	f.listRequest = in
	return f.listResponse, f.err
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

func TestRepositoryHasOpenRepairBoundsQueryAndMatchesScheduler(t *testing.T) {
	resourceType, resourceID := "replay", uint64(15)
	ctx := appshared.WithCorrelationID(context.Background(), "repair-query")
	makeAlert := func(kind, title string) *systempb.SystemAlert {
		return &systempb.SystemAlert{AlertType: kind, Title: title, Source: "vms-convert", ResourceType: &resourceType,
			ResourceId: &resourceID, Acknowledged: true}
	}
	for _, tc := range []struct {
		kind, title string
		held        bool
	}{
		{"MEDIA_MISSING", "Converted media requires repair", true},
		{"STORAGE_WARNING", "Converted media requires repair", true},
		{"CONVERSION_FAILED", "Converted media requires repair", false},
		{"STORAGE_WARNING", "Unrelated storage warning", false},
	} {
		client := &fakeSystemClient{listResponse: &systempb.ListSystemAlertsResponse{Items: []*systempb.SystemAlert{
			makeAlert("CONVERSION_FAILED", "Conversion failed"),
			makeAlert(tc.kind, tc.title),
		}}}
		held, err := New(client).HasOpenRepair(ctx, resourceType, resourceID)
		if err != nil || held != tc.held {
			t.Fatalf("alert=%+v held=%t err=%v", tc, held, err)
		}
		req := client.listRequest
		if req == nil || req.GetContext().GetSourceService() != "vms-convert" || req.GetContext().GetCorrelationId() != "repair-query" ||
			req.GetSource() != "vms-convert" || req.GetResourceType() != resourceType || req.GetResourceId() != resourceID ||
			req.Resolved == nil || req.GetResolved() || req.Acknowledged != nil || req.GetLimit() != 4 || req.GetOffset() != 0 {
			t.Fatalf("repair query=%v", req)
		}
	}
}

func TestRepositoryHasOpenRepairRejectsInconclusiveReplies(t *testing.T) {
	kind, id := "recording", uint64(42)
	other := &systempb.SystemAlert{Source: "vms-convert", ResourceType: &kind, ResourceId: &id, AlertType: "CONVERSION_FAILED"}
	for _, client := range []*fakeSystemClient{
		{err: errors.New("list unavailable")},
		{},
		{listResponse: &systempb.ListSystemAlertsResponse{Items: []*systempb.SystemAlert{nil}}},
		{listResponse: &systempb.ListSystemAlertsResponse{Items: []*systempb.SystemAlert{{Source: "another service"}}}},
		{listResponse: &systempb.ListSystemAlertsResponse{Items: []*systempb.SystemAlert{other, other, other, other}}},
	} {
		if _, err := New(client).HasOpenRepair(context.Background(), kind, id); err == nil {
			t.Fatalf("unexpected deletion authorization for %+v", client)
		}
	}
	client := &fakeSystemClient{listResponse: &systempb.ListSystemAlertsResponse{}}
	if held, err := New(client).HasOpenRepair(context.Background(), kind, id); held || err != nil {
		t.Fatalf("empty page held=%t err=%v", held, err)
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

func (f *fakeSystemClient) ReportDeviceConnectivity(context.Context, *systempb.ReportDeviceConnectivityRequest, ...grpc.CallOption) (*systempb.ReportDeviceConnectivityResponse, error) {
	return &systempb.ReportDeviceConnectivityResponse{}, nil
}

func (f *fakeSystemClient) ReportDeviceStorage(context.Context, *systempb.ReportDeviceStorageRequest, ...grpc.CallOption) (*systempb.ReportDeviceStorageResponse, error) {
	return &systempb.ReportDeviceStorageResponse{}, nil
}

func (f *fakeSystemClient) ReportDeviceVideoQuality(context.Context, *systempb.ReportDeviceConnectivityRequest, ...grpc.CallOption) (*systempb.ReportDeviceConnectivityResponse, error) {
	return &systempb.ReportDeviceConnectivityResponse{}, nil
}
