package grpcdb

import (
	"context"
	"fmt"
	"strings"

	appshared "github.com/macielcr7/vms-convert/internal/application/service/shared"
	systemrepo "github.com/macielcr7/vms-convert/internal/domain/repository/system"
	commonpb "github.com/macielcr7/vms-proto-go/gen/common"
	systempb "github.com/macielcr7/vms-proto-go/gen/database/system"
	"google.golang.org/grpc"
)

const sourceService = "vms-convert"

type systemClient interface {
	UpsertSystemAlert(ctx context.Context, in *systempb.UpsertSystemAlertRequest, opts ...grpc.CallOption) (*systempb.UpsertSystemAlertResponse, error)
	ListSystemAlerts(ctx context.Context, in *systempb.ListSystemAlertsRequest, opts ...grpc.CallOption) (*systempb.ListSystemAlertsResponse, error)
}

type Repository struct {
	client systemClient
}

func New(client systemClient) *Repository {
	return &Repository{client: client}
}

func (r *Repository) Upsert(ctx context.Context, input systemrepo.UpsertAlertInput) error {
	if r.client == nil {
		return fmt.Errorf("system client is required")
	}

	resourceType := strings.TrimSpace(input.ResourceType)
	req := &systempb.UpsertSystemAlertRequest{
		Context: &commonpb.RequestContext{
			CorrelationId: appshared.CorrelationIDFromContext(ctx),
			SourceService: sourceService,
		},
		AlertType: input.AlertType,
		Severity:  toProtoSeverity(input.Severity),
		Title:     input.Title,
		Message:   input.Message,
		Source:    input.Source,
	}
	if resourceType != "" && input.ResourceID > 0 {
		req.ResourceType = &resourceType
		req.ResourceId = &input.ResourceID
	}
	_, err := r.client.UpsertSystemAlert(ctx, req)
	return mapGRPCError(err)
}

// HasOpenRepair checks one resource, including acknowledged but unresolved alerts.
// Convert emits three deduplicated alert types. A fourth item means that the
// bounded page could hide another alert and cannot authorize deletion.
func (r *Repository) HasOpenRepair(ctx context.Context, resourceType string, resourceID uint64) (bool, error) {
	if r.client == nil {
		return false, fmt.Errorf("system client is required")
	}
	if resourceID == 0 || (resourceType != "recording" && resourceType != "replay") {
		return false, fmt.Errorf("invalid media resource for repair query")
	}
	const limit = 4
	resolved, source := false, sourceService
	response, err := r.client.ListSystemAlerts(ctx, &systempb.ListSystemAlertsRequest{
		Context: &commonpb.RequestContext{
			CorrelationId: appshared.CorrelationIDFromContext(ctx),
			SourceService: sourceService,
		},
		Source: &source, ResourceType: &resourceType, ResourceId: &resourceID,
		Resolved: &resolved, Limit: limit,
	})
	if err != nil {
		return false, mapGRPCError(err)
	}
	if response == nil {
		return false, fmt.Errorf("missing repair alert response")
	}
	for _, alert := range response.GetItems() {
		if alert == nil || alert.GetSource() != sourceService || alert.GetResourceType() != resourceType ||
			alert.GetResourceId() != resourceID || alert.GetResolved() {
			return false, fmt.Errorf("inconsistent repair alert response")
		}
		if alert.GetTitle() == systemrepo.RepairAlertTitle &&
			(alert.GetAlertType() == systemrepo.AlertMediaMissing || alert.GetAlertType() == systemrepo.AlertStorageWarning) {
			return true, nil
		}
	}
	if len(response.GetItems()) >= limit {
		return false, fmt.Errorf("incomplete repair alert response")
	}
	return false, nil
}

func toProtoSeverity(value systemrepo.AlertSeverity) systempb.SystemAlertSeverity {
	switch value {
	case systemrepo.AlertSeverityLow:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_LOW
	case systemrepo.AlertSeverityMedium:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_MEDIUM
	case systemrepo.AlertSeverityHigh:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_HIGH
	case systemrepo.AlertSeverityCritical:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_CRITICAL
	default:
		return systempb.SystemAlertSeverity_SYSTEM_ALERT_SEVERITY_UNSPECIFIED
	}
}

var _ systemrepo.AlertRepository = (*Repository)(nil)
