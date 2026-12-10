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
