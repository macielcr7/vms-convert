package system

import "context"

type AlertSeverity string

const (
	AlertSeverityLow      AlertSeverity = "low"
	AlertSeverityMedium   AlertSeverity = "medium"
	AlertSeverityHigh     AlertSeverity = "high"
	AlertSeverityCritical AlertSeverity = "critical"
)

type UpsertAlertInput struct {
	AlertType    string
	Severity     AlertSeverity
	Title        string
	Message      string
	Source       string
	ResourceType string
	ResourceID   uint64
}

type AlertRepository interface {
	Upsert(ctx context.Context, input UpsertAlertInput) error
}
