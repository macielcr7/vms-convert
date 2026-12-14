package system

import "context"

type AlertSeverity string

const (
	AlertSeverityLow      AlertSeverity = "low"
	AlertSeverityMedium   AlertSeverity = "medium"
	AlertSeverityHigh     AlertSeverity = "high"
	AlertSeverityCritical AlertSeverity = "critical"
)

// Repair alerts use the same discriminator as Database reconciliation and retention.
const (
	RepairAlertTitle    = "Converted media requires repair"
	AlertMediaMissing   = "MEDIA_MISSING"
	AlertStorageWarning = "STORAGE_WARNING"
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
	HasOpenRepair(ctx context.Context, resourceType string, resourceID uint64) (bool, error)
}
