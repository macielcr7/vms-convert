package system

import (
	"context"
	"testing"
)

type alertRepositoryStub struct {
	input UpsertAlertInput
}

func (s *alertRepositoryStub) Upsert(context.Context, UpsertAlertInput) error {
	return nil
}

func (s *alertRepositoryStub) HasOpenRepair(context.Context, string, uint64) (bool, error) {
	return false, nil
}

func TestAlertRepository_InterfaceContract(t *testing.T) {
	var repo AlertRepository = &alertRepositoryStub{}

	err := repo.Upsert(context.Background(), UpsertAlertInput{
		AlertType:    "CONVERSION_FAILED",
		Severity:     AlertSeverityHigh,
		Title:        "Conversão falhou",
		Message:      "ffmpeg failed",
		Source:       "vms-convert",
		ResourceType: "recording",
		ResourceID:   10,
	})
	if err != nil {
		t.Fatalf("Upsert error: %v", err)
	}
}
