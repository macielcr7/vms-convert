package shared

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeDependency struct {
	name string
	err  error
}

func (d fakeDependency) Name() string { return d.name }
func (d fakeDependency) Check(context.Context) error {
	return d.err
}

func TestReadinessServiceCheck_ReturnsStatuses(t *testing.T) {
	service := NewReadinessService(
		time.Second,
		fakeDependency{name: "database"},
		fakeDependency{name: "rabbitmq", err: errors.New("down")},
	)

	ready, status := service.Check(context.Background())
	if ready {
		t.Fatalf("ready = true")
	}
	if status["database"] != "ok" {
		t.Fatalf("database status = %q", status["database"])
	}
	if status["rabbitmq"] != "down" {
		t.Fatalf("rabbitmq status = %q", status["rabbitmq"])
	}
}

func TestReadinessServiceCheck_WithoutDependenciesIsReady(t *testing.T) {
	service := NewReadinessService(0)

	ready, status := service.Check(context.Background())
	if !ready {
		t.Fatalf("ready = false")
	}
	if len(status) != 0 {
		t.Fatalf("status = %#v", status)
	}
}
