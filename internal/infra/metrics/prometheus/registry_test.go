package prometheus

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

func TestRegistryRecordsMetrics(t *testing.T) {
	registry, err := New()
	if err != nil {
		t.Fatalf("New() err=%v", err)
	}

	registry.RecordRetry("recording")
	registry.RecordJob("recording", "converted", 2*time.Second)
	registry.SetConnected(true)

	families, err := registry.registry.Gather()
	if err != nil {
		t.Fatalf("Gather() err=%v", err)
	}

	jobsTotal := findMetricFamily(t, families, "vms_convert_jobs_total")
	if !hasCounterMetric(jobsTotal, map[string]string{"media_type": "recording", "status": "converted"}, 1) {
		t.Fatalf("expected jobs_total metric")
	}

	retryTotal := findMetricFamily(t, families, "vms_convert_retry_total")
	if !hasCounterMetric(retryTotal, map[string]string{"media_type": "recording"}, 1) {
		t.Fatalf("expected retry_total metric")
	}

	connected := findMetricFamily(t, families, "vms_convert_rabbitmq_connected")
	if !hasGaugeValue(connected, 1) {
		t.Fatalf("expected rabbitmq_connected gauge=1")
	}
}

func findMetricFamily(t *testing.T, families []*dto.MetricFamily, name string) *dto.MetricFamily {
	t.Helper()
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("metric family %q not found", name)
	return nil
}

func hasCounterMetric(family *dto.MetricFamily, labels map[string]string, value float64) bool {
	for _, metric := range family.GetMetric() {
		if metric.GetCounter() == nil || metric.GetCounter().GetValue() != value {
			continue
		}
		if hasLabels(metric, labels) {
			return true
		}
	}
	return false
}

func hasGaugeValue(family *dto.MetricFamily, value float64) bool {
	for _, metric := range family.GetMetric() {
		if metric.GetGauge() != nil && metric.GetGauge().GetValue() == value {
			return true
		}
	}
	return false
}

func hasLabels(metric *dto.Metric, labels map[string]string) bool {
	if len(metric.GetLabel()) != len(labels) {
		return false
	}
	for _, pair := range metric.GetLabel() {
		if labels[pair.GetName()] != pair.GetValue() {
			return false
		}
	}
	return true
}
