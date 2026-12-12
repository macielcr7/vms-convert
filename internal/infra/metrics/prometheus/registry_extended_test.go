package prometheus

import (
	"errors"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

func TestDurationCardinalityAndActiveReservations(t *testing.T) {
	r, err := New()
	if err != nil {
		t.Fatal(err)
	}
	r.JobStarted()
	r.AdjustStagingBytes(1024)
	r.ObserveDeliveryAge(3*time.Minute, false)
	r.ObserveDeliveryAge(4*time.Minute, true)
	r.ObserveStage("remux", 4*time.Minute, nil)
	r.ObserveStage("untrusted-job-id", time.Second, errors.New("x"))
	r.RecordJob("recording", "converted", 4*time.Minute)
	families, err := r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if !hasGaugeValue(findMetricFamily(t, families, "vms_convert_jobs_active"), 1) || !hasGaugeValue(findMetricFamily(t, families, "vms_convert_staging_reserved_bytes"), 1024) {
		t.Fatal("active gauges do not reflect in-flight work")
	}
	if !hasHistogram(findMetricFamily(t, families, "vms_convert_stage_duration_seconds"), map[string]string{"stage": "remux", "result": "success"}, 300) ||
		!hasHistogram(findMetricFamily(t, families, "vms_convert_stage_duration_seconds"), map[string]string{"stage": "other", "result": "error"}, 300) ||
		!hasHistogram(findMetricFamily(t, families, "vms_convert_job_duration_seconds"), map[string]string{"media_type": "recording", "status": "converted"}, 300) ||
		!hasHistogram(findMetricFamily(t, families, "vms_convert_request_age_at_delivery_seconds"), map[string]string{"delivery": "redelivery"}, 300) {
		t.Fatal("histogram labels or minute-scale buckets missing")
	}
	r.JobFinished()
	r.AdjustStagingBytes(-1024)
	families, err = r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if !hasGaugeValue(findMetricFamily(t, families, "vms_convert_jobs_active"), 0) || !hasGaugeValue(findMetricFamily(t, families, "vms_convert_active_job_started_timestamp_seconds"), 0) || !hasGaugeValue(findMetricFamily(t, families, "vms_convert_staging_reserved_bytes"), 0) {
		t.Fatal("active gauges not cleared after work")
	}
}

func hasHistogram(family *dto.MetricFamily, labels map[string]string, bucket float64) bool {
	for _, m := range family.Metric {
		if !hasLabels(m, labels) || m.Histogram == nil || m.Histogram.GetSampleCount() != 1 {
			continue
		}
		for _, b := range m.Histogram.Bucket {
			if b.GetUpperBound() == bucket {
				return true
			}
		}
	}
	return false
}
