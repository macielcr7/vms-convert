package prometheus

import (
	"fmt"
	"net/http"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Registry struct {
	registry           *prom.Registry
	jobsTotal          *prom.CounterVec
	jobDurationSeconds *prom.HistogramVec
	retryTotal         *prom.CounterVec
	rabbitConnected    prom.Gauge
	activeJobs         prom.Gauge
	activeJobStarted   prom.Gauge
	stagingReserved    prom.Gauge
	deliveryAge        *prom.HistogramVec
	stageDuration      *prom.HistogramVec
}

var durationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 900, 1800, 3600}

func New() (*Registry, error) {
	registry := prom.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	jobsTotal := prom.NewCounterVec(
		prom.CounterOpts{
			Name: "vms_convert_jobs_total",
			Help: "Total de jobs de conversão processados por status final.",
		},
		[]string{"media_type", "status"},
	)
	jobDurationSeconds := prom.NewHistogramVec(
		prom.HistogramOpts{
			Name:    "vms_convert_job_duration_seconds",
			Help:    "Duração dos jobs de conversão por status final.",
			Buckets: durationBuckets,
		},
		[]string{"media_type", "status"},
	)
	retryTotal := prom.NewCounterVec(
		prom.CounterOpts{
			Name: "vms_convert_retry_total",
			Help: "Total de retries locais por media_type no worker de conversão.",
		},
		[]string{"media_type"},
	)
	rabbitConnected := prom.NewGauge(
		prom.GaugeOpts{
			Name: "vms_convert_rabbitmq_connected",
			Help: "Estado atual da conexão com RabbitMQ (1 conectado, 0 desconectado).",
		},
	)
	activeJobs := prom.NewGauge(prom.GaugeOpts{
		Name: "vms_convert_jobs_active",
		Help: "Entregas em processamento neste processo, incluindo finalização.",
	})
	activeJobStarted := prom.NewGauge(prom.GaugeOpts{
		Name: "vms_convert_active_job_started_timestamp_seconds",
		Help: "Início da entrega ativa neste consumidor serial, ou zero quando ocioso.",
	})
	stagingReserved := prom.NewGauge(prom.GaugeOpts{
		Name: "vms_convert_staging_reserved_bytes",
		Help: "Bytes reservados em staging por este processo; não corresponde ao uso real em disco nem inclui outros processos.",
	})
	deliveryAge := prom.NewHistogramVec(prom.HistogramOpts{
		Name:    "vms_convert_request_age_at_delivery_seconds",
		Help:    "Idade desde requested_at na chegada da entrega; inclui publicação, relógios e, em reentregas, tentativas anteriores.",
		Buckets: []float64{1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 21600, 86400},
	}, []string{"delivery"})
	stageDuration := prom.NewHistogramVec(prom.HistogramOpts{
		Name:    "vms_convert_stage_duration_seconds",
		Help:    "Duração de operações por estágio e resultado.",
		Buckets: durationBuckets,
	}, []string{"stage", "result"})

	if err := registry.Register(jobsTotal); err != nil {
		return nil, fmt.Errorf("register jobsTotal: %w", err)
	}
	if err := registry.Register(jobDurationSeconds); err != nil {
		return nil, fmt.Errorf("register jobDurationSeconds: %w", err)
	}
	if err := registry.Register(retryTotal); err != nil {
		return nil, fmt.Errorf("register retryTotal: %w", err)
	}
	if err := registry.Register(rabbitConnected); err != nil {
		return nil, fmt.Errorf("register rabbitConnected: %w", err)
	}
	for _, collector := range []prom.Collector{activeJobs, activeJobStarted, stagingReserved, deliveryAge, stageDuration, newCgroupCollector()} {
		if err := registry.Register(collector); err != nil {
			return nil, fmt.Errorf("register resource metrics: %w", err)
		}
	}

	return &Registry{
		registry:           registry,
		jobsTotal:          jobsTotal,
		jobDurationSeconds: jobDurationSeconds,
		retryTotal:         retryTotal,
		rabbitConnected:    rabbitConnected,
		activeJobs:         activeJobs,
		activeJobStarted:   activeJobStarted,
		stagingReserved:    stagingReserved,
		deliveryAge:        deliveryAge,
		stageDuration:      stageDuration,
	}, nil
}

func (r *Registry) JobStarted() {
	r.activeJobStarted.SetToCurrentTime()
	r.activeJobs.Inc()
}

func (r *Registry) JobFinished() {
	r.activeJobs.Dec()
	r.activeJobStarted.Set(0)
}

func (r *Registry) AdjustStagingBytes(delta int64) { r.stagingReserved.Add(float64(delta)) }

func (r *Registry) ObserveDeliveryAge(age time.Duration, retry bool) {
	if age < 0 {
		return
	}
	delivery := "initial"
	if retry {
		delivery = "redelivery"
	}
	r.deliveryAge.WithLabelValues(delivery).Observe(age.Seconds())
}

func (r *Registry) ObserveStage(stage string, duration time.Duration, err error) {
	switch stage {
	case "s3_download", "s3_upload", "s3_copy_backend", "s3_copy_transfer", "remux", "probe_source", "probe_target":
	default:
		stage = "other"
	}
	result := "success"
	if err != nil {
		result = "error"
	}
	r.stageDuration.WithLabelValues(stage, result).Observe(duration.Seconds())
}

func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{})
}

func (r *Registry) RecordJob(mediaType, status string, duration time.Duration) {
	r.jobsTotal.WithLabelValues(mediaType, status).Inc()
	r.jobDurationSeconds.WithLabelValues(mediaType, status).Observe(duration.Seconds())
}

func (r *Registry) RecordRetry(mediaType string) {
	r.retryTotal.WithLabelValues(mediaType).Inc()
}

func (r *Registry) SetConnected(connected bool) {
	if connected {
		r.rabbitConnected.Set(1)
		return
	}
	r.rabbitConnected.Set(0)
}
