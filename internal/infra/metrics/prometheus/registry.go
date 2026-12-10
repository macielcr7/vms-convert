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
}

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
			Buckets: prom.DefBuckets,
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

	return &Registry{
		registry:           registry,
		jobsTotal:          jobsTotal,
		jobDurationSeconds: jobDurationSeconds,
		retryTotal:         retryTotal,
		rabbitConnected:    rabbitConnected,
	}, nil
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
