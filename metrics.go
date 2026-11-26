package main

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type workloadMetrics struct {
	broker       string
	queue        string
	messageCount int
	oldestAge    float64
	hasAgeMetric bool
	slaRatio     float64
	target       int
}

// ControllerMetrics exposes a small Prometheus-compatible endpoint without
// adding a registry dependency to this single-binary controller.
type ControllerMetrics struct {
	mu                    sync.RWMutex
	ready                 bool
	price                 float64
	carbon                float64
	gridFresh             bool
	gridSampleTime        time.Time
	reconcileDurationSecs float64
	workloads             map[string]workloadMetrics
	counters              map[string]uint64
}

func NewControllerMetrics() *ControllerMetrics {
	return &ControllerMetrics{
		workloads: make(map[string]workloadMetrics),
		counters:  make(map[string]uint64),
	}
}

func (m *ControllerMetrics) SetReady(ready bool) {
	m.mu.Lock()
	m.ready = ready
	m.mu.Unlock()
}

func (m *ControllerMetrics) SetGrid(price, carbon float64, sampleTime time.Time, fresh bool) {
	m.mu.Lock()
	m.price, m.carbon, m.gridSampleTime, m.gridFresh = price, carbon, sampleTime, fresh
	m.mu.Unlock()
}

func (m *ControllerMetrics) SetReconcileDuration(d time.Duration) {
	m.mu.Lock()
	m.reconcileDurationSecs = d.Seconds()
	m.mu.Unlock()
}

func (m *ControllerMetrics) SetWorkload(namespace, scaledObject string, status QueueSLAStatus, target int) {
	key := namespace + "/" + scaledObject
	m.mu.Lock()
	m.workloads[key] = workloadMetrics{
		broker: status.Broker, queue: status.QueueName,
		messageCount: status.MessageCount, oldestAge: status.OldestMessageAge.Seconds(),
		hasAgeMetric: status.HasAgeMetric, slaRatio: status.SLABreachRatio, target: target,
	}
	m.mu.Unlock()
}

func (m *ControllerMetrics) Inc(name string) {
	m.mu.Lock()
	m.counters[name]++
	m.mu.Unlock()
}

func metricLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `"`, `\"`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return value
}

func (m *ControllerMetrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	ready := 0
	if m.ready {
		ready = 1
	}
	fresh := 0
	if m.gridFresh {
		fresh = 1
	}
	fmt.Fprintf(w, "# HELP carbon_controller_ready Whether this instance currently holds leadership.\n# TYPE carbon_controller_ready gauge\ncarbon_controller_ready %d\n", ready)
	fmt.Fprintf(w, "# HELP carbon_controller_grid_price_eur_per_mwh Latest spot price used for decisions.\n# TYPE carbon_controller_grid_price_eur_per_mwh gauge\ncarbon_controller_grid_price_eur_per_mwh %g\n", m.price)
	fmt.Fprintf(w, "# HELP carbon_controller_grid_carbon_gco2_per_kwh Latest carbon intensity used for decisions.\n# TYPE carbon_controller_grid_carbon_gco2_per_kwh gauge\ncarbon_controller_grid_carbon_gco2_per_kwh %g\n", m.carbon)
	fmt.Fprintf(w, "# HELP carbon_controller_grid_data_fresh Whether the carbon sample is within the configured freshness limit.\n# TYPE carbon_controller_grid_data_fresh gauge\ncarbon_controller_grid_data_fresh %d\n", fresh)
	sampleTimestamp := float64(0)
	if !m.gridSampleTime.IsZero() {
		sampleTimestamp = float64(m.gridSampleTime.Unix())
	}
	fmt.Fprintf(w, "# HELP carbon_controller_grid_sample_timestamp_seconds Timestamp of the carbon sample used.\n# TYPE carbon_controller_grid_sample_timestamp_seconds gauge\ncarbon_controller_grid_sample_timestamp_seconds %g\n", sampleTimestamp)
	fmt.Fprintf(w, "# HELP carbon_controller_reconcile_duration_seconds Duration of the last completed reconcile.\n# TYPE carbon_controller_reconcile_duration_seconds gauge\ncarbon_controller_reconcile_duration_seconds %g\n", m.reconcileDurationSecs)
	fmt.Fprintln(w, "# HELP carbon_controller_queue_messages Current observed queue depth or lag.")
	fmt.Fprintln(w, "# TYPE carbon_controller_queue_messages gauge")
	fmt.Fprintln(w, "# HELP carbon_controller_sla_breach_ratio Current queue urgency ratio, clamped to [0,1].")
	fmt.Fprintln(w, "# TYPE carbon_controller_sla_breach_ratio gauge")
	fmt.Fprintln(w, "# HELP carbon_controller_queue_oldest_message_age_seconds Age of the oldest observed queue message, when available.")
	fmt.Fprintln(w, "# TYPE carbon_controller_queue_oldest_message_age_seconds gauge")
	fmt.Fprintln(w, "# HELP carbon_controller_queue_age_metric_available Whether the broker provided a message age metric.")
	fmt.Fprintln(w, "# TYPE carbon_controller_queue_age_metric_available gauge")
	fmt.Fprintln(w, "# HELP carbon_controller_target_max_replicas Target KEDA maxReplicaCount written by this controller.")
	fmt.Fprintln(w, "# TYPE carbon_controller_target_max_replicas gauge")
	keys := make([]string, 0, len(m.workloads))
	for key := range m.workloads {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := strings.SplitN(key, "/", 2)
		v := m.workloads[key]
		labels := fmt.Sprintf(`namespace="%s",scaled_object="%s",broker="%s",queue="%s"`, metricLabel(parts[0]), metricLabel(parts[1]), metricLabel(v.broker), metricLabel(v.queue))
		fmt.Fprintf(w, "carbon_controller_queue_messages{%s} %d\n", labels, v.messageCount)
		fmt.Fprintf(w, "carbon_controller_sla_breach_ratio{%s} %g\n", labels, v.slaRatio)
		fmt.Fprintf(w, "carbon_controller_queue_oldest_message_age_seconds{%s} %g\n", labels, v.oldestAge)
		ageAvailable := 0
		if v.hasAgeMetric {
			ageAvailable = 1
		}
		fmt.Fprintf(w, "carbon_controller_queue_age_metric_available{%s} %d\n", labels, ageAvailable)
		fmt.Fprintf(w, "carbon_controller_target_max_replicas{%s} %d\n", labels, v.target)
	}
	fmt.Fprintln(w, "# HELP carbon_controller_errors_total Controller errors by operation.")
	fmt.Fprintln(w, "# TYPE carbon_controller_errors_total counter")
	names := make([]string, 0, len(m.counters))
	for name := range m.counters {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Fprintf(w, "carbon_controller_errors_total{operation=\"%s\"} %d\n", metricLabel(name), m.counters[name])
	}
}

func (m *ControllerMetrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", m)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		m.mu.RLock()
		ready := m.ready
		m.mu.RUnlock()
		if !ready {
			http.Error(w, "not leader", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	return mux
}
