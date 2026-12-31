/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cacheserver

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Values of the result label of the requests metric.
const (
	resultOK       = "ok"
	resultRefused  = "refused"
	resultFailed   = "failed"
	resultCanceled = "canceled"
)

// Values of the result label of the lookups metric.
const (
	lookupHit     = "hit"
	lookupPartial = "partial"
	lookupMiss    = "miss"
)

// metrics are the server's own. Documented in docs/metrics.md.
type metrics struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	lookups  *prometheus.CounterVec
	saved    prometheus.Counter
	restored prometheus.Counter
	removed  prometheus.Counter
	entries  prometheus.Gauge
	size     prometheus.Gauge
	ready    prometheus.Gauge
}

func newMetrics() *metrics {
	const namespace, subsystem = "forgejo_runner_operator", "cache"
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Namespace: namespace, Subsystem: subsystem, Name: name, Help: help})
	}
	counters := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Subsystem: subsystem, Name: name, Help: help}, labels)
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Namespace: namespace, Subsystem: subsystem, Name: name, Help: help})
	}
	m := &metrics{
		registry: prometheus.NewRegistry(),
		requests: counters("requests_total", "Requests of runners, by operation and result (ok, refused, failed or canceled).", "operation", "result"),
		lookups:  counters("lookups_total", "Restores asked for, by result (hit, partial or miss).", "result"),
		saved:    counter("saved_bytes_total", "Size of the entries saved."),
		restored: counter("restored_bytes_total", "Bytes read from S3 to restore entries."),
		removed:  counter("removed_entries_total", "Entries removed by the cleanup."),
		entries:  gauge("entries", "Entries in the bucket after the last cleanup."),
		size:     gauge("size_bytes", "Size of the entries in the bucket after the last cleanup."),
		ready:    gauge("s3_ready", "1 when the last readiness check could use the bucket, 0 otherwise."),
	}
	m.registry.MustRegister(m.requests, m.lookups, m.saved, m.restored, m.removed, m.entries, m.size, m.ready,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	// A counter that first appears with its first event hides that event from
	// increase().
	for _, result := range []string{lookupHit, lookupPartial, lookupMiss} {
		m.lookups.WithLabelValues(result)
	}
	for _, operation := range []string{"find", "reserve", "upload", "commit", "download", "clean"} {
		for _, result := range []string{resultOK, resultRefused, resultFailed, resultCanceled} {
			m.requests.WithLabelValues(operation, result)
		}
	}
	return m
}

// Metrics serves the server's Prometheus metrics.
func (s *Server) Metrics() http.Handler {
	return promhttp.HandlerFor(s.metrics.registry, promhttp.HandlerOpts{})
}
