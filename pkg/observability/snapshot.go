package observability

import (
	"github.com/cursus-io/cursus/pkg/observation"
	"github.com/prometheus/client_golang/prometheus"
)

// Start begins independent sequential runtime and storage collection workers.
// The owner must call Close.
// Construction, registration and scraping perform no runtime-source queries.
func (c *Collector) Start() {
	c.worker.Start(c.sample)
	if c.storageWorker != nil {
		c.storageWorker.Start(c.sampleStorage)
	}
}

func (c *Collector) Close() {
	c.worker.Close()
	if c.storageWorker != nil {
		c.storageWorker.Close()
	}
}

// Collect only reads immutable observations. ReadinessSource must be memory-only;
// the broker HealthState satisfies this contract even when its checks are blocked.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ready := c.readiness != nil && c.readiness.IsReady()
	ch <- gauge(c.ready, boolValue(ready))
	if source, ok := c.readiness.(interface{ ObservationStatus() observation.Status }); ok {
		observation.CollectMetrics(ch, "readiness", source.ObservationStatus())
	}
	collectSnapshot(ch, "runtime", c.worker.Snapshot())
	if c.storageWorker != nil {
		collectSnapshot(ch, "storage", c.storageWorker.Snapshot())
	}
}

func collectSnapshot(ch chan<- prometheus.Metric, component string, snapshot observation.Snapshot[[]prometheus.Metric]) {
	observation.CollectMetrics(ch, component, snapshot.Status)
	if !snapshot.Valid() {
		return
	}
	for _, metric := range snapshot.Value {
		ch <- metric
	}
}
