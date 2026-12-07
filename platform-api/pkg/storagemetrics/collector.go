// Package storagemetrics exports the Spanner change-stream freshness gauge
// for the storage backend.
//
// It records the oldest active change-stream checkpoint
// (gecko_storage_changestream_oldest_checkpoint_timestamp_seconds) into
// the component-base legacyregistry, which only the private Kubernetes
// API port serves at /metrics; the public router has no metrics endpoint.
// The gauge is label-less — CHST-01 adds exactly 1 series — and is
// registered only when the caller selects the Spanner backend, so
// memory/Postgres deployments never export it.
package storagemetrics

import (
	"sync"
	"time"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// descOldestCheckpoint describes the changestream freshness gauge: the
// oldest per-partition change-stream checkpoint across active partitions
// in the Spanner broadcaster. Heartbeat records advance it against an
// idle database, so a stale value means the watch pipeline is stuck.
var descOldestCheckpoint = metrics.NewDesc(
	"gecko_storage_changestream_oldest_checkpoint_timestamp_seconds",
	"Oldest per-partition Spanner change-stream checkpoint across active partition readers, in Unix seconds; advances on heartbeat records, so a stale value means the change-stream watch pipeline is stuck.",
	nil, // variableLabels — label-less (exactly 1 series)
	nil, // constLabels
	metrics.ALPHA,
	"",
)

// changestreamCollector is a pull-style StableCollector:
// CollectWithStability reads the injected accessor at scrape time and
// emits the gauge only while a partition reader is active.
//
//nolint:kubeapilinter // A Prometheus collector is runtime plumbing, not a serialized API type.
type changestreamCollector struct {
	metrics.BaseStableCollector
	oldest func() (time.Time, bool)
}

var _ metrics.StableCollector = &changestreamCollector{}

// DescribeWithStability sends the super-set of descriptors collected by
// this collector.
func (c *changestreamCollector) DescribeWithStability(ch chan<- *metrics.Desc) {
	ch <- descOldestCheckpoint
}

// CollectWithStability reads the oldest active checkpoint and emits it as
// a Unix-seconds gauge; it emits nothing when no partition reader is
// active.
func (c *changestreamCollector) CollectWithStability(ch chan<- metrics.Metric) {
	ts, ok := c.oldest()
	if !ok {
		return
	}
	ch <- metrics.NewLazyConstMetric(descOldestCheckpoint, metrics.GaugeValue, float64(ts.Unix()))
}

var registerMetrics sync.Once

// Register installs the changestream checkpoint collector into the
// component-base legacyregistry, reading the oldest active checkpoint
// from the given accessor at scrape time (pull-style: every gather reads
// a consistent snapshot, and no series is emitted while no partition
// reader is active).
//
// The caller registers only when the Spanner backend is selected, so
// memory/Postgres deployments never export the series; only the private
// Kubernetes API port serves this registry at /metrics (the public router
// has none). legacyregistry is process-global, so the Once prevents
// duplicate-registration panics under repeated calls (including go test
// -count=2).
func Register(oldest func() (time.Time, bool)) {
	registerMetrics.Do(func() {
		legacyregistry.CustomMustRegister(&changestreamCollector{oldest: oldest})
	})
}
