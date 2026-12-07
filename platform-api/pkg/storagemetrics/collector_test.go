package storagemetrics

import (
	"testing"
	"time"

	"k8s.io/component-base/metrics/legacyregistry"
)

// Stub state read by the registered collector's oldest accessor at scrape
// time. The collector is registered once per process (sync.Once), so a
// -count=2 rerun mutates this state rather than registering a second
// collector.
var (
	stubOldestCheckpoint = time.Unix(1700000000, 0)
	stubReadersActive    = true
)

// TestChangestreamCollector proves the pull-style emission contract: the
// gauge value equals the accessor's Unix seconds with zero labels, and the
// family is absent from the gather when the accessor reports no active
// readers. Register is called on every run; the package's sync.Once makes
// re-registration a no-op, which is what keeps -count=2 from panicking on
// duplicate registration.
//
// No t.Parallel(): legacyregistry is process-global.
func TestChangestreamCollector(t *testing.T) {
	Register(func() (time.Time, bool) {
		return stubOldestCheckpoint, stubReadersActive
	})

	t.Run("emits the oldest checkpoint as label-less Unix seconds", func(t *testing.T) {
		stubReadersActive = true

		value, labelCount, found := oldestCheckpointGauge(t)
		if !found {
			t.Fatal("gecko_storage_changestream_oldest_checkpoint_timestamp_seconds absent from gather with an active reader")
		}
		if value != 1700000000 {
			t.Errorf("gauge value = %v, want 1700000000 (the stub's Unix seconds)", value)
		}
		if labelCount != 0 {
			t.Errorf("gauge carries %d labels, want 0 (label-less series)", labelCount)
		}
	})

	t.Run("absent when no reader is active", func(t *testing.T) {
		stubReadersActive = false

		if _, _, found := oldestCheckpointGauge(t); found {
			t.Error("family present in gather with no active readers, want absent")
		}
	})
}

// oldestCheckpointGauge gathers the process-global legacy registry and
// returns the value and label count of the (single)
// gecko_storage_changestream_oldest_checkpoint_timestamp_seconds series, or
// found=false when the family is absent (the publicmetrics gather-and-assert
// shape, swapped from counters to gauges).
func oldestCheckpointGauge(t *testing.T) (value float64, labelCount int, found bool) {
	t.Helper()
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "gecko_storage_changestream_oldest_checkpoint_timestamp_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			return metric.GetGauge().GetValue(), len(metric.GetLabel()), true
		}
	}
	return 0, 0, false
}
