package spanner

import (
	"context"
	"testing"
	"time"
)

// checkpointPollInterval spaces out OldestActiveCheckpoint samples inside
// the heartbeat-advancement deadline loop; heartbeats fire every second on
// the emulator test config, so this only avoids a busy loop between them.
const checkpointPollInterval = 100 * time.Millisecond

// checkpointHeartbeatTimeout bounds the heartbeat-advancement deadline
// loop. The native emulator advances within a few seconds, but a
// containerized emulator (the only option on machines without the gcloud
// emulator component) may deliver streaming rows in delayed bursts, so the
// bound is a generous multiple of eventTimeout rather than eventTimeout
// itself.
const checkpointHeartbeatTimeout = 3 * eventTimeout

// TestCheckpointTrackerLifecycle exercises the pure tracker API directly:
// the min-aggregate across registered readers, the removal semantics, and
// removeAll scoping to a single broadcaster instance. It uses bare
// &spannerBroadcaster{} pointers as instance identities — checkpointKey is
// internal and needs no Spanner client.
//
// No t.Parallel(): checkpoints is shared package-level tracker state and
// the empty-tracker assertions assume no concurrent registration.
func TestCheckpointTrackerLifecycle(t *testing.T) {
	older := time.Unix(1700000000, 0).UTC()
	newer := older.Add(10 * time.Second)

	t.Run("min-aggregate with one reader ahead", func(t *testing.T) {
		b := &spannerBroadcaster{}
		kOld := checkpointKey{broadcaster: b, token: "partition-a"}
		kNew := checkpointKey{broadcaster: b, token: "partition-b"}

		checkpoints.register(kOld, older)
		checkpoints.register(kNew, older)
		defer checkpoints.remove(kOld)
		defer checkpoints.remove(kNew)

		checkpoints.update(kNew, newer)

		got, ok := checkpoints.oldest()
		if !ok {
			t.Fatal("oldest() ok=false, want true with two registered readers")
		}
		if !got.Equal(older) {
			t.Errorf("oldest() = %v, want %v (the minimum across readers)", got, older)
		}
	})

	t.Run("remove-one keeps the survivor as oldest", func(t *testing.T) {
		b := &spannerBroadcaster{}
		kOld := checkpointKey{broadcaster: b, token: "partition-a"}
		kNew := checkpointKey{broadcaster: b, token: "partition-b"}

		checkpoints.register(kOld, older)
		checkpoints.register(kNew, newer)
		defer checkpoints.remove(kNew)

		checkpoints.remove(kOld)

		got, ok := checkpoints.oldest()
		if !ok {
			t.Fatal("oldest() ok=false, want true with one surviving reader")
		}
		if !got.Equal(newer) {
			t.Errorf("oldest() = %v, want %v (the surviving reader's checkpoint)", got, newer)
		}
	})

	t.Run("remove-all empties the tracker", func(t *testing.T) {
		b := &spannerBroadcaster{}
		kOld := checkpointKey{broadcaster: b, token: "partition-a"}
		kNew := checkpointKey{broadcaster: b, token: "partition-b"}

		checkpoints.register(kOld, older)
		checkpoints.register(kNew, newer)

		checkpoints.remove(kOld)
		checkpoints.remove(kNew)

		if _, ok := checkpoints.oldest(); ok {
			t.Error("oldest() ok=true, want false with no registered readers")
		}
	})

	t.Run("removeAll drains only that broadcaster instance", func(t *testing.T) {
		b1 := &spannerBroadcaster{}
		b2 := &spannerBroadcaster{}
		k1 := checkpointKey{broadcaster: b1, token: "partition-a"}
		k2 := checkpointKey{broadcaster: b2, token: "partition-b"}

		checkpoints.register(k1, older)
		checkpoints.register(k2, newer)
		defer checkpoints.remove(k2)

		checkpoints.removeAll(b1)

		got, ok := checkpoints.oldest()
		if !ok {
			t.Fatal("oldest() ok=false after removeAll of one instance, want true: another instance's entries must survive")
		}
		if !got.Equal(newer) {
			t.Errorf("oldest() = %v, want %v (the surviving instance's entry)", got, newer)
		}
	})
}

// TestCheckpointHeartbeatAdvancement proves the CHST-01 freshness
// semantics on the emulator: heartbeat records advance the oldest active
// checkpoint against an idle database (no writes are performed), and the
// tracker reports no active readers once the broadcaster is closed. This
// is also the proof of research Assumption A1 — the emulator emits
// heartbeat records on an idle database.
//
// No t.Parallel(): OldestActiveCheckpoint aggregates across all
// broadcasters in the process, and the ok=false-after-Close assertion
// relies on the suite convention that every broadcaster is closed via
// t.Cleanup before the next test runs.
func TestCheckpointHeartbeatAdvancement(t *testing.T) {
	broadcaster, _ := setupBroadcasterWithStore(t)

	// Advance-on-idle: heartbeats fire every second in the emulator test
	// config, so three strictly increasing samples necessarily span at
	// least two heartbeat intervals. The deadline is generous to
	// accommodate emulator latency (the drainUntil shape applied to
	// polling instead of channel draining).
	var samples []time.Time
	deadline := time.Now().Add(checkpointHeartbeatTimeout)
	for len(samples) < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("collected only %d strictly-increasing checkpoint samples within %v; the emulator may not be emitting heartbeat records on an idle database (research Assumption A1)", len(samples), checkpointHeartbeatTimeout)
		}

		ts, ok := OldestActiveCheckpoint()
		if !ok {
			// The root reader registers on goroutine entry; it may not
			// have been scheduled yet.
			time.Sleep(checkpointPollInterval)
			continue
		}
		if len(samples) == 0 || ts.After(samples[len(samples)-1]) {
			samples = append(samples, ts)
			continue
		}
		time.Sleep(checkpointPollInterval)
	}

	// Stop-on-close: the readers exit via ctx.Done and remove themselves,
	// and Close's removeAll guarantees the instance is drained once Close
	// returns. Close is idempotent, so the t.Cleanup close is safe.
	if err := broadcaster.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	if _, ok := OldestActiveCheckpoint(); ok {
		t.Error("OldestActiveCheckpoint() ok=true after Close, want false (no active readers)")
	}
}

// TestCheckpointSweepOnContextCancellation pins the pending-child cleanup:
// when the broadcaster's context is canceled, placeholder entries for
// announced-but-never-launched children (a merge whose second parent never
// reported the record) are removed by the exiting readers, so
// OldestActiveCheckpoint cannot stay pinned at a frontier nobody reads. A
// parent reader with a canceled context never touches the Spanner client —
// it registers, hits ctx.Done, sweeps, and returns — so the test needs no
// emulator.
func TestCheckpointSweepOnContextCancellation(t *testing.T) {
	frontier := time.Unix(1700000200, 0).UTC()
	b := &spannerBroadcaster{}
	// One announced-but-never-launched child (pending, not spawned).
	b.pendingChildren = map[string]int{"never-spawned": 1}
	childKey := checkpointKey{broadcaster: b, token: "never-spawned"}
	checkpoints.register(childKey, frontier)

	// A parent reader for a different partition exits via context
	// cancellation; its exit sweep must remove the pending child's
	// placeholder along with its own entry.
	parentToken := "parent-a"
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.readChangeStream(ctx, &parentToken, frontier.Add(-10*time.Second))

	checkpoints.mu.Lock()
	_, childPresent := checkpoints.entries[childKey]
	parentKey := checkpointKey{broadcaster: b, token: parentToken}
	_, parentPresent := checkpoints.entries[parentKey]
	checkpoints.mu.Unlock()
	if childPresent {
		t.Error("pending child placeholder survived context cancellation; it must be swept (no reader will ever launch for it)")
	}
	if parentPresent {
		t.Error("parent reader entry survived its own exit")
	}
}
