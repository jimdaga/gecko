package spanner

import (
	"testing"
	"time"
)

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
