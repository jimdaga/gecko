package spanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/go-logr/logr"
	"google.golang.org/api/iterator"

	"github.com/openshift-online/gecko/orlop/pkg/apiserver/storage"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

type csColumnType struct {
	Name            string           `spanner:"name"`
	Type            spanner.NullJSON `spanner:"type"`
	IsPrimaryKey    bool             `spanner:"is_primary_key"`
	OrdinalPosition int64            `spanner:"ordinal_position"`
}

type csMod struct {
	Keys      spanner.NullJSON `spanner:"keys"`
	NewValues spanner.NullJSON `spanner:"new_values"`
	OldValues spanner.NullJSON `spanner:"old_values"`
}

type csDataChangeRecord struct {
	CommitTimestamp                      time.Time       `spanner:"commit_timestamp"`
	RecordSequence                       string          `spanner:"record_sequence"`
	ServerTransactionID                  string          `spanner:"server_transaction_id"`
	IsLastRecordInTransactionInPartition bool            `spanner:"is_last_record_in_transaction_in_partition"`
	TableName                            string          `spanner:"table_name"`
	ColumnTypes                          []*csColumnType `spanner:"column_types"`
	Mods                                 []*csMod        `spanner:"mods"`
	ModType                              string          `spanner:"mod_type"`
	ValueCaptureType                     string          `spanner:"value_capture_type"`
	NumberOfRecordsInTransaction         int64           `spanner:"number_of_records_in_transaction"`
	NumberOfPartitionsInTransaction      int64           `spanner:"number_of_partitions_in_transaction"`
	TransactionTag                       string          `spanner:"transaction_tag"`
	IsSystemTransaction                  bool            `spanner:"is_system_transaction"`
}

type csHeartbeatRecord struct {
	Timestamp time.Time `spanner:"timestamp"`
}

type csChildPartition struct {
	Token                 string   `spanner:"token"`
	ParentPartitionTokens []string `spanner:"parent_partition_tokens"`
}

type csChildPartitionsRecord struct {
	StartTimestamp  time.Time           `spanner:"start_timestamp"`
	RecordSequence  string              `spanner:"record_sequence"`
	ChildPartitions []*csChildPartition `spanner:"child_partitions"`
}

type csRecord struct {
	DataChangeRecords      []*csDataChangeRecord      `spanner:"data_change_record"`
	HeartbeatRecords       []*csHeartbeatRecord       `spanner:"heartbeat_record"`
	ChildPartitionsRecords []*csChildPartitionsRecord `spanner:"child_partitions_record"`
}

// checkpointKey identifies a single change-stream partition reader: the
// broadcaster instance (the factory creates one broadcaster per resource
// type, all reading the same change stream) plus the partition token. The
// root partition's partitionToken is nil, which maps to the empty string.
type checkpointKey struct {
	broadcaster *spannerBroadcaster
	token       string
}

// checkpointTracker aggregates the per-partition change-stream checkpoints
// (lastTs) of all active partition readers across all broadcaster
// instances in the process. The aggregate is the minimum (oldest)
// checkpoint: a lagging partition pins the freshness signal until it
// catches up or definitively exits.
//
// Entry lifecycle (critical for a truthful freshness signal): register on
// readChangeStream entry, update after each query iteration, and remove
// ONLY on definitive reader exit — partition handoff (sawChildren),
// context cancellation, or broadcaster Close. The error-retry path
// continues the readChangeStream loop without returning, so its deferred
// remove never fires on retry: a stalled reader keeps its entry and the
// minimum cannot jump forward past it (which would mask the stall).
// Conversely, a child's checkpoint is pinned at cpr.StartTimestamp the
// moment its child-partition record is first seen (before any parent can
// exit), and the child reader re-registers at the same key and timestamp
// on entry — cpr.StartTimestamp is >= the parent's lastTs, so the minimum
// stays continuous across both splits and merges.
type checkpointTracker struct {
	mu      sync.Mutex
	entries map[checkpointKey]time.Time
}

func (ct *checkpointTracker) register(key checkpointKey, startTs time.Time) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	ct.entries[key] = startTs
}

func (ct *checkpointTracker) update(key checkpointKey, ts time.Time) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	ct.entries[key] = ts
}

func (ct *checkpointTracker) remove(key checkpointKey) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	delete(ct.entries, key)
}

// removeAll drops every entry belonging to one broadcaster instance. The
// deferred removes in readChangeStream already drain the instance's
// readers on context cancellation; Close calls this after wg.Wait() so
// the instance's entries are guaranteed gone once Close returns.
func (ct *checkpointTracker) removeAll(broadcaster *spannerBroadcaster) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	for key := range ct.entries {
		if key.broadcaster == broadcaster {
			delete(ct.entries, key)
		}
	}
}

// oldest returns the minimum checkpoint across all active readers and
// whether any reader is active.
func (ct *checkpointTracker) oldest() (time.Time, bool) {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	var oldest time.Time
	first := true
	for _, ts := range ct.entries {
		if first || ts.Before(oldest) {
			oldest = ts
			first = false
		}
	}
	return oldest, !first
}

// checkpoints is the process-wide tracker backing OldestActiveCheckpoint.
// One entry exists per active change-stream partition reader.
var checkpoints = checkpointTracker{
	entries: make(map[checkpointKey]time.Time),
}

// OldestActiveCheckpoint returns the oldest (minimum) per-partition
// change-stream checkpoint across all active partition readers of all
// broadcaster instances in the process, and whether any reader is active.
// The value advances on change-stream records (including heartbeats on an
// idle database), so a stale return value means the watch pipeline is
// stuck; false means no partition reader is currently active.
func OldestActiveCheckpoint() (time.Time, bool) {
	return checkpoints.oldest()
}

type spannerBroadcaster struct {
	client                *spanner.Client
	resourceType          string
	tableName             string
	changeStreamName      string
	heartbeatMilliseconds int64
	ctx                   context.Context
	cancel                context.CancelFunc
	scheme                *runtime.Scheme
	gvk                   schema.GroupVersionKind
	logger                logr.Logger

	mu          sync.RWMutex
	subscribers map[int]chan storage.ResourceEvent
	nextID      int
	closed      bool
	lastRV      int64
	wg          sync.WaitGroup

	// pendingChildren tracks child partition tokens during partition merges.
	// When multiple parents merge into one child, each parent independently
	// reports the same child token. The counter tracks how many parents have
	// yet to finish; the child reader starts only when all parents are done.
	pendingChildren map[string]int

	// spawnedChildren records every child token for which a reader goroutine
	// has already been launched. This prevents duplicate goroutines when a
	// parent partition re-queries the change stream and receives the same
	// ChildPartitionsRecord again.
	spawnedChildren map[string]struct{}
}

type spannerBroadcasterConfig struct {
	Client                *spanner.Client
	ResourceType          string
	TableName             string
	ChangeStreamName      string
	Scheme                *runtime.Scheme
	GVK                   schema.GroupVersionKind
	Logger                logr.Logger
	HeartbeatMilliseconds int64 // change-stream heartbeat interval; 0 defaults to 5000
}

func newSpannerBroadcaster(ctx context.Context, config spannerBroadcasterConfig) (*spannerBroadcaster, error) {
	if config.Client == nil {
		return nil, fmt.Errorf("spanner client is required")
	}

	tableName := config.TableName
	if tableName == "" {
		tableName = "resources"
	}

	bCtx, cancel := context.WithCancel(ctx)

	broadcasterLogger := config.Logger
	if broadcasterLogger.GetSink() == nil {
		broadcasterLogger = logr.Discard()
	}

	heartbeat := config.HeartbeatMilliseconds
	if heartbeat <= 0 {
		heartbeat = 5000
	}

	b := &spannerBroadcaster{
		client:                config.Client,
		resourceType:          config.ResourceType,
		tableName:             tableName,
		changeStreamName:      config.ChangeStreamName,
		ctx:                   bCtx,
		cancel:                cancel,
		scheme:                config.Scheme,
		gvk:                   config.GVK,
		logger:                broadcasterLogger,
		heartbeatMilliseconds: heartbeat,
		subscribers:           make(map[int]chan storage.ResourceEvent),
		pendingChildren:       make(map[string]int),
		spawnedChildren:       make(map[string]struct{}),
	}

	startTs := time.Now()
	b.wg.Go(func() {
		b.readChangeStream(bCtx, nil, startTs)
	})

	return b, nil
}

// readChangeStream reads a single change stream partition. Each partition
// tracks its own checkpoint (lastTs) so that a reconnect resumes from where
// this partition left off, not from the most-advanced partition's timestamp.
//
// When a partition yields a ChildPartitionsRecord (split/merge), child
// readers are launched by handleChildPartitionsRecord. The spawnedChildren
// set ensures each child token is started at most once, even if the same
// ChildPartitionsRecord is seen again on a subsequent query iteration.
func (b *spannerBroadcaster) readChangeStream(ctx context.Context, partitionToken *string, startTs time.Time) {
	backoff := time.Second
	lastTs := startTs
	resource := b.gvk.GroupVersion().String() + "/" + b.gvk.Kind

	// Register this partition reader's checkpoint in the shared tracker
	// and remove it only on definitive exit: every return path below is
	// one (ctx.Done at loop top, ctx.Err after the query, ctx.Done inside
	// the retry select, sawChildren handoff) and the error-retry path
	// continues the loop without returning, so the deferred remove never
	// fires on retry. Child readers run this same entry path, registering
	// at cpr.StartTimestamp.
	key := checkpointKey{broadcaster: b}
	if partitionToken != nil {
		key.token = *partitionToken
	}
	checkpoints.register(key, startTs)
	// When the broadcaster's context is canceled, no reader will ever
	// launch for announced-but-never-spawned children (e.g. a merge whose
	// second parent never reported the record): their placeholder entries
	// must not outlive the readers, or OldestActiveCheckpoint keeps
	// returning a handoff frontier nobody reads. Runs on every
	// cancellation exit path; Close's removeAll remains the final
	// backstop. Launched children are left to their own readers.
	defer func() {
		if ctx.Err() != nil {
			b.sweepPendingCheckpoints()
		}
	}()
	defer checkpoints.remove(key)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		params := map[string]any{
			"startTimestamp":        lastTs,
			"endTimestamp":          (*time.Time)(nil),
			"partitionToken":        partitionToken,
			"heartbeatMilliseconds": b.heartbeatMilliseconds,
		}

		stmt := spanner.Statement{
			SQL: fmt.Sprintf(
				"SELECT ChangeRecord FROM READ_%s(start_timestamp => @startTimestamp, end_timestamp => @endTimestamp, partition_token => @partitionToken, heartbeat_milliseconds => @heartbeatMilliseconds)",
				b.changeStreamName,
			),
			Params: params,
		}

		iter := b.client.Single().Query(ctx, stmt)
		sawChildren, err := b.processChangeRecords(ctx, iter, &lastTs, key)
		iter.Stop()
		checkpoints.update(key, lastTs)

		if ctx.Err() != nil {
			return
		}

		if err != nil {
			b.logger.Error(err, "Change stream read error, retrying",
				"resource", resource,
				"backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}

		// A ChildPartitionsRecord signals that this partition has been
		// split or merged. Child readers were started (or already
		// exist) via handleChildPartitionsRecord; this goroutine's
		// slice of the change stream has been handed off.
		if sawChildren {
			return
		}

		backoff = time.Second
	}
}

// processChangeRecords drains the iterator and dispatches each record type.
// It returns sawChildren=true when at least one ChildPartitionsRecord was
// present, signaling that this partition has been split/merged and the
// caller should exit.
//
// The tracker is updated per record batch (per row), not only when this
// function returns: a change-stream query with no end timestamp stays open
// streaming records — heartbeat records keep an idle partition's stream
// alive — so a post-return-only update would leave the tracker pinned at
// the reader's start timestamp for the whole life of a long-lived
// partition, reporting a false stale checkpoint.
func (b *spannerBroadcaster) processChangeRecords(ctx context.Context, iter *spanner.RowIterator, lastTs *time.Time, key checkpointKey) (sawChildren bool, err error) {
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return sawChildren, nil
		}
		if err != nil {
			return sawChildren, err
		}

		var records []*csRecord
		if err := row.Column(0, &records); err != nil {
			continue
		}

		for _, rec := range records {
			for _, dcr := range rec.DataChangeRecords {
				b.handleDataChangeRecord(dcr)
				if dcr.CommitTimestamp.After(*lastTs) {
					*lastTs = dcr.CommitTimestamp
				}
			}

			for _, hr := range rec.HeartbeatRecords {
				if hr.Timestamp.After(*lastTs) {
					*lastTs = hr.Timestamp
				}
			}

			for _, cpr := range rec.ChildPartitionsRecords {
				b.handleChildPartitionsRecord(ctx, cpr)
				if cpr.StartTimestamp.After(*lastTs) {
					*lastTs = cpr.StartTimestamp
				}
				sawChildren = true
			}
		}
		checkpoints.update(key, *lastTs)
	}
}

func (b *spannerBroadcaster) handleDataChangeRecord(dcr *csDataChangeRecord) {
	var eventType storage.EventType
	switch dcr.ModType {
	case "INSERT":
		eventType = storage.EventAdded
	case "UPDATE":
		eventType = storage.EventModified
	case "DELETE":
		eventType = storage.EventDeleted
	default:
		return
	}

	for _, m := range dcr.Mods {
		keys, err := csModToMap(m.Keys)
		if err != nil {
			continue
		}

		resourceType, _ := keys["resource_type"].(string)
		if resourceType != b.resourceType {
			continue
		}

		contextFilter, _ := keys["context_filter"].(string)

		// For DELETE, new_values is empty — read from old_values instead
		var values map[string]any
		if dcr.ModType == "DELETE" {
			values, err = csModToMap(m.OldValues)
		} else {
			values, err = csModToMap(m.NewValues)
		}
		if err != nil {
			continue
		}

		rv, _ := jsonInt64(values["resource_version"])

		objectData := values["data"]
		if objectData == nil {
			continue
		}
		var objectDataBytes []byte
		switch v := objectData.(type) {
		case string:
			objectDataBytes = []byte(v)
		default:
			objectDataBytes, err = json.Marshal(v)
			if err != nil {
				continue
			}
		}

		obj, err := b.reconstructObject(objectDataBytes)
		if err != nil {
			continue
		}

		obj.SetResourceVersion(strconv.FormatInt(rv, 10))

		event := storage.ResourceEvent{
			Type:               eventType,
			ResourceVersion:    strconv.FormatInt(rv, 10),
			Object:             obj,
			ContextFilterValue: contextFilter,
		}

		b.broadcastToSubscribers(event)

		b.mu.Lock()
		if rv > b.lastRV {
			b.lastRV = rv
		}
		b.mu.Unlock()
	}
}

func csModToMap(nj spanner.NullJSON) (map[string]any, error) {
	if !nj.Valid {
		return nil, fmt.Errorf("null JSON")
	}
	data, err := json.Marshal(nj.Value)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func jsonInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case string:
		i, err := strconv.ParseInt(n, 10, 64)
		return i, err == nil
	default:
		return 0, false
	}
}

// sweepPendingCheckpoints removes placeholder checkpoint entries for child
// partitions that were announced but never launched. It runs when the
// broadcaster's context is canceled: no reader will ever start for those
// children, and a lingering placeholder would keep OldestActiveCheckpoint
// pinned at a handoff frontier nobody reads. Launched children
// (spawnedChildren) are left to their own readers' removal.
func (b *spannerBroadcaster) sweepPendingCheckpoints() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for token := range b.pendingChildren {
		checkpoints.remove(checkpointKey{broadcaster: b, token: token})
	}
}

func (b *spannerBroadcaster) handleChildPartitionsRecord(ctx context.Context, cpr *csChildPartitionsRecord) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, cp := range cpr.ChildPartitions {
		token := cp.Token
		startTs := cpr.StartTimestamp

		// Skip tokens for which a reader goroutine was already launched.
		if _, exists := b.spawnedChildren[token]; exists {
			continue
		}

		if _, exists := b.pendingChildren[token]; !exists {
			b.pendingChildren[token] = len(cp.ParentPartitionTokens)
			// Pin the child's checkpoint from the moment its record is
			// first seen — before any parent can exit and, for merges,
			// before the last parent triggers the reader launch. This
			// covers both handoff gaps: the split case (the child
			// goroutine may be scheduled only after the parent's deferred
			// remove) and the merge case (the first of several parents
			// exits while a lagging sibling has not yet seen the record).
			// Until the child reader registers itself at the same key and
			// start timestamp, this placeholder keeps the minimum pinned
			// at the handoff frontier instead of jumping forward past it
			// or reporting no active readers.
			checkpoints.register(checkpointKey{broadcaster: b, token: token}, startTs)
		}
		b.pendingChildren[token]--

		if b.pendingChildren[token] <= 0 {
			delete(b.pendingChildren, token)
			b.spawnedChildren[token] = struct{}{}
			b.wg.Go(func() {
				b.readChangeStream(ctx, &token, startTs)
			})
		}
	}
}

func (b *spannerBroadcaster) reconstructObject(data []byte) (client.Object, error) {
	if b.scheme == nil || b.gvk.Empty() {
		obj := &unstructured.Unstructured{}
		if err := json.Unmarshal(data, &obj.Object); err != nil {
			return nil, err
		}
		return obj, nil
	}

	obj, err := b.scheme.New(b.gvk)
	if err != nil {
		unstruct := &unstructured.Unstructured{}
		if err := json.Unmarshal(data, &unstruct.Object); err != nil {
			return nil, err
		}
		unstruct.SetGroupVersionKind(b.gvk)
		return unstruct, nil
	}

	if err := json.Unmarshal(data, obj); err != nil {
		return nil, fmt.Errorf("failed to unmarshal into typed object: %w", err)
	}

	obj.GetObjectKind().SetGroupVersionKind(b.gvk)

	clientObj, ok := obj.(client.Object)
	if !ok {
		return nil, fmt.Errorf("object does not implement client.Object")
	}

	return clientObj, nil
}

func (b *spannerBroadcaster) broadcastToSubscribers(event storage.ResourceEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for id, ch := range b.subscribers {
		select {
		case ch <- event:
		default:
			// Channel full — cancel this watch so the controller knows to relist
			close(ch)
			delete(b.subscribers, id)
		}
	}
}

func (b *spannerBroadcaster) Broadcast(event storage.ResourceEvent) {
}

func (b *spannerBroadcaster) Subscribe(sinceResourceVersion string) (<-chan storage.ResourceEvent, func(), error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, nil, fmt.Errorf("broadcaster is closed")
	}

	id := b.nextID
	b.nextID++

	// Internal channel receives live events immediately
	liveCh := make(chan storage.ResourceEvent, 100)
	b.subscribers[id] = liveCh
	b.mu.Unlock()

	// Output channel returned to caller — events arrive in order
	outCh := make(chan storage.ResourceEvent, 100)

	go func() {
		defer close(outCh)

		var lastReplayedRV int64
		if sinceResourceVersion != "" {
			var ok bool
			lastReplayedRV, ok = b.sendHistoricalEvents(outCh, sinceResourceVersion)
			if !ok {
				b.unsubscribe(id)
				return
			}
		}

		for event := range liveCh {
			if lastReplayedRV > 0 {
				rv, _ := strconv.ParseInt(event.ResourceVersion, 10, 64)
				if rv <= lastReplayedRV {
					continue
				}
			}
			select {
			case outCh <- event:
			default:
				b.unsubscribe(id)
				return
			}
		}
	}()

	stopFunc := func() {
		b.unsubscribe(id)
	}

	return outCh, stopFunc, nil
}

// sendHistoricalEvents replays events since the given RV. Returns the last
// replayed RV (for deduplication against live events) and false if the output
// channel is full (watch should be canceled).
func (b *spannerBroadcaster) sendHistoricalEvents(outCh chan storage.ResourceEvent, sinceResourceVersion string) (int64, bool) {
	rv, err := strconv.ParseInt(sinceResourceVersion, 10, 64)
	if err != nil {
		return 0, true
	}

	stmt := spanner.Statement{
		SQL: fmt.Sprintf(
			"SELECT resource_version, data, context_filter FROM %s WHERE resource_type = @resourceType AND resource_version > @sinceRV ORDER BY resource_version ASC LIMIT 1000",
			b.tableName,
		),
		Params: map[string]any{
			"resourceType": b.resourceType,
			"sinceRV":      rv,
		},
	}

	iter := b.client.Single().Query(b.ctx, stmt)
	defer iter.Stop()

	var lastRV int64
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return lastRV, true
		}

		var eventRV int64
		var objectDataJSON spanner.NullJSON
		var contextFilter string
		if err := row.Columns(&eventRV, &objectDataJSON, &contextFilter); err != nil {
			continue
		}

		objectDataBytes, err := json.Marshal(objectDataJSON.Value)
		if err != nil {
			continue
		}

		obj, err := b.reconstructObject(objectDataBytes)
		if err != nil {
			continue
		}

		obj.SetResourceVersion(strconv.FormatInt(eventRV, 10))

		event := storage.ResourceEvent{
			Type:               storage.EventAdded,
			ResourceVersion:    strconv.FormatInt(eventRV, 10),
			Object:             obj,
			ContextFilterValue: contextFilter,
		}

		select {
		case outCh <- event:
			lastRV = eventRV
		default:
			return lastRV, false
		}
	}
	return lastRV, true
}

func (b *spannerBroadcaster) unsubscribe(id int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if ch, exists := b.subscribers[id]; exists {
		close(ch)
		delete(b.subscribers, id)
	}
}

func (b *spannerBroadcaster) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}

	b.closed = true
	b.cancel()

	for id, ch := range b.subscribers {
		close(ch)
		delete(b.subscribers, id)
	}
	b.mu.Unlock()

	b.wg.Wait()

	// The deferred removes in readChangeStream already drained this
	// instance's readers on context cancellation; removeAll guarantees the
	// instance's entries are gone when Close returns.
	checkpoints.removeAll(b)

	return nil
}

var _ storage.EventBroadcaster = (*spannerBroadcaster)(nil)
