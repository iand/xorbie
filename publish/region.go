package publish

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/iand/xorbie/coordt"
)

// The Region state machine publishes a set of keys to a region of nodes.
//
// It owns an inner publish [Pool] and creates one publish run per key in it using
// the [Static] strategy. It builds each key's publish message from the injected record
// source. The pool is capped at maxInFlight, so no more than that many per-key
// publishes run at once; the rest are held until a slot frees. Each key is offered the
// r nodes closest to it, so an over-large region never stores a key with more than r
// nodes.
//
// A key's publish succeeds only when every one of its nodes stores the record; the first node
// failure or timeout fails that key. Once every key has been published it emits
// [StateRegionFinished], reporting for each key the nodes it contacted and the error its publish
// failed with, if any.
type Region[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// aid is the unique id of this region state machine
	aid coordt.ActivityID

	// cfg is a copy of the optional configuration supplied to the state machine
	cfg RegionConfig

	// keys is the snapshot of keys to publish
	keys []K

	// nodes is the node set from which each key's closest nodes are chosen
	nodes []N

	// recordSource builds the message that stores a key
	recordSource func(k K) M

	// pool is the inner publish pool that manages the per-key publish runs
	pool *Pool[K, N, M]

	// cursor is the index of the next key to hand to the pool
	cursor int

	// completed is the number of per-key publish runs that have reported an outcome
	completed int

	// childKey maps the id of each per-key publish run to the index of its key
	childKey map[coordt.ActivityID]int

	// results holds the outcome of each key, indexed by the key's position in keys
	results []RegionKeyResult[K, N]
}

// RegionKeyResult reports the outcome of publishing one region key.
type RegionKeyResult[K kad.Key[K], N kad.NodeID[K]] struct {
	// Key is the key that was published.
	Key K

	// Contacted holds every node asked to store the key, successful or not.
	Contacted []N

	// Errors is keyed by the string form of a contacted node and holds the error it returned.
	Errors map[string]struct {
		Node N     // a node from the Contacted slice
		Err  error // the error that happened when contacting that Node
	}

	// Err is non-nil when the publish for this key failed, wrapping [ErrDidNotStart] or [ErrTimeout] where one applies.
	Err error
}

// RegionConfig specifies the configuration for a [Region].
type RegionConfig struct {
	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// Replication is the number of closest nodes each key is stored with.
	Replication int

	// MaxInFlight is the greatest number of per-key publishes that may be in flight at once.
	MaxInFlight int
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *RegionConfig) Validate() error {
	if cfg.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "RegionPublishConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}
	if cfg.Replication < 1 {
		return &coordt.ConfigurationError{
			Component: "RegionPublishConfig",
			Err:       fmt.Errorf("replication must be greater than zero"),
		}
	}
	if cfg.MaxInFlight < 1 {
		return &coordt.ConfigurationError{
			Component: "RegionPublishConfig",
			Err:       fmt.Errorf("max in flight must be greater than zero"),
		}
	}
	return nil
}

// DefaultRegionPublishConfig returns the default configuration options for a [Region].
// Options may be overridden before passing to [NewRegionPublish].
func DefaultRegionPublishConfig() *RegionConfig {
	return &RegionConfig{
		Tracer:      coordt.NoopTracer(),
		Replication: 20, // MAGIC
		MaxInFlight: 16, // MAGIC
	}
}

// NewRegionPublish creates a state machine that publishes each key in keys with the closest nodes drawn from nodes.
func NewRegionPublish[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](aid coordt.ActivityID, self N, keys []K, nodes []N, recordSource func(k K) M, cfg *RegionConfig) (*Region[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultRegionPublishConfig()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if recordSource == nil {
		return nil, &coordt.ConfigurationError{
			Component: "RegionPublish",
			Err:       fmt.Errorf("record source must not be nil"),
		}
	}

	poolCfg := DefaultPoolConfig()
	poolCfg.Tracer = cfg.Tracer
	poolCfg.Concurrency = cfg.MaxInFlight

	pool, err := NewPool[K, N, M](self, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create publish pool: %w", err)
	}

	results := make([]RegionKeyResult[K, N], len(keys))
	for i, k := range keys {
		results[i].Key = k
	}

	return &Region[K, N, M]{
		aid:          aid,
		cfg:          *cfg,
		keys:         keys,
		nodes:        nodes,
		recordSource: recordSource,
		pool:         pool,
		childKey:     map[coordt.ActivityID]int{},
		results:      results,
	}, nil
}

// Handles reports whether the per-key publish with the id childID belongs to this region.
func (rp *Region[K, N, M]) Handles(childID coordt.ActivityID) bool {
	_, ok := rp.childKey[childID]
	return ok
}

// Advance advances the state of the publish state machine.
func (rp *Region[K, N, M]) Advance(ctx context.Context, now time.Time, ev RegionEvent) (out RegionState) {
	ctx, span := coordt.StartSpan(ctx, rp.cfg.Tracer, "RegionPublish.Advance")
	coordt.SetInEvent(span, ev)
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(
				coordt.AttrOutEvent(out),
				attribute.Int("cursor", rp.cursor),
				attribute.Int("keys", len(rp.keys)),
				attribute.Int("completed", rp.completed),
			)
		}
		span.End()
	}()

	switch ev := ev.(type) {
	case *EventRegionPoll:
		return rp.advancePool(ctx, now, rp.nextPoolEvent())
	case *EventRegionStoreRecordSuccess[K, N, M]:
		return rp.advancePool(ctx, now, &EventPoolStoreRecordSuccess[K, N, M]{
			ActivityID: ev.ActivityID,
			NodeID:     ev.NodeID,
			Request:    ev.Request,
			Response:   ev.Response,
		})
	case *EventRegionStoreRecordFailure[K, N, M]:
		return rp.advancePool(ctx, now, &EventPoolStoreRecordFailure[K, N, M]{
			ActivityID: ev.ActivityID,
			NodeID:     ev.NodeID,
			Request:    ev.Request,
			Error:      ev.Error,
		})
	default:
		panic(fmt.Sprintf("unexpected event: %T", ev))
	}
}

func (rp *Region[K, N, M]) advancePool(ctx context.Context, now time.Time, ev PoolEvent) RegionState {
	for {
		switch st := rp.pool.Advance(ctx, now, ev).(type) {
		case *StatePoolStoreRecord[K, N, M]:
			return &StateRegionStoreRecord[K, N, M]{
				ActivityID: st.ActivityID,
				NodeID:     st.NodeID,
				Message:    st.Message,
				Deadline:   st.Deadline,
			}
		case *StatePoolPublishFinished[K, N]:
			i, ok := rp.childKey[st.ActivityID]
			if ok {
				rp.completed++
				rp.results[i].Contacted = st.Contacted
				rp.results[i].Errors = st.Errors
			}
			ev = rp.nextPoolEvent()
		case *StatePoolPublishFailure:
			i, ok := rp.childKey[st.ActivityID]
			if ok {
				rp.completed++
				rp.results[i].Err = st.Error
			}
			ev = rp.nextPoolEvent()
		case *StatePoolWaiting:
			return rp.waitingOrFinished(st.NextDue)
		case *StatePoolIdle:
			return rp.waitingOrFinished(time.Time{})
		default:
			panic(fmt.Sprintf("unexpected pool state: %T", st))
		}
	}
}

func (rp *Region[K, N, M]) hasCapacity() bool {
	return rp.cursor-rp.completed < rp.cfg.MaxInFlight
}

func (rp *Region[K, N, M]) nextPoolEvent() PoolEvent {
	if rp.cursor < len(rp.keys) && rp.hasCapacity() {
		i := rp.cursor
		rp.cursor++
		k := rp.keys[i]
		child := coordt.ActivityID(fmt.Sprintf("%s-%d", rp.aid, i))
		rp.childKey[child] = i
		nodes := closest(rp.nodes, k, rp.cfg.Replication)
		return &EventPoolStartStatic[K, N, M]{
			ActivityID: child,
			Target:     k,
			Message:    rp.recordSource(k),
			Nodes:      nodes,
			Quorum:     len(nodes),
		}
	}
	return &EventPoolPoll{}
}

func (rp *Region[K, N, M]) waitingOrFinished(nextDue time.Time) RegionState {
	if rp.completed < len(rp.keys) {
		return &StateRegionWaiting{NextDue: nextDue}
	}
	return &StateRegionFinished[K, N]{Results: rp.results}
}

// closest returns the r nodes closest to target, or every node when fewer than r are given. It
// does not modify nodes.
func closest[K kad.Key[K], N kad.NodeID[K]](nodes []N, target K, r int) []N {
	sorted := slices.Clone(nodes)
	slices.SortFunc(sorted, func(a, b N) int {
		return a.Key().Xor(target).Compare(b.Key().Xor(target))
	})
	if r < len(sorted) {
		sorted = sorted[:r]
	}
	return sorted
}

// RegionState must be implemented by all states that a [Region] state machine can reach. A
// state is the output of advancing the machine, and carries an instruction the caller acts on.
type RegionState interface {
	regionState()
}

// StateRegionStoreRecord indicates that a [Region] wants Message sent to NodeID to store a
// key. ActivityID is the id the caller reports the outcome under with [EventRegionStoreRecordSuccess]
// or [EventRegionStoreRecordFailure].
type StateRegionStoreRecord[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the id of the per-key publish run that wants to send the message
	NodeID     N                 // the node to send the message to
	Message    M                 // the message that stores the key
	Deadline   time.Time         // the time by which the request should complete
}

// StateRegionWaiting indicates that a [Region] can't hand out a store instruction, either
// because the cap on in-flight per-key publishes is reached or because every started publish is
// waiting on a response.
type StateRegionWaiting struct {
	NextDue time.Time // the earliest time advancing the region could make progress, zero if there is none
}

// StateRegionFinished indicates that a [Region] has published every key, and reports each
// key's outcome.
type StateRegionFinished[K kad.Key[K], N kad.NodeID[K]] struct {
	Results []RegionKeyResult[K, N] // the outcome of each key, in key order
}

func (*StateRegionStoreRecord[K, N, M]) regionState() {}
func (*StateRegionWaiting) regionState()              {}
func (*StateRegionFinished[K, N]) regionState()       {}

// RegionEvent is an event intended to advance the state of a [Region] state machine. An
// event flows into a machine and a state flows out of it.
type RegionEvent interface {
	regionEvent()
}

// EventRegionPoll signals a [Region] that it can start the next key or do housekeeping.
type EventRegionPoll struct{}

// EventRegionStoreRecordSuccess notifies a [Region] that storing a key with a node
// succeeded.
type EventRegionStoreRecordSuccess[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the id of the per-key publish run this outcome belongs to
	NodeID     N                 // the node the message was sent to
	Request    M                 // the message that was sent to the node
	Response   M                 // the reply from the node, nil if the protocol sends none
}

// EventRegionStoreRecordFailure notifies a [Region] that storing a key with a node failed.
type EventRegionStoreRecordFailure[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the id of the per-key publish run this outcome belongs to
	NodeID     N                 // the node the message was sent to
	Request    M                 // the message that was sent to the node
	Error      error             // the error that caused the failure
}

func (*EventRegionPoll) regionEvent()                        {}
func (*EventRegionStoreRecordSuccess[K, N, M]) regionEvent() {}
func (*EventRegionStoreRecordFailure[K, N, M]) regionEvent() {}
