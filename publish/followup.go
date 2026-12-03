package publish

import (
	"context"
	"fmt"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"go.opentelemetry.io/otel/trace"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/query"
)

// The FollowUp state machine publishes a record in two phases, finding the nodes closest to
// a target key and then following up by storing the record with each of them.
//
// The first phase is a find closer nodes query the state machine creates and runs itself. The
// state machine emits [StatePublishFindCloser] to ask for a node to be contacted, and expects
// the outcome as an [EventPublishNodeResponse] or [EventPublishNodeFailure] event.
//
// When that query finishes, every node it settled on becomes an outstanding piece of work
// for the second phase, and the state machine emits [StatePublishStoreRecord] to ask for
// the record to be stored with one of them, a single node per call. A query that finds no
// node at all skips the second phase and finishes immediately.
//
// The state machine expects to be notified of the outcome of each store with the
// [EventPublishStoreRecordSuccess] or [EventPublishStoreRecordFailure] events. A store
// request is given [FollowUpConfig.RequestTimeout] to complete, but never past the whole-operation
// deadline, which is [FollowUpConfig.Timeout] from the start; a request whose deadline passes
// counts the node as failed. While the state machine is waiting in either phase, and has nothing
// it can hand out, it emits [StatePublishWaiting].
//
// Once no node is outstanding the state machine emits [StatePublishFinished], reporting
// every node contacted in the second phase and the error for any that failed. The nodes
// contacted to find the closest ones are not reported.
//
// The [EventPublishStop] event abandons the operation, cancelling the query if it is still
// running, and emits [StatePublishFailure] carrying [ErrPublishStopped].
//
// This is the algorithm used by the original go-libp2p-kad-dht v1 code base.
type FollowUp[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// activityID is the unique id of this publish operation
	activityID coordt.ActivityID

	// self is the node id of the system the publish is running on
	self N

	// cfg is a copy of the configuration supplied to the FollowUp
	cfg FollowUpConfig

	// deadline is the time the whole operation expires at, set when it starts.
	deadline time.Time

	// qry is the find closer nodes query run in the first phase. It is nil before the operation
	// starts and once the query has finished or timed out.
	qry *query.Query[K, N, M]

	// msg is the message sent to each node to store the record
	msg M

	// seeds holds the nodes the find closer nodes query starts from
	seeds []N

	// closest holds the nodes the find closer nodes query settled on, and is filled when
	// that query finishes
	closest []N

	// queryStats holds the stats reported by the find closer nodes query when it ended
	queryStats query.QueryStats

	// todo holds the nodes that have yet to be asked to store the record, filled from closest
	todo map[string]N

	// waiting holds the nodes that have been asked to store the record but have yet to reply,
	// each with the deadline its request expires at
	waiting map[string]storeWait[N]

	// success holds the nodes that stored the record
	success map[string]N

	// failed holds the nodes that did not store the record, with the error each returned
	failed map[string]struct {
		Node N
		Err  error
	}

	// failErr is the error the operation failed with, nil until it fails
	failErr error
}

// FollowUpConfig specifies the configuration for a [FollowUp].
type FollowUpConfig struct {
	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// Timeout is the maximum time to allow for the whole publish, covering both the find closer
	// nodes query and the stores that follow it.
	Timeout time.Duration

	// RequestConcurrency is the maximum number of concurrent requests the query may have in flight.
	RequestConcurrency int

	// RequestTimeout is the timeout the query uses for contacting a single node.
	RequestTimeout time.Duration

	// NumResults is the number of closest nodes the record is stored with.
	NumResults int
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *FollowUpConfig) Validate() error {
	if cfg.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "FollowUpConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}
	if cfg.Timeout < 1 {
		return &coordt.ConfigurationError{
			Component: "FollowUpConfig",
			Err:       fmt.Errorf("timeout must be greater than zero"),
		}
	}
	if cfg.RequestConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "FollowUpConfig",
			Err:       fmt.Errorf("request concurrency must be greater than zero"),
		}
	}
	if cfg.RequestTimeout < 1 {
		return &coordt.ConfigurationError{
			Component: "FollowUpConfig",
			Err:       fmt.Errorf("request timeout must be greater than zero"),
		}
	}
	if cfg.NumResults < 1 {
		return &coordt.ConfigurationError{
			Component: "FollowUpConfig",
			Err:       fmt.Errorf("number of results must be greater than zero"),
		}
	}

	return nil
}

// DefaultFollowUpConfig returns the default configuration options for a [FollowUp].
// Options may be overridden before passing to [NewFollowUp].
func DefaultFollowUpConfig() *FollowUpConfig {
	return &FollowUpConfig{
		Tracer:             coordt.NoopTracer(),
		Timeout:            5 * time.Minute, // MAGIC
		RequestConcurrency: 3,               // MAGIC
		RequestTimeout:     time.Minute,     // MAGIC
		NumResults:         20,              // MAGIC
	}
}

// NewFollowUp creates a state machine that publishes msg to the nodes closest to the target
// it is started with, querying from seeds and reporting progress under the activity id
// activityID. self is the node id of the system the publish runs on, excluded from the query
// throughout.
func NewFollowUp[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](self N, activityID coordt.ActivityID, msg M, seeds []N, cfg *FollowUpConfig) (*FollowUp[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultFollowUpConfig()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &FollowUp[K, N, M]{
		activityID: activityID,
		self:       self,
		cfg:        *cfg,
		msg:        msg,
		seeds:      seeds,
		todo:       map[string]N{},
		waiting:    map[string]storeWait[N]{},
		success:    map[string]N{},
		failed: map[string]struct {
			Node N
			Err  error
		}{},
	}, nil
}

// Advance advances the state of the [FollowUp] [Publish] state machine.
//
// An event belonging to the first phase is forwarded to the query, and whatever that query
// reports is returned. Otherwise the state machine looks for a node still to be asked to store
// the record and emits that instruction, falling back to reporting that it is waiting or that
// it has finished.
func (f *FollowUp[K, N, M]) Advance(ctx context.Context, now time.Time, ev PublishEvent) (out PublishState) {
	ctx, span := f.cfg.Tracer.Start(ctx, "FollowUp.Advance", trace.WithAttributes(coordt.AttrInEvent(ev)))
	defer func() {
		span.SetAttributes(coordt.AttrOutEvent(out))
		span.End()
	}()

	// A failed operation is sticky and reports the same failure on every later advance.
	if f.failErr != nil {
		return f.failure()
	}

	switch ev := ev.(type) {
	case *EventPublishStart[K, N]:
		f.deadline = now.Add(f.cfg.Timeout)
		iter := query.NewClosestNodesIter[K, N](ev.Target)

		qryCfg := query.DefaultQueryConfig()
		qryCfg.Concurrency = f.cfg.RequestConcurrency
		qryCfg.RequestTimeout = f.cfg.RequestTimeout
		qryCfg.Timeout = f.cfg.Timeout
		qryCfg.Tracer = f.cfg.Tracer
		qryCfg.NumResults = f.cfg.NumResults

		qry, err := query.NewFindCloserQuery[K, N, M](f.self, f.activityID, ev.Target, iter, f.seeds, qryCfg)
		if err != nil {
			return &StatePublishFailure{
				ActivityID: f.activityID,
				Error:      fmt.Errorf("create find closer query: %w", err),
			}
		}
		f.qry = qry

		if state, term := f.advanceQuery(ctx, now, &query.EventQueryPoll{}); term {
			return state
		}
	case *EventPublishNodeResponse[K, N]:
		if f.qry != nil {
			if state, term := f.advanceQuery(ctx, now, &query.EventQueryNodeResponse[K, N]{
				NodeID:      ev.NodeID,
				CloserNodes: ev.CloserNodes,
			}); term {
				return state
			}
		}
	case *EventPublishNodeFailure[K, N]:
		if f.qry != nil {
			if state, term := f.advanceQuery(ctx, now, &query.EventQueryNodeFailure[K, N]{
				NodeID: ev.NodeID,
				Error:  ev.Error,
			}); term {
				return state
			}
		}
	case *EventPublishStoreRecordSuccess[K, N, M]:
		delete(f.waiting, ev.NodeID.String())
		f.success[ev.NodeID.String()] = ev.NodeID
	case *EventPublishStoreRecordFailure[K, N, M]:
		delete(f.waiting, ev.NodeID.String())
		f.failed[ev.NodeID.String()] = struct {
			Node N
			Err  error
		}{Node: ev.NodeID, Err: ev.Error}
	case *EventPublishStop:
		if f.qry != nil {
			f.advanceQuery(ctx, now, &query.EventQueryCancel{})
		}
		return f.fail(ErrPublishStopped)
	case *EventPublishPoll:
		if f.qry != nil {
			if state, term := f.advanceQuery(ctx, now, &query.EventQueryPoll{}); term {
				return state
			}
		}
	default:
		panic(fmt.Sprintf("unexpected event: %T", ev))
	}

	// A store request whose deadline passes counts the node as failed, so a node that never
	// answers does not hold the operation open.
	for k, w := range f.waiting {
		if now.After(w.deadline) {
			delete(f.waiting, k)
			f.failed[k] = struct {
				Node N
				Err  error
			}{Node: w.node, Err: fmt.Errorf("store record at node %v: %w", w.node, ErrTimeout)}
		}
	}

	for k, n := range f.todo {
		delete(f.todo, k)
		deadline := earlier(now.Add(f.cfg.RequestTimeout), f.deadline)
		f.waiting[k] = storeWait[N]{node: n, deadline: deadline}
		return &StatePublishStoreRecord[K, N, M]{
			ActivityID: f.activityID,
			NodeID:     n,
			Message:    f.msg,
			Deadline:   deadline,
		}
	}

	if len(f.waiting) > 0 {
		// a store request is due at its deadline, which is the only time advancing this state
		// machine could make progress on its own
		return &StatePublishWaiting{ActivityID: f.activityID, NextDue: f.earliestStoreDue()}
	}

	if len(f.closest) != 0 {
		return &StatePublishFinished[K, N]{
			ActivityID: f.activityID,
			Contacted:  f.closest,
			Errors:     f.failed,
			QueryStats: f.queryStats,
		}
	}

	return &StatePublishIdle{}
}

func (f *FollowUp[K, N, M]) advanceQuery(ctx context.Context, now time.Time, qev query.QueryEvent) (out PublishState, term bool) {
	ctx, span := f.cfg.Tracer.Start(ctx, "FollowUp.advanceQuery", trace.WithAttributes(coordt.AttrInEvent(qev)))
	defer func() {
		span.SetAttributes(coordt.AttrOutEvent(out))
		span.End()
	}()

	state := f.qry.Advance(ctx, now, qev)
	switch st := state.(type) {
	case *query.StateQueryFindCloser[K, N]:
		return &StatePublishFindCloser[K, N]{
			ActivityID: f.activityID,
			NodeID:     st.NodeID,
			Target:     st.Target,
			Deadline:   earlier(now.Add(f.cfg.RequestTimeout), f.deadline),
		}, true
	case *query.StateQueryTimeout:
		f.queryStats = st.Stats
		f.qry = nil
		return f.emptyFinished(), true
	case *query.StateQueryWaitingAtCapacity:
		return &StatePublishWaiting{
			ActivityID: f.activityID,
			NextDue:    earlier(st.NextDue, st.Deadline),
		}, true
	case *query.StateQueryWaitingWithCapacity:
		return &StatePublishWaiting{
			ActivityID: f.activityID,
			NextDue:    earlier(st.NextDue, st.Deadline),
		}, true
	case *query.StateQueryFinished[K, N]:
		f.queryStats = st.Stats
		f.qry = nil

		if len(st.ClosestNodes) == 0 {
			return f.emptyFinished(), true
		}

		f.closest = st.ClosestNodes
		for _, n := range st.ClosestNodes {
			f.todo[n.String()] = n
		}

		return nil, false
	default:
		panic(fmt.Sprintf("unexpected query state: %T", st))
	}
}

// earliestStoreDue returns the earliest deadline among the outstanding store requests, or the zero
// time when none is outstanding.
func (f *FollowUp[K, N, M]) earliestStoreDue() time.Time {
	var due time.Time
	for _, w := range f.waiting {
		due = earlier(due, w.deadline)
	}
	return due
}

// fail records err as the reason the operation failed and returns the failure state.
func (f *FollowUp[K, N, M]) fail(err error) PublishState {
	f.failErr = err
	return f.failure()
}

func (f *FollowUp[K, N, M]) failure() *StatePublishFailure {
	return &StatePublishFailure{
		ActivityID: f.activityID,
		Error:      f.failErr,
	}
}

func (f *FollowUp[K, N, M]) emptyFinished() *StatePublishFinished[K, N] {
	return &StatePublishFinished[K, N]{
		ActivityID: f.activityID,
		Contacted:  make([]N, 0),
		Errors: map[string]struct {
			Node N
			Err  error
		}{},
		QueryStats: f.queryStats,
	}
}
