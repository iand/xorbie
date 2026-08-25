package publish

import (
	"context"
	"fmt"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/iand/xorbie/coordt"
)

// The Static state machine publishes a record to a fixed set of nodes, succeeding once a quorum
// of them store it.
//
// Every node in the set becomes an outstanding piece of work, and the state machine emits
// [StatePublishStoreRecord] to ask for the record to be stored with one of them, a single
// node per call.
//
// The state machine expects to be notified of the outcome of each store with the
// [EventPublishStoreRecordSuccess] or [EventPublishStoreRecordFailure] events. A store
// request is given [StaticConfig.RequestTimeout] to complete, but never past the whole-operation
// deadline, which is [StaticConfig.Timeout] from the first request. A node that fails or whose
// request deadline passes is dropped
// and the state machine moves on to the next, so no single node ends the operation. While nodes
// remain to try or requests are still outstanding it emits [StatePublishWaiting], reporting the
// earliest deadline as the time it should next be advanced.
//
// Once the quorum stated at construction has stored the record the state machine emits
// [StatePublishFinished], abandoning any node still outstanding.
//
// The operation fails in three ways. Running out of nodes to try before the quorum is reached
// emits [StatePublishFailure] wrapping [ErrQuorumNotReached]. Passing [StaticConfig.Timeout] with
// work still outstanding emits [StatePublishFailure] wrapping [ErrTimeout]. The [EventPublishStop]
// event abandons the operation and emits [StatePublishFailure] carrying [ErrPublishStopped].
type Static[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// activityID is the unique id of this publish operation
	activityID coordt.ActivityID

	// cfg is a copy of the configuration supplied to the Static
	cfg StaticConfig

	// msg is the message sent to each node to store the record
	msg M

	// nodes is the set of nodes the record is stored with
	nodes []N

	// quorum is the number of nodes that must store the record for the operation to succeed
	quorum int

	// todo holds the nodes that have yet to be asked to store the record, taken from the
	// node set when the operation starts
	todo map[string]N

	// waiting holds the nodes that have been asked to store the record but have yet to reply,
	// each with the deadline its request expires at
	waiting map[string]storeWait[N]

	// success holds the nodes that stored the record
	success map[string]N

	// failed holds the nodes that failed to store the record or whose request timed out, each
	// with the error that dropped it
	failed map[string]failedStore[N]

	// deadline is the time the whole operation expires at, set when the first request is emitted
	deadline time.Time

	// failErr is the error the operation failed with, nil until it fails
	failErr error
}

// storeWait holds a node asked to store a record and the deadline its request expires at.
type storeWait[N any] struct {
	node     N
	deadline time.Time
}

// failedStore holds a node dropped from a static publish and the error that dropped it.
type failedStore[N any] struct {
	node N
	err  error
}

// StaticConfig specifies the configuration for a [Static].
type StaticConfig struct {
	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// RequestTimeout is the timeout for a single store record request to one node.
	RequestTimeout time.Duration

	// Timeout is the time to wait before the whole publish is considered to have stopped making progress.
	Timeout time.Duration
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *StaticConfig) Validate() error {
	if cfg.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "StaticConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}
	if cfg.RequestTimeout < 1 {
		return &coordt.ConfigurationError{
			Component: "StaticConfig",
			Err:       fmt.Errorf("request timeout must be greater than zero"),
		}
	}
	if cfg.Timeout < 1 {
		return &coordt.ConfigurationError{
			Component: "StaticConfig",
			Err:       fmt.Errorf("timeout must be greater than zero"),
		}
	}
	return nil
}

// DefaultStaticConfig returns the default configuration options for a [Static].
// Options may be overridden before passing to [NewStatic].
func DefaultStaticConfig() *StaticConfig {
	return &StaticConfig{
		Tracer:         coordt.NoopTracer(),
		RequestTimeout: time.Minute,     // MAGIC
		Timeout:        5 * time.Minute, // MAGIC
	}
}

// NewStatic creates a state machine that publishes msg to nodes and succeeds once quorum of them
// store the record, reporting progress under the activity id activityID.
func NewStatic[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](activityID coordt.ActivityID, msg M, nodes []N, quorum int, cfg *StaticConfig) (*Static[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultStaticConfig()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if quorum < 1 {
		return nil, &coordt.ConfigurationError{
			Component: "Static",
			Err:       fmt.Errorf("quorum must be greater than zero"),
		}
	}
	if quorum > len(nodes) {
		return nil, &coordt.ConfigurationError{
			Component: "Static",
			Err:       fmt.Errorf("quorum must not exceed the number of nodes"),
		}
	}

	return &Static[K, N, M]{
		activityID: activityID,
		cfg:        *cfg,
		nodes:      nodes,
		quorum:     quorum,
		msg:        msg,
		todo:       map[string]N{},
		waiting:    map[string]storeWait[N]{},
		success:    map[string]N{},
		failed:     map[string]failedStore[N]{},
	}, nil
}

// Advance advances the state of the [Static] [Publish] state machine.
func (f *Static[K, N, M]) Advance(ctx context.Context, now time.Time, ev PublishEvent) (out PublishState) {
	_, span := f.cfg.Tracer.Start(ctx, "Static.Advance", trace.WithAttributes(coordt.AttrInEvent(ev)))
	defer func() {
		span.SetAttributes(
			coordt.AttrOutEvent(out),
			attribute.Int("todo", len(f.todo)),
			attribute.Int("waiting", len(f.waiting)),
			attribute.Int("success", len(f.success)),
			attribute.Int("failed", len(f.failed)),
		)
		span.End()
	}()

	// A failed operation is sticky and reports the same failure on every later advance.
	if f.failErr != nil {
		return f.failure()
	}

	switch ev := ev.(type) {
	case *EventPublishStart[K, N]:
		span.SetAttributes(attribute.Int("nodes", len(f.nodes)), attribute.Int("quorum", f.quorum))
		for _, n := range f.nodes {
			f.todo[n.String()] = n
		}
	case *EventPublishStop:
		return f.fail(ErrPublishStopped)
	case *EventPublishStoreRecordSuccess[K, N, M]:
		delete(f.waiting, ev.NodeID.String())
		f.success[ev.NodeID.String()] = ev.NodeID
	case *EventPublishStoreRecordFailure[K, N, M]:
		id := ev.NodeID.String()
		delete(f.waiting, id)
		f.failed[id] = failedStore[N]{node: ev.NodeID, err: fmt.Errorf("store record at node %v: %w", ev.NodeID, ev.Error)}
	case *EventPublishPoll:
		// ignore, nothing to do
	default:
		panic(fmt.Sprintf("unexpected event: %T", ev))
	}

	// The whole-operation deadline ends the operation while work is still outstanding.
	if !f.deadline.IsZero() && now.After(f.deadline) && (len(f.waiting) > 0 || len(f.todo) > 0) {
		return f.fail(ErrTimeout)
	}

	// A request whose deadline passes drops its node rather than ending the operation, since only
	// the quorum, not every node, has to store the record.
	for k, w := range f.waiting {
		if now.After(w.deadline) {
			delete(f.waiting, k)
			f.failed[k] = failedStore[N]{node: w.node, err: fmt.Errorf("store record at node %v: %w", w.node, ErrTimeout)}
		}
	}

	// The quorum having stored the record finishes the operation, abandoning any node still outstanding.
	if len(f.success) >= f.quorum {
		return f.finished()
	}

	for k, n := range f.todo {
		delete(f.todo, k)
		if f.deadline.IsZero() {
			f.deadline = now.Add(f.cfg.Timeout)
		}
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
		return &StatePublishWaiting{
			ActivityID: f.activityID,
			NextDue:    f.nextDue(),
		}
	}

	// No node remains to try and the quorum was not reached.
	return f.fail(ErrQuorumNotReached)
}

// finished reports the operation as finished, listing every node with a settled outcome and the
// error returned by each that failed.
func (f *Static[K, N, M]) finished() PublishState {
	contacted := make([]N, 0, len(f.success)+len(f.failed))
	errs := make(map[string]struct {
		Node N
		Err  error
	}, len(f.failed))
	for _, n := range f.success {
		contacted = append(contacted, n)
	}
	for k, fs := range f.failed {
		contacted = append(contacted, fs.node)
		errs[k] = struct {
			Node N
			Err  error
		}{Node: fs.node, Err: fs.err}
	}

	return &StatePublishFinished[K, N]{
		ActivityID: f.activityID,
		Contacted:  contacted,
		Errors:     errs,
	}
}

// fail records err as the reason the operation failed and returns the failure state.
func (f *Static[K, N, M]) fail(err error) PublishState {
	f.failErr = err
	return f.failure()
}

func (f *Static[K, N, M]) failure() *StatePublishFailure {
	return &StatePublishFailure{
		ActivityID: f.activityID,
		Error:      f.failErr,
	}
}

// nextDue returns the earliest deadline among the outstanding requests and the whole operation.
func (f *Static[K, N, M]) nextDue() time.Time {
	due := f.deadline
	for _, w := range f.waiting {
		due = earlier(due, w.deadline)
	}
	return due
}
