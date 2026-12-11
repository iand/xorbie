package publish

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"github.com/ipfs/go-libdht/kad/key"
	"go.opentelemetry.io/otel/trace"
	"gonum.org/v1/gonum/mathext"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/netsize"
	"github.com/iand/xorbie/query"
)

// OptimisticConfig specifies the configuration for the [Optimistic] state machine.
type OptimisticConfig struct {
	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// ReplicationFactor is the number of nodes the record is meant to be stored with.
	ReplicationFactor int

	// IndividualCertainty is how sure the strategy must be that a node it stores with during
	// the walk is really one of the ReplicationFactor closest to the target. Raising it
	// tightens the individual threshold, so fewer nodes qualify before the walk ends.
	IndividualCertainty float64

	// SetStrictness is the probability that the closest set is in fact further from the
	// target than the set threshold, which is the chance of declining to stop a walk that
	// could have been stopped. Raising it tightens the set threshold, so walks carry on for
	// longer.
	SetStrictness float64

	// Timeout is the maximum time to allow for the whole publish, covering both the walk and the
	// stores that interleave with and follow it.
	Timeout time.Duration

	// RequestConcurrency is the maximum number of concurrent requests the walk may have in flight.
	RequestConcurrency int

	// RequestTimeout is the timeout the walk uses for contacting a single node.
	RequestTimeout time.Duration
}

// Validate checks the configuration options and returns an error if any have
// invalid values.
func (c *OptimisticConfig) Validate() error {
	if c.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}

	if c.ReplicationFactor < 1 {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("replication factor must be greater than zero"),
		}
	}

	if c.IndividualCertainty <= 0 || c.IndividualCertainty >= 1 {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("individual certainty must be greater than zero and less than one"),
		}
	}

	if c.SetStrictness <= 0 || c.SetStrictness >= 1 {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("set strictness must be greater than zero and less than one"),
		}
	}

	if c.Timeout < 1 {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("timeout must be greater than zero"),
		}
	}

	if c.RequestConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("request concurrency must be greater than zero"),
		}
	}

	if c.RequestTimeout < 1 {
		return &coordt.ConfigurationError{
			Component: "OptimisticConfig",
			Err:       fmt.Errorf("request timeout must be greater than zero"),
		}
	}

	return nil
}

// thresholds returns the individual and set distance thresholds for a network of networkSize
// nodes, each as a fraction of the width of the keyspace.
//
// The distance from a key to the i-th closest of n nodes spread uniformly over the keyspace is
// Beta(i, n-i+1) distributed, which for a large network approaches Gamma(i) scaled by 1/n. The
// quantile of that Gamma at the chosen probability is therefore the distance within which a node
// may be assumed to hold the rank being asked about. The individual threshold asks about rank
// ReplicationFactor. The set threshold asks about rank ReplicationFactor/2+1, which sits just
// beyond the mean rank of the closest set and is the rank the algorithm was published with.
func (c *OptimisticConfig) thresholds(networkSize int) (individual float64, set float64, err error) {
	k := float64(c.ReplicationFactor)
	n := float64(networkSize)

	individual = mathext.GammaIncRegInv(k, 1-c.IndividualCertainty) / n
	set = mathext.GammaIncRegInv(k/2+1, 1-c.SetStrictness) / n

	if math.IsNaN(individual) || math.IsNaN(set) {
		return 0, 0, fmt.Errorf("distance thresholds do not converge for replication factor %d", c.ReplicationFactor)
	}

	return individual, set, nil
}

// DefaultOptimisticConfig returns the default configuration options for the
// [Optimistic] state machine.
func DefaultOptimisticConfig() *OptimisticConfig {
	return &OptimisticConfig{
		Tracer:              coordt.NoopTracer(),
		ReplicationFactor:   20,              // MAGIC
		IndividualCertainty: 0.9,             // MAGIC
		SetStrictness:       0.1,             // MAGIC
		Timeout:             5 * time.Minute, // MAGIC
		RequestConcurrency:  3,               // MAGIC
		RequestTimeout:      time.Minute,     // MAGIC
	}
}

// The Optimistic state machine publishes a record while it is still walking towards the target
// key, rather than waiting for the walk to settle on the closest nodes first.
//
// It rests on knowing roughly how large the network is. Given an estimate, the distance within
// which a node is probably one of the closest to the target can be calculated, so a node
// discovered inside that distance can be asked to store the record immediately, and the walk can
// be abandoned once the nodes already found are close enough that finding better ones is
// unlikely. Both thresholds come from the configuration alone and are computed once, when the
// state machine is created.
//
// The state machine emits [StatePublishFindCloser] to advance the walk, expecting an
// [EventPublishNodeResponse] or [EventPublishNodeFailure] in reply, and
// [StatePublishStoreRecord] to ask for the record to be stored with one node. Only one
// instruction is emitted per advance and the walk takes precedence, so stores interleave with the
// walk, filling the advances where the walk is waiting, rather than pre-empting it.
//
// Once the walk has ended, by exhaustion or by the set threshold, every node among the closest
// that has not already been asked is asked in turn. A store request is given
// [OptimisticConfig.RequestTimeout] to complete, but never past the whole-operation deadline, which
// is [OptimisticConfig.Timeout] from the start; a request whose deadline passes counts the node
// as failed. When no store is outstanding the machine emits [StatePublishFinished], reporting every
// node asked to store the record and the error for any that failed. Whether the number that stored
// the record is enough is left to the caller.
//
// The [EventPublishStop] event abandons the operation, cancelling the walk if it is still running,
// and emits [StatePublishFailure] carrying [ErrPublishStopped].
//
// This is the algorithm described in Trautwein et al. 2023, "IPFS in the Fast Lane:
// Accelerating Record Storage with Optimistic Provide".
type Optimistic[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// activityID is the unique id of this publish operation
	activityID coordt.ActivityID

	// cfg is the configuration supplied to the Optimistic
	cfg *OptimisticConfig

	// self is the node id of the system the publish is running on
	self N

	// qry is the walk towards the target. It is nil before the operation starts and once the
	// walk has finished or timed out.
	qry *query.Query[K, N, M]

	// msg is the message sent to each node to store the record
	msg M

	// seeds holds the nodes the walk starts from
	seeds []N

	// target is the key the record is stored under, set when the operation starts
	target K

	// individualThreshold is the distance within which a discovered node is assumed to be one
	// of the closest to the target, as a fraction of the width of the keyspace
	individualThreshold float64

	// setThreshold is the mean distance of the closest known nodes at which the walk is
	// abandoned, as a fraction of the width of the keyspace
	setThreshold float64

	// found holds every node discovered so far with its key and distance from the target, ordered
	// by that distance
	found []foundNode[K, N]

	// nextDue is the time the walk could next make progress, as reported by the query during
	// the current call to Advance. It is recalculated on each call.
	nextDue time.Time

	// queryStats holds the stats reported by the walk when it ended
	queryStats query.QueryStats

	// walking records whether the walk is still running
	walking bool

	// started records whether the operation has begun
	started bool

	// deadline is the time the whole operation expires at, set when it starts.
	deadline time.Time

	// failErr is the error the operation failed with, nil until it fails
	failErr error

	// todo holds the nodes that have yet to be asked to store the record, in the order they are to
	// be asked
	todo []storeNode[K, N]

	// waiting holds the nodes that have been asked to store the record but have yet to reply,
	// each with the deadline its request expires at
	waiting []storeNode[K, N]

	// contacted holds every node asked to store the record, in the order they were asked
	contacted []N

	// failed holds the nodes that did not store the record, with the error each returned
	failed map[string]struct {
		Node N
		Err  error
	}

	// tracer traces the execution of this state machine.
	tracer trace.Tracer
}

// A foundNode is a node the walk has discovered, held with its key and its distance from the
// target so that neither is computed again. A node is identified by its key, so that nodes can be
// compared without formatting their ids.
type foundNode[K, N any] struct {
	node     N
	key      K
	distance float64

	// queued records whether the node has been queued to be asked to store the record
	queued bool
}

// A storeNode is a node to be asked, or already asked, to store the record, with the deadline its
// request expires at once it has been sent.
type storeNode[K, N any] struct {
	node     N
	key      K
	deadline time.Time
}

// NewOptimistic creates a state machine that publishes msg to nodes close to the target it is
// started with, walking from seeds and reporting progress under the activity id activityID. self
// is the node id of the system the publish runs on, excluded from the walk throughout.
//
// networkSize is the estimated number of nodes in the network, from which both distance
// thresholds are derived, and must be greater than zero. A nil cfg uses
// [DefaultOptimisticConfig], and a non-nil one is validated.
func NewOptimistic[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](self N, activityID coordt.ActivityID, msg M, seeds []N, networkSize int, cfg *OptimisticConfig) (*Optimistic[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultOptimisticConfig()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if networkSize < 1 {
		return nil, &coordt.ConfigurationError{
			Component: "Optimistic",
			Err:       fmt.Errorf("network size must be greater than zero"),
		}
	}

	individual, set, err := cfg.thresholds(networkSize)
	if err != nil {
		return nil, err
	}

	return &Optimistic[K, N, M]{
		activityID:          activityID,
		cfg:                 cfg,
		self:                self,
		tracer:              cfg.Tracer,
		msg:                 msg,
		seeds:               seeds,
		individualThreshold: individual,
		setThreshold:        set,
		failed: map[string]struct {
			Node N
			Err  error
		}{},
	}, nil
}

// Advance advances the state of the [Optimistic] [Publish] state machine.
//
// An event belonging to the walk is forwarded to the query. When the query asks for a node to be
// contacted, that instruction is returned rather than held back in favour of a store: the query
// counts a node as contacted when it emits the instruction rather than when the request is sent,
// so an instruction the caller never receives holds a request slot open until it times out. Only
// when the walk has nothing to ask for does the state machine look for a node still to be asked to
// store the record, falling back to reporting that it is waiting or that it has finished.
func (o *Optimistic[K, N, M]) Advance(ctx context.Context, now time.Time, ev PublishEvent) (out PublishState) {
	ctx, span := coordt.StartSpan(ctx, o.tracer, "Optimistic.Advance")
	coordt.SetInEvent(span, ev)
	defer func() {
		coordt.SetOutEvent(span, out)
		span.End()
	}()

	// A failed operation is sticky and reports the same failure on every later advance.
	if o.failErr != nil {
		return o.failure()
	}

	// the walk's due time is taken from the query as this call advances it
	o.nextDue = time.Time{}

	var qev query.QueryEvent

	switch ev := ev.(type) {
	case *EventPublishStart[K, N]:
		o.started = true
		o.walking = true
		o.deadline = now.Add(o.cfg.Timeout)
		o.target = ev.Target
		o.discover(o.seeds)

		iter := query.NewClosestNodesIter[K, N](ev.Target)

		qryCfg := query.DefaultQueryConfig()
		qryCfg.Concurrency = o.cfg.RequestConcurrency
		qryCfg.RequestTimeout = o.cfg.RequestTimeout
		qryCfg.Timeout = o.cfg.Timeout
		qryCfg.Tracer = o.cfg.Tracer
		qryCfg.NumResults = o.cfg.ReplicationFactor

		qry, err := query.NewFindCloserQuery[K, N, M](o.self, o.activityID, ev.Target, iter, o.seeds, qryCfg)
		if err != nil {
			return &StatePublishFailure{
				ActivityID: o.activityID,
				Error:      fmt.Errorf("create find closer query: %w", err),
			}
		}
		o.qry = qry
		qev = &query.EventQueryPoll{}
	case *EventPublishStop:
		if o.qry != nil {
			o.advanceQuery(ctx, now, &query.EventQueryCancel{})
		}
		return o.fail(ErrPublishStopped)
	case *EventPublishNodeResponse[K, N]:
		o.discover(ev.CloserNodes)
		if o.qry != nil {
			qev = &query.EventQueryNodeResponse[K, N]{
				NodeID:      ev.NodeID,
				CloserNodes: ev.CloserNodes,
			}
		}
	case *EventPublishNodeFailure[K, N]:
		if o.qry != nil {
			qev = &query.EventQueryNodeFailure[K, N]{
				NodeID: ev.NodeID,
				Error:  ev.Error,
			}
		}
	case *EventPublishStoreRecordSuccess[K, N, M]:
		o.settle(ev.NodeID.Key())
	case *EventPublishStoreRecordFailure[K, N, M]:
		o.settle(ev.NodeID.Key())
		o.failNode(ev.NodeID, ev.Error)
	case *EventPublishPoll:
		if o.qry != nil {
			qev = &query.EventQueryPoll{}
		}
	default:
		panic(fmt.Sprintf("unexpected event: %T", ev))
	}

	// What the event brought may have put the closest known nodes near enough that continuing
	// the walk is not worth the requests. The walk is abandoned in favour of storing with them,
	// which replaces whatever the event would otherwise have asked the walk to do. Judging this
	// before the walk is advanced is what keeps a request that has become pointless from being
	// sent.
	if o.walking && o.setThresholdMet() {
		o.advanceQuery(ctx, now, &query.EventQueryCancel{})
		qev = nil
	}

	if qev != nil {
		if state, terminal := o.advanceQuery(ctx, now, qev); terminal {
			return state
		}
	}

	// A store request whose deadline passes counts the node as failed, so a node that never
	// answers does not hold the operation open.
	pending := o.waiting[:0]
	for _, w := range o.waiting {
		if now.After(w.deadline) {
			o.failNode(w.node, fmt.Errorf("store record at node %v: %w", w.node, ErrTimeout))
			continue
		}
		pending = append(pending, w)
	}
	o.waiting = pending

	if len(o.todo) > 0 {
		s := o.todo[0]
		o.todo = o.todo[1:]
		s.deadline = earlier(now.Add(o.cfg.RequestTimeout), o.deadline)
		o.waiting = append(o.waiting, s)
		o.contacted = append(o.contacted, s.node)
		return &StatePublishStoreRecord[K, N, M]{
			ActivityID: o.activityID,
			NodeID:     s.node,
			Message:    o.msg,
			Deadline:   s.deadline,
		}
	}

	if len(o.waiting) > 0 || o.walking {
		// the walk reports the time its own next request is due; a store request is due at its
		// deadline, so the machine could next make progress at the earlier of the two
		return &StatePublishWaiting{ActivityID: o.activityID, NextDue: earlier(o.nextDue, o.earliestStoreDue())}
	}

	if o.started {
		return &StatePublishFinished[K, N]{
			ActivityID: o.activityID,
			Contacted:  o.contacted,
			Errors:     o.failed,
			QueryStats: o.queryStats,
		}
	}

	return &StatePublishIdle{}
}

func (o *Optimistic[K, N, M]) advanceQuery(ctx context.Context, now time.Time, qev query.QueryEvent) (out PublishState, term bool) {
	ctx, span := coordt.StartSpan(ctx, o.tracer, "Optimistic.advanceQuery")
	coordt.SetInEvent(span, qev)
	defer func() {
		coordt.SetOutEvent(span, out)
		span.End()
	}()

	state := o.qry.Advance(ctx, now, qev)
	switch st := state.(type) {
	case *query.StateQueryFindCloser[K, N]:
		return &StatePublishFindCloser[K, N]{
			ActivityID: o.activityID,
			NodeID:     st.NodeID,
			Target:     st.Target,
			Deadline:   earlier(now.Add(o.cfg.RequestTimeout), o.deadline),
		}, true
	case *query.StateQueryTimeout:
		o.endQuery(st.Stats)
	case *query.StateQueryWaitingAtCapacity:
		// the walk cannot be advanced, but a store may still be outstanding, so the time it
		// could next be advanced is kept for the caller rather than returned here
		o.nextDue = earlier(st.NextDue, st.Deadline)
	case *query.StateQueryWaitingWithCapacity:
		o.nextDue = earlier(st.NextDue, st.Deadline)
	case *query.StateQueryFinished[K, N]:
		o.discover(st.ClosestNodes)
		o.endQuery(st.Stats)
	default:
		panic(fmt.Sprintf("unexpected query state: %T", st))
	}

	return nil, false
}

func (o *Optimistic[K, N, M]) endQuery(stats query.QueryStats) {
	o.queryStats = stats
	o.qry = nil
	o.endWalk()
}

// discover records the nodes as having been found by the walk, queueing a store for any that
// falls within the individual threshold. Nodes already found are ignored.
func (o *Optimistic[K, N, M]) discover(nodes []N) {
	for _, n := range nodes {
		k := n.Key()
		distance := netsize.NormedDistance(o.target, k)
		i, ok := o.find(k, distance)
		if ok {
			continue
		}

		f := foundNode[K, N]{node: n, key: k, distance: distance}
		if distance < o.individualThreshold {
			f.queued = true
			o.todo = append(o.todo, storeNode[K, N]{node: n, key: k})
		}
		o.found = slices.Insert(o.found, i, f)
	}
}

// find returns the index in found of the node with key k at distance from the target and true,
// or the index at which such a node would be inserted and false. NormedDistance keeps only the
// leading bits of a distance, so different keys can share a distance and are told apart by key.
func (o *Optimistic[K, N, M]) find(k K, distance float64) (int, bool) {
	i, _ := slices.BinarySearchFunc(o.found, distance, func(f foundNode[K, N], d float64) int {
		return cmp.Compare(f.distance, d)
	})
	for ; i < len(o.found) && o.found[i].distance == distance; i++ {
		if key.Equal(o.found[i].key, k) {
			return i, true
		}
	}
	return i, false
}

// settle removes the node with key k from the nodes waiting to reply to a store request.
func (o *Optimistic[K, N, M]) settle(k K) {
	o.waiting = slices.DeleteFunc(o.waiting, func(w storeNode[K, N]) bool {
		return key.Equal(w.key, k)
	})
}

// setThresholdMet reports whether the mean distance of the closest known nodes has fallen below
// the set threshold, which is the point at which the walk is abandoned.
//
// It reports false until the replication factor's worth of nodes have been found, since the mean
// of a smaller set is not the quantity the threshold was derived for. A network holding fewer
// nodes than that therefore always walks to exhaustion.
func (o *Optimistic[K, N, M]) setThresholdMet() bool {
	if len(o.found) < o.cfg.ReplicationFactor {
		return false
	}

	var sum float64
	for _, f := range o.found[:o.cfg.ReplicationFactor] {
		sum += f.distance
	}

	return sum/float64(o.cfg.ReplicationFactor) < o.setThreshold
}

// endWalk marks the walk as over and queues a store for every one of the closest known nodes
// that has not already been asked.
func (o *Optimistic[K, N, M]) endWalk() {
	o.walking = false

	limit := min(o.cfg.ReplicationFactor, len(o.found))
	for i := range o.found[:limit] {
		f := &o.found[i]
		if f.queued {
			continue
		}
		f.queued = true
		o.todo = append(o.todo, storeNode[K, N]{node: f.node, key: f.key})
	}
}

// failNode records that a node did not store the record.
func (o *Optimistic[K, N, M]) failNode(n N, err error) {
	o.failed[n.String()] = struct {
		Node N
		Err  error
	}{Node: n, Err: err}
}

// fail records err as the reason the operation failed and returns the failure state.
func (o *Optimistic[K, N, M]) fail(err error) PublishState {
	o.failErr = err
	return o.failure()
}

func (o *Optimistic[K, N, M]) failure() *StatePublishFailure {
	return &StatePublishFailure{
		ActivityID: o.activityID,
		Error:      o.failErr,
	}
}

// earliestStoreDue returns the earliest deadline among the outstanding store requests, or the zero
// time when none is outstanding.
func (o *Optimistic[K, N, M]) earliestStoreDue() time.Time {
	var due time.Time
	for _, w := range o.waiting {
		due = earlier(due, w.deadline)
	}
	return due
}
