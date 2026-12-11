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

// Publish is the state machine interface that every publish strategy implements. A
// strategy decides which nodes a record is stored with and in what order they are contacted.
type Publish = coordt.StateMachine[PublishEvent, PublishState]

// The Pool state machine manages every running publish operation.
//
// A publish is started by one of the start events, one per strategy, and runs until it reports
// that it has finished or is stopped by the [EventPoolStopPublish] event. At most
// [PoolConfig.Concurrency] publishes are active at once; a publish started while that many are
// already running is held in the order it arrived and started when one of them finishes.
//
// Advancing the pool advances each active publish in turn and returns the first instruction any
// of them produces, so a single advance emits work for one publish only. A publish that is
// merely waiting has no instruction to hand out and does not stop the walk. A publish whose last
// advance reported that it was waiting is not advanced again until an event addressed to it
// arrives or the time it reported is reached, since until then it would report the same state.
// If no publish has work the pool reports [StatePoolWaiting], carrying the earliest time any of
// them could make progress, and if it has no publishes at all it reports [StatePoolIdle].
type Pool[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// self is the node id of the system the pool is running on, passed to each publish it creates
	self N

	// pubs holds every publish operation the pool manages, in the order it arrived
	pubs []*pubEntry[K, N]

	// pubIndex maps a publish operation's id to its entry
	pubIndex map[coordt.ActivityID]*pubEntry[K, N]

	// active is the number of publishes in pubs that have been started
	active int

	// cfg is a copy of the optional configuration supplied to the Pool
	cfg PoolConfig

	// nextDue is the earliest time reported by a waiting publish during the current
	// call to Advance. It is recalculated on each call.
	nextDue time.Time
}

type pubEntry[K kad.Key[K], N kad.NodeID[K]] struct {
	activityID coordt.ActivityID
	sm         Publish
	target     K
	started    bool

	// waiting records that the publish's last advance reported a waiting state, which a poll
	// repeats until nextDue is reached
	waiting bool

	// nextDue is the time reported with the waiting state, zero if the publish reported none
	nextDue time.Time
}

func (e *pubEntry[K, N]) due(now time.Time) bool {
	if !e.waiting {
		return true
	}
	return !e.nextDue.IsZero() && !now.Before(e.nextDue)
}

// PoolConfig specifies the configuration for a publish [Pool].
type PoolConfig struct {
	// Concurrency is the maximum number of publish operations that may be active at once.
	Concurrency int

	// FollowUp is the configuration given to each publish run by the follow up strategy.
	FollowUp *FollowUpConfig

	// Optimistic is the configuration given to each publish run by the optimistic strategy.
	Optimistic *OptimisticConfig

	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer
}

// Validate checks the configuration options and returns an error if any have
// invalid values.
func (cfg *PoolConfig) Validate() error {
	if cfg.Concurrency < 1 {
		return fmt.Errorf("concurrency must be greater than zero")
	}

	if cfg.FollowUp == nil {
		return fmt.Errorf("follow up config must not be nil")
	} else if err := cfg.FollowUp.Validate(); err != nil {
		return fmt.Errorf("follow up config: %w", err)
	}

	if cfg.Optimistic == nil {
		return fmt.Errorf("optimistic config must not be nil")
	} else if err := cfg.Optimistic.Validate(); err != nil {
		return fmt.Errorf("optimistic config: %w", err)
	}

	if cfg.Tracer == nil {
		return fmt.Errorf("tracer must not be nil")
	}

	return nil
}

// DefaultPoolConfig returns the default configuration options for a Pool.
// Options may be overridden before passing to NewPool
func DefaultPoolConfig() *PoolConfig {
	return &PoolConfig{
		Concurrency: 3, // MAGIC
		FollowUp:    DefaultFollowUpConfig(),
		Optimistic:  DefaultOptimisticConfig(),
		Tracer:      coordt.NoopTracer(),
	}
}

// NewPool creates a publish pool. The default configuration is used if cfg is nil. self is the
// node id of the system the pool runs on, passed to each publish it creates.
func NewPool[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](self N, cfg *PoolConfig) (*Pool[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultPoolConfig()
	} else if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate pool config: %w", err)
	}

	return &Pool[K, N, M]{
		self:     self,
		pubs:     make([]*pubEntry[K, N], 0),
		pubIndex: map[coordt.ActivityID]*pubEntry[K, N]{},
		cfg:      *cfg,
	}, nil
}

// Advance advances the state of the publish [Pool] by advancing its publishes.
//
// An event addressed to a publish is translated and delivered to it first. The publishes are then
// walked in arrival order: a held publish is started while fewer than [PoolConfig.Concurrency] are
// active, an active publish is polled, and the first instruction any of them produces is returned.
// An event not addressed to a publish, such as [EventPoolPoll], goes straight to that walk.
func (p *Pool[K, N, M]) Advance(ctx context.Context, now time.Time, ev PoolEvent) (out PoolState) {
	ctx, span := p.cfg.Tracer.Start(ctx, "Pool.Advance", trace.WithAttributes(coordt.AttrInEvent(ev)))
	defer func() {
		span.SetAttributes(coordt.AttrOutEvent(out))
		span.End()
	}()

	// the earliest due time is accumulated across the publishes advanced by this call
	p.nextDue = time.Time{}

	target, bev, fail := p.handleEvent(ctx, ev)
	if fail != nil {
		return fail
	}
	if target != nil && bev != nil {
		if state, terminal := p.advancePublish(ctx, now, target, bev); terminal {
			return state
		}
	}

	if len(p.pubs) == 0 {
		return &StatePoolIdle{}
	}

	for _, e := range p.pubs {
		if e == target {
			continue
		}

		var pev PublishEvent
		switch {
		case e.started && !e.due(now):
			p.recordDue(e.nextDue)
			continue
		case e.started:
			pev = &EventPublishPoll{}
		case p.active < p.cfg.Concurrency:
			e.started = true
			p.active++
			pev = &EventPublishStart[K, N]{Target: e.target}
		default:
			continue
		}

		if state, terminal := p.advancePublish(ctx, now, e, pev); terminal {
			return state
		}
	}

	// no publish produced an instruction, so the pool has nothing to do but wait
	return &StatePoolWaiting{NextDue: p.nextDue}
}

func (p *Pool[K, N, M]) addPub(activityID coordt.ActivityID, sm Publish, target K) {
	e := &pubEntry[K, N]{activityID: activityID, sm: sm, target: target}
	p.pubs = append(p.pubs, e)
	p.pubIndex[activityID] = e
}

func (p *Pool[K, N, M]) removePub(activityID coordt.ActivityID) {
	for i := range p.pubs {
		if p.pubs[i].activityID != activityID {
			continue
		}
		if p.pubs[i].started {
			p.active--
		}
		copy(p.pubs[i:], p.pubs[i+1:])
		p.pubs[len(p.pubs)-1] = nil
		p.pubs = p.pubs[:len(p.pubs)-1]
		break
	}
	delete(p.pubIndex, activityID)
}

// recordDue notes a time reported by a waiting publish, keeping the earliest seen
// during the current call to Advance. The zero time means the publish has nothing
// scheduled and is ignored.
func (p *Pool[K, N, M]) recordDue(due time.Time) {
	if due.IsZero() {
		return
	}
	if p.nextDue.IsZero() || due.Before(p.nextDue) {
		p.nextDue = due
	}
}

// handleEvent routes a [PoolEvent] to the publish it concerns. A start event creates the publish
// and holds it for the walk to start under the concurrency limit; if the publish cannot be created
// the third result is a [StatePoolPublishFailure] for the caller to return, rather than the start
// being dropped. For an event addressed to a running publish, target and out carry that publish's
// entry and the event to deliver to it. All three results are nil when no publish matches the
// event, either because it carries an unknown activity id or because it is not a per-publish event.
func (p *Pool[K, N, M]) handleEvent(ctx context.Context, ev PoolEvent) (target *pubEntry[K, N], out PublishEvent, fail PoolState) {
	_, span := p.cfg.Tracer.Start(ctx, "Pool.handleEvent", trace.WithAttributes(coordt.AttrInEvent(ev)))
	defer func() {
		span.SetAttributes(coordt.AttrOutEvent(out))
		span.End()
	}()

	switch ev := ev.(type) {
	case *EventPoolStartFollowUp[K, N, M]:
		fuCfg := *p.cfg.FollowUp
		fuCfg.Tracer = p.cfg.Tracer
		fu, err := NewFollowUp(p.self, ev.ActivityID, ev.Message, ev.Seed, &fuCfg)
		if err != nil {
			return nil, nil, p.startFailure(ev.ActivityID, err)
		}
		p.addPub(ev.ActivityID, fu, ev.Target)

	case *EventPoolStartStatic[K, N, M]:
		sCfg := DefaultStaticConfig()
		sCfg.Tracer = p.cfg.Tracer
		s, err := NewStatic(ev.ActivityID, ev.Message, ev.Nodes, ev.Quorum, sCfg)
		if err != nil {
			return nil, nil, p.startFailure(ev.ActivityID, err)
		}
		p.addPub(ev.ActivityID, s, ev.Target)

	case *EventPoolStartOptimistic[K, N, M]:
		oCfg := *p.cfg.Optimistic
		oCfg.Tracer = p.cfg.Tracer
		o, err := NewOptimistic(p.self, ev.ActivityID, ev.Message, ev.Seed, ev.NetworkSize, &oCfg)
		if err != nil {
			return nil, nil, p.startFailure(ev.ActivityID, err)
		}
		p.addPub(ev.ActivityID, o, ev.Target)

	case *EventPoolStopPublish:
		if e, ok := p.pubIndex[ev.ActivityID]; ok {
			return e, &EventPublishStop{}, nil
		}

	case *EventPoolGetCloserNodesSuccess[K, N]:
		if e, ok := p.pubIndex[ev.ActivityID]; ok {
			return e, &EventPublishNodeResponse[K, N]{
				NodeID:      ev.NodeID,
				CloserNodes: ev.CloserNodes,
			}, nil
		}

	case *EventPoolGetCloserNodesFailure[K, N]:
		if e, ok := p.pubIndex[ev.ActivityID]; ok {
			return e, &EventPublishNodeFailure[K, N]{
				NodeID: ev.NodeID,
				Error:  ev.Error,
			}, nil
		}

	case *EventPoolStoreRecordSuccess[K, N, M]:
		if e, ok := p.pubIndex[ev.ActivityID]; ok {
			return e, &EventPublishStoreRecordSuccess[K, N, M]{
				NodeID:   ev.NodeID,
				Request:  ev.Request,
				Response: ev.Response,
			}, nil
		}

	case *EventPoolStoreRecordFailure[K, N, M]:
		if e, ok := p.pubIndex[ev.ActivityID]; ok {
			return e, &EventPublishStoreRecordFailure[K, N, M]{
				NodeID:  ev.NodeID,
				Request: ev.Request,
				Error:   ev.Error,
			}, nil
		}

	case *EventPoolPoll:
		// no event to process

	default:
		panic(fmt.Sprintf("unexpected event: %T", ev))
	}

	return nil, nil, nil
}

func (p *Pool[K, N, M]) startFailure(activityID coordt.ActivityID, err error) *StatePoolPublishFailure {
	return &StatePoolPublishFailure{
		ActivityID: activityID,
		Error:      fmt.Errorf("start publish: %w", err),
	}
}

// advancePublish advances the given publish and translates the state it reports into a
// [PoolState]. The boolean reports whether that state is one the pool should return; when it
// is false the publish produced no instruction and the returned state is nil.
func (p *Pool[K, N, M]) advancePublish(ctx context.Context, now time.Time, e *pubEntry[K, N], bev PublishEvent) (PoolState, bool) {
	ctx, span := p.cfg.Tracer.Start(ctx, "Pool.advancePublish", trace.WithAttributes(coordt.AttrInEvent(bev)))
	defer span.End()

	state := e.sm.Advance(ctx, now, bev)
	e.waiting = false
	switch st := state.(type) {
	case *StatePublishFindCloser[K, N]:
		return &StatePoolFindCloser[K, N]{
			ActivityID: st.ActivityID,
			NodeID:     st.NodeID,
			Target:     st.Target,
			Deadline:   st.Deadline,
		}, true
	case *StatePublishWaiting:
		// A waiting publish has no instruction for the caller, so it does not end the walk.
		// The time recorded here is reported only if no publish has work to hand out.
		e.waiting = true
		e.nextDue = st.NextDue
		p.recordDue(st.NextDue)
	case *StatePublishStoreRecord[K, N, M]:
		return &StatePoolStoreRecord[K, N, M]{
			ActivityID: st.ActivityID,
			NodeID:     st.NodeID,
			Message:    st.Message,
			Deadline:   st.Deadline,
		}, true
	case *StatePublishFinished[K, N]:
		p.removePub(st.ActivityID)
		return &StatePoolPublishFinished[K, N]{
			ActivityID: st.ActivityID,
			Contacted:  st.Contacted,
			Errors:     st.Errors,
			QueryStats: st.QueryStats,
		}, true
	case *StatePublishFailure:
		p.removePub(st.ActivityID)
		return &StatePoolPublishFailure{
			ActivityID: st.ActivityID,
			Error:      st.Error,
		}, true
	}

	return nil, false
}

// PoolState must be implemented by all states that a [Pool] can reach. A state is the output
// of advancing the pool, and carries an instruction that the caller is expected to act on.
type PoolState interface {
	poolState()
}

// StatePoolFindCloser indicates that one of the pool's publishes wants the given node
// queried for nodes closer to the target key.
type StatePoolFindCloser[K kad.Key[K], N kad.NodeID[K]] struct {
	ActivityID coordt.ActivityID // the id of the publish operation that wants to send the message
	Target     K                 // the key that the query wants to find closer nodes for
	NodeID     N                 // the node to send the message to
	Deadline   time.Time         // the time by which the request should complete
}

// StatePoolWaiting indicates that the publish [Pool] holds publishes but none of them had
// work to hand out, so every one of them is waiting on a response.
type StatePoolWaiting struct {
	NextDue time.Time // the earliest time advancing the pool could make progress, zero if there is none
}

// StatePoolStoreRecord indicates that one of the pool's publishes wants the given message
// sent to the given node to store a record. The caller is expected to report the outcome
// with an [EventPoolStoreRecordSuccess] or [EventPoolStoreRecordFailure] event.
type StatePoolStoreRecord[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the id of the publish operation that wants to send the message
	NodeID     N                 // the node to send the message to
	Message    M                 // the message that should be sent to the remote node
	Deadline   time.Time         // the time by which the request should complete
}

// StatePoolPublishFinished indicates that the publish operation with the id ActivityID has
// finished. Contacted holds every node asked to store the record, and excludes the nodes
// queried to find the closest ones. Errors is keyed by the string representation of a node in
// Contacted and holds the error that node returned, so an operation in which every store
// succeeded carries an empty map.
type StatePoolPublishFinished[K kad.Key[K], N kad.NodeID[K]] struct {
	ActivityID coordt.ActivityID   // the id of the publish operation that has finished
	Contacted  []N                 // all nodes asked to store the record, successful or not
	Errors     map[string]struct { // the error returned by any contacted node that failed
		Node N     // a node from the Contacted slice
		Err  error // the error that happened when contacting that Node
	}
	QueryStats query.QueryStats // the stats of the lookup that found the nodes, zero if none was run
}

// StatePoolPublishFailure indicates that the publish operation with the id ActivityID ended
// without completing.
type StatePoolPublishFailure struct {
	ActivityID coordt.ActivityID // the id of the publish operation that ended
	Error      error             // the reason the publish ended
}

// StatePoolIdle means that the publish [Pool] is not managing any publish
// operations at this time.
type StatePoolIdle struct{}

// poolState() ensures that only [PoolState]s can be returned by advancing the
// [Pool] state machine.
func (*StatePoolFindCloser[K, N]) poolState()      {}
func (*StatePoolWaiting) poolState()               {}
func (*StatePoolStoreRecord[K, N, M]) poolState()  {}
func (*StatePoolPublishFinished[K, N]) poolState() {}
func (*StatePoolPublishFailure) poolState()        {}
func (*StatePoolIdle) poolState()                  {}

// PoolEvent is an event intended to advance the state of the publish [Pool] state machine.
// An event flows into the pool and a state flows out of it.
type PoolEvent interface {
	poolEvent()
}

// EventPoolPoll is an event that signals the publish [Pool] state machine
// that it can perform housekeeping work such as time out queries.
type EventPoolPoll struct{}

// EventPoolStartFollowUp starts a publish that runs the [FollowUp] strategy, finding the nodes
// closest to the target key before storing the record with any of them.
type EventPoolStartFollowUp[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the unique id for this operation
	Target     K                 // the key the record is stored under
	Message    M                 // the message that carries the record to the nodes it is stored with
	Seed       []N               // the closest nodes known so far, from where the query starts
}

// EventPoolStartStatic starts a publish that runs the [Static] strategy, storing the record
// with a fixed set of nodes and succeeding once Quorum of them store it.
type EventPoolStartStatic[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the unique id for this operation
	Target     K                 // the key the record is stored under
	Message    M                 // the message that carries the record to the nodes it is stored with
	Nodes      []N               // the nodes the record is stored with
	Quorum     int               // the number of nodes that must store the record for the publish to succeed
}

// EventPoolStartOptimistic starts a publish that runs the [Optimistic] strategy, storing the
// record with nodes as the walk towards the target key finds them.
type EventPoolStartOptimistic[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID  coordt.ActivityID // the unique id for this operation
	Target      K                 // the key the record is stored under
	Message     M                 // the message that carries the record to the nodes it is stored with
	Seed        []N               // the closest nodes known so far, from where the walk starts
	NetworkSize int               // the estimated number of nodes in the network
}

// EventPoolStopPublish notifies publish [Pool] to stop a publish
// operation.
type EventPoolStopPublish struct {
	ActivityID coordt.ActivityID // the id of the publish operation that should be stopped
}

// EventPoolGetCloserNodesSuccess notifies a [Pool] that a remote node (NodeID)
// has successfully responded with closer nodes (CloserNodes) to the Target key
// for the publish operation with the given id (ActivityID).
type EventPoolGetCloserNodesSuccess[K kad.Key[K], N kad.NodeID[K]] struct {
	ActivityID  coordt.ActivityID // the id of the publish operation that this response belongs to
	NodeID      N                 // the node the message was sent to and that replied
	Target      K                 // the key that closer nodes are searched for
	CloserNodes []N               // the closer nodes sent by the node NodeID
}

// EventPoolGetCloserNodesFailure notifies a [Pool] that a remote node (NodeID)
// has failed responding with closer nodes to the Target key for the publish
// operation with the given id (ActivityID).
type EventPoolGetCloserNodesFailure[K kad.Key[K], N kad.NodeID[K]] struct {
	ActivityID coordt.ActivityID // the id of the publish operation this failure belongs to
	NodeID     N                 // the node the message was sent to
	Target     K                 // the key that closer nodes are searched for
	Error      error             // the error that caused the failure, if any
}

// EventPoolStoreRecordSuccess notifies the publish [Pool] that storing a record with a
// remote node succeeded. Request holds the message that was sent. A response is optional,
// since a protocol need not confirm a store, so Response may be nil.
type EventPoolStoreRecordSuccess[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the id of the publish operation this outcome belongs to
	NodeID     N                 // the node the message was sent to
	Request    M                 // the message that was sent to the remote node
	Response   M                 // the reply from the remote node, nil if the protocol sends none
}

// EventPoolStoreRecordFailure notifies the publish [Pool] that storing a record with a
// remote node failed. Request holds the message that was sent and Error the reason it failed.
type EventPoolStoreRecordFailure[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	ActivityID coordt.ActivityID // the id of the publish operation this outcome belongs to
	NodeID     N                 // the node the message was sent to
	Request    M                 // the message that was sent to the remote node
	Error      error             // the error that caused the failure
}

// poolEvent() ensures that only events accepted by a publish [Pool] can be
// assigned to the [PoolEvent] interface.
func (*EventPoolStopPublish) poolEvent()                 {}
func (*EventPoolPoll) poolEvent()                        {}
func (*EventPoolStartFollowUp[K, N, M]) poolEvent()      {}
func (*EventPoolStartStatic[K, N, M]) poolEvent()        {}
func (*EventPoolStartOptimistic[K, N, M]) poolEvent()    {}
func (*EventPoolGetCloserNodesSuccess[K, N]) poolEvent() {}
func (*EventPoolGetCloserNodesFailure[K, N]) poolEvent() {}
func (*EventPoolStoreRecordSuccess[K, N, M]) poolEvent() {}
func (*EventPoolStoreRecordFailure[K, N, M]) poolEvent() {}
