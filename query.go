package xorbie

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ipfs/go-libdht/kad"
	"github.com/ipfs/go-libdht/kad/key"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/netsize"
	"github.com/iand/xorbie/query"
)

// QueryConfig configures a [QueryBehaviour].
type QueryConfig[K kad.Key[K], N kad.NodeID[K]] struct {
	// Logger is a structured logger that will be used when logging.
	Logger *slog.Logger

	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// Meter is the meter that should be used to record metrics.
	Meter metric.Meter

	// NetworkSize is the estimator that the results of completed queries are reported to.
	// A nil estimator means results are not reported.
	NetworkSize *netsize.Estimator[K, N]

	// QueueCapacity is the maximum number of events that may be waiting to be processed by
	// the behaviour. Events arriving when the queue is full are dropped. It must be larger
	// than [NetworkConfig.Capacity], since a node handler queues a response here before
	// releasing the capacity it held, so that many responses can be waiting at once. A
	// [Coordinator] keeps that many slots for responses, so other events are dropped first.
	QueueCapacity int

	// Concurrency is the maximum number of queries that may be waiting for message responses at any one time.
	Concurrency int

	// Timeout the time to wait before terminating a query that is not making progress.
	Timeout time.Duration

	// RequestConcurrency is the maximum number of concurrent requests that each query may have in flight.
	RequestConcurrency int

	// RequestTimeout is the timeout queries should use for contacting a single node
	RequestTimeout time.Duration
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *QueryConfig[K, N]) Validate() error {
	if cfg.Logger == nil {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("logger must not be nil"),
		}
	}

	if cfg.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}

	if cfg.Meter == nil {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("meter must not be nil"),
		}
	}

	if cfg.QueueCapacity < 1 {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("queue capacity must be greater than zero"),
		}
	}

	if cfg.Concurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("query concurrency must be greater than zero"),
		}
	}
	if cfg.Timeout < 1 {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("query timeout must be greater than zero"),
		}
	}

	if cfg.RequestConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("request concurrency must be greater than zero"),
		}
	}

	if cfg.RequestTimeout < 1 {
		return &coordt.ConfigurationError{
			Component: "QueryConfig",
			Err:       fmt.Errorf("request timeout must be greater than zero"),
		}
	}

	return nil
}

// DefaultQueryConfig returns a [QueryConfig] with default values.
func DefaultQueryConfig[K kad.Key[K], N kad.NodeID[K]]() *QueryConfig[K, N] {
	return &QueryConfig[K, N]{
		Logger:             slog.Default(),
		Tracer:             coordt.NoopTracer(),
		Meter:              coordt.NoopMeter(),
		QueueCapacity:      1024,            // MAGIC
		Concurrency:        3,               // MAGIC
		Timeout:            5 * time.Minute, // MAGIC
		RequestConcurrency: 3,               // MAGIC
		RequestTimeout:     time.Minute,     // MAGIC

	}
}

// QueryBehaviour holds the behaviour and state for managing a pool of queries.
type QueryBehaviour[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// cfg is a copy of the optional configuration supplied to the behaviour.
	cfg QueryConfig[K, N]

	// performMu is held while Perform is executing to ensure sequential execution of work.
	performMu sync.Mutex

	// pool is the query pool state machine used for managing individual queries.
	// it must only be accessed while performMu is held
	pool *query.Pool[K, N, M]

	// notifiers is a map that keeps track of event notifications for each running query.
	// it must only be accessed while performMu is held
	notifiers map[coordt.ActivityID]*queryNotifier[K, N, M, *EventQueryFinished[K, N]]

	// pendingOutbound is a queue of outbound events.
	// it must only be accessed while performMu is held
	pendingOutbound []BehaviourEvent

	// inbound is a bounded queue of inbound events that are awaiting processing
	inbound *inboundQueue

	// counterInboundDropped counts the events dropped because the inbound queue was full.
	counterInboundDropped metric.Int64Counter

	// gaugeInboundDepth tracks the number of events waiting in the inbound queue.
	gaugeInboundDepth metric.Int64ObservableGauge

	// nextDue is the time the query pool last reported it could next make progress
	// without an event arriving, or the zero time if it reported none.
	// it must only be accessed while performMu is held
	nextDue time.Time

	// pollAgain records that the pool reported a query ending rather than a due time, so
	// nextDue is stale until the pool is advanced again.
	// it must only be accessed while performMu is held
	pollAgain bool

	// ready is a channel signaling that the behaviour has work to perform.
	ready chan struct{}

	// readyTimer signals ready when the pool's next due time arrives.
	readyTimer *readyTimer

	// network reports whether a node has network capacity free, and arranges for the behaviour
	// to be told through capacityFreed when it has not. It is set by a [Coordinator]; when nil,
	// a node whose request was dropped waits until its request deadline.
	network capacityWatcher[N]

	// freedMu guards freed and freedAny, which are written by node handler goroutines.
	freedMu sync.Mutex

	// freed holds the nodes for which network capacity has been freed since the pool was last
	// told, keyed by the hex form of each node's key.
	freed map[string]N

	// freedAny records that network capacity shared by all nodes has been freed since the pool
	// was last told.
	freedAny bool
}

// capacityWatcher is implemented by a [NetworkDispatcher].
type capacityWatcher[N any] interface {
	// awaitCapacity reports whether a request to node n would find capacity now, and when it
	// would not arranges for the caller to be told when capacity is freed.
	awaitCapacity(n N) bool
}

// NewQueryBehaviour initialises a new [QueryBehaviour], setting up the query
// pool and other internal state.
func NewQueryBehaviour[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](self N, cfg *QueryConfig[K, N]) (*QueryBehaviour[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultQueryConfig[K, N]()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	qpCfg := query.DefaultPoolConfig()
	qpCfg.Concurrency = cfg.Concurrency
	qpCfg.Timeout = cfg.Timeout
	qpCfg.QueryConcurrency = cfg.RequestConcurrency
	qpCfg.RequestTimeout = cfg.RequestTimeout
	qpCfg.Tracer = cfg.Tracer

	pool, err := query.NewPool[K, N, M](self, qpCfg)
	if err != nil {
		return nil, fmt.Errorf("query pool: %w", err)
	}

	h := &QueryBehaviour[K, N, M]{
		cfg:       *cfg,
		pool:      pool,
		notifiers: make(map[coordt.ActivityID]*queryNotifier[K, N, M, *EventQueryFinished[K, N]]),
		inbound:   newInboundQueue(cfg.QueueCapacity),
		ready:     make(chan struct{}, 1),
		freed:     make(map[string]N),
	}

	h.counterInboundDropped, err = cfg.Meter.Int64Counter(
		"query_inbound_events_dropped",
		metric.WithDescription("Total number of events dropped because the query behaviour's inbound queue was full"),
	)
	if err != nil {
		return nil, fmt.Errorf("create query_inbound_events_dropped counter: %w", err)
	}

	h.gaugeInboundDepth, err = cfg.Meter.Int64ObservableGauge(
		"query_inbound_queue_depth",
		metric.WithDescription("Number of events waiting in the query behaviour's inbound queue"),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			o.Observe(h.inbound.depth.Load())
			return nil
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create query_inbound_queue_depth gauge: %w", err)
	}

	h.readyTimer = newReadyTimer(h.ready)

	return h, nil
}

// Notify receives a behaviour event and takes appropriate actions such as starting,
// stopping, or updating queries. It also queues events for later processing and
// triggers the advancement of the query pool if applicable.
func (p *QueryBehaviour[K, N, M]) Notify(ctx context.Context, ev BehaviourEvent) {
	ctx, span := coordt.StartSpan(ctx, p.cfg.Tracer, "QueryBehaviour.Notify")
	defer span.End()

	if !p.inbound.enqueue(CtxEvent[BehaviourEvent]{Ctx: ctx, Event: ev}) {
		p.counterInboundDropped.Add(ctx, 1)
		attrs := []any{slog.String("event", fmt.Sprintf("%T", ev))}
		if aid := p.reportDropped(ctx, ev); aid != "" {
			attrs = append(attrs, logAttrActivityID(aid))
		}
		p.cfg.Logger.Warn("dropped inbound event", attrs...)
		return
	}

	signalReady(p.ready)
}

// reportDropped tells the caller of a dropped operation that it will not be carried out and
// returns the activity id of that operation, if it had one. An event that starts a query leaves
// a caller waiting on its monitor for a terminal event that would otherwise never arrive.
func (p *QueryBehaviour[K, N, M]) reportDropped(ctx context.Context, ev BehaviourEvent) coordt.ActivityID {
	var activityID coordt.ActivityID
	var monitor QueryMonitor[K, N, M, *EventQueryFinished[K, N]]

	switch ev := ev.(type) {
	case *EventStartFindCloserQuery[K, N, M]:
		activityID, monitor = ev.ActivityID, ev.Notify
	case *EventStartMessageQuery[K, N, M]:
		activityID, monitor = ev.ActivityID, ev.Notify
	default:
		return ""
	}

	if monitor == nil {
		return activityID
	}

	n := &queryNotifier[K, N, M, *EventQueryFinished[K, N]]{monitor: monitor}
	n.NotifyFinished(ctx, &EventQueryFinished[K, N]{ActivityID: activityID, Err: ErrEventDropped})
	return activityID
}

func (p *QueryBehaviour[K, N, M]) wake() {
	signalReady(p.ready)
}

// capacityFreed records that network capacity has been freed for node, or for every node when
// anyNode is true, so that queries waiting for it ask again. It is called from node handler
// goroutines and does not block.
func (p *QueryBehaviour[K, N, M]) capacityFreed(node N, anyNode bool) {
	p.freedMu.Lock()
	if anyNode {
		p.freedAny = true
	} else {
		p.freed[key.HexString(node.Key())] = node
	}
	p.freedMu.Unlock()

	signalReady(p.ready)
}

// applyCapacityFreed passes the capacity freed since the last call on to the query pool.
func (p *QueryBehaviour[K, N, M]) applyCapacityFreed() {
	p.freedMu.Lock()
	anyNode := p.freedAny
	p.freedAny = false
	var nodes []N
	if !anyNode {
		nodes = slices.Collect(maps.Values(p.freed))
	}
	clear(p.freed)
	p.freedMu.Unlock()

	if anyNode {
		var none N
		p.pool.CapacityFreed(none, true)
		return
	}
	for _, n := range nodes {
		p.pool.CapacityFreed(n, false)
	}
}

// capacityFree reports whether a request to node n would find network capacity now. When it
// would not, the network dispatcher calls capacityFreed once it has been freed.
func (p *QueryBehaviour[K, N, M]) capacityFree(n N) bool {
	if p.network == nil {
		return false
	}
	return p.network.awaitCapacity(n)
}

func (p *QueryBehaviour[K, N, M]) stopReadyTimer() {
	p.performMu.Lock()
	defer p.performMu.Unlock()
	p.readyTimer.Disarm()
}

// Ready returns a channel that signals when the query behaviour is ready to
// perform work.
func (p *QueryBehaviour[K, N, M]) Ready() <-chan struct{} {
	return p.ready
}

// Perform executes the next available task from the queue of pending events or advances
// the query pool. Returns an event containing the result of the work performed and a
// true value, or nil and a false value if no event was generated.
func (p *QueryBehaviour[K, N, M]) Perform(ctx context.Context) (out BehaviourEvent, performed bool) {
	p.performMu.Lock()
	defer p.performMu.Unlock()

	ctx, span := coordt.StartSpan(ctx, p.cfg.Tracer, "QueryBehaviour.Perform")
	defer span.End()

	defer func() { p.updateReadyStatus(performed) }()

	// first send any pending query notifications
	for id, w := range p.notifiers {
		w.DrainPending()
		if w.paused && !w.backlogFull() {
			p.pool.Resume(id)
			w.paused = false
		}
	}

	p.applyCapacityFreed()

	// drain queued outbound events before starting new work.
	ev, ok := p.nextPendingOutbound()
	if ok {
		return ev, true
	}

	// perform one piece of pending inbound work.
	ev, ok = p.performNextInbound(ctx)
	if ok {
		return ev, true
	}

	// poll the query pool to trigger any timeouts and other scheduled work
	ev, ok = p.advancePool(ctx, time.Now(), &query.EventPoolPoll{})
	if ok {
		return ev, true
	}

	// return any queued outbound work that may have been generated
	return p.nextPendingOutbound()
}

func (p *QueryBehaviour[K, N, M]) nextPendingOutbound() (BehaviourEvent, bool) {
	if len(p.pendingOutbound) == 0 {
		return nil, false
	}
	var ev BehaviourEvent
	ev, p.pendingOutbound = p.pendingOutbound[0], p.pendingOutbound[1:]
	return ev, true
}

func (p *QueryBehaviour[K, N, M]) nextPendingInbound() (CtxEvent[BehaviourEvent], bool) {
	return p.inbound.dequeue()
}

func (p *QueryBehaviour[K, N, M]) performNextInbound(ctx context.Context) (BehaviourEvent, bool) {
	ctx, span := coordt.StartSpan(ctx, p.cfg.Tracer, "QueryBehaviour.performNextInbound")
	defer span.End()
	pev, ok := p.nextPendingInbound()
	if !ok {
		return nil, false
	}

	var cmd query.PoolEvent = &query.EventPoolPoll{}

	switch ev := pev.Event.(type) {
	case *EventStartFindCloserQuery[K, N, M]:
		if p.activityInUse(pev.Ctx, ev.ActivityID, ev.Notify) {
			return nil, false
		}
		cmd = &query.EventPoolAddFindCloserQuery[K, N]{
			ActivityID:         ev.ActivityID,
			Target:             ev.Target,
			Seed:               ev.KnownClosestNodes,
			NumResults:         ev.NumResults,
			RequestConcurrency: ev.RequestConcurrency,
		}
		if ev.Notify != nil {
			p.notifiers[ev.ActivityID] = &queryNotifier[K, N, M, *EventQueryFinished[K, N]]{monitor: ev.Notify}
		}
	case *EventStartMessageQuery[K, N, M]:
		if p.activityInUse(pev.Ctx, ev.ActivityID, ev.Notify) {
			return nil, false
		}
		cmd = &query.EventPoolAddQuery[K, N, M]{
			ActivityID:         ev.ActivityID,
			Target:             ev.Target,
			Message:            ev.Message,
			Seed:               ev.KnownClosestNodes,
			NumResults:         ev.NumResults,
			RequestConcurrency: ev.RequestConcurrency,
		}
		if ev.Notify != nil {
			p.notifiers[ev.ActivityID] = &queryNotifier[K, N, M, *EventQueryFinished[K, N]]{monitor: ev.Notify}
		}
	case *EventStopQuery:
		cmd = &query.EventPoolStopQuery{
			ActivityID: ev.ActivityID,
		}
	case *EventGetCloserNodesSuccess[K, N]:
		p.queueAddNodesEvent(ev.CloserNodes)
		waiter, ok := p.notifiers[ev.ActivityID]
		if ok {
			// The pool has not advanced on this response yet, so its stats do not count it. This
			// notification is a successful response, so the copy on the event counts it.
			stats, _ := p.pool.Stats(ev.ActivityID)
			stats.Success++
			p.notifyProgressed(ctx, waiter, &EventQueryProgressed[K, N, M]{
				NodeID:     ev.To,
				ActivityID: ev.ActivityID,
				Stats:      stats,
			})
		}
		cmd = &query.EventPoolNodeResponse[K, N]{
			NodeID:      ev.To,
			ActivityID:  ev.ActivityID,
			CloserNodes: ev.CloserNodes,
		}
	case *EventGetCloserNodesFailure[K, N]:
		cmd = p.failureCommand(ev.ActivityID, ev.To, ev.Err)
	case *EventSendMessageSuccess[K, N, M]:
		p.queueAddNodesEvent(ev.CloserNodes)
		waiter, ok := p.notifiers[ev.ActivityID]
		if ok {
			// The pool has not advanced on this response yet, so its stats do not count it. This
			// notification is a successful response, so the copy on the event counts it.
			stats, _ := p.pool.Stats(ev.ActivityID)
			stats.Success++
			p.notifyProgressed(ctx, waiter, &EventQueryProgressed[K, N, M]{
				NodeID:     ev.To,
				ActivityID: ev.ActivityID,
				Response:   ev.Response,
				Stats:      stats,
			})
		}
		cmd = &query.EventPoolNodeResponse[K, N]{
			NodeID:      ev.To,
			ActivityID:  ev.ActivityID,
			CloserNodes: ev.CloserNodes,
		}
	case *EventSendMessageFailure[K, N, M]:
		cmd = p.failureCommand(ev.ActivityID, ev.To, ev.Err)
	default:
		panic(fmt.Sprintf("unexpected dht event: %T", ev))
	}

	// attempt to advance the query pool
	return p.advancePool(pev.Ctx, time.Now(), cmd)
}

// failureCommand returns the pool event for a request to node that failed with err. A request
// the network dropped for lack of capacity was never sent, so the node waits for capacity and
// routing is not told. Any other failure is reported to routing as a node without connectivity.
func (p *QueryBehaviour[K, N, M]) failureCommand(activityID coordt.ActivityID, node N, err error) query.PoolEvent {
	if errors.Is(err, ErrRequestDropped) {
		p.cfg.Logger.Debug("request dropped", logAttrActivityID(activityID), logAttrNodeID(node), "source", "query")
		return &query.EventPoolRequestDropped[K, N]{
			ActivityID:   activityID,
			NodeID:       node,
			CapacityFree: p.capacityFree(node),
		}
	}

	p.cfg.Logger.Debug("node has no connectivity", logAttrActivityID(activityID), logAttrNodeID(node), logAttrError(err), "source", "query")
	p.queueNonConnectivityEvent(node)
	return &query.EventPoolNodeFailure[K, N]{
		NodeID:     node,
		ActivityID: activityID,
		Error:      err,
	}
}

// updateReadyStatus signals whether the behaviour has further work to do. It is
// called at the end of every Perform, passing whether that call produced an
// event.
//
// A Perform that produced an event may be able to produce another one straight
// away: the query pool dispatches at most one request per advance, so a query
// with spare request concurrency and unqueried nodes needs several calls to
// reach its configured concurrency. The event loop only calls Perform in
// response to a ready signal, so without re-signalling here the pool would sit
// on those nodes until some external event arrived, holding every query to one
// request in flight regardless of configuration.
//
// A behaviour with no work to do arms a timer for the query's next due time.
func (p *QueryBehaviour[K, N, M]) updateReadyStatus(performed bool) {
	if performed || p.pollAgain || len(p.pendingOutbound) != 0 {
		signalReady(p.ready)
		return
	}

	if !p.inbound.empty() {
		signalReady(p.ready)
		return
	}

	p.readyTimer.Arm(p.nextDue)
}

// advancePool advances the query pool state machine and returns an outbound event if
// there is work to be performed. Also notifies waiters of query completion or
// progress.
func (p *QueryBehaviour[K, N, M]) advancePool(ctx context.Context, now time.Time, ev query.PoolEvent) (out BehaviourEvent, term bool) {
	ctx, span := coordt.StartSpan(ctx, p.cfg.Tracer, "QueryBehaviour.advancePool")
	coordt.SetInEvent(span, ev)
	defer func() {
		coordt.SetOutEvent(span, out)
		span.End()
	}()

	p.pollAgain = false

	pstate := p.pool.Advance(ctx, now, ev)
	switch st := pstate.(type) {
	case *query.StatePoolFindCloser[K, N]:
		return &EventOutboundGetCloserNodes[K, N]{
			ActivityID: st.ActivityID,
			To:         st.NodeID,
			Target:     st.Target,
			Deadline:   st.Deadline,
			Notify:     p,
		}, true
	case *query.StatePoolSendMessage[K, N, M]:
		return &EventOutboundSendMessage[K, N, M]{
			ActivityID: st.ActivityID,
			To:         st.NodeID,
			Message:    st.Message,
			Deadline:   st.Deadline,
			Notify:     p,
		}, true
	case *query.StatePoolWaitingAtCapacity:
		// nothing to do except wait for message response or timeout
		p.nextDue = st.NextDue
	case *query.StatePoolWaitingWithCapacity:
		// nothing to do except wait for message response or timeout
		p.nextDue = st.NextDue
	case *query.StatePoolQueryFinished[K, N]:
		if p.cfg.NetworkSize != nil && !st.Cancelled && len(st.ClosestNodes) > 0 {
			if err := p.cfg.NetworkSize.Track(now, st.Target, st.ClosestNodes); err != nil {
				p.cfg.Logger.Warn("track query result", logAttrActivityID(st.ActivityID), logAttrError(err))
			}
		}

		p.cfg.Logger.Debug("query finished",
			logAttrActivityID(st.ActivityID),
			slog.Duration("elapsed", st.Stats.End.Sub(st.Stats.Start)),
			slog.Int("requests", st.Stats.Requests),
			slog.Int("successes", st.Stats.Success),
			slog.Int("failures", st.Stats.Failure),
			slog.Int("closest", len(st.ClosestNodes)),
		)

		// the state carries no due time and the pool has removed the query, so the pool
		// must be advanced again to report when the remaining queries are next due
		p.pollAgain = true
		p.notifyQueryFinished(ctx, &EventQueryFinished[K, N]{
			ActivityID:   st.ActivityID,
			Stats:        st.Stats,
			ClosestNodes: st.ClosestNodes,
		})
	case *query.StatePoolQueryTimeout:
		p.cfg.Logger.Debug("query timed out",
			logAttrActivityID(st.ActivityID),
			slog.Duration("elapsed", st.Stats.End.Sub(st.Stats.Start)),
			slog.Int("requests", st.Stats.Requests),
			slog.Int("failures", st.Stats.Failure),
		)

		// the state carries no due time and the pool has removed the query, so the pool
		// must be advanced again to report when the remaining queries are next due
		p.pollAgain = true
		p.notifyQueryFinished(ctx, &EventQueryFinished[K, N]{
			ActivityID: st.ActivityID,
			Stats:      st.Stats,
			Err:        coordt.ErrQueryTimeout,
		})
	case *query.StatePoolQueryFailure:
		p.cfg.Logger.Warn("query could not start", logAttrActivityID(st.ActivityID), logAttrError(st.Error))

		// the state carries no due time, so the pool must be advanced again to report when the
		// remaining queries are next due
		p.pollAgain = true
		p.notifyQueryFinished(ctx, &EventQueryFinished[K, N]{
			ActivityID: st.ActivityID,
			Err:        st.Error,
		})
	case *query.StatePoolIdle:
		// nothing to do
		p.nextDue = st.NextDue
	default:
		panic(fmt.Sprintf("unexpected pool state: %T", st))
	}

	return nil, false
}

func (p *QueryBehaviour[K, N, M]) notifyProgressed(ctx context.Context, waiter *queryNotifier[K, N, M, *EventQueryFinished[K, N]], ev *EventQueryProgressed[K, N, M]) {
	waiter.TryNotifyProgressed(ctx, ev)
	if !waiter.paused && waiter.backlogFull() {
		p.pool.Pause(ev.ActivityID)
		waiter.paused = true
	}
}

func (p *QueryBehaviour[K, N, M]) activityInUse(ctx context.Context, activityID coordt.ActivityID, monitor QueryMonitor[K, N, M, *EventQueryFinished[K, N]]) bool {
	if _, exists := p.notifiers[activityID]; !exists {
		return false
	}
	p.cfg.Logger.Warn("query could not start", logAttrActivityID(activityID), logAttrError(query.ErrDuplicateQuery))
	if monitor != nil {
		n := &queryNotifier[K, N, M, *EventQueryFinished[K, N]]{monitor: monitor}
		n.NotifyFinished(ctx, &EventQueryFinished[K, N]{ActivityID: activityID, Err: query.ErrDuplicateQuery})
	}
	return true
}

// notifyQueryFinished tells the query's waiter that the query has ended and releases the
// notifier held for it.
func (p *QueryBehaviour[K, N, M]) notifyQueryFinished(ctx context.Context, ev *EventQueryFinished[K, N]) {
	waiter, ok := p.notifiers[ev.ActivityID]
	if !ok {
		return
	}
	waiter.NotifyFinished(ctx, ev)
	delete(p.notifiers, ev.ActivityID)
}

func (p *QueryBehaviour[K, N, M]) queueAddNodesEvent(nodes []N) {
	if len(nodes) == 0 {
		return
	}
	p.pendingOutbound = append(p.pendingOutbound, &EventAddNodes[K, N]{
		NodeIDs: nodes,
	})
}

func (p *QueryBehaviour[K, N, M]) queueNonConnectivityEvent(nid N) {
	p.pendingOutbound = append(p.pendingOutbound, &EventNotifyNonConnectivity[K, N]{
		NodeID: nid,
	})
}

type queryNotifier[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N], E TerminalQueryEvent] struct {
	monitor  QueryMonitor[K, N, M, E]
	pending  []CtxEvent[*EventQueryProgressed[K, N, M]]
	stopping bool

	// paused records that the backlog reached its limit and the query was paused.
	paused bool
}

func (w *queryNotifier[K, N, M, E]) backlogFull() bool {
	return len(w.pending) >= max(cap(w.monitor.NotifyProgressed()), 1)
}

func (w *queryNotifier[K, N, M, E]) TryNotifyProgressed(ctx context.Context, ev *EventQueryProgressed[K, N, M]) bool {
	if w.stopping || w.monitor.NotifyProgressed() == nil {
		return false
	}
	ce := CtxEvent[*EventQueryProgressed[K, N, M]]{Ctx: ctx, Event: ev}

	w.DrainPending()
	if len(w.pending) > 0 {
		w.pending = append(w.pending, ce)
		return false
	}

	select {
	case w.monitor.NotifyProgressed() <- ce:
		return true
	default:
		w.pending = append(w.pending, ce)
		return false
	}
}

// DrainPending attempts to drain as many pending progress events as possible
func (w *queryNotifier[K, N, M, E]) DrainPending() {
	for i, ce := range w.pending {
		select {
		case w.monitor.NotifyProgressed() <- ce:
		default:
			w.pending = w.pending[i:]
			return
		}
	}

	// Every pending event was sent, clear so as not to redeliver them
	w.pending = nil
}

func (w *queryNotifier[K, N, M, E]) NotifyFinished(ctx context.Context, ev E) {
	w.stopping = true
	w.DrainPending()
	if progressed := w.monitor.NotifyProgressed(); progressed != nil {
		close(progressed)
	}

	select {
	case w.monitor.NotifyFinished() <- CtxEvent[E]{Ctx: ctx, Event: ev}:
	default:
	}
	close(w.monitor.NotifyFinished())
}
