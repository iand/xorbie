package xorbie

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/ipfs/go-libdht/kad"
	"github.com/ipfs/go-libdht/kad/key/bitstr"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/keystore"
	"github.com/iand/xorbie/prefix"
	"github.com/iand/xorbie/publish"
)

// PublishConfig configures a [PublishBehaviour].
type PublishConfig[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// Logger is a structured logger that will be used when logging.
	Logger *slog.Logger

	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// Meter is the meter that should be used to record metrics.
	Meter metric.Meter

	// QueueCapacity is the maximum number of events that may be waiting to be processed by
	// the behaviour. Events arriving when the queue is full are dropped. It must be larger
	// than [NetworkConfig.Capacity], since a node handler queues a response here before
	// releasing the capacity it held, so that many responses can be waiting at once. A
	// [Coordinator] keeps that many slots for responses, so other events are dropped first.
	QueueCapacity int

	// VerifyResponse reports whether a node's reply to a stored record shows that it stored
	// the record, returning a nil error when it did. When VerifyResponse is nil, every reply
	// that is not itself an error counts as a success.
	VerifyResponse func(req, resp M) error

	// PoolConcurrency is the maximum number of follow up and optimistic publishes that may run at
	// once. Further publishes wait for one to finish.
	PoolConcurrency int

	// OptimisticRequestConcurrency is the maximum number of lookup requests an optimistic publish
	// may have in flight while it walks towards the key. It does not limit store requests.
	OptimisticRequestConcurrency int

	// FollowUpRequestConcurrency is the maximum number of lookup requests a follow up publish may
	// have in flight while it finds the closest nodes. It does not limit store requests.
	FollowUpRequestConcurrency int

	// OptimisticIndividualCertainty is how sure an optimistic publish must be that a node it
	// stores with during its lookup is really one of the ReplicationFactor closest to the key.
	OptimisticIndividualCertainty float64

	// OptimisticSetStrictness is the probability that the closest set is in fact further from
	// the key than an optimistic publish's set threshold.
	OptimisticSetStrictness float64

	// Keystore enumerates the keys this node provides by prefix, so a region publish can find
	// every key inside a surveyed region. Region publishing is disabled if it is nil.
	Keystore keystore.Keystore[K]

	// RecordSource builds the message that stores a region key. Region publishing is disabled
	// if it is nil.
	RecordSource func(k K) M

	// RegionReplication is the number of closest nodes a region publish stores each key with, set
	// by a [Coordinator] from [CoordinatorConfig.ReplicationFactor].
	RegionReplication int

	// RegionMaxInFlight is the greatest number of per-key publishes a region publish may have in
	// flight at once.
	RegionMaxInFlight int

	// EnableSurvey turns on the region survey, which keeps a region map current by surveying each
	// region on a schedule. When enabled a survey target function must be supplied.
	EnableSurvey bool

	// SurveyTargetFunc mints a key inside a region from its prefix, used to survey the region. It
	// must be supplied when the survey is enabled.
	SurveyTargetFunc publish.PrefixTargetFunc[K]

	// SurveyInterval is the time within which every region in the network is surveyed once.
	SurveyInterval time.Duration

	// SurveyRegionTimeout is the maximum time to allow for surveying a region.
	SurveyRegionTimeout time.Duration

	// SurveyRequestConcurrency is the maximum number of concurrent requests that a region survey may have in flight.
	SurveyRequestConcurrency int

	// SurveyRequestTimeout is the timeout the behaviour should use when attempting to contact a node while surveying a region.
	SurveyRequestTimeout time.Duration

	// SurveyWalkInBound is the number of nodes a region survey contacts without finding a region member
	// before concluding the region is empty.
	SurveyWalkInBound int

	// SurveyInitialPrefixLen is the prefix length the region map is seeded with, giving 2^SurveyInitialPrefixLen regions.
	SurveyInitialPrefixLen int

	// SurveyMinPopulation is the region population at or below which two sibling regions merge.
	SurveyMinPopulation int

	// SurveyMaxPopulation is the region population above which a region splits.
	SurveyMaxPopulation int
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *PublishConfig[K, N, M]) Validate() error {
	if cfg.Logger == nil {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("logger must not be nil"),
		}
	}

	if cfg.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}

	if cfg.Meter == nil {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("meter must not be nil"),
		}
	}

	if cfg.QueueCapacity < 1 {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("queue capacity must be greater than zero"),
		}
	}

	if cfg.PoolConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("pool concurrency must be greater than zero"),
		}
	}

	if cfg.OptimisticRequestConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("optimistic request concurrency must be greater than zero"),
		}
	}

	if cfg.FollowUpRequestConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "PublishConfig",
			Err:       fmt.Errorf("follow up request concurrency must be greater than zero"),
		}
	}

	// A region publish needs both a keystore to enumerate keys and a way to build their records
	if cfg.Keystore != nil && cfg.RecordSource != nil {
		if cfg.RegionReplication < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("region replication must be greater than zero"),
			}
		}

		if cfg.RegionMaxInFlight < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("region max in flight must be greater than zero"),
			}
		}
	}

	if cfg.EnableSurvey {
		if cfg.SurveyTargetFunc == nil {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("survey target function must not be nil when survey is enabled"),
			}
		}

		if cfg.SurveyInterval < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("survey interval must be greater than zero"),
			}
		}

		if cfg.SurveyRegionTimeout < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("survey region timeout must be greater than zero"),
			}
		}

		if cfg.SurveyRequestConcurrency < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("survey request concurrency must be greater than zero"),
			}
		}

		if cfg.SurveyRequestTimeout < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("survey request timeout must be greater than zero"),
			}
		}

		if cfg.SurveyWalkInBound < 1 {
			return &coordt.ConfigurationError{
				Component: "PublishConfig",
				Err:       fmt.Errorf("survey walk-in bound must be greater than zero"),
			}
		}
	}

	return nil
}

// DefaultPublishConfig returns a [PublishConfig] with default values.
func DefaultPublishConfig[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]]() *PublishConfig[K, N, M] {
	return &PublishConfig[K, N, M]{
		Logger:                        slog.Default(),
		Tracer:                        coordt.NoopTracer(),
		Meter:                         coordt.NoopMeter(),
		QueueCapacity:                 1024, // MAGIC
		PoolConcurrency:               3,    // MAGIC
		OptimisticRequestConcurrency:  3,    // MAGIC
		FollowUpRequestConcurrency:    3,    // MAGIC
		OptimisticIndividualCertainty: 0.9,  // MAGIC
		OptimisticSetStrictness:       0.1,  // MAGIC
		RegionMaxInFlight:             16,   // MAGIC
		VerifyResponse:                func(req, resp M) error { return nil },

		EnableSurvey:             false,
		SurveyInterval:           22 * time.Hour,  // MAGIC
		SurveyRegionTimeout:      5 * time.Minute, // MAGIC
		SurveyRequestConcurrency: 3,               // MAGIC
		SurveyRequestTimeout:     time.Minute,     // MAGIC
		SurveyWalkInBound:        20,              // MAGIC
		SurveyInitialPrefixLen:   0,               // MAGIC
		SurveyMinPopulation:      10,              // MAGIC
		SurveyMaxPopulation:      40,              // MAGIC
	}
}

// PublishBehaviour stores records with other nodes and runs the region survey and reprovide.
type PublishBehaviour[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// cfg is a copy of the optional configuration supplied to the behaviour
	cfg PublishConfig[K, N, M]

	// performMu is held while Perform is executing to ensure sequential execution of work.
	performMu sync.Mutex

	// pool is the publish pool state machine used for managing individual publishes.
	// it must only be accessed while performMu is held
	pool coordt.StateMachine[publish.PoolEvent, publish.PoolState]

	// survey is the region survey state machine, responsible for keeping the region map current by
	// surveying each region on a schedule. It is nil unless [PublishConfig.EnableSurvey] is set.
	// it must only be accessed while performMu is held
	survey coordt.StateMachine[publish.SurveyEvent, publish.SurveyState]

	// self is the node the behaviour runs on, passed to each region publish it starts.
	self N

	// activeRegion is the region publish currently running, or nil when none is.
	// it must only be accessed while performMu is held
	activeRegion *publish.Region[K, N, M]

	// activeRegionID is the id of the active region publish.
	// it must only be accessed while performMu is held
	activeRegionID coordt.ActivityID

	// pendingPrefix and pendingNodes hold the next surveyed region waiting to be published, valid
	// only while havePending is set. They apply backpressure: the survey does not start a new region
	// survey while a region is held.
	// they must only be accessed while performMu is held
	pendingPrefix bitstr.Key
	pendingNodes  []N
	havePending   bool

	// pendingOutbound is a queue of outbound events.
	// it must only be accessed while performMu is held
	pendingOutbound []BehaviourEvent

	// notifiers is a map that keeps track of event notifications for each running publish.
	// it must only be accessed while performMu is held
	notifiers map[coordt.ActivityID]*queryNotifier[K, N, M, *EventPublishFinished[K, N]]

	// inbound is a bounded queue of inbound events that are awaiting processing
	inbound *inboundQueue

	// counterInboundDropped counts the events dropped because the inbound queue was full.
	counterInboundDropped metric.Int64Counter

	// gaugeInboundDepth tracks the number of events waiting in the inbound queue.
	gaugeInboundDepth metric.Int64ObservableGauge

	// nextDue is the time the publish pool last reported it could next make progress
	// without an event arriving, or the zero time if it reported none.
	// it must only be accessed while performMu is held
	nextDue time.Time

	// surveyDue is the time the survey last reported it could next make progress without an event
	// arriving, or the zero time if it reported none.
	// it must only be accessed while performMu is held
	surveyDue time.Time

	// regionDue is the time the active region publish last reported it could next make progress
	// without an event arriving, or the zero time if it reported none.
	// it must only be accessed while performMu is held
	regionDue time.Time

	// pollAgain records that the pool reported a publish ending rather than a due time,
	// so nextDue is stale until the pool is advanced again.
	// it must only be accessed while performMu is held
	pollAgain bool

	ready chan struct{}

	// readyTimer signals ready when the pool's next due time arrives.
	readyTimer *readyTimer
}

// NewPublishBehaviour returns a new [PublishBehaviour] that publishes through publishPool.
func NewPublishBehaviour[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](publishPool *publish.Pool[K, N, M], self N, rt kad.RoutingTable[K, N], cfg *PublishConfig[K, N, M]) (*PublishBehaviour[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultPublishConfig[K, N, M]()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	b := &PublishBehaviour[K, N, M]{
		self:      self,
		cfg:       *cfg,
		pool:      publishPool,
		notifiers: make(map[coordt.ActivityID]*queryNotifier[K, N, M, *EventPublishFinished[K, N]]),
		inbound:   newInboundQueue(cfg.QueueCapacity),
		ready:     make(chan struct{}, 1),
	}
	if b.cfg.VerifyResponse == nil {
		b.cfg.VerifyResponse = func(req, resp M) error { return nil }
	}

	var err error

	b.counterInboundDropped, err = cfg.Meter.Int64Counter(
		"publish_inbound_events_dropped",
		metric.WithDescription("Total number of events dropped because the publish behaviour's inbound queue was full"),
	)
	if err != nil {
		return nil, fmt.Errorf("create publish_inbound_events_dropped counter: %w", err)
	}

	b.gaugeInboundDepth, err = cfg.Meter.Int64ObservableGauge(
		"publish_inbound_queue_depth",
		metric.WithDescription("Number of events waiting in the publish behaviour's inbound queue"),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			o.Observe(b.inbound.depth.Load())
			return nil
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create publish_inbound_queue_depth gauge: %w", err)
	}

	if cfg.EnableSurvey {
		tableCfg := prefix.DefaultConfig()
		tableCfg.InitialPrefixLen = cfg.SurveyInitialPrefixLen
		tableCfg.MinPopulation = cfg.SurveyMinPopulation
		tableCfg.MaxPopulation = cfg.SurveyMaxPopulation

		table, err := prefix.NewTable[K](tableCfg)
		if err != nil {
			return nil, fmt.Errorf("survey table: %w", err)
		}

		surveyCfg := publish.DefaultSurveyConfig()
		surveyCfg.Logger = cfg.Logger
		surveyCfg.Tracer = cfg.Tracer
		surveyCfg.Meter = cfg.Meter
		surveyCfg.Interval = cfg.SurveyInterval
		surveyCfg.RegionTimeout = cfg.SurveyRegionTimeout
		surveyCfg.RequestConcurrency = cfg.SurveyRequestConcurrency
		surveyCfg.RequestTimeout = cfg.SurveyRequestTimeout
		surveyCfg.WalkInBound = cfg.SurveyWalkInBound

		b.survey, err = publish.NewSurvey(self, rt, table, cfg.SurveyTargetFunc, surveyCfg)
		if err != nil {
			return nil, fmt.Errorf("survey: %w", err)
		}
	}

	b.readyTimer = newReadyTimer(b.ready)

	// The survey schedule starts running as soon as it is created, so signal ready once to get the
	// Perform that arms a timer for it. Otherwise a node that is never notified never surveys.
	if b.survey != nil {
		signalReady(b.ready)
	}

	return b, nil
}

func (b *PublishBehaviour[K, N, M]) stopReadyTimer() {
	b.performMu.Lock()
	defer b.performMu.Unlock()
	b.readyTimer.Disarm()
}

func (b *PublishBehaviour[K, N, M]) Ready() <-chan struct{} {
	return b.ready
}

func (b *PublishBehaviour[K, N, M]) Notify(ctx context.Context, ev BehaviourEvent) {
	ctx, span := coordt.StartSpan(ctx, b.cfg.Tracer, "PublishBehaviour.Notify")
	defer span.End()

	if !b.inbound.enqueue(CtxEvent[BehaviourEvent]{Ctx: ctx, Event: ev}) {
		b.counterInboundDropped.Add(ctx, 1)
		attrs := []any{slog.String("event", fmt.Sprintf("%T", ev))}
		if aid := b.reportDropped(ctx, ev); aid != "" {
			attrs = append(attrs, logAttrActivityID(aid))
		}
		b.cfg.Logger.Warn("dropped inbound event", attrs...)
		return
	}

	signalReady(b.ready)
}

// reportDropped tells the caller of a dropped operation that it will not be carried out and
// returns the activity id of that operation, if it had one. An event that starts a publish
// leaves a caller waiting on its monitor for a terminal event that would otherwise never arrive.
func (b *PublishBehaviour[K, N, M]) reportDropped(ctx context.Context, ev BehaviourEvent) coordt.ActivityID {
	var activityID coordt.ActivityID
	var monitor QueryMonitor[K, N, M, *EventPublishFinished[K, N]]

	switch ev := ev.(type) {
	case *EventStartFollowUpPublish[K, N, M]:
		activityID, monitor = ev.ActivityID, ev.Notify
	case *EventStartStaticPublish[K, N, M]:
		activityID, monitor = ev.ActivityID, ev.Notify
	case *EventStartOptimisticPublish[K, N, M]:
		activityID, monitor = ev.ActivityID, ev.Notify
	default:
		return ""
	}

	if monitor == nil {
		return activityID
	}

	n := &queryNotifier[K, N, M, *EventPublishFinished[K, N]]{monitor: monitor}
	n.NotifyFinished(ctx, &EventPublishFinished[K, N]{ActivityID: activityID, Err: ErrEventDropped})
	return activityID
}

func (b *PublishBehaviour[K, N, M]) Perform(ctx context.Context) (out BehaviourEvent, performed bool) {
	b.performMu.Lock()
	defer b.performMu.Unlock()

	ctx, span := coordt.StartSpan(ctx, b.cfg.Tracer, "PublishBehaviour.Perform")
	defer span.End()

	defer func() { b.updateReadyStatus(performed) }()

	// first send any pending query notifications
	for _, w := range b.notifiers {
		w.DrainPending()
	}

	// drain queued outbound events before starting new work.
	ev, ok := b.nextPendingOutbound()
	if ok {
		return ev, true
	}

	// perform one piece of pending inbound work.
	ev, ok = b.performNextInbound(ctx)
	if ok {
		return ev, true
	}

	// poll the shared pool, the active region and the survey to give each an opportunity to work
	b.pollChildren(ctx)

	// return any queued outbound work that may have been generated
	return b.nextPendingOutbound()
}

// pollChildren advances the shared publish pool, the active region publish and the survey under one
// clock, queuing any event each surfaces rather than returning at the first. A held region is
// promoted into the active slot once it is free, and the survey is not polled while a region is held.
//
// pollChildren must only be called while performMu is held.
func (b *PublishBehaviour[K, N, M]) pollChildren(ctx context.Context) {
	// every state machine advanced for this poll sees the same instant
	now := time.Now()

	b.pollAgain = false

	// advance the shared publish pool to trigger any timeouts and other scheduled work
	if ev, ok := b.advancePool(ctx, now, &publish.EventPoolPoll{}); ok {
		b.pendingOutbound = append(b.pendingOutbound, ev)
	}

	// advance the active region publish so it can start the next store it has ready
	if ev, ok := b.advanceActiveRegion(ctx, now); ok {
		b.pendingOutbound = append(b.pendingOutbound, ev)
	}

	// poll the survey so a due region survey can start, but only while no region is held; a held
	// region applies backpressure, stalling the survey until publishing catches up
	if !b.havePending {
		if ev, ok := b.advanceSurvey(ctx, now, &publish.EventSurveyPoll{}); ok {
			b.pendingOutbound = append(b.pendingOutbound, ev)
		}
	}

	// promote a held region into the active slot once it is free
	b.promotePending()
}

func (b *PublishBehaviour[K, N, M]) nextPendingOutbound() (BehaviourEvent, bool) {
	if len(b.pendingOutbound) == 0 {
		return nil, false
	}
	var ev BehaviourEvent
	ev, b.pendingOutbound = b.pendingOutbound[0], b.pendingOutbound[1:]
	return ev, true
}

func (b *PublishBehaviour[K, N, M]) queueAddNodesEvent(nodes []N) {
	if len(nodes) == 0 {
		return
	}
	b.pendingOutbound = append(b.pendingOutbound, &EventAddNodes[K, N]{
		NodeIDs: nodes,
	})
}

func (b *PublishBehaviour[K, N, M]) nextPendingInbound() (CtxEvent[BehaviourEvent], bool) {
	return b.inbound.dequeue()
}

// updateReadyStatus signals whether the behaviour has further work to do. It is
// called at the end of every Perform, passing whether that call produced an
// event.
//
// A Perform that produced an event may be able to produce another one straight
// away: the publish pool dispatches at most one message per advance, so a
// publish with several seed nodes needs several calls to contact them all.
// The event loop only calls Perform in response to a ready signal, so without
// re-signalling here a publish would contact one node and then wait for that
// node's response before contacting the next.
//
// A behaviour with no work to do arms a timer for the publish's next due time.
func (b *PublishBehaviour[K, N, M]) updateReadyStatus(performed bool) {
	if performed || b.pollAgain || len(b.pendingOutbound) != 0 {
		signalReady(b.ready)
		return
	}

	if !b.inbound.empty() {
		signalReady(b.ready)
		return
	}

	b.readyTimer.Arm(earlier(earlier(b.nextDue, b.surveyDue), b.regionDue))
}

func (b *PublishBehaviour[K, N, M]) performNextInbound(ctx context.Context) (BehaviourEvent, bool) {
	ctx, span := coordt.StartSpan(ctx, b.cfg.Tracer, "PublishBehaviour.performNextInbound")
	defer span.End()
	pev, ok := b.nextPendingInbound()
	if !ok {
		return nil, false
	}

	// every state machine advanced for this event sees the same instant
	now := time.Now()

	var cmd publish.PoolEvent
	switch ev := pev.Event.(type) {
	case *EventStartFollowUpPublish[K, N, M]:
		b.cfg.Logger.Debug("starting follow up publish", logAttrActivityID(ev.ActivityID), logAttrKey(ev.Target), slog.Int("seeds", len(ev.KnownClosestNodes)))
		cmd = &publish.EventPoolStartFollowUp[K, N, M]{
			ActivityID: ev.ActivityID,
			Target:     ev.Target,
			Message:    ev.Message,
			Seed:       ev.KnownClosestNodes,
		}
		if ev.Notify != nil {
			b.notifiers[ev.ActivityID] = &queryNotifier[K, N, M, *EventPublishFinished[K, N]]{monitor: ev.Notify}
		}

	case *EventStartStaticPublish[K, N, M]:
		b.cfg.Logger.Debug("starting static publish", logAttrActivityID(ev.ActivityID), logAttrKey(ev.Target), slog.Int("nodes", len(ev.Nodes)), slog.Int("quorum", ev.Quorum))
		cmd = &publish.EventPoolStartStatic[K, N, M]{
			ActivityID: ev.ActivityID,
			Target:     ev.Target,
			Message:    ev.Message,
			Nodes:      ev.Nodes,
			Quorum:     ev.Quorum,
		}
		if ev.Notify != nil {
			b.notifiers[ev.ActivityID] = &queryNotifier[K, N, M, *EventPublishFinished[K, N]]{monitor: ev.Notify}
		}

	case *EventStartOptimisticPublish[K, N, M]:
		b.cfg.Logger.Debug("starting optimistic publish", logAttrActivityID(ev.ActivityID), logAttrKey(ev.Target), slog.Int("seeds", len(ev.KnownClosestNodes)), slog.Int("network_size", ev.NetworkSize))
		cmd = &publish.EventPoolStartOptimistic[K, N, M]{
			ActivityID:  ev.ActivityID,
			Target:      ev.Target,
			Message:     ev.Message,
			Seed:        ev.KnownClosestNodes,
			NetworkSize: ev.NetworkSize,
		}
		if ev.Notify != nil {
			b.notifiers[ev.ActivityID] = &queryNotifier[K, N, M, *EventPublishFinished[K, N]]{monitor: ev.Notify}
		}

	case *EventGetCloserNodesSuccess[K, N]:
		if ev.ActivityID == publish.SurveyActivityID {
			return b.advanceSurvey(ctx, now, &publish.EventSurveyFindCloserResponse[K, N]{
				NodeID:      ev.To,
				CloserNodes: ev.CloserNodes,
			})
		}

		b.queueAddNodesEvent(ev.CloserNodes)

		waiter, ok := b.notifiers[ev.ActivityID]
		if ok {
			waiter.TryNotifyProgressed(ctx, &EventQueryProgressed[K, N, M]{
				NodeID:     ev.To,
				ActivityID: ev.ActivityID,
			})
		}

		cmd = &publish.EventPoolGetCloserNodesSuccess[K, N]{
			NodeID:      ev.To,
			ActivityID:  ev.ActivityID,
			Target:      ev.Target,
			CloserNodes: ev.CloserNodes,
		}

	case *EventGetCloserNodesFailure[K, N]:
		if ev.ActivityID == publish.SurveyActivityID {
			return b.advanceSurvey(ctx, now, &publish.EventSurveyFindCloserFailure[K, N]{
				NodeID: ev.To,
				Error:  ev.Err,
			})
		}

		b.cfg.Logger.Debug("publish request failed", logAttrActivityID(ev.ActivityID), logAttrNodeID(ev.To), logAttrError(ev.Err))

		// queue an event that will notify the routing behaviour of a failed node
		b.pendingOutbound = append(b.pendingOutbound, &EventNotifyNonConnectivity[K, N]{
			ev.To,
		})

		cmd = &publish.EventPoolGetCloserNodesFailure[K, N]{
			NodeID:     ev.To,
			ActivityID: ev.ActivityID,
			Target:     ev.Target,
			Error:      ev.Err,
		}

	case *EventSendMessageSuccess[K, N, M]:
		b.queueAddNodesEvent(ev.CloserNodes)
		if waiter, ok := b.notifiers[ev.ActivityID]; ok {
			waiter.TryNotifyProgressed(ctx, &EventQueryProgressed[K, N, M]{
				NodeID:     ev.To,
				ActivityID: ev.ActivityID,
				Response:   ev.Response,
			})
		}

		storeErr := b.cfg.VerifyResponse(ev.Request, ev.Response)

		// a store for the active region's key is routed to that region, not the shared pool
		if b.activeRegion != nil && b.activeRegion.Handles(ev.ActivityID) {
			if storeErr != nil {
				return b.advanceRegion(ctx, now, &publish.EventRegionStoreRecordFailure[K, N, M]{
					ActivityID: ev.ActivityID,
					NodeID:     ev.To,
					Request:    ev.Request,
					Error:      storeErr,
				})
			}
			return b.advanceRegion(ctx, now, &publish.EventRegionStoreRecordSuccess[K, N, M]{
				ActivityID: ev.ActivityID,
				NodeID:     ev.To,
				Request:    ev.Request,
				Response:   ev.Response,
			})
		}

		if storeErr != nil {
			cmd = &publish.EventPoolStoreRecordFailure[K, N, M]{
				ActivityID: ev.ActivityID,
				NodeID:     ev.To,
				Request:    ev.Request,
				Error:      storeErr,
			}
			break
		}

		cmd = &publish.EventPoolStoreRecordSuccess[K, N, M]{
			ActivityID: ev.ActivityID,
			NodeID:     ev.To,
			Request:    ev.Request,
			Response:   ev.Response,
		}

	case *EventSendMessageFailure[K, N, M]:
		b.cfg.Logger.Debug("publish request failed", logAttrActivityID(ev.ActivityID), logAttrNodeID(ev.To), logAttrError(ev.Err))

		// queue an event that will notify the routing behaviour of a failed node
		b.pendingOutbound = append(b.pendingOutbound, &EventNotifyNonConnectivity[K, N]{
			ev.To,
		})

		// a store for the active region's key is routed to that region, not the shared pool
		if b.activeRegion != nil && b.activeRegion.Handles(ev.ActivityID) {
			return b.advanceRegion(ctx, now, &publish.EventRegionStoreRecordFailure[K, N, M]{
				ActivityID: ev.ActivityID,
				NodeID:     ev.To,
				Request:    ev.Request,
				Error:      ev.Err,
			})
		}

		cmd = &publish.EventPoolStoreRecordFailure[K, N, M]{
			NodeID:     ev.To,
			ActivityID: ev.ActivityID,
			Request:    ev.Request,
			Error:      ev.Err,
		}

	case *EventStopQuery:
		cmd = &publish.EventPoolStopPublish{
			ActivityID: ev.ActivityID,
		}

	default:
		panic(fmt.Sprintf("unexpected dht event: %T", ev))
	}

	// attempt to advance the publish pool
	return b.advancePool(ctx, now, cmd)
}

func (b *PublishBehaviour[K, N, M]) advancePool(ctx context.Context, now time.Time, ev publish.PoolEvent) (out BehaviourEvent, term bool) {
	ctx, span := coordt.StartSpan(ctx, b.cfg.Tracer, "PublishBehaviour.advancePool")
	coordt.SetInEvent(span, ev)
	defer func() {
		coordt.SetOutEvent(span, out)
		span.End()
	}()

	b.pollAgain = false

	pstate := b.pool.Advance(ctx, now, ev)
	switch st := pstate.(type) {
	case *publish.StatePoolIdle:
		// nothing to do
		b.nextDue = time.Time{}
	case *publish.StatePoolWaiting:
		// nothing to do except wait for message responses or timeouts
		b.nextDue = st.NextDue
	case *publish.StatePoolFindCloser[K, N]:
		return &EventOutboundGetCloserNodes[K, N]{
			ActivityID: st.ActivityID,
			To:         st.NodeID,
			Target:     st.Target,
			Deadline:   st.Deadline,
			Notify:     b,
		}, true
	case *publish.StatePoolStoreRecord[K, N, M]:
		b.cfg.Logger.Debug("publish storing record", logAttrActivityID(st.ActivityID), logAttrKey(st.Message.Target()), logAttrNodeID(st.NodeID))
		return &EventOutboundSendMessage[K, N, M]{
			ActivityID: st.ActivityID,
			To:         st.NodeID,
			Message:    st.Message,
			Deadline:   st.Deadline,
			Notify:     b,
		}, true
	case *publish.StatePoolPublishFinished[K, N]:
		// the state has no due time and the pool has removed the publish, so the
		// pool must be advanced again to report when the remaining publishes are next due
		b.pollAgain = true

		b.cfg.Logger.Debug("publish finished",
			logAttrActivityID(st.ActivityID),
			slog.Int("stored", len(st.Contacted)-len(st.Errors)),
			slog.Int("contacted", len(st.Contacted)),
			slog.Int("failed", len(st.Errors)),
			slog.Int("queries", st.QueryStats.Requests),
		)

		waiter, ok := b.notifiers[st.ActivityID]
		if ok {
			waiter.NotifyFinished(ctx, &EventPublishFinished[K, N]{
				ActivityID: st.ActivityID,
				Contacted:  st.Contacted,
				Errors:     st.Errors,
				QueryStats: st.QueryStats,
			})
			delete(b.notifiers, st.ActivityID)
		}
	case *publish.StatePoolPublishFailure:
		b.pollAgain = true

		if errors.Is(st.Error, publish.ErrPublishStopped) {
			b.cfg.Logger.Debug("publish stopped", logAttrActivityID(st.ActivityID))
		} else {
			b.cfg.Logger.Warn("publish failed", logAttrActivityID(st.ActivityID), logAttrError(st.Error))
		}

		waiter, ok := b.notifiers[st.ActivityID]
		if ok {
			waiter.NotifyFinished(ctx, &EventPublishFinished[K, N]{
				ActivityID: st.ActivityID,
				Err:        st.Error,
			})
			delete(b.notifiers, st.ActivityID)
		}
	default:
		panic(fmt.Sprintf("unexpected pool state: %T", st))
	}

	return nil, false
}

// advanceActiveRegion advances the active region, if any, with a poll.
func (b *PublishBehaviour[K, N, M]) advanceActiveRegion(ctx context.Context, now time.Time) (BehaviourEvent, bool) {
	if b.activeRegion == nil {
		return nil, false
	}
	return b.advanceRegion(ctx, now, &publish.EventRegionPoll{})
}

// advanceRegion advances the active region and acts on the state it reports. A
// [publish.StateRegionStoreRecord] becomes an outbound store message the caller sends; a
// [publish.StateRegionFinished] frees the active slot for the next region.
func (b *PublishBehaviour[K, N, M]) advanceRegion(ctx context.Context, now time.Time, rev publish.RegionEvent) (BehaviourEvent, bool) {
	if b.activeRegion == nil {
		return nil, false
	}

	switch st := b.activeRegion.Advance(ctx, now, rev).(type) {
	case *publish.StateRegionStoreRecord[K, N, M]:
		return &EventOutboundSendMessage[K, N, M]{
			ActivityID: st.ActivityID,
			To:         st.NodeID,
			Message:    st.Message,
			Deadline:   st.Deadline,
			Notify:     b,
		}, true
	case *publish.StateRegionWaiting:
		b.regionDue = st.NextDue
	case *publish.StateRegionFinished[K, N]:
		b.logRegionFinished(st)
		b.activeRegion = nil
		b.activeRegionID = ""
		b.regionDue = time.Time{}
		// the active slot is free, so poll again to promote any held region
		b.pollAgain = true
	}

	return nil, false
}

// logRegionFinished logs a summary of a finished region publish.
func (b *PublishBehaviour[K, N, M]) logRegionFinished(st *publish.StateRegionFinished[K, N]) {
	failed := 0
	for _, res := range st.Results {
		if res.Err != nil || len(res.Errors) > 0 {
			failed++
		}
	}
	b.cfg.Logger.Debug("region publish finished",
		slog.String("region", string(b.activeRegionID)),
		slog.Int("keys", len(st.Results)),
		slog.Int("keys_with_failures", failed),
	)
}

// promotePending starts a held region as the active region once the active slot is free, freeing
// the held slot. A held region with no provided keys leaves the active slot empty so the pipeline
// is not blocked.
func (b *PublishBehaviour[K, N, M]) promotePending() {
	if b.activeRegion != nil || !b.havePending {
		return
	}

	prefix, nodes := b.pendingPrefix, b.pendingNodes
	b.pendingPrefix, b.pendingNodes, b.havePending = "", nil, false

	keys := slices.Collect(b.cfg.Keystore.KeysUnder(prefix))
	if len(keys) == 0 {
		// nothing to publish; leave the active slot free so the survey can carry on
		return
	}

	// the region id is derived from the prefix so it is stable and unique across regions
	regionID := coordt.ActivityID("region-" + string(prefix))
	rpCfg := publish.DefaultRegionPublishConfig()
	rpCfg.Tracer = b.cfg.Tracer
	rpCfg.Replication = b.cfg.RegionReplication
	rpCfg.MaxInFlight = b.cfg.RegionMaxInFlight

	rp, err := publish.NewRegionPublish(regionID, b.self, keys, nodes, b.cfg.RecordSource, rpCfg)
	if err != nil {
		b.cfg.Logger.Warn("failed to start region publish", slog.String("prefix", string(prefix)), logAttrError(err))
		return
	}

	b.activeRegion = rp
	b.activeRegionID = regionID
	b.cfg.Logger.Debug("starting region publish",
		slog.String("region", string(regionID)),
		slog.Int("keys", len(keys)),
		slog.Int("nodes", len(nodes)),
	)
	// the region step in the next poll starts the first key
	b.pollAgain = true
}

// advanceSurvey advances the survey state machine. When no survey is configured it is a no-op, so
// callers may advance it unconditionally. A finished survey starts a region publish directly.
func (b *PublishBehaviour[K, N, M]) advanceSurvey(ctx context.Context, now time.Time, ev publish.SurveyEvent) (BehaviourEvent, bool) {
	if b.survey == nil {
		return nil, false
	}

	ctx, span := coordt.StartSpan(ctx, b.cfg.Tracer, "PublishBehaviour.advanceSurvey")
	defer span.End()

	state := b.survey.Advance(ctx, now, ev)
	switch st := state.(type) {
	case *publish.StateSurveyFindCloser[K, N]:
		b.cfg.Logger.Debug("survey querying node", logAttrNodeID(st.NodeID))
		return &EventOutboundGetCloserNodes[K, N]{
			ActivityID: publish.SurveyActivityID,
			To:         st.NodeID,
			Target:     st.Target,
			Deadline:   st.Deadline,
			Notify:     b,
		}, true
	case *publish.StateSurveyWaiting:
		// survey waiting for a message response, nothing to do
		b.surveyDue = st.NextDue
	case *publish.StateSurveyFinished[K, N]:
		b.cfg.Logger.Debug("survey finished",
			slog.String("prefix", string(st.Prefix)),
			slog.Int("nodes", len(st.Nodes)),
			slog.Duration("elapsed", st.Stats.End.Sub(st.Stats.Start)),
			slog.Int("requests", st.Stats.Requests),
			slog.Int("failures", st.Stats.Failure),
		)

		// the region has been surveyed, so hold it for publishing. The survey has released its query
		// and rescheduled the region, so it must be advanced again to report when the next region
		// falls due.
		b.surveyDue = time.Time{}
		b.pollAgain = true
		b.holdRegion(st.Prefix, st.Nodes)
	case *publish.StateSurveyTimeout:
		// the region has been rescheduled, so the survey must be advanced again to report when the
		// next region falls due
		b.cfg.Logger.Debug("survey timed out", slog.String("prefix", string(st.Prefix)))
		b.pollAgain = true
	case *publish.StateSurveyFailure:
		// the region has been rescheduled, so the survey must be advanced again to report when the
		// next region falls due
		b.cfg.Logger.Warn("survey failure", slog.String("prefix", string(st.Prefix)), logAttrError(st.Error))
		b.pollAgain = true
	case *publish.StateSurveyIdle:
		// no region is due to be surveyed, nothing to do
		b.surveyDue = st.NextDue
	default:
		panic(fmt.Sprintf("unexpected survey state: %T", st))
	}

	return nil, false
}

// holdRegion holds a surveyed region in the pending slot so it is published once the active slot is
// free.
func (b *PublishBehaviour[K, N, M]) holdRegion(region bitstr.Key, nodes []N) {
	// region publishing needs a keystore to enumerate keys and a way to build their records
	if b.cfg.Keystore == nil || b.cfg.RecordSource == nil {
		return
	}
	if len(nodes) == 0 {
		return
	}

	b.pendingPrefix = region
	b.pendingNodes = nodes
	b.havePending = true
}

// A PublishWaiter implements [QueryMonitor] for publishes
type PublishWaiter[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	progressed chan CtxEvent[*EventQueryProgressed[K, N, M]]
	finished   chan CtxEvent[*EventPublishFinished[K, N]]
}

// NewPublishWaiter returns a [PublishWaiter] with a progress channel of n events, or a nil one
// when n is zero.
func NewPublishWaiter[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](n int) *PublishWaiter[K, N, M] {
	w := &PublishWaiter[K, N, M]{
		finished: make(chan CtxEvent[*EventPublishFinished[K, N]], 1),
	}
	if n > 0 {
		w.progressed = make(chan CtxEvent[*EventQueryProgressed[K, N, M]], n)
	}
	return w
}

func (w *PublishWaiter[K, N, M]) Progressed() <-chan CtxEvent[*EventQueryProgressed[K, N, M]] {
	return w.progressed
}

func (w *PublishWaiter[K, N, M]) Finished() <-chan CtxEvent[*EventPublishFinished[K, N]] {
	return w.finished
}

func (w *PublishWaiter[K, N, M]) NotifyProgressed() chan<- CtxEvent[*EventQueryProgressed[K, N, M]] {
	return w.progressed
}

func (w *PublishWaiter[K, N, M]) NotifyFinished() chan<- CtxEvent[*EventPublishFinished[K, N]] {
	return w.finished
}
