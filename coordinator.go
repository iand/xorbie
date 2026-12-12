package xorbie

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/netsize"
	"github.com/iand/xorbie/publish"
	"github.com/iand/xorbie/routing"
)

// ErrClosed is returned by an operation on a closed coordinator.
var ErrClosed = errors.New("coordinator closed")

// ErrAlreadyStarted is returned by [Coordinator.Start] when the coordinator has already been
// started.
var ErrAlreadyStarted = errors.New("coordinator already started")

// A Coordinator coordinates the state machines that comprise a Kademlia DHT
type Coordinator[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// self is the node id of the system the dht is running on
	self N

	// loopCtx is the context the event loop runs with, cancelled by cancel when the
	// coordinator closes.
	loopCtx context.Context
	cancel  context.CancelFunc

	// lifecycleMu guards started and closing, so that Start and Close agree on whether the
	// event loop runs.
	lifecycleMu sync.Mutex
	started     bool
	closing     bool

	// done will be closed when the coordinator's eventLoop exits. Block-read
	// from this channel to wait until resources of this coordinator were
	// cleaned up
	done chan struct{}

	// closed is closed by Close to release the operations waiting on the coordinator.
	closed    chan struct{}
	closeOnce sync.Once

	// cfg is a copy of the optional configuration supplied to the dht
	cfg CoordinatorConfig[K, N, M]

	// rt is the routing table used to look up nodes by distance
	rt kad.RoutingTable[K, N]

	// rtr is the message router used to send messages
	rtr coordt.Router[K, N, M]

	// networkDispatcher hands outbound requests to the node handler for each node
	networkDispatcher *NetworkDispatcher[K, N, M]

	// routingBehaviour is the behaviour responsible for maintaining the routing table
	routingBehaviour Behaviour[BehaviourEvent, BehaviourEvent]

	// queryBehaviour is the behaviour responsible for running user-submitted queries
	queryBehaviour Behaviour[BehaviourEvent, BehaviourEvent]

	// publishBehaviour is the behaviour responsible for running user-submitted queries to store records with nodes
	publishBehaviour Behaviour[BehaviourEvent, BehaviourEvent]

	// tele provides tracing and metric reporting capabilities
	tele *Telemetry

	// nse estimates the number of nodes in the network from the results of completed lookups
	nse *netsize.Estimator[K, N]

	// gauges is the registration of the network size gauge callback, released by Close.
	gauges metric.Registration

	// routingNotifierMu guards access to routingNotifier which may be changed during coordinator operation
	routingNotifierMu sync.RWMutex

	// routingNotifier receives routing notifications
	routingNotifier RoutingNotifier

	// lastActivityID holds the last numeric activity id generated
	lastActivityID atomic.Uint64
}

// RoutingNotifier receives [RoutingNotification] events from the coordinator.
type RoutingNotifier interface {
	Notify(context.Context, RoutingNotification)
}

// CoordinatorConfig configures a [Coordinator].
type CoordinatorConfig[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	// Logger is a structured logger that will be used when logging.
	Logger *slog.Logger

	// MeterProvider is the the meter provider to use when initialising metric instruments.
	MeterProvider metric.MeterProvider

	// TracerProvider is the tracer provider to use when initialising tracing
	TracerProvider trace.TracerProvider

	// ReplicationFactor is the number of nodes a record is stored with, which is also the
	// number of closest nodes a lookup converges on and the number of nodes an operation
	// seeds itself with. Kademlia calls this k.
	ReplicationFactor int

	// AddNodesBatchSize is the most nodes [Coordinator.AddNodes] passes to the routing
	// behaviour in one event, which bounds the work of one event loop pass. Zero means twice
	// ReplicationFactor.
	AddNodesBatchSize int

	// MaxCloserNodes is the most closer nodes a response may hold before it is rejected as
	// invalid and the request counted as failed. It must not exceed AddNodesBatchSize. Zero
	// means AddNodesBatchSize.
	MaxCloserNodes int

	// Network is the configuration used for the [NetworkDispatcher] which sends requests to other nodes.
	Network NetworkConfig

	// Routing is the configuration used for the [RoutingBehaviour] which maintains the health of the routing table.
	Routing RoutingConfig[K, N]

	// Query is the configuration used for the [QueryBehaviour] which manages the execution of user queries.
	Query QueryConfig[K, N]

	// Publish is the configuration used for the [PublishBehaviour] which manages the storing of records with other nodes.
	Publish PublishConfig[K, N, M]
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *CoordinatorConfig[K, N, M]) Validate() error {
	if cfg.Logger == nil {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("logger must not be nil"),
		}
	}

	if cfg.MeterProvider == nil {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("meter provider must not be nil"),
		}
	}

	if cfg.TracerProvider == nil {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("tracer provider must not be nil"),
		}
	}

	if cfg.ReplicationFactor < 1 {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("replication factor must be greater than zero"),
		}
	}

	if cfg.AddNodesBatchSize < 0 {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("add nodes batch size must not be negative"),
		}
	}

	if cfg.MaxCloserNodes < 0 {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("max closer nodes must not be negative"),
		}
	}

	if batchSize, maxCloser := cfg.addNodesLimits(); maxCloser > batchSize {
		return &coordt.ConfigurationError{
			Component: "CoordinatorConfig",
			Err:       fmt.Errorf("max closer nodes %d must not exceed add nodes batch size %d", maxCloser, batchSize),
		}
	}

	// A node handler queues a response with a behaviour before releasing the network
	// capacity its request held, so each queue keeps that many slots for responses and needs
	// at least one more for other events.
	for _, c := range []struct {
		component string
		capacity  int
	}{
		{"Query", cfg.Query.QueueCapacity},
		{"Routing", cfg.Routing.QueueCapacity},
		{"Publish", cfg.Publish.QueueCapacity},
	} {
		if c.capacity <= cfg.Network.Capacity {
			return &coordt.ConfigurationError{
				Component: "CoordinatorConfig",
				Err:       fmt.Errorf("%s queue capacity must be greater than network capacity", c.component),
			}
		}
	}

	return nil
}

func (cfg *CoordinatorConfig[K, N, M]) addNodesLimits() (batchSize, maxCloser int) {
	batchSize = cfg.AddNodesBatchSize
	if batchSize == 0 {
		batchSize = 2 * cfg.ReplicationFactor
	}
	maxCloser = cfg.MaxCloserNodes
	if maxCloser == 0 {
		maxCloser = batchSize
	}
	return batchSize, maxCloser
}

// DefaultCoordinatorConfig returns a [CoordinatorConfig] with default values.
func DefaultCoordinatorConfig[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]]() *CoordinatorConfig[K, N, M] {
	cfg := &CoordinatorConfig[K, N, M]{
		Logger:            slog.Default(),
		MeterProvider:     otel.GetMeterProvider(),
		TracerProvider:    otel.GetTracerProvider(),
		ReplicationFactor: 20, // MAGIC
	}

	cfg.Query = *DefaultQueryConfig[K, N]()
	cfg.Query.Logger = cfg.Logger.With("behaviour", "query")
	cfg.Query.Tracer = cfg.TracerProvider.Tracer(tracerName)
	cfg.Query.Meter = cfg.MeterProvider.Meter(meterName)

	cfg.Routing = *DefaultRoutingConfig[K, N]()
	cfg.Routing.Logger = cfg.Logger.With("behaviour", "routing")
	cfg.Routing.Tracer = cfg.TracerProvider.Tracer(tracerName)
	cfg.Routing.Meter = cfg.MeterProvider.Meter(meterName)

	cfg.Publish = *DefaultPublishConfig[K, N, M]()
	cfg.Publish.Logger = cfg.Logger.With("behaviour", "publish")
	cfg.Publish.Tracer = cfg.TracerProvider.Tracer(tracerName)
	cfg.Publish.Meter = cfg.MeterProvider.Meter(meterName)

	cfg.Network = *DefaultNetworkConfig()
	cfg.Network.Logger = cfg.Logger.With("behaviour", "network")
	cfg.Network.Tracer = cfg.TracerProvider.Tracer(tracerName)
	cfg.Network.Meter = cfg.MeterProvider.Meter(meterName)

	return cfg
}

// NewCoordinator creates a [Coordinator] and returns it without starting it. The coordinator
// does no work until [Coordinator.Start] is called, so a [RoutingNotifier] set before then
// receives every notification. The routing table rt must be safe for concurrent use, as
// [routing.RoutingTableCpl] describes.
func NewCoordinator[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](
	self N,
	rtr coordt.Router[K, N, M],
	rt routing.RoutingTableCpl[K, N],
	cfg *CoordinatorConfig[K, N, M],
) (*Coordinator[K, N, M], error) {
	if cfg == nil {
		cfg = DefaultCoordinatorConfig[K, N, M]()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	// Each behaviour traces and records metrics through the coordinator's providers. The
	// configuration is copied first, leaving the caller's struct unchanged.
	ccfg := *cfg
	cfg = &ccfg

	behaviourTracer := cfg.TracerProvider.Tracer(tracerName)
	behaviourMeter := cfg.MeterProvider.Meter(meterName)

	cfg.Query.Tracer, cfg.Query.Meter = behaviourTracer, behaviourMeter
	cfg.Routing.Tracer, cfg.Routing.Meter = behaviourTracer, behaviourMeter
	cfg.Publish.Tracer, cfg.Publish.Meter = behaviourTracer, behaviourMeter
	cfg.Network.Tracer, cfg.Network.Meter = behaviourTracer, behaviourMeter

	cfg.Publish.RegionReplication = cfg.ReplicationFactor
	cfg.Routing.Replication = cfg.ReplicationFactor

	cfg.AddNodesBatchSize, cfg.MaxCloserNodes = cfg.addNodesLimits()
	cfg.Network.MaxCloserNodes = cfg.MaxCloserNodes

	// initialize a new telemetry struct
	tele, err := NewTelemetry(cfg.MeterProvider, cfg.TracerProvider)
	if err != nil {
		return nil, fmt.Errorf("init telemetry: %w", err)
	}

	// Both behaviours report the results of their completed lookups to the one estimator.
	nse, err := netsize.New[K, N](nil)
	if err != nil {
		return nil, fmt.Errorf("network size estimator: %w", err)
	}
	cfg.Query.NetworkSize = nse
	cfg.Routing.NetworkSize = nse

	queryBehaviour, err := NewQueryBehaviour[K, N, M](self, &cfg.Query)
	if err != nil {
		return nil, fmt.Errorf("query behaviour: %w", err)
	}

	routingBehaviour, err := NewRoutingBehaviour(self, rt, &cfg.Routing)
	if err != nil {
		return nil, fmt.Errorf("routing behaviour: %w", err)
	}

	networkDispatcher, err := NewNetworkDispatcher(rtr, &cfg.Network)
	if err != nil {
		return nil, fmt.Errorf("network dispatcher: %w", err)
	}

	bpCfg := publish.DefaultPoolConfig()
	bpCfg.Tracer = tele.Tracer
	bpCfg.Concurrency = cfg.Publish.PoolConcurrency
	bpCfg.Optimistic.RequestConcurrency = cfg.Publish.OptimisticRequestConcurrency
	bpCfg.FollowUp.RequestConcurrency = cfg.Publish.FollowUpRequestConcurrency
	bpCfg.Optimistic.ReplicationFactor = cfg.ReplicationFactor
	bpCfg.FollowUp.NumResults = cfg.ReplicationFactor
	bpCfg.Optimistic.IndividualCertainty = cfg.Publish.OptimisticIndividualCertainty
	bpCfg.Optimistic.SetStrictness = cfg.Publish.OptimisticSetStrictness

	b, err := publish.NewPool[K, N, M](self, bpCfg)
	if err != nil {
		return nil, fmt.Errorf("publish: %w", err)
	}

	publishBehaviour, err := NewPublishBehaviour(b, self, rt, &cfg.Publish)
	if err != nil {
		return nil, fmt.Errorf("publish behaviour: %w", err)
	}

	queryBehaviour.network = networkDispatcher
	networkDispatcher.capacity.onFreed = queryBehaviour.capacityFreed

	queryBehaviour.inbound.setReserve(cfg.Network.Capacity)
	routingBehaviour.inbound.setReserve(cfg.Network.Capacity)
	publishBehaviour.inbound.setReserve(cfg.Network.Capacity)

	gauges, err := registerNetworkSizeGauges(behaviourMeter, nse.Estimate)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())

	d := &Coordinator[K, N, M]{
		self:    self,
		tele:    tele,
		cfg:     *cfg,
		rtr:     rtr,
		rt:      rt,
		nse:     nse,
		gauges:  gauges,
		loopCtx: ctx,
		cancel:  cancel,
		done:    make(chan struct{}),
		closed:  make(chan struct{}),

		networkDispatcher: networkDispatcher,
		routingBehaviour:  routingBehaviour,
		queryBehaviour:    queryBehaviour,
		publishBehaviour:  publishBehaviour,

		routingNotifier: nullRoutingNotifier{},
	}

	return d, nil
}

// Start starts the coordinator's event loop. Operations called before Start wait until it is
// called. Start returns [ErrAlreadyStarted] if the coordinator has been started and [ErrClosed]
// if it has been closed.
func (c *Coordinator[K, N, M]) Start() error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.closing {
		return ErrClosed
	}
	if c.started {
		return ErrAlreadyStarted
	}
	c.started = true
	go c.eventLoop(c.loopCtx)
	return nil
}

// Close cleans up all resources associated with this Coordinator and may be called more than
// once, whether or not the coordinator was started.
func (c *Coordinator[K, N, M]) Close() error {
	c.closeOnce.Do(func() {
		c.lifecycleMu.Lock()
		c.closing = true
		if !c.started {
			close(c.done)
		}
		c.lifecycleMu.Unlock()

		c.stopEventLoop()

		if err := c.gauges.Unregister(); err != nil {
			c.cfg.Logger.Debug("failed to unregister network size gauges", logAttrError(err))
		}

		// the event loop has exited so no further work can be dispatched to the
		// node handlers, stop them and release their goroutines
		c.networkDispatcher.Close()
		for _, b := range []Behaviour[BehaviourEvent, BehaviourEvent]{c.routingBehaviour, c.queryBehaviour, c.publishBehaviour} {
			if s, ok := b.(interface{ stopReadyTimer() }); ok {
				s.stopReadyTimer()
			}
		}

		close(c.closed)
	})
	return nil
}

func (c *Coordinator[K, N, M]) stopEventLoop() {
	c.cancel()
	<-c.done
}

// ID returns the node id the coordinator runs on.
func (c *Coordinator[K, N, M]) ID() N {
	return c.self
}

func (c *Coordinator[K, N, M]) eventLoop(ctx context.Context) {
	defer close(c.done)

	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.eventLoop")
	defer span.End()

	for {
		// The select is the loop's only idle point, so the work of a pass is everything
		// after it. Choosing the behaviour here rather than performing it in the case
		// keeps that boundary in one place.
		var perform func(context.Context) (BehaviourEvent, bool)

		select {
		case <-ctx.Done():
			// coordinator is closing
			return
		case <-c.routingBehaviour.Ready():
			perform = c.routingBehaviour.Perform
		case <-c.queryBehaviour.Ready():
			perform = c.queryBehaviour.Perform
		case <-c.publishBehaviour.Ready():
			perform = c.publishBehaviour.Perform
		}

		start := time.Now()

		if ev, ok := perform(ctx); ok {
			c.dispatchEvent(ctx, ev)
		}

		c.tele.RecordEventLoopPass(ctx, time.Since(start))
	}
}

func (c *Coordinator[K, N, M]) dispatchEvent(ctx context.Context, ev BehaviourEvent) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.dispatchEvent")
	if span.IsRecording() {
		span.SetAttributes(attribute.String("event_type", fmt.Sprintf("%T", ev)))
	}
	defer span.End()

	switch ev := ev.(type) {
	case NetworkCommand:
		c.networkDispatcher.Notify(ctx, ev)
	case QueryCommand:
		c.queryBehaviour.Notify(ctx, ev)
	case PublishCommand:
		c.publishBehaviour.Notify(ctx, ev)
	case RoutingCommand:
		c.routingBehaviour.Notify(ctx, ev)
	case RoutingNotification:
		c.routingNotifierMu.RLock()
		rn := c.routingNotifier
		c.routingNotifierMu.RUnlock()
		rn.Notify(ctx, ev)
	default:
		panic(fmt.Sprintf("unexpected event: %T", ev))
	}
}

// SetRoutingNotifier registers rn as the sink for routing notifications, replacing any previous one.
func (c *Coordinator[K, N, M]) SetRoutingNotifier(rn RoutingNotifier) {
	c.routingNotifierMu.Lock()
	c.routingNotifier = rn
	c.routingNotifierMu.Unlock()
}

// IsRoutable reports whether the supplied node is present in the local routing table.
func (c *Coordinator[K, N, M]) IsRoutable(ctx context.Context, id N) bool {
	_, exists := c.rt.GetNode(id.Key())

	return exists
}

// NetworkSize reports the estimated number of nodes in the network, measured from the results
// of the lookups the coordinator has performed. It returns [netsize.ErrNotEnoughData] when too
// few lookups have completed for an estimate to be made.
func (c *Coordinator[K, N, M]) NetworkSize() (netsize.Estimate, error) {
	return c.nse.Estimate(time.Now())
}

// GetClosestNodes requests the n closest nodes to the key from the node's local routing table.
func (c *Coordinator[K, N, M]) GetClosestNodes(ctx context.Context, k K, n int) ([]N, error) {
	return c.rt.NearestNodes(k, n), nil
}

// QueryOptions holds the settings of one query started by [Coordinator.QueryClosest] or
// [Coordinator.QueryMessage]. A nil *QueryOptions, or a zero field, uses the coordinator's
// configured value.
type QueryOptions struct {
	// NumResults is the minimum number of nodes to contact successfully before the query is
	// complete; zero uses [CoordinatorConfig.ReplicationFactor].
	NumResults int

	// RequestConcurrency is the maximum number of requests the query may have awaiting a
	// response; zero uses [QueryConfig.RequestConcurrency].
	RequestConcurrency int
}

// resolveQueryOptions returns a copy of opts with each zero field replaced by the configured
// value, or an error if a field is negative. A nil opts gives the configured values.
func resolveQueryOptions(opts *QueryOptions, replication, requestConcurrency int) (QueryOptions, error) {
	if opts == nil {
		return QueryOptions{NumResults: replication, RequestConcurrency: requestConcurrency}, nil
	}
	return opts.resolve(replication, requestConcurrency)
}

// resolve returns opts with each zero field replaced by the configured value, or an error if a
// field is negative.
func (opts QueryOptions) resolve(replication, requestConcurrency int) (QueryOptions, error) {
	if opts.NumResults < 0 {
		return opts, fmt.Errorf("query num results must not be negative: %d", opts.NumResults)
	}
	if opts.RequestConcurrency < 0 {
		return opts, fmt.Errorf("query request concurrency must not be negative: %d", opts.RequestConcurrency)
	}
	if opts.NumResults == 0 {
		opts.NumResults = replication
	}
	if opts.RequestConcurrency == 0 {
		opts.RequestConcurrency = requestConcurrency
	}
	return opts, nil
}

// QueryClosest starts a query that attempts to find the closest nodes to the target key.
// It returns the closest nodes found to the target key and statistics on the actions of the query.
//
// The supplied [QueryFunc] is called after each successful request to a node with the ID of the node,
// the response received from the find nodes request made to the node and the current query stats. The query
// terminates when [QueryFunc] returns an error or when the query has visited the configured minimum number
// of closest nodes. fn may be nil, in which case the query terminates only when it has visited the
// configured minimum number of closest nodes.
//
// opts sets the number of nodes the query must contact and the number of requests it may have
// awaiting a response; nil uses the configured values. The query is considered to be exhausted
// when it has received responses from at least that number of nodes and there are no closer nodes
// remaining to be contacted. A negative field in opts returns an error without starting the query.
func (c *Coordinator[K, N, M]) QueryClosest(ctx context.Context, target K, fn coordt.QueryFunc[K, N, M], opts *QueryOptions) ([]N, coordt.QueryStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.QueryClosest")
	defer span.End()

	qo, err := resolveQueryOptions(opts, c.cfg.ReplicationFactor, c.cfg.Query.RequestConcurrency)
	if err != nil {
		return nil, coordt.QueryStats{}, err
	}

	activityID := c.newActivityID()
	c.cfg.Logger.Debug("starting query for closest nodes", logAttrActivityID(activityID), logAttrKey(target))

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if fn == nil {
		fn = func(context.Context, N, M, coordt.QueryStats) error { return nil }
	}

	seedIDs, err := c.GetClosestNodes(ctx, target, qo.NumResults)
	if err != nil {
		return nil, coordt.QueryStats{}, err
	}

	waiter := NewQueryWaiter[K, N, M](qo.NumResults)

	cmd := &EventStartFindCloserQuery[K, N, M]{
		ActivityID:         activityID,
		Target:             target,
		KnownClosestNodes:  seedIDs,
		Notify:             waiter,
		NumResults:         qo.NumResults,
		RequestConcurrency: qo.RequestConcurrency,
	}

	// queue the start of the query
	c.queryBehaviour.Notify(ctx, cmd)

	return c.waitForQuery(ctx, activityID, waiter, fn)
}

// QueryMessage starts a query that iterates over the closest nodes to the target key in the supplied message.
// The message is sent to each node that is visited.
//
// The supplied [QueryFunc] is called after each successful request to a node with the ID of the node,
// the response received from the find nodes request made to the node and the current query stats. The query
// terminates when [QueryFunc] returns an error or when the query has visited the configured minimum number
// of closest nodes. fn may be nil, in which case the query terminates only when it has visited the
// configured minimum number of closest nodes.
//
// opts sets the number of nodes the query must contact and the number of requests it may have
// awaiting a response; nil uses the configured values. The query is considered to be exhausted
// when it has received responses from at least that number of nodes and there are no closer nodes
// remaining to be contacted. A negative field in opts returns an error without starting the query.
func (c *Coordinator[K, N, M]) QueryMessage(ctx context.Context, msg M, fn coordt.QueryFunc[K, N, M], opts *QueryOptions) ([]N, coordt.QueryStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.QueryMessage")
	defer span.End()
	if any(msg) == nil {
		return nil, coordt.QueryStats{}, fmt.Errorf("no message supplied for query")
	}

	qo, err := resolveQueryOptions(opts, c.cfg.ReplicationFactor, c.cfg.Query.RequestConcurrency)
	if err != nil {
		return nil, coordt.QueryStats{}, err
	}

	if fn == nil {
		fn = func(context.Context, N, M, coordt.QueryStats) error { return nil }
	}

	activityID := c.newActivityID()
	c.cfg.Logger.Debug("starting query with message", logAttrActivityID(activityID), logAttrKey(msg.Target()))

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	seedIDs, err := c.GetClosestNodes(ctx, msg.Target(), qo.NumResults)
	if err != nil {
		return nil, coordt.QueryStats{}, err
	}

	waiter := NewQueryWaiter[K, N, M](qo.NumResults)

	cmd := &EventStartMessageQuery[K, N, M]{
		ActivityID:         activityID,
		Target:             msg.Target(),
		Message:            msg,
		KnownClosestNodes:  seedIDs,
		Notify:             waiter,
		NumResults:         qo.NumResults,
		RequestConcurrency: qo.RequestConcurrency,
	}

	// queue the start of the query
	c.queryBehaviour.Notify(ctx, cmd)

	closest, stats, err := c.waitForQuery(ctx, activityID, waiter, fn)
	return closest, stats, err
}

// Publish stores msg with the nodes closest to its key, selecting the most efficient
// strategy it can. It tries the optimistic strategy first and falls back to the follow up
// strategy when the network size is not yet known. It returns when the publish has finished,
// with the counts of what it did.
func (c *Coordinator[K, N, M]) Publish(ctx context.Context, msg M) (coordt.PublishStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.Publish")
	defer span.End()
	stats, err := c.PublishOptimistic(ctx, msg)
	if errors.Is(err, netsize.ErrNotEnoughData) {
		return c.PublishFollowUp(ctx, msg)
	}
	return stats, err
}

// PublishFollowUp stores msg with the nodes closest to its key, waiting until the lookup for
// that key has settled before following up by sending the message. It returns when the publish
// has finished, with the counts of what it did.
func (c *Coordinator[K, N, M]) PublishFollowUp(ctx context.Context, msg M) (coordt.PublishStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.PublishFollowUp")
	defer span.End()
	if any(msg) == nil {
		return coordt.PublishStats{}, fmt.Errorf("no message supplied for publish")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	seeds, err := c.GetClosestNodes(ctx, msg.Target(), c.cfg.ReplicationFactor)
	if err != nil {
		return coordt.PublishStats{}, err
	}

	if len(seeds) == 0 {
		return coordt.PublishStats{}, fmt.Errorf("no nodes known to store the record with")
	}

	waiter := NewPublishWaiter[K, N, M](0)
	start := time.Now()

	activityID := c.newActivityID()
	c.publishBehaviour.Notify(ctx, &EventStartFollowUpPublish[K, N, M]{
		ActivityID:        activityID,
		Target:            msg.Target(),
		Message:           msg,
		KnownClosestNodes: seeds,
		Notify:            waiter,
	})

	return c.awaitPublish(ctx, activityID, waiter, start)
}

// PublishStatic stores msg with the given nodes only, succeeding once quorum of them store the
// record. It returns when the publish has finished, with the counts of what it did.
func (c *Coordinator[K, N, M]) PublishStatic(ctx context.Context, msg M, nodes []N, quorum int) (coordt.PublishStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.PublishStatic")
	defer span.End()
	if any(msg) == nil {
		return coordt.PublishStats{}, fmt.Errorf("no message supplied for publish")
	}

	if len(nodes) == 0 {
		return coordt.PublishStats{}, fmt.Errorf("no nodes supplied for publish")
	}

	if quorum < 1 || quorum > len(nodes) {
		return coordt.PublishStats{}, fmt.Errorf("quorum must be between one and the number of nodes")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	waiter := NewPublishWaiter[K, N, M](0)
	start := time.Now()

	activityID := c.newActivityID()
	c.publishBehaviour.Notify(ctx, &EventStartStaticPublish[K, N, M]{
		ActivityID: activityID,
		Target:     msg.Target(),
		Message:    msg,
		Nodes:      nodes,
		Quorum:     quorum,
		Notify:     waiter,
	})

	return c.awaitPublish(ctx, activityID, waiter, start)
}

// PublishOptimistic stores msg with nodes close to its key, storing with each node as the lookup
// finds it rather than waiting for the lookup to settle. It returns when the publish has finished,
// with the counts of what it did.
//
// The strategy derives its distance thresholds from the size of the network, which is not known
// until enough lookups have completed. Until then this stores nothing and returns
// [netsize.ErrNotEnoughData], leaving the caller to fall back to [Coordinator.PublishFollowUp].
func (c *Coordinator[K, N, M]) PublishOptimistic(ctx context.Context, msg M) (coordt.PublishStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.PublishOptimistic")
	defer span.End()
	if any(msg) == nil {
		return coordt.PublishStats{}, fmt.Errorf("no message supplied for publish")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	est, err := c.NetworkSize()
	if err != nil {
		return coordt.PublishStats{}, fmt.Errorf("network size estimate: %w", err)
	}

	seeds, err := c.GetClosestNodes(ctx, msg.Target(), c.cfg.ReplicationFactor)
	if err != nil {
		return coordt.PublishStats{}, err
	}

	if len(seeds) == 0 {
		return coordt.PublishStats{}, fmt.Errorf("no nodes known to store the record with")
	}

	waiter := NewPublishWaiter[K, N, M](0)
	start := time.Now()

	activityID := c.newActivityID()
	c.publishBehaviour.Notify(ctx, &EventStartOptimisticPublish[K, N, M]{
		ActivityID:        activityID,
		Target:            msg.Target(),
		Message:           msg,
		KnownClosestNodes: seeds,
		NetworkSize:       est.Size,
		Notify:            waiter,
	})

	return c.awaitPublish(ctx, activityID, waiter, start)
}

// awaitPublish blocks until the publish the waiter belongs to has finished and reports what it
// did, measured from start. Whether the counts it reports amount to a success is left to the
// caller, since the number of nodes a record must reach differs by network.
func (c *Coordinator[K, N, M]) awaitPublish(ctx context.Context, activityID coordt.ActivityID, waiter *PublishWaiter[K, N, M], start time.Time) (coordt.PublishStats, error) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.awaitPublish")
	defer span.End()

	ev, err := c.waitForPublish(ctx, activityID, waiter)
	if err != nil {
		return coordt.PublishStats{Start: start, End: time.Now()}, err
	}

	// The per node errors are reported no further, so they are logged here rather than
	// discarded with the event.
	for _, e := range ev.Errors {
		c.cfg.Logger.Debug("node did not store record", logAttrActivityID(ev.ActivityID), logAttrNodeID(e.Node), logAttrError(e.Err))
	}

	stats := coordt.PublishStats{
		Start:         start,
		End:           time.Now(),
		QueryRequests: ev.QueryStats.Requests,
		QuerySuccess:  ev.QueryStats.Success,
		QueryFailure:  ev.QueryStats.Failure,
		StoreRequests: len(ev.Contacted),
		StoreFailure:  len(ev.Errors),
	}
	stats.StoreSuccess = stats.StoreRequests - stats.StoreFailure

	return stats, nil
}

func (c *Coordinator[K, N, M]) waitForQuery(ctx context.Context, activityID coordt.ActivityID, waiter *QueryWaiter[K, N, M], fn coordt.QueryFunc[K, N, M]) ([]N, coordt.QueryStats, error) {
	var lastStats coordt.QueryStats

	// progressed is set to nil once the notifier closes the progress channel, which it
	// does before sending the terminal event. A closed channel is always ready, so
	// leaving it in the select would win the race against the terminal event and
	// discard the outcome of the query.
	progressed := waiter.Progressed()

	for {
		select {
		case <-ctx.Done():
			c.queryBehaviour.Notify(context.WithoutCancel(ctx), &EventStopQuery{ActivityID: activityID})
			return nil, lastStats, ctx.Err()

		case <-c.closed:
			return nil, lastStats, ErrClosed

		case wev, more := <-progressed:
			if !more {
				progressed = nil
				continue
			}
			if w, ok := c.queryBehaviour.(interface{ wake() }); ok {
				w.wake()
			}
			ctx, ev := wev.Ctx, wev.Event
			c.cfg.Logger.Debug("query made progress", logAttrActivityID(activityID), logAttrNodeID(ev.NodeID), slog.Duration("elapsed", time.Since(ev.Stats.Start)), slog.Int("requests", ev.Stats.Requests), slog.Int("failures", ev.Stats.Failure))
			lastStats = coordt.QueryStats{
				Start:    ev.Stats.Start,
				Requests: ev.Stats.Requests,
				Success:  ev.Stats.Success,
				Failure:  ev.Stats.Failure,
			}
			err := fn(ctx, ev.NodeID, ev.Response, lastStats)
			if errors.Is(err, coordt.ErrSkipRemaining) {
				// done
				c.cfg.Logger.Debug("query done", logAttrActivityID(activityID))
				c.queryBehaviour.Notify(ctx, &EventStopQuery{ActivityID: activityID})
				return nil, lastStats, nil
			}
			if err != nil {
				// user defined error that terminates the query
				c.queryBehaviour.Notify(ctx, &EventStopQuery{ActivityID: activityID})
				return nil, lastStats, err
			}
		case wev, more := <-waiter.Finished():
			// drain the progress notification channel
			for pev := range waiter.Progressed() {
				ctx, ev := pev.Ctx, pev.Event
				c.cfg.Logger.Debug("query made progress", logAttrActivityID(activityID), logAttrNodeID(ev.NodeID), slog.Duration("elapsed", time.Since(ev.Stats.Start)), slog.Int("requests", ev.Stats.Requests), slog.Int("failures", ev.Stats.Failure))
				lastStats = coordt.QueryStats{
					Start:    ev.Stats.Start,
					Requests: ev.Stats.Requests,
					Success:  ev.Stats.Success,
					Failure:  ev.Stats.Failure,
				}
				err := fn(ctx, ev.NodeID, ev.Response, lastStats)
				if errors.Is(err, coordt.ErrSkipRemaining) {
					// the caller has seen all it wants to, so stop offering nodes and
					// report the outcome of the query as usual
					c.cfg.Logger.Debug("query done", logAttrActivityID(activityID))
					break
				}
				if err != nil {
					// user defined error that terminates the query
					return nil, lastStats, err
				}
			}
			if !more {
				return nil, lastStats, ctx.Err()
			}

			if wev.Event.Err != nil {
				c.cfg.Logger.Debug("query ended early", logAttrActivityID(activityID), slog.String("reason", wev.Event.Err.Error()), slog.Int("requests", wev.Event.Stats.Requests), slog.Int("failures", wev.Event.Stats.Failure))
				return nil, lastStats, wev.Event.Err
			}

			// query is done
			lastStats.Exhausted = true
			c.cfg.Logger.Debug("query ran to exhaustion", logAttrActivityID(activityID), slog.Duration("elapsed", wev.Event.Stats.End.Sub(wev.Event.Stats.Start)), slog.Int("requests", wev.Event.Stats.Requests), slog.Int("failures", wev.Event.Stats.Failure))
			return wev.Event.ClosestNodes, lastStats, nil

		}
	}
}

// waitForPublish blocks until the publish the waiter belongs to reports that it has finished
// and returns the event it finished with.
func (c *Coordinator[K, N, M]) waitForPublish(ctx context.Context, activityID coordt.ActivityID, waiter *PublishWaiter[K, N, M]) (*EventPublishFinished[K, N], error) {
	for {
		select {
		case <-ctx.Done():
			c.publishBehaviour.Notify(context.WithoutCancel(ctx), &EventStopQuery{ActivityID: activityID})
			return nil, ctx.Err()
		case <-c.closed:
			return nil, ErrClosed
		case wev, more := <-waiter.Finished():
			if !more {
				return nil, ctx.Err()
			}
			if wev.Event.Err != nil {
				return nil, wev.Event.Err
			}
			return wev.Event, nil
		}
	}
}

// AddNodes suggests new DHT nodes to be added to the routing table.
// If the routing table is updated as a result of this operation an EventRoutingUpdated notification
// is emitted on the routing notification channel.
func (c *Coordinator[K, N, M]) AddNodes(ctx context.Context, ids []N) error {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.AddNodes")
	defer span.End()

	self := c.self.String()
	nodes := make([]N, 0, len(ids))
	for _, id := range ids {
		if id.String() != self {
			nodes = append(nodes, id)
		}
	}
	for batch := range slices.Chunk(nodes, c.cfg.AddNodesBatchSize) {
		c.routingBehaviour.Notify(ctx, &EventAddNodes[K, N]{
			NodeIDs: batch,
		})
	}

	return nil
}

// Bootstrap instructs the dht to begin bootstrapping the routing table from the nodes
// configured as [RoutingConfig.BootstrapPeers]. A bootstrap also starts automatically
// whenever the routing table holds fewer than
// [RoutingConfig.BootstrapMinimumPopulation] nodes.
func (c *Coordinator[K, N, M]) Bootstrap(ctx context.Context) error {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.Bootstrap")
	defer span.End()

	c.routingBehaviour.Notify(ctx, &EventStartBootstrap[K, N]{})

	return nil
}

// NotifyConnectivity notifies the coordinator that a node has passed a connectivity check
// which means it is connected and supports finding closer nodes
func (c *Coordinator[K, N, M]) NotifyConnectivity(ctx context.Context, id N) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.NotifyConnectivity")
	defer span.End()

	c.cfg.Logger.Debug("node has connectivity", logAttrNodeID(id), "source", "notify")
	c.routingBehaviour.Notify(ctx, &EventNotifyConnectivity[K, N]{
		NodeID: id,
	})
}

// NotifyNonConnectivity notifies the coordinator that a node has failed a connectivity check
// which means it is not connected and/or it doesn't support finding closer nodes
func (c *Coordinator[K, N, M]) NotifyNonConnectivity(ctx context.Context, id N) {
	ctx, span := coordt.StartSpan(ctx, c.tele.Tracer, "Coordinator.NotifyNonConnectivity")
	defer span.End()

	c.cfg.Logger.Debug("node has no connectivity", logAttrNodeID(id), "source", "notify")
	c.routingBehaviour.Notify(ctx, &EventNotifyNonConnectivity[K, N]{
		NodeID: id,
	})
}

func (c *Coordinator[K, N, M]) newActivityID() coordt.ActivityID {
	next := c.lastActivityID.Add(1)
	return coordt.ActivityID(fmt.Sprintf("%016x", next))
}

// A BufferedRoutingNotifier is a [RoutingNotifier] that buffers [RoutingNotification] events and provides methods
// to expect occurrences of specific events. It is designed for use in a test environment.
type BufferedRoutingNotifier[K kad.Key[K], N kad.NodeID[K]] struct {
	mu       sync.Mutex
	buffered []RoutingNotification
	signal   chan struct{}
}

// NewBufferedRoutingNotifier returns a new [BufferedRoutingNotifier].
func NewBufferedRoutingNotifier[K kad.Key[K], N kad.NodeID[K]]() *BufferedRoutingNotifier[K, N] {
	return &BufferedRoutingNotifier[K, N]{
		signal: make(chan struct{}, 1),
	}
}

func (w *BufferedRoutingNotifier[K, N]) Notify(ctx context.Context, ev RoutingNotification) {
	w.mu.Lock()
	w.buffered = append(w.buffered, ev)
	select {
	case w.signal <- struct{}{}:
	default:
	}
	w.mu.Unlock()
}

// Expect blocks until a [RoutingNotification] of the same type as expected is seen, or the context is done.
func (w *BufferedRoutingNotifier[K, N]) Expect(ctx context.Context, expected RoutingNotification) (RoutingNotification, error) {
	return expectNotification(ctx, w, fmt.Sprintf("event %T", expected), func(ev RoutingNotification) bool {
		return reflect.TypeOf(ev) == reflect.TypeOf(expected)
	})
}

// ExpectRoutingUpdated blocks until an [EventRoutingUpdated] event is seen for the specified node id
func (w *BufferedRoutingNotifier[K, N]) ExpectRoutingUpdated(ctx context.Context, id N) (*EventRoutingUpdated[K, N], error) {
	return expectNotification(ctx, w, "routing updated event", func(ev *EventRoutingUpdated[K, N]) bool {
		return id.String() == ev.NodeID.String()
	})
}

// ExpectRoutingRemoved blocks until an [EventRoutingRemoved] event is seen for the specified node id
func (w *BufferedRoutingNotifier[K, N]) ExpectRoutingRemoved(ctx context.Context, id N) (*EventRoutingRemoved[K, N], error) {
	return expectNotification(ctx, w, "routing removed event", func(ev *EventRoutingRemoved[K, N]) bool {
		return id.String() == ev.NodeID.String()
	})
}

// expectNotification blocks until w holds a notification of type E that match accepts, removes
// that notification from the buffer and returns it, or returns an error naming what once ctx is
// done.
func expectNotification[E RoutingNotification, K kad.Key[K], N kad.NodeID[K]](ctx context.Context, w *BufferedRoutingNotifier[K, N], what string, match func(E) bool) (E, error) {
	for {
		w.mu.Lock()
		for i, ev := range w.buffered {
			if tev, ok := ev.(E); ok && match(tev) {
				w.buffered = w.buffered[:i+copy(w.buffered[i:], w.buffered[i+1:])]
				w.mu.Unlock()
				return tev, nil
			}
		}
		w.mu.Unlock()

		select {
		case <-ctx.Done():
			var zero E
			return zero, fmt.Errorf("test deadline exceeded while waiting for %s", what)
		case <-w.signal:
		}
	}
}

type nullRoutingNotifier struct{}

func (nullRoutingNotifier) Notify(context.Context, RoutingNotification) {}

// A QueryWaiter implements [QueryMonitor] for general queries
type QueryWaiter[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]] struct {
	progressed chan CtxEvent[*EventQueryProgressed[K, N, M]]
	finished   chan CtxEvent[*EventQueryFinished[K, N]]
}

// NewQueryWaiter returns a [QueryWaiter] whose progress channel buffers n events.
func NewQueryWaiter[K kad.Key[K], N kad.NodeID[K], M coordt.Message[K, N]](n int) *QueryWaiter[K, N, M] {
	w := &QueryWaiter[K, N, M]{
		progressed: make(chan CtxEvent[*EventQueryProgressed[K, N, M]], n),
		finished:   make(chan CtxEvent[*EventQueryFinished[K, N]], 1),
	}
	return w
}

func (w *QueryWaiter[K, N, M]) Progressed() <-chan CtxEvent[*EventQueryProgressed[K, N, M]] {
	return w.progressed
}

func (w *QueryWaiter[K, N, M]) Finished() <-chan CtxEvent[*EventQueryFinished[K, N]] {
	return w.finished
}

func (w *QueryWaiter[K, N, M]) NotifyProgressed() chan<- CtxEvent[*EventQueryProgressed[K, N, M]] {
	return w.progressed
}

func (w *QueryWaiter[K, N, M]) NotifyFinished() chan<- CtxEvent[*EventQueryFinished[K, N]] {
	return w.finished
}
