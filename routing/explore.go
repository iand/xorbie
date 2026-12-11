package routing

import (
	"container/heap"
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/ipfs/go-libdht/kad"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/iand/xorbie/coordt"
	"github.com/iand/xorbie/query"
)

// ExploreActivityID is the id for the activity operated by the explore process
const ExploreActivityID = coordt.ActivityID("explore")

// The Explore state machine is used to discover new nodes at various distances from the local node in order to improve
// the occupancy of routing table buckets.
//
// For each bucket a random key is generated that would occupy the bucket and a query initiated to find the nodes close
// to it. Dicovered nodes are added to the candidate queue for inclusion in the routing table. During the course of the
// query discovered nodes may result in being included in buckets other than the one being processed.
//
// The explore operation processes buckets in order of distance from the local node and waits for query completion
// before proceeding to the next bucket.
//
// The frequency of running an explore varies by bucket distance, such that closer buckets are processed more frequently.
type Explore[K kad.Key[K], N kad.NodeID[K]] struct {
	// self is the node id of the system the explore is running on
	self N

	// rt is the local routing table
	rt RoutingTableCpl[K, N]

	cplFn NodeIDForCplFunc[K, N]

	// qry is the query used by the explore process
	qry *query.Query[K, N, coordt.NoMessage[K, N]]

	// qryCpl is the cpl the current query is exploring for
	qryCpl int

	// cfg is a copy of the optional configuration supplied to the Explore
	cfg ExploreConfig

	schedule ExploreSchedule

	// counterFindSent is a counter that tracks the number of requests to find closer nodes sent.
	counterFindSent metric.Int64Counter

	// counterFindSucceeded is a counter that tracks the number of requests to find closer nodes that succeeded.
	counterFindSucceeded metric.Int64Counter

	// counterFindFailed is a counter that tracks the number of requests to find closer nodes that failed.
	counterFindFailed metric.Int64Counter

	// gaugeRunning is a gauge that tracks whether an explore is running.
	gaugeRunning metric.Int64ObservableGauge

	// running records whether an explore is running after the last state change so that it can be read asynchronously by gaugeRunning
	running atomic.Bool

	// cplAttributeSet holds the current cpl being explored in an attribute that may be used with metrics
	cplAttributeSet atomic.Value // holds a [attribute.Set]
}

// NodeIDForCplFunc is a function that given a cpl generates a [kad.NodeID] with a key that has
// a common prefix length with k of length cpl.
// Invariant: CommonPrefixLength(k, node.Key()) = cpl
type NodeIDForCplFunc[K kad.Key[K], N kad.NodeID[K]] func(k K, cpl int) (N, error)

// An ExploreSchedule provides an ordering for explorations of each cpl in a routing table.
type ExploreSchedule interface {
	// NextCpl returns the first cpl to be explored whose due time is before or equal to the given time.
	// The due time of the cpl should be updated by its designated interval so that its next due time is increased.
	// If no cpl is due at the given time NextCpl should return -1, false
	NextCpl(ts time.Time) (int, bool)

	// NextDue returns the time at which the next cpl falls due, or the zero time if
	// none is scheduled. It is only consulted after NextCpl has reported that nothing
	// is due yet, so a schedule that is always due need not return a meaningful value.
	NextDue() time.Time
}

// ExploreConfig specifies optional configuration for an [Explore]
type ExploreConfig struct {
	// Logger is a structured logger that will be used when logging.
	Logger *slog.Logger

	// Tracer is the tracer that should be used to trace execution.
	Tracer trace.Tracer

	// Meter is the meter that should be used to record metrics.
	Meter metric.Meter

	// Timeout is maximum time to allow for performing an explore for a CPL.
	Timeout time.Duration

	RequestConcurrency int           // the maximum number of concurrent requests that each query may have in flight
	RequestTimeout     time.Duration // the timeout queries should use for contacting a single node

	// NumResults is the number of closest nodes an explore query is seeded with and converges on.
	NumResults int
}

// Validate checks the configuration options and returns an error if any have invalid values.
func (cfg *ExploreConfig) Validate() error {
	if cfg.Logger == nil {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("logger must not be nil"),
		}
	}

	if cfg.Tracer == nil {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("tracer must not be nil"),
		}
	}

	if cfg.Meter == nil {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("meter must not be nil"),
		}
	}

	if cfg.Timeout < 1 {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("timeout must be greater than zero"),
		}
	}

	if cfg.RequestConcurrency < 1 {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("request concurrency must be greater than zero"),
		}
	}

	if cfg.RequestTimeout < 1 {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("request timeout must be greater than zero"),
		}
	}

	if cfg.NumResults < 1 {
		return &coordt.ConfigurationError{
			Component: "ExploreConfig",
			Err:       fmt.Errorf("number of results must be greater than zero"),
		}
	}

	return nil
}

// DefaultExploreConfig returns the default configuration options for an [Explore].
// Options may be overridden before passing to [NewExplore].
func DefaultExploreConfig() *ExploreConfig {
	return &ExploreConfig{
		Logger: slog.Default(),
		Tracer: coordt.NoopTracer(),
		Meter:  coordt.NoopMeter(),

		Timeout:            10 * time.Minute, // MAGIC
		RequestConcurrency: 3,                // MAGIC
		RequestTimeout:     time.Minute,      // MAGIC
		NumResults:         20,               // MAGIC
	}
}

func NewExplore[K kad.Key[K], N kad.NodeID[K]](self N, rt RoutingTableCpl[K, N], cplFn NodeIDForCplFunc[K, N], schedule ExploreSchedule, cfg *ExploreConfig) (*Explore[K, N], error) {
	if cfg == nil {
		cfg = DefaultExploreConfig()
	} else if err := cfg.Validate(); err != nil {
		return nil, err
	}

	e := &Explore[K, N]{
		self:     self,
		cplFn:    cplFn,
		rt:       rt,
		cfg:      *cfg,
		qryCpl:   -1,
		schedule: schedule,
	}
	e.cplAttributeSet.Store(attribute.NewSet())

	var err error
	e.counterFindSent, err = cfg.Meter.Int64Counter(
		"explore_find_sent",
		metric.WithDescription("Total number of find closer nodes requests sent by the explore state machine"),
	)
	if err != nil {
		return nil, fmt.Errorf("create explore_find_sent counter: %w", err)
	}

	e.counterFindSucceeded, err = cfg.Meter.Int64Counter(
		"explore_find_succeeded",
		metric.WithDescription("Total number of find closer nodes requests sent by the explore state machine that were successful"),
	)
	if err != nil {
		return nil, fmt.Errorf("create explore_find_succeeded counter: %w", err)
	}

	e.counterFindFailed, err = cfg.Meter.Int64Counter(
		"explore_find_failed",
		metric.WithDescription("Total number of find closer nodes requests sent by the explore state machine that failed"),
	)
	if err != nil {
		return nil, fmt.Errorf("create explore_find_failed counter: %w", err)
	}

	e.gaugeRunning, err = cfg.Meter.Int64ObservableGauge(
		"explore_running",
		metric.WithDescription("Whether or not the an explore is running for a cpl"),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			if e.running.Load() {
				o.Observe(1, metric.WithAttributeSet(e.cplAttributeSet.Load().(attribute.Set)))
			} else {
				o.Observe(0)
			}
			return nil
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create explore_running gauge: %w", err)
	}

	return e, nil
}

// Advance advances the state of the explore by attempting to advance its query if running.
func (e *Explore[K, N]) Advance(ctx context.Context, now time.Time, ev ExploreEvent) (out ExploreState) {
	ctx, span := coordt.StartSpan(ctx, e.cfg.Tracer, "Explore.Advance")
	coordt.SetInEvent(span, ev)
	defer func() {
		e.running.Store(e.qry != nil)
		coordt.SetOutEvent(span, out)
		span.End()
	}()

	switch tev := ev.(type) {
	case *EventExplorePoll:
		// ignore, nothing to do
	case *EventExploreFindCloserResponse[K, N]:
		// ignore late responses
		if e.qry != nil {
			e.counterFindSucceeded.Add(ctx, 1, metric.WithAttributeSet(e.cplAttributeSet.Load().(attribute.Set)))
			return e.advanceQuery(ctx, now, &query.EventQueryNodeResponse[K, N]{
				NodeID:      tev.NodeID,
				CloserNodes: tev.CloserNodes,
			})
		}
	case *EventExploreFindCloserFailure[K, N]:
		// ignore late responses
		if e.qry != nil {
			e.counterFindFailed.Add(ctx, 1, metric.WithAttributeSet(e.cplAttributeSet.Load().(attribute.Set)))
			span.RecordError(tev.Error)
			return e.advanceQuery(ctx, now, &query.EventQueryNodeFailure[K, N]{
				NodeID: tev.NodeID,
				Error:  tev.Error,
			})
		}
	default:
		panic(fmt.Sprintf("unexpected event: %T", tev))
	}

	// if query is running, give it a chance to advance
	if e.qry != nil {
		return e.advanceQuery(ctx, now, &query.EventQueryPoll{})
	}

	// is an explore due yet?
	cpl, ok := e.schedule.NextCpl(now)
	if !ok {
		return &StateExploreIdle{NextDue: e.schedule.NextDue()}
	}

	// start an explore query by synthesizing a node whose key has the appropriate cpl
	node, err := e.cplFn(e.self.Key(), cpl)
	if err != nil {
		return &StateExploreFailure{
			Cpl:   cpl,
			Error: fmt.Errorf("synthesize random node for cpl %d: %w", cpl, err),
		}
	}
	seeds := e.rt.NearestNodes(node.Key(), e.cfg.NumResults)

	iter := query.NewClosestNodesIter[K, N](node.Key())

	qryCfg := query.DefaultQueryConfig()
	qryCfg.Concurrency = e.cfg.RequestConcurrency
	qryCfg.RequestTimeout = e.cfg.RequestTimeout
	qryCfg.Timeout = e.cfg.Timeout
	qryCfg.NumResults = e.cfg.NumResults

	qry, err := query.NewFindCloserQuery[K, N, coordt.NoMessage[K, N]](e.self, ExploreActivityID, node.Key(), iter, seeds, qryCfg)
	if err != nil {
		return &StateExploreFailure{
			Cpl:   cpl,
			Error: fmt.Errorf("start explore query for cpl %d: %w", cpl, err),
		}
	}
	e.qry = qry
	e.qryCpl = cpl
	e.cplAttributeSet.Store(attribute.NewSet(attribute.Int("cpl", cpl)))
	e.cfg.Logger.Debug("starting explore", slog.Int("cpl", cpl))

	return e.advanceQuery(ctx, now, &query.EventQueryPoll{})
}

func (e *Explore[K, N]) advanceQuery(ctx context.Context, now time.Time, qev query.QueryEvent) ExploreState {
	ctx, span := coordt.StartSpan(ctx, e.cfg.Tracer, "Explore.advanceQuery")
	defer span.End()

	state := e.qry.Advance(ctx, now, qev)
	switch st := state.(type) {
	case *query.StateQueryFindCloser[K, N]:
		e.counterFindSent.Add(ctx, 1, metric.WithAttributeSet(e.cplAttributeSet.Load().(attribute.Set)))
		return &StateExploreFindCloser[K, N]{
			Cpl:        e.qryCpl,
			ActivityID: st.ActivityID,
			Stats:      st.Stats,
			NodeID:     st.NodeID,
			Target:     st.Target,
			Deadline:   st.Deadline,
		}
	case *query.StateQueryFinished[K, N]:
		if span.IsRecording() {
			span.SetAttributes(attribute.String("out_state", "StateExploreFinished"))
		}
		e.clearQuery()
		return &StateExploreQueryFinished[K, N]{
			Cpl:          e.qryCpl,
			Stats:        st.Stats,
			Target:       st.Target,
			ClosestNodes: st.ClosestNodes,
		}
	case *query.StateQueryTimeout:
		e.counterFindFailed.Add(ctx, 1, metric.WithAttributeSet(e.cplAttributeSet.Load().(attribute.Set)))
		if span.IsRecording() {
			span.SetAttributes(attribute.String("out_state", "StateExploreTimeout"))
		}
		e.clearQuery()
		return &StateExploreQueryTimeout{
			Cpl:   e.qryCpl,
			Stats: st.Stats,
		}
	case *query.StateQueryWaitingAtCapacity:
		if span.IsRecording() {
			span.SetAttributes(attribute.String("out_state", "StateExploreWaiting"))
		}
		return &StateExploreWaiting{
			Cpl:     e.qryCpl,
			Stats:   st.Stats,
			NextDue: earlier(st.NextDue, st.Deadline),
		}
	case *query.StateQueryWaitingWithCapacity:
		if span.IsRecording() {
			span.SetAttributes(attribute.String("out_state", "StateExploreWaiting"))
		}
		return &StateExploreWaiting{
			Cpl:     e.qryCpl,
			Stats:   st.Stats,
			NextDue: earlier(st.NextDue, st.Deadline),
		}
	default:
		panic(fmt.Sprintf("unexpected state: %T", st))
	}
}

func (e *Explore[K, N]) clearQuery() {
	e.qry = nil
	e.qryCpl = -1
	e.cplAttributeSet.Store(attribute.NewSet())
}

// ExploreState is the state of an [Explore].
type ExploreState interface {
	exploreState()
}

// StateExploreIdle indicates that the explore is not running its query.
type StateExploreIdle struct {
	NextDue time.Time // the time the next explore falls due, zero if none is scheduled
}

// StateExploreFindCloser indicates that the explore query wants to send a find closer nodes message to a node.
type StateExploreFindCloser[K kad.Key[K], N kad.NodeID[K]] struct {
	Cpl        int // the cpl being explored
	ActivityID coordt.ActivityID
	Target     K         // the key that the query wants to find closer nodes for
	NodeID     N         // the node to send the message to
	Deadline   time.Time // the time by which the request should complete
	Stats      query.QueryStats
}

// StateExploreWaiting indicates that the explore query is waiting for a response.
type StateExploreWaiting struct {
	NextDue time.Time // the earliest time advancing the explore could make progress, zero if there is none
	Cpl     int       // the cpl being explored
	Stats   query.QueryStats
}

// StateExploreQueryFinished indicates that an explore query has finished.
type StateExploreQueryFinished[K kad.Key[K], N kad.NodeID[K]] struct {
	Cpl          int // the cpl being explored
	Stats        query.QueryStats
	Target       K   // the key the query was looking for the closest nodes to
	ClosestNodes []N // the closest nodes to the target key that were found
}

// StateExploreQueryTimeout indicates that an explore query has timed out.
type StateExploreQueryTimeout struct {
	Cpl   int // the cpl being explored
	Stats query.QueryStats
}

// StateExploreFailure indicates that the explore state machine encountered a failure condition when
// attempting to explore a cpl.
type StateExploreFailure struct {
	Cpl   int // the cpl being explored
	Error error
}

// exploreState() ensures that only [Explore] states can be assigned to an [ExploreState].
func (*StateExploreIdle) exploreState()                {}
func (*StateExploreFindCloser[K, N]) exploreState()    {}
func (*StateExploreWaiting) exploreState()             {}
func (*StateExploreQueryFinished[K, N]) exploreState() {}
func (*StateExploreQueryTimeout) exploreState()        {}
func (*StateExploreFailure) exploreState()             {}

// ExploreEvent is an event intended to advance the state of an [Explore].
type ExploreEvent interface {
	exploreEvent()
}

// EventExplorePoll is an event that signals the explore that it can perform housekeeping work such as time out queries.
type EventExplorePoll struct{}

// EventExploreFindCloserResponse notifies a explore that an attempt to find closer nodes has received a successful response.
type EventExploreFindCloserResponse[K kad.Key[K], N kad.NodeID[K]] struct {
	NodeID      N   // the node the message was sent to
	CloserNodes []N // the closer nodes sent by the node
}

// EventExploreFindCloserFailure notifies a explore that an attempt to find closer nodes has failed.
type EventExploreFindCloserFailure[K kad.Key[K], N kad.NodeID[K]] struct {
	NodeID N     // the node the message was sent to
	Error  error // the error that caused the failure, if any
}

// exploreState() ensures that only [Explore] events can be assigned to an [ExploreEvent].
func (*EventExplorePoll) exploreEvent()                     {}
func (*EventExploreFindCloserResponse[K, N]) exploreEvent() {}
func (*EventExploreFindCloserFailure[K, N]) exploreEvent()  {}

type exploreEntry struct {
	Cpl int       // the longest common prefix length shared with the routing table's key
	Due time.Time // the time at which the next explore operation for this cpl is due
}

// exploreList is a min-heap of exploreEntry ordered by Due
type exploreList []*exploreEntry

func (l exploreList) Len() int { return len(l) }

func (l exploreList) Less(i, j int) bool {
	// if due times are equal, then sort lower cpls first
	if l[i].Due.Equal(l[j].Due) {
		return l[i].Cpl < l[j].Cpl
	}

	return l[i].Due.Before(l[j].Due)
}

func (l exploreList) Swap(i, j int) {
	l[i], l[j] = l[j], l[i]
}

func (l *exploreList) Push(x any) {
	v := x.(*exploreEntry)
	*l = append(*l, v)
}

func (l *exploreList) Pop() any {
	if len(*l) == 0 {
		return nil
	}
	old := *l
	n := len(old)
	v := old[n-1]
	old[n-1] = nil
	*l = old[0 : n-1]
	return v
}

// A DynamicExploreSchedule calculates an explore schedule dynamically
type DynamicExploreSchedule struct {
	// maxCpl is the maximum CPL (common prefix length) that will be scheduled.
	maxCpl int

	// interval is the minimum time interval to leave between explorations of the same CPL.
	interval time.Duration

	// multiplier is a factor that is applied to interval for CPLs lower than the maximum
	multiplier float64

	// jitter is a factor that is used to increase the calculated interval for the next explore
	// operation by a small random amount.
	jitter float64

	// cpls is a list of cpls ordered by the time the next explore is due
	cpls *exploreList
}

// NewDynamicExploreSchedule creates a new dynamic explore schedule.
//
// maxCpl is the maximum CPL (common prefix length) that will be scheduled.
// interval is the base time interval to leave between explorations of the same CPL.
// multiplier is a factor that is applied to interval for CPLs lower than the maximum to increase the interval between
// explorations for lower CPLs (which contain nodes that are more distant).
// jitter is a factor that is used to increase the calculated interval for the next explore
// operation by a small random amount. It must be between 0 and 0.05. When zero, no jitter is applied.
//
// The first round is spread evenly across one interval, highest CPL first, so that every CPL is
// explored once before any is explored twice.
//
// The interval to each later explore is calculated using the following formula:
//
//	interval + (maxCpl - CPL) x interval x multiplier + interval * rand(jitter)
//
// For example, given an a max CPL of 14, an interval of 1 hour, a multiplier of 1 and 0 jitter the following
// schedule will be created:
//
//	CPL 14 explored every hour
//	CPL 13 explored every two hours
//	CPL 12 explored every three hours
//	...
//	CPL 0 explored every 14 hours
//
// For example, given an a max CPL of 14, an interval of 1 hour, a multiplier of 1.5 and 0.01 jitter the following
// schedule will be created:
//
//	CPL 14 explored every 1 hour + up to 6 minutes random jitter
//	CPL 13 explored every 2.5 hours + up to 6 minutes random jitter
//	CPL 12 explored every 4 hours + up to 6 minutes random jitter
//	...
//	CPL 0 explored every 22 hours + up to 6 minutes random jitter
func NewDynamicExploreSchedule(maxCpl int, start time.Time, interval time.Duration, multiplier float64, jitter float64) (*DynamicExploreSchedule, error) {
	if maxCpl < 1 {
		return nil, fmt.Errorf("maximum cpl must be greater than zero")
	}

	if interval < 1 {
		return nil, fmt.Errorf("interval must be greater than zero")
	}

	if multiplier < 1 {
		return nil, fmt.Errorf("interval multiplier must be greater than or equal to one")
	}

	if jitter < 0 {
		return nil, fmt.Errorf("interval jitter must not be negative")
	}

	if jitter > 0.05 {
		return nil, fmt.Errorf("interval jitter must not be greater than 0.05")
	}

	s := &DynamicExploreSchedule{
		maxCpl:     maxCpl,
		interval:   interval,
		multiplier: multiplier,
		jitter:     jitter,
		cpls:       new(exploreList),
	}

	// The first round is spread across one base interval, highest cpl first, so that every cpl
	// is explored once before any is explored twice. Each cpl falls back to its own scaled
	// interval from then on.
	step := interval / time.Duration(maxCpl+1)
	for cpl := maxCpl; cpl >= 0; cpl-- {
		*s.cpls = append(*s.cpls, &exploreEntry{
			Cpl: cpl,
			Due: start.Add(step * time.Duration(maxCpl-cpl+1)),
		})
	}
	heap.Init(s.cpls)

	return s, nil
}

// NextDue returns the due time of the cpl at the head of the schedule.
func (s *DynamicExploreSchedule) NextDue() time.Time {
	if len(*s.cpls) == 0 {
		return time.Time{}
	}
	return (*s.cpls)[0].Due
}

func (s *DynamicExploreSchedule) NextCpl(ts time.Time) (int, bool) {
	// is an explore due yet?
	next := (*s.cpls)[0]
	if next.Due.After(ts) {
		return -1, false
	}
	// update its schedule
	next.Due = ts.Add(s.cplInterval(next.Cpl))
	heap.Fix(s.cpls, 0) // update the heap
	return next.Cpl, true
}

// cplInterval calculates the explore interval for a given cpl
func (s *DynamicExploreSchedule) cplInterval(cpl int) time.Duration {
	interval := float64(s.interval)
	interval += float64(s.interval) * float64(s.maxCpl-cpl) * s.multiplier
	interval += float64(s.interval) * s.jitter * rand.Float64()
	return time.Duration(interval)
}

// A NoWaitExploreSchedule implements an explore schedule that cycles through each cpl without delays
type NoWaitExploreSchedule struct {
	maxCpl  int
	nextCpl int
}

func NewNoWaitExploreSchedule(maxCpl int) *NoWaitExploreSchedule {
	return &NoWaitExploreSchedule{
		maxCpl:  maxCpl,
		nextCpl: maxCpl,
	}
}

// NextDue returns the zero time. A cpl is always due from this schedule, so NextCpl
// never reports that nothing is due and this value is never consulted.
func (n *NoWaitExploreSchedule) NextDue() time.Time {
	return time.Time{}
}

func (n *NoWaitExploreSchedule) NextCpl(ts time.Time) (int, bool) {
	next := n.nextCpl
	n.nextCpl--
	if n.nextCpl < 0 {
		n.nextCpl = n.maxCpl
	}
	return next, true
}
