/*
Package query contains state machines that implement strategies for
querying the network.

State machines in this package are passive. They do not perform their own I/O
or start goroutines. The caller drives them by calling Advance with the
current time and an event, and receives back a state that describes what the
caller should do next. The caller carries out any network work the state asks
for, then reports the outcome as a later event. Time is a parameter of Advance
rather than something the machine reads, so a test can supply any clock.

# Query

A [Query] is one iterative Kademlia lookup. It contacts nodes in ascending
order of distance from a target key. Each response supplies further nodes, so
the query walks towards the target until the closest nodes it knows of stop
improving. The order in which nodes are visited is decided by the [NodeIter]
the query is given, not by the query itself; [ClosestNodesIter] orders by
distance from the target.

There are three kinds of query, made by three constructors:

  - [NewFindCloserQuery] asks each node for the nodes it holds closest to the
    target and takes those as the nodes to visit next. It emits
    [StateQueryFindCloser]. It stops at the [QueryConfig.NumResults] closest
    nodes.
  - [NewQuery] sends a message to each node and takes the closer nodes from the
    reply, so one reply both answers the message and supplies the next nodes to
    visit. It emits [StateQuerySendMessage]. It also stops at the
    [QueryConfig.NumResults] closest nodes.
  - [NewCoverageQuery] is a find-closer query that does not stop at the closest
    nodes. It enumerates every node inside the region named by a prefix of the
    target and reports them all.

Each Advance does a bounded amount of work. It walks the whole iterator and
returns at the first thing it can do, so one Advance produces at most one
request. Along the way it marks any node whose request deadline has passed as
unresponsive, which frees a concurrency slot. [QueryConfig.Concurrency] bounds
how many requests may be in flight at once.

[QueryConfig.RequestTimeout] bounds a single request, and the query enforces it
by marking the node unresponsive. [QueryConfig.Timeout] bounds the whole query
and is set when the first node is contacted. Once it passes while the query is
still running, the query stops and reports [StateQueryTimeout], treating its
in-flight requests as failed.

A finished query is sticky. Once it has settled on its result, every later
Advance returns the same [StateQueryFinished] carrying the same nodes. A query
finished by [EventQueryCancel] reports Cancelled in that state, and its nodes
are only those that had answered before the cancel. A query that stops on its
deadline is sticky in the same way, returning the same [StateQueryTimeout].

# Pool

A [Pool] runs many queries at once. The caller adds a query with an event, and
the pool advances one query per Advance, reporting that query's state as a pool
state. [PoolConfig.Concurrency] bounds how many queries may be waiting for
responses at any one time; [PoolConfig.QueryConcurrency] is passed through to
each query as its own request concurrency. A query that passes its deadline is
removed and reported as [StatePoolQueryTimeout].

# Scheduling

The waiting states carry a NextDue time: the earliest instant at which advancing again
could make progress without a response arriving, which is when the next request
deadline falls due. A caller with nothing else to do can sleep until NextDue rather
than poll.
*/
package query
