/*
Package publish contains state machines that implement strategies for
publishing records to the network.

State machines in this package are passive. They do not perform their own I/O
or start goroutines. The caller drives them by calling Advance with the
current time and an event, and receives back a state that describes what the
caller should do next. The caller carries out any network work the state asks
for, then reports the outcome as a later event. Time is a parameter of Advance
rather than something the machine reads, so a test can supply any clock.

# Single record publishing

There are three publish strategies for storing a record with several nodes.

[Static] stores the record with a fixed set of nodes without running a query. It
is used when the target nodes are already known, and succeeds once a quorum of
the set has stored the record.

[FollowUp] runs in two phases. It first drives a find-closer [query.Query]
towards the target key, then stores the record with every node the query settled
on. The store phase begins only once the query has finished.

[Optimistic] runs one phase. It drives a find-closer query too, but stores the
record on a node as soon as the walk shows the node is likely one of the
[OptimisticConfig.ReplicationFactor] closest, rather than waiting for the query
to finish. [OptimisticConfig.IndividualCertainty] sets how sure it must be before
it stores on a node, and [OptimisticConfig.SetStrictness] how sure it must be
that it has the closest set before it abandons the walk.

Every strategy shares the same outward contract, the [Publish] interface: the
caller starts it with a target key, carries out the find-closer and store-record
requests it asks for, and reports each outcome back. Both kinds of request have a
deadline, and one that passes counts the node as failed rather than leaving the
publish outstanding. Each strategy documents its own states and the events it
expects.

A [Pool] manages the concurrency of single record publishing. It runs a strategy
per publish, the start event both selecting the strategy and carrying the nodes
it begins from, and bounds how many publishes run at once with
[PoolConfig.Concurrency]. A publish started while that many are active waits its
turn and begins when one of them finishes. A publish the pool cannot create is
reported as a failure rather than dropped, so a caller waiting on it is always
answered.

# Efficient batch publishing

A DHT node is responsible for re-announcing the records it holds on a schedule. Two
machines drive this. [Survey] holds a [prefix.Table] that partitions the keyspace
into regions and surveys each region in turn, spreading one survey of every region
across [SurveyConfig.Interval]. It surveys a region by running a coverage query
(see [query.NewCoverageQuery]) to enumerate the region's members, and reports each
region as it finishes.

[Region] takes a surveyed region and publishes every key the node holds in it. It
runs a [Static] publish per key through a [Pool] it owns, asking the caller to
store one record at a time and holding keys back at [RegionConfig.MaxInFlight].
Each key is stored with its [RegionConfig.Replication] closest nodes in the region.

# Scheduling

The states a machine returns while it waits carry a NextDue time: the earliest
instant at which advancing again could make progress without a response arriving.
For a publish that is the earliest outstanding request deadline; for the survey it
is when the next region falls due. A caller with nothing else to do can sleep
until NextDue rather than poll.
*/
package publish
