/*
Package routing contains state machines that implement strategies for
maintaining a routing table.

State machines in this package are passive. They do not perform their own I/O
or start goroutines. The caller drives them by calling Advance with the
current time and an event, and receives back a state that describes what the
caller should do next. The caller carries out any network work the state asks
for, then reports the outcome as a later event. Time is a parameter of Advance
rather than something the machine reads, so a test can supply any clock.

Each machine holds a reference to the routing table it maintains and updates
that table directly as nodes are confirmed or removed. Bootstrap and Explore
each drive a [query.Query] to find nodes; Include and Probe manage their own
connectivity checks without a query.

# The four machines

Four machines maintain the routing table between them, each with a separate
concern. They are independent, and the caller runs them together.

[Bootstrap] fills an empty or short table. It runs a find-closer query for the
local node's own key, since the nodes closest to that key are the node's natural
neighbours, and adds what it finds. A bootstrap is started by
[EventBootstrapStart], or automatically when the table falls below
[BootstrapConfig.MinimumPopulation], with [BootstrapConfig.RetryInterval]
between automatic attempts. The table's population is checked at most once per
[BootstrapConfig.PopulationCheckInterval], so a fall below the minimum is
noticed up to one interval late.

[Include] vets a newly found node before it enters the table. A candidate
arrives on [EventIncludeAddCandidate] and joins a bounded queue. The machine
sends the node a connectivity check, which asks the node to find itself, and
adds it to the table only once it answers. A candidate already in the table, or
already being checked, is dropped, as is one that arrives when the queue is
full.

[Probe] keeps the nodes already in the table fresh. Each node carries a next
check time, and the machine checks nodes in due order using the same
connectivity check as [Include]. A node that fails a check or passes its
deadline is removed from the table. Confirmation of a node's liveness from
elsewhere, reported by [EventProbeNotifyConnectivity], counts as a passed check
and pushes the next check back by [ProbeConfig.CheckInterval].

[Explore] fills gaps in particular buckets. For a chosen common prefix length
it synthesises a random key that would fall in that bucket and runs a
find-closer query towards it, so the query reaches into a part of the keyspace
the table is thin in. The nodes it finds are reported to the caller, which may
offer them to [Include]. An [ExploreSchedule] decides which bucket is due;
[DynamicExploreSchedule] explores closer buckets more often than distant ones.

# Concurrency and timeouts

Include and Probe each bound how many checks are in flight with a Concurrency
setting, and abandon a check that passes its deadline so its slot is freed. The
queries driven by Bootstrap and Explore carry their own request concurrency and
timeouts, described in the [query] package.

# Scheduling

The idle and waiting states carry a NextDue time: the earliest instant at which
advancing again could make progress without a response arriving. For a machine
waiting on checks that is the soonest deadline; for Bootstrap it is the next
automatic retry; for Explore it is when the next bucket falls due. A caller with
nothing else to do can sleep until NextDue rather than poll.
*/
package routing
