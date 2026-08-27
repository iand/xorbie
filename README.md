# xorbie

A network neutral Kademlia library.

[![Test Status](https://github.com/iand/xorbie/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/iand/xorbie/actions/workflows/test.yml)
[![go.dev reference](https://img.shields.io/badge/go.dev-reference-007d9c?logo=go&logoColor=white)](https://pkg.go.dev/github.com/iand/xorbie)

## Architecture

Xorbie has been designed to provide deterministic behaviour with bounded use of memory and CPU, and to be fully testable in isolation from the network. It employs a passive state machine model to encapsulate the decision logic required to implement a Kademlia DHT. A passive state machine does not perform I/O or start goroutines; instead a caller advances it with the current time and an event, and it returns a state describing the action to take next. The caller carries out the network work and reports each outcome back as a further event. Time and every input arrive as arguments, so the same sequence of events produces the same result, and a test can drive a machine on any clock without a network. Each advance does a bounded amount of work, so a machine's demand on memory and CPU stays within known limits.

The Coordinator and its four behaviours wrap these machines in a running system and carry out the work the machines ask for.

### Coordinator

The Coordinator is the main interface for integrating Xorbie into a DHT implementation. It holds the routing table and the network-size estimator, and exposes the operations a DHT implementation calls: finding the closest nodes to a key, sending a message to those nodes, and publishing a record. It runs a single event loop over the four behaviours. Each behaviour signals when it has work ready, the loop calls that behaviour to take its next step, and the event the step produces is routed to the behaviour that acts on it. One loop drives every behaviour, so at most one runs at any instant.

The single event loop is not the bottleneck it might appear. Almost all of a DHT's time is spent waiting on network I/O, which far outweighs the time spent advancing state machines: an advance takes a few microseconds, while a request waits hundreds of milliseconds for a reply. The requests themselves are carried out off the core loop, so while they are in flight the loop is free to advance other machines, feeding them the results of earlier requests or moving their internal state on. The loop is idle far more than it is busy.

### RoutingBehaviour

The RoutingBehaviour maintains the routing table. It composes four state machines, each with its own concern:

- **Bootstrap** fills an empty or short table by looking up the local node's own key and adding the neighbours it finds.
- **Include** checks a newly discovered node's connectivity before admitting it to the table.
- **Probe** re-checks nodes already in the table and removes any that fail a check or stop responding.
- **Explore** fills sparse buckets by looking up synthesised keys that fall within them and offering the nodes it finds to Include.

### QueryBehaviour

The QueryBehaviour coordinates the query pool. A query is one iterative Kademlia lookup that walks towards a target key. The pool holds the lookups in progress and bounds how many run at once. The behaviour runs the lookups a DHT implementation submits and reports each lookup's progress and final result to the caller that started it.

### PublishBehaviour

The PublishBehaviour stores records with the nodes closest to their keys. It has two principal responsibilities:

The first is publishing a single record, run through a pool of publish strategies with one strategy per record, fixed when the publish starts:

- **Static** stores the record with a quorum of nodes that is already known, without a lookup.
- **FollowUp** looks up the nodes closest to a target key and stores the record once the lookup has settled.
- **Optimistic** looks up the target key too, but stores the record on a node as soon as the walk shows the node is likely one of the closest, rather than waiting for the lookup to finish.

The second responsibility is re-announcing the records a node holds, which two machines drive together. **Survey** partitions the keyspace into regions and enumerates the members of each region in turn, spreading one pass over every region across a configured interval. As each region is surveyed the **Region** publish stores every key that falls on nodes in that region with the closest from those discovered in the survey.

### NetworkBehaviour

The NetworkBehaviour is the only behaviour that communicates with other nodes. It sends the requests the other behaviours ask for and reports the responses back to them. It holds one handler per node, each sending to its node a single request at a time, and bounds the number of requests outstanding both per node and across all nodes.

## The DHT implementation

Xorbie coordinates the outbound work of a Kademlia DHT: lookups, publishing and routing table maintenance. It is network-neutral: it does not hold addresses, define a wire format or assume a network's defaults. A DHT implementation supplies those and drives the Coordinator. Its responsibilities are:

- **Types and message contract.** Define the key, node id and message types, and give a message its target key and the closer nodes carried in a reply.
- **Configuration.** Supply the network's parameters and helpers: the replication factor, request timeouts, survey and explore intervals.
- **Lifecycle.** Construct the Coordinator, initiate a bootstrap, and close it on shutdown.
- **Transport.** Implement a router that fulfils Xorbie's request to send a message to a node and returns the reply using the DHT's chosen network stack.
- **Routing table.** Provide a concrete routing table implementation for Xorbie to maintain.
- **Inbound requests.** Answer requests from other nodes, returning closer nodes and storing and serving records.
- **Records.** Hold the records the node is responsible for and supply the keys the survey re-announces.

## License

[SPDX-License-Identifier: Apache-2.0 OR MIT](LICENSE.md)
