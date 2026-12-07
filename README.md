# task-grid

A pet project: run tasks on a pool of remote workers. The workers do not expose any API for receiving work: they
connect to the task nodes themselves (a reverse gRPC connection) and take tasks as they have free capacity. A web
crawler is built on top as the example: the worker is `fetcher`, which downloads a page.

What the project tries out:

- a **reliable task queue** that keeps order and pauses per key (crawl-delay of a host) across a cluster and
  survives a node restart;
- **remote workers over a reverse gRPC connection**: any process with one gRPC method becomes a worker by putting a
  runner next to it; capacity, retries, reconnects and graceful shutdown are handled by the runner and the node.

## The picture

```mermaid
flowchart LR
    client([Client]) -- "request (RabbitMQ)" --> um

    subgraph um["url-manager × N (task-grid nodes)"]
        queue[("Task queue<br/>partition per host")]
        worker["Remote worker"]
        queue -- "ready attempt" --> worker
        worker -- "result" --> queue
    end

    queue <-. "journal" .-> scylla[("ScyllaDB")]

    subgraph pod["worker pod × M"]
        runner["runner (Go)"]
        fetcher["fetcher (handler)"]
        runner -- "unary gRPC" --> fetcher
    end

    runner == "gRPC stream opened by the runner:<br/>credit ⇄ attempts, results" ==> worker
    fetcher -- "HTTP" --> site([Sites])
    runner -. "large pages" .-> s3[("S3")]
    um -- "reply" --> client
```

The runner connects to one node, any of them; the pool of a kind on that node holds its session, and an attempt from
any node goes to the node of a runner chosen by the directory of the kind, so it reaches any runner. Nodes never call workers. A pool scales by adding pods; the nodes export its load
(`waiting`, `busy`, `capacity`, each node its part) for an autoscaler.

## Key parts

**Reliable queue** - `libs/task-grid-queue-pekko`. A partition of the queue (all tasks of one key, e.g. a host) is a
sharded event-sourced entity of a Pekko cluster with its journal in ScyllaDB: tasks of a key run one at a time with a
pause between them, wherever the partition lives. A node stops - its partitions move to other nodes and continue from
the journal; a result is acknowledged only once it is in the journal. An in-memory queue with the same logic serves
the tests.

**Remote worker + runner** - `libs/task-grid-worker-remote` (protocol, the pool as a state machine),
`libs/task-grid-worker-pekko` (a pool per kind and node over its sessions, a directory of the kind in Distributed Data)
and `runner` (Go). One gRPC stream per runner, with any node, opened by the runner:

```mermaid
sequenceDiagram
    participant S as runner
    participant N as node
    S->>N: Hello (worker, kind, capacity)
    S->>N: Credit (free slots)
    N->>S: Attempt
    Note over S: calls the handler
    S->>N: Complete (result, separate call, repeated until OK)
    Note over S,N: SIGTERM: the runner half-closes, finishes its attempts, the node closes the stream
```

The node sends an attempt only against the credit of the runner, so a worker is never overloaded. Attempts belong
to the runner process, not to a connection: a reconnect to any node keeps them, a lost worker's attempts go to other
workers. Tasks with the same affinity key prefer the same worker of the whole cluster. The transport only carries the
session and the results, so it can be replaced (e.g. by NATS) without touching the handler. Large results go to S3 and travel as references.

Everything else - url-manager as the client API (RabbitMQ, REST), fetcher, the docker-compose stand - is the example
around these two parts.

## Layout

```
libs/task-grid-core           domain, ports (queue, worker, mailbox), gateway, in-memory engines, dispatcher
libs/task-grid-queue-pekko    persistent queue on Pekko Cluster Sharding + Persistence
libs/task-grid-store-cql      the waiting tasks of the queue partitions in ScyllaDB / Cassandra
libs/task-grid-worker-remote  remote worker: protocol (remote.proto), the pool as a state machine, gRPC service
libs/task-grid-worker-pekko   a pool per kind and node over its sessions, a directory of the kind in the cluster
libs/task-grid-mailbox-pekko  the boxes of the results in the Pekko cluster
libs/task-grid-pekko-core     what the Pekko libraries share: serialization of the core types
libs/task-grid-gateway-grpc   clients over gRPC: submit, a stream of results of their box, ack
libs/task-grid-gateway-amqp   clients over RabbitMQ: request messages, replies to reply_to
runner/                       Go runner next to a handler
example/crawler/              the crawler: url-manager, fetcher, docker-compose stand
example/worker-stand/         the remote worker alone: nodes under a load generator, echo handlers behind runners
docs/                         roadmap, decisions, concepts, structure
```

## Try it

```
make verify                        # build, unit tests, architecture rules (Java 25, Go)
make it                            # integration tests (Docker)
make stand                         # docker-compose stand: 3 nodes, ScyllaDB, RabbitMQ, workers
make worker-stand                  # the remote worker alone: 3 nodes under load, echo handlers
```

More: [concepts](docs/concepts.md), [decisions](docs/decisions.md), [roadmap](docs/roadmap.md),
[structure](docs/structure.md), [runner](runner/README.md), [stand](example/crawler/stand/README.md), [worker stand](example/worker-stand/README.md).
