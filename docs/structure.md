# Structure

Repository layout and module roles. Rules for packages inside a module live in that module's `ArchitectureTest`
(javadoc header) and are not repeated here.

## Layout

```
pom.xml                    root parent: versions, plugins, modules (no Spring Boot)
Makefile                   build entry points: make verify, make test, ...
libs/                      reusable task-grid libraries, no Spring
  task-grid-core/          domain: types, contracts (ports), in-memory implementations; JDK only
  task-grid-worker-remote/ handlers behind runner: remote.proto (shared with Go), the pool as a state machine
                           (credit, affinity, sessions), the gRPC adapter
  task-grid-pekko-core/    what the Pekko libraries share: Jackson for the types of the core
  task-grid-queue-pekko/   persistent queue of a Pekko cluster: a partition is a sharded event-sourced entity
  task-grid-store-cql/     the waiting tasks of queue partitions and their requests in ScyllaDB / Cassandra (TaskStore)
  task-grid-mailbox-pekko/ mailboxes of a Pekko cluster: a box is a sharded event-sourced entity, subscribers on any node
  task-grid-worker-pekko/  Worker of a Pekko cluster: a pool per kind and node over the sessions of that node, a directory
                           of the kind in Distributed Data, attempts of any node go to the node of a runner (D43)
  task-grid-gateway-grpc/  clients over gRPC: gateway.proto, a stream of the results of a box, ack
  task-grid-gateway-amqp/  clients over RabbitMQ (amqp-client): request messages, replies to reply_to, ack after-reply
                           or after-submit; the gateways run Gateway of the core with the codec of the application
runner/           Go process next to a remote handler: one session with any node, credit, results (large ones to S3), drain
starters/                  Spring Boot starters over libs/ (not necessarily one per library)
  task-grid-node-spring-boot-starter/
                           a task-grid node in a Spring Boot application: Pekko cluster lifecycle, the node gRPC
                           server (keepalive, connection age) hosting every BindableService bean, pool metrics;
                           properties `task-grid.node.*`
example/                   applications built on task-grid, not libraries; imports the Spring Boot BOM
  crawler/                 the crawler
    fetcher-api/           fetcher.proto - handler protocol shared by fetcher and url-manager
    fetcher/               handler: plain Java gRPC server over Apache HttpClient, runs behind runner
    url-manager/           Spring Boot application: RabbitMQ with reply_to (url_manager.proto) and POST /fetch on a
                           task-grid node in a Pekko cluster (one node is a cluster too), journal in ScyllaDB, crawl-delay,
                           remote worker of the fetch kind, large pages read from S3, pool metrics on /actuator/prometheus
    stand/                 docker-compose stand: three url-managers in a cluster, RabbitMQ, SeaweedFS, ScyllaDB, a site
  worker-stand/            the remote worker alone: docker-compose of three nodes and runners of two kinds
    node/                  Spring Boot node: the pools of task-grid-worker-pekko, the gRPC service of the runners, a
                           load generator in place of a queue, metrics of the load on /actuator/prometheus
    echo/                  Go handler: answers any method with its request after a delay by kind
arch/                      LikeC4 model of the crawler: system, containers, components (libraries), stand
docs/                      project documents
.local/                    working notes and scratch files, not in git
```

## Dependency direction

```
example/*  ->  starters/*  ->  libs/* (engines, transports)  ->  task-grid-core
```

The applications wire the engines (queue, mailbox, worker, gateways) themselves; the starter brings only the node
infrastructure they share.

- `task-grid-core` depends on nothing but the JDK (plus slf4j-api, lombok).
- `task-grid-worker-remote` adds gRPC API and protobuf; the transport (netty, ...) is chosen by the application.
- Libraries never depend on Spring; starters never depend on example applications.
- `fetcher` and `url-manager` share only `fetcher-api`; neither depends on the other (`UrlManagerIT` runs the fetcher
  in its test JVM: a test dependency only).
- `example` imports the gRPC and JUnit BOMs before the Spring Boot BOM: versions of task-grid win (generated
  stubs need the gRPC runtime of their plugin).

## Conventions

- Maven module directory = artifactId; groupId `io.github.deripas`; base package `io.github.deripas.taskgrid`.
- Every module with more than one package has an `ArchitectureTest` (ArchUnit) run by `make verify`;
  `runner` - `arch-go.yml`, run by `make verify` as well.
- Go module path - `github.com/deripas/task-grid/<dir>`; generated code from shared proto files is committed.
- Integration tests are `*IT` classes run by failsafe in the Maven profile `it` (`make it`, needs Docker);
  `make verify` runs only unit tests and architecture rules. `StandIT` (the docker-compose stand) - only in the profile
  `stand` (`make stand-it`): minutes per profile.
