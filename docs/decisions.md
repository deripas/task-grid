# Decisions

Short log of agreed decisions: what was decided and why. Newest last. A decision changes only with a new entry
that names the one it replaces.

## D1. Project name and coordinates

`task-grid`: a task management core with a distributed worker pool; crawling is one of its applications.
groupId `io.github.deripas` (Maven Central grants new namespaces only as `io.github.<user>`),
base Java package `io.github.deripas.taskgrid`. Maven module directory = artifactId.

## D2. Own root parent, Spring only where needed

The root pom is our own parent (versions, plugins), not `spring-boot-starter-parent`: libraries must not have
their dependency versions pinned by Spring Boot. The Spring Boot BOM is imported by Spring-based aggregators only
(`example/`, later `starters/`). Spring Modulith is not used; module boundaries are checked by ArchUnit.
A `task-grid-bom` for consumers is added once there are several published artifacts.

## D3. One core library

`task-grid-core` holds the whole domain: types, contracts (ports) and in-memory implementations, JDK only,
split into packages by area (task, queue, result, worker, ...). Goal: a complete MVP inside one JVM from core alone.
Further libraries are added per engine or transport, not per domain area.

## D4. Pekko is the target engine, not a core dependency

`url-manager` in its final form is clustered on Pekko (demo to the team as a clusterable alternative, deployable for
load tests). Pekko lives in a separate library; core and the in-memory implementations work without it, so another
engine can replace it. Pekko is introduced after the single-node flow works end to end.

## D5. Worker is an interface; remote handlers via a runner

`Worker` is a core interface; one implementation calls handlers inside the JVM, another sends attempts over gRPC
to `runner` processes deployed next to remote handlers. The runner owns the non-trivial protocol logic
(credits, lease extension, completion retries, large results, drain), so handlers in any language (Java, Node.js)
stay minimal: one unary gRPC method. The runner is written in Go: small static binary, fast start, low footprint
next to the handler. The prototype called it `agent`; this project first called it `handler-sidecar`. It is `runner`, not a
sidecar: in Kubernetes the handler is the sidecar container of the pod and the runner the main one (D18).

## D6. Client protocol belongs to the application

`url-manager` includes the front (client-facing) component: its RabbitMQ and REST messages are crawler-specific and
typed, independent of the worker (fetcher) protocol. The application translates client requests into tasks;
reusable concerns (deduplication, limits, waiting for results) are library code.

## D7. Language

Everything in git (code, comments, docs, CLAUDE.md) is in English. Discussion happens in Russian.
Working notes in `.local/` may be in any language.

## D8. Minimal now, extend when needed

Types and contracts get only the fields and operations the current step uses. Everything else from the prototype
(leases, correlation, timings, attributes, rate limiting, deduplication, ...) is added by the step that needs it.
Growth of structures and code should follow growth of the requirements and stay visible in history.

## D9. Vocabulary

Task (not request) is the unit submitted by a client; an attempt is one execution of a task. `Worker` is the core
port that executes attempts (the prototype's `Dispatch`); a `Handler` does the actual work for a kind, in-process or
remote behind `runner`. Completion comes back through `AttemptCallback`, not a future: in a cluster the
callback reaches the task's owner on any node. Attempt status and task status are separate enums.
`Blob` is bytes inline or a reference to storage; the domain type does no I/O. Details - [concepts.md](concepts.md).

## D10. Component properties travel in meta

`Task` has only what every component needs: `id`, `payload`, `meta` (`Map<String, String>`). Properties used by
particular components - kind (worker), affinity key (queue, remote worker), attempts (queue, in the result) - are
meta keys declared as constants by the component that owns them, with typed access in that component only.
New properties add a key, not a field. The whole task meta is passed to the handler and copied into `TaskResult`:
correlation data of the client (e.g. RabbitMQ `reply_to`, `correlation_id`) comes back with the result on any node.
Values that drive core logic stay typed fields: attempt number, statuses, error.

## D11. Minimal dependencies, not JDK only

Every component may use Lombok and `slf4j-api` (`@Slf4j`). Other libraries are added when needed, the minimum
necessary; for core the allowed list is the dependency rule in its `ArchitectureTest`, changed deliberately.

## D12. Where implementations live

Implementations useful beyond tests (in-memory queue and store, in-process worker - single-node mode, first steps of
url-manager) live in main code. Code needed only by tests (assembling a node, fakes) lives in tests.

## D13. Retry is opt-in; resubmission is recognized by payload hash

A handler failure is final unless the handler says otherwise: `RetryableException` means `RETRY`, any other exception
`FAILED`. Unknown failures are not retried blindly. `Blob` carries the SHA-256 of its content. A task submitted again
with an id that is still in the queue is the same task if the payload hash matches (a client retry - accepted, not
queued twice) and an error otherwise (the id is taken by another request).

## D14. Remote worker: one bidi session, retry on session loss, affinity by the key

- The runner and the node talk over `taskgrid.worker.remote.v1.Node`: `Connect` is one bidi stream per session
  (runner: `Hello`, `Credit`; node: `Attempt`, `Demand`), `Complete` is unary and repeated by the runner until OK.
  The prototype used two streams (`Connect` + `Credits`) glued by a session id in early headers; one stream needs neither.
- Credit and demand are taken from the prototype as is: absolute `(limit, version)` and `(target, version)`,
  demand in steps of capacity x 2^k, surplus credit returned by `Demand`.
- No lease yet: when a session ends, its attempts in progress are retried (`RETRY`, the attempt counts). A late result
  of such an attempt is ignored by the queue. Cost - a repeated execution after a network break. Lease (`Extend`,
  deadline) and incarnation come with the cluster, where an attempt must outlive a node; graceful stop - D15.
  (Superseded by D29: attempts belong to the runner process, no lease needed.)
- Affinity follows the task: with `affinity-key` in meta - HRW over the runners of the kind, widened after
  affinity-wait; without it - any runner. No per-kind rule in settings. (Separated from the partition of the queue -
  D23.)
- Payloads are sent inline only; a `Blob.Ref` payload is rejected until blob storage arrives.
- The engine without Pekko is a single-thread executor around a pure state machine (`Allocator`), which the Pekko
  engine will reuse.

## D15. runner: half-close is drain, single node for now

- The runner stops by half-closing its `Connect` stream: the node sends no more attempts to the session, waits for
  the results of its attempts in progress and closes the stream with OK. Cancellation of the call still ends the
  session at once, its attempts are retried. No separate `Drain` RPC.
- One session with one node (`NODE_ADDRESS`). Sessions with every node of a cluster (DNS), lease and restart detection
  come with the cluster engine; the credit ledger already distributes slots among several sessions. (Superseded by
  D29.)
- The handler gets the whole task meta as `x-meta-<key>` metadata. Handler statuses map to `DONE` / `FAILED` / `RETRY`
  only; `RESOURCE_EXHAUSTED` and `ABORTED` are `RETRY` until `RATE_LIMITED` / `RELEASED` exist.
- Results above `MAX_RESULT` (4 MiB, the inbound limit of the Java gRPC server) fail until blob storage exists
  (superseded by D19).
- Go module `github.com/deripas/task-grid/runner`; code from `remote.proto` is generated with `protoc` and plugins
  from `tools.mod` and committed, so a plain `go build` needs no protoc.

## D16. Java - Go compatibility is tested against the image

`RunnerCompatibilityIT` runs the real `runner` image (built from its `Dockerfile` by Testcontainers) between
a node and a test handler of the test JVM; the container reaches them through `Testcontainers.exposeHostPorts`.
It checks the artifact that is deployed, including drain on SIGTERM (`docker stop`). It needs Docker, so it runs in
`make it`, not in `make verify`; each side keeps its fast tests against a fake of the other one.

## D17. Fetcher: unary, failures as gRPC statuses, no Spring

- `crawler.fetcher.v1.Fetcher/Fetch` is unary (the runner convention): `url` -> `status`, `headers`, `body`. Fields are
  added when the crawler needs them (final URL, user agent, proxy, ...).
- Every response of the site, 404 and 500 included, is a result (`OK` -> `DONE`). Not an absolute http(s) URL -
  `INVALID_ARGUMENT`; the site cannot be reached (DNS, connect, TLS, timeout, broken response, redirect loop) -
  `FAILED_PRECONDITION`; body above `MAX_BODY` - `OUT_OF_RANGE`: all final, no retry. Only a failure of the fetcher
  itself is `INTERNAL` -> `RETRY`.
- `MAX_BODY` is 100 MiB (a sitemap.xml): above the 4 MiB result limit of the runner until large results go to blob
  storage (roadmap step 9).
- A plain Java process (gRPC server on virtual threads, Apache HttpClient 5 classic, no retries, no cookies), without
  Spring: a handler behind the runner is meant to be small and quick to start.

## D18. Stop order instead of a stop command for handlers

In a pod both containers get SIGTERM at once, but the handler must outlive the drain of its runner. The order is
set by the deployment, not by the protocol: in Kubernetes 1.29+ the handler is a native sidecar (init container with
`restartPolicy: Always`) and runner the main container, so the handler starts first and stops last; in
docker-compose the runner `depends_on` the handler. A handler only has to shut down gracefully on SIGTERM - no
`close` command, which would be one more contract for every handler. Timeouts: `HANDLER_TIMEOUT < DRAIN_TIMEOUT <=`
shutdown timeout of the handler, `DRAIN_TIMEOUT` + margin `< terminationGracePeriodSeconds`. Details -
[runner/README.md](../runner/README.md#deployment-and-stop-order).

## D19. Large results: the runner puts them into S3, the node gets a reference

- Two limits of the runner: `MAX_RESPONSE` (100 MiB) - what it takes from the handler, above it `FAILED`;
  `INLINE_MAX` (512 KiB, at most 4 MiB - the inbound limit of the node) - above it the answer goes to blob storage and
  `Complete` carries `BlobRef{location, size, sha256, encoding}` instead of the body (`oneof result`). Replaces
  `MAX_RESULT` of D15. The node maps it to `Blob.Ref`; the core does not read it, an adapter of the application does.
- Storage - any S3 (minio-go): SeaweedFS in the tests, as in the prototype. The object is compressed with zstd
  (always: results are mostly text); size and sha256 are of the answer before compression, so a reader checks what
  it has decoded. `location` is `s3://<bucket>/<key>`: a reader needs only the endpoint and credentials.
- Key `<BLOB_PREFIX><task id>/<random>`: attempts do not overwrite each other, a repeat of `Complete` carries the same
  reference. The prefix is a setting of the runner; objects are deleted by a lifecycle rule (TTL) of the bucket on
  that prefix, set up with the bucket - not by the runner. A prefix per task from the node (different TTL per
  client) - when needed.
- The put happens within the slot of the attempt: memory of the runner stays bounded by `CAPACITY` answers.
  No storage configured and an answer above `INLINE_MAX` - `FAILED` (configuration does not change between attempts);
  the storage fails - `RETRY`.

## D20. url-manager: POST /fetch answers like a proxy, large pages are streamed

- `POST /fetch {"url", "timeoutMs"}` (JSON: room for fields such as a request id or priority). The site answered -
  200 with the body of the page, its `Content-Type` and the status of the site in `X-Fetch-Status` (404 of the site
  is a page); fetch failed - 502, no page within the timeout - 504, bad URL or timeout - 400; errors are problem
  details. Not JSON with a base64 body: a sitemap of 100 MiB would grow by a third and sit in memory.
- One task per fetch: id - random UUID, kind `fetch`, affinity key - the host in lower case (one fetch of a host at
  a time, the unit of politeness for crawl-delay, roadmap step 12); payload - `FetchRequest`.
- The page is a stream end to end: `FetchResponse` is read field by field (status, headers, then the body as the
  rest of the stream - the highest field number, written last), a `Blob.Ref` is read from S3 through zstd, and size
  and SHA-256 are checked as the body is sent (a mismatch breaks the response).
- S3 client - AWS SDK v2 with HttpClient 5 (`apache5-client`, its other HTTP clients excluded): minio-java brings
  okhttp with Kotlin, guava, jackson 2 and bouncycastle. Path-style addressing (SeaweedFS, MinIO); no keys - the
  default AWS credentials.
- No starter: `UrlManagerConfiguration` wires the in-memory node (`MemoryTaskQueue`, `MemoryResultStore`,
  `RemoteWorker`), components are not scanned. The gRPC server of the node starts before the web server and stops
  after it, cancelling the sessions: by then nobody waits for results.

## D21. Crawl-delay is a worker decorator, not a queue

_Superseded by [D24](#d24-queue-and-worker-are-decoupled-dispatcher-connects-them): the pause is part of the
partition. The rules of the pause below still hold, except the one about rejected assignments._

- The queue already runs one attempt of an affinity key at a time, in order; politeness only adds a pause between
  the result of an attempt and the next attempt of its key (finish to start). `DelayedWorker` (module
  `task-grid-worker-delayed`) wraps any worker and holds that next attempt back; queues stay as they are, and the
  same decorator serves the cluster engine on the node of the partition. A queue of its own would repeat retries,
  deduplication and attempt limits of `Partition`.
- Every result starts the pause - DONE, FAILED, RETRY (each was a request to the site), retries wait too. A rejected
  assignment made no request: no pause. Tasks without an affinity key and the first attempt of a key are not held.
  A key is kept only while its pause lasts.
- The pause comes from the port `DelayPolicy.after(key, result)`: fixed for now (`FixedDelay`, url-manager
  `crawl-delay: 1s`, including RETRY after a lost session); the result is passed so that the application can later
  take robots.txt and cooldown after 429 into account without changes of the library.

## D22. RabbitMQ: two ways of handling requests, chosen by the acknowledgement

- **Target - `url-manager.rabbit.ack: after-submit`** (`AckAfterSubmitRequests`): a request is acknowledged as soon
  as its task is queued; the reply address (reply_to, correlation_id) travels in the task meta, and the reply is
  sent by the result callback of the queue (`TaskQueue.onResult`) on the node where the task finished - any
  url-manager, whether or not the one that took the request is alive. Needs a queue that keeps its tasks and
  delivers results again until the reply is confirmed (Pekko); no timeout - the reply comes when the task finishes.
- **Transitional - `after-reply`, the default** (`AckAfterReplyRequests`): for the in-memory queue. A request waits
  for its page on the url-manager that took it and is acknowledged after its reply is confirmed by the broker
  (publisher confirms); a stop of url-manager or an unconfirmed reply - the request is delivered again and fetched
  again (at least once). The queues of instances are not shared, so the requests of a host must come to one
  instance: a consistent-hash exchange of RabbitMQ by host (infrastructure, not code). The prefetch of the consumer
  bounds the requests in work per instance, including those waiting for the crawl-delay of their host, so a hot host
  can take all of it (known, no limit per host yet); the wait must stay below `consumer_timeout` of the broker.
- Two implementations behind `FetchRequests`, chosen by a setting rather than by a property of the queue: the
  behaviour depends on the infrastructure too (sharding by the exchange), and during the move both must run on the
  same code; the transitional one is dropped as a whole later.
- Typed protocol `crawler.urlmanager.v1` (module `url-manager-api`, folded into url-manager by D28): `FetchRequest{request_id, url, timeout_ms}` ->
  `FetchReply{request_id, page | refusal}`. The page body goes in the reply as is, up to the 100 MiB of the fetcher -
  `max_message_size` of the broker must allow it (RabbitMQ 4: 16 MiB by default); the production url-manager already
  passes such volumes through RabbitMQ.
- The request id (client's `request_id`, else `message_id`) is the task id: a request delivered again while its task
  is queued is not queued twice. *(D32: the request id is the id of the request - `RequestId`; the task id is the hash
  of the payload, so the same page asked for twice is one task.)* A request without reply_to is acknowledged and dropped with a warning; a request
  that is not `FetchRequest` or has a bad URL gets `CODE_INVALID`.
- Spring AMQP of Spring Boot (`spring.rabbitmq.*`), manual acknowledgement on the channel of the delivery, from
  virtual threads.

## D23. Partition key and affinity key are separate

- One key had two roles that differ by kind. `partition-key` (`TaskQueue.PARTITION_KEY`) - correctness: tasks of a key
  run one at a time, in order, with the crawl-delay of `DelayedWorker`; every kind of the crawler sets it to the host.
  `affinity-key` (`Worker.AFFINITY_KEY`) - an optimization of a pool: HRW to the same runner for warm connections;
  `fetch` sets it to the host, renderers that start a browser per page do not (any free instance, no wait).
- The submitter sets them per task: it chooses the kind anyway. Not a per-kind setting of the node (one name would
  still mean two things, and the setting would live away from whoever knows the pool), not yet a flag in `Hello` of
  the runner - possible later on top of the key.
- Each key is declared by the component it belongs to. Replaces the single `affinity-key` of D14. (`DelayedWorker`,
  which read the partition key from the `queue` package, is gone with D24: the pause lives in the queue now.)

## D24. Queue and worker are decoupled, Dispatcher connects them

- Each implementation used to do the wiring itself: the queue created its worker with itself as the callback
  (`Function<AttemptCallback, Worker>`), and `DelayedWorker` did the same. The queue could not be used without a
  worker, and every engine (Pekko next) would repeat the wiring.
- Symmetric ports with subscription. `TaskQueue`: `submit`, `onReady(ReadyCallback)` - attempts ready to run,
  `complete(AttemptResult)`, `onResult`. `Worker`: `assign`, `onComplete(AttemptCallback)`. Either is usable alone:
  a client may take ready attempts and complete them itself. `Dispatcher.connect(queue, worker)` in core - the same
  for every implementation; an attempt the worker rejects is a FAILED result through the queue
  (`rejected: <reason>`), so the queue does not know `Assignment`.
- Not a pull API (`take` / lease): it needs a wake-up signal and lease timeouts and, in a cluster, a `take` to every
  shard, while the partition already tracks its attempt in progress. Not a function applied to the queue state
  (`process(key, state -> ...)`): a lambda cannot travel to the node of a partition nor go into a journal - commands
  must be data.
- Crawl-delay is a pause of the partition (`Partition` asks its engine to `resume` it after `DelayPolicy.after`): the
  queue owns the order of a key, so it owns the time between its attempts; the in-memory engine uses a timer, the
  Pekko engine will use timers of the entity. Rules of D21 hold; a rejected attempt is a FAILED result now and starts
  the pause too (rare: no handler for the kind, node stopping). A paused partition with no tasks stays until its
  pause ends.
- The buffer between the speed of the queue and the speed of the pool stays in the worker: the remote worker needs
  the waiting attempts to compute demand for the runners (credit, HRW widening). The queue hands out at most one
  attempt per partition, so the buffer is bounded by the active partitions.

## D25. Pool metrics come from the remote worker; no credit in time is a RETRY

- `RemoteWorker.load()` by kind: `waiting` (attempts waiting for a free slot - tasks idle because the pool is small),
  `busy` (attempts in progress), `capacity` (slots of the sessions). url-manager exports them as
  `task_grid_worker_{waiting,busy,capacity}{kind}` on `/actuator/prometheus` (Micrometer); KEDA scales the pools:
  throughput-bound pools (`fetch`, js-render) keep `busy / capacity` near a target (80%), latency-bound ones
  (page-speed) scale up as soon as `waiting > 0`.
- *(D40: each node reports the sessions it holds and the pools it hosts - all three add up.)*
- In a cluster each node reports its own view; `waiting` and `busy` add up, `capacity` of a runner connected to every
  node does not. Plan for 14c: the runner tells each node its share, `capacity / sessions` (updated when the number
  of its sessions changes), so the sum over the nodes is the pool. An average over the nodes would be wrong while
  a runner is connected to some of them only.
- An attempt without credit within `assignTimeout` was rejected, failing the task - wrong while a pool scales up from
  few or zero pods. Now it is accepted and reported as RETRY: the queue counts the attempt and hands it out again.

## D26. gRPC keepalive on every long-lived connection

- Without HTTP/2 pings a connection that stays open but carries nothing (a hung network path - seen in k8s) is never
  closed: the node keeps the attempts of such a session "in progress", the runner neither reconnects nor delivers
  results. Both ends ping, also without calls.
- Runner -> node: `NODE_KEEPALIVE_TIME` 10s, `NODE_KEEPALIVE_TIMEOUT` 5s - a hung node is found in ~15 s. Node:
  pings each connection after `url-manager.grpc-keepalive.time` (10s, was 30s until D29) of quiet, closes it after
  `timeout` (5s) - the session ends (its attempts - D29); permits pings of runners every `permit-time` (5s).
- Runner -> handler: `HANDLER_KEEPALIVE_TIME` 30s / `HANDLER_KEEPALIVE_TIMEOUT` 10s; the handler must permit pings
  every 10s without calls (fetcher does) - convention in [runner/README.md](../runner/README.md).
- grpc-java and grpc-go raise a keepalive time below 10s to 10s; the default of a server allows a client ping per
  5 minutes and closes more eager clients with `too_many_pings`, so both ends are configured together.
- Other connections: between Pekko nodes - the failure detector of the cluster (14b/14c); RabbitMQ - heartbeat of
  the client (60s by default); S3 and the sites - timeouts of the HTTP clients.

## D27. Persistent queue: event-sourced partitions in a Pekko cluster

- One state machine for every engine: `Partition` (core, `queue.partition`) decides events from commands (`submit`,
  `completed`, `tick`, `delivered`) without changing itself; `apply` changes it. The in-memory queue applies events at
  once; `task-grid-queue-pekko` persists them first. Decisions are inside the events - the deadline of an attempt,
  the final result, the end of the pause as absolute time - so a replay gives the same state whatever the settings
  and the clock are then (as in `url-manager-cluster` of the prototype). Effects are carried out after the events are
  applied (in memory - after the lock is released), so a receiver may call the queue again at once.
- `attemptTimeout` (`QueueSettings`, url-manager `attempt-timeout: 15m`, above `max-timeout`): a persistent queue
  outlives its worker; an attempt handed out by a node that is gone would wait forever. Its late result is ignored.
- A partition is a sharded entity `task-grid-partition` with id `k:<partition key>` or `t:<task id>`. The result of an
  attempt finds it by the meta of the task, which now travels back with the result (`AttemptResult.meta`,
  `CompleteRequest.meta = 8` echoed by the runner) - on any node, also after the partition moved.
- Effects: `Started` - the attempt to the `ReadyCallback`s of the node of the partition (a `Dispatcher` to its local
  worker); `Ended` with a result - to the result store and the `ResultCallback`s, repeated every `redeliver-after`
  until all succeed, then `Delivered` is persisted (at least once, also after a restart). *(D32: the result is
  delivered before `Ended`, which carries no result; no result store, no `Delivered`.)* An attempt in progress is not
  handed out again after recovery: its result may still come; otherwise its deadline retries it.
- Remembered entities with the event-sourced store (survives a restart of the whole cluster, no disk of the nodes),
  snapshots every 100 events (immutable `PartitionSnapshot` through a snapshot adapter, two kept, older events
  deleted). An empty partition stays for `idle-timeout` (2m, above the usual crawl-delay) and then passivates if
  still empty and its pause is over: the URLs of a host often come further apart than the crawl-delay, and each of
  them would otherwise start the entity, replay its journal and stop it again; within the timeout the rest of the
  pause is known from memory, after it the pause is surely over. Correctness does not depend on the value - an entity
  never stops before its pause ends. Before it stops it persists `Rested` (an event of the entity, not of the
  partition) that triggers a snapshot of the empty state: the next recovery of the key reads one small snapshot, and
  the retention deletes the events before it - the journal of a key crawled for months does not grow. Nothing changed
  since the last `Rested` - no new event. A command that reaches an entity after it asked to passivate is not lost: at
  the stop it sends itself a tick through sharding and is started again.
- Serialization of commands, events and snapshots: Jackson CBOR of Pekko; the core types know nothing of Jackson - a
  module with mix-ins (`Blob` subtypes `inline` / `ref`, part of the journal format). The tests serialize every
  message (`serialize-messages = on`) and the journal of the persistence testkit serializes events and snapshots.
- The library does not create the actor system: cluster, journal plugin (url-manager: `pekko-persistence-cassandra`
  with ScyllaDB, 14c) and their settings belong to the application; its own settings - `task-grid.queue.pekko`.
- Known gap until 14c: `complete` is a tell and `NodeService` answers the runner before the partition persisted the
  result; a result lost on the way waits for the attempt timeout. With sessions to every node the answer will wait for
  the partition.

## D28. url-manager in a cluster: RabbitMQ after-submit only, results taken after the journal

- `url-manager.queue: memory | cluster` *(D40: cluster only, the property is gone)*. Cluster: `PekkoTaskQueue` on an actor system of the node (`PekkoCluster`,
  in `app`), journal and snapshots in ScyllaDB through `pekko-persistence-cassandra`; keyspaces and tables -
  `url-manager/cql/schema.cql`, applied beforehand (autocreate of the plugin raced with the first recoveries: the
  snapshot keyspace did not exist yet). Addresses, seed nodes and contact points come from
  `url-manager.cluster.*`, the rest from `application.conf`: Split Brain Resolver `keep-majority`, frame 1 MiB for inline
  results. The node joins after its gRPC server starts and leaves before it stops: partitions hand off while runners
  can still deliver results.
- Crawl-delay holds across the cluster: a host is one partition. Requests come over RabbitMQ with `ack: after-submit`
  - the reply is sent by `onResult` on the node of the partition. `after-reply` and `POST /fetch` need the result on the
  node that took the request: refused / off in cluster mode until results can be awaited on any node (to discuss with
  the gRPC client protocol, roadmap 15). Without a consistent-hash exchange `after-reply` of the memory mode works but
  keeps the crawl-delay per instance only. *(D34: with the mailbox on Pekko the result is awaited on any node -
  `after-reply`, `POST /fetch` and the gRPC gateway work in cluster mode.)*
- A result is taken only once the queue has it: `TaskQueue.complete` and `AttemptCallback.complete` return a stage,
  `Runners.complete` waits for it, `Complete` answers OK after the partition persisted the result (`UNAVAILABLE`
  otherwise - the runner sends it again, also to a restarted node). Closes the gap of D27.
- `url-manager-api` is folded into url-manager: no second consumer of `url_manager.proto` yet.

## D29. Runner sessions with every node; attempts belong to the runner process

_Sessions with every node, the shared credit, `Demand` and `Share` - superseded by [D40](#d40-a-simple-worker-transport-a-runner-talks-to-one-node-the-pool-of-a-kind-lives-in-the-cluster):
one session with any node, the pool of a kind one for the cluster. The rules of the attempts of a process (instance
id, rejoin, reassignment, drain) hold, now in that pool._

- `NODE_ADDRESS` is a DNS name of all the nodes (k8s headless service, a shared network alias); the runner resolves it
  every `NODE_RESOLVE_INTERVAL` (10s) and keeps a session with each address. IPv4 addresses if any, else IPv6: a
  dual-stack name lists each node twice. A node gone from the name keeps its session until it ends, no reconnect.
  One credit ledger for all the sessions: free slots go to the node with the largest unmet demand.
- Pool metrics: the runner tells each node its share, `Share{capacity / sessions}`, when the number of its sessions
  changes; `capacity` of a node is the sum of the shares, the sum over the nodes is the pool (D25).
- An attempt in progress belongs to the runner process, not to its session: `Hello.instance_id` is random per start
  of the process, `worker_id` (pod name) survives a restart. Addresses are not used to tell processes apart (NAT,
  proxies). On the node:
  - a new session of the same worker supersedes the previous one only as the channel (send to the latest); with the
    same instance id the attempts stay in progress, their results may come through any session or node;
  - another instance id - the process was restarted and lost its attempts: they are reassigned at once;
  - the session broke (no drain) - the attempts wait `rejoin-timeout` (15s) for the process to reconnect, then are
    reassigned; a draining runner that breaks the session (drain timeout) is not waited for;
  - reassigned - back to wait for credit of other runners of the kind with the same attempt number: the queue does not
    see it and `maxAttempts` is not spent. A late result of the old runner is harmless - the queue takes the first one
    for the attempt. Endless reassignment is bounded by the attempt timeout of the queue.
- Fast detection makes the wait short: a killed process closes its sockets (RST) at once; a silent loss (a machine
  gone, a hung path) is found by keepalive, now 10s/5s on both ends (~15 s).
- A result goes to the node the attempt came from while that node is known (a node with a queue of its own - memory
  mode - would ignore it elsewhere); when it is gone from the name, the tries go round the other nodes: in a cluster
  any node finds the partition by the meta. `RemoteWorker.complete` frees the attempt on the node that has it, others
  just pass the result to the queue.
- Node stop: sessions are closed, attempts in progress are left to their runners (their results go to another node;
  the attempt timeout of the queue is the backstop); attempts waiting for credit, and those assigned after the stop,
  are reported as `RETRY` instead of rejected - a reject failed the task.

## D30. docker-compose stand with both ways to run url-manager

- *(D40: the profile `memory` and the consistent-hash exchange are gone - three nodes of the cluster, one request
  queue, `make stand`. StandIT waits for the nodes to join, not only to start - roadmap 18, open.)*
- `example/crawler/stand/compose.yaml`, profiles `memory` and `cluster`, one at a time (`make stand PROFILE=...`).
  Clients are the same for both: `FetchRequest` to the exchange `url-manager.fetch` of type `x-consistent-hash`,
  routing key = host, as in production. The profile decides what is bound behind it (`rabbitmq/<profile>/
  definitions.json`): `memory` - a queue per instance (crawl-delay per instance holds because a host always lands on
  the same one), `cluster` - one queue for all the nodes. The exchange and queues are infrastructure: url-manager
  declares only its own queue, as before.
- A fetcher and its runner are a pod: `network_mode: service:fetcher-N`, the handler on localhost. The url-managers
  share a network alias - the DNS name of all the nodes the runners connect to (D29).
- Images copy the build output (Spring Boot jar of url-manager; `fetcher.jar` with `lib/`), no build inside Docker:
  `make stand` packages first, `StandIT` runs after the package phase.
- `StandIT` (Testcontainers `ComposeContainer`, Maven profile `stand`, `make stand-it`; minutes, so not in
  `make it`): both profiles under 41 requests over five hosts; `memory` restarts its busiest instance, `cluster`
  loses a node for good; every page must come and a host is fetched no more often than the crawl-delay (journal of
  the WireMock site). It replaces the in-JVM test of two memory instances planned before: one DNS name cannot point to
  two ports of the test JVM, so a runner could not reach both.

## D31. Client gateway: results wait in the mailbox of a consumer

- The entry points of clients (transports) are gateways: `task-grid-gateway-<transport>` libraries over `TaskQueue`.
  A gateway does not know the application: the task (payload, meta) and the reply are made by a codec of the
  application, as the body of a RabbitMQ message is `FetchRequest` while `reply_to` belongs to the transport.
- A transport without a reply address (gRPC, REST) needs the result on another node than the one that took the task.
  It waits in a mailbox (`Mailbox`, core): a box per consumer - client (an integration) + consumer (its instance,
  stable across restarts, e.g. the ordinal of a pod); any node reaches any box (in memory - only the node itself,
  so a gRPC gateway over memory boxes serves one node; the target is the cluster). Not a relay to the node of the
  connection: a reconnect to another node, a restart of the client would lose results.
- Limit per box: tasks submitted and not yet acknowledged. A fuse against a client that submits without taking its
  results, not load balancing - so a plain API, no credits (unlike the workers, which scale under the load).
  A full box refuses the submit.
- Idempotent by the request id (`RequestId`: client, consumer, id - D32): a client retries a submit with the same id.
  `reserve` tells the gateway what to do - a new request (submit; release the place if the submit fails), a pending
  one (submit again, the queue keeps one request per id), done (the result waits in the box - do not submit again).
- Delivery at least once: a subscription streams the results not yet acknowledged in the order they were put, then
  the new ones, within the demand of the stream; an ack removes a result and frees its place. Not acknowledged -
  sent again with the next subscription; a result put again after its ack (the result callback is retried) comes
  again. A newer subscription of a box ends the older one. (Subscriptions of a box share it since D39.)
- One ttl for everything in a box: a reservation whose task never reached the queue (a node failed between reserve
  and submit, the client did not retry), a result nobody takes, an abandoned box.

## D32. One task for the same payload; results leave the queue before its end

- The queue keeps the requests, the mailbox keeps the results: one copy of each. Before, the journal of a partition
  had the payload in `Submitted` and again in every `Started`, the result in `Ended` (kept until delivered,
  `Delivered` after it) and in the snapshots; a box would have been a second copy of the result.
- A task is the work, a request is who asked. `TaskQueue.submit(Task, Request)`: `Request` = `RequestId` (client,
  consumer, the id of the client - the key of idempotency and the address of the result) + tags of the requester (e.g.
  the correlation id of AMQP). The id of a task is the hash of its payload (`Task.of`); the meta is not part of it -
  the meta of the first request stays (it is of the work: kind, keys). The same payload while the task is in its
  partition joins it (`Joined`): done once, the result goes to every request. The same request again changes nothing;
  a request id with another task is an error *(D38: another request of the client)*. After the task finished the
  same payload is a new task: no cache of results. A client that needs its own execution makes the payload differ.
- Events: `Submitted(task, request)`, `Joined(taskId, request)`, `Started(taskId, attempt, deadline)` - no payload,
  `Ended(taskId, attempt, finished, resumeAt)` - no result. *(D38: `Queued` without the task, no `Joined`; the tasks
  and requests in a `TaskStore`.)* A command of `Partition` returns a `Step`: the events and
  the final result with its requests. The Pekko entity delivers that result to the `ResultCallback`s first - other
  commands stashed, at most `delivery-timeout` - and persists the events only then. A failed delivery is decided
  again: a result of a worker fails its `Complete` (the runner repeats it), a result of a deadline is decided again
  by a tick after `redeliver-after`. A receiver that is down holds its partitions: backpressure instead of results
  piling up in the journal.
- `ResultStore` is gone. Waiting on the node that took the request (`POST /fetch`, AMQP `after-reply`) goes through
  the mailbox: box (`rest` | `amqp`, `url-manager.node-id`), a new request id per wait; the node subscribes to its
  boxes, hands a reply to the waiting request and acknowledges it at once. A wait reserves its place first:
  `url-manager.box-limit` requests of a client in work per node - a business limit, whatever the transports; a
  request that timed out keeps its place until its result is taken. A full box - `FetchOutcome.Busy`: 429 for REST,
  `CODE_BUSY` for AMQP. AMQP `after-submit`: `RequestId(amqp-reply-to, reply_to, request_id)`, the correlation
  id in the tags; the reply is published by its `ResultCallback`.

## D33. gRPC gateway: unary submit, a stream of results, a stream of acks

- `taskgrid.gateway.v1.TaskGateway` (`libs/task-grid-gateway-grpc`): `Submit` (unary) - `OK` once the request is in
  the queue, `RESOURCE_EXHAUSTED` - the box is full, `INVALID_ARGUMENT` - refused by the application or the id is in
  the queue with another payload, `UNAVAILABLE` - retry with the same id; `Subscribe` - a server stream of the results
  of a box not acknowledged, then the new ones (several of them share the box, D39); `Ack` -
  a client stream of request ids. No credits: the limit of a box is a fuse, a client that reads fast submits fast;
  flow control of the stream is that of gRPC (the next result is taken from the box when the stream is ready).
- The gateway knows no application: `TaskCodec` of the application makes the task of a payload (`Task.of` - the same
  payload of several requests is one task) and the reply of a result. A reply may block (a large page from blob
  storage): made on an executor of the gateway, one at a time per stream; an exception ends the stream, the result
  comes again with the next subscription.
- Which results go to the mailbox is marked on the request (tag `mailbox`, `MailboxSink.request`), not known to the
  node of the request: the result finishes on the node of its partition, `MailboxSink` (registered on every node with
  the queue) puts it into the box. The same for the waits of url-manager (`rest`, `amqp` boxes of its node); AMQP
  `after-submit` requests are not marked - their callback publishes the reply.
- url-manager: `FetchTaskCodec` - payloads are `FetchRequest` / `FetchReply` of `crawler.urlmanager.v1`, the same as
  over RabbitMQ (`request_id` of the reply - the id of the gateway; `timeout_ms` is not used, the result waits in the
  box); a page that cannot be read is `CODE_FAILED`. The gateway is on the gRPC server of the node (port 9090, next
  to the runners), the boxes have the `box-limit` of url-manager. Only in memory mode for now: in a cluster the result
  would reach the mailbox of another node - the mailbox on Pekko comes first. A large page is in the message: a
  client sets its max inbound message size (gRPC: 4 MiB by default) up to the pages it expects.

## D34. Mailbox on Pekko: a box is a sharded event-sourced entity

- `task-grid-mailbox-pekko`: `PekkoMailbox` over `BoxEntity` (`task-grid-box`, entity id - `client/consumer`).
  Events `Reserved`, `Released`, `Stored` (the result), `Acked`, `Expired`; the expiry is decided in the event. A box
  with requests is a remembered entity and stays in memory: a timer at the earliest expiry persists `Expired`, also
  after a restart of the cluster. An empty box without a subscriber passivates after `idle-timeout`; the event that
  empties a box takes a snapshot of the empty state (events before it deleted): the journal of a long-lived box does
  not grow.
- The subscription is not persisted. A subscriber is an actor on its own node (`BoxSubscriber`, a `Flow.Subscriber`
  bridge): it passes the demand to the box and the results to the subscriber. The box watches it (a node gone - the
  subscription ends) and sends within its demand what this subscriber has not got. The box moved or restarted: it
  does not know the subscriber - the next heartbeat (`heartbeat`, 5s) or demand gets `Unknown`, the subscriber
  subscribes again with the demand not served, the box sends again what is not acknowledged (at least once). On a
  stop of the box for a rebalance the subscribers are told at once; not during the shutdown of the node (it would
  start the box again). Several subscribers of a box - D39.
- `task-grid-pekko-core`: the Jackson module for the types of the core (`Blob`), shared by the Pekko libraries
  through reference.conf.
- url-manager: `PekkoMailbox` in cluster mode, `MemoryMailbox` in memory mode; `after-reply` is no longer refused in
  the cluster, `POST /fetch` and the gRPC gateway are on in both modes. `StandIT` (cluster): a gateway client submits
  to one node and takes its results from another while a third node leaves.

## D35. Gateways in core, transports in libraries; AMQP on amqp-client

- `gateway` of task-grid-core: `Gateway` (reserve in the box, submit marked for the mailbox, `call` - wait on this
  node through the box of the client and the node), `TaskCodec` of the application (task of a payload, reply of a
  result, refusal: `INVALID`, `FAILED`, `TIMEOUT`, `BUSY`), `Call`, `Submission`. Core shows the whole way from a
  client to a worker; the transports are libraries over it: `task-grid-gateway-grpc`, `task-grid-gateway-amqp`.
- `task-grid-gateway-amqp` on `com.rabbitmq:amqp-client`, no Spring (libraries never depend on it): a consumer with
  manual acknowledgement and prefetch, replies through the default exchange with publisher confirms, automatic
  recovery; the queue is declared durable if absent. Both ways of D22 / D28: `after-reply` - `Gateway.call` with the
  box `amqp` of the node, the request acknowledged after the confirmed reply; `after-submit` - `RequestId(
  amqp-reply-to, reply_to, id)` with the correlation id in the tags, the reply published by its `ResultCallback`.
- The id of a request is the hash of its message: a message delivered again is the same request, nothing else to
  agree on with the clients. `FetchReply.request_id` is the id of the request on its transport (the correlation id
  of the message, else the hash; the id of a gRPC request); `FetchRequest.request_id` and `timeout_ms` are not read -
  an after-reply request waits `url-manager.default-timeout`. `POST /fetch` waits through the same `Gateway.call`, its
  id - the hash of its task.
- url-manager: `FetchTaskCodec` (`protocol`) for both transports, `RabbitRequests` - the Spring lifecycle of
  `AmqpGateway` (stops first), its connection - a clone of the connection factory of Spring Boot
  (`spring.rabbitmq.*`); prefetch - `url-manager.rabbit.prefetch`. Spring AMQP is left only for that factory.

## D36. Typed ids instead of strings

- An id or a key is a record over a string, not a bare `String`: `Map<TaskId, Task>` says what the key is, and
  the compiler does not let one id stand for another. `toString()` is the value, so logs do not change.
- `ClientId` and `ConsumerId` (`task`) - a client and one of its consumers: the box of `RequestId`; the client
  has no `/` (the separator of the key of a box). A node waiting for its callers is a consumer too (`Gateway`,
  `url-manager.node-id`).
- `TaskId` (`task`) - the id of a task in the queue, usually the hash of the payload (`TaskId.of`). `ClientTaskId`
  (`task`) - the id a client gives its request, the third part of `RequestId`; the key of its result in the box,
  acknowledged by it. The two are different values: requests of several clients with the same payload are one task.
- `PartitionKey` (`queue`) and `Kind` (`worker`) - the values of the meta keys `partition-key` and `kind`
  (`of(meta)`, `null` when absent); the meta itself stays `Map<String, String>`. `WorkerId`
  (`task-grid-worker-remote`) - the stable name of a runner. Ids local to one class (sessions and instances of
  runners in the allocator) stay strings.
- Protocols (proto, AMQP properties) keep strings: adapters translate at their border. `TaskCodec.reply` gets the id
  of the request on its transport (the correlation id of an AMQP message), so it stays a string.
- The journal is unchanged: `TaskGridJacksonModule` writes `TaskId`, `ClientId`, `ConsumerId` and `ClientTaskId` as
  plain strings.

## D37. Event sourcing keeps light data only; results are references to blob storage

- The journal and the snapshots of the Pekko entities hold metadata and state only; content lives elsewhere: results
  in blob storage (S3), the payloads of waiting requests - in tables of their own (roadmap 16b). A body inline in an
  event is copied into every snapshot taken while it waits: a full box of large pages makes a snapshot of hundreds of
  MB, above the largest mutation of Scylla.
- A result is always a reference (`Blob.Ref`): runner with `INLINE_MAX=0` puts every answer into the bucket
  (`0` needs `BLOB_S3_ENDPOINT`); one object serves every request of the task. The objects expire by a lifecycle rule
  of the bucket, not shorter than the ttl of the boxes; nothing deletes them one by one.
- `PekkoMailbox` does not store a result with an inline body: the request gets `FAILED` with the reason and an error
  is logged. Refusing the delivery instead would hold the partition of the task with retries. `MemoryMailbox` keeps
  inline bodies: nothing is persisted there.
- The default `INLINE_MAX` of the runner stays 512 KiB for nodes without a persistent mailbox (memory mode, the
  compatibility tests); the stand and the integration tests run with `0`.

## D38. Waiting tasks in a store of their own; two lanes

- `Partition` keeps a state of a constant size: the cursors of the lanes (`[head, tail)` of the slots that wait), the
  task in progress (id, slot, attempt, deadline) and the pause. The events are light: `Queued` (id, slot, the slot it
  moved from), `Started`, `Ended`; a snapshot is a few numbers, so a key with a million waiting tasks recovers as fast
  as an empty one. `Joined` is gone: a request joins its task as a row of the store, not as an event.
- The tasks (payload, meta) and their requests are in `TaskStore` (port, core `queue.store`): `MemoryTaskStore`
  (memory mode, tests), `CqlTaskStore` (`task-grid-store-cql`, ScyllaDB / Cassandra on `java-driver-core`, no Pekko,
  no Spring). The partition reads the head of each lane ahead (`prefetch`, not a part of the state, read again after a
  recovery) and says what it needs (`need` / `loaded`); it does no I/O itself.
- Order of writes of a submission: stale request rows removed, the task into its slot, the events, the request rows,
  the slot it left removed. A request row of a waiting slot is therefore always of the task in that slot; rows left
  by a failure point to slots that are done or moved and are ignored ("stale") - no transactions. A store failure
  fails the submission (the client repeats it); a task may then run without requests (its result goes nowhere).
- CQL: `queue_tasks ((partition, lane, bucket), seq)` - a bucket of 1000 slots per database partition, the head read
  by a slice from a slot number, a bucket that is done dropped by one partition delete (the floor of a lane is its
  head, or the slot of the task in progress); `queue_requests ((partition, task_id), client, consumer, id)` - a point
  read when a request comes and when its task finishes. Tables next to the journal (`cql/schema.cql`), the session
  and the profile (consistency) of the journal plugin.
- Two lanes by the meta `priority`: `0` (`TaskQueue.FIRST`, "add first") is read before `1` (`NORMAL`, the default),
  FIFO within a lane; the pause of the partition holds for both. A first request of a task waiting in the normal lane
  moves it with all its requests to the end of the first lane. url-manager: `POST /fetch` (a caller waiting
  synchronously) - first, AMQP and gRPC - normal; a field of the request later.
- The id of a request is of its client: the same id with another task is another request (no index by request id,
  no error); the same id with the same task changes nothing.
- The format of the journal changed without a migration (MVP); migrations of the schema - a tool for CQL, later.

## D39. Subscriptions of a box share its results

- A box has up to `MailboxSettings.subscriptions` subscriptions at once (32 by default): instances of a consumer,
  and a connection of one instance opened before its old one is closed (a reconnect "with overlap"). A newer
  subscription no longer ends the older one; one more above the limit ends at once (`TooManySubscriptionsException`,
  gRPC `RESOURCE_EXHAUSTED`).
- A result of the box is either free or held by one subscription: sent and not acknowledged. A free result goes, in
  the order of the box, to the subscription with the fewest held that has demand and room within its `prefetch` -
  no duplicates among live subscriptions; the order holds within a subscription, not across them.
- `prefetch` is an argument of `subscribe` (gRPC: a field of `SubscribeRequest`, >= 1): the client knows how many
  results it handles at once. The demand of `Flow` (gRPC flow control) stays: the transport is not flooded either.
  `Gateway.call` waits on the node through one subscription of its box with an unlimited prefetch: it acknowledges
  every reply at once.
- An ack is not bound to a subscription: it removes the result whoever holds it; a late ack of an ended subscription
  removes a result another one got already, the second ack is ignored.
- A subscription ends - cancelled (the gRPC stream is cancelled or broken), failed, its node gone (Pekko: watched) -
  and its held results are free at once and go to the others. A graceful close and a break are not told apart and
  no close method is needed: either way nothing can be sent to it. A subscription id is the server's: the object of
  the subscription in memory, the actor of the subscriber in Pekko; a reconnect is a new subscription. A resumable
  id of the client (to keep held results over a short break) - later, if needed.
- Nothing of the subscriptions is persisted (D34): after a restart of a box nobody holds anything, the subscribers
  subscribe again and what is not acknowledged is sent again (at least once).
- url-manager closes a gRPC connection after `grpc-connection-age.max` (30m, gRPC adds +-10%) and cancels its calls
  after `grace` (30s): a load balancer per connection (a Service of Kubernetes) would keep long subscriptions on the
  nodes they came to, a reconnect spreads them over the nodes that came since; the results they held go to the other
  subscriptions. Runners share the port: one reconnects as after a break and keeps its attempts (the same instance
  id). Keepalive (`grpc-keepalive`, D29) covers the clients of the gateway too.

## D40. A simple worker transport: a runner talks to one node, the pool of a kind lives in the cluster

_The pool of a kind as one sharded entity for the cluster, the reassignment after `rejoin-timeout` and RETRY of an
unanswered `assign` - superseded by [D43](#d43-the-pool-of-a-kind-lives-on-the-nodes-of-its-sessions-an-attempt-never-runs-twice):
a pool per node over its sessions, a directory of the kind, fencing of attempts. The transport of one session with
any node stays._

- Why: the protocol of D29 routes attempts by itself - a runner keeps a session with every node, splits its credit
  among them by their demand (`Demand`, surplus credit returned) and its capacity for the metrics (`Share`). It is
  efficient (an attempt goes from the node of its partition straight to a runner), but the transport is "smart": it
  cannot be replaced by a broker (NATS, for example) without moving this logic somewhere else first.
- Instead: a runner keeps one session with one node, any of them (a DNS name, a Service, a load balancer); the
  transport only carries a session (`Hello`, credit, attempts, drain) and results. Routing moves into the cluster:
  the pool of a kind - sessions of all its runners, their credit, attempts waiting for it, the attempts in progress
  of each runner process - is one place for the whole cluster (a sharded entity of Pekko); the node of a session only
  relays attempts to its stream and credit back. Another transport (NATS) replaces the session and the relay, not
  the handler; the pool may then be the broker itself.
- Affinity stays a business rule, whatever the transport: an attempt with an affinity key goes to the best runner
  of its kind by HRW over all the runners of the kind in the cluster (then the three best, then any - D29 rules).
- The price: one or two more hops for an attempt (partition node -> pool -> node of the session -> runner). An attempt
  is small (an URL and the meta); a result goes through any node to the queue as before (D29, partition by the
  meta), its body is in blob storage (D37). A skew of sessions over the nodes is a skew of their load, not of the
  pool: nodes without runners of a kind still get their attempts done.
- The protocol is changed at once, without a compatibility window (only the stand runs it).
- url-manager runs only as a node of the Pekko cluster (one node is a cluster too), with the journal in ScyllaDB.
  The in-memory mode - a queue and boxes per process, instances behind a consistent-hash exchange - worked only
  because every runner served every node; with the pool in the cluster it has no use. The in-memory queue, store
  and mailbox of the core stay for the tests of the libraries.
- Pool metrics: each node exports what it sees itself - `capacity` and `busy` of the sessions it holds, `waiting` of
  the pools it hosts (0 on the others); the sum over the nodes (KEDA) is the pool.
- How (17b):
  - `task-grid-worker-pekko`: `PoolEntity` - a sharded entity per kind, not persisted, never passivated, runs the
    `Allocator` of `task-grid-worker-remote` (now public: the state machine of a pool). `SessionRelay` - an actor per
    session on the node of its stream: writes the attempts of the pool to the stream, passes credit, drain and the end
    of the stream. `PekkoRemoteWorker` - `Worker`, `Runners` and `PoolLoad` of a node.
  - The pool watches the relays: a relay gone with its node ends the session as lost (rejoin-timeout). A relay of a
    stream that is over answers the attempts on their way as undelivered for `linger` (10 s): they go to another
    runner at once, with the same number.
  - The pool moves (rebalance, its node stops): the waiting attempts are RETRY; the relays find out by a heartbeat
    (2 s) that the new pool does not know their session and join it again with the attempts sent so far (the numbers of
    the session), the credit and the drain. The attempts in progress of the old pool are forgotten: their results still
    come; one lost meanwhile is retried by the queue after its attempt timeout.
  - `assign` asks the pool for at most assign-timeout + `ask-margin` (5 s): the pool answers when it sends the attempt
    or gives it up. Not answered (the pool moves) - accepted and reported as RETRY on the node, not FAILED: a
    duplicate execution is possible, the queue takes the first result of an attempt.
  - Protocol: `Credit{limit}` - absolute, the number of the last attempt of the session the runner takes (received +
    free slots); no `Demand`, no `Share`, no version. runner resolves `NODE_ADDRESS` on each connect and
    takes a random address; a result goes to the node of the session, its repeats to random nodes.
  - Each pool sends every node (the receptionist knows the agents) its part of the load every `load-interval` (1 s);
    a part older than three intervals is empty (the pool moved). Each node exports its part; the sum is the pool.

## D41. Balance of the sessions over the nodes

- A runner connects to a random node (D40), so the sessions of a kind may crowd on a node. The pool of the kind
  decides, every `task-grid.worker.pekko.balance-interval` (5 s): the open sessions by node, the nodes from the
  receptionist (also those without sessions); when the most crowded node has at least two sessions more than the
  emptiest one, its session with the fewest attempts in progress moves. One move per interval and kind; a spread of
  one stays (hysteresis).
- The node does not know an address the runner could use (inside and outside the cluster they differ), only its own
  id (`url-manager.node-id`). `Move{node}` - the node tells its id and closes the stream; the pool keeps the attempts of
  the process as after a break (rejoin-timeout). The runner connects at once to a random node with
  `Hello.avoid_node`; the node with that id answers `Move` and closes the stream without a session (`NodeService`, no
  pool involved); the runner tries another random node. After 3 refusals in a row it connects without
  `avoid_node`: one node left.
- A random move converges: only a crowded node gives sessions away; a session that lands on another crowded node is
  moved again later. No `Welcome` with the id of the node is needed: the id comes with `Move`.
- Connection age (D39) stays: a runner reconnected by GOAWAY lands on a random node, the balance corrects it.

## D42. The cluster starts with all its nodes; the shard coordinator writes to the nodes that are there

- Seen on the stand: a node stopped about a second after it joined; the shard coordinator (ddata state store) then
  failed every update of its state ("updating-state-timeout") for minutes, the shards of the partitions it was
  moving had no home, no attempts went out.
- Why: the replicator of sharding has `prefer-oldest = on` (the coordinator runs on the oldest node) and writes the
  coordinator state with `WriteMajorityPlus` (+3, min cap 5) - all the nodes below five. With `prefer-oldest` it picks
  the nodes from `membersByAge`; on the stand the removed node stayed there (while it was gone from the other sets of
  the replicator) - every write waited for it. Not reproduced outside the stand (three actor systems in one JVM), about
  one try in four on the stand; why the removal misses `membersByAge` is not confirmed.
- Decision:
  - `url-manager.cluster.min-members` -> `pekko.cluster.min-nr-of-members`: the number of nodes of the deployment
    (replicas; 3 on the stand). The leader moves no node up before that many joined: the shards are placed once, not
    moved while the cluster forms. The check is the current membership, so later nodes leave and join as usual; a
    node joining a cluster with fewer nodes waits for the rest (start the replicas in parallel).
  - A node starts (Spring lifecycle of `PekkoCluster`) only when it is up in the cluster; not up within
    `join-timeout` (60 s) - the start fails, the actor system terminates, the supervisor (k8s, compose
    `restart: on-failure`) starts it again. The seed nodes are in the same order on every node.
  - `pekko.cluster.sharding.distributed-data.prefer-oldest = off`: the replicator of the coordinator picks the nodes
    as the others do (the set it keeps correct); the oldest node is not preferred - the write goes to a majority
    plus anyway. A node may still leave right after the cluster formed (rolling update), `min-members` alone does
    not cover it.
- Open: a reproduction without the stand and a report to Pekko (roadmap 18).

## D43. The pool of a kind lives on the nodes of its sessions; an attempt never runs twice

- Why: the production load - `fetch` 6000 rps x 0.5 s on 5-15 runners with HRW (warm connections), `js` 500-1000
  rps x 5 s on up to 40, `page-speed` 300 rps x 10-15 s on up to 900 runners of about 5 slots, three url-manager
  nodes, HPA by the waiting attempts (KEDA). With D40 every attempt of a kind and every credit of its runners go
  through one actor (~30k messages/s for `fetch`) and several hops; when the pool moves, an unanswered `assign` is
  RETRY while the attempt may have been sent. Two attempts of one partition key at the same time break robots.txt
  and risk blocking and throttling: a later attempt is better than a second one.
- Invariant: at most one attempt of a partition may be running. The partition already holds one attempt at a time
  and persists `Started` before handing it out (a moved partition waits for its result or deadline); the holes were
  in the worker - a new attempt, or the same one on another runner, while the first could still run.
- Fencing, without the clocks of the runners (remote processes are not trusted with time):
  - `Attempt.start_within_ms` and `run_within_ms` are durations set by the node per kind (`fetch` 5 s, `js` and
    `page-speed` 30 s). The runner measures them from receipt by its monotonic clock: not started within
    `start_within` - `NOT_STARTED` (the attempt does not count); the call is cut at
    `min(run_within, HANDLER_TIMEOUT)`. The bound reported by a runner is not used by the node.
  - Transit is bounded by keepalive (10 s / 5 s on both ends, D29): a ping goes after the data on the same
    connection, a runner without the ack closes the connection itself and drops what arrives after the network
    heals. An attempt written at `t` is received before `t + 15 s` or never.
  - `T_end = t + transit + start_within + run_within + margin (1 s)` (`Fence` of `RemoteSettings`), `t` - the write
    to the stream, on the clock of the node of the session, which decides and writes in one step: about 23 s for
    `fetch`, 48 s for `js` and `page-speed`. An attempt written to a channel is reassigned only after its result or
    `T_end`: a lost session, a new instance id (the handler call may outlive its runner), a process lost while
    draining; `rejoin-timeout` is gone. Not written for sure (a failed write, waiting for credit, given back) or not
    started - moved at once.
  - A lost process (killed, or its link broken; a new instance id under the same worker id; a drain timeout) leaves
    its attempts unknown: it may have run one, and its result may have reached the queue through another node while
    the pool of its session did not hear of it. After `T_end` such an attempt goes to the queue as RETRY, not to
    another runner in the pool: the queue ignores it when the attempt is not current any more (no finished attempt
    runs again next to the next task of its partition), otherwise counts it and hands out the next one. Replaces
    the reassignment "without the queue, the attempt not counted" of D29 for lost processes; it stays where the
    outcome is known - a failed write, a "not started", an offer given back. A graceful stop leaves nothing unknown:
    the runner finishes its attempts and delivers the results (it has no inner queue: an attempt comes only for a
    free slot and starts at once).
  - Nothing is reported where the worker cannot know that the attempt does not run: an offer to another node not
    answered (the node is gone or slow - the attempt may run there), a result or a "not started" attempt no pool
    knows. The attempt timeout of the partition (15 m) retries it; it must stay above any `T_end`.
  - (20a, on the pool of D40, had `forward`: a relay on another node did not write an attempt older than 2 s; gone
    with the relay in 20b.)
  - Later, if the delay after failures matters: the runner acknowledges receipt (`received` in `Credit`), `T_end`
    counts from the acknowledgment without transit.
- The pool of a kind on the nodes of its sessions:
  - each node runs an actor per kind (`NodePool`, created with the first session or attempt of the kind) with the
    `Allocator` over the sessions it holds: credit, drain, rejoin, balance stay on the node; no credit crosses the
    cluster. A pool lives and dies with its sessions, so it never moves. Kinds are independent: no shard
    coordinator, a directory key per kind. A failure of the actor closes its sessions and restarts it.
  - The directory of a kind is global and restorable: Distributed Data, a map node -> sessions (worker id, capacity)
    and free credit, each node writes its own entry every `load-interval` (1 s) when it changed; the nodes watch the
    pools of the entries and drop the entry of a pool that is gone. After a stop of the whole cluster it is rebuilt by the runners that
    connect again; the queue is persistent anyway. Distributed Data is not used for the attempts waiting for credit
    or for credit itself: placing an attempt needs one decider, CRDTs give none.
  - Routing on the node of a partition: with an affinity key - the best runner by HRW over the directory, then its
    node; without one - the better of two random nodes by free credit (lowered locally by each offer until the next
    entry). The target node places the attempt within its sessions (affinity-wait, then the best three, then any
    local); not placed within the time to widen plus `placeWait` (500 ms) - given back (`Assignment.Rejected` of
    `Allocator.place`), the next node is tried (the attempt was not written, moving it is safe). At most 3 tries; the
    last one waits up to `assign-timeout` and its node reports the RETRY. No node with sessions yet (none in the
    cluster, the directory has not come) - the attempt is parked on its node until one appears, at most
    `assign-timeout`, and counts as waiting: KEDA scales a pool up from zero by it. A short disagreement of the
    directories between nodes changes HRW for a moment: affinity is an optimization.
  - A result or a "not started" attempt frees the attempt in the pool that holds the process; a pool that does not
    know it passes it to the node of the worker by the directory, or to all the nodes when the worker is not there.
  - Nodes do not need runners of their own: with one runner on three nodes all partitions work, the routers send
    its attempts to its node. `Move` (D41) still spreads the sessions; about 2/3 of the attempts take a hop to
    another node.
  - Metrics: each node exports `capacity` and `busy` of its sessions and its waiting (and parked) attempts; the sum is
    the pool. `NodeLoads` (the pools reporting to every node) is gone.
- NATS stays for later: it replaces the session and the forward (a subject per worker, a pull consumer for credit),
  not the affinity, the fencing or the single decider of a pool. The handler does not change.

## D44. Review of the queue: attempt ids, crash-safe moves, journals erased when idle

Amends D27, D32, D38.

- An attempt has an id unique within its partition, also across runs of the same task: `max(now, last id + 1)`,
  kept in the state (`Started.id`), sent in the meta `attempt-id` (`TaskQueue.ATTEMPT_ID`, echoed back by the runner)
  and checked by `Partition.completed`. Why: the id of a task is the hash of its payload (D32), so a task submitted
  again after its end starts at attempt 1 again, and a late repeat of `Complete` (D28) of the earlier run was taken
  for the new one. Not a counter: the journal of an idle partition is erased (below), a counter would start at 0
  exactly where the same task comes again; `Attempt.number` stays the number within the task (max attempts, the
  meta `attempts`), the protocol of the runner does not change. Id 0 - an attempt from an older journal, matched by
  (task, number) as before.
- A move to the first lane (D38) is recorded in the state (`moved`): the loader skips the old slot, so a crash between
  the event and the removal of the old row does not run the task twice; the old row is removed before the next move.
- A release of the slots of a lane is advanced only once the store confirms it (one release in flight per lane,
  `released` / `notReleased`); a failed one is asked again.
- A partition idle for `idle-timeout` (2 min) clears its slots in the store (`TaskStore.clear`), then erases its
  journal events and snapshots and passivates; commands that come meanwhile go through sharding again. Pekko keeps
  the highest sequence number after the deletion; a fresh partition starts its slots from it, so old rows and CQL
  tombstones never shadow new slots. The snapshot of an empty partition is no longer kept forever.
- The stash of a partition is bounded explicitly (`stash-capacity`, 1000); above it a submit or a result is refused at
  once (`busy`) instead of an ask timeout.
- Shared by both engines in core: the store steps (`PartitionStore`) and the fan-out of results (`queue.Receivers`).
  The in-memory engine keys partitions as the cluster does (`k:<key>` / `t:<task>`): the same payload under another
  partition key is another task there too.
- `CqlTaskStore` requires read-your-writes - consistency `QUORUM`, `LOCAL_QUORUM` or `ALL`, checked at creation: the
  partition takes a short read of its head as "no more tasks".

## D45. Mailbox: subscription epochs, one state machine of a box

Amends D34, D39.

- A subscription of a box (`BoxSubscriber`) counts epochs: every subscribe starts one, every message between the
  subscriber and the box carries it. Several messages may find a box without the subscriber at once (its stop, a
  demand in flight, a heartbeat); only an `Unknown` of the current epoch subscribes again, a repeated `Subscribe` of
  the same epoch is ignored, results of an older epoch are dropped (the box sends them again within the new demand).
  Why: every `Unknown` used to subscribe again and the box sent the same results again beyond the demand - twice to
  one subscriber, against Reactive Streams. The messages between the nodes changed: no rolling upgrade from older
  nodes.
- A box that passivates while a `Put` or `Reserve` is still in its mailbox starts again through sharding (as a
  partition does), so its results keep their expiry.
- `BoxState` (core, `mailbox.box`) - the state machine of a box, time as a parameter, no I/O; `MemoryMailbox` and
  `BoxEntity` both run it. Free results are ordered by their last change, delivery costs what it hands out. Expiry
  order is taken to be the order of changes (one ttl per box). The journal format is unchanged.
- `MailboxSink` moves to `gateway`: it depends on the result callback of the queue and only the gateway marks the
  requests for it; the mailbox port no longer knows the queue.
- `Gateway.call` forgets a request when its last caller stops waiting, whatever the outcome (busy, rejected, failed,
  timed out); the result is still acknowledged when it comes, so its place in the box is freed.
- `ResultStream` of the gRPC gateway sends the replies of a stream one at a time, in order, by one drain task.

## D46. AMQP: the id of a request includes its correlation id; requeue with a backoff

Amends D35.

- after-submit: the id of a request is `<hash of the body>/<correlation id>`. A redelivery by the broker has the same
  correlation id - the same request, nothing changes; a retry of the client with a new correlation id is a new request
  of the same task (D32) and gets its own reply. Updating the tags of the first request instead would take the reply
  away from it.
- A request the queue or the broker did not take goes back to the queue after a delay doubling from 100 ms up to
  `AmqpSettings.requeueDelay` (5 s), reset by a success; the nack is delayed on the executor of the gateway, never on
  the thread of the connection. Waiting requests hold the prefetch, so consumption pauses meanwhile.

## D47. Review of the remote worker and the runner

Amends D25, D29, D41, D43.

- runner: an attempt holds its slot until its result is delivered or given up, so at most `CAPACITY` results wait in
  memory and no credit is given meanwhile (was: the slot freed before delivery, unbounded while the node does not
  take results). Delivery retries back off exponentially from `RETRY_INTERVAL` to `RETRY_MAX_INTERVAL` (30 s) with
  jitter. A blob upload is bounded by `BLOB_TIMEOUT` (1 min). `CAPACITY` is at most 10000. The runner cannot learn
  `Fence.transit` of the node: it takes `NODE_FENCE_TRANSIT` (15 s) and checks `max(NODE_KEEPALIVE_TIME, 10s) +
  NODE_KEEPALIVE_TIMEOUT` against it at start. Clients of node addresses gone from DNS are closed.
- An attempt in progress of a live session without a result after its window and one more is given to the queue as a
  RETRY: a lost `Completed` no longer keeps it busy (and the `busy` metric high) for the life of the session. Past
  `T_end`, so fencing holds.
- A pool with nothing to do for `idle-timeout` (60 s) retires: it leaves the directory and the load, forwards late
  messages for a while, stops. Results and "not started" no longer create pools: one that comes to a node without a
  pool of its kind goes to the pool of the worker by one read of the directory of the kind (`Relay`), to all the pools
  of the kind when the worker is not there. A "not started" attempt that cannot be written again is a RETRY at once.
- Balance (D41) counts only Up members with an entry in the directory (`session-role` - the role of the nodes that
  take sessions, empty - all); a move that does not raise the emptiest node backs off (1, 2, 4 ... 16 rounds).
- One waiting (and one parked) attempt per task: the higher number stays, the other one is answered `Accepted` and
  dropped. An attempt with a payload that is not inline is rejected by `assign` / `place`; a write to a channel that
  throws rejects that attempt only, not the pool. Attempts without an affinity key go to the better of two random
  sessions with credit. `RunnerHello.capacity` is at most 10000.
- `RemoteSettings.checkAttemptTimeout(Duration)`: the attempt timeout of the queue must exceed the longest wait of an
  attempt in the pool plus the longest fence window (D43, was only in the docs); url-manager checks it at start.
- Structure: `task-grid-worker-remote` split into `domain`, `settings`, `port`, `pool`, `grpc`; `Allocator` with
  `Placement` and `Ledger`; `NodePool` with `Router`, `Directory`, `Balancer` (no actors, own tests).

## D48. A starter for the node infrastructure

Takes up roadmap step 10.

- The second application (worker-stand) repeated the infrastructure of the node of url-manager (the Pekko cluster
  lifecycle, the gRPC server of the node, the pool metrics) and the copies had started to drift (keepalive, connection
  age). `starters/task-grid-node-spring-boot-starter` holds what both share: `PekkoCluster` (with
  `PekkoConfigContributor` for the settings of an application, e.g. the journal), `NodeServer` hosting every
  `BindableService` bean, `PoolMetrics`, properties `task-grid.node.*`. The engines (queue, mailbox, worker, gateways)
  are still wired by the applications.
- Properties moved (environment variables unchanged): `url-manager.cluster.{host,port,seed-nodes,min-members,
  join-timeout}` -> `task-grid.node.cluster.*`; `url-manager.cluster.{contact-points,datacenter}` ->
  `url-manager.journal.*`; `url-manager.grpc-port`, `grpc-keepalive.*`, `grpc-connection-age.*`, `shutdown-timeout`
  -> `task-grid.node.grpc.{port,keepalive.*,connection-age.*,shutdown-timeout}`; the same for `worker-stand.*`.
- A node with `min-members > 1` and no seed nodes fails at start: it would form a cluster of its own on a shared
  journal.
- url-manager: a reply over RabbitMQ or the gRPC gateway carries a page of at most `url-manager.max-reply-body` (4MB),
  a larger one is a refusal (`CODE_FAILED`, "POST /fetch streams it"); `POST /fetch` streams as before and sends
  `X-Content-Type-Options: nosniff`, `Content-Disposition: attachment`. Images run as a non-root user with
  `MaxRAMPercentage`, the stands set `mem_limit`.
