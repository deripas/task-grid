# Roadmap

Moving the core over from the prototype (`crawler-maket/services/dispatch`) in small steps, not 1:1. Each step:
discussion, changes, `make verify`, commit. Status: `[ ]` not started, `[~]` in progress, `[x]` done, `[-]` skipped.
Agreed decisions - [decisions.md](decisions.md), layout - [structure.md](structure.md).

1. `[x]` **Name and structure.** Coordinates, own root parent, module layout, `Makefile`.
2. `[x]` **Concepts and vocabulary.** Task / attempt, kind, affinity key, worker / handler, statuses, blob; core packages;
   in-process vs remote handler. Result - [concepts.md](concepts.md).
3. `[x]` **task-grid-core: contracts.** Domain types and ports, `ArchitectureTest`.
4. `[x]` **task-grid-core: in-memory MVP.** Queue per affinity key, result store, in-process worker and handler;
   one JVM runs the whole flow.
5. `[x]` **Remote worker.** `task-grid-worker-remote`: protocol `taskgrid.worker.remote.v1` (one bidi session per
   runner), credits, HRW affinity; in-process gRPC test with a Java runner. Lease, large results - later.
6. `[x]` **runner (Go).** One session with one node, credit, raw-codec handler call, results until OK,
   drain by half-close; arch-go rules; `make verify` covers Go too.
7. `[x]` **Java - Go smoke test.** `RunnerCompatibilityIT`: a node with `RemoteWorker` and the real `runner`
   image (Testcontainers) in front of a test handler - results with meta, handler error, drain on SIGTERM; `make it`.
8. `[x]` **Fetcher.** Unary `fetcher.proto` with code generation in `fetcher-api`; `fetcher` - plain Java process, gRPC
   server on virtual threads over Apache HttpClient 5, failures as gRPC statuses; tests on WireMock.
9. `[x]` **Large results.** The runner takes handler responses up to 100 MiB (a sitemap.xml) and puts those above
   `INLINE_MAX` into S3 (zstd); `Complete` carries a `BlobRef`, the node gets `Blob.Ref`; reading it is an adapter's job.
   SeaweedFS in `RunnerCompatibilityIT`.
10. `[x]` **Starter.** Skipped at first (applications wired the libraries themselves); taken up in 22 once worker-stand
   repeated the node infrastructure of url-manager: `starters/task-grid-node-spring-boot-starter` (D48).
11. `[x]` **url-manager: synchronous `POST /fetch`.** Spring Boot application on the in-memory core (queue by affinity
   key = host, one fetch per host at a time, no delay yet), remote worker for the `fetch` kind, answer like a proxy,
   large pages streamed from S3; end to end url-manager - runner - fetcher - site with SeaweedFS (`UrlManagerIT`).
12. `[x]` **Crawl-delay.** `task-grid-worker-delayed`: a worker decorator holds the next attempt of a partition key
   back until a delay after the result of the previous one (finish to start); url-manager - 1 s per host. Delay from
   robots.txt, cooldown after 429 - through `DelayPolicy`, later. Requirements -
   `crawler-maket/domain-queue-requirements.md`. Moved into the queue in 14a
   ([D24](decisions.md#d24-queue-and-worker-are-decoupled-dispatcher-connects-them)), the module is gone.
13. `[x]` **url-manager: RabbitMQ with reply_to.** Typed client protocol (`url_manager.proto`, at first a module `url-manager-api`), Spring AMQP; two ways
   of handling by `ack`: `after-submit` (target: acknowledged once queued, the reply from the result callback of the
   queue, `TaskQueue.onResult`) and `after-reply` (transitional, for the in-memory queue: acknowledged after the
   reply is confirmed; requests of a host sharded to one instance by a consistent-hash exchange).
14. `[ ]` **Pekko engine.** Clustered url-manager (queue partitions by host across nodes), deployable for load tests.
   - `[x]` **14a. Queue and worker decoupled.** `TaskQueue` hands out ready attempts (`onReady`) and takes their
     results (`complete`); `Worker` reports to `onComplete`; `Dispatcher` (core) connects them. Crawl-delay is a
     pause of the partition (`DelayPolicy` in `queue`), `task-grid-worker-delayed` removed. Pool metrics by kind
     from the remote worker (`/actuator/prometheus`, for KEDA); no credit within assign-timeout - RETRY.
   - `[x]` **14b. Persistent queue on Pekko.** `Partition` is an event-sourced state machine in core
     (`queue.partition`, time as a parameter, attempt timeout), the in-memory queue runs on it;
     `task-grid-queue-pekko`: a partition is a sharded event-sourced entity (remembered, snapshots, timers for
     pauses and deadlines), `submit` completes after persist, `onResult` delivers until success; the meta of the
     task comes back with the result (`AttemptResult.meta`, `Complete.meta`) to find the partition on any node.
     Tests on an in-memory journal; the Cassandra / ScyllaDB plugin comes with url-manager in 14c.
   - `[x]` **14c. Clustered url-manager.** Requests over RabbitMQ (`after-submit`) in a cluster of url-managers,
     docker-compose stand.
     - `[x]` **14c-1. Cluster mode.** `url-manager.queue: memory | cluster`; cluster - `PekkoTaskQueue`, journal in
       ScyllaDB (`pekko-persistence-cassandra`), seed nodes, SBR; `after-submit` only, `POST /fetch` off. A result is
       taken only once the queue has it (`complete` returns a stage, `Complete` is OK after the journal).
       `url-manager-api` folded into url-manager.
     - `[x]` **14c-2. Runner sessions with every node.** DNS of `NODE_ADDRESS` -> a session per address, shared credit,
       capacity share for the metrics. Attempts in progress belong to the runner process (`instance_id`), not to
       the session: a reconnect keeps them, a lost runner's attempts go to other runners after `rejoin-timeout`
       without a queue retry; results go to the node of the attempt, to another node when it is gone (D29).
     - `[x]` **14c-3. docker-compose stand.** `example/crawler/stand`, profiles `memory` (queue per instance behind
       a consistent-hash exchange, `after-reply`) and `cluster` (Pekko + ScyllaDB, one queue, `after-submit`); runners
       + fetchers as pods, SeaweedFS, a fake site. `StandIT` (`make stand-it`): a url-manager stopped in the middle of
       work, every page comes, crawl-delay holds per host (D30).
15. `[ ]` **Client gateway.** Clients submit tasks over their transport and get the results on any node of the
   cluster; a box of a consumer holds its tasks until it acknowledges the results, at most a limit of them (D31).
   - `[x]` **15a-1. Mailbox.** Port `Mailbox` in core on `RequestId` (`reserve` / `release` / `put` / `subscribe` /
     `ack`, box = client + consumer, limit and ttl), `MemoryMailbox`.
   - `[x]` **15a-2. Queue keeps requests, mailbox keeps results.** `Request` (`RequestId` + tags), task id = hash of
     the payload, requests of the same task join it (`Joined`); `Started` / `Ended` without payload and result; the
     final result is delivered before `Ended` (Pekko: stash, `delivery-timeout`), no outbox; `ResultStore` removed -
     url-manager waits through boxes of its node, AMQP after-submit replies by `RequestId` (D32).
   - `[x]` **15a-3. gRPC gateway.** `libs/task-grid-gateway-grpc`: `TaskGateway` (`Submit`, `Subscribe` - a stream
     of results of a box, `Ack` - a stream of request ids), payload and reply - bytes of the application through its
     `TaskCodec`; `Gateway` (reserve -> submit, release on failure), `MailboxSink` in core puts the results of marked
     requests into their boxes on any node; url-manager reserves its waits too (`box-limit`, `Busy`).
   - `[x]` **15a-4. url-manager over gRPC.** `FetchTaskCodec` (`FetchRequest` -> the task of its URL, the result ->
     `FetchReply` built by `protocol.Replies`, shared with AMQP), `GatewayService` on the node port next to the
     runners (memory mode; cluster - with the mailbox on Pekko), `UrlManagerIT.pagesOverTheGateway`.
   - `[x]` **15a-5. Mailbox on Pekko.** `task-grid-pekko-core` (shared serialization), `task-grid-mailbox-pekko`
     (a box is a sharded event-sourced entity, a subscriber follows it by heartbeat), cluster mode of url-manager with
     the gateway, `POST /fetch` and `after-reply`, a gRPC client in `StandIT` (D34).
   - `[x]` **15b. AMQP gateway.** `Gateway`, `TaskCodec` (with refusals), `Call` - in core (`gateway`): the whole way
     from a client to a worker; `task-grid-gateway-amqp` on amqp-client (after-reply and after-submit, publisher
     confirms, automatic recovery), the id of a request - the hash of its message; url-manager gives the codec of
     `crawler.urlmanager.v1` and the Spring lifecycle (D35).
   - `[x]` **15c. Typed ids.** `TaskId`, `ClientId`, `ConsumerId`, `ClientTaskId`, `PartitionKey`, `Kind`,
     `WorkerId` instead of strings in the domain, the engines and the gateways; protocols and the journal format
     unchanged (D36).
   - `[x]` **15d. Subscriptions share a box.** Several subscriptions of a box at once (up to 32): a result is held by
     one of them until acknowledged, `prefetch` of `subscribe` limits what one holds, an ended subscription hands its
     results to the others - a reconnect with overlap, instances of a consumer sharing the work; url-manager closes
     gRPC connections after `grpc-connection-age` (30m), so subscriptions spread over new nodes (D39).
16. `[x]` **Light journal.** Event sourcing works with metadata and state only; content goes to blob storage and
    tables (D37).
   - `[x]` **16a. Results by reference.** runner `INLINE_MAX=0` - every answer to S3; `PekkoMailbox` turns a
     result with an inline body into `FAILED`; the bucket of the stand expires objects by a lifecycle rule.
   - `[x]` **16b. Waiting tasks in tables.** `Partition` keeps the cursors of the lanes, the attempt in progress and
     the pause (state O(1), small snapshots); the waiting tasks (payload, meta) and their requests - in a port of the
     core `TaskStore` (`MemoryTaskStore`, `task-grid-store-cql` on ScyllaDB next to the journal), the head read
     ahead, buckets of slots dropped once done. Two lanes: `priority=0` ("add first", `POST /fetch` of url-manager)
     before `1`, the crawl-delay holds for both; collapsing by the hash of the payload stays (D32, D38).
17. `[ ]` **A simple worker transport.** A runner talks to one node; the pool of a kind is one for the cluster;
    the transport carries a session and results only, so it can be replaced (NATS) without touching the handler (D40).
   - `[x]` **17a. url-manager in the cluster only.** No `url-manager.queue`: a node is a node of the Pekko cluster
     (one node is a cluster too), the journal in ScyllaDB; the stand has no profiles (three nodes, one request queue
     without the consistent-hash exchange); `UrlManagerIT` runs on a one-node cluster.
   - `[x]` **17b. The pool of a kind in the cluster, protocol v2** (one step: with the old protocol the sessions of
     a runner with every node would supersede each other in one pool). `task-grid-worker-pekko`: a sharded entity
     per kind runs the `Allocator` (sessions, credit, HRW, rejoin, waiting attempts), the node of a session relays
     attempts and credit, each node gets its part of the load; `RemoteWorker` (the engine of one node) is gone.
     `remote.proto` without `Demand` / `Share`, absolute credit; runner keeps one session with a random node,
     credit = received + free slots, no credit ledger.
   - `[x]` **17c. Balance of the sessions.** The pool moves a session from a node with two sessions more than
     another (`Move{node}`, one per `balance-interval`); the runner reconnects with `Hello.avoid_node`, the node to
     avoid refuses, after 3 refusals any node (D41).
18. `[ ]` **The cluster under membership changes.** A node stopped about a second after the cluster formed left the
    shard coordinator of the partitions unable to write its state (`ShardHomeDeallocated`, "updating-state-timeout")
    for minutes with two nodes left - no attempts meanwhile (D42).
   - `[x]` **18a. The cluster starts with all its nodes; the coordinator does not wait for a removed node.**
     `url-manager.cluster.min-members` (`pekko.cluster.min-nr-of-members`, the replicas; 3 on the stand), a node starts
     only when it is up (`join-timeout`, else the start fails); `prefer-oldest = off` for the replicator of sharding.
   - `[ ]` Reproduce the stall without the stand (a removed node kept in `membersByAge` of the replicator) and report
     it to Pekko; then `prefer-oldest` may come back.
19. `[x]` **A stand of the remote worker.** The crawler is too heavy to try the pool of a kind and the runner alone.
   - `[x]` **19a. `example/`.** `crawler-example/` -> `example/crawler/`; `example/pom.xml` - the aggregator of the
     applications (gRPC, JUnit, Spring Boot BOMs).
   - `[x]` **19b. `example/worker-stand`.** A node of `task-grid-worker-pekko` without a queue and storage: a load
     generator assigns attempts of the kinds `fast` and `slow` with affinity keys; a Go echo handler behind
     runner answers after a delay by kind (300-500 ms, 1-5 s); docker-compose: three nodes, two runners
     per kind; `WorkerStandIT` - a node and a runner stopped under load (`make worker-stand-it`).
20. `[x]` **The pool of a kind on the nodes of its sessions; no attempt runs twice.** Production load: `fetch` 6000
    rps x 0.5 s on 5-15 runners (HRW), `js` 500-1000 rps x 5 s on up to 40, `page-speed` 300 rps x 10-15 s on up to
    900 (random); three url-manager nodes. One pool entity per kind carries all the attempts of the kind through one
    actor and loses or repeats them when it moves (D43).
   - `[x]` **20a. Fencing of attempts** (on the current pool). `Attempt.start_within_ms` and `run_within_ms` - durations
     set by the node per kind (`Fence` of `RemoteSettings`: 2 s and 30 s by default, `withRunWithin` per kind); the
     runner measures them from receipt by its monotonic clock, does not start a handler after `start_within` (status
     `NOT_STARTED`, also beyond credit; the attempt does not count) and cuts the call at
     `min(run_within, HANDLER_TIMEOUT)`. An attempt given to a channel is reassigned only after its result or its
     window (lost session, new instance id, lost while draining; `rejoin-timeout` is gone); a relay does not write an
     attempt older than `forward`; an unanswered `assign` reports nothing (the attempt timeout of the queue). Tests:
     a broken session, a restarted process, not started, an unreachable pool; the bounds in runner.
   - `[x]` **20b. Local pools and a directory.** An actor per kind on each node runs the `Allocator` over the sessions
     of the node (credit stays on the node); the directory of a kind (Distributed Data: sessions, capacity, free slots
     per node) is written by each node for itself; a router on the node of a partition forwards an attempt to the
     node of the HRW runner or to the better of two random nodes by free slots, the target answers `Busy` when it
     cannot place it within spread-wait and the router picks again. Kinds are independent: a pool per kind and node,
     created with the first session or attempt of the kind, a directory key per kind, no shard coordinator;
     `PoolEntity`, `SessionRelay` and `NodeLoads` are gone (each node exports the load of its own sessions). An offer
     not placed in time is given back (`Allocator.place`, `placeWait`), at most 3 tries; attempts with no node to go
     to are parked and count as waiting; `Fence.forward` is gone with the relay. Tests on two nodes: keys over the
     runners of both, a node without runners, an offer not answered.
   - `[x]` **20c. A stand of the production profiles.** worker-stand with the kinds `fetch` (HRW, 2 x 16), `js`
     (3 x 4) and `page-speed` (5 x 2), scaled down from production; the generator keeps partitions as a queue does (one
     attempt in progress, the next after its result), results go to the node that made the attempt over the cluster;
     the echo handlers log their calls. `WorkerStandIT`: a fetch pod cut off the network, a page-speed runner killed, a
     node stopped - RETRY after the window, late results ignored, no two calls of a partition overlap.
21. `[ ]` **Later.** More metrics (queue, attempts); SSRF protection and an overall deadline of a fetch in `fetcher`
    (a demo handler, not production ready).
22. `[x]` **Review fixes.** A review of the whole repository; findings fixed by area.
   - `[x]` **22a. Queue** (D44): attempt ids unique across runs of a task, a move to the first lane safe against a
     crash, releases advanced on success, the journal of an idle partition erased, a bounded stash, store steps and
     result fan-out shared by the engines, the in-memory engine keyed as the cluster, read-your-writes of the CQL store.
   - `[x]` **22b. Mailbox and gateways** (D45, D46): subscription epochs, `BoxState` shared by the engines, a box
     restarted after passivation with requests, `MailboxSink` in `gateway`, no leak of waiters in `Gateway`, ordered
     `ResultStream`; AMQP request id with the correlation id, requeue with a backoff.
   - `[x]` **22c. Remote worker and runner** (D47): the runner holds a slot until delivery, backoff with jitter,
     bounded blob upload, checked keepalive; attempts of live sessions expire, idle pools retire, balance only over
     nodes taking sessions, one attempt per task, power of two choices; worker-remote split into packages, `Allocator`
     and `NodePool` split; the attempt timeout of the queue checked against the pool.
   - `[x]` **22d. Applications and build** (D48): the node starter, bounded replies over RabbitMQ and gRPC, leaks and
     sticky integrity failures of blobs, seed nodes checked, non-root images; Maven enforcer, pinned plugins,
     Testcontainers version deterministic.
