# runner

Connects a handler - any gRPC service with one unary method - to a task-grid node. The handler knows nothing
about task-grid: it takes a request and returns a response. The session, credit, retries of results and graceful
shutdown are done here once, for handlers in any language.

- Protocol with the node - [remote.proto](../libs/task-grid-worker-remote/src/main/proto/taskgrid/worker/remote/v1/remote.proto)
  (`taskgrid.worker.remote.v1.Node`); the node side is `task-grid-worker-remote` (protocol, the pool as a state
  machine) and `task-grid-worker-pekko` (a pool per kind and node, attempts routed to the node of a runner).
- Neither the node nor the runner knows the types of the handler: the payload of an attempt is the request body,
  the response body is the result. Types are known to whoever submits the task and to the handler.

## Handler convention

The handler is a gRPC service with a unary method `rpc M(Req) returns (Resp)` of its own types
(`crawler.fetcher.v1.Fetcher/Fetch`, ...). The runner calls `HANDLER_METHOD` with a raw codec.

Runner -> handler:
- deadline of the call - `HANDLER_TIMEOUT`, or `run_within_ms` of the attempt when it is shorter (the handler should
  stop its work at the deadline: the node gives the attempt to another runner after it);
- HTTP/2 keepalive pings every `HANDLER_KEEPALIVE_TIME` (30s), also between calls: the handler must permit pings that
  often, also without calls (grpc-java: `permitKeepAliveTime(10s)`, `permitKeepAliveWithoutCalls(true)`; grpc-go:
  `keepalive.EnforcementPolicy{MinTime: 10s, PermitWithoutStream: true}`), otherwise it closes the connection with
  `too_many_pings` (the default allows a ping per 5 minutes);
- metadata - `x-task-id`, `x-attempt` and the whole task meta as `x-meta-<key>`. The key is reduced to the characters
  of a gRPC header: lower case, `[0-9a-z_.-]`, others -> `_`, an own `-bin` suffix -> `_bin`. A value outside printable
  ASCII goes as a binary header `x-meta-<key>-bin`.

Handler -> runner: the status of the attempt follows the gRPC status, the response body is not parsed.

| Handler status | Attempt status |
|---|---|
| `OK` | `DONE`, result = body (domain errors such as HTTP 404 are content, so `OK` too) |
| `INVALID_ARGUMENT`, `NOT_FOUND`, `FAILED_PRECONDITION`, `PERMISSION_DENIED`, `UNIMPLEMENTED`, `OUT_OF_RANGE`, `ALREADY_EXISTS`, `UNAUTHENTICATED` | `FAILED` |
| response above `MAX_RESPONSE`, or above `INLINE_MAX` with no blob storage | `FAILED` |
| any other (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, `RESOURCE_EXHAUSTED`, `ABORTED`, ...) | `RETRY` |

## What it does

| | |
|---|---|
| Node | one node of the cluster, any of them: `NODE_ADDRESS` is resolved on each connect (IPv4 addresses if any, else IPv6) and a random address is taken. Any node will do: attempts of every node are routed to the node of a runner of their kind |
| Move | balance: the pool asks a runner to leave a crowded node (`Move` with the id of the node) and the node closes the stream; the runner connects at once to a random node with `Hello.avoid_node`. The node to avoid refuses with a `Move` of its own; after 3 refusals in a row any node will do (one node left). Attempts in progress stay with the process |
| Session | one `Connect` stream with that node: `Hello` (`WORKER_ID`, `KIND`, `CAPACITY`, `instance_id` - random per start of the process), then credit. Closed by the node with OK - reconnect at once, to a random node; broken, or the session lived less than a second - after 0.5-1 s. Attempts in progress belong to the process: a reconnect with the same `instance_id`, to any node, keeps them; the pool gives the attempts of a runner that does not come back to others |
| Keepalive | HTTP/2 pings every `NODE_KEEPALIVE_TIME`, also without calls; no answer within `NODE_KEEPALIVE_TIMEOUT` - the connection is closed, the session breaks and the runner reconnects. A connection that is open but carries nothing (a hung network path) is found in ~15 s instead of never. The node pings too and drops the session of a hung runner |
| Credit | slots belong to the runner: the credit is an absolute limit of the attempt numbers of the session - attempts received plus the free slots, so unused credit plus attempts holding a slot <= `CAPACITY`; a new session starts with the slots left by the attempts still running. An attempt holds its slot until its result is delivered (or given up): while the nodes do not take results the runner takes no new attempts, and at most `CAPACITY` results wait in memory. An attempt without a free slot (beyond credit) is not executed - `NOT_STARTED` |
| Bounds | an attempt never runs twice at the same time: the node gives it to another runner only after its result or after it surely does not run here. The attempt carries durations, measured from receipt by the monotonic clock of the runner (its wall clock is not used): no call later than `start_within_ms` (`NOT_STARTED` - the attempt does not count, the node gives it out again), the call is cut after `run_within_ms`. The way of an attempt to the runner is bounded by the keepalive: a connection without an answer to a ping is closed, what comes after is dropped - so the keepalive of the node connection must not be raised above what the node counts on: `NODE_KEEPALIVE_TIME` (at least 10 s) + `NODE_KEEPALIVE_TIMEOUT` <= `NODE_FENCE_TRANSIT`, checked at start; set `NODE_FENCE_TRANSIT` to `Fence.transit` of the nodes (15 s) |
| Large result | a response above `INLINE_MAX` (with `0` - every response) is put into the S3 bucket `BLOB_S3_BUCKET` (zstd) under `<BLOB_PREFIX><task id>/<random>`, within the slot of the attempt, at most `BLOB_TIMEOUT`; `Complete` carries `BlobRef` (`s3://<bucket>/<key>`, size and sha256 of the response before compression). Storage fails or is too slow - `RETRY`. Objects are not deleted here: give the bucket a lifecycle rule (TTL) on the prefix |
| Result | `Complete` with the meta of the attempt (any node finds the partition of the task by it) to the node of the session, repeated until OK - the repeats to random nodes, after a pause that doubles from `RETRY_INTERVAL` up to `RETRY_MAX_INTERVAL` (a random value in the upper half of it). `INVALID_ARGUMENT` from the node - given up. The client of an address gone from `NODE_ADDRESS` is closed at the next resolve, unless the session is still with it |
| SIGTERM | drain: no more credit, half-close of the stream; attempts in progress are finished and delivered, the node closes the stream, exit code 0. After `DRAIN_TIMEOUT` the work is abandoned and the exit code is 1: the stop was not clean |

## Deployment and stop order

The runner must stop before its handler: while it drains, the handler finishes the attempts in progress, and an
attempt that arrives in the short window before the node sees the half-close still needs a live handler (otherwise
`UNAVAILABLE` -> `RETRY`, a wasted attempt). The handler needs no special command: on SIGTERM it stops taking new
calls, finishes those in progress and exits (ordinary gRPC graceful shutdown; the fetcher does so).

- **Kubernetes 1.29+ - native sidecar.** Declare the handler as an init container with `restartPolicy: Always` and
  runner as the main container. The handler starts first (gate it with a `startupProbe`), so the runner
  connects to the node only when the handler is ready; on termination the main container (runner) gets SIGTERM
  first, and the handler gets it only after the runner has drained and exited.

  ```yaml
  spec:
    terminationGracePeriodSeconds: 90       # > DRAIN_TIMEOUT + margin
    initContainers:
      - name: fetcher                       # the handler
        image: crawler/fetcher
        restartPolicy: Always
        startupProbe: { grpc: { port: 50051 } }
    containers:
      - name: runner
        image: task-grid/runner
        env:
          - { name: KIND, value: fetch }
          - { name: HANDLER_METHOD, value: /crawler.fetcher.v1.Fetcher/Fetch }
          - { name: DRAIN_TIMEOUT, value: 60s }
  ```
- **Older clusters** - both as ordinary containers; the handler gets a `preStop` hook that waits for the runner to
  exit (for example a file in a shared `emptyDir`). A plain `sleep` works too but holds the pod for the whole drain.
- **docker-compose** - `depends_on: [handler]` for the runner: compose stops services in reverse dependency order;
  `stop_grace_period` above `DRAIN_TIMEOUT`.

Timeouts, e.g. for rendering with 10-30 s per page:

```
HANDLER_TIMEOUT (30-40s)  <  DRAIN_TIMEOUT (60s)  <=  shutdown timeout of the handler
DRAIN_TIMEOUT + margin    <  terminationGracePeriodSeconds (90s)
```

## Settings

| Variable | Default | |
|---|---|---|
| `NODE_ADDRESS` | `localhost:9090` | `host:port` of the nodes: a DNS name of all of them (k8s headless service, a random one is taken), a Service or one address |
| `WORKER_ID` | hostname | stable name of the instance (pod name) |
| `KIND` | - (required) | kind of tasks the handler executes |
| `CAPACITY` | `8` | attempts at once, until their results are delivered; at most `10000` (the node refuses more) |
| `HANDLER_TARGET` | `localhost:50051` | |
| `HANDLER_METHOD` | - (required) | `/crawler.fetcher.v1.Fetcher/Fetch` |
| `HANDLER_TIMEOUT` | `10m` | limit of one call |
| `MAX_RESPONSE` | `100MiB` | largest response taken from the handler |
| `INLINE_MAX` | `512KiB` | larger responses go to blob storage; at most `4MiB` - the inbound limit of the node; `0` - every response does (needs `BLOB_S3_ENDPOINT`): nodes that persist results keep only references |
| `BLOB_S3_ENDPOINT` | - | `host:port` of the S3 storage; not set - no blob storage |
| `BLOB_S3_BUCKET` | `results` | created beforehand, with a lifecycle rule on `BLOB_PREFIX` |
| `BLOB_S3_ACCESS_KEY`, `BLOB_S3_SECRET_KEY` | - | not set - anonymous |
| `BLOB_S3_REGION` | - | not set - asked of the storage |
| `BLOB_S3_SECURE` | `false` | https |
| `BLOB_PREFIX` | - | of the keys, e.g. `results/1h/` |
| `NODE_KEEPALIVE_TIME` | `10s` | ping of the connection to the node; gRPC raises lower values to 10s. The node must permit it (url-manager: `task-grid.node.grpc.keepalive.permit-time`, 5s) |
| `NODE_KEEPALIVE_TIMEOUT` | `5s` | no answer to a ping - the connection is closed. Time (at least 10s) + timeout must not exceed `NODE_FENCE_TRANSIT` |
| `NODE_FENCE_TRANSIT` | `15s` | `Fence.transit` of the nodes: an attempt written to the stream reaches the runner within it or never. Only checked against the keepalive; keep it equal to the setting of the nodes |
| `HANDLER_KEEPALIVE_TIME` | `30s` | ping of the connection to the handler, see the handler convention |
| `HANDLER_KEEPALIVE_TIMEOUT` | `10s` | |
| `RETRY_INTERVAL` | `1s` | pause after the first failed `Complete`, doubled after each next failure |
| `RETRY_MAX_INTERVAL` | `30s` | the largest pause between repeats of `Complete`; >= `RETRY_INTERVAL` |
| `BLOB_TIMEOUT` | `1m` | limit of putting one response into blob storage |
| `DRAIN_TIMEOUT` | `60s` | |
| `LOG_LEVEL` | `info` | `debug` - a line per attempt |

## Structure

```
cmd/runner/        main: only app.Run
internal/app/               assembly: config -> adapters -> core, stop signals
internal/config/            env -> runner.Config, handler.Config: names of variables, defaults, checks
internal/domain/            Attempt, Result, Completion, Status - no protocols, no libraries
internal/runner/           core: session, credit, execution, large results, delivery, drain; ports Node, Handler,
                            Blobs (ports.go)
internal/node/              node adapter: protocol v1 <-> domain, gRPC codes -> errors of the port
internal/handler/           handler adapter: gRPC with a raw codec, gRPC status -> attempt status
internal/handler/handlertest  test handler (JSON instead of proto) for the tests of handler and runner
internal/blob/              blob storage adapter: S3 (minio-go), zstd, keys
internal/gen/               code generated from remote.proto (committed)
```

Package rules - the header of [arch-go.yml](arch-go.yml), checked by `make arch`. Tools (arch-go, protoc plugins) are
in `tools.mod`, so that their dependencies stay out of `go.mod`.

## Build and tests

```bash
make check    # vet, tests with -race, arch-go; part of `make verify` of the repository
make build    # bin/runner, static
make gen      # after a change of remote.proto; needs protoc on PATH
make image    # docker image task-grid/runner:dev (distroless, static binary)
```

Compatibility with the Java node - `RunnerCompatibilityIT` of `task-grid-worker-pekko`: the image is built from this
`Dockerfile` and run by Testcontainers next to SeaweedFS (`make it` in the root); a large result is read back from
the bucket and checked.

Tests: status mapping and metadata (`internal/handler`), settings
(`internal/config`), format of the objects (`internal/blob`); end to end (`internal/runner`: core + real adapters + a fake node over gRPC + the test handler) -
execution within capacity with metadata, failures, repeat of `Complete` until OK (with backoff and jitter) and no repeat
when rejected, the slot held until the result is delivered,
an attempt beyond credit, an attempt not started within its bound and a call cut after its bound, drain with an attempt
in progress, drain timeout, reconnect with the same instance id,
one session with a random node of two, the node gone (the session and the result of the attempt in progress go to
another node; the client of the gone node is closed), a move (the node to avoid, any node after the refusals), resolving of the address (`internal/node`), large results (blob,
no storage, storage failure, storage that hangs) with a fake storage; settings - the keepalive within the transit
of the node.

## Not yet

- Large payloads (from the node to the handler) in blob storage; `RATE_LIMITED` / `RELEASED` statuses; metrics and
  health probe.
