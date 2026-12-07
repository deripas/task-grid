# Worker stand

docker-compose of the remote worker alone: `task-grid-worker-pekko` (a pool per kind and node, attempts routed to the
node of a runner) and runner, without a queue, storage or a broker - to try the pools, the sessions, the
balance and the fencing of attempts under a load shaped as production, without the crawler.

- `node-1..3` (`node/`) - a Pekko cluster (every node a seed node, the same order; the cluster starts with all three,
  D42), the gRPC service of the runners on 9090. A load generator in place of a queue, with partitions as a queue
  has them: at most one attempt of a partition in progress, the next one only after its result (a RETRY too) or after
  `attempt-timeout` (2 m). Each node makes attempts of three kinds, scaled down from production:

  | kind | per node | partitions | handler call | runners x CAPACITY | `HANDLER_TIMEOUT`, run-within |
  |---|---|---|---|---|---|
  | `fetch` | 12/s | 100, the partition is the affinity key (HRW) | 300-700 ms | 2 x 16 | 5 s |
  | `js` | 0.5/s | 30 | 3-7 s | 3 x 4 | 30 s |
  | `page-speed` | 0.3/s | 30 | 6-10 s | 5 x 2 | 30 s |

  A result comes to the node of the session of its runner, whatever node made the attempt: it goes over the cluster
  to the generator of its node (`ClusterResultRelay`). A result of an attempt no longer in progress in its partition
  (a RETRY came first) is late: only counted.
- `echo-<kind>-N` + `runner-<kind>-N` - a pod: the runner shares the network of its echo and calls it on localhost.
  `echo/` - a Go gRPC server that answers any method with the request body after a delay by the kind of the task
  (`x-meta-kind`, `DELAYS`) and logs each call of a partition: `INFO call partition=... task=... attempt=... start=...
  end=... cancelled=...` (unix nanoseconds, the host clock of all the containers).

## Run

```
make worker-stand              # builds the jar, then docker compose up --build; Ctrl+C stops
make worker-stand-down         # removes the containers
make worker-stand-it           # WorkerStandIT: failures under load, attempts of a partition never overlap
```

Change the load: `LOAD_FETCH_RATE`, `LOAD_JS_RATE`, `LOAD_PAGE_SPEED_RATE` of the nodes (per node, per second); the
delays - `DELAYS` of the echo handlers.

## Watch

- The log of a node, every 5 s per kind: `Load fetch: accepted=60 rejected=0 skipped=0 results={DONE=58} late=0
  timed-out=0 mean-latency=512ms` - the attempts this node made and their results.
- `http://localhost:8091/actuator/prometheus` (8092, 8093 - the other nodes):
  - `worker_stand_attempts_total{kind,outcome}` - accepted, rejected, skipped, timed-out;
  - `worker_stand_results_total{kind,status}`, `worker_stand_latency_seconds{kind}` - the results of the attempts this
    node made, from the attempt made to its result; `worker_stand_late_results_total{kind,status}` - late ones;
  - `task_grid_worker_capacity{kind}`, `busy`, `waiting` - the pool of the kind on this node (D43): the slots of the
    sessions it holds; a node with two sessions of a kind more than another - within the balance interval (5 s) one
    moves (D41).
- The runners log `session open node=...`, `session moves away`; the echo handlers - `call partition=...`.

## Failures to try

- A pod cut off the network: `docker network disconnect task-grid-worker-stand_default
  task-grid-worker-stand-echo-fetch-1-1` (the runner shares the network of its echo) - the sessions break after the
  keepalive (15 s), the attempts of the runner come back as RETRY after their window (about 25 s for fetch), its
  results after `docker network connect ...` are late.
- A runner killed: `docker kill task-grid-worker-stand-runner-page-speed-1-1` - its calls end with it, its attempts
  come back as RETRY after their window (about 50 s for page-speed).
- A node stopped: `docker stop task-grid-worker-stand-node-2-1` - its sessions come to the others.
