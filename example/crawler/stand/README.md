# Stand of the crawler

docker-compose of the whole crawler on one machine: three url-managers in a Pekko cluster (every node a seed node,
SBR keep-majority; the cluster starts with all three - `PEKKO_MIN_MEMBERS`, a node not up in 60 s exits and restarts,
D42), two fetchers behind runners, ScyllaDB, RabbitMQ, SeaweedFS and a fake site.

- Clients publish `FetchRequest` (`url_manager.proto`) to the durable queue `url-manager.fetch` (the default
  exchange), `reply_to` - their queue. Any node takes any request and acknowledges it once its task is in the journal
  (`ack: after-submit`); the reply comes from the node where the task finishes. The gRPC gateway is on port 9090 of
  every node.
- A host is one partition of the queue in the whole cluster: the crawl-delay holds across the nodes. A stopped node
  hands its partitions to the other nodes with the journal; `scylla-init` applies `url-manager/cql/schema.cql`.
- `fetcher-N` + `runner-N` - a pod: the runner shares the network of its fetcher (`network_mode`) and calls it on
  localhost. `NODE_ADDRESS=url-manager:9090` - the network alias of all three url-managers: each runner keeps one
  session with a random one (log `session open node=...`); the attempts of any node go to the node of a runner of
  their kind (D43), so they reach both runners. Two runners on one node: within the balance interval (5 s) one moves to
  another node (`session moves away`, D41).
- Every page goes through the bucket `results` of SeaweedFS (`INLINE_MAX=0` of the runners): the journal of the
  cluster keeps references only (D37). The bucket has a lifecycle rule: objects expire after a day. The waiting
  fetches are in the tables `queue_tasks` and `queue_requests` of ScyllaDB, the journal keeps their cursors (D38).
- `site`: WireMock with the aliases `site-a` ... `site-e`. Any path - `page <host><path>` after 100 ms; `/large` -
  600 KB. Its journal (`/__admin/requests`: Host and time) shows the crawl-delay (1 s) of each host.

## Run

```
make stand                     # builds the jars, then docker compose up --build; Ctrl+C stops
make stand-down                # removes containers and volumes (also of services the stand no longer has)
make stand-it                  # StandIT: the stand under requests, a url-manager stopped in the middle
```

Ports on the host: RabbitMQ `5672`, management UI `15672` (`stand` / `stand`), url-managers `8081`-`8083`
(`/actuator/prometheus` - `task_grid_worker_*` of the pool), site `8090`.

The images copy the build output (`url-manager/target/url-manager.jar`, `fetcher/target/fetcher.jar` + `lib/`):
`make stand` packages them first. The runner image is built from `runner/Dockerfile`.

## StandIT

`url-manager/src/test/.../StandIT` - Testcontainers `ComposeContainer` over this file (Maven profile `stand`, not
part of `make it`). 41 requests over five hosts; after the first replies `url-manager-2` is stopped for good; a client
of the gRPC gateway (`taskgrid.gateway.v1`) submits to `url-manager-1` and takes its results from `url-manager-3`.
Then every request must get its page (read back from blob storage) and two requests of a host must be at least the
crawl-delay apart in the journal of the site.
