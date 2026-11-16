# Crawler - architecture

A LikeC4 model of the crawler built on task-grid: the system `Crawler`, its containers
(`url-manager`, `fetcher`, `handler-sidecar`, the stores and the broker) and the components of `url-manager` - the
libraries of `libs/` and the packages of the application. The model is self-contained.

## Commands

Need node only.

```
make validate       # parse and resolve references - after every change of a .c4 file
make format         # canonical form of the .c4 files
make serve          # the interactive diagrams with live reload
```

## Layout

| Path | What |
|---|---|
| `specification/` | element kinds, relationship kinds, tags, colours, deployment node kinds |
| `model/actors.c4`, `model/external.c4` | who uses the system, what it reaches outside |
| `model/crawler.c4` | the system |
| `model/url-manager.c4`, `model/fetcher.c4`, `model/stores.c4` | the containers; the components of url-manager |
| `model/relationships/` | the edges, by purpose: clients, inside url-manager, workers, stores |
| `views/` | context, containers, components of url-manager, a fetch step by step, the stand |
| `deployment/stand.c4` | the docker compose stand, profile `cluster` |

## Conventions

- A component of `url-manager` is a library of task-grid (`#library`) or a package of the application
  (`#application`); `#cluster-mode` - only with `queue: cluster` (in memory the core has its own queue and mailbox).
- Edge kinds: plain - a call; `port` - the core calls its port, implemented by a library in the same process;
  `async` - through a broker.
- The model follows the code: a new library, a package of url-manager or an edge between them - a change here in the
  same step.
