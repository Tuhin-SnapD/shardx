# ShardX

[![CI](https://github.com/Tuhin-SnapD/shardx/actions/workflows/central-ci.yml/badge.svg)](https://github.com/Tuhin-SnapD/shardx/actions/workflows/central-ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Go 1.25+](https://img.shields.io/badge/go-1.25%2B-00ADD8.svg)](go.mod)
[![Status](https://img.shields.io/badge/status-phase%204-orange.svg)](#development-roadmap)

**A distributed search engine in Go where the reliability guarantees are measurable: sharded BM25 search, synchronous primary/replica writes, and etcd-coordinated leadership.**

![ShardX operations console: cluster overview, search lab, shard topology](screenshot.png)

The console above is real: two Pebble-backed shards, a Go coordinator fanning searches out over gRPC, global BM25 statistics merged per query, and per-shard replication health in one view.

> **Status: phase 4.** Sharding, distributed BM25, synchronous replication with snapshot recovery, and optional etcd election with persisted write fencing work today. Automatic promotion after a node outage, elastic rebalancing, caching, TLS and published benchmarks are not implemented. The Next.js Go runtime is experimental. No benchmark numbers are claimed anywhere in this repository. See [Development roadmap](#development-roadmap).

## Quickstart

Requirements: Go 1.25.3 or newer, Node.js 20+ and npm. Start each process in its own terminal from the repository root.

```bash
# terminal 1 - shard 0
go run ./cmd/shardnode -shard-id 0 -grpc-listen-addr 127.0.0.1:9091 -data-dir ./data/shard-0
```

```bash
# terminal 2 - shard 1
go run ./cmd/shardnode -shard-id 1 -grpc-listen-addr 127.0.0.1:9092 -data-dir ./data/shard-1
```

```bash
# terminal 3 - coordinator (HTTP API on 127.0.0.1:8080)
go run ./cmd/shardx -listen-addr 127.0.0.1:8080 -shard-addrs '127.0.0.1:9091,127.0.0.1:9092'
```

```bash
# terminal 4 - operations console on http://127.0.0.1:3000
npm install
export SHARDX_API_ORIGIN=http://127.0.0.1:8080
npm run dev
```

Index a document and search it:

```bash
curl -s -X PUT http://127.0.0.1:8080/v1/documents/doc-1 \
  -H 'Content-Type: application/json' \
  -d '{"title":"Distributed search","content":"ShardX indexes documents and ranks them with BM25 across shards."}'

curl -s 'http://127.0.0.1:8080/v1/search?q=distributed%20search&limit=5'
```

Windows: the same flags work with backslash paths, e.g. `go run .\cmd\shardnode -shard-id 0 ... -data-dir .\data\shard-0`, and `$env:SHARDX_API_ORIGIN` instead of `export`.

Replicas, etcd election and the planned handoff are covered in [Local quickstart](#local-quickstart). Tests: `go test ./...` from the root, plus the route packages in `app/api` (`cd app/api && go test ./cluster ./health ./search`).

## Goals

- Index and search documents across configurable logical shards.
- Rank results with BM25 and merge results from multiple shards.
- Replicate writes with documented acknowledgement and recovery semantics.
- Coordinate membership and shard leadership with etcd and reject stale leaders through fencing.
- Make partial failures visible in API responses, metrics, and logs.
- Measure latency, throughput, cache behavior, and recovery using reproducible workloads.

ShardX is a portfolio and engineering project. Its design aims to reflect production concerns, while every implemented guarantee will be documented and tested before being described as supported.

## Architecture

The browser dashboard is a Next.js App Router app. Its `/api/*` Go Route Handlers run as native Go endpoints and forward to the Go coordinator, which owns document routing, replication acknowledgements, and distributed result merging. Each logical shard has one primary and may have one synchronous replica; both own independent Pebble indexes. The coordinator sends reads to primaries and serializes mutations per shard before replicating them. Optional etcd mode leases coordinator membership, elects one write leader, validates the live lease before each write, and advances a persisted fencing term on every configured primary and replica before enabling writes. The UI can perform a planned role handoff only when both nodes are reachable and their persisted generations match; etcd stores the new assignment for subsequent coordinator leaders. A loopback-only HTTP control API carries replication state, fencing, and runtime role updates. Automatic outage promotion, Redis, and telemetry remain planned components.

```mermaid
flowchart LR
    C[Browser / React dashboard] --> N[Next.js Go server]
    N --> R[Native route.go handlers]
    N --> U[Node.js React rendering]
    R --> G[Go coordinator / HTTP API]
    G --> Q[gRPC search fan-out]
    Q --> S1[Shard 0 primary]
    Q --> S2[Shard 1 primary]
    G -->|sync write + sequence| R1[Shard 0 replica]
    G -->|sync write + sequence| R2[Shard 1 replica]
    S1 --> P1[(Pebble primary 0)]
    S2 --> P2[(Pebble primary 1)]
    R1 --> RP1[(Pebble replica 0)]
    R2 --> RP2[(Pebble replica 1)]
```

### Components

| Component            | Responsibility                                                                                                                      | Status                                                        |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Operations console   | Search lab, live cluster overview, document indexing, per-shard index counts                                                        | Next.js 16.6 canary, React, TypeScript                        |
| Next.js Go routes    | Same-origin API gateway from `/api/*` to the Go coordinator                                                                         | Experimental `route.go` with Go `net/http`                    |
| Coordinator          | HTTP API, FNV-1a routing, per-shard write ordering, synchronous replica acknowledgements, parallel query fan-out, global BM25 merge | Implemented                                                   |
| Shard node           | Tokenization, inverted index, BM25 scoring, Pebble persistence, gRPC/Protobuf data service, loopback replication API                | Implemented                                                   |
| Cluster coordination | Coordinator membership, leases, leader election, live lease checks, and persisted write fencing                                     | Implemented with optional etcd; shard assignments stay static |
| Replication          | One static replica per shard, two-copy acknowledgement, sequence tracking, lag reporting, atomic snapshot recovery                  | Implemented; no quorum or automatic promotion                 |
| Query cache          | Generation-aware query caching                                                                                                      | Planned with Redis                                            |
| Telemetry            | Prometheus metrics, Grafana dashboards, tracing                                                                                     | Planned                                                       |
| Local environment    | Multi-process dev setup                                                                                                             | Manual commands below; Compose planned                        |

### Component interactions

```mermaid
sequenceDiagram
    participant Client
    participant Coordinator
    participant Shard0 as Shard 0
    participant Shard1 as Shard 1

    Client->>Coordinator: Index document
    Coordinator->>Coordinator: FNV-1a ID to shard mapping
    Coordinator->>Shard0: gRPC IndexDocument (selected by hash; example)
    Shard0-->>Coordinator: Synced primary write + sequence
    Coordinator->>Replica0: Apply mutation at sequence
    Replica0-->>Coordinator: Synced replica acknowledgement
    Coordinator-->>Client: Write acknowledged on both copies

    Client->>Coordinator: Search query
    par Collect corpus statistics
        Coordinator->>Shard0: GetSearchStats(query)
        Shard0-->>Coordinator: N, total length, term DF, generation
    and Search shard B
        Coordinator->>Shard1: GetSearchStats(query)
        Shard1-->>Coordinator: N, total length, term DF, generation
    end
    Coordinator->>Coordinator: Combine global BM25 statistics
    par Score shard results
        Coordinator->>Shard0: SearchShard(global statistics, expected generation)
        Shard0-->>Coordinator: Locally ranked top hits
    and Score shard results
        Coordinator->>Shard1: SearchShard(global statistics, expected generation)
        Shard1-->>Coordinator: Locally ranked top hits
    end
    Coordinator->>Coordinator: Merge global top results
    Coordinator-->>Client: Results
```

## Data and query flow

1. The coordinator maps a document ID to `hash/fnv` FNV-1a modulo the configured shard count and serializes writes for that logical shard.
2. The primary tokenizes the document and atomically persists its document, postings, statistics, and next generation in Pebble.
3. The coordinator sends that generation as the mutation sequence to the replica and acknowledges the HTTP write only after the replica's synced write completes.
4. A replica accepts the next sequence, treats already-applied sequences as retries, and rejects gaps. When behind by more than one sequence, the coordinator installs a full primary snapshot atomically.
5. Search collects statistics from every primary, combines global BM25 inputs, fans the query out concurrently, checks snapshot generations, and merges the ranked shard results.

Shard IDs must be contiguous from zero and match the order of `-shard-addrs`. The shard count is fixed for the lifetime of the data directories; changing it remaps IDs and requires an explicit migration, which is not implemented.

## Reliability model

Phase 3 behavior and limits:

| Event                                                       | Intended behavior                                                                                                                                                                   |
| ----------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A shard is unavailable during search                        | Fail the search with HTTP `503`; global BM25 requires statistics from every shard. No partial response is returned.                                                                 |
| A primary fails                                             | The coordinator does not promote replicas. Reads and writes for that shard fail until an operator restores the primary or changes configuration.                                    |
| A write is acknowledged                                     | The primary and its configured replica have both synced the mutation to Pebble. With no replica configured, the primary-only behavior from Phase 2 remains.                         |
| A replica is unavailable during a write                     | The API returns HTTP `503`; the primary may already have committed. The next accepted write or coordinator restart attempts snapshot recovery before reporting the replica in sync. |
| A replica misses several writes                             | The coordinator detects its sequence lag and replaces its index from an atomic snapshot exported by the primary.                                                                    |
| A replica receives a sequence gap                           | It rejects the mutation. The coordinator falls back to a full snapshot rather than applying out-of-order writes.                                                                    |
| A shard changes between the statistics and scoring requests | Its generation check rejects the stale snapshot; the coordinator retries the search up to three times.                                                                              |
| A replica rejoins                                           | At coordinator startup or before the next mutation, it is reconciled from the primary's current snapshot.                                                                           |
| A network partition occurs                                  | Requests fail when their shard RPC deadline expires; there is no consensus or fencing yet.                                                                                          |
| A role change arrives without a fencing term                | It is rejected with HTTP `400`; the runtime role is unchanged.                                                                                                                      |

Inter-node gRPC currently uses insecure transport for loopback development. Do not expose shard ports to untrusted networks; TLS and authentication are future work.

The replication control API accepts state-replacing snapshots and is intentionally bound to loopback. Keep `-replication-listen-addr` on `127.0.0.1` or `::1`; remote replication, authentication, encrypted transport, multiple replicas, quorum policies, and leader election are not implemented. Full snapshots are bounded to 128 MiB per request.

## Local quickstart

Requirements: Go 1.25.3 or newer, Node.js, and npm. Start each process in a separate terminal from the repository root.

Shard 0:

```powershell
go run .\cmd\shardnode -shard-id 0 -grpc-listen-addr 127.0.0.1:9091 -data-dir .\data\shard-0
```

Shard 1:

```powershell
go run .\cmd\shardnode -shard-id 1 -grpc-listen-addr 127.0.0.1:9092 -data-dir .\data\shard-1
```

Go coordinator:

```powershell
go run .\cmd\shardx -listen-addr 127.0.0.1:8080 -shard-addrs '127.0.0.1:9091,127.0.0.1:9092'
```

### Phase 3: enable one replica per shard

Stop the primary-only coordinator and shard-node processes above. Start two replica nodes in separate terminals. Replicas use the same logical shard ID as their primary, but their own gRPC port, replication API port, and Pebble directory.

Shard 0 replica:

```powershell
go run .\cmd\shardnode -shard-id 0 -role replica -grpc-listen-addr 127.0.0.1:9093 -replication-listen-addr 127.0.0.1:9193 -data-dir .\data\replica-0
```

Shard 1 replica:

```powershell
go run .\cmd\shardnode -shard-id 1 -role replica -grpc-listen-addr 127.0.0.1:9094 -replication-listen-addr 127.0.0.1:9194 -data-dir .\data\replica-1
```

Restart the primary nodes with their loopback replication APIs enabled, each in its own terminal:

```powershell
go run .\cmd\shardnode -shard-id 0 -role primary -grpc-listen-addr 127.0.0.1:9091 -replication-listen-addr 127.0.0.1:9191 -data-dir .\data\shard-0
```

```powershell
go run .\cmd\shardnode -shard-id 1 -role primary -grpc-listen-addr 127.0.0.1:9092 -replication-listen-addr 127.0.0.1:9192 -data-dir .\data\shard-1
```

Run the replicated coordinator:

```powershell
go run .\cmd\shardx -listen-addr 127.0.0.1:8080 -shard-addrs '127.0.0.1:9091,127.0.0.1:9092' -replica-shard-addrs '127.0.0.1:9093,127.0.0.1:9094' -primary-replication-addrs 'http://127.0.0.1:9191,http://127.0.0.1:9192' -replica-addrs 'http://127.0.0.1:9193,http://127.0.0.1:9194'
```

On startup, the coordinator copies primary snapshots to replicas that are behind. The dashboard's shard topology shows each replica's health, sequence, and lag. A successful index or delete request waits for both copies. If a replica is down, the coordinator returns `503`; the primary may already have committed, and a later retry/restart attempts recovery. Replication API ports are loopback-only and must not be exposed to untrusted networks.

### Phase 4: enable etcd coordinator election

Run an etcd v3.5-compatible cluster, then start the coordinator with the same endpoint list and cluster prefix on each coordinator instance. Every coordinator must have the same configured shard nodes, and every primary and replica must expose its loopback replication control API. Add the replica gRPC addresses to enable the dashboard's planned handoff action. The elected leader advances its election revision as a fencing term on all shard nodes before accepting writes; followers continue serving reads and return `503` for writes. With no `-etcd-endpoints`, the coordinator uses standalone mode on unfenced shard data. Shard data that has a persisted nonzero term requires etcd mode to continue accepting writes.

```powershell
go run .\cmd\shardx -listen-addr 127.0.0.1:8080 -shard-addrs '127.0.0.1:9091,127.0.0.1:9092' -primary-replication-addrs 'http://127.0.0.1:9191,http://127.0.0.1:9192' -replica-addrs 'http://127.0.0.1:9193,http://127.0.0.1:9194' -replica-shard-addrs '127.0.0.1:9093,127.0.0.1:9094' -etcd-endpoints 'http://127.0.0.1:2379' -node-id coordinator-a -cluster-prefix /shardx
```

Use a distinct `-node-id` for each coordinator. The dashboard's coordination card reports the mode, election state, current leader, fencing term, lease TTL, and live member list. Each shard card exposes **Make primary** when the active coordinator, primary, and fully synced replica are available. This performs a planned handoff: the replica becomes primary, the former primary becomes its replica, and etcd records the new endpoint assignment. The operation deliberately requires both nodes online at the same generation; it does not promote a replica after an outage. The replication control API is loopback-only, so remote shard-node deployments need an authenticated transport design before they can use this path.

Dashboard in development:

```powershell
npm install
$env:SHARDX_API_ORIGIN = 'http://127.0.0.1:8080'
npm run dev
```

Open `http://127.0.0.1:3000`. The coordinator and shard defaults bind to loopback. Use a distinct data directory for every shard ID. The coordinator checks each endpoint's shard ID at startup.

Production Go server:

```powershell
npm run build
$env:SHARDX_API_ORIGIN = 'http://127.0.0.1:8080'
npm run start:go
```

The project pins Next.js `16.6.0-canary.3` because the Go-based `next start --experimental-new-server` is currently a canary feature. The app enables `experimental.goRoutes` and uses Turbopack. Go route requests run natively; React rendering is still handled by Next.js's Node.js renderer and forwarded by the Go server. The Go route handlers proxy to `cmd/shardx`, so the coordinator process must also be running. In production, Go 1.24+ is needed at build time; the built route binary is included in the output.

Open [http://127.0.0.1:3000](http://127.0.0.1:3000) for the Next.js operations console. It uses the native Go route handlers to reach the running coordinator and shows aggregate index statistics, per-shard document counts, distributed BM25 search results, and document indexing and deletion. The console refreshes cluster state every 15 seconds. The same-origin `/api/*` routes return an upstream-unavailable response when the coordinator is stopped; start the coordinator and shard processes above for live cluster data.

The backend and the Next.js Go route handlers are separate Go modules. The root module builds the coordinator and shard nodes with `go build ./...`, `go vet ./...`, and `go test ./...`. The `app/api` module builds the static route packages with `cd app/api && go build ./cluster ./health ./search` and the matching vet/test commands. Next.js compiles the dynamic `/api/documents/[id]` route from a virtual package path during `next build`; `[id]` is not a valid Go import path, so `app/api` is excluded from the root `./...` pattern.

## HTTP API

| Method and path                      | Behavior                                                                                      | Success          |
| ------------------------------------ | --------------------------------------------------------------------------------------------- | ---------------- |
| `PUT /v1/documents/{id}`             | Create or replace a document. Body fields: `title`, `content`, and optional matching `id`.    | `204 No Content` |
| `GET /v1/documents/{id}`             | Return one indexed document.                                                                  | `200 OK`         |
| `DELETE /v1/documents/{id}`          | Delete a document and its postings.                                                           | `204 No Content` |
| `GET /v1/search?q={query}&limit={n}` | Return up to 100 matching documents ranked with BM25. A missing or zero limit defaults to 10. | `200 OK`         |
| `GET /v1/cluster`                    | Return primary shard counts plus replica health, sequence, lag, and replica-local counts.     | `200 OK`         |
| `GET /healthz`                       | Return coordinator health and summed shard document, token, and generation counts.            | `200 OK`         |

The dashboard's native Go handlers expose same-origin routes at `/api/health`, `/api/cluster`, `/api/search`, and `/api/documents/{id}`. They forward to the corresponding coordinator endpoints so the Go coordinator remains the single source of business logic.

Search matches any query term. Tokenization lowercases Unicode letters and numbers and splits on punctuation; it does not stem terms or remove stop words. Global BM25 statistics are collected for each request and are not cached.

## Technology choices

Built with:

- **Go** for the coordinator and shard nodes, concurrency, and the test harness.
- **gRPC and Protocol Buffers** for versioned inter-node contracts.
- **etcd** for cluster metadata, membership, leases, and leadership coordination.
- **Pebble** for embedded persistent shard data.
- **Next.js** for the operations console, with native Go route handlers for `/api/*`.

Planned, not in the codebase yet: Redis query caching, Prometheus metrics and Grafana dashboards, Docker Compose for local orchestration, and a published load generator.

Storage and shard transport are behind interfaces so routing and query behavior can be tested independently of the network.

## Observability and performance

Planned metrics include query and indexing latency, request rates, failed requests, shard health, replica lag, leader changes, cache hits and misses, and node resource use. Structured logs will carry request, shard, term, and sequence identifiers where applicable.

Benchmarks will report p50, p95, and p99 latency, throughput, indexing rate, CPU and memory use, and cache hit ratio. The benchmark suite will cover single-node and distributed search, cached and uncached queries, concurrent indexing, load growth, and node failure. Comparisons with OpenSearch will record the dataset, hardware, query mix, indexing settings, and durability configuration. Results will be generated from actual runs; none will be estimated or fabricated.

## Development roadmap

| Phase | Deliverable                                                                                                | Status                                                            |
| ----- | ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| 1     | Single-node indexing, Pebble persistence, tokenization, BM25, and search                                   | Implemented                                                       |
| 2     | Shard routing, gRPC contracts, parallel distributed search, and global BM25 merge                          | Implemented in source                                             |
| 3     | One primary and replica per shard, synced write acknowledgements, sequence tracking, and snapshot recovery | Implemented in source                                             |
| 4     | etcd coordinator membership, leases, election terms, persisted fencing, and zero-lag replica handoff       | Implemented in source; automatic outage promotion remains planned |
| 5     | Redis caching, Prometheus metrics, structured logs, and Grafana dashboards                                 | Planned                                                           |
| 6     | Integration and chaos tests, load generator, reproducible benchmarks                                       | Planned                                                           |
| 7     | Docker Compose setup, CI, operations and architecture documentation                                        | Planned                                                           |

## Repository status

Phase 1 and Phase 2 unit, gRPC, and multi-node integration tests are present. Phase 3 adds synchronous replication and snapshot recovery. Phase 4 adds optional etcd coordinator election, persisted fencing, and a planned zero-lag primary handoff available from the dashboard. Use `go test ./...` and `go vet ./...` from the root, and `go test ./cluster ./health ./search` and `go vet ./cluster ./health ./search` in `app/api`, with Go 1.25.3 or newer. Automatic outage promotion, caching, TLS, chaos tests, Docker Compose, and production deployment remain planned.

## Engineering principles

- Make consistency and durability behavior explicit at the API boundary.
- Prefer correctness and recoverability over feature count.
- Use context-aware cancellation, bounded concurrency, and graceful shutdown.
- Make retries safe with idempotency keys and ordered shard operations.
- Test failure scenarios, not only successful request paths.
- Publish benchmark methodology alongside measured results.
- Keep known limitations visible and revise guarantees when evidence changes.

## License

MIT, see LICENSE
