# ShardX

**ShardX is a distributed search engine built to make its reliability guarantees, failure behavior, and performance measurable.** It is designed around Go services, shard-local inverted indexes, and explicit coordination and replication protocols.

> **Project status: Phase 2 implementation.** ShardX has a Next.js operations console, native Go Route Handlers, a Go HTTP coordinator, gRPC shard nodes, fixed-count document routing, persistent shard-local indexes, and distributed BM25 search. Replication, etcd failover, caching, and TLS are not implemented. The Next.js Go runtime is experimental. No ShardX benchmark results are claimed.

## Goals

- Index and search documents across configurable logical shards.
- Rank results with BM25 and merge results from multiple shards.
- Replicate writes with documented acknowledgement and recovery semantics.
- Coordinate membership and shard leadership with etcd and reject stale leaders through fencing.
- Make partial failures visible in API responses, metrics, and logs.
- Measure latency, throughput, cache behavior, and recovery using reproducible workloads.

ShardX is a portfolio and engineering project. Its design aims to reflect production concerns, while every implemented guarantee will be documented and tested before being described as supported.

## Architecture

The browser dashboard is a Next.js App Router app. Its `/api/*` Go Route Handlers run as native Go endpoints and forward to the existing Go coordinator, which owns document routing and distributed result merging. The coordinator talks to one primary node per logical shard; each node owns a Pebble index. The current gateway keeps the established coordinator as the single source of search and write semantics. etcd, Redis, and telemetry services remain planned components.

```mermaid
flowchart LR
    C[Browser / React dashboard] --> N[Next.js Go server]
    N --> R[Native route.go handlers]
    N --> U[Node.js React rendering]
    R --> G[Go coordinator / HTTP API]
    G --> Q[gRPC fan-out and merge]
    Q --> S1[Shard node 0]
    Q --> S2[Shard node 1]
    S1 --> P1[(Pebble shard 0)]
    S2 --> P2[(Pebble shard 1)]
```

### Components

| Component | Responsibility | Status |
|---|---|---|
| Operations console | Search lab, live cluster overview, document indexing, per-shard index counts | Next.js 16.6 canary, React, TypeScript |
| Next.js Go routes | Same-origin API gateway from `/api/*` to the Go coordinator | Experimental `route.go` with Go `net/http` |
| Coordinator | HTTP API, FNV-1a document routing, parallel query fan-out, corpus-stat aggregation, result merge | Implemented |
| Shard node | Tokenization, inverted index, BM25 scoring, Pebble persistence, gRPC/Protobuf service | Implemented |
| Cluster coordination | Membership, shard assignments, leases, leader terms, and failover | Planned with etcd |
| Replication | Replica writes, quorum acknowledgement, lag tracking, recovery | Planned |
| Query cache | Generation-aware query caching | Planned with Redis |
| Telemetry | Prometheus metrics, Grafana dashboards, tracing | Planned |
| Local environment | Multi-process dev setup | Manual commands below; Compose planned |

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
    Shard0-->>Coordinator: Local Pebble write complete
    Coordinator-->>Client: Index result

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

1. The coordinator maps a document ID to `hash/fnv` FNV-1a modulo the configured shard count.
2. The selected shard tokenizes the document and atomically persists its document, postings, and local statistics in Pebble.
3. Search first collects each shard's document count, token count, term document frequencies, and local generation.
4. The coordinator combines those values into global BM25 inputs, then fans the query and snapshot generations out to all shards concurrently.
5. Each shard verifies its generation, scores local documents with global BM25 statistics, and returns its local top K. The coordinator merges and trims the combined results.

Shard IDs must be contiguous from zero and match the order of `-shard-addrs`. The shard count is fixed for the lifetime of the data directories; changing it remaps IDs and requires an explicit migration, which is not implemented.

## Reliability model

Phase 2 behavior and limits:

| Event | Intended behavior |
|---|---|
| A shard is unavailable during search | Fail the search with HTTP `503`; global BM25 requires statistics from every shard. No partial response is returned. |
| A primary fails | The static shard has no replica or automatic promotion; writes and searches that need it fail. |
| A write is acknowledged | The selected node's local Pebble write is synced. There is no cross-node replication guarantee yet. |
| A shard changes between the statistics and scoring requests | Its generation check rejects the stale snapshot; the coordinator retries the search up to three times. |
| A node rejoins | It resumes from its local Pebble directory. There is no remote replica recovery. |
| A network partition occurs | Requests fail when their shard RPC deadline expires; there is no consensus or fencing yet. |

Inter-node gRPC currently uses insecure transport for loopback development. Do not expose shard ports to untrusted networks; TLS and authentication are future work.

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

## HTTP API

| Method and path | Behavior | Success |
|---|---|---|
| `PUT /v1/documents/{id}` | Create or replace a document. Body fields: `title`, `content`, and optional matching `id`. | `204 No Content` |
| `GET /v1/documents/{id}` | Return one indexed document. | `200 OK` |
| `DELETE /v1/documents/{id}` | Delete a document and its postings. | `204 No Content` |
| `GET /v1/search?q={query}&limit={n}` | Return up to 100 matching documents ranked with BM25. A missing or zero limit defaults to 10. | `200 OK` |
| `GET /v1/cluster` | Return configured shard IDs and each shard's local document, term, and generation counts. | `200 OK` |
| `GET /healthz` | Return coordinator health and summed shard document, token, and generation counts. | `200 OK` |

The dashboard's native Go handlers expose same-origin routes at `/api/health`, `/api/cluster`, `/api/search`, and `/api/documents/{id}`. They forward to the corresponding coordinator endpoints so the existing Go coordinator remains the single source of business logic.

Search matches any query term. Tokenization lowercases Unicode letters and numbers and splits on punctuation; it does not stem terms or remove stop words. Global BM25 statistics are collected for each request and are not cached.

## Technology choices

- **Go** for services, concurrency, and the custom load generator.
- **gRPC and Protocol Buffers** for versioned inter-node contracts.
- **etcd** for cluster metadata, membership, leases, and leadership coordination.
- **Pebble** for embedded persistent shard data.
- **Redis** for query caching.
- **Prometheus and Grafana** for metrics and dashboards.
- **Docker Compose** for local cluster orchestration.

Storage and shard transport are behind interfaces so routing and query behavior can be tested independently of the network.

## Observability and performance

Planned metrics include query and indexing latency, request rates, failed requests, shard health, replica lag, leader changes, cache hits and misses, and node resource use. Structured logs will carry request, shard, term, and sequence identifiers where applicable.

Benchmarks will report p50, p95, and p99 latency, throughput, indexing rate, CPU and memory use, and cache hit ratio. The benchmark suite will cover single-node and distributed search, cached and uncached queries, concurrent indexing, load growth, and node failure. Comparisons with OpenSearch will record the dataset, hardware, query mix, indexing settings, and durability configuration. Results will be generated from actual runs; none will be estimated or fabricated.

## Development roadmap

| Phase | Deliverable | Status |
|---|---|---|
| 1 | Single-node indexing, Pebble persistence, tokenization, BM25, and search | Implemented |
| 2 | Shard routing, gRPC contracts, parallel distributed search, and global BM25 merge | Implemented in source |
| 3 | Primary/replica writes, acknowledgement rules, sequence tracking, and recovery | Planned |
| 4 | etcd membership, leases, shard terms, fencing, and failover | Planned |
| 5 | Redis caching, Prometheus metrics, structured logs, and Grafana dashboards | Planned |
| 6 | Integration and chaos tests, load generator, reproducible benchmarks | Planned |
| 7 | Docker Compose setup, CI, operations and architecture documentation | Planned |

## Repository status

Phase 1 and Phase 2 source, unit tests, gRPC tests, and a multi-node HTTP integration test are present. Use `go test ./...` and `go vet ./...` with Go 1.25.3 or newer. Docker Compose, replication, etcd failover, caching, TLS, and production deployment remain planned.

## Engineering principles

- Make consistency and durability behavior explicit at the API boundary.
- Prefer correctness and recoverability over feature count.
- Use context-aware cancellation, bounded concurrency, and graceful shutdown.
- Make retries safe with idempotency keys and ordered shard operations.
- Test failure scenarios, not only successful request paths.
- Publish benchmark methodology alongside measured results.
- Keep known limitations visible and revise guarantees when evidence changes.

## License

No license has been selected yet. Until one is added, all rights are reserved.
