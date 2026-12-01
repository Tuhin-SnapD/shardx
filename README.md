# ShardX

**ShardX is a distributed search engine built to make its reliability guarantees, failure behavior, and performance measurable.** It is designed around Go services, shard-local inverted indexes, and explicit coordination and replication protocols.

> **Project status: design stage.** This repository does not yet contain an executable service. The architecture and operational behavior below describe the intended system; they are not claims that these features are implemented or production-ready today. There are no benchmark results yet.

## Goals

- Index and search documents across configurable logical shards.
- Rank results with BM25 and merge results from multiple shards.
- Replicate writes with documented acknowledgement and recovery semantics.
- Coordinate membership and shard leadership with etcd and reject stale leaders through fencing.
- Make partial failures visible in API responses, metrics, and logs.
- Measure latency, throughput, cache behavior, and recovery using reproducible workloads.

ShardX is a portfolio and engineering project. Its design aims to reflect production concerns, while every implemented guarantee will be documented and tested before being described as supported.

## Architecture

ShardX separates client request handling from shard-local indexing and search. The coordinator owns routing and result aggregation; shard nodes own document data and indexing state; etcd coordinates cluster metadata and leadership. Redis is an optional query cache, and telemetry components observe the services without participating in request correctness.

```mermaid
flowchart LR
    C[Clients] --> G[Coordinator / HTTP API]
    G --> Q[Query fan-out and merge]
    G --> R[(Redis query cache)]
    Q --> S1[Shard node]
    Q --> S2[Shard node]
    S1 --> P1[(Pebble primary data)]
    S2 --> P2[(Pebble replica data)]
    S1 <--> S2
    G --> E[(etcd membership and shard metadata)]
    S1 --> E
    S2 --> E
    G --> M[Prometheus metrics]
    S1 --> M
    S2 --> M
    M --> D[Grafana dashboards]
```

### Components

| Component | Responsibility | Planned technology |
|---|---|---|
| Coordinator | Client API, document routing, parallel query fan-out, result merge, partial-result policy | Go, HTTP, gRPC client |
| Shard node | Tokenization, inverted index, BM25 scoring, local persistence, replica application | Go, Pebble, gRPC, Protocol Buffers |
| Cluster coordination | Membership, shard assignments, leases, leadership terms, failover coordination | etcd |
| Query cache | Cache frequent searches with index-generation-aware keys | Redis |
| Telemetry | Metrics, dashboards, structured logs, and tracing hooks | Prometheus, Grafana |
| Local environment | Reproducible multi-service development cluster | Docker Compose |

### Component interactions

```mermaid
sequenceDiagram
    participant Client
    participant Coordinator
    participant Primary as Shard primary
    participant Replica as Shard replica
    participant etcd

    Client->>Coordinator: Index document
    Coordinator->>etcd: Resolve shard and current term
    Coordinator->>Primary: Index(document, term, operation ID)
    Primary->>Replica: Replicate(sequence, document, term)
    Replica-->>Primary: Durable apply acknowledgement
    Primary-->>Coordinator: Applied sequence and replication status
    Coordinator-->>Client: Index result

    Client->>Coordinator: Search query
    Coordinator->>etcd: Resolve shard map and statistics generation
    par Search shard A
        Coordinator->>Primary: Search(query, statistics generation)
        Primary-->>Coordinator: Partial ranked hits
    and Search shard B
        Coordinator->>Replica: Search(query, statistics generation)
        Replica-->>Coordinator: Partial ranked hits
    end
    Coordinator->>Coordinator: Merge and rank shard results
    Coordinator-->>Client: Results and completeness status
```

## Data and query flow

1. The coordinator validates a document request and maps its stable document ID to a logical shard using a deterministic hash.
2. The shard primary tokenizes and normalizes the document, updates its inverted index, and assigns an ordered sequence number.
3. The primary forwards the operation to its configured replicas. The proposed distributed write acknowledgement requires durable application by the primary and at least one replica.
4. Search requests are dispatched concurrently to the shards. Each shard returns scored hits and its applied sequence number; the coordinator merges the candidates and reports partial results according to the configured policy.
5. BM25 ranking across shards requires shared corpus statistics. The design uses versioned statistics snapshots so scores from different shards can be compared consistently.

The initial design keeps the logical shard count fixed after cluster creation. Online resharding is out of scope until routing, replication, and recovery have reliable tests.

## Reliability model

The following behaviors are design targets and will become supported guarantees only after implementation and fault-injection tests.

| Event | Intended behavior |
|---|---|
| A shard is unavailable during search | Return available results with an explicit partial-results signal, or fail according to the selected request policy. Never silently present an incomplete response as complete. |
| A primary fails | Coordinate promotion of an eligible replica using etcd metadata and a newer shard term. Reject writes from stale terms. |
| A replica is unavailable during indexing | Do not claim the configured replicated durability level. Return an explicit error or degraded status based on the configured write policy. |
| A node rejoins | Recover from a consistent snapshot and replay missing sequence numbers before the replica is eligible for promotion. |
| A query result is cached | Include the relevant index/statistics generation in the cache key so updates cannot leave old results valid indefinitely. |
| A network partition occurs | Preserve fencing and acknowledgement rules; expose unavailable or degraded operations rather than weakening guarantees silently. |

The replication protocol is primary-led and sequence-numbered. etcd is the coordination layer; it is not a substitute for the shard write protocol. The implementation must persist applied terms and reject stale leaders on the data path.

## API direction

The external API is planned to support document indexing, document retrieval, search, and cluster health. Inter-node gRPC methods will cover primary writes, replica application, shard search, and shard status. The protobuf contract, HTTP routes, error codes, idempotency behavior, and compatibility policy will be published with the first working service; no API is available yet.

## Technology choices

- **Go** for services, concurrency, and the custom load generator.
- **gRPC and Protocol Buffers** for versioned inter-node contracts.
- **etcd** for cluster metadata, membership, leases, and leadership coordination.
- **Pebble** for embedded persistent shard data.
- **Redis** for query caching.
- **Prometheus and Grafana** for metrics and dashboards.
- **Docker Compose** for local cluster orchestration.

Dependencies will be added as implementation needs them. Storage and coordination will sit behind interfaces to keep core indexing and query behavior testable in isolation.

## Observability and performance

Planned metrics include query and indexing latency, request rates, failed requests, shard health, replica lag, leader changes, cache hits and misses, and node resource use. Structured logs will carry request, shard, term, and sequence identifiers where applicable.

Benchmarks will report p50, p95, and p99 latency, throughput, indexing rate, CPU and memory use, and cache hit ratio. The benchmark suite will cover single-node and distributed search, cached and uncached queries, concurrent indexing, load growth, and node failure. Comparisons with OpenSearch will record the dataset, hardware, query mix, indexing settings, and durability configuration. Results will be generated from actual runs; none will be estimated or fabricated.

## Development roadmap

| Phase | Deliverable | Status |
|---|---|---|
| 1 | Single-node indexing, Pebble persistence, tokenization, BM25, and search | Planned |
| 2 | Shard routing, gRPC contracts, parallel distributed search, and result merge | Planned |
| 3 | Primary/replica writes, acknowledgement rules, sequence tracking, and recovery | Planned |
| 4 | etcd membership, leases, shard terms, fencing, and failover | Planned |
| 5 | Redis caching, Prometheus metrics, structured logs, and Grafana dashboards | Planned |
| 6 | Integration and chaos tests, load generator, reproducible benchmarks | Planned |
| 7 | Docker Compose setup, CI, operations and architecture documentation | Planned |

## Repository status

The current repository contains the project overview and design plan only. There is no supported build, run, or deployment command yet. Setup instructions will be added when the first runnable phase lands, and each later phase will update the status table and document its actual guarantees and limitations.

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
