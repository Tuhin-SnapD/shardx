# ShardX

ShardX is a Go-based distributed search engine project focused on sharding, replicated indexing, fault tolerance, and measurable search performance.

## Proposed architecture

- A coordinator exposes the client API, routes indexing requests, fans search queries out to shards, and merges ranked results.
- Shard nodes store inverted indexes in Pebble and communicate over gRPC using Protocol Buffers.
- etcd coordinates membership, shard assignments, leases, and primary terms. Writes use a primary-led replication protocol with explicit acknowledgement semantics and fencing.
- Redis provides generation-aware query caching. Prometheus and Grafana provide metrics and dashboards.
- Docker Compose supports reproducible local development.

Documents are assigned to a configurable, initially fixed set of logical shards using a stable hash. Queries search the required shards in parallel and merge their results using BM25 with a defined global statistics snapshot.

## Development status

This repository is at the design and planning stage. Implementation is planned in phases: single-node indexing and search; sharding and distributed queries; replication and recovery; etcd-based failover; caching and observability; then chaos testing, benchmarks, and local deployment.

No benchmark results are claimed until they are produced by reproducible executions.
