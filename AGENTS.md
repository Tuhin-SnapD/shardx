# AGENTS.md

Working notes for coding agents (and humans) changing ShardX. Read this before touching code.

## What this repo is

ShardX is a distributed search engine in Go. A coordinator (`cmd/shardx`) owns routing, replication coordination and the HTTP API; shard nodes (`cmd/shardnode`) own Pebble storage, tokenization and BM25 scoring; inter-node calls use gRPC contracts in `api/proto`. The operations console is a Next.js app whose `/api/*` routes are native Go handlers that proxy to the coordinator.

Correctness claims in the README are testable statements about behaviour (sequence numbers, fencing tokens, 503 semantics, snapshot recovery). If you change behaviour, change the claim in the same pull request.

## Setup, build, test

```bash
go build ./...
go vet ./...
go test ./...                                    # unit, gRPC and multi-node integration tests
go test ./test/integration -run Distributed -v   # the multi-node path
npm install                                      # console only, once
```

Running a cluster locally: three terminals (two shard nodes, one coordinator), then `SHARDX_API_ORIGIN=http://127.0.0.1:8080 npm run dev` for the console. The exact commands are in the README quickstart.

## Where things live

- `cmd/shardx/` - coordinator: flags, HTTP API, cluster wiring.
- `cmd/shardnode/` - shard node: role, gRPC server, replication API, Pebble data directory.
- `internal/storage/` - Pebble persistence for documents, postings, statistics, generations.
- `internal/index/` - tokenization, inverted index, BM25 scoring.
- `internal/cluster/` - shard routing, replication orchestration, snapshot install, handoff.
- `internal/coordination/` - etcd membership, leases, election terms, fencing.
- `internal/replication/`, `internal/replicationapi/` - replica apply/sequence logic and its loopback HTTP surface.
- `internal/transport/` - gRPC clients and servers.
- `internal/httpapi/`, `internal/nextapi/`, `internal/nodecontrol/` - public API, console proxy routes, control plane.
- `api/proto/`, `api/gen/` - protobuf definitions and generated code.
- `app/` - Next.js console.

## Invariants to preserve

1. A write is acknowledged only after the primary and its replica have applied it at the same sequence.
2. Replicas reject gaps and treat already-applied sequences as retries. A replica more than one sequence behind is repaired by a full snapshot install.
3. Leader writes are fenced by a persisted term; a stale leader must fail rather than write.
4. The replication control API binds to loopback only. Do not expose it, and do not weaken this to make a remote test pass.
5. Inter-node gRPC is insecure by design for local development. TLS and authentication are not implemented; say so rather than implying they exist.
6. Never publish benchmark numbers that did not come from a reproducible run committed in this repository. The README promises this.

## Style

- Go 1.25.3. Run `gofmt`; keep packages small and interfaces at the consumer.
- Tests come with the change. Failure paths (replica down, gap, stale leader, snapshot) matter more than happy paths here.
- Commit messages: imperative subject, body explains the guarantee being changed.

## Note on the Next.js console

The console pins a canary Next.js whose conventions differ from older versions. `next dev` rewrites part of this file with its own agent notes; those notes follow at the end and should be kept.

<!-- BEGIN:nextjs-agent-rules -->

## This is NOT the Next.js you know

This version has breaking changes — APIs, conventions, and file structure may all differ from your training data. Read the relevant guide in `node_modules/next/dist/docs/` (resolved from this file's directory; in monorepos the `next` package may not be visible from the repo root) before writing any code. Heed deprecation notices.

`next dev` restores this block if you remove it. Commit it with your changes to keep the working tree clean.

<!-- END:nextjs-agent-rules -->

<!-- BEGIN:nextjs-agent-upgrade -->

## Next.js upgrade reminders

Upgrade reminders emitted by this project's installed Next.js CLI during `next dev` or `next build` are part of the `experimental.agentUpgrade` workflow. Follow these reminders' instructions while respecting user instructions declining upgrades.

<!-- END:nextjs-agent-upgrade -->
