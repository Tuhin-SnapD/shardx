# Contributing to ShardX

ShardX is a small distributed system, so the useful contributions are usually about failure behaviour rather than features.

## Good first contributions

- A test that reproduces a failure mode from the reliability table in the README (replica down during a write, a gap in sequences, a stale leader after an election).
- A benchmark harness that produces reproducible numbers for single-node and distributed search, with the dataset and hardware recorded.
- Documentation corrections where the README claims behaviour the code does not have.

## Setup

```bash
go build ./...
go test ./...
go vet ./...
```

Console: `npm install`, then `SHARDX_API_ORIGIN=http://127.0.0.1:8080 npm run dev` with the coordinator and shard nodes running.

## Pull requests

- One concern per pull request. State the guarantee or behaviour that changes, and how you tested it.
- Add or update tests. `go test ./...` must pass; CI runs it with `go vet`.
- If you change replication, sequencing, fencing or recovery, update the reliability table in the README in the same pull request.
- Do not claim performance numbers without a committed, reproducible run.
- If you used an AI assistant, say so and verify its output. You are responsible for the change.

## Reporting bugs

Include: what you ran, the flags for each process, what you expected, what happened, and relevant logs. Cluster bugs are easiest to reproduce with the exact terminal commands you used.

## Code of conduct

Be direct and be kind. Critique the design, not the person.
