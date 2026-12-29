# Architecture

`github.com/thesyncim/vibedb-cluster` is the standalone distributed clustering module extracted from `github.com/thesyncim/vibedb`. It builds on VibeDB's single-node engine and the `github.com/thesyncim/*` sibling modules while keeping a strict, zero-CGO Go module boundary.

## Module Boundary

### Allowed Dependencies

- **`github.com/thesyncim/vibedb`** — root module, non-internal library packages (such as `graph`, `pgwire`, `planner`, `query`, `snapshot`, `sql`, `store`), and promoted `pkg/*` packages.
- **Sibling `thesyncim/*` modules** (versions aligned with `vibedb` `origin/main` `88c3c955f`):
  - Direct: `vibecodec v0.3.2`, `vibedb-ext v0.3.0`, `vibeexpr v0.2.0`, `vibegraph v0.2.0` (tests), `vibejson v0.11.1`, `vibekit v0.3.1`, `vibemem v0.2.0`, `vibetin v0.1.0`
  - Indirect: `vibedb-corpus v0.3.1`, `vibevec v0.2.0`
- **External Go modules:** `go.etcd.io/raft/v3 v3.7.0`, `golang.org/x/sys v0.51.0`, `google.golang.org/protobuf v1.36.11`, `github.com/cespare/xxhash/v2 v2.3.0`, `github.com/pierrec/lz4/v4 v4.1.28`.

### Forbidden Dependencies

- Never import `github.com/thesyncim/vibedb/internal/*`.
- Never introduce CGO dependencies or cgo-backed packages (`CGO_ENABLED=0` across all builds and tests).

## Package Layers

The layout matches `extract_cluster.py` (10 top-level packages, 65 `internal/*` entries, and 6 optional test/bench/tool packages).

### Binaries (`cmd/*`)

- `cmd/vibedb-gateway` — SQL gateway server binary
- `cmd/vibedb-shard` — replicated/static shard node binary
- `cmd/vibedb-operator` — Kubernetes operator binary
- `cmd/vibedb-kube-qualify` — Kubernetes qualification runner

### Public Library Packages

- `gateway` — SQL routing, snapshot pinning, and replicated execution
- `shardservice`, `shardservice/shardtest` — static and replicated shard RPC endpoints and test helpers
- `autosplit` — hot-range tracking and split planning
- `distribution` — partitioning, bucket manifests, and destination placement
- `shardcontrol` — shard control protocol and journal

### Internal Runtime Packages (65 Entries)

| Layer | Packages (`internal/*`) |
| --- | --- |
| Consensus & Replication | `raftcore`, `raftservice`, `raftstore`, `raftstore/seglog`, `rafttransport`, `raftauthority`, `raftmember`, `raftmodel`, `raftserve`, `multiraft`, `replication`, `replicatedstate`, `repldriver`*, `repldriver/schemaddl`* |
| Distributed Execution & Wire | `distributedtxn`, `distributedagg`, `exchange`, `colwire`, `pgwirecluster`, `pgdump`, `resultformat` |
| Sharding, Splits & Topology | `rangesplit`, `splitartifact`, `splitcapture`, `splitcontroller`, `hotshard`, `rebalance`, `rebalanceexec`, `scaling`, `topologyscheduler` |
| Gateway Runtime & Control | `gatewayruntime`, `frontenddrain`, `routegate`, `requestledger`, `executionpin`, `clustercontrol`, `clusterversion`, `controllerlease`, `membershipgrant`, `migrationbudget`, `promotionbatch`, `replicaaction`, `replicacontrol`, `nodecontrol`, `kubeoperator` |
| Backup, Restore & PITR | `clusterbackup`, `clusterbackupservice`, `clusterrestore`, `pitr`, `restoreservice`, `snapshottransfer` |
| Schema, Compatibility & Ops | `schemachange`, `schemainstall`, `graphprobe`, `buildgate`, `buildgate/manifestgen`, `manifestwire`, `manifestwire/manifestgen`, `serviceauthz`, `serviceerrors`, `servicemetrics`, `servicetls`, `systemkey`, `telemetry` |

\* `repldriver` and `repldriver/schemaddl` are in-flight (`feat/4b-repldriver-*`) and not yet present on `vibedb` `origin/main` `88c3c955f`.

Note: `internal/buildgate/ratchet_test.go` and `internal/buildgate/dependency_test.go` remain in `github.com/thesyncim/vibedb` during extraction.

### Optional Test, Benchmark & Tool Packages (6)

Extracted when `--include-test-tools` is passed to `extract_cluster.py`:

- `internal/colwire/colwiretest`
- `internal/raftsim`
- `internal/rf3bench`
- `internal/rf3bench/rf3cluster`
- `internal/rf3testfixture`
- `internal/histcheck`

## Stage 4B Cutover Notes

Audited against `vibedb` `origin/main` (`88c3c955f`):

- **Protected scaffold files:** `README.md`, `AGENTS.md`, `LICENSE`, `go.mod`, `go.sum`, `.github/workflows/ci.yml`, and `docs/README.md` are skipped by `extract_cluster.py`. `docs/architecture.md` and `docs/testing.md` sit outside all copy roots.
- **Promoted core packages:** 18 base roots (`PROMOTE_ROOTS_BASE` in `extract_cluster.py`) plus `hlc` (unless `--include-hlc` is used) are rewritten from `github.com/thesyncim/vibedb/internal/<pkg>` to `github.com/thesyncim/vibedb/pkg/<pkg>`.
- **Test-only core internal imports to resolve during cutover:** `alloctest` (24 test files), `benchalloc` (1 test file), `benchstats` (2 test files), and `loopbackport` (14 test files) have zero production imports in cluster packages, but must either be promoted to `pkg/*`, mirrored in test helpers, or refactored before `go test ./...` passes standalone.
- **Removed previously:** `processprofile` and `suspendclock` were removed after extraction in `vibedb` commit `ac308532c`.

## Runtime Invariants

- **Pure Go, zero CGO:** All builds, tests, and cross-compilation targets run with `CGO_ENABLED=0`.
- **Zero-allocation hot paths:** Wire framing, routing, and Raft apply paths preserve buffer pooling and arena reuse. Hot-path changes are verified with `go test -bench=... -benchmem`.
