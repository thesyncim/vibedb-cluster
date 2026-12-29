# Architecture

`github.com/thesyncim/vibedb-cluster` is the standalone distributed clustering module extracted from `github.com/thesyncim/vibedb`. It builds on VibeDB's single-node engine and the `github.com/thesyncim/*` sibling modules while keeping a strict, zero-CGO Go module boundary.

## Module Boundary

### Allowed Dependencies

- **`github.com/thesyncim/vibedb`** — root module, non-internal library packages (such as `graph`, `pgwire`, `query`, `snapshot`, `sql`, `store`), and promoted `pkg/*` packages (`dbimage`, `dbjob`, `filterterm`, `hlc`, `imageblock`, `rowkey`, `stmt`, `storeio`, `storeio/zerospan`, `tableaccess`).
- **Sibling `thesyncim/*` modules** (versions aligned with `vibedb` `origin/main` `bff3e06ac`):
  - `vibecodec v0.8.0`
  - `vibedb-corpus v0.3.1`
  - `vibedb-ext v0.8.1` (includes `planner`)
  - `vibeexpr v0.3.0`
  - `vibegraph v0.4.0`
  - `vibejson v0.12.0`
  - `vibekit v0.8.0` (includes `resultformat`, `serviceerrors`, `systemkey`, `telemetry` moved in `v0.5.0`)
  - `vibemem v0.3.3`
  - `vibetin v0.4.0`
  - `vibevec v0.2.0`
- **External Go modules:** `go.etcd.io/raft/v3 v3.7.0`, `golang.org/x/sys v0.51.0`, `google.golang.org/protobuf v1.36.11`, `github.com/cespare/xxhash/v2 v2.3.0`, `github.com/pierrec/lz4/v4 v4.1.28`.

### Forbidden Dependencies

- Never import `github.com/thesyncim/vibedb/internal/*`.
- Never introduce CGO dependencies or cgo-backed packages (`CGO_ENABLED=0` across all builds, non-race tests, and cross-compilation targets).

## Package Layers

The layout matches `extract_cluster.py` (11 top-level packages, 65 `internal/*` entries, and 6 optional test/bench/tool packages).

### Binaries (`cmd/*`)

- `cmd/vibedb-gateway` — SQL gateway server binary
- `cmd/vibedb-shard` — replicated/static shard node binary
- `cmd/vibedb-operator` — Kubernetes operator binary
- `cmd/vibedb-kube-qualify` — Kubernetes qualification runner

### Public Library Packages

- `clusterdriver` — cluster and replication facade layered above `sql/driver`
- `gateway` — SQL routing, snapshot pinning, and replicated execution
- `shardservice`, `shardservice/shardtest` — static and replicated shard RPC endpoints and test helpers
- `autosplit` — hot-range tracking and split planning
- `distribution` — partitioning, bucket manifests, and destination placement
- `shardcontrol` — shard control protocol and journal

### Internal Runtime Packages (65 Entries)

| Layer | Packages (`internal/*`) |
| --- | --- |
| Consensus & Replication | `raftcore`, `raftservice`, `raftstore`, `raftstore/seglog`, `rafttransport`, `raftauthority`, `raftmember`, `raftmodel`, `raftserve`, `multiraft`, `replication`, `replicatedstate`, `repldriver`, `repldriver/replapply`, `repldriver/replread`, `repldriver/replstore`, `repldriver/schemacat`, `repldriver/schemaddl` |
| Distributed Execution & Wire | `distributedtxn`, `distributedagg`, `exchange`, `colwire`, `pgwirecluster`, `pgdump` |
| Sharding, Splits & Topology | `rangesplit`, `splitartifact`, `splitcapture`, `splitcontroller`, `hotshard`, `rebalance`, `rebalanceexec`, `scaling`, `topologyscheduler` |
| Gateway Runtime & Control | `gatewayruntime`, `frontenddrain`, `routegate`, `requestledger`, `executionpin`, `clustercontrol`, `clusterversion`, `controllerlease`, `membershipgrant`, `migrationbudget`, `promotionbatch`, `replicaaction`, `replicacontrol`, `nodecontrol`, `kubeoperator` |
| Backup, Restore & PITR | `clusterbackup`, `clusterbackupservice`, `clusterrestore`, `pitr`, `restoreservice`, `snapshottransfer` |
| Schema, Compatibility & Ops | `schemachange`, `schemainstall`, `graphprobe`, `buildgate`, `buildgate/manifestgen`, `manifestwire`, `manifestwire/manifestgen`, `serviceauthz`, `servicemetrics`, `servicetls` |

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

Audited against `vibedb` `origin/main` (`bff3e06ac`):

- **Protected scaffold files:** `README.md`, `AGENTS.md`, `LICENSE`, `go.mod`, `go.sum`, `.github/workflows/ci.yml`, and `docs/README.md` are skipped by `extract_cluster.py`. `docs/architecture.md` and `docs/testing.md` sit outside all copy roots.
- **Promoted core packages:** All 8 base roots plus `hlc` (`dbimage`, `dbjob`, `filterterm`, `hlc`, `imageblock`, `rowkey`, `stmt`, `storeio` including `storeio/zerospan`, and `tableaccess`) are already promoted to `github.com/thesyncim/vibedb/pkg/*`.
- **Moved to external modules:** `planner` moved to `github.com/thesyncim/vibedb-ext` (`v0.6.0+`); `resultformat`, `serviceerrors`, `systemkey`, and `telemetry` moved to `github.com/thesyncim/vibekit` (`v0.5.0+`).

## Runtime Invariants

- **Pure Go, zero CGO:** All builds, non-race tests, and cross-compilation targets run with `CGO_ENABLED=0` (only `go test -race` enables `CGO_ENABLED=1` for Go's race detector).
- **Zero-allocation hot paths:** Wire framing, routing, and Raft apply paths preserve buffer pooling and arena reuse. Hot-path changes are verified with `go test -bench=... -benchmem`.
