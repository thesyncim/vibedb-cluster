# vibedb-cluster

Distributed clustering, Raft replication, sharding, gateway routing, online schema rollouts, backup/PITR, and Kubernetes operator extracted from [VibeDB](https://github.com/thesyncim/vibedb).

## Status

Scaffold ready for `v0.1.0` Stage 4B cutover (aligned to `vibedb` `origin/main` `bff3e06ac`). Package extraction from `github.com/thesyncim/vibedb` runs via `extract_cluster.py`, after which the `github.com/thesyncim/vibedb` placeholder in `go.mod` is updated to the tagged core commit and `go mod tidy` is run.

## Scope

When extracted, this module owns:

- **Top-level packages (11):** `autosplit`, `clusterdriver`, `cmd/vibedb-gateway`, `cmd/vibedb-kube-qualify`, `cmd/vibedb-operator`, `cmd/vibedb-shard`, `distribution`, `gateway`, `shardcontrol`, `shardservice`, `shardservice/shardtest`
- **Internal runtime packages (65):** `buildgate`, `buildgate/manifestgen`, `clusterbackup`, `clusterbackupservice`, `clustercontrol`, `clusterrestore`, `clusterversion`, `colwire`, `controllerlease`, `distributedagg`, `distributedtxn`, `exchange`, `executionpin`, `frontenddrain`, `gatewayruntime`, `graphprobe`, `hotshard`, `kubeoperator`, `manifestwire`, `manifestwire/manifestgen`, `membershipgrant`, `migrationbudget`, `multiraft`, `nodecontrol`, `pgdump`, `pgwirecluster`, `pitr`, `promotionbatch`, `raftauthority`, `raftcore`, `raftmember`, `raftmodel`, `raftserve`, `raftservice`, `raftstore`, `raftstore/seglog`, `rafttransport`, `rangesplit`, `rebalance`, `rebalanceexec`, `replicaaction`, `replicacontrol`, `replicatedstate`, `replication`, `repldriver`, `repldriver/replapply`, `repldriver/replread`, `repldriver/replstore`, `repldriver/schemacat`, `repldriver/schemaddl`, `requestledger`, `restoreservice`, `routegate`, `scaling`, `schemachange`, `schemainstall`, `serviceauthz`, `servicemetrics`, `servicetls`, `shardcontrol`, `snapshottransfer`, `splitartifact`, `splitcapture`, `splitcontroller`, `topologyscheduler`
- **Optional test/bench/tool packages (6):** `internal/colwire/colwiretest`, `internal/raftsim`, `internal/rf3bench`, `internal/rf3bench/rf3cluster`, `internal/rf3testfixture`, `internal/histcheck`

Note: `resultformat`, `serviceerrors`, `systemkey`, and `telemetry` moved to `github.com/thesyncim/vibekit` (`v0.5.0+`), and `planner` moved to `github.com/thesyncim/vibedb-ext` (`v0.6.0+`). Single-node storage, SQL parsing/execution, MVCC transactions, `pgwire` core framing, and promoted `pkg/*` libraries (`dbimage`, `dbjob`, `filterterm`, `hlc`, `imageblock`, `rowkey`, `stmt`, `storeio`, `storeio/zerospan`, `tableaccess`) stay in `github.com/thesyncim/vibedb`.

## Requirements

- Go 1.27 or newer
- Pure Go (`CGO_ENABLED=0` for production/non-race/cross-builds; `CGO_ENABLED=1` only for `go test -race`)
- Standard Go build cache (`go env GOCACHE`)

## Development

```bash
export GOFMT="$(go env GOROOT)/bin/gofmt"
export GOMAXPROCS=2

test -z "$($GOFMT -l .)"
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=1 go test -race -count=1 ./...
CGO_ENABLED=0 GOEXPERIMENT=simd go test -count=1 ./...
```

See [docs/testing.md](docs/testing.md) for the full cross-build matrix and post-cutover verification steps.

## Documentation

- [Documentation Index](docs/README.md)
- [Architecture](docs/architecture.md)
- [Testing & Verification](docs/testing.md)
- [Workspace Guidance](AGENTS.md)

## License

MIT License. See [LICENSE](LICENSE). Third-party license notices carried from `github.com/thesyncim/vibedb` (for example `go.etcd.io/raft/v3` and `google.golang.org/protobuf`) should be preserved during extraction.
