# Documentation

Documentation index for `github.com/thesyncim/vibedb-cluster`.

- [Project Overview](../README.md) — module scope, extraction status, and development commands
- [Architecture](architecture.md) — module boundary, package layers, and Stage 4B extraction layout
- [Testing & Verification](testing.md) — test matrix, cross-compilation targets, and post-cutover checks
- [Workspace Guidance](../AGENTS.md) — Go build cache, zero-CGO, zero-allocation, formatting, and boundary invariants

## Stage 4B Extraction Notes

1. `github.com/thesyncim/vibedb` promotes shared `internal/*` packages to `pkg/*`.
2. This repository receives the 10 top-level cluster packages and 65 cluster `internal/*` entries (63 present on `origin/main` `88c3c955f` plus 2 in-flight `repldriver` and `repldriver/schemaddl`), with optional test/bench/tool packages controlled by `--include-test-tools`. Imports are rewritten to target `github.com/thesyncim/vibedb/pkg/*` and `github.com/thesyncim/vibedb-cluster/...`.
3. The `github.com/thesyncim/vibedb` placeholder in `go.mod` is replaced with the tagged core commit version, followed by `go mod tidy` and `go.sum` generation.
4. Cluster design, operations, and workflow documentation migrated from `github.com/thesyncim/vibedb` should be indexed here after extraction.
