# Agent workspace guidance

All worktrees and agents in this repository use the standard Go build cache
reported by `go env GOCACHE`. Do not set a task-specific `GOCACHE`, and do not
create a build cache inside a worktree. When sandbox permissions prevent using
the standard cache, request the normal authorized escalation for the Go
command.

## Invariants

- **Pure Go, zero CGO:** Keep `CGO_ENABLED=0` across all builds, tests, and
  cross-compilation targets. Do not introduce cgo dependencies.
- **Zero-allocation hot paths:** Preserve existing buffer pooling, arena reuse,
  and allocation-free wire/routing/apply paths. Changes on hot paths must verify
  allocations with `go test -bench=... -benchmem`.
- **Formatting:** Format all Go files with `gofmt` (`gofmt -l .` must be empty).
- **Module boundary:** Depend on `github.com/thesyncim/vibedb` strictly through
  its root, non-internal library packages, and `pkg/*` packages. Never import
  `github.com/thesyncim/vibedb/internal/*`.
- **Commit identity:** Author commits as `Marcelo Pires <thesyncim@gmail.com>`.
- **Documentation:** Always keep documentation and Markdown files strictly in
  sync with the current live codebase; no changelogs, superseded specs,
  migration narratives, historical commentary, or filler. Update or remove
  stale docs in the same change, keep local Markdown links valid, and avoid
  network calls in doc checks.
