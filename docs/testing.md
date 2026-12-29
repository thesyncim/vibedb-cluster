# Testing & Verification

This document covers local verification, CI checks, and post-cutover validation for `github.com/thesyncim/vibedb-cluster`.

## Environment

- Go 1.27 or newer
- Pure Go (`CGO_ENABLED=0` for builds, non-race tests, and cross-builds; `CGO_ENABLED=1` only when running `go test -race`)
- Standard Go build cache reported by `go env GOCACHE` (do not override `GOCACHE`)
- `GOMAXPROCS=2` for local runs
- `GOFMT="$(go env GOROOT)/bin/gofmt"`

## Local Verification Commands

```bash
export GOFMT="$(go env GOROOT)/bin/gofmt"
export GOMAXPROCS=2

# Formatting
test -z "$($GOFMT -l .)"

# Static checks (pure Go, zero CGO)
CGO_ENABLED=0 go vet ./...

# Race tests (Go's race detector requires CGO_ENABLED=1)
CGO_ENABLED=1 go test -race -count=1 ./...

# SIMD experiment tests (pure Go, zero CGO)
CGO_ENABLED=0 GOEXPERIMENT=simd go test -count=1 ./...
```

For hot-path changes, include allocation benchmarks:

```bash
CGO_ENABLED=0 GOMAXPROCS=2 go test -run=^$ -bench=... -benchmem ./gateway ./shardservice ./distribution ./shardcontrol
```

## Cross-Compilation Matrix

Matches `.github/workflows/ci.yml`:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOEXPERIMENT=simd go build ./...
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build ./...
CGO_ENABLED=0 GOOS=linux GOARCH=386 go build ./...
CGO_ENABLED=0 GOOS=windows GOARCH=386 go build ./...
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ./...
```

## Post-Cutover Checklist (`v0.1.0`)

After running `extract_cluster.py`:

1. Replace the `github.com/thesyncim/vibedb` placeholder version in `go.mod` with the tagged core commit version.
2. Run `go mod tidy` and verify `go.sum` is committed cleanly.
3. Verify zero `github.com/thesyncim/vibedb/internal/*` imports and zero cgo files:
   ```bash
   ! go list -f '{{join .Imports "\n"}}{{"\n"}}{{join .TestImports "\n"}}{{"\n"}}{{join .XTestImports "\n"}}' ./... | grep -q '^github.com/thesyncim/vibedb/internal/'
   test -z "$(go list -f '{{if .CgoFiles}}{{.ImportPath}}{{end}}' ./...)"
   ```
4. Run the full formatting, `go vet`, `-race`, `GOEXPERIMENT=simd`, and cross-build matrix above.
5. Tag `v0.1.0` once CI passes cleanly.
