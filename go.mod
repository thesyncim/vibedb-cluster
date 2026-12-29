module github.com/thesyncim/vibedb-cluster

go 1.27

require (
	github.com/cespare/xxhash/v2 v2.3.0
	github.com/pierrec/lz4/v4 v4.1.28
	github.com/thesyncim/vibecodec v0.3.2
	// Replace with the tagged core commit produced by Stage 4B promote_pkg.py.
	github.com/thesyncim/vibedb v0.0.0-00010101000000-000000000000
	github.com/thesyncim/vibedb-ext v0.3.0
	github.com/thesyncim/vibeexpr v0.2.0
	github.com/thesyncim/vibegraph v0.2.0
	github.com/thesyncim/vibejson v0.11.1
	github.com/thesyncim/vibekit v0.3.1
	github.com/thesyncim/vibemem v0.2.0
	github.com/thesyncim/vibetin v0.1.0
	go.etcd.io/raft/v3 v3.7.0
	golang.org/x/sys v0.51.0
	google.golang.org/protobuf v1.36.11
)

require (
	github.com/thesyncim/vibedb-corpus v0.3.1 // indirect
	github.com/thesyncim/vibevec v0.2.0 // indirect
)
