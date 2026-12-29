package replstore

import (
	"github.com/thesyncim/vibedb-cluster/internal/replicatedstate"
	"github.com/thesyncim/vibedb-cluster/internal/requestledger"
)

// ScanOpenRequestHeads forwards one bounded page read of the open-request index.
func ScanOpenRequestHeads(
	scanner OpenRequestScanner,
	rangeIdentity requestledger.Digest,
	after requestledger.RequestKey,
	limit int,
	minimumApplied uint64,
) (replicatedstate.OpenRequestScanResult, error) {
	return scanner.ScanOpenRequestHeads(rangeIdentity, after, limit, minimumApplied)
}
