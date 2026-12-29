package raftservice_test

import (
	"github.com/thesyncim/vibedb-cluster/clusterdriver"
	"github.com/thesyncim/vibedb-cluster/internal/raftservice"
)

// Keep shipped SQL-backed sources wired to every coordinator recovery read.
// Missing optional interfaces otherwise appear as stale-fence wire refusals.
var (
	_ raftservice.TransactionRecoverySource = (*clusterdriver.ReplicatedApply)(nil)
	_ raftservice.RequestLedgerSource       = (*clusterdriver.ReplicatedApply)(nil)
	_ raftservice.ExecutionPinSource        = (*clusterdriver.ReplicatedApply)(nil)
	_ raftservice.RouteGateSource           = (*clusterdriver.ReplicatedApply)(nil)
)
