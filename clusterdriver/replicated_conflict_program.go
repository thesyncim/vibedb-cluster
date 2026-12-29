package clusterdriver

import (
	"github.com/thesyncim/vibedb-cluster/internal/repldriver/replstore"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const replicatedConflictDepthLimit = replstore.ConflictDepthLimit

func encodeConflictTemplate(action *sqlast.InsertConflictUpdate, parameterTypes []query.ParameterType) ([]byte, []int, error) {
	return replstore.EncodeConflictTemplate(action, parameterTypes, sqldriver.ValidJSONNumber)
}

func decodeConflictTemplate(template []byte) (*sqlast.InsertConflictUpdate, []query.ParameterType, error) {
	return replstore.DecodeConflictTemplate(template, sqldriver.ValidJSONNumber)
}
