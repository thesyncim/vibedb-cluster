package clusterdriver

import (
	"crypto/sha256"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb-cluster/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

const replicatedRelationDirectoryName = replapply.RelationDirectoryName

// replicatedAddedRelation is one directory entry. Every descriptor field is
// copied verbatim from the manifest record that added the relation and is
// never recomputed: the machine compares them exactly with the overlay.
type replicatedAddedRelation struct {
	Name             string                     `json:"name"`
	Storage          string                     `json:"storage"`
	IndexID          uint64                     `json:"index_id"`
	Incarnation      uint64                     `json:"incarnation"`
	LocatorCount     uint8                      `json:"locator_count"`
	Unique           bool                       `json:"unique,omitempty"`
	KeyEncoding      uint8                      `json:"key_encoding"`
	KeyArity         uint8                      `json:"key_arity"`
	TupleVersion     replapply.TupleVersion     `json:"tuple_version"`
	MapperVersion    replapply.MapperVersion    `json:"mapper_version"`
	BucketBits       uint8                      `json:"bucket_bits"`
	ValidationDigest [sha256.Size]byte          `json:"validation_digest"`
	Limits           ReplicatedShardStoreLimits `json:"limits"`
}

// replicatedOpenRelation is an added relation whose storage is open.
type replicatedOpenRelation struct {
	entry replicatedAddedRelation
	file  *os.File
	table *durable.Table
}

func (e replicatedAddedRelation) identity() ReplicatedShardRelationIdentity {
	return ReplicatedShardRelationIdentity{
		Kind: ReplicatedShardRelationGlobalIndex, Table: e.Name, Storage: e.Storage, Limits: e.Limits,
		IndexID: e.IndexID, Incarnation: e.Incarnation, LocatorCount: e.LocatorCount, Unique: e.Unique,
		KeyEncoding: ReplicatedRelationKeyEncoding(e.KeyEncoding), KeyArity: e.KeyArity,
		TupleVersion: e.TupleVersion, MapperVersion: e.MapperVersion, BucketBits: e.BucketBits,
	}
}

func (e replicatedAddedRelation) durableOptions() durable.Options {
	return toReplAddedRelation(e).DurableOptions()
}

func (r *replicatedOpenRelation) relationTable(slot uint16, placement replapply.KeyRange) replapply.RelationTable {
	return toReplOpenRelation(*r).RelationTable(slot, placement)
}

func replicatedRelationPath(dataDir, storage string) string {
	return filepath.Join(dataDir, storage+".vjc")
}

func readReplicatedRelationDirectory(dataDir string) ([]replicatedAddedRelation, error) {
	entries, err := replapply.ReadRelationDirectory(dataDir, ErrReplicatedApplyMismatch)
	if err != nil {
		return nil, err
	}
	return fromReplAddedRelations(entries), nil
}

// CreateRelation implements replapply.RelationStorage.
func (a *ReplicatedApply) CreateRelation(
	applied uint64, relation replapply.ManifestRelation,
) (replapply.TableTarget, error) {
	return replapply.CreateRelation(a.replRelationDirHost(), applied, relation)
}

func replicatedOpenRelationsLocked(core sqldriver.DriverStoreOps) ([]replicatedOpenRelation, error) {
	if core == nil {
		return nil, nil
	}
	slotRels, _ := core.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	reopened := core.ReplicatedRelations()
	if len(reopened) == 0 {
		return slotRels, nil
	}
	entries, err := readReplicatedRelationDirectory(core.DataDir())
	if err != nil {
		return nil, err
	}
	byName := make(map[string]replicatedAddedRelation, len(entries))
	for _, e := range entries {
		byName[e.Name] = e
	}
	merged := make([]replicatedOpenRelation, 0, len(reopened)+len(slotRels))
	seen := make(map[string]struct{}, len(reopened)+len(slotRels))
	for _, r := range reopened {
		entry, ok := byName[r.Name]
		if !ok {
			return nil, ErrReplicatedApplyMismatch
		}
		f, _ := r.File.(*os.File)
		merged = append(merged, replicatedOpenRelation{entry: entry, file: f, table: r.Table})
		seen[r.Name] = struct{}{}
	}
	for _, r := range slotRels {
		if _, dup := seen[r.entry.Name]; dup {
			continue
		}
		merged = append(merged, r)
	}
	return merged, nil
}

func replicatedBundleIdentityLocked(core sqldriver.DriverStoreOps, base ReplicatedShardStoreIdentity) ReplicatedShardStoreIdentity {
	relations, err := replicatedOpenRelationsLocked(core)
	if err != nil || len(relations) == 0 {
		return base
	}
	base = base.Clone()
	for i := range relations {
		relation := relations[i].entry.identity()
		relation.Relation = uint16(len(base.Relations) + 1)
		base.Relations = append(base.Relations, relation)
	}
	base.RelationCount = uint16(len(base.Relations))
	return base
}

func (a *ReplicatedApply) baseRelations() []ReplicatedShardRelationIdentity {
	if store := catalogGetReplicatedShardStore(a.database.Catalog()); store != nil {
		return store.Relations
	}
	return nil
}

var _ replapply.RelationStorage = (*ReplicatedApply)(nil)
