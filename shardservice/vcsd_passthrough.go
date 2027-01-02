package shardservice

import (
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-cluster/internal/colwire"
)

// EncodeSQLReadVCSDInto wraps one or more compressed VCSD columnar stripes into
// a standard ResponseRows wire frame carrying projected CWVC passthrough frames
// without shard-side decompression or re-encoding into CSB2/XCB2.
//
// len(names) must equal bits.OnesCount64(colMask). When vs is non-nil it is
// reused across stripes for 0 allocs/op warm once dst has capacity.
func EncodeSQLReadVCSDInto(
	dst []byte,
	names []string,
	vcsdStripes [][]byte,
	colMask uint64,
	limit int,
	vs *columnbatch.VerifiedStripe,
) ([]byte, int, error) {
	if len(names) != bits.OnesCount64(colMask) {
		return nil, 0, errRowArity
	}
	if len(vcsdStripes) > 0 && len(names) == 0 {
		return nil, 0, errRowArity
	}
	limit = min(limit, maxFrameBody+5)
	b, err := beginSQLRead(dst, names, limit)
	if err != nil {
		return nil, 0, err
	}
	if len(vcsdStripes) == 0 {
		b = append(b, emptyResult...)
		out, ferr := finishSQLRead(b, 0, nil, names, limit)
		return out, 0, ferr
	}
	var localVS columnbatch.VerifiedStripe
	if vs == nil {
		vs = &localVS
	}
	totalRows := 0
	for _, raw := range vcsdStripes {
		var aerr error
		b, aerr = colwire.AppendVCSDPassthrough(b, raw, colMask, vs)
		if aerr != nil {
			clear(b)
			return nil, 0, errBadResultRows
		}
		if len(b) > limit {
			clear(b)
			return nil, 0, errSQLReadFrameBound
		}
		totalRows += vs.Rows()
		if totalRows > maxRows {
			clear(b)
			return nil, 0, errSQLReadFrameBound
		}
	}
	out, ferr := finishSQLRead(b, totalRows, nil, names, limit)
	return out, totalRows, ferr
}

// VisitSQLReadVCSDFrames parses a ResponseRows frame emitted by
// EncodeSQLReadVCSDInto, validates its envelope and column header, verifies
// every CWVC frame (outer CRC32C trailer + inner VCSD directory and column
// CRC32Cs), and calls fn on each verified colwire.VCSDDecoder handle in order.
//
// Zero heap allocations warm when reusing dec. The decoder borrows frame bytes
// only for the duration of each fn invocation.
func VisitSQLReadVCSDFrames(
	frame []byte,
	dec *colwire.VCSDDecoder,
	fn func(dec *colwire.VCSDDecoder) error,
) (columns, rows int, err error) {
	if dec == nil || fn == nil || len(frame) < 8 || frame[0] != tagResponse {
		return 0, 0, errBadResultRows
	}
	bodyLen := binary.BigEndian.Uint32(frame[1:5])
	if uint64(bodyLen) != uint64(len(frame)-1) || frame[5] != wireVersion || ResponseKind(frame[6]) != ResponseRows {
		return 0, 0, errBadResultRows
	}
	d := deccur{b: frame[7:]}
	ncols := int(d.uvarint32())
	if d.bad() || ncols > maxColumns || ncols > len(d.b)/2 {
		return 0, 0, errBadResultRows
	}
	for range ncols {
		nameLen := d.uvarint32()
		if d.bad() || uint64(nameLen) > uint64(len(d.b)) {
			return 0, 0, errBadResultRows
		}
		d.b = d.b[nameLen:]
		_ = d.uvarint32()
		if d.bad() {
			return 0, 0, errBadResultRows
		}
	}
	rem := d.b
	if len(rem) >= len(emptyResult) && string(rem[:len(emptyResult)]) == emptyResult {
		rem = rem[len(emptyResult):]
		if len(rem) != 1 || rem[0] != 0 {
			return 0, 0, errBadResultRows
		}
		return ncols, 0, nil
	}
	if !colwire.IsVCSDPassthrough(rem) {
		return 0, 0, errBadResultRows
	}
	prevMaxRows := dec.MaxRows
	prevMaxBytes := dec.MaxBytes
	if prevMaxRows <= 0 {
		dec.MaxRows = maxRows
	}
	if prevMaxBytes <= 0 {
		dec.MaxBytes = resultDecodeBytes
	}
	defer func() {
		dec.MaxRows = prevMaxRows
		dec.MaxBytes = prevMaxBytes
		dec.Release()
	}()
	totalRows := 0
	for colwire.IsVCSDPassthrough(rem) {
		var derr error
		rem, derr = dec.Decode(rem)
		if derr != nil || dec.Columns() != ncols {
			return 0, 0, errBadResultRows
		}
		if uint64(dec.Rows()) > uint64(maxRows-totalRows) {
			return 0, 0, errBadResultRows
		}
		totalRows += dec.Rows()
		if ferr := fn(dec); ferr != nil {
			return 0, 0, ferr
		}
	}
	if len(rem) != 1 || rem[0] != 0 {
		return 0, 0, errBadResultRows
	}
	return ncols, totalRows, nil
}
