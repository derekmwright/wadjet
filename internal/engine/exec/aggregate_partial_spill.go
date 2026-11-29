// SPDX-License-Identifier: MIT

package exec

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/engine/diskio"
	"github.com/derekmwright/wadjet/internal/engine/exec/kernel"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

// HashAggregate spills sorted group keys plus accumulators; Finalize k-way merges
// runs and combines equal keys. See the design for the little-endian WAGS format.
// Every run must use the drain cursor's appendSerializedKey/appendKeyValue encoding,
// not appendColumnValue's different in-memory hash format. Sort/merge by those keys,
// which must distinguish unequal groups and serialize comparator-equal values alike.
// Group VALUES have separate encodings: merge keys irreversibly fold NaNs/-0 and
// re-key CIDR. Flat values use tagged scalars; ARRAY/ROW/MAP/VECTOR use the lossless
// partialTagContainer tree in aggregate_container_key.go (#566, #576).
// See docs/internals/aggregate-partial-spill-format.md for the design.

// Bumped to \x02 when the INT64 SUM carrier gained its overflow byte: a run
// written without it and read with it would shift every field after the first
// integer sum. Runs never outlive the query that wrote them, so the bump is a
// guard against a mixed build tree rather than a compatibility promise.
const partialSpillMagic = "WAGS\x02"

const (
	partialRowMarker byte = 0x01
	partialEndMarker byte = 0x00
)

// Reuse the type tags used by the legacy raw-row spill for display values.
// These match memory.spillTag* but we re-declare here to avoid an import
// cycle through the exec package's spill helpers.
const (
	partialTagNull      byte = 0
	partialTagBoolFalse byte = 1
	partialTagBoolTrue  byte = 2
	partialTagInt64     byte = 3
	partialTagFloat64   byte = 4
	partialTagString    byte = 5
	partialTagInt32     byte = 6
	partialTagFloat32   byte = 7
	partialTagBytes     byte = 8
	partialTagInt128    byte = 9
	// partialTagContainer is this format's own — the raw-row spill has no
	// counterpart, because it never had to carry an ARRAY, ROW, MAP or
	// VECTOR group key back out. Its payload is
	// appendContainerKeyValue's tagged tree
	// (aggregate_container_key.go), length-prefixed like a string.
	partialTagContainer byte = 10
)

// ContainerKeyDrainWrites counts container group-key values written into a
// partial-state run — one per group per drain, across spills AND the
// morsel-parallel clone handoff, which use the same run format.
//
// It is exported because a gate at the SQL layer cannot otherwise tell a
// query that exercised this path from one that never left memory. The first
// version of the 1 KiB-budget gate compared a budgeted answer with an
// unbudgeted one for all four container types and was VACUOUS for three of
// them: only VECTOR ever reached a drain, so ARRAY/ROW/MAP compared two
// in-memory runs to each other and would have passed with this whole file
// deleted. A gate that cannot say whether it engaged is not a gate.
var ContainerKeyDrainWrites atomic.Int64

// partialSpillSeq is a per-process counter for unique partial-spill filenames.
// Distinct from spillFileSeq (raw-row spills) so the filenames are easy to
// distinguish in /tmp listings during debugging.
var partialSpillSeq atomic.Int64

// partialAggSpec captures the static, per-aggregate metadata needed to encode
// and decode an Accumulator in a partial-spill file. The (Func, IsFloat,
// IsDecimal) tuple determines which Accumulator fields are populated by the
// SoA flat-arrays path; emitAcc/readAcc only encode/decode those fields, which
// keeps the on-disk size proportional to the aggregate's actual state.
type partialAggSpec struct {
	Func      AggFunc
	IsFloat   bool
	IsDecimal bool
	// IsReal narrows IsFloat to float4's width, which is what PostgreSQL's
	// sum(real) accumulates in (#950). It rides the header's existing IsFloat
	// BYTE as the value 2 rather than a field of its own, so the per-agg
	// record keeps its ten bytes and the offset arithmetic in Close is
	// unchanged.
	IsReal   bool
	DecScale int32
}

// partialGroupCol is one GROUP BY column in the spill header — name + type so
// the reader can decode display values without recomputing types from a batch.
type partialGroupCol struct {
	Name string
	Type parquet.TypeID
}

// partialSpillHeader is the deserialized header — used by both writer and
// reader. The on-disk layout is the variable byte sequence above; this struct
// is the in-memory shape after parsing.
type partialSpillHeader struct {
	GroupCols []partialGroupCol
	Aggs      []partialAggSpec
	NumGroups uint32
}

// partialGroup is one decoded group emitted by the reader and consumed by the
// k-way merger. SortKey drives merge ordering; KeyVals carry display values
// for the eventual Next() output; Accs are the aggregate state to merge.
type partialGroup struct {
	SortKey []byte
	KeyVals []partialKeyValue
	Accs    []kernel.Accumulator
}

// partialKeyValue carries one typed group-by display value without `any`
// boxing. Tag drives which typed field is valid (matches the partialTag*
// constants the on-disk format uses, so writer / reader can dispatch on
// the same byte). At SF100 Q17 (20M groups × ~2 group cols) the prior
// `any` representation cost ~640 MB of transient box allocations per
// drain task; the unboxed struct cuts that to zero.
type partialKeyValue struct {
	Tag   byte         // one of partialTag* (partialTagNull means null)
	I64   int64        // bool / int32 / int64 / timestamp / ipv4 / mac / duration / port / protocol / date
	F64   float64      // float32 / float64
	Bytes []byte       // string / bytes / ipv6 / cidr / uuid (header may alias backing buffer); a container's encoded tree under partialTagContainer
	Dec   batch.Int128 // decimal
}

// IsNull reports whether the value is the null sentinel.
func (kv *partialKeyValue) IsNull() bool { return kv.Tag == partialTagNull }

// partialSpillWriter writes a single partial-state run to a file. Caller
// builds groups in memory, sorts them by SortKey, then calls Write per group
// followed by Close.
type partialSpillWriter struct {
	f       *os.File
	fl      *diskio.Flusher
	w       *bufio.Writer
	header  partialSpillHeader
	count   uint32
	scratch [16]byte
}

func newPartialSpillWriter(dir string, header partialSpillHeader) (*partialSpillWriter, string, error) {
	id := partialSpillSeq.Add(1)
	path := filepath.Join(dir, fmt.Sprintf("agg-spill-%d.%d.bin", os.Getpid(), id))
	f, err := os.Create(path)
	if err != nil {
		return nil, "", fmt.Errorf("creating partial-spill file: %w", err)
	}
	wf, fl := diskio.NewWriter(f, diskio.Spill)
	psw := &partialSpillWriter{
		f:      f,
		fl:     fl,
		w:      bufio.NewWriterSize(wf, 64*1024),
		header: header,
	}
	if err := psw.writeHeader(); err != nil {
		f.Close()
		os.Remove(path)
		return nil, "", err
	}
	return psw, path, nil
}

func (w *partialSpillWriter) writeHeader() error {
	if _, err := w.w.WriteString(partialSpillMagic); err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(w.scratch[:4], uint32(len(w.header.GroupCols)))
	if _, err := w.w.Write(w.scratch[:4]); err != nil {
		return err
	}
	for _, gc := range w.header.GroupCols {
		binary.LittleEndian.PutUint16(w.scratch[:2], uint16(len(gc.Name)))
		if _, err := w.w.Write(w.scratch[:2]); err != nil {
			return err
		}
		if _, err := w.w.WriteString(gc.Name); err != nil {
			return err
		}
		binary.LittleEndian.PutUint16(w.scratch[:2], uint16(gc.Type))
		if _, err := w.w.Write(w.scratch[:2]); err != nil {
			return err
		}
	}
	binary.LittleEndian.PutUint32(w.scratch[:4], uint32(len(w.header.Aggs)))
	if _, err := w.w.Write(w.scratch[:4]); err != nil {
		return err
	}
	for _, a := range w.header.Aggs {
		binary.LittleEndian.PutUint32(w.scratch[:4], uint32(a.Func))
		if _, err := w.w.Write(w.scratch[:4]); err != nil {
			return err
		}
		switch {
		case a.IsReal:
			w.scratch[0] = 2
		case a.IsFloat:
			w.scratch[0] = 1
		default:
			w.scratch[0] = 0
		}
		if a.IsDecimal {
			w.scratch[1] = 1
		} else {
			w.scratch[1] = 0
		}
		binary.LittleEndian.PutUint32(w.scratch[2:6], uint32(a.DecScale))
		if _, err := w.w.Write(w.scratch[:6]); err != nil {
			return err
		}
	}
	// numGroups placeholder — patched in Close once we know the count.
	binary.LittleEndian.PutUint32(w.scratch[:4], 0)
	if _, err := w.w.Write(w.scratch[:4]); err != nil {
		return err
	}
	return nil
}

// Write serializes one group. Caller is responsible for SortKey ordering —
// this writer does not re-sort.
func (w *partialSpillWriter) Write(g partialGroup) error {
	if err := w.w.WriteByte(partialRowMarker); err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(w.scratch[:4], uint32(len(g.SortKey)))
	if _, err := w.w.Write(w.scratch[:4]); err != nil {
		return err
	}
	if _, err := w.w.Write(g.SortKey); err != nil {
		return err
	}
	for i, gc := range w.header.GroupCols {
		var kv partialKeyValue
		if i < len(g.KeyVals) {
			kv = g.KeyVals[i]
		} else {
			kv.Tag = partialTagNull
		}
		if err := writeKeyValue(w.w, w.scratch[:], &kv, gc.Type); err != nil {
			return err
		}
	}
	for i, spec := range w.header.Aggs {
		if err := emitAcc(w.w, w.scratch[:], spec, &g.Accs[i]); err != nil {
			return err
		}
	}
	w.count++
	return nil
}

// Close flushes the writer, patches the numGroups header field, and closes
// the file. Returns the on-disk size (used for telemetry).
func (w *partialSpillWriter) Close() (int64, error) {
	if err := w.w.WriteByte(partialEndMarker); err != nil {
		w.f.Close()
		return 0, err
	}
	if err := w.w.Flush(); err != nil {
		w.f.Close()
		return 0, err
	}
	// Patch numGroups: locate the offset by re-walking the header layout.
	// Header bytes:
	//   magic (5) + numGroupCols (4) + per-col(name-len(2)+name+type(2)) + numAggs(4) + per-agg(10) + numGroups(4)
	// We compute the offset analytically rather than seeking to a remembered
	// position, so any header refactor produces a deterministic offset.
	offset := int64(len(partialSpillMagic) + 4)
	for _, gc := range w.header.GroupCols {
		offset += int64(2 + len(gc.Name) + 2)
	}
	offset += 4
	offset += int64(len(w.header.Aggs)) * 10
	binary.LittleEndian.PutUint32(w.scratch[:4], w.count)
	if _, err := w.f.WriteAt(w.scratch[:4], offset); err != nil {
		w.f.Close()
		return 0, err
	}
	w.fl.Finish()
	size, _ := w.f.Seek(0, io.SeekEnd)
	if err := w.f.Close(); err != nil {
		return size, err
	}
	return size, nil
}

// emitAcc writes only the accumulator fields used by this aggregate's func +
// type combo. The reader uses the matching readAcc to deserialize.
//
// scratch must be a slice of at least 16 bytes whose backing storage is
// already heap-allocated (typical: w.scratch[:] from partialSpillWriter).
// The helpers passed `scratch` use it instead of a stack-local [N]byte
// because bufio.Writer.Write triggers an io.Writer interface call on its
// slow path, forcing the compiler to assume any []byte parameter could
// escape; threading scratch through avoids the per-call heap allocation
// the local-array path would incur.
func emitAcc(w *bufio.Writer, scratch []byte, spec partialAggSpec, a *kernel.Accumulator) error {
	switch spec.Func {
	case AggSum, AggAvg:
		if err := writeInt64(w, scratch, a.Count); err != nil {
			return err
		}
		switch {
		case spec.IsDecimal:
			// The overflow flag rides with the value: a wrapped sum that
			// spills and comes back must still fail the query, not answer
			// with the wrapped total (#455).
			if err := writeBool(w, a.DecOverflow); err != nil {
				return err
			}
			return writeInt128(w, scratch, a.SumDec)
		case spec.IsFloat:
			// The float carrier's range flag rides with its value for the
			// reason the integer and DECIMAL ones do: a partial whose total
			// left the type and then spilled came back holding an infinity
			// with nothing that said so (#1082).
			if err := writeBool(w, a.FloatOverflow); err != nil {
				return err
			}
			return writeFloat64(w, scratch, a.SumF64)
		default:
			// The INT64 carrier's wrap flag rides with its value for the same
			// reason the DECIMAL one does. Without it a drained partial came
			// back holding the wrapped total and nothing that said so, and
			// `SELECT g, SUM(-b) … GROUP BY g` answered the wrapped digits on
			// the budgeted arm while the in-memory arm refused (review round 2
			// F4) — the arm exists to catch exactly that.
			if err := writeBool(w, a.IntOverflow); err != nil {
				return err
			}
			return writeInt64(w, scratch, a.SumI64)
		}
	case AggCount:
		return writeInt64(w, scratch, a.Count)
	case AggMin:
		if err := writeBool(w, a.HasMin); err != nil {
			return err
		}
		if !a.HasMin {
			return nil
		}
		switch {
		case spec.IsDecimal:
			return writeInt128(w, scratch, a.MinDec)
		case spec.IsFloat:
			return writeFloat64(w, scratch, a.MinF64)
		default:
			return writeInt64(w, scratch, a.MinI64)
		}
	case AggMax:
		if err := writeBool(w, a.HasMax); err != nil {
			return err
		}
		if !a.HasMax {
			return nil
		}
		switch {
		case spec.IsDecimal:
			return writeInt128(w, scratch, a.MaxDec)
		case spec.IsFloat:
			return writeFloat64(w, scratch, a.MaxF64)
		default:
			return writeInt64(w, scratch, a.MaxI64)
		}
	default:
		return fmt.Errorf("partial spill: unsupported agg func %v", spec.Func)
	}
}

func readAcc(r *bufio.Reader, scratch []byte, spec partialAggSpec, a *kernel.Accumulator) error {
	a.IsFloat = spec.IsFloat
	a.RealSum = spec.IsReal
	a.IsDecimal = spec.IsDecimal
	a.DecScale = int(spec.DecScale)
	switch spec.Func {
	case AggSum, AggAvg:
		c, err := readInt64(r, scratch)
		if err != nil {
			return err
		}
		a.Count = c
		switch {
		case spec.IsDecimal:
			of, err := readBool(r)
			if err != nil {
				return err
			}
			a.DecOverflow = of
			v, err := readInt128(r, scratch)
			if err != nil {
				return err
			}
			a.SumDec = v
		case spec.IsFloat:
			of, err := readBool(r)
			if err != nil {
				return err
			}
			a.FloatOverflow = of
			v, err := readFloat64(r, scratch)
			if err != nil {
				return err
			}
			a.SumF64 = v
		default:
			of, err := readBool(r)
			if err != nil {
				return err
			}
			a.IntOverflow = of
			v, err := readInt64(r, scratch)
			if err != nil {
				return err
			}
			a.SumI64 = v
		}
		return nil
	case AggCount:
		c, err := readInt64(r, scratch)
		if err != nil {
			return err
		}
		a.Count = c
		return nil
	case AggMin:
		hm, err := readBool(r)
		if err != nil {
			return err
		}
		a.HasMin = hm
		if !hm {
			return nil
		}
		switch {
		case spec.IsDecimal:
			v, err := readInt128(r, scratch)
			if err != nil {
				return err
			}
			a.MinDec = v
		case spec.IsFloat:
			v, err := readFloat64(r, scratch)
			if err != nil {
				return err
			}
			a.MinF64 = v
		default:
			v, err := readInt64(r, scratch)
			if err != nil {
				return err
			}
			a.MinI64 = v
		}
		return nil
	case AggMax:
		hm, err := readBool(r)
		if err != nil {
			return err
		}
		a.HasMax = hm
		if !hm {
			return nil
		}
		switch {
		case spec.IsDecimal:
			v, err := readInt128(r, scratch)
			if err != nil {
				return err
			}
			a.MaxDec = v
		case spec.IsFloat:
			v, err := readFloat64(r, scratch)
			if err != nil {
				return err
			}
			a.MaxF64 = v
		default:
			v, err := readInt64(r, scratch)
			if err != nil {
				return err
			}
			a.MaxI64 = v
		}
		return nil
	default:
		return fmt.Errorf("partial spill: unsupported agg func %v", spec.Func)
	}
}

// writeKeyValue writes a typed display value for a group-by column. The type
// is taken from kv.Tag, which mirrors the on-disk tag bytes; output is
// byte-identical to the prior `any`-dispatch path.
//
// scratch must be a slice of at least 16 bytes whose backing storage is
// already heap-allocated (typical: w.scratch[:] from partialSpillWriter).
// See emitAcc for why threading scratch avoids the per-call alloc that a
// stack-local [16]byte would incur via bufio.Writer.Write's escape.
func writeKeyValue(w *bufio.Writer, scratch []byte, kv *partialKeyValue, _ parquet.TypeID) error {
	switch kv.Tag {
	case partialTagNull:
		return w.WriteByte(partialTagNull)
	case partialTagBoolTrue, partialTagBoolFalse:
		// I64 carries the boolean truth value; tag itself encodes it on disk.
		return w.WriteByte(kv.Tag)
	case partialTagInt64:
		if err := w.WriteByte(partialTagInt64); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(scratch[:8], uint64(kv.I64))
		_, err := w.Write(scratch[:8])
		return err
	case partialTagInt32:
		if err := w.WriteByte(partialTagInt32); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(scratch[:4], uint32(int32(kv.I64)))
		_, err := w.Write(scratch[:4])
		return err
	case partialTagFloat64:
		if err := w.WriteByte(partialTagFloat64); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(scratch[:8], math.Float64bits(kv.F64))
		_, err := w.Write(scratch[:8])
		return err
	case partialTagFloat32:
		if err := w.WriteByte(partialTagFloat32); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(scratch[:4], math.Float32bits(float32(kv.F64)))
		_, err := w.Write(scratch[:4])
		return err
	case partialTagString:
		if err := w.WriteByte(partialTagString); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(scratch[:4], uint32(len(kv.Bytes)))
		if _, err := w.Write(scratch[:4]); err != nil {
			return err
		}
		_, err := w.Write(kv.Bytes)
		return err
	case partialTagBytes, partialTagContainer:
		if err := w.WriteByte(kv.Tag); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(scratch[:4], uint32(len(kv.Bytes)))
		if _, err := w.Write(scratch[:4]); err != nil {
			return err
		}
		_, err := w.Write(kv.Bytes)
		return err
	case partialTagInt128:
		if err := w.WriteByte(partialTagInt128); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(scratch[:8], uint64(kv.Dec.Hi))
		binary.LittleEndian.PutUint64(scratch[8:16], kv.Dec.Lo)
		_, err := w.Write(scratch[:16])
		return err
	default:
		return fmt.Errorf("partial spill: unknown kv tag %d", kv.Tag)
	}
}

// setPartialKeyFromAny populates dst with the typed contents of v. Used by
// fallback paths (cursor's AoS branch, MergeSink-migrated state) where the
// canonical KeyVals storage is `[]any` from the consume-time generic path.
// At those call sites, the boxing already happened during consume — we just
// unbox once into the typed slot.
func setPartialKeyFromAny(dst *partialKeyValue, v any) {
	dst.Bytes = nil
	dst.Dec = batch.Int128{}
	dst.I64 = 0
	dst.F64 = 0
	if v == nil {
		dst.Tag = partialTagNull
		return
	}
	switch tv := v.(type) {
	case bool:
		if tv {
			dst.Tag = partialTagBoolTrue
		} else {
			dst.Tag = partialTagBoolFalse
		}
	case int64:
		dst.Tag = partialTagInt64
		dst.I64 = tv
	case int:
		dst.Tag = partialTagInt64
		dst.I64 = int64(tv)
	case int32:
		dst.Tag = partialTagInt32
		dst.I64 = int64(tv)
	case float64:
		dst.Tag = partialTagFloat64
		dst.F64 = tv
	case float32:
		dst.Tag = partialTagFloat32
		dst.F64 = float64(tv)
	case string:
		dst.Tag = partialTagString
		// Aliasing tv's underlying bytes via unsafe is risky; the consume
		// path produces strings whose lifetime exceeds the cursor's, so a
		// view-by-byte conversion is acceptable. The merger copies Bytes
		// when extracting the head into output columns anyway.
		dst.Bytes = []byte(tv)
	case []byte:
		dst.Tag = partialTagBytes
		dst.Bytes = tv
	case batch.Int128:
		dst.Tag = partialTagInt128
		dst.Dec = tv
	default:
		if isBoxedContainer(v) {
			// ARRAY / ROW / MAP / VECTOR. The display form the default arm
			// below produces cannot be written back into a container vector
			// at all — SetValue refuses it (#361, #566) — and could not
			// rebuild the value if it were accepted, so the box is encoded
			// losslessly instead (aggregate_container_key.go).
			dst.Tag = partialTagContainer
			ContainerKeyDrainWrites.Add(1)
			// A FRESH buffer, never dst's own: kWayMerger.Next copies a
			// partialKeyValue by STRUCT, so the Bytes header it keeps aliases
			// whatever this wrote, and it then advances the source
			// immediately. Re-encoding in place therefore rewrites the group
			// the merger is still holding — one group came back carrying its
			// successor's value and its own was never emitted. Every other
			// arm here allocates or aliases stable storage for the same
			// reason, and partialSpillReader.Next zeroes its slot before each
			// read to force the same.
			dst.Bytes = appendContainerKeyValue(nil, v, 0)
			return
		}
		dst.Tag = partialTagString
		dst.Bytes = []byte(fmt.Sprintf("%v", tv))
	}
}

// readKeyValueInto decodes one typed display value from r into dst, reusing
// dst's backing storage where possible. Caller must zero dst before calling
// if it might hold stale data from a prior read (string/bytes Bytes pointer
// is overwritten with a fresh allocation; Dec/I64/F64 are overwritten when
// the new tag's branch sets them).
//
// scratch must be a slice of at least 16 bytes whose backing storage is
// already heap-allocated (typical: r.scratch[:] from partialSpillReader).
// Allocates one fresh []byte per string/bytes read (variable-length data
// must own its bytes since the underlying bufio buffer is reused). Numeric
// types allocate nothing.
func readKeyValueInto(r *bufio.Reader, scratch []byte, dst *partialKeyValue) error {
	tag, err := r.ReadByte()
	if err != nil {
		return err
	}
	dst.Tag = tag
	switch tag {
	case partialTagNull, partialTagBoolFalse, partialTagBoolTrue:
		return nil
	case partialTagInt64:
		if _, err := io.ReadFull(r, scratch[:8]); err != nil {
			return err
		}
		dst.I64 = int64(binary.LittleEndian.Uint64(scratch[:8]))
		return nil
	case partialTagInt32:
		if _, err := io.ReadFull(r, scratch[:4]); err != nil {
			return err
		}
		dst.I64 = int64(int32(binary.LittleEndian.Uint32(scratch[:4])))
		return nil
	case partialTagFloat64:
		if _, err := io.ReadFull(r, scratch[:8]); err != nil {
			return err
		}
		dst.F64 = math.Float64frombits(binary.LittleEndian.Uint64(scratch[:8]))
		return nil
	case partialTagFloat32:
		if _, err := io.ReadFull(r, scratch[:4]); err != nil {
			return err
		}
		dst.F64 = float64(math.Float32frombits(binary.LittleEndian.Uint32(scratch[:4])))
		return nil
	case partialTagString, partialTagBytes, partialTagContainer:
		if _, err := io.ReadFull(r, scratch[:4]); err != nil {
			return err
		}
		n := int(binary.LittleEndian.Uint32(scratch[:4]))
		// Reuse dst.Bytes capacity when it's large enough; otherwise allocate
		// fresh. The merger and downstream output writer both copy or
		// pass-through Bytes without retaining beyond the next read.
		if cap(dst.Bytes) < n {
			dst.Bytes = make([]byte, n)
		} else {
			dst.Bytes = dst.Bytes[:n]
		}
		if _, err := io.ReadFull(r, dst.Bytes); err != nil {
			return err
		}
		return nil
	case partialTagInt128:
		if _, err := io.ReadFull(r, scratch[:16]); err != nil {
			return err
		}
		dst.Dec.Hi = int64(binary.LittleEndian.Uint64(scratch[:8]))
		dst.Dec.Lo = binary.LittleEndian.Uint64(scratch[8:16])
		return nil
	default:
		return fmt.Errorf("partial spill: unknown tag %d", tag)
	}
}

func writeBool(w *bufio.Writer, v bool) error {
	if v {
		return w.WriteByte(1)
	}
	return w.WriteByte(0)
}

func readBool(r *bufio.Reader) (bool, error) {
	b, err := r.ReadByte()
	if err != nil {
		return false, err
	}
	return b != 0, nil
}

func writeInt64(w *bufio.Writer, scratch []byte, v int64) error {
	binary.LittleEndian.PutUint64(scratch[:8], uint64(v))
	_, err := w.Write(scratch[:8])
	return err
}

func readInt64(r *bufio.Reader, scratch []byte) (int64, error) {
	if _, err := io.ReadFull(r, scratch[:8]); err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(scratch[:8])), nil
}

func writeFloat64(w *bufio.Writer, scratch []byte, v float64) error {
	binary.LittleEndian.PutUint64(scratch[:8], math.Float64bits(v))
	_, err := w.Write(scratch[:8])
	return err
}

func readFloat64(r *bufio.Reader, scratch []byte) (float64, error) {
	if _, err := io.ReadFull(r, scratch[:8]); err != nil {
		return 0, err
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(scratch[:8])), nil
}

func writeInt128(w *bufio.Writer, scratch []byte, v batch.Int128) error {
	binary.LittleEndian.PutUint64(scratch[:8], uint64(v.Hi))
	binary.LittleEndian.PutUint64(scratch[8:16], v.Lo)
	_, err := w.Write(scratch[:16])
	return err
}

func readInt128(r *bufio.Reader, scratch []byte) (batch.Int128, error) {
	if _, err := io.ReadFull(r, scratch[:16]); err != nil {
		return batch.Int128{}, err
	}
	return batch.Int128{
		Hi: int64(binary.LittleEndian.Uint64(scratch[:8])),
		Lo: binary.LittleEndian.Uint64(scratch[8:16]),
	}, nil
}

// partialSpillReader iterates groups in a partial-spill file in stored order
// (which is sorted by sortKey). It is forward-only and not safe for concurrent
// use.
//
// Next returns a *partialGroup whose backing storage (SortKey/KeyVals/Accs)
// is owned by the reader and reused across calls — same contract as
// kWayMerger.Next. Callers must consume (or copy) before the next Next.
// Because the reader feeds into kWayMerger which copies head data on its
// own Next, the in-place reuse is safe end-to-end.
type partialSpillReader struct {
	f       *os.File
	r       *bufio.Reader
	header  partialSpillHeader
	scratch [16]byte

	// Reusable head storage. Returned by Next; valid only until the next
	// Next call. Backing arrays grow once to fit the widest group.
	head        partialGroup
	headSortKey []byte
	headKeyVals []partialKeyValue
	headAccs    []kernel.Accumulator
}

func openPartialSpillReader(path string) (*partialSpillReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening partial-spill file: %w", err)
	}
	r := &partialSpillReader{
		f: f,
		// Drop-behind: partial-state files are merged once and deleted.
		r: bufio.NewReaderSize(diskio.NewDropBehindReader(f), 64*1024),
	}
	if err := r.readHeader(); err != nil {
		f.Close()
		return nil, err
	}
	return r, nil
}

func (r *partialSpillReader) readHeader() error {
	magic := make([]byte, len(partialSpillMagic))
	if _, err := io.ReadFull(r.r, magic); err != nil {
		return fmt.Errorf("partial spill: reading magic: %w", err)
	}
	if string(magic) != partialSpillMagic {
		return fmt.Errorf("partial spill: bad magic %q", magic)
	}
	if _, err := io.ReadFull(r.r, r.scratch[:4]); err != nil {
		return err
	}
	numGroupCols := int(binary.LittleEndian.Uint32(r.scratch[:4]))
	r.header.GroupCols = make([]partialGroupCol, numGroupCols)
	for i := 0; i < numGroupCols; i++ {
		if _, err := io.ReadFull(r.r, r.scratch[:2]); err != nil {
			return err
		}
		nameLen := int(binary.LittleEndian.Uint16(r.scratch[:2]))
		nameBuf := make([]byte, nameLen)
		if _, err := io.ReadFull(r.r, nameBuf); err != nil {
			return err
		}
		if _, err := io.ReadFull(r.r, r.scratch[:2]); err != nil {
			return err
		}
		typeID := parquet.TypeID(binary.LittleEndian.Uint16(r.scratch[:2]))
		r.header.GroupCols[i] = partialGroupCol{Name: string(nameBuf), Type: typeID}
	}
	if _, err := io.ReadFull(r.r, r.scratch[:4]); err != nil {
		return err
	}
	numAggs := int(binary.LittleEndian.Uint32(r.scratch[:4]))
	r.header.Aggs = make([]partialAggSpec, numAggs)
	for i := 0; i < numAggs; i++ {
		if _, err := io.ReadFull(r.r, r.scratch[:10]); err != nil {
			return err
		}
		r.header.Aggs[i] = partialAggSpec{
			Func:      AggFunc(binary.LittleEndian.Uint32(r.scratch[:4])),
			IsFloat:   r.scratch[4] != 0,
			IsReal:    r.scratch[4] == 2,
			IsDecimal: r.scratch[5] != 0,
			DecScale:  int32(binary.LittleEndian.Uint32(r.scratch[6:10])),
		}
	}
	if _, err := io.ReadFull(r.r, r.scratch[:4]); err != nil {
		return err
	}
	r.header.NumGroups = binary.LittleEndian.Uint32(r.scratch[:4])
	return nil
}

// Next reads the next group, or returns (nil, io.EOF) when the run is
// exhausted. Returns errors for malformed files (truncated, bad tags, etc.).
//
// The returned *partialGroup aliases reusable buffers on the reader; the
// next Next call invalidates the previously returned slice contents.
func (r *partialSpillReader) Next() (*partialGroup, error) {
	marker, err := r.r.ReadByte()
	if err != nil {
		return nil, err
	}
	if marker == partialEndMarker {
		return nil, io.EOF
	}
	if marker != partialRowMarker {
		return nil, fmt.Errorf("partial spill: bad row marker %d", marker)
	}
	if _, err := io.ReadFull(r.r, r.scratch[:4]); err != nil {
		return nil, err
	}
	keyLen := int(binary.LittleEndian.Uint32(r.scratch[:4]))
	if cap(r.headSortKey) < keyLen {
		r.headSortKey = make([]byte, keyLen)
	} else {
		r.headSortKey = r.headSortKey[:keyLen]
	}
	if _, err := io.ReadFull(r.r, r.headSortKey); err != nil {
		return nil, err
	}
	r.head.SortKey = r.headSortKey

	nGc := len(r.header.GroupCols)
	if cap(r.headKeyVals) < nGc {
		r.headKeyVals = make([]partialKeyValue, nGc)
	} else {
		r.headKeyVals = r.headKeyVals[:nGc]
	}
	for i := range r.headKeyVals {
		// Zero the slot first so a prior group's Bytes / Dec don't leak
		// into a fresh read that doesn't touch those fields.
		r.headKeyVals[i] = partialKeyValue{}
		if err := readKeyValueInto(r.r, r.scratch[:], &r.headKeyVals[i]); err != nil {
			return nil, err
		}
	}
	r.head.KeyVals = r.headKeyVals

	nA := len(r.header.Aggs)
	if cap(r.headAccs) < nA {
		r.headAccs = make([]kernel.Accumulator, nA)
	} else {
		r.headAccs = r.headAccs[:nA]
	}
	// readAcc only sets fields its agg type touches; zero out so a prior
	// group's HasMin/HasMax/etc. don't leak into this read.
	for i := range r.headAccs {
		r.headAccs[i] = kernel.Accumulator{}
	}
	for i := range r.headAccs {
		if err := readAcc(r.r, r.scratch[:], r.header.Aggs[i], &r.headAccs[i]); err != nil {
			return nil, err
		}
	}
	r.head.Accs = r.headAccs

	return &r.head, nil
}

func (r *partialSpillReader) Close() error {
	return r.f.Close()
}

// partialRunSource is the merge input abstraction. memorySource and
// fileSource implement it; the k-way merger only needs Peek/Advance.
type partialRunSource interface {
	// Peek returns the current head group without consuming it. Returns nil
	// when the run is exhausted.
	Peek() *partialGroup
	// Advance discards the current head and loads the next group. Safe to
	// call after exhaustion (no-op).
	Advance() error
	// Close releases underlying resources (file handles, etc.).
	Close() error
}

// memoryRunSource feeds an already-sorted in-memory slice of groups to the
// merger. Used for the final in-memory remainder during Finalize.
type memoryRunSource struct {
	groups []*partialGroup
	pos    int
}

func newMemoryRunSource(groups []*partialGroup) *memoryRunSource {
	return &memoryRunSource{groups: groups}
}

func (m *memoryRunSource) Peek() *partialGroup {
	if m.pos >= len(m.groups) {
		return nil
	}
	return m.groups[m.pos]
}

func (m *memoryRunSource) Advance() error {
	if m.pos < len(m.groups) {
		m.pos++
	}
	return nil
}

func (m *memoryRunSource) Close() error { return nil }

// fileRunSource pulls from a partialSpillReader.
type fileRunSource struct {
	r    *partialSpillReader
	head *partialGroup
}

func newFileRunSource(path string) (*fileRunSource, error) {
	r, err := openPartialSpillReader(path)
	if err != nil {
		return nil, err
	}
	src := &fileRunSource{r: r}
	if err := src.Advance(); err != nil {
		r.Close()
		return nil, err
	}
	return src, nil
}

func (s *fileRunSource) Peek() *partialGroup { return s.head }

func (s *fileRunSource) Advance() error {
	g, err := s.r.Next()
	if err == io.EOF {
		s.head = nil
		return nil
	}
	if err != nil {
		return err
	}
	s.head = g
	return nil
}

func (s *fileRunSource) Close() error { return s.r.Close() }

// runHeapEntry tracks one run's current head SortKey. The merger pops the
// smallest SortKey across all live runs; source disambiguates ties so the
// merge order is deterministic.
type runHeapEntry struct {
	source int // index into runs slice
	key    []byte
}

// runHeap is a min-heap of runHeapEntry implemented inline rather than via
// container/heap. The standard library's interface{} signature on Push and
// Pop boxed every entry — at SF100 Q17 scale (one push + pop per merged
// group across 20M groups) that's ~40M `any` allocations per drain task.
// The typed inline version is alloc-free.
type runHeap []runHeapEntry

func (h *runHeap) Len() int { return len(*h) }

// less reports whether entry i sorts before entry j: smaller SortKey first,
// breaking ties by source index for deterministic merge order.
func (h *runHeap) less(i, j int) bool {
	hh := *h
	c := bytesCompare(hh[i].key, hh[j].key)
	if c != 0 {
		return c < 0
	}
	return hh[i].source < hh[j].source
}

// Push appends an entry and sifts it up to restore heap order.
func (h *runHeap) Push(e runHeapEntry) {
	*h = append(*h, e)
	h.up(len(*h) - 1)
}

// Pop removes and returns the smallest entry, sifting the new root down.
// Caller must check Len() > 0; popping an empty heap panics.
func (h *runHeap) Pop() runHeapEntry {
	hh := *h
	n := len(hh) - 1
	hh[0], hh[n] = hh[n], hh[0]
	min := hh[n]
	*h = hh[:n]
	if n > 0 {
		h.down(0, n)
	}
	return min
}

// PeekKey returns the key of the smallest entry without popping. Caller
// must check Len() > 0.
func (h *runHeap) PeekKey() []byte {
	return (*h)[0].key
}

func (h *runHeap) up(j int) {
	for {
		i := (j - 1) / 2
		if i == j || !h.less(j, i) {
			break
		}
		hh := *h
		hh[i], hh[j] = hh[j], hh[i]
		j = i
	}
}

func (h *runHeap) down(i, n int) {
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.less(j2, j1) {
			j = j2
		}
		if !h.less(j, i) {
			break
		}
		hh := *h
		hh[i], hh[j] = hh[j], hh[i]
		i = j
	}
}

// init builds heap order over the existing slice in O(n).
func (h *runHeap) init() {
	n := len(*h)
	for i := n/2 - 1; i >= 0; i-- {
		h.down(i, n)
	}
}

// bytesCompare is a local copy of bytes.Compare to avoid the import for one
// call site (and to keep the merge hot path inlinable).
func bytesCompare(a, b []byte) int {
	la, lb := len(a), len(b)
	n := la
	if lb < n {
		n = lb
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	if la < lb {
		return -1
	}
	if la > lb {
		return 1
	}
	return 0
}

// kWayMerger streams groups from N runs in sortKey order, combining
// accumulators on equal keys. Output is monotone non-decreasing in sortKey.
//
// Next returns a *partialGroup whose backing storage (SortKey/KeyVals/Accs
// slices) is owned by the merger and reused across calls. Callers MUST NOT
// retain pointers across Next calls — copy what you need before calling
// Next again. Reusing the head buffers eliminates the per-merged-group
// allocations the older fresh-copy contract required.
type kWayMerger struct {
	runs []partialRunSource
	heap runHeap
	aggs []partialAggSpec

	// Reusable head storage. Returned by Next; valid only until the next
	// Next call. Backing arrays grow once to fit the widest group then
	// stay stable for subsequent reuse.
	head        partialGroup
	headSortKey []byte               // stable backing for head.SortKey
	headKeyVals []partialKeyValue    // stable backing for head.KeyVals
	headAccs    []kernel.Accumulator // stable backing for head.Accs

	// keyTypes / eligAgg are the aggregate's key types and representative
	// eligibility (agg_representative.go): on a key tie the smaller
	// representative's whole tuple is the head's, whichever run held it.
	keyTypes []batch.TypeID
	eligAgg  int
}

func newKWayMerger(runs []partialRunSource, aggs []partialAggSpec) *kWayMerger {
	m := &kWayMerger{runs: runs, aggs: aggs}
	for i, r := range runs {
		if g := r.Peek(); g != nil {
			m.heap = append(m.heap, runHeapEntry{source: i, key: g.SortKey})
		}
	}
	m.heap.init()
	return m
}

// Next returns the next merged group, or (nil, nil) when all runs are
// exhausted. Equal-keyed groups across runs are combined via Accumulator.Merge.
//
// The returned *partialGroup aliases reusable buffers on the merger; the
// next Next call invalidates the previously returned slice contents. The
// caller must consume (or copy) the head before continuing.
func (m *kWayMerger) Next() (*partialGroup, error) {
	if len(m.heap) == 0 {
		return nil, nil
	}
	top := m.heap.Pop()
	current := m.runs[top.source].Peek()

	// Refill m.head from current using stable backing arrays. SortKey is
	// always copied (the source may reuse its head buffer on Advance, and
	// the heap-top compare below needs a stable reference). KeyVals are
	// typed structs — the slice array is stable; we overwrite slots
	// rather than allocate. Bytes within partialKeyValue still alias the
	// source's underlying storage, but the source guarantees that storage
	// is stable until its own next Advance, which doesn't happen until
	// the corresponding heap entry is popped.
	m.headSortKey = append(m.headSortKey[:0], current.SortKey...)
	m.head.SortKey = m.headSortKey

	if cap(m.headKeyVals) < len(current.KeyVals) {
		m.headKeyVals = make([]partialKeyValue, len(current.KeyVals))
	} else {
		m.headKeyVals = m.headKeyVals[:len(current.KeyVals)]
	}
	copy(m.headKeyVals, current.KeyVals)
	m.head.KeyVals = m.headKeyVals

	if cap(m.headAccs) < len(current.Accs) {
		m.headAccs = make([]kernel.Accumulator, len(current.Accs))
	} else {
		m.headAccs = m.headAccs[:len(current.Accs)]
	}
	copy(m.headAccs, current.Accs)
	m.head.Accs = m.headAccs

	if err := m.advanceSource(top.source); err != nil {
		return nil, err
	}
	// Drain any other runs whose head matches this key and merge their
	// accumulators in. Important: keep going as long as heap top's key
	// equals m.head.SortKey; multiple runs may all carry the same group.
	for len(m.heap) > 0 && bytesCompare(m.heap[0].key, m.head.SortKey) == 0 {
		next := m.heap.Pop()
		other := m.runs[next.source].Peek()
		// Two members of one group meet: the smaller representative wins,
		// not the lower source index (the in-memory remainder, the LATEST
		// input, is source 0). Compared before the accumulators merge,
		// which eligibility reads (#1713).
		if (m.eligAgg > 0 || len(m.keyTypes) > 0) && repPartialCompare(m.keyTypes, m.eligAgg, other, &m.head) < 0 {
			copy(m.head.KeyVals, other.KeyVals)
			RepresentativeReplacements.Add(1)
		}
		for i := range m.head.Accs {
			m.head.Accs[i].Merge(&other.Accs[i])
		}
		if err := m.advanceSource(next.source); err != nil {
			return nil, err
		}
	}
	return &m.head, nil
}

func (m *kWayMerger) advanceSource(idx int) error {
	if err := m.runs[idx].Advance(); err != nil {
		return err
	}
	if g := m.runs[idx].Peek(); g != nil {
		m.heap.Push(runHeapEntry{source: idx, key: g.SortKey})
	}
	return nil
}

// Close releases all run sources. Safe to call multiple times.
func (m *kWayMerger) Close() error {
	var firstErr error
	for _, r := range m.runs {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	m.runs = nil
	return firstErr
}

// canUseExternalMerge reports whether HashAggregate's current configuration
// supports the partial-state external-merge spill path. The path requires:
//   - simpleAggs (every agg fits Accumulator: SUM/COUNT/MIN/MAX/AVG)
//   - one of the SoA paths in use (so accs live in intFlatAccs and we can
//     drain them with a uniform key-extraction strategy)
//   - no grouping sets (those route through the generic per-row path)
//   - no GROUPING() calls
//
// Other configurations fall back to the legacy raw-row spill behavior.
func (h *HashAggregate) canUseExternalMerge() bool {
	if !h.simpleAggs {
		return false
	}
	if len(h.GroupingSets) > 0 {
		return false
	}
	// writeMergedRow fills the group-key and aggregate columns only, so this
	// path would leave every GROUPING() column unwritten. A plain GROUP BY
	// carrying one reaches here, and today its answer happens to be right —
	// the column is non-nullable Int32, its unwritten zero value is 0, and 0
	// IS the bitmask when there are no grouping sets. That is an accident of
	// two independent facts, not an invariant: this refuses on its own terms
	// so the next change to either one cannot turn it into a wrong number
	// (#804).
	if len(h.GroupingCalls) > 0 {
		return false
	}
	return h.useIntGroupKey || h.usePackedGroupKey || h.useCompactGroupKey ||
		h.useStrGroupKey || h.useGenericSoA
}

// latchAggEncodings records each aggregate's IsFloat / IsDecimal / DecScale
// into h.aggEncodings, which SURVIVES the flat arrays being cleared.
//
// The flags describe the aggregate's resolved INPUT TYPE, so for one query
// they are decided once (initFlatAccums, from the first batch's column) and
// never legitimately go back to false — which is why this merges instead of
// overwriting, and why a caller may run it as often as it likes.
//
// It must be called wherever the flags are known, because everything that
// reads them afterwards may run with h.intFlatAccs already nil: a NULL group
// key migrates the int-keyed path to the generic map on the batch that carries
// it, migrateToGenericMap -> materializeFlatAccums clears the arrays on the
// way, and Consume decided to take the external-merge drain BEFORE consuming
// that batch. Caller holds h.mu.
func (h *HashAggregate) latchAggEncodings() {
	if len(h.aggEncodings) != len(h.Aggs) {
		h.aggEncodings = make([]partialAggSpec, len(h.Aggs))
	}
	for i := range h.Aggs {
		spec := &h.aggEncodings[i]
		spec.Func = h.Aggs[i].Func
		if i >= len(h.intFlatAccs) {
			continue
		}
		fa := &h.intFlatAccs[i]
		spec.IsFloat = spec.IsFloat || fa.isFloat
		spec.IsReal = spec.IsReal || fa.realSum
		spec.IsDecimal = spec.IsDecimal || fa.isDecimal
		if fa.decScale != 0 {
			spec.DecScale = int32(fa.decScale)
		}
	}
}

// buildPartialAggSpecs returns the on-disk aggregate metadata for a run
// header. It reads the latch, not h.intFlatAccs: a drain can land on a batch
// that just cleared those arrays, and specs built from a cleared array come
// back IsDecimal=false / IsFloat=false, at which point emitAcc writes the
// never-populated SumI64 in place of the Int128 or the float64 and the run's
// whole contribution reads back as zero (#782, the DECIMAL/FLOAT symptom).
func (h *HashAggregate) buildPartialAggSpecs() []partialAggSpec {
	h.latchAggEncodings()
	specs := make([]partialAggSpec, len(h.Aggs))
	copy(specs, h.aggEncodings)
	return specs
}

// buildPartialGroupCols constructs the on-disk group-column metadata from the
// resolved column list. Names are GroupByCols verbatim; types come from
// groupColTypes (resolved on first batch). Used both for the spill header
// and to align decoded groups back to output rows.
func (h *HashAggregate) buildPartialGroupCols() []partialGroupCol {
	cols := make([]partialGroupCol, len(h.GroupByCols))
	for i, name := range h.GroupByCols {
		var typ parquet.TypeID
		if i < len(h.groupColTypes) {
			typ = mapBatchTypeToParquet(h.groupColTypes[i])
		}
		cols[i] = partialGroupCol{Name: name, Type: typ}
	}
	return cols
}

// mapBatchTypeToParquet translates the batch.TypeID stored in groupColTypes
// to the parquet.TypeID stored in the spill header. They share most enum
// values but the import boundaries are different. This mapping is best-effort:
// the writer/reader use parquet.TypeID for the header but the actual encoded
// value tag is type-tag-based, so any mismatch only affects the printed type
// name in diagnostics.
func mapBatchTypeToParquet(t batch.TypeID) parquet.TypeID {
	switch t {
	case batch.TypeBool:
		return parquet.TypeBool
	case batch.TypeInt32:
		return parquet.TypeInt32
	case batch.TypeInt64:
		return parquet.TypeInt64
	case batch.TypeFloat32:
		return parquet.TypeFloat32
	case batch.TypeFloat64:
		return parquet.TypeFloat64
	case batch.TypeString:
		return parquet.TypeString
	case batch.TypeBytes:
		return parquet.TypeBytes
	case batch.TypeTimestamp:
		return parquet.TypeTimestamp
	case batch.TypeIPv4:
		return parquet.TypeIPv4
	case batch.TypeIPv6:
		return parquet.TypeIPv6
	case batch.TypeCIDR:
		return parquet.TypeCIDR
	case batch.TypeMAC:
		return parquet.TypeMAC
	case batch.TypePort:
		return parquet.TypePort
	case batch.TypeProtocol:
		return parquet.TypeProtocol
	case batch.TypeDuration:
		return parquet.TypeDuration
	case batch.TypeUUID:
		return parquet.TypeUUID
	case batch.TypeDate:
		return parquet.TypeDate
	case batch.TypeDecimal:
		return parquet.TypeDecimal
	case batch.TypeArray:
		return parquet.TypeArray
	case batch.TypeMap:
		return parquet.TypeMap
	case batch.TypeRow:
		return parquet.TypeRow
	case batch.TypeVector:
		return parquet.TypeVector
	default:
		return parquet.TypeString
	}
}

// drainPlan describes the subset of partitions a single SpillSome call will
// drain. Membership is tested via contains() in the drain-set build loop;
// at SF100 Q17 scale that's ~20M tests, so the lookup must be O(1).
type drainPlan struct {
	K    uint32
	mask []uint64 // (K+63)/64 words; bit (i*64 + j) set means partition (i*64+j) is in the drain set
}

// contains reports whether partition is in the drain plan. Caller must
// guarantee partition < K (call sites compute partition as fibHash(key) & (K-1)).
func (p drainPlan) contains(partition uint32) bool {
	return p.mask[partition>>6]&(uint64(1)<<(partition&63)) != 0
}

// computeAdaptiveK picks the partition count K for a HashAggregate of the
// given live-group count. K = nextPow2(max(numGroups/1_000_000, 8)) capped at
// 512. Sized so each partition is ~100 MB–1 GB at typical SF100–SF1000
// footprints (≈40 B/group avg), keeping per-drain cost roughly constant
// across scales. Always a power of 2 so partition assignment is a cheap
// mask (fibHash(key) & (K-1)) instead of a modulo.
func computeAdaptiveK(numGroups int) uint32 {
	target := numGroups / 1_000_000
	if target < 8 {
		target = 8
	}
	k := uint32(1)
	for k < uint32(target) {
		k <<= 1
	}
	if k > 512 {
		k = 512
	}
	return k
}

// pickPartitionsToDrain decides how many of K partitions to drain to free
// approximately target bytes given current footprint bytes spread across
// numGroups groups. Returns at least 1, at most K. Returns K only when the
// caller explicitly asks for whole-table relief (target >= footprint); when
// target < footprint we cap at K-1 so at least one partition survives, even
// if ceil(target/perPartition) rounds up to K. Without this cap, asking for
// 90%+ relief degrades to full drain — defeating the purpose of partial-
// drain on tight-pressure self-spill paths.
func pickPartitionsToDrain(K uint32, footprint, target int64) uint32 {
	if K == 0 {
		return 0
	}
	if target <= 0 || target >= footprint {
		return K
	}
	perPartition := footprint / int64(K)
	if perPartition <= 0 {
		return 1
	}
	n := (target + perPartition - 1) / perPartition
	if n < 1 {
		return 1
	}
	if uint32(n) >= K {
		return K - 1
	}
	return uint32(n)
}

// buildDrainPlan returns a plan covering numPartitions partitions starting
// at start, wrapping around K. Caller is responsible for advancing the
// round-robin cursor after a successful drain.
func buildDrainPlan(K, start, numPartitions uint32) drainPlan {
	nWords := (K + 63) / 64
	mask := make([]uint64, nWords)
	for i := uint32(0); i < numPartitions; i++ {
		p := (start + i) & (K - 1)
		mask[p>>6] |= uint64(1) << (p & 63)
	}
	return drainPlan{K: K, mask: mask}
}

// spillPartialState dispatches a cooperative drain to either the partial-
// partitions path (int-keyed SoA, target < footprint) or the whole-table
// drain. Caller must hold h.mu.
//
// The partial path drains only a hash-partition slice sized to `target`,
// preserving the surviving groups in-memory so subsequent Consume rows for
// those keys do not pay a rebuild cost — this is what closes the drain-
// rebuild loop that PR #88 created on the whole-table path at SF100 Q17.
// The whole-table path is preserved for other key modes (packed, compact,
// string, generic) and for cases where target ≥ footprint.
func (h *HashAggregate) spillPartialState(target int64) error {
	if h.Spill == nil {
		return nil
	}
	if h.useIntGroupKey && target > 0 && target < h.trackedGroupMem {
		return h.spillPartialPartitions(target)
	}
	return h.spillFullState()
}

// spillFullState drains the entire SoA hash state to a partial-spill file
// and resets in-memory structures so subsequent Consume calls start fresh.
// The next Consume call will rebuild flat accumulators from the next batch's
// schema.
//
// Drain is SoA-direct via partialGroupCursor: no materializeFlatAccums copy,
// no []*partialGroup pointer-slice materialization. Peak drain footprint is
// the sort-key arena + sort index + a single reused head, instead of one
// heap-allocated *partialGroup per group. At SF100 Q17 (20M groups) this
// drops ~7 GB per task to ~480 MB.
//
// Caller must hold h.mu.
func (h *HashAggregate) spillFullState() error {
	if h.Spill == nil {
		return nil
	}
	paths, err := h.drainStateToRuns(h.Spill.SpillDir())
	if err != nil {
		return err
	}
	h.partialSpillFiles = append(h.partialSpillFiles, paths...)
	return nil
}

// drainStateToRuns writes the aggregate's ENTIRE in-memory group state as
// canonical partial-state run files under dir, resets the state, and returns
// the file paths. The run format is sorted by binary sortKey and merged by
// key equality (kWayMerger), so runs written by one HashAggregate instance
// merge correctly into another's finalizeViaPartialMerge — this is what lets
// a morsel-parallel clone hand its partial to the primary as files instead
// of an O(state) in-memory merge (morsel-agg-partials-v2.md §3.A/§3.C).
// Callers other than spillFullState own appending the returned paths to the
// target aggregate's partialSpillFiles.
func (h *HashAggregate) drainStateToRuns(dir string) ([]string, error) {
	// Capture specs while h.intFlatAccs still carries the type flags. We
	// no longer materialize, but the buildPartialAggSpecs/buildPartialGroupCols
	// dependencies on h's mode + intFlatAccs are unchanged from the prior path.
	aggSpecs := h.buildPartialAggSpecs()
	groupCols := h.buildPartialGroupCols()

	cursor := newPartialGroupCursor(h, nil)
	if cursor.numGroups == 0 {
		cursor.Close()
		h.resetGroupStateAfterSpill()
		return nil, nil
	}

	header := partialSpillHeader{
		GroupCols: groupCols,
		Aggs:      aggSpecs,
	}
	w, path, err := newPartialSpillWriter(dir, header)
	if err != nil {
		cursor.Close()
		return nil, err
	}
	// Engagement: every caller of this funnel — self-spill, the clone's
	// PartialDrainBytes bound, MergeSink's drain-to-runs — writes its run
	// through here, so one counter answers "did the external-merge path run".
	AggregatePartialDrains.Add(1)
	for {
		g := cursor.Peek()
		if g == nil {
			break
		}
		if werr := w.Write(*g); werr != nil {
			w.Close()
			cursor.Close()
			return nil, werr
		}
		if aerr := cursor.Advance(); aerr != nil {
			w.Close()
			cursor.Close()
			return nil, aerr
		}
	}
	if _, err := w.Close(); err != nil {
		cursor.Close()
		return nil, err
	}
	cursor.Close()

	h.resetGroupStateAfterSpill()
	h.closeRetiredOffheap()
	return []string{path}, nil
}

// spillPartialPartitions drains a hash-partition slice of the int-keyed SoA
// state, freeing approximately `target` bytes while leaving surviving groups
// in place. Reclaimed slots are appended to h.freeGroupIDs for reuse by the
// next Consume cycle.
//
// Caller must hold h.mu. Caller must guarantee h.useIntGroupKey == true and
// h.trackedGroupMem > 0.
//
// The partition scheme: fibHash(intKey) & (drainK-1) maps each group to a
// partition in [0, drainK). drainK is fixed on first call so the assignment
// is stable; the nextDrainPartition cursor advances by numPartitionsToDrain
// each call, so successive drains chip at different slices. Surviving
// partitions stay in-memory, so probe rows whose keys hash into them hit
// existing groups — no rebuild loop.
func (h *HashAggregate) spillPartialPartitions(target int64) error {
	if !h.intIndexPresent() {
		return nil
	}
	liveBefore := h.intIndexLen()
	if liveBefore == 0 {
		return nil
	}
	footprint := h.trackedGroupMem

	if h.drainK == 0 {
		h.drainK = computeAdaptiveK(liveBefore)
	}
	K := h.drainK
	numPartitions := pickPartitionsToDrain(K, footprint, target)
	if numPartitions == 0 {
		return nil
	}
	if numPartitions >= K {
		// Caller asked for ≥ full state; the whole-drain path is cheaper
		// (no per-slot cleanup loop, no free-list bookkeeping) so route
		// through it.
		return h.spillFullState()
	}
	plan := buildDrainPlan(K, h.nextDrainPartition, numPartitions)
	h.nextDrainPartition = (h.nextDrainPartition + numPartitions) & (K - 1)

	// Walk live hash table entries, collect drained groupIDs. Hash table
	// ForEach iterates only occupied slots, so dead slots from prior drains
	// are naturally skipped — drainSet contains live groupIDs only.
	estimate := liveBefore * int(numPartitions) / int(K)
	if estimate < 16 {
		estimate = 16
	}
	drainSet := make([]int32, 0, estimate)
	h.intIndexForEach(func(key int64, val int32) {
		partition := uint32(fibHash(key)) & (K - 1)
		if plan.contains(partition) {
			drainSet = append(drainSet, val)
		}
	})
	if len(drainSet) == 0 {
		// Selected partitions were empty (newly inserted groups all hashed
		// elsewhere). Cursor advanced; next call will hit a different slice.
		return nil
	}

	aggSpecs := h.buildPartialAggSpecs()
	groupCols := h.buildPartialGroupCols()
	cursor := newPartialGroupCursor(h, drainSet)
	if cursor.numGroups == 0 {
		cursor.Close()
		return nil
	}

	header := partialSpillHeader{
		GroupCols: groupCols,
		Aggs:      aggSpecs,
	}
	w, path, err := newPartialSpillWriter(h.Spill.SpillDir(), header)
	if err != nil {
		cursor.Close()
		return err
	}
	for {
		g := cursor.Peek()
		if g == nil {
			break
		}
		if werr := w.Write(*g); werr != nil {
			w.Close()
			cursor.Close()
			return werr
		}
		if aerr := cursor.Advance(); aerr != nil {
			w.Close()
			cursor.Close()
			return aerr
		}
	}
	if _, err := w.Close(); err != nil {
		cursor.Close()
		return err
	}
	cursor.Close()
	h.partialSpillFiles = append(h.partialSpillFiles, path)
	AggregatePartialDrains.Add(1)

	// Reclaim drained slots. Delete from the hash table (back-shift keeps
	// probe chains correct), zero the SoA accumulator slots, and push the
	// slot indices onto the free list for the next Consume cycle to reuse.
	for _, slot := range drainSet {
		key := h.intKeys[slot]
		h.intIndexDelete(key)
		for ai := range h.intFlatAccs {
			h.intFlatAccs[ai].clearGroup(int(slot))
		}
		h.freeGroupIDs = append(h.freeGroupIDs, slot)
	}

	// Release tracker bytes proportional to the drained group count. We
	// use liveBefore (the pre-drain live count) to derive a per-group share
	// of footprint, then multiply by drained count. Slight rounding error
	// is acceptable — the tracker treats this accounting as advisory.
	drainedBytes := footprint * int64(len(drainSet)) / int64(liveBefore)
	if drainedBytes > footprint {
		drainedBytes = footprint
	}
	if drainedBytes > 0 {
		h.Spill.ReleaseTracking(drainedBytes)
		h.trackedGroupMem -= drainedBytes
		if h.trackedGroupMem < 0 {
			h.trackedGroupMem = 0
		}
	}
	return nil
}

// resetGroupStateAfterSpill clears the in-memory hash table state so the
// next Consume rebuilds it from scratch. Releases tracker bytes for the
// drained group state. Called by spillPartialState; also a useful seam for
// tests that want to reset between spills without writing files.
func (h *HashAggregate) resetGroupStateAfterSpill() {
	if h.Spill != nil && h.trackedGroupMem > 0 {
		h.Spill.ReleaseTracking(h.trackedGroupMem)
		h.trackedGroupMem = 0
	}
	h.releasePresizeHeld()
	// Reset hash tables. We allocate fresh ones to avoid carrying capacity
	// debt forward — the freshly drained run was likely large, and the next
	// run probably starts smaller. Under a budget the fresh tables start at
	// presizeFloor (#1706, 1706r): this aggregate has just spilled, so the
	// room a 4096-slot guess would force-charge is exactly the room it has
	// not got; they grow on demand from there.
	// A bucketed index restarts FLAT: the state it indexed is gone, and the
	// next fill re-converts if it grows back past the threshold
	// (two_level_hash.go). Exactly one of the two stays non-nil per mode.
	resetCap := h.presizeBound(4096)
	if h.presizeBudgetTracker() != nil {
		resetCap = presizeFloor
	}
	if h.intGroupIndex != nil || h.intTwoLevel != nil {
		h.intGroupIndex = newIntHashTable(resetCap)
		h.intTwoLevel = nil
	}
	if h.packedIdx != nil || h.packedTwoLevel != nil {
		h.packedIdx = newPackedHashTable(resetCap)
		h.packedTwoLevel = nil
	}
	if h.strGroupIndex != nil {
		h.strGroupIndex = newStrHashTable(resetCap)
	}
	// Typed-generic lookup state: slot indices are dead after a full reset.
	if h.genKeyIdx != nil {
		h.genKeyIdx = newIntHashTable(resetCap)
	}
	h.genKeyNext = nil
	h.intGroupStates = nil
	h.numIntGroups = 0
	h.intKeys = nil
	h.strGroupStates = nil
	// Retire (do NOT unmap) the off-heap reservations backing the SoA
	// arrays: finalizeViaPartialMerge resets while its remainder cursor
	// still reads them (the cursor keeps the arrays; only h's headers
	// drop). The retired registry unmaps at closeRetiredOffheap — called
	// immediately by whole-drain paths whose cursor already closed, and
	// from closePartialMerger/Close for the streaming-merge path.
	h.packedKeys = nil
	h.intFlatAccs = nil
	if h.offheap != nil {
		h.retiredOffheap = append(h.retiredOffheap, h.offheap)
		h.offheap = nil
	}
	h.strNullGroupIdx = -1
	h.keys = nil
	h.serializedKeys = nil
	h.compactKeys = nil
	h.resetStateByteCounters()
	// Partial-drain state is meaningless after a whole-table reset: the
	// slot indices in freeGroupIDs no longer correspond to live storage,
	// and the partition cursor will be re-initialized from the (currently
	// empty) hash table on next SpillSome.
	h.freeGroupIDs = nil
	h.drainK = 0
	h.nextDrainPartition = 0
	// Drop the group-state pool — its chunks are no longer referenced once
	// the slice headers above are nil. Resetting the pool lets GC reclaim
	// the chunks; without this, the chunk arrays stay live as roots.
	h.gsPool = groupStatePool{firstChunk: h.presizeBound(groupStateChunkSize)}
	if h.presizeBudgetTracker() != nil {
		h.gsPool.firstChunk = presizeFloor // the reset tables' reason above
	}
	// intFlatAccs was nil'd by materializeFlatAccums, but be explicit here
	// for the case where we're called from a test path that bypassed it.
	h.intFlatAccs = nil
	h.groupIndexBuf = nil
}

// finalizeViaPartialMerge sets up a streaming k-way merge over all
// partial-spill runs plus the in-memory remainder. The merger is stored on
// the HashAggregate; Next() drains it incrementally into output batches.
//
// Memory bound: peak in-Next() footprint is one output batch (~2048 rows)
// plus the merger's heap entries (one per run) plus each run's current
// head group. Critically NOT proportional to the merged group count, so
// SF1000+ "output >> memory" cases are tractable.
//
// Spill files are deleted by Close() once the merger is closed, not here —
// the runs need them open during Next() drains.
func (h *HashAggregate) finalizeViaPartialMerge() error {
	// Capture specs while intFlatAccs is still populated.
	specs := h.buildPartialAggSpecs()
	// Capture the output schema while the path-mode flags + groupColTypes
	// reflect the original configuration. Once we collapse to streaming
	// mode below, outputSchema()'s heuristics (which depend on those flags)
	// would emit a different shape.
	h.partialMergerSchema = h.outputSchema()

	// Build a streaming SoA-direct cursor over the in-memory remainder. The
	// cursor owns slice-header references to h.intFlatAccs / *GroupStates /
	// packedKeys for its lifetime; the resetGroupStateAfterSpill call below
	// nils h's slice headers but not the underlying arrays, which the cursor
	// keeps live until it's drained and Close()d by closePartialMerger.
	//
	// When partial drains have happened (freeGroupIDs non-empty), intGroupStates
	// has dead slots interspersed with live ones. Walk the hash table to get
	// the live slot indices — that's the source of truth post-drain, since
	// back-shift Delete removed the dead keys. Other paths (string/generic/
	// packed/compact) never partial-drain in v1+, so liveGroups stays nil
	// and the cursor iterates the dense slot range as before.
	var liveGroups []int32
	if h.useIntGroupKey && len(h.freeGroupIDs) > 0 && h.intIndexPresent() {
		liveGroups = make([]int32, 0, h.intIndexLen())
		h.intIndexForEach(func(_ int64, val int32) {
			liveGroups = append(liveGroups, val)
		})
	}
	cursor := newPartialGroupCursor(h, liveGroups)

	sources := make([]partialRunSource, 0, len(h.partialSpillFiles)+1)
	if cursor.numGroups > 0 {
		sources = append(sources, cursor)
	} else {
		cursor.Close()
	}
	for _, path := range h.partialSpillFiles {
		src, err := newFileRunSource(path)
		if err != nil {
			// Close any sources we've opened so far.
			for _, s := range sources {
				_ = s.Close()
			}
			return err
		}
		sources = append(sources, src)
	}

	// Reset in-memory state so the existing Next() emission paths can't
	// accidentally drive output from leftover hash table entries — only the
	// merger drives output now. The cursor's slice-header copies keep the
	// SoA arrays + group-state chunks alive until cursor.Close() runs.
	h.resetGroupStateAfterSpill()
	h.useIntGroupKey = false
	h.usePackedGroupKey = false
	h.useCompactGroupKey = false
	h.useStrGroupKey = false
	h.useGenericSoA = false

	h.partialMerger = newKWayMerger(sources, specs)
	if h.repActive {
		h.partialMerger.keyTypes = h.groupColTypes
		h.partialMerger.eligAgg = h.repEligAgg
	}
	return nil
}

// closePartialMerger closes the active streaming merger (if any), removes
// the spill files it consumed, and releases internal references. Idempotent
// — safe to call from Next() at exhaustion AND from Close() as a backstop.
func (h *HashAggregate) closePartialMerger() {
	if h.partialMerger != nil {
		_ = h.partialMerger.Close()
		h.partialMerger = nil
	}
	for _, path := range h.partialSpillFiles {
		_ = os.Remove(path)
	}
	h.partialSpillFiles = nil
	h.partialMergerSchema = nil
	h.closeRetiredOffheap()
}

// closeRetiredOffheap unmaps registries retired by whole-state resets.
// Only call once no cursor/merger holds slices into them.
func (h *HashAggregate) closeRetiredOffheap() {
	for _, r := range h.retiredOffheap {
		r.Close()
	}
	h.retiredOffheap = nil
}

// nextFromPartialMerger drains up to batch.DefaultBatchSize groups from the
// streaming merger and emits them as a single output batch matching the
// previously captured output schema. Returns (nil, nil) when the merger is
// exhausted.
//
// Writes columns inline as the merger yields each group, so the only
// transient buffer is the output batch itself — there is no intermediate
// []partialGroup of size DefaultBatchSize. Saves ~144 KB of struct-header
// copies per Next call (2048 × sizeof(partialGroup)) and improves
// locality: each merged group is consumed and dropped before the next one
// is pulled.
//
// Caller must hold h.mu (Next does not lock today, but the merger field is
// only mutated by Finalize and Close, both of which run on the main goroutine
// — concurrent SpillSome only touches pre-finalize state).
func (h *HashAggregate) nextFromPartialMerger() (*batch.RecordBatch, error) {
	if h.partialMerger == nil {
		return nil, nil
	}
	// Pull the first group up-front so the empty case (merger exhausted)
	// returns without allocating an output batch we'd immediately discard.
	first, err := h.partialMerger.Next()
	if err != nil {
		h.closePartialMerger()
		return nil, err
	}
	if first == nil {
		h.closePartialMerger()
		return nil, nil
	}

	out := batch.NewRecordBatch(h.partialMergerSchema, batch.DefaultBatchSize)
	nGroupCols := len(h.GroupByCols)
	if err := h.writeMergedRow(out, 0, first, nGroupCols); err != nil {
		h.closePartialMerger()
		return nil, err
	}
	nRows := 1

	for nRows < batch.DefaultBatchSize {
		g, err := h.partialMerger.Next()
		if err != nil {
			h.closePartialMerger()
			return nil, err
		}
		if g == nil {
			break
		}
		if err := h.writeMergedRow(out, nRows, g, nGroupCols); err != nil {
			h.closePartialMerger()
			return nil, err
		}
		nRows++
	}

	// Trim the output batch to the actual filled row count. The unused
	// slots in each column vector were zero-cleared by NewRecordBatch and
	// are not visible past Len.
	out.Len = nRows
	for _, col := range out.Columns {
		col.Len = nRows
	}
	return out, nil
}

// writeMergedRow writes one merged partialGroup into out at row index i.
// Group-by columns come from g.KeyVals (typed partialKeyValue produced by
// the cursor or file reader); agg columns are finalized via
// writeAccToColumn — only SUM/COUNT/MIN/MAX/AVG reach here per the
// canUseExternalMerge gate.
//
// Both group-by and agg writes dispatch on the destination column's
// batch.TypeID directly to the typed Vector slot — no `any` round-trip.
func (h *HashAggregate) writeMergedRow(out *batch.RecordBatch, i int, g *partialGroup, nGroupCols int) error {
	for k := 0; k < nGroupCols && k < len(g.KeyVals); k++ {
		if err := writePartialKeyToColumn(out.Columns[k], i, &g.KeyVals[k]); err != nil {
			return err
		}
	}
	for j, agg := range h.Aggs {
		colIdx := nGroupCols + j
		if err := h.aggEmitErr(&g.Accs[j], j, agg.Func); err != nil {
			return err
		}
		writeAccToColumn(out.Columns[colIdx], i, &g.Accs[j], agg.Func)
	}
	return nil
}

// writeAccToColumn writes the finalized value of acc (under aggregate
// function fn) into dst at row i, dispatching on dst.Type to write
// directly to the typed Vector field. Mirrors finalizeKernelAcc +
// Vector.SetValue but skips the `any` round-trip — finalizeKernelAcc's
// `any` return boxes every row at SF100 Q17 scale (10K+ groups × 1+
// agg cols per merged group). The canUseExternalMerge gate guarantees
// only SUM/COUNT/MIN/MAX/AVG reach here, and the output column type is
// int64, float64 or — over a DECIMAL input, since #455 — DECIMAL.
func writeAccToColumn(dst *batch.Vector, i int, acc *kernel.Accumulator, fn AggFunc) {
	switch fn {
	case AggSum:
		if acc.Count == 0 {
			dst.WriteNullAt(i)
			return
		}
		dst.Nulls.SetValid(i)
		switch dst.Type {
		case batch.TypeFloat64:
			if acc.IsDecimal {
				dst.Float64Data[i] = acc.SumDec.ToFloat64(acc.DecScale)
			} else if acc.IsFloat {
				dst.Float64Data[i] = acc.SumF64
			} else {
				dst.Float64Data[i] = float64(acc.SumI64)
			}
		case batch.TypeInt64:
			dst.Int64Data[i] = acc.SumI64
		case batch.TypeDecimal:
			// The scales match by construction — outputSchema declares the
			// column at the accumulator's own scale — so the Int128 goes
			// straight across with no string in between. The guard is not
			// defensive dressing: a mismatch has to re-parse through the
			// text box, because a raw Int128 at the wrong scale is a
			// different number written silently.
			if acc.IsDecimal && dst.DecimalData.Scale == acc.DecScale {
				dst.DecimalData.Data[i] = acc.SumDec
			} else {
				writeAccFallback(dst, i, acc, fn)
			}
		default:
			writeAccFallback(dst, i, acc, fn)
		}
	case AggAvg:
		if acc.Count == 0 {
			dst.WriteNullAt(i)
			return
		}
		dst.Nulls.SetValid(i)
		if dst.Type == batch.TypeFloat64 {
			switch {
			case acc.IsDecimal:
				dst.Float64Data[i] = acc.SumDec.ToFloat64(acc.DecScale) / float64(acc.Count)
			case acc.IsFloat:
				dst.Float64Data[i] = acc.SumF64 / float64(acc.Count)
			default:
				dst.Float64Data[i] = float64(acc.SumI64) / float64(acc.Count)
			}
			return
		}
		if dst.Type == batch.TypeDecimal && acc.IsDecimal &&
			dst.DecimalData.Scale == batch.AvgScale(acc.DecScale) {
			q, ok := acc.DecimalAvg()
			if !ok {
				// Unreachable: every caller runs aggEmitErr first, which
				// fails the query on exactly this condition. Kept as a
				// non-answer rather than a wrong one for the day a new
				// caller forgets, since an approximation here would be the
				// float64 #455 removed.
				dst.WriteNullAt(i)
				return
			}
			dst.DecimalData.Data[i] = q
			return
		}
		writeAccFallback(dst, i, acc, fn)
	case AggCount:
		dst.Nulls.SetValid(i)
		if dst.Type == batch.TypeInt64 {
			dst.Int64Data[i] = acc.Count
			return
		}
		writeAccFallback(dst, i, acc, fn)
	case AggMin:
		if !acc.HasMin {
			dst.WriteNullAt(i)
			return
		}
		dst.Nulls.SetValid(i)
		switch dst.Type {
		case batch.TypeFloat64:
			if acc.IsDecimal {
				dst.Float64Data[i] = acc.MinDec.ToFloat64(acc.DecScale)
			} else if acc.IsFloat {
				dst.Float64Data[i] = acc.MinF64
			} else {
				dst.Float64Data[i] = float64(acc.MinI64)
			}
		case batch.TypeInt64:
			dst.Int64Data[i] = acc.MinI64
		case batch.TypeDecimal:
			if acc.IsDecimal && dst.DecimalData.Scale == acc.DecScale {
				dst.DecimalData.Data[i] = acc.MinDec
			} else {
				writeAccFallback(dst, i, acc, fn)
			}
		default:
			writeAccFallback(dst, i, acc, fn)
		}
	case AggMax:
		if !acc.HasMax {
			dst.WriteNullAt(i)
			return
		}
		dst.Nulls.SetValid(i)
		switch dst.Type {
		case batch.TypeFloat64:
			if acc.IsDecimal {
				dst.Float64Data[i] = acc.MaxDec.ToFloat64(acc.DecScale)
			} else if acc.IsFloat {
				dst.Float64Data[i] = acc.MaxF64
			} else {
				dst.Float64Data[i] = float64(acc.MaxI64)
			}
		case batch.TypeInt64:
			dst.Int64Data[i] = acc.MaxI64
		case batch.TypeDecimal:
			if acc.IsDecimal && dst.DecimalData.Scale == acc.DecScale {
				dst.DecimalData.Data[i] = acc.MaxDec
			} else {
				writeAccFallback(dst, i, acc, fn)
			}
		default:
			writeAccFallback(dst, i, acc, fn)
		}
	default:
		writeAccFallback(dst, i, acc, fn)
	}
}

// writeAccFallback handles output-column types not in the typed
// dispatch above (e.g., decimal output column, int32 output column).
// Goes through the existing any-returning finalizeKernelAcc + SetValue
// path, paying one box per call. Reached for off-fast-path types only.
func writeAccFallback(dst *batch.Vector, i int, acc *kernel.Accumulator, fn AggFunc) {
	result := finalizeKernelAcc(acc, fn)
	if result == nil {
		// WriteNullAt, not Nulls.SetNull: variable-length destinations must
		// advance their offsets bookkeeping on null rows or every later row
		// reads shifted (the offsets-on-NULL corruption class).
		dst.WriteNullAt(i)
		return
	}
	dst.SetValue(i, result)
}

// writePartialKeyToColumn dispatches a typed partialKeyValue into the
// matching typed slot on dst. The destination column's batch.TypeID drives
// the dispatch; the kv tag is used only to detect the null sentinel (and
// for variable-width types where len(kv.Bytes) is the payload). No `any`
// round-trip and no type assertion.
//
// The error is the container decode's: a run file whose encoded tree does not
// parse is corruption, and the group's value is then unknowable. It is
// returned rather than swallowed because writing SOMETHING there — a NULL, an
// empty container — is the silent-wrong-answer shape #361 exists to stop.
func writePartialKeyToColumn(dst *batch.Vector, i int, kv *partialKeyValue) error {
	if kv.Tag == partialTagNull {
		// WriteNullAt, not a hand-rolled SetNull plus an enumerated list of
		// the destinations that also need an empty slot. That list held the
		// five bytes-class types and could not hold a container: a NULL
		// ARRAY/MAP leaves its Offsets entry unwritten, and a NULL ROW skips
		// every CHILD's slot — so a bytes-class field below it keeps offsets
		// describing the wrong bytes and the next non-null row reads from the
		// start of the arena (`s:s106` came back as `s:s0s1s10s100...`).
		// WriteNullAt advances the variable-length bookkeeping for EVERY
		// shape, children included, which is why
		// decodeSerializedKeyIntoColumns already uses it for the same job.
		dst.WriteNullAt(i)
		return nil
	}

	// An ARRAY, ROW, MAP or VECTOR key: the one shape whose value is a tree
	// rather than a scalar. It travels losslessly
	// (appendContainerKeyValue) and goes back in through SetValue — the same
	// boxed round trip the un-spilled emit path performs on its own
	// keyValues, which is what makes the two paths agree value for value
	// (#566, #576).
	if kv.Tag == partialTagContainer {
		v, err := decodeContainerKeyValue(kv.Bytes)
		if err != nil {
			return fmt.Errorf("decoding a %s group key from its partial-state run: %w", dst.Type, err)
		}
		dst.SetValue(i, v)
		return nil
	}

	dst.Nulls.SetValid(i)

	// A partialTagString kv carries the key's DISPLAY form. The consume-time
	// generic path boxes a group key through Vector.GetValue, and GetValue
	// FORMATS every type whose storage is not its text: IPv4 and MAC to their
	// dotted/colon form, IPv6 and UUID to their text, DATE to "2006-01-02",
	// DECIMAL to its scaled digits. Only the types whose storage IS that text
	// — STRING, BYTES, CIDR — may take the bytes verbatim. The rest have to go
	// back through Vector.SetValue, which re-parses the display form into
	// storage.
	//
	// The typed dispatch below matches on the DESTINATION alone, so before
	// this it wrote display text straight into raw storage: 11 bytes of
	// "2001:db8::1" (36 of a UUID) into a column whose contract is exactly 16,
	// which Vector.GetValue then rendered as the EMPTY STRING for every key
	// while the counts and the row count stayed right (#395). The int-backed
	// half of the same class is quieter still: a string-tagged kv has I64 == 0,
	// so a DATE/IPv4/MAC key reaching this path came back as 1970-01-01 /
	// 0.0.0.0 for every group.
	if kv.Tag == partialTagString {
		switch dst.Type {
		case batch.TypeString, batch.TypeBytes, batch.TypeCIDR:
			dst.BytesData.Set(i, kv.Bytes)
		default:
			writePartialKeyFallback(dst, i, kv)
		}
		return nil
	}

	switch dst.Type {
	case batch.TypeBool:
		dst.BoolData[i] = kv.Tag == partialTagBoolTrue || kv.I64 != 0
	case batch.TypeInt32, batch.TypePort, batch.TypeProtocol, batch.TypeDate:
		dst.Int32Data[i] = int32(kv.I64)
	case batch.TypeInt64, batch.TypeTimestamp, batch.TypeIPv4, batch.TypeMAC, batch.TypeDuration:
		dst.Int64Data[i] = kv.I64
	case batch.TypeFloat32:
		dst.Float32Data[i] = float32(kv.F64)
	case batch.TypeFloat64:
		dst.Float64Data[i] = kv.F64
	case batch.TypeString, batch.TypeBytes, batch.TypeIPv6, batch.TypeCIDR, batch.TypeUUID:
		dst.BytesData.Set(i, kv.Bytes)
	default:
		// Decimal and any other types not enumerated above: defer to the
		// generic SetValue path. Decimal's display value isn't trivial to
		// dispatch from kv.Dec without recreating Decimal-store semantics
		// here. SF100 group keys are not decimals; the slow path is fine.
		writePartialKeyFallback(dst, i, kv)
	}
	return nil
}

// writeIntKeyToColumn writes a group-by column value held in int64 SoA
// storage (gs.intKey or an unpacked packedKeys[i] field) into the typed Vector slot
// indicated by t. Used by HashAggregate.Next on the int / packed-key
// SoA emit paths to skip the `any` box that SetValue otherwise requires.
// Mirrors writePartialKeyToColumn but reads from a plain int64 instead
// of a typed partialKeyValue.
func writeIntKeyToColumn(dst *batch.Vector, i int, v int64, t batch.TypeID) {
	dst.Nulls.SetValid(i)
	switch t {
	case batch.TypeBool:
		dst.BoolData[i] = v != 0
	case batch.TypeInt32, batch.TypePort, batch.TypeProtocol, batch.TypeDate:
		dst.Int32Data[i] = int32(v)
	case batch.TypeInt64, batch.TypeTimestamp, batch.TypeIPv4, batch.TypeMAC, batch.TypeDuration:
		dst.Int64Data[i] = v
	default:
		// Fallback for output column types that don't correspond to the
		// int64 SoA storage (rare — column type and groupColTypes should
		// generally agree). Pay one box.
		dst.SetValue(i, v)
	}
}

// writePartialKeyFallback handles types not in the typed-dispatch fast
// path, plus every display-form (partialTagString) key whose destination
// stores something other than that text. Goes through Vector.SetValue,
// which boxes once per call and re-parses the display form.
func writePartialKeyFallback(dst *batch.Vector, i int, kv *partialKeyValue) {
	switch kv.Tag {
	case partialTagInt128:
		dst.SetValue(i, kv.Dec)
	case partialTagInt64:
		dst.SetValue(i, kv.I64)
	case partialTagInt32:
		dst.SetValue(i, int32(kv.I64))
	case partialTagFloat64:
		dst.SetValue(i, kv.F64)
	case partialTagFloat32:
		dst.SetValue(i, float32(kv.F64))
	case partialTagString:
		dst.SetValue(i, string(kv.Bytes))
	case partialTagBytes:
		dst.SetValue(i, kv.Bytes)
	}
}
