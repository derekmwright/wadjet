// SPDX-License-Identifier: AGPL-3.0-only

package dagplan

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/derekmwright/wadjet/internal/planner/physical"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

// A filter built from one side's join-key values and applied to the other
// side's scan is planned only on a PROVED pair (#1677, line s).
//
// Every stage-DAG pass that ships a key set across a join — the dimension
// bloom cascade, the opt-in dynamic filter, the semi/anti build filter —
// writes a DynamicFilterEmit on an emitter and a DynamicFilterConsume on a
// target scan. The target's worker prunes row groups against the key set's
// range and drops rows against its integer bloom, both read in the TARGET
// column's own stored representation: the range is boxed at the spec's
// KeyType and compared with the file's row-group statistics, and the bloom
// hashes the raw integer the column stores. So the filter keeps exactly the
// rows the join would match only when
//
//  1. the target name is the scan's UNMODIFIED stored column — not a value a
//     column mask, a computed projection or a rename put under that name, and
//     the same holds for the emitter when it is a scan; and
//  2. emitter and target columns have the same stored type — the same logical
//     type and width (int32, int64 or date: the only key classes the filters
//     encode) — and the join compares them at that type, with no promotion.
//
// Anything not proved is not planned. The filters are optimizations, so the
// query runs unfiltered and gives the join's own answer.
//
// Measured on 1e35fd79 (TestArc1677sJoinKeyFilterTypesEveryArm): with the
// emitter's type alone deciding the KeyType, an INTEGER key set pruned the
// whole row group of a NUMERIC(10,2) target (int32 3 against the unscaled
// 300), a DATE key set pruned a TIMESTAMP target (days against milliseconds),
// and a key set built from a masked target's STORED values dropped the rows
// the mask made match — each a silent wrong answer in the default DAG path.

// JoinKeyFilterRefusals counts filter pairs a pass found and did not plan
// because filterKeyPair could not prove them, process-wide.
var JoinKeyFilterRefusals atomic.Int64

// filterKeyStoredType reports the stored key type ("int32" | "int64" |
// "date") of column col on scan stage s when the planner has proved that the
// value the stage's fragment carries under that name is the scan's unmodified
// stored column. ok=false for anything else: a stage that is not a plain
// table scan, a fused scan-aggregate (its output is aggregate values), a
// column a security projection masks or denies, a name an OpProject computes
// or renames onto, a column the catalog does not declare, or a type the
// filters cannot encode.
//
// The filter is applied to the scan's SOURCE batches (row-group pruning and
// the row-level bloom wrap the scan, ahead of every projection), so a name
// whose value some projection changes is never the column the filter reads.
func (p *StagePlanner) filterKeyStoredType(ctx context.Context, s *Stage, col string) (string, bool) {
	if s == nil || s.Type != StageScan || s.TableName == "" || col == "" {
		return "", false
	}
	if len(s.FusedAggGroupBy) > 0 || len(s.FusedAggSpecs) > 0 {
		return "", false
	}
	base := baseColName(col)
	if !projectionPassesThrough(s.SecurityProjectExprs, base) ||
		!projectionPassesThrough(s.ProjectExprs, base) {
		return "", false
	}
	return p.columnIntType(ctx, s.TableName, base)
}

// projectionPassesThrough reports whether a projection list leaves column
// base as the stored value: an empty list projects nothing, and a non-empty
// one must carry base as a bare passthrough and compute no entry of that name.
// A list that drops base (a denied column) or replaces it (a mask, a computed
// expression, another column renamed onto it) is not a passthrough.
func projectionPassesThrough(specs []physical.ProjectExprSpec, base string) bool {
	if len(specs) == 0 {
		return true
	}
	found := false
	for _, ps := range specs {
		if !strings.EqualFold(ps.Name, base) {
			continue
		}
		if computesName(ps) {
			return false
		}
		found = true
	}
	return found
}

// filterKeyPair proves one emitter/target pair and returns the KeyType both
// specs carry. emitType is the emitter column's proved stored type (from
// filterKeyStoredType on an emitter scan, or joinSideKeyType on an emitter
// that is not a scan); target and targetCol name the scan the consume rides.
// pairTypes is the join's resolved common type for the pair (Stage.JoinKeyTypes
// and its fused/chained copies): a resolved type other than the stored one is
// a promotion, and the stored representations then differ by construction.
func (p *StagePlanner) filterKeyPair(ctx context.Context, emitType string, target *Stage, targetCol string,
	pairTypes []parquet.TypeID) (string, bool) {
	if emitType == "" {
		JoinKeyFilterRefusals.Add(1)
		return "", false
	}
	targetType, ok := p.filterKeyStoredType(ctx, target, targetCol)
	if !ok || targetType != emitType || !pairTypeIs(pairTypes, emitType) {
		JoinKeyFilterRefusals.Add(1)
		return "", false
	}
	return emitType, true
}

// pairTypeIs reports whether a single-key join's resolved pair type agrees
// with the stored key type: nil (no pair needs widening) or unresolved (the
// column's own type) agree; anything else must name that type.
func pairTypeIs(pairTypes []parquet.TypeID, keyType string) bool {
	if len(pairTypes) == 0 || pairTypes[0] == keyTypeUnresolved {
		return true
	}
	return filterKeyTypeName(pairTypes[0]) == keyType
}

// filterKeyTypeName is the filters' name for a stored type, "" for a type
// they cannot encode.
func filterKeyTypeName(t parquet.TypeID) string {
	switch t {
	case parquet.TypeInt32:
		return "int32"
	case parquet.TypeInt64:
		return "int64"
	case parquet.TypeDate:
		return "date"
	}
	return ""
}

// joinSideKeyType is the declared type of key col in a join side's plan
// declaration (Stage.JoinProbeSchema / JoinBuildSchema), as a filter KeyType,
// or "" when the declaration does not name it exactly once. It proves the type
// of an emitter that is NOT a scan (a join or an aggregate output): the
// emitted values are the stream the join reads, so only their type needs a
// proof, and a missing declaration costs the filter, never an answer.
func joinSideKeyType(schema []parquet.Column, col string) string {
	found := ""
	n := 0
	for _, c := range schema {
		if strings.EqualFold(c.Name, col) {
			found = filterKeyTypeName(c.Type)
			n++
		}
	}
	if n == 1 {
		return found
	}
	base := baseColName(col)
	n = 0
	for _, c := range schema {
		if strings.EqualFold(baseColName(c.Name), base) {
			found = filterKeyTypeName(c.Type)
			n++
		}
	}
	if n == 1 {
		return found
	}
	return ""
}
