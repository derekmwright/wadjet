# Dimension bloom cascade

Source: internal/coordinator/dagplan/dimension_cascade.go — markDimensionCascade, moved 2026-09-11 (#1026)

```go
// markDimensionCascade wires the two-hop dimension bloom cascade
// (docs/design/dimension-cascade.md):
//
//	D (tiny filtered dimension scan, e.g. nation σ(name))
//	  --hop A: emit D's join key--> B0 (mid dimension scan, e.g. supplier)
//	  --hop B: emit J's build key--> F (fact probe scan, e.g. lineitem l1)
//
// for an inner-form join stage J whose PRIMARY build is B0's scan and
// which carries a chained/fused join against D keyed on a column that
// ORIGINATES from B0 (BuildColOrigins / B0 column membership — the
// s_nationkey provenance). Hop A's consume forces B0's scan to dispatch
// (EmitDynamicFilters routes it through dispatchScanFilterStage), where
// the row-level bloom source applies the consume and the AtOutput emit
// then observes POST-consume rows — so hop B ships exactly the surviving
// build keys. Classic transitive semijoin reduction; safe for J's probe
// because an inner-form probe row without a matching build key produces
// nothing.
//
// Join-type eligibility mirrors the legacy scan→scan pass: "inner",
// "semi", and "left" (build feeds the inner side under probe-left
// convention). Outer-build shapes are excluded.
```

## The key-pair proof (#1677)

Each hop ships a key set from an emitter column to a target scan column, and
the target's worker reads it in the TARGET column's stored representation: it
prunes row groups by comparing the set's min/max (boxed at the spec's
`KeyType`) with the file's statistics, and drops rows against the integer
bloom over the raw stored integer. A hop is therefore planned only when
`filterKeyPair` (`join_key_filter_proof.go`) proves the pair:

- both ends are their scans' unmodified stored columns
  (`filterKeyStoredType`): no column mask, no denied column, no name a
  projection computes or renames onto, no fused scan-aggregate; and
- both have the same stored type (int32, int64 or date: the only classes the
  filters encode), and the join compares them at that type (the leg's
  `JoinKeyTypes` names no promotion).

Anything unproved is not planned and the query runs without the hop.

Before this rule both specs' `KeyType` came from the emitter's column alone.
Measured on 1e35fd79: an INTEGER key set pruned every row group of a
NUMERIC(10,2) target (3 against the unscaled 300), a DATE key set pruned a
TIMESTAMP target (days against milliseconds), and a key set built onto a
masked target dropped the rows the mask made match. Hop A went wrong on every
DAG arm. Hop B went wrong only where its target is a dispatched scan (the
shuffled and skew-split arms): on the broadcast arm the fact scan is read
inside the join task, so its consume is planned but never applied. The every-arm
gate is `internal/coordinator/arc_1677s_join_key_filter_types_arms_test.go`;
the per-site pins are in `join_key_filter_proof_test.go`. A same-type pair
still plans the cascade: the TPC-H census (`TestDistributedTPCH`, base against
tip) plans the same cascades on the same queries.
