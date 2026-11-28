// SPDX-License-Identifier: MIT

// This file holds scan filters for the physical planner, governed by ADR-0026 and ADR-0027.
package physical

import (
	"context"
	"strings"

	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/engine/exec"
	"github.com/derekmwright/wadjet/internal/planner/logical"
)

// frontLoadBlooms reorders the operator chain to move bloom filter operators
// whose key columns exist in the source scan schema to the front. In multi-way
// join pipelines, this allows selective bloom filters (e.g., from semi-joins
// with HAVING filters) to eliminate rows before expensive join probes.
func frontLoadBlooms(source exec.Source, ops []exec.UnaryOperator) []exec.UnaryOperator {
	if len(ops) < 3 {
		return ops // need at least bloom+probe+bloom to benefit
	}

	// Get source scan columns
	var scanCols map[string]bool
	switch s := source.(type) {
	case *catalogScanSource:
		scanCols = make(map[string]bool, len(s.requiredCols))
		for _, c := range s.requiredCols {
			scanCols[c] = true
		}
	case *scannerExecSource:
		scanCols = make(map[string]bool, len(s.requiredCols))
		for _, c := range s.requiredCols {
			scanCols[c] = true
		}
	}
	if len(scanCols) == 0 {
		return ops
	}

	// Find bloom filters that can be applied to the source scan (their key
	// columns all exist in the scan schema) and that are NOT already at the
	// front of the pipeline (i.e., there's a non-bloom op before them).
	firstNonBloom := -1
	for i, op := range ops {
		if _, ok := op.(*exec.BloomFilterOp); !ok {
			firstNonBloom = i
			break
		}
	}
	if firstNonBloom < 0 {
		return ops // all ops are blooms (unlikely)
	}

	var front, rest []exec.UnaryOperator
	for i, op := range ops {
		bf, isBF := op.(*exec.BloomFilterOp)
		if isBF && i > firstNonBloom {
			// This bloom is after a non-bloom op — check if it can be front-loaded
			allPresent := true
			for _, key := range bf.KeyColumns() {
				if !scanCols[key] {
					allPresent = false
					break
				}
			}
			if allPresent {
				front = append(front, op)
				continue
			}
		}
		rest = append(rest, op)
	}

	if len(front) == 0 {
		return ops
	}
	return append(front, rest...)
}

// attachBloomToScanSource installs a join's bloom scan filter on the probe
// side's catalog scan for row-group pruning — only where scanFilterTarget
// PROVES the probe key at the join is that scan's stored column and the
// bloom's values are in its stored type (#1677). ops are the operators
// between source and the join's probe, in pipeline order; valTypes is
// scanFilterValueTypes' answer for the join.
func attachBloomToScanSource(source exec.Source, ops []exec.UnaryOperator, bsf *exec.BloomScanFilter, valTypes map[string]batch.TypeID) {
	if s := scanFilterTarget(source, ops, bsf.Column, scanFilterValueType(valTypes, bsf.Column)); s != nil {
		s.SetBloomFilter(bsf)
	}
}

// attachDynamicFilterToScanSource installs a join's build-key min/max ranges
// on the probe side's catalog scan for row-group pruning, keeping only the
// ranges whose column and value type scanFilterTarget proves (#1677). ops and
// valTypes are as for attachBloomToScanSource.
func attachDynamicFilterToScanSource(source exec.Source, ops []exec.UnaryOperator, ranges []exec.DynamicRange, valTypes map[string]batch.TypeID) {
	var target *catalogScanSource
	var kept []exec.DynamicRange
	for _, r := range ranges {
		s := scanFilterTarget(source, ops, r.Column, scanFilterValueType(valTypes, r.Column))
		if s == nil || (target != nil && s != target) {
			continue
		}
		target = s
		kept = append(kept, r)
	}
	if target != nil {
		target.SetDynamicFilter(kept)
	}
}

// scanFilterValueTypes maps each probe key column of a built join to the type
// its build-key scan filters carry their values in
// (exec.HashJoin.ScanFilterValueTypes; leftKeys are the join's LeftKeys, in
// key order). A column named by two keys whose types are not one proved type
// maps to exec.KeyTypeUnresolved: the range BuildKeyRange returns per key
// names only the column, so the conservative answer covers both.
func scanFilterValueTypes(leftKeys []string, types []batch.TypeID) map[string]batch.TypeID {
	out := make(map[string]batch.TypeID, len(leftKeys))
	for i, k := range leftKeys {
		t := exec.KeyTypeUnresolved
		if i < len(types) {
			t = types[i]
		}
		if prev, seen := out[k]; seen && prev != t {
			t = exec.KeyTypeUnresolved
		}
		out[k] = t
	}
	return out
}

// scanFilterValueType is col's entry in valTypes, or exec.KeyTypeUnresolved.
func scanFilterValueType(valTypes map[string]batch.TypeID, col string) batch.TypeID {
	if t, ok := valTypes[col]; ok {
		return t
	}
	return exec.KeyTypeUnresolved
}

// findScanRowEstimate returns the total row estimate from scan nodes in a subtree.
// Used to pre-allocate hash join arena and index.
// groupKeyNDVEstimate resolves a GROUP-KEY cardinality estimate from the
// scan's merged-HLL column stats: the per-column NDVs' product (single
// column: the NDV itself), capped by the scan row estimate — the true
// group count can exceed neither. Returns 0 (no hint) when any key column
// lacks stats (synthetic __gb_expr keys, expression keys, missing HLL) or
// the input shape hides the scan (joins, subqueries): sizing then falls
// back to organic growth, which is never wrong, just slower.
func groupKeyNDVEstimate(child *logical.Node, groupByCols []string) int64 {
	if len(groupByCols) == 0 {
		return 0
	}
	n := child
	for n != nil && n.Type != logical.NodeScan {
		switch n.Type {
		case logical.NodeFilter, logical.NodeLimit, logical.NodeSort:
			if len(n.Children) != 1 {
				return 0
			}
			n = n.Children[0]
		default:
			return 0
		}
	}
	if n == nil || n.ScanColStats == nil {
		return 0
	}
	est := int64(1)
	for _, c := range groupByCols {
		cs, ok := n.ScanColStats[c]
		if !ok {
			// Stats keys carry catalog casing; group cols may be
			// SQL-normalized.
			for name, v := range n.ScanColStats {
				if strings.EqualFold(name, c) {
					cs, ok = v, true
					break
				}
			}
		}
		if !ok || cs.NDV <= 0 {
			return 0
		}
		// Overflow-safe product; anything past the row estimate is capped
		// below anyway.
		if est > (1<<62)/cs.NDV {
			est = 1 << 62
			break
		}
		est *= cs.NDV
	}
	if n.ScanRowEstimate > 0 && est > n.ScanRowEstimate {
		est = n.ScanRowEstimate
	}
	return est
}

// findScanRowBound is an upper bound on the rows node produces, when one can
// be proved from the catalog, and 0 otherwise. It is not an estimate: it holds
// only through operators that never produce more rows than they read — a
// filter, a projection with no set-returning item, a sort, a limit, DISTINCT —
// over a catalog table's scan, whose manifest row count bounds what the scan
// reads (deletes and samples only remove rows), and a set operation adds its
// arms' bounds. Anything else — a join, an aggregate (grouping sets can emit
// more groups than rows), a window, a table function, a recursive CTE — has
// no bound here. A key-only hash join build relies on it to choose its worker
// count under a budget (exec.HashJoin.BuildRowBound).
//
// scanRows is the bound for one catalog table's scan (0: none); the planner
// passes countedScanRows.
func findScanRowBound(node *logical.Node, scanRows func(*logical.Node) int64) int64 {
	if node == nil {
		return 0
	}
	switch node.Type {
	case logical.NodeScan:
		if node.TableName == "" || node.IsTableFunc || node.RecursiveCTE != nil || len(node.Children) > 0 {
			return 0
		}
		return max(scanRows(node), 0)
	case logical.NodeProject:
		if logical.ProjectsASet(node) || len(node.Children) != 1 {
			return 0
		}
		return findScanRowBound(node.Children[0], scanRows)
	case logical.NodeFilter, logical.NodeSort, logical.NodeLimit, logical.NodeDistinct:
		if len(node.Children) != 1 {
			return 0
		}
		return findScanRowBound(node.Children[0], scanRows)
	case logical.NodeUnion, logical.NodeIntersect, logical.NodeExcept:
		var total int64
		for _, c := range node.Children {
			b := findScanRowBound(c, scanRows)
			if b <= 0 {
				return 0
			}
			total += b
		}
		return total
	}
	return 0
}

// countedScanRows is the row count of the statement's pinned manifest for a
// catalog table's scan — the files the scan reads — when every file in it
// carries its count, and 0 otherwise. A file entry with NumRows 0 may hold
// rows: Catalog.AddFiles accepts an uncounted registration (cmd/security-bench
// writes one), and summing beside it would claim a bound below the rows the
// scan returns. Rows an ingester has not flushed are in no manifest and are
// not read. ScanRowEstimate is the plain sum, an estimate, and stays one.
func (p *Planner) countedScanRows(ctx context.Context) func(*logical.Node) int64 {
	return func(node *logical.Node) int64 {
		if p.Catalog == nil {
			return 0
		}
		m, err := p.GetManifest(ctx, node.TableName)
		if err != nil || m == nil {
			return 0
		}
		var total int64
		for _, part := range m.Partitions {
			for _, f := range part.Files {
				if f.NumRows <= 0 {
					return 0
				}
				total += f.NumRows
			}
		}
		return total
	}
}

func findScanRowEstimate(node *logical.Node) int64 {
	if node == nil {
		return 0
	}
	if node.Type == logical.NodeScan {
		return node.ScanRowEstimate
	}
	// For aggregates, row count is much smaller than scan (assume 10% or 2M max).
	// At SF100, high-cardinality GROUP BY (e.g. Q17: ~20M l_partkey values)
	// can produce millions of groups; 100K was too low and forced repeated
	// hash table doublings during execution.
	if node.Type == logical.NodeAggregate {
		est := findScanRowEstimate(node.Children[0])
		reduced := est / 10
		if reduced > 2_000_000 {
			reduced = 2_000_000
		}
		if reduced < 1 {
			reduced = 1
		}
		return reduced
	}
	var total int64
	for _, child := range node.Children {
		total += findScanRowEstimate(child)
	}
	return total
}

// extractColumnRefs extracts raw column name references from a string that
// may be a simple column ("l_shipdate"), a qualified column ("n1.n_name"),
// or an expression ("substr(l_shipdate, 1, 4)", "l_extendedprice * (1 - l_discount)").
// Returns the string itself if it's a simple/qualified column name.
func extractColumnRefs(s string) []string {
	// Simple or qualified column name: contains only alphanumerics, underscores, dots
	isSimple := true
	for _, c := range s {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.') {
			isSimple = false
			break
		}
	}
	if isSimple {
		return []string{s}
	}

	// Expression: extract identifier tokens that look like column references.
	// Tokenize by splitting on non-identifier characters, then filter out
	// SQL keywords and numeric literals.
	var refs []string
	seen := make(map[string]bool)
	start := -1
	for i, c := range s {
		isIdent := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '.' || (c >= '0' && c <= '9')
		if isIdent {
			if start == -1 {
				start = i
			}
		} else {
			if start >= 0 {
				tok := s[start:i]
				start = -1
				if isColumnRef(tok) && !seen[tok] {
					refs = append(refs, tok)
					seen[tok] = true
				}
			}
		}
	}
	if start >= 0 {
		tok := s[start:]
		if isColumnRef(tok) && !seen[tok] {
			refs = append(refs, tok)
			seen[tok] = true
		}
	}
	return refs
}

// isColumnRef returns true if a token looks like a column reference:
// not a number, not a SQL keyword, contains at least one underscore or letter.
func isColumnRef(tok string) bool {
	if len(tok) == 0 {
		return false
	}
	// Pure number
	allDigit := true
	for _, c := range tok {
		if c < '0' || c > '9' {
			allDigit = false
			break
		}
	}
	if allDigit {
		return false
	}
	// SQL keywords to skip
	lower := strings.ToLower(tok)
	switch lower {
	case "case", "when", "then", "else", "end", "and", "or", "not", "in",
		"is", "null", "true", "false", "like", "between", "as", "asc", "desc":
		return false
	}
	return true
}
