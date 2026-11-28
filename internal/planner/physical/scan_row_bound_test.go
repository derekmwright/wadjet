// SPDX-License-Identifier: MIT

package physical

import (
	"testing"

	"github.com/derekmwright/wadjet/internal/planner/logical"
	plansql "github.com/derekmwright/wadjet/internal/planner/sql"
)

// TestFindScanRowBound: the build-side row bound a key-only join chooses its
// worker count from holds only through operators that never add rows, over a
// catalog table's scan; everything else has none (#1706, line 1706p round 3).
func TestFindScanRowBound(t *testing.T) {
	scan := func(rows int64) *logical.Node {
		return &logical.Node{Type: logical.NodeScan, TableName: "t", ScanRowEstimate: rows}
	}
	over := func(typ logical.NodeType, kids ...*logical.Node) *logical.Node {
		return &logical.Node{Type: typ, Children: kids}
	}
	srf := over(logical.NodeProject, scan(100))
	srf.Projections = []logical.Projection{{ASTExpr: &plansql.FuncCallNode{Name: "unnest"}}}
	agg := over(logical.NodeAggregate, scan(100))
	tf := scan(100)
	tf.IsTableFunc = true
	join := over(logical.NodeJoin, scan(100), scan(50))
	join.JoinType = "inner"
	for _, c := range []struct {
		name string
		node *logical.Node
		want int64
	}{
		{"scan", scan(100), 100},
		{"filter-project-sort-limit-distinct", over(logical.NodeDistinct, over(logical.NodeLimit,
			over(logical.NodeSort, over(logical.NodeProject, over(logical.NodeFilter, scan(100)))))), 100},
		{"union of bounded arms", over(logical.NodeUnion, scan(100), over(logical.NodeFilter, scan(50))), 150},
		{"except", over(logical.NodeExcept, scan(100), scan(50)), 150},
		{"a set-returning projection", srf, 0},
		{"an aggregate", agg, 0},
		{"a join", join, 0},
		{"a table function", tf, 0},
		{"a union with an unbounded arm", over(logical.NodeUnion, scan(100), agg), 0},
		{"an empty table's scan", scan(0), 0},
		{"nil", nil, 0},
	} {
		if got := findScanRowBound(c.node, func(n *logical.Node) int64 { return n.ScanRowEstimate }); got != c.want {
			t.Errorf("%s: findScanRowBound = %d, want %d", c.name, got, c.want)
		}
	}
}
