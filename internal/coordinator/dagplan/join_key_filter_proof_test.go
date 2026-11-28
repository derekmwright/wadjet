// SPDX-License-Identifier: AGPL-3.0-only

package dagplan

import (
	"context"
	"testing"

	"github.com/derekmwright/wadjet/internal/planner/physical"
	"github.com/derekmwright/wadjet/internal/storage/catalog"
	"github.com/derekmwright/wadjet/internal/storage/objstore"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

// The join-key filter proof (#1677, line s), pinned per planning site on
// hand-built stages over a catalog whose columns carry every key class the
// filters meet. Each site has a CONTROL that marks (a proved pair) and
// negatives that are that control with exactly one thing changed: a target or
// emitter column of another stored type, a masked or denied column, a name a
// projection computes, a promotion in the join. Every negative asserts the
// refusal counter moved, so "did not mark" is the proof refusing and not some
// other gate.

func jkfCatalog(t *testing.T) (*catalog.Catalog, context.Context) {
	t.Helper()
	ctx := context.Background()
	cat := catalog.NewWithStore(objstore.NewMemStore(), "test")
	if err := cat.Init(ctx); err != nil {
		t.Fatal(err)
	}
	dec := func(n string) parquet.Column {
		return parquet.Column{Name: n, Type: parquet.TypeDecimal, Precision: 10, Scale: 2}
	}
	tables := map[string][]parquet.Column{
		"fk": {{Name: "f_i4", Type: parquet.TypeInt32}, {Name: "f_i8", Type: parquet.TypeInt64}, dec("f_dec"),
			{Name: "f_ts", Type: parquet.TypeTimestamp}, {Name: "f_date", Type: parquet.TypeDate}, {Name: "f_flag", Type: parquet.TypeString}},
		"mid": {{Name: "m_id", Type: parquet.TypeInt32}, {Name: "m_id8", Type: parquet.TypeInt64}, {Name: "m_k4", Type: parquet.TypeInt32},
			{Name: "m_k8", Type: parquet.TypeInt64}, dec("m_dec"), {Name: "m_ts", Type: parquet.TypeTimestamp}, {Name: "m_date", Type: parquet.TypeDate}},
		"dim": {{Name: "d_k4", Type: parquet.TypeInt32}, {Name: "d_k8", Type: parquet.TypeInt64}, {Name: "d_date", Type: parquet.TypeDate},
			{Name: "d_name", Type: parquet.TypeString}},
	}
	for name, cols := range tables {
		if err := cat.CreateTable(ctx, name, parquet.Schema{Columns: cols}, nil); err != nil {
			t.Fatal(err)
		}
	}
	return cat, ctx
}

// jkfCascade is the Q21-class cascade shape: fact fk probed by mid (primary
// build), dim (tiny, filtered) a chained build keyed on a mid column. Hop A:
// dim.<dimKey> -> mid.<midStream>; hop B: mid.<midKey> -> fk.<factKey>.
func jkfCascade(factKey, midKey, midStream, dimKey string) []Stage {
	return []Stage{
		{ID: "scan-f", Type: StageScan, TableName: "fk", ScanFiles: []string{"f"},
			FilterExprs: []string{"f_flag = 'x'"}, Columns: []string{factKey, "f_flag"}, EstimatedRows: 600_000_000},
		{ID: "scan-m", Type: StageScan, TableName: "mid", ScanFiles: []string{"f"},
			Columns: []string{midKey, midStream}, EstimatedRows: 1_000_000},
		{ID: "scan-d", Type: StageScan, TableName: "dim", ScanFiles: []string{"f"},
			FilterExprs: []string{"d_name = 'X'"}, Columns: []string{dimKey, "d_name"}, EstimatedRows: 25},
		{ID: "join", Type: StageHashJoin, JoinType: "inner",
			JoinLeftKeys: []string{factKey}, JoinRightKeys: []string{midKey},
			LeftDepStage: "scan-f", RightDepStage: "scan-m",
			Dependencies: []string{"scan-f", "scan-m", "scan-d"},
			ChainedJoins: []ChainedJoinSpec{{JoinType: "inner",
				JoinLeftKeys: []string{midStream}, JoinRightKeys: []string{dimKey}, BuildDepStage: "scan-d"}},
		},
	}
}

func jkfCascadeMarked(stages []Stage) bool {
	for i := range stages {
		if len(stages[i].ConsumeDynamicFilters) > 0 || len(stages[i].EmitDynamicFilters) > 0 {
			return true
		}
	}
	return false
}

func TestFilterKeyProofCascade(t *testing.T) {
	cat, ctx := jkfCatalog(t)
	run := func(stages []Stage) (marked bool, refused int64) {
		before := JoinKeyFilterRefusals.Load()
		NewStagePlanner(physical.NewPlanner(cat)).markDimensionCascade(ctx, stages)
		return jkfCascadeMarked(stages), JoinKeyFilterRefusals.Load() - before
	}
	controls := map[string][4]string{
		"int32 both hops":  {"f_i4", "m_id", "m_k4", "d_k4"},
		"int64 hop A":      {"f_i4", "m_id", "m_k8", "d_k8"},
		"date hop A":       {"f_i4", "m_id", "m_date", "d_date"},
		"int64 hop B":      {"f_i8", "m_id8", "m_k4", "d_k4"},
		"date hop B":       {"f_date", "m_date", "m_k4", "d_k4"},
		"qualified spells": {"fk.f_i4", "mid.m_id", "mid.m_k4", "dim.d_k4"},
	}
	for name, k := range controls {
		t.Run("control/"+name, func(t *testing.T) {
			stages := jkfCascade(k[0], k[1], k[2], k[3])
			// Columns carry bare names; join keys may be qualified.
			for i := range stages[:3] {
				for j, c := range stages[i].Columns {
					stages[i].Columns[j] = baseColName(c)
				}
			}
			if marked, _ := run(stages); !marked {
				t.Fatal("a proved pair did not mark: every negative below is vacuous")
			}
		})
	}
	negatives := map[string]struct {
		keys   [4]string
		mutate func([]Stage)
	}{
		"hop A target NUMERIC, emitter int32":  {[4]string{"f_i4", "m_id", "m_dec", "d_k4"}, nil},
		"hop A target TIMESTAMP, emitter DATE": {[4]string{"f_i4", "m_id", "m_ts", "d_date"}, nil},
		"hop A target int64, emitter int32":    {[4]string{"f_i4", "m_id", "m_k8", "d_k4"}, nil},
		"hop A target int32, emitter int64":    {[4]string{"f_i4", "m_id", "m_k4", "d_k8"}, nil},
		"hop B target NUMERIC, emitter int32":  {[4]string{"f_dec", "m_id", "m_k4", "d_k4"}, nil},
		"hop B target TIMESTAMP, emitter DATE": {[4]string{"f_ts", "m_date", "m_k4", "d_k4"}, nil},
		"hop B target int64, emitter int32":    {[4]string{"f_i8", "m_id", "m_k4", "d_k4"}, nil},
		"hop B target int32, emitter int64":    {[4]string{"f_i4", "m_id8", "m_k4", "d_k4"}, nil},
		"hop A emitter STRING":                 {[4]string{"f_i4", "m_id", "m_k4", "d_name"}, nil},
		"hop A target masked": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[1].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "m_id", Name: "m_id"}, {Expr: "CAST(3 AS INTEGER)", Name: "m_k4"}}
		}},
		"hop A target denied": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[1].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "m_id", Name: "m_id"}}
		}},
		"hop A emitter masked": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[2].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(1 AS INTEGER)", Name: "d_k4"}, {Expr: "d_name", Name: "d_name"}}
		}},
		"hop B target masked": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[0].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(3 AS INTEGER)", Name: "f_i4"}, {Expr: "f_flag", Name: "f_flag"}}
		}},
		"hop B emitter masked": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[1].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(4 AS INTEGER)", Name: "m_id"}, {Expr: "m_k4", Name: "m_k4"}}
		}},
		"hop A target computed by a projection": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[1].ProjectExprs = []physical.ProjectExprSpec{{Expr: "m_id", Name: "m_id"}, {Expr: "m_k4 + 1", Name: "m_k4"}}
		}},
		"hop B target renamed onto": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[0].ProjectExprs = []physical.ProjectExprSpec{{Expr: "f_i8", Name: "f_i4"}, {Expr: "f_flag", Name: "f_flag"}}
		}},
		"hop A promoted in the join": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[3].ChainedJoins[0].JoinKeyTypes = []parquet.TypeID{parquet.TypeInt64}
		}},
		"hop B promoted in the join": {[4]string{"f_i4", "m_id", "m_k4", "d_k4"}, func(s []Stage) {
			s[3].JoinKeyTypes = []parquet.TypeID{parquet.TypeInt64}
		}},
	}
	for name, n := range negatives {
		t.Run("refused/"+name, func(t *testing.T) {
			stages := jkfCascade(n.keys[0], n.keys[1], n.keys[2], n.keys[3])
			if n.mutate != nil {
				n.mutate(stages)
			}
			marked, refused := run(stages)
			if marked {
				t.Fatalf("marked an unproved pair: %+v / %+v", stages[1].ConsumeDynamicFilters, stages[0].ConsumeDynamicFilters)
			}
			if refused == 0 {
				t.Fatal("the proof did not refuse it: some other gate stopped the shape, so this negative tests nothing")
			}
		})
	}
	t.Run("unresolved pair type agrees", func(t *testing.T) {
		stages := jkfCascade("f_i4", "m_id", "m_k4", "d_k4")
		stages[3].ChainedJoins[0].JoinKeyTypes = []parquet.TypeID{keyTypeUnresolved}
		stages[3].JoinKeyTypes = []parquet.TypeID{parquet.TypeInt32}
		if marked, _ := run(stages); !marked {
			t.Fatal("an unresolved or equal pair type is no promotion and must mark")
		}
	})
}

// jkfSemiAntiFromJoin is semiAntiFixture with the probe source S a JOIN (no
// table), so its key's type is proved through the semi join's own probe
// declaration.
func jkfSemiAntiFromJoin(probeDecl []parquet.Column) []Stage {
	st := semiAntiFixture("l_orderkey")
	st = append(st, Stage{ID: "probe-join", Type: StageHashJoin, JoinType: "inner",
		JoinLeftKeys: []string{"o_orderkey"}, JoinRightKeys: []string{"c_custkey"},
		LeftDepStage: "probe-src", RightDepStage: "probe-src",
		Dependencies: []string{"probe-src"}})
	for i := 3; i <= 4; i++ {
		st[i].LeftDepStage = "probe-join"
		st[i].Dependencies = []string{"probe-join", "rp"}
		st[i].JoinProbeSchema = probeDecl
	}
	return st
}

func TestFilterKeyProofSemiAnti(t *testing.T) {
	cat, ctx := setupTPCHCatalog(t)
	run := func(stages []Stage) (marked bool, refused int64) {
		before := JoinKeyFilterRefusals.Load()
		NewStagePlanner(physical.NewPlanner(cat)).markSemiAntiBuildFilters(ctx, stages)
		_, consumers := findSemiAntiMarks(stages)
		return len(consumers) > 0, JoinKeyFilterRefusals.Load() - before
	}
	t.Run("control/scan source", func(t *testing.T) {
		if marked, _ := run(semiAntiFixture("l_orderkey")); !marked {
			t.Fatal("control did not mark")
		}
	})
	t.Run("control/join source declared int32", func(t *testing.T) {
		st := jkfSemiAntiFromJoin([]parquet.Column{{Name: "o_orderkey", Type: parquet.TypeInt32}})
		if marked, _ := run(st); !marked {
			t.Fatal("a join source whose key the probe declaration types as the build's int32 must mark")
		}
	})
	negatives := map[string]func() []Stage{
		"join source undeclared": func() []Stage { return jkfSemiAntiFromJoin(nil) },
		"join source declared int64": func() []Stage {
			return jkfSemiAntiFromJoin([]parquet.Column{{Name: "o_orderkey", Type: parquet.TypeInt64}})
		},
		"join source declared NUMERIC": func() []Stage {
			return jkfSemiAntiFromJoin([]parquet.Column{{Name: "o_orderkey", Type: parquet.TypeDecimal, Precision: 10, Scale: 2}})
		},
		"build target masked": func() []Stage {
			st := semiAntiFixture("l_orderkey")
			st[0].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(3 AS INTEGER)", Name: "l_orderkey"}, {Expr: "l_suppkey", Name: "l_suppkey"}}
			return st
		},
		"scan source masked": func() []Stage {
			st := semiAntiFixture("l_orderkey")
			st[2].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(3 AS INTEGER)", Name: "o_orderkey"}}
			return st
		},
		"promoted in the join": func() []Stage {
			st := semiAntiFixture("l_orderkey")
			st[3].JoinKeyTypes = []parquet.TypeID{parquet.TypeInt64}
			st[4].JoinKeyTypes = []parquet.TypeID{parquet.TypeInt64}
			return st
		},
	}
	for name, mk := range negatives {
		t.Run("refused/"+name, func(t *testing.T) {
			marked, refused := run(mk())
			if marked {
				t.Fatal("marked an unproved pair")
			}
			if refused == 0 {
				t.Fatal("the proof did not refuse it: this negative tests nothing")
			}
		})
	}
}

// jkfDynamic is the opt-in dynamic filter's shape: a shuffled inner join, a
// filtered build leaf, a probe leaf.
func jkfDynamic() []Stage {
	return []Stage{
		{ID: "scan-p", Type: StageScan, TableName: "fk", ScanFiles: []string{"f"},
			Columns: []string{"f_i4"}, EstimatedRows: 1_000_000},
		{ID: "scan-b", Type: StageScan, TableName: "mid", ScanFiles: []string{"f"},
			FilterExprs: []string{"m_k4 = 3"}, Columns: []string{"m_id", "m_k4"}, EstimatedRows: 1000},
		{ID: "join", Type: StageHashJoin, JoinType: "inner",
			JoinLeftKeys: []string{"f_i4"}, JoinRightKeys: []string{"m_id"},
			LeftDepStage: "scan-p", RightDepStage: "scan-b",
			Dependencies: []string{"scan-p", "scan-b"}},
	}
}

func TestFilterKeyProofDynamicFilter(t *testing.T) {
	cat, ctx := jkfCatalog(t)
	run := func(stages []Stage) (marked bool, refused int64) {
		before := JoinKeyFilterRefusals.Load()
		p := NewStagePlanner(physical.NewPlanner(cat))
		p.DynamicFiltersEnabled = true
		p.applyDynamicFilters(ctx, stages)
		return len(stages[0].ConsumeDynamicFilters) > 0, JoinKeyFilterRefusals.Load() - before
	}
	t.Run("control", func(t *testing.T) {
		if marked, _ := run(jkfDynamic()); !marked {
			t.Fatal("control did not mark")
		}
	})
	negatives := map[string]func([]Stage){
		"probe target masked": func(s []Stage) {
			s[0].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(3 AS INTEGER)", Name: "f_i4"}}
		},
		"build emitter masked": func(s []Stage) {
			s[1].SecurityProjectExprs = []physical.ProjectExprSpec{{Expr: "CAST(4 AS INTEGER)", Name: "m_id"}, {Expr: "m_k4", Name: "m_k4"}}
		},
		"probe target computed": func(s []Stage) {
			s[0].ProjectExprs = []physical.ProjectExprSpec{{Expr: "f_i4 + 1", Name: "f_i4"}}
		},
		"promoted in the join": func(s []Stage) {
			s[2].JoinKeyTypes = []parquet.TypeID{parquet.TypeInt64}
		},
	}
	for name, mutate := range negatives {
		t.Run("refused/"+name, func(t *testing.T) {
			st := jkfDynamic()
			mutate(st)
			marked, refused := run(st)
			if marked {
				t.Fatal("marked an unproved pair")
			}
			if refused == 0 {
				t.Fatal("the proof did not refuse it: this negative tests nothing")
			}
		})
	}
}
