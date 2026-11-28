// SPDX-License-Identifier: AGPL-3.0-only

package coordinator

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/derekmwright/wadjet/internal/auth"
	"github.com/derekmwright/wadjet/internal/coordinator/dagplan"
	"github.com/derekmwright/wadjet/internal/engine/exec"
	"github.com/derekmwright/wadjet/internal/worker"
	"github.com/derekmwright/wadjet/wadjet"
)

// A FILTER BUILT FROM ONE SIDE'S JOIN-KEY VALUES IS APPLIED TO THE OTHER
// SIDE'S SCAN ONLY WHEN BOTH ARE THE SAME STORED COLUMN TYPE (#1677, line s).
//
// The stage DAG plans three such filters: the dimension bloom cascade
// (markDimensionCascade, on by default), the opt-in dynamic filter
// (applyDynamicFilters, Config.DynamicFilters) and the semi/anti build filter
// (markSemiAntiBuildFilters). Each ships a key set (range + integer bloom)
// from an EMITTER column to a TARGET scan column, and the target scan prunes
// row groups and drops rows against it in the target's own STORED
// representation. A key set typed by the emitter's column alone is read in the
// wrong unit when the target column has another type (an int bloom against an
// unscaled DECIMAL, DATE days against TIMESTAMP milliseconds) or when the
// target name is not the stored column (a derived table that computes or
// renames it, a column mask policy): every row can be dropped.
//
// This table forms each filter's shape over every cross-type key pair the join
// accepts, in both directions, on hop A and hop B of the cascade, through
// derived tables, under masks, plus the same-type controls that must keep the
// filter, on every arm, against PostgreSQL 17.11's answers. Each cell records
// which filters the DAG PLANNED for it (the process-wide counters), so a
// "right" answer on a DAG arm is known to have crossed the filter or not.
//
// Fixture (masked copies zbm/zdm/zfm/zbi are views in PostgreSQL):
//
//	zr(r4 int, r8 bigint, rflag)                    rflag='y' only on r=2
//	zd(k4, k8, km numeric(10,2), kf double, kd date, kts timestamp, ks text,
//	   kr int = k+5, rk4 int, rk8 bigint, flag)     k=1..10, flag='x' only on k=3
//	zb(id, id8, idm, idd, idts, dk4, dk8, dkm, dkm3 numeric(12,3), dkf, dkd,
//	   dkts, dks, dkr)                              id=1..20, dk=((id-1)%10)+1
//	zf(fid, bid, b8, bm, bf, bdd, bts)              fid=1..200, bid=(fid%20)+1

const z77Answers = "testdata/arc_1677s_join_key_filter_types_pg17.tsv"

func z77Date(off int) string {
	return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, off).Format("2006-01-02")
}

// z77DDL is the fixture, in the spelling both engines accept. masks=true adds
// the masked copies as TABLES (the engine; the policy masks them); masks=false
// adds them as views carrying the masked value (PostgreSQL's reference).
func z77DDL(engine bool) []string {
	var out []string
	out = append(out,
		"CREATE TABLE zr (r4 INTEGER, r8 BIGINT, rflag VARCHAR)",
		"CREATE TABLE zd (k4 INTEGER, k8 BIGINT, km NUMERIC(10,2), kf DOUBLE PRECISION, kd DATE, kts TIMESTAMP, ks TEXT, kr INTEGER, rk4 INTEGER, rk8 BIGINT, flag VARCHAR)",
		"CREATE TABLE zb (id INTEGER, id8 BIGINT, idm NUMERIC(10,2), idd DATE, idts TIMESTAMP, dk4 INTEGER, dk8 BIGINT, dkm NUMERIC(10,2), dkm3 NUMERIC(12,3), dkf DOUBLE PRECISION, dkd DATE, dkts TIMESTAMP, dks TEXT, dkr INTEGER)",
		"CREATE TABLE zf (fid INTEGER, bid INTEGER, b8 BIGINT, bm NUMERIC(10,2), bf DOUBLE PRECISION, bdd DATE, bts TIMESTAMP)",
	)
	var v []string
	for r := 1; r <= 4; r++ {
		fl := "n"
		if r == 2 {
			fl = "y"
		}
		v = append(v, fmt.Sprintf("(%d, %d, '%s')", r, r, fl))
	}
	out = append(out, "INSERT INTO zr VALUES "+strings.Join(v, ", "))
	v = nil
	for k := 1; k <= 10; k++ {
		fl := "n"
		if k == 3 {
			fl = "x"
		}
		rk := ((k - 1) % 4) + 1
		v = append(v, fmt.Sprintf("(%d, %d, %d.00, %d.0, DATE '%s', TIMESTAMP '%s 00:00:00', '%d', %d, %d, %d, '%s')",
			k, k, k, k, z77Date(k-1), z77Date(k-1), k, k+5, rk, rk, fl))
	}
	out = append(out, "INSERT INTO zd VALUES "+strings.Join(v, ", "))
	v = nil
	for id := 1; id <= 20; id++ {
		dk := ((id - 1) % 10) + 1
		dkr := 0
		if id <= 5 {
			dkr = 3
		}
		v = append(v, fmt.Sprintf("(%d, %d, %d.00, DATE '%s', TIMESTAMP '%s 00:00:00', %d, %d, %d.00, %d.000, %d.0, DATE '%s', TIMESTAMP '%s 00:00:00', '%d', %d)",
			id, id, id, z77Date(id-1), z77Date(id-1), dk, dk, dk, dk, dk, z77Date(dk-1), z77Date(dk-1), dk, dkr))
	}
	out = append(out, "INSERT INTO zb VALUES "+strings.Join(v, ", "))
	v = nil
	for fid := 1; fid <= 200; fid++ {
		bid := (fid % 20) + 1
		v = append(v, fmt.Sprintf("(%d, %d, %d, %d.00, %d.0, DATE '%s', TIMESTAMP '%s 00:00:00')",
			fid, bid, bid, bid, bid, z77Date(bid-1), z77Date(bid-1)))
	}
	out = append(out, "INSERT INTO zf VALUES "+strings.Join(v, ", "))
	if engine {
		// The masked copies are real tables; the analyst's policy masks them.
		out = append(out,
			"CREATE TABLE zbm (id INTEGER, dk4 INTEGER)",
			"CREATE TABLE zbi (id INTEGER, dk4 INTEGER)",
			"CREATE TABLE zdm (k4 INTEGER, flag VARCHAR)",
			"CREATE TABLE zfm (fid INTEGER, bid INTEGER)",
			"INSERT INTO zbm SELECT id, dk4 FROM zb",
			"INSERT INTO zbi SELECT id, dk4 FROM zb",
			"INSERT INTO zdm SELECT k4, flag FROM zd",
			"INSERT INTO zfm SELECT fid, bid FROM zf",
		)
	} else {
		out = append(out,
			"CREATE VIEW zbm AS SELECT id, CAST(3 AS INTEGER) AS dk4 FROM zb",
			"CREATE VIEW zbi AS SELECT CAST(4 AS INTEGER) AS id, dk4 FROM zb",
			"CREATE VIEW zdm AS SELECT CAST(1 AS INTEGER) AS k4, flag FROM zd",
			"CREATE VIEW zfm AS SELECT fid, CAST(3 AS INTEGER) AS bid FROM zf",
		)
	}
	return out
}

// z77Provider masks the four copies for the analyst; everything else is open.
func z77Provider(t *testing.T) *auth.Provider {
	t.Helper()
	mask := func(table, col, val string) auth.PolicyRule {
		return auth.PolicyRule{
			ID: "z77-" + table, EffectStr: "allow", Priority: 10,
			Subjects:    []auth.Condition{{Attribute: "subject.role", Op: "eq", Value: "analyst"}},
			Resources:   []auth.Condition{{Attribute: "resource.name", Op: "eq", Value: table}},
			Actions:     []auth.Action{auth.ActionRead},
			Obligations: []auth.Obligation{{Type: "mask_column", Target: col, Value: val}},
		}
	}
	rules := []auth.PolicyRule{
		mask("zbm", "dk4", "CAST(3 AS INTEGER)"),
		mask("zbi", "id", "CAST(4 AS INTEGER)"),
		mask("zdm", "k4", "CAST(1 AS INTEGER)"),
		mask("zfm", "bid", "CAST(3 AS INTEGER)"),
	}
	for _, tb := range []string{"zr", "zd", "zb", "zf"} {
		rules = append(rules, auth.PolicyRule{
			ID: "z77-open-" + tb, EffectStr: "allow", Priority: 10,
			Subjects:  []auth.Condition{{Attribute: "subject.role", Op: "eq", Value: "analyst"}},
			Resources: []auth.Condition{{Attribute: "resource.name", Op: "eq", Value: tb}},
			Actions:   []auth.Action{auth.ActionRead},
		})
	}
	evaluator := auth.NewPolicyEvaluator([]auth.AccessControlPolicy{{
		Name: "z77-policy", Version: 1, Enabled: true, Rules: rules,
	}})
	authn, authz := auth.New(auth.Config{
		Enabled: true,
		APIKeys: []auth.APIKeyDef{{Key: "z77-analyst", Name: "analyst", Role: "analyst"}},
		Roles:   []auth.RoleConfig{{Name: "analyst", Tables: []string{"*"}, Allow: []string{"read"}}},
	})
	p := auth.NewProvider(authn, authz, nil, nil)
	p.UpdateWithEvaluator(authn, authz, nil, evaluator)
	return p
}

type z77Cell struct {
	name, sql string
	// family names the filter the shape forms: cascade, dynfilter, semianti.
	family string
	// keep: a proved pair (one stored column type, the stored column on both
	// ends) whose filter must stay planned at the tip; every other cell must
	// plan none of the three filters.
	keep bool
}

func z77Cells() []z77Cell {
	var out []z77Cell
	add := func(family, name, sql string, keep bool) {
		out = append(out, z77Cell{name: family + "/" + name, sql: sql, family: family, keep: keep})
	}
	same := map[string]bool{"dk4~k4": true, "dk8~k8": true, "dkd~kd": true,
		"bid~id": true, "b8~id8": true, "bdd~idd": true}
	// Hop A: D=zd emits its key, B0=zb consumes on the target column.
	for _, tc := range []string{"dk4", "dk8", "dkm", "dkm3", "dkf", "dkd", "dkts", "dks"} {
		for _, ec := range []string{"k4", "k8", "km", "kf", "kd", "kts", "ks"} {
			add("cascade", "hopA/"+tc+"~"+ec, fmt.Sprintf(
				"SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.bid = zb.id JOIN zd ON zb.%s = zd.%s WHERE zd.flag = 'x'", tc, ec),
				same[tc+"~"+ec])
		}
	}
	// Hop B: B0=zb emits its key, T=zf consumes on the target column.
	for _, tc := range []string{"bid", "b8", "bm", "bf", "bdd", "bts"} {
		for _, ec := range []string{"id", "id8", "idm", "idd", "idts"} {
			add("cascade", "hopB/"+tc+"~"+ec, fmt.Sprintf(
				"SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.%s = zb.%s JOIN zd ON zb.dk4 = zd.k4 WHERE zd.flag = 'x'", tc, ec),
				same[tc+"~"+ec])
		}
	}
	// Four tables: zr -> zd -> zb -> zf, the transitive chain.
	for _, p := range [][3]string{
		{"rk4~r4", "zb.dk4 = zd.k4", "zd.rk4 = zr.r4"},
		{"rk8~r8", "zb.dk4 = zd.k4", "zd.rk8 = zr.r8"},
		{"rk4~r8", "zb.dk4 = zd.k4", "zd.rk4 = zr.r8"},
		{"rk8~r4", "zb.dk4 = zd.k4", "zd.rk8 = zr.r4"},
		{"dkm~k4", "zb.dkm = zd.k4", "zd.rk4 = zr.r4"},
		{"dkts~kd", "zb.dkts = zd.kd", "zd.rk4 = zr.r4"},
		{"dk8~k4", "zb.dk8 = zd.k4", "zd.rk4 = zr.r4"},
	} {
		add("cascade", "four/"+p[0], fmt.Sprintf(
			"SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.bid = zb.id JOIN zd ON %s JOIN zr ON %s WHERE zr.rflag = 'y'", p[1], p[2]),
			p[0] == "rk4~r4" || p[0] == "rk8~r8")
	}
	tail := " WHERE zd.flag = 'x'"
	// Through a derived table that computes, renames or casts the key.
	add("cascade", "derived/target_computed", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id, dk4 + 1 AS dk4 FROM zb) b ON zf.bid = b.id JOIN zd ON b.dk4 = zd.k4"+tail, false)
	// A rename the planner resolves to the source column is the stored
	// column (the join key is rewritten to zb.dkr): a proved pair.
	add("cascade", "derived/target_rename", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id, dkr AS dk4 FROM zb) b ON zf.bid = b.id JOIN zd ON b.dk4 = zd.k4"+tail, true)
	add("cascade", "derived/target_rename_swap", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id, dkr AS dk4, dk4 AS dkr FROM zb) b ON zf.bid = b.id JOIN zd ON b.dk4 = zd.k4"+tail, true)
	add("cascade", "derived/target_cast", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id, CAST(dk4 AS BIGINT) AS dkx FROM zb) b ON zf.bid = b.id JOIN zd ON b.dkx = zd.k8"+tail, false)
	add("cascade", "derived/target_passthrough", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id, dk4 FROM zb) b ON zf.bid = b.id JOIN zd ON b.dk4 = zd.k4"+tail, true)
	add("cascade", "derived/emitter_computed", "SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.bid = zb.id JOIN (SELECT k4 + 1 AS k4, flag FROM zd) d ON zb.dk4 = d.k4 WHERE d.flag = 'x'", false)
	add("cascade", "derived/emitter_rename", "SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.bid = zb.id JOIN (SELECT kr AS k4, flag FROM zd) d ON zb.dk4 = d.k4 WHERE d.flag = 'x'", true)
	add("cascade", "derived/hopB_target_computed", "SELECT COUNT(*) AS n FROM (SELECT fid, bid + 1 AS bid FROM zf) f JOIN zb ON f.bid = zb.id JOIN zd ON zb.dk4 = zd.k4"+tail, false)
	add("cascade", "derived/hopB_emitter_computed", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id + 1 AS id, dk4 FROM zb) b ON zf.bid = b.id JOIN zd ON b.dk4 = zd.k4"+tail, false)
	// Under a column mask on the target or the emitter (run as the analyst).
	add("cascade", "mask/target_hopA", "SELECT COUNT(*) AS n FROM zf JOIN zbm ON zf.bid = zbm.id JOIN zd ON zbm.dk4 = zd.k4"+tail, false)
	add("cascade", "mask/emitter_hopA", "SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.bid = zb.id JOIN zdm ON zb.dk4 = zdm.k4 WHERE zdm.flag = 'x'", false)
	add("cascade", "mask/target_hopB", "SELECT COUNT(*) AS n FROM zfm JOIN zb ON zfm.bid = zb.id JOIN zd ON zb.dk4 = zd.k4"+tail, false)
	add("cascade", "mask/emitter_hopB", "SELECT COUNT(*) AS n FROM zf JOIN zbi ON zf.bid = zbi.id JOIN zd ON zbi.dk4 = zd.k4"+tail, false)
	// The opt-in dynamic filter: two tables, a selective build. These shapes
	// plan NO dynamic filter at base 1e35fd79 on any arm (applyDynamicFilters
	// looks the catalog up with the join's qualified key spelling, "zb.id",
	// and finds nothing), so they gate answers only; the dynamic filter's
	// planned controls are the semi/anti cells on dag-dynfilters-shuffled.
	for _, tc := range []string{"bid", "b8", "bm", "bdd", "bts"} {
		for _, ec := range []string{"id", "id8", "idm", "idd"} {
			add("dynfilter", tc+"~"+ec, fmt.Sprintf(
				"SELECT COUNT(*) AS n FROM zf JOIN zb ON zf.%s = zb.%s WHERE zb.dk4 = 3", tc, ec),
				false)
		}
	}
	add("dynfilter", "mask/target", "SELECT COUNT(*) AS n FROM zfm JOIN zb ON zfm.bid = zb.id WHERE zb.dk4 = 3", false)
	add("dynfilter", "mask/emitter", "SELECT COUNT(*) AS n FROM zf JOIN zbi ON zf.bid = zbi.id WHERE zbi.dk4 = 3", false)
	add("dynfilter", "derived/target_computed", "SELECT COUNT(*) AS n FROM (SELECT fid, bid + 1 AS bid FROM zf) f JOIN zb ON f.bid = zb.id WHERE zb.dk4 = 3", false)
	add("dynfilter", "derived/emitter_computed", "SELECT COUNT(*) AS n FROM zf JOIN (SELECT id + 1 AS id, dk4 FROM zb) b ON zf.bid = b.id WHERE b.dk4 = 3", false)
	// The semi/anti build filter: two semi/anti builds over one raw table,
	// probed by a filtered scan (Q21's shape).
	for _, p := range [][2]string{{"bid", "id"}, {"b8", "id8"}, {"bid", "id8"}, {"b8", "id"}, {"bm", "id"}, {"bid", "idm"}, {"bts", "idd"}, {"bdd", "idts"}} {
		add("semianti", p[0]+"~"+p[1], fmt.Sprintf(
			"SELECT COUNT(*) AS n FROM zf WHERE zf.fid <= 150 AND EXISTS (SELECT 1 FROM zb b2 WHERE b2.%[2]s = zf.%[1]s AND b2.dk4 <> zf.fid) "+
				"AND NOT EXISTS (SELECT 1 FROM zb b3 WHERE b3.%[2]s = zf.%[1]s AND b3.dk4 <> zf.fid AND b3.dk8 > b3.dk4)", p[0], p[1]),
			p == [2]string{"bid", "id"} || p == [2]string{"b8", "id8"})
	}
	return out
}

// z77KnownDefects lists (cell, arm) answers that are not PostgreSQL's for a
// reason outside the stage-DAG join-key filters, each with its exact answer: a
// listed cell that moves, in either direction, fails.
//
//   - The asynchronous door refuses every statement over a masked table
//     (0A000), at base and at tip, whatever the shape.
var z77KnownDefects = func() map[string]string {
	out := map[string]string{}
	for _, c := range []string{"cascade/mask/target_hopA", "cascade/mask/emitter_hopA", "cascade/mask/target_hopB",
		"cascade/mask/emitter_hopB", "dynfilter/mask/target", "dynfilter/mask/emitter"} {
		out[c+"|async"] = "ERR 0A000"
	}
	return out
}()

// z77Counters reads the three planner counters.
func z77Counters() [3]int64 {
	return [3]int64{dagplan.DimensionCascadesPlanned.Load(), dagplan.DynamicFiltersPlanned.Load(),
		dagplan.SemiAntiBuildFiltersPlanned.Load()}
}

type z77Arm struct {
	name string
	run  func(sql string) (string, string)
}

// z77Fixture stands up every arm over one shared catalog, with the policy on
// every reading door; the DDL runs on a policy-free writer.
func z77Fixture(t *testing.T, ctx context.Context, analyst context.Context) []z77Arm {
	t.Helper()
	infra := tmdInfra(t, ctx)
	provider := z77Provider(t)
	open := func(budget int64, policed bool) *wadjet.DB {
		t.Helper()
		cfg := wadjet.Config{MetaKV: infra.kv, Store: infra.store, Bucket: "test", MemoryBudget: budget}
		if budget > 0 {
			cfg.SpillDir = t.TempDir()
		}
		db, err := wadjet.Open(ctx, cfg)
		if err != nil {
			t.Fatalf("open over the shared catalog: %v", err)
		}
		t.Cleanup(func() { db.Close() })
		if policed {
			if err := db.SetAuthProvider(provider); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}
	writer := open(0, false)
	for _, s := range z77DDL(true) {
		if _, err := writer.Query(ctx, s); err != nil {
			t.Fatalf("fixture %q: %v", s, err)
		}
	}
	single := open(0, true)
	spilled := open(512*1024, true)
	policed := func(c *Coordinator) *Coordinator {
		if err := c.SetAuthProvider(provider); err != nil {
			t.Fatal(err)
		}
		return c
	}
	coord := policed(tmdCoordinator(t, ctx, infra))
	coordB := policed(tmdCoordinator(t, ctx, infra, func(c *Config) { c.BroadcastBytesOverride = 1 }))
	coordM := policed(tmdCoordinatorWithWorkers(t, ctx, infra, func(w *worker.Config) { w.MorselWorkers = 4 }))
	coordK := policed(tmdCoordinator(t, ctx, infra, func(c *Config) { c.BroadcastBytesOverride = 1; c.SkewSplit = true }))
	coordF := policed(tmdCoordinator(t, ctx, infra, func(c *Config) { c.LocalFastPathBytes = 64 << 20 }))
	coordD := policed(tmdCoordinator(t, ctx, infra, func(c *Config) { c.DynamicFilters = true }))
	coordDB := policed(tmdCoordinator(t, ctx, infra, func(c *Config) { c.DynamicFilters = true; c.BroadcastBytesOverride = 1 }))
	coordA := policed(tmdCoordinator(t, ctx, infra))
	coordA.BuildCacheThreshold = 1
	ot, of := skewSplitTargetBytes, skewSplitMinGroupBytes
	skewSplitTargetBytes, skewSplitMinGroupBytes = 100, 100
	t.Cleanup(func() { skewSplitTargetBytes, skewSplitMinGroupBytes = ot, of })
	spill := func(sql string) (string, string) {
		restoreDrain := exec.ForceAggDrainEvery(1)
		restoreRuns := exec.ForceSmallSpillRuns(2)
		defer func() { restoreRuns(); exec.ForceAggDrainEvery(restoreDrain) }()
		return ivRunSingle(analyst, spilled, sql)
	}
	return []z77Arm{
		{"single", func(sql string) (string, string) { return ivRunSingle(analyst, single, sql) }},
		{"spilled512k", spill},
		{"dag", func(sql string) (string, string) { return ivRunDAG(analyst, coord, sql) }},
		{"dag-shuffled", func(sql string) (string, string) { return ivRunDAG(analyst, coordB, sql) }},
		{"dag-morsel4", func(sql string) (string, string) { return ivRunDAG(analyst, coordM, sql) }},
		{"dag-skew", func(sql string) (string, string) { return ivRunDAG(analyst, coordK, sql) }},
		{"dag-dynfilters", func(sql string) (string, string) { return ivRunDAG(analyst, coordD, sql) }},
		{"dag-dynfilters-shuffled", func(sql string) (string, string) { return ivRunDAG(analyst, coordDB, sql) }},
		{"fastpath", func(sql string) (string, string) { return ivRunDAG(analyst, coordF, sql) }},
		{"async", func(sql string) (string, string) { return ekRunAsync(analyst, coordA, sql) }},
	}
}

// z77Value reduces a rendered answer to its value ("20"), or the error.
func z77Value(rendered string) string {
	if strings.HasPrefix(rendered, "ERR") || strings.HasPrefix(rendered, "PANIC") {
		return rendered
	}
	if _, v, ok := strings.Cut(rendered, " | "); ok {
		return v
	}
	return rendered
}

type z77Obs struct {
	got     string
	errText string
	planned [3]int64 // cascade, dynfilter, semianti
}

// z77Measure runs every cell on every arm.
func z77Measure(t *testing.T) (map[string]map[string]z77Obs, []z77Arm) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	t.Cleanup(cancel)
	provider := z77Provider(t)
	id, err := provider.Authenticator().AuthenticateToken("z77-analyst")
	if err != nil {
		t.Fatal(err)
	}
	analyst := auth.ContextWithIdentity(ctx, id)
	arms := z77Fixture(t, ctx, analyst)
	out := map[string]map[string]z77Obs{}
	for _, c := range z77Cells() {
		out[c.name] = map[string]z77Obs{}
		for _, a := range arms {
			before := z77Counters()
			got, errText := a.run(c.sql)
			after := z77Counters()
			var d [3]int64
			for i := range d {
				d[i] = after[i] - before[i]
			}
			out[c.name][a.name] = z77Obs{got: z77Value(got), errText: errText, planned: d}
		}
	}
	return out, arms
}

// TestArc1677sJoinKeyFilterTypesEveryArm is the kept gate: every cell answers
// PostgreSQL's answer on every arm (a cell PostgreSQL refuses is refused on
// every arm), every same-type control still PLANS its filter on the DAG arms,
// and no cross-type, derived or masked cell plans one.
func TestArc1677sJoinKeyFilterTypesEveryArm(t *testing.T) {
	if testing.Short() {
		t.Skip("-short: ten arms over the #1677s matrix")
	}
	pg := ftPGAnswersFrom(t, z77Answers)
	obs, arms := z77Measure(t)
	var report []string
	planned := map[string]int{}
	for _, c := range z77Cells() {
		want, ok := pg[c.name]
		if !ok {
			t.Fatalf("%s has no PostgreSQL answer: re-measure (TestArc1677sMeasurePostgres)", c.name)
		}
		fam := map[string]int{"cascade": 0, "dynfilter": 1, "semianti": 2}[c.family]
		var row []string
		famPlanned, anyPlanned := false, false
		for _, a := range arms {
			o := obs[c.name][a.name]
			row = append(row, fmt.Sprintf("%s=%s[%d,%d,%d]", a.name, o.got, o.planned[0], o.planned[1], o.planned[2]))
			if o.planned[fam] > 0 {
				famPlanned = true
				planned[c.family]++
			}
			if o.planned[0]+o.planned[1]+o.planned[2] > 0 {
				anyPlanned = true
			}
			known, isKnown := z77KnownDefects[c.name+"|"+a.name]
			switch {
			case isKnown:
				if o.got != known {
					t.Errorf("%s on %s: got %s, listed as the known answer %s (PostgreSQL 17.11: %s)", c.name, a.name, o.got, known, want)
				}
			case strings.HasPrefix(want, "ERR"):
				if !strings.HasPrefix(o.got, "ERR") {
					t.Errorf("%s on %s: answered %s where PostgreSQL 17.11 refuses (%s)", c.name, a.name, o.got, want)
				}
			case o.got != want:
				t.Errorf("%s on %s: got %s, want %s (PostgreSQL 17.11)\n  sql %s\n  planned cascade=%d dynfilter=%d semianti=%d %s",
					c.name, a.name, o.got, want, c.sql, o.planned[0], o.planned[1], o.planned[2], o.errText)
			}
		}
		if c.keep && !famPlanned {
			t.Errorf("%s: a proved pair planned no %s filter on any arm: the guard over-fires", c.name, c.family)
		}
		if !c.keep && anyPlanned && os.Getenv("Z77_BASE") == "" {
			t.Errorf("%s: planned a filter across a type change, a computed key or a mask: %s", c.name, strings.Join(row, " "))
		}
		report = append(report, c.name+"\tpg="+want+"\t"+strings.Join(row, "\t"))
	}
	sort.Strings(report)
	if p := os.Getenv("Z77_REPORT"); p != "" {
		if err := os.WriteFile(p, []byte(strings.Join(report, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("filters planned (cell x arm): %v", planned)
}

// TestArc1677sMeasurePostgres writes the PostgreSQL answers for the matrix.
// WADJET_PG_DSN names a postgres:17-alpine initialised --locale=C
// --encoding=UTF8; Z77_PG_WRITE=1 writes the answer file.
func TestArc1677sMeasurePostgres(t *testing.T) {
	dsn := os.Getenv("WADJET_PG_DSN")
	if dsn == "" || os.Getenv("Z77_PG_WRITE") != "1" {
		t.Skip("set WADJET_PG_DSN and Z77_PG_WRITE=1 to measure PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	for _, s := range []string{"DROP VIEW IF EXISTS zbm, zbi, zdm, zfm", "DROP TABLE IF EXISTS zr, zd, zb, zf"} {
		if r := r0Query(ctx, conn, s); r.Err != "" {
			t.Fatalf("%s: %s %s", s, r.Err, r.Msg)
		}
	}
	for _, s := range z77DDL(false) {
		if r := r0Query(ctx, conn, s); r.Err != "" {
			t.Fatalf("%s: %s %s", s, r.Err, r.Msg)
		}
	}
	ver := r0Query(ctx, conn, "SELECT version() || ' / ' || datcollate || ' / ' || datctype || ' / ' || pg_encoding_to_char(encoding) FROM pg_database WHERE datname = current_database()")
	var b strings.Builder
	b.WriteString("# PostgreSQL answers for the #1677s join-key filter type matrix, measured by TestArc1677sMeasurePostgres.\n")
	if len(ver.Rows) == 1 && ver.Rows[0][0] != nil {
		fmt.Fprintf(&b, "# %s\n", *ver.Rows[0][0])
	}
	b.WriteString("# name<TAB>answer (the count, or ERR <sqlstate>)\n")
	for _, c := range z77Cells() {
		r := r0Query(ctx, conn, c.sql)
		ans := ""
		switch {
		case r.Err != "":
			ans = "ERR " + r.Err
		case len(r.Rows) == 1 && len(r.Rows[0]) == 1 && r.Rows[0][0] != nil:
			ans = *r.Rows[0][0]
		default:
			t.Fatalf("%s: unexpected PostgreSQL result %+v", c.name, r)
		}
		fmt.Fprintf(&b, "%s\t%s\n", c.name, ans)
	}
	path, err := filepath.Abs(z77Answers)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s", path)
}
