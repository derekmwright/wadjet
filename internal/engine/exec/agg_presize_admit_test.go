// SPDX-License-Identifier: MIT

package exec

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/engine/memory"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

// An aggregate's OPTIONAL up-front capacity under a budget (#1706, line
// 1706r). Measured on the #852 cell (`... (SELECT c_bool AS k FROM typemx
// WHERE ... GROUP BY c_bool) ...` at 512 KiB): with one scan worker the
// `GROUP BY c_bool` aggregate allocated 4,096-slot tables for 3 groups and
// force-charged 461,097 bytes of them, the DISTINCT over its output 56,785
// more, and the semi join beside them was refused its first 8 KB; with two or
// more workers each clone presized to its share and the join fitted. A presize
// is a guess: it is now bounded by what the plan says about the GROUP count
// (a boolean key has at most 3 values; an NDV hint) and reserved refusably
// before it is allocated, so it is never a forced charge and never depends on
// how many workers split the estimate.

const admitBudget = 512 * 1024

// boolKeyBatches is the #852 aggregate's input shape: 5,000 rows of a nullable
// boolean (true, false, NULL in turn), in pipeline-sized batches.
func boolKeyBatches(withValue bool) []*batch.RecordBatch {
	schema := []parquet.Column{{Name: "b", Type: parquet.TypeBool, Nullable: true}}
	if withValue {
		schema = append(schema, parquet.Column{Name: "v", Type: parquet.TypeInt64})
	}
	var out []*batch.RecordBatch
	for off := 0; off < shareEstimate; off += batch.DefaultBatchSize {
		var rows []map[string]any
		for i := off; i < min(off+batch.DefaultBatchSize, shareEstimate); i++ {
			r := map[string]any{"b": nil}
			switch i % 3 {
			case 0:
				r["b"] = true
			case 1:
				r["b"] = false
			}
			if withValue {
				r["v"] = int64(1)
			}
			rows = append(rows, r)
		}
		out = append(out, batch.FromRows(schema, rows))
	}
	return out
}

// TestABooleanKeysPresizeIsItsDomainOnEveryWorkerCount runs the #852
// aggregate's shape through the pipeline itself at 1, 2, 4 and 24 workers, on
// both the heap and the off-heap arm, without and with the planner's NDV hint
// (2 for that column: NULL is not a distinct value to HLL), with no aggregate
// (the cell's GROUP BY) and with COUNT(*) (flat accumulators), and reads the
// tracker's PEAK — the most the aggregate ever held at once, every sink
// together. Each sink holds at most 3 groups, so whatever the scheduling the
// peak is bounded by the worker count times a few hundred bytes. Before the
// bound, one worker's peak was the 4,096-slot presize: 461,097 bytes on the
// cell's shape, 88% of the budget, for three groups.
func TestABooleanKeysPresizeIsItsDomainOnEveryWorkerCount(t *testing.T) {
	ctx := context.Background()
	for _, offheap := range []bool{true, false} {
		for _, withCount := range []bool{false, true} {
			for _, ndv := range []int64{0, 2} {
				for _, workers := range []int{1, 2, 4, 24} {
					name := fmt.Sprintf("offheap=%v/count=%v/ndv=%d/workers=%d", offheap, withCount, ndv, workers)
					t.Run(name, func(t *testing.T) {
						withOffheapAgg(t, offheap)
						tr := memory.NewTracker("query", admitBudget)
						sm, err := memory.NewSpillManager(t.TempDir(), tr)
						if err != nil {
							t.Fatal(err)
						}
						var aggs []AggColumn
						if withCount {
							aggs = []AggColumn{{Func: AggCount, OutputCol: "n", OutputType: parquet.TypeInt64}}
						}
						agg := NewHashAggregate([]string{"b"}, aggs)
						agg.InputRowHint = shareEstimate // the planner's hint: the table's manifest rows
						agg.GroupNDVHint = ndv
						agg.Spill = sm
						pipe := &Pipeline{Source: &benchBatchSource{batches: boolKeyBatches(withCount)},
							Sink: agg, Workers: workers}
						if err := pipe.Run(ctx); err != nil {
							t.Fatal(err)
						}
						rows := admitReadAll(t, agg)
						if len(rows) != 3 {
							t.Fatalf("%d groups, want 3 (true, false, NULL): %v", len(rows), rows)
						}
						if withCount {
							for _, r := range rows {
								want := int64(shareEstimate / 3)
								if r["b"] == true {
									want++ // 5,000 = 3*1,666 + 2: true and false get the two extra
								}
								if r["b"] == false {
									want++
								}
								if got := r["n"]; got != want {
									t.Fatalf("group %v counted %v, want %d", r["b"], got, want)
								}
							}
						}
						// 1 KiB per sink is several times what three groups in
						// 16-slot tables take; the 4,096-slot presize was 461 KB.
						if peak, bound := tr.Peak(), int64(workers)*1024+8*1024; peak > bound {
							t.Fatalf("peak charge %d bytes with %d workers, want at most %d: a 3-group "+
								"aggregate presized past its domain (#1706, 1706r)", peak, workers, bound)
						}
						if err := agg.Close(); err != nil {
							t.Fatal(err)
						}
						if u, f := tr.Used(), tr.ForcedFor(memory.ForceSpillTracking); u != 0 || f != 0 {
							t.Fatalf("after Close the tracker holds %d bytes, %d forced: not conserved", u, f)
						}
					})
				}
			}
		}
	}
}

// TestAnOptionalPresizeIsRefusedNotForced fills the budget with someone
// else's ordinary reservation, leaving 6 KiB, and starts an aggregate with a
// 5,000-row estimate and no group estimate on every presizing path. The
// presize is refused — the aggregate starts at presizeFloor — instead of being
// allocated and force-charged past the budget on the first batch, which is
// what it was (a 4,096-slot index alone is 131,072 bytes). The aggregate then
// grows organically through every group and answers exactly what an
// unbudgeted aggregate answers; and on Close the tracker holds the sibling's
// bytes exactly.
func TestAnOptionalPresizeIsRefusedNotForced(t *testing.T) {
	ctx := context.Background()
	const groups = 3000
	for _, offheap := range []bool{true, false} {
		for _, p := range presizePaths() {
			t.Run(fmt.Sprintf("offheap=%v/%s", offheap, p.name), func(t *testing.T) {
				withOffheapAgg(t, offheap)
				want := admitRunReference(t, p, groups)

				tr := memory.NewTracker("query", admitBudget)
				sm, err := memory.NewSpillManager(t.TempDir(), tr)
				if err != nil {
					t.Fatal(err)
				}
				const sibling = admitBudget - 6*1024
				if err := tr.Reserve(sibling); err != nil {
					t.Fatal(err)
				}
				h := NewHashAggregate(p.group, p.aggs)
				h.InputRowHint = shareEstimate
				h.Spill = sm
				if err := h.Init(ctx); err != nil {
					t.Fatal(err)
				}
				refusedBefore := AggPresizeRefusals.Load()
				if err := h.Consume(ctx, p.batch(0, 1)); err != nil {
					t.Fatal(err)
				}
				if !p.reached(h) {
					t.Fatalf("the batch did not reach the %s path", p.name)
				}
				// The PEAK, not what is left: under this much pressure the
				// aggregate may drain right after the batch, and a presize
				// force-charged and drained again was still charged past the
				// budget in between.
				forced := tr.Peak() - sibling
				t.Logf("first batch: peak %d bytes above the sibling's, %d presize refusals", forced,
					AggPresizeRefusals.Load()-refusedBefore)
				// What may stay forced is presizeFloor's slack and a string
				// index's first 8 KiB key-arena chunk, which holds the first
				// key and does not scale with any estimate (ADR-0006, 1706r).
				if forced > 12*1024 {
					t.Fatalf("the first batch charged up to %d bytes beside a sibling holding all but 6 KiB: "+
						"an optional presize was allocated instead of refused (#1706, 1706r)", forced)
				}
				if AggPresizeRefusals.Load() == refusedBefore {
					t.Fatalf("no presize was refused, yet only 6 KiB of the budget was free")
				}
				if h.presizeHeld != 0 {
					t.Fatalf("presizeHeld = %d after a reconciled Consume, want 0", h.presizeHeld)
				}
				all := make([]int, 0, groups)
				for g := 2; g < groups; g++ {
					all = append(all, g)
				}
				for off := 0; off < len(all); off += batch.DefaultBatchSize {
					if err := h.Consume(ctx, p.batch(all[off:min(off+batch.DefaultBatchSize, len(all))]...)); err != nil {
						t.Fatalf("growth from presizeFloor refused at row %d: %v", off, err)
					}
				}
				got := renderAggRows(drainAgg(t, h))
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("answered %d rows that differ from the unbudgeted %d", len(got), len(want))
				}
				if err := h.Close(); err != nil {
					t.Fatal(err)
				}
				if u, f := tr.Used(), tr.ForcedFor(memory.ForceSpillTracking); u != sibling || f != 0 {
					t.Fatalf("after Close the tracker holds %d bytes (%d forced), want the sibling's %d exactly",
						u, f, int64(sibling))
				}
			})
		}
	}
}

// admitRunReference is p's answer over groups 0..groups-1 without a budget.
func admitRunReference(t *testing.T, p presizePath, groups int) []string {
	t.Helper()
	ctx := context.Background()
	h := NewHashAggregate(p.group, p.aggs)
	if err := h.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	all := make([]int, 0, groups)
	for g := 0; g < groups; g++ {
		all = append(all, g)
	}
	for off := 0; off < len(all); off += batch.DefaultBatchSize {
		if err := h.Consume(ctx, p.batch(all[off:min(off+batch.DefaultBatchSize, len(all))]...)); err != nil {
			t.Fatal(err)
		}
	}
	return renderAggRows(drainAgg(t, h))
}

// TestAnAdmittedPresizeIsChargedOnceAndReleasedExactly is the conservation of
// the presize's ORDINARY reservation (presizeHeld) on every path and both
// arms: taken before the allocation, adopted in place into the tracking charge
// by the first reconcile (so the forced census and `used` agree with the
// measured group state), returned when the state is dropped before any
// reconcile (Close after resolution alone, the shape of an error between the
// two), and nothing left behind after a forced whole-state drain, a
// partitioned pipeline's merge, or a pipeline that fails mid-stream.
func TestAnAdmittedPresizeIsChargedOnceAndReleasedExactly(t *testing.T) {
	ctx := context.Background()
	newAgg := func(t *testing.T, p presizePath) (*HashAggregate, *memory.Tracker) {
		tr := memory.NewTracker("query", admitBudget)
		sm, err := memory.NewSpillManager(t.TempDir(), tr)
		if err != nil {
			t.Fatal(err)
		}
		h := NewHashAggregate(p.group, p.aggs)
		h.InputRowHint = shareEstimate
		h.Spill = sm
		return h, tr
	}
	empty := func(t *testing.T, tr *memory.Tracker, when string) {
		t.Helper()
		if u, f := tr.Used(), tr.ForcedFor(memory.ForceSpillTracking); u != 0 || f != 0 {
			t.Fatalf("%s: the tracker holds %d bytes, %d forced, want 0 and 0", when, u, f)
		}
	}
	for _, offheap := range []bool{true, false} {
		for _, p := range presizePaths() {
			t.Run(fmt.Sprintf("offheap=%v/%s", offheap, p.name), func(t *testing.T) {
				withOffheapAgg(t, offheap)

				t.Run("resolved then closed before any reconcile", func(t *testing.T) {
					h, tr := newAgg(t, p)
					if err := h.Init(ctx); err != nil {
						t.Fatal(err)
					}
					h.mu.Lock()
					err := h.resolveIndices(p.batch(0, 1))
					h.mu.Unlock()
					if err != nil {
						t.Fatal(err)
					}
					if h.presizeHeld != tr.Used() {
						t.Fatalf("presizeHeld %d, tracker %d: the reservation is the only charge here",
							h.presizeHeld, tr.Used())
					}
					if err := h.Close(); err != nil {
						t.Fatal(err)
					}
					empty(t, tr, "Close after resolution alone")
				})

				t.Run("consumed: adopted in place", func(t *testing.T) {
					h, tr := newAgg(t, p)
					if err := h.Init(ctx); err != nil {
						t.Fatal(err)
					}
					if err := h.Consume(ctx, p.batch(0, 1, 2)); err != nil {
						t.Fatal(err)
					}
					if h.presizeHeld != 0 {
						t.Fatalf("presizeHeld %d after Consume, want 0", h.presizeHeld)
					}
					tracked, measured := h.trackedGroupMem, h.groupMemoryUsage()
					if tracked != measured || tr.Used() != tracked ||
						tr.ForcedFor(memory.ForceSpillTracking) != tracked {
						t.Fatalf("tracked %d, measured %d, tracker used %d, forced %d: want all four equal",
							tracked, measured, tr.Used(), tr.ForcedFor(memory.ForceSpillTracking))
					}
					if err := h.Close(); err != nil {
						t.Fatal(err)
					}
					empty(t, tr, "Close")
				})

				t.Run("forced whole-state drains", func(t *testing.T) {
					h, tr := newAgg(t, p)
					if err := h.Init(ctx); err != nil {
						t.Fatal(err)
					}
					prev := ForceAggDrainEvery(1)
					defer ForceAggDrainEvery(prev)
					drainsBefore := ForcedAggDrains.Load() + ForcedRawRowDrains.Load()
					for off := 0; off < 3000; off += 1000 {
						g := make([]int, 0, 1000)
						for i := off; i < off+1000; i++ {
							g = append(g, i)
						}
						if err := h.Consume(ctx, p.batch(g...)); err != nil {
							t.Fatal(err)
						}
					}
					ForceAggDrainEvery(prev)
					if ForcedAggDrains.Load()+ForcedRawRowDrains.Load() == drainsBefore {
						t.Fatalf("no forced drain engaged")
					}
					if got := len(drainAgg(t, h)); got != 3000 {
						t.Fatalf("%d groups after the drains, want 3000", got)
					}
					if err := h.Close(); err != nil {
						t.Fatal(err)
					}
					empty(t, tr, "Close after forced drains")
				})

				t.Run("partitioned pipeline merge", func(t *testing.T) {
					h, tr := newAgg(t, p)
					var batches []*batch.RecordBatch
					for off := 0; off < 3000; off += 1000 {
						g := make([]int, 0, 1000)
						for i := off; i < off+1000; i++ {
							g = append(g, i)
						}
						batches = append(batches, p.batch(g...))
					}
					pipe := &Pipeline{Source: &benchBatchSource{batches: batches}, Sink: h, Workers: 4}
					if err := pipe.Run(ctx); err != nil {
						t.Fatal(err)
					}
					// Run has finalized the sink: read it, do not finalize again.
					if got := len(admitReadAll(t, h)); got != 3000 {
						t.Fatalf("%d groups, want 3000", got)
					}
					if err := h.Close(); err != nil {
						t.Fatal(err)
					}
					empty(t, tr, "Close after a partitioned run")
				})

				t.Run("a pipeline that fails mid-stream", func(t *testing.T) {
					h, tr := newAgg(t, p)
					src := &admitFailingSource{batches: []*batch.RecordBatch{p.batch(0, 1, 2), p.batch(3, 4)}}
					pipe := &Pipeline{Source: src, Sink: h}
					if err := pipe.Run(ctx); !errors.Is(err, errAdmitSourceFailed) {
						t.Fatalf("Run = %v, want the source's failure", err)
					}
					if err := h.Close(); err != nil {
						t.Fatal(err)
					}
					empty(t, tr, "Close after a failed run")
				})
			})
		}
	}
}

// admitReadAll reads a sink a Pipeline has already finalized.
func admitReadAll(t *testing.T, h *HashAggregate) []map[string]any {
	t.Helper()
	var rows []map[string]any
	for {
		b, err := h.Next(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if b == nil {
			return rows
		}
		rows = append(rows, b.ToRows()...)
	}
}

var errAdmitSourceFailed = errors.New("admit test: source failed")

// admitFailingSource yields its batches and then fails.
type admitFailingSource struct {
	batches []*batch.RecordBatch
	pos     int
}

func (s *admitFailingSource) Init(context.Context) error { return nil }
func (s *admitFailingSource) Next(context.Context) (*batch.RecordBatch, error) {
	if s.pos >= len(s.batches) {
		return nil, errAdmitSourceFailed
	}
	s.pos++
	return s.batches[s.pos-1], nil
}
func (s *admitFailingSource) Close() error { return nil }

// TestAPresizeBoundSizesAndNeverLimits: the group bound is used for SIZING
// only. An NDV hint that UNDERestimates (2 for 3,000 groups, several growths
// inside each 2,048-row batch), an unknown one, a NULL key that migrates the
// integer path to the generic map, and grouping sets over boolean keys (27
// groups at most) all answer exactly what the unbudgeted aggregate answers,
// on both arms.
func TestAPresizeBoundSizesAndNeverLimits(t *testing.T) {
	ctx := context.Background()
	const groups = 3000
	for _, offheap := range []bool{true, false} {
		for _, p := range presizePaths() {
			for _, ndv := range []int64{0, 2} {
				t.Run(fmt.Sprintf("offheap=%v/%s/ndv=%d", offheap, p.name, ndv), func(t *testing.T) {
					withOffheapAgg(t, offheap)
					want := admitRunReference(t, p, groups)
					tr := memory.NewTracker("query", 64<<20) // nothing drains: the growth itself is under test
					sm, err := memory.NewSpillManager(t.TempDir(), tr)
					if err != nil {
						t.Fatal(err)
					}
					h := NewHashAggregate(p.group, p.aggs)
					h.InputRowHint = shareEstimate
					h.GroupNDVHint = ndv
					h.Spill = sm
					if err := h.Init(ctx); err != nil {
						t.Fatal(err)
					}
					defer h.Close()
					all := make([]int, 0, groups)
					for g := 0; g < groups; g++ {
						all = append(all, g)
					}
					for off := 0; off < len(all); off += batch.DefaultBatchSize {
						if err := h.Consume(ctx, p.batch(all[off:min(off+batch.DefaultBatchSize, len(all))]...)); err != nil {
							t.Fatal(err)
						}
						if got, m := h.trackedGroupMem, h.groupMemoryUsage(); got != m {
							t.Fatalf("tracked %d, measured %d: growth past the bound is not charged", got, m)
						}
					}
					if got := renderAggRows(drainAgg(t, h)); fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("answered %d rows that differ from the unbudgeted %d", len(got), len(want))
					}
				})
			}
		}
		t.Run(fmt.Sprintf("offheap=%v/grouping sets over boolean keys", offheap), func(t *testing.T) {
			withOffheapAgg(t, offheap)
			schema := []parquet.Column{
				{Name: "f", Type: parquet.TypeBool, Nullable: true},
				{Name: "g", Type: parquet.TypeBool, Nullable: true},
				{Name: "v", Type: parquet.TypeInt64},
			}
			var rows []map[string]any
			vals := []any{true, false, nil}
			for i := 0; i < 900; i++ {
				rows = append(rows, map[string]any{"f": vals[i%3], "g": vals[(i/3)%3], "v": int64(i)})
			}
			run := func(budget int64) []string {
				h := NewHashAggregate([]string{"f", "g"}, []AggColumn{
					{Func: AggSum, InputCol: "v", OutputCol: "s", OutputType: parquet.TypeInt64}})
				h.GroupingSets = [][]int{{0, 1}, {0}, {}}
				if budget > 0 {
					sm, err := memory.NewSpillManager(t.TempDir(), memory.NewTracker("query", budget))
					if err != nil {
						t.Fatal(err)
					}
					h.Spill = sm
					h.InputRowHint = 900
				}
				pipe := &Pipeline{Source: NewSliceSource(schema, rows), Sink: h}
				if err := pipe.Run(ctx); err != nil {
					t.Fatal(err)
				}
				defer h.Close()
				if budget > 0 {
					if b := h.sizingGroupBound(); b != 27 {
						t.Fatalf("sizingGroupBound = %d, want 27 (3x3 values, 3 sets)", b)
					}
				}
				return renderAggRows(admitReadAll(t, h))
			}
			want, got := run(0), run(admitBudget)
			if len(want) != 9+3+1 || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("budgeted %v, unbudgeted %v (want 13 groups each, equal)", got, want)
			}
		})
	}
}
