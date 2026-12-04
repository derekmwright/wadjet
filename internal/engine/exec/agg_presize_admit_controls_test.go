// SPDX-License-Identifier: MIT

package exec

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/engine/memory"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

// The growth and conservation controls the optional-presize admission
// (#1706, line 1706r, agg_presize_admit.go) is judged on beyond the paths
// agg_presize_admit_test.go covers: a zero-cost presize on a tracker already
// past its budget, a partitioned aggregate whose keys all land in ONE
// partition (so that partition's share of the NDV hint underestimates it by
// the worker count), a clone that drains itself past PartialDrainBytes and is
// merged, and a pipeline cancelled mid-stream.

// TestAZeroCostPresizeIsNeitherRefusedNorShrunk: an off-heap array is charged
// by committed length (heapSliceBytes 0), so there is nothing to admit. On a
// tracker that forced charges have already pushed past its budget, an
// ordinary Reserve(0) fails; the presize must not read that as a refusal and
// start the array at presizeFloor.
func TestAZeroCostPresizeIsNeitherRefusedNorShrunk(t *testing.T) {
	tr := memory.NewTracker("query", admitBudget)
	sm, err := memory.NewSpillManager(t.TempDir(), tr)
	if err != nil {
		t.Fatal(err)
	}
	tr.ForceReserveFor(admitBudget+1, memory.ForceSpillTracking)
	defer tr.ReleaseForced(admitBudget+1, memory.ForceSpillTracking)
	h := NewHashAggregate([]string{"k"}, nil)
	h.Spill = sm
	before := AggPresizeRefusals.Load()
	if got := h.admitPresize(1000, func(int) int64 { return 0 }); got != 1000 {
		t.Fatalf("a zero-cost presize of 1000 came back as %d", got)
	}
	if n := AggPresizeRefusals.Load() - before; n != 0 {
		t.Fatalf("%d refusals counted for a presize that costs nothing", n)
	}
	if h.presizeHeld != 0 || tr.Used() != admitBudget+1 {
		t.Fatalf("presizeHeld %d, tracker %d: nothing should have been reserved", h.presizeHeld, tr.Used())
	}
}

// skewedKeys returns n distinct int64 keys that the partitioned router sends
// to partition 0 of parts.
func skewedKeys(n, parts int) []int64 {
	keys := make([]int64, 0, n)
	for k := int64(0); len(keys) < n; k++ {
		if partitionFor(fibHash(k), uint64(parts)) == 0 {
			keys = append(keys, k)
		}
	}
	return keys
}

func TestAPresizeBoundHoldsUnderSkewMergeAndCancellation(t *testing.T) {
	schema := []parquet.Column{{Name: "k", Type: parquet.TypeInt64}, {Name: "v", Type: parquet.TypeInt64}}
	sumV := []AggColumn{{Func: AggSum, InputCol: "v", OutputCol: "s", OutputType: parquet.TypeInt64}}
	batchesOf := func(keys []int64) []*batch.RecordBatch {
		var out []*batch.RecordBatch
		for off := 0; off < len(keys); off += 1000 {
			end := min(off+1000, len(keys))
			rows := make([]map[string]any, 0, end-off)
			for _, k := range keys[off:end] {
				rows = append(rows, map[string]any{"k": k, "v": k})
			}
			out = append(out, batch.FromRows(schema, rows))
		}
		return out
	}
	empty := func(t *testing.T, tr *memory.Tracker, when string) {
		t.Helper()
		if u, f := tr.Used(), tr.ForcedFor(memory.ForceSpillTracking); u != 0 || f != 0 {
			t.Fatalf("%s: the tracker holds %d bytes, %d forced, want 0 and 0", when, u, f)
		}
	}
	const workers, groups = 4, 3000
	keys := skewedKeys(groups, workers)

	for _, offheap := range []bool{true, false} {
		t.Run(fmt.Sprintf("offheap=%v/every key in one partition", offheap), func(t *testing.T) {
			withOffheapAgg(t, offheap)
			ctx := context.Background()
			run := func(budget int64) ([]string, *HashAggregate, *memory.Tracker) {
				h := NewHashAggregate([]string{"k"}, sumV)
				h.InputRowHint = groups
				h.GroupNDVHint = groups
				var tr *memory.Tracker
				if budget > 0 {
					tr = memory.NewTracker("query", budget)
					sm, err := memory.NewSpillManager(t.TempDir(), tr)
					if err != nil {
						t.Fatal(err)
					}
					h.Spill = sm
				}
				pipe := &Pipeline{Source: &benchBatchSource{batches: batchesOf(keys)}, Sink: h, Workers: workers}
				if err := pipe.Run(ctx); err != nil {
					t.Fatal(err)
				}
				if budget > 0 {
					// The skew is engaged: one sink holds every group, and
					// the share it was sized for is a quarter of them.
					sinks := append([]*HashAggregate{h}, h.adoptedPartitions...)
					most, bound := 0, int64(0)
					for _, s := range sinks {
						if c := s.groupCount(); c > most {
							most, bound = c, s.sizingGroupBound()
						}
					}
					if most != groups || bound <= 0 || bound >= groups {
						t.Fatalf("largest sink holds %d groups sized for %d: want all %d in one sink sized for its share",
							most, bound, groups)
					}
				}
				got := renderAggRows(admitReadAll(t, h))
				if err := h.Close(); err != nil {
					t.Fatal(err)
				}
				return got, h, tr
			}
			want, _, _ := run(0)
			got, _, tr := run(64 << 20)
			if len(want) != groups || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("budgeted %d rows, unbudgeted %d: they differ", len(got), len(want))
			}
			empty(t, tr, "Close after the skewed run")
		})

		t.Run(fmt.Sprintf("offheap=%v/a clone drains past PartialDrainBytes and is merged", offheap), func(t *testing.T) {
			withOffheapAgg(t, offheap)
			ctx := context.Background()
			tr := memory.NewTracker("query", 64<<20)
			sm, err := memory.NewSpillManager(t.TempDir(), tr)
			if err != nil {
				t.Fatal(err)
			}
			all := make([]int64, 20_000)
			for i := range all {
				all[i] = int64(i)
			}
			primary := NewHashAggregate([]string{"k"}, sumV)
			primary.Spill = sm
			primary.InputRowHint = int64(len(all))
			primary.GroupNDVHint = 100 // an underestimate: several growths per batch before each drain
			if err := primary.Init(ctx); err != nil {
				t.Fatal(err)
			}
			bs := batchesOf(all)
			if err := primary.Consume(ctx, bs[0]); err != nil {
				t.Fatal(err)
			}
			clone := primary.CloneSink().(*HashAggregate)
			clone.Spill = sm.TrackingOnlyView()
			clone.PartialDrainBytes = 64 << 10
			if err := clone.Init(ctx); err != nil {
				t.Fatal(err)
			}
			for _, b := range bs[1:] {
				if err := clone.Consume(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			if len(clone.drainedRuns) < 2 {
				t.Fatalf("the clone drained %d runs, want several: the drain did not engage", len(clone.drainedRuns))
			}
			primary.MergeSink(clone)
			if err := clone.Close(); err != nil {
				t.Fatal(err)
			}
			if err := primary.Finalize(ctx); err != nil {
				t.Fatal(err)
			}
			got := renderAggRows(admitReadAll(t, primary))
			if len(got) != len(all) {
				t.Fatalf("%d groups after the merge of drained runs, want %d", len(got), len(all))
			}
			if err := primary.Close(); err != nil {
				t.Fatal(err)
			}
			empty(t, tr, "Close after merge and spill replay")
		})

		for _, w := range []int{1, workers} {
			t.Run(fmt.Sprintf("offheap=%v/workers=%d/cancelled mid-stream", offheap, w), func(t *testing.T) {
				withOffheapAgg(t, offheap)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				tr := memory.NewTracker("query", admitBudget)
				sm, err := memory.NewSpillManager(t.TempDir(), tr)
				if err != nil {
					t.Fatal(err)
				}
				h := NewHashAggregate([]string{"k"}, sumV)
				h.Spill = sm
				h.InputRowHint = groups
				h.GroupNDVHint = groups
				src := &admitCancellingSource{batches: batchesOf(keys), after: 2, cancel: cancel}
				pipe := &Pipeline{Source: src, Sink: h, Workers: w}
				if err := pipe.Run(ctx); !errors.Is(err, context.Canceled) {
					t.Fatalf("Run = %v, want the cancellation", err)
				}
				if err := h.Close(); err != nil {
					t.Fatal(err)
				}
				empty(t, tr, "Close after a cancelled run")
			})
		}
	}
}

// admitCancellingSource yields `after` batches, cancels the query, and then
// reports the cancellation.
type admitCancellingSource struct {
	batches []*batch.RecordBatch
	after   int64
	pos     atomic.Int64
	cancel  context.CancelFunc
}

func (s *admitCancellingSource) Init(context.Context) error { return nil }
func (s *admitCancellingSource) Next(ctx context.Context) (*batch.RecordBatch, error) {
	i := s.pos.Add(1) - 1
	if i >= s.after {
		s.cancel()
		return nil, context.Canceled
	}
	return s.batches[i], nil
}
func (s *admitCancellingSource) Close() error { return nil }
