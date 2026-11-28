// SPDX-License-Identifier: MIT

package exec

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/derekmwright/wadjet/internal/engine/memory"
)

// A key-only build's outcome under a budget does not depend on how many
// workers the machine has (#1706, line 1706p round 3). Split across workers a
// key-only build holds more than serially — a table per worker that received a
// batch, keys repeated across tables, donors live through the merge — and which
// worker receives which batch is scheduling. Before keyOnlyWorkersFor, a build
// whose keys fit the budget serially was refused on some runs and not others,
// and more often with more workers: on a 24-core host a 10,000-row build at
// 512 KiB answered on 1 worker and was refused on 24, and the gate runner's 32
// cores refused the CTE `NOT IN` that this host's tests had answered.

// cbOutcome runs one key-only anti build of src at budget on w workers and
// reports the route that ran and the error, closing the join.
func cbOutcome(t *testing.T, src *cbGenSource, budget int64, w int, check bool) (route string, err error) {
	t.Helper()
	defer setJoinBuildCPUsForTest(w)()
	tr := memory.NewTracker("cb", budget)
	hj := cbJoin(t, AntiJoin, src, tr, false)
	restore := SetPhaseHook(func(site PhaseSite, op any) {
		if site == PhaseCompactDone {
			route = op.(*CompactBuildPoint).Route
		}
	})
	err = hj.Build(context.Background(), src)
	restore()
	if err == nil && check {
		cbSameIDs(t, fmt.Sprintf("w=%d answer", w), cbProbe(t, hj, src), cbExpected(src, AntiJoin, cbProbeRows(src)))
	}
	if err := hj.Close(); err != nil {
		t.Fatal(err)
	}
	if tr.Used() != 0 {
		t.Fatalf("w=%d: the tracker holds %d after Close", w, tr.Used())
	}
	return route, err
}

// TestKeyOnlyOutcomeIndependentOfWorkerCount: for each statement shape and
// budget, the build answers (the right rows) or refuses honestly, and does the
// same on 1, 2, 24 and 32 workers on every repetition. The shapes are the ones
// whose outcome depended on the worker count before the rule (a build that fit
// serially and was refused on some runs in parallel), one whose keys do not
// fit at all (refused everywhere, serially too), and one with room for the
// parallel route, which must still take it.
func TestKeyOnlyOutcomeIndependentOfWorkerCount(t *testing.T) {
	cases := []struct {
		name         string
		n            int
		str          bool
		mod          int
		budget       int64
		wantOK       bool
		wantParallel bool // on more than one worker
	}{
		{"int-20k-512KiB", 20_000, false, 0, 512 << 10, true, false},
		{"str-10k-512KiB", 10_000, true, 0, 512 << 10, true, false},
		{"int-50k-2MiB", 50_000, false, 0, 2 << 20, true, false},
		{"int-100k-4MiB", 100_000, false, 0, 4 << 20, true, false},
		{"int-200k-8MiB", 200_000, false, 0, 8 << 20, true, false},
		{"str-100k-8MiB", 100_000, true, 0, 8 << 20, true, false},
		{"int-cycling-200k-1MiB", 200_000, false, 3_000, 1 << 20, true, false},
		{"str-20k-512KiB-does-not-fit", 20_000, true, 0, 512 << 10, false, false},
		{"int-200k-4MiB-does-not-fit", 200_000, false, 0, 4 << 20, false, false},
		{"int-20k-64MiB-room-for-parallel", 20_000, false, 0, 64 << 20, true, true},
	}
	const reps = 5
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, w := range []int{1, 2, 24, 32} {
				for rep := 0; rep < reps; rep++ {
					src := newCBGen(c.n, c.str, false)
					src.sel, src.mod = true, c.mod
					route, err := cbOutcome(t, src, c.budget, w, rep == 0)
					if (err == nil) != c.wantOK {
						t.Fatalf("w=%d rep %d: answered=%v, want answered=%v (route %q, err %v)",
							w, rep, err == nil, c.wantOK, route, err)
					}
					if err != nil && (!errors.Is(err, memory.ErrMemoryExceeded) || !strings.Contains(err.Error(), "cannot spill")) {
						t.Fatalf("w=%d rep %d: not an honest budget refusal: %v", w, rep, err)
					}
					if err != nil {
						continue
					}
					wantRoute := "serial key-only"
					if w > 1 && c.wantParallel {
						wantRoute = "parallel key-only"
					}
					if route != wantRoute {
						t.Fatalf("w=%d rep %d: route %q, want %q", w, rep, route, wantRoute)
					}
				}
			}
		})
	}
}

// TestParallelKeyOnlyBoundHolds: when the parallel route runs, what it reserves
// at its peak (the tracker's high-water mark, bloom included) stays within
// parallelKeyOnlyBound for the row estimate and its worker count — the bound
// keyOnlyWorkersFor relies on to say the parallel route cannot be refused —
// for distinct keys, repeated keys, keys every batch repeats (each worker's
// table holds them all) and selected batches.
func TestParallelKeyOnlyBoundHolds(t *testing.T) {
	shapes := []struct {
		name          string
		n, dup, mod   int
		sel           bool
		budgetForWork int64
	}{
		{"distinct", 200_000, 1, 0, false, 1 << 30},
		{"distinct-selected", 200_000, 1, 0, true, 1 << 30},
		{"dup7", 200_000, 7, 0, false, 1 << 30},
		{"cycling", 200_000, 1, 3_000, false, 1 << 30},
		{"small", 3_000, 1, 0, false, 1 << 30},
	}
	for _, s := range shapes {
		for _, w := range []int{2, 4, 24, 32} {
			t.Run(fmt.Sprintf("%s/w=%d", s.name, w), func(t *testing.T) {
				withKeyOnlyWorkers(t, w)
				src := newCBGen(s.n, false, false)
				src.dup, src.mod, src.sel = s.dup, s.mod, s.sel
				tr := memory.NewTracker("cb", s.budgetForWork)
				hj := cbJoin(t, SemiJoin, src, tr, false)
				var route string
				restore := SetPhaseHook(func(site PhaseSite, op any) {
					if site == PhaseCompactDone {
						route = op.(*CompactBuildPoint).Route
					}
				})
				err := hj.Build(context.Background(), src)
				restore()
				if err != nil {
					t.Fatal(err)
				}
				if route != "parallel key-only" {
					t.Fatalf("route %q: the bound is not exercised", route)
				}
				bound := hj.parallelKeyOnlyBound(int64(s.n), w)
				peak := tr.Peak()
				if peak > bound {
					t.Fatalf("peak reservation %d exceeds the bound %d", peak, bound)
				}
				t.Logf("peak %d, bound %d (%.0f%%)", peak, bound, 100*float64(peak)/float64(bound))
				hj.Close()
			})
		}
	}
}

// TestKeyOnlyWorkersForRule: the worker count is chosen from the budget, the
// estimate and the key route alone, before any key is inserted, and the batch
// read to learn the key route reaches whichever route runs — a NULL key in it
// still marks the build, and an empty build stays empty.
func TestKeyOnlyWorkersForRule(t *testing.T) {
	type tc struct {
		name   string
		str    bool
		bound  int64 // 0: no proved bound
		budget int64 // 0: unbudgeted
		noTr   bool
		want   int
	}
	for _, c := range []tc{
		{"no tracker", false, 20_000, 0, true, 24},
		{"unbudgeted", false, 20_000, 0, false, 24},
		{"no proved bound under a budget", false, 0, 64 << 20, false, 1},
		{"byte-encoded key under a budget", true, 20_000, 64 << 20, false, 1},
		{"room for every worker", false, 20_000, 64 << 20, false, 24},
		{"room for no worker count", false, 20_000, 512 << 10, false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := newCBGen(4096, c.str, false)
			var tr *memory.Tracker
			if !c.noTr {
				tr = memory.NewTracker("cb", c.budget)
			}
			hj := cbJoin(t, AntiJoin, src, tr, false)
			hj.BuildRowBound = c.bound
			hj.ensureIndexParts()
			first, err := src.Next(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if got := hj.keyOnlyWorkersFor(first, 24); got != c.want {
				t.Fatalf("keyOnlyWorkersFor = %d, want %d", got, c.want)
			}
			if tr != nil && tr.Used() != 0 {
				t.Fatalf("choosing the worker count reserved %d bytes", tr.Used())
			}
		})
	}
	// A partial choice: the room is one byte short of 24 workers' bound, so
	// the choice is the largest worker count below 24 whose bound fits.
	t.Run("room for fewer workers", func(t *testing.T) {
		src := newCBGen(4096, false, false)
		hj := cbJoin(t, AntiJoin, src, nil, false)
		hj.BuildRowBound = 100_000
		hj.ensureIndexParts()
		room := hj.parallelKeyOnlyBound(100_000, 24) - 1
		hj.MemTracker = memory.NewTracker("cb", room)
		first, _ := src.Next(context.Background())
		got := hj.keyOnlyWorkersFor(first, 24)
		if got <= 1 || got >= 24 || hj.parallelKeyOnlyBound(100_000, got) > room {
			t.Fatalf("keyOnlyWorkersFor = %d under room %d", got, room)
		}
		for w := got + 1; w <= 24; w++ {
			if hj.parallelKeyOnlyBound(100_000, w) <= room {
				t.Fatalf("keyOnlyWorkersFor = %d, but %d workers' bound fits too", got, w)
			}
		}
	})
	// The peeked batch reaches the serial route: its NULL key marks the build
	// and its keys are indexed; an empty build stays empty.
	for _, n := range []int{0, 1, 3000} {
		t.Run(fmt.Sprintf("serial-by-budget/n=%d", n), func(t *testing.T) {
			withKeyOnlyWorkers(t, 24)
			src := newCBGen(n, false, false)
			src.nulls = 1000 // row 0 is NULL: in the first batch
			tr := memory.NewTracker("cb", 64<<20)
			hj := cbJoin(t, AntiJoin, src, tr, false)
			hj.BuildRowBound = 0 // no proved bound: serial under a budget
			before := KeyOnlySerialByBudget.Load()
			if err := hj.Build(context.Background(), src); err != nil {
				t.Fatal(err)
			}
			wantSerial := int64(1)
			if n == 0 {
				wantSerial = 0 // empty: nothing to choose
			}
			if got := KeyOnlySerialByBudget.Load() - before; got != wantSerial {
				t.Fatalf("serial-by-budget count %d, want %d", got, wantSerial)
			}
			if hj.buildHasNullKey != (n > 0) {
				t.Fatalf("buildHasNullKey=%v with %d rows whose first is NULL", hj.buildHasNullKey, n)
			}
			cbSameIDs(t, "answer", cbProbe(t, hj, src), cbExpected(src, AntiJoin, cbProbeRows(src)))
			hj.Close()
		})
	}
}

// TestForceSerialSeamComposesWithTheWorkerRule: the one worker-count facility
// HashJoin.Build routes by. ForceSerialJoinBuildForTest (#1677) still selects
// the serial key-only route when the test's CPU count and the budget leave room
// for the parallel one, and the answer is the same; without it, that shape
// takes the parallel route on 24 and 32 CPUs.
func TestForceSerialSeamComposesWithTheWorkerRule(t *testing.T) {
	for _, w := range []int{24, 32} {
		restoreCPUs := setJoinBuildCPUsForTest(w)
		if got := joinBuildWorkers(); got != w {
			t.Fatalf("joinBuildWorkers() = %d under setJoinBuildCPUsForTest(%d)", got, w)
		}
		restoreSerial := ForceSerialJoinBuildForTest()
		if got := joinBuildWorkers(); got != 1 {
			t.Fatalf("joinBuildWorkers() = %d under ForceSerialJoinBuildForTest, want 1", got)
		}
		restoreSerial()
		restoreCPUs()

		for _, forced := range []bool{false, true} {
			src := newCBGen(20_000, false, false)
			src.sel = true
			var route string
			var err error
			func() {
				if forced {
					defer ForceSerialJoinBuildForTest()()
				}
				route, err = cbOutcome(t, src, 64<<20, w, true)
			}()
			if err != nil {
				t.Fatalf("w=%d forced=%v: %v", w, forced, err)
			}
			want := "parallel key-only"
			if forced {
				want = "serial key-only"
			}
			if route != want {
				t.Fatalf("w=%d forced=%v: route %q, want %q", w, forced, route, want)
			}
		}
	}
	if joinBuildCPUsForTest.Load() != 0 || forceSerialJoinBuild.Load() {
		t.Fatal("a seam was left set")
	}
}
