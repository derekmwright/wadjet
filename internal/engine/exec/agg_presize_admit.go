// SPDX-License-Identifier: MIT

// This file holds the admission of an aggregate's OPTIONAL up-front capacity
// under a memory budget (#1706, line 1706r): a presize is a guess about future
// need, so it is bounded by what the plan says about the GROUP count where it
// says anything, and what is left is reserved REFUSABLY before it is
// allocated. See ADR-0006's 1706r entry.
package exec

import (
	"sync/atomic"
	"unsafe"

	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/engine/memory"
)

// AggPresizeRefusals counts optional presizes the budget refused (the
// aggregate then started at presizeFloor). Diagnostic, process-wide.
var AggPresizeRefusals atomic.Int64

const packedHashEntryBytes = int64(unsafe.Sizeof(packedHashEntry{}))

// presizeCeilingDivisor bounds one optional presize at budget/8. It is a
// ceiling on a GUESS, not a share: it reserves nothing, overrides no refusal
// and excludes no other operator's bytes — a presize under it is still
// refused when the room is not there, and a presize over it is halved until
// it fits under it (or reaches presizeFloor).
const presizeCeilingDivisor = 8

// presizeFloor is the capacity an aggregate starts from when its optional
// presize is refused: the smallest hash table the tables allocate anyway (16
// slots). Structures this small are allocated without admission and charged
// on the first reconcile like every other byte of group state — the one piece
// of up-front slack that stays on the forced route.
const presizeFloor = 16

// presizeBudgetTracker is the tracker an optional presize reserves against,
// or nil when the aggregate runs without a budget (an unbudgeted aggregate
// presizes exactly as it always did).
func (h *HashAggregate) presizeBudgetTracker() *memory.Tracker {
	if h.Spill == nil {
		return nil
	}
	t := h.Spill.Tracker()
	if t == nil || t.Budget() <= 0 {
		return nil
	}
	return t
}

// sizingGroupBound is an upper estimate of the groups this sink will hold,
// for SIZING only (0 = unknown). It is never a limit: every structure it
// sizes grows on demand, so an underestimate costs doublings, not an answer.
//
//   - A key made only of BOOLEAN columns has at most 3 values per column
//     (true, false, NULL): 3^k groups per grouping set, whatever the input.
//   - A planner NDV hint (merged HLL, distinct NON-NULL values) plus the
//     existing 12.5% slack, plus one NULL slot per key column; for a
//     partitioned sink, its share with the same skew slack resolveIndices'
//     NDV presize uses.
//
// The domain, when there is one, wins: it is a proof, the NDV share is an
// estimate a skewed partition can exceed. Grouping sets multiply both.
func (h *HashAggregate) sizingGroupBound() int64 {
	if len(h.GroupByCols) == 0 {
		return 0
	}
	sets := int64(1)
	if len(h.GroupingSets) > 0 {
		sets = int64(len(h.GroupingSets))
	}
	var bound int64
	if k := len(h.groupColTypes); k > 0 && k == len(h.GroupByCols) && k <= 10 {
		allBool := true
		for _, t := range h.groupColTypes {
			if t != batch.TypeBool {
				allBool = false
				break
			}
		}
		if allBool {
			bound = sets
			for i := 0; i < k; i++ {
				bound *= 3
			}
		}
	}
	if bound > 0 {
		// A domain is a fact, not an estimate: no partition can exceed it,
		// and an NDV share (which skew can exceed) must not undercut it.
		return bound
	}
	if ndv := h.GroupNDVHint; ndv > 0 {
		est := ndv + ndv/8 + int64(len(h.GroupByCols))
		if d := int64(h.cloneNDVDivisor); d > 1 {
			est = est/d + est/(8*d) + 1
		}
		bound = est * sets
	}
	return bound
}

// boundByGroups caps a presize capacity n at sizingGroupBound under a budget.
// Without a budget, or without a bound, n is returned unchanged.
func (h *HashAggregate) boundByGroups(n int) int {
	if h.presizeBudgetTracker() == nil {
		return n
	}
	if b := h.sizingGroupBound(); b > 0 && int64(n) > b {
		return int(b)
	}
	return n
}

// admitPresize reserves the rounded footprint cost(n) of an optional presize
// through the ordinary, refusable Tracker.Reserve BEFORE the caller allocates
// it, and returns the capacity to allocate:
//
//   - no budget: n, unadmitted (the unbudgeted engine is unchanged);
//   - n at or below presizeFloor: n, unadmitted (see presizeFloor);
//   - otherwise n is halved while cost(n) exceeds budget/presizeCeilingDivisor,
//     then reserved; a refusal abandons the presize and the aggregate starts
//     at presizeFloor. No forced fallback, no peer relief: an optional
//     capacity never takes room another operator needs.
//
// The reserved bytes are held in presizeHeld until reconcileGroupMemory hands
// them to the tracking charge (adoptPresizeHeld) or the state is dropped
// (releasePresizeHeld).
func (h *HashAggregate) admitPresize(n int, cost func(int) int64) int {
	t := h.presizeBudgetTracker()
	if t == nil || n <= presizeFloor {
		return n
	}
	ceiling := t.Budget() / presizeCeilingDivisor
	for n > presizeFloor && cost(n) > ceiling {
		n /= 2
	}
	if n <= presizeFloor {
		return presizeFloor
	}
	c := cost(n)
	if c <= 0 {
		// Nothing to admit: an off-heap array is charged by its committed
		// length, which starts at 0 (heapSliceBytes). Reserving 0 bytes on a
		// tracker already past its budget fails, and that failure would
		// shrink a capacity that costs nothing and count a refusal of nothing.
		return n
	}
	if err := t.Reserve(c); err != nil {
		AggPresizeRefusals.Add(1)
		return presizeFloor
	}
	h.presizeHeld += c
	return n
}

// adoptPresizeHeld settles presizeHeld against the reconcile's delta: up to
// delta bytes become tracking bytes in place (used does not move), and what
// the allocation did not use is released. Returns the part of delta still to
// be charged. Caller is reconcileGroupMemory.
func (h *HashAggregate) adoptPresizeHeld(delta int64) int64 {
	held := h.presizeHeld
	if held <= 0 {
		return delta
	}
	h.presizeHeld = 0
	adopt := held
	if delta < adopt {
		adopt = delta
	}
	if adopt < 0 {
		adopt = 0
	}
	h.Spill.AdoptReservedAsTracking(adopt)
	if rest := held - adopt; rest > 0 {
		h.Spill.Tracker().Release(rest)
	}
	return delta - adopt
}

// releasePresizeHeld returns a reservation no reconcile adopted: the state it
// was taken for was dropped (Close, a whole-state reset) before one ran.
func (h *HashAggregate) releasePresizeHeld() {
	if h.presizeHeld > 0 && h.Spill != nil {
		if t := h.Spill.Tracker(); t != nil {
			t.Release(h.presizeHeld)
		}
	}
	h.presizeHeld = 0
}

// lazyIndexCap is the capacity of a group index created on first use rather
// than in resolveIndices (the typed-generic genKeyIdx, the per-row paths'
// string index): the same 4096-slot default as before, bounded by the input
// estimate and the group estimate and admitted like any other presize.
func (h *HashAggregate) lazyIndexCap(cost func(int) int64) int {
	return h.admitPresize(h.boundByGroups(h.presizeBound(4096)), cost)
}

// appendReserve is the row count a group-key side array is pre-grown by
// before a batch's new groups are known (ensureAppendCap). Without a group
// bound it is every active row, as before; under a budget with a bound it is
// at most the groups the bound leaves room for, so a 3-group aggregate does
// not pre-grow its key arrays by a whole batch (at the bound it pre-grows
// nothing: a group the bound did not foresee still appends, through append's
// own growth). Once the groups EXCEED the bound the estimate was wrong, and
// the old batch-sized growth resumes.
func (h *HashAggregate) appendReserve(have, batchRows int) int {
	if h.appendGroupBound <= 0 {
		return batchRows
	}
	room := h.appendGroupBound - int64(have)
	if room < 0 || room >= int64(batchRows) {
		return batchRows
	}
	return int(room)
}

// Rounded allocation footprints, exactly as the constructors round them.

func hashSlotsFor(n int) int64 {
	c := 16
	target := n + n/3
	for c < target {
		c <<= 1
	}
	return int64(c)
}

func aggStrTableBytes(n int) int64    { return hashSlotsFor(n) * 16 }
func aggIntTableBytes(n int) int64    { return hashSlotsFor(n) * 16 }
func aggPackedTableBytes(n int) int64 { return hashSlotsFor(n) * packedHashEntryBytes }

// groupStatePoolBytes is a pool chunk of n groupStates.
func groupStatePoolBytes(n int) int64 { return int64(n) * 24 }

// preAllocBytes is what groupStatePool.preAlloc(n) allocates: a chunk of n
// only when n exceeds the standard chunk, nothing otherwise.
func preAllocBytes(n int) int64 {
	if n > groupStateChunkSize {
		return groupStatePoolBytes(n)
	}
	return 0
}

// allocGroupState is gsPool.alloc with the pool's FIRST chunk admitted as an
// optional presize under a budget: it is allocated lazily, by whichever path
// first needs a group state (a per-group path, the integer path's migration
// to the generic map on a NULL key, the NULL group of a single-key path), so
// it is admitted there rather than in resolveIndices. Later chunks are
// growth, charged by the next reconcile.
func (h *HashAggregate) allocGroupState() *groupState {
	if len(h.gsPool.chunks) == 0 && h.presizeBudgetTracker() != nil {
		if n := h.gsPool.nextChunkSize(); n > presizeFloor {
			h.gsPool.firstChunk = h.admitPresize(n, groupStatePoolBytes)
		}
	}
	return h.gsPool.alloc()
}

// heapSliceBytes counts a slice the caller allocates at capacity n with
// elemBytes per element, or 0 when it will be off-heap: groupMemoryUsage
// counts an off-heap array by its committed length, which starts at 0.
func (h *HashAggregate) heapSliceBytes(n int, elemBytes int64) int64 {
	if h.offheap != nil {
		return 0
	}
	return int64(n) * elemBytes
}
