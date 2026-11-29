// SPDX-License-Identifier: MIT

package memory

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	runtimemetrics "runtime/metrics"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/engine/diskio"
)

// Binary spill format type tags
const (
	spillTagNull      byte = 0
	spillTagBoolFalse byte = 1
	spillTagBoolTrue  byte = 2
	spillTagInt64     byte = 3
	spillTagFloat64   byte = 4
	spillTagString    byte = 5
	spillTagInt32     byte = 6
	spillTagFloat32   byte = 7
	// spillTagBytes carries a BYTES value as itself. Before it existed a
	// []byte fell to the writer's default arm and was stored as the DISPLAY
	// text fmt renders — "[104 105]" — which the reader handed back as a
	// string and BYTES SetValue accepted as a value, so a spilled group came
	// back keyed by nine ASCII bytes instead of by its two (#632). The value
	// is 8 to match exec's partialTag* set, which was numbered for it.
	spillTagBytes byte = 8
	// spillTagShapeOnly carries a SHAPE-ONLY row: a byte length and no bytes,
	// because the scan decoded lengths only (batch.ShapeOnlyLen, #791). It is
	// a tag of its own for the reason spillTagBytes is: written down any of
	// the value arms it would come back as a VALUE — 7 bytes of something, or
	// the text "7" — and a column the planner proved nobody reads the bytes of
	// would start carrying bytes that were never on disk. 11 continues past
	// exec's partialTag* set, whose 10 is the container tag.
	spillTagShapeOnly byte = 11
	spillRowMarker    byte = 0x01
	spillEndMarker    byte = 0x00
)

// spillFileSeq is a global atomic counter for unique spill file names.
// Prevents filename collisions when multiple SpillManagers (from concurrent
// tasks on the same worker) write to the same directory.
var spillFileSeq atomic.Int64

// SpillManager handles spilling data to disk when memory budget is exceeded.
type SpillManager struct {
	// dir is where this manager's spill files go. A root manager's is fixed
	// at construction; a statement scope's is created on first use beneath
	// its pool's directory and removed by the scope's Cleanup (StatementScope).
	dir     *spillDir
	tracker *Tracker
	mu      sync.Mutex
	files   []string

	// The AccountedOperator relief registry. A POINTER, so a statement scope
	// shares its pool's registry and relief crosses the statements of one
	// pool (ADR-0006's 2026-11-24 amendment), while TrackingOnlyView and
	// DegradedView keep registries of their own.
	*reliefRegistry

	// reservoirs sources the floating operator budget (GOMEMLIMIT − Σreservoir
	// actual − GC headroom). In Phase 3 it is wired for ACCOUNTING/observability
	// (Available()/Inspect) even while the floating threshold stays dormant. nil
	// falls back to the static tracker.Budget().
	reservoirs *ReservoirRegistry

	// floatingBudgetActive gates whether ShouldSpillFor thresholds against the
	// floating budget. Default false: reservoirs may be wired for accounting
	// while the spill DECISION still uses the tuned static 40%/90% path. Flipped
	// true only by SetFloatingBudgetActive — deploy-gated, safe only once the
	// system reservoirs (and Phase-4 mmap RSS-sampling) account for the
	// untracked transient heap that makes a 0.90 threshold safe.
	floatingBudgetActive bool

	cheapFrac float64 // --spill-cheap-fraction, default 0.90

	// trackingOnly makes ShouldSpillFor/ShouldSpill answer false
	// unconditionally while TrackBatch/ReleaseTracking still charge the
	// shared tracker. See TrackingOnlyView.
	trackingOnly bool

	// degradedBudget, when > 0, replaces the tracker's budget in
	// ShouldSpillFor/ShouldSpill threshold decisions. Set only on views
	// created by DegradedView for poison-suspect retries (#318).
	degradedBudget int64
}

// reliefRegistry is the AccountedOperator registry and its relief
// bookkeeping. Operators register via RegisterAccounted and RequestRelief
// ranks them by SpillableBytes. accountedPeak survives an operator's Close so
// a closed operator's peak OwnedBytes is still reported by Inspect.
type reliefRegistry struct {
	accountedMu   sync.Mutex
	accounted     []AccountedOperator
	accountedPeak map[uint64]int64 // InstanceID -> peak OwnedBytes
	// departed coalesces closed operators' final snapshots by Name (max peak
	// wins, count recorded) so Inspect stays bounded by the number of DISTINCT
	// operator names. A per-instance list here grows for the worker's lifetime
	// and its full dump rode every "task completed" log line — 48KB lines that
	// saturated journald and froze workers into reap (2026-08-15 seizures).
	departed map[string]*departedFootprint

	// relief bookkeeping for RequestRelief: per-instance cooldown after a
	// delivered<claimed shortfall, and a round-robin cursor for the
	// rotate-on-unrelieved-pressure pass.
	reliefMu       sync.Mutex
	lastReliefAt   map[uint64]time.Time
	rotationCursor int

	// backstopFailures counts drift-backstop evictions whose SpillSome
	// returned an error (forceSpillLargestOwned). The backstop has no caller
	// to hand that error to, so it is logged and counted here instead.
	backstopFailures atomic.Int64
}

func newReliefRegistry() *reliefRegistry {
	return &reliefRegistry{
		accountedPeak: make(map[uint64]int64),
		lastReliefAt:  make(map[uint64]time.Time),
	}
}

// spillDir is a manager's spill directory. A root's path is fixed and exists
// from construction. A statement scope's (parent != "") is created on first
// use and removed, with everything in it, by the scope's Cleanup. A use after
// that Cleanup gets the removed path back, so a late file creation fails
// instead of writing into a directory nothing will remove.
type spillDir struct {
	parent string // the pool's directory; "" for a root
	path   string

	mu     sync.Mutex
	made   bool
	closed bool
}

// get returns the directory, creating a scope's on first use. A scope whose
// directory cannot be created writes into its pool's directory instead, which
// is where every statement wrote before statement scopes existed.
func (d *spillDir) get() string {
	if d == nil {
		return ""
	}
	if d.parent == "" {
		return d.path
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.made && !d.closed {
		if err := os.Mkdir(d.path, 0o700); err != nil && !os.IsExist(err) {
			return d.parent
		}
		d.made = true
	}
	return d.path
}

// remove deletes a scope's directory and everything in it. A root's directory
// is shared by every scope and every pool on the same scratch root, and is
// never removed here.
func (d *spillDir) remove() error {
	if d == nil || d.parent == "" {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	if !d.made {
		return nil
	}
	d.made = false
	return os.RemoveAll(d.path)
}

// statementScopeSeq numbers statement scopes for their directory names.
var statementScopeSeq atomic.Int64

// StatementScope returns a manager for ONE statement of the pool sm heads. It
// charges sm's tracker and registers on sm's relief registry, so the
// statements of one pool share one budget and relieve one another
// (ADR-0006's 2026-11-24 amendment); its thresholds are sm's. What it owns is
// its FILES: they go in a directory of its own beneath sm's
// (`<scratch>/wadjet-spill/stmt-<pid>-<n>`, created on first use), and its
// Cleanup removes that directory and nothing else — never another statement's
// files, never the pool's. A scope of a scope is a scope of the same pool.
func (sm *SpillManager) StatementScope() *SpillManager {
	parent := sm.dir
	if parent != nil && parent.parent != "" {
		parent = &spillDir{path: parent.parent}
	}
	var dir *spillDir
	if parent != nil {
		dir = &spillDir{
			parent: parent.path,
			path:   filepath.Join(parent.path, fmt.Sprintf("stmt-%d-%d", os.Getpid(), statementScopeSeq.Add(1))),
		}
	}
	return &SpillManager{
		dir:                  dir,
		tracker:              sm.tracker,
		reliefRegistry:       sm.reliefRegistry,
		reservoirs:           sm.reservoirs,
		floatingBudgetActive: sm.floatingBudgetActive,
		cheapFrac:            sm.cheapFrac,
		trackingOnly:         sm.trackingOnly,
		degradedBudget:       sm.degradedBudget,
	}
}

// SharesRegistryWith reports whether sm and other register on one relief
// registry: true for a pool and its statement scopes, false for views with a
// registry of their own. For identity assertions.
func (sm *SpillManager) SharesRegistryWith(other *SpillManager) bool {
	return sm != nil && other != nil && sm.reliefRegistry == other.reliefRegistry
}

// RegistryCensus is the size of every per-instance structure of a relief
// registry: what a pool that outlives its statements must hold to a bound.
type RegistryCensus struct {
	Live      int // registered operators
	Slots     int // capacity of the registrant slice (stale slots are nil)
	Peaks     int // accountedPeak entries (live instances only)
	Cooldowns int // lastReliefAt entries (live instances only)
	Departed  int // departed summaries: one per distinct operator NAME, by design
}

// Census returns the registry's sizes.
func (sm *SpillManager) Census() RegistryCensus {
	sm.accountedMu.Lock()
	c := RegistryCensus{
		Live:     len(sm.accounted),
		Slots:    cap(sm.accounted),
		Peaks:    len(sm.accountedPeak),
		Departed: len(sm.departed),
	}
	sm.accountedMu.Unlock()
	sm.reliefMu.Lock()
	c.Cooldowns = len(sm.lastReliefAt)
	sm.reliefMu.Unlock()
	return c
}

// defaultSpillCheapFraction is the fraction of the floating operator budget at
// which SpillCheap operators begin spilling. The deploy can override it via
// --spill-cheap-fraction; the SF100 A/B tunes it (design memo R1).
const defaultSpillCheapFraction = 0.90

// NewSpillManager creates a spill manager that writes temp files to the given directory.
func NewSpillManager(dir string, tracker *Tracker) (*SpillManager, error) {
	root := filepath.Join(dir, "wadjet-spill")
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, fmt.Errorf("creating spill dir: %w", err)
	}
	return &SpillManager{
		dir:            &spillDir{path: root},
		tracker:        tracker,
		cheapFrac:      defaultSpillCheapFraction,
		reliefRegistry: newReliefRegistry(),
	}, nil
}

// SetReservoirs wires the reservoir registry for ACCOUNTING — it makes
// Available()/Inspect reflect live reservoir occupancy. It does NOT activate the
// floating spill threshold; ShouldSpillFor stays on the tuned static 40%/90%
// path until SetFloatingBudgetActive(true) is called separately. Safe to call
// once at construction; nil leaves the static fallback.
func (sm *SpillManager) SetReservoirs(rr *ReservoirRegistry) { sm.reservoirs = rr }

// SetFloatingBudgetActive enables (true) or disables (false, default) the
// floating-budget spill threshold in ShouldSpillFor. When false, ShouldSpillFor
// uses the tuned static 40%/90% thresholds even if a reservoir registry is
// wired. When true, SpillCheap triggers at cheapFrac of the live floating budget
// (GOMEMLIMIT − Σreservoir actual − GC headroom) and SpillExpensive at 0.98.
// Deploy-gated: safe only once the system reservoirs account for the untracked
// transient heap (mmap working set via Phase-4 RSS-sampling).
func (sm *SpillManager) SetFloatingBudgetActive(active bool) { sm.floatingBudgetActive = active }

// SetCheapFraction overrides the SpillCheap threshold fraction (default 0.90).
// Ignored unless 0 < f < 1.
func (sm *SpillManager) SetCheapFraction(f float64) {
	if f > 0 && f < 1 {
		sm.cheapFrac = f
	}
}

// TrackingOnlyView returns a SpillManager that charges the SAME tracker as
// sm (TrackBatch/ReleaseTracking/PublishOwned all flow to the shared pool)
// but never asks its operators to spill: ShouldSpillFor and ShouldSpill
// answer false unconditionally, including the heap-pressure backstop.
//
// Built for morsel-parallel clone partials (morsel-execution.md §4.3):
// clone accumulation must be visible to admission and to the PRIMARY
// operator's spill trigger — clone reservations push tracker.Used up, so
// the primary trips at the same cumulative point the serial pipeline would
// — but clones themselves never spill. There is no concurrent spill format;
// under pressure the fragment runner collapses parallelism and merges
// clones into the spill-armed primary instead. Operators registered on the
// view (RegisterAccounted) are invisible to the real manager's relief
// targeting, which walks only its own registry — by design, since a clone
// cannot honor SpillSome.
func (sm *SpillManager) TrackingOnlyView() *SpillManager {
	return &SpillManager{
		dir:            sm.dir,
		tracker:        sm.tracker,
		cheapFrac:      sm.cheapFrac,
		reliefRegistry: newReliefRegistry(),
		trackingOnly:   true,
	}
}

// DegradedView returns a SpillManager view for a poison-suspect retry
// (#318): it shares sm's spill directory and tracker (charges land on the
// shared pool exactly as before), but its spill DECISIONS threshold against
// budgetCap instead of the full pool budget. With a deliberately small cap,
// every registered operator spills early and keeps its in-memory state
// bounded — the ADR-0006 machinery engages far below the heap ceiling that
// killed the previous attempt, instead of at 40% of a budget the task
// already proved it can blow through.
//
// Like TrackingOnlyView, the view keeps its own AccountedOperator registry:
// the degraded task's operators are invisible to the parent manager's
// relief targeting. That is acceptable here by construction — the low
// thresholds keep their footprints too small to be useful relief victims.
func (sm *SpillManager) DegradedView(budgetCap int64) *SpillManager {
	return &SpillManager{
		dir:            sm.dir,
		tracker:        sm.tracker,
		cheapFrac:      sm.cheapFrac,
		reliefRegistry: newReliefRegistry(),
		degradedBudget: budgetCap,
	}
}

// DegradedBudget returns the reduced budget this view thresholds against,
// or 0 for a normal manager.
func (sm *SpillManager) DegradedBudget() int64 { return sm.degradedBudget }

// SpillBudget is the budget operators should size their own spill decisions
// against (drain floors, relief targets): the tracker's budget, unless this
// is a DegradedView whose reduced cap wins. Exported so operators do not
// reach for Tracker().Budget() and miss the degradation.
func (sm *SpillManager) SpillBudget() int64 { return sm.effectiveBudget() }

// IsTrackingOnly reports whether this manager is a TrackingOnlyView — a
// clone-partial accounting view whose operators must never spill (there is
// no concurrent spill format). The #326 drain-instead-of-sleep valve checks
// it so a clone under heap pressure sleeps rather than drains.
func (sm *SpillManager) IsTrackingOnly() bool { return sm.trackingOnly }

// departedFootprint is the per-Name aggregate of closed operators' final
// snapshots: the max-peak instance's footprint plus how many instances closed
// under that name.
type departedFootprint struct {
	f     OperatorFootprint
	count int
}

// RegisterAccounted adds an AccountedOperator to the Phase-2 relief registry
// and returns an unregister closure. The closure folds the operator's final
// footprint (peak OwnedBytes) into the per-Name departed aggregate so a closed
// operator's peak is still surfaced by Inspect.
func (sm *SpillManager) RegisterAccounted(op AccountedOperator) func() {
	sm.accountedMu.Lock()
	sm.accounted = append(sm.accounted, op)
	if sm.accountedPeak == nil {
		sm.accountedPeak = make(map[uint64]int64)
	}
	sm.accountedMu.Unlock()
	return func() {
		sm.accountedMu.Lock()
		defer sm.accountedMu.Unlock()
		for i, x := range sm.accounted {
			if x == op {
				f := op.Inspect() // Closed-zeros; peak comes from accountedPeak
				f.OwnedBytes = sm.accountedPeak[f.InstanceID]
				if sm.departed == nil {
					sm.departed = make(map[string]*departedFootprint)
				}
				if d, ok := sm.departed[f.Name]; ok {
					d.count++
					if f.OwnedBytes > d.f.OwnedBytes {
						d.f = f
					}
				} else {
					sm.departed[f.Name] = &departedFootprint{f: f, count: 1}
				}
				// Delete without leaving the vacated tail slot aliasing an
				// operator: an append-deletion keeps the departed operator
				// reachable from the backing array until a later register
				// overwrites the slot — on a worker's shared manager, possibly
				// never (#1706).
				last := len(sm.accounted) - 1
				copy(sm.accounted[i:], sm.accounted[i+1:])
				sm.accounted[last] = nil
				sm.accounted = sm.accounted[:last]
				// Drop this instance's published owned-byte counter so OwnedTotal
				// reflects only LIVE operators. Without this, every closed
				// instance leaks its last value into OwnedTotal for the worker's
				// lifetime (SF100 Run 1: drift hit -146 GB). delete(accountedPeak)
				// too so the per-instance peak map doesn't grow unbounded.
				if sm.tracker != nil {
					sm.tracker.UnpublishOwned(f.InstanceID)
				}
				delete(sm.accountedPeak, f.InstanceID)
				// The relief cooldown entry likewise belongs to a live
				// instance only; left behind, the table grows by one entry
				// per instance that ever entered cooldown, for the manager's
				// lifetime. reliefMu is never held while taking accountedMu.
				sm.reliefMu.Lock()
				delete(sm.lastReliefAt, f.InstanceID)
				sm.reliefMu.Unlock()
				return
			}
		}
	}
}

// SpillUrgency describes how much pressure is needed before this operator
// should spill. Operators self-classify based on the cost of their spill path.
//
// SpillCheap is for spill paths that are bounded and recoverable: build-side
// hash tables, hash-aggregate hash tables. Triggering slightly early costs
// little.
//
// SpillExpensive is for spill paths that stream large data to disk just to
// read it back: probe-side bridge collectors. Triggering this unnecessarily
// destroys wall-clock proportional to the probe table size.
type SpillUrgency int

const (
	SpillCheap     SpillUrgency = iota // spill when budget is 60% used
	SpillExpensive                     // spill when budget is 90% used
)

// ShouldSpillFor uses static effective-budget thresholds of 40% for SpillCheap
// and 90% for SpillExpensive, plus the global heap-pressure breaker.
// Tracking-only mode never requests spill. The explicitly enabled floating
// budget path instead uses cheapFrac and 98% of live available operator budget;
// merely wiring reservoirs does not activate it.
// Threshold rationale: project_q17_sf100_instrumented_2026-05-17.md and
// project_bufio_fix_sf100_2026-05-18.md; TestHashJoin_Q17ShapeRepro covers the shape.
// See docs/internals/memory-cost-sensitive-spill-thresholds.md for the design.
func (sm *SpillManager) ShouldSpillFor(urgency SpillUrgency) bool {
	if sm.trackingOnly {
		return false
	}
	// Floating-budget path: the threshold is a fraction of the LIVE available
	// operator budget (GOMEMLIMIT − Σreservoir actual − GC headroom) rather than
	// the static pool budget. cheapFrac (default 0.90) gates SpillCheap;
	// SpillExpensive uses 0.98. This path is DORMANT until floatingBudgetActive
	// is flipped (deploy-gated) — merely wiring a reservoir registry for
	// accounting does NOT activate it, because the floating budget is mmap-blind
	// until Phase-4 RSS-sampling and a 0.90 threshold against it would risk the
	// Q17/Q18 worker reap. Until activated, the static path below preserves the
	// tuned 40%/90% behavior.
	if sm.floatingBudgetActive && sm.reservoirs != nil {
		budget := sm.reservoirs.Available()
		if budget > 0 && budget != math.MaxInt64 {
			frac := sm.cheapFrac
			if urgency == SpillExpensive {
				frac = 0.98
			}
			if sm.tracker != nil && sm.tracker.Used() > int64(float64(budget)*frac) {
				return true
			}
		}
		return heapPressureExceeded()
	}
	if sm.tracker != nil && sm.effectiveBudget() > 0 {
		used := sm.tracker.Used()
		budget := sm.effectiveBudget()
		var threshold int64
		switch urgency {
		case SpillExpensive:
			threshold = budget * 90 / 100
		default:
			threshold = budget * 40 / 100
		}
		if used > threshold {
			return true
		}
	}
	return heapPressureExceeded()
}

// effectiveBudget is the budget spill decisions threshold against: the
// tracker's, unless this is a DegradedView (#318), whose reduced cap wins.
func (sm *SpillManager) effectiveBudget() int64 {
	if sm.degradedBudget > 0 {
		return sm.degradedBudget
	}
	if sm.tracker == nil {
		return 0
	}
	return sm.tracker.Budget()
}

// ShouldSpill checks tracked use against 60% of effective budget OR the
// process-wide heap-pressure breaker; tracking-only mode returns false.
// The heap signal catches allocations bypassing trackers, so accurate local
// accounting alone must not remove this independent backstop.
// Rate-limit shared runtime.ReadMemStats samples to once per 100ms.
// See docs/internals/memory-cooperative-and-heap-spill-signals.md for the design.
func (sm *SpillManager) ShouldSpill() bool {
	if sm.trackingOnly {
		return false
	}
	if sm.tracker != nil && sm.effectiveBudget() > 0 &&
		sm.tracker.Used() > sm.effectiveBudget()*60/100 {
		return true
	}
	return heapPressureExceeded()
}

// heapPressureRatio is the fraction of GOMEMLIMIT at which the global
// heap-pressure circuit breaker fires. This is a backstop for allocation
// paths that bypass the per-operator memory tracker. After Phase 1 of
// the spill-trigger redesign, the tracker should be accurate enough that
// this circuit breaker rarely or never fires; when it does, the WARN log
// is a signal that there's an unaccounted allocation site to fix.
//
// Set to 0.95 (was 0.5 in PR #38, 0.7 originally) so we only spill for
// genuine OOM-imminent situations.
const heapPressureRatio = 0.95

// heapBackpressureRatio is the fraction of GOMEMLIMIT at which fragment
// runners pause briefly before reading the next batch. Lower than the
// 0.95 spill threshold because backpressure is non-destructive — it just
// slows the producer to let GC catch up and downstream operators drain.
//
// 0.70 lines up with the GOGC=100 collection cycle: the GC keeps live
// heap to roughly half of the trigger point, so pausing when total heap
// crosses 70% of GOMEMLIMIT gives one full collection cycle of headroom
// before the 95% spill backstop or the cgroup MemoryHigh ceiling fire.
//
// Set via WADJET_HEAP_BACKPRESSURE_RATIO env var (e.g. "0.6") for tuning.
// Disable with "0" or by leaving GOMEMLIMIT unset.
const heapBackpressureRatio = 0.70

// Both gauges are lock-free: per-batch callers across every operator hit
// these on hot paths, and a plain mutex around the 100ms cache serialized
// all of them (13% of worker mutex block, SF100 2026-08-12 profile). A
// CAS on the check timestamp elects exactly one refresher per 100ms
// window; every other caller reads the cached value. Losers during a
// refresh return the previous value — staleness bounded by the same
// 100ms the cache already allows.
var (
	heapPressureLastCheckNS atomic.Int64 // unix nanos of last refresh
	heapPressureLastValue   atomic.Bool
	heapPressureMemLimit    atomic.Int64 // cached debug.SetMemoryLimit value; 0 = unread
)

var (
	heapBackpressureLastCheckNS atomic.Int64
	heapBackpressureLastValue   atomic.Bool // reclaimable-adjusted
	heapBackpressureRawValue    atomic.Bool // raw HeapAlloc, same refresh
	heapBackpressureRatioOnce   sync.Once
	heapBackpressureRatioEff    float64
)

// Reclaimable heap: bytes the process can hand back on demand — today the
// decoded row-group chunk cache, evictable at any moment via ledger relief
// or the worker's shed valve. Both pressure gauges subtract these bytes
// before comparing against their thresholds: pressure that eviction could
// relieve must slow the CACHE, not execution. The 2026-08-12 SF100
// baseline is the motivating failure: 6 GiB of resident cache held
// HeapAlloc near the 0.70 backpressure threshold, morsel dispensers
// collapsed fragments to serial (31-45 collapses/arm vs 0 with the cache
// off), and Q08/Q17 intermittently ran ~2-minute broadcast-join legs on
// one core. RawHeapBackpressureActive keeps the unadjusted signal for the
// consumers whose job is to evict (worker cache-shed valve, admission
// pause) or to diagnose (heap profiler).
var heapReclaimableBytesFn atomic.Pointer[func() int64]

// SetReclaimableBytesFunc registers the process's reclaimable-bytes
// reporter (worker startup: the decoded-chunk cache's Size). f must be
// cheap and non-blocking — it runs inside the gauges' 100ms refresh.
// nil unregisters.
func SetReclaimableBytesFunc(f func() int64) {
	if f == nil {
		heapReclaimableBytesFn.Store(nil)
		return
	}
	heapReclaimableBytesFn.Store(&f)
}

func reclaimableBytes() int64 {
	if p := heapReclaimableBytesFn.Load(); p != nil {
		if n := (*p)(); n > 0 {
			return n
		}
	}
	return 0
}

// cachedMemLimit returns the GOMEMLIMIT, reading it once via
// debug.SetMemoryLimit(-1) and caching. The read is idempotent, so a
// racing double-read is harmless.
func cachedMemLimit() int64 {
	if v := heapPressureMemLimit.Load(); v != 0 {
		return v
	}
	v := debug.SetMemoryLimit(-1)
	heapPressureMemLimit.Store(v)
	return v
}

func effectiveHeapBackpressureRatio() float64 {
	heapBackpressureRatioOnce.Do(func() {
		heapBackpressureRatioEff = heapBackpressureRatio
		if v := os.Getenv("WADJET_HEAP_BACKPRESSURE_RATIO"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 && f < 1 {
				heapBackpressureRatioEff = f
			}
		}
	})
	return heapBackpressureRatioEff
}

// HeapBackpressurePauseDuration is how long PauseOnHeapBackpressure
// sleeps when HeapBackpressureActive fires. 50ms is one to two GC cycles
// at typical SF100 allocation rates — long enough for live heap to drop,
// short enough that downstream consumers don't time out.
const HeapBackpressurePauseDuration = 50 * time.Millisecond

// PauseOnHeapBackpressure is a one-line helper that callers can invoke
// between batches: if heap pressure is high, sleep briefly so GC can
// catch up. Returns ctx.Err() if the context is cancelled during the
// pause, nil otherwise (including when no pressure is detected).
//
// Cheap when no pressure: one cached-atomic check.
func PauseOnHeapBackpressure(ctx context.Context) error {
	if !HeapBackpressureActive() {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(HeapBackpressurePauseDuration):
	}
	return nil
}

// HeapBackpressureActive reports whether process heap usage is high
// enough that batch producers in fragment runners should pause briefly
// to let GC catch up and downstream operators drain. Cached for 100 ms
// across all callers so the per-batch overhead stays near zero.
//
// The signal is intentionally a coarse tide gauge — a process-wide
// HeapAlloc check, NOT a per-operator tracker check. The motivating
// failure mode (Q17 SF100, 2026-05-07) was tasks heap-thrashing while
// the tracker reported only ~80MB used because the actual 20GB+ of
// per-task heap lived in transient parquet decode + hash routing
// allocations that no operator owns long enough to be Spillable.
//
// Use this between batches in the consume loop, not in per-row hot
// paths. Returns false when GOMEMLIMIT is unset.
func HeapBackpressureActive() bool {
	_, adj := heapBackpressureVals()
	return adj
}

// RawHeapBackpressureActive is HeapBackpressureActive WITHOUT the
// reclaimable-bytes deduction: raw HeapAlloc against the same threshold.
// This is the right signal only for consumers that respond by freeing the
// reclaimable bytes themselves (the worker's cache-shed valve and the
// cache admission pause — eviction must engage while the adjusted gauge
// stays quiet) or that capture diagnostics of the high-heap state (heap
// profiler). Execution decisions must use HeapBackpressureActive.
func RawHeapBackpressureActive() bool {
	raw, _ := heapBackpressureVals()
	return raw
}

// heapBackpressureOverride is a test seam: >0 forces both gauges on, <0
// forces them off, 0 (default) reads the real heap. The valve's inputs
// (GOMEMLIMIT, live heap) cannot be set deterministically from a unit
// test, and the #326 drain-instead-of-sleep behavior needs the valve
// held open for a whole pipeline run.
var heapBackpressureOverride atomic.Int32

// SetHeapBackpressureForTesting forces the heap-backpressure gauges: v>0
// forces active, v<0 forces inactive, v==0 restores real measurement.
// Test-only; callers must restore 0 via defer.
func SetHeapBackpressureForTesting(v int32) {
	heapBackpressureOverride.Store(v)
}

// HeapBackpressureThresholdBytes returns the byte threshold at which the
// heap-backpressure valve fires (heapBackpressureRatio × GOMEMLIMIT), or 0
// when no GOMEMLIMIT is set (valve disabled). Callers use it to judge
// whether an operator's own footprint is a material share of the pressure
// ceiling (#326).
func HeapBackpressureThresholdBytes() int64 {
	ratio := effectiveHeapBackpressureRatio()
	if ratio <= 0 {
		return 0
	}
	limit := cachedMemLimit()
	if limit <= 0 || limit == math.MaxInt64 {
		return 0
	}
	return int64(float64(limit) * ratio)
}

// heapBackpressureVals returns (raw, reclaimable-adjusted) backpressure,
// refreshing both cached values together under the CAS election.
func heapBackpressureVals() (raw, adj bool) {
	if v := heapBackpressureOverride.Load(); v != 0 {
		return v > 0, v > 0
	}
	ratio := effectiveHeapBackpressureRatio()
	if ratio <= 0 {
		return false, false
	}
	now := time.Now().UnixNano()
	last := heapBackpressureLastCheckNS.Load()
	if now-last < int64(100*time.Millisecond) ||
		!heapBackpressureLastCheckNS.CompareAndSwap(last, now) {
		// Fresh enough, or another caller won the refresh.
		return heapBackpressureRawValue.Load(), heapBackpressureLastValue.Load()
	}

	limit := cachedMemLimit()
	if limit <= 0 || limit == math.MaxInt64 {
		heapBackpressureRawValue.Store(false)
		heapBackpressureLastValue.Store(false)
		return false, false
	}

	alloc := heapAllocBytesNoSTW()
	threshold := int64(float64(limit) * ratio)
	raw = alloc > threshold
	adj = alloc-reclaimableBytes() > threshold
	heapBackpressureRawValue.Store(raw)
	heapBackpressureLastValue.Store(adj)
	return raw, adj
}

// heapAllocBytesNoSTW reads live heap bytes via runtime/metrics —
// equivalent to MemStats.HeapAlloc WITHOUT the stop-the-world that
// runtime.ReadMemStats performs. This function sits behind 100ms caches
// on the spill/backpressure hot paths, which refresh precisely when the
// heap is under pressure — the exact moment a ReadMemStats STW
// stretches worst (frozen-spin residual, SIGABRT dump 2026-08-14
// 02:14: ShouldSpillFor → heapPressureExceeded → ReadMemStats caught
// in [stopping the world]; docs/benchmarks/
// stall-family-postmortem-2026-08-14.md).
func heapAllocBytesNoSTW() int64 {
	s := []runtimemetrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	runtimemetrics.Read(s)
	return int64(s[0].Value.Uint64())
}

// PauseOnHeapBackpressureUnless is PauseOnHeapBackpressure with an exempt
// flag (drain-phase pipelines pass true and never pause).
func PauseOnHeapBackpressureUnless(ctx context.Context, exempt bool) error {
	if exempt {
		return ctx.Err()
	}
	return PauseOnHeapBackpressure(ctx)
}

// HeapPressureExceeded is the exported view of the process heap-pressure
// circuit breaker: HeapAlloc (less registered reclaimable bytes) >
// heapPressureRatio × GOMEMLIMIT (100ms-cached).
// Used by the Phase-5 mmap-relief trigger to gate MADV_DONTNEED on genuine
// pressure rather than relieving page cache when there is headroom.
func HeapPressureExceeded() bool { return heapPressureExceeded() }

// heapPressureExceeded returns true if the live heap (STW-free
// runtime/metrics read, less reclaimable bytes) is using more than
// heapPressureRatio of GOMEMLIMIT. Result is cached for 100 ms to keep
// the per-call overhead near zero on hot paths.
func heapPressureExceeded() bool {
	now := time.Now().UnixNano()
	last := heapPressureLastCheckNS.Load()
	if now-last < int64(100*time.Millisecond) {
		return heapPressureLastValue.Load()
	}
	if !heapPressureLastCheckNS.CompareAndSwap(last, now) {
		// Another caller won the refresh; use the value it will replace.
		return heapPressureLastValue.Load()
	}

	limit := cachedMemLimit()
	if limit <= 0 || limit == math.MaxInt64 {
		// No GOMEMLIMIT set — heap pressure check is disabled.
		heapPressureLastValue.Store(false)
		return false
	}

	alloc := heapAllocBytesNoSTW()
	threshold := int64(float64(limit) * heapPressureRatio)
	recl := reclaimableBytes()
	v := alloc-recl > threshold
	prev := heapPressureLastValue.Swap(v)
	if v && !prev {
		// Transition false→true: log loudly because the tracker missed something.
		// This indicates an allocation site that should be added to the tracker.
		slog.Warn("heap-pressure spill triggered (likely tracker accounting gap)",
			"heap_alloc_mb", alloc/(1<<20),
			"reclaimable_mb", recl/(1<<20),
			"threshold_mb", threshold/(1<<20),
			"gomemlimit_mb", limit/(1<<20),
		)
	}
	return v
}

// TrackBatch adds an estimated batch size to the memory tracker.
// Unlike Reserve(), this always succeeds — it accumulates usage past the
// budget so ShouldSpill() can detect the threshold crossing.
func (sm *SpillManager) TrackBatch(bytes int64) {
	if sm.tracker != nil && bytes > 0 {
		sm.tracker.ForceReserveFor(bytes, ForceSpillTracking)
	}
}

// AdoptReservedAsTracking hands bytes the caller reserved refusably (through
// Tracker().Reserve) over to the tracking charge, so they are released with
// ReleaseTracking like every other TrackBatch byte. `used` does not move.
func (sm *SpillManager) AdoptReservedAsTracking(bytes int64) {
	if sm.tracker != nil && bytes > 0 {
		sm.tracker.ConvertToForced(bytes, ForceSpillTracking)
	}
}

// ReleaseTracking releases the given amount from the memory tracker after
// spilling frees memory. Callers must track their own reserved amount and
// pass the delta. Do NOT use Reset() on shared trackers — it wipes other
// concurrent operators' accounting.
func (sm *SpillManager) ReleaseTracking(bytes int64) {
	if sm.tracker != nil && bytes > 0 {
		sm.tracker.ReleaseForced(bytes, ForceSpillTracking)
	}
}

// SpillRows writes rows to a temporary binary file on disk and returns the file path.
// Format: [column names header] [row marker + typed values per column]... [end marker]
func (sm *SpillManager) SpillRows(rows []map[string]any) (string, error) {
	if len(rows) == 0 {
		return "", nil
	}

	id := spillFileSeq.Add(1)
	path := filepath.Join(sm.dir.get(), fmt.Sprintf("spill-%d.%d.bin", os.Getpid(), id))

	f, err := os.Create(path)
	if err != nil {
		return "", fmt.Errorf("creating spill file: %w", err)
	}
	defer f.Close()

	wf, fl := diskio.NewWriter(f, diskio.Spill)
	w := bufio.NewWriterSize(wf, 64*1024) // 64KB write buffer

	// Derive stable column order from the first row
	columns := make([]string, 0, len(rows[0]))
	for k := range rows[0] {
		columns = append(columns, k)
	}
	sort.Strings(columns) // deterministic order

	// Write header: column count + column names
	var buf [8]byte
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(columns)))
	w.Write(buf[:4])
	for _, name := range columns {
		binary.LittleEndian.PutUint16(buf[:2], uint16(len(name)))
		w.Write(buf[:2])
		w.WriteString(name)
	}

	// Write rows
	for _, row := range rows {
		w.WriteByte(spillRowMarker)
		for _, col := range columns {
			v := row[col]
			if v == nil {
				w.WriteByte(spillTagNull)
				continue
			}
			switch val := v.(type) {
			case bool:
				if val {
					w.WriteByte(spillTagBoolTrue)
				} else {
					w.WriteByte(spillTagBoolFalse)
				}
			case int64:
				w.WriteByte(spillTagInt64)
				binary.LittleEndian.PutUint64(buf[:8], uint64(val))
				w.Write(buf[:8])
			case int:
				w.WriteByte(spillTagInt64)
				binary.LittleEndian.PutUint64(buf[:8], uint64(val))
				w.Write(buf[:8])
			case int32:
				w.WriteByte(spillTagInt32)
				binary.LittleEndian.PutUint32(buf[:4], uint32(val))
				w.Write(buf[:4])
			case float64:
				w.WriteByte(spillTagFloat64)
				binary.LittleEndian.PutUint64(buf[:8], math.Float64bits(val))
				w.Write(buf[:8])
			case float32:
				w.WriteByte(spillTagFloat32)
				binary.LittleEndian.PutUint32(buf[:4], math.Float32bits(val))
				w.Write(buf[:4])
			case string:
				w.WriteByte(spillTagString)
				binary.LittleEndian.PutUint32(buf[:4], uint32(len(val)))
				w.Write(buf[:4])
				w.WriteString(val)
			case []byte:
				// Its own tag, not the string one: the reader has to hand
				// back a []byte, because a string carrier is what BYTES
				// SetValue silently accepts as a VALUE (#632).
				w.WriteByte(spillTagBytes)
				binary.LittleEndian.PutUint32(buf[:4], uint32(len(val)))
				w.Write(buf[:4])
				w.Write(val)
			case batch.ShapeOnlyLen:
				// A row of a column whose bytes were never decoded. The
				// LENGTH goes to disk and nothing else, and it comes back as
				// the same refusal — down any value arm this would become a
				// value the file never held (#791).
				w.WriteByte(spillTagShapeOnly)
				binary.LittleEndian.PutUint32(buf[:4], uint32(val))
				w.Write(buf[:4])
			default:
				// Fallback: encode as string via fmt
				s := fmt.Sprintf("%v", val)
				w.WriteByte(spillTagString)
				binary.LittleEndian.PutUint32(buf[:4], uint32(len(s)))
				w.Write(buf[:4])
				w.WriteString(s)
			}
		}
	}
	w.WriteByte(spillEndMarker)
	if err := w.Flush(); err != nil {
		return "", fmt.Errorf("flushing spill file: %w", err)
	}
	fl.Finish()

	sm.mu.Lock()
	sm.files = append(sm.files, path)
	sm.mu.Unlock()

	return path, nil
}

// ReadSpilledRows reads all rows from a binary spilled file.
func ReadSpilledRows(path string) ([]map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening spill file: %w", err)
	}
	defer f.Close()

	// Drop-behind: raw-row spill files are read back once and deleted.
	r := bufio.NewReaderSize(diskio.NewDropBehindReader(f), 64*1024)
	var buf [8]byte

	// Read header: column names
	if _, err := io.ReadFull(r, buf[:4]); err != nil {
		return nil, fmt.Errorf("reading column count: %w", err)
	}
	numCols := int(binary.LittleEndian.Uint32(buf[:4]))
	columns := make([]string, numCols)
	for i := 0; i < numCols; i++ {
		if _, err := io.ReadFull(r, buf[:2]); err != nil {
			return nil, fmt.Errorf("reading column name length: %w", err)
		}
		nameLen := int(binary.LittleEndian.Uint16(buf[:2]))
		nameBuf := make([]byte, nameLen)
		if _, err := io.ReadFull(r, nameBuf); err != nil {
			return nil, fmt.Errorf("reading column name: %w", err)
		}
		columns[i] = string(nameBuf)
	}

	// Read rows
	var rows []map[string]any
	for {
		marker, err := r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("reading row marker: %w", err)
		}
		if marker == spillEndMarker {
			break
		}

		row := make(map[string]any, numCols)
		for _, col := range columns {
			tag, err := r.ReadByte()
			if err != nil {
				return nil, fmt.Errorf("reading type tag for %q: %w", col, err)
			}
			switch tag {
			case spillTagNull:
				row[col] = nil
			case spillTagBoolFalse:
				row[col] = false
			case spillTagBoolTrue:
				row[col] = true
			case spillTagInt64:
				if _, err := io.ReadFull(r, buf[:8]); err != nil {
					return nil, err
				}
				row[col] = int64(binary.LittleEndian.Uint64(buf[:8]))
			case spillTagInt32:
				if _, err := io.ReadFull(r, buf[:4]); err != nil {
					return nil, err
				}
				row[col] = int32(binary.LittleEndian.Uint32(buf[:4]))
			case spillTagFloat64:
				if _, err := io.ReadFull(r, buf[:8]); err != nil {
					return nil, err
				}
				row[col] = math.Float64frombits(binary.LittleEndian.Uint64(buf[:8]))
			case spillTagFloat32:
				if _, err := io.ReadFull(r, buf[:4]); err != nil {
					return nil, err
				}
				row[col] = math.Float32frombits(binary.LittleEndian.Uint32(buf[:4]))
			case spillTagString:
				if _, err := io.ReadFull(r, buf[:4]); err != nil {
					return nil, err
				}
				strLen := int(binary.LittleEndian.Uint32(buf[:4]))
				strBuf := make([]byte, strLen)
				if _, err := io.ReadFull(r, strBuf); err != nil {
					return nil, err
				}
				row[col] = string(strBuf)
			case spillTagBytes:
				if _, err := io.ReadFull(r, buf[:4]); err != nil {
					return nil, err
				}
				byteLen := int(binary.LittleEndian.Uint32(buf[:4]))
				valBuf := make([]byte, byteLen)
				if _, err := io.ReadFull(r, valBuf); err != nil {
					return nil, err
				}
				row[col] = valBuf
			case spillTagShapeOnly:
				if _, err := io.ReadFull(r, buf[:4]); err != nil {
					return nil, err
				}
				row[col] = batch.ShapeOnlyLen(binary.LittleEndian.Uint32(buf[:4]))
			default:
				return nil, fmt.Errorf("unknown spill type tag %d", tag)
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// Cleanup removes the spill files this manager recorded. On a statement
// scope it then removes the scope's directory with everything in it — every
// file an operator of that statement wrote there, recorded or not — and
// never touches another scope's directory or the pool's own files.
func (sm *SpillManager) Cleanup() error {
	sm.mu.Lock()
	files := sm.files
	sm.files = nil
	sm.mu.Unlock()

	var firstErr error
	for _, f := range files {
		if err := os.Remove(f); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := sm.dir.remove(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// RemoveSpilled unlinks one SpillRows file and drops it from the manager's
// file list. Operators that consumed a spilled-rows file call this instead
// of a bare os.Remove so the bookkeeping shrinks with the directory.
//
// This matters on the SHARED (worker-injected) manager path (#324): there
// plan.Cleanup never calls sm.Cleanup() — doing so would unlink concurrent
// queries' files — so a SpillRows file nobody removes individually outlives
// the query for the worker's lifetime, and sm.files would accumulate stale
// paths at one entry per spill forever.
func (sm *SpillManager) RemoveSpilled(path string) {
	if path == "" {
		return
	}
	sm.mu.Lock()
	for i, f := range sm.files {
		if f == path {
			sm.files = append(sm.files[:i], sm.files[i+1:]...)
			break
		}
	}
	sm.mu.Unlock()
	os.Remove(path)
}

// SpillDir returns the directory used for spill files. On a statement scope
// the first call creates it (StatementScope).
func (sm *SpillManager) SpillDir() string {
	return sm.dir.get()
}

// SpilledFiles returns the list of current spill files.
func (sm *SpillManager) SpilledFiles() []string {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	result := make([]string, len(sm.files))
	copy(result, sm.files)
	return result
}

// Tracker returns the underlying memory tracker. May return nil if the
// SpillManager was constructed without one. Used by call sites that need
// to report tracker accounting outside of the operator-level spill API.
func (sm *SpillManager) Tracker() *Tracker {
	return sm.tracker
}

// reliefCooldown is how long an operator is rested after it delivers
// materially less relief than it claimed (a contract violation), so the
// advisor stops re-hammering a victim that can't actually free what it
// reports.
const reliefCooldown = 30 * time.Second

// nowFunc is the clock used by the relief cooldown. A package var so tests can
// advance time deterministically without sleeping.
var nowFunc = time.Now

// ReliefSite names the registry path that is about to call an operator's
// SpillSome, for the test-only relief-call hook.
type ReliefSite string

const (
	ReliefSiteRequest      ReliefSite = "RequestRelief"
	ReliefSiteForceLargest ReliefSite = "forceSpillLargestOwned"
)

// reliefCallHook runs after the registry has selected an operator and released
// its lock, immediately before that operator's SpillSome. nil in production.
var reliefCallHook atomic.Pointer[func(ReliefSite, AccountedOperator)]

// SetReliefCallHook installs f to run between a relief path's selection of an
// operator and its SpillSome call, and returns the restore. TEST-ONLY: the
// registry calls a selected operator outside its lock, so the operator can
// unregister, start its next phase or close in between (#1706, line 1706k); a
// gate holds the call here to land it at a chosen point of the victim's
// lifecycle on every run instead of sampling the scheduler.
func SetReliefCallHook(f func(ReliefSite, AccountedOperator)) func() {
	var p *func(ReliefSite, AccountedOperator)
	if f != nil {
		p = &f
	}
	prev := reliefCallHook.Swap(p)
	return func() { reliefCallHook.Store(prev) }
}

func runReliefCallHook(site ReliefSite, op AccountedOperator) {
	if f := reliefCallHook.Load(); f != nil {
		(*f)(site, op)
	}
}

// RequestRelief asks registered AccountedOperators to free at least target
// bytes by spilling. It ranks candidates by SpillableBytes descending and
// ACCUMULATES relief across all willing operators — it never skips an operator
// for being individually too small (that skip reanimated the chained
// build/probe deadlock, see project_admission_control_rejected_2026-05-18). It
// never gates entry, never sleeps on the streaming path, and never refuses an
// operator the chance to spill.
//
// After pass 1, if pressure persists, a rotate pass advances past the
// most-recently-tried victims so we don't re-hammer the same one. Finally, if
// nothing was freed AND the tracker is drifting (OwnedTotal materially exceeds
// tracker.Used, i.e. there is an accounting gap), the drift-backstop
// force-spills the largest-OwnedBytes operator regardless of its SpillableBytes
// claim — the reactive floor that honest accounting must not delete.
func (sm *SpillManager) RequestRelief(target int64) (int64, error) {
	if target <= 0 {
		return 0, nil
	}
	var freed int64

	for freed < target {
		cands := sm.rankCandidates()
		if len(cands) == 0 {
			break
		}
		progressed := false
		for _, c := range cands {
			if freed >= target {
				break
			}
			op := sm.opByID(c.InstanceID)
			if op == nil {
				continue
			}
			want := target - freed
			claimed := op.EstimateRelief(want)
			if claimed <= 0 {
				continue
			}
			before := op.Inspect().OwnedBytes
			runReliefCallHook(ReliefSiteRequest, op)
			n, err := op.SpillSome(want)
			if err != nil {
				return freed, err
			}
			after := op.Inspect().OwnedBytes
			delivered := before - after
			if n > 0 {
				freed += n
				progressed = true
			}
			// Cool down an operator that delivered materially less than it
			// claimed — its SpillableBytes is a lie and re-asking wastes work.
			if delivered < claimed/2 {
				sm.cooldown(c.InstanceID)
			}
		}
		if !progressed {
			break
		}
	}

	if freed >= target {
		return freed, nil
	}

	// Drift-backstop: pass 1 freed nothing and the tracker is under-counting
	// real heap. Force-spill the largest-OwnedBytes operator regardless of its
	// SpillableBytes claim. Operators that genuinely cannot spill return 0
	// (harmless); the point is to spill SOMETHING reactively rather than let
	// drifted bytes OOM the worker.
	if freed == 0 && sm.driftExceeds(0.20) {
		if n := sm.forceSpillLargestOwned(target); n > 0 {
			freed += n
		}
	}
	return freed, nil
}

// rankCandidates snapshots the accounted registry, refreshes per-instance peak
// OwnedBytes, and returns Active operators with SpillableBytes > 0 that are not
// in cooldown, sorted by SpillableBytes descending.
func (sm *SpillManager) rankCandidates() []OperatorFootprint {
	sm.accountedMu.Lock()
	snaps := make([]OperatorFootprint, 0, len(sm.accounted))
	for _, op := range sm.accounted {
		f := op.Inspect()
		if f.OwnedBytes > sm.accountedPeak[f.InstanceID] {
			sm.accountedPeak[f.InstanceID] = f.OwnedBytes
		}
		snaps = append(snaps, f)
	}
	sm.accountedMu.Unlock()

	out := snaps[:0]
	for _, f := range snaps {
		if f.State == OpActive && f.SpillableBytes > 0 && !sm.inCooldown(f.InstanceID) {
			out = append(out, f)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SpillableBytes > out[j].SpillableBytes })
	return out
}

// opByID returns the live AccountedOperator with the given InstanceID, or nil.
func (sm *SpillManager) opByID(id uint64) AccountedOperator {
	sm.accountedMu.Lock()
	defer sm.accountedMu.Unlock()
	for _, op := range sm.accounted {
		if op.Inspect().InstanceID == id {
			return op
		}
	}
	return nil
}

// cooldown rests a LIVE instance. The relief call that decides to rest it runs
// outside accountedMu, so the instance may have unregistered by now; an entry
// written for it then would never be read or deleted again, one per such
// event for the pool's life (#1706, 1706j's residual). The liveness check and
// the write happen under accountedMu, the lock unregister holds while it
// deletes the entry, in unregister's own order (accountedMu, then reliefMu).
func (sm *SpillManager) cooldown(id uint64) {
	sm.accountedMu.Lock()
	defer sm.accountedMu.Unlock()
	live := false
	for _, op := range sm.accounted {
		if op.Inspect().InstanceID == id {
			live = true
			break
		}
	}
	if !live {
		return
	}
	sm.reliefMu.Lock()
	if sm.lastReliefAt == nil {
		sm.lastReliefAt = make(map[uint64]time.Time)
	}
	sm.lastReliefAt[id] = nowFunc()
	sm.reliefMu.Unlock()
}

func (sm *SpillManager) inCooldown(id uint64) bool {
	sm.reliefMu.Lock()
	defer sm.reliefMu.Unlock()
	last, ok := sm.lastReliefAt[id]
	if !ok {
		return false
	}
	return nowFunc().Sub(last) < reliefCooldown
}

// HeapDrift returns the Phase-4 accounting drift in bytes:
//
//	HeapInuse − (Tracker.OwnedTotal + Σreservoir.Actual)
//
// the unaccounted Go-heap residual (parquet decode arenas, kernel scratch,
// shuffle decode buffers) that no operator or reservoir owns. The caller
// supplies heapInuse (from runtime.MemStats) so this method never pays the STW
// ReadMemStats cost — the worker stats loop already samples it. mmap'd files and
// spill-readback page cache are absent from HeapInuse AND from the accounting
// terms, so they're symmetrically excluded (no category error). May be negative
// (sample skew / eviction); callers report it as-is.
//
// NOTE: this is HeapInuse-shaped and deliberately DISTINCT from driftExceeds,
// which measures OwnedTotal−Used (a within-ledger reserve-vs-published gap that
// drives the relief backstop). They share only OwnedTotal(); do not unify them.
func (sm *SpillManager) HeapDrift(heapInuse int64) int64 {
	var owned int64
	if sm.tracker != nil {
		owned = sm.tracker.OwnedTotal()
	}
	var reservoirActual int64
	if sm.reservoirs != nil {
		reservoirActual = sm.reservoirs.TotalActual()
	}
	return heapInuse - owned - reservoirActual
}

// driftExceeds reports whether the published owned total materially exceeds the
// tracker's reserved total — i.e. operators own more real heap than the tracker
// reserved for, signalling an accounting gap. Returns false when the tracker
// reports nothing (no basis to compare).
//
// This is the within-ledger reserve-vs-published gap (OwnedTotal−Used) that
// gates the RequestRelief backstop — NOT the same as HeapDrift, which is the
// heap-truth residual (HeapInuse − accounted). Keep the two distinct.
func (sm *SpillManager) driftExceeds(frac float64) bool {
	if sm.tracker == nil {
		return false
	}
	used := sm.tracker.Used()
	if used <= 0 {
		return false
	}
	owned := sm.tracker.OwnedTotal()
	drift := float64(owned-used) / float64(used)
	return drift > frac
}

// forceSpillLargestOwned spills the operator with the largest OwnedBytes,
// ignoring its SpillableBytes claim. The backstop for the accounting-gap case.
func (sm *SpillManager) forceSpillLargestOwned(target int64) int64 {
	sm.accountedMu.Lock()
	var best AccountedOperator
	var bestF OperatorFootprint
	for _, op := range sm.accounted {
		f := op.Inspect()
		if f.State == OpActive && f.OwnedBytes > bestF.OwnedBytes {
			best = op
			bestF = f
		}
	}
	sm.accountedMu.Unlock()
	if best == nil {
		return 0
	}
	runReliefCallHook(ReliefSiteForceLargest, best)
	n, err := best.SpillSome(target)
	if err != nil {
		// The backstop runs on a requester's behalf but is not the requester's
		// failure, so the error is not returned to it. The victim keeps its own
		// account of the failure: an operator whose failed spill left its state
		// intact goes on to answer, and one whose state it tore fails its own
		// statement with that error (#1706, line 1706o). What stays here is the
		// operator's record: logged with the victim's identity and counted.
		sm.backstopFailures.Add(1)
		slog.Warn("relief backstop eviction failed",
			"victim", bestF.Name,
			"victim_instance_id", bestF.InstanceID,
			"victim_owned_bytes", bestF.OwnedBytes,
			"target_bytes", target,
			"freed_bytes", n,
			"err", err,
		)
	}
	return n
}

// BackstopEvictionFailures returns how many drift-backstop evictions
// (forceSpillLargestOwned) failed with an error on this manager's relief
// registry. Each one is also logged at WARN with the victim's identity.
func (sm *SpillManager) BackstopEvictionFailures() int64 {
	return sm.backstopFailures.Load()
}

// Inspect returns the per-operator footprints for the AccountedOperator
// registry — live operators plus one aggregated entry per departed operator
// Name (max-peak instance, Departed = closed-instance count). Bounded by
// distinct names, not by how many instances have ever closed.
func (sm *SpillManager) Inspect() []OperatorFootprint {
	sm.accountedMu.Lock()
	defer sm.accountedMu.Unlock()
	out := make([]OperatorFootprint, 0, len(sm.accounted)+len(sm.departed))
	names := make([]string, 0, len(sm.departed))
	for name := range sm.departed {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		d := sm.departed[name]
		f := d.f
		f.Departed = d.count
		out = append(out, f)
	}
	for _, op := range sm.accounted {
		f := op.Inspect()
		if f.OwnedBytes > sm.accountedPeak[f.InstanceID] {
			sm.accountedPeak[f.InstanceID] = f.OwnedBytes
		}
		out = append(out, f)
	}
	return out
}
