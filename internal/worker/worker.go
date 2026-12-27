// SPDX-License-Identifier: AGPL-3.0-only

package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/derekmwright/wadjet/internal/dataplane"
	"github.com/derekmwright/wadjet/internal/distributed"
	"github.com/derekmwright/wadjet/internal/engine/diskio"
	"github.com/derekmwright/wadjet/internal/engine/exec"
	"github.com/derekmwright/wadjet/internal/engine/expr"
	"github.com/derekmwright/wadjet/internal/engine/memory"
	"github.com/derekmwright/wadjet/internal/engine/scan"
	"github.com/derekmwright/wadjet/internal/metrics"
	"github.com/derekmwright/wadjet/internal/storage/objstore"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
	"github.com/derekmwright/wadjet/internal/telemetry"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Config holds worker configuration.
type Config struct {
	NATSUrl       string
	WorkerID      string
	ClusterID     string // cluster this worker belongs to (for federated routing)
	MaxConcurrent int    // max concurrent tasks
	// MaxTaskDuration caps how long a single task may run before its context
	// is cancelled, guaranteeing its concurrency slot is eventually released
	// even if it wedges. The coordinator's per-task DeadlineUnixNano (the
	// query deadline) takes precedence when supplied; this is the floor for
	// the gRPC dispatch path when no deadline rides the dispatch. 0 = no cap.
	MaxTaskDuration  time.Duration
	CacheBytes       int64  // local LRU cache size
	MemoryBudget     int64  // per-task memory budget in bytes (0 = unlimited, no spill); used as legacy fallback when SharedPoolBudget is unset
	SharedPoolBudget int64  // worker-wide memory pool in bytes (0 = derived as MemoryBudget*MaxConcurrent). All concurrent tasks Reserve against this pool; spill triggers fire on cumulative worker pressure.
	SpillDir         string // directory for spill files (default: os temp dir)
	// DrainTimeout bounds Drain(): how long to wait for in-flight tasks and
	// then pending stage-output uploads before escalating to a hard stop.
	// 0 = unbounded (the platform's kill timeout — e.g. the Kubernetes
	// termination grace period — is the backstop).
	DrainTimeout     time.Duration
	ResultStoreBytes int64 // in-memory result store capacity (0 = disabled, results go to S3)

	// Reservoirs is the Phase-3 system-reservoir registry. When non-nil, the
	// worker registers its cache + result-store reservoirs against it and wires
	// it into the shared SpillManager for ACCOUNTING (Available()/drift). nil =
	// the legacy static-budget path.
	Reservoirs *memory.ReservoirRegistry
	// FloatingBudgetActive enables the deploy-gated floating spill threshold.
	// Default false: ShouldSpillFor stays on the tuned static 40%/90% path even
	// with reservoirs wired (the floating budget is mmap-blind until Phase-4
	// RSS-sampling).
	FloatingBudgetActive bool

	// PeerWireCompression s2-compresses raw WSHF payloads on outgoing
	// peer-exchange streams (docs/design/peer-wire-compression.md): the
	// wire carries a standard WSHC envelope every consumer already
	// decodes. ~20% fewer peer-stream bytes for ~1 core-GB/s of producer
	// CPU. Default false pending SF100 validation.
	PeerWireCompression bool
	// AsyncScratchPurge defers per-query stage-cache file deletion to a
	// paced background janitor instead of unlinking inline on the
	// query-complete broadcast handler (docs/design/async-scratch-purge.md
	// — the SF100 Q22/Q14/Q11 straggler-tail fix). False = inline unlinks
	// (pre-fix behavior, A/B kill switch).
	AsyncScratchPurge bool
	// StreamingShuffleRead decodes WSHF/WSHC exchange inputs directly from
	// the peer/S3 byte stream instead of staging whole files to NVMe +
	// mmap first (docs/design/exchange-streaming-consumption.md §3 D1).
	// Default on at the CLI (SF100-validated); false is the kill switch.
	StreamingShuffleRead bool

	// ScanDecodeAhead decodes parquet row groups ahead of scan consumption
	// with a bounded window instead of one group per pull
	// (docs/design/scan-decode-pipelining.md). Default false pending SF100
	// validation. ScanDecodeAheadBytes bounds decoded-but-unconsumed bytes
	// per scan source; <= 0 selects the engine default (256 MiB).
	ScanDecodeAhead      bool
	ScanDecodeAheadBytes int64

	// ShuffleDecodeAhead fans WSHF chunk decode out to CPU-token-budgeted
	// workers behind the streaming reader's scanner, with strict in-order
	// delivery (docs/design/shuffle-decode-ahead.md — the q08/q09 probe
	// width-plateau fix). Default on at the CLI; false is the kill switch
	// restoring the serial streaming reader.
	ShuffleDecodeAhead bool

	// DecodedCacheBytes bounds the worker-lifetime decoded-chunk cache:
	// decoded base-table parquet column chunks reused across queries and
	// runs instead of re-paying zstd decompress + decode
	// (docs/design/decoded-rowgroup-cache.md). 0 (the default) disables
	// the cache entirely — the kill switch. Registered as a hard system
	// reservoir and as a relief target (evicts before operators spill).
	DecodedCacheBytes int64

	// MmapRelief enables the Phase-5 MADV_DONTNEED relief of cold mmap'd cache
	// files under heap pressure. Default false: fully dormant (no region
	// tracking, no per-Next cost, no syscall). Deploy-gated.
	MmapRelief bool
	// MmapReliefThresholdMB is the TOTAL process RSS ceiling in MB at/above
	// which relief MADV_DONTNEEDs the coldest mmap to bring RSS back down. Tune
	// below the worker's cgroup memory.max so relief has headroom (e.g. ~16000
	// on a ~20 GB per-proc envelope). 0 leaves the default. Only meaningful when
	// MmapRelief is true.
	MmapReliefThresholdMB int64

	// BoundedDirtyWrites enables windowed sync_file_range writeback (plus
	// FADV_DONTNEED on spill-class files) for all large sequential disk
	// writes, capping each writer's dirty page-cache footprint so kernel
	// reclaim stops evicting the mmap'd cache pages concurrent tasks are
	// walking (see internal/engine/diskio). Default false: writes rely on
	// kernel writeback as before. Deploy-gated.
	BoundedDirtyWrites bool

	// PeerListenAddr enables the streaming-exchange PeerExchange server
	// (worker→worker shuffle fetches, docs/design/streaming-exchange.md)
	// on the given listen address (e.g. ":9095"; ":0" in tests). Empty
	// (the zero value) = no peer server: this worker serves no fetches
	// and advertises no peer address, so coordinators never hint at it.
	PeerListenAddr string
	// PeerAdvertiseAddr overrides the peer address carried in heartbeats.
	// Empty = derived from the bound listener (specific IP, else the first
	// non-loopback unicast IPv4).
	PeerAdvertiseAddr string

	// MorselWorkers controls intra-fragment parallel pipeline consumers per
	// task (morsel-driven execution, docs/design/morsel-execution.md). 0
	// (zero value) and 1 = serial, today's behavior — dormant-safe. -1 =
	// auto: width adapts to fragment input size and idle CPU tokens. N>1 =
	// fixed width of N (bypasses the size gate; testing/benchmark knob).
	// Extra consumers are bounded worker-wide by a CPU-token pool sized
	// GOMAXPROCS−2 so concurrent tasks cannot oversubscribe cores.
	MorselWorkers int
}

// DefaultConfig returns default worker configuration.
// taskGCDisabled turns off the per-task forced runtime.GC() after
// memory-intensive tasks (WADJET_TASK_GC=0). Read once at init: the
// discipline predates the memory ledger and is under A/B for the
// steady-regime GC-tax hypothesis.
var taskGCDisabled = os.Getenv("WADJET_TASK_GC") == "0"

// forcedGCMinGap coalesces the per-task forced GCs. Stage drains complete
// many tasks in a burst (STW-fix validation run 2026-08-14, results/
// 20260814-*: 40 task completions in the firing minute) and each
// join/agg/sort/window completion forced a synchronous runtime.GC — a
// stop-the-world train in which every GC after the first collects almost
// nothing. Under writeback pressure the stretched STWs produced the
// residual frozen-spin firings after the ReadMemStats storm fix
// (10efb1b). One forced GC per gap preserves the discipline's purpose
// (heap released between memory-intensive tasks; see the shouldGC comment
// above) at burst-safe cost.
const forcedGCMinGap = 2 * time.Second

// lastForcedGCNano is the unix-nano time of the last per-task forced GC.
var lastForcedGCNano atomic.Int64

// claimForcedGCSlot returns true if the caller should run a forced GC:
// at most one claim per minGap, decided by CAS so concurrent task
// completions cannot double-claim.
func claimForcedGCSlot(last *atomic.Int64, now time.Time, minGap time.Duration) bool {
	prev := last.Load()
	if now.UnixNano()-prev < int64(minGap) {
		return false
	}
	return last.CompareAndSwap(prev, now.UnixNano())
}

func DefaultConfig() Config {
	return Config{
		MaxConcurrent:    4,
		MaxTaskDuration:  30 * time.Minute,  // matches the coordinator's default query timeout
		CacheBytes:       256 * 1024 * 1024, // 256 MB
		ResultStoreBytes: 512 * 1024 * 1024, // 512 MB — avoids S3 round-trips for inter-stage results
	}
}

// Worker pulls tasks from NATS, executes them, and publishes results.
// Pool-pressure-gated task pull (see taskLoop). Threshold is just under
// the spill trigger (~75%) so we hold new tasks back BEFORE existing
// tasks have to spill. Backoff is short — the goal is to defer the next
// fetch by a beat, not to stall progress; the pull loop re-enters
// immediately and re-checks pressure on the next iteration.
const (
	poolPressurePullThreshold = 0.70
	poolPressurePullBackoff   = 100 * time.Millisecond
	// dispatchBackpressureWarn is how often a saturated worker logs that it is
	// holding a dispatched task it has no free slot for. Makes a wedged worker
	// visible in its own logs instead of stalling silently (#101).
	dispatchBackpressureWarn = 15 * time.Second
	// livenessMarkerInterval is the cadence of the unconditional
	// "liveness marker" log line; the deploy-side silent-stall watchdog
	// fires when a live worker's journal shows >2 missed intervals.
	// Keep the watchdog's silence window >2× this value.
	livenessMarkerInterval = 30 * time.Second
	// priorityLaneSlots is the dedicated concurrency for the latency-
	// critical task lane (SubjectPriTasksAll), OUTSIDE MaxConcurrent. The
	// lane carries only planner-bounded dimension-class tasks (dyn-filter
	// emitter scans); 2 covers a cascade's D+B0 chain arriving back-to-back.
	priorityLaneSlots = 2
)

type Worker struct {
	config Config
	store  objstore.Store
	nc     *nats.Conn
	// controlNC is an optional second NATS connection used exclusively for
	// the heartbeat publish path. When set, the heartbeat goroutine never
	// shares fate with high-volume data-plane traffic on nc (gather chunks,
	// task results, TaskProgress). When nil, heartbeat falls back to nc.
	// See project_q16_q18_jetstream_dispatch_stall_2026-05-02 for the
	// motivating EC2 observation: workers with bursty data-plane load had
	// their heartbeats fall behind even though publish-into-buffer was
	// fast (the buffer wasn't draining because the connection's write
	// goroutine was wedged behind larger sends).
	controlNC *nats.Conn
	js        jetstream.JetStream
	executor  *Executor
	logger    *slog.Logger
	metrics   *metrics.Metrics

	cancel context.CancelFunc
	// wg tracks the TASK side of the lifecycle: intake loops (which exit on
	// drain) and per-task goroutines. bgWG tracks background services
	// (heartbeat, stats, heap profiler) that exit only on context cancel.
	// The split is what makes Drain possible: wait for wg (tasks finish)
	// while bgWG keeps heartbeating Draining=true, THEN cancel and wait for
	// bgWG. With a single group, Drain's pre-cancel Wait deadlocked on the
	// heartbeat loop.
	wg        sync.WaitGroup
	bgWG      sync.WaitGroup
	drainCh   chan struct{} // closed when drain is requested
	drainOnce sync.Once

	cancelledMu sync.RWMutex
	cancelled   map[string]time.Time // queryID → cancellation time

	// attempts persists per-task delivery breadcrumbs outside this process
	// for the #318 poison-task defense. nil = defense disabled.
	attempts attemptStore

	activeTasksMu sync.RWMutex
	activeTasks   map[string]struct{} // task IDs currently executing

	// dpClient is the optional data-plane gRPC client. When non-nil, the
	// worker skips the JetStream Fetch loop and instead executes tasks
	// pushed via dpClient's TaskDispatch handler. Gather sinks also prefer
	// gRPC for result delivery in this mode. nil = legacy NATS-only path.
	dpClient *dataplane.Client

	// peerServer serves streaming-exchange FetchShuffle requests from other
	// workers (nil unless Config.PeerListenAddr is set); peerClient issues
	// them and is always constructed (idle without location hints).
	peerServer *dataplane.PeerServer
	peerClient *dataplane.PeerClient

	// basePeers is the heartbeat-fed membership replica behind the
	// base-table cache peer tier (nil when the store has no BaseTableCache
	// layer); basePeersSub is its Stop-time cleanup handle.
	basePeers    *baseTablePeerDirectory
	basePeersSub *nats.Subscription

	// CPU profiling state — started/stopped via NATS profile requests.
	profMu  sync.Mutex
	profBuf *bytes.Buffer // nil when not profiling

	otel *telemetry.Provider // nil = no OTel tracing
}

// New creates a new Worker.
func New(cfg Config, store objstore.Store, nc *nats.Conn, js jetstream.JetStream, logger *slog.Logger) *Worker {
	if cfg.WorkerID == "" {
		cfg.WorkerID = "worker-" + uuid.New().String()[:8]
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = 4
	}
	if cfg.MaxTaskDuration <= 0 {
		// Floor so a wedged task always releases its slot even when no
		// per-dispatch deadline rides the task (e.g. the NATS path). Matches
		// the coordinator's default query timeout.
		cfg.MaxTaskDuration = 30 * time.Minute
	}
	if cfg.CacheBytes <= 0 {
		cfg.CacheBytes = 256 * 1024 * 1024
	}
	cfg.SpillDir = resolveScratchDir(cfg.SpillDir, logger)
	if logger == nil {
		logger = slog.Default()
	}

	cache := NewLRUCache(cfg.CacheBytes)
	executor := NewExecutor(store, cache, js)
	pool := cfg.SharedPoolBudget
	if pool <= 0 && cfg.MemoryBudget > 0 && cfg.MaxConcurrent > 0 {
		// Legacy callers pass per-task MemoryBudget; reconstruct the
		// worker-wide pool size as `per-task × MaxConcurrent` so all
		// concurrent tasks share one budget. This matches what the
		// per-task budget was originally a slice of.
		pool = cfg.MemoryBudget * int64(cfg.MaxConcurrent)
	}
	executor.SetMemoryBudget(cfg.MemoryBudget, cfg.SpillDir)
	if pool > 0 {
		executor.SetSharedPoolBudget(pool)
	}
	executor.SetLogger(logger)
	executor.SetNATSConn(nc)
	executor.SetMorselWorkers(cfg.MorselWorkers)
	executor.SetStreamingShuffleRead(cfg.StreamingShuffleRead)
	executor.SetScanDecodeAhead(cfg.ScanDecodeAhead, cfg.ScanDecodeAheadBytes)
	executor.SetShuffleDecodeAhead(cfg.ShuffleDecodeAhead)
	// Decoded-chunk cache (docs/design/decoded-rowgroup-cache.md): default
	// off; a positive budget creates the cache, wires it into scan sources,
	// and (below) registers it as a hard reservoir + relief target.
	var decodedCache *scan.DecodedChunkCache
	if cfg.DecodedCacheBytes > 0 {
		decodedCache = scan.NewDecodedChunkCache(cfg.DecodedCacheBytes)
		executor.SetDecodedCache(decodedCache)
	}
	// Phase 3: wire the system-reservoir registry for ACCOUNTING (Available()/
	// drift) — this does NOT activate the floating spill threshold; that stays
	// gated on FloatingBudgetActive (default false → tuned static 40%/90% path).
	// Register the LRU cache (live Size accessor) here; SetResultStore registers
	// the result store; both must run before LogInvariant. SetReservoirs must
	// precede SetResultStore so the store reservoir lands in the same registry.
	if cfg.Reservoirs != nil {
		cfg.Reservoirs.Register(memory.NewReservoirFunc("lru-cache/parquet-metadata", cfg.CacheBytes, cache.Size))
		if decodedCache != nil {
			cfg.Reservoirs.Register(memory.NewReservoirFunc("decoded-rowgroup-cache", cfg.DecodedCacheBytes, decodedCache.Size))
		}
		executor.SetReservoirs(cfg.Reservoirs)
		executor.SetFloatingBudgetActive(cfg.FloatingBudgetActive)
	}
	if cfg.ResultStoreBytes > 0 {
		executor.SetResultStore(NewResultStore(cfg.ResultStoreBytes))
	}
	if cfg.Reservoirs != nil {
		cfg.Reservoirs.LogInvariant(logger)
	}
	// Phase 5: configure mmap relief (dormant unless MmapRelief is set).
	SetMmapRelief(cfg.MmapRelief, cfg.MmapReliefThresholdMB<<20)
	// Write-side page-cache pressure control (dormant unless flagged).
	diskio.SetEnabled(cfg.BoundedDirtyWrites)
	// Same-worker LocalStageCache: producers register their local spill
	// files in here after upload, downstream tasks landing on the same
	// worker mmap them directly instead of round-tripping S3. Skipped when
	// no spill dir is configured (tests / minimal embeddings).
	if cfg.SpillDir != "" {
		sc := NewLocalStageCache(filepath.Join(cfg.SpillDir, "stage-cache"))
		sc.SetAsyncPurge(cfg.AsyncScratchPurge)
		sc.SetLogger(logger)
		executor.SetLocalStageCache(sc)
	}
	// Best-effort bind to the coordinator's shared result KV bucket so small
	// stage outputs can round-trip via NATS (~10ms) instead of S3 (~500ms).
	// The coordinator creates the bucket in New(); workers just open it.
	// If unavailable (e.g., KV disabled on coord, different NATS cluster),
	// stage writes/reads silently fall back to S3.
	if kv, kvErr := js.KeyValue(context.Background(), "wadjet_results_data"); kvErr == nil {
		executor.SetResultKV(kv)
		logger.Info("worker KV fast-path enabled", "bucket", "wadjet_results_data")
	} else {
		logger.Debug("worker KV fast-path unavailable", "error", kvErr)
	}

	w := &Worker{
		config:      cfg,
		store:       store,
		nc:          nc,
		js:          js,
		executor:    executor,
		logger:      logger,
		cancelled:   make(map[string]time.Time),
		activeTasks: make(map[string]struct{}),
		drainCh:     make(chan struct{}),
		peerClient:  dataplane.NewPeerClient(nil),
	}
	executor.SetPeerClient(w.peerClient)
	// Base-table cache peer tier: when the store stack includes the
	// base-table NVMe cache, misses on files another live worker owns
	// (rendezvous, matching the coordinator's scan-affinity placement)
	// fetch that owner's copy over the peer wire instead of S3, and this
	// worker serves its own cached base tables to peers in turn.
	if btc := objstore.FindBaseTableCache(store); btc != nil {
		if basePeerTierEnabled {
			w.basePeers = newBaseTablePeerDirectory(cfg.WorkerID)
			btc.SetPeerFetcher(&baseTablePeerTier{dir: w.basePeers, client: w.peerClient})
			executor.SetBaseTableCache(btc)
			// Owner read-through (first-touch single-flight): a peer fetch
			// for a not-yet-resident file this worker owns populates from
			// S3 once and serves, instead of bouncing the peer to S3.
			executor.SetBaseTableOwnership(func(key string) bool {
				ids, _ := w.basePeers.domain()
				return distributed.AffinityOwner(key, ids) == cfg.WorkerID
			})
		}
		// Refault-sensor streaming discount: steady-state re-reads of the
		// NVMe cache (hit-opens here, peer serves of the same files) are
		// designed behavior, not thrash — subtract their page-in rate
		// before the sensor thresholds
		// (docs/benchmarks/steady-slower-than-cold-2026-08-08.md).
		memory.SetPageCacheStreamingSource(func() int64 {
			s := btc.Stats()
			return s.HitBytes + s.PeerServeBytes
		})
	}
	if cfg.PeerListenAddr != "" {
		w.peerServer = dataplane.NewPeerServer(dataplane.PeerServerConfig{
			Addr:          cfg.PeerListenAddr,
			AdvertiseAddr: cfg.PeerAdvertiseAddr,
			CompressWire:  cfg.PeerWireCompression,
		}, executor, logger)
	}
	return w
}

// SetMetrics attaches Prometheus metrics for spill/memory tracking.
func (w *Worker) SetMetrics(m *metrics.Metrics) {
	w.metrics = m
	w.executor.SetMetrics(m)
}

// trackTaskStart registers a task as executing for heartbeat progress
// reporting and mirrors the count into the wadjet_worker_active_tasks
// gauge so the metrics port exposes it to external watchdogs.
func (w *Worker) trackTaskStart(taskID string) {
	w.activeTasksMu.Lock()
	w.activeTasks[taskID] = struct{}{}
	n := len(w.activeTasks)
	w.activeTasksMu.Unlock()
	if w.metrics != nil {
		w.metrics.WorkerActive.Set(float64(n))
	}
}

// trackTaskEnd removes a task from the active set and updates the gauge.
func (w *Worker) trackTaskEnd(taskID string) {
	w.activeTasksMu.Lock()
	delete(w.activeTasks, taskID)
	n := len(w.activeTasks)
	w.activeTasksMu.Unlock()
	if w.metrics != nil {
		w.metrics.WorkerActive.Set(float64(n))
	}
}

// SetControlConn provides a dedicated NATS connection for the heartbeat
// publish path. When set, heartbeats go through this connection instead of
// the data-plane nc. Callers should pass a separately-dialed *nats.Conn
// (NOT the same one as nc). Optional — heartbeat falls back to nc when
// unset, preserving the historical single-connection topology used by
// in-process tests.
func (w *Worker) SetControlConn(nc *nats.Conn) {
	w.controlNC = nc
}

// SetDataPlaneClient enables the gRPC data plane for this worker.
// When set:
//   - gather sinks prefer the gRPC stream over the NATS reply subject
//     (Phase B behavior; safe even if dispatch stays on NATS),
//   - the worker skips its JetStream Fetch loop and executes tasks
//     pushed via TaskDispatch on the same stream (Phase C).
//
// nil = legacy NATS-only path (default). Must be called before Start.
func (w *Worker) SetDataPlaneClient(c *dataplane.Client) {
	w.dpClient = c
	w.executor.SetDataPlaneClient(c)
}

// Start begins the worker task loop and heartbeat.
func (w *Worker) Start(ctx context.Context) error {
	ctx, w.cancel = context.WithCancel(ctx)

	// Streaming exchange: bind the peer-fetch listener before the first
	// heartbeat so the advertised address is never stale.
	if w.peerServer != nil {
		if err := w.peerServer.Start(); err != nil {
			return fmt.Errorf("starting peer exchange server: %w", err)
		}
	}

	// Base-table peer tier membership: bound after the peer server so the
	// self-seed carries the final advertised address.
	w.basePeersSub = w.startBaseTablePeerDirectory()

	// Sweep stale build-cache spill files left over from a previous worker
	// crash. Without this, a c7gd.4xlarge worker that crashes mid-query at
	// SF100 leaves multi-GB *.wshf files on the NVMe spill volume; subsequent
	// runs accumulate them and eventually exhaust the disk. Files are named
	// "build-cache-*.wshf" (write-side sink) and "build-cache-load-*.wshf"
	// (read-side mmap source) — both safe to delete on startup since any
	// in-flight reader/writer would be holding an open fd into them.
	if w.config.SpillDir != "" {
		w.sweepStaleBuildCacheFiles()
		w.sweepAbandonedScratchRoots()
	}

	// #318 poison defense: attempt breadcrumbs live in NATS KV so they
	// survive the worker death they exist to detect (same JetStream store
	// whose task replay causes the crash loop). Fallback to an in-process
	// store keeps the defense alive within one process lifetime.
	if !poisonDefenseDisabled && w.attempts == nil {
		if store, kvErr := newKVAttemptStore(ctx, w.js); kvErr != nil {
			w.logger.Warn("poison defense: KV bucket unavailable; using in-process attempt store",
				"error", kvErr)
			w.attempts = newMemAttemptStore()
		} else {
			w.attempts = store
		}
	}

	// Filter subject is computed even in gRPC mode purely for the startup
	// log line below — gRPC dispatch is routed by worker_id, not subject.
	filterSubject := distributed.SubjectTasksAll
	if w.config.ClusterID != "" {
		filterSubject = distributed.ClusterTasksFilter(w.config.ClusterID)
	}

	// Create a shared durable consumer per cluster. All workers in the same
	// cluster pull from the same consumer — NATS distributes messages across them.
	// WorkQueuePolicy streams don't allow multiple consumers with the same filter.
	// Skipped when the gRPC data plane is in use: coord pushes TaskDispatch
	// over the bidi stream and the JetStream Fetch loop stays dormant.
	var consumer jetstream.Consumer
	var priConsumer, priDeepConsumer jetstream.Consumer
	if w.dpClient == nil {
		consumerName := "tasks"
		if w.config.ClusterID != "" {
			consumerName = "tasks-" + w.config.ClusterID
		}
		c, err := w.js.CreateOrUpdateConsumer(ctx, distributed.StreamTasks, jetstream.ConsumerConfig{
			Durable:       consumerName,
			FilterSubject: filterSubject,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       10 * time.Minute,
			MaxDeliver:    3,
		})
		if err != nil {
			return fmt.Errorf("creating consumer: %w", err)
		}
		consumer = c

		// Priority lane: latency-critical dimension-class tasks (dyn-filter
		// emitter scans) drain through their own consumers + slots so they
		// never queue behind bulk fan-out occupying MaxConcurrent. The lane
		// is CLASS-SPLIT (leaf vs deep, non-overlapping WorkQueue filters):
		// deep tasks (guarded re-emit mids) may block at finalize waiting on
		// a leaf's bloom, so they must never share the slots that leaf needs
		// — the shared-pool version deadlocked (SF100 2026-08-07, ead0976).
		// Best-effort delete of the pre-split durable: its wadjet.pritasks.>
		// filter overlaps both class filters, which WorkQueue forbids.
		legacyPriName := "pritasks"
		if w.config.ClusterID != "" {
			legacyPriName = "pritasks-" + w.config.ClusterID
		}
		_ = w.js.DeleteConsumer(ctx, distributed.StreamPriTasks, legacyPriName)
		for _, class := range []string{"leaf", "deep"} {
			priFilter := "wadjet.pritasks." + class + ".>"
			priName := "pritasks-" + class
			if w.config.ClusterID != "" {
				priFilter = distributed.ClusterPriTasksFilter(w.config.ClusterID, class)
				priName = "pritasks-" + w.config.ClusterID + "-" + class
			}
			pc, err := w.js.CreateOrUpdateConsumer(ctx, distributed.StreamPriTasks, jetstream.ConsumerConfig{
				Durable:       priName,
				FilterSubject: priFilter,
				AckPolicy:     jetstream.AckExplicitPolicy,
				AckWait:       10 * time.Minute,
				MaxDeliver:    3,
			})
			if err != nil {
				return fmt.Errorf("creating priority consumer (%s): %w", class, err)
			}
			if class == "leaf" {
				priConsumer = pc
			} else {
				priDeepConsumer = pc
			}
		}
	}

	// Subscribe to query cancellation messages
	cancelSub, err := w.nc.Subscribe(distributed.CancelSubjectAll(), func(msg *nats.Msg) {
		queryID := string(msg.Data)
		w.cancelledMu.Lock()
		w.cancelled[queryID] = time.Now()
		// Prune on insert: the coordinator broadcasts a cancel for EVERY
		// terminal query (cleanupQuery), so this map gains one entry per
		// query for the process lifetime. 30 minutes comfortably outlives
		// any straggler task the entry exists to suppress.
		cutoff := time.Now().Add(-30 * time.Minute)
		for q, at := range w.cancelled {
			if at.Before(cutoff) {
				delete(w.cancelled, q)
			}
		}
		w.cancelledMu.Unlock()
		// Abort pending background uploads FIRST — the cache purge below
		// unlinks the very files those jobs read, and a job that loses its
		// source before its context is cancelled reports an abandoned
		// upload instead of a cancelled one. Cancel-then-purge keeps the
		// race window at zero.
		w.executor.uploads.CancelQuery(queryID)
		// Free per-query state. Cancelled queries won't read any further
		// stage outputs, so their spill files are pure leak otherwise.
		if w.executor.localCache != nil {
			w.executor.localCache.CleanupQuery(queryID)
		}
		if w.executor.broadcastCache != nil {
			w.executor.broadcastCache.CleanupQuery(queryID)
		}
		// A cancelled query will never read its own stage outputs, so its
		// ResultStore entries are pure leak — and the store has a hard
		// capacity with no eviction, so enough of them wedge it and every
		// later stage output silently falls back to S3 for the process
		// lifetime. The COMPLETE handler has always done this; the CANCEL
		// handler did not, and the gap was reachable exactly through
		// Coordinator.CancelQuery, which publishes cancel and not complete
		// (#818, and its coordinator half #817).
		if w.executor.resultStore != nil {
			w.executor.resultStore.CleanupQuery(queryID)
		}
		w.executor.peers.CleanupQuery(queryID)
		w.logger.Debug("query cancelled", "query_id", queryID)
	})
	if err != nil {
		return fmt.Errorf("subscribing to cancellations: %w", err)
	}

	// Subscribe to query completion messages — same cleanup as cancel, but
	// for queries that finished normally. Coordinator publishes once per
	// query in cleanupQuery().
	completeSub, err := w.nc.Subscribe(distributed.CompleteSubjectAll(), func(msg *nats.Msg) {
		queryID := string(msg.Data)
		// Same ordering as the cancel handler: kill the uploads before
		// purging the files they read.
		w.executor.uploads.CancelQuery(queryID)
		if w.executor.localCache != nil {
			n := w.executor.localCache.CleanupQuery(queryID)
			if n > 0 {
				w.logger.Debug("released local stage cache",
					"query_id", queryID, "entries", n)
			}
		}
		if w.executor.broadcastCache != nil {
			if n := w.executor.broadcastCache.CleanupQuery(queryID); n > 0 {
				w.logger.Debug("released broadcast-join cache",
					"query_id", queryID, "entries", n)
			}
		}
		// Also drop in-memory ResultStore entries for this query.
		// Without this, every shuffle output that the coordinator
		// fix `2c22e08` populates into ResultStore stays resident
		// past the query's lifetime, eating per-worker envelope
		// across queries. Caught at SF10 Q04 (2026-04-30 deploy):
		// shuffle outputs from Q01-Q03 stayed in ResultStore,
		// the per-process pool (9.6 GB shared + 512 MB ResultStore
		// + 1 GB LRU + working set) ran out, GC-thrashed, the same
		// task got reaped 10+ times.
		if w.executor.resultStore != nil {
			w.executor.resultStore.CleanupQuery(queryID)
		}
		w.executor.peers.CleanupQuery(queryID)
	})
	if err != nil {
		return fmt.Errorf("subscribing to completions: %w", err)
	}

	// Subscribe to deferred-upload release broadcasts (shuffle durability
	// "lazy", docs/design/shuffle-durability.md): the coordinator names a
	// root query whose scratch needs its durable S3 copies after all, and
	// any queued lazy uploads for that root start. Roots with nothing
	// queued (or unknown here) are a no-op.
	releaseSub, err := w.nc.Subscribe(distributed.SubjectUploadRelease, func(msg *nats.Msg) {
		root := string(msg.Data)
		if root == "" {
			return
		}
		w.logger.Info("releasing deferred stage-output uploads", "root_query_id", root)
		w.executor.uploads.ReleaseQuery(root)
	})
	if err != nil {
		return fmt.Errorf("subscribing to upload releases: %w", err)
	}

	// Subscribe to drain requests (sent by coordinator or admin)
	drainSubject := fmt.Sprintf("wadjet.worker.%s.drain", w.config.WorkerID)
	w.nc.Subscribe(drainSubject, func(msg *nats.Msg) {
		w.logger.Info("received drain request via NATS")
		w.BeginDrain()
		if msg.Reply != "" {
			msg.Respond([]byte("ok"))
		}
	})

	// Subscribe to profile requests (NATS request/reply)
	w.nc.Subscribe(distributed.SubjectProfileStart, func(msg *nats.Msg) {
		w.handleProfileStart(msg)
	})
	w.nc.Subscribe(distributed.SubjectProfileCollect, func(msg *nats.Msg) {
		w.handleProfileCollect(msg)
	})

	// Unsubscribe on shutdown
	go func() {
		<-ctx.Done()
		cancelSub.Unsubscribe()
		completeSub.Unsubscribe()
		releaseSub.Unsubscribe()
	}()

	// Start task pull loop
	sem := make(chan struct{}, w.config.MaxConcurrent)

	// Start heartbeat (needs sem to report active task count). Background
	// group: must keep running through a drain so the coordinator sees
	// Draining=true (dispatch exclusion) instead of heartbeat silence
	// (reap + re-dispatch of work this worker is still finishing).
	w.bgWG.Add(1)
	go func() {
		defer w.bgWG.Done()
		w.heartbeatLoop(ctx, sem)
	}()

	// Snapshot a heap profile whenever HeapBackpressureActive fires so a
	// post-deploy analyst can attribute the SF100 22 GB heap-pin to its
	// actual allocation sources (vs. the existing peak_heap_mb tracker
	// number that just confirms "this stage hit 22 GB").
	w.startHeapPressureProfiler(ctx)

	dispatchMode := "nats"
	if w.dpClient != nil {
		dispatchMode = "grpc"
		// Bounded queue between the gRPC recv loop and the per-task
		// goroutines. Capacity = MaxConcurrent so coord can have
		// MaxConcurrent in-flight assignments before HTTP/2 flow control
		// stalls the next Send. The receive path is single-threaded
		// inside the dataplane client, so blocking the handler blocks
		// recv → coord's stream.Send blocks → backpressure propagates.
		pending := make(chan dataplane.TaskDispatch, w.config.MaxConcurrent)
		// Priority lane, gRPC flavor: latency-critical tasks (Task.Priority
		// inside the blob) route to their own bounded queues + slot pools so
		// bulk fan-out saturating MaxConcurrent cannot delay them — the
		// same guarantee the NATS path gets from the pritasks consumers.
		// Leaf and deep classes are DISJOINT (deadlock prevention, see the
		// NATS consumer setup comment).
		priPending := make(chan dataplane.TaskDispatch, priorityLaneSlots)
		priDeepPending := make(chan dataplane.TaskDispatch, priorityLaneSlots)
		w.dpClient.RegisterDispatchHandler(func(td dataplane.TaskDispatch) {
			pending := pending
			if pri, deep := taskBlobPriority(td.TaskBlob); pri {
				if deep {
					pending = priDeepPending
				} else {
					pending = priPending
				}
			}
			// Fast path: the bounded queue has room.
			select {
			case pending <- td:
				return
			case <-ctx.Done():
				return
			default:
			}
			// Queue full — the worker is at MaxConcurrent. We still block (which
			// applies HTTP/2 flow-control backpressure to coord), but we no
			// longer do so silently: a worker wedged on stuck tasks used to
			// swallow the next dispatch with zero visibility, the invisible half
			// of the Q07 final_aggregate stall (#101). Surface it periodically.
			warn := time.NewTicker(dispatchBackpressureWarn)
			defer warn.Stop()
			for {
				select {
				case pending <- td:
					return
				case <-ctx.Done():
					return
				case <-warn.C:
					w.logger.Warn("dispatch queue full; worker saturated, holding dispatched task",
						"task_id", td.TaskID, "query_id", td.QueryID, "stage_id", td.StageID,
						"max_concurrent", w.config.MaxConcurrent)
				}
			}
		})
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.dispatchLoop(ctx, pending, sem)
		}()
		priSem := make(chan struct{}, priorityLaneSlots)
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.dispatchLoop(ctx, priPending, priSem)
		}()
		priDeepSem := make(chan struct{}, priorityLaneSlots)
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.dispatchLoop(ctx, priDeepPending, priDeepSem)
		}()
	} else {
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.taskLoop(ctx, consumer, sem, "main")
		}()
		// Priority lanes run the SAME loop with their own slot pools: the
		// tasks are planner-bounded tiny (dimension scans), so a few extra
		// concurrent tasks cannot meaningfully move worker memory, and
		// giving them dedicated slots is the whole point — a saturated
		// MaxConcurrent must not delay the filter that makes the
		// saturating work cheap. Leaf and deep classes get DISJOINT pools
		// (deadlock prevention — see the consumer setup comment).
		priSem := make(chan struct{}, priorityLaneSlots)
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.taskLoop(ctx, priConsumer, priSem, "pri-leaf")
		}()
		priDeepSem := make(chan struct{}, priorityLaneSlots)
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			w.taskLoop(ctx, priDeepConsumer, priDeepSem, "pri-deep")
		}()
	}

	w.logger.Info("worker started",
		"worker_id", w.config.WorkerID,
		"cluster_id", w.config.ClusterID,
		"max_concurrent", w.config.MaxConcurrent,
		"filter_subject", filterSubject,
		"dispatch", dispatchMode,
	)

	// Streaming-shuffle-read marker loop (memo §5): periodic greppable
	// stats line, emitted only when the counters moved.
	if w.config.StreamingShuffleRead {
		w.startShuffleStreamMarkerLoop(ctx)
	}
	if w.config.ScanDecodeAhead {
		w.startScanDecodeAheadMarkerLoop(ctx)
	}
	w.startLivenessMarkerLoop(ctx)

	return nil
}

// startLivenessMarkerLoop emits an unconditional periodic marker line.
// Unlike the flag-gated stats markers below, this one always runs and
// always logs: the deploy-side silent-stall watchdog keys on app-log
// silence (the q22-R2 quiet-stall shape — heartbeats survive, metrics
// port answers, app log fully silent for minutes), so a healthy worker
// must be guaranteed to emit at least one line per interval regardless
// of feature flags or load. >2 missed intervals from a live pid is the
// firing signature. Runs on bgWG (ctx-bound; must not join w.wg — see
// the wg/bgWG split comment on the Worker struct).
func (w *Worker) startLivenessMarkerLoop(ctx context.Context) {
	w.bgWG.Add(1)
	go func() {
		defer w.bgWG.Done()
		var seq int64
		t := time.NewTicker(livenessMarkerInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				seq++
				w.emitLivenessMarker(seq)
			}
		}
	}()
}

// emitLivenessMarker logs one liveness line. Kept allocation-light and
// dependency-free (no executor calls, no change detection): the line's
// only job is to exist on every tick.
func (w *Worker) emitLivenessMarker(seq int64) {
	w.activeTasksMu.RLock()
	active := len(w.activeTasks)
	w.activeTasksMu.RUnlock()
	utimeMs, stimeMs := procSelfCPU()
	w.logger.Info("liveness marker",
		"seq", seq, "active_tasks", active,
		"goroutines", runtime.NumGoroutine(),
		"utime_ms", utimeMs, "stime_ms", stimeMs)
}

// startScanDecodeAheadMarkerLoop runs the scan-decode-ahead stats marker
// (docs/design/scan-decode-pipelining.md §5) on bgWG — same contract as
// startShuffleStreamMarkerLoop below: ctx-bound loops must never join
// w.wg or they deadlock Drain.
func (w *Worker) startScanDecodeAheadMarkerLoop(ctx context.Context) {
	w.bgWG.Add(1)
	go func() {
		defer w.bgWG.Done()
		var last [6]int64
		var lastIO [6]int64
		var lastCPU [12]int64
		t := time.NewTicker(60 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				groups, windowFulls, pressureStalls, tokenStalls, ledgerStalls := w.executor.ScanDecodeAheadStats()
				rgPruned := w.executor.ScanDecodeAheadPrunedGroups()
				cur := [6]int64{groups, windowFulls, pressureStalls, tokenStalls, ledgerStalls, rgPruned}
				if cur != last {
					last = cur
					refaultRate, refaultActivations := memory.PageCachePressureStats()
					windowFullNs, pressureNs, tokenNs, ledgerNs := w.executor.ScanDecodeAheadStallNs()
					decodeNs, decodeBytes := w.executor.ScanDecodeAheadDecodeSpans()
					w.logger.Info("scan decode-ahead stats",
						"groups", groups, "window_fulls", windowFulls,
						"pressure_stalls", pressureStalls, "token_stalls", tokenStalls,
						"ledger_stalls", ledgerStalls, "rg_pruned", rgPruned,
						"window_full_ms", windowFullNs/1e6, "pressure_stall_ms", pressureNs/1e6,
						"token_stall_ms", tokenNs/1e6, "ledger_stall_ms", ledgerNs/1e6,
						"decode_ms", decodeNs/1e6, "decode_bytes", decodeBytes,
						"refault_rate", int64(refaultRate),
						"refault_discount", int64(memory.PageCachePressureDiscount()),
						"refault_activations", refaultActivations,
						"refault_episode_ignores", memory.PageCachePressureBoundedIgnores())
					writeDrop, readDrop := diskio.DropBehindStats()
					preadChunks, preadBytes, preadAllocs := parquet.PreadStats()
					w.logger.Info("drop-behind stats",
						"write_drop_bytes", writeDrop, "read_drop_bytes", readDrop,
						"readahead_advise_bytes", readaheadAdviseBytes.Load(),
						"touch_bytes", touchAheadBytes.Load(),
						"touch_populate_bytes", touchPopulateBytes.Load(),
						"touch_drops", touchAheadDrops.Load(),
						"pread_chunks", preadChunks,
						"pread_bytes", preadBytes,
						"pread_allocs", preadAllocs)
				}
				// Proc/device I-O marker (residual diagnosis): cumulative
				// counters, so analyzers diff consecutive lines for interval
				// rates. Change-detected independently of the decode counters
				// — shuffle-heavy phases move I-O without moving decode.
				minflt, majflt := procSelfFaults()
				procRead, procWrite := procSelfIO()
				nvmeRead, nvmeWrite := nvmeDiskstats()
				curIO := [6]int64{minflt, majflt, procRead, procWrite, nvmeRead, nvmeWrite}
				if curIO != lastIO {
					lastIO = curIO
					w.logger.Info("proc io stats",
						"minflt", minflt, "majflt", majflt,
						"proc_read_bytes", procRead, "proc_write_bytes", procWrite,
						"nvme_read_bytes", nvmeRead, "nvme_write_bytes", nvmeWrite)
				}
				// CPU/pressure marker (steady-residual diagnosis): where
				// stretched decode spans spend their time — process CPU
				// split, host runqueue vs idle, kernel PSI, and Go
				// scheduler wait. Cumulative; analyzers diff per run.
				utimeMs, stimeMs := procSelfCPU()
				hostBusyMs, hostIdleMs, hostIowaitMs, hostStealMs := hostCPUTimes()
				psiCPUSome, psiMemSome, psiMemFull, psiIOSome, psiIOFull := psiTotals()
				schedWaitMs := schedWaitTotalMs()
				curCPU := [12]int64{utimeMs, stimeMs, hostBusyMs, hostIdleMs,
					hostIowaitMs, hostStealMs, psiCPUSome, psiMemSome,
					psiMemFull, psiIOSome, psiIOFull, schedWaitMs}
				if curCPU != lastCPU {
					lastCPU = curCPU
					w.logger.Info("cpu psi stats",
						"utime_ms", utimeMs, "stime_ms", stimeMs,
						"host_busy_ms", hostBusyMs, "host_idle_ms", hostIdleMs,
						"host_iowait_ms", hostIowaitMs, "host_steal_ms", hostStealMs,
						"psi_cpu_some_ms", psiCPUSome/1e3,
						"psi_mem_some_ms", psiMemSome/1e3, "psi_mem_full_ms", psiMemFull/1e3,
						"psi_io_some_ms", psiIOSome/1e3, "psi_io_full_ms", psiIOFull/1e3,
						"sched_wait_ms", schedWaitMs)
				}
				w.executor.sweepScanDecodeAheadQueryStats(false)
			}
		}
	}()
}

// startShuffleStreamMarkerLoop runs the streaming-shuffle-read stats marker
// on bgWG: it exits only on ctx cancel, so it must NOT join w.wg — Drain
// waits on w.wg before cancelling, and a ctx-bound goroutine there deadlocks
// the drain (see the wg/bgWG split comment on the Worker struct).
func (w *Worker) startShuffleStreamMarkerLoop(ctx context.Context) {
	w.bgWG.Add(1)
	go func() {
		defer w.bgWG.Done()
		var lastReads, lastFallbacks, lastSkips, lastFPFiles int64
		var lastIO ShuffleIOSnapshot
		var lastUp [7]int64
		var lastDA [9]int64
		t := time.NewTicker(60 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				reads, fallbacks, skips := w.executor.ShuffleStreamStats()
				fpFiles, fpBytes := w.executor.ShuffleFilePreadStats()
				if reads != lastReads || fallbacks != lastFallbacks || skips != lastSkips ||
					fpFiles != lastFPFiles {
					lastReads, lastFallbacks, lastSkips = reads, fallbacks, skips
					lastFPFiles = fpFiles
					w.logger.Info("streaming shuffle read stats",
						"reads", reads, "fallbacks", fallbacks, "skip_resumes", skips,
						"file_pread_files", fpFiles, "file_pread_bytes", fpBytes)
				}
				// Per-tier shuffle-read ledger + upload ledger (step-0
				// measurement for the shuffle NVMe/durability arc): which
				// tier served exchange inputs, and how much S3 PUT work the
				// background uploads did vs saved.
				ioStats, up := w.shuffleIOTotals()
				if ioStats != lastIO || up != lastUp {
					lastIO = ioStats
					lastUp = up
					w.logShuffleIOStats(ioStats, up)
				}
				// Shuffle decode-ahead markers (docs/design/
				// shuffle-decode-ahead.md §5). stage_ms is the serial
				// scanner walk; indexed files skip it and surface pread_ms
				// on the workers instead (shuffle-extent-index.md §5).
				chunks, winNs, tokNs, presNs, stageNs, decNs, donated, preadNs, indexed := w.executor.ShuffleDecodeAheadStats()
				curDA := [9]int64{chunks, winNs, tokNs, presNs, stageNs, decNs, donated, preadNs, indexed}
				if curDA != lastDA {
					lastDA = curDA
					w.logger.Info("shuffle decode-ahead stats",
						"chunks", chunks,
						"window_full_ms", winNs/1e6, "token_stall_ms", tokNs/1e6,
						"pressure_stall_ms", presNs/1e6,
						"stage_ms", stageNs/1e6, "decode_ms", decNs/1e6,
						"donated", donated,
						"pread_ms", preadNs/1e6, "indexed_files", indexed)
				}
			}
		}
	}()
}

// shuffleIOTotals snapshots the per-tier shuffle-read ledger and the upload
// ledger ([done, cancelled, failed, doneBytes, cancelledBytes, elided,
// elidedBytes]).
func (w *Worker) shuffleIOTotals() (ShuffleIOSnapshot, [7]int64) {
	ioStats := w.executor.ShuffleIOStats()
	var up [7]int64
	if w.executor.uploads != nil {
		up[0], up[1], up[2] = w.executor.uploads.UploadStats()
		up[3], up[4] = w.executor.uploads.UploadByteStats()
		up[5], up[6] = w.executor.uploads.UploadElidedStats()
	}
	return ioStats, up
}

// logShuffleIOStats emits one "shuffle io stats" line for the given
// snapshots — the greppable record of which tier served exchange inputs and
// how much S3 PUT work the background uploads did vs saved.
func (w *Worker) logShuffleIOStats(ioStats ShuffleIOSnapshot, up [7]int64) {
	wshzF, wshzB := WSHZStats()
	w.logger.Info("shuffle io stats",
		"local_files", ioStats.LocalFiles, "local_bytes", ioStats.LocalBytes,
		"kv_files", ioStats.KVFiles, "kv_bytes", ioStats.KVBytes,
		"peer_files", ioStats.PeerFiles, "peer_bytes", ioStats.PeerBytes,
		"s3_files", ioStats.S3Files, "s3_bytes", ioStats.S3Bytes,
		"peer_hits", w.executor.PeerFetchHits(),
		"peer_fallthroughs", w.executor.PeerFetchFallthroughs(),
		"upload_done", up[0], "upload_done_bytes", up[3],
		"upload_cancelled", up[1], "upload_cancelled_bytes", up[4],
		"upload_failed", up[2],
		"upload_elided", up[5], "upload_elided_bytes", up[6],
		"upload_yield_ms", w.executor.uploads.UploadYieldNs()/1e6,
		"upload_pause_ms", w.executor.uploads.UploadPauseNs()/1e6,
		"upload_pace_wait_ms", w.executor.uploads.UploadPaceWaitNs()/1e6,
		"wshz_files", wshzF, "wshz_bytes", wshzB)
}

// dispatchLoop consumes TaskDispatch envelopes pushed by coord over
// the gRPC data plane and runs them against the same per-worker
// MaxConcurrent semaphore the legacy taskLoop uses. The pending queue
// is bounded; when full, the gRPC recv handler blocks → HTTP/2 flow
// control backs the pressure all the way to coord.
func (w *Worker) dispatchLoop(ctx context.Context, in <-chan dataplane.TaskDispatch, sem chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.drainCh:
			// Without this case an IDLE worker never exits the loop on
			// drain — it sits blocked on `in` and Drain's task-group Wait
			// hangs (caught by the SIGTERM e2e, 2026-07-04). A task already
			// popped from `in` still runs to completion below.
			return
		case td := <-in:
			if w.Draining() {
				return
			}
			var task distributed.Task
			if err := distributed.Unmarshal(td.TaskBlob, &task); err != nil {
				w.logger.Error("dataplane: unmarshal task",
					"error", err, "task_id", td.TaskID, "query_id", td.QueryID)
				continue
			}
			// Acquire a concurrency slot. Coord-side scheduling already
			// bounds in-flight count per worker, but the sem also feeds
			// heartbeat's ActiveTasks metric so we keep using it.
			select {
			case <-ctx.Done():
				return
			case sem <- struct{}{}:
			}
			// Memory-aware admission: hold task START while the shared pool
			// is above the pull threshold, mirroring taskLoop's pre-fetch
			// gate (the gRPC path previously had NO pressure gate — tasks
			// started immediately regardless of pool state). Bounded wait:
			// pressure relaxes as in-flight tasks finish and release; if it
			// doesn't within the cap, proceed anyway — running tasks may be
			// waiting on cooperative spill that the new task's relief
			// participation can unblock, and the spill machinery remains the
			// backstop.
			w.waitForPoolHeadroom(ctx, task.EstimatedBytes)
			w.wg.Add(1)
			go func(t distributed.Task, deadlineNano int64) {
				defer w.wg.Done()
				defer func() { <-sem }()
				// Bound the task's lifetime so a wedged task (e.g. one stranded
				// on a dependency) always releases its concurrency slot rather
				// than permanently starving the dispatch loop (#101).
				taskCtx, cancel := w.taskContext(ctx, deadlineNano)
				defer cancel()
				w.executeIncomingTask(taskCtx, t, noopAcker{})
			}(task, td.DeadlineUnixNano)
		}
	}
}

// taskContext derives the execution context for one dispatched task, applying a
// deadline so a wedged task always releases its concurrency slot. Precedence:
// the coordinator-supplied DeadlineUnixNano (the query deadline), then the
// worker's MaxTaskDuration floor; if neither is set the parent context is used
// unchanged.
func (w *Worker) taskContext(parent context.Context, deadlineUnixNano int64) (context.Context, context.CancelFunc) {
	if deadlineUnixNano > 0 {
		return context.WithDeadline(parent, time.Unix(0, deadlineUnixNano))
	}
	if w.config.MaxTaskDuration > 0 {
		return context.WithTimeout(parent, w.config.MaxTaskDuration)
	}
	return context.WithCancel(parent)
}

// poolHeadroomMaxWait caps how long dispatchLoop delays a task start while
// waiting for shared-pool pressure to drop below poolPressurePullThreshold.
// A cap (rather than wait-forever) avoids a stall where in-flight tasks are
// themselves blocked on cooperative spill that needs forward progress.
const poolHeadroomMaxWait = 30 * time.Second

// waitForPoolHeadroom blocks until shared-pool pressure falls below the pull
// threshold AND, when the task carries a size estimate, the pool has room
// for its estimated input footprint. Returns on ctx done or after
// poolHeadroomMaxWait. Mirrors taskLoop's pre-fetch pressure gate for the
// gRPC dispatch path; the size requirement only exists here because the
// gRPC path has the task in hand before start (the NATS pull gate is
// task-blind by construction, and blocking a fetched JetStream message
// risks AckWait redelivery = duplicate execution = more memory, not less).
//
// estBytes <= 0 means unknown — only the pressure threshold applies,
// identical to the pre-estimate behavior.
func (w *Worker) waitForPoolHeadroom(ctx context.Context, estBytes int64) {
	deadline := time.Now().Add(poolHeadroomMaxWait)
	for {
		used, budget := w.executor.SharedPoolStats()
		if budget <= 0 {
			return
		}
		pressureOK := float64(used)/float64(budget) <= poolPressurePullThreshold
		fitsOK := estBytes <= 0 || used+estBytes <= budget
		if pressureOK && fitsOK {
			return
		}
		if time.Now().After(deadline) {
			w.logger.Warn("pool pressure gate timed out; starting task anyway",
				"pool_used_mb", used>>20, "pool_budget_mb", budget>>20,
				"task_estimated_mb", estBytes>>20)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(poolPressurePullBackoff):
		}
	}
}

// BeginDrain marks the worker as draining without blocking: intake loops
// stop pulling new tasks and the next heartbeat advertises Draining=true so
// the coordinator excludes this worker from dispatch. Idempotent. The full
// shutdown sequence is Drain(); process owners typically select on
// DrainRequested() and call Drain when it fires.
func (w *Worker) BeginDrain() {
	w.drainOnce.Do(func() {
		w.logger.Info("worker entering drain mode", "worker_id", w.config.WorkerID)
		close(w.drainCh)
	})
}

// DrainRequested returns a channel that is closed once drain has been
// requested from ANY source: BeginDrain, the NATS drain subject (the
// coordinator sends it on reap), or the /drain admin endpoint.
func (w *Worker) DrainRequested() <-chan struct{} { return w.drainCh }

// Drain performs a graceful shutdown: stop pulling new tasks, let in-flight
// tasks run to completion, flush pending stage-output uploads to the object
// store (so consumers of this worker's outputs keep their durable fallback
// once the peer-exchange server goes away), then stop background services.
// Use this for zero-downtime rolling updates and Kubernetes pod termination
// (SIGTERM). Config.DrainTimeout bounds the whole sequence; on timeout the
// remaining work is aborted exactly like Stop.
func (w *Worker) Drain() {
	w.BeginDrain()

	var deadline <-chan time.Time
	var deadlineAt time.Time
	if w.config.DrainTimeout > 0 {
		deadlineAt = time.Now().Add(w.config.DrainTimeout)
		t := time.NewTimer(w.config.DrainTimeout)
		defer t.Stop()
		deadline = t.C
	}

	// Phase 1: in-flight tasks. The intake loops exit on the drain flag;
	// heartbeats (bgWG) keep publishing Draining=true throughout.
	tasksDone := make(chan struct{})
	go func() { w.wg.Wait(); close(tasksDone) }()
	select {
	case <-tasksDone:
	case <-deadline:
		w.logger.Warn("drain timeout waiting for in-flight tasks; escalating to hard stop",
			"worker_id", w.config.WorkerID, "timeout", w.config.DrainTimeout)
		w.Stop()
		return
	}

	// Phase 2: flush pending async stage-output uploads. Tasks are done, so
	// no new uploads can start; a single pass suffices. Peer fetches are
	// still served during the flush.
	flushCtx := context.Background()
	if !deadlineAt.IsZero() {
		var cancel context.CancelFunc
		flushCtx, cancel = context.WithDeadline(flushCtx, deadlineAt)
		defer cancel()
	}
	if err := w.executor.uploads.Flush(flushCtx); err != nil {
		w.logger.Warn("drain timeout flushing stage-output uploads; remaining uploads cancelled",
			"worker_id", w.config.WorkerID, "error", err)
	}

	// Phase 3: tear down. Consumers mid-fetch fall through to the (now
	// flushed) S3 copies.
	if w.peerServer != nil {
		w.peerServer.Stop()
	}
	if w.peerClient != nil {
		w.peerClient.Close()
	}
	w.executor.uploads.Drain()
	if w.cancel != nil {
		w.cancel()
	}
	w.bgWG.Wait()
	// Final shuffle-IO ledger totals: workers that lived less than one
	// marker tick (60s) would otherwise leave no record at all.
	if ioStats, up := w.shuffleIOTotals(); ioStats != (ShuffleIOSnapshot{}) || up != ([7]int64{}) {
		w.logShuffleIOStats(ioStats, up)
	}
	w.logFinalScanStats()
	w.logger.Info("worker drained and stopped", "worker_id", w.config.WorkerID)
}

// Draining returns true if the worker is in drain mode.
func (w *Worker) Draining() bool {
	select {
	case <-w.drainCh:
		return true
	default:
		return false
	}
}

// Stop gracefully stops the worker. The shared per-cluster consumer is left in
// place so other workers can continue pulling tasks.
func (w *Worker) Stop() {
	if w.cancel != nil {
		w.cancel()
	}
	w.wg.Wait()
	w.bgWG.Wait()

	if w.basePeersSub != nil {
		_ = w.basePeersSub.Unsubscribe()
		w.basePeersSub = nil
	}
	if w.peerServer != nil {
		w.peerServer.Stop()
	}
	if w.peerClient != nil {
		w.peerClient.Close()
	}
	w.executor.uploads.Drain()
	w.executor.RemoveScratchRoot()

	w.logFinalScanStats()

	w.logger.Info("worker stopped", "worker_id", w.config.WorkerID)
}

// logFinalScanStats emits the end-of-life scan/IO marker lines. Called
// from BOTH shutdown paths (Stop and Drain): short runs end before the
// 60s marker ticker ever fires, leaving the fold-on-close counters
// unreported — the 2026-07-17 capped repro lost every worker-side
// sample this way, and the 2026-08-08 SF1 --runs=2 repro lost the
// drained workers' per-query decode spans the same way (Drain never
// reached Stop's emission). Callers run it after wg.Wait, so every
// source has folded its counters.
func (w *Worker) logFinalScanStats() {
	if w.config.ScanDecodeAhead {
		w.executor.sweepScanDecodeAheadQueryStats(true)
		groups, windowFulls, pressureStalls, tokenStalls, ledgerStalls := w.executor.ScanDecodeAheadStats()
		refaultRate, refaultActivations := memory.PageCachePressureStats()
		windowFullNs, pressureNs, tokenNs, ledgerNs := w.executor.ScanDecodeAheadStallNs()
		decodeNs, decodeBytes := w.executor.ScanDecodeAheadDecodeSpans()
		w.logger.Info("scan decode-ahead stats (final)",
			"groups", groups, "window_fulls", windowFulls,
			"pressure_stalls", pressureStalls, "token_stalls", tokenStalls,
			"ledger_stalls", ledgerStalls,
			"rg_pruned", w.executor.ScanDecodeAheadPrunedGroups(),
			"window_full_ms", windowFullNs/1e6, "pressure_stall_ms", pressureNs/1e6,
			"token_stall_ms", tokenNs/1e6, "ledger_stall_ms", ledgerNs/1e6,
			"decode_ms", decodeNs/1e6, "decode_bytes", decodeBytes,
			"refault_rate", int64(refaultRate),
			"refault_discount", int64(memory.PageCachePressureDiscount()),
			"refault_activations", refaultActivations,
			"refault_episode_ignores", memory.PageCachePressureBoundedIgnores())
	}
	if w.config.ShuffleDecodeAhead {
		chunks, winNs, tokNs, presNs, stageNs, decNs, donated, preadNs, indexed := w.executor.ShuffleDecodeAheadStats()
		w.logger.Info("shuffle decode-ahead stats (final)",
			"chunks", chunks,
			"window_full_ms", winNs/1e6, "token_stall_ms", tokNs/1e6,
			"pressure_stall_ms", presNs/1e6,
			"stage_ms", stageNs/1e6, "decode_ms", decNs/1e6,
			"donated", donated,
			"pread_ms", preadNs/1e6, "indexed_files", indexed)
	}
	// CPU-token admission (cpu_tokens.go). decode_bypasses is the load-
	// bearing number: decode-class tokens granted while morsel consumers
	// were queued — every one of them an admission the old strict-FIFO
	// policy refused, and the direct counterpart of scan/shuffle
	// token_stall_ms falling.
	if cap, reserve, admits, bypasses, holdbacks := w.executor.CPUTokenAdmissionStats(); cap > 0 {
		w.logger.Info("cpu token admission stats (final)",
			"capacity", cap, "decode_reserve", reserve,
			"decode_admits", admits, "decode_bypasses", bypasses,
			"decode_holdbacks", holdbacks)
	}
	writeDrop, readDrop := diskio.DropBehindStats()
	preadChunks, preadBytes, preadAllocs := parquet.PreadStats()
	w.logger.Info("drop-behind stats (final)",
		"write_drop_bytes", writeDrop, "read_drop_bytes", readDrop,
		"readahead_advise_bytes", readaheadAdviseBytes.Load(),
		"touch_bytes", touchAheadBytes.Load(),
		"touch_populate_bytes", touchPopulateBytes.Load(),
		"touch_drops", touchAheadDrops.Load(),
		"pread_chunks", preadChunks,
		"pread_bytes", preadBytes,
		"pread_allocs", preadAllocs)
	minflt, majflt := procSelfFaults()
	procRead, procWrite := procSelfIO()
	nvmeRead, nvmeWrite := nvmeDiskstats()
	w.logger.Info("proc io stats (final)",
		"minflt", minflt, "majflt", majflt,
		"proc_read_bytes", procRead, "proc_write_bytes", procWrite,
		"nvme_read_bytes", nvmeRead, "nvme_write_bytes", nvmeWrite)
	utimeMs, stimeMs := procSelfCPU()
	hostBusyMs, hostIdleMs, hostIowaitMs, hostStealMs := hostCPUTimes()
	psiCPUSome, psiMemSome, psiMemFull, psiIOSome, psiIOFull := psiTotals()
	w.logger.Info("cpu psi stats (final)",
		"utime_ms", utimeMs, "stime_ms", stimeMs,
		"host_busy_ms", hostBusyMs, "host_idle_ms", hostIdleMs,
		"host_iowait_ms", hostIowaitMs, "host_steal_ms", hostStealMs,
		"psi_cpu_some_ms", psiCPUSome/1e3,
		"psi_mem_some_ms", psiMemSome/1e3, "psi_mem_full_ms", psiMemFull/1e3,
		"psi_io_some_ms", psiIOSome/1e3, "psi_io_full_ms", psiIOFull/1e3,
		"sched_wait_ms", schedWaitTotalMs())
}

// ResultStore returns the worker's in-memory stage-result store, or nil
// when --result-store is 0. Exported for the reclamation gate: what the
// store still holds after a terminal broadcast is the only observable that
// catches the CANCEL handler's missing cleanup (#818, ADR-0028).
func (w *Worker) ResultStore() *ResultStore {
	if w.executor == nil {
		return nil
	}
	return w.executor.resultStore
}

// SetTelemetry enables OpenTelemetry tracing on the worker.
func (w *Worker) SetTelemetry(tp *telemetry.Provider) {
	w.otel = tp
}

// sweepStaleBuildCacheFiles deletes leftover build-cache spill files in the
// configured spill directory. Called once at startup. Errors are logged but
// not fatal — the worker can still operate (it just may run out of disk if
// crashes are frequent enough).
func (w *Worker) sweepStaleBuildCacheFiles() {
	dir := w.config.SpillDir
	entries, err := os.ReadDir(dir)
	if err != nil {
		// Spill dir may not exist yet on a fresh worker; that's fine.
		if !os.IsNotExist(err) {
			w.logger.Warn("scanning spill dir for stale build-cache files",
				"dir", dir, "error", err)
		}
		return
	}
	var removed int
	var bytesFreed int64
	for _, e := range entries {
		name := e.Name()
		// Spill-dir artifacts from a prior worker process, all orphaned by
		// definition (nothing in this process references them):
		//   build-cache-*.wshf       — write-side spill from shuffleStreamSink
		//   build-cache-load-*.wshf  — read-side mmap source download
		//   parquet-stream-*.parquet — read-side parquet mmap download
		//   shuffle-<taskID>/        — partitioned shuffle sink output dirs
		//   stage-<taskID>/          — fragment/stage operator scratch. Its
		//     owning task RemoveAll's it, but a worker killed hard never
		//     runs that defer; this is the only path that reclaims those.
		//     "stage-cache" is the LocalStageCache root, not a task dir —
		//     it manages its own lifetime and must survive.
		//   wadjet-spill/            — SpillManager operator scratch (sort
		//     runs, merge intermediates, window passes, join/agg spills);
		//     normally deleted by the owning operator, but error paths can
		//     orphan them and the dir has no per-task RemoveAll. Contents
		//     are swept, the dir itself kept (an already-constructed
		//     SpillManager holds the path).
		isDir := e.IsDir()
		if isDir && name == "wadjet-spill" {
			r, b := sweepDirContents(filepath.Join(dir, name), w.logger)
			removed += r
			bytesFreed += b
			continue
		}
		switch {
		case !isDir && strings.HasPrefix(name, "build-cache-") && strings.HasSuffix(name, ".wshf"):
		case !isDir && strings.HasPrefix(name, "parquet-stream-") && strings.HasSuffix(name, ".parquet"):
		case isDir && strings.HasPrefix(name, "shuffle-"):
		case isDir && strings.HasPrefix(name, "stage-") && name != "stage-cache":
		default:
			continue
		}
		full := filepath.Join(dir, name)
		if info, statErr := e.Info(); statErr == nil && !isDir {
			bytesFreed += info.Size()
		}
		if rmErr := os.RemoveAll(full); rmErr != nil {
			w.logger.Warn("removing stale spill artifact",
				"path", full, "error", rmErr)
			continue
		}
		removed++
	}
	if removed > 0 {
		w.logger.Info("swept stale spill artifacts",
			"dir", dir, "items", removed, "bytes_freed", bytesFreed)
	}
}

// resolveScratchDir returns the directory a worker writes scratch into,
// creating a per-process one under the system temp dir when the operator
// configured none.
//
// Scratch used to default to the shared temp dir, where it could be neither
// swept nor attributed: a worker killed hard (OOM kill, kill -9) never runs
// the deferred cleanup on its stage directories — a 98 GB orphan filled a dev
// box this way — and no later process could tell those from a LIVE worker's,
// because every process wrote into the same directory. Owning a subdirectory
// named for the pid makes an orphan attributable, which is what lets
// sweepAbandonedScratchRoots reclaim it safely.
//
// A configured directory is returned unchanged: the operator picked it, often
// a dedicated NVMe volume.
func resolveScratchDir(configured string, logger *slog.Logger) string {
	if configured != "" {
		return configured
	}
	dir := filepath.Join(os.TempDir(), fmt.Sprintf("%s%d", scratchRootPrefix, os.Getpid()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		// Fall back to the old shared-dir behavior rather than refusing to
		// start: scratch placement is a hygiene concern, not a correctness
		// one, and every writer already falls back to os.TempDir().
		logger.Warn("creating worker scratch dir, falling back to the shared temp dir",
			"dir", dir, "error", err)
		return ""
	}
	return dir
}

// scratchRootPrefix names the per-process scratch directory a worker creates
// under the system temp dir when no SpillDir is configured. The pid suffix is
// what makes an abandoned directory attributable.
const scratchRootPrefix = "wadjet-worker-"

// sweepAbandonedScratchRoots scans BOTH os.TempDir and configured SpillDir
// for dead-worker process/instance roots (#833, ADR-0009).
// Flat stage-/shuffle- sweepers do not reach nested executor roots.
// Use OS PID liveness, never age: a live owner may be writing now.
// Unparseable names, live PIDs and refused/uncertain signals leave roots alone;
// prefer an orphan over deleting a live worker's scratch.
// See docs/internals/worker-abandoned-scratch-root-sweep.md for the design.
func (w *Worker) sweepAbandonedScratchRoots() {
	dirs := []string{os.TempDir()}
	// The configured spill dir, when it is somewhere else. With no --spill-dir
	// the two are nested (resolveScratchDir put this process's root under the
	// temp dir), and scanning it again would only re-walk entries this pid
	// owns, which the self check skips anyway.
	if sd := w.config.SpillDir; sd != "" && sd != dirs[0] {
		dirs = append(dirs, sd)
	}
	for _, d := range dirs {
		w.sweepAbandonedScratchRootsIn(d)
	}
}

// sweepAbandonedScratchRootsIn is sweepAbandonedScratchRoots over one
// directory. Split out so the set of directories is a list one place names
// rather than a constant baked into the walk.
func (w *Worker) sweepAbandonedScratchRootsIn(root string) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	self := os.Getpid()
	var removed int
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		// Both root kinds are swept by the same rule: the per-PROCESS root a
		// worker creates here, and the per-INSTANCE root an Executor with no
		// configured SpillDir creates here (scratch_dir.go, #833). Both name
		// their owning pid, and ownership is what decides.
		pid, ok := scratchRootOwnerPID(e.Name())
		if !ok || pid == self {
			continue
		}
		if processAlive(pid) {
			continue
		}
		full := filepath.Join(root, e.Name())
		if rmErr := os.RemoveAll(full); rmErr != nil {
			w.logger.Warn("removing abandoned worker scratch root", "path", full, "error", rmErr)
			continue
		}
		removed++
	}
	if removed > 0 {
		w.logger.Info("swept abandoned worker scratch roots", "dir", root, "roots", removed)
	}
}

// processAlive reports whether a process with this pid exists. Signal 0
// performs the permission and existence checks without delivering anything.
// A process owned by another user answers EPERM, which is still proof it
// EXISTS — the conservative reading, and the one that keeps this from
// deleting a live worker's scratch.
func processAlive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	err = p.Signal(syscall.Signal(0))
	if err == nil {
		return true
	}
	return errors.Is(err, os.ErrPermission)
}

// sweepDirContents removes every entry inside dir (keeping dir itself) and
// returns the count and bytes freed. Used for scratch directories whose
// entire contents are prior-process orphans.
func sweepDirContents(dir string, logger *slog.Logger) (int, int64) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0
	}
	var removed int
	var bytesFreed int64
	for _, e := range entries {
		full := filepath.Join(dir, e.Name())
		if info, statErr := e.Info(); statErr == nil && !e.IsDir() {
			bytesFreed += info.Size()
		}
		if rmErr := os.RemoveAll(full); rmErr != nil {
			logger.Warn("removing stale spill artifact", "path", full, "error", rmErr)
			continue
		}
		removed++
	}
	return removed, bytesFreed
}

func (w *Worker) taskLoop(ctx context.Context, consumer jetstream.Consumer, sem chan struct{}, lane string) {
	// Every intake log line names the lane AND the lane's durable consumer,
	// so a line can be matched to the consumer info it concerns (#857e).
	// CachedInfo reads the info cached when the consumer was created; it
	// makes no server request.
	durable := ""
	if ci := consumer.CachedInfo(); ci != nil {
		durable = ci.Name
	}
	w.logger.Info("task intake loop starting", "lane", lane, "consumer", durable)
	// Persistent pull subscription with slot-gated Next() instead of a
	// 500ms-polled one-shot Fetch. The polled Fetch churned ~2 pull
	// requests/second/worker, and each request-expiry boundary is a race
	// window: a message the server sends just as the client gives up on
	// the request is discarded client-side WITHOUT ack, while the server
	// has it counted as delivered — it re-appears only after the full
	// 10-minute AckWait. Observed live 2026-07-21 (SF100 deploy 4): two
	// Q08 join-14 task deliveries vanished with zero worker-log trace,
	// were redelivered at exactly AckWait expiry, and executed in 137ms —
	// a 650s query stall for 275ms of work. The managed Messages()
	// iterator keeps one long-lived pull open (client renews it ahead of
	// expiry and reconciles in-flight deliveries across renewals), so the
	// expiry race is gone by construction.
	//
	// PullMaxMessages(1): at most one message is buffered client-side
	// beyond the ones being executed, so a slot-starved worker holds at
	// most one delivery aging toward AckWait (redelivery of that one is
	// dedup-safe: each execution owns its output names and the coordinator's
	// taskRetrier ignores duplicate terminal results). The old batch-fetch
	// round-trip amortization is irrelevant against multi-second tasks.
	//
	// Known limitation (#857): a lost wake-up in the nats.go pull iterator
	// (nats-io/nats.go#2240, upstream fix in PR #2275, unreleased) can idle this lane
	// about 31 s with tasks queued, until the missing-heartbeat error below.
	// See docs/internals/worker-poison-task-delivery-defense.md, "JetStream
	// intake: the lost wake-up stall".
	it, err := consumer.Messages(jetstream.PullMaxMessages(1))
	if err != nil {
		w.logger.Error("task intake: creating messages iterator", "lane", lane, "consumer", durable, "error", err)
		return
	}
	defer it.Stop()
	// Unblock Next() on shutdown or drain. Stop discards any client-side
	// buffered delivery unacked — JetStream redelivers it to a surviving
	// worker after AckWait, which is the desired hand-off for a departing
	// worker.
	go func() {
		select {
		case <-ctx.Done():
		case <-w.drainCh:
		}
		it.Stop()
	}()

	for {
		if ctx.Err() != nil {
			return
		}
		// In drain mode, stop pulling new tasks.
		if w.Draining() {
			return
		}

		// Pool-pressure-gated pull: if the worker's shared memory pool is
		// near capacity, hold off on accepting new tasks. Lets in-flight
		// tasks complete + GC reclaim before we add more allocations on top.
		// 2026-05-03 SF10 Q11 stalled because the worker accepted 4 new
		// scan tasks 15s after completing 8 broadcast-join tasks
		// (peak_heap=3.5GB each); the new tasks made zero row progress for
		// 2m10s while the process thrashed. Gating the pull at 70% pool
		// pressure prevents that overlap. Threshold matches the worker's
		// internal spill trigger (~75%), giving slack to cleanly finish
		// what's already in flight before pulling more.
		if used, budget := w.executor.SharedPoolStats(); budget > 0 {
			pressure := float64(used) / float64(budget)
			if pressure > poolPressurePullThreshold {
				select {
				case <-ctx.Done():
					return
				case <-time.After(poolPressurePullBackoff):
				}
				continue
			}
		}

		// Acquire ONE slot, then take one message. The drain case matters
		// twice over: without it a saturated worker blocks here through
		// the whole drain, and when a slot finally freed it would pull one
		// MORE task past the Draining check at the loop top (intake leak
		// during drain).
		select {
		case <-ctx.Done():
			return
		case <-w.drainCh:
			return
		case sem <- struct{}{}:
		}

		msg, err := it.Next()
		if err != nil {
			<-sem
			if ctx.Err() != nil || w.Draining() ||
				errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				return
			}
			// Transient iterator error (missed heartbeats during a NATS
			// hiccup): surface it — silent intake failures are how the
			// Q08 stall stayed invisible — and back off briefly.
			w.logger.Warn("task intake: iterator error", "lane", lane, "consumer", durable, "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}

		w.logger.Debug("task intake: delivery", "lane", lane, "consumer", durable, "subject", msg.Subject())
		w.wg.Add(1)
		go func(m jetstream.Msg) {
			defer w.wg.Done()
			defer func() { <-sem }()
			w.handleTask(ctx, m)
		}(msg)
	}
}

func (w *Worker) isCancelled(queryID string) bool {
	w.cancelledMu.RLock()
	_, ok := w.cancelled[queryID]
	w.cancelledMu.RUnlock()
	return ok
}

// taskCancelled reports whether the query this task belongs to has been
// cancelled, testing BOTH the ids a stage-DAG task lives under.
//
// The coordinator broadcasts cancellation keyed on the ROOT query id
// (cleanupQuery → wadjet.cancel.<root>), but every native-DAG stage task
// carries a stage-scoped QueryID — "st-<stage>-<root>" — so matching the
// task's own id against the cancelled set never hits for a DAG body. The
// effect was that cancelling or timing out a distributed query freed the
// client while the cluster kept executing every in-flight stage task to
// completion, exactly the waste cleanupQuery's broadcast exists to stop.
// The root id is recovered from the task's queries/<root>/... scratch paths
// (distributed.TaskRootQueryID), which is how the upload manager and the
// stage caches already key their per-query state.
func (w *Worker) taskCancelled(taskQueryID, rootQueryID string) bool {
	if w.isCancelled(taskQueryID) {
		return true
	}
	return rootQueryID != "" && w.isCancelled(rootQueryID)
}

// taskAcker abstracts the JetStream message control surface so
// handleTask can run on both the legacy JetStream path and the gRPC
// data-plane path. JetStream wraps a real jetstream.Msg; gRPC uses a
// no-op (no AckWait, no redelivery — coord owns retry via task_id
// idempotency on disconnect).
type taskAcker interface {
	Ack()
	Nak()
	Term()
	InProgress()
}

type jetstreamAcker struct{ msg jetstream.Msg }

func (a jetstreamAcker) Ack()        { a.msg.Ack() }
func (a jetstreamAcker) Nak()        { a.msg.Nak() }
func (a jetstreamAcker) Term()       { a.msg.Term() }
func (a jetstreamAcker) InProgress() { a.msg.InProgress() }

// noopAcker is the gRPC-side acker. The data plane has no
// redelivery model — coord re-dispatches on TCP disconnect, workers
// dedupe on task_id.
type noopAcker struct{}

func (noopAcker) Ack()        {}
func (noopAcker) Nak()        {}
func (noopAcker) Term()       {}
func (noopAcker) InProgress() {}

func (w *Worker) handleTask(ctx context.Context, msg jetstream.Msg) {
	var task distributed.Task
	if err := distributed.Unmarshal(msg.Data(), &task); err != nil {
		w.logger.Error("failed to unmarshal task", "subject", msg.Subject(), "error", err)
		msg.Term()
		return
	}
	// Redelivery is always an anomaly worth seeing: either a prior
	// delivery was lost before any worker logged it (the Q08 AckWait
	// stall class) or a prior attempt ran past AckWait without progress.
	// Execution stays safe either way — each execution
	// owns its output names and the coordinator ignores duplicate terminal
	// results — but the event must not be silent.
	delivery := uint64(1)
	if meta, mErr := msg.Metadata(); mErr == nil {
		delivery = meta.NumDelivered
		if meta.NumDelivered > 1 {
			w.logger.Warn("task redelivered — prior delivery lost or unacked",
				"task_id", task.ID, "query_id", task.QueryID,
				"num_delivered", meta.NumDelivered,
				"stream", meta.Stream, "consumer", meta.Consumer,
				"stream_seq", meta.Sequence.Stream)
		}
	}
	w.executeIncomingTaskDelivery(ctx, task, jetstreamAcker{msg: msg}, delivery)
}

// executeIncomingTask runs a task previously parsed from either the
// JetStream consumer or the gRPC data-plane stream. The acker bridges
// the two paths' control surfaces. Callers without a JetStream delivery
// count (gRPC data plane: coord owns retry, no redelivery model) come
// through here with delivery 1, which keeps the #318 poison defense
// dormant on that path.
func (w *Worker) executeIncomingTask(ctx context.Context, task distributed.Task, msg taskAcker) {
	w.executeIncomingTaskDelivery(ctx, task, msg, 1)
}

// executeIncomingTaskDelivery is executeIncomingTask with the JetStream
// delivery number, which drives the #318 poison-task defense.
func (w *Worker) executeIncomingTaskDelivery(ctx context.Context, task distributed.Task, msg taskAcker, delivery uint64) {
	// Skip tasks for cancelled queries (local cache from broadcast).
	// Cancellation arrives via the wadjet.cancel.> pubsub at line 194; if
	// a task races ahead of the broadcast and starts executing, the
	// per-task cancelTicker (500ms cadence at line 570) re-checks
	// w.isCancelled and aborts in-flight. We previously did a synchronous
	// nc.Request(SubjectQueryActive) here as belt-and-suspenders against
	// watchdog-style query kills, but that request shared the data-plane
	// connection — under buffer pressure, the publish-into-buffer
	// completed fast yet the connection's write goroutine wedged behind
	// larger gather sends, so the request hung past JS AckWait (10 min).
	// Each redelivery hit the same wedge and consumed a MaxDeliver attempt;
	// the result was the 10:48-min Q16 stall observed on the 2026-05-02
	// EC2 deploy. Trade the millisecond-window race protection for a
	// non-blocking handleTask entry — wasted work on a stale task is
	// bounded by per-task cancelTicker reactivity (~500ms) plus task
	// duration.
	rootQueryID := distributed.TaskRootQueryID(&task)
	if w.taskCancelled(task.QueryID, rootQueryID) {
		w.logger.Debug("skipping task for cancelled query",
			"task_id", task.ID, "query_id", task.QueryID, "root_query_id", rootQueryID)
		msg.Term()
		return
	}

	// Poison-task defense (#318): decide the rung for this delivery and
	// write the attempt breadcrumb BEFORE executing, so a task that kills
	// this process leaves evidence for the next delivery. A quarantined
	// task publishes its terminal failure and Terms the message — the one
	// outcome that stops an OOM crash loop.
	if quarantine := w.applyPoisonDefense(ctx, &task, delivery); quarantine != nil {
		subject := distributed.ResultSubject(task.QueryID, task.StageID, task.ID)
		if data, mErr := distributed.Marshal(*quarantine); mErr == nil {
			if _, pubErr := w.nc.Request(subject, data, 10*time.Second); pubErr != nil {
				// Nobody waiting (the #318 replay case: the client died with
				// the previous process) — the Term below still ends the loop.
				w.logger.Warn("quarantine result publish unanswered",
					"task_id", task.ID, "error", pubErr)
			}
		}
		w.publishDLQ(task, "poison_quarantine", quarantine.Error)
		msg.Term()
		return
	}

	if h := taskDeliveryHook.Load(); h != nil {
		(*h)(&task, delivery, w.config.WorkerID, msg.InProgress)
	}

	// Track active task for heartbeat progress reporting
	w.trackTaskStart(task.ID)
	defer w.trackTaskEnd(task.ID)

	// Long-task watcher: one-shot goroutine + heap snapshot if this task
	// runs past longTaskWatchAt. Cancelled here on completion so short
	// tasks pay nothing beyond the goroutine spawn.
	stopWatcher := w.startLongTaskWatcher(ctx, task)
	defer stopWatcher()

	// Inject trace context from the task into the Go context
	logAttrsStart := []any{
		"task_id", task.ID,
		"type", task.Type,
		"query_id", task.QueryID,
	}
	if task.TraceID != "" {
		logAttrsStart = append(logAttrsStart, "trace_id", task.TraceID)
	}
	w.logger.Info("executing task", logAttrsStart...)

	// Create a cancellable context for this task, with trace propagation
	taskCtx, taskCancel := context.WithCancel(ctx)
	if task.TraceID != "" {
		tc := distributed.TraceContext{
			TraceID:    task.TraceID,
			SpanID:     task.SpanID,
			TraceFlags: task.TraceFlags,
		}
		taskCtx = distributed.ContextWithTrace(taskCtx, tc)
	}
	taskCtx = taskStatementContext(taskCtx, task)
	// Per-task progress reporter. Operators along the hot loop (sources,
	// sinks, exchange writers) call AddRows / AddBytes via
	// exec.ProgressReporterFromContext; the heartbeat goroutine below
	// reads it to make AckWait extension conditional on actual forward
	// progress and to publish TaskProgress to coord.
	taskProgress := &TaskProgress{}
	taskCtx = exec.WithProgressReporter(taskCtx, taskProgress)
	// Every panic boundary under this task — the fragment drivers, the
	// pipeline workers, the scan goroutines — names the query it belongs
	// to in its log line (#511).
	taskCtx = exec.WithQueryID(taskCtx, task.QueryID)
	defer taskCancel()

	// Start OTel child span linked to coordinator's trace
	if w.otel != nil && task.TraceID != "" {
		var span trace.Span
		taskCtx, span = w.otel.StartRemoteSpan(taskCtx, "worker.ExecuteTask",
			task.TraceID, task.SpanID,
			attribute.String("task.id", task.ID),
			attribute.String("task.type", string(task.Type)),
			attribute.String("query.id", task.QueryID),
			attribute.String("worker.id", w.config.WorkerID),
		)
		defer span.End()
	}

	// Monitor for cancellation, publish per-task progress, and extend
	// JetStream AckWait — but only when the task is actually making
	// forward progress.
	//
	// Three timers run inside one select:
	//   - cancelTicker (500ms): poll for query-level cancellation.
	//   - progressTicker (2s): publish TaskProgress to coord with the
	//       latest row/byte counters, so coord-side awaitStageProgress
	//       can distinguish slow-but-healthy from wedged.
	//   - ackTicker (2min): extend JetStream AckWait via msg.InProgress
	//       — IFF the task has reported progress in the last
	//       progressIdleThreshold. A wedged task (worker process alive
	//       but stuck in a retry loop or syscall) eventually stops
	//       reporting progress; after that we stop extending and
	//       AckWait expires, JetStream redelivers to a healthy worker.
	//
	// progressIdleThreshold is a worker-side floor. Coord-side
	// per-task idle detection runs at a longer threshold (60s) so a
	// brief stall doesn't immediately cancel the task; the worker
	// just stops cementing AckWait so JetStream can decide.
	const (
		progressIdleThreshold   = 60 * time.Second
		maxInProgressExtensions = 5 // belt-and-suspenders if the progress signal stops working
	)
	var executeDone atomic.Bool // set when executor.Execute returns; read by the idle WARN
	go func() {
		cancelTicker := time.NewTicker(500 * time.Millisecond)
		defer cancelTicker.Stop()
		progressTicker := time.NewTicker(2 * time.Second)
		defer progressTicker.Stop()
		ackTicker := time.NewTicker(2 * time.Minute)
		defer ackTicker.Stop()
		var lastPublishedRows int64
		extensions := 0
		// Mark progress at task start so the first 60s aren't treated as idle
		// (operators may take time to start emitting batches; the task is alive).
		taskProgress.lastUpdateNano.Store(time.Now().UnixNano())
		for {
			select {
			case <-taskCtx.Done():
				return
			case <-cancelTicker.C:
				if w.taskCancelled(task.QueryID, rootQueryID) {
					w.logger.Debug("aborting in-flight task for cancelled query",
						"task_id", task.ID, "query_id", task.QueryID, "root_query_id", rootQueryID)
					taskCancel()
					return
				}
			case <-progressTicker.C:
				rows, bytesProc, _ := taskProgress.snapshot()
				if rows == lastPublishedRows {
					continue // no new progress since last publish; skip
				}
				lastPublishedRows = rows
				publishTaskProgress(w.nc, w.dpClient, distributed.TaskProgress{
					QueryID:        task.QueryID,
					StageID:        task.StageID,
					TaskID:         task.ID,
					WorkerID:       w.config.WorkerID,
					RowsProcessed:  rows,
					BytesProcessed: bytesProc,
					Timestamp:      time.Now(),
				})
			case <-ackTicker.C:
				_, _, lastUpdate := taskProgress.snapshot()
				if !lastUpdate.IsZero() && time.Since(lastUpdate) > progressIdleThreshold {
					// The monitor lives until handleTask RETURNS, which
					// includes result delivery after Execute — so say which
					// phase went idle. The 2026-08-11 Q21-R2 diagnosis burned
					// time on WARNs that read as execution stalls but were
					// post-execution delivery stalls (2 of 3 tasks had logged
					// "task completed" minutes earlier) — that distinction IS
					// the finding, and the log line should carry it.
					phase := "executing"
					if executeDone.Load() {
						phase = "delivering result (execution already completed)"
					}
					w.logger.Warn("task progress idle; stopping AckWait extension",
						"task_id", task.ID, "query_id", task.QueryID, "phase", phase,
						"idle_for", time.Since(lastUpdate).Round(time.Second))
					return
				}
				if extensions >= maxInProgressExtensions {
					w.logger.Warn("task InProgress cap reached; allowing JetStream redelivery",
						"task_id", task.ID, "query_id", task.QueryID,
						"extensions", extensions)
					return
				}
				msg.InProgress()
				extensions++
			}
		}
	}()

	// Group-index layout counters, snapshotted around execution. They are
	// worker-wide atomics, so with several tasks in flight the delta on one
	// task's line attributes across whatever overlapped it — the sum over a
	// stage's tasks is still exactly the stage's total, which is what the
	// Q18 attribution needed and could not get (both counters existed and
	// were read nowhere).
	twoLevelConvAtStart := exec.TwoLevelConversions.Load()
	twoLevelDirectAtStart := exec.TwoLevelDirectBuilds.Load()
	twoLevelFlatAtStart := exec.TwoLevelBornFlat.Load()

	// Recover from panics in task execution to prevent crashing the entire
	// worker process on schema mismatches or other bugs. This boundary
	// predates #511 and is the shape that generalized into
	// exec.RecoverQueryPanic — routing through it keeps the logging, the
	// stack capture and the recovered-panic count identical everywhere.
	var result distributed.ResultNotification
	func() {
		defer func() {
			if r := recover(); r != nil {
				// RecoverQueryPanic has already logged the stack at error
				// level with the task and query id. It must NOT also travel
				// in the result: this string is the coordinator's errMsg and
				// goes straight out to the SQL client, so appending it put
				// 8 KB of Go frames in a psql ERROR line. The client gets
				// the panic value; the stack stays in the worker's log,
				// which is where an operator looks for it.
				taskErr := exec.RecoverQueryPanic(taskCtx, "worker task "+task.ID, r)
				text := taskErr.Error()
				result = distributed.ResultNotification{
					TaskID:    task.ID,
					QueryID:   task.QueryID,
					StageID:   task.StageID,
					WorkerID:  w.config.WorkerID,
					Error:     text,
					Duration:  0,
					Timestamp: time.Now(),
				}
			}
		}()
		result = w.executor.Execute(taskCtx, task, w.config.WorkerID)
	}()
	executeDone.Store(true)

	// The worker survived the task — whatever the outcome, this was not a
	// process-killing attempt, so the poison breadcrumb comes off before
	// result delivery. (A failed publish then Naks and redelivers, and the
	// next delivery correctly reads as "prior delivery lost", not poison.)
	w.clearPoisonRecord(task.ID)

	// Propagate trace context to result notification
	result.TraceID = task.TraceID
	result.SpanID = task.SpanID

	// Publish result notification
	subject := distributed.ResultSubject(task.QueryID, task.StageID, task.ID)
	data, err := distributed.Marshal(result)
	if err != nil {
		w.logger.Error("failed to marshal result", "error", err)
		w.publishDLQ(task, "marshal_error", fmt.Sprintf("marshal result: %v", err))
		msg.Nak()
		return
	}

	// Request/reply: coordinator ACKs receipt so we know the result arrived.
	// Retry with backoff if no response — eliminates silent result loss that
	// previously required the stale-stage watchdog.
	var publishErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * 2 * time.Second)
			w.logger.Warn("retrying result publish",
				"task_id", task.ID, "attempt", attempt+1)
		}
		if h := resultPublishHook.Load(); h != nil {
			if publishErr = (*h)(task, attempt); publishErr != nil {
				continue
			}
		}
		_, publishErr = w.nc.Request(subject, data, 10*time.Second)
		if publishErr == nil {
			break
		}
	}
	if publishErr != nil {
		w.logger.Error("failed to publish result after retries",
			"error", publishErr, "task_id", task.ID)
		w.publishDLQ(task, "publish_error", fmt.Sprintf("publish result: %v", publishErr))
		msg.Nak()
		return
	}

	// Publish failed tasks to the DLQ for inspection
	if !result.Success {
		reason := "execution_error"
		// result.Panicked is set from the recovered error's TYPE (ADR-0019),
		// not by matching text in result.Error — that text is free-form and
		// can legitimately contain the old panic marker as ordinary user
		// data (e.g. a CAST reporting back the invalid input it was given).
		if result.Panicked {
			reason = "panic"
		}
		w.publishDLQ(task, reason, result.Error)
	}

	msg.Ack()

	// Force GC after memory-intensive tasks to reclaim build/probe batches
	// and hash table memory before the next task allocates. Without this,
	// garbage from the previous task can push RSS past physical memory
	// before Go's GC cycle triggers (gogc=off + GoMemLimit means GC only
	// fires at the soft limit, by which time the OS may already OOM-kill).
	//
	// Native-DAG (TaskTypeStage) was missing from this match — Q18 SF10
	// 2026-04-25 confirmed num_gc=0 for the entire 72s run, heap climbed
	// monotonically to 19 GB then OS-killed the coord. Including TaskTypeStage
	// ensures the same per-task GC discipline that legacy task types get.
	// WADJET_TASK_GC=0 disables the blanket discipline (GC-tax A/B for the
	// steady-regime residual: at GOGC=100 these forced full cycles run
	// synchronously in the task-completion path and grow with the live
	// set, which the steady regime inflates).
	shouldGC := false
	switch task.Type {
	case "join", "aggregate", "sort", "window":
		shouldGC = true
	case distributed.TaskTypeStage:
		switch task.StageType {
		case "hash_join", "broadcast_join", "sort_merge_join", "aggregate", "final_aggregate", "sort", "merge_sort", "window":
			shouldGC = true
		}
	}
	if shouldGC && !taskGCDisabled && claimForcedGCSlot(&lastForcedGCNano, time.Now(), forcedGCMinGap) {
		runtime.GC()
	}

	logAttrsEnd := []any{
		"task_id", task.ID,
		"success", result.Success,
		"rows", result.NumRows,
		"duration", result.Duration,
	}
	if task.StageID != "" {
		logAttrsEnd = append(logAttrsEnd, "stage_id", task.StageID)
	}
	if task.StageType != "" {
		logAttrsEnd = append(logAttrsEnd, "stage_type", task.StageType)
	}
	// PeakHeapMB is the peak Go heap during this task — sampled at 50ms
	// cadence by taskPeakHeapTracker (executor.go:200). For Q18-class
	// memory-constrained-scaling investigations, this is the per-stage
	// signal that lets us locate which task's hash table / build cache /
	// scan output is the runaway.
	if result.TaskStats != nil && result.TaskStats.PeakHeapMB > 0 {
		logAttrsEnd = append(logAttrsEnd, "peak_heap_mb", result.TaskStats.PeakHeapMB)
	}
	// TrackerPeak is the peak of Reserve-tracked bytes for this task — a
	// narrower signal than PeakHeapMB (excludes non-tracked allocations like
	// ResultStore buffering). OperatorPeaks breaks that down per registered
	// Spillable, surfacing which HashJoin/HashAggregate/Sort owns the
	// high-water mark.
	if result.TaskStats != nil && result.TaskStats.TrackerPeak > 0 {
		logAttrsEnd = append(logAttrsEnd, "tracker_peak_mb", result.TaskStats.TrackerPeak/(1<<20))
	}
	if result.TaskStats != nil && len(result.TaskStats.OperatorPeaks) > 0 {
		parts := make([]string, len(result.TaskStats.OperatorPeaks))
		for i, op := range result.TaskStats.OperatorPeaks {
			// Keep the existing %s=%dMB(peak)/%dMB(now) shape (entries are
			// comma-joined, so intra-token extras use ';') for grep continuity;
			// append the Phase-2 owned/state breakdown. Closed entries are
			// per-Name aggregates (n = instances coalesced, max peak shown).
			parts[i] = fmt.Sprintf("%s=%dMB(peak)/%dMB(now);owned=%dMB;state=%s",
				op.Name, op.Peak/(1<<20), op.Current/(1<<20), op.Owned/(1<<20), op.State)
			if op.Closed > 1 {
				parts[i] += fmt.Sprintf(";n=%d", op.Closed)
			}
		}
		logAttrsEnd = append(logAttrsEnd, "operator_peaks", strings.Join(parts, ","))
	}
	// Phase-4 per-task accounting drift + non-heap (mmap) resident working set.
	if result.TaskStats != nil && result.TaskStats.DriftMB != 0 {
		logAttrsEnd = append(logAttrsEnd, "drift_mb", result.TaskStats.DriftMB)
	}
	if result.TaskStats != nil && result.TaskStats.MmapRSSMB > 0 {
		logAttrsEnd = append(logAttrsEnd, "mmap_rss_mb", result.TaskStats.MmapRSSMB)
	}
	if d := exec.TwoLevelConversions.Load() - twoLevelConvAtStart; d != 0 {
		logAttrsEnd = append(logAttrsEnd, "two_level_conversions", d)
	}
	if d := exec.TwoLevelDirectBuilds.Load() - twoLevelDirectAtStart; d != 0 {
		logAttrsEnd = append(logAttrsEnd, "two_level_direct_builds", d)
	}
	if d := exec.TwoLevelBornFlat.Load() - twoLevelFlatAtStart; d != 0 {
		logAttrsEnd = append(logAttrsEnd, "two_level_born_flat", d)
	}
	if task.TraceID != "" {
		logAttrsEnd = append(logAttrsEnd, "trace_id", task.TraceID)
	}
	if result.Error != "" {
		logAttrsEnd = append(logAttrsEnd, "error", result.Error)
	}
	// Late-materialization engagement marker (cumulative per process,
	// monotonic): lets an A/B arm prove from worker logs that view batches
	// were actually emitted, instead of inferring from wall-clock deltas.
	// Zero-valued attrs are omitted so flag-off logs are byte-identical.
	if emitted := exec.LateMatBatchesEmitted.Load(); emitted > 0 {
		logAttrsEnd = append(logAttrsEnd, "late_mat_batches", emitted,
			"late_mat_flattens", exec.LateMatFlattens.Load(),
			"late_mat_serialized_cols", exec.LateMatViewColumnsSerialized.Load())
	}
	w.logger.Info("task completed", logAttrsEnd...)
}

// publishDLQ sends a failed task to the dead-letter queue for later inspection.
func (w *Worker) publishDLQ(task distributed.Task, reason, errMsg string) {
	taskData, _ := json.Marshal(task)
	entry := distributed.DLQEntry{
		EntryID:   uuid.NewString(),
		TaskID:    task.ID,
		QueryID:   task.QueryID,
		StageID:   task.StageID,
		WorkerID:  w.config.WorkerID,
		TaskType:  task.Type,
		Error:     errMsg,
		Reason:    reason,
		TaskData:  taskData,
		Timestamp: time.Now(),
	}
	data, err := json.Marshal(entry)
	if err != nil {
		w.logger.Error("failed to marshal DLQ entry", "task_id", task.ID, "error", err)
		return
	}
	subj := distributed.DLQSubject(task.QueryID, task.ID)
	if err := w.nc.Publish(subj, data); err != nil {
		w.logger.Error("failed to publish to DLQ", "task_id", task.ID, "error", err)
	}
}

// statsCache holds the slow-to-collect process statistics that the
// heartbeat reports. A separate goroutine refreshes it on a coarser
// cadence so the hot heartbeat path never has to call runtime.ReadMemStats
// (which does a stop-the-world pause) or walk the spill directory while
// the worker is in heavy compute. Under SF10/SF100 with GOGC=off, in-line
// ReadMemStats can stall for minutes while back-to-back GCs run; coord
// then reaps the worker as stale even though it's alive and progressing.
type statsCache struct {
	mu            sync.RWMutex
	allocBytes    int64
	sysBytes      int64
	mallocs       uint64
	rss           int64
	numGoroutines int
	spillBytes    int64
	// GC pressure signals sampled alongside the existing fields. Used by the
	// stats logger so worker logs surface periods where the GC is taking
	// significant CPU — the SF100 Q17 hang investigation needed this signal
	// to confirm whether 90s heartbeat gaps were real GC stalls or NATS-side.
	numGC        uint32
	pauseTotalNs uint64
	// heapInuse is the in-use heap-span figure (Phase 4) used for the
	// accounting-drift and mmap-RSS gauges. Distinct from allocBytes (ms.Alloc,
	// which sawtooths with the GC cycle and feeds MemoryUsed/alloc_mb).
	heapInuse int64
}

func (s *statsCache) refresh(spillDir string) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms) // STW; only this goroutine pays the cost
	rss := distributed.ProcessRSS()
	ng := distributed.NumGoroutines()
	spill := distributed.DirDiskUsage(spillDir)
	s.mu.Lock()
	s.allocBytes = int64(ms.Alloc)
	s.sysBytes = int64(ms.Sys)
	s.mallocs = ms.Mallocs
	s.rss = rss
	s.numGoroutines = ng
	s.spillBytes = spill
	s.numGC = ms.NumGC
	s.pauseTotalNs = ms.PauseTotalNs
	s.heapInuse = int64(ms.HeapInuse)
	s.mu.Unlock()
}

func (s *statsCache) snapshot() (alloc, sys int64, mallocs uint64, rss int64, ng int, spill int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.allocBytes, s.sysBytes, s.mallocs, s.rss, s.numGoroutines, s.spillBytes
}

func (w *Worker) statsRefreshLoop(ctx context.Context, cache *statsCache) {
	// Initial snapshot so the first heartbeat after startup carries real
	// values rather than zeros.
	cache.refresh(w.config.SpillDir)
	var prevGC uint32
	var prevPauseNs uint64
	var lastDecodedStats scan.DecodedChunkCacheStats
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cache.refresh(w.config.SpillDir)
			// Surface GC pressure deltas in the worker log so the next
			// SF100 Q17-class hang can be diagnosed without instrumenting
			// the wire format. Logged every 30s alongside refresh.
			cache.mu.RLock()
			alloc, rss := cache.allocBytes, cache.rss
			heapInuse := cache.heapInuse
			ng := cache.numGoroutines
			gcDelta := cache.numGC - prevGC
			pauseDeltaNs := cache.pauseTotalNs - prevPauseNs
			prevGC = cache.numGC
			prevPauseNs = cache.pauseTotalNs
			cache.mu.RUnlock()

			// Phase 4 (observability only — drives no spill/relief decision):
			// accounting drift = HeapInuse − (operator owned + reservoir actual),
			// the unaccounted Go-heap residual; mmap RSS = RSS − HeapInuse, the
			// non-heap resident working set (parquet/shuffle page cache) Phase 5
			// will MADV-relieve.
			driftMB, driftPct, mmapMB := computeStatsGauges(heapInuse, rss, w.executor.HeapDrift(heapInuse))

			statsArgs := []any{
				"alloc_mb", alloc / 1024 / 1024,
				"rss_mb", rss / 1024 / 1024,
				"heap_inuse_mb", heapInuse / (1 << 20),
				"mmap_rss_mb", mmapMB,
				"accounting_drift_mb", driftMB,
				"accounting_drift_pct", int64(driftPct * 100),
				"goroutines", ng,
				"gc_delta", gcDelta,
				"gc_pause_delta_ms", pauseDeltaNs / 1_000_000,
			}
			// CPU-token admission counters (cpu_tokens.go), same field names
			// as logFinalScanStats()'s "cpu token admission stats (final)"
			// line. That line only fires from Stop()/Drain, so a benchmark
			// harness that captures worker journals before drain (as the
			// 2026-08-22 SF100 window 2 run did) never observes it — the
			// counters built to verify the admission change went uncaptured.
			// Riding the existing 30s "worker stats" tick means every run
			// gets at least one sample regardless of drain timing.
			if cap, reserve, admits, bypasses, holdbacks := w.executor.CPUTokenAdmissionStats(); cap > 0 {
				statsArgs = append(statsArgs,
					"capacity", cap, "decode_reserve", reserve,
					"decode_admits", admits, "decode_bypasses", bypasses,
					"decode_holdbacks", holdbacks)
			}
			// Scan row-group backing reuse — same reason the decode-admission
			// counters ride this tick rather than only the drain line.
			if hits, misses, claimed := w.executor.ScanBackingStats(); hits+misses+claimed > 0 {
				statsArgs = append(statsArgs,
					"backing_hits", hits, "backing_misses", misses,
					"backing_claimed", claimed)
			}
			w.logger.Info("worker stats", statsArgs...)

			// Decoded-chunk cache pressure yield (doc §9.3): while either
			// pressure channel is active, shed the cache to half its cap.
			// The 2026-08-12 re-pair showed the failure mode this prevents:
			// resident cache heap raised HeapAlloc and displaced page cache,
			// the backpressure gauge + refault sensor fired 39-52x/worker
			// (vs 1-4 control), and decode-ahead collapsed while the cache
			// held its 6 GiB — the cheapest bytes in the process must yield
			// FIRST. Evicted entries re-ghost, so the hot set re-admits
			// through the frequency gate when pressure clears.
			// RAW heap gauge on purpose: the adjusted gauge discounts the
			// cache's own bytes, so residency-driven pressure only shows
			// here — and shedding is exactly this valve's job.
			if dc := w.executor.decodedCache; dc != nil {
				if rawHeapPressureActive() || pageCachePressureActive() {
					if freed := dc.ShedUnderPressure(dc.CapBytes() / 2); freed > 0 {
						w.logger.Warn("decoded-rowgroup cache pressure shed",
							"freed_mb", freed/(1<<20),
							"low_water_mb", dc.CapBytes()/2/(1<<20))
					}
				}
			}

			// Decoded-chunk cache engagement markers (change-only, the
			// base-table cache stats convention).
			if dc := w.executor.decodedCache; dc != nil {
				if st := dc.Stats(); st != lastDecodedStats {
					lastDecodedStats = st
					w.logger.Info("decoded-rowgroup cache stats",
						"hits", st.Hits, "misses", st.Misses,
						"hit_mb", st.HitBytes/(1<<20),
						"admitted", st.Admitted, "ghosts", st.GhostRegistered,
						"evictions", st.Evictions, "relief_mb", st.ReliefBytes/(1<<20),
						"rejected_large", st.RejectedTooLarge, "clone_skips", st.CloneSkips,
						"freq_rejected", st.FreqRejected, "pressure_paused", st.PressurePaused,
						"size_mb", st.SizeBytes/(1<<20), "cap_mb", st.CapBytes/(1<<20),
						"entries", st.Entries)
				}
			}

			// Phase-5 mmap relief (dormant unless --mmap-relief): when TOTAL
			// process RSS exceeds the configured ceiling, MADV_DONTNEED the
			// coldest mappings to bring RSS back to the ceiling. Only cold mmap
			// page cache is reclaimable, so we target (RSS − ceiling) bytes of it.
			//
			// The trigger is RSS-vs-ceiling, NOT heap pressure: mmap'd page cache
			// is not Go heap, so HeapAlloc/GOMEMLIMIT stays low even at multi-GB
			// mmap — gating on HeapPressureExceeded() meant relief never fired
			// (SF100 Run 2, 2026-06-01: worker hit 9.4 GB mmap_rss > threshold but
			// relief_events=0 because Go heap was nowhere near GOMEMLIMIT). RSS is
			// what counts toward the cgroup memory.max / OOM, so it is the right
			// pressure signal. The ceiling is deploy-tuned per worker envelope,
			// set below memory.max so relief has headroom to act.
			if mmapReliefEnabled.Load() {
				ceiling := mmapReliefThresholdBytes.Load()
				if ceiling > 0 && rss > ceiling {
					if freed := relieveMmap(rss - ceiling); freed > 0 {
						w.logger.Warn("mmap relief",
							"freed_mb", freed/(1<<20),
							"rss_mb", rss/(1<<20),
							"mmap_rss_mb", mmapMB,
							"ceiling_mb", ceiling/(1<<20))
					}
				}
			}

			// Drift WARN is greppable, not pageable (memo §3/C16). Critical at
			// >50%, high at >20%. Negative drift (sample skew) never trips these.
			// Absolute floor: an idle process reports 0 owned against the
			// runtime's ~7MB baseline heap — 100% "drift" by ratio, zero by
			// meaning. The backstop hunts multi-GB under-reporting; below
			// 256MB absolute the ratio is just startup noise.
			const driftAbsFloor = 256
			if driftMB < driftAbsFloor {
				// below the floor: never warn
			} else if driftPct > 0.50 {
				w.logger.Warn("accounting drift critical",
					"accounting_drift_mb", driftMB,
					"accounting_drift_pct", int64(driftPct*100),
					"heap_inuse_mb", heapInuse/(1<<20))
			} else if driftPct > 0.20 {
				w.logger.Warn("accounting drift high",
					"accounting_drift_mb", driftMB,
					"accounting_drift_pct", int64(driftPct*100))
			}
		}
	}
}

// computeStatsGauges derives the Phase-4 log gauges from a stats sample.
// driftBytes is HeapInuse − accounted (from SpillManager.HeapDrift, supplied by
// the caller so this stays a pure, unit-testable function). driftPct is the
// raw fraction (caller logs int percent and uses the float for thresholds);
// mmapMB = max(0, RSS − HeapInuse) floored to MB.
func computeStatsGauges(heapInuse, rss, driftBytes int64) (driftMB int64, driftPct float64, mmapMB int64) {
	driftMB = driftBytes / (1 << 20)
	if heapInuse > 0 {
		driftPct = float64(driftBytes) / float64(heapInuse)
	}
	mmap := rss - heapInuse
	if mmap < 0 {
		mmap = 0
	}
	mmapMB = mmap / (1 << 20)
	return driftMB, driftPct, mmapMB
}

func (w *Worker) heartbeatLoop(ctx context.Context, sem chan struct{}) {
	cache := &statsCache{}
	w.bgWG.Add(1)
	go func() {
		defer w.bgWG.Done()
		w.statsRefreshLoop(ctx, cache)
	}()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	tickCounter := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCounter++

			// Read cached stats — never blocks on STW or filesystem walk,
			// so the hot heartbeat path keeps firing on its 10s cadence
			// even while the stats refresher is paused inside ReadMemStats
			// or the spill walker. Coord sees Timestamp tick forward and
			// keeps the worker marked alive.
			alloc, sys, mallocs, rss, ng, spill := cache.snapshot()

			// Snapshot active task IDs for progress reporting.
			w.activeTasksMu.RLock()
			taskIDs := make([]string, 0, len(w.activeTasks))
			for id := range w.activeTasks {
				taskIDs = append(taskIDs, id)
			}
			w.activeTasksMu.RUnlock()

			poolUsed, poolBudget := w.executor.SharedPoolStats()
			hb := distributed.WorkerHeartbeat{
				WorkerID:      w.config.WorkerID,
				ClusterID:     w.config.ClusterID,
				MaxConcurrent: w.config.MaxConcurrent,
				ActiveTasks:   len(sem),
				ActiveTaskIDs: taskIDs,
				MemoryUsed:    alloc,
				MemoryTotal:   sys,
				PoolUsed:      poolUsed,
				PoolBudget:    poolBudget,
				RSS:           rss,
				NumGoroutines: ng,
				Mallocs:       mallocs,
				SpillDiskUsed: spill,
				Draining:      w.Draining(),
				PeerAddr:      w.peerAdvertiseAddr(),
				Timestamp:     time.Now(),
			}

			data, err := distributed.Marshal(hb)
			if err != nil {
				continue
			}

			// Heartbeat uses the control-plane connection when set; the
			// dedicated connection isolates the publish path from
			// data-plane buffer pressure (gather chunks, large task
			// results) that previously left coord blind to a still-alive
			// worker.
			hbConn := w.controlNC
			if hbConn == nil {
				hbConn = w.nc
			}
			hbConn.Publish(distributed.SubjectHeartbeat, data)

			// Reap old cancellation entries every ~60s (6 heartbeat ticks)
			if tickCounter%6 == 0 {
				w.reapCancelled(10 * time.Minute)
			}
		}
	}
}

// peerAdvertiseAddr returns the peer-exchange address to carry in
// heartbeats, or "" when this worker doesn't serve peer fetches.
func (w *Worker) peerAdvertiseAddr() string {
	if w.peerServer == nil {
		return ""
	}
	return w.peerServer.AdvertiseAddr()
}

// PeerExchangeAddr exposes the advertised peer-exchange address ("" when
// peer serving is disabled or the listener isn't bound yet). Tests use it
// to bootstrap coordinator heartbeats ahead of the first real one.
func (w *Worker) PeerExchangeAddr() string {
	return w.peerAdvertiseAddr()
}

// PeerFetchStats returns the streaming-exchange read-tier counters: inputs
// served via peer fetch, and hinted fetches that fell through to S3.
func (w *Worker) PeerFetchStats() (hits, fallthroughs int64) {
	return w.executor.PeerFetchHits(), w.executor.PeerFetchFallthroughs()
}

// UploadStats returns the Phase-B background-upload counters: files landed,
// files cancelled by query completion, files abandoned after retries.
func (w *Worker) UploadStats() (completed, cancelled, failed int64) {
	return w.executor.uploads.UploadStats()
}

// ShuffleStreamStats returns the streaming-shuffle-read counters:
// streaming opens, staged fallbacks, batches skipped by fallbacks.
func (w *Worker) ShuffleStreamStats() (reads, fallbacks, skipResumes int64) {
	return w.executor.ShuffleStreamStats()
}

// reapCancelled removes cancellation entries older than maxAge.
func (w *Worker) reapCancelled(maxAge time.Duration) {
	w.cancelledMu.Lock()
	defer w.cancelledMu.Unlock()

	cutoff := time.Now().Add(-maxAge)
	for id, cancelledAt := range w.cancelled {
		if cancelledAt.Before(cutoff) {
			delete(w.cancelled, id)
		}
	}
}

// WorkerProfile is the JSON envelope for profile data sent over NATS.
type WorkerProfile struct {
	WorkerID  string `json:"worker_id"`
	CPU       []byte `json:"cpu,omitempty"`       // pprof CPU profile (gzip-compressed)
	Heap      []byte `json:"heap,omitempty"`      // pprof heap profile (gzip-compressed)
	Block     []byte `json:"block,omitempty"`     // pprof block profile; empty unless WADJET_BLOCK_PROFILE_RATE set
	Mutex     []byte `json:"mutex,omitempty"`     // pprof mutex profile; empty unless WADJET_MUTEX_PROFILE_FRACTION set
	Goroutine []byte `json:"goroutine,omitempty"` // pprof goroutine profile; always present — no runtime sampler required
}

// handleProfileStart begins CPU profiling to an in-memory buffer.
func (w *Worker) handleProfileStart(msg *nats.Msg) {
	w.profMu.Lock()
	defer w.profMu.Unlock()

	if w.profBuf != nil {
		// Already profiling — stop the old one first
		pprof.StopCPUProfile()
	}

	w.profBuf = &bytes.Buffer{}
	if err := pprof.StartCPUProfile(w.profBuf); err != nil {
		w.logger.Error("failed to start CPU profile", "error", err)
		w.profBuf = nil
		msg.Respond([]byte("error: " + err.Error()))
		return
	}
	w.logger.Info("CPU profiling started")
	msg.Respond([]byte("ok"))
}

// handleProfileCollect stops CPU profiling, collects heap/block/mutex/
// goroutine snapshots, and responds with the full envelope as JSON.
func (w *Worker) handleProfileCollect(msg *nats.Msg) {
	resp := w.collectProfileEnvelope()
	data, err := json.Marshal(resp)
	if err != nil {
		msg.Respond([]byte("error: " + err.Error()))
		return
	}
	msg.Respond(data)
}

// collectProfileEnvelope stops any in-flight CPU profile and snapshots
// heap, block, mutex, and goroutine profiles into a WorkerProfile envelope.
func (w *Worker) collectProfileEnvelope() WorkerProfile {
	w.profMu.Lock()
	defer w.profMu.Unlock()

	var cpuData []byte
	if w.profBuf != nil {
		pprof.StopCPUProfile()
		cpuData = w.profBuf.Bytes()
		w.profBuf = nil
		w.logger.Info("CPU profiling stopped", "bytes", len(cpuData))
	}

	// Heap snapshot
	runtime.GC()
	var heapBuf bytes.Buffer
	pprof.WriteHeapProfile(&heapBuf)

	// Block/mutex profiles carry records only when the env-gated samplers
	// (WADJET_BLOCK_PROFILE_RATE / WADJET_MUTEX_PROFILE_FRACTION) are on;
	// the Count gate keeps the envelope free of empty profiles otherwise.
	var blockBuf, mutexBuf bytes.Buffer
	if p := pprof.Lookup("block"); p != nil && p.Count() > 0 {
		p.WriteTo(&blockBuf, 0)
	}
	if p := pprof.Lookup("mutex"); p != nil && p.Count() > 0 {
		p.WriteTo(&mutexBuf, 0)
	}

	// Goroutine snapshot: unlike block/mutex, this needs no runtime
	// sampler to be enabled first — the scheduler always knows every live
	// goroutine's stack, so it's captured unconditionally. This is the
	// wait-side complement to block/mutex: block/mutex says WHERE
	// contention accumulated over the run, goroutine says WHO is
	// currently parked and on what, at the moment of collection.
	var goroutineBuf bytes.Buffer
	if p := pprof.Lookup("goroutine"); p != nil {
		p.WriteTo(&goroutineBuf, 0)
	}

	return WorkerProfile{
		WorkerID:  w.config.WorkerID,
		CPU:       cpuData,
		Heap:      heapBuf.Bytes(),
		Block:     blockBuf.Bytes(),
		Mutex:     mutexBuf.Bytes(),
		Goroutine: goroutineBuf.Bytes(),
	}
}

// taskStatementContext carries the task's statement clock (#1566): the
// instant its coordinator stamped (Task.StatementTime), so now() /
// CURRENT_TIMESTAMP / CURRENT_DATE answer one value on every task of the
// statement and a worker never reads its own clock for them. A task with no
// stamp — from a coordinator that predates the field — falls back to the
// task's own start: one value for the task, as before the field it was one
// per evaluation.
func taskStatementContext(ctx context.Context, task distributed.Task) context.Context {
	if task.StatementTime == 0 {
		return expr.StartStatement(ctx)
	}
	return expr.ContextWithStatementClock(ctx, time.Unix(0, task.StatementTime).UTC())
}
