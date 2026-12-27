// SPDX-License-Identifier: AGPL-3.0-only

package coordinator

// #1716. Contained: executions of a task own the names they write, so no
// statement mixes two of them (the E2E tests here; the worker-side tiers are in
// internal/worker/attempt_consistency_test.go). STILL OPEN: the coordinator
// cannot tell which execution it accepted, and notification bookkeeping runs
// before acceptance. Those are pinned: aiKnownDefect requires the CORRECT
// property to fail while the issue is open and fails the test once it passes,
// so the permanent fix has to delete the pin.

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/derekmwright/wadjet/internal/distributed"
	"github.com/derekmwright/wadjet/internal/engine/expr"
	"github.com/derekmwright/wadjet/internal/oracle"
	"github.com/derekmwright/wadjet/internal/worker"
)

const aiIssue = "#1716"

// aiKnownDefect is the pin: err is the correct oracle's verdict.
func aiKnownDefect(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s no longer reproduces here: the correct oracle passes. Delete this pin and assert the verdict directly", aiIssue)
		return
	}
	t.Logf("known defect %s: %v", aiIssue, err)
}

// aiResult is a success notification as worker workerID would send it. It
// cannot say which attempt produced it: ResultNotification has no such field.
func aiResult(workerID string) distributed.ResultNotification {
	return distributed.ResultNotification{
		TaskID: "a", WorkerID: workerID, Success: true,
		ResultFiles: []string{"queries/q-ai/s/partition=0000/a.wshf"},
	}
}

// TestAttemptIdentity_LateFirstAttempt_KnownDefect: attempt 1 (worker w1)
// is presumed dead, attempt 2 is dispatched, then attempt 1 succeeds first.
// The retrier reports the surviving attempt as st.attempts, the latest
// DISPATCHED, not the producer's.
func TestAttemptIdentity_LateFirstAttempt_KnownDefect(t *testing.T) {
	rep := &collectingRepublisher{}
	tr := newTaskRetrier(retryTestTasks(1), true, rep.republish, slog.Default(), "s", nil)
	type accepted struct {
		attempt int
		worker  string
	}
	var got []accepted
	tr.onSuccess = func(_ string, attempt int, _ []string, workerID string, _ bool, _ []int64) {
		got = append(got, accepted{attempt, workerID})
	}
	if re, _ := tr.RetryStuck([]string{"a"}); len(re) != 1 {
		t.Fatalf("construction: RetryStuck re-dispatched %v", re)
	}
	if d := waitRepublished(t, rep, 1); d[0].Attempt != 2 {
		t.Fatalf("construction: re-dispatched attempt %d, want 2", d[0].Attempt)
	}
	tr.Observe(aiResult("w1")) // attempt 1's own result
	tr.Observe(aiResult("w2")) // attempt 2's, now a duplicate
	if len(got) != 1 || got[0].worker != "w1" {
		t.Fatalf("acceptance: %+v, want exactly one, from w1", got)
	}
	var verdict error
	if got[0].attempt != 1 {
		verdict = fmt.Errorf("accepted output of worker w1 (attempt 1) is reported as attempt %d", got[0].attempt)
	}
	aiKnownDefect(t, verdict)
}

// TestAttemptIdentity_EagerManifest_KnownDefect: the same order through
// the real eager publisher, feed replay and NATS subject.
func TestAttemptIdentity_EagerManifest_KnownDefect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := newRDCluster(t, ctx, 0)
	cl.coord.config.EagerDispatch, cl.coord.config.StreamingExchange = true, true
	feed := newEagerFeed()
	feed.dispatch("q-ai", "s", []string{"a"}, 1, 1)
	feed.activate()
	sub, err := cl.nc.SubscribeSync(distributed.EagerManifestSubject("q-ai", "s"))
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.nc.Flush(); err != nil {
		t.Fatal(err)
	}
	rep := &collectingRepublisher{}
	tr := newTaskRetrier(retryTestTasks(1), true, rep.republish, slog.Default(), "s", nil)
	if tr.onSuccess = cl.coord.eagerManifestPublisher("q-ai", "s", feed); tr.onSuccess == nil {
		t.Fatal("construction: eager publisher disabled")
	}
	tr.RetryStuck([]string{"a"})
	waitRepublished(t, rep, 1)
	tr.Observe(aiResult("w1"))
	tr.Observe(aiResult("w2"))
	msg, err := sub.NextMsgWithContext(ctx)
	if err != nil {
		t.Fatalf("no manifest: %v", err)
	}
	var m distributed.ProducerTaskManifest
	if err := distributed.Unmarshal(msg.Data, &m); err != nil {
		t.Fatal(err)
	}
	if n := len(feed.replaySnapshot()); n != 1 {
		t.Fatalf("replay holds %d manifests, want 1: the second execution is never announced", n)
	}
	if m.WorkerID != "w1" {
		t.Fatalf("construction: manifest names %s", m.WorkerID)
	}
	var verdict error
	if m.Attempt != 1 {
		verdict = fmt.Errorf("manifest pairs worker w1's bytes (attempt 1) with attempt %d", m.Attempt)
	}
	aiKnownDefect(t, verdict)
}

// TestAttemptIdentity_PeerLocation_KnownDefect: notification bookkeeping
// runs before acceptance, so a REJECTED duplicate that names the same file still
// becomes its recorded location. Workers no longer send such a pair; the
// bookkeeping order is what is pinned. The order is the subscribers': noteTaskResult, Observe.
func TestAttemptIdentity_PeerLocation_KnownDefect(t *testing.T) {
	c := newEagerTestCoordinator(true)
	tr := newTaskRetrier(retryTestTasks(2), true, func(distributed.Task) {}, slog.Default(), "s", nil)
	deliver := func(r distributed.ResultNotification) { c.noteTaskResult(r); tr.Observe(r) }
	deliver(aiResult("w1")) // accepted; task b still keeps the stage subscribed
	key := aiResult("w1").ResultFiles[0]
	if got := c.peerFiles.Lookup(key); got != "w1" {
		t.Fatalf("construction: location %q after acceptance", got)
	}
	deliver(aiResult("w2")) // duplicate, ignored by the retrier
	var verdict error
	if got := c.peerFiles.Lookup(key); got != "w1" {
		verdict = fmt.Errorf("consumers are sent to %q for a file whose accepted producer is w1", got)
	}
	aiKnownDefect(t, verdict)
}

// ---------------------------------------------------------------------------
// End to end: SQL, real workers, real JetStream, the real RetryStuck
// ---------------------------------------------------------------------------

// aiJoin: every row of tp (t1's rows in ONE file, so its scan is one task on
// every run) draws a key in 1..2000 and joins the one t1 row with
// that k (d.g is k % 7). Whatever the draws, EVERY valid execution returns each
// a.k in 1..2000 exactly once, so the oracle needs no reference engine.
const aiJoin = `SELECT a.k, a.r, d.g FROM (SELECT k, %s AS r FROM tp) a JOIN t1 d ON a.r = d.k`

// aiShift is what makes ai_exec_key non-repeatable, and reproducibly so: the
// controller moves it exactly once, between the producer's two executions.
var aiShift atomic.Int64

// aiRegisterKey registers ai_exec_key(k), a bijection of 1..2000 for each
// value of aiShift, for one test. A function an embedding program registers
// from Go is volatile to the planner (expr.IsVolatileFunction).
func aiRegisterKey(t *testing.T) {
	aiShift.Store(0)
	expr.DefaultRegistry.RegisterUDF("ai_exec_key", func(args []any) any {
		k, ok := args[0].(int64)
		if !ok {
			return nil
		}
		return (k*7+aiShift.Load())%2000 + 1
	}, expr.RetInt64)
	t.Cleanup(func() { expr.DefaultRegistry.Unregister("ai_exec_key") })
}

// aiEagerJoin reaches the eager path: the volatile key is computed and
// materialized by a union stage, and the eager-fed producer is the standalone
// repartition ABOVE it. That task re-reads durable bytes, so its own routing
// is deterministic. Eager edges accept only such repartitions and
// hash-partitioned compute outputs (eagerFeedableDep), and no shape tried
// here put a volatile routing key directly on an eager edge.
const aiEagerJoin = `SELECT a.k, a.r, d.g FROM (SELECT k, %s AS r FROM tp UNION ALL SELECT k, g FROM tp WHERE k < 0) a JOIN t1 d ON a.r = d.k`

const (
	aiExecKey   = `ai_exec_key(k)`
	aiRandomKey = `CAST(floor(random()*2000) AS BIGINT) + 1`
	aiDetKey    = `(k * 7) %% 2000 + 1`
)

// aiCtl orders two executions of one producer task P around two groups of
// consumers. first=1: attempt 1 is accepted late and attempt 2 overwrites it;
// first=2: attempt 2 is accepted and presumed-dead attempt 1 finishes late.
//
//	accepted execution done → consumer C1 done → other execution done → rest
type aiCtl struct {
	t         *testing.T
	coord     *Coordinator
	acceptOne bool

	mu       sync.Mutex
	producer string
	stage    string
	entries  int
	finished int
	c1       string
	held     int
	attempts []int // Task.Attempt of each delivery of P

	bothOut, c1Done, otherDone, stop, firstDone chan struct{}
	once                                        [5]sync.Once
	eager                                       bool
	redeliver                                   bool
	buildHeld                                   string
}

func newAICtl(t *testing.T, coord *Coordinator, acceptOne bool) *aiCtl {
	return &aiCtl{t: t, coord: coord, acceptOne: acceptOne,
		bothOut: make(chan struct{}), c1Done: make(chan struct{}), otherDone: make(chan struct{}), stop: make(chan struct{}), firstDone: make(chan struct{})}
}

func (c *aiCtl) close(i int, ch chan struct{}) { c.once[i].Do(func() { close(ch) }) }

func (c *aiCtl) hold(ch chan struct{}, inProgress func()) {
	tk := time.NewTicker(500 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-ch:
			return
		case <-c.stop:
			return
		case <-tk.C:
			inProgress()
		}
	}
}

// aiIsProducer: the task that scans tp, computes r and shuffles on it, or the
// eager shape's one repartition task.
func aiIsProducer(task *distributed.Task) bool {
	if task.Type == distributed.TaskTypeShuffle && len(task.ShuffleKeys) == 1 && task.ShuffleKeys[0] == "a.r" {
		return true
	}
	if len(task.Operators) == 0 || !slices.Contains(task.Operators[0].InputFiles, "tables/tp/chunk_0000.parquet") {
		return false
	}
	for _, op := range task.Operators {
		if op.Type == distributed.OpExchangeSender && len(op.ShuffleKeys) == 1 && op.ShuffleKeys[0] == "r" {
			return true
		}
	}
	return false
}

func (c *aiCtl) onDelivery(task *distributed.Task, _ uint64, _ string, inProgress func()) {
	c.mu.Lock()
	switch {
	case aiIsProducer(task) && (c.producer == "" || c.producer == task.ID):
		c.producer, c.stage = task.ID, task.StageID
		c.entries++
		n := c.entries
		c.attempts = append(c.attempts, task.Attempt)
		c.mu.Unlock()
		switch n {
		case 1:
			// The worker goes silent: the coordinator's own stuck-task sweep
			// re-dispatches P. (The liveness entry is backdated rather than
			// waiting out the two-minute threshold.)
			if c.redeliver {
				// No retry at all: the delivery is held unacked, without
				// InProgress, until JetStream redelivers it at AckWait.
				inProgress = func() {}
			} else {
				c.coord.workers.Liveness.Update([]string{task.ID}, time.Now().Add(-2*stuckTaskThreshold))
			}
			if c.acceptOne {
				c.hold(c.bothOut, inProgress) // attempt 2 is out before 1 finishes
			} else {
				c.hold(c.c1Done, inProgress)
			}
		case 2:
			c.close(0, c.bothOut)
			if c.acceptOne {
				c.hold(c.c1Done, inProgress)
			}
		default: // a redelivery after an unanswered result: never a third writer
			c.hold(c.stop, inProgress)
		}
	case c.eager && c.buildHeld == "" && task.Type == distributed.TaskTypeShuffle:
		// Eager only. The consumer selects between a dependency's done and
		// its feed's dispatched channel; with both ready Go picks at random.
		// One build-side producer stays open until P has finished once, so
		// done cannot be ready and the edge always clears early.
		c.buildHeld = task.ID
		c.mu.Unlock()
		c.hold(c.firstDone, inProgress)
	case strings.HasPrefix(task.StageID, "join-"):
		// C1 is the consumer of partition 0, the first the stage publishes.
		if c.c1 == "" && aiReadsPartitionZero(task) {
			c.c1 = task.ID
			c.mu.Unlock()
			return
		}
		c.held++
		c.mu.Unlock()
		c.hold(c.otherDone, inProgress)
	default:
		c.mu.Unlock()
	}
}

func aiReadsPartitionZero(task *distributed.Task) bool {
	for _, in := range task.EagerInputs {
		return in.PartitionStart == 0
	}
	for _, files := range task.Inputs {
		for _, f := range files {
			if strings.Contains(f, "partition=0000/") {
				return true
			}
		}
	}
	return false
}

// onResult runs after an execution has written its outputs.
func (c *aiCtl) onResult(task distributed.Task, try int) error {
	if try > 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch task.ID {
	case c.producer:
		c.close(4, c.firstDone)
		if c.finished++; c.finished == 2 {
			c.close(2, c.otherDone)
		}
	case c.c1:
		// The accepted execution is done; only the second one evaluates the
		// key from here on.
		aiShift.Store(3)
		c.close(1, c.c1Done)
	}
	return nil
}

// aiVerdict is the correct oracle: published columns, values, the exact id
// multiset and, for an ORDER BY a.r statement, the row sequence.
func aiVerdict(res *oracle.Result, ordered bool) error {
	if !slices.Equal(res.Columns, []string{"k", "r", "g"}) {
		return fmt.Errorf("columns %v, want [k r g]", res.Columns)
	}
	seen := map[int64]int{}
	last := int64(0)
	for i, r := range res.Rows {
		id, key, g := r["k"].(int64), r["r"].(int64), r["g"].(int64)
		if ordered && key < last {
			return fmt.Errorf("row %d: r=%d after %d under ORDER BY a.r", i, key, last)
		}
		last = key
		if g != key%7 {
			return fmt.Errorf("row k=%d r=%d carries g=%d, want %d", id, key, g, key%7)
		}
		seen[id]++
	}
	var lost, dup []int64
	for id := int64(1); id <= 2000; id++ {
		if seen[id] == 0 {
			lost = append(lost, id)
		} else if seen[id] > 1 {
			dup = append(dup, id)
		}
	}
	if len(lost)+len(dup) == 0 {
		return nil
	}
	return fmt.Errorf("statement SUCCEEDED with %d rows of 2000; ids LOST (%d) %v; ids DUPLICATED (%d) %v", len(res.Rows), len(lost), lost, len(dup), dup)
}

type aiRun struct {
	key       string
	eager     bool
	redeliver bool
	acceptOne bool
	interfere bool
	ordered   bool
	// redeliver: the second execution is a JetStream redelivery, not a retry.
	// workers: 1 makes the answer reproducible. With more, a consumer placed
	// on a worker that ran an execution reads that worker's own cached copy,
	// so placement decides which version it sees.
	workers int
}

func aiExecute(t *testing.T, r aiRun) (*oracle.Result, *aiCtl, []distributed.ProducerTaskManifest) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cl := newRDCluster(t, ctx, r.workers)
	rdWriteTable(t, ctx, cl.coord.catalog, cl.store, "tp", 2000, 1)
	coord := New(Config{ResultBucket: "test", BroadcastBytesOverride: 1, StreamingExchange: r.eager, EagerDispatch: r.eager},
		cl.coord.catalog, cl.nc, cl.js, cl.logger)
	for i := 0; i < 3; i++ {
		coord.workers.record(distributed.WorkerHeartbeat{WorkerID: fmt.Sprintf("fake-%d", i), Timestamp: time.Now()})
	}
	var mu sync.Mutex
	var manifests []distributed.ProducerTaskManifest
	sub, err := cl.nc.Subscribe(distributed.SubjectEagerManifest+".>", func(m *nats.Msg) {
		var pm distributed.ProducerTaskManifest
		if distributed.Unmarshal(m.Data, &pm) == nil {
			mu.Lock()
			manifests = append(manifests, pm)
			mu.Unlock()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	c := newAICtl(t, coord, r.acceptOne)
	c.eager, c.redeliver = r.eager, r.redeliver
	if r.redeliver {
		rdShortenAckWait(t, ctx, cl.js, 3*time.Second)
	}
	var joins atomic.Int64
	if !r.interfere {
		worker.SetTaskDeliveryHookForTest(func(task *distributed.Task, _ uint64, _ string, _ func()) {
			if strings.HasPrefix(task.StageID, "join-") {
				joins.Add(1)
			}
		})
		t.Cleanup(func() { worker.SetTaskDeliveryHookForTest(nil) })
	}
	if r.interfere {
		worker.SetTaskDeliveryHookForTest(c.onDelivery)
		worker.SetResultPublishHookForTest(c.onResult)
		t.Cleanup(func() {
			c.close(3, c.stop)
			worker.SetTaskDeliveryHookForTest(nil)
			worker.SetResultPublishHookForTest(nil)
		})
	}
	sql := aiJoin
	if r.eager {
		sql = aiEagerJoin
		// Millisecond producers would keep the barrier (TestEagerTailGate).
		defer func(v float64) { eagerMinTailSeconds = v }(eagerMinTailSeconds)
		eagerMinTailSeconds = 0
	}
	if r.ordered {
		sql += " ORDER BY a.r"
	}
	aiRegisterKey(t)
	edges := EagerEdgesPlanned.Load()
	res, err := tmdRunDAG(ctx, coord, fmt.Sprintf(sql, strings.ReplaceAll(r.key, "%%", "%")))
	if err != nil {
		t.Fatalf("statement refused: %v", err)
	}
	if !r.interfere && joins.Load() < 2 {
		t.Fatalf("construction: %d join tasks ran; the statement was not executed on the stage DAG", joins.Load())
	}
	if r.interfere {
		c.mu.Lock()
		defer c.mu.Unlock()
		second := 2
		if r.redeliver {
			second = 1 // a redelivery repeats the attempt number
		}
		if c.finished < 2 || c.held == 0 || len(c.attempts) < 2 || c.attempts[0] != 1 || c.attempts[1] != second {
			t.Fatalf("construction did not run: P finished %d times, attempts %v, %d consumers held", c.finished, c.attempts, c.held)
		}
	}
	if r.eager && r.interfere && EagerEdgesPlanned.Load() == edges {
		t.Fatal("construction: no eager edge engaged")
	}
	mu.Lock()
	defer mu.Unlock()
	return res, c, append([]distributed.ProducerTaskManifest(nil), manifests...)
}

// TestAttemptConsistencyE2E: SQL in, rows out. One stalled
// producer, a routing key that is not repeatable, and a second execution started
// by the coordinator's own stuck-task re-dispatch or, with no retry involved, by
// a JetStream redelivery. The ordering is forced by hooks and the ai_exec_key cases
// (one worker) lost and repeated the same 84 ids on every run before outputs were
// named by execution. The random() case shows a builtin reached it too.
func TestAttemptConsistencyE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("-short: stands clusters up and waits for the stuck-task sweep")
	}
	for _, tc := range []struct {
		name string
		aiRun
	}{
		{"attempt2_accepted_attempt1_overwrites", aiRun{key: aiExecKey, interfere: true, workers: 1}},
		{"attempt1_accepted_attempt2_overwrites_ordered", aiRun{key: aiExecKey, interfere: true, acceptOne: true, ordered: true, workers: 1}},
		{"jetstream_redelivery", aiRun{key: aiExecKey, interfere: true, redeliver: true, workers: 1}},
		{"builtin_random", aiRun{key: aiRandomKey, interfere: true, workers: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, _, _ := aiExecute(t, tc.aiRun)
			if err := aiVerdict(res, tc.ordered); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestAttemptIdentityE2E_EagerManifest_KnownDefect: a real eager query in
// which attempt 1 finishes after attempt 2 was dispatched. The rows are right
// (this producer routes repeatably); the published identity is not.
func TestAttemptIdentityE2E_EagerManifest_KnownDefect(t *testing.T) {
	if testing.Short() {
		t.Skip("-short: stands a cluster up and waits for the stuck-task sweep")
	}
	res, c, ms := aiExecute(t, aiRun{key: aiRandomKey, interfere: true, eager: true, acceptOne: true, workers: 3})
	if err := aiVerdict(res, false); err != nil {
		t.Error(err)
	}
	n := 0
	var verdict error
	for _, m := range ms {
		if m.TaskID != c.producer {
			continue
		}
		n++
		if m.Attempt != 1 {
			verdict = fmt.Errorf("the manifest for %s says attempt %d; attempt 1 produced the accepted output", m.TaskID, m.Attempt)
		}
	}
	if n == 0 {
		t.Fatal("construction: no manifest for the producer was published")
	}
	aiKnownDefect(t, verdict)
}

// TestAttemptConsistencyE2E_Controls: one variable changed at a time.
func TestAttemptConsistencyE2E_Controls(t *testing.T) {
	if testing.Short() {
		t.Skip("-short: stands clusters up and waits for the stuck-task sweep")
	}
	for _, tc := range []struct {
		name string
		aiRun
	}{
		{"repeatable_key_same_interleaving", aiRun{key: aiDetKey, interfere: true, ordered: true, workers: 1}},
		{"repeatable_routing_same_interleaving_eager", aiRun{key: aiRandomKey, interfere: true, eager: true, workers: 3}},
		{"repeatable_key_jetstream_redelivery", aiRun{key: aiDetKey, interfere: true, redeliver: true, workers: 1}},
		{"non_repeatable_key_single_execution", aiRun{key: aiExecKey, ordered: true, workers: 1}},
		{"random_key_single_execution", aiRun{key: aiRandomKey, workers: 3}},
		{"random_key_single_execution_eager", aiRun{key: aiRandomKey, eager: true, workers: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, _, _ := aiExecute(t, tc.aiRun)
			if err := aiVerdict(res, tc.ordered); err != nil {
				t.Error(err)
			}
		})
	}
}
