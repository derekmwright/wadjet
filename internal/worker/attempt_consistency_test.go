// SPDX-License-Identifier: AGPL-3.0-only

package worker

// KNOWN DEFECT #1716: stage outputs are keyed by task, not by execution.
//
// One producer task runs twice. Both executions are individually valid: each
// sends every input row to exactly one partition. They differ in WHICH
// partition, as they may whenever the routing key is not repeatable (random(),
// an unordered ROW_NUMBER(), a parallel float sum, an external call). A
// consumer set can then read fragments of both.
//
// How the pins work. acVerdict is the CORRECT oracle and knows nothing about
// the defect: the exact multiset of stable input row ids, every value and the
// accepted notification's metadata, all from ONE execution. acKnownDefect
// requires that oracle to FAIL while the issue is open, and fails the test as
// soon as it passes, so the fix has to delete the pin. No wrong answer is
// recorded anywhere. A broken construction is a Fatal, never a pinned failure.
//
// Producers run through Executor.Execute and consumers through the tiered
// reader, so the pins turn whichever layer the fix lands in. Every step is an
// ordered call in one goroutine: nothing here depends on timing. The two
// executions differ through their input file, which stands in for the
// non-repeatable expression and keeps the bytes reproducible.

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/derekmwright/wadjet/internal/dataplane"
	"github.com/derekmwright/wadjet/internal/distributed"
	"github.com/derekmwright/wadjet/internal/engine/batch"
	"github.com/derekmwright/wadjet/internal/storage/objstore"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

const (
	acBucket = "scratch"
	acQuery  = "q-attempt"
	acRows   = 64
	acParts  = 4
	acToken  = "tok-attempt"
	acIssue  = "#1716"
)

// acKnownDefect is the pin: err is the correct oracle's verdict.
func acKnownDefect(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s no longer reproduces here: the correct oracle passes. Delete this pin and assert the verdict directly", acIssue)
		return
	}
	t.Logf("known defect %s: %v", acIssue, err)
}

// acKV is an in-memory result KV: the two calls the stage-output tiers make.
type acKV struct {
	jetstream.KeyValue
	m map[string][]byte
}

type acKVEntry struct {
	jetstream.KeyValueEntry
	v []byte
}

func (e acKVEntry) Value() []byte { return e.v }
func (k *acKV) Put(_ context.Context, key string, v []byte) (uint64, error) {
	k.m[key] = append([]byte(nil), v...)
	return 1, nil
}
func (k *acKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	if v, ok := k.m[key]; ok {
		return acKVEntry{v: v}, nil
	}
	return nil, jetstream.ErrKeyNotFound
}

// acExecution is one execution of the producer: input row id → the key it
// computed. Both functions below are total, so both executions are valid.
type acExecution func(id int64) int64

func acKeyA(id int64) int64 { return id }
func acKeyB(id int64) int64 { return id*7 + 3 }

func acBatch(ex acExecution) *batch.RecordBatch {
	schema := []parquet.Column{{Name: "id", Type: parquet.TypeInt64}, {Name: "key", Type: parquet.TypeInt64}}
	b := batch.NewRecordBatch(schema, acRows)
	for i := 0; i < acRows; i++ {
		id := int64(i + 1)
		b.Columns[0].Int64Data[i], b.Columns[1].Int64Data[i] = id, ex(id)
		b.Columns[0].Nulls.SetValid(i)
		b.Columns[1].Nulls.SetValid(i)
	}
	return b
}

func acWorker(t *testing.T, store objstore.Store, kv *acKV, localCache bool) *Executor {
	t.Helper()
	e := NewExecutor(store, NewLRUCache(1<<20), nil)
	e.SetMemoryBudget(0, t.TempDir())
	if kv != nil {
		e.resultKV = kv
	}
	if localCache {
		e.SetLocalStageCache(NewLocalStageCache(filepath.Join(t.TempDir(), "stage-cache")))
	}
	return e
}

// acAccepted is what a success notification tells the coordinator.
type acAccepted struct {
	files    []string
	partRows []int64
}

func acInputKey(name string) string { return "tables/ac/" + name + ".wshf" }

// acPutInput stores one execution's view of the producer's input.
func acPutInput(t *testing.T, store objstore.Store, name string, ex acExecution) {
	t.Helper()
	b := acBatch(ex)
	var buf bytes.Buffer
	sw := newShuffleWriter(&buf, b.Schema)
	if err := sw.writeHeader(); err != nil {
		t.Fatal(err)
	}
	if err := sw.writeChunk(b.Columns, nil, acRows); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	data[4] = byte(sw.numChunks)
	if _, err := store.Put(context.Background(), acBucket, acInputKey(name), bytes.NewReader(data), int64(len(data)), "application/octet-stream"); err != nil {
		t.Fatal(err)
	}
}

// acExecute runs one execution of the producer task through Executor.Execute.
func acExecute(t *testing.T, e *Executor, attempt int, routeBy string, ex acExecution) acAccepted {
	t.Helper()
	in := fmt.Sprintf("exec-%d-%s", attempt, routeBy)
	acPutInput(t, e.store, in, ex)
	sink := distributed.OpSpec{Type: distributed.OpUnpartitionedSink}
	if routeBy != "" {
		sink = distributed.OpSpec{Type: distributed.OpExchangeSender, ShuffleKeys: []string{routeBy}, NumPartitions: acParts}
	}
	res := e.Execute(context.Background(), distributed.Task{
		ID: "producer-0", QueryID: "st-shuffle-1-" + acQuery, StageID: "shuffle-1", Type: distributed.TaskTypeStage, Attempt: attempt,
		DataBucket: acBucket, ResultBucket: acBucket, ResultPrefix: "queries/" + acQuery + "/shuffle-1/", FetchToken: acToken,
		Operators: []distributed.OpSpec{
			{Type: distributed.OpShuffleSource, InputAlias: "in", InputFiles: []string{acInputKey(in)}, InputBucket: acBucket},
			sink,
		},
	}, fmt.Sprintf("w%d", attempt))
	if !res.Success || res.NumRows != acRows || len(res.ResultFiles) == 0 {
		t.Fatalf("construction: attempt %d: success=%v rows=%d files=%d error=%q", attempt, res.Success, res.NumRows, len(res.ResultFiles), res.Error)
	}
	return acAccepted{files: res.ResultFiles, partRows: res.PartitionRows}
}

// acProduce runs the producer routed by its non-repeatable key and returns
// the files its notification names.
func acProduce(t *testing.T, e *Executor, attempt int, ex acExecution) []string {
	t.Helper()
	return acExecute(t, e, attempt, "key", ex).files
}

type acRow struct{ id, key int64 }

type acSource interface {
	Init(context.Context) error
	Next(context.Context) (*batch.RecordBatch, error)
	Close() error
}

func acDrain(t *testing.T, s acSource) []acRow {
	t.Helper()
	defer s.Close()
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("init: %v", err)
	}
	var out []acRow
	for {
		b, err := s.Next(context.Background())
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		if b == nil {
			return out
		}
		out = append(out, acRowsOf(b)...)
	}
}

// acRowsOf also checks the schema a consumer binds against.
func acRowsOf(b *batch.RecordBatch) []acRow {
	if len(b.Schema) != 2 || b.Schema[0].Name != "id" || b.Schema[1].Name != "key" ||
		b.Schema[0].Type != parquet.TypeInt64 || b.Schema[1].Type != parquet.TypeInt64 {
		panic(fmt.Sprintf("consumer schema %v", b.Schema))
	}
	var out []acRow
	for i := 0; i < b.ActiveLen(); i++ {
		p := i
		if b.Sel != nil {
			p = int(b.Sel[i])
		}
		out = append(out, acRow{b.Columns[0].GetValue(p).(int64), b.Columns[1].GetValue(p).(int64)})
	}
	return out
}

func acRead(t *testing.T, e *Executor, files ...string) []acRow {
	t.Helper()
	return acDrain(t, newCachedFileStreamSource(e, "st-join-2-"+acQuery, acBucket, files))
}

// acVerdict checks a whole consumption (every partition exactly once) against
// the input: the exact id multiset, and one execution for every row.
func acVerdict(rows []acRow) error {
	seen := map[int64]int{}
	fromA, fromB := 0, 0
	for _, r := range rows {
		seen[r.id]++
		a, b := r.key == acKeyA(r.id), r.key == acKeyB(r.id)
		switch {
		case a && !b:
			fromA++
		case b && !a:
			fromB++
		case !a && !b:
			return fmt.Errorf("row %+v came from no execution", r)
		}
	}
	var lost, dup []int64
	for id := int64(1); id <= acRows; id++ {
		switch n := seen[id]; {
		case n == 0:
			lost = append(lost, id)
		case n > 1:
			dup = append(dup, id)
		}
	}
	if len(lost)+len(dup) > 0 {
		return fmt.Errorf("%d rows consumed of %d: input rows LOST %v, DUPLICATED %v (rows from execution A=%d, B=%d)",
			len(rows), acRows, lost, dup, fromA, fromB)
	}
	if fromA > 0 && fromB > 0 {
		return fmt.Errorf("every input row consumed once, but from two executions: A=%d, B=%d", fromA, fromB)
	}
	return nil
}

// acSplit returns the accepted files in partition order, first partition
// apart: consumer 1 binds head, consumer 2 the rest.
func acSplit(files []string) (head, tail []string) {
	f := append([]string(nil), files...)
	sort.Strings(f)
	return f[:1], f[1:]
}

// acCase is one tier. run performs: B (attempt 2) completes and is accepted;
// consumer 1 reads; A (attempt 1, presumed dead) completes late; consumer 2
// reads. late=false moves A's completion after both reads (control).
type acCase struct {
	name string
	run  func(t *testing.T, exA, exB acExecution, late bool) []acRow
}

func acCases() []acCase {
	overwrite := func(kv bool) func(*testing.T, acExecution, acExecution, bool) []acRow {
		return func(t *testing.T, exA, exB acExecution, late bool) []acRow {
			store := newTestStore(t, acBucket)
			var k *acKV
			if kv {
				k = &acKV{m: map[string][]byte{}}
			}
			wA, wB, wC := acWorker(t, store, k, false), acWorker(t, store, k, false), acWorker(t, store, k, false)
			head, tail := acSplit(acProduce(t, wB, 2, exB))
			rows := acRead(t, wC, head...)
			if late {
				acProduce(t, wA, 1, exA)
			}
			rows = append(rows, acRead(t, wC, tail...)...)
			if !late {
				acProduce(t, wA, 1, exA)
			}
			io := &wC.shuffleIO
			if kv && (io.kvFiles.Load() == 0 || io.s3Files.Load() != 0) || !kv && (io.s3Files.Load() == 0 || io.kvFiles.Load() != 0) {
				t.Fatalf("construction: wrong tier served (kv=%d s3=%d)", io.kvFiles.Load(), io.s3Files.Load())
			}
			return rows
		}
	}
	return []acCase{
		{"durable_s3", overwrite(false)},
		{"nats_kv", overwrite(true)},
		// Both executions on ONE worker: Adopt renames the late one over the
		// accepted one's local file.
		{"same_worker_cache", func(t *testing.T, exA, exB acExecution, late bool) []acRow {
			w := acWorker(t, newTestStore(t, acBucket), nil, true)
			head, tail := acSplit(acProduce(t, w, 2, exB))
			rows := acRead(t, w, head...)
			if late {
				acProduce(t, w, 1, exA)
			}
			rows = append(rows, acRead(t, w, tail...)...)
			if !late {
				acProduce(t, w, 1, exA)
			}
			// The two S3 reads are the executions' own inputs.
			if l, s3 := w.shuffleIO.localFiles.Load(), w.shuffleIO.s3Files.Load(); l != acParts || s3 != 2 {
				t.Fatalf("construction: the local tier did not serve every consumer read (local=%d s3=%d)", l, s3)
			}
			return rows
		}},
		// Executions on two workers; both have FINISHED before any consumer
		// starts. No read races a write: each worker's tier 0 simply holds
		// its own execution's bytes under the one shared key.
		{"two_worker_caches_no_race", func(t *testing.T, exA, exB acExecution, late bool) []acRow {
			store := newTestStore(t, acBucket)
			wA, wB := acWorker(t, store, nil, true), acWorker(t, store, nil, true)
			acProduce(t, wA, 1, exA)
			head, tail := acSplit(acProduce(t, wB, 2, exB))
			second := wA // consumer 2 is placed on the loser's worker
			if !late {
				second = wB
			}
			return append(acRead(t, wB, head...), acRead(t, second, tail...)...)
		}},
		// Consumer 1 fetches from the accepted worker B; consumer 2 has no
		// usable peer and falls to the durable copy, last written by A.
		{"peer_then_durable", func(t *testing.T, exA, exB acExecution, late bool) []acRow {
			store := newTestStore(t, acBucket)
			wA, wB := acWorker(t, store, nil, false), acWorker(t, store, nil, true)
			files := acProduce(t, wB, 2, exB)
			head, tail := acSplit(files)
			srv := dataplane.NewPeerServer(dataplane.PeerServerConfig{Addr: "127.0.0.1:0"}, wB, nil)
			if err := srv.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			if late {
				acProduce(t, wA, 1, exA)
			}
			hinted, plain := acWorker(t, store, nil, false), acWorker(t, store, nil, false)
			client := dataplane.NewPeerClient(nil)
			t.Cleanup(client.Close)
			hinted.SetPeerClient(client)
			loc := map[string]string{}
			for _, f := range files {
				loc[f] = srv.AdvertiseAddr()
			}
			hinted.peers.registerTask(&distributed.Task{QueryID: "st-join-2-" + acQuery, FetchToken: acToken, InputLocations: loc})
			rows := append(acRead(t, hinted, head...), acRead(t, plain, tail...)...)
			if hinted.PeerFetchHits() == 0 || plain.shuffleIO.s3Files.Load() == 0 {
				t.Fatal("construction: consumer 1 must read the peer and consumer 2 S3")
			}
			return rows
		}},
		// Eager exchange, the real manifest source: one consumer, ONE
		// manifest, attempt pinned at first read. The late execution
		// publishes no manifest (the retrier accepts one result per task), so
		// the fence has nothing to observe while the bytes change under it.
		{"eager_manifest_pinned", func(t *testing.T, exA, exB acExecution, late bool) []acRow {
			store := newTestStore(t, acBucket)
			wA, wB, wC := acWorker(t, store, nil, false), acWorker(t, store, nil, false), acWorker(t, store, nil, false)
			files := acProduce(t, wB, 2, exB)
			head, tail := acSplit(files)
			m := distributed.ProducerTaskManifest{StageID: "shuffle-1", TaskID: "producer-0", Attempt: 2}
			spec := func(lo, hi int) distributed.EagerInput {
				s := distributed.EagerInput{RootQueryID: acQuery, StageID: "shuffle-1", ProducerTaskIDs: []string{"producer-0"}, PartitionStart: lo, PartitionEnd: hi}
				mm := m
				mm.Files = files
				s.Replay = []distributed.ProducerTaskManifest{mm}
				return s
			}
			p0, _ := partitionOfKey(head[0])
			if p0 != 0 || len(tail) != acParts-1 {
				t.Fatalf("construction: want every partition non-empty, got %v", files)
			}
			c1 := newManifestStreamSource(wC, acQuery, acBucket, spec(0, 0))
			rows := acDrain(t, c1)
			c2 := newManifestStreamSource(wC, acQuery, acBucket, spec(1, acParts-1))
			if err := c2.Init(context.Background()); err != nil {
				t.Fatal(err)
			}
			b, err := c2.Next(context.Background()) // consumer 2 pins attempt 2
			if err != nil || b == nil {
				t.Fatalf("consumer 2 first read: %v %v", b, err)
			}
			rows = append(rows, acRowsOf(b)...)
			if c2.consumed["producer-0"] != 2 {
				t.Fatal("construction: attempt 2 not pinned")
			}
			if late {
				acProduce(t, wA, 1, exA)
			}
			for {
				b, err := c2.Next(context.Background())
				if err != nil {
					// A loud fence is an acceptable outcome; silence is not.
					if strings.Contains(err.Error(), StaleInputAttemptMarker) {
						t.Skipf("fenced loudly: %v", err)
					}
					t.Fatal(err)
				}
				if b == nil {
					break
				}
				rows = append(rows, acRowsOf(b)...)
			}
			c2.Close()
			return rows
		}},
	}
}

// TestAttemptConsistency_KnownDefect: producer executions that route rows
// differently, the late one landing between two consumers.
func TestAttemptConsistency_KnownDefect(t *testing.T) {
	for _, c := range acCases() {
		t.Run(c.name, func(t *testing.T) {
			acKnownDefect(t, acVerdict(c.run(t, acKeyA, acKeyB, true)))
		})
	}
}

// TestAttemptConsistency_Controls: the same constructions with one variable
// changed. All pass: what breaks the counterexamples is the conjunction of
// differing routing AND a read split across executions.
func TestAttemptConsistency_Controls(t *testing.T) {
	for _, c := range acCases() {
		t.Run(c.name+"/deterministic_producer_same_interleaving", func(t *testing.T) {
			if err := acVerdict(c.run(t, acKeyB, acKeyB, true)); err != nil {
				t.Error(err)
			}
		})
		t.Run(c.name+"/nondeterministic_producer_no_split_read", func(t *testing.T) {
			if err := acVerdict(c.run(t, acKeyA, acKeyB, false)); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestAttemptConsistency_MetadataKnownDefect: the accepted notification's
// per-partition row counts, which drive skew decisions, against the bytes its
// file names resolve to after a late execution.
func TestAttemptConsistency_MetadataKnownDefect(t *testing.T) {
	// Uneven routing: B puts every row in one partition, A spreads them.
	one := func(int64) int64 { return 7 }
	for _, late := range []bool{false, true} {
		store := newTestStore(t, acBucket)
		wA, wB, wC := acWorker(t, store, nil, false), acWorker(t, store, nil, false), acWorker(t, store, nil, false)
		acc := acExecute(t, wB, 2, "key", one)
		if late {
			acExecute(t, wA, 1, "key", acKeyA)
		}
		if len(acc.partRows) != acParts {
			t.Fatalf("construction: %d partition counts", len(acc.partRows))
		}
		var err error
		for _, f := range acc.files {
			p, _ := partitionOfKey(f)
			if n := int64(len(acRead(t, wC, f))); n != acc.partRows[p] {
				err = fmt.Errorf("partition %d holds %d rows; the accepted execution reported %d", p, n, acc.partRows[p])
			}
		}
		if !late && err != nil {
			t.Errorf("control: %v", err)
		}
		if late {
			acKnownDefect(t, err)
		}
	}
}

// TestAttemptConsistency_ReplicatedKnownDefect: a broadcast input. Each
// consumer reads the WHOLE output, so each alone is coherent and neither loses
// a row, but the two probe tasks joined against different relations.
func TestAttemptConsistency_ReplicatedKnownDefect(t *testing.T) {
	for _, exA := range []struct {
		name string
		ex   acExecution
	}{{"control_repeatable", acKeyB}, {"non_repeatable", acKeyA}} {
		t.Run(exA.name, func(t *testing.T) {
			store := newTestStore(t, acBucket)
			wA, wB, wC := acWorker(t, store, nil, false), acWorker(t, store, nil, false), acWorker(t, store, nil, false)
			files := acExecute(t, wB, 2, "", acKeyB).files
			c1 := acRead(t, wC, files...)
			acExecute(t, wA, 1, "", exA.ex)
			c2 := acRead(t, wC, files...)
			for i, rows := range [][]acRow{c1, c2} {
				if err := acVerdict(rows); err != nil {
					t.Fatalf("construction: consumer %d alone must be coherent: %v", i+1, err)
				}
			}
			err := acSame(c1, c2)
			if exA.name == "control_repeatable" {
				if err != nil {
					t.Error(err)
				}
				return
			}
			acKnownDefect(t, err)
		})
	}
}

// acSame compares two readings of one relation as exact (id, key) multisets.
func acSame(x, y []acRow) error {
	n := map[acRow]int{}
	for _, r := range x {
		n[r]++
	}
	for _, r := range y {
		n[r]--
	}
	diff := 0
	for _, d := range n {
		if d != 0 {
			diff++
		}
	}
	if diff > 0 {
		return fmt.Errorf("two consumers of one relation read %d differing rows", diff)
	}
	return nil
}

// TestAttemptConsistency_FixedRoutingControl: only a per-row value differs and
// routing is a function of the input. Partitions of two executions then lose
// and repeat nothing, so the pins above are about ROUTING, not about any
// difference at all. It does not make the mix acceptable: a second reader of
// the first partition would see other values.
func TestAttemptConsistency_FixedRoutingControl(t *testing.T) {
	store := newTestStore(t, acBucket)
	w := acWorker(t, store, nil, false)
	head, tail := acSplit(acExecute(t, w, 2, "id", acKeyB).files)
	rows := acRead(t, w, head...)
	acExecute(t, w, 1, "id", acKeyA)
	rows = append(rows, acRead(t, w, tail...)...)
	seen := map[int64]int{}
	for _, r := range rows {
		seen[r.id]++
	}
	for id := int64(1); id <= acRows; id++ {
		if seen[id] != 1 {
			t.Errorf("id %d consumed %d times", id, seen[id])
		}
	}
}

// TestAttemptConsistency_ReplacementNeedsInvalidation is a MODEL of the
// proposed contract, not of today's coordinator, which accepts one result per
// task and never re-announces. Execution-owned keys stop every overwrite. They
// do not cover REPLACING the selection between two consumers: each reads one
// execution and the composition is still invalid unless consumer 1 is re-run.
func TestAttemptConsistency_ReplacementNeedsInvalidation(t *testing.T) {
	w := acWorker(t, newTestStore(t, acBucket), nil, false)
	owned := func(attempt int, ex acExecution) distributed.ProducerTaskManifest {
		in := fmt.Sprintf("owned-%d", attempt)
		acPutInput(t, w.store, in, ex)
		res := w.Execute(context.Background(), distributed.Task{
			ID: "producer-0", QueryID: "st-shuffle-1-" + acQuery, StageID: "shuffle-1", Type: distributed.TaskTypeStage, Attempt: attempt,
			DataBucket: acBucket, ResultBucket: acBucket, ResultPrefix: fmt.Sprintf("queries/%s/shuffle-1/owned=%d/", acQuery, attempt),
			Operators: []distributed.OpSpec{
				{Type: distributed.OpShuffleSource, InputAlias: "in", InputFiles: []string{acInputKey(in)}, InputBucket: acBucket},
				{Type: distributed.OpExchangeSender, ShuffleKeys: []string{"key"}, NumPartitions: acParts},
			},
		}, "w")
		if !res.Success {
			t.Fatal(res.Error)
		}
		return distributed.ProducerTaskManifest{StageID: "shuffle-1", TaskID: "producer-0", Attempt: attempt, Files: res.ResultFiles}
	}
	read := func(lo, hi int, m distributed.ProducerTaskManifest) []acRow {
		return acDrain(t, newManifestStreamSource(w, acQuery, acBucket, distributed.EagerInput{
			RootQueryID: acQuery, StageID: "shuffle-1", ProducerTaskIDs: []string{"producer-0"},
			PartitionStart: lo, PartitionEnd: hi, Replay: []distributed.ProducerTaskManifest{m},
		}))
	}
	join := func(x, y []acRow) error { return acVerdict(append(append([]acRow(nil), x...), y...)) }
	m1 := owned(1, acKeyA)
	c1 := read(0, 0, m1)
	m2 := owned(2, acKeyB)
	if err := join(c1, read(1, acParts-1, m1)); err != nil {
		t.Errorf("one selection, a late duplicate present: %v", err)
	}
	c2 := read(1, acParts-1, m2)
	if join(c1, c2) == nil {
		t.Error("replacing the selection between consumers was expected to be invalid")
	}
	if err := join(read(0, 0, m2), c2); err != nil {
		t.Errorf("replacement with consumer 1 re-run: %v", err)
	}
}
