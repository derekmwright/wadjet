// SPDX-License-Identifier: MIT

package wadjet

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/derekmwright/wadjet/internal/engine/exec"
	"github.com/derekmwright/wadjet/internal/storage/catalog"
	"github.com/derekmwright/wadjet/internal/storage/ingest"
	"github.com/derekmwright/wadjet/internal/storage/objstore"
	"github.com/derekmwright/wadjet/internal/storage/parquet"
)

// THE KEY-ONLY BUILD'S ROW BOUND IS NEVER BELOW THE ROWS ITS SCAN RETURNS
// (#1706, line 1706p). A budgeted key-only semi/anti build takes the parallel
// route only when the planner PROVED a row bound (HashJoin.BuildRowBound) under
// which the parallel worst case fits; a bound below the rows the build really
// reads would bring back the worker-count-dependent refusal the rule removes.
// The bound is the pinned manifest's file row counts, so this test reads a
// table two ways that could put rows past it:
//
//   - rows held by an ingester that has not flushed: they are not in the
//     manifest, and they are not read either (the scan reads the manifest's
//     files), so the bound still covers what is read;
//   - a file registered through Catalog.AddFiles with NumRows 0 — the "not
//     counted" entry cmd/security-bench writes — beside a counted file: the
//     manifest's total then undercounts the rows the scan returns, so no bound
//     may be claimed for that table.
func TestKeyOnlyRowBoundCoversEveryRowTheScanReturns(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, Config{Store: objstore.NewMemStore(), Bucket: "test", MemoryBudget: 256 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	schema := parquet.Schema{Columns: []parquet.Column{{Name: "k", Type: parquet.TypeInt64}}}
	cfg := ingest.Config{MaxBufferRows: 1 << 30, MaxBufferSize: 1 << 30, FlushInterval: time.Hour, RowGroupSize: 1 << 16}
	const n = 100_000
	rows := make([]map[string]any, n)
	for i := range rows {
		rows[i] = map[string]any{"k": int64(i)}
	}
	for _, tbl := range []string{"src", "uncounted", "pending"} {
		if err := db.CreateTable(ctx, tbl, schema, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateTable(ctx, "p", parquet.Schema{Columns: []parquet.Column{{Name: "x", Type: parquet.TypeInt64}}}, nil); err != nil {
		t.Fatal(err)
	}
	src := db.NewIngester("src", schema, nil, cfg)
	if err := src.Ingest(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if err := src.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	m, err := db.Catalog().GetManifest(ctx, "src")
	if err != nil {
		t.Fatal(err)
	}
	var uncounted []catalog.FileEntry
	for _, p := range m.Partitions {
		for _, f := range p.Files {
			f.NumRows = 0
			uncounted = append(uncounted, f)
		}
	}
	if err := db.Catalog().AddFiles(ctx, "uncounted", map[string]string{}, "", uncounted); err != nil {
		t.Fatal(err)
	}
	// One counted file beside the uncounted one, and on "pending" a counted
	// file plus rows an ingester holds unflushed.
	for _, sql := range []string{
		"INSERT INTO uncounted VALUES (1), (2), (3)",
		"INSERT INTO pending VALUES (1), (2), (3)",
		"INSERT INTO p VALUES (1), (5), (99999), (150000)",
	} {
		if _, err := db.Execute(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	pending := db.NewIngester("pending", schema, nil, cfg)
	if err := pending.Ingest(ctx, rows); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		table      string
		wantRows   int64 // what the scan returns
		wantAnswer string
		wantBound  int64 // 0: no bound may be claimed
	}{
		{"pending", 3, "1", 3},       // the unflushed rows are not read
		{"uncounted", n + 3, "3", 0}, // the uncounted file's rows are read
	} {
		t.Run(c.table, func(t *testing.T) {
			if got := arc1677qAnswer(ctx, db, "SELECT count(*) FROM (SELECT k + 0 AS z FROM "+c.table+") s WHERE z >= 0"); got != fmt.Sprint(c.wantRows) {
				t.Fatalf("rows read from %s = %s, want %d", c.table, got, c.wantRows)
			}
			var mu sync.Mutex
			var bounds []int64
			restore := exec.SetPhaseHook(func(site exec.PhaseSite, op any) {
				if site == exec.PhaseCompactDone {
					mu.Lock()
					bounds = append(bounds, op.(*exec.CompactBuildPoint).Join.BuildRowBound)
					mu.Unlock()
				}
			})
			got := arc1677qAnswer(ctx, db, "SELECT count(*) FROM p WHERE x IN (SELECT k FROM "+c.table+")")
			restore()
			if got != c.wantAnswer {
				t.Fatalf("answer %s, want %s", got, c.wantAnswer)
			}
			if len(bounds) != 1 {
				t.Fatalf("%d key-only builds ran, want 1 (the IN subquery's)", len(bounds))
			}
			if b := bounds[0]; b > 0 && b < c.wantRows {
				t.Fatalf("the build's proved row bound is %d, below the %d rows its scan returns", b, c.wantRows)
			}
			if bounds[0] != c.wantBound {
				t.Fatalf("the build's proved row bound is %d, want %d", bounds[0], c.wantBound)
			}
		})
	}
}
