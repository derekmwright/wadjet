# ADR-0010: WSHF/WSHC/WSHZ shuffle wire formats and where compression happens

Status: Accepted (compress-on-serve landed PR #265, 2026-07-24; WSHZ zstd
envelope landed `6d3082c`, 2026-08-14; the single read side landed as
`internal/wshf`, #422, 2026-08-23; the wholesale-deploy rule extended to
answer-changing task-spec fields with `Task.DeleteMarkers`, #491, 2026-08-24)

## Context

Exchange data needs one on-disk/on-wire format family that every tier —
local mmap, peer stream, KV payload, S3 object — can serve and every
consumer can sniff and decode, including mid-stream.

## Decision

- **WSHF**: the raw chunked columnar shuffle format; what sinks write to
  disk and local consumers mmap.
- **WSHC**: `"WSHC"` magic + an s2 stream of the WSHF bytes; the one
  compressed envelope, decodable streaming. Consumers sniff four bytes
  and handle either, from any tier.
- **WSHZ**: `"WSHZ"` magic + a zstd stream of the WSHF bytes. The
  S3-upload-only envelope (`docs/design/exchange-zstd-wire.md`):
  `WADJET_EXCHANGE_ZSTD=1` (default off) trades s2's cheaper decode for
  zstd's better ratio on stage/shuffle PUTs, where ADR-0007 already
  measured the decode as near-never-paid. Peer wire stays s2-or-raw
  (`--peer-wire-compression`; decode sits on the probe critical path
  there) and on-disk stays raw WSHF — WSHZ never appears in either
  place. Sniffed by the same four-byte dispatch as WSHF/WSHC.
- **Compression points** (s2 everywhere, ~20% on TPC-H shuffle data,
  with a ≥10% savings heuristic where staging allows):
  - S3 uploads: compress at upload (skipped entirely under lazy
    durability, ADR-0007); WSHZ is an alternative codec at this same
    point, gated by the flag above.
  - Peer streams: `--peer-wire-compression` compresses on serve —
    the file stays raw on disk (local mmaps pay no decode) and the wire
    carries WSHC. Default off pending its SF100 A/B; the consumer's
    `peer_bytes` ledger counts wire bytes, so the metric is built in.
  - On-disk stays raw WSHF: disk is NVMe-cheap, local reads dominate on
    1:1 chains (ADR-0008), and write-path compression would sit on the
    shuffle finalize critical path.
- Every execution of a task writes under keys it owns, so a key's bytes
  never change once written, which is what makes every cache/tier safe
  without validation metadata. (**Amended 2026-12-27**, #1716: this relied
  on retries overwriting identical keys with identical bytes, which does
  not hold when a task's output can differ between runs.)
- **`internal/wshf` owns the read side — all of it.** The three magics,
  the envelope `Codec`/`CodecForMagic`, and the one bounds-checked decoder
  (`Cursor`, `ReadColumn`, `ChunkReader`, `DecodeBatches`, `Decompress`)
  live there, imported by both the coordinator and the worker. Before
  #422 the coordinator and the worker each hand-walked the payload with
  their own unchecked copy, and the copies had already drifted (the
  coordinator understood only the WSHC envelope, not WSHZ). `wshf.Decompress`
  unwraps WSHC and WSHZ alike, so every consumer can sniff-and-decode any
  of the three magics through the same call. The WRITER stays in
  `internal/worker` (`shuffle_format.go` — it needs the engine's batch
  gather and view resolution), so the format has exactly one writer
  package and one reader package, never a reader per consumer.

## Consequences

- One format sniff covers every read path; new tiers get compression
  support for free.
- CPU-for-bytes trades are per-edge policy flags, not format forks.
- s2 was measured wall-neutral for background encode
  (`docs/design/s2-shuffle-encode.md` refutation memo, 2026-07-19) —
  the win case is wire bytes, never encode overlap.
- **One reader, fuzzed.** `internal/wshf`'s decode path is the only place
  a WSHF payload is interpreted, and `FuzzWSHFDecode`
  (`internal/worker/shuffle_format_fuzz_test.go`) drives it with every
  truncation of real multi-type, container and compressed payloads. A
  truncated or hostile payload is an error returned up the call stack,
  never a panic — `Cursor` bounds-checks every read instead of using a
  length field straight off the wire as a slice index. Both the
  coordinator's inline/result reads and the worker's shuffle reads
  (file, stream, pread) share this one decoder, so they cannot diverge
  on what a payload means, and a defect fixed once is fixed on every
  tier at once.
- **A DECIMAL's SCALE is part of the file, not part of the chunk, and the
  writer enforces that.** The header declares the schema ONCE and every chunk
  after the first is read under it, so for a DECIMAL the header holds half the
  value: the chunk carries the unscaled integer and the header carries the
  scale. A task that concatenates two producers' batches at different scales
  therefore writes one file that means something other than what it was given
  — 127501 written at scale 4 and read at scale 2 is 1275.01 where the value
  is 12.7501. That was reachable from any cross-scale set operation until
  #533, silently, because the union stage's arms were reconciled by `TypeID`
  and two DECIMALs share one. `shuffleWriter.writeChunk` now refuses a chunk
  whose DECIMAL vector disagrees with the header.

  **That check covers the SINGLE-WRITER shape and only that shape**, and the
  distinction matters because the first draft of this bullet claimed it
  covered the whole class. It fires where ONE writer is handed batches at two
  scales — a gather task assembling both arms before writing. It does NOT fire
  where each arm is its own task writing its own internally-consistent file
  and the DOWNSTREAM stage reads several of them and takes the first header's
  scale: there is no writer at the point of reinterpretation. That is the
  ordinary union-stage shape, and the residual that survived in
  `reconcileSetOpArmTypes` — a join arm whose `(p,s)` the type walk dropped —
  was #551. It is closed two ways: the arm walk resolves a join's sides
  separately, under their qualified and derived-scope names
  (`physical.setOpArmDecls`), and an arm that STILL cannot be resolved — no
  `(p,s)`, or no type at all beside a DECIMAL sibling — is now REFUSED at plan
  time naming the column, rather than left as written for this reader to
  misread.

  The planner is where this is FIXED — `dagplan.reconcileSetOpArmTypes`
  coerces every arm to the set operation's output `(p,s)` before its rows enter
  the stream (ADR-0012 item 12). The writer check is a narrow second line, not
  a safety net for the general case, and reasoning that treats it as one will
  be wrong in exactly the direction that hurts.

  **The multi-file half now has a guard of its own** (#685, 2026-08-29).
  `cachedFileStreamSource.checkWSHFDecimalHeader` remembers the DECIMAL
  parameters of the FIRST `.wshf` header a stage input hands it and refuses a
  later file of the same input that declares the same column differently. It
  compares only DECIMAL-to-DECIMAL at the same ordinal and name: a file that
  disagrees on the TYPE, or on the column count, is the type-drift class with
  its own guards (`applyDeclaredScanSchema`, #503), and widening this one to it
  would refuse a live shape — an identity row for an aggregate whose type the
  planner could not resolve. Like the writer's check it cannot repair anything
  (the integers are already ambiguous by the time they are read); it turns the
  class from a wrong answer into a failed task, and it is a second line behind
  the producers, not the fix.

  **The identity row is a producer of BOTH halves** (#685). Its DECIMAL
  parameters are the first, below; its TYPE is the second, and the broader one:
  an aggregate over a COMPUTED argument had no declared output at all
  (`aggSpecOutputType` declines anything that is not a bare column reference and
  falls to a float64 default), so a partial whose filter matched nothing wrote
  FLOAT64 where its siblings wrote DECIMAL. That class is every CAST, every
  column-to-column operator, unary minus, ABS/ROUND/GREATEST, division, CASE —
  and `SUM(l_extendedprice * (1 - l_discount))`, TPC-H Q1 and Q6's revenue
  expression. `physical.aggOutputFromInputDecl` closes it BY CONSTRUCTION rather
  than by inference: the worker materializes the pre-aggregate projection from
  `AggSpec.InputType/InputPrecision/InputScale`, so the vector every non-empty
  partial observes IS that declaration, and reading the aggregate's output off
  the same triple makes the identity row agree with its siblings whatever the
  triple says — including the float64 fallback for an expression nothing can
  type.

  **And the DECIMAL-parameter half of the same producer** (#685). An ungrouped aggregate that consumed no rows still owes
  one row, and on the stage DAG a selective filter makes some partial tasks
  exactly that: a task whose files matched nothing. That row has no input vector
  to read a DECIMAL scale from, so it shipped `DECIMAL(0,0)` for a column every
  other partial of the same stage declared `DECIMAL(38,s)`. The consumer adopted
  whichever it saw first, and `SELECT SUM(a) FROM decpair WHERE id < 5` answered
  `3824.00` for `38.24` — exactly `10^scale` out, on SUM, AVG, MIN and MAX
  alike, with GROUP BY and an all-match filter both correct (a grouped partial
  with no rows emits no rows, so it writes no header at all). Fixed at both
  ends: `exec.AggColumn.OutputPrecision/OutputScale` carry the plan-time `(p,s)`
  so `HashAggregate.outputSchema` declares it when no input was ever observed,
  and the kernel's DECIMAL batch arms no longer adopt `acc.DecScale` from a
  batch that contributed nothing — the rule the row updaters already followed.
  So an EMPTY PARTIAL CARRIES ITS STAGE'S FULL DECLARED SCHEMA, `(p,s)`
  included; a header that says otherwise is a defect, which is what the guard
  above now says out loud. Gated by
  `coordinator.TestEmptyPartialHeaderCarriesTheDeclaredDecimalParams` (the
  bytes, over the whole legal `(p,s)` range),
  `coordinator.TestFilteredDecimalAggregateTwoPath` (the answer, on both paths)
  and `kernel.TestDecimalBatchKernelsKeepTheContributingScale` (the
  accumulator, isolated).

  **What none of these doors covers: the SCAN.** The guard above holds one
  STAGE's files to one relation, and the writer holds one task's chunks to its
  own header; the accumulator refuses a cross-scale pair that reaches it anyway
  (`kernel.Accumulator.DecScaleConflict` for the ungrouped form,
  `exec.HashAggregate.decScaleConflict` for the grouped one, both raising 22003
  through `decAggErr`). NOTHING checks two BASE-TABLE parquet files whose
  footers declare one column at two scales: they are read, mixed and answered,
  on every path including the in-process fast one, which sits behind none of the
  six shuffle readers. `SUM(a)` over such a pair comes back 25.50 for a pair
  whose values are 12.75 and 0.1275. That is a scan-level schema-drift check —
  the same class `applyDeclaredScanSchema` makes for TYPE drift (#503), one
  parameter over — and it is a PRE-EXISTING residual, recorded here rather than
  fixed with #685 because its fix belongs at the scan's declared-schema
  admission and not at the exchange.

  Only DECIMAL is exposed this way: it is the one type whose parameters live in
  the HEADER. A VECTOR's dimension and an ARRAY's element declaration are not
  written there at all — the container payload is self-describing and
  `batch.SyncContainerSchema` rebuilds the shape on read — so an identity row
  has nothing to lose for them, which the same gate asserts through the answer.

- **A DECIMAL column's header carries its unconstrained mark in bit 7 of the
  precision byte** (amended 2026-10-05, arc UN, #1541; ADR-0024 §10). The
  header is the magic, the chunk count (u32), the column count (u16), then per
  column the name (u16 length + bytes), the type (u8) and, for a DECIMAL, the
  scale (u8) and the precision (u8). It has no version field, and the mark
  needs none: a precision is 1..38 (`parquet.MaxDecimalDigits`), so bit 7 of
  its byte (`wshf.DecimalUnconstrainedBit`, 0x80) is never set by a
  precision. The writer sets it from `parquet.Column.Unconstrained`
  (`wshf.DecimalPrecisionByte`, which refuses a precision past 38 —
  `parquet.MaxDecimalDigits`; 128 or more before 2026-10-06 — rather than
  write it into the bit); both header parsers — the one decoder
  `wshf.ParseHeader` and the worker's streaming reader — mask it off the
  precision and set the decoded column's mark (`wshf.SplitDecimalPrecisionByte`).
  The mark is a property of the column's TYPE, so it travels where the type
  does: in the header, on the column it belongs to, by position. Every batch a
  file decodes to carries its file's marks; `wshf.SchemaGuard` does not
  compare them (they change no carrier), and a set operation's arms meet under
  the result column's mark because each arm is coerced to it before it writes
  (`exec.DecimalCoerce`, `DecimalCoerceColumn.Unconstrained`; the mark is part
  of the set operation's declared type, so a nested operation's arm is
  coerced too). The header records a column's mark from the FIRST batch, so
  every writer holds each later batch to it by position beside the scale
  check (`worker.markGuard`): a batch whose column carries the other mark
  fails the task — no stage declares which of two marks is right, and a
  silent first-batch-wins would print a column as one it is not.

  *Why it is safe.* A column without the mark writes exactly the byte it
  always wrote, so a file with no marked column is byte-for-byte the file
  c67ebf5b wrote, and a header without the bit reads as it always read
  (`worker.TestWSHFUnmarkedColumnsEncodeAsBase` holds a c67ebf5b-encoded
  golden; `worker.TestWSHFMarkRoundTripsByPosition` holds a marked column's
  mark to its position when two DECIMAL columns share a name). An exchange
  file is a per-query temporary written and read by the same build, and no
  deployment of the engine exists, so no reader of another version meets a
  marked header; a binary from before the bit would read a marked column's
  precision as p + 128, which the wholesale-deploy rule below already
  excludes. The bit costs nothing per row: it is one byte of the header,
  read once per file.

  *What it replaced.* The mark first rode BESIDE the file: the producing
  task reported the names of the columns it wrote marked, the coordinator
  stamped every task that read those files, and the reader re-applied the
  names to every decoded batch. A name does not identify a column — a set
  operation whose arms publish `v` from a NUMERIC and from a NUMERIC(10,2)
  column stamped both — and a reader nobody stamped (the asynchronous door's
  result and build-cache reads) lost the mark. Removed with the bit: a task
  marshals as it did at c67ebf5b, except that a set operation's DECIMAL
  coercion names the result column's mark when every arm carries one
  (`ColumnSpec.Unconstrained`, omitted when false) — a field a worker that
  ignored it would answer differently without, so it falls under the
  wholesale-deploy rule too.

- **A DECIMAL chunk may carry its values' display scales** (amended
  2026-10-06, arc PS stage 1; ADR-0024 §11). After a DECIMAL column's
  `16 × rows` carrier bytes a chunk may end with a display-scale section —
  `[0][code]` when every row of the chunk shares one, `[1][one code per
  row]` otherwise — and the column's data length counts it
  (`wshf.DataLenOK`: `16 × rows`, `+ 2`, or `+ 1 + rows`). The writer emits
  it only for a column whose values carry a display scale other than the
  carrier's, so every other chunk is the bytes it was
  (`worker.TestWSHFUnmarkedColumnsEncodeAsBase`'s golden), and a column
  whose values share one display scale costs the two-byte form
  (`worker.TestWSHFAUniformDisplayScaleCostsTwoBytes`); every reader — the
  one decoder, the streaming stage walk and the extent-index validator —
  checks the length and, through one shared check, refuses an unknown mode
  or a code past the column's scale (`worker.TestWSHFDisplayScaleRoundTrip`,
  `worker.TestWSHFEveryReaderRefusesABadDisplayScaleSection`).
  The announcement is per CHUNK, not a header bit: the header is written
  when the first batch arrives, and whether a column's values carry display
  scales is a property of each batch. A decoder from before the section
  refuses a chunk that has one (its length is not `16 × rows`), never
  misreading it. The header's precision byte refuses a precision past 38
  and any bit but the unconstrained mark (#1662,
  `worker.TestWSHFDecoderRefusesAnInvalidPrecisionByte`), and the writer
  refuses to write one.

- **The partition ASSIGNMENT is part of the exchange contract, not just the
  byte layout.** Every producer of a repartition stage must map a key to the
  same partition number, because the consumer of partition *p* reads only the
  files named *p* and assumes every row with such a key is in them. A binary
  that hashes a key differently from its peers does not fail: it writes the
  row to a partition nobody looks in for it, and the join or aggregate comes
  back short. `hashRowsIntoPartitions`
  (`internal/worker/partitioned_shuffle_sink.go`) is that function, and it
  changed in the #397 wave — BOOL, DECIMAL and VECTOR keys hash their bytes
  where they previously mixed a constant `0x00` — and again in the #459/#474
  wave (2026-08-24): the FLOAT32/FLOAT64 and VECTOR arms now hash the
  CANONICAL bits (`kernel.KeyFloat32Bits`/`KeyFloat64Bits` — NaN payloads and
  -0.0 folded, matching PostgreSQL's float order, ADR-0012 item 8) instead of
  the raw IEEE754 bits, and the DECIMAL arm hashes the canonical unscaled
  digits at the column's scale instead of a float64 cast, so a cross-scale
  DECIMAL join co-partitions and a `{-0.0, 0.0}`/NaN GROUP BY does not split
  across the shuffle. **So a cluster's coordinator and workers are deployed
  WHOLESALE, never rolling**: a stage whose tasks run a mix of binaries
  across a change to this function answers wrong, silently. The same rule
  covers any future change to the hash, the partition count derivation, or
  the WSHF field order.
- **And it covers a TASK-SPEC field whose absence changes the answer.** The
  wholesale rule was written for the exchange format, but the failure it
  guards against — a stage whose tasks run a mix of binaries answering
  differently, silently — is a property of the DECLARATION, not of the byte
  layout. `Task.DeleteMarkers` (#491, 2026-08-24) is the second entry in
  that wave list: it carries the merge-on-read DELETE state for the
  base-table files a task reads, and a worker that predates the field
  unmarshals it away and returns the deleted rows. On a rolling deploy that
  is *some* of a stage's tasks returning them — a partial, non-reproducible
  wrong answer, which is worse than all of them doing it. Same rule, same
  reason: coordinator and workers deploy together.

  The general test for whether an additive task field falls under this rule
  is whether a worker IGNORING it still answers correctly. `HasSortLimit`
  and `ColumnTypes` degrade conservatively (an old worker answers the way it
  always did); `DeleteMarkers` does not, because the field's whole purpose is
  to REMOVE rows.

  **`AggSpec.OutputPrecision`/`OutputScale` is the third entry** (#685,
  2026-08-29). It carries the `(p, s)` an ungrouped aggregate's identity row
  declares when it consumed no rows — see the DECIMAL bullet above. A partial
  task that drops it writes `DECIMAL(0,0)` beside siblings writing
  `DECIMAL(38,2)`, which the reader guard below now refuses BY NAME: a rolling
  deploy costs the query, where before the guard it cost the answer. Either way
  the worker ignoring the field does not answer correctly, which is the test.

  **The gather messages' execution identity is the fourth entry** (#1709,
  2026-11-23). `GatherBatchMsg` and `dpv1.ResultBatch` carry `task_id`,
  `execution_id`, `seq` and `batch_count`, and the coordinator REJECTS a
  gather message without the identity: a worker that predates the fields,
  rolled against a new coordinator, fails every statement whose result it
  streams (`XX000`, "carries no task or execution identity"). That is the
  intended outcome — accepting an unidentified stream is exactly the
  duplicated-rows defect the fields exist to stop. No deployment exists to
  migrate; coordinator and workers deploy together.

  **Execution-owned output names are the fifth entry** (#1716, 2026-12-27).
  The worker adds the `x=<execution>/` segment, so the containment holds only
  once EVERY worker is upgraded: two executions of one task that both land on
  older workers still share names and can still be mixed, silently. The
  coordinator does not yet refuse a result whose names carry no execution.
  Same rule: coordinator and workers deploy together.

References: `docs/design/peer-wire-compression.md`,
`docs/design/exchange-streaming-consumption.md`.
