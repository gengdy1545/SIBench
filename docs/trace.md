# Trace contract

A Trace is an immutable baseline plus workload for isolated index replay. Native
[generation](generate.md) and Trace-enabled [Pixels experiments](pixels-experiment.md) publish the
same format. Export preserves supported source accesses and visibility; concurrent source execution
need not produce a deterministic order.

## Publication

| File | Contents |
| --- | --- |
| `baseline.pb.zst` | Initial index entries at version 0. |
| `workload.pb.zst` | Committed writes and successful snapshot reads, with transaction grouping metadata. |
| `work-units.jsonl.zst` | Continuous work-unit IDs from 1 and their first source events. |
| `manifest.json` | Catalog, file inventories, counts, version coverage and source/build/configuration identities. |

Publication needs normal engine shutdown and validation. The Trace stays `INCOMPLETE` until the
manifest is published atomically, and consumers reject incomplete or altered artifacts. Working
databases are deleted afterwards. A failure keeps diagnostics and cannot resume; a later cleanup
failure leaves the published Trace valid. Native rows and raw capture histories are not kept for
replay.

Every catalog table needs baseline entries unless it is listed in `empty_baseline_tables`, in which
case it must have none. The catalog identity binds all source index definitions, schema, benchmark
and source commit, also for primary-only exports, so consumers need no source checkout. Source
evidence binds expected per-table counts and completeness checks; it cannot certify an untrusted
producer.

## Protobuf format

[index_trace.proto](../proto/index_trace.proto) defines `TraceRecord`: a `transaction` metadata
header or an `operation`. The header contains a positive `commit_version` and the exact primitive
`request_count` of the following committed requests. An operation reuses a [service
request](../proto/index_service.proto) (Get/Put/Delete/Scan) or describes a `ReadGroup`, with
required source metadata. Read-group members count individually; a group cannot cross the declared
transaction end. There are no persisted Begin/Commit operations. WriteBatch is assembled during
replay and is not a Trace record. Producer and consumer builds must match this format.

A transaction can span compression blocks. Its header count is computed after write coalescing and
secondary-index filtering. A zero-request header preserves an empty or fully filtered committed
transaction and advances its version. Baseline requests and reads retained from aborted transactions
have no transaction header. Negative/out-of-range counts, nonpositive or nonincreasing commit
versions, a new header before the preceding count completes, and truncated request groups fail
validation.

| Element | Encoding |
| --- | --- |
| Prefix | Big-endian int32 magic `0x53495042`. |
| Block header | Four big-endian int32s: message count, compressed size, uncompressed size, CRC32C of the uncompressed bytes. |
| Payload | Independent level-3 Zstd frame of length-delimited TraceRecord messages. |
| Bounds | Target 1 MiB per block; at most 4096 messages; one delimited request at most 32 MiB. |
| Terminator | Four zero int32s; a missing terminator or trailing bytes fail. |

`proto_files.baseline` and `proto_files.workload` each describe one stream, stored as
`baseline.pb.zst` and `workload.pb.zst`: physical SHA-256, logical SHA-256 of the uncompressed
delimited messages, bytes, operation count and statistics. A baseline or workload identity hashes
the 32-byte logical digest followed by the big-endian int64 primitive request count. The top-level
`baseline_operations`/`workload_operations`, stream `operations` and `statistics.effective_requests`
all count actual Get/Put/Delete/Scan requests, including individual read-group members and excluding
transaction metadata. `statistics.committed_transactions` counts headers; `statistics.file_records`
counts physical protobuf messages, including headers and counting each read group once.

Manifest statistics separate primary and secondary entries, primitive operations, request types,
transaction/physical-record counts, source projection, business write origins and uncompressed
message bytes. Source counts can exceed exported counts. Statistics do not replace consumer
validation of digests, accounting, positions and source coverage. Preflight and locality reports use
`read_operations` for the primitive count read from the stream.

A read's `local_writes` is an ordered, unique-key list of scoped private Put/Delete entries with
timestamp zero. Private Puts carry RowIDs; the aligned `local_locators` carry alternate Locators
(empty for Delete, zero for none). Malformed encodings, missing requests or metadata, unknown fields
and empty operations fail validation.

## Identity and versions

```text
PrimaryKey    = Table(u32 BE) ++ IndexID=0(u32 BE) ++ escaped(PK)
SecondaryKey  = Table(u32 BE) ++ IndexID(u32 BE) ++ escaped(IndexedValue) ++ escaped(PK)
RowID value   = row_id(i64 BE)
Locator value = file(i64 BE) ++ position(i64 BE)
```

`escaped` maps zero to `00 ff` and ends a component with `00 00`, which preserves unsigned byte
order. Table IDs start at 1 in schema order; secondary IDs follow source index order. Nonunique
secondary equality is a prefix-range Scan; a complete secondary key is a Get.

Typed key components start with `0x02` for NULL and `0x01` for non-NULL. Signed integers are
sign-bit-flipped big-endian int64. Timestamps are epoch microseconds with supported infinities at
the extremes. Text is NUL-terminated UTF-8 (embedded NUL is unsupported); PostgreSQL CHAR keys drop
trailing blanks. Supported types are signed integers, timestamps and binary-ordered text. Arbitrary
collations and composite or expression indexes are unsupported.

RowIDs are nonnegative, table-scoped int64s. SQL and RocksDB allocate from 1 and keep the identity
on update; Pixels allocates from 0 and gives replacement rows new identities. Delete followed by
reinsert always gets a new identity. Pixels Locator positions pack `(rgId << 32) | rgRowOffset`, and
storage GC is disabled during capture. Stored Puts carry RowIDs and optional Locator metadata
(omitted means zero). Replay accepts only the manifest's `value_kinds`: native sources provide
`row_id`, Pixels also `locator`.

Baseline version is 0. Native transaction outcomes, including Abort and read-only ones, get
canonical resolution slots. Export keeps the original committed versions, so gaps remain, and
`last_resolved_version` is the last exported committed version or zero. PostgreSQL uses completion
order, with XID-bearing outcomes before read-only ties and then source chunk order; Pixels versions
follow the timestamps assigned at source BEGIN, in commit order. Wall time and replay completion
never define snapshots.

A write uses its recorded committed version as `ts`; a read uses its recorded snapshot as `read_ts`,
which is never replaced by the enclosing transaction's eventual commit version or a replay-time
timestamp. Every backend returns the newest version at or below `read_ts` and then applies the
request's private overlay, which holds the reader's own preceding visible writes. PostgreSQL uses
each access's MVCC snapshot, command ID and subtransaction outcomes, including nested executors and
savepoints. A read bound may be lowered across excluded Abort slots only after proving they hold no
committed state.

## Work units and routing

Work units identify source origins: statements for PostgreSQL and API sources, applied
transactions for Pixels. Statements without index operations stay accounted for. Trace order follows
transaction resolution and the order within a transaction, so source provenance can differ from
record order.

An applied Pixels transaction without index facts retains its committed version and work unit,
reserving one source event so that the next transaction has a distinct origin. It adds no index
requests to the workload count.

Baseline units group 4096 source rows across tables and keep a row's expanded entries together.
Transaction headers have no work-unit ID; internal transaction notifications use ID 0. Work-unit
identity does not bind a transaction or operation to a client. The common [replay scheduler](index-service.md#replay-and-measurement)
preserves global send order, forms bounded batches and routes sending units across clients. It does
not reconstruct source client identities or native batch boundaries.

## Operations and index expansion

Only committed writes enter shared replay state, and each commit keeps the final action per physical
key, so intermediate writes are coalesced. Successful reads survive source rollback with the private
writes visible at the time. Those contexts may hold intermediate or later-aborted values and never
modify shared history.

Transaction headers delimit complete committed request groups. The canonical decoder derives
internal transaction-open/completion notifications for the shared capture/replay state machine;
these notifications are neither file records nor RPCs and never contribute to request counts. The
replay client checks group membership and versions before releasing buffered writes. Aborted
transaction metadata and writes are omitted, and successful reads from aborted transactions stay as
standalone requests.

A source change maintains the primary and every exported secondary index in IndexID order: a changed
secondary key produces Delete(old) and Put(new), an unchanged one gets the new row version. Baseline
expansion metadata validates complete row maintenance. Workload writes keep source event, work unit,
mutation ordinal and business origin. The service must not expand them again.

`trace.secondary_indexes` defaults to false. A primary-only export omits secondary operations and
whole read groups with secondary members, and keeps committed boundaries and read visibility. The
manifest declares `primary_only` or `all_source_definitions`; replay cannot request absent indexes,
and full exports support either consumer selection. Pixels exports primary indexes only.

ReadGroup members share one table and read point and combine by value identity: intersection keeps
the first member's order, union keeps first occurrence, and unknown combine modes fail. Within a
table and snapshot every index must identify a row with the same value, and distinct visible rows
must have distinct values. Each member is a separate RPC, and group validation uses the combined
expected count.

Scan orders unsigned keys, optionally reversed, and applies its limit after snapshot selection,
private merging and deletion filtering. Get returns at most one entry.

Limits: a private context holds at most 1,000,000 entries and 32 MiB per request. Committed and
unknown-outcome transaction buffers, distinct-key write maps and aggregate pending private
references each allow 1,000,000 items. PostgreSQL also bounds own-write, executor and subtransaction
histories to 1,000,000 items each, decoded events to 16 MiB and compressed transaction spools to 4
GiB. Exceeding a limit fails generation with diagnostics.

## Access projection

Captured reads describe the complete native index output before SQL filtering, joins, sorting or
aggregation. Sequential scans produce no synthetic index requests, and a downstream LIMIT does not
become a Search limit. Incomplete, ambiguous or unsupported access facts prevent publication.

YCSB Scan keeps its explicit maximum result count. Failed or partial SQL executors do not certify
reads; completed nested reads stay valid even if later source work rolls back.

## Replay preflight

`check-replay CONFIG BENCHMARK` validates without an adapter, and ordinary replay runs the same
preflight. It checks identities and digests, catalog, counts, version coverage, final-write
uniqueness, provenance, snapshots and private contexts, routing, value capability and supply.
The standalone report identifies the validated input by its absolute, resolved `trace_directory`.
Baseline validation is fused with loading and accepts only timestamp-zero Puts.

Optional `replay.trace_budget` requires `duration_seconds`, `planned_operations_per_second`,
`warmup_operations` and `reserve_percent`. Required supply is `warmup_operations +
ceil(duration_seconds × planned_operations_per_second × (1 + reserve_percent / 100))` effective
requests; baseline, markers and private entries do not count. Too little supply fails before
sending. Omission sets no minimum and no warmup. Replay consumes the input once: this check neither
schedules an arrival rate nor limits duration. Warmup membership follows input order through
completion; replay has no resume/checkpoint.

The baseline drains before workload dispatch. Snapshot reads wait for the pending write ACKs they
need, and a failure cancels outstanding work. [Service
validation](index-service.md#results-and-failure-handling) checks counts and completion; independent
value and order acceptance is separate.

For workload-only diagnostics, see [Validation](validation.md#trace-diagnostics).

## Source scope

Only clean pinned sources and supported schemas are accepted. Generation creates private databases;
dynamic DDL and arbitrary external databases are unsupported. Baseline counts must match every
table.

| Source | Scope and limits |
| --- | --- |
| YCSB | UTF-8 keys, binary fields, one primary index; independent official A–F workloads. F stays separate Read and Update calls. |
| sysbench | `sbtest` tables with `id` primary and `k` secondary indexes; configured supported scripts, including native conflict retries. Skewed ids are not scrambled, so each table's hottest rows are its smallest ids. |
| HyBench native | Eight tables, eight primary and thirteen secondary indexes; TP runs TP-1–TP-18, XP runs AT/IQ. Native transaction conflicts roll back and continue; other SQL errors fail. |
| HyBench CDC | Same CSV baseline in uninstrumented PostgreSQL and Pixels; one selected workload (`tp` or `xp`) runs against its own fresh source database, with one Pixels transaction per committed source transaction. TP and XP Traces may share a sealed CSV and Pixels baseline but never a source database or CDC input. SQL reads, read-only or aborted transactions and secondary indexes are outside the exported scope. |
| Sysbench CDC | Baseline exported from the same PostgreSQL database that runs `oltp_read_write` with point and range SELECTs disabled. Pixels applies the actual committed changes, including DELETE/reinsert; UPDATEs affecting zero rows produce no row changes. The Trace covers Pixels primary-index calls, not source SQL reads or secondary indexes. |

Native capture rejects primary-key assignments, including those of later-aborted attempts. Pixels
rejects actual key changes but allows unchanged-key assignments. CDC needs FULL replica identity,
and its index lookups must agree with each following change. Write, commit, asynchronous sink or
visibility failures prevent publication because Pixels cannot undo applied index entries.

PostgreSQL HyBench `query_coverage` binds IQ-1–IQ-6 source success and failure counts, executed
indexes and exported accesses, and main-IQ successes must match the client histograms.
Indexed-access coverage is not complete SQL/HTAP coverage. CDC scope is recorded separately in
`source_evidence.workload_scope`.

Setup, execution and shutdown have separate bounds, and cleanup preserves the first failure.
Rewrite, physical version GC, unknown-outcome write retries and crash recovery are unsupported.
[Pixels experiment inputs](pixels-experiment.md#prepare-once-restore-for-each-run) hold row changes
in a format separate from the Index Trace.
