# Trace format

A Trace is an immutable baseline plus a workload of index operations, published once and replayed
against any index service. Native [generation](generate.md) and Trace-enabled
[Pixels experiments](pixels-experiment.md) write the same format. A Trace keeps the source's
supported accesses and visibility; it does not promise a deterministic order for concurrent source
execution. How replay consumes it is described in [Index Service](index-service.md#replay).

## Files

| File | Contents |
| --- | --- |
| `baseline.pb.zst` | Initial index entries, all at version 0 |
| `workload.pb.zst` | Committed transactions with their writes and successful snapshot reads, plus reads kept from aborted transactions |
| `work-units.jsonl.zst` | Work-unit IDs, contiguous from 1, with their first source events |
| `manifest.json` | Index catalog, file inventory, counts, version coverage, and source, build and configuration identities |

A Trace directory carries an `INCOMPLETE` marker until its manifest is published atomically, after
a normal engine shutdown and validation. Consumers reject incomplete or altered Traces. Native rows
and raw capture histories are not kept.

The manifest's catalog binds every source index definition, the schema, the benchmark and its source
commit, also for primary-only exports, so consumers need no source checkout. Every catalog table has
baseline entries unless `empty_baseline_tables` lists it, in which case it has none. Source evidence
binds expected per-table counts and completeness checks; it cannot vouch for an untrusted producer.

## Records

[index_trace.proto](../proto/index_trace.proto) defines `TraceRecord`, which is either a
`transaction` header or an `operation`:

- A **header** carries a positive `commit_version` and the exact `request_count` of the committed
  requests that follow. Counts are taken after write coalescing and secondary-index filtering, so a
  header with count zero keeps an empty or fully filtered transaction and its version.
- An **operation** is a [service request](../proto/index_service.proto) (Get, Put, Delete, Scan) or
  a `ReadGroup`, with its source metadata. Each group member counts as one request, and a group
  never crosses a transaction end.

There are no Begin or Commit records, and WriteBatch is formed during replay, not stored. Baseline
requests and reads kept from aborted transactions have no header. Validation fails on negative or
out-of-range counts, commit versions that are not positive and strictly increasing, a header before
the previous count is complete, and truncated groups. Producer and consumer must use the same
format.

A read's `local_writes` is an ordered, unique-key list of private Put and Delete entries at
timestamp zero. Private Puts carry RowIDs; the aligned `local_locators` carry Locators, empty for a
Delete or for a Put without one. Malformed encodings, missing requests or metadata, unknown fields
and empty operations fail validation.

### Stream encoding

| Element | Encoding |
| --- | --- |
| Prefix | Big-endian int32 magic `0x53495042` |
| Block header | Four big-endian int32s: message count, compressed size, uncompressed size, CRC32C of the uncompressed bytes |
| Block payload | One level-3 Zstd frame of length-delimited `TraceRecord` messages |
| Block bounds | About 1 MiB and at most 4096 messages per block; one delimited message at most 32 MiB |
| Terminator | Four zero int32s; a missing terminator or trailing bytes fail |

A transaction may span blocks. `proto_files.baseline` and `proto_files.workload` describe each
stream: physical SHA-256, logical SHA-256 of the uncompressed delimited messages, bytes, operation
count and statistics. A stream's identity hashes its 32-byte logical digest followed by its
big-endian int64 request count.

### Counts

`baseline_operations`, `workload_operations`, each stream's `operations` and
`statistics.effective_requests` all count actual Get, Put, Delete and Scan requests, with every
group member and without transaction headers. `statistics.committed_transactions` counts headers,
and `statistics.file_records` counts physical messages (headers included, a group counted once).
Further statistics split primary and secondary entries, request types, source projection, business
write origins and uncompressed bytes. Source counts can exceed exported counts. Statistics never
replace a consumer's own validation of digests, counts, positions and coverage.

## Keys and values

```text
PrimaryKey    = Table(u32 BE) ++ IndexID=0(u32 BE) ++ escaped(PK)
SecondaryKey  = Table(u32 BE) ++ IndexID(u32 BE) ++ escaped(IndexedValue) ++ escaped(PK)
RowID value   = row_id(i64 BE)
Locator value = file(i64 BE) ++ position(i64 BE)
```

`escaped` maps byte zero to `00 ff` and ends a component with `00 00`, which preserves unsigned byte
order. Table IDs start at 1 in schema order; secondary index IDs follow source index order. Equality
on a nonunique secondary index is a prefix Scan; a complete secondary key is a Get.

Each key component starts with `0x02` for NULL or `0x01` otherwise. Signed integers are
sign-flipped big-endian int64; timestamps are epoch microseconds with infinities at the extremes;
text is NUL-terminated UTF-8, and PostgreSQL CHAR keys drop trailing blanks. Other types, arbitrary
collations and composite or expression indexes are unsupported.

RowIDs are nonnegative int64s scoped to a table. PostgreSQL and RocksDB allocate them from 1 and
keep a row's RowID across updates; Pixels allocates from 0 and gives a replacement row a new one. A
delete followed by a reinsert always gets a new RowID. Pixels Locator positions pack
`(rgId << 32) | rgRowOffset`, and storage GC is disabled during capture. The manifest's
`value_kinds` lists what replay may request: `row_id` for native sources, plus `locator` for Pixels.

## Versions and snapshots

The baseline is version 0. Every native transaction outcome with captured index requests, including
aborts and read-only transactions, gets a resolution slot; export keeps the original committed
versions, so gaps remain. `last_resolved_version` is the last exported committed version, or 0.
PostgreSQL orders outcomes by completion (transactions with an XID before read-only ties, then by
source chunk); Pixels versions follow the timestamps assigned at source BEGIN, in commit order. Wall
time and replay completion never define a snapshot.

A write uses its committed version as `ts`. A read uses its recorded snapshot as `read_ts`, never
the enclosing transaction's later commit version or a replay-time timestamp; the service returns the
newest version at or below it and then applies the read's private writes. PostgreSQL derives each
snapshot from the access's MVCC snapshot, command ID and subtransaction outcomes, including nested
executors and savepoints. A read bound may move below aborted slots only after proving they hold no
committed state.

## Transactions and index maintenance

Only committed writes enter shared state. Each commit keeps the final action per physical key, so
intermediate writes are coalesced. A successful read survives a source rollback together with the
private writes it saw; those may include values that were later overwritten or rolled back, and they
never change shared history. Aborted transactions lose their header and writes; their successful
reads stay as standalone requests.

A source row change maintains the primary index and every exported secondary index in index ID
order: a changed secondary key becomes Delete(old) and Put(new), an unchanged one receives the new
row version. Workload writes keep their source event, work unit, mutation ordinal and business
origin, and the service must not expand them again.

A benchmark profile's `trace.secondary_indexes` selects secondary export; a profile without a
`trace` section exports primary indexes only. A primary-only export drops secondary operations and
every read group with a secondary member, and keeps transaction boundaries and read visibility. The
manifest declares `primary_only` or `all_source_definitions`; replay cannot ask for indexes a Trace
lacks. Pixels exports primary indexes only.

Members of a `ReadGroup` share one table and read point. They combine by value: intersection keeps
the first member's order, union keeps first occurrence. Every index must map a row to the same value
within a table and snapshot. Each member is its own RPC, and the group's expected count applies to
the combined result.

## Work units

A work unit identifies where an operation came from: a statement for PostgreSQL and API sources, an
applied transaction for Pixels. Statements without index operations still count. Trace order follows
transaction resolution and the order within each transaction, so provenance can differ from record
order. A Pixels transaction without index changes keeps its version and work unit and adds no
requests.

Baseline work units group 4096 source rows across tables and keep each row's entries together.
Headers have no work unit. Work units do not assign operations to replay clients; see
[replay](index-service.md#replay).

## Limits

A transaction's committed and unknown-outcome buffers, its distinct-key write map and its pending
private references each hold at most 1,000,000 items. PostgreSQL capture also bounds own-write,
executor and subtransaction histories to 1,000,000 items each, decoded events to 16 MiB and
compressed transaction spools to 4 GiB. The private context of one request follows the
[service limit](index-service.md#reads). Exceeding a limit fails generation with diagnostics.

## Source scope

Only clean pinned sources and supported schemas are accepted. Generation creates its own databases;
dynamic DDL and external databases are unsupported, and baseline counts must match for every table.

| Source | Scope and limits |
| --- | --- |
| YCSB | UTF-8 keys, binary fields and one primary index; the official A–F workloads, F as separate Read and Update calls. Scan keeps its explicit result count. |
| Sysbench | `sbtest` tables with the `id` primary and `k` secondary index, including native conflict retries. Skewed ids are not scrambled, so each table's hottest rows have the smallest ids. |
| HyBench native | Eight tables with eight primary and thirteen secondary indexes; TP runs TP-1–TP-18, XP runs AT and IQ. Conflicting transactions roll back and continue; other SQL errors fail. |
| HyBench CDC | The same CSV baseline in uninstrumented PostgreSQL and Pixels; one workload (`tp` or `xp`) runs on its own fresh source database, one Pixels transaction per committed source transaction; XP runs without IQ clients. TP and XP may share a sealed CSV and Pixels baseline, never a source database or CDC input. |
| Sysbench CDC | Baseline exported from the PostgreSQL database that then runs `oltp_read_write` without point and range SELECTs. Pixels applies the committed changes, including DELETE and reinsert; UPDATEs that change no row produce nothing. |

PostgreSQL reads describe the complete index output before SQL filtering, joins, sorting or
aggregation. Sequential scans produce no index requests. An index scan the executor stops early, for
example under a LIMIT, is exported as the part of the index it consumed (a single primary-key range
as a Scan limited to the visible rows read); the SQL LIMIT itself is never copied. Incomplete or
unsupported access facts prevent publication. A failed or partial executor
certifies no reads; completed nested reads stay valid even if later source work rolls back.
HyBench's `query_coverage` binds IQ-1–IQ-6 success and failure counts, executed indexes and exported
accesses, and main-IQ successes must match the client's own counts. Index coverage is not SQL or
HTAP coverage.

CDC Traces cover Pixels primary-index calls only: no source SQL reads, read-only or aborted
transactions, or secondary indexes. The CDC input's `source_evidence.workload_scope` records the
source workload. Native capture rejects primary-key assignments, including those of later-aborted
attempts; Pixels rejects key changes but allows assigning an unchanged key. CDC needs FULL replica
identity, and its index lookups must agree with each following change. Write, commit, sink or
visibility failures prevent publication, because Pixels cannot undo applied index entries.

Rewrite, physical version GC, retries of writes with unknown outcome and crash recovery are
unsupported. [Pixels experiment inputs](pixels-experiment.md#prepare-once-restore-for-each-run)
store row changes in their own format, separate from the Trace.
