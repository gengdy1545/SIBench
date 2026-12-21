# Index Service

Relive, RocksDB-Cloud and SlateDB serve the same gRPC [index service](../proto/index_service.proto)
with the same timestamp semantics. Replay sends one Trace to any of them under identical rules, so
their results compare. Backend specifics stay below this common contract.

## Run a service

Build the backend's [binding](build.md), configure [storage
connections](generate.md#move-inputs-between-hosts) and a [service template](../config/index/), then
start the service and replay in separate terminals:

```bash
java -jar build/sibench/sibench.jar index-server config/sibench.yaml config/index/rocksdb_cloud.yaml
java -jar build/sibench/sibench.jar replay-service config/sibench.yaml hybench-tp results/service.json
```

The runtime's `target.service` holds only the gRPC `endpoint` and the `value` encoding (`row_id` or
`locator`); `target.secondary_indexes.enabled` selects index coverage. Backend, WAL and worker
settings and the `service.storage` location belong to the service template; that location's endpoint
and credentials come from the runtime's [object-storage
connections](generate.md#move-inputs-between-hosts). State, object prefixes, reports and statistics
paths must be fresh unless you reopen an index on purpose, and a report's directory must exist.

## Data API

Keys and values are opaque bytes; empty values and keys that prefix one another are valid. SIBench
owns the key and value encoding ([Trace](trace.md#keys-and-values)); client, service and stored
index must agree on it.

| RPC | Contract |
| --- | --- |
| Get | Value of an exact key at `read_ts`; absent and present-but-empty differ. |
| Put | Key, caller-assigned `ts` and value. |
| Delete | Key and `ts`; the tombstone hides older values for later reads and keeps history for earlier ones. |
| Scan | Unsigned byte range `[start_key, end_key)` at `read_ts`, open where an end is omitted. Ascending unless reversed; `limit` 0 means unlimited; values return in key order, duplicates kept. Streams its results. |
| WriteBatch | A nonempty list of Puts and Deletes, all validated before any is applied ([Relive](#relive) checks its size limits per part). |

Timestamps and limits are nonnegative int64s. The service assigns no versions and has no
transaction, describe or flush RPC. A write is acknowledged by successful gRPC completion, which
follows visible application; a WriteBatch acknowledges after every member and may fail part-way,
without atomic visibility or rollback. Errors use gRPC status: unknown fields and invalid input give
INVALID_ARGUMENT. Cancellation, deadlines and UNAVAILABLE can leave a write's outcome unknown, and
replay never retries one. Two writes to the same key and timestamp are unsupported.

### Reads

A read returns the newest version at or below `read_ts`. It sees every write the same service
instance acknowledged before the read was sent; concurrent writes may or may not be visible, so
callers wait for the acknowledgements their read point needs.

A read may carry `local_writes`: Puts and Deletes at timestamp zero, private to the request, in
strictly ascending unsigned key order (also for reversed Scans) and inside the read's key or range.
Private Puts replace snapshot values and private Deletes hide them; Scan merges them inside its
range before applying direction and limit. They are never stored. One request holds at most
1,000,000 private entries and 32 MiB. The common Java layer provides this behavior; a backend's
native snapshots or batches alone do not.

ACK means same-instance visibility. Durability depends on the backend and its WAL setting, and
cross-instance visibility needs separate evidence.

## Binding and description

Replay sends two metadata headers: `sibench-index-binding` (baseline and workload identities and the
index selection) and `sibench-value-kind`. The value encoding is fixed when the index is created. A
call carrying the headers must name that encoding, and its binding is stored on first use and must
match afterwards; otherwise the call fails with FAILED_PRECONDITION. Other callers may omit the
headers; if the index is still unbound, Relive then binds it to `ordinary-callers`, so a later Trace
binding fails. These are guards, not authentication.

Every response, including an empty Scan, carries the same JSON description in the binary
`sibench-service-bin` header: backend, value encoding, ACK level, WAL, durability and storage
location. Replay checks it on every response and records it with the input, build and configuration
in its reports.

## Replay

### Preflight

```bash
java -jar build/sibench/sibench.jar check-replay config/sibench.yaml hybench-tp
```

`check-replay` validates a whole Trace without contacting a service: identities and digests,
catalog, counts, version coverage, final-write uniqueness, provenance, snapshots, private contexts,
routing, declared value encodings and supply. Its report names the validated `trace_directory` as
an absolute, resolved path. `replay-service` runs the same workload checks before it connects,
validates the baseline while it loads, and also requires `target.service.value` to be among the
Trace's value encodings. A baseline may contain only timestamp-zero Puts.

`replay.trace_budget` optionally requires a minimum supply. With `duration_seconds`,
`planned_operations_per_second`, `warmup_operations` and `reserve_percent` set, the workload must
hold at least this many requests after index selection (baseline, markers and private entries
excluded), or replay fails before sending:

```text
warmup_operations + ceil(duration_seconds × planned_operations_per_second × (1 + reserve_percent / 100))
```

Independently, a Trace must have enough sending units to reach every configured client. The budget
neither paces nor time-limits replay: the input is consumed once, warmup covers the first operations
in input order, and there is no resume.

### Workload duration

Replay consumes the full baseline and workload unless `replay.workload_limit` is present:

```yaml
replay:
  # Retain the required dispatch settings.
  workload_limit:
    duration_seconds: 1800
    drain_timeout_seconds: 600
```

Both values must be between 1 and 86,400 seconds. The monotonic workload clock starts after all
baseline ACKs and its sidecar, before reading the first workload transaction. At the deadline,
stop admitting transactions; finish the current transaction and whole read groups, then drain
outstanding ACKs. Prefetched records are not admitted work. The drain deadline covers this entire
tail, including cancellation and exit of the Trace reader. If the reader remains blocked at
the drain deadline, replay fails. Individual RPC deadlines still apply. Early EOF stops the window
at input exhaustion and starts the same drain allowance. It is reported as `input_exhausted`,
without looping or idle padding. A failed tail fails replay. Baseline and service lifecycle
limits remain the supervisor's responsibility.

Timed mode rejects nonzero warmup exclusion. `trace_budget` remains an independent full-input
supply check; `check-replay` still validates every input record and full client coverage. A timed
prefix need not reach every configured client: report its actual client usage. Snapshot verification
of an already built index still requires complete trace coverage and does not apply this cutoff.

### Sending rules

All backends get the same schedule:

- **One sender, Trace order.** A single sender walks the Trace and hands out sending units: a write
  batch, an ordinary read or a whole ReadGroup. Units go to clients round-robin, so one transaction
  may span clients and each client may have several RPCs in flight. The next unit is sent once the
  previous one is accepted locally; the service may still execute and complete them in any order.
- **Batching.** Consecutive Puts and Deletes of one transaction form a batch, bounded by
  `write_batch_operations` and `write_batch_bytes`; reads, transaction ends and the warmup boundary
  close it. The byte bound counts protobuf envelopes and assumes the larger value encoding (a
  16-byte Locator), and a single write larger than it fails. One write is sent as Put or Delete, two
  or more as WriteBatch. The baseline uses the same limits.
- **Dependencies.** Every baseline acknowledgement arrives before the workload starts. A write waits
  for the previous write to the same key, across clients; a snapshot read waits for every earlier
  write at or below its `read_ts`. While the head waits, nothing overtakes it.
- **Transactions.** A transaction is sent completely before the next starts, but responses are not
  drained at its end, so independent transactions overlap. Before releasing a transaction's buffered
  writes, replay checks its group membership and versions. This tracks completion; it is not a
  server-side transaction. A failed or uncertain write stops replay without retry.
- **Admission.** `max_in_flight` counts primitive operations, including every batch and group
  member; `write_batch_operations` and each whole ReadGroup must fit it. Group members are separate
  RPCs whose results combine [as the Trace defines](trace.md#transactions-and-index-maintenance).
  To vary workload concurrency while holding baseline loading constant, set
  `replay.baseline_max_in_flight` to the baseline limit. It defaults to `max_in_flight`.
  Both limits must accommodate `write_batch_operations`. Preflight and live replay use
  the same per-phase limits. Record both when comparing startup layouts.

Work-unit IDs keep provenance only and do not choose clients. `replay.client_count` sets the logical
clients. They share persistent gRPC channels, one per available processor (client ID modulo the
processor count), opened lazily and kept from baseline to workload; closing one client cancels only
its calls.

A reader thread decodes ahead of the sender. It queues at most two chunks of about 256 records and
1 MiB each (a larger single record travels alone), keeps every integrity check and boundary, reports
input errors in order and is joined before replay exits; its startup and shutdown count toward
elapsed time. Unary responses are checked on the gRPC callback thread; Scan results and ReadGroups
are processed on a shared pool sized to the available processors.

### Optional writer transition

The Java harness can isolate a writer wait change between loading and replay. Use a dedicated
server and a fresh `WriterPhase` attempt UUID shared by the server and sender. Pass the plan to
`IndexServer.start(port, backend, execution, phase)` and
`ServiceReplay.run(input, config, target, report, probes, phase)`. The fields after the UUID
are writer count, loading wait and replay wait in microseconds, request target and optional
replay queue combining limit (zero for synchronous writes). Give the control the same wait in
both phases. Ordinary replay runs without this control. The separate `ReplayControl` service is registered only on an opted-in server.
Run this diagnostic separately from publication of observed replay evidence. A transition
adds two phase events outside the observed protocol. The runner rejects attempts that pair
a writer transition with an observation ID before opening the input.

The sender drains all baseline ACKs and writes the baseline report before requesting the
switch. The RPC binds the attempt, Trace, plan and baseline report digest. Each existing
writer must confirm a distinct identity, the previous and effective waits, the target and
the queue limit, including an explicit zero.
The server rejects data requests during a transition and issues a new admission value only
on success. These identifiers guard a dedicated experiment. They provide no authentication.
The normal request deadline applies. There is no retry or rollback. On a partial change,
timeout or lost response abandon the deployment and preserve its reports.

The event stream places `writer_transition_started` and `writers_confirmed` between the phases.
The final result's `writer_transition` records the attempt, baseline SHA-256, per-writer
receipts and RPC time. The workload clock starts after confirmation. Neither the control RPC
nor the switch interval contributes to workload operations or latency. Validate the actual
writer behavior separately. A successful transition does not certify independent visibility.

### Measurements

Read and write latency is per RPC, from the client call to the final response, serialization
included; a WriteBatch is one sample. Waiting for dependencies, admission and batch assembly counts
in elapsed time but not in RPC latency. A Scan ends at normal stream completion; partial results
followed by a failure are a failure. Warmup and failed requests have no latency samples. Transaction
latency runs from a transaction's first call until every response is checked, including replay
waits; empty transactions and those touching warmup have none. In timed mode it starts at
transaction admission, includes empty transactions, and retains full completion latency for
transactions admitted inside the window. Means and maxima keep nanoseconds;
p50, p95 and p99 are nearest-rank upper bounds, exact below 2048 ns and within 1/1024 relative error
above.

### Write age and independent reads

Each projected write gets its own monotonic offer time before the transaction buffer,
batch assembly, dependencies and capacity waits. This is when replay first handles
the mutation. A demand-driven Trace does not supply external application arrival times.
`write_offer_to_send` ends at client API entry and `write_offer_to_ack` ends at the
successful business response. Both histograms count individual non-warmup writes.
In timed replay the offer must fall inside the window, even if the batch starts or
finishes later. Existing RPC statistics keep their original clock and population.
`write_offers` counts all projected writes, including warmup and tail.
`oldest_pending_write_ms` samples the oldest unconfirmed offer across clients and
the current transaction or batch. It is zero after drain. Sampling can miss short stalls.
The dispatcher releases timing state with the bounded transaction, batch and in-flight
requests. A successful ACK alone does not establish visibility to another process.

The Java overload of `ServiceReplay.run` accepts an optional `WriteProbes.Plan`.
Provide an independent, deadline-bounded reader and a streaming observation sink.
The caller owns both and must keep them open through the last observation. Ordinary
The ordinary replay CLI runs without probes. Freeze the Trace, projection, seed, denominator,
capacity and timeout for comparisons. A seeded SplittableRandom draw per projected
workload write selects before batching. The ordinal includes warmup. Each sampled
RPC also checks its earliest offer once. Only observations marked `selected` belong
in representative percentiles. Check the maximum over all `oldest` observations
separately. The client field identifies the RPC sender, not a backend shard.

After a successful write the worker reads the physical key at its original version
once. The reader must return the observed key, version and value or a versioned
tombstone. Never echo the requested version as evidence. An API that only returns
absence cannot verify a deletion. The default service Get alone is insufficient.
The sink receives individual timestamps on the replay process clock. Report scheduling
delay and read duration separately. Confirmation includes both and cannot establish
the first instant of visibility. A stale, missing or wrong answer, probe failure, queue
overflow, empty selection or drain timeout fails the run. The workload report records
`write_probes` coverage and probe drain separately from throughput. A reader fixture
can check the harness but cannot demonstrate independent host placement or durability.

### Results

Replay checks integrity, full consumption or a timed transaction-complete prefix, binding and
value encoding, completion and each read's expected result count. Before delivering workload
operations in timed mode, replay verifies each block against the complete preflight scan.
**Matching counts do not prove values or order**; run [independent acceptance](validation.md#service-values)
for that.

| Output | Meaning |
| --- | --- |
| `REPORT` | Workload status, preflight summary, measurements, replay configuration and SHA-256 digests of the baseline report and index manifest |
| `REPORT.baseline.json` | Written after the baseline is validated and acknowledged; survives a later workload failure |
| `REPORT.events.jsonl` | Phase events and cumulative client/JVM samples; see [collection and interpretation](index-observability.md) |
| `REPORT.index-manifest.json` | Index binding, Trace digests, coverage, service description, build and replay configuration, for comparing services |

Use fresh report paths. A baseline report certifies only the baseline checks and ACKs.
The index manifest records `execution` as `standalone` or `observed`. The
[experiment runner](index-observability.md#evidence) passes its UUID as the optional
`OBSERVATION_ID` after the report path in `replay-service`. This requires a timed workload
and records the UUID as `observation_id` in the manifest. Only the supervisor can confirm
shutdown and publish a successful outcome.

For timed workloads, `result.workload.dispatch.workload_window` records the stop reason, UTC
start, monotonic window/total/tail seconds, actual admission-stop time, sent/completed primitive
operations and RPCs inside and after the cutoff, completed transactions and per-kind counts.
Live samples count a send once the local transport accepts it. Its API entry time determines
which side of the cutoff it belongs to, even when transport acceptance comes later.
`result.workload.operations_per_second` divides successful in-window completions by window seconds;
`operations` and `seconds` still describe the complete drained prefix. `source_operations`,
`committed_transactions`, private-context counts and last admitted/completed transaction IDs describe
that prefix. The sidecar's `last_source_version` is its actual completed version, not the full
input's terminal version. Ordinary RPC latency fields retain full latency for window-started calls,
even when they complete during the tail; `tail_write_latency` and `tail_search_latency` separately
measure calls first started after the cutoff. Early EOF is not a complete-duration experiment.

| Report field | Meaning |
| --- | --- |
| `basic_operations`, `completed_operations` | Primitive index operations, every batch member included |
| `target_calls`, `completed_responses` | Data RPCs sent and completed successfully |
| `sending_units` | Round-robin units; a ReadGroup may span several RPCs |
| `rpc_requests`, `rpc_by_kind` | Actual transport calls; one per WriteBatch |
| `write_batching` | Write RPCs, batched operations and the largest batch |
| `transactions` | Sent transactions, their completion counts, completed write prefix and latency |
| `request_bytes` | Serialized requests with batch envelopes and private writes, without transport overhead |
| `result_bytes` | Received value bytes before group deduplication |
| `checked_result_items` | Result counts checked, per read or per combined group |
| `private_context_reads`, `private_context_entries` | Reads carrying private writes, and those entries |
| `dependency_wait_seconds` | Time waiting for acknowledgements a read or same-key write needed |
| `snapshot_wait_seconds`, `same_key_wait_seconds` | Waiting at the sender for visible versions before a read, or for earlier writes to a key before a write batch. Their sum gives the dependency wait. |
| `snapshot_blocked_units`, `same_key_blocked_units` | Read units and write batches that encountered the corresponding dependency. Multiple wakeups count once. |
| `backpressure_seconds` | Time the global sender spent waiting for capacity, including for writes |
| `search_latency`, `search_latency_including_replay_waits` | Read latency without, and with, dependency and admission waits |
| `startup_prefixes` | Timed replay only. Validated completion and send times for equal prefixes of the RPC stream |
| `transport` | Opened channels, channel and response-worker limits and callback policy |

Compare startup at the same Trace position when changing admission. The inclusive read clock
starts as the sender accepts that operation. A blocked sender can defer even reaching the next
operation. To capture that delay, each prefix covers the first N RPCs, at multiples of 4,096
through 65,536. Both times are nanoseconds since the monotonic workload start. `sent_nanos`
records local transport acceptance of RPC N. `completed_nanos` records the last validated
success among RPCs 1 through N, including out-of-order completions. Only complete prefixes
appear. An immediate response may arrive before local acceptance is recorded. Match Trace
identity, projection, batching, RPC count, operation count and order checksum before comparing.
The checksum alone does not establish input identity.

A Scan streams chunks of at most 16,384 values or about 1 MiB; a larger single value travels alone
within the 32 MiB message limit.

## Service execution and statistics

Every service template sets `execution.read_threads`, `execution.write_threads` (16 and 32 in the
templates) and a fresh `statistics` JSONL path. These workers are separate from engine threads and
replay clients. A synchronous call holds a worker until it completes; an asynchronous write releases
it after submission and acknowledges when its future succeeds. Replay's `max_in_flight` bounds its
own requests; the service has no admission limit for other clients.

The service appends an initial sample, samples about every five seconds, and a pre-close sample
following drained persistence. Samples contain UTC milliseconds, monotonic timestamps, capture
duration, sequence, event, `backend`, `execution`, `service`, `engine`, `jvm` and `statistics`.
Sampling never flushes the engine. After native close, `STATISTICS.closed.json` records its outcome
and final object-operation counters for RocksDB-Cloud and SlateDB. Engine gauges end at pre-close.
See [observability](index-observability.md) for whole-process resources and phase attribution.

| Timing | Scope |
| --- | --- |
| `read_queue`, `write_queue` | Submission to worker start |
| `read_execute`, `write_execute` | Worker start to backend completion, including adapter and network waits |
| `private_get_execute` | A valid Get answered entirely by its private writes |
| `engine_get_execute` | A valid Get that reached the engine |
| `scan_execute` | A valid Scan, including the private and engine merge |
| `flush_call` | Explicit persistence at shutdown, failures included |

Service timings hold request/failure counts, cumulative microseconds and a `latency` histogram
using the same precision and fields as replay latency. Raw sparse buckets support interval
reconstruction; do not subtract percentiles. Parallel durations overlap, so they are neither wall
time nor CPU time. Invalid requests count only in the
queue and execute timings.

Engine measurements may be N/A. RocksDB-Cloud reports engine properties and SDK callback scopes;
SlateDB reports native metrics and completed logical `object_store` operations. Neither counts HTTP
requests or retries, and neither equals physical I/O. A SlateDB GET includes consuming, failing or
abandoning its body; a LIST or DELETE counts one stream from first poll to exhaustion or drop; a
partial error or early drop counts as incomplete; a HEAD that finds nothing counts as a failure.

Measurement failures never change business responses. An engine sampling error keeps the common
timings, logs the first error and retries; the cumulative `statistics.complete: false`, `failures`
and `first_error` record it. A JSONL write failure stops sampling. Shutdown still persists dirty
writes before reporting a measurement failure, and persistence errors take priority. Complete
measurements need successful persistence/close, a final `statistics.complete: true`, and
`STATISTICS.closed.json` with `complete: true`. Measurement errors in either artifact invalidate
complete accounting even when foreground replay passed.

## Persistence and reopening

Flushes follow the engine's own capacity, pressure and WAL policies; the service adds no
persistence deadline. Without a WAL, writes may stay volatile until an engine flush or a controlled
shutdown.

A controlled shutdown cancels open gRPC calls, waits up to 30 seconds for the transport to stop and
up to 30 more for accepted backend work, including asynchronous calls, then persists dirty writes
and writes the final statistics. A timeout never releases handles that active calls still use: the
backend closes only after every worker and storage call has exited.

`service.reopen: true` reopens a RocksDB-Cloud or SlateDB index and checks its stored value
encoding; the stored binding is checked when a call supplies one. Relive rejects the option.
`verify-service CONFIG BENCHMARK REPORT` then re-runs the Trace's snapshot reads and rejects Traces
without any. It does not force persistence, so finish a controlled shutdown before a clean-reopen
check. A clean reopen proves neither crash recovery nor cross-instance visibility.

## Backends

Native engine options live in the [backend templates](../config/index/). Every listed engine key is
required, unknown keys fail before storage opens, and settings not exposed keep their pinned
upstream defaults. Java and JNI builds must match. Local RocksDB serves generation, analysis and
validation only.

| Backend | Storage | Durable write ACK |
| --- | --- | --- |
| RocksDB-Cloud | `service.path` on local disk or EFS/NFS; SSTs and MANIFEST in S3. `keep_local_sst_files` controls local SST copies. | Synchronized WAL at `service.path`; recovery from the bucket alone loses writes still in the WAL. |
| SlateDB | WAL, SSTs and manifests in S3, with memory caches; no `service.path`. | Object-store WAL. |
| Relive | Segments on CFS/EFS, lower levels in S3, metadata in DynamoDB. | Forced segment append on CFS (`cfs_segment_append_fsync`). |

RocksDB-Cloud and SlateDB require `service.wal`: `true` acknowledges after the WAL (`ACK_WAL`),
`false` after the memory write (`ACK_MEMORY`), for baseline and workload alike. Buckets must exist.
The same ACK label on different storage layouts does not mean equal durability.

**RocksDB-Cloud's pinned filesystem has no-op file locks.** It uses EFS as an ordinary mount; run
one process per directory and object prefix and keep other writers out yourself, because a
successful open proves neither ownership nor fencing. The [NFS deployment
check](validation.md#nfs-deployment) assesses a real mount.

SlateDB uses the upstream S3 client and its conditional creates and updates for publication and
fencing; SIBench adds no locking or storage layer of its own, and only `s3://` is supported. At
startup an isolated probe checks conflicting creates, stale updates and retained values, then
deletes its object; a failure stops startup. The probe needs PUT, GET and DELETE and does not prove
cross-process fencing or remote durability.

Cache settings do not bound total memory: memtables, runtimes, metadata and clients use memory too.
RocksDB background flush and compaction settings of `-1` mean automatic, and explicit values
override `max_background_jobs`. SlateDB's compaction setting limits both coordinator and workers;
`runtime_worker_threads` sets the Tokio workers that run its WAL, flush, compaction and scan reads
(`-1` uses every visible core); `object_store_max_retries` retries whole storage operations,
separate from native HTTP retries and unrelated to business RPCs. Version lookups use bounded
cursors, so point-lookup Bloom filter gains cannot be assumed. The SlateDB template enables
`cache_scan_blocks` so these cursors can admit SST data blocks to the cache.

### Relive

Use `ReliveBackend.phased(clientConfig, count, value, phase)` with an identical writer
plan on both endpoints for a dedicated experiment. The normal constructor rejects a switch.

#### Diagnostic replay with an independent reader

Use one new, private trial YAML per attempt. Supply the same file to all three processes.
Set the same loading wait and request target in the client YAML. Leave the service queue
disabled. For example, the following trial enables combining only during replay.

```yaml
attempt: 12345678-1234-1234-1234-123456789abc
writers: 8
load_wait_us: 1000
replay_wait_us: 0
target_requests: 4
async_batch_rows: 8
reader_port: 14432
timeout_ms: 2000
seed: 77
one_in: 64
capacity: 128
lanes: 4
drain_seconds: 15
slow_ack_ms: 40
slow_limit: 20
```

Start the server with a new index and the reader on the other host after initialization.
Open a verified SSH tunnel from the replay host's loopback reader port to the reader's
loopback port. The reader accepts plaintext gRPC on IPv4 loopback only. Restrict local
access to the experiment. It opens the same index through `ReliveClient.openReader`.
The reader configuration must identify the same catalog, shard and mounted storage.
The CLI arguments below follow `java -jar build/sibench/sibench.jar` on each host.

```text
index-server CONFIG SERVICE_CONFIG RELIVE_TRIAL
relive-reader CLIENT_CONFIG RELIVE_TRIAL
replay-relive REPLAY_CONFIG BENCHMARK REPORT RELIVE_TRIAL
```

The sender checks the attempt and fixes one reader session before loading. The reader
receives the encoded key and snapshot without expected values. It returns the stored
version and value or an explicit tombstone. An absent version, replacement reader,
wrong answer or RPC deadline fails the attempt. Close the dedicated processes after
drain and verify shutdown separately.

Use a zero replay queue limit for synchronous replay. All arms load synchronously.
Only a drained baseline and confirmed writer switches allow activation of a queue.
The diagnostic runs separately from observed replay publication. Restrict comparisons
to identical complete inputs or separately verified equal prefixes.

The private `REPORT.probes.jsonl` starts with the trial and reader identity. Rows can
finish out of order. Join by ordinal. Each sampled RPC's oldest row lists every member's
offer, ordinal and selection. The report records the exact stream SHA-256. Probe capacity
covers queued and active calls. The optional slow-ACK sample uses offer-to-ACK age and
a separate extra-read budget, skipping extra reads when only one slot per lane remains.
Set both slow fields to zero to disable it. Required reads are never duplicated.
Report omissions separately. Only selected rows contribute to representative percentiles.
This diagnostic alone cannot verify physical host separation, retry history, actual writer
coverage or complete Trace-level freshness.

The [Relive client](../index/relive/README.md) runs embedded in the service, configured by its
[client YAML](../config/index/relive-client.yaml). `service.clients` opens independent clients that
share one bounded read cache. Requests use one shard and rotate among clients by default. See Relive's
[read architecture](../index/relive/docs/architecture.md#read).

Outside a phased trial, set `service.async_batch_rows: 8` in a separate service YAML
to enable the queue during both baseline and workload. Omit the field for synchronous
writes. Record the actual client build. Each idle client combines currently
available independent parts up to the configured limit (1–64 rows) and 64 KiB. A larger
caller part runs by itself. Use zero client group wait to avoid a second delay. Queue admission
can block service writes. Replay keeps its usual transaction, same-key and snapshot barriers.
The service submits split parts in sequence, waits for every full ACK before reporting success
and drains the queue before closing clients. A failed combined write can affect several RPCs.
Service RPCs, acknowledged parts (`write_parts`), client calls (`writes`) and forces are distinct
counts. Statistics include `async_batch_rows` (zero for synchronous writes).

Keys are stored as the hex of `00 ++ key`, which keeps unsigned order and empty keys; keys hold at
most 65,535 bytes and values 65,536. Batches split at 10,000 rows or about seven eighths of
`max_record_bytes` (7 MiB by default); each part is atomic, so a later failure can leave earlier
parts written. Relive acknowledges after a durable append (`ACK_WAL`), so flush does nothing.
Statistics aggregate all clients. Run Relive [maintenance](../index/relive/README.md#maintenance)
separately with the same client configuration; moving data to L1 needs `object_store`. Because that
job reads only the client YAML, the YAML, not the runtime, holds Relive's object-storage and
DynamoDB connections, with credential variable names as everywhere else. See [Relive
validation](validation.md#relive).

## Compare services fairly

For paired RocksDB-Cloud/EFS and SlateDB/S3 runs on HyBench and Sysbench Traces, use the
[primary-index performance evaluation protocol](index-evaluation.md).

Use one Trace, value encoding, index selection, replay configuration and outer CPU and memory budget
for every service. The templates use one AWS region: RocksDB-Cloud on EFS and S3, SlateDB on S3,
Relive on EFS, S3 and DynamoDB. RocksDB-Cloud on local disk is a different deployment, and equal
worker or cache settings alone do not make resources equal.

- Keep source, build and input identities, effective configurations, mount options, region,
  instance shape and same-run resource samples with every result.
- Apply CPU and memory limits to the whole process group or container: JVM, native memory, page
  cache and Relive maintenance.
- Include sealing, rotation, flush, compaction, backlog, drain, S3 traffic and DynamoDB capacity and
  throttling in sustained measurements; label foreground-only runs.
- Align cache conditions and repeat independent runs. Measure ACK latency, remote durability and
  cross-instance visibility separately, even when every service reports `ACK_WAL`.
- Run the [value and order oracle](validation.md#service-values) on every actual configuration.
  Scan-performance claims need Traces containing Scans, such as PostgreSQL or YCSB captures.
  PK-to-RowID Put/Get comparisons can use the Pixels primary-index projection without additional
  workloads.

[Replay plots](../graph/README.md) reject reports with mismatched Trace identities, value encodings,
version coverage, replay settings or ACK and WAL policies. Resource parity and recovery still need
their own evidence.
