# Index Service

Relive, RocksDB-Cloud and SlateDB implement the same
[index_service.proto](../proto/index_service.proto) requests and timestamp semantics. Backend
adaptation stays below the common service contract.

## Run a service

Build the selected [binding](build.md), configure [storage
connections](generate.md#selection-and-storage) and a [service template](../config/index/), then
start the service and replay from separate terminals:

```bash
java -jar build/sibench/sibench.jar index-server config/sibench.yaml config/index/rocksdb_cloud.yaml
java -jar build/sibench/sibench.jar replay-service config/sibench.yaml hybench-tp results/service.json
```

The runtime's `target.service` holds the gRPC `endpoint` and `value` (`row_id` or `locator`);
`target.secondary_indexes.enabled` selects index coverage. Backend, storage, WAL and worker settings
belong to the service configuration. State, object prefixes, reports and statistics paths must be
fresh unless explicitly reopening.

## Data interfaces

Keys and values are opaque bytes; empty values and prefix-related keys are valid. SIBench owns
business-key and RowID/Locator encoding. Client, service and persisted index must use the same
representation.

| RPC | Contract |
| --- | --- |
| Get | Exact key at `read_ts`; absent and present-empty are distinct. |
| Put | Key, caller-assigned `ts` and value. ACK follows visible application. |
| Delete | Key and `ts`; a selected tombstone hides older values while preserving historical reads. |
| Scan | Unsigned byte range `[start_key,end_key)` at `read_ts`; omitted endpoints are unbounded. Ascending unless reversed; `limit=0` is unlimited. Returns values in key order, preserving duplicates. |
| WriteBatch | Nonempty Put/Delete batch, validated before application. ACK follows every member. Failure may be partial; visibility and rollback are not atomic. |

Scan is server-streaming; other RPCs are unary. Timestamps and limits must fit a nonnegative int64.
Timestamp zero uses the ordinary ACK policy. The service allocates no revisions and exposes no
transaction, Describe or Flush RPC.

Put, Delete and WriteBatch return empty response messages. Successful gRPC completion is the write
ACK; failures use gRPC status and description. Get returns an optional value; Scan streams values.

### Read visibility

Reads select the newest version at or below `read_ts`. They see all writes acknowledged by that
service instance before the read was issued; concurrent writes need not be visible. Callers wait for
the ACKs required by their read point.

Reads may include ordered, unique-key `local_writes` with timestamp zero. Private Puts replace
snapshot values and Deletes hide them. Scan merges private entries inside its bounds before
direction and limit. Contexts are request-scoped, never persisted, and limited to 1,000,000 entries
and 32 MiB. The common Java layer supplies this visibility; native snapshots or batches alone do not
establish it. [Trace semantics](trace.md#operations-and-index-expansion) define source commits.

Unknown protobuf fields and invalid inputs fail with INVALID_ARGUMENT. Conflicting writes at one
key/timestamp are unsupported. Cancellation, deadlines and UNAVAILABLE can leave write outcomes
unknown; replay never retries them. ACK guarantees same-instance visibility; durability depends on
the backend and WAL policy.

## Binding and description

Replay sends `sibench-index-binding` (baseline/workload identities and index selection) and
`sibench-value-kind` metadata. A fresh index binds on first access and persists that identity and
value kind; mismatches fail. Ordinary callers may omit these headers. They are guards, not
authentication.

Every response, including an empty Scan, carries the exact same JSON IndexDescription in binary
`sibench-service-bin` metadata: backend, value mode, ACK level, WAL, durability and storage
location. Replay validates it and binds input, build, configuration and location in its reports.
`last_source_version` describes consumed input, not durability.

## Replay and measurement

One global sender preserves Trace order across all clients. A sending unit is a complete write batch,
ordinary read, or ReadGroup. Units route round-robin; a transaction can span clients and each client
can hold multiple RPCs in flight. Work-unit IDs retain provenance and do not select clients. Local
transport acceptance precedes the next send; service arrival, execution and completion may reorder.
Logical clients share persistent gRPC channels, assigned by client ID modulo the JVM's available
processor count. Channels are opened lazily and retained across baseline and workload; closing one
logical client cancels only its calls. The session owns channel shutdown. Client count still controls
logical routing and coverage, independently of the smaller transport pool.

Replay decodes ahead on one reader thread while the sender waits for ACKs. The handoff holds at
most two queued chunks, plus the chunks being produced and consumed. Each chunk targets at most
256 records/semantic members (including private writes) and 1 MiB of encoded bytes plus a per-member
allowance. An indivisible larger record travels alone under the Trace's existing bounds; these
targets are not a JVM heap limit. Decoding retains integrity checks and transaction/group boundaries.
Input errors reach the sender in order; cancellation joins the reader before replay exits. Elapsed
throughput includes reader startup and shutdown.

Ordinary unary response callbacks validate/count results and release dependencies directly on the
gRPC callback thread. Scan delivery and ReadGroup processing use a shared executor sized to the JVM's
available processors, keeping potentially large result processing off transport threads. Every
response still checks the deployment description. Client shutdown cancels calls and drains channels
before retiring this executor.

The same rules apply to every backend:

- The sender batches consecutive Put/Delete operations within one transaction, bounded by
  `write_batch_operations` and `write_batch_bytes`. Reads, transaction ends and warmup boundaries
  end a batch. Baseline writes use the same limits. The byte bound includes protobuf envelopes and
  reserves the larger supported value encoding (16-byte Locator); an oversized single write fails.
  A single write uses Put/Delete; two or more use WriteBatch. Clients never hold partial batches.
- All baseline ACKs drain before workload dispatch. A later write to the same physical key waits for
  the preceding write ACK, including across clients. A snapshot read waits for all earlier writes
  at or below `read_ts`. While the head waits, no later request may overtake it.
- All requests of one transaction are sent before the next transaction starts sending. Transaction
  boundaries do not drain responses: independent transactions can overlap. SIBench tracks write
  completion across every batch/client before admitting dependent reads; this supplies no server-side
  transaction or atomic rollback. A failed or uncertain write stops replay without retry.
- `max_in_flight` counts primitive operations, including every write-batch and ReadGroup member.
  `write_batch_operations` must fit this limit. Each complete ReadGroup must also fit; its members
  use individual RPCs and combine [as Trace defines](trace.md#operations-and-index-expansion).
  Group result storage may be proportional to the returned data.

Read/write latency is per RPC, from client API entry to final response, including serialization.
One WriteBatch contributes one sample, never one sample per member or a divided batch latency.
Dependency, admission and batch-assembly waits count in elapsed throughput time, outside RPC latency.
Scan ends at normal stream completion; partial results followed by failure are unsuccessful. Warmup
counts Trace operations in input order; warmup and failed requests have no successful latency samples.
Transaction latency runs from its first client API call until every response validates, including
intervening replay waits; empty transactions and transactions touching warmup have no latency sample.
Source markers have no RPC or latency. Mean/max retain nanoseconds; p50/p95/p99 are nearest-rank
upper bounds, exact below 2048 ns and within 1/1024 relative quantization error above.

## Results and failure handling

Replay checks integrity, full consumption, binding/value mode, completion and native expected
counts. **Matching counts do not certify values or order.** Run [independent
acceptance](validation.md#service-values) for those properties.

| Output | Meaning |
| --- | --- |
| `REPORT` | Workload status, measurements and input/build/configuration binding. |
| `REPORT.baseline.json` | Published after baseline validation and ACK drain; survives a later workload failure. |
| `REPORT.index-manifest.json` | Index/input identity and service settings used for comparison. |

Use fresh paths. No report authorizes resuming a replay. A baseline report certifies neither stored
values, workload completion nor maintenance drain.

| Report field | Unit or scope |
| --- | --- |
| `basic_operations`, `completed_operations` | Primitive index operations, including every batch member. |
| `target_calls`, `completed_responses` | Sent and successfully completed data RPCs. |
| `sending_units` | Round-robin routing units; a ReadGroup may contain several RPCs. |
| `rpc_requests`, `rpc_by_kind` | Actual transport calls, including one RPC per WriteBatch. |
| `write_batching` | Write RPC/batch counts, batched operation count and largest batch. |
| `transactions` | Sent transactions, write/all-response completion counts, completed write prefix and latency. Version gaps are preserved. |
| `request_bytes` | Serialized requests, including batch envelopes and private contexts; excludes transport overhead. |
| `result_bytes` | Received value bytes before group deduplication; excludes response envelopes. |
| `checked_result_items` | Ordinary or combined-group result counts checked. |
| `private_context_reads`, `private_context_entries` | Read members carrying private contexts, and their entries. |
| `dependency_wait_seconds` | Waiting for write ACKs required by snapshot reads or later writes to the same key. |
| `search_latency_including_replay_waits` | Dispatcher arrival to response, including dependencies and admission waits. `search_latency` excludes these waits. |
| `transport` | Phase-level opened channel count, channel/response-worker limits and callback execution policy. |

Scan flow control emits chunks of at most 16,384 values or about 1 MiB. A larger value may travel
alone within the 32 MiB message bound; oversized payloads fail.

## Service execution and statistics

Every service configuration requires `execution.read_threads`, `write_threads` and a fresh
`statistics` JSONL path. The templates use 16 read and 32 write workers. These are common service
workers, independent of engine workers and replay clients. Synchronous calls occupy a worker until
completion; asynchronous writes release it after submission and ACK only after the future succeeds.
Submission threads do not bound outstanding asynchronous work; replay's `max_in_flight` bounds its
own requests. There is no service-wide admission limit for unrelated clients.

Samples approximately every five seconds and at drained shutdown contain `time_millis`, `backend`,
`execution`, `service`, `engine` and measurement-health `statistics`. Sampling never flushes the
engine. Use the final drained sample for complete counters; concurrent samples are approximate.

| Common timing | Scope |
| --- | --- |
| `read_queue`, `write_queue` | Submission to worker start. |
| `read_execute`, `write_execute` | Worker start to backend completion, including adapter/network waits. |
| `private_get_execute` | Valid Get resolved entirely from its private context. |
| `engine_get_execute` | Valid Get requiring engine lookup. |
| `scan_execute` | Valid Scan, including any private/engine merge. |
| `flush_call` | Explicit shutdown persistence, including failures; engine-triggered flushes are separate. |

Timings contain counts, failures, cumulative microseconds and percentile upper bounds; `bytes` is
unused. Parallel durations overlap and are neither wall time nor CPU time. Invalid requests do not
enter the three read-path histograms.

Engine measurements may be absent (N/A). RocksDB-Cloud exposes engine properties and SDK callback
scopes. SlateDB exposes native metrics and completed logical `object_store` operations. Neither
measures HTTP request counts or HTTP-only latency; SDK retries are not separately counted. Do not
equate the two counters with physical I/O.

SlateDB GET timing includes body consumption, failure or abandonment; bytes count actual delivered
data. LIST/DELETE count one consumed stream from first poll to exhaustion/drop, regardless of pages
or objects; unpolled streams are uncounted. Partial errors and early abandonment count as
incomplete, including their latency. Successful write bytes are payload size; HEAD NotFound counts
as failure. These counters are distinct from business-request failures.

Measurement errors do not change business responses. Engine sampling errors retain common timings,
log the first error and retry later; cumulative `statistics.complete: false`, `failures` and
`first_error` retain the failure. JSONL output failure stops appending. Controlled shutdown still
persists dirty writes, then reports measurement failure. Persistence errors take priority. Require
successful shutdown and a final `statistics.complete: true` alongside the replay report for complete
measurements.

## Persistence and reopening

Runtime flushes follow the engine's capacity, pressure and WAL policies. Without WAL, writes may
remain volatile until an engine-triggered flush or controlled shutdown; there is no service-imposed
persistence deadline. RocksDB-Cloud uploads SSTs as it flushes, without a service time bound.

Controlled shutdown waits up to 30 seconds each for transport and execution, including asynchronous
calls, then persists dirty writes and records final statistics. Failed writes may have partially
applied and still require persistence. Timeouts never free handles used by active calls. The owner
closes the backend only after workers and storage calls exit, preserving persistence and cleanup
errors. Engine-close I/O after the final sample lies outside that sample's scope.

`service.reopen: true` validates the persisted binding and value kind. `verify-service CONFIG
BENCHMARK REPORT` rechecks original snapshot queries and rejects query-free Traces. It does not
force persistence: complete controlled shutdown before a clean-reopen check. Clean reopening does
not establish crash recovery or cross-instance visibility. Physical version GC and unknown-outcome
retry are unsupported.

## Backends

Local RocksDB serves generation, analysis and validation; the selectable services are Relive,
RocksDB-Cloud and SlateDB. Native options live in [backend YAML](../config/index/); listed engine
keys are required and unknown keys fail before opening storage. Java and JNI builds must match.
Unexposed settings retain pinned upstream defaults.

| Backend | Storage | Durable write ACK |
| --- | --- | --- |
| RocksDB-Cloud | `service.path` on local disk or EFS/NFS; SSTs/MANIFEST in S3. `keep_local_sst_files` controls local SST retention (default false). | Synchronized WAL at `service.path`; bucket-only recovery cannot recover unuploaded WAL writes. |
| SlateDB | Native AWS S3 WAL, SSTs and manifests; memory caches, no database path or disk mirror. `service.path` is rejected. | Object-store WAL persistence. |
| Relive | Native CFS/EFS segments, S3 lower levels and DynamoDB metadata. | Forced segment append on CFS (`cfs_segment_append_fsync`). |

Both cloud services require `service.wal`; true declares `ACK_WAL`, false declares memory-visible
`ACK_MEMORY`. It applies to baseline and workload writes. Clean persistence flushes RocksDB-Cloud
SSTs/MANIFEST or SlateDB L0 SSTs. Buckets must exist. Storage layouts and shared ACK labels do not
establish equivalent durability.

RocksDB-Cloud uses EFS as an ordinary mounted path; SIBench adds no EFS implementation or engine
patch. **Its pinned filesystem's LockFile/UnlockFile are no-ops.** Run exactly one process per
directory and object prefix and exclude overlapping writers externally. A successful open proves
neither ownership nor fencing; use the [NFS deployment check](validation.md#nfs-deployment) to
assess the actual mount.

SlateDB uses the upstream S3 client and native conditional create/update for publication and
fencing. SIBench forwards conditions without extra HEAD requests, lock emulation or another storage
layer. Only `s3://` is supported. An isolated startup probe checks conflicting creates, stale
updates and retained values, then deletes its object; failure rejects startup. It needs
PUT/GET/DELETE and counts toward startup measurements. The probe does not certify cross-process
fencing or remote durability.

Cache settings are not total RSS limits. Memtables, runtimes, metadata and clients also consume
memory. RocksDB background flush/compaction `-1` means automatic; explicit limits override
`max_background_jobs`. SlateDB's compaction setting controls both coordinator and worker limits; its
async runtime has no threads of its own, so `runtime_worker_threads` sets the Tokio workers that run its WAL,
flush, compaction and scan reads (`-1` = all cores visible to the process). Its `object_store_max_retries` is an outer operation retry
count, separate from native HTTP retries and unrelated to unknown-outcome business RPC retries.
Version lookups use bounded cursors; point-lookup Bloom benefits cannot be assumed.

### Relive

The [Relive client](../index/relive/README.md) runs embedded in the service. The [client
YAML](../config/index/relive-client.yaml) owns storage and metadata settings. `service.clients`
opens independent clients sharing one bounded read cache; requests rotate among them and use one
shard. Initial writes wait for segment eligibility; spares prepare in the background. See the
upstream [read architecture](../index/relive/docs/architecture.md#read).

Keys encode as hex of `00 ++ key` to preserve unsigned order and empty keys. Limits are 65,535 key
bytes and 65,536 value bytes. Batches split at 10,000 rows or about seven eighths of
`max_record_bytes` (7 MiB by default). Each part is atomic; later failure may leave earlier parts
written. The adapter does not retry. Private writes remain request-scoped. Callers without binding
reserve `ordinary-callers` and their value mode on first access; a different Trace then fails.

Relive reports `ACK_WAL`; `flush` is a no-op because writes wait for durable append. Statistics
aggregate clients and process-wide cache/I/O measurements. Run upstream
[maintenance](../index/relive/README.md#maintenance) separately with the same client configuration;
lowering to L1 needs `object_store`. See [Relive validation](validation.md#relive).

## Comparison requirements

Use one immutable Trace, value mode, index selection, replay settings and external CPU and memory
budget across services. Templates select one AWS region: RocksDB-Cloud with EFS/S3, SlateDB with S3,
Relive with EFS/S3/DynamoDB. RocksDB-Cloud on local disk is a separate deployment. Equal worker
counts or caches alone do not establish resource parity.

- Keep source/build/input identities, effective configs, mount options, region,
  instance shape and same-run resource samples with each result.
- Apply CPU/memory limits to the complete process group or container, including JVM,
  native allocations, page cache and Relive maintenance.
- Include sealing, rotation, flush/compaction, backlog, drain, S3 traffic and DynamoDB
  calls/capacity/throttling in sustained measurements. Label maintenance-disabled
  foreground-only runs separately.
- Align cache conditions and repeat independent runs. Compare memory and durable ACKs
  separately; measure ACK latency, remote persistence and cross-instance visibility
  separately even when every service reports `ACK_WAL`.
- Run the [value/order oracle](validation.md#service-values) on each actual configuration.
  Include PG/YCSB Scan and Delete workloads: Pixels Get/Put alone does not cover them.

[Replay plots](../graph/README.md#replay-performance) reject mismatched Trace identities, value
modes, source-version coverage, replay settings and ACK/WAL policies. Deployment resource parity and
recovery still require independent evidence.
