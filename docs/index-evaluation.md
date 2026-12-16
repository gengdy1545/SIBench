# Primary-index performance evaluation

Compare RocksDB-Cloud on EFS and S3 with SlateDB on S3 using the same immutable HyBench or
Sysbench Trace. Load the full baseline, then measure a fixed workload window with WAL enabled
throughout. This protocol covers versioned primary-key-to-RowID lookups and updates. Keep
secondary indexes, Scans and recovery experiments separate. Use the
[observed runner](index-observability.md) for one timed experiment at a time.

## Question and comparison boundary

Compare application-visible throughput, WAL-enabled write ACK latency, engine reads, maintenance
and resource consumption for embedded index engines backed by managed persistent storage.

| Deployment | Persistent storage | Write completion in the current adapter |
| --- | --- | --- |
| RocksDB-Cloud + EFS + S3 | The database directory on EFS, plus its S3 prefix | WAL enabled and synchronized at `service.path` before ACK |
| SlateDB + S3 | Its S3 prefix | Native write completion followed by `await_durable()` on the object-store WAL |
| Relive | EFS segments, S3 objects and DynamoDB metadata | Forced segment append; maintenance has a separate resource cost |

The common gRPC service is a measurement wrapper around an embedded engine or client. Its JVM,
native memory, caches and background workers are disposable compute, but their costs still count.
This experiment assesses an architecture with managed persistent storage and replaceable clients;
it does not establish Lambda deployment, scale-to-zero operation or automatic failover. Place all
backend persistent state on the declared managed storage. Keep input files, harness logs and
reports on local disk outside the backend's measured storage.

RocksDB-Cloud with `keep_local_sst_files: false` still creates files through its filesystem. Putting
the database directory on EFS can therefore charge EFS for temporary SST creation and other I/O,
not just WAL writes. Measure that traffic. RocksDB-Cloud's WAL is not uploaded, which is why EFS
is part of this deployment. The implementation owners are
[RocksDB-Cloud JNI](../src/main/native/index/rocksdb_cloud/rocksdb_cloud_jni.cc),
[SlateDB JNI](../src/main/native/index/slatedb/src/lib.rs) and the
[Index Service contract](index-service.md#backends).

When using storage microbenchmarks to interpret a run, keep their identities and environment
snapshots with the evidence. Compare observed ACK latency with WAL synchronization and batching,
and compare engine reads with cache and network activity. Track background maintenance throughout.
Component percentiles cannot be summed to predict end-to-end latency.

## Register and validate the inputs

Keep an input registry with the experiment. Record the storage URI, region, manifest SHA-256,
source identity and full baseline and workload counts for each Trace. Retain the manifest itself.
A changed manifest is a different input. Record the selected input and backend combinations,
repetitions, order, duration and resource limits with the run settings.

Use complete Pixels CDC Traces with a primary-only projection and `row_id` values. Their Put/Get
operations include primary-key resolution during CDC application. They measure index access
during ingestion. Source SQL query performance requires a separate measurement.

Keep source snapshots and private contexts intact. A Get's `local_writes` preserves an earlier
write visible within that transaction, including an intermediate RowID that is absent from the
final coalesced writes. For a point Get with a private value, the common Java adapter returns that
value without an engine lookup. This is part of the existing replay semantics, not a reason to
reject or alter the workload.

The manifest's `transaction_local_search_members` is broader than the number of requests with
nonempty `local_writes`: [CommittedOperations](../src/main/java/org/sibench/trace/CommittedOperations.java)
also counts snapshot searches after a transaction has performed a mutation. Do not derive a
private-read percentage or an engine-bypass percentage from that counter. Use the decoded
`private_context_reads` and runtime `private_get_execute`/`engine_get_execute` counts instead.
These are explanatory breakdowns of the same primary experiment. An engine Get can hit memory,
so its count is not an S3 GET count either.

Fetch each input once, using [verified input transfer](generate.md#move-inputs-between-hosts), onto
storage outside EFS. Match the manifest hash to the registry and run `check-replay` with the
exact runtime configuration used for replay. This checks the protobuf data as well as the
manifest. Budget space separately for index state, reference state, temporary files and reports.

## Freeze a common deployment

Copy the [runtime](../config/sibench.yaml) and the backend templates for
[RocksDB-Cloud](../config/index/rocksdb_cloud.yaml) and [SlateDB](../config/index/slatedb.yaml)
into each run directory. Select one benchmark, point `trace.directory` at the verified input
and disable generation and upload. Set `target.secondary_indexes.enabled` to `false` and use
`row_id` in both the target and service. Enable `service.wal` and check for `ACK_WAL`.

Match the replay clients, in-flight and batch limits, RPC deadline, service worker counts,
[workload and drain durations](index-service.md#workload-duration) and outer resource limits.
Keep CPU affinity and quota, JVM heap limits, native allocations, filesystem helpers and charged
page cache within the recorded resource budget. Measure total memory separately from configured
cache capacity. Record the JVM's visible processor count.

Versioned Gets use a bounded native cursor in
[VersionedIndexBackend](../src/main/java/org/sibench/adapters/VersionedIndexBackend.java).
Consequently SlateDB's scan cache admission applies to PK lookups. The SIBench template enables
`cache_scan_blocks: true` so that repeatedly accessed SST data blocks can enter the configured
cache. It does not eliminate cold reads or guarantee a cache hit. Keep `false` only as a labeled
diagnostic. Match runtime workers to the service allocation and verify the resolved count in
the constrained process.

Set `object_storage.aws` for the selected region and endpoint. Keep credential variable names
in YAML and supply values through each process environment. Check that temporary credentials
cover startup, baseline, workload, maintenance and shutdown.

Allocate a fresh database path, object prefix, statistics path and report directory for each run.
Keep outputs outside all input prefixes. Verify that RocksDB-Cloud's `service.path` resolves to
the intended EFS filesystem, including its mount identity and options.

Record EFS Regional/One Zone, throughput/performance mode, storage class, lifecycle settings,
mount-target AZ and mount options. Use the evaluated same-AZ EFS path where possible, with the
[AWS recommended mount settings](https://docs.aws.amazon.com/efs/latest/ug/mounting-fs-nfs-mount-settings.html).
The mount and synchronization settings define the measured write path; this experiment does not
independently certify the storage's durability guarantees.

RocksDB-Cloud's pinned filesystem does not enforce file locks. Run exactly one service process per
directory and object prefix, with fresh state for every pass. This is an isolation requirement for
the measurements, not a fencing or takeover experiment.

## Configuration review and qualification

Review the complete path from YAML through
[CloudEngineOptions](../src/main/java/org/sibench/adapters/CloudEngineOptions.java), the Java
stores and their JNI implementations. The engine source identities for this protocol are
RocksDB-Cloud `20a0918820ef89d71f4a059da4864db66678c38b` and SlateDB
`83fb3c827dee0f27d3e5b388e7a01e219307d9af`. Build copies use those gitlinks; do not substitute the
latest release's defaults. The RocksDB-Cloud patch changes SDK build discovery, not engine options;
the SlateDB binding builds with the `aws`, `foyer`, `lz4` and `wal_disable` features.

The tables below describe the public templates and relevant pinned defaults. Record actual
values and allocation-dependent overrides with each experiment. A change to a shared setting
requires matching runs on both backends.

### RocksDB-Cloud

| Settings | Reviewed behavior | Experiment decision |
| --- | --- | --- |
| `service.wal: true` | JNI sets `disableWAL=false` and `sync=true` for single writes and native batches | Required for baseline and workload; do not use an asynchronous WAL variant |
| `service.path`, `keep_local_sst_files: false` | WAL and temporary files use the EFS database directory; retained SST data is read from S3 | Verify the real mount and count both EFS and S3 I/O; keeping SSTs on EFS is a different deployment |
| `compression: lz4`, `bottommost_compression: inherit` | LZ4 applies without a separate bottom-level codec override | Keep; check the built library's codec support and retained engine OPTIONS/log evidence |
| `block_cache_bytes: 1073741824`, `block_size_bytes: 4096` | 1-GiB data-block cache, 4-KiB target blocks; cursors retain the native cache-filling default | Keep; distinguish cache capacity from total memory and observed hits |
| `write_buffer_size_bytes: 67108864`, `max_write_buffer_number: 2`, `min_write_buffer_number_to_merge: 1` | Two 64-MiB configured buffers, with no requirement to accumulate several immutable buffers before flushing | Start here; if buffer exhaustion stalls writes, compare 2 versus 4 buffers under the same process cap before freezing the configuration |
| `max_background_jobs: 5`, `max_background_flushes: -1`, `max_background_compactions: -1` | Automatic allocation and scheduling remain active | Keep; inspect actual flush/compaction work and backlog, not just the configured maximum |
| `pipelined_write: false` | Native default write pipeline; synchronized WAL writes can still be grouped | Keep as the named reference; test `true` only if the write path is the observed bottleneck, with WAL unchanged |

At this pin, `max_background_jobs: 5` with both overrides at `-1` allows one flush and up to four
compactions; the scheduler can use only one compaction until pressure requires more. Opening the
database expands the native pools accordingly. A five-job budget does not mean five always-active
threads. See the pinned [background scheduler](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/db/db_impl/db_impl_compaction_flush.cc)
and [open-time allocation](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/db/db_impl/db_impl_open.cc).

The binding does not enable a Bloom filter or put all table metadata into the 1-GiB data cache.
The pinned [table defaults](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/include/rocksdb/table.h)
retain index metadata in table readers, and
[options](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/include/rocksdb/options.h)
leave `max_open_files=-1`. Large-input metadata memory therefore needs measurement. These options
are not exposed in the current service YAML; adding arbitrary keys will fail validation. Since
versioned lookups use iterators, do not assume adding a point Bloom filter would improve them.

### SlateDB

| Settings | Reviewed behavior | Experiment decision |
| --- | --- | --- |
| `service.wal: true` | Single and batch writes wait for `await_durable()` after the native write | Required for baseline and workload |
| `cache_scan_blocks: true` | Allows the bounded cursor used by versioned Gets to admit fetched data blocks | Keep the SIBench template default; `false` is an explicit diagnostic, not the primary cache policy |
| `block_cache_bytes: 1073741824`, `metadata_cache_bytes: 134217728`, `block_size_bytes: 4096` | Separate Foyer caches for 1-GiB data and 128-MiB metadata, with 4-KiB SST blocks | Keep within the same outer memory cap as RocksDB-Cloud; account for both caches |
| `compression: lz4` | The DB and its embedded compactor share the configured SST format | Keep; the embedded worker's separate default struct does not turn compaction output into an uncompressed comparison |
| `flush_interval_millis: 10` | Periodic WAL flush policy; ACK additionally waits for the actual object-store completion | Keep the selected policy fixed across inputs and repetitions |
| `l0_sst_size_bytes: 67108864`, `max_unflushed_bytes: 1073741824` | 64-MiB memtable flush target; a 1-GiB unflushed-data backpressure threshold covering WAL/memtable queues | Keep initially; these are not equivalent to RocksDB's buffer-count controls or a total RSS bound |
| `max_concurrent_compactions: 4` | Applied to both the coordinator and its embedded worker | Keep; measure background CPU, I/O and backlog under the common CPU cap |
| `runtime_worker_threads` | Tokio workers run native asynchronous tasks | Record the effective worker count separately from compaction concurrency |
| `object_store_max_retries: 3` | Three wrapper-level retries, in addition to the underlying HTTP retry policy | Keep and record errors; do not treat it as three HTTP attempts or match it numerically to the C++ SDK |

The pinned [settings and scan options](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/config.rs)
keep L0 limits at eight SSTs globally/per key, four L0 upload slots and a default one-block scan
fetch. The embedded compactor also allows subcompactions; four compaction jobs do not imply four
threads or four requests. Keep these defaults recorded rather than inventing unsupported YAML
controls. The [DB builder](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/db/builder.rs)
passes the shared SST format and cache into the embedded compactor and applies the DB retry
wrapper to background components.

### Background scheduling and implicit defaults

WAL upload, memtable flush, compaction scheduling, result publication and garbage collection are
different mechanisms. Matching their intervals numerically would not make the engines comparable.
Both engines keep automatic compaction enabled. The following values come from the pinned source,
not example configuration snippets, which can differ from `Default` implementations.

| Component | Effective setting or behavior | Decision and evidence to retain |
| --- | --- | --- |
| SlateDB WAL uploader | 10-ms timer, but the WAL handler awaits each upload in sequence and skips an empty buffer | Keep; 10 ms does not guarantee 100 PUTs/s or 10-ms ACKs. Measure actual flush cadence, bytes and waiting time |
| SlateDB memtable flush | 64-MiB size target plus `max_wal_flushes_before_l0_flush=4096` | Keep both limits. Shorter WAL intervals can reach the count trigger earlier and produce smaller L0 SSTs; 4096 counts actual WAL progress, not timer ticks or a fixed 40.96-second deadline |
| SlateDB L0 admission | Eight SSTs globally and per key, counting reserved upload slots; four concurrent L0 upload slots | Keep initially. Inspect L0 occupancy, unflushed bytes and write stalls together; four upload slots do not mean four total S3 requests |
| SlateDB compaction scheduling | Coordinator `poll_interval=5s`; embedded worker `compactions_poll_interval=5s`, with ±50% jitter | Retain upstream defaults pending pilot evidence. Eligible work can wait at both stages; if L0 stalls coincide with idle compaction capacity, qualify shorter polling before a capacity claim |
| SlateDB compaction publication | `commit_compacted_interval=1s`; writer `manifest_poll_interval=1s`; a stalled L0 also triggers manifest refresh | Keep initially. A finished upload is not immediately a freed L0 slot; inspect completed-but-unpublished jobs and manifest visibility |
| SlateDB compaction shape | Size-tiered scheduler: 4–8 sources, size ratio 4; sorted-run consolidation threshold 0; trivial moves and experimental incremental compaction disabled | Keep the supported default strategy; record sorted-run count and read/write amplification. Forcing consolidation or trivial moves changes the algorithm's tradeoff |
| SlateDB compaction resources | Four coordinator/worker jobs, up to four subcompactions per job; 256-MiB output target; 2-MiB read-ahead × four fetch tasks per input SST | Keep within the process cap; this can consume substantially more memory and I/O than four threads. Diagnose CPU throttling and foreground I/O contention before increasing concurrency |
| SlateDB background liveness | Worker heartbeat 10s, reclaim timeout 30s, manifest update timeout 300s | Keep; these are liveness/retry controls, not compaction throughput intervals. Record job reclamation and metadata conflicts |
| SlateDB obsolete-file collection | Default GC interval 600s, minimum age 300s, compactor checkpoint lifetime 900s; WAL-fence deletion is dry-run | Keep retention protections. Expired files can remain beyond the observation window; separate live data from retained obsolete state |
| RocksDB-Cloud compaction scheduling | Automatic leveled compaction; L0 trigger 4 files, slowdown 20, stop 36; subcompactions 1 | Keep and monitor pending compaction bytes, L0 and immutable memtables. Ordinary compaction is pressure-driven, not a WAL-period timer |
| RocksDB-Cloud compaction shape | 64-MiB target SST, 256-MiB level-base target, level-size multiplier 10; no compaction filter | Keep. These are distinct from SlateDB's size-tiered runs; identical file counts or compaction job limits do not imply identical work |
| RocksDB-Cloud file retention | Delayed cloud-file deletion 1 hour; optional bucket-scanning purger disabled by upstream default | Keep; ordinary obsolete-file deletion remains separate from the purger. Inventory retained objects rather than equating stored bytes with live index bytes |
| Memory, caches and reads | No local disk mirror for SlateDB; RocksDB-Cloud retains WAL/temporary files on EFS, with table metadata outside the data cache; both use bounded cursors for versioned Gets | Keep caches and all auxiliary memory inside the common cap. Preserve LZ4 and cursor cache admission; a point Bloom filter is not a demonstrated fix for this lookup path |
| Native I/O and retries | Different SDK connection pools, HTTP retries/timeouts and object-operation counters; SlateDB adds three wrapper retries | Retain native transport policies and report observable attempts/errors. Do not equate retry counts, add nominal intervals to predict p99, or price logical counters as exact HTTP requests |

The scheduling paths are in the pinned SlateDB
[coordinator](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/compactor.rs),
[worker](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/compaction_worker.rs),
[WAL writer](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/wal/slatedb/writer.rs),
[manifest writer](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/memtable_flusher/manifest_writer.rs)
and [garbage collector](https://github.com/slatedb/slatedb/blob/83fb3c827dee0f27d3e5b388e7a01e219307d9af/slatedb/src/garbage_collector.rs).
RocksDB-Cloud's additional values are in its pinned
[advanced options](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/include/rocksdb/advanced_options.h)
and [cloud filesystem options](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/include/rocksdb/cloud/cloud_file_system.h).

The service YAML exposes only supported engine options. Record implicit scheduling delays when
interpreting maintenance stalls. Keep the chosen WAL interval fixed during baseline and workload.
The configured timer controls batching, while the adapter also waits for durable completion.

SlateDB's [official tuning guide](https://slatedb.io/docs/operations/tuning/#write-performance)
states that shorter intervals reduce durable-write waiting at the cost of more object-store PUTs.
Its [configuration reference](https://docs.rs/slatedb/latest/slatedb/config/struct.Settings.html#structfield.flush_interval)
asks users to choose according to latency and API-cost tolerance; the interval excludes network
latency. Its [separate-WAL RFC](https://slatedb.io/rfcs/0009-separate-wal/#motivation) also explains
that lowering the interval cannot remove the underlying object store's latency. Thus 10 ms sets a
shorter nominal batching delay, not a 10-ms durable-ACK target. Scheduling,
queueing, upload completion and retries can all extend ACK latency.

### Qualify the settings

Use small paired runs to check the resource allocation and identify bottlenecks. Keep each
run's input, configuration and evidence. For diagnostics, vary one setting at a time and
measure the effect under matched conditions.

| Symptom | Check |
| --- | --- |
| Slow reads | Private and engine Get counts, cache admission, object reads and network contention |
| Longer write ACKs | Batch sizes, WAL flush cadence, request counts and write worker queues |
| Write stalls | Memtable pressure, L0 growth, pending compaction bytes and worker activity |
| Growing maintenance backlog | Post-workload flush and compaction progress, outstanding bytes and shutdown cost |
| Low service utilization | Replay CPU and GC, client admission, dependency waits and transport activity |
| Resource pressure | Cgroup throttling, charged page cache, peak RSS and network limits |

Both JNI write paths hold a service write worker while waiting for native completion. Periodic
WAL flushing combined with synchronous write workers and trace dependencies can restrict
outstanding durable writes. Increasing logical clients or the admission window
alone does not remove that limit. Retain the queue and execute measurements to identify it.

The gRPC deadline does not bound the complete lifetime of a native I/O call. The pinned
RocksDB-Cloud [AWS configuration](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/cloud/aws/aws_retry.cc)
has its own connection/request timeouts and retry policy. Keep the common RPC deadline fixed,
stop a pass after an uncertain outcome, and retain outstanding-I/O and shutdown evidence. Do not
make one backend appear reliable by increasing only its deadline or omitting failed requests.

## Run the experiment

Run one pass at a time. Finish maintenance observation, stop both processes and verify shutdown
before starting the next pass. Separate setup, workload, drain, maintenance and shutdown limits.

Pair runs by input and repetition, alternate backend order, and record a fixed random seed for
input ordering. Store additional repetitions and show their median and range; do not select the
best run. A failed run remains evidence, and its reason must be resolved before an expensive rerun.

### Basic correctness

Run [IndexServiceCheck](validation.md#service-values) against a fresh instance of each actual
deployment as a protocol sanity check. Use a separate fresh instance and a small sealed Trace for
`ServiceValueCheck`, which mirrors replay into an independent local reference and checks exact
values and ordered scan results. Validate each engine configuration used in a reported comparison.
Budget the reference separately and never use oracle-instrumented latency as engine performance.

Restrict the value-check claim to the input actually checked. Ordinary performance replay checks
result counts, not exact RowIDs; keep that distinction in the report. For a separate reduced
correctness fixture, export and validate a Trace with its full baseline and complete transactions;
the runtime cutoff is not a reduced-Trace exporter or a resume facility.
Do not truncate protobuf files or use a timed kill as a valid reduced Trace.

### One primary pass

1. Record the environment, limits, effective configuration and startup-to-ready time. Keep native
   maintenance enabled throughout.
2. Run the [observed experiment](index-observability.md) with the selected workload limit. Keep
   the baseline's cache state and maintenance backlog. The workload starts after all baseline
   ACKs, without an intervening forced flush or compaction.
3. Require the complete configured window and a successful drain of the admitted prefix. Report
   window and tail separately. Early input exhaustion makes the pass unsuitable for a fixed-duration
   comparison. Preserve the baseline report if the workload fails.
4. Observe maintenance for the configured duration. Record the remaining backlog and observation
   end condition. Stable counters alone cannot establish quiescence.
5. Retain the final statistics, close result, exit codes and shutdown time. Use the published
   report only after verification succeeds.

Do not call the primary pass a steady-state or cold-cache measurement. It contains a growing index,
and both process caches and EFS client caches can reflect the preceding baseline. A new JVM clears
its own caches but not the host's NFS page cache. Keep the baseline-to-workload transition and run
order matched, and label the remote service's cache state unknown.

### Interpret bottlenecks

Measure actual batch sizes because reads and transaction boundaries can split writes. Logical
clients share channels. In-flight limits apply to primitive operations, and dependency waits
and service workers also constrain concurrency. Replay performs one bounded pass without pacing.
A fixed duration alone cannot establish steady state.

If replay CPU or decoding limits progress, use the existing
[DriverCapacityCheck and BaselineCapacityCheck diagnostics](validation.md#diagnostics) to isolate
sender/transport costs under matched limits. Their synthetic receiver results are diagnostics, not
backend throughput or a proven sender ceiling. A common driver bottleneck can mask backend
differences and must be reported before ranking the engines.

## Commands

Follow [Build](build.md) for the pinned dependencies and native bindings. Use
[verified input transfer](generate.md#move-inputs-between-hosts) to fetch the registered Trace.
For example, set `RUNTIME`, `TRACE_DIRECTORY`, `BENCHMARK` and `EXPERIMENT` to the run's files
and selector, then validate the downloaded input and local settings.

```bash
sha256sum "$TRACE_DIRECTORY/manifest.json"
java -jar build/sibench/sibench.jar check-replay "$RUNTIME" "$BENCHMARK"
python3 scripts/run-index-experiment.py "$EXPERIMENT" --check
```

Follow [the runner instructions](index-observability.md#configure-and-run) for environment checks
and execution. For standalone replay and snapshot verification, use the
[Index Service commands](index-service.md).

## Measurements and evidence

Use the [observed single-run executor](index-observability.md) to collect the metrics below and
enforce process/resource limits. It also accounts for the EFS TLS helper and preserves post-close
object counters. Its raw observations and derived intervals retain unavailable data and crossing
phase boundaries explicitly. Matrix scheduling remains external. Optional cost observations are
described with the executor.

Retain the [ordinary replay reports](index-service.md#results), including timed-window and tail evidence.
Retain the baseline sidecar, actual-prefix index-manifest sidecar and approximately five-second
service JSONL samples. Preserve stdout/stderr, process
exit codes, phase timestamps, source/gitlink/build hashes and exact effective configuration.
The optional `--timing` artifact adds phase durations and process statistics on exit, best effort;
it is not a live phase-event stream or a substitute for the supervisor's UTC timestamps.

| Question | Required measurement and interpretation |
| --- | --- |
| Build cost | Baseline primitive operations/s, RPC/s, total time, final/peak EFS and S3 bytes; WAL stays enabled |
| Workload progress | Successful primitive operations/RPCs/transactions completed within the configured window, actual trace-prefix coverage and mix, batch sizes, failures and dependency/admission waits; tail counts and elapsed time separately |
| WAL-enabled ACK latency | Full write RPC p50/p95/p99/max for requests sent inside the window, including their drain-time ACKs, plus sample count; one WriteBatch is one sample, not one sample per member |
| Reads | End-to-end Get latency plus waits; private vs engine Get counts and execute timings; native cache metrics and storage traffic separately |
| Maintenance | Flush/compaction work, pending/unflushed bytes, SST/L0 growth, stalls, post-work observation and shutdown cost |
| Resources | Whole-group CPU, memory/RSS, cgroup peak/OOM events, JVM GC, local I/O, NFS operations/bytes/retransmits and network/ENA allowance counters |
| Storage | S3 operations, bytes, failures/retries where observable; EFS metered I/O and bytes; distinguish cumulative counters from phase deltas |
| Cost | Baseline, workload, tail, maintenance, retention and compute separately; storage/request cost per million successful logical writes and per timed run |

`result.baseline.operations_per_second` measures the complete baseline. In timed mode,
`result.workload.operations_per_second` uses only successful completions within the window,
with its denominator and separate tail counts in `result.workload.dispatch.workload_window`.
The workload's `operations` and `seconds` describe the whole drained prefix; dividing them is
only a full-prefix diagnostic. The ordinary dispatch latency fields contain complete latency
samples for RPCs started within the window. Tail-started RPC latency has separate fields under
`workload_window`. There is no warmup exclusion. Use native service timings to diagnose
queue/execution costs, not to replace end-to-end latency.

RocksDB-Cloud SDK callback counters and SlateDB logical `object_store` counters have different
scopes. Neither gives comparable physical HTTP request/retry counts. Do not price them as exact
billable S3 requests or equate their operation counts. Record billing/monitoring evidence where
available, or label request costs as estimates with their counting assumptions. Shared EFS/bucket
CloudWatch totals need background-traffic attribution; they are not automatically per-run costs.

Service counters are cumulative. The observed runner differences counters and histogram buckets,
aligns them to phase timestamps, and labels intervals crossing boundaries as mixed. Disclose the
roughly five-second boundary uncertainty; do not subtract percentiles. These are sampled service
intervals, not exact per-phase engine histograms. Treat unavailable engine metrics as N/A, not zero.
Reconcile the successful read counts with the private and engine paths, and reconcile primitive
operations, RPCs and completed transactions before plotting.

The [replay plotter](../graph/README.md#replay-performance) accepts completed timed windows
with matching original input hashes, value encoding, duration, ACK/WAL policy and replay controls,
while allowing recorded differences in consumed prefixes and final versions. It rejects early
input exhaustion in a full-duration comparison and retains equal-coverage checks for full replay.
The observed runner emits client/service time series and resource summaries. Repetition
aggregation, specialized read-path/maintenance figures and cost panels need additional analysis. Never average p99s and present the result as a pooled percentile.

## Budgets and completion

Before executing paid runs, document the authorized inputs, resources, spending, time limits,
stop conditions and retention policy with the run settings. Qualify the allocation on small
inputs before scaling up.

Estimate each run using measured pilot rates, separately for each backend:

```text
estimated time = baseline operations / baseline rate
               + workload duration + transaction/request drain
               + startup + maintenance observation + shutdown
```

Extrapolation from small to large inputs is a capacity estimate, not an expected result. Include
possible compaction/read amplification, pilot/diagnostic runs, repeated baselines, EFS
Elastic I/O, S3 requests/storage, retained versions, cleanup and compute in the cost envelope.
Use current regional prices at execution time and preserve their source/date with the estimate.

Stop and preserve evidence on the first correctness failure, unknown write outcome, OOM, loss of
the intended mount, conflicting ownership or breach of a configured time or space limit. Reserve time for cleanup and shutdown, and report a safety-deadline-aborted pass
as incomplete. Cost estimates remain observational, including when they are unavailable. Reaching
the configured workload cutoff and successfully draining its prefix is normal completion, not an
abort. The RPC timeout is not an overall job deadline. Hard-mounted NFS calls may
remain blocked despite process signals, so a teardown deadline must report unresolved I/O and
prohibit another writer on that namespace.

Keep input prefixes read-only. Cleanup may target only the exact recorded run-owned state after
its retention requirements are satisfied; it must not recursively remove the shared `sibench/`
prefix or overwrite raw evidence. Inventory retained objects, versions where applicable, EFS
files and unfinished multipart uploads before estimating ongoing storage costs.

## Scope of the evidence

Keep protocol and value checks separate from performance runs. Use independent evidence for
storage durability, recovery, cross-instance visibility, billing and attribution of shared
CloudWatch totals. Report retained object versions and pending maintenance alongside current
storage. Keep any comparisons of multiple repetitions separate from single-run summaries.

For a separate Relive comparison, use the same RowID encoding, inputs, sender, WAL-level ACK criterion and outer
resource budget. Include all Relive clients and maintenance in that budget, and measure DynamoDB
requests/throttling alongside EFS and S3. Apply the same basic correctness and configuration
qualification to its actual deployment. Shared managed storage makes the designs comparable at
this boundary; it does not make their consistency, ownership or maintenance mechanisms identical.
