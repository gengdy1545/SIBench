# Primary-index performance evaluation

Use this protocol to compare RocksDB-Cloud on EFS and S3 with SlateDB on S3, using the four
published HyBench and Sysbench Traces below. Load each baseline completely, then run a 30-minute
workload window. Keep WAL enabled in both phases. Measure the versioned primary-key-to-RowID
mapping; secondary indexes and Scan workloads are outside this experiment. Relive can join under
the same input and resource rules.
This protocol covers performance with WAL enabled, without recovery acceptance or fault injection.
Enable `replay.workload_limit` as shown below. Omitting it retains full-workload replay.

## Question and comparison boundary

Compare application-visible throughput, WAL-enabled write ACK latency, engine reads, maintenance
and resource consumption for embedded index engines backed by managed persistent storage.

| Deployment | Persistent storage | Write completion in the current adapter |
| --- | --- | --- |
| RocksDB-Cloud + EFS + S3 | The database directory on EFS, plus its S3 prefix | WAL enabled and synchronized at `service.path` before ACK |
| SlateDB + S3 | Its S3 prefix | Native write completion followed by `await_durable()` on the object-store WAL |
| Relive, subsequent comparison | EFS segments, S3 objects and DynamoDB metadata | Forced segment append; maintenance has a separate resource cost |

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

Use the existing EFS synchronous-append, group-commit and maintenance measurements and the S3
PUT, Range GET, WAL-batching and sustained-I/O measurements as diagnostic baselines. Attach their
run identities and environment snapshots to the experiment's evidence. They motivate three
hypotheses, not performance predictions:

- Remote WAL synchronization and WAL batching affect write ACK latency and transaction progress.
- Cache misses, access history and the host's shared network budget affect reads and compaction.
- Background maintenance can increase latency even when foreground throughput looks stable.

A microbenchmark writer is not a RocksDB write group, and a simulated S3 WAL interval is not a
SlateDB latency bound. Do not sum component p99s or extrapolate engine throughput from them.

## Register and validate the inputs

The input bucket is `home-dongyang` in `us-east-2`. Each URI is a complete immutable Trace, including
baseline, workload, work-unit provenance and manifest. Pin the following manifest identities and
retain the downloaded manifests with each experiment. A changed manifest requires a new input
registration; never silently replace it.

| Input | S3 URI | Baseline Puts | Workload operations | Workload Puts | Workload Gets |
| --- | --- | ---: | ---: | ---: | ---: |
| HyBench SF10 | `s3://home-dongyang/sibench/hybench/sf10/` | 87,060,000 | 100,003,761 | 50,350,400 | 49,653,361 |
| HyBench SF100 | `s3://home-dongyang/sibench/hybench/sf100/` | 870,600,000 | 100,005,126 | 50,350,919 | 49,654,207 |
| Sysbench 1e | `s3://home-dongyang/sibench/sysbench/1e/` | 100,000,000 | 100,000,366 | 49,987,508 | 50,012,858 |
| Sysbench 10e | `s3://home-dongyang/sibench/sysbench/10e/` | 1,000,000,000 | 100,000,169 | 49,990,540 | 50,009,629 |

| Input | SHA-256 of `manifest.json` |
| --- | --- |
| HyBench SF10 | `ef8cc33db250047eb3178b5483f8fd200a1a142c7ffc8ff52246229a25b87228` |
| HyBench SF100 | `846dbbd1cdf1f27aceffadb4309fea81bbc852cc940b677d05609250bedbae01` |
| Sysbench 1e | `0682c02400de5052597e83a5740f28678fd264607321cf4c1687f69e032be26c` |
| Sysbench 10e | `cbee87793abe63ab2bf1a8d8a3fbbe019c6e1aa506ce788dea03d241e5b128a6` |

These are `generation: pixels`, `mode: cdc`, `primary_only` Traces supporting `row_id`. Their Put/Get
workloads match this experiment's PK-to-RowID scope. The 1e/10e labels describe baseline row counts;
both workloads contain approximately 100 million available index operations. The input counts
above describe the complete packages, not the number to execute in a timed run. These calls come
from Pixels applying source CDC changes, including primary-key resolution before a change; they are not a
direct measurement of the source benchmark's SQL queries.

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
storage outside EFS. Compare its manifest hash with this registry and run `check-replay` with the
exact runtime configuration used for replay. S3 LIST and manifest inspection alone do not validate
the large protobuf files. Keep source capture identities separate from the build identity of the
replay executable. Approximately 16.2 GiB holds the four compressed input packages, including
work-unit files; index state, reference state, native temporary files and reports need additional
space determined by the pilot, not by the compressed input size.

## Freeze a common deployment

Use the same host class, availability zone, network path and CPU/memory allocation for paired
runs. Allocate complete physical cores to each role; do not split SMT siblings between replay and
service. A starting allocation on an 8-vCPU, 32-GiB host is 6 CPUs and 20 GiB for the service process
group, 2 CPUs and 8 GiB for replay, with 4 GiB left for the OS and monitoring. Start with a 4-GiB
Java heap in each process. Enforce the group limits, including native allocations and charged page
cache, with cgroups or containers; `-Xmx` alone is insufficient. Validate this allocation during
the pilot before freezing it. If either backend needs a larger budget, repeat both with the same
new budget. Run all experiment passes serially; do not compete with another benchmark or a build.

Copy the complete [runtime](../config/sibench.yaml) and backend templates into each run directory.
Keep the public benchmark profiles unchanged. Use one selected benchmark entry per runtime copy:
`hybench-tp` for either HyBench input or `sysbench-no-selects` for either Sysbench input. Point its
`trace.directory` to the selected downloaded package and keep generation and upload disabled.
The entry name is a selector, not proof of the Trace's provenance; the manifest supplies that.

| Setting | Primary comparison |
| --- | --- |
| `target.secondary_indexes.enabled` | `false`, matching the registered projection |
| `target.service.value`, `service.value` | `row_id` on both sides: an 8-byte RowID value; retain the common versioned key format |
| `replay.client_count` | 64 logical clients |
| `replay.max_in_flight` | 16,384 primitive operations |
| `replay.write_batch_operations` | 256 |
| `replay.write_batch_bytes` | 1,048,576 |
| `replay.request_timeout_seconds` | 600; retain every timeout as a failed/uncertain outcome |
| `replay.workload_limit.duration_seconds` | 1,800 seconds after full baseline ACK completion; no excluded warmup operations |
| `replay.workload_limit.drain_timeout_seconds` | 600 seconds from the workload cutoff, including completion of the current transaction and all remaining ACKs |
| `replay.trace_budget` | Omit; this input-supply check does not implement a runtime cutoff |
| `execution.read_threads`, `execution.write_threads` | 16 and 32 |
| `service.wal` | `true` during baseline and workload; require `ACK_WAL` in the returned description |
| Compression, block cache, block size | LZ4, 1 GiB, 4 KiB in both engines |
| RocksDB-Cloud | Complete [template](../config/index/rocksdb_cloud.yaml), including 64-MiB write buffer, two write buffers, `keep_local_sst_files: false` and `pipelined_write: false` |
| SlateDB | Complete [template](../config/index/slatedb.yaml), including `cache_scan_blocks: true` and `flush_interval_millis: 10`, with the worker override below |

Equal block caches do not imply equal total memory, and the native write-buffer controls are not
equivalent. Retain their distinct effective settings and report measured total memory. Do not
force equal WAL intervals: RocksDB-Cloud synchronous WAL groups and SlateDB's periodic S3 WAL are
different mechanisms. The main comparison fixes deployment resources and durable completion.

Apply this override to the copied SlateDB template for the proposed six-CPU service allocation;
this is a partial mapping, not a standalone service configuration:

```yaml
engine:
  runtime_worker_threads: 6
```

Versioned Gets use a bounded native cursor in
[VersionedIndexBackend](../src/main/java/org/sibench/adapters/VersionedIndexBackend.java).
Consequently SlateDB's scan cache admission applies to PK lookups. The SIBench template enables
`cache_scan_blocks: true` so that repeatedly accessed SST data blocks can enter the configured
cache. It does not eliminate cold reads or guarantee a cache hit. Keep `false` only as a labeled
diagnostic. Match runtime workers to the service's allocated CPU count; update 6 if that allocation
changes. Record CPU affinity, quota and the JVM's visible processor count. The native `-1` setting
is acceptable only after verifying its resolved worker count in the actual constrained process.

Set `object_storage.aws.region: us-east-2` and
`object_storage.aws.endpoint: https://s3.us-east-2.amazonaws.com` in the runtime copies. The public
template's `us-east-1` connection is not the connection for this bucket. Credential environment
variable names remain in YAML; export credentials to each process without saving their values.

Allocate fresh state for every backend, input, repetition and parameter point:

```text
EFS database: /mnt/efs/sibench/index-evaluation/RUN-ID/rocksdb_cloud/INPUT/REPETITION/db
S3 state:    s3://home-dongyang/sibench/work/index-evaluation/RUN-ID/BACKEND/INPUT/REPETITION/
Evidence:    results/index-evaluation/RUN-ID/BACKEND/INPUT/REPETITION/
```

Set fresh local `execution.statistics` paths. Keep all output prefixes outside the four input
prefixes. RocksDB-Cloud's whole `service.path` must resolve onto the intended EFS mount. Before
creating it, inspect `findmnt -T /mnt/efs -o TARGET,SOURCE,FSTYPE,OPTIONS`, verify NFS and the EFS
filesystem identity, and fail if the path resolves to the root filesystem. A directory named
`/mnt/efs` is not evidence of an EFS mount.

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

All 12 RocksDB-Cloud and 11 SlateDB engine fields are forwarded to the native implementation.
The review also covers the service wrapper, replay configuration and consequential upstream
defaults below. It defines starting settings and what the pilot must establish; static review
does not establish optimal parameters or rule out resource bottlenecks. The SlateDB template
enables cursor cache admission and uses a 10-ms WAL interval. Apply allocation-dependent settings
and diagnostic overrides to run-local copies and retain the resulting complete YAML.

### Service and replay configuration

The engine tables below cover every `engine` key in both public templates. These checks cover the
remaining service keys and runtime fields used by this experiment:

| Configuration | Review and decision |
| --- | --- |
| `schema_version`, `purpose` | Version 1, `index_service` for backend YAML and `sibench` for runtime YAML; retain schema validation |
| `service.backend`, `service.port`, `target.service.endpoint` | Select the intended engine and the matching endpoint; port 50551 can be reused because passes are serial |
| `service.value`, `target.service.value`, `target.secondary_indexes.enabled` | `row_id` on both sides and primary-only projection; do not change the common versioned key encoding |
| `service.storage`, RocksDB-Cloud `service.path`, optional `service.reopen` | Fresh S3 prefix and EFS directory for every point; omit `reopen` or use `false`; SlateDB has no local database path |
| `service.wal` | `true` throughout, including baseline; both single and batch paths wait for persistence |
| `execution.read_threads`, `execution.write_threads`, `execution.statistics` | 16/32 initially for both; distinct local statistics paths; evaluate queue saturation under identical outer CPU/memory limits |
| `replay.client_count`, `replay.max_in_flight` | 64/16,384 initially; these are logical admission controls, not native storage concurrency; inspect dependency and queue waits |
| `replay.write_batch_operations`, `replay.write_batch_bytes` | 256 operations/1 MiB; preserve transaction boundaries and report achieved batch sizes |
| `replay.request_timeout_seconds`, optional `replay.trace_budget` | Common 600-second request deadline, no trace budget; separate 1,800-second workload window after the complete baseline, with no excluded warmup |
| `object_storage.aws` | Match bucket region `us-east-2`, regional HTTPS endpoint and `virtual_hosted` addressing; credential environment names remain explicit; native credential providers do not refresh these supplied credentials during a run |
| `benchmarks` selection and `trace` fields | One registered local input per run, generation/upload disabled; source benchmark settings do not retune an existing immutable Trace |
| Other runtime sections | COS, source-engine builds, `pixels_experiment`/Trino and offline `analysis` settings do not configure the native index engine during `replay-service`; retain valid configuration but exclude them from the engine tuning matrix |

For temporary AWS credentials, ensure their remaining validity covers startup, baseline, workload
and shutdown within the authorized run budget. Otherwise use an appropriately supported credential
setup before running; do not interpret token expiry as an engine failure or retry-throughput limit.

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
| `flush_interval_millis: 10` | Periodic WAL flush policy; ACK additionally waits for the actual object-store completion | Keep the SIBench template default for all four inputs; 100 ms is an optional cost/latency diagnostic |
| `l0_sst_size_bytes: 67108864`, `max_unflushed_bytes: 1073741824` | 64-MiB memtable flush target; a 1-GiB unflushed-data backpressure threshold covering WAL/memtable queues | Keep initially; these are not equivalent to RocksDB's buffer-count controls or a total RSS bound |
| `max_concurrent_compactions: 4` | Applied to both the coordinator and its embedded worker | Keep; measure background CPU, I/O and backlog under the common CPU cap |
| `runtime_worker_threads: 6` | Tokio workers run the native asynchronous tasks for the proposed six-CPU service allocation | Required explicit allocation-dependent override; do not arbitrarily restrict it to four or assume it equals compaction concurrency |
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

The hidden SlateDB timer and scheduler fields are not accepted service YAML keys today. If the
pilot shows scheduling stalls, adding explicit coordinator/worker polling controls and testing
the binding is required before a diagnostic such as 5s versus 1s can be run. Change one control
at a time and retain the original measurement. Do not patch an upstream checkout, silently
change a default, or present a timer-limited pass as the engine's maximum sustained capacity.

### WAL interval for the primary comparison

Use 10 ms as the fixed starting interval for this durable-performance comparison. Keep
`service.wal: true` and the adapter's `await_durable()` on every write and batch. The SIBench
template sets 10 ms explicitly, overriding the pinned upstream 100-ms default, during both
baseline loading and workload replay. This selects a latency-oriented
batching policy, not a weaker ACK policy or a claim that 10 ms is optimal for every workload.

SlateDB's [official tuning guide](https://slatedb.io/docs/operations/tuning/#write-performance)
states that shorter intervals reduce durable-write waiting at the cost of more object-store PUTs.
Its [configuration reference](https://docs.rs/slatedb/latest/slatedb/config/struct.Settings.html#structfield.flush_interval)
asks users to choose according to latency and API-cost tolerance; the interval excludes network
latency. Its [separate-WAL RFC](https://slatedb.io/rfcs/0009-separate-wal/#motivation) also explains
that lowering the interval cannot remove the underlying object store's latency. Thus 10 ms sets a
shorter nominal batching delay, not a 10-ms durable-ACK target. Scheduling,
queueing, upload completion and retries can all extend ACK latency.

The research supports measuring batching delay and the actual durability boundary, rather than
copying another system's timer. [SiloR, OSDI 2014, Sections 2.1 and 6.2](https://read.seas.harvard.edu/~kohler/pubs/zheng14fast.pdf)
uses 40-ms epochs and identifies an average latency floor of 20 ms before other batching and
storage delays. [Aurora, SIGMOD 2017, Sections 3 and 4.2.2](https://cdn.amazon.science/dc/2b/4ef2b89649f9a393d37d3e042f4e/amazon-aurora-design-considerations-for-high-throughput-cloud-native-relational-databases.pdf)
acknowledges commits after its storage durability point advances; S3 staging is background work.
Neither paper establishes a SlateDB/S3 flush interval. Here, synchronous service workers and
trace dependencies make added batching delay relevant to both latency and replay progress.

Retain the existing S3 WAL-batching measurements as supporting evidence, including their offered
record rate, batch sizes, upload concurrency and request counts. They measure a synthetic batching
model, not SlateDB, and cannot predict its throughput. Record actual WAL batch sizes, object-store
requests, write latency and cost per 30-minute workload window in the primary runs. A 100-ms comparison
is optional when those measurements motivate a cost/latency investigation; it is not a required
extra pass. Keep the selected interval fixed across inputs and repetitions.

### Pilot decisions that protect the comparison

The EFS/S3 microbenchmarks identify plausible bottlenecks, but engine settings must be qualified
on the real replay path. Use fresh state for every parameter point. Allocate a budget for these
checks before adding the large inputs or additional repetitions.

| Check | Evidence to inspect | Decision before reporting a comparison |
| --- | --- | --- |
| Cache path | Nonempty-private-context count, engine Get count, native cache metrics where exposed, object reads | Use `cache_scan_blocks=true`; a `false` control can diagnose its effect. Do not infer a hit ratio from aggregate S3 requests, which include background work |
| SlateDB WAL policy | Use 10 ms for the SF10 and 1e pilots; inspect write/transaction latency, actual batch sizes and PUT traffic | Keep 10 ms in the eight-pass matrix. Add a 100-ms diagnostic only if the observed request cost or batching behavior warrants it; a result at 10 ms is not a configuration-independent limit of SlateDB |
| Service workers and admission | `read_queue`, `write_queue`, execute timings, replay waits, CPU and GC | If the queues dominate, compare a common 1,024-operation window with 16,384. If workers limit progress while CPU is available, compare 16/32 with 32/64 read/write workers for both backends; do not tune only one service's shared wrapper |
| RocksDB write buffers | Immutable-memtable count, write stops/delays, `rocksdb.stats`, pending compaction bytes, flush activity | On repeated buffer stalls, compare 2 and 4 buffers; report time and peak memory. More buffers can absorb bursts but do not fix insufficient sustained storage throughput |
| Compaction scheduling | Eligible L0/SST work, submitted/running/completed jobs where exposed, L0 stalls, manifest updates and actual maintenance activity | Resolve repeated stalls with idle compaction capacity before a sustained-capacity claim; distinguish timer waiting from CPU, upload and compaction work. Unsupported timer controls require a tested binding change first |
| Background work | L0 growth, pending bytes, running flush/compaction work, time trends and post-work backlog | Keep maintenance enabled. A growing backlog makes a pass a transient-load measurement; do not label it sustained capacity or hide the drain cost |
| Driver capacity | Replay CPU saturation, available processors, dispatch/dependency waits and transport activity | Use the existing capacity diagnostics when indicated; enlarge or separate the replay allocation identically for both backends if it constrains the comparison |
| Resource envelope | Cgroup memory/CPU limits, peak RSS, charged page cache, OOM/CPU throttling, EFS and ENA counters | Same outer limits and host/network conditions; unequal native buffer knobs are disclosed, not described as equal engine memory |

There are no mandatory extra WAL-interval passes beyond the eight primary passes. Diagnostic
parameter points are triggered by observed bottlenecks or cost and need their own budget. If a
pilot changes a common setting, repeat the matched backend with that setting; if a native setting changes, keep its
original result and identify the selected native configuration. Freeze the decision before the
primary runs. Do not select each backend's fastest repetition or per-input tuning result.
If the WAL-policy or another diagnostic materially changes the comparison, repeat the affected
points before drawing a ranking and extend it to the larger input before generalizing there.
A single small-input diagnostic cannot establish a tuned result for SF100 or 10e.

Both JNI write paths hold a service write worker while waiting for native completion. Periodic
WAL flushing combined with 32 synchronous write workers and trace dependencies can restrict
outstanding durable writes, even at 10 ms. Increasing logical clients or the admission window
alone does not remove that limit. Retain the queue and execute measurements to identify it.

The 600-second gRPC deadline does not bound the complete lifetime of a native I/O call. The pinned
RocksDB-Cloud [AWS configuration](https://github.com/rockset/rocksdb-cloud/blob/20a0918820ef89d71f4a059da4864db66678c38b/cloud/aws/aws_retry.cc)
has its own connection/request timeouts and retry policy. Keep the common RPC deadline fixed,
stop a pass after an uncertain outcome, and retain outstanding-I/O and shutdown evidence. Do not
make one backend appear reliable by increasing only its deadline or omitting failed requests.

## Run the experiment in stages

| Stage | Scope | Exit condition |
| --- | --- | --- |
| Preparation | Pinned builds, verified downloads, resource/mount checks, exact configuration capture, timed-replay support | All four `check-replay` runs pass; timed stopping/reporting checks pass; build and input hashes retained |
| Basic correctness | Existing protocol/value checks on small isolated states; both backends | Requests, snapshots and RowID results agree with the existing service contract |
| Pilot and configuration qualification | Paired passes of SF10 and 1e plus the focused configuration checks below | Establish time, resources and cost; rule out configuration artifacts before freezing the primary settings |
| Primary matrix | 4 inputs × 2 backends × 1 pass = 8 timed runs | Every run has fresh state, a complete baseline, a 1,800-second workload window, actual prefix coverage, drained shutdown and complete statistics |
| Sensitivity | Selected smaller input(s), one changed variable per series | Explain a measured bottleneck; report separately from the primary matrix |

The primary matrix entails approximately 4.115 billion baseline Puts and four hours of workload
measurement, plus startup, transaction/request drain, maintenance observation and shutdown.
Workload operation counts depend on achieved throughput; consuming all 100 million operations in
each workload is not required. A pilot may count as repetition one only if the final input,
configuration, resource limits and measurement procedure are identical.
Otherwise retain it as a pilot and use fresh state for the primary run.

Execute one pass at a time across all backends, inputs, repetitions and parameter points, including
pilots and sensitivity checks. Finish the maintenance observation, stop the service, collect final
statistics and confirm that its replay and service processes have exited before starting the next
pass. Complete input transfers and storage cleanup outside measured passes. Each pass retains its
configured replay concurrency, service workers and native background maintenance.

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

### Thirty-minute workload window

Set this optional block in every run-local runtime configuration:

```yaml
replay:
  # Retain all other replay fields from the complete runtime template.
  workload_limit:
    duration_seconds: 1800
    drain_timeout_seconds: 600
```

Keep the original immutable Trace and its full integrity checks. Timed execution consumes a transaction-complete
prefix without exporting a new Trace, changing versions or looping the workload.

- Complete every baseline Put and wait for every baseline ACK. Baseline loading, input validation
  and service startup do not consume the workload window.
- Start a monotonic 1,800-second clock on entering the workload phase, before its first transaction
  is admitted. Record UTC timestamps for monitoring alignment. Start from the same workload
  beginning in every run, with no excluded warmup or forced flush/compaction at the boundary.
- At the deadline, stop admitting new source transactions. Finish the already-admitted
  transaction, preserving its operation groups, snapshots and private context, and drain all
  outstanding requests. This tail can extend wall time past 30 minutes and is reported separately;
  do not kill the service at the deadline or cut a transaction to make the process exit exactly then.
  Admission means beginning a transaction in the sender, not merely decoding or prefetching it.
- Apply a separately budgeted drain deadline and existing per-request timeouts. A failed or
  uncertain tail is not a successfully completed timed run. Stop and join input-prefetch work
  cleanly; unconsumed input is expected, not evidence of source corruption.
- If the input is exhausted before 1,800 seconds, report `input_exhausted` and the actual elapsed
  time. Do not loop, reset versions, add idle time, or silently count it as a full 30-minute result.

Primary throughput is successful primitive operations acknowledged inside the window divided by
1,800 seconds. Report RPC and fully completed transaction throughput with the same cutoff. Keep
admitted, dispatched, completed-in-window and completed-after-cutoff counts separate. Writes and
reads sent to finish the already-admitted transaction after the cutoff belong to the tail.

For latency, retain the full response time of every RPC sent inside the window, including those
that finish during drain; dropping those responses would hide slow requests. Report failures and
timeouts, and keep RPCs first sent after the cutoff separate. Apply the same rule to transaction
latency for transactions started within the window. Record the cutoff time, actual admission-stop
time, tail duration, last admitted/completed transaction and actual final resolved source version.

Both engines use the same input hash and workload duration, but faster runs can reach later trace
positions and different operation mixes. Report the consumed prefix, Get/Put/private-read mix,
batch sizes and time trends for each run. This compares progress over equal elapsed time; it does
not establish performance on identical executed operation sets or identical final index sizes.
The index-manifest sidecar must describe the drained prefix's actual version coverage, not copy
the complete Trace's terminal version. A timed success must be distinguishable from full replay
completion, early input exhaustion and an aborted run.

### One primary pass

1. Capture environment, limits and effective configuration, start host/EFS/network monitoring,
   and start one fresh service. Record startup-to-ready separately. Keep native maintenance
   enabled throughout.
2. Run replay once with the timed mode. Acknowledge the entire baseline, then start the
   30-minute workload window using the same WAL and batching policy. Do not pause for compaction
   or force a flush at that boundary. Retain baseline-induced backlog and cache state as part of
   this continuous-load experiment. Capture the baseline sidecar even if workload fails.
3. At 1,800 seconds, stop new transaction admission and finish/drain the admitted prefix as defined
   above. Save the workload-window and tail measurements separately.
4. After the last workload-tail ACK, leave the service alive to observe maintenance for up to ten
   minutes. Record remaining backlog and the observation end condition. If metrics support it,
   use at least 60 seconds without pending flush/compaction work as a quiescence observation;
   otherwise report the state as unknown. Stable counters alone do not prove no pending work.
5. Stop the service normally and retain its final statistics, flush outcome and exit code. Report
   shutdown/flush time separately; successful close does not necessarily mean all possible
   compaction has finished. A missing or incomplete final sample invalidates complete resource
   accounting, even if foreground replay passed.

Do not call the primary pass a steady-state or cold-cache measurement. It contains a growing index,
and both process caches and EFS client caches can reflect the preceding baseline. A new JVM clears
its own caches but not the host's NFS page cache. Keep the baseline-to-workload transition and run
order matched, and label the remote service's cache state unknown.

### Sensitivity after the primary settings are understood

Use SF10 and 1e for pilot comparisons; select later diagnostics using their measured engine-read
counts, batch sizes and bottlenecks, not the manifest's transaction-local counter.
Start with one paired pass per point, then repeat selected points three times before making
comparative claims. Each performance run still needs a fresh full baseline and the same 30-minute
workload window, followed by transaction/request drain.

| Variable | Proposed points | Fixed controls |
| --- | --- | --- |
| Admission window | `max_in_flight` 256, 1,024, 4,096, 16,384 | 64 logical clients, batch limit 256, common resources |
| Write batching | `write_batch_operations` 1, 32, 256 | 1-MiB byte limit, window 16,384, original transaction boundaries |
| SlateDB WAL interval, when indicated | Primary 10 ms versus diagnostic 100 ms | WAL enabled, same resource budget, fresh state; include the unchanged RocksDB-Cloud anchor |
| SlateDB cursor cache admission | `cache_scan_blocks` false and true | 1-GiB block cache, same versioned Get path and other settings |
| Read cache | 256 MiB and 1 GiB | Same total memory cap; native metadata/buffer settings retained and reported |

Change one variable at a time. A configured batch of 256 is a maximum, not an achieved batch size;
reads and transaction boundaries break batches. Increasing `client_count` alone does not set
concurrent I/O: logical clients share channels, `max_in_flight` counts primitive operations, and
dependency waits and service worker counts also limit progress. The current replay is a single
pass with bounded outstanding work, not an open-loop offered-rate generator. `trace_budget` checks
input supply and does not implement pacing or a run duration. The timed mode adds a
workload-only cutoff; neither that cutoff nor a 30-minute window proves steady-state behavior.

If replay CPU or decoding limits progress, use the existing
[DriverCapacityCheck and BaselineCapacityCheck diagnostics](validation.md#diagnostics) to isolate
sender/transport costs under matched limits. Their synthetic receiver results are diagnostics, not
backend throughput or a proven sender ceiling. A common driver bottleneck can mask backend
differences and must be reported before ranking the engines.

## Available commands

Build the pinned dependencies and both native bindings using [Build](build.md), including the
test classpath needed by acceptance checks. Run commands from the repository root. Prepare the
runtime/service copies described above, existing local report directories and externally enforced
resource/time limits first. Placeholders below refer to those complete files; these commands do
not provide an experiment supervisor or cost guard. The runtime configuration enables the
30-minute stopping mode.

```bash
# Once per registered input; TRACE_DIRECTORY must be fresh.
java -Xmx4g -jar build/sibench/sibench.jar fetch-input RUNTIME.yaml \
  s3://home-dongyang/sibench/hybench/sf10/ TRACE_DIRECTORY
sha256sum TRACE_DIRECTORY/manifest.json
java -Xmx4g -jar build/sibench/sibench.jar check-replay RUNTIME.yaml hybench-tp

# Start ONE backend in its own terminal/process group.
java -Xmx4g -Dsibench.rocksdb_cloud.library=/absolute/path/librocksdb_cloud_jni.so \
  -jar build/sibench/sibench.jar index-server RUNTIME.yaml ROCKSDB_CLOUD_SERVICE.yaml
# For a separate SlateDB run:
java -Xmx4g -Dsibench.slatedb.library=/absolute/path/libslatedb_jni.so \
  -jar build/sibench/sibench.jar index-server RUNTIME.yaml SLATEDB_SERVICE.yaml

# Complete baseline followed by the configured workload window and bounded drain.
java -Xmx4g -jar build/sibench/sibench.jar replay-service \
  RUNTIME.yaml hybench-tp FRESH_REPORT_DIRECTORY/report.json \
  --timing FRESH_REPORT_DIRECTORY/timing.json
```

Use the appropriate URI/directory for each input; replace the selector with `sysbench-no-selects`
for Sysbench. All paired runs must share the same Trace hashes, projection, value encoding and
replay settings. Every repetition must start with fresh state; do not replay again into a completed
index.

Omit `replay.workload_limit` for complete replay. Both fields of the limit are required when
enabled, and excluded warmup operations are rejected. Do not substitute `trace_budget.duration_seconds`, a shell `timeout`, or a
supervisor kill for transaction-aware stopping. The main implementation owners are
[ReplayConfig](../src/main/java/org/sibench/replay/ReplayConfig.java),
[ServiceReplay](../src/main/java/org/sibench/replay/ServiceReplay.java),
[ReplayProjection](../src/main/java/org/sibench/replay/ReplayProjection.java) and
[ReplayDispatcher](../src/main/java/org/sibench/replay/ReplayDispatcher.java).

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
| Workload progress | Successful primitive operations/RPCs/transactions completed in 1,800 seconds, actual trace-prefix coverage and mix, batch sizes, failures and dependency/admission waits; tail counts and elapsed time separately |
| WAL-enabled ACK latency | Full write RPC p50/p95/p99/max for requests sent inside the window, including their drain-time ACKs, plus sample count; one WriteBatch is one sample, not one sample per member |
| Reads | End-to-end Get latency plus waits; private vs engine Get counts and execute timings; native cache metrics and storage traffic separately |
| Maintenance | Flush/compaction work, pending/unflushed bytes, SST/L0 growth, stalls, post-work observation and shutdown cost |
| Resources | Whole-group CPU, memory/RSS, cgroup peak/OOM events, JVM GC, local I/O, NFS operations/bytes/retransmits and network/ENA allowance counters |
| Storage | S3 operations, bytes, failures/retries where observable; EFS metered I/O and bytes; distinguish cumulative counters from phase deltas |
| Cost | Baseline, 30-minute workload, tail, maintenance, retention and compute separately; storage/request cost per million successful logical writes and per timed run |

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

Before executing paid runs, bind the selected stages to explicit resources, spending authorization,
wall-time limits and retention limits. A proposal is not authorization to launch the full matrix.
Do not reuse a prior microbenchmark's spending authorization. The pilot determines whether the
large inputs fit; authorize its scope separately.

Estimate each run using measured pilot rates, separately for each backend:

```text
estimated time = baseline operations / baseline rate
               + 1,800 seconds + transaction/request drain
               + startup + maintenance observation + shutdown
```

Extrapolation from small to large inputs is a capacity estimate, not an expected result. Include
possible compaction/read amplification, pilot/diagnostic runs, repeated baselines, EFS
Elastic I/O, S3 requests/storage, retained versions, cleanup and compute in the cost envelope.
Use current regional prices at execution time and preserve their source/date with the estimate.

The supervisor must stop admission and preserve evidence on the first correctness failure,
unknown write outcome, OOM, loss of the intended mount, conflicting ownership, configured
time/space limit. Reserve time for cleanup and shutdown, and report a safety-deadline-aborted pass
as incomplete. Cost estimates remain observational, including when they are unavailable. Reaching
the planned 1,800-second workload cutoff and successfully draining its prefix is normal completion, not an
abort. The 600-second RPC timeout is not an overall job deadline. Hard-mounted NFS calls may
remain blocked despite process signals, so a teardown deadline must report unresolved I/O and
prohibit another writer on that namespace.

Keep input prefixes read-only. Cleanup may target only the exact recorded run-owned state after
its retention requirements are satisfied; it must not recursively remove the shared `sibench/`
prefix or overwrite raw evidence. Inventory retained objects, versions where applicable, EFS
files and unfinished multipart uploads before estimating ongoing storage costs.

## Implementation boundary

| Available now | Additional work before the corresponding claim |
| --- | --- |
| Full/timed replay, bounded single-run execution, phase events, cgroup/process/NFS/network sampling and client/service intervals | Matrix-wide scheduling and retention policy |
| Verified inputs, EFS identity/SMT checks, serial lock, resource/configuration snapshots and post-close object counters | Independent CloudWatch attribution and complete billing/retention inventory |
| Protocol/value checks on a selected input | Retain their reports separately from uninstrumented performance runs |
| Service metrics and full/timed replay figures | Repetition aggregation, phase-aware storage accounting, private/engine read panels and maintenance reports |

The replay tests cover slow-baseline exclusion, transaction/group boundaries, in-flight ACKs,
early EOF, drain timeouts, window/tail accounting and actual-prefix sidecar coverage. Small
fixtures validate these contracts; they do not establish full-input capacity or engine performance.

Keep any check additions under `src/test/`, orchestration under `scripts/`, and per-run
settings/evidence with their results. Use existing replay and backend contracts rather than
creating an alternative sender or adding unimplemented YAML options. If a new harness, metric or
protocol behavior is added, run the checks required by [Validation](validation.md).

When adding Relive, use the same RowID encoding, inputs, sender, WAL-level ACK criterion and outer
resource budget. Include all Relive clients and maintenance in that budget, and measure DynamoDB
requests/throttling alongside EFS and S3. Apply the same basic correctness and configuration
qualification to its actual deployment. Shared managed storage makes the designs comparable at
this boundary; it does not make their consistency, ownership or maintenance mechanisms identical.
