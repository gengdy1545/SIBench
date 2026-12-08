# Generate a Trace

SIBench runs pinned benchmark clients against instrumented engines, then publishes an immutable
index Trace for reuse across services. Build the selected engines and clients first; see
[Build](build.md).

## Configure and run

The default benchmark selection and `inspect-scale` cover HyBench SF10 and Sysbench with
100,000,000 rows. Both benchmark profiles target at least 100,000,000 native workload requests.
The Pixels runtime targets 100,000,000 actual workload index operations, excluding baseline and
transaction markers. It stops admitting CDC transactions at the target and drains admitted work;
complete transactions may exceed the target. HyBench selects TP by default; XP is an explicit
alternative with its own source run and Trace.

| Dataset | Source scale | Initial rows | Minimum workload index operations |
| --- | --- | ---: | ---: |
| HyBench default | `native.sf: 10x` | 87,060,000 | 100,000,000 |
| Sysbench default | `native.tables: 10`, `native.table-size: 10000000` | 100,000,000 | 100,000,000 |
| HyBench large | `native.sf: 100x` | 870,600,000 | 100,000,000 |
| Sysbench large | `native.tables: 10`, `native.table-size: 100000000` | 1,000,000,000 | 100,000,000 |

Keep one public profile per benchmark. For each large dataset, copy its profile and runtime
configuration into the run's results directory, point the selected entry to the copied profile,
change the scale above, select only that benchmark, and assign fresh input, Trace and COS paths.
Keep the same request minimum for both scales. YCSB
and Sysbench's SELECT-enabled native workload remain available through explicit selection.

At 50,000 workload operations per second, 100,000,000 operations take 2,000 seconds (33 minutes
20 seconds). This is a duration estimate, not a replay rate limit or a measured service guarantee.
For short checks, use separate small configurations with explicit request controls and timeouts.
The repository supplies no Trace artifacts; generation requires an explicit command.

| Configuration | Owns |
| --- | --- |
| [Runtime](../config/sibench.yaml) | Selected benchmark entries, Trace paths, Pixels request controls, generation switches, upload URIs and shared storage connections. |
| [Benchmark](../config/benchmark/) | Source scale, upstream workload options, native request budget and working output. |
| [Engine](../config/engine/) | Source-built engine paths and resources. |

For native capture, select one workload per entry (`tp` or `xp` for HyBench), enable
`trace.generate` for each required entry, then run:

```bash
java -jar build/sibench/sibench.jar inspect-scale
java -jar build/sibench/sibench.jar generate config/sibench.yaml
```

Generation stops on the first failure. [Pixels experiments](pixels-experiment.md) prepare and apply
committed CDC separately; `trace: true` exports their primary-index calls.

## Workload selection

Each entry requires a `workloads` list containing exactly one native workload. HyBench defaults to
`[tp]`; select `[xp]` for an independent XP run. Mixed lists are rejected before source setup on
both native and CDC capture paths. `native.duration_minutes` sizes each HyBench window on the direct
PostgreSQL Trace path; a Pixels CDC capture sizes the source from its operation target instead, with
a [source change budget](pixels-experiment.md#source-change-budget).

The upstream client owns transaction selection, SQL, random draws and retry rules. SIBench selects
and configures that client, observes execution and exports supported index accesses. The client is
needed during generation; replay needs only the Trace.

| Benchmark | Selection and execution |
| --- | --- |
| HyBench / PostgreSQL | `tp` runs TP-1–TP-18; `xp` runs AT-1–AT-6 and IQ-1–IQ-6 with explicit client counts. `native.xp_query_clients: 0` maps to upstream `xapclient=0`. Positive IQ counts are supported on PG. Each entry loads a fresh database; upstream generation does not promise identical baseline contents. |
| Sysbench / PostgreSQL | `oltp_read_write` and `oltp_read_write_no_selects` use the upstream `oltp_read_write` script and Zipfian exponent 0.99. The latter sets `point-selects: 0` and `range-selects: false`. They compare different transaction mixes at the same skew. |
| YCSB / RocksDB | Official A–F workloads, each restored from the same initial files. Native caches start fresh; OS caches are not cleared. F retains separate Read and Update calls. |
| HyBench or Sysbench / Pixels | Applies committed PostgreSQL CDC from one selected workload. HyBench selects `[tp]` or `[xp]`; XP requires zero IQ clients. Sysbench requires business SELECTs disabled. See [CDC preparation](pixels-experiment.md#prepare-once-restore-for-each-run) for source execution, [request controls](pixels-experiment.md#request-budget) for full-input validation or transaction-boundary stopping, and the [source change budget](pixels-experiment.md#source-change-budget) for how the operation target bounds the source run. |

These are index projections, not official benchmark throughput scores. PG includes supported native
reads; Pixels excludes source SQL reads, read-only and aborted transactions and secondary indexes.
See [source scope](trace.md#source-scope).

## Outputs and lifecycle

Each entry owns a persistent `trace.directory`; working databases, logs and effective configuration
snapshots belong to the benchmark's `artifacts.directory`. Outputs must be fresh, nonoverlapping and
on one filesystem for publication. Existing Traces are never overwritten.

Native `trace.workload_requests` counts exported writes and individual read members, excluding
baseline and transaction metadata. Every selected workload gets its own budget. Complete admitted
transactions drain, so the target is a lower bound; `request-budget.json` records the target, actual
count and overshoot. A no-progress batch fails. Without a target, each selected workload runs once.
Pixels uses its [own request budget](pixels-experiment.md#request-budget).

Normal engine shutdown and validation precede publication. Success publishes the [Trace
bundle](trace.md#publication) and deletes the working database. Failure keeps diagnostics and cannot
resume. Cleanup failure does not invalidate an already published Trace. Source/build identities and
effective settings accompany each run.

## Selection and storage

```yaml
benchmarks:
  sysbench-no-selects:
    config: config/benchmark/sysbench.yaml
    engine: postgres
    workloads: [oltp_read_write_no_selects]
    trace:
      generate: true
      directory: results/traces/sysbench-no-selects
      upload:
        enabled: true
        path: s3://YOUR-BUCKET/sibench/traces/sysbench-no-selects/
```

Analysis and replay use the same entry's local directory and never generate or download inputs
implicitly. Storage connections in `object_storage.aws` and `object_storage.cos` hold endpoint,
region, addressing and credential environment variable names. `s3://BUCKET/PREFIX` selects AWS;
`cos://BUCKET/PREFIX` selects COS. Credentials are resolved only on use. Native backend clients
retain their own I/O and storage semantics. Backend provider restrictions are documented in [Index
Service](index-service.md#backends) and [Pixels](pixels-experiment.md).

Unknown schemes, traversal, ambiguous or encoded paths, queries and embedded credentials are
rejected. Paths and enabled-upload credentials are checked before starting a database.

## Transfer inputs

Trace, CSV, CDC and Pixels baseline artifacts share these commands:

```bash
java -jar build/sibench/sibench.jar publish-input config/sibench.yaml \
  s3://YOUR-BUCKET/sibench/inputs/sysbench-no-selects results/traces/sysbench-no-selects
java -jar build/sibench/sibench.jar fetch-input config/sibench.yaml \
  s3://YOUR-BUCKET/sibench/inputs/sysbench-no-selects results/traces/sysbench-no-selects
java -jar build/sibench/sibench.jar check-replay config/sibench.yaml sysbench-no-selects
```

Files retain their original relative paths under the destination prefix. A Trace contains
`baseline.pb.zst`, `workload.pb.zst`, `work-units.jsonl.zst` and `manifest.json` directly in that prefix.
The artifact's own `manifest.json` is published last; the returned `manifest_sha256` identifies
that file. Each prefix holds one artifact. Identical files can be reused after verification;
different existing content is rejected, and conditional writes prevent concurrent replacement.
The storage service must support `If-None-Match` on PUT and multipart completion.

Use a fresh local destination for fetch. It reads `PREFIX/manifest.json` and downloads only the
files that manifest binds, preserving their relative paths. Hashes and artifact semantics are
checked before exposing the local manifest. Failures retain partial files without it.
Pixels columnar objects remain at the COS paths bound by their baseline manifest; keep that prefix
with the manifest.

Publication verifies file and manifest readbacks. Automatic Trace upload records
`trace-publication.json`. Upload failure fails the command but keeps the local Trace usable.
Use a new prefix for each new artifact and retain published files under trusted producers. A PUT ACK
does not establish remote durability or visibility. Transfers never delete remote content. Files
over 64 MiB use multipart upload, aborted on failure; API calls allow ten minutes total and three
minutes per attempt. Whole-input duration depends on size and count.

## Benchmark clients

`benchmark/` gitlinks pin client sources. `scripts/build-benchmarks.sh` patches fresh build copies
and records source/patch/binary identities, leaving checkouts clean. Random draws use upstream
implementations; repeat service comparisons by reusing the immutable Trace.

| Client | Integration changes |
| --- | --- |
| Sysbench | Observe the exported-request stop file between complete events. Build the native PostgreSQL driver; use upstream Lua scripts unchanged. |
| YCSB | Thin RocksDB API binding, stop callback between operations, and propagate failures so partial source runs cannot publish successfully. Upstream random generators and distributions are unchanged. |
| HyBench | Build dependency setup, PostgreSQL connection binding, source-failure propagation and stop at transaction boundaries. Native transaction conflicts roll back. SQL, JDBC numeric conversions, result consumption and transaction bodies use upstream behavior. |

The HyBench gitlink includes the accepted BIGINT identifier schema. One build-copy loader fix
rejects an empty risk-account candidate population and removes unfilled null slots from its sampled
candidate array; it prevents null unboxing failures and does not substitute a SIBench transaction
mix. Sampling is unchanged when the candidate population fills the configured reservoir. This source
defect and its fix remain explicit in the recorded patch identity.

Report source outcomes, non-index accesses, aborted writes, coalescing, secondary-index filtering
and exported requests separately. Pixels covers its primary-index Get/Put path; PG/YCSB provide Scan
and Delete coverage. Reuse the same Trace and protocol for every service.
