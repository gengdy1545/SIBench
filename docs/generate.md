# Generate a Trace

SIBench runs pinned benchmark clients against instrumented engines, then publishes an immutable
index Trace for reuse across services. Build the selected engines and clients first; see
[Build](build.md).

## Configure and run

The public benchmark profiles use 87,060,000 baseline rows. Native capture targets at least
10,000,000 exported workload requests per Trace; Pixels request controls belong to the runtime
configuration. For a short run, create a separate benchmark configuration with smaller inputs and
fresh output paths. The repository supplies no Trace artifacts and disables generation by default.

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

Each entry requires a nonempty `workloads` list. Order is explicit and duplicate stages are rejected.
Native capture, Sysbench and YCSB select one workload per entry. HyBench CDC can select multiple
stages on one source database.

The upstream client owns transaction selection, SQL, random draws and retry rules. SIBench selects
and configures that client, observes execution and exports supported index accesses. The client is
needed during generation; replay needs only the Trace.

| Benchmark | Selection and execution |
| --- | --- |
| HyBench / PostgreSQL | `tp` runs TP-1–TP-18; `xp` runs AT-1–AT-6 and IQ-1–IQ-6 with explicit client counts. `native.xp_query_clients: 0` maps to upstream `xapclient=0`. Positive IQ counts are supported on PG. Each entry loads a fresh database; upstream generation does not promise identical baseline contents. |
| Sysbench / PostgreSQL | `oltp_read_write` and `oltp_read_write_no_selects` use the upstream `oltp_read_write` script and Zipfian exponent 0.99. The latter sets `point-selects: 0` and `range-selects: false`. They compare different transaction mixes at the same skew. |
| YCSB / RocksDB | Official A–F workloads, each restored from the same initial files. Native caches start fresh; OS caches are not cleared. F retains separate Read and Update calls. |
| HyBench or Sysbench / Pixels | Applies committed PostgreSQL CDC. HyBench accepts ordered `workloads`, such as `[tp, xp]`; XP requires zero IQ clients. Sysbench requires business SELECTs disabled. See [CDC preparation](pixels-experiment.md#prepare-once-restore-for-each-run) for stage execution and [request controls](pixels-experiment.md#request-budget) for full-input validation or transaction-boundary stopping. |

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
  ycsb-a:
    config: config/benchmark/ycsb.yaml
    engine: rocksdb
    workloads: [workloada]
    trace:
      generate: true
      directory: results/traces/ycsb-a
      upload:
        enabled: true
        path: s3://YOUR-BUCKET/sibench/traces/ycsb-a/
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
  s3://YOUR-BUCKET/sibench/inputs/ycsb-a results/traces/ycsb-a
java -jar build/sibench/sibench.jar fetch-input config/sibench.yaml \
  s3://YOUR-BUCKET/sibench/inputs/ycsb-a INVENTORY_SHA256 results/traces/ycsb-a
java -jar build/sibench/sibench.jar check-replay config/sibench.yaml ycsb-a
```

Use a fresh destination on the receiving host. `INVENTORY_SHA256` is the returned `manifest_sha256`,
not the inner artifact manifest's digest. Content objects live under `PREFIX/objects/<sha256>`; the
inventory is published last at `PREFIX/manifests/<sha256>.json`. Fetch verifies inventories, hashes
and semantic checks before writing the local manifest. Failures retain partial files without it.
Pixels columnar objects remain at the COS paths bound by their baseline manifest; keep that prefix
with the manifest.

Automatic Trace upload also verifies payload and inventory readbacks and records
`trace-publication.json`. Upload failure fails the command but keeps the local Trace usable.
Publication needs immutable keys under trusted producers, not a shared current pointer. A PUT ACK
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
