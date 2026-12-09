# Pixels experiments

A Pixels experiment restores a sealed columnar baseline into fresh Pixels state and then, as
configured, applies committed CDC changes, exports a primary-index [Trace](trace.md), runs SQL
through Trino or samples freshness. Inputs are prepared once from a source PostgreSQL. An experiment
replays files and starts no source database, Debezium or benchmark client.

## Storage

Build both [Pixels phases](build.md#engines-and-clients) first. Set `data_storage` in
[pixels.yaml](../config/engine/pixels/pixels.yaml) to a dedicated `cos://BUCKET/PREFIX` or to a
`file:///absolute/directory` on the Pixels host, without a trailing slash; each run creates a
unique child under it. `enabled.storage.schemes` must include `file` and that scheme.

A `cos://` location uses the runtime's `object_storage.cos` connection, the same one artifact
transfer uses; it must use `virtual_hosted` addressing. SIBench writes its endpoint and region into
the run's Pixels properties, and its credentials as references such as
`cos.access.key=${COS_SECRET_ID}`. Each Pixels process, managed Trino included, reads the named
variables from its own environment, so no credential reaches a file, snapshot or the host protocol.
Export the access and secret key variables wherever Pixels runs: the controller for a local host, a
remote `pixels-host`, and external Trino workers; the host refuses to start a run without them. A
`session_token_env` variable is used when set. `pixels.properties` must not set `cos.*` keys.

With local storage, CSV and CDC inputs may stay on another mounted filesystem, but LOAD materializes
its converted input on the Pixels host. The sealed baseline stays under `data_storage`; every
experiment copies it into its own run and verifies the copy before rebuilding indexes. Budget disk
for both copies plus LOAD scratch, indexes, Retina state and Trace output. The Pixels host must read
a local baseline at its recorded paths, and external query workers the run's restored files; a
manifest does not move them.

## Configuration

| Setting | Where |
| --- | --- |
| Pixels engine and storage tuning, optional fixed service ports | Native `pixels.properties`; omitted keys keep the pinned build's defaults. The COS connection (`cos.*`) comes from the runtime |
| Coordinator, Retina, sink, LOAD and setup JVM options | The native `*-jvm.config` files named under `jvm` in the engine profile |
| LOAD rows per file, consumers, encoding and padding | `load.row_num`, `consumer_thread_num`, `encoding_level` and `nulls_padding`, as in the native CLI |
| Sink throughput, batching, retries, monitoring and capture polling | Native `pixels-sink.properties`, limited to the keys SIBench supports |
| Build, Pixels host, storage root and source PostgreSQL settings | The [engine profile](../config/engine/pixels/pixels.yaml) |
| Experiment mode and limits | The runtime's `pixels_experiment` mapping ([Run an experiment](#run-an-experiment)) |

A JVM file holds whitespace-separated options and whole-line `#` comments; relative file references
resolve against the engine profile's directory. SIBench passes the options unchanged and adds only
the entry point, classpath, its reporting and tracing arguments, a default sink logging
configuration unless one is given, and UTC time for freshness runs. Duplicate options and
conflicting experiment system properties fail. `-Xmx` is a heap limit, not a process memory limit.

SIBench assigns each run's service hosts, metadata, index and cache directories, Retina checkpoints
and the compiled visibility capacity, and rejects explicit values for them. Capture requires Retina
and the index server on, RocksDB single-point indexes with a SQLite main index, and storage GC and
upsert mode off; explicit values must match. Other properties pass through, and keys the pinned
build does not define fail. Fixed service ports must be distinct; omitted ports are allocated per
run.

The sink's source wiring, schema selection, transaction metadata, converters and snapshot mode
belong to SIBench, so filters, transformations and other source modes cannot be configured.
Freshness runs add the monitoring and query settings they need and fail on contradicting explicit
values. Each run records its effective settings in the generated `pixels.properties` and, when it
applies updates, `sink/sink.properties`.

## Prepare once, restore for each run

Preparation needs exactly one HyBench or Sysbench entry in the runtime's `benchmarks` map; the
shipped runtime lists both, so keep only the one you prepare. CDC preparation accepts HyBench `tp`,
`xp` with `native.xp_query_clients: 0`, or a Sysbench `oltp_read_write`
[workload](generate.md#choose-a-workload) without SELECTs such as `oltp_read_write_no_selects`.
Incompatible options fail instead of being changed.

Source preparation never contacts `pixels_host`, disables Trace, queries and freshness, and has no
overall deadline. Sysbench `events` or the HyBench [source change budget](#source-change-budget) end
the workload; with a zero operation target, HyBench runs for `native.duration_minutes`.
`native.timeout_minutes` bounds individual baseline host operations, not source preparation. CSV
outputs and working directories must be fresh and under `results/capture/` (a Sysbench
`source.input_directory` excepted); every other output must be fresh. CDC and baseline must match
the CSV's source, schema, scale and data parameters; client counts and workload budgets may differ.

### HyBench

```bash
java -jar build/sibench/sibench.jar prepare-csv config/sibench.yaml results/capture/hybench-csv
java -jar build/sibench/sibench.jar check-csv-input results/capture/hybench-csv
java -jar build/sibench/sibench.jar prepare-pixels-inputs config/sibench.yaml \
  results/capture/hybench-csv results/inputs/hybench-pixels
java -jar build/sibench/sibench.jar check-cdc-input results/capture/hybench
java -jar build/sibench/sibench.jar check-pixels-baseline results/inputs/hybench-pixels
java -jar build/sibench/sibench.jar pixels-experiment config/sibench.yaml \
  results/capture/hybench results/inputs/hybench-pixels results/pixels/run
```

`prepare-pixels-inputs` runs two branches concurrently: CDC into the benchmark's
`artifacts.directory`, and the baseline into the given destination. Each branch is also a command of
its own, and a failed branch leaves the other's finished output usable:

```text
prepare-cdc CONFIG CSV_INPUT_DIRECTORY
prepare-pixels-baseline CONFIG CSV_INPUT_DIRECTORY FRESH_OUTPUT_DIRECTORY
```

CSV preparation needs the built HyBench client; CDC also needs the Pixels build's source PostgreSQL
and sink. `tp` runs upstream `runTP()` and `xp` runs `runXP(0)`, with AP, IQ and freshness workers
disabled; SQL, transaction mix and random choices stay upstream. TP and XP may share a sealed CSV
and Pixels baseline, but each needs its own source database, CDC input and Trace. Each workload ends
with one committed end marker and a client summary.

### Sysbench

```bash
java -jar build/sibench/sibench.jar prepare-cdc config/sibench.yaml
java -jar build/sibench/sibench.jar prepare-pixels-baseline config/sibench.yaml \
  results/capture/sysbench/baseline-input results/inputs/sysbench-pixels
java -jar build/sibench/sibench.jar pixels-experiment config/sibench.yaml \
  results/capture/sysbench results/inputs/sysbench-pixels results/pixels/sysbench-run
```

Use the entry's actual `artifacts.directory` in these paths. The workload is upstream
`oltp_read_write` with `point-selects: 0`, `range-selects: false` and `skip-trx: false`. Preparation
creates one fresh PostgreSQL database, exports its initial rows into `baseline-input/`, then runs
the workload in the same database. The public profile loads 100,000,000 rows and supplies 20,000,000
source transactions (`events`). Events are a supply, not an index-operation count: only the exported
request count shows that the [request target](#request-budget) was reached. `prepare-csv` and
`prepare-pixels-inputs` are HyBench-only.

UPDATEs and the same-key DELETE and INSERT all stay. Concurrent UPDATEs can change no row, so
validation uses CDC transaction metadata, not SQL counts. Preparation requires zero client SELECTs
and exactly `events` nonempty business transactions plus one single-row end-marker transaction.
Logical decoding may also emit empty transactions; they stay in source order but neither replace
business events nor produce index operations. `check-cdc-input INPUT_DIRECTORY
[SYSBENCH_SOURCE_EVENTS]` also checks an independently expected event count.

`source.input_directory` in the engine profile places Sysbench CSV and CDC in an absolute, fresh
directory, for example on another filesystem; PostgreSQL, sink state and client logs stay in
`artifacts.directory`, and the two must not overlap. Use the input directory for later checks,
publication and experiments. Its `baseline-input/` holds the CSV, which the CDC manifest references
in place. Capture waits up to two minutes for closed CDC file lengths to become visible there, then
validates as usual; the wait proves no remote durability. HyBench rejects this option.

#### Recover an interrupted CSV export

```text
recover-cdc CONFIG PREVIOUS_WORKING_DIRECTORY PREVIOUS_INPUT_DIRECTORY
```

Recovery accepts only a stopped, retained Sysbench source with matching benchmark, client and engine
identities whose CDC and workload never started; configure fresh working and input directories on
the same filesystem as the old ones. It claims the old source exclusively, moves its PostgreSQL data
and checks that no marker, publication
or replication slot exists. In one repeatable-read snapshot it compares each retained CSV byte with
the source's COPY output and checks table row counts: matching complete files are kept with
provenance receipts, matching truncated files are exported again, and any mismatch fails. Full
validation still gates publication. A partially applied workload or Trace cannot be recovered.

### Memory, disk and timings

Keep the source database on a filesystem with PostgreSQL permissions and random writes, and check
the input filesystem's large-file behavior and capacity reporting yourself; a mounted cloud drive
may not report its quota. On a shared, constrained disk, finish source capture through input
publication and database cleanup before LOAD.

LOAD runs in its own JVM (`load-jvm.config`, `-Xmx8g` in the template) with
`load.consumer_thread_num` consumers per table. Tables load one after another and each consumer
reads one input shard at a time, so the shard count limits useful concurrency; `load.row_num` bounds
input shards and output file rows. Measure peak memory for wide rows, and budget LOAD together with
the controller, coordinator, Retina, publication and native allocations. Other setup helpers use
`setup-jvm.config`.

The template enables Retina memory GC at the upstream 300-second `retina.gc.interval`; it folds
obsolete visibility versions and writes recovery checkpoints. Storage GC stays off because physical
rewrites are outside the [Trace contract](trace.md).

| Output | Timings |
| --- | --- |
| CDC `result.json` | `timings`: `baseline_load_seconds`, plus `baseline_export_seconds` for Sysbench; `baseline_preparation_seconds`, from start until the CDC slot and sink start; `publication_seconds`, `database_cleanup_seconds` and `total_seconds` |
| CDC `manifest.json` | `source_evidence.stages.<workload>`: `client_seconds` (client process including startup), `drain_seconds` (until the end marker reaches the CDC writer) and `seconds` (workload start to drained marker) |
| Baseline `result.json` | `timings` for conversion, host upload, LOAD and inventory export; `load_seconds` covers the host's LOAD request, including visibility publication, row counting and scratch cleanup |
| Experiment `timings.json` | `baseline_import_seconds`; `apply_and_drain_seconds`, covering sink startup, input verification, application, drain and normal sink shutdown |

Divide rows, business changes or exported operations by their matching interval. These rates
describe the configured pipeline, tracing included.

## Inputs and lifecycle

Inputs are immutable. Manifests bind source and build identities, schema, counts, relative paths,
sizes and SHA-256. CSV and baseline manifests name their benchmark in `source_evidence.benchmark`
(`hybench` or `sysbench`); DDL never substitutes for it. HyBench column types follow its pinned
`ddl_pg.sql`: `transfer.id` is BIGINT, and the other 17 identifier columns are integers.

Validation rejects symlinks, traversal, aliases, missing or reordered files, unlisted CDC files,
malformed counts, hash and schema mismatches, and incomplete or unsupported transactions. Manifests
and CDC frame payloads are limited to 16 MiB. A CDC file holds whole transactions, at most the
positive int32 `sink.proto.maxRecords` of them.

| CDC counter | Counts |
| --- | --- |
| `transactions` | Source transactions, markers and empty transactions included |
| `changes` | Row changes, marker rows included |
| `businessChanges` | Row changes without marker rows |
| `markers` | Standalone single-row marker transactions |

Every counter must agree with the frames. Empty transactions stay in source order and count toward
transaction prefixes. Sysbench also counts nonempty business transactions and compares them with
`source_evidence.completed_source_events`; HyBench imposes no transaction-classification counts.
None of these counters is an index-operation or distinct-row count.

Preparation binds CSV descriptors and sizes; CDC hashes the retained CSVs before publication, and
baseline conversion hashes them while reading. HyBench copies its CSVs, sharing hard links on one
filesystem; Sysbench references its nested baseline in place. CDC needs FULL replica identity and
rejects primary-key changes. After the workload, preparation waits up to two minutes for the end
marker at the file writer and 60 seconds for the sink to shut down. It then publishes the input and
deletes the database; a failure before that keeps the database and diagnostics. A marker proves
capture progress only.

Baseline manifests also bind columnar files, row groups, hidden timestamps and the index bucket
count; an empty table has its schema and zero counts but no files. `check-pixels-baseline` validates
local descriptors, and import verifies file contents on the Pixels host. LOAD renews its transaction
lease while encoding and publishing visibility; a failed renewal or publication fails LOAD.

Each experiment copies the bound files into a fresh storage prefix, validates them and rebuilds
indexes and visibility with fresh physical identities. Storage schemes, the COS endpoint, region and
bucket where they apply, and Pixels source and patch identities must match the baseline. Restore
time is reported separately. After a normal shutdown the run publishes its Trace, deletes its
working state and storage prefix, and writes `timings.json` and `result.json` last. Failure keeps
diagnostics and owned objects; a cleanup failure leaves a published Trace valid but writes no
result. A run restores a baseline, not a crash state.

Move CSV, CDC and baseline manifests between hosts with [publish-input and
fetch-input](generate.md#move-inputs-between-hosts); columnar data stays at its bound storage path.
Experiments read source identity and schema from the sealed inputs, not from benchmark profiles.

## Run an experiment

```text
pixels-experiment CONFIG [CDC_INPUT_DIRECTORY] PIXELS_BASELINE_DIRECTORY OUTPUT_DIRECTORY
```

The runtime's `pixels_experiment` mapping holds the run settings; engine resources and hosts belong
to the engine profile. Every key is required, including the `queries`, `freshness` and `trino`
mappings of disabled features, except `workload_requests`, `minimum_workload_requests` and
`max_in_flight_transactions`; the [runtime template](../config/sibench.yaml) lists them all.

| Setting | Behavior |
| --- | --- |
| `updates` | True applies the CDC input; false takes no CDC input and rejects an update prefix and freshness. |
| `trace` | Exports the baseline and the actual primary-index calls; rejects queries and freshness. Unsupported index calls fail, and replay cannot request secondary indexes. |
| `max_transactions` | 0 means no cap; a positive value selects a complete prefix of that many transactions, markers included, within the input. A request target can stop earlier. |
| `workload_requests` | 0 disables it. A positive [request target](#request-budget) stops admission at a transaction boundary and sizes HyBench's [source change budget](#source-change-budget); Sysbench keeps its `events`. Needs `updates` and `trace`. |
| `minimum_workload_requests` | Default 0 (off). Requires the complete CDC input to export at least this many requests before the Trace is published; needs `updates` and `trace`, with `workload_requests` and `max_transactions` both 0. |
| `max_in_flight_transactions` | Default 64, at most 65,536. With a request target, bounds admitted transactions, markers included, that the Trace has not yet completed. |
| `queries.enabled` | Runs [SQL queries](#queries-and-results); `timing` is `after` the updates or `during` their application. |
| `freshness.enabled` | Samples [sink freshness](#sink-freshness); needs `updates`, independent of queries. |
| `timeout_seconds` | Positive, at most 259,200 (72 hours); the template uses 172,800. Bounds each Pixels host request, each synchronized Trace step and the final drain; background barriers, admission waits and the whole application have no deadline. Queries and cleanup have their own bounds. |

### Request budget

`workload_requests` counts the Get, Put and Delete requests actually exported after write
coalescing, without baseline, grouping metadata or markers. It is separate from a native profile's
`trace.workload_requests` and is never estimated from SQL or CDC rows.

Admission stops at the target, then admitted transactions and tracer barriers drain before the
normal shutdown and publication, so the target is a lower bound. The in-flight limit counts
transactions, not operations or bytes. `request-budget.json` and the source evidence record the
target, the actual count, the overshoot and the largest admission window.

The input is finite and read once in source order. If it, or `max_transactions`, runs out before the
target, the run keeps diagnostics and a shortfall report and publishes no Trace. A budget stop still
hashes the rest of the CDC file it was reading, and application verifies complete transaction and
change totals and the drain.

`minimum_workload_requests` serves complete-input exports. It applies all CDC once, counts the same
requests and checks the minimum after the drain and normal shutdown, before publication. A shortfall
keeps diagnostics and the `INCOMPLETE` Trace without a manifest; success records `request_minimum`
in the source evidence. It never cuts input short or repeats source transactions.

| Capture intent | `workload_requests` | `minimum_workload_requests` | `max_transactions` |
| --- | ---: | ---: | ---: |
| Stop at 100 million operations (template default) | 100000000 | 0 | 0 |
| Export the whole input, requiring at least 100 million | 0 | 100000000 | 0 |

Neither control promises an exact request count.

### Source change budget

Source capture runs before Trace export, so the operation target cannot stop PostgreSQL directly.
HyBench capture therefore stops on captured business changes, producing a finite CDC input, and the
experiment then stops on exported operations at a transaction boundary.

`prepare-cdc` polls captured business changes about once a second and signals the clients when they
reach

```text
changes = ceil(workload_requests × 1000 / operations_per_1000_changes × (1 + margin_percent / 100))
```

with `native.source_budget.operations_per_1000_changes.<workload>` and `margin_percent` from the
HyBench profile, which must always define a margin and at least one rate. The public profile
calibrates `tp` only; a positive target for a workload without a rate fails before the database
loads. [Calibrate the rate and margin](validation.md#calibrate-the-source-change-budget) for the
intended scale, client count and deployment; `trace-acceptance.json` reports the measured rate.

Clients check the stop file between complete business calls and finish their in-flight work; those
changes become overshoot, which can hide too small a margin in short runs. A positive target
replaces the upstream timer, so completion requires the stop signal, while CDC health checks,
resource guards and cancellation stay active. If the input runs out before the target, the run keeps
its CDC and diagnostics, reports the shortfall and publishes no Trace.

The client's `summary.json` reports call attempts, latency samples, SQL failures, query samples and
per-type TP or AT counts. Samples include rolled-back business calls, so they are not committed
transaction counts, and none of them sizes the budget.

### Static queries

Set `updates: false`, `trace: false`, `workload_requests: 0`, `minimum_workload_requests: 0`,
`max_transactions: 0`, `freshness.enabled: false`, `queries.enabled: true`, a SQL directory and
[Trino](#trino-deployment), and omit the CDC input:

```bash
java -jar build/sibench/sibench.jar pixels-experiment config/sibench.yaml \
  results/inputs/hybench-pixels results/pixels/static-run
```

An update run checks manifests, file inventory, sizes and the CSV and schema bindings at setup
without reading CDC payloads. Application then validates transaction structure and hashes each CDC
file it consumes while forwarding its frames, including the unselected rest of the last file; a full
read also checks the manifest totals and Sysbench source events. Any failure prevents publication.
Retained CSV copies get descriptor and size checks only, because application never reads them;
preparation, `fetch-input` and `check-cdc-input` validate the whole CSV and CDC artifact.

## Queries and results

`queries.directory` holds ready-to-run UTF-8 `.sql` files, one statement each, run in filename
order; `rounds` repeats the set. Each query gets EXPLAIN, execution and full result consumption. SQL
and HTTP errors and timeouts fail the run without retries.

Ordinary queries measure performance and completion, not correctness. Results keep the SQL and its
digest, file and round, query ID, row count, elapsed time, `StatementStats` and `QueryStats`; plans
have their own IDs. Elapsed time excludes later metric requests. `processedBytes` is not physical
I/O, and EXPLAIN and execution may see different snapshots during updates. Completion alone shows
neither index use nor a speedup.

For checked answers on static data:

```text
render-queries CONFIG CSV_INPUT_DIRECTORY FRESH_OUTPUT_DIRECTORY SEED INSTANCES
```

This renders 1 to 1,000 instances each of IQ-1–IQ-5, AP-1–AP-7 and AP-13 from verified HyBench
templates with seeded parameters drawn from their data domains, then records answers from a fresh
source PostgreSQL. The output must be fresh and under `results/capture/`. It does not reproduce the
upstream helper's random-row and blocked-account sampling. Inputs, SQL, templates and builds are
identity-bound; changed or unlisted SQL and incomplete outputs fail before startup. Use the output
directory with a baseline from the same CSV and `updates: false`. Results compare as multisets of
whole rows; IQ-1, IQ-2 and AP-7, which end in ORDER BY … LIMIT, compare only their ordered sort-key
values, so tied rows may differ. Integers compare exactly and other numbers to five significant
digits; timestamps ignore trailing fractional zeros and CHAR ignores padding. A mismatch fails, and
success records `oracle: matched`.

## Sink freshness

Freshness needs a dedicated `fresh_ts` or `freshness_ts` `timestamp(6)` column. The sink rewrites
only that column's after-image to its current input time; ordinary replay keeps row bytes. Sampling
uses UTC and requires successful queries with non-null results.

With `sink.monitor.freshness.verbose=true`, as in the template, the output CSV records the sample
time, the age of the newest visible measurement timestamp and the query duration. `sample_seconds`
(1 to 3,600) adds a sampling window after the drain, counted in application time; drain, window and
sink close share the `timeout_seconds` deadline. This is sampled visible-data age, not each update's
first visibility, and it does not prove that all earlier updates are visible. Capture and storage
time are excluded; account for clock and query effects. The sampler uses Trino JDBC over HTTP
without password authentication. Measure sampling overhead in separate runs.

## Capture supervision

`python3 scripts/capture-pixels.py RUN_DIRECTORY` runs preparation, input checks, Trace export,
replay-input validation and publication to object storage as one supervised pipeline. It reads
`budget.json` from the run directory, holds an exclusive lock and rejects existing supervisor
evidence; choose fresh stage and output paths and configure the Java profiles first. Required paths
and resource limits are validated before any process starts, and expected counts are checked as each
stage finishes; the budget never changes workload semantics. The pipeline does not run an Index
Service benchmark.

`reuse_cdc: true` or `reuse_baseline: true` reuses sealed inputs. Reused CSV and CDC get full checks
before use, and new inputs are validated before publication. Reused baseline descriptors are checked
before backup; experiment setup checks every baseline binding and import verifies the stored
objects. Count comparisons apply either way. Trace acceptance runs `check-replay` and requires its
validated directory to be this experiment's Trace. For an interrupted Sysbench CSV export, set
`recover_source` to an object with the previous `working_directory` and `input_directory`; the
supervisor runs `recover-cdc` first.

| Budget field | Meaning |
| --- | --- |
| `benchmark`, `selection` | `hybench` or `sysbench`, and the runtime entry whose Trace is checked; its `trace.directory` must be `experiment_directory/trace` |
| `workload` | The expected source workload: `tp` or `xp` for HyBench, the selected no-SELECT workload for Sysbench; must match the runtime entry and the sealed source evidence |
| `worktree`, `config` | Project root (default `RUN_DIRECTORY/worktree`), whose `build/sibench/sibench.jar` runs every stage, and its runtime configuration (default `run-config/runtime.json`) |
| `working_directory` | The benchmark's `artifacts.directory`, which holds the owned PostgreSQL state |
| `cdc_directory`, `csv_directory` | The actual CDC output (`source.input_directory` or the benchmark's `artifacts.directory`) and CSV input; Sysbench's CSV defaults to the CDC directory's `baseline-input` child |
| `baseline_directory`, `experiment_directory` | Fresh outputs. Relative paths resolve against `worktree` |
| `initial_rows`, `workload_requests` | Expected baseline rows, and the minimum exported workload operations Trace acceptance requires; zero requires the whole CDC input to be applied |
| `source_events` | Sysbench only: expected nonempty business transactions, without markers and empty transactions |
| `controller_heap`, `cpu_affinity_count` | Controller JVM heap, such as `1g`, and the number of CPUs taken from the supervisor's affinity, at most the CPUs it may use |
| `minimum_free_disk_bytes`, `maximum_process_rss_bytes` | Local disk reserve and the RSS limit of all owned processes |
| `space_guards`, `maximum_input_bytes`, `poll_seconds` | Optional per-filesystem reserves (`absolute_path: bytes`), a CDC directory size limit (sampled at most once a minute) and the polling interval (default 10 seconds) |
| `cos_uri`, `cos_trace` | `cos_uri` is the parent of separate `csv/`, `cdc/` and `baseline/` artifacts, each with its own manifest; `cos_trace` holds the four Trace files. Credentials come from the runtime's named variables |

The supervisor sets no overall or per-stage deadline, but enforces the disk reserves, input size,
process RSS, source failures and stop signals; individual connection, RPC and visibility waits keep
their own timeouts. `status.json`, `resources.jsonl` and
`stages/NAME/{command.json,result.json,stdout.json,stderr.log}` record progress and diagnostics.
Capture and Trace acceptance write separate receipts. A publication failure keeps the local inputs,
ends as `trace_complete_backup_failed` after a successful local pipeline and is detailed in
`publication.json`.

Each stage owns a process group until every member exits. On failure or cancellation the supervisor
sends SIGTERM, waits 60 seconds for the group, then sends SIGKILL and waits up to 10 more. A leader
that exits early cannot release its descendants, and a stage that exits zero with live descendants
fails. A failed publication's group is stopped while capture continues; if it cannot be stopped, the
pipeline fails. After the controller, any surviving owned PostgreSQL gets one `pg_ctl` stop from its
runtime, limited to 70 seconds; existing source databases are never adopted. Cleanup errors,
including a database that survives, are recorded apart from the first failure, and groups still
alive stay in `status.json.active`.

## Pixels host

Pixels runs next to the controller by default. For a remote host, start

```text
pixels-host ADDRESS:PORT BUILD_DIRECTORY WORK_ROOT TOKEN_FILE
```

and set `pixels_host: HOST:PORT` in the engine profile and `SIBENCH_PIXELS_HOST_TOKEN` on the
controller to the token file's content, at least 16 characters. The CDC-applying sink stays on the
controller, and source preparation never contacts the host. Trace runs also need the host to reach
the controller on an ephemeral port. The host authenticates the controller, checks source and native
identities and records the actual artifacts. Uploads have deadlines, may not escape their directory
or overwrite files, and are limited to 4 GiB per file. Each session owns fresh directories and
processes, and only its stopped state can be deleted. Failure keeps diagnostics.

## Trino deployment

Pixels and SIBench use JDK 17; the connector's pinned POM selects a Trino release that builds and
runs on JDK 23:

```bash
TRINO_JAVA_HOME=/path/to/jdk23 bash scripts/build-trino.sh build/services/pixels-trino
python3 scripts/install_trino.py CONNECTOR_BUILD SERVER_TAR_GZ CENTRAL_SHA1_FILE JDK23 FRESH_DESTINATION
```

Download the matching server tar.gz and its SHA-1 from Maven Central
(`io.trino:trino-server:RELEASE:tar.gz`). The installer verifies them, copies the JDK and connector
into a fresh directory and writes `deployment.json`; every deployed file must resolve inside that
directory.

Queries and freshness need exactly one of:

| Setting | Lifecycle |
| --- | --- |
| `trino.deployment_directory` | An absolute path on the Pixels host; SIBench starts and stops one coordinator-worker per run |
| `trino.server` | The fixed HTTP or HTTPS origin of a dedicated, operator-managed cluster; freshness needs HTTP. SIBench sends a user without a password, follows result pages only on that origin and reads `/v1/query/{id}` for metrics |

An external cluster needs fixed, distinct, free ports in `pixels.properties`: `etcd.port`,
`metadata.server.port`, `trans.server.port`, `retina.server.port`, `node.server.port`,
`query.schedule.server.port`, `index.server.port`, `scaling.metrics.server.port` and
`worker.coordinate.server.port`. Runs that share ports must not overlap. Managed and query-free runs
allocate omitted ports, and the etcd peer port is always allocated.

Every Trino node needs the matching connector and access to the configured storage; an external node
also needs a `PIXELS_CONFIG` properties file naming the run's Pixels hosts, ports and storage, with
COS credentials as `${VAR}` references. Remote workers need a reachable `pixels_host`; `local` binds
to loopback. Record an external cluster's build and resources yourself. Restarts clear process
caches, not operating system or storage caches.

A managed node's heap, query memory, total query memory, headroom and threads are explicit; total
query memory plus headroom must fit the heap, leaving host memory for Pixels, native allocations and
the operating system. Startup polls for readiness for about one minute and then requires a marker
scan to succeed; cloud-function execution is off.

See [Pixels validation](validation.md#pixels) for the bounded LOAD, type, source and experiment
checks.
