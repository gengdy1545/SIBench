# Pixels experiments

Pixels experiments restore a sealed columnar baseline into fresh state, optionally apply committed
CDC and export primary-index Traces, run SQL or sample freshness. File replay starts no source
PostgreSQL, Debezium or benchmark client.

Build both [Pixels phases](build.md) first. Set `data_storage` in
[pixels.yaml](../config/engine/pixels/pixels.yaml) to a dedicated `cos://BUCKET/PREFIX` or
`file:///absolute/directory` on the Pixels host. Each run creates a unique child under that root.
COS endpoint, region, enabled storage schemes and credentials belong to
[pixels.properties](../config/engine/pixels/pixels.properties). Pixels does not inherit the runtime's
`object_storage` profiles; those configure SIBench artifact publication. Credentials must be available
on the Pixels host and any external Trino workers. Set `cos.access.key` and `cos.secret.key` directly;
these are plain-text values and are copied into every run's property snapshot, so restrict access to
`pixels.properties` and to the snapshot/results directories accordingly. Temporary (session) credentials
are not supported; only access-key/secret-key credentials.

For local storage, CSV and CDC may stay on a separate mounted filesystem. Baseline preparation still
materializes converted LOAD input on the Pixels host. The sealed columnar baseline stays under
`data_storage` after service cleanup; each experiment copies it into a separate run and verifies the
copied bytes before rebuilding indexes. Budget for both baseline copies plus LOAD scratch, indexes,
Retina state and Trace output. This is the same prepare/restore lifecycle as COS, not a single-instance
LOAD-to-Trace workflow. Local baselines must be accessible at their recorded paths on the execution
host; a manifest alone does not transfer them to another machine. External query workers also need
access to those paths.

## Configuration ownership

| Setting | Authoritative input |
| --- | --- |
| Pixels engine and storage tuning, optional fixed service ports | Native `pixels.properties`; unspecified keys keep the pinned build's defaults. |
| Coordinator, Retina, sink, LOAD and setup JVM options | Files referenced by `jvm` in the engine profile, using the native `*-jvm.config` format. |
| LOAD row count, consumers, encoding and padding | `load.row_num`, `consumer_thread_num`, `encoding_level`, `nulls_padding`, using the native CLI names. |
| Sink throughput, batching, retries and capture polling | Native `pixels-sink.properties`; unsupported source filters and transformations are rejected. |
| Build, host agent, destination root, source PostgreSQL and experiment selection | SIBench orchestration configuration. |

JVM files contain whitespace-separated options and optional whole-line `#` comments. SIBench passes
these options unchanged; it does not remove `-Xmx`, append a replacement collector or overwrite custom
sink logging. It owns the process entry point, classpath and reporting/tracing arguments. Duplicate
options and conflicting experiment system properties fail explicitly. Relative config file references
resolve against the engine profile directory; resolved options are captured in the effective settings.

Managed service hosts, metadata/index/cache directories, Retina checkpoint paths and the compiled
visibility capacity remain owned by the isolated run. The supported capture contract requires Retina
and the index server, RocksDB/SQLite indexes, disabled storage GC and disabled upsert mode. Matching
explicit values are accepted; conflicting values are rejected. Other known native properties are
passed through, including location-like names unrelated to owned state. Unknown Pixels keys fail
against the pinned build's property catalog. Fixed service ports retain their supplied values; omitted
ports are allocated for the run.

Sink source wiring, schema selection, transaction metadata, converters and snapshot mode preserve the
CSV/CDC binding. Filters, transformations and alternate source modes remain unsupported. Freshness
experiments supply their required monitoring/query settings; contradictory explicit properties fail
instead of being silently replaced. Native monitoring intervals remain configurable. The generated
`pixels.properties` and `sink.properties` record the effective settings.

Existing engine profiles must replace `memory.*_heap` and `load.heap` with JVM config files, rename
`load.rows_per_file` to `load.row_num` and `load.threads` to `load.consumer_thread_num`, and specify
`encoding_level` and `nulls_padding`. Move Pixels COS connection settings from the runtime profile to
Pixels properties. Update controller and Pixels host together; the request now transports native
options. Rebuild the Pixels Java binding for LOAD option transport and local baseline copying.
Existing COS baseline manifests remain readable with a matching storage deployment and reader.

## Prepare once, restore for each run

Preparation requires exactly one HyBench or Sysbench entry in the runtime's `benchmarks` map. Select
a [source workload](generate.md#workload-selection) explicitly: HyBench XP needs
`native.xp_query_clients: 0`; Sysbench uses `oltp_read_write_no_selects`. Incompatible options are
rejected without modification.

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

The combined preparation runs CDC and baseline branches concurrently. CDC goes to the benchmark's
`artifacts.directory`; the baseline uses the explicit destination. Each branch also has an
independent command:

```text
prepare-cdc CONFIG CSV_INPUT_DIRECTORY
prepare-pixels-baseline CONFIG CSV_INPUT_DIRECTORY FRESH_OUTPUT_DIRECTORY
```

A failed branch leaves the other's finished artifact usable. CSV preparation requires the built
HyBench client; CDC additionally requires the Pixels build's source PostgreSQL and sink binding.
Source preparation has no overall wall-clock cutoff, disables Trace/queries/freshness and never
contacts `pixels_host`. Sysbench event counts and the HyBench [source change budget](#source-change-budget)
own workload completion. With a zero operation target, HyBench instead uses its explicitly configured
`native.duration_minutes`. `native.timeout_minutes` bounds individual Pixels baseline host operations
and native PostgreSQL Trace generation clients. It does not limit Pixels source preparation. CSV outputs
must be fresh and under `results/capture`; other outputs must also be fresh. Source/schema/scale,
data parameters and builds must match; client counts and workload budgets may differ.

TP invokes upstream `runTP()`; XP invokes `runXP(0)`. AP, IQ and special freshness workers are
disabled; SQL, transaction mix and random choices remain upstream behavior. Separate workloads
may share sealed CSV and Pixels baselines, but require fresh source databases, CDC inputs and Traces.
Each has one committed end marker and a client summary. Source evidence records its `workloads`
selection, common `counts`, and timing and `source_budget` under `stages`.

Source `result.json` separates `baseline_load_seconds` from Sysbench's
`baseline_export_seconds`; `baseline_preparation_seconds` includes initialization and ends before
CDC slot/sink startup. Each stage records `client_seconds` (client process, including startup) and `drain_seconds`
(the committed marker reaching the CDC writer), alongside their combined `seconds`.
Trace `workload_operations` excludes markers and reflects actual coalesced index operations.
A stopped prefix may end before the source's end marker.

### Sysbench

```bash
java -jar build/sibench/sibench.jar prepare-cdc config/sibench.yaml
java -jar build/sibench/sibench.jar prepare-pixels-baseline config/sibench.yaml \
  results/capture/sysbench/baseline-input results/inputs/sysbench-pixels
java -jar build/sibench/sibench.jar pixels-experiment config/sibench.yaml \
  results/capture/sysbench results/inputs/sysbench-pixels results/pixels/sysbench-run
```

Use the selected workload's actual `artifacts.directory` in these paths. Sysbench requires upstream
`oltp_read_write` with `point-selects: 0`, `range-selects: false` and `skip-trx: false`. It prepares
one fresh PostgreSQL database, exports its actual initial rows into `baseline-input/`, then runs the
workload in that same database. `events` counts source transactions independently of the Trace
request budget.

The public Sysbench profile prepares 100,000,000 rows and supplies 20,000,000 source transaction
events. Select only `sysbench-no-selects` for preparation. The runtime defaults to a target of
100,000,000 actual index operations, as for HyBench, with [transaction-boundary stopping](#request-budget).
Source events are a supply budget, not an index-operation count; only the exported-request check
establishes that the target was reached. See the [four dataset scales](generate.md#configure-and-run).

Both UPDATEs and the same-key DELETE/INSERT remain. Concurrent UPDATEs can affect zero rows;
validation uses actual CDC transaction metadata, not inferred SQL counts. Preparation checks zero
client SELECTs and exactly `events` nonempty business transactions plus one standalone, single-row
end-marker transaction. Logical decoding may also emit transaction boundaries with no published rows;
these empty transactions are validated and retained in source order, but cannot replace business
events or contribute index operations. Manifests require `source_evidence.completed_source_events`;
`check-cdc-input INPUT_DIRECTORY [SYSBENCH_SOURCE_EVENTS]` also accepts an independent expected event
count for Sysbench. The `prepare-csv` and combined
`prepare-pixels-inputs` commands are HyBench-only.

For Sysbench, optional `source.input_directory` in the Pixels engine profile selects an absolute,
fresh CSV/CDC directory on another filesystem. It must not overlap the benchmark's
`artifacts.directory`, which continues to hold PostgreSQL, sink state and client logs. The default
keeps both in `artifacts.directory`. Use the selected input directory for subsequent checks,
publication and Pixels experiments; its `baseline-input/` holds the original CSV artifact.
The CDC manifest references those nested CSV files directly, without hard links or a second payload
copy. Schema/DDL descriptors remain self-contained and all CSV/CDC hashes are still verified.
Separate input placement currently requires Sysbench; HyBench rejects that option.
For separate input storage, capture waits at most two minutes for closed CDC file lengths to become
visible to the controller, then applies the same full integrity and transaction validation. The wait
does not establish remote durability or permit mismatched contents.

Keep the database on a filesystem supporting PostgreSQL permissions and random writes. Validate
the input filesystem's large-file behavior, publication and capacity reporting separately; a
mounted cloud drive's reported free space may not reflect its quota. Run source capture to successful
input publication and database cleanup before Pixels LOAD when sharing a constrained local disk.
LOAD materializes converted input files, so its temporary disk requirement remains part of the budget.

Baseline preparation's `result.json.timings` separates conversion, host upload, LOAD and inventory
export. `load_seconds` ends when LOAD returns after visibility publication. Experiment
`timings.json` separately records `baseline_import_seconds` and `apply_and_drain_seconds`; the
latter includes file-sink startup, input verification, application, drain and normal sink shutdown.
Use actual rows, business changes or exported index operations with their matching interval.
These rates describe the configured capture pipeline, including tracing when enabled.

For a Sysbench preparation interrupted during CSV export, `recover-cdc CONFIG
PREVIOUS_WORKING_DIRECTORY PREVIOUS_INPUT_DIRECTORY` accepts only a stopped, retained source with
matching benchmark/client/engine identities and no CDC or workload started. Configure fresh working
and input destinations. Recovery claims the old source exclusively, relocates its PostgreSQL data,
and checks that no marker, publication or replication slot exists. In one repeatable-read snapshot,
it compares each retained CSV byte to source COPY output and checks table row counts. Matching full
files are relocated with provenance receipts; matching truncated files are preserved and exported
again. Mismatched bytes fail recovery. Normal full CSV/CDC validation still gates publication.
This is not recovery of a partially applied workload or Index Trace.

The public template uses `-Xmx8g` in `load-jvm.config` for the separate LOAD JVM and
`load.consumer_thread_num: 8` concurrent consumers per table. Tables load sequentially; each consumer
reads one input shard at a time, so shard count limits useful concurrency. `load.row_num` bounds input
shards and output file rows. For wide Sysbench rows, measure peak memory when choosing concurrency.
Budget LOAD together with the controller, coordinator, Retina, concurrent publication and native
allocations; `-Xmx` is not a total process memory limit. Daemon heaps do not enlarge the LOAD heap.
Other setup helpers, including baseline import/export, use the separate `setup-jvm.config`.

The public Pixels properties enable Retina Memory GC at the upstream default interval of 300
seconds (`retina.gc.interval`). This folds obsolete visibility versions and also publishes recovery
checkpoints. It is separate from JVM GC and MemTable reference release. Storage GC remains disabled
by SIBench because physical rewrites are outside the current [Trace contract](trace.md).

### Capture supervision

`python3 scripts/capture-pixels.py RUN_DIRECTORY` orchestrates preparation, input checks, Pixels
Trace export, replay-input validation and object-store publication. It reads `budget.json` from the
run directory and holds an exclusive supervisor lock. Existing supervisor evidence is rejected;
choose fresh stage/output paths and configure the Java profiles first. The budget checks expected
counts without changing workload semantics.
Set `reuse_cdc: true` or `reuse_baseline: true` to reuse sealed inputs. Reused CSV/CDC receive full
checks before consumption; new preparation validates them before publication. Reused baseline
descriptors are checked before backup; experiment setup checks all baseline bindings and import
verifies remote objects. Run-budget comparisons apply in every case. Trace acceptance separately
runs `check-replay` and requires its validated directory to match this experiment's Trace.
For interrupted Sysbench CSV export, instead set `recover_source` to an object containing the previous
`working_directory` and `input_directory`; the supervisor invokes `recover-cdc` before continuing.
This pipeline does not run an Index Service benchmark.

| Budget field | Meaning |
| --- | --- |
| `benchmark`, `selection` | `hybench` or `sysbench`, and the runtime entry whose Trace is checked. Its `trace.directory` must point to `experiment_directory/trace`. |
| `workload` | Required expected source workload: `tp` or `xp` for HyBench, or the selected no-SELECT Sysbench workload. Must match the runtime entry and sealed source evidence. |
| `worktree`, `config` | Project root (default `RUN_DIRECTORY/worktree`) and its runtime config (default `run-config/runtime.json`). |
| `working_directory` | Selected benchmark's `artifacts.directory`, including the owned PostgreSQL state. |
| `cdc_directory`, `csv_directory` | Actual CDC/CSV inputs. Defaults: `results/capture/sysbench-cdc` and its `baseline-input` child. For HyBench, set separate CSV and CDC paths. |
| `baseline_directory`, `experiment_directory` | Fresh outputs; defaults: `results/inputs/sysbench-pixels` and `results/pixels/sysbench`. Paths resolve against `worktree`; absolute paths are accepted. |
| `initial_rows`, `workload_requests` | Expected baseline rows and minimum exported workload operations. `workload_requests` is a required nonnegative integer. Both must agree with the selected Java configuration. |
| `source_events` | Required for Sysbench: expected completed nonempty business transactions, excluding markers and empty CDC transactions; checked by Java. |
| `controller_heap`, `cpu_affinity_count` | Controller JVM heap, such as `1g`, and number of CPUs selected from the supervisor's allowed affinity. |
| `minimum_free_disk_bytes`, `maximum_process_rss_bytes` | Required local disk reserve and total owned-process RSS limit. |
| `space_guards`, `maximum_input_bytes`, `poll_seconds` | Optional per-filesystem reserves (`absolute_path: bytes`), CDC directory byte limit, and polling interval (default 10 seconds). Input size is sampled at most once per minute. |
| `cos_uri`, `cos_trace` | `cos_uri` is the parent of separate `csv/`, `cdc/` and `baseline/` artifact directories, each with its own `manifest.json`. `cos_trace` holds the four Trace files directly. Credentials come from the runtime's named environment variables. |

The supervisor has no overall or per-stage wall-clock deadline, including CSV export, validation
and publication. Disk reserve, input size, process RSS, source failures and
explicit stop signals remain enforced. Individual connection/RPC/visibility waits and shutdown
retain their timeouts. HyBench source completion follows the [source change budget](#source-change-budget).

`status.json`, `resources.jsonl` and `stages/NAME/{command.json,result.json,stdout.json,stderr.log}`
record progress and diagnostics. Capture and Trace acceptance have separate receipts. Publication
failure leaves local inputs intact and yields `trace_complete_backup_failed` after a successful
local pipeline; inspect `publication.json` for failed backups.

Each stage owns a process group until all live members exit. Failure or cancellation sends SIGTERM,
allows 60 seconds for the whole group, then sends SIGKILL and waits up to 10 more seconds. A leader
exiting early cannot release its descendants; a stage exiting zero with live descendants also fails.
Publication failures clean only their own group while capture continues. After controller cleanup,
any surviving owned PostgreSQL is stopped with its matching runtime's `pg_ctl`, bounded to 70
seconds. Existing source databases are never adopted. Cleanup errors are recorded separately from
the first failure, and groups that remain alive stay in `status.json.active`.

## Inputs and lifecycle

Inputs are immutable. Manifests bind source/build identities, schema, counts, relative paths, sizes
and SHA-256. CSV and Pixels baseline manifests require an explicit `source_evidence.benchmark`
(`hybench` or `sysbench`); source DDL never substitutes for that identity. HyBench column types
derive from its pinned `ddl_pg.sql`: `transfer.id` is BIGINT/Java long; the other 17 identifier
columns remain integers.

Validation rejects symlinks, traversal, aliases, missing/unlisted/reordered files, malformed counts,
hash/schema mismatches and incomplete/unsupported transactions. Manifests and CDC frames are limited
to 16 MiB; files hold whole transactions and positive int32 `sink.proto.maxRecords` limits
transactions per file. CDC totals include markers; `businessChanges` excludes marker rows and
`markers` counts standalone single-row marker transactions. The common counters are
`transactions`, `changes`, `businessChanges` and `markers`; each must agree with the frames.
Complete transactions with zero rows remain in source order and count toward transaction prefixes.
They need no separate manifest counter. HyBench acceptance uses a completed workload, its drained
markers and successful application; it imposes no transaction-classification counts. Sysbench
additionally counts nonempty business transactions while reading CDC and compares them with
`source_evidence.completed_source_events`. Row changes and source transactions are not index-operation
or distinct-row counts.

Preparation binds CSV descriptors and sizes; CDC hashes retained CSVs before publication, and
Pixels hashes during conversion. HyBench materializes copies which may share hard links on the same
filesystem; Sysbench retains its nested baseline directly. CDC needs FULL replica
identity and rejects primary-key changes. After the workload, preparation waits up to two minutes
for a committed end marker at the file writer and 60 seconds for normal shutdown. Failure retains
diagnostics/database; success publishes and deletes the database. A marker proves capture progress
only.

Baseline manifests also bind columnar files, row groups, hidden timestamps and index bucket count.
Empty tables have schema and zero counts without files. `check-pixels-baseline` validates local
descriptors; import verifies file contents on the Pixels host. LOAD renews its transaction lease while encoding and
publishing visibility; renewal or visibility failure prevents publication.

Each experiment copies bound files into a fresh storage prefix, validates contents and rebuilds
indexes/visibility with fresh physical identities. Storage schemes, COS endpoint/region/bucket when
applicable, and Pixels source/patch identities must match. Restore cost is reported separately. Success requires normal
shutdown before result/Trace publication, then deletes owned working state and the run's storage prefix.
Failure retains diagnostics and owned objects; cleanup failure leaves a published Trace valid. This
restores a baseline, not crash state.

Use the shared [input transfer workflow](generate.md#transfer-inputs) for CSV, CDC and baseline
manifests. Columnar data stays at its bound storage path. File replay reads source identity/schema
from sealed inputs, not benchmark profiles.

## Modes and configuration

The runtime's `pixels_experiment` mapping owns run settings; engine resources and hosts belong to
the Pixels YAML.

| Setting | Behavior |
| --- | --- |
| `updates` | Default true, requires CDC. False rejects CDC, an update prefix and freshness. |
| `trace` | Public template: true. Exports baseline reconstruction and actual primary-index calls; rejects queries/freshness. Unsupported index calls fail, and replay cannot request secondary indexes. |
| `max_transactions` | 0 imposes no transaction-count cap; positive values cap a complete prefix including markers, within the input count. A request target can stop admission earlier. |
| `workload_requests` | Public template: 100000000; omitted: 0 (disabled). A positive exported-request target stops admission at transaction boundaries and bounds HyBench's captured source changes; Sysbench keeps its explicit event budget. Requires updates and Trace. |
| `minimum_workload_requests` | Default 0 (disabled). Requires the complete CDC input to export at least this many requests before Trace publication; requires updates and Trace, with both stopping targets set to zero. |
| `max_in_flight_transactions` | Default 64, range 1–65,536. With a request budget, bounds admitted CDC transactions awaiting complete Trace projection, including markers. |
| `queries.enabled` | Default false; `timing` is `after` updates or `during` application. |
| `freshness.enabled` | Default false; requires updates and is independent of business queries. |
| `timeout_seconds` | Public template: 172800 seconds (48 hours). Positive timeout, at most 259200 seconds (72 hours), for individual target operations, barriers and final drain. It is not a deadline for the complete CDC application or request-count target. Configuration and the local/remote host protocol share this per-operation limit. Individual queries and cleanup have separate bounds. |

### Request budget

`pixels_experiment.workload_requests` counts actual exported Get/Put/Delete after committed-write
coalescing, excluding baseline, grouping metadata and markers. It is independent of native
`trace.workload_requests` and never estimates from SQL or CDC rows.

Admission stops at the target; admitted transactions and tracer barriers drain before normal
shutdown/publication. The target is a lower bound. The in-flight limit bounds transactions, not
operations or bytes. `request-budget.json` and source evidence record target, actual count,
overshoot and peak admission window.

Input is finite and consumed once in source order. Exhausting it or `max_transactions` below the
target retains diagnostics and a shortfall report without publishing Trace. Zero consumes the whole
input/prefix. Even a budget stop hashes the remainder of the consumed CDC file. Application verifies
complete transaction/change totals and drain.

For a complete-input export, set `minimum_workload_requests` instead of a stopping target. It
consumes all CDC once, counts the same exported primitive requests and checks the minimum after
drain and normal shutdown, before Trace publication. A shortfall keeps diagnostics and the
`INCOMPLETE` Trace without a manifest. Successful source evidence records `request_minimum` with
the minimum and actual counts. This mode requires both `workload_requests` and `max_transactions`
to be zero; it never cuts a stage short or repeats source transactions to fill a deficit.

| Capture intent | `workload_requests` | `minimum_workload_requests` | `max_transactions` |
| --- | ---: | ---: | ---: |
| Default: target 100 million operations from the selected workload and drain admitted transactions | 100000000 | 0 | 0 |
| Full-input export: retain the complete CDC input and require at least 100 million requests | 0 | 100000000 | 0 |

These are alternative controls. Neither promises an exact request count.

### Source change budget

Source capture and Trace export are separate stages, so the operation target cannot stop PostgreSQL
directly. Two layers divide the work:

| Layer | Stops on | Role |
| --- | --- | --- |
| HyBench PostgreSQL CDC capture | Committed business changes CDC has captured | A finite, reproducible CDC input |
| Pixels Trace export | Actual accumulated index operations | Ends at the target on a complete transaction boundary |

`prepare-cdc` estimates the source supply from the configured operation rate, polls captured
business changes roughly once a second, and signals the client when they reach:

```text
changes = ceil(workload_requests / ops_per_change * (1 + margin_percent / 100))
```

Rates live in `native.source_budget.operations_per_1000_changes`, as integer operations per 1000
business changes. The public profile supplies TP's rate only; budgeted XP needs an independently
calibrated rate. A missing rate fails before database load. [Calibrate the rate and margin](validation.md#source-change-budget)
at the intended scale, client count and deployment; neither guarantees the exported operation count.

Clients poll the stop file between complete business calls and finish in-flight work. Its changes
are retained as overshoot, which can mask an insufficient margin in small runs. A positive target
disables the upstream timer: CDC health checks, resource guards and cancellation remain active,
and completion requires the stop signal. With a zero target, `native.duration_minutes` controls
the workload. `native.timeout_minutes` never bounds this source capture. Source evidence records
the observed `client_seconds`; throughput at one scale or host does not establish another.

Client `summary.json` separately reports diagnostic call attempts, histogram samples, SQL failures
and query samples, plus per-type TP or AT counts. Samples include business rollbacks and do not
establish committed transaction counts. These counters do not control or calibrate the change budget.

If the input runs out before the target, the run keeps its CDC and diagnostics, reports the shortfall
and fails acceptance rather than publishing a short Trace.

`trace-acceptance.json.calibration` divides actual workload operations by
`selected_input.businessChanges`, so numerator and denominator cover the same complete input or
transaction prefix. It records both captured and exported changes, `complete_input`, and
`operations_per_1000_changes`; zero exported changes yield `not_measured`. Calibrate each workload
independently and check the rate at the intended scale and configuration.

### Static queries

Set `updates: false`, `trace: false`, `workload_requests: 0`, `minimum_workload_requests: 0`, `queries.enabled: true`,
a SQL directory and [Trino](#trino-deployment):

```bash
java -jar build/sibench/sibench.jar pixels-experiment config/sibench.yaml \
  results/inputs/hybench-pixels results/pixels/static-run
```

Static runs need neither original CSV nor CDC. Update setup checks manifests, file inventory, sizes
and common CSV/schema bindings without scanning CDC payloads. Application validates transaction
structure and hashes each consumed CDC file in the same pass that forwards its frames, including
the unselected tail of the last file. A full read also verifies the manifest totals and Sysbench
source events. Failed validation prevents result and Trace publication. Retained CSV copies receive
descriptor/size checks because application never reads them. Preparation, fetch and the explicit
`check-cdc-input` command fully validate the CSV/CDC artifact.

## Query workload and results

`queries.directory` holds ready-to-run UTF-8 `.sql` files, one resolved statement per file, sorted
by name. Positive finite `rounds` repeats them. Each receives EXPLAIN, execution and full page
consumption; SQL/HTTP errors and timeouts fail without business-query retries.

Ordinary SQL records performance/completion, not reference correctness. Results retain SQL/digest,
file/round, Query ID, row count, elapsed time, StatementStats and QueryStats; plans have separate
IDs. Elapsed time excludes later metrics requests. `processedBytes` is not physical I/O, and
EXPLAIN/execution may see different snapshots during updates. Completion alone proves neither index
use nor speedup.

For an independent static oracle:

```text
render-queries CONFIG CSV_INPUT_DIRECTORY FRESH_OUTPUT_DIRECTORY SEED INSTANCES
```

This renders IQ-1–IQ-5, AP-1–AP-7 and AP-13 from verified HyBench templates with seeded parameters
from their data domains, then records answers in fresh source PostgreSQL. It does not reproduce
helper random-row/blocked-account sampling. Inputs, SQL, templates and builds are identity-bound;
changed/unlisted SQL and INCOMPLETE outputs fail before startup. Use that directory with the same
CSV-derived baseline and `updates: false`. Other templates and updated-data answers are unsupported.

Results compare as multisets; ORDER BY/LIMIT compares ordered sort keys to allow tied rows. Integers
are exact; other numbers use five significant digits. Timestamps ignore trailing fractional zeros
and CHAR ignores padding. Mismatch fails; success records `oracle: matched`.

## Sink freshness

Freshness requires a dedicated `fresh_ts` or `freshness_ts` timestamp(6) column. Only its
after-image is rebased to current sink input time; ordinary replay preserves row bytes. Sampling
uses UTC and requires non-null successful queries.

CSV records sample time, age of the maximum visible measurement timestamp and query duration.
`sample_seconds` adds a bounded post-drain window included in application time. This is sampled
visible-data age, not per-update first visibility or proof that all earlier updates are visible.
Capture/storage time is excluded; account for clock and query effects. The sampler uses HTTP Trino
JDBC without password authentication; business-query HTTPS support does not extend to it. Separate
runs isolate sampling overhead.

## Pixels host

Local execution is the default. For a remote host:

```text
pixels-host ADDRESS:PORT BUILD_DIRECTORY WORK_ROOT TOKEN_FILE
```

Set `pixels_host: HOST:PORT` and supply `SIBENCH_PIXELS_HOST_TOKEN` on the controller. The
file-applying sink stays on the controller; source preparation does not contact the host. The host
authenticates, checks source/native identities and records actual artifacts. Uploads have deadlines,
reject escapes/overwrites and allow at most 4 GiB per shard. Sessions own fresh
directories/processes; only stopped owned state can be deleted. Failure keeps diagnostics.

## Trino deployment

Pixels/SIBench use JDK 17; the connector's pinned POM selects Trino, built/run with JDK 23:

```bash
TRINO_JAVA_HOME=/path/to/jdk23 bash scripts/build-trino.sh build/services/pixels-trino
python3 scripts/install_trino.py CONNECTOR_BUILD SERVER_TAR_GZ CENTRAL_SHA1_FILE JDK23 FRESH_DESTINATION
```

Obtain the matching server tar.gz and SHA-1 from Maven Central
(`io.trino:trino-server:RELEASE:tar.gz`). The installer verifies them, copies JDK/connector into a
fresh directory and publishes `deployment.json`. Deployed files must resolve inside that directory;
the runtime needs a valid trust store.

Queries/freshness require exactly one of:

| Setting | Lifecycle |
| --- | --- |
| `trino.deployment_directory` | Absolute Pixels-host path; SIBench starts/stops a coordinator-worker per run. |
| `trino.server` | Fixed HTTP(S) origin of a dedicated operator-managed cluster; freshness requires HTTP. |

External clusters need fixed, distinct, available ports in Pixels properties: `etcd.port`,
`metadata.server.port`, `trans.server.port`, `retina.server.port`, `node.server.port`,
`query.schedule.server.port`, `index.server.port`, `scaling.metrics.server.port` and
`worker.coordinate.server.port`. Serialize runs sharing ports. Managed/query-disabled runs can
allocate unspecified ports; the etcd peer port is always automatic.

Every Trino node needs the matching connector, Pixels hosts/ports and access to the configured storage. Remote
workers need reachable `pixels_host`; `local` binds loopback. Record external build/resources
separately from SIBench's effective settings. Restarts clear process caches, not OS/storage caches.

Managed heap, query memory, total query memory, headroom and threads are explicit. Total query
memory plus headroom must fit the heap, leaving host memory for Pixels, native allocations and the
OS. Startup checks readiness within one minute and a successful marker scan; cloud-function
execution is disabled.

See [Pixels validation](validation.md#pixels) for bounded LOAD, type, source and replay checks.
