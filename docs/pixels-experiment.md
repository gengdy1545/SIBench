# Pixels experiments

Pixels experiments restore a sealed columnar baseline into fresh state, optionally apply committed
CDC and export primary-index Traces, run SQL or sample freshness. File replay starts no source
PostgreSQL, Debezium or benchmark client.

Build both [Pixels phases](build.md) first. Data paths require COS (`cos://`), with connections and
credential environment names in the runtime's `object_storage.cos`. Set `data_storage` in
[pixels.yaml](../config/engine/pixels/pixels.yaml) to a dedicated baseline prefix. Use
virtual-hosted addressing and expose credentials to the Pixels host and any external Trino workers.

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
Preparation uses `native.timeout_minutes`, disables Trace/queries/freshness and never contacts
`pixels_host`. CSV outputs must be fresh and under `results/capture`; other outputs must also be
fresh. Source/schema/scale, data parameters and builds must match; client counts and durations may
differ.

`workloads: [tp, xp]` loads one database, runs upstream `runTP()` to completion, then runs
`runXP(0)` on the same database under one continuous CDC capture. `[tp]` and `[xp]` select only
that stage. AP, IQ and special freshness workers are disabled; SQL, transaction mix and random
choices remain upstream behavior.

The single HyBench profile owns client counts and the required `native.phase_duration_minutes.tp`
and `.xp` durations. Equal durations do not imply equal transaction, CDC-change or index-request
counts. Each stage has a committed CDC marker, its own client summary, cumulative counts and
`phase_counts`; source evidence records the ordered `workloads` list. A failed stage prevents CDC
input publication. Native `trace.workload_requests` does not bound source preparation.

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

Both UPDATEs and the same-key DELETE/INSERT remain. Concurrent UPDATEs can affect zero rows;
validation uses actual CDC transaction metadata, not inferred SQL counts. Preparation checks zero
client SELECTs and complete source transactions. The `prepare-csv` and combined
`prepare-pixels-inputs` commands are HyBench-only.

For wide Sysbench rows, start baseline LOAD with `load.threads: 2`. `load.rows_per_file` bounds
shards. The LOAD helper has a separate 4 GiB heap; increasing daemon heaps does not enlarge it or
change workload/replay concurrency.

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
`markers` counts marker transactions. These are not index-operation or distinct-row counts.

Preparation binds CSV descriptors and sizes; CDC hashes materialized copies after loading, and
Pixels hashes during conversion. Same-filesystem copies may share hard links. CDC needs FULL replica
identity and rejects primary-key changes. After the workload, preparation waits up to two minutes
for a committed end marker at the file writer and 60 seconds for normal shutdown. Failure retains
diagnostics/database; success publishes and deletes the database. A marker proves capture progress
only.

Baseline manifests also bind COS objects, row groups, hidden timestamps and index bucket count.
Empty tables have schema and zero counts without files. `check-pixels-baseline` validates local
descriptors; import verifies remote contents. LOAD renews its transaction lease while encoding and
publishing visibility; renewal or visibility failure prevents publication.

Each experiment copies bound objects into a fresh COS prefix, validates contents and rebuilds
indexes/visibility with fresh physical identities. COS endpoint/region/bucket and Pixels
source/patch identities must match. Restore cost is reported separately. Success requires normal
shutdown before result/Trace publication, then deletes owned working state and the run's COS prefix.
Failure retains diagnostics and owned objects; cleanup failure leaves a published Trace valid. This
restores a baseline, not crash state.

Use the shared [input transfer workflow](generate.md#transfer-inputs) for CSV, CDC and baseline
manifests. Columnar data stays at its bound COS prefix. File replay reads source identity/schema
from sealed inputs, not benchmark profiles.

## Modes and configuration

The runtime's `pixels_experiment` mapping owns run settings; engine resources and hosts belong to
the Pixels YAML.

| Setting | Behavior |
| --- | --- |
| `updates` | Default true, requires CDC. False rejects CDC, an update prefix and freshness. |
| `trace` | Default false. True exports baseline reconstruction and actual primary-index calls; rejects queries/freshness. Unsupported index calls fail, and replay cannot request secondary indexes. |
| `max_transactions` | 0 consumes all input; positive values cap a complete prefix including markers, within the input count. |
| `workload_requests` | Default 0 (disabled). A positive exported-request target stops admission at transaction boundaries; requires updates and Trace. |
| `minimum_workload_requests` | Default 0 (disabled). Requires the complete CDC input to export at least this many requests before Trace publication; requires updates and Trace. |
| `max_in_flight_transactions` | Default 64, range 1–65,536. With a request budget, bounds admitted CDC transactions awaiting complete Trace projection, including markers. |
| `queries.enabled` | Default false; `timing` is `after` updates or `during` application. |
| `freshness.enabled` | Default false; requires updates and is independent of business queries. |
| `timeout_seconds` | Bounds target operations and application/drain. Preparation, individual queries and cleanup have separate bounds. |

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

For a fixed-duration capture, set `minimum_workload_requests` instead of a stopping target. It
consumes all CDC once, counts the same exported primitive requests and checks the minimum after
drain and normal shutdown, before Trace publication. A shortfall keeps diagnostics and the
`INCOMPLETE` Trace without a manifest. Successful source evidence records `request_minimum` with
the minimum and actual counts. This mode requires both `workload_requests` and `max_transactions`
to be zero; it never cuts a stage short or repeats source transactions to fill a deficit.

| Capture intent | `workload_requests` | `minimum_workload_requests` | `max_transactions` |
| --- | ---: | ---: | ---: |
| HyBench: retain complete TP and AT stages, require at least 10 million requests | 0 | 10000000 | 0 |
| Sysbench: stop at 10 million requests and drain admitted transactions | 10000000 | 0 | 0 |

These are alternative controls. A stopping target follows source order and can stop before a later
HyBench stage. Use the full-input minimum when all selected stages must appear in the Trace.
Neither mode promises an exact request count or equal index-request shares between stages.

### Static queries

Set `updates: false`, `queries.enabled: true`, a SQL directory and [Trino](#trino-deployment):

```bash
java -jar build/sibench/sibench.jar pixels-experiment config/sibench.yaml \
  results/inputs/hybench-pixels results/pixels/static-run
```

Static runs need neither original CSV nor CDC. Update runs verify CDC hashes and common CSV/schema
bindings; retained CSV copies receive descriptor/size checks. Preparation, fetch and
`check-cdc-input` fully hash those copies.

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

Every Trino node needs the matching connector, Pixels hosts/ports and COS credentials. Remote
workers need reachable `pixels_host`; `local` binds loopback. Record external build/resources
separately from SIBench's effective settings. Restarts clear process caches, not OS/storage caches.

Managed heap, query memory, total query memory, headroom and threads are explicit. Total query
memory plus headroom must fit the heap, leaving host memory for Pixels, native allocations and the
OS. Startup checks readiness within one minute and a successful marker scan; cloud-function
execution is disabled.

See [Pixels validation](validation.md#pixels) for bounded LOAD, type, source and replay checks.
