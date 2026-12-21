# Validation

Tests check contracts locally; opt-in checks exercise real engines, services and storage. None of
them establishes full-input capacity, remote durability, recovery or equal resource costs: those
need explicit acceptance runs on the real deployment.

## Run the default suites

After [building the prerequisites](build.md):

```bash
mvn spotless:check test
python3 -m unittest discover -s src/test/python -p 'test_*.py'
```

`spotless:check` verifies the Java layout (google-java-format, AOSP style); `mvn spotless:apply`
fixes it. Use JDK 17 and local socket access. While editing, run the affected classes with
`mvn -Dtest=CLASS test`; run the full suite when the change is complete.
`-Dsibench.build.directory=ABSOLUTE_PATH` isolates Maven outputs; custom engine locations need the
properties listed in [Build](build.md). After deleting or renaming tests, use a fresh output
directory or `mvn clean test`, or Maven may run stale compiled tests.

Plot report-comparison checks run with the Python suite. Also run affected plot scripts on bounded
input and inspect the figures ([Plotting](../graph/README.md#validate-a-plot-change)). Install
`graph/requirements.txt` in the Python environment used for these checks.

## How tests are organized

A test lives in the package of the contract it checks, under
[src/test/java/org/sibench/](../src/test/java/org/sibench/): configuration parsing in `config`, the
Trace format and transaction visibility in `trace`, capture workflows in `capture` and the
PostgreSQL fact projection in `capture.postgres`, scheduling and the replay client in `replay`,
service and backend behavior in `adapters`, and analysis reports in `analysis`. Shared setup lives
in support classes such as `BenchmarkFixtures`, `InputFixtures`, `VersionedOperations`,
`IndexTestSupport` and `CdcCaptureFixture`.

## Opt-in checks

`*Check` classes do not run in `mvn test`. Run a JUnit check with
`mvn -Dtest=CLASS test` and the properties it needs. PostgreSQL checks use the instrumented runtime
that Maven passes as `sibench.postgres.runtime` (set `-Dpostgres.build.directory` for a custom
location). Capture checks create their working directories under `results/capture/`, which must
exist. Diagnostics with a `main` method run on the test classpath:

```sh
mvn -DskipTests package dependency:build-classpath -Dmdep.outputFile=build/sibench/test-classpath.txt
CHECK_CP="build/sibench/test-classes:build/sibench/sibench.jar:$(cat build/sibench/test-classpath.txt)"
```

| Check | Covers | Needs |
| --- | --- | --- |
| `PostgresCaptureCheck` | Fact delivery while sources run, back pressure and retained aborted actions | PostgreSQL runtime |
| `PostgresHistoryCheck`, `PostgresVersionsCheck` | Loaded RowID keys after vacuum; commit-version lookups without a workload-long transaction ID | PostgreSQL runtime |
| `PostgresAccessesCheck`, `PostgresProjectionCheck` | Index accesses against hand-checked rows; rollback, statement snapshots, bitmap groups and spill reclamation | PostgreSQL runtime |
| `PostgresGenerationCheck` | Small end-to-end Sysbench and HyBench generation with independent replay | PostgreSQL runtime, `sibench.sysbench.build`, `sibench.hybench.build` |
| `HybenchSamplingCheck` | The patched sampler draws only available IDs | `sibench.hybench.build` |
| `RocksDbHistoryCheck`, `RocksYcsbCheck` | Timestamped RocksDB rows, RowIDs and the YCSB binding | `sibench.rocksdb.library` |
| `RocksGenerationCheck` | Upstream YCSB generation with independent replay | `sibench.rocksdb.build`, `sibench.ycsb.build` |
| `InputStoreCheck` | Round trip of a published input | `sibench.storage.config` (a runtime with the connection), a fresh `sibench.storage.uri` and its credential variables |
| `CdcPreparationCheck` | Real PostgreSQL and sink capture: complete row changes, independently observed commits, terminated captures | `sibench.pixels.build` (HyBench cases also `sibench.hybench.build`) |
| `SysbenchCdcCheck`, `SysbenchRecoveryCheck` | Sysbench CDC identities and zero-row UPDATEs; exact baseline recovery after an interrupted export | `sibench.pixels.build`, `sibench.sysbench.build` |
| `PixelsSourceCheck` | The source key guard makes no calls for unchanged keys | PostgreSQL runtime |
| `HybenchPixelsTypesCheck`, `PixelsLoadLeaseCheck`, `PixelsPreparationCheck`, `PixelsExperimentCheck` | [Pixels](#pixels) types, LOAD, preparation and experiments | See [Pixels](#pixels) |
| `IndexServiceCheck`, `ServiceValueCheck` | [Service values](#service-values) on a configured endpoint | A running service |
| `SlateDbStoreCheck` | Same-instance ACK, ranges, snapshots, flush and reopen on S3 | `sibench.slatedb.storage` (a runtime with `object_storage.aws`), a fresh `sibench.slatedb.uri`, `sibench.slatedb.library` |
| `ReliveBackendCheck` | [Relive](#relive) history, binding, batches and the value oracle | CFS directory, DynamoDB |
| `NfsBackendCheck` | [NFS deployment](#nfs-deployment) recovery and locking | An NFS or EFS mount |
| `TraceProfileCheck`, `DriverCapacityCheck`, `BaselineCapacityCheck`, `DispatcherCapacityCheck`, `StreamingLatencyCheck`, `ReplayMatrixValidation`, `ProtoTraceBenchmark` | [Diagnostics](#diagnostics); not acceptance | A Trace, an endpoint or neither, per check |

## Service values

Every backend shares the [data protocol](../proto/index_service.proto) and Trace semantics, so one
set of checks covers them. The service under test is the runtime's `target.service`:

```yaml
target:
  secondary_indexes:
    enabled: false
  service:
    endpoint: 127.0.0.1:50551
    value: row_id
```

`endpoint` is a gRPC target, not a backend URL; engine, storage and WAL settings stay in the server
configuration. With a fresh service state and report path for each command:

```sh
java -cp "$CHECK_CP" org.sibench.adapters.IndexServiceCheck CONFIG REPORT
java -cp "$CHECK_CP" org.sibench.adapters.ServiceValueCheck CONFIG BENCHMARK FRESH_REFERENCE REPORT
```

| Check | What it verifies |
| --- | --- |
| `IndexServiceCheck` | Hand-derived cases on one instance with several callers: historical values, out-of-order versions, delete and reinsert, empty keys and values, ordered and reversed scans, private writes. Each call to the service has `replay.request_timeout_seconds`. |
| `ServiceValueCheck` | Ordinary replay of a Trace (same reader, schedule, timestamps, value encoding and batch boundaries) with every acknowledged write mirrored into a fresh versioned RocksDB reference. Get compares exact values, absent and empty kept distinct; Scan compares the count and an ordered, length-framed SHA-256 of the values, duplicates and empty values included. Missing, extra, reordered or wrong values fail at once, without retry. |

`ServiceValueCheck` writes the ordinary replay report and its sidecars plus `REPORT.values.json`
(configuration, endpoint, binding, check counts, timing, failures); acceptance needs both reports to
pass with the expected coverage. Setup sends one empty-range Scan to bind the index, outside the
Trace counts. The check runs `replay.client_count` read and write workers against the service.
Budget memory, disk and time for the reference and both services, including RocksDB's native library
extraction into `java.io.tmpdir`; its `call_timing` describes validation cost, not backend speed.
The reference shares request helpers with the client, which is why the hand-derived
`IndexServiceCheck` remains necessary. `ServiceAcceptanceTest` and `ServiceValueCheckTest` cover the
checks themselves with wrong, missing, reordered and partial results.

Cross-instance visibility, compaction, recovery and maintenance need their own deployment checks.

## Relive

`ReliveBackendCheck` covers history, deletion and reinsertion, binding, private writes, reopening,
client rotation, split batches, failed parts and [queue activation after synchronous loading](index-service.md#diagnostic-replay-with-an-independent-reader).
It checks rejection of mismatched phases and runs the gRPC value oracle. It needs a writable
CFS directory, DynamoDB, and `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in the environment:

```bash
mvn -Dtest=ReliveBackendCheck -Dsibench.relive.cfs=/mnt/cfs/DIR \
  -Dsibench.relive.dynamodb=http://127.0.0.1:8000 test
```

## NFS deployment

RocksDB-Cloud's [file locks do nothing](index-service.md#backends). Run this check on the actual
mount; a local NFS result says nothing about EFS, cross-host visibility or fencing.

The [orchestrator](../src/test/native/nfs_backend_poc.py) runs
[`NfsBackendCheck`](../src/test/java/org/sibench/adapters/NfsBackendCheck.java) through the
production Java backend and JNI, without gRPC or Trace replay. It seeds 1,024 versioned keys,
flushes SSTs, applies 32 batches of updates and deletes and two single-key changes with durable
ACKs, kills the writer with `SIGKILL`, and checks exact Get and ordered Scan values after recovery
and after a clean reopen. It then tests directory locking separately, because a second opener can
change metadata; exclusion counts only when a locking syscall on the NFS `LOCK` file fails. It exits
0 if every check passes, 2 if recovery passed but exclusion failed, and 1 on failure, and records
syscall traces and per-process resources. It covers one host's process recovery, not host loss,
storage failure, cross-host visibility, fencing or performance.

Prepare a fresh `RUN_DIRECTORY` with a `runtime.yaml` whose `object_storage.aws` names the
credential variables, Maven's `classpath.txt` (`dependency:build-classpath
-Dmdep.outputFile=ABSOLUTE_RUN_DIRECTORY/classpath.txt` with the same build settings), an empty
`rocksdb_cloud` subdirectory and this `run.json`, where `java_build` is the output directory of
`mvn test-compile -Dsibench.build.directory=...`:

```json
{
  "java_build": "/absolute/path/to/isolated/maven-output",
  "libraries": {
    "rocksdb_cloud": "/absolute/path/to/librocksdb_cloud_jni.so"
  },
  "engine_options": {"rocksdb_cloud": {}},
  "cfs_root": "/mnt/efs/sibench/baselines/RUN-ID",
  "uri_root": "s3://BUCKET/sibench/work/index/nfs-poc/RUN-ID",
  "execution_timeout_seconds": 300,
  "teardown_timeout_seconds": 30,
  "scope": "Single-host NFS and object-storage process-recovery PoC"
}
```

Fill `engine_options.rocksdb_cloud` with the complete `engine` mapping of the backend template; the
orchestrator adds no defaults. Then, with JDK 17, `strace`, GNU `time`, `taskset` and the credential
environment:

```sh
python3 src/test/native/nfs_backend_poc.py RUN_DIRECTORY --java /path/to/jdk17/bin/java
```

The NFS root and object prefixes must be fresh and used only by this check. The script never
deletes its results or database state. Its latencies include instrumentation and are not comparable
measurements.

## Pixels

The type check loads eight rows with SF1000 identifier values into real PostgreSQL, where only
`transfer.id` exceeds `Integer.MAX_VALUE`. It checks JDBC types, sequence values and CDC before and
after images, then compares local Pixels columnar files and 4-byte and 8-byte primary keys with
PostgreSQL. It needs a matching Pixels build but no COS or deployment:

```bash
mvn -Dsibench.pixels.build=build/services/pixels -Dtest=PixelsInputsTest,HybenchPixelsTypesCheck test
```

The LOAD checks need both Pixels build phases. One holds a four-row FIFO input open for 340 seconds,
past the coordinator's 300-second lease, and requires a successful commit; the other requires LOAD
to fail when visibility publication fails. Neither needs COS or Trino:

```bash
mvn -Dsibench.pixels.build=build/services/pixels -Dtest=PixelsLoadLeaseCheck test
```

`PixelsExperimentCheck` prepares eight-row CSV, CDC and columnar inputs and checks full, prefix,
static and Trace-export runs, delete and reinsert RowIDs and Locators, and a one-request target that
stops at a complete prefix and refuses to publish from too short an input. It needs the Pixels build
and a unique `sibench.storage.uri` (`file:///absolute/path` or `cos://BUCKET/PREFIX`); for COS, pass
a runtime configuration whose `object_storage.cos` names the credential variables with
`-Dsibench.storage.config=PATH`, and export them. Its two query tests also need
`sibench.trino.deployment`, a [Trino deployment](pixels-experiment.md#trino-deployment) on the
Pixels host. `PixelsPreparationCheck` additionally needs the HyBench build and
`sibench.storage.config`, and publishes the baseline to its storage URI, so that URI must be
`cos://`. These checks prove neither full-scale performance nor SQL correctness after updates.

The default suite covers the rest without COS: CDC counters, ordering, prefixes and corrupt inputs
(`CdcInputTest`); finite completion, failure propagation and cancellation (`NativeProcessTest`,
`PixelsExperimentTest`); host timeouts and protocol limits (`PixelsHostTest`,
`PixelsExperimentConfigTest`); and the capture supervisor:

```bash
python3 -m unittest discover -s src/test/python -p test_capture_pixels.py
```

The supervisor tests use isolated process groups to check budget validation, early leader exit,
signal handling, resource guards, publication isolation, source cleanup, strict operation budgets
and rejection of a replay check for another Trace. They run no capture and contact no storage.

### Sink probes

The probes in [src/test/native/pixels/](../src/test/native/pixels/) check the patched pixels-sink
without PostgreSQL, Pixels services or COS. Compile them against the matching build's sink:

```bash
SINK=build/services/pixels/jars/pixels-sink.jar
javac --release 17 -cp "$SINK" -d PROBE_CLASSES src/test/native/pixels/{DecoderChainProbe,SourceTransactionsProbe,StreamFailureProbe,ProtoWriterProbe,SourceFailureProbe}.java
java -cp "PROBE_CLASSES:$SINK" org.sibench.pixels.DecoderChainProbe
```

| Probe (main class) | Checks |
| --- | --- |
| `org.sibench.pixels.DecoderChainProbe` | FIFO completion of 8,192 same-stream events through the ordered decoder |
| `org.sibench.pixels.SourceTransactionsProbe` | Hand-built BEGIN, ROW and END envelopes: transaction identity, global and table order, exact totals, malformed controls |
| `org.sibench.pixels.StreamFailureProbe` | A Retina update stream that the server fails fails its pending and later requests instead of hanging |
| `io.pixelsdb.pixels.sink.writer.proto.ProtoWriterProbe` | File writer ordering, framing, exact counts, failure propagation and close |
| `org.sibench.pixels.SourceFailureProbe SINK_PROPERTIES [row-failure\|row-null\|transaction-failure\|transaction-null]` | A malformed event or injected decoder failure reports failure and halts before its ACK; needs `-Dsibench.report.endpoint` and `-Dsibench.report.token` pointing at a report listener |

The first four exit 0 only if every case passes.

### Calibrate the source change budget

The HyBench [source change budget](pixels-experiment.md#source-change-budget) converts an operation
target into a number of captured business changes, using
`native.source_budget.operations_per_1000_changes`. Every HyBench `trace-acceptance.json` reports a
`calibration` with
`operations_per_1000_changes = round(1000 × workload_operations / exported_changes)`, where
`exported_changes` counts the business changes in the exported prefix, which is what the budget
counts. A Trace without exported changes reports `not_measured`.

To set the rate, run bounded captures of the workload at the intended scale, client count and host,
and configure the lowest `calibration` value seen; a rate from one scale or client count does not
carry over to another. Check the margin in the same runs: the CDC input's `manifest.json` records
the bound at `source_evidence.stages.<workload>.source_budget.budget_changes` and the captured
changes at `counts.businessChanges`. The margin is large enough when `exported_changes` stays within
`budget_changes`. Before lowering `margin_percent`, recompute the bound with the smaller margin and
confirm that `exported_changes` still fits. `SourceChangeBudgetTest` covers the arithmetic, refusal
of an uncalibrated workload, the stop file and a run that never reaches its bound.

## Diagnostics

Diagnostics describe a Trace or the sender; they are not acceptance and need explicit heap, time
and storage budgets.

`TraceProfileCheck` decodes a whole workload with the canonical decoder and checksums and reports
source, write and read timestamp ranges, private-context counts and full encoded keys in 4,096 hash
bins. Collisions make the bins unusable as exact hotness, unique-key counts or cache hit rates, and
Scan bins describe start keys, not returned rows. It sends no requests:

```bash
java -cp "$CHECK_CP" org.sibench.analysis.TraceProfileCheck TRACE_DIRECTORY FRESH_REPORT.json
```

`DriverCapacityCheck` measures the sender without a real backend. It records complete responses for
a transaction-complete prefix of a Trace (loading the full baseline), then serves that fixture over
the normal gRPC path; run server and client in separate processes:

```bash
java -Dsibench.driver.config=config/sibench.yaml -cp "$CHECK_CP" \
  org.sibench.replay.DriverCapacityCheck record TRACE_DIRECTORY FRESH_FIXTURE 100000
java -cp "$CHECK_CP" org.sibench.replay.DriverCapacityCheck serve FRESH_FIXTURE 50552
java -Dsibench.driver.config=config/sibench.yaml -cp "$CHECK_CP" \
  org.sibench.replay.DriverCapacityCheck run FRESH_FIXTURE 127.0.0.1:50552 64 FRESH_REPORT.json
```

The record limit counts records including transaction boundaries and rounds up to a complete
transaction. The Trace and the recorded prefix must have enough sending units for 128 clients. The
optional runtime configuration supplies in-flight, batch and timeout settings, which the fixture
binds while allowing other client counts. The fixture verifies whole WriteBatch requests and loads
its responses before serving, so serving reads no input files. The result includes fixture service,
transport, decoding and scheduling; it is neither backend throughput nor a sender ceiling.
`BaselineCapacityCheck` measures baseline loading the same way, against a receiver without storage.

The other diagnostics also run with `java -cp "$CHECK_CP" CLASS ARGUMENTS`:

| Main class and arguments | Does |
| --- | --- |
| `org.sibench.replay.BaselineCapacityCheck serve PORT RECEIVER_REPORT` | Receives baseline writes without storing them |
| `org.sibench.replay.BaselineCapacityCheck run TRACE ENDPOINT CLIENTS RECEIVER_REPORT REPORT WINDOW_SECONDS` | Sends a Trace's baseline to that receiver |
| `org.sibench.replay.DispatcherCapacityCheck COUNT REPORT` | Measures sender cost on COUNT generated operations, without RPCs |
| `org.sibench.replay.StreamingLatencyCheck ENDPOINT REPORT` | Times a short update and read cycle against a running service |
| `org.sibench.replay.ReplayMatrixValidation TRACE OUTPUT` | Compares replay variants of a Trace offline |
| `org.sibench.trace.ProtoTraceBenchmark create DIRECTORY ROWS TRANSACTIONS` | Writes a synthetic Trace |
| `org.sibench.trace.ProtoTraceBenchmark read-trace TRACE PASSES REPORT` | Times decoding a Trace over 1 to 10 passes |

## Observation checks

Run `python3 -m unittest discover -s src/test/python -p test_index_costs.py -v` for large and
partially written JSONL records, damaged records, unavailable cost inputs, post-close request counts
and the independence of cost estimates from execution. These fixtures run locally without cloud API calls.

`ReplayWindowTest` covers transaction admission at the cutoff, late ACKs, empty transactions
and full preflight and snapshot coverage. `ServiceReplayTest` checks that queued samples cannot
follow replay completion and verifies sidecar identities. `RequestStatisticsTest`, `IndexExecutorTest` and
`IndexServerLifecycleTest` cover precise call histograms, initial/pre-close samples, final native
close counters and persistence/measurement failure priority.

Run `python3 -m unittest discover -s src/test/python -p test_index_observation.py -v` for histogram
differencing, phase-crossing classification, SMT separation, incremental event reading, Linux raw
observations, final launcher counters and rejection of inconsistent or replaced replay evidence.
Run `python3 -m unittest discover -s src/test/python -p test_replay_performance.py -v` to verify
that comparison inputs retain their execution identity and matching supervisor outcome.

The [observed runner](index-observability.md) also needs
a bounded local process check of systemd limits and helper restoration on the execution host.
This check uses disposable local processes; it does not need to move a live storage helper or run
a performance workload. Native binding changes require rebuilding both JNI libraries before
reusing protocol checks.

The same Python suite checks that environment-script failures prevent child launch, missing
credential variables/tools fail preflight, and a timed-out environment probe is stopped. On the
execution host, run `python3 scripts/run-index-experiment.py EXPERIMENT.json --check-environment`
with the actual environment script and configured Python interpreter. This bounded systemd
check starts no backend, leaves STOP and existing evidence intact, and emits no credential
values. It covers the child environment that the local read-only `--check` does not exercise.
