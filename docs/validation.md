# Validation

Run local tests after [building the prerequisites](build.md). Keep deployment checks separate from
generation and performance runs: unit tests do not establish full-input capacity, remote durability,
recovery or equivalent resource costs.

## Local suites

```bash
mvn test
python3 -m unittest discover -s src/test/python -p 'test_*.py'
```

Use JDK 17 and local socket access. During editing, select affected classes with
`mvn -Dtest=CLASS test`; run the root suite after the related changes are complete.
`-Dsibench.build.directory=ABSOLUTE_PATH` isolates Maven outputs; custom engine locations also need
the properties in [Build](build.md). After deleting or renaming tests, use a fresh output directory
or `mvn clean test` on the output directory owned by this check. Otherwise Maven can run obsolete
compiled classes and leave reports for tests that no longer exist.

JUnit `*Check` and `*IT` classes are opt-in through `mvn -Dtest=CLASS test` with their required
build/storage properties. Diagnostic classes with a `main` entry point use the explicit Java
commands below. Native component checks live in [src/test/native/](../src/test/native/).

Python tests cover build and installation workflows. Validate [plotting](../graph/README.md#style-and-validation)
by running the scripts and inspecting their outputs; it has no separate test suite.

Tests follow the contract owner: configuration parsing under `config`, Trace encoding and
transaction visibility under `capture`, key encoding under `trace`, scheduling under `replay`,
service and backend behavior under `adapters`, and report semantics under `analysis` in
[src/test/java/org/sibench/](../src/test/java/org/sibench/). Shared setup lives in fixture/support
classes, including `BenchmarkFixtures`, `InputFixtures`, `VersionedOperations` and `IndexTestSupport`.
Keep expected results independent of the production behavior being checked; a fixture builder is
not a correctness oracle.

## Trace diagnostics

An explicit workload-only diagnostic, after `mvn package`:

```bash
java -cp build/sibench/test-classes:build/sibench/sibench.jar \
  org.sibench.analysis.TraceProfileCheck TRACE_DIRECTORY FRESH_REPORT.json
```

It decodes the whole workload with the canonical decoder and checksum checks, reports source, write
and read timestamp ranges and private-context counts, and aggregates full encoded keys into 4,096
hash bins. Bin collisions make this unusable as exact key hotness, unique-key counts or cache hit
rates, and Scan bins describe start keys, not returned rows or I/O. It sends no service requests and
does not replace preflight, baseline validation or source completeness evidence. Give it an explicit
heap, time and storage budget.

To calibrate the sender independently of an index backend, `DriverCapacityCheck` records complete
responses for a transaction-complete prefix of an existing Trace, then serves that immutable fixture
over the normal gRPC path. It loads the full baseline during recording; bound setup memory, disk and
time as well as each replay. Run the server and client in separate processes:

```bash
java -Dsibench.driver.config=config/sibench.yaml -cp build/sibench/test-classes:build/sibench/sibench.jar \
  org.sibench.adapters.DriverCapacityCheck record TRACE_DIRECTORY FRESH_FIXTURE 100000
java -cp build/sibench/test-classes:build/sibench/sibench.jar \
  org.sibench.adapters.DriverCapacityCheck serve FRESH_FIXTURE 50552
java -Dsibench.driver.config=config/sibench.yaml -cp build/sibench/test-classes:build/sibench/sibench.jar \
  org.sibench.adapters.DriverCapacityCheck run FRESH_FIXTURE 127.0.0.1:50552 64 FRESH_REPORT.json
```

The record limit counts semantic records including transaction boundaries and is rounded up to the
next complete transaction. The optional runtime configuration supplies in-flight, batch and timeout
settings; the fixture binds those settings while permitting different client counts. Reports count
actual RPCs, including repeated identical requests, separately from primitive operations. The fixture
checks whole WriteBatch requests and loads and hashes response files before serving; request handling
does no fixture file I/O. This finite calibration still includes fixture service, transport, decoding,
scheduling and response-count checks. It is neither sustained backend throughput nor a universal
sender ceiling; value/order acceptance remains separate.

## Service values

All deployed backends share the [data protocol](../proto/index_service.proto), Trace requests and
timestamp semantics. The run's service is the gRPC target in the runtime CONFIG:

```yaml
target:
  secondary_indexes:
    enabled: false
  service:
    endpoint: 127.0.0.1:50551
    value: row_id
```

`target.service` holds only `endpoint` and `value`. `endpoint` is a gRPC target, not a backend HTTP
URL. Engine, storage and WAL settings stay in the server configuration. Keep each run's effective
CONFIG and service description, and keep variants outside `config/`.

These explicit checks sit outside normal generation and performance replay. Build the application
and tests ([prerequisites](build.md)), then:

```sh
mvn dependency:build-classpath -Dmdep.outputFile=build/sibench/test-classpath.txt
CHECK_CP="build/sibench/test-classes:build/sibench/sibench.jar:$(cat build/sibench/test-classpath.txt)"
java -cp "$CHECK_CP" org.sibench.adapters.IndexServiceCheck CONFIG REPORT
java -cp "$CHECK_CP" org.sibench.adapters.ServiceValueCheck CONFIG BENCHMARK FRESH_REFERENCE REPORT
```

Use a fresh service state and report path for each command. Neither command resumes or overwrites.

| Check | What it verifies |
| --- | --- |
| `IndexServiceCheck` | Hand-derived cases on one configured instance with several callers: historical values, out-of-order versions, delete/reinsert, empty keys and values, ordered and reversed scans, private overlays. Cross-instance visibility, compaction, recovery and maintenance APIs are separate deployment checks. The fixed cases have a 300-second RPC budget. |
| `ServiceValueCheck` | Ordinary Trace replay (same reader, projection, `ts`/`read_ts`, ACK scheduling, value mode and binding; baseline/workload WriteBatch boundaries preserved) against the configured endpoint, with acknowledged writes mirrored into a fresh versioned RocksDB reference. Get compares exact values (absence differs from empty); Scan compares the count and an ordered, length-framed SHA-256 digest, keeping duplicates and empty values. Missing, extra, reordered or wrong values fail validation. A failure stops validation without retry. |

Setup issues one empty-range Scan to bind the index and read the service description; it is outside
the Trace operation counts. The validation bridge allocates `replay.client_count` read workers and
write workers so independent clients can reach the configured backend concurrently; the backend
retains its own execution limits. `ServiceValueCheck` writes the ordinary replay report with its
baseline and index sidecars, plus `REPORT.values.json` (effective configuration, endpoint, binding,
check counts, timing, failures). Acceptance needs both reports to pass with the expected input
coverage; a failure can leave a completed baseline report without claiming the workload finished.
Process termination can still prevent report publication.

Choose reference, temporary and report paths by the deployment's resource budget, and account
separately for the RocksDB JNI extraction into `java.io.tmpdir`, reference memory and disk, both
services, setup and shutdown. `call_timing` groups Put/Delete/WriteBatch as `write` and records
Get/Scan calls for the actual and reference implementations; concurrent durations overlap and the
actual Scan includes downstream delivery. These are validation costs, not backend throughput or
client ACK latency. The reference shares request and private-write helpers with the client, so the
hand-derived cases remain necessary, and a small run does not establish full-Trace capacity.

`ServiceAcceptanceTest` runs both commands against configured gRPC services, including wrong and
missing values; `ServiceValueCheckTest` keeps missing-value, wrong-version, tombstone, ordering,
framing, partial-write and incomplete-stream counterexamples.

## Relive

`ReliveBackendCheck` covers history, deletion, reinsertion, binding, private writes, reopening,
client rotation, split batches and failed parts, including the common gRPC value oracle. It requires
a writable CFS directory, DynamoDB and the credential environment named by the client configuration:

```bash
mvn -Dtest=ReliveBackendCheck -Dsibench.relive.cfs=/mnt/cfs/DIR \
  -Dsibench.relive.dynamodb=http://127.0.0.1:8000 test
```

## NFS deployment

RocksDB-Cloud accepts EFS/NFS through its native filesystem path. The pinned cloud filesystem's
locks are no-ops; deployments must exclude overlapping writers. The check below reports that
limitation even if recovery passes. Run it on the actual mount: local NFS results do not certify
EFS, cross-host visibility or fencing.

The explicit [NFS PoC orchestrator](../src/test/native/nfs_backend_poc.py) runs
[`NfsBackendCheck`](../src/test/java/org/sibench/adapters/NfsBackendCheck.java) against
RocksDB-Cloud. It seeds 1,024 versioned keys, flushes SSTs, performs 32 batches of updates/deletes
and two single-key reinserts/updates with durable ACKs, kills the writer with `SIGKILL`, and checks
exact Get and ordered Scan values after recovery and clean reopen. Directory-lock exclusion is
checked separately afterwards, because a second opener can change database metadata. Rejection
requires a failed locking syscall on the NFS `LOCK` file, not just an arbitrary open error. Failed
exclusion remains a reported limitation even if recovery passed; the orchestrator exits 2 for this
limited result, 1 for failure, and 0 only if every check passes. It records syscall traces and
per-process resources. It uses the production Java backend and JNI directly, without gRPC or Trace
replay. This checks process recovery on one host, not host loss, storage-server failure, cross-host
visibility, fencing, sustained performance or full-input acceptance.

Prepare a fresh `RUN_DIRECTORY` containing a credential-free `runtime.yaml`, Maven's dependency
`classpath.txt`, and `run.json` with these fields:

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

Replace each empty `engine_options` mapping with the complete `engine` mapping from the selected
backend YAML. These per-run values are retained in generated service configurations; the
orchestrator supplies no implicit engine defaults.

Build the Java test classes with root Maven and generate `classpath.txt` with
`dependency:build-classpath -Dmdep.outputFile=ABSOLUTE_RUN_DIRECTORY/classpath.txt` using the same
build/dependency settings. Create an empty `rocksdb_cloud` subdirectory in the run directory. With
JDK 17, `strace`, GNU `time`, `taskset`, and the runtime's credential environment:

```sh
python3 src/test/native/nfs_backend_poc.py RUN_DIRECTORY --java /path/to/jdk17/bin/java
```

The NFS root and object prefixes must be fresh and dedicated to the check. Results and database
state remain for inspection; the script never deletes them. Latencies include instrumentation and
are diagnostic observations, not comparison throughput or latency claims.

## Pixels

The bounded type check loads eight rows with SF1000 identifier values into real PostgreSQL; only
`transfer.id` exceeds `Integer.MAX_VALUE`. It verifies JDBC types, sequence values and CDC
before/after images, then compares local Pixels columnar files and 4-byte/8-byte primary keys
against PostgreSQL observations. It needs a matching Pixels build, but no COS credentials or target
deployment. It does not establish deployed LOAD/Retina or scale acceptance.

```bash
mvn -Dsibench.pixels.build=build/services/pixels \
  -Dtest=PixelsInputsTest,HybenchPixelsTypesCheck test
```

After both Pixels build phases and the root Maven prerequisites, run the local LOAD checks
explicitly:

```bash
mkdir -p results/capture
mvn -Dsibench.pixels.build=build/services/pixels -Dtest=PixelsLoadLeaseCheck test
```

The lease check holds a four-row FIFO input open for 340 seconds, beyond the coordinator's
300-second lease, and requires a successful commit; a second case rejects failed visibility
publication. Neither requires COS or Trino. Delete/reinsert RowID and Locator results of applied CDC
are checked by `PixelsExperimentCheck`, using local files or COS.

For a service-free check of renewal completion and rejection, compile and run the test probe against
the built Pixels CLI:

```bash
mkdir -p build/sibench/pixels-probes
javac --release 17 -cp build/services/pixels/jars/pixels-cli.jar \
  -d build/sibench/pixels-probes src/test/native/pixels/LoadLeaseProbe.java
PIXELS_HOME="$PWD/build/services/pixels/home" \
  java -cp build/sibench/pixels-probes:build/services/pixels/jars/pixels-cli.jar \
  org.sibench.pixels.LoadLeaseProbe
```

File replay checks additionally require a unique `sibench.storage.uri` (`file:///absolute/path` or
`cos://BUCKET/PREFIX`). For COS, provide credentials and native connection properties via
`-Dsibench.pixels.properties=/absolute/pixels.properties`; artifact publication profiles are not inherited. Run
`PixelsExperimentCheck#finiteFilesApplyWithoutTraceAndExportOptionalTrace+completePrefixAndStaticModesDoNotConsumeExtraTransactions`
with the same Pixels build. They prepare eight-row CSV/CDC and columnar inputs, then check full,
prefix, static and Trace-export modes. They do not establish full-scale performance or SQL
correctness after updates.

`PixelsExperimentCheck#requestBudgetStopsAtACompletePrefixAndRejectsShortInput` uses the same
eight-row fixture to check a one-request target with one in-flight transaction, independent Trace
replay and refusal to publish when the source input is too short. Ordinary unit tests cover
projection/coalescing counts, marker exclusion, ordered completion, pipe back pressure and
sink-failure propagation without COS.

### Source change budget

`SourceChangeBudgetTest` covers the bound arithmetic, refusal of an uncalibrated workload, the stop
file and failure of a bounded run that never reaches its bound. It needs no PostgreSQL. The rate
itself comes from captures.

Every HyBench `trace-acceptance.json` records `calibration` for the selected input. Its
`operations_per_1000_changes` divides `workload_operations` by `exported_changes`, the business
changes in the exported prefix, not by `captured_changes`. That denominator matches what the
source budget counts, so the value can be configured directly.

To set or check a rate, run bounded captures of the selected workload at the intended scale, client
count and host, and read `calibration` from each acceptance. Configure the lowest observed value
in `native.source_budget.operations_per_1000_changes` so the bound does not under-provision. A
rate measured at one scale or client count does not establish another.

Check the margin from the same runs. The CDC input's `manifest.json` records the bound at
`source_evidence.stages.<workload>.source_budget.budget_changes`, and `counts.businessChanges`
records what was captured; the difference is the in-flight tail. The margin alone sufficed when
`exported_changes` does not exceed `budget_changes`. A run that reached its target only by
consuming the tail had too small a margin for that scale. Before reducing `margin_percent`,
recompute the bound with the smaller margin and confirm that `exported_changes` stays within it.

### Capture checks

These checks isolate source correctness and orchestration from deployed Pixels and Index Service
acceptance. Use the required build properties with `mvn -Dtest=CLASS test`.

| Check | Coverage | Prerequisites |
| --- | --- | --- |
| `CdcInputTest` | Four common counters, transaction order and complete prefixes; descriptor-only replay setup and content validation during consumption; rejects missing Sysbench business events replaced by empty transactions, mixed/repeated markers, false row counts and corrupt inputs | Root Maven prerequisites |
| `CdcPreparationCheck#realPostgresPublishesPortableCompleteRowChangesWithoutPixels` | Real PostgreSQL/sink capture, independently observed commits and an unpublished-table commit retained as an empty transaction in source order | `sibench.pixels.build` |
| `SysbenchCdcCheck` | 1,000-row baseline, 100 source transactions, zero client SELECTs, committed DELETE/reinsert identities and concurrent replacement causing a zero-row UPDATE | `sibench.pixels.build`, `sibench.sysbench.build` |
| `NativeProcessTest`, `PixelsExperimentTest` | Finite source/application completion, failure propagation and cancellation; configured native-client timeout still enforced | Root Maven prerequisites |
| `PixelsHostTest`, `PixelsExperimentConfigTest` | Per-operation host timeout, protocol limit rejection and separate Trino bound | Root Maven prerequisites |

For example, the Sysbench source integration requires its built client and the Pixels build's source
PostgreSQL, but no Pixels service or COS credentials:

```bash
mvn -Dtest=SysbenchCdcCheck -Dsibench.pixels.build=build/services/pixels \
  -Dsibench.sysbench.build=build/benchmarks/sysbench test
```

Run the supervisor checks with:

```bash
python3 -m unittest discover -s src/test/python -p test_capture_pixels.py
```

They use isolated process groups to verify early leader exit, signal handling, resource guards,
publication isolation and source cleanup ownership. Advancing the controller clock must not stop
an active stage. These checks do not run a capture or contact object storage. Java owns CDC
classification and source-event validation; Python tests verify preparation versus retained-input
checks, strict operation budgets, source-event budget binding, command dispatch and rejection of
replay checks for another Trace. Final index correctness and full-scale acceptance require the
separate Pixels and index replay workflows.
