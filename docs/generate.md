# Generate a Trace

Generation runs a pinned benchmark client against an instrumented engine, records the index
operations the workload causes, and publishes them as an immutable Trace that every index service
replays. Pixels inputs are prepared separately; see [Pixels experiments](pixels-experiment.md).

Build the engines and clients you need first ([Build](build.md)). The repository ships no Traces.

## Configure

Three kinds of configuration work together:

| File | Holds |
| --- | --- |
| [Runtime](../config/sibench.yaml) | Benchmark entries, Trace directories, upload targets, storage connections, engine files and Pixels experiment settings |
| [Benchmark](../config/benchmark/) | Source scale, upstream workload options, the request target and the working directory |
| [Engine](../config/engine/) | Built engine locations and their resources |

A benchmark entry selects one profile, its source engine and exactly one workload:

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

`engine` is the source engine: `postgres` for HyBench and Sysbench, `rocksdb` for YCSB. Lists with
more than one workload are rejected; select `[tp]` or `[xp]` for HyBench and generate each as its
own Trace. For YCSB, add one entry per workload with the same profile and its own `trace.directory`;
generation runs them from one initial load.

## Choose a workload

The upstream client decides transactions, SQL, random draws and retries. SIBench configures it,
observes it and exports the index operations it causes. Replay needs only the Trace.

| Benchmark | What runs |
| --- | --- |
| HyBench / PostgreSQL | `tp` runs TP-1–TP-18. `xp` runs AT-1–AT-6 and IQ-1–IQ-6; `native.xp_query_clients` sets the IQ clients (0 disables them). Each entry loads a fresh database, and upstream data generation does not promise identical contents across entries. |
| Sysbench / PostgreSQL | `oltp_read_write` and `oltp_read_write_no_selects` both run the upstream `oltp_read_write` script with Zipfian exponent 0.99; the second disables point and range SELECTs. |
| YCSB / RocksDB | Official workloads A–F, each restored from the same initial load. Workload F keeps its separate Read and Update calls. |

A Trace is an index projection of the workload, not a benchmark score; see
[source scope](trace.md#source-scope) for what each engine captures.

### Scale

The default entries are HyBench SF10 (`hybench-tp`) and Sysbench with 100,000,000 rows
(`sysbench-no-selects`). Both profiles target at least 100,000,000 workload index operations.

| Dataset | Profile setting | Initial rows |
| --- | --- | ---: |
| HyBench default | `native.sf: 10x` | 87,060,000 |
| Sysbench default | `native.tables: 10`, `native.table-size: 10000000` | 100,000,000 |
| HyBench large | `native.sf: 100x` | 870,600,000 |
| Sysbench large | `native.tables: 10`, `native.table-size: 100000000` | 1,000,000,000 |

For a large run, copy the profile and runtime configuration
next to the run's results, change the scale there, select only that entry, and give it fresh
working, Trace and upload paths. Use small separate configurations for short checks.

## Run

```bash
java -jar build/sibench/sibench.jar inspect-scale
java -jar build/sibench/sibench.jar generate config/sibench.yaml
```

`inspect-scale` prints each benchmark profile's expected initial rows without generating data.
`generate` runs every entry with `trace.generate: true` (the shipped entries have it off) and stops
at the first failure. Profiles, paths and upload credentials are checked before any database
starts.

## Outputs

Each entry's `trace.directory` receives its Trace. The working output holds the database, logs and
the effective configuration: `artifacts.directory/<workload>` for PostgreSQL sources and
`artifacts.directory` for YCSB, under `results/capture/`. Both must be fresh, must not overlap, and
must be on one filesystem. Existing Traces are never overwritten.

`trace.workload_requests` is a lower bound on exported workload operations: writes and individual
read members, without the baseline or transaction markers. Once it is reached, clients stop
admitting work and finish what they started, so the result can exceed the target;
`request-budget.json` records the target, the actual count and the overshoot, and a client batch
that exports nothing fails. Without a target, each workload runs its configured amount once:
Sysbench `events`, YCSB `operationcount` or HyBench `native.duration_minutes`.

After a normal engine shutdown and validation, generation seals the [Trace](trace.md#files) in the
working output, deletes the database, then moves the Trace to `trace.directory` and, with
`upload.enabled`, uploads it; `trace-publication.json` in the working output records the result. A
run that fails before the Trace is sealed keeps its database and diagnostics; no run can be resumed.
Once sealed, the Trace stays
valid whether a later cleanup, move or upload fails; an upload failure fails the command but keeps
the local Trace.

## Move inputs between hosts

Traces, CSV inputs, CDC inputs and Pixels baselines share two commands:

```bash
# On the producing host:
java -jar build/sibench/sibench.jar publish-input config/sibench.yaml \
  s3://YOUR-BUCKET/sibench/inputs/sysbench-no-selects results/traces/sysbench-no-selects
# On the consuming host, into a fresh directory:
java -jar build/sibench/sibench.jar fetch-input config/sibench.yaml \
  s3://YOUR-BUCKET/sibench/inputs/sysbench-no-selects results/traces/sysbench-no-selects
java -jar build/sibench/sibench.jar check-replay config/sibench.yaml sysbench-no-selects
```

`s3://BUCKET/PREFIX` selects the `object_storage.aws` connection and `cos://BUCKET/PREFIX` the
`object_storage.cos` one. A connection holds the endpoint, region, addressing style and the names of
the credential environment variables; each process reads the values from its own environment, only
when it uses the connection. The same connections serve the RocksDB-Cloud and SlateDB
[backends](index-service.md#backends) and [Pixels storage](pixels-experiment.md#storage). Unknown
schemes, traversal, encoded or ambiguous paths, queries and embedded credentials are rejected.

- **Layout.** Files keep their relative paths under the prefix; one prefix holds one artifact. The
  artifact's `manifest.json` is written last, and the command prints its `manifest_sha256`.
- **Writes.** Uploads never replace or delete remote objects: identical existing files are reused,
  different ones are rejected. The service must honor `If-None-Match` on PUT and on multipart
  completion. Files over 64 MiB use multipart upload, aborted on failure. Each API call has ten
  minutes, three per attempt.
- **Reads.** `fetch-input` needs a fresh local directory. It reads the prefix's `manifest.json`,
  downloads only the files that manifest names, verifies their sizes and hashes, and writes the
  local manifest last; a failed fetch leaves no manifest. `check-replay` then validates a Trace's
  records. Pixels columnar objects stay at the COS paths their baseline manifest names, so keep that
  prefix together with the manifest.

A PUT acknowledgement does not prove remote durability or visibility. Use a new prefix for every
artifact.

## Benchmark clients

The `benchmark/` gitlinks pin client sources. `scripts/build-benchmarks.sh` patches fresh build
copies, records source, patch and binary identities, and leaves the checkouts clean.

| Client | Integration changes |
| --- | --- |
| Sysbench | Builds the PostgreSQL driver and checks the request stop file between complete events. Lua scripts are upstream. |
| YCSB | A thin RocksDB API binding with a stop check between operations; failures propagate, so a partial run cannot publish. Random generators and distributions are upstream. |
| HyBench | Dependency setup, PostgreSQL connection binding, failure propagation and stopping at transaction boundaries. SQL, numeric conversions, result consumption and transaction bodies are upstream. |

The HyBench gitlink includes the BIGINT identifier schema. The build copy's loader rejects an empty
risk-account candidate population and drops unfilled slots from its sampled array, so no null is
unboxed; when the population fills the reservoir, sampling matches upstream. The patch is part of
the recorded build identity.
