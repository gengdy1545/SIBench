# Observe an index experiment

Use `scripts/run-index-experiment.py` for one timed index-service experiment. It launches the
service and replay under systemd, observes their resources, and preserves phase and shutdown
evidence. Run one instance at a time. Use the [evaluation protocol](index-evaluation.md) to match
workload and backend settings. Keep the effective settings with the run.

The runner requires Linux cgroup v2, a working systemd user manager, Python 3.11 or newer,
PyYAML, JDK 17, AWS CLI, and the pinned SIBench/JNI builds. Install `ethtool` to collect ENA
counters. EFS helper placement requires noninteractive sudo for cgroup and affinity operations.
The runner inherits AWS credentials for its own CLI calls; its children source the configured
environment script. Never put credentials in the JSON, command arguments, or shell tracing.
Systemd user services do not inherit the invoking terminal's `PATH` or shell startup files.
Use absolute executable paths in the environment script, and add the AWS CLI directory to its
exported `PATH` for child tools. The script must return nonzero when credential loading fails.
The runner sends the environment script's stdout to stderr so probe results remain machine-readable.
Capture and check a credential-export command's status **before** evaluating its output:
`eval "$(command)"` can hide a failed command behind a successful empty `eval`. The runner sources
the script with shell error checking enabled; keep credential loading free of shell tracing.

## Configure and run

Keep this JSON with the run's immutable runtime and service YAML copies, outside the repository.
The runner rejects unknown top-level settings. All paths below are absolute placeholders. Fill the resource topology from the host, and replace
the fresh output, database and object-storage locations for every run.
Set the runtime replay endpoint to `127.0.0.1` with the port from the service YAML. The runner
starts and observes the service on the same host as replay.

```json
{
  "repository": "/workspace/SIBench",
  "java": "/usr/lib/jvm/java-17-openjdk-amd64/bin/java",
  "jar": "/workspace/SIBench/build/sibench/sibench.jar",
  "native_library": "/workspace/SIBench/build/index/librocksdb_cloud_jni.so",
  "environment_script": "/experiments/env.sh",
  "runtime": "/experiments/run/runtime.yaml",
  "service": "/experiments/run/service.yaml",
  "selector": "hybench-tp",
  "report": "/experiments/run/report.json",
  "storage": "s3://example-bucket/sibench/work/index/unique-run/",
  "database_path": "/mnt/efs/sibench/unique-run",
  "region": "us-east-2",
  "efs_mount": "/mnt/efs",
  "efs_filesystem_id": "fs-REPLACE",
  "interfaces": ["REPLACE_WITH_NETWORK_INTERFACE", "lo"],
  "s3_metrics_filter_id": null,
  "lock_file": "/experiments/index-experiment.lock",
  "stop_file": "/experiments/STOP",
  "sample_seconds": 1,
  "maximum_sample_gap_seconds": 5,
  "minimum_free_bytes": 10737418240,
  "resources": {
    "service": {"cpus": "0,1,2,4,5,6", "cpu_quota": "600%", "memory_max": "20G", "java_heap": "4g"},
    "replay": {"cpus": "3,7", "cpu_quota": "200%", "memory_max": "8G", "java_heap": "4g"}
  },
  "limits": {
    "startup_seconds": 300,
    "baseline_seconds": 86400,
    "maintenance_seconds": 600,
    "shutdown_seconds": 600,
    "overall_seconds": 604800
  }
}
```

For SlateDB, select its JNI library and YAML, and omit `database_path`. The CPU example assumes
SMT siblings `0/4, 1/5, 2/6, 3/7`; the runner rejects overlap of physical cores between the
service and replay. The service uses a shared parent slice. In a RocksDB-Cloud run its existing
EFS TLS proxy joins that budget and CPU affinity temporarily; the proxy is restored and never
terminated. Use an exclusively owned mount during the experiment. Shared mount users cannot be
separated by these counters.

Moving an existing process does not transfer its earlier memory charges. The shared slice
therefore bounds **charged memory**, not every byte previously allocated by the EFS proxy.
Record the proxy's RSS, original cgroup and affinity as well. Adding RSS to cgroup memory would
double-count any pages already charged there. Host statistics retain kernel and other work that
cannot be attributed fully to a process group.

```bash
source /experiments/env.sh
python3 scripts/run-index-experiment.py /experiments/run/experiment.json --check
python3 scripts/run-index-experiment.py /experiments/run/experiment.json --check-environment
python3 scripts/run-index-experiment.py /experiments/run/experiment.json
```

`--check` performs local read-only validation. `--check-environment` validates the systemd child
environment by starting a short-lived user service with the same shell/environment path as the
service and replay. It checks the configured AWS credential variables, AWS CLI execution and Java
execution, without printing credential values or starting an index service. It is allowed with
STOP present and existing outputs, so a failed startup can be diagnosed without reopening the
matrix. The probe is limited to 45 seconds, with a five-second stop timeout; sourcing the script
may invoke its configured credential provider. This checks environment readiness, not storage
permissions, credential expiry during a long run, or native backend initialization.

Actual execution requires a clean commit, fresh local outputs and an unused S3 prefix.
The runner checks the systemd environment before S3 preflight or EFS helper placement.
All S3 freshness checks and inventory pages use the backend's `object_storage.aws.endpoint`
and region from the runtime YAML. Environment-script hashes and the passing probe report are recorded with run
configuration. It creates `observations/` beside the report and refuses reuse. All matrix
entries must share `lock_file` to enforce serial execution. An operator or supervisor can create
`stop_file` or send the runner SIGTERM or SIGINT to cancel the run. The runner stops replay
before the service and attempts helper restoration even if the observation logs fail.
The runner creates `LOCK_FILE.pending.json` before starting units
or moving helpers. If shutdown cannot be confirmed, it requests a systemd stop and retains the
marker to block later runs sharing the lock. Remove the marker only after verifying that the listed
units and their I/O have stopped and any EFS helpers have been restored. Preserve the run evidence.

Baseline/preflight, startup, overall execution and teardown have separate bounds. Each systemd
unit also has a runtime limit of `overall_seconds` from its own launch and a stop timeout of
`shutdown_seconds`. A terminal unit without a launcher exit record fails the run as soon as
the runner observes that state. Replay enforces the
[workload cutoff and drain allowance](index-service.md#workload-duration) configured in the runtime. The runner observes post-work
maintenance for the configured fixed duration, without forcing compaction or claiming quiescence.
Early EOF, failed replay, OOM, lost EFS identity, low disk space, missing required live cgroup
metrics, sampling gaps beyond `maximum_sample_gap_seconds`, missing final statistics and
incomplete helper restoration fail the run. OOM checks cover live cgroups, both launcher exit
snapshots and the final shared service slice, including EFS helper charges. No recovery or
automatic retry is performed.

## Optional cost monitoring

Run-local supervisors can use `scripts/index_costs.py` to observe costs with recorded regional
prices. The module reads the latest complete JSONL record across chunk boundaries, waits for a
newline on an unfinished record, and reports malformed complete records as unavailable.
Final observations use the native post-close counters. Cost totals require all component estimates.
RocksDB-Cloud estimates require a starting EFS NFS snapshot. Missing evidence or invalid prices
yield a null total and an explicit reason. Cost availability and estimated amounts
have no effect on experiment execution or the STOP file.

The estimate uses an assumed factor of two on SDK/logical request counts, NFS wire bytes plus
per-operation minimums, EC2 elapsed time and seven days of Standard storage on cumulative written
bytes. Record these assumptions with the prices. This is an approximate accounting model.
Prices, request scopes, retained objects and actual billing need independent reconciliation.

## Evidence

The runner retains raw replay reports and their sidecars under `observations/replay/`. It publishes
the report and sidecars at the configured output path after the workload, teardown and evidence
checks pass. It checks the observation ID, build, planned workload limit, sidecar digests,
baseline result, completed version, operation counts and throughput. Immediately before publication
it verifies that the accepted files still match their digests. A successful `observations/outcome.json`
binds the observation ID to the SHA-256 of the published report.

Both statistics and replay events must have contiguous sequence numbers starting
at zero. Service statistics must run from `initial` through `pre_close`. Replay events must run
from `replay_start` through `replay_complete`, with `phase_start`, `admission_stopped` and
`phase_end` for baseline and then workload. Use the published report for comparisons.

| Artifact | Scope |
| --- | --- |
| `REPORT.events.jsonl` | Replay phase start/end, admission stop, final completion, and cumulative client samples about every five seconds; UTC, monotonic time and capture duration |
| Service statistics JSONL | Initial sample, periodic samples, pre-close sample; precise service histograms, JVM gauges/GC totals and engine counters |
| `STATISTICS.closed.json` | Native close outcome and timestamps, plus final object-operation counters captured after close for RocksDB-Cloud and SlateDB |
| `resources.jsonl.gz` | Raw host, cgroup, process, EFS proxy, NFS mount and network observations; collector overhead and explicit unavailable values |
| `service.exit.json`, `replay.exit.json` | JVM exit code and final cgroup counters, taken while a small launcher keeps the cgroup alive |
| `service-budget.json`, `service-budget-final.json` | Common service/proxy budget identity and final charged-resource counters before restoration |
| `*.gc.log` | JVM GC and safepoint logs, with uptime and wall timestamps |
| `supervisor.jsonl` | Startup, phases, maintenance, shutdown, failures and process status |
| `client-intervals.jsonl`, `service-intervals.jsonl` | Counter differences and histogram differences, with crossing intervals identified |
| `resource-summary.json` | Observed phase CPU time, mean CPU cores, time-weighted memory and sampled peaks, alongside final lifetime counters |
| `storage-inventory.json` | Post-exit current S3 object count/bytes; EFS logical and allocated bytes when configured |
| `cloudwatch.json` | Available minute-level EFS and optional existing S3-filter metrics, or an explicit unavailability reason |
| `configuration.json`, `outcome.json`, stdout/stderr | Source/build/configuration identities and final outcome |

The launcher adds a small Python process to each measured group. It captures counters after the
JVM exits, then exits itself; do not interpret that small process as engine memory. Raw `/proc`
process data excludes command lines and environments. Sampling uses actual intervals, not an
assumed exact one-second cadence. Capture duration and gaps are retained. ENA statistics are
sampled at most once per five seconds. GC counters are cumulative; GC/safepoint logs provide
individual pauses without enabling heap dumps or forcing collection.

## Interpretation and accuracy

- Primary throughput and RPC latency come from the replay's **window report**, not the supervisor
  wall time. Logical operations, RPCs and transactions have different denominators. A WriteBatch
  contributes one RPC latency sample. Window-started requests/transactions retain their complete
  latency through drain, while tail-started RPCs have separate histograms.
- Client and service call histograms share nanosecond buckets with relative quantization error
  below 1/1024 above 2,048 ns. Means/maxima retain unquantized values. Service histograms include
  failures, while the main replay latency population contains successful validated calls.
- Interval latency is computed by subtracting cumulative **bucket counts**, then calculating
  ranks. Cumulative p99s and lifetime maxima cannot be subtracted. Empty interval percentiles and
  unrecoverable interval maxima are null, not zero.
- Service measurements are completion-based periodic snapshots, not atomic cross-process phase
  barriers. Intervals crossing a phase/cutoff or capture boundary are marked mixed. Use UTC to
  align processes and monotonic durations within each process; wall-clock changes or sampling
  gaps reduce phase attribution accuracy. Do not present mixed intervals as exact workload p99s.
- CPU means are CPU seconds divided by elapsed seconds, expressed as cores; service quota usage
  additionally divides by its allocated cores. Concurrent request durations are not CPU time.
  Throttling, pressure, context switches, GC and replay CPU distinguish engine limits from driver
  limits. `service_total` includes its descendant service cgroup: never sum these two groups.
- Memory means use time-weighted sampling. Phase maxima are sampled lower bounds; final
  `memory.peak` is a cgroup lifetime peak, including baseline and shutdown. Heap, native memory,
  file cache and kernel memory must not be confused. RSS and charged cgroup memory overlap.
- Block-device I/O is not EFS or S3 I/O. NFS mount counters include other users of that mount;
  interface counters include other host traffic. Loopback RPC bytes must not be added again to
  the same traffic at a different layer. SDK/logical object counts are not HTTP attempts or exact
  billable requests; native object histograms retain their explicitly coarser bucket layout.
- Native engine gauges stop at the pre-close sample; the separate closed artifact adds final
  object-operation counters. Failure of close or final persistence invalidates complete accounting.
- Recursive EFS inventory and S3 LIST occur only after process teardown. Inventory covers current
  S3 versions, not noncurrent versions or unfinished multipart uploads. It is not peak storage or
  a complete retention bill. CloudWatch data can arrive late or be absent; EFS totals are shared
  filesystem metrics, and S3 filters require independently verified prefix coverage. The runner
  does not enable paid request metrics or modify bucket configurations.

Use small local fixtures to verify count conservation, helper restoration, failure propagation
and collector overhead before the matrix. Such checks do not certify full-input capacity,
zero measurement overhead, stable-state performance, or a paid-run budget estimate.
