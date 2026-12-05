# Plotting

Figures use Trace manifests, Java analysis tables and replay reports. Trace decoding, key
interpretation and transaction semantics remain in Java.

## Setup and inputs

Requires Python 3.9+, Linux Libertine O and GNU `sort` for locality/coverage/concentration:

```bash
python3 -m pip install -r graph/requirements.txt
sudo apt-get install fonts-linuxlibertine
```

Build the SIBench JAR for Trace figures. Replay figures need only saved reports and plotting
dependencies. [global_config.py](config/global_config.py) owns runtime/JAR paths, Trace
names/labels, output directories and shared style; each `*_config.py` owns figure settings.

Defaults select HyBench XP, both Sysbench mixes and YCSB A–F, matching [the
runtime](../config/sibench.yaml). No Trace or measured figure is bundled. Each selected Trace must
exist locally; plotting never generates or downloads it. Use [input
transfer](../docs/generate.md#transfer-inputs) on another host.

Run scripts from any directory. Configured paths resolve from the repository root; CLI paths resolve
from the working directory. Trace scripts accept `--runtime` and `--jar`.
Locality/coverage/concentration also accept `--analysis-directory` and `--out`. Default output names
are fixed and reruns overwrite figures; choose separate paths for comparisons. Analysis preparation
rejects stale or mismatched inputs.

## Operation mix

```bash
python3 graph/scripts/trace/plot_operation_mix.py
```

One stacked bar per Trace shows Get, Scan, Put and Delete shares across all exported
primary/secondary requests. ReadGroup members count separately; baseline and transaction metadata
are excluded. Counts come from manifests through [the summary tool](../scripts/summarize_trace.py),
which rejects inconsistent totals. Absent operations disappear from the figure but retain zero rows
in its CSV.

Shares describe index requests after [write
coalescing](../docs/trace.md#operations-and-index-expansion), not SQL statements or business
transactions. Output: `operation_mix.{pdf,png,csv}`; CSV includes manifest identities.

## Access locality

```bash
python3 graph/scripts/trace/prepare_analysis.py
python3 graph/scripts/trace/plot_access_locality.py
```

Preparation runs `analyze-accesses` for each selected Trace. It validates input, loads the
baseline/committed history into versioned local RocksDB, and executes reads at their recorded
snapshot with private writes, rejecting result-count mismatches. Rerun preparation when Trace,
analyzer or runtime changes; style changes need only plotting.

For one entry:

```bash
java -jar build/sibench/sibench.jar analyze-accesses \
  config/sibench.yaml hybench-xp results/analysis/trace/hybench-xp/accesses
```

`analysis.accesses.window_requests` defines windows (default 10,000 exported requests);
`sort_memory_bytes` bounds each external sort. Exact `(table, primary key)` hits count returned
Get/Scan rows and Put/Delete entries, including secondary maintenance. Scan returning N rows
contributes N hits. This measures logical locality, not examined entries, physical I/O or
compaction.

| Figure | Meaning |
| --- | --- |
| Key-range heatmap | Default ten windows per column. Color is each interval's share of column hits, with a shared log scale; zero is blank. Integer keys use up to 256 equal-width intervals over observed span; other keys use canonical order and equal distinct-key counts. Same baseline/table/type shares boundaries. |
| Window reuse | Share of hits after each key's first hit in the window, and share on keys hit by the same operation in the preceding window. First-window previous reuse is undefined; empty windows leave gaps. Write combines Put/Delete. |

Both include the final partial window. Request-level reuse distances require ordered accesses;
physical locality requires layout data.

Under `results/analysis/trace/<name>/accesses/`, preparation writes `summary.json`,
`table-<id>.csv.gz` (`window,pk,key,get_hits,scan_hits,put_hits,delete_hits`), `analysis.log` and
`preparation.json` binding config, command and JAR. `key` is canonical hex. Figures go to
`results/plots/trace/<name>/table-<id>/access_{get,scan,write}.{pdf,png}`. Temporary analysis state
is deleted on success and retained on failure.

Preparation caps Java heap at 2 GiB; native memory is separate. Extraction uses disk sorts and a
65,536-entry lookup cache. Plotting streams batches into bounded heatmaps and retains
current/previous windows for exact matching. Noninteger keys need temporary disk for distinct-key
sorting.

## Cumulative access coverage

```bash
java -jar build/sibench/sibench.jar count-access-keys config/sibench.yaml \
  > results/analysis/trace/access_key_counts.json
python3 graph/scripts/trace/plot_access_coverage.py
```

Run access preparation first. Coverage counts distinct `(table, PK)` pairs returned by Get/Scan up
to each window. Its fixed denominator is the union of keys in baseline and workload Puts, including
private contexts. Repeated Puts, deletion and reinsertion do not change that union. Empty universes
have undefined percentages.

The x-axis counts all exported workload requests; both axes are logarithmic. CSV retains zero-read
prefixes, final partial window, integer counts, percentages and manifest hashes. The plotter
verifies key-count/access identities and reconciles hit totals. `count-access-keys` validates
streams without replaying reads, shares sorts for identical baselines and uses the configured sort
budget. Append benchmark names to count a subset. Outputs: `access_coverage.{pdf,png,csv}`.

## Access concentration

```bash
python3 graph/scripts/trace/plot_access_concentration.py
```

Uses the same access extraction and key-count receipt. Keys are ranked by total Get/Scan/Put/Delete
hits; zero-hit keys stay in the denominator. A Scan contributes one hit per returned row. Temporary
disk holds per-table counts.

The x-axis is the top-ranked share of keys (logarithmic); y is their share of hits (linear). The 90%
guide uses the first whole-key rank meeting that threshold. CSV retains exact counts/threshold;
rendering samples additional display points between equal-frequency ranks. Outputs:
`access_concentration.{pdf,png,csv}`.

## Replay performance

```bash
python3 graph/scripts/replay/plot_replay_performance.py --results path/to/sweep
```

[replay_performance_config.py](config/replay_performance_config.py) selects deployments and metrics.
Each `<trace>/<deployment>/report.json` needs its `report.json.index-manifest.json` sidecar. Trace
selection is shared with other plots; deployment directory names (default `rocksdb_cloud_efs`,
`slatedb`, `relive`) describe storage layouts, not new service backend identifiers.

Six panels show baseline/workload operation throughput and read/write RPC P50/P99. Read combines
Get/Scan; a WriteBatch contributes one write-latency sample regardless of its operation count.
Latencies use log axes; unsampled metrics (such as YCSB-C writes) show n/a. Missing/failed reports,
invalid measurements and nonpositive sampled latencies fail. For each Trace, mismatched
baseline/workload identities, value modes, source-version coverage, replay settings or ACK/WAL
policies also fail.

`--results` and `--out` override directories. Output defaults to
`results/plots/replay/replay_performance.{pdf,png,csv}`. CSV retains source units (operations/s or
ms), report SHA-256 and empty values for unsampled latencies. These checks do not establish resource
parity, remote durability or exact values; retain [comparison
evidence](../docs/index-service.md#comparison-requirements).

## Update locality

```bash
java -jar build/sibench/sibench.jar analyze-locality \
  config/sibench.yaml hybench-xp results/analysis/trace/hybench-xp
python3 graph/scripts/trace/plot_update_locality.py \
  results/analysis/trace/hybench-xp --out results/plots/trace/hybench-xp
```

Reads `summary.json`, `windows.csv` and `heatmap.csv.gz`; optional `l0-batches.csv` adds static
L0/L1 overlap estimates. Outputs include per-index heatmaps, block coverage and business coverage.
These are layout estimates, not measured SST or compaction behavior. Default output:
`results/plots/trace/locality/`.

## Style and validation

Shared style defines single/double-column widths, Linux Libertine O typography, categorical colors
and `magma` heatmaps. Figure configs set height and overrides. Exports preserve canvas size with 1
mm constrained-layout padding; do not use `bbox_inches="tight"`. Scripts use `Agg`, create output
directories and close figures. Defaults are embedded-font PDF and 300-DPI PNG.

Run the affected scripts above with bounded existing inputs and a separate output directory.
Check that they complete, inspect the PNG/PDF files, and reconcile exported CSV counts with the
input reports. Plotting has no dedicated test suite; Java tests cover Trace analysis semantics.
