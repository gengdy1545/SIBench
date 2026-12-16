# Plotting

Figures use Trace manifests, Java analysis tables and replay reports. SIBench decodes Trace
records, interprets keys and applies transaction semantics. The plotters aggregate and display the
exported counts.

## Setup and configuration

Install Python 3.9+, the packages in `graph/requirements.txt` and the Linux Libertine O font.
The access plots also use GNU `sort`.

```bash
python3 -m pip install -r graph/requirements.txt
sudo apt-get install fonts-linuxlibertine
```

Build the SIBench JAR using [the build instructions](../docs/build.md). The operation mix, access
plots, access preparation and replay comparison use `trace-paths` to resolve every benchmark
entry in [the runtime YAML](../config/sibench.yaml). Pass `--runtime` and `--jar` to override the
defaults. To plot a subset, use a separate runtime YAML containing the desired entries. The
operation mix, access preparation and access plots require the selected Trace manifests locally.
Replay uses the selected names to locate saved reports. Update locality takes one analysis
directory directly.

[Global configuration](config/global_config.py) defines shared paths, CSV chunk and sort limits,
and the plotting style. Its `TRACE_LABELS` mapping controls labels and display order for known
entries. Entries absent from the runtime are ignored. Unlisted entries follow in runtime order and
use their entry names as labels. Each `<figure>_config.py` defines that figure's local settings.
[Analysis preparation](config/analysis_config.py) sets the Java heap limit.

Configured paths resolve from the repository root. Command-line paths resolve from the current
working directory. Use `--out` to write figures to a separate directory for each comparison.
Reruns overwrite matching figure files.

## Operation mix

```bash
python3 graph/scripts/trace/plot_operation_mix.py
```

Each bar shows the Get, Scan, Put and Delete shares of a Trace's exported workload requests,
including primary and secondary indexes. ReadGroup members count separately. The
[manifest summary tool](../scripts/summarize_trace.py) checks the recorded totals. The CSV includes
zero-count operation rows and manifest hashes. Outputs are `operation_mix.{pdf,png,csv}`.

## Access analysis and figures

```bash
python3 graph/scripts/trace/prepare_analysis.py
python3 graph/scripts/trace/plot_access_locality.py
java -jar build/sibench/sibench.jar count-access-keys config/sibench.yaml \
  > results/analysis/trace/access_key_counts.json
python3 graph/scripts/trace/plot_access_coverage.py
python3 graph/scripts/trace/plot_access_concentration.py
```

Preparation calls `analyze-accesses` for each selected Trace. The analyzer uses the recorded
snapshots and private writes and checks read result counts. Use `--analysis-directory` on
preparation and the access plotters to share a directory other than the default
`results/analysis/trace`. Put `access_key_counts.json` in that directory for coverage and
concentration. Rerun preparation if a Trace manifest, the runtime YAML or the JAR changes.

Each `<entry>/accesses/` directory contains `summary.json`, `preparation.json`, `analysis.log`
and `table-<id>.csv.gz`. The CSV records one row per request window and exact table/primary key,
with separate Get, Scan, Put and Delete counts. A Scan contributes one hit per returned row.
`analysis.accesses.window_requests` and `sort_memory_bytes` in the runtime YAML set the analysis
window and sort budget. Plots include the final partial window.

| Figure | What it shows |
| --- | --- |
| Access locality | Per-table Get, Scan and combined Put/Delete heatmaps and reuse curves in `<entry>/table-<id>/access_{get,scan,write}.{pdf,png}`. Heatmap columns combine ten windows by default, with up to 256 key intervals and a shared log color scale. Integer intervals span observed key values. Other intervals divide the observed keys by canonical rank. Tables with the same baseline, name and key type share intervals. Reuse shows repeat hits within a window and hits on keys accessed by the same plotted operation in the preceding window. |
| Access coverage | Cumulative distinct primary keys returned by Get or Scan through each window in `access_coverage.{pdf,png,csv}`. The denominator is the union of keys in the baseline and workload Puts, including private writes. The log axes show cumulative requests and key coverage. The CSV retains zero-read prefixes. |
| Access concentration | Share of Get, Scan, Put and Delete hits held by the most-accessed keys in `access_concentration.{pdf,png,csv}`. The key-share axis is logarithmic and includes zero-hit keys in the denominator. The guide marks the first whole-key rank that reaches 90% of hits. |

These figures describe logical index accesses. Measuring physical locality requires storage layout
and I/O evidence.

## Replay performance

```bash
python3 graph/scripts/replay/plot_replay_performance.py --results path/to/sweep
```

Put each saved `report.json` and its `report.json.index-manifest.json` sidecar under
`<entry>/<deployment>/` in the sweep. [Replay figure
configuration](config/replay_performance_config.py) defines deployment directories and plotted
metrics. The plotter checks that each sidecar matches its report's `index_manifest_sha256`, then
report status, metric values and comparison identities across deployments for each Trace.
The index manifest must identify the replay as `standalone` or `observed`. For an observed
run, copy the published report with `observations/outcome.json` at the same relative path.
The plotter requires a passing outcome with the same observation ID and report SHA-256.
Missing or unrelated outcomes invalidate the comparison.
Full replay requires equal final version coverage. Timed replay requires equal workload limits
and complete duration windows, but permits different consumed prefixes of the same input. Early
EOF and inconsistent window/tail accounting are rejected. Timed workload throughput counts only
successful in-window completions; latency retains late ACKs for calls started in that window.

The six panels show baseline and workload throughput and read and write RPC P50 and P99.
Reads combine Get and Scan. Each WriteBatch contributes one write-latency sample. Latency axes
are logarithmic and unsampled metrics show `n/a`. Outputs are `replay_performance.{pdf,png,csv}`.
The CSV preserves operations/s, milliseconds and report hashes. See the
[comparison requirements](../docs/index-service.md#compare-services-fairly) for the evidence to
retain with a sweep.

## Update locality

```bash
java -jar build/sibench/sibench.jar analyze-locality \
  config/sibench.yaml hybench-tp results/analysis/trace/hybench-tp/locality
python3 graph/scripts/trace/plot_update_locality.py \
  results/analysis/trace/hybench-tp/locality --out results/plots/trace/hybench-tp
```

Pass the directory containing `summary.json`, `windows.csv` and `heatmap.csv.gz` from
`analyze-locality`. Per-index figures show update counts by window and ordered block bin, plus
cumulative and per-window block coverage. A combined figure shows business-change coverage.
When present, `l0-batches.csv` adds plots of assumed L0 overlap with a static L1 layout. These
figures show layout estimates. Use engine measurements for SST layout and compaction behavior.

## Validate a plot change

Run each affected entry point on bounded inputs with a separate output directory. Inspect its
PDF and PNG and compare exported CSV values with the input counts or reports. The shared style
preserves single- and double-column canvas widths, uses 1 mm layout padding and exports PDF and
300-DPI PNG. Java tests cover Trace analysis semantics.
