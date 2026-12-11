#!/usr/bin/env python3
"""Plot load and workload throughput and read/write RPC latency per Trace and backend from replay reports."""

import csv
import hashlib
import json
import math
from pathlib import Path
import sys

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "trace"))
from _common import resolve_path, save_figure, trace_argument_parser, trace_entries
from graph.config import global_config
from graph.config import replay_performance_config as style


def load_results(results, traces, backends, metrics):
    """Returns {(trace, backend): (values by metric name, report SHA-256)}; rejects missing or unpassed reports."""
    table = {}
    for trace in traces:
        comparable = None
        for backend in backends:
            path = results / trace["name"] / backend["name"] / "report.json"
            if not path.is_file():
                raise FileNotFoundError(f"Missing replay report: {path}")
            data = path.read_bytes()
            report = json.loads(data)
            if report.get("status") != "passed":
                raise ValueError(f"Replay did not pass: {path}")
            manifest_path = path.with_name(path.name + ".index-manifest.json")
            manifest_data = manifest_path.read_bytes()
            # The report names its sidecar's digest; a sidecar from another replay must not pass.
            if report.get("index_manifest_sha256") != hashlib.sha256(manifest_data).hexdigest():
                raise ValueError(f"Index manifest does not belong to its report: {manifest_path}")
            manifest = json.loads(manifest_data)
            # These are emitted by the common replay path, not inferred from directory labels.
            fields = ("index_binding", "workload_trace_sha256", "baseline_trace_sha256",
                      "last_source_version", "value_kind", "write_ack", "wal", "replay_configuration")
            identity = {key: manifest[key] for key in fields}
            if any(identity[key] is None for key in fields):
                raise ValueError(f"Incomplete comparison identity: {manifest_path}")
            limit = identity["replay_configuration"].get("workload_limit")
            window = report["result"]["workload"]["dispatch"].get("workload_window")
            if limit is not None:
                if (not window or window.get("stop_reason") != "duration_limit"
                        or window.get("window_seconds") != limit["duration_seconds"]
                        or window.get("duration_seconds") != limit["duration_seconds"]
                        or window.get("drain_timeout_seconds") != limit["drain_timeout_seconds"]):
                    raise ValueError(f"Incomplete or inconsistent timed workload: {path}")
                workload = report["result"]["workload"]
                dispatch = workload["dispatch"]
                if (identity["last_source_version"] != dispatch["last_resolved_version"]
                        or window["completed_operations"] + window["completed_after_window_operations"]
                        != dispatch["completed_operations"]
                        or dispatch["completed_operations"] != workload["operations"]
                        or workload["operations_per_second"]
                        != window["completed_operations"] / window["window_seconds"]):
                    raise ValueError(f"Inconsistent timed coverage or throughput: {path}")
                # A faster backend consumes a later prefix of the same immutable input.
                del identity["last_source_version"]
            elif window is not None:
                raise ValueError(f"Timed metrics without a runtime limit: {path}")
            if comparable is not None and identity != comparable:
                raise ValueError(f"Incomparable Trace, replay configuration or ACK policy: {manifest_path}")
            comparable = identity
            for phase in ("baseline", "workload"):
                if report["result"][phase]["dispatch"].get("latency_unit") != "rpc":
                    raise ValueError(f"Replay latency must be measured per RPC: {path}")
            values = {}
            for metric in metrics:
                node = report["result"]
                for key in metric["path"][:-1]:
                    node = node[key]
                # Latency summaries carry their sample count; zero samples has no percentile.
                if "count" in node:
                    count = node["count"]
                    if type(count) is not int or count < 0:
                        raise ValueError(f"Invalid latency sample count for {metric['name']}: {path}")
                    if count == 0:
                        values[metric["name"]] = math.nan
                        continue
                value = node[metric["path"][-1]]
                if (type(value) not in (int, float) or not math.isfinite(value) or value < 0
                        or (metric["scale"] == "log" and value == 0)):
                    raise ValueError(f"Invalid replay metric {metric['name']}: {path}")
                values[metric["name"]] = value
            table[(trace["name"], backend["name"])] = (values, hashlib.sha256(data).hexdigest())
    return table


def plot(table, traces, backends, metrics):
    global_config.apply_style()
    fig, axes = plt.subplots(len(metrics), 1, figsize=style.FIGURE_SIZE, sharex=True, squeeze=False)
    axes = axes[:, 0]
    centers = np.arange(len(traces))
    width = style.GROUP_WIDTH / len(backends)
    for ax, metric in zip(axes, metrics):
        missing = []
        for i, backend in enumerate(backends):
            x = centers - style.GROUP_WIDTH / 2 + (i + 0.5) * width
            values = [table[(t["name"], backend["name"])][0][metric["name"]] for t in traces]
            missing.extend(x[np.isnan(values)])
            ax.bar(x, np.asarray(values) / metric["divisor"], width, label=backend["label"], hatch=backend["hatch"],
                   color=global_config.COLOR_PALETTE[i], **style.BAR_STYLE)
        ax.set_yscale(metric["scale"])
        if metric["scale"] == "log":
            ax.yaxis.set_major_locator(LogLocator(subs=style.LOG_TICK_SUBS))
            ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
            ax.yaxis.set_minor_formatter(NullFormatter())
        bottom = ax.get_ylim()[0]
        for x in missing:
            ax.text(x, bottom, style.MISSING_LABEL, **style.MISSING_LABEL_STYLE)
        ax.set_ylabel(metric["label"])
        ax.grid(**style.GRID_STYLE)
    axes[-1].set_xticks(centers, [t["label"] for t in traces], **style.X_TICK_LABEL_STYLE)
    axes[0].legend(**style.LEGEND_STYLE)
    return fig


def main():
    parser = trace_argument_parser(__doc__)
    parser.add_argument("--results", type=Path, help="sweep directory (default: RESULTS_DIRECTORY in replay_performance_config.py)")
    parser.add_argument("--out", type=Path, help="output directory (default: PLOT_DIRECTORY in replay_performance_config.py)")
    arguments = parser.parse_args()
    results = resolve_path(arguments.results, style.RESULTS_DIRECTORY)
    out = resolve_path(arguments.out, style.PLOT_DIRECTORY) / style.OUTPUT_NAME
    runtime = resolve_path(arguments.runtime, global_config.RUNTIME_CONFIG)
    jar = resolve_path(arguments.jar, global_config.SIBENCH_JAR)
    traces = trace_entries(runtime, jar)
    table = load_results(results, traces, style.BACKENDS, style.METRICS)
    fig = plot(table, traces, style.BACKENDS, style.METRICS)
    save_figure(fig, out)
    with out.with_suffix(".csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("trace", "backend", "metric", "value", "report_sha256"))
        for (trace, backend), (values, digest) in table.items():
            for metric in style.METRICS:
                value = values[metric["name"]]
                writer.writerow((trace, backend, metric["name"], "" if math.isnan(value) else value, digest))
    print(out)


if __name__ == "__main__":
    main()
