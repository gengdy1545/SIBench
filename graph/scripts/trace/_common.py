"""Shared input selection, access-table loading and figure export."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
# Allow direct script execution from any working directory.
sys.path.insert(0, str(ROOT))
from graph.config import global_config
HIT_COLUMNS = ("get_hits", "scan_hits", "put_hits", "delete_hits")


def trace_argument_parser(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--runtime", type=Path, help="runtime YAML (default: RUNTIME_CONFIG in global_config.py)")
    parser.add_argument("--jar", type=Path, help="SIBench JAR (default: SIBENCH_JAR in global_config.py)")
    return parser


def parse_arguments(description, *, analysis=False, plots=False):
    parser = trace_argument_parser(description)
    if analysis:
        parser.add_argument("--analysis-directory", type=Path,
                            help="analysis directory (default: ANALYSIS_DIRECTORY in global_config.py)")
    if plots:
        parser.add_argument("--out", type=Path, help="output directory (default: PLOT_DIRECTORY in global_config.py)")
    return parser.parse_args()


def resolve_path(path, default):
    return path.resolve() if path is not None else ROOT / default


def trace_entries(runtime, jar):
    if not jar.is_file():
        raise FileNotFoundError(f"Build SIBench with mvn package first: {jar}")
    paths = json.loads(subprocess.check_output(
        ["java", "-jar", str(jar), "trace-paths", str(runtime)], cwd=ROOT, text=True))
    labels = global_config.TRACE_LABELS
    names = [name for name in labels if name in paths]
    names.extend(name for name in paths if name not in labels)
    entries = []
    for name in names:
        label = labels.get(name, name)
        if not isinstance(label, str) or not label.strip():
            raise ValueError(f"TRACE_LABELS[{name!r}] must be a nonempty string")
        entries.append({"name": name, "label": label, "directory": Path(paths[name])})
    return entries


def load_inputs(arguments):
    jar = resolve_path(arguments.jar, global_config.SIBENCH_JAR)
    runtime = resolve_path(arguments.runtime, global_config.RUNTIME_CONFIG)
    config = {"jar": jar, "runtime": runtime, "traces": trace_entries(runtime, jar)}
    destinations = {}
    if hasattr(arguments, "analysis_directory"):
        destinations["analysis_directory"] = resolve_path(arguments.analysis_directory, global_config.ANALYSIS_DIRECTORY)
    if hasattr(arguments, "out"):
        destinations["plot_directory"] = resolve_path(arguments.out, global_config.PLOT_DIRECTORY)
    for trace in config["traces"]:
        source = trace["directory"].resolve()
        if not (source / "manifest.json").is_file():
            raise FileNotFoundError(f"Missing Trace: {source}; generate or fetch the selected input first")
        for key, path in destinations.items():
            destination = path.resolve()
            if destination == source or source in destination.parents or destination in source.parents:
                raise ValueError(f"{key} must not overlap a Trace directory")
    config.update(destinations)
    return config


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def access_directory(config, trace):
    return config["analysis_directory"] / trace["name"] / "accesses"


def access_analyses(config):
    jar_identity = sha256(config["jar"])
    runtime_identity = sha256(config["runtime"])
    for trace in config["traces"]:
        directory = access_directory(config, trace)
        summary = json.loads((directory / "summary.json").read_text())
        preparation = json.loads((directory / "preparation.json").read_text())
        if (summary.get("status") != "complete"
                or summary["manifest_sha256"] != sha256(trace["directory"] / "manifest.json")
                or preparation["jar_sha256"] != jar_identity
                or preparation["runtime_sha256"] != runtime_identity):
            raise ValueError(f"Stale analysis for {trace['name']}; run prepare_analysis.py")
        yield trace, directory, summary


def access_table_path(directory, table):
    return directory / f"table-{table['id']}.csv.gz"


def access_batches(path, columns):
    import numpy as np
    import pandas as pd

    return pd.read_csv(path, usecols=columns, keep_default_na=False,
                       chunksize=global_config.ACCESS_CHUNK_ROWS,
                       dtype={column: str if column == "key" else np.int64 for column in columns})


def expected_hits(summary, columns=HIT_COLUMNS):
    return [summary["row_hits"][column.removesuffix("_hits")] for column in columns]


def load_key_counts(config):
    path = config["analysis_directory"] / "access_key_counts.json"
    if not path.is_file():
        raise FileNotFoundError(f"Missing {path}; run count-access-keys first")
    return json.loads(path.read_text())


def key_count(counts, name, summary):
    if name not in counts:
        raise ValueError(f"Missing key counts for {name}; run count-access-keys")
    receipt = counts[name]
    if receipt.get("manifest_sha256") != summary["manifest_sha256"]:
        raise ValueError(f"Key counts do not match the access analysis manifest for {name}")
    baseline = receipt["baseline_distinct_pk"]
    total = receipt["total_distinct_pk"]
    if type(baseline) is not int or type(total) is not int or not 0 <= baseline <= total:
        raise ValueError(f"Invalid distinct key counts for {name}")
    if baseline != summary["baseline_rows"]:
        raise ValueError(f"Baseline key count differs from the access analysis for {name}")
    return total


def sort_rows(output, *options):
    return subprocess.Popen(
        ["sort", *options, "-S", global_config.SORT_MEMORY, f"--parallel={global_config.SORT_PARALLELISM}"],
        stdin=subprocess.PIPE, stdout=output, env={**os.environ, "LC_ALL": "C"})


def styled_curves(series):
    from matplotlib import pyplot as plt

    curves = series.groupby("trace", sort=False)
    colors = plt.get_cmap(global_config.CURVE_COLOR_MAP, len(curves))
    line_styles = global_config.CURVE_LINE_STYLES
    for index, (_, curve) in enumerate(curves):
        yield curve, colors(index), line_styles[index % len(line_styles)]


def format_percent(value, _):
    return f"{value:g}%"


def save_figure(figure, path):
    from matplotlib import pyplot as plt

    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        for extension in global_config.OUTPUT_FORMATS:
            figure.savefig(f"{path}.{extension}", **global_config.SAVE_PARAMS)
    finally:
        plt.close(figure)


def save_curve(figure, series, path):
    save_figure(figure, path)
    series.to_csv(path.with_suffix(".csv"), index=False)
    print(path, flush=True)
