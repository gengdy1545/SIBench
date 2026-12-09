#!/usr/bin/env python3
"""Plot the cumulative share of each Trace's key universe that was read."""

import tempfile

import matplotlib.pyplot as plt
from matplotlib.ticker import EngFormatter, FuncFormatter
import numpy as np
import pandas as pd

from _common import (HIT_COLUMNS, access_analyses, access_batches, access_table_path,
                     expected_hits, format_percent, key_count, load_inputs, load_key_counts,
                     parse_arguments, save_curve, sort_rows, styled_curves)
from graph.config import access_coverage_config as style
from graph.config import global_config

READ_COLUMNS = HIT_COLUMNS[:2]


def first_reads(path, window_count):
    first_visits = np.zeros(window_count, dtype=np.int64)
    totals = np.zeros(len(READ_COLUMNS), dtype=np.int64)
    columns = ("window", "key", *READ_COLUMNS)
    previous_window = -1
    with tempfile.TemporaryFile() as keys, sort_rows(keys, "-s", "-u", "-k1,1") as sorter:
        with sorter.stdin as stream:
            for batch in access_batches(path, columns):
                if batch.empty:
                    continue
                windows = batch["window"].to_numpy()
                if (windows[0] < max(0, previous_window) or windows[-1] >= window_count
                        or np.any(windows[1:] < windows[:-1])):
                    raise ValueError(f"Invalid window order or range in {path}")
                previous_window = windows[-1]
                reads = batch[list(READ_COLUMNS)].to_numpy()
                if (reads < 0).any():
                    raise ValueError(f"Negative read count in {path}")
                totals += reads.sum(axis=0)
                active = batch.loc[np.any(reads > 0, axis=1), ["key", "window"]]
                # Stable unique sort retains the earliest window for keys shared by chunks.
                active.drop_duplicates("key").to_csv(stream, sep=" ", index=False, header=False)
        if sorter.wait():
            raise RuntimeError(f"Could not sort first reads in {path}")
        if totals.any():
            keys.seek(0)
            for batch in pd.read_csv(keys, sep=" ", header=None, usecols=[1], dtype=np.int64,
                                     chunksize=global_config.ACCESS_CHUNK_ROWS):
                first_visits += np.bincount(batch[1], minlength=window_count)
    return first_visits, totals


def trace_coverage(directory, summary):
    first_visits = np.zeros(summary["windows"], dtype=np.int64)
    totals = np.zeros(len(READ_COLUMNS), dtype=np.int64)
    for table in summary["tables"]:
        path = access_table_path(directory, table)
        print(f"Counting first reads in {path}", flush=True)
        visits, hits = first_reads(path, len(first_visits))
        first_visits += visits
        totals += hits
    expected = expected_hits(summary, READ_COLUMNS)
    if totals.tolist() != expected:
        raise ValueError(f"CSV read counts differ from the analysis summary in {directory}")
    # Keep window endpoints even before the first read, including the final partial window.
    requests = np.minimum(np.arange(1, len(first_visits) + 1) * summary["window_requests"],
                          summary["workload_requests"])
    return requests, np.cumsum(first_visits)


def coverage_series(trace, summary, requests, distinct, total):
    if np.any((distinct < 0) | (distinct > total)):
        raise ValueError(f"Read key count outside the key universe for {trace['name']}")
    percent = distinct / total * 100 if total else np.full(len(distinct), np.nan)
    return pd.DataFrame({"trace": trace["name"], "label": trace["label"],
                         "cumulative_requests": requests, "distinct_pk": distinct,
                         "total_distinct_pk": total, "coverage_percent": percent,
                         "manifest_sha256": summary["manifest_sha256"]})


def plot_coverage(series, output):
    global_config.apply_style()
    figure, axis = plt.subplots(figsize=style.FIGURE_SIZE)
    for curve, color, linestyle in styled_curves(series):
        coverage = curve["coverage_percent"]
        axis.loglog(curve["cumulative_requests"], coverage.where(coverage > 0),
                    label=curve["label"].iat[0], color=color, linestyle=linestyle)

    axis.set(xlabel=style.X_LABEL, ylabel=style.Y_LABEL)
    axis.xaxis.set_major_formatter(EngFormatter())
    axis.yaxis.set_major_formatter(FuncFormatter(format_percent))
    axis.legend(**style.LEGEND_STYLE)
    save_curve(figure, series, output)


def main():
    config = load_inputs(parse_arguments(__doc__, analysis=True, plots=True))
    counts = load_key_counts(config)
    series = []
    for trace, directory, summary in access_analyses(config):
        total = key_count(counts, trace["name"], summary)
        requests, distinct = trace_coverage(directory, summary)
        series.append(coverage_series(trace, summary, requests, distinct, total))
    plot_coverage(pd.concat(series, ignore_index=True), config["plot_directory"] / style.OUTPUT_NAME)


if __name__ == "__main__":
    main()
