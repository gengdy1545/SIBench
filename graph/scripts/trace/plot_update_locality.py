#!/usr/bin/env python3
"""Plot the CSVs written by `analyze-locality`; it does no Trace or key interpretation."""

import argparse
import json
from pathlib import Path
import re

from _common import resolve_path, save_figure
from graph.config import update_locality_config as style
from graph.config.global_config import apply_style

import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm
from matplotlib.ticker import MaxNLocator
import numpy as np
import pandas as pd


def safe(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name)


def index_name(names, table, index):
    # summary.json names every catalog index; a missing pair means mismatched inputs.
    if (table, index) not in names:
        raise ValueError(f"heatmap.csv.gz names table {table} index {index}, which summary.json lacks")
    return names[(table, index)]


def heatmap_edges(coordinates, start, stop):
    # One cell per observed coordinate, plus a cell for each gap.
    return np.unique(np.r_[start, coordinates, coordinates + 1, stop])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    parser.add_argument(
        "--out", type=Path,
        help="output directory (default: OUTPUT_DIRECTORY in update_locality_config.py)",
    )
    args = parser.parse_args()
    run = args.run_directory
    out = resolve_path(args.out, style.OUTPUT_DIRECTORY)
    summary = json.loads((run / "summary.json").read_text())
    if (run / "INCOMPLETE").exists() or summary.get("status") != "complete_for_declared_layout":
        raise ValueError(f"Incomplete update locality analysis: {run}")
    apply_style()
    windows = pd.read_csv(run / "windows.csv", dtype={"window": int})
    heatmap = pd.read_csv(run / "heatmap.csv.gz", dtype={"window": int, "bin": int})
    l0_path = run / "l0-batches.csv"
    l0 = pd.read_csv(l0_path) if l0_path.exists() else None

    names = {
        (item["table_id"], item["index_id"]): item["name"]
        for item in summary["analysis"]["indexes"]
    }
    window_count = summary["analysis"]["windows"]
    bin_count = summary["config"]["heatmap_bins"]
    for (table, index), group in heatmap.groupby(["table", "index"], sort=True):
        name = index_name(names, table, index)
        pivot = group.pivot_table(
            index="window", columns="bin", values="count", aggfunc="sum", fill_value=0
        )
        x_edges = heatmap_edges(pivot.columns.to_numpy(), 0, bin_count)
        y_edges = heatmap_edges(pivot.index.to_numpy(), 1, window_count + 1)
        counts = pivot.reindex(index=y_edges[:-1], columns=x_edges[:-1], fill_value=0).to_numpy()
        fig, ax = plt.subplots(figsize=style.HEATMAP_FIGURE_SIZE)
        image = ax.pcolormesh(
            x_edges - 0.5,
            y_edges - 0.5,
            counts,
            norm=LogNorm(vmin=style.HEATMAP_MIN_COUNT, vmax=max(style.HEATMAP_MIN_UPPER_LIMIT, counts.max())),
            **style.HEATMAP_STYLE,
        )
        ax.xaxis.set_major_locator(MaxNLocator(integer=True))
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        ax.set_title(style.HEATMAP_TITLE.format(name=name))
        ax.set_xlabel(style.HEATMAP_X_LABEL.format(last_bin=bin_count - 1))
        ax.set_ylabel(style.HEATMAP_Y_LABEL)
        fig.colorbar(image, ax=ax, label=style.HEATMAP_COLORBAR_LABEL)
        save_figure(fig, out / f"heatmap-{safe(name)}")

    for (table, index), group in windows.groupby(["table", "index"], sort=True):
        name = index_name(names, table, index)
        fig, axes = plt.subplots(1, 2, figsize=style.COVERAGE_FIGURE_SIZE)
        for category, (label, line_style) in style.COVERAGE_SERIES.items():
            part = group[group["category"] == category].sort_values("window")
            if part.empty:
                continue
            axes[0].plot(
                part["window"],
                part["cumulative_block_ratio"],
                line_style,
                label=style.COVERAGE_LABELS[0].format(label=label),
            )
            axes[1].plot(
                part["window"],
                part["hit_blocks"] / part["blocks"].where(part["blocks"] > 0),
                line_style,
                label=style.COVERAGE_LABELS[1].format(label=label),
            )
        for ax, title in zip(axes, style.COVERAGE_TITLES):
            ax.set_title(title.format(name=name))
            ax.set_xlabel(style.COVERAGE_X_LABEL)
            ax.set_ylabel(style.COVERAGE_Y_LABEL)
            ax.set_ylim(style.COVERAGE_Y_LIMITS)
            ax.legend()
        save_figure(fig, out / f"coverage-{safe(name)}")

    # One compact source-wide comparison, independent of an index's absolute block count.
    fig, ax = plt.subplots(figsize=style.BUSINESS_FIGURE_SIZE)
    for (table, index, category), part in windows.groupby(
        ["table", "index", "category"], sort=True
    ):
        if category != "business":
            continue
        name = index_name(names, table, index)
        ax.plot(part["window"], part["cumulative_block_ratio"], label=name)
    ax.set_title(style.BUSINESS_TITLE)
    ax.set_xlabel(style.COVERAGE_X_LABEL)
    ax.set_ylabel(style.COVERAGE_Y_LABEL)
    ax.set_ylim(style.COVERAGE_Y_LIMITS)
    ax.legend(**style.BUSINESS_LEGEND_STYLE)
    save_figure(fig, out / "business-coverage")

    if l0 is not None:
        for (table, index), part in l0.groupby(["table", "index"], sort=True):
            name = index_name(names, table, index)
            fig, ax = plt.subplots(figsize=style.L0_FIGURE_SIZE)
            for column, line_style in style.L0_SERIES.items():
                ax.plot(part["batch"], part[column], **line_style)
            ax.set_title(style.L0_TITLE.format(name=name))
            ax.set_xlabel(style.L0_X_LABEL)
            ax.set_ylabel(style.L0_Y_LABEL)
            ax.legend()
            save_figure(fig, out / f"l0-overlap-{safe(name)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
