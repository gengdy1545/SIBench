"""Appearance for the cumulative share of hits by PK popularity."""

from graph.config.global_config import DOUBLE_COLUMN_WIDTH, MUTED_TEXT_COLOR

FIGURE_SIZE = (DOUBLE_COLUMN_WIDTH, 3.5)
OUTPUT_NAME = "access_concentration"
X_LABEL = "Share of most-accessed primary keys"
Y_LABEL = "Cumulative key-hit share"
TARGET_PERCENT = 90
CURVE_POINTS = 512
TARGET_GUIDE_STYLE = {"color": MUTED_TEXT_COLOR, "linewidth": 0.6, "linestyle": "--", "zorder": 1}
TARGET_MARKER_STYLE = {"marker": "o", "markersize": 3.5, "zorder": 4}
SHARE_SIGNIFICANT_DIGITS = 3
X_LIMITS = (None, 100)
Y_LIMITS = (0, 102)
Y_TICKS = (0, 25, 50, 75, 100)
Y_TICK_DECIMALS = 0
LEGEND_TITLE = "PK share at {target}% of hits"
LEGEND_STYLE = {"loc": "upper left", "bbox_to_anchor": (0, 0.88), "ncol": 2}
