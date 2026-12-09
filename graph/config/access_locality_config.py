"""Appearance for per-table, per-operation access locality."""

from graph.config.global_config import ANNOTATION_FONT_SIZE, DOUBLE_COLUMN_WIDTH, MUTED_TEXT_COLOR

FIGURE_SIZE = (DOUBLE_COLUMN_WIDTH, 4.8)
COLORBAR_WIDTH_RATIO = 0.035
OUTPUT_NAME = "access_{operation}"
TITLE = "{trace} · {table} · {operation}"
OPERATION_LABELS = {"get": "Get", "scan": "Scan", "write": "Write"}
KEY_BINS = 256
WINDOWS_PER_HEATMAP_COLUMN = 10
KEY_SORT_READ_BYTES = 1 << 20
HEATMAP_SHARE_LIMITS = (0.0001, 1)
HEATMAP_TITLE = "{requests:,} requests per column"
HEATMAP_Y_LABELS = {True: "Integer PK span", False: "Observed PK rank"}
COLORBAR_LABEL = "Share of window hits"
X_LABEL = "Workload request sequence ({window_requests:,} requests per reuse window)"
REUSE_Y_LABEL = "Share of hits"
REUSE_LINE_STYLE = {"linewidth": 0.9, "marker": ".", "markersize": 1}
REPEAT_LINE_STYLE = {"label": "Repeat hit in this window", "color": "#355c7d"}
PREVIOUS_LINE_STYLE = {"label": "Key hit in the previous window", "color": "#b35440"}
LEGEND_STYLE = {"loc": "lower left", "bbox_to_anchor": (0, 1), "borderaxespad": 0, "ncol": 2}
EMPTY_TEXT = "No hits"
EMPTY_TEXT_STYLE = {"ha": "center", "va": "center", "color": MUTED_TEXT_COLOR,
                    "fontsize": ANNOTATION_FONT_SIZE}
