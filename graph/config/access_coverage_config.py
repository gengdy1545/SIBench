"""Appearance for cumulative primary-key read coverage."""

from graph.config.global_config import DOUBLE_COLUMN_WIDTH

FIGURE_SIZE = (DOUBLE_COLUMN_WIDTH, 3.5)
OUTPUT_NAME = "access_coverage"
X_LABEL = "Cumulative workload requests"
Y_LABEL = "Cumulative key coverage"
LEGEND_STYLE = {"loc": "lower right", "ncol": 2}
