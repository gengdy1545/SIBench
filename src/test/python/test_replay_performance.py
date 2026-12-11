"""Comparison identity and measured-window accounting for replay figures."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
spec = importlib.util.spec_from_file_location("replay_plot", ROOT / "graph/scripts/replay/plot_replay_performance.py")
plotter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(plotter)


class ReplayPerformanceTest(unittest.TestCase):
    def fixture(self, root, backend, version, timed=True, reason="duration_limit", duration=1800):
        config = {"client_count": 64}
        if timed:
            config["workload_limit"] = {"duration_seconds": duration, "drain_timeout_seconds": 600}
        manifest = dict(index_binding="same-input", workload_trace_sha256="workload",
                        baseline_trace_sha256="baseline", last_source_version=version,
                        value_kind="ROW_ID", write_ack="ACK_WAL", wal=True, replay_configuration=config)
        dispatch = dict(latency_unit="rpc", completed_operations=101,
                        last_resolved_version=version)
        if timed:
            dispatch["workload_window"] = dict(duration_seconds=duration, drain_timeout_seconds=600,
                stop_reason=reason, window_seconds=duration, completed_operations=100,
                completed_after_window_operations=1)
        report = dict(status="passed", result=dict(baseline=dict(dispatch=dict(latency_unit="rpc")),
            workload=dict(operations=101, operations_per_second=100/duration, dispatch=dispatch)))
        path = root / "input" / backend / "report.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        raw = json.dumps(manifest).encode()
        path.with_name("report.json.index-manifest.json").write_bytes(raw)
        report["index_manifest_sha256"] = hashlib.sha256(raw).hexdigest()
        path.write_text(json.dumps(report))
        return path

    def load(self, root):
        return plotter.load_results(root, [{"name": "input"}], [{"name": "a"}, {"name": "b"}],
            [{"name": "rate", "path": ("workload", "operations_per_second"), "scale": "linear"}])

    def test_timed_prefixes_may_differ_but_policy_and_complete_window_must_match(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.fixture(root, "a", 10)
            self.fixture(root, "b", 20)
            self.assertEqual(2, len(self.load(root)))
            for changed in ({"reason": "input_exhausted"}, {"duration": 900}, {"timed": False}):
                self.fixture(root, "b", 20, **changed)
                with self.assertRaises(ValueError):
                    self.load(root)

    def test_full_replay_still_requires_equal_coverage(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.fixture(root, "a", 10, timed=False)
            self.fixture(root, "b", 10, timed=False)
            self.load(root)
            self.fixture(root, "b", 20, timed=False)
            with self.assertRaises(ValueError):
                self.load(root)

    def test_tail_cannot_inflate_throughput_or_disagree_with_manifest(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.fixture(root, "a", 10)
            for change in ("tail-rate", "coverage", "tail-count"):
                path = self.fixture(root, "b", 20)
                report = json.loads(path.read_text())
                workload = report["result"]["workload"]
                if change == "tail-rate":
                    workload["operations_per_second"] = 101/1800
                elif change == "coverage":
                    workload["dispatch"]["last_resolved_version"] = 21
                else:
                    workload["dispatch"]["workload_window"]["completed_after_window_operations"] = 2
                path.write_text(json.dumps(report))
                with self.assertRaises(ValueError):
                    self.load(root)


if __name__ == "__main__":
    unittest.main()
