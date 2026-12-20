"""Comparison identity and measured-window accounting for replay figures."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

from replay_fixture import write_replay

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
spec = importlib.util.spec_from_file_location("replay_plot", ROOT / "graph/scripts/replay/plot_replay_performance.py")
plotter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(plotter)


class ReplayPerformanceTest(unittest.TestCase):
    def fixture(self, root, backend, version, **options):
        return write_replay(root / "input" / backend / "report.json", version, **options)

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

    def test_observed_replay_requires_passing_supervisor_outcome(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.fixture(root, "a", 10)
            report = self.fixture(root, "b", 20, observation_id="observed-run")
            with self.assertRaisesRegex(ValueError, "Observed experiment did not pass"):
                self.load(root)
            observations = report.parent / "observations"
            observations.mkdir()
            with self.assertRaisesRegex(ValueError, "Observed experiment did not pass"):
                self.load(root)
            outcome = observations / "outcome.json"
            outcome.write_text(json.dumps({"status": "failed"}))
            with self.assertRaisesRegex(ValueError, "Observed experiment did not pass"):
                self.load(root)
            digest = hashlib.sha256(report.read_bytes()).hexdigest()
            for wrong in ({"status": "passed"},
                          {"status": "failed", "report_sha256": digest, "observation_id": "observed-run"},
                          {"status": "passed", "report_sha256": "0"*64, "observation_id": "observed-run"},
                          {"status": "passed", "report_sha256": digest, "observation_id": "other"}):
                outcome.write_text(json.dumps(wrong))
                with self.assertRaisesRegex(ValueError, "Observed experiment did not pass"):
                    self.load(root)
            outcome.write_text(json.dumps({"status": "passed", "report_sha256": digest,
                                            "observation_id": "observed-run"}))
            self.assertEqual(2, len(self.load(root)))

    def test_missing_execution_identity_cannot_downgrade_to_standalone(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.fixture(root, "a", 10)
            path = self.fixture(root, "b", 20)
            sidecar = path.with_name("report.json.index-manifest.json")
            manifest = json.loads(sidecar.read_text())
            del manifest["execution"]
            sidecar.write_text(json.dumps(manifest))
            report = json.loads(path.read_text())
            report["index_manifest_sha256"] = hashlib.sha256(sidecar.read_bytes()).hexdigest()
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, "execution"):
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
