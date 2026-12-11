import gzip
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[3] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
from observe_index import (Observer, histogram_interval, require_separate_cores,
                           service_intervals)

spec = importlib.util.spec_from_file_location('run_index_experiment', SCRIPTS / 'run-index-experiment.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class IndexObservationTest(unittest.TestCase):
    def test_unset_boolean_and_nonfinite_budgets_fail_before_setup(self):
        for budget in (None, True, False, -1, 0, float('inf'), float('nan')):
            with self.subTest(budget=budget), self.assertRaisesRegex(ValueError, 'approved_budget_usd'):
                runner.validate({'approved_budget_usd': budget}, True)

    def test_smt_overlap_is_rejected_without_reducing_the_requested_vcpu_count(self):
        topology = {cpu: (0, cpu % 4) for cpu in range(8)}
        with self.assertRaisesRegex(ValueError, 'SMT'):
            require_separate_cores('0-5', '6-7', topology)
        require_separate_cores('0,1,2,4,5,6', '3,7', topology)

    def test_interval_quantiles_use_bucket_differences_not_cumulative_percentiles(self):
        first = {'count': 100, 'sparse_buckets': [[100, 100]], 'p99_ms': .0001}
        last = {'count': 101, 'sparse_buckets': [[100, 100], [1000, 1]], 'p99_ms': .0001}
        interval = histogram_interval(first, last)
        self.assertEqual(1, interval['count'])
        self.assertEqual(.001, interval['p99_ms'])
        self.assertIsNone(interval['max_ms'])
        with self.assertRaises(ValueError):
            histogram_interval(last, first)
        with self.assertRaises(ValueError):
            histogram_interval(first, {'count': 102, 'sparse_buckets': last['sparse_buckets']})

    def test_empty_latency_population_is_not_reported_as_zero_latency(self):
        value = {'count': 1, 'sparse_buckets': [[100, 1]]}
        result = histogram_interval(value, value)
        self.assertEqual(0, result['count'])
        self.assertIsNone(result['p99_ms'])

    def test_service_interval_crossing_phase_boundary_is_not_claimed_as_pure_workload(self):
        def sample(seconds, count):
            return {'time_millis': seconds * 1000, 'monotonic_nanos': seconds * 10**9,
                    'capture_seconds': .001, 'service': {'read_execute': {
                        'requests': count, 'failed': 0,
                        'latency': {'count': count, 'sparse_buckets': [[100, count]]}}}}
        events = [{'event': 'phase_start', 'phase': 'workload', 'at_utc': '1970-01-01T00:00:03Z'}]
        intervals = list(service_intervals([sample(0, 0), sample(5, 1), sample(10, 2)], events))
        self.assertEqual('mixed', intervals[0]['attribution'])
        self.assertEqual('within_sampled_phase', intervals[1]['attribution'])
        self.assertEqual(.2, intervals[1]['service']['read_execute']['rpcs_per_second'])

    def test_event_reader_waits_for_complete_lines_and_does_not_reread_history(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'events.jsonl'
            tail = runner.EventTail(path)
            self.assertEqual([], tail.poll())
            path.write_text('{"sequence":0}\n{"sequence":')
            self.assertEqual([{'sequence': 0}], tail.poll())
            self.assertEqual([], tail.poll())
            with path.open('a') as stream:
                stream.write('1}\n')
            self.assertEqual([{'sequence': 1}], tail.poll())

    def test_live_observer_records_raw_counters_and_explicit_unavailable_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'resources.jsonl.gz'
            observer = Observer(path, '/not-a-mount', helpers=[os.getpid()])
            try:
                observer.sample('baseline', {'service': str(Path(directory) / 'missing-group')})
                observer.sample('workload', {})
            finally:
                observer.close()
            with gzip.open(path, 'rt') as stream:
                rows = [json.loads(line) for line in stream]
            self.assertEqual([0, 1], [row['sequence'] for row in rows])
            self.assertGreater(rows[1]['interval_seconds'], 0)
            self.assertIsNone(rows[0]['nfs']['value'])
            self.assertIn('unavailable', rows[0]['groups']['service']['cgroup']['memory.current'])
            self.assertNotIn('environ', rows[0]['helpers'][str(os.getpid())])
            self.assertNotIn('cmdline', rows[0]['helpers'][str(os.getpid())])

    def test_launcher_retains_final_cgroup_counters_and_nonzero_child_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            status = Path(directory) / 'exit.json'
            result = subprocess.run([sys.executable, str(SCRIPTS / 'run-index-experiment.py'),
                                     '--child', str(status), '--', sys.executable, '-c',
                                     'raise SystemExit(7)'], capture_output=True, timeout=10)
            self.assertEqual(7, result.returncode, result.stderr)
            report = json.loads(status.read_text())
            self.assertEqual(7, report['exit_code'])
            self.assertIn('cpu.stat', report['cgroup'])
            self.assertGreater(report['finished_monotonic_nanos'], report['started_monotonic_nanos'])

    def test_missing_required_live_cgroup_data_is_a_failure_with_retained_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'resources.jsonl.gz'
            observer = Observer(output, None)
            try:
                with self.assertRaisesRegex(OSError, 'Required live cgroup metric'):
                    observer.sample('workload', {'service': directory})
            finally:
                observer.close()
            with gzip.open(output, 'rt') as stream:
                row = json.loads(stream.readline())
            self.assertIsNone(row['groups']['service']['cgroup']['cpu.stat']['value'])

    def test_failed_close_stops_success_publication_and_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = root / 'report.json'
            stats = root / 'service.stats.jsonl'
            config = {'report': str(report), 'resources': {'service': {}}, 'limits': {
                'startup_seconds': 1, 'baseline_seconds': 1, 'shutdown_seconds': 1,
                'maintenance_seconds': 0, 'overall_seconds': 10},
                'java': '/usr/bin/java', 'jar': 'fixture.jar', 'native_library': 'fixture.so',
                'runtime': 'runtime.yaml', 'service': 'service.yaml', 'selector': 'fixture',
                'stop_file': str(root / 'STOP'), 'minimum_free_bytes': 0}
            config['resources'] = {role: {'java_heap': '32m'} for role in ('service', 'replay')}
            metadata = {'statistics': str(stats), 'service_port': 1, 'backend': 'slatedb'}
            class Budget:
                path = None
                slice = 'fixture.slice'
                def __init__(self, *_): pass
                def open(self): return self
                def describe(self): return {}
                def close(self): pass
            def launch(_config, role, output, _argv):
                if role == 'service':
                    (output / 'service.stdout.log').write_text('index-server fixture on port 1\n')
                else:
                    runner.write_json(output / 'replay.exit.json', {'exit_code': 0})
                    runner.write_json(report, {'status': 'passed', 'result': {'workload': {
                        'dispatch': {'workload_window': {'stop_reason': 'duration_limit'}}}}})
                return role + '.service'
            def command(args, **_):
                if 'kill' in args:
                    runner.write_json(root / 'observations/service.exit.json', {'exit_code': 143})
                    stats.write_text(json.dumps({'statistics': {'complete': True}}) + '\n')
                    runner.write_json(stats.with_name(stats.name + '.closed.json'), {'complete': False})
                return ''
            status = {'ControlGroup': '', 'SubState': 'exited'}
            with patch.object(runner, 'validate', return_value=metadata), \
                 patch.object(runner, 'verify_fresh_storage'), \
                 patch.object(runner, 'ServiceBudget', Budget), \
                 patch.object(runner, 'launch', side_effect=launch), \
                 patch.object(runner, 'command', side_effect=command), \
                 patch.object(runner, 'unit_status', return_value=status), \
                 patch.object(runner, 'inventory') as inventory:
                with self.assertRaisesRegex(RuntimeError, 'Incomplete final'):
                    runner.run(config)
                inventory.assert_not_called()
            outcome = json.loads((root / 'observations/outcome.json').read_text())
            self.assertEqual('failed', outcome['status'])
            self.assertTrue((root / 'observations/resource-summary.json').exists())


if __name__ == '__main__':
    unittest.main()
