import gzip
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from replay_fixture import write_replay

SCRIPTS = Path(__file__).resolve().parents[3] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
from observe_index import (Observer, client_intervals, histogram_interval, require_measurements,
                           require_separate_cores, service_intervals)

spec = importlib.util.spec_from_file_location('run_index_experiment', SCRIPTS / 'run-index-experiment.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def measurements():
    stats = [{'sequence': i, 'event': event, 'time_millis': i * 10000,
              'monotonic_nanos': i * 10**10, 'capture_seconds': .001,
              'service': {}, 'statistics': {'complete': True}}
             for i, event in enumerate(('initial', 'sample', 'pre_close'))]
    events = []
    def add(event, phase='between_phases'):
        i = len(events)
        row = {'sequence': i, 'event': event, 'phase': phase,
               'monotonic_nanos': i * 10**9, 'at_utc': f'1970-01-01T00:00:{i:02d}Z'}
        if phase != 'between_phases':
            client = dict.fromkeys(('completed_operations', 'completed_rpcs',
                                    'completed_transactions', 'failed_operations',
                                    'timed_out_operations'), 0)
            for kind in ('write_latency', 'search_latency', 'transaction_latency'):
                client[kind] = {'count': 0, 'sparse_buckets': []}
            if phase == 'workload':
                client['workload_window'] = {'started_at_utc': '1970-01-01T00:00:05Z',
                    'cutoff_at_utc': '1970-01-01T00:00:07Z'}
            row['client'] = client
        events.append(row)
    add('replay_start')
    for phase in ('baseline', 'workload'):
        for event in ('phase_start', 'sample', 'admission_stopped', 'phase_end'):
            add(event, phase)
    add('sample')
    add('replay_complete')
    return stats, events


class IndexObservationTest(unittest.TestCase):
    def test_launch_stops_before_child_when_environment_loading_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            for i, source in enumerate(('return 23\n', 'false\nexport AFTER_FAILURE=yes\n',
                                        '/missing-sibench-credential-tool\nexport AFTER_FAILURE=yes\n')):
                with self.subTest(source=source):
                    root = Path(directory) / str(i)
                    root.mkdir()
                    environment = root / 'environment with spaces.sh'
                    marker = root / 'child-started'
                    config = {'environment_script': str(environment), 'repository': str(root),
                              'service_slice': 'fixture.slice',
                              'limits': {'shutdown_seconds': 5, 'overall_seconds': 120}, 'resources': {'service': {
                                  'cpus': '0', 'cpu_quota': '100%', 'memory_max': '128M'}}}
                    environment.write_text(source)
                    with patch.object(runner, 'command') as command:
                        runner.launch(config, 'service', root,
                                      [sys.executable, '-c',
                                       'from pathlib import Path; Path(__import__("sys").argv[1]).touch()',
                                       str(marker)], 'fixture.service')
                    args = command.call_args.args[0]
                    self.assertIn('--property=RuntimeMaxSec=120', args)
                    self.assertIn('--slice=fixture.slice', args)
                    result = subprocess.run(args[args.index('/bin/bash'):],
                                            env={'PATH': '/usr/bin:/bin', 'HOME': directory},
                                            capture_output=True, timeout=10)
                    self.assertNotEqual(0, result.returncode)
                    self.assertFalse(marker.exists(), 'Environment failure started the child')
                    self.assertFalse((root / 'service.exit.json').exists())

    def test_environment_command_preserves_arguments_and_loaded_values(self):
        with tempfile.TemporaryDirectory() as directory:
            environment = Path(directory) / "environment ' with spaces.sh"
            environment.write_text('echo "loaded fixture environment"\nexport SIBENCH_FIXTURE_VALUE=loaded\n')
            argument = 'literal $(exit 17) $HOME ; value'
            args = runner.environment_command({'environment_script': str(environment)},
                      [sys.executable, '-c',
                       'import os,sys,json; print(json.dumps([os.environ["SIBENCH_FIXTURE_VALUE"],sys.argv[1]]))',
                       argument])
            result = subprocess.run(args, env={'PATH': '/usr/bin:/bin'},
                                    capture_output=True, text=True, check=True, timeout=10)
            self.assertEqual(['loaded', argument], json.loads(result.stdout))
            self.assertEqual('loaded fixture environment\n', result.stderr)

    def test_environment_probe_rejects_missing_credentials_or_tools_without_exposing_values(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = Path(directory) / 'runtime.yaml'
            runtime.write_text(json.dumps({'object_storage': {'aws': {
                'access_key_env': 'FIXTURE_KEY', 'secret_key_env': 'FIXTURE_SECRET'}}}))
            with patch.dict(os.environ, {}, clear=True), patch.object(runner, 'command') as command:
                with self.assertRaisesRegex(ValueError, 'FIXTURE_KEY'):
                    runner.environment_probe(runtime, '/java')
                command.assert_not_called()
            with patch.dict(os.environ, {'FIXTURE_KEY': 'private-key', 'FIXTURE_SECRET': 'private-secret'},
                            clear=True), patch.object(runner.shutil, 'which', return_value=None):
                with self.assertRaisesRegex(ValueError, 'AWS CLI'):
                    runner.environment_probe(runtime, '/java')
            with patch.dict(os.environ, {'FIXTURE_KEY': 'private-key', 'FIXTURE_SECRET': 'private-secret'},
                            clear=True), patch.object(runner.shutil, 'which', return_value='/tools/aws'), \
                 patch.object(runner, 'command', return_value='version') as command:
                report = runner.environment_probe(runtime, '/java')
                self.assertEqual('environment_preflight_passed', report['status'])
                self.assertNotIn('private-', json.dumps(report) + str(command.call_args_list))
                self.assertEqual([['/tools/aws', '--version'], ['/java', '-version']],
                                 [c.args[0] for c in command.call_args_list])

    def test_failed_environment_check_prevents_cloud_calls_and_helper_changes(self):
        with patch.object(runner, 'validate', return_value={}), \
             patch.object(runner, 'check_environment', side_effect=RuntimeError('environment failure')), \
             patch.object(runner, 'verify_fresh_storage') as storage, \
             patch.object(runner, 'ServiceBudget') as budget:
            with self.assertRaisesRegex(RuntimeError, 'environment failure'):
                runner.run({})
            storage.assert_not_called()
            budget.assert_not_called()

    def test_environment_check_timeout_stops_its_unit(self):
        config = {'runtime': '/runtime.yaml', 'java': '/java',
                  'repository': '/repository', 'environment_script': '/environment.sh'}
        with patch.object(runner, 'command', side_effect=[subprocess.TimeoutExpired('probe', 55), '']) as command:
            with self.assertRaises(subprocess.TimeoutExpired):
                runner.check_environment(config)
        start, stop = [c.args[0] for c in command.call_args_list]
        unit = next(a.split('=', 1)[1] for a in start if a.startswith('--unit='))
        self.assertIn('--property=RuntimeMaxSec=45', start)
        self.assertEqual(['systemctl', '--user', 'stop', unit], stop)

    def test_preflight_rejects_unknown_settings_and_preserves_stop_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runtime = root / 'runtime.yaml'
            runtime_config = {'target': {'service': {'endpoint': '127.0.0.1:50551'}},
                'replay': {'workload_limit': {
                'duration_seconds': 1800, 'drain_timeout_seconds': 600}},
                'object_storage': {'aws': {'region': 'fixture', 'endpoint': 'https://s3.fixture'}}}
            runtime.write_text(json.dumps(runtime_config))
            service = root / 'service.yaml'
            service.write_text(json.dumps({'service': {'backend': 'slatedb', 'wal': True,
                'storage': 's3://fixture/run/', 'port': 50551},
                'execution': {'statistics': str(root / 'stats.jsonl')}}))
            config = {'repository': directory, 'runtime': str(runtime), 'service': str(service),
                      'jar': str(runtime), 'native_library': str(runtime),
                      'environment_script': str(runtime), 'region': 'fixture',
                      'storage': 's3://fixture/run/', 'report': str(root / 'report.json'),
                      'stop_file': str(root / 'STOP'), 'lock_file': str(root / 'lock'),
                      'limits': {'startup_seconds': 1,
                          'baseline_seconds': 1, 'shutdown_seconds': 1, 'overall_seconds': 10,
                          'maintenance_seconds': 0},
                      'resources': {'service': {'cpus': '0'}, 'replay': {'cpus': '1'}}}
            with patch.object(runner, 'topology', return_value={0: (0, 0), 1: (0, 1)}), \
                 patch.object(runner, 'command', side_effect=['fixture-commit', '']):
                metadata = runner.validate(config)
                self.assertEqual('slatedb', metadata['backend'])
                self.assertEqual('https://s3.fixture', metadata['s3_endpoint'])
            with self.assertRaisesRegex(ValueError, 'approved_budget_usd'):
                runner.validate(dict(config, approved_budget_usd=5))
            with patch.object(runner, 'topology', return_value={0: (0, 0), 1: (0, 1)}):
                with self.assertRaisesRegex(ValueError, 'relive'):
                    runner.validate(dict(config, relive={}))
                relive_service = root / 'relive.yaml'
                relive_service.write_text(json.dumps({'service': {'backend': 'relive', 'port': 50551}}))
                with self.assertRaisesRegex(ValueError, 'Inventory endpoint'):
                    runner.validate(dict(config, service=str(relive_service), relive={}))
            for endpoint in ('127.0.0.1:50552', '192.0.2.1:50551'):
                with self.subTest(endpoint=endpoint):
                    runtime_config['target']['service']['endpoint'] = endpoint
                    runtime.write_text(json.dumps(runtime_config))
                    with self.assertRaisesRegex(ValueError, 'endpoint'):
                        runner.validate(config)
            Path(config['stop_file']).touch()
            with self.assertRaisesRegex(ValueError, 'STOP'):
                runner.validate(config)

    def test_smt_overlap_is_rejected_without_reducing_the_requested_vcpu_count(self):
        topology = {cpu: (0, cpu % 4) for cpu in range(8)}
        with self.assertRaisesRegex(ValueError, 'SMT'):
            require_separate_cores('0-5', '6-7', topology)
        require_separate_cores('0,1,2,4,5,6', '3,7', topology)

    def test_replay_waits_are_attributed_to_the_completion_interval(self):
        def sample(n):
            client = dict.fromkeys(('completed_operations', 'completed_rpcs', 'completed_transactions',
                                    'failed_operations', 'timed_out_operations'), 0)
            client['backpressure_seconds'] = n / 2
            client['dependency_wait_seconds'] = n / 4
            for name in ('write_latency', 'search_latency', 'transaction_latency',
                         'search_latency_including_replay_waits'):
                bound = 1000 if name.endswith('waits') else 100
                client[name] = {'count': n, 'sparse_buckets': [[bound, n]]}
            return {'phase': 'workload', 'client': client, 'at_utc': 't', 'monotonic_nanos': n * 10**9}
        first, last = sample(1), sample(2)
        interval, = client_intervals([first, last])
        self.assertEqual(.5, interval['backpressure_seconds'])
        self.assertEqual(.25, interval['dependency_wait_seconds'])
        self.assertEqual(.001, interval['search_latency_including_replay_waits']['p99_ms'])
        last['client']['backpressure_seconds'] = 0
        with self.assertRaises(ValueError):
            list(client_intervals([first, last]))

    def test_storage_checks_and_all_inventory_pages_use_the_runtime_endpoint(self):
        config = {'storage': 's3://fixture/tests/run/', 'region': 'fixture'}
        endpoint = 'https://s3.fixture'
        pages = [{}, {}, {}, {'NextContinuationToken': 'second'}, {'Contents': [{'Size': 42}]}]
        with patch.dict(os.environ, {'AWS_ENDPOINT_URL_S3': 'https://wrong.fixture'}), \
             patch.object(runner, 'command', side_effect=[json.dumps(p) for p in pages]) as calls:
            runner.verify_fresh_storage(config, endpoint)
            self.assertEqual(42, runner.inventory(config, endpoint)['s3_current_logical_bytes'])
        self.assertEqual(5, calls.call_count)
        for call in calls.call_args_list:
            args = call.args[0]
            self.assertEqual(endpoint, args[args.index('--endpoint-url') + 1])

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

    def test_measurements_reject_sequence_gaps_and_missing_phase_boundaries(self):
        for stream in ('service', 'replay'):
            with self.subTest(gap=stream):
                stats, events = measurements()
                (stats if stream == 'service' else events).pop(1 if stream == 'service' else 2)
                with self.assertRaisesRegex(ValueError, stream + ' sequence'):
                    require_measurements(stats, {'complete': True}, events)
        for stream, rows in zip(('service', 'replay'), measurements()):
            for i, row in enumerate(rows):
                if row['event'] == 'sample':
                    continue
                with self.subTest(stream=stream, phase=row.get('phase'), event=row['event']):
                    stats, events = measurements()
                    damaged = stats if stream == 'service' else events
                    damaged.pop(i)
                    for index, entry in enumerate(damaged):
                        entry['sequence'] = index
                    with self.assertRaisesRegex(ValueError, stream):
                        require_measurements(stats, {'complete': True}, events)

    def test_observed_run_publication_and_shutdown_guard(self):
        cases = {'passed': None, 'incomplete_close': 'Incomplete final',
                 'unresolved_shutdown': 'Unresolved shutdown', 'missing_exit': 'without exit evidence',
                 'sigterm': 'SIGTERM', 'log_failure': 'log unavailable',
                 'shared_oom': 'OOM', 'shutdown_oom': 'OOM', 'final_oom': 'OOM', 'exit_oom': 'OOM',
                 'bad_service_exit': 'service exit code', 'missing_pre_close': 'service',
                 'only_complete': 'replay', 'empty_manifest': 'manifest',
                 'empty_baseline': 'baseline', 'wrong_baseline': 'baseline',
                 'wrong_window': 'workload limit', 'wrong_version': 'coverage',
                 'wrong_count': 'coverage', 'wrong_rate': 'throughput',
                 'wrong_run': 'observation', 'early_eof': 'timed workload',
                 'changed_at_shutdown': 'changed before publication', 'wrong_jar': 'build',
                 'incomplete_identity': 'comparison identity'}
        for status, failure in cases.items():
            with self.subTest(status=status), tempfile.TemporaryDirectory() as directory:
                self.check_observed_run(Path(directory).resolve(), status, failure)

    def test_observed_relive_requires_maintenance_drain_and_collection(self):
        cases = {'passed': None, 'failed_audit': 'collection audit failed',
                 'missing_audit': 'Missing collection audit',
                 'lost_maintenance': 'maintenance unit stopped without exit evidence'}
        for status, failure in cases.items():
            with self.subTest(status=status), tempfile.TemporaryDirectory() as directory:
                self.check_observed_run(Path(directory).resolve(), status, failure, relive=True)

    def check_observed_run(self, root, expected, failure, *, relive=False):
        report = root / 'report.json'
        stats = root / 'service.stats.jsonl'
        config = {'report': str(report), 'repository': str(root), 'resources': {'service': {}}, 'limits': {
            'startup_seconds': 1, 'baseline_seconds': 1, 'shutdown_seconds': 1,
            'maintenance_seconds': 0, 'overall_seconds': 10},
            'java': '/usr/bin/java', 'jar': 'fixture.jar', 'native_library': 'fixture.so',
            'runtime': 'runtime.yaml', 'service': 'service.yaml', 'selector': 'fixture',
            'stop_file': str(root / 'STOP'), 'lock_file': str(root / 'lock'), 'minimum_free_bytes': 0}
        config['resources'] = {role: {'java_heap': '32m'} for role in ('service', 'replay')}
        metadata = {'statistics': str(stats), 'service_port': 1, 'backend': 'slatedb',
                    's3_endpoint': 'https://s3.fixture',
                    'workload_limit': {'duration_seconds': 1800, 'drain_timeout_seconds': 600},
                    'files_sha256': {str(root / 'fixture.jar'): 'c'*64}}
        if relive:
            del config['native_library']
            config['relive'] = {'lambda_worker': {'function': 'fixture:1'}}
            metadata.update(backend='relive', relive={'database': str(root / 'fresh')})
        if expected == 'wrong_jar':
            metadata['files_sha256'][str(root / 'fixture.jar')] = 'd'*64
        samples, events = measurements()
        if expected == 'missing_pre_close':
            samples.pop()
        if expected == 'only_complete':
            events = [dict(events[-1], sequence=0)]
        def counters(oom=False):
            return {'memory.events': {'value': f'oom 0\noom_kill {int(oom)}\n'}}
        restored, launched, handlers = [], [], {}
        def install(sig, handler):
            previous = handlers.get(sig, signal.SIG_DFL)
            handlers[sig] = handler
            return previous
        original_open = Path.open
        class BrokenLog(io.StringIO):
            def write(self, line):
                if json.loads(line).get('phase') == 'shutdown':
                    raise OSError('log unavailable')
                return super().write(line)
        def open_file(path, *args, **kwargs):
            if expected == 'log_failure' and path.name == 'supervisor.jsonl':
                return BrokenLog()
            return original_open(path, *args, **kwargs)
        class Budget:
            path = root / 'budget'
            slice = 'fixture.slice'
            def __init__(self, *_): pass
            def open(self):
                self.path.mkdir()
                (self.path / 'cpu.stat').write_text('usage_usec 0\n')
                (self.path / 'memory.current').write_text('1024\n')
                (self.path / 'memory.events').write_text('oom 0\noom_kill 0\n')
            def describe(self): return {}
            def close(self): restored.append(True)
        def launch(_config, role, output, argv, unit):
            launched.append(role)
            pending = json.loads(runner.pending_run(config).read_text())
            self.assertEqual(unit, pending['units'][role])
            if role == 'service':
                (output / 'service.stdout.log').write_text('index-server fixture on port 1\n')
                if expected == 'shared_oom':
                    (Budget.path / 'memory.events').write_text('oom 1\noom_kill 0\n')
            elif role == 'maintenance':
                self.assertTrue((root / 'fresh').is_dir())
                self.assertEqual([sys.executable, runner.relive_experiment.__file__, str(output)], argv)
            else:
                if expected == 'sigterm':
                    handlers[signal.SIGTERM](signal.SIGTERM, None)
                    return
                if expected == 'missing_exit':
                    return
                runner.write_json(output / 'replay.exit.json', {'exit_code': 0, 'cgroup': counters()})
                index = argv.index('replay-service')
                raw_report = Path(argv[index + 3])
                observation_id = argv[index + 4]
                write_replay(raw_report, 21,
                             observation_id='other' if expected == 'wrong_run' else observation_id,
                             duration=900 if expected == 'wrong_window' else 1800,
                             reason='input_exhausted' if expected == 'early_eof' else 'duration_limit')
                raw_report.with_suffix('.json.events.jsonl').write_text(
                    ''.join(json.dumps(row) + '\n' for row in events))
                saved = json.loads(raw_report.read_text())
                workload = saved['result']['workload']
                if relive:
                    saved['result']['service']['name'] = 'relive'
                    for key, suffix in (('baseline_sha256', '.baseline.json'),
                                        ('index_manifest_sha256', '.index-manifest.json')):
                        path = raw_report.with_name(raw_report.name + suffix)
                        data = json.loads(path.read_text())
                        if key == 'baseline_sha256':
                            data['service'] = saved['result']['service']
                        else:
                            data['backend'] = 'relive'
                        path.write_text(json.dumps(data))
                        saved[key] = hashlib.sha256(path.read_bytes()).hexdigest()
                if expected == 'incomplete_identity':
                    path = raw_report.with_suffix('.json.index-manifest.json')
                    manifest = json.loads(path.read_text())
                    del manifest['workload_trace_sha256']
                    path.write_text(json.dumps(manifest))
                    saved['index_manifest_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
                if expected == 'empty_manifest':
                    raw_report.with_suffix('.json.index-manifest.json').write_text('{}')
                if expected in ('empty_baseline', 'wrong_baseline'):
                    baseline = raw_report.with_suffix('.json.baseline.json')
                    baseline.write_text('{}')
                    if expected == 'wrong_baseline':
                        saved['baseline_sha256'] = hashlib.sha256(baseline.read_bytes()).hexdigest()
                if expected == 'wrong_version':
                    workload['dispatch']['last_resolved_version'] += 1
                if expected == 'wrong_count':
                    workload['operations'] += 1
                if expected == 'wrong_rate':
                    workload['operations_per_second'] *= 2
                raw_report.write_text(json.dumps(saved))
        signals, stops = [], []
        def command(args, **_):
            if 'kill' in args:
                signals.append(args)
                if expected == 'unresolved_shutdown':
                    return ''
                if 'sibench-replay-' in args[-1]:
                    runner.write_json(root / 'observations/replay.exit.json',
                                      {'exit_code': 143, 'cgroup': counters()})
                    return ''
                if expected == 'changed_at_shutdown':
                    (root / 'observations/replay/report.json.index-manifest.json').write_text('{}')
                if expected == 'shutdown_oom':
                    (Budget.path / 'memory.events').write_text('oom 1\noom_kill 0\n')
                runner.write_json(root / 'observations/service.exit.json',
                                  {'exit_code': 137 if expected == 'bad_service_exit' else 143,
                                   'cgroup': counters(expected == 'exit_oom')})
                stats.write_text(''.join(json.dumps(row) + '\n' for row in samples))
                runner.write_json(stats.with_name(stats.name + '.closed.json'),
                                  {'complete': expected != 'incomplete_close'})
                if relive:
                    output = root / 'observations'
                    self.assertTrue((output / 'maintenance.drained').exists())
                    if expected != 'missing_audit':
                        runner.write_json(output / 'collection.json', {'generation': 1})
                    if expected != 'lost_maintenance':
                        runner.write_json(output / 'maintenance.exit.json',
                                          {'exit_code': int(expected == 'failed_audit'), 'cgroup': counters()})
            if 'stop' in args:
                stops.append(args)
            return ''
        def status(unit):
            role = unit.split('-')[1]
            output = root / 'observations'
            if role == 'maintenance' and (output / 'maintenance.finish').exists():
                (output / 'maintenance.drained').touch()
            if ((role == 'replay' and expected == 'missing_exit') or
                    (role == 'maintenance' and expected == 'lost_maintenance'
                     and (output / 'service.exit.json').exists())):
                return {'ControlGroup': '', 'ActiveState': 'failed', 'SubState': 'failed',
                        'MainPID': '0', 'Result': 'exit-code'}
            exited = (root / 'observations' / (role + '.exit.json')).exists()
            return {'ControlGroup': '', 'ActiveState': 'active', 'Result': 'success',
                    'SubState': 'exited' if exited else 'running', 'MainPID': '0' if exited else '1'}
        with patch.object(runner, 'validate', return_value=metadata), \
             patch.object(runner.socket, 'socket') as probe, \
             patch.object(runner.signal, 'signal', side_effect=install), \
             patch.object(Path, 'open', open_file), \
             patch.object(runner, 'cgroup_sample', return_value=counters(expected == 'final_oom')), \
             patch.object(runner, 'check_environment', return_value={'status': 'environment_preflight_passed'}), \
             patch.object(runner, 'verify_fresh_storage'), \
             patch.object(runner.relive_experiment, 'verify_table') as table, \
             patch.object(runner.relive_experiment, 'verify_worker') as worker, \
             patch.object(runner, 'ServiceBudget', Budget), \
             patch.object(runner, 'launch', side_effect=launch), \
             patch.object(runner, 'command', side_effect=command), \
             patch.object(runner, 'unit_status', side_effect=status), \
             patch.object(runner, 'cloudwatch', return_value={}), \
             patch.object(runner, 'inventory', return_value={}) as inventory:
            probe.return_value.__enter__.return_value.connect_ex.return_value = 1
            if expected == 'passed':
                runner.run(config)
                inventory.assert_called_once()
            else:
                with self.assertRaisesRegex(RuntimeError, failure):
                    runner.run(config)
                if expected == 'changed_at_shutdown':
                    inventory.assert_called_once()
                else:
                    inventory.assert_not_called()
            if relive:
                table.assert_called_once_with(config, metadata['relive'], runner.aws_json)
                worker.assert_called_once_with(config, runner.aws_json)
                self.assertEqual(['service', 'maintenance', 'replay'], launched)
                self.assertEqual(['service'], [args[-1].split('-')[1] for args in signals])
        self.assertEqual([True], restored)
        if expected == 'sigterm':
            self.assertEqual(signal.SIG_DFL, handlers[signal.SIGTERM])
        outcome = json.loads((root / 'observations/outcome.json').read_text())
        self.assertIn('--kill-who=main', signals[0])
        self.assertEqual(expected == 'passed', report.exists())
        self.assertEqual('passed' if expected == 'passed' else 'failed', outcome['status'])
        if expected == 'passed':
            self.assertEqual(hashlib.sha256(report.read_bytes()).hexdigest(), outcome['report_sha256'])
            manifest = json.loads(report.with_suffix('.json.index-manifest.json').read_text())
            self.assertEqual(manifest['observation_id'], outcome['observation_id'])
        self.assertTrue((root / 'observations/resource-summary.json').exists())
        if expected == 'sigterm':
            self.assertEqual(['replay', 'service'], [args[-1].split('-')[1] for args in signals])
        elif expected == 'shared_oom':
            self.assertEqual(['service'], launched)
        elif expected != 'missing_exit':
            self.assertTrue((root / 'observations/replay/report.json').exists())
        unresolved = {'unresolved_shutdown': 'service', 'missing_exit': 'replay',
                      'lost_maintenance': 'maintenance'}
        if expected in unresolved:
            self.assertIn('--no-block', stops[0])
            pending = json.loads(runner.pending_run(config).read_text())
            self.assertEqual(stops[0][-1], pending['units'][unresolved[expected]])
            with self.assertRaisesRegex(ValueError, 'shutdown is unresolved'):
                runner.validate(config)
        else:
            self.assertFalse(stops)
            self.assertFalse(runner.pending_run(config).exists())


if __name__ == '__main__':
    unittest.main()
