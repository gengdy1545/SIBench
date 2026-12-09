"""Check capture supervision with real, isolated process groups and no benchmark services."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / 'scripts/capture-pixels.py'
Supervisor = runpy.run_path(str(SCRIPT))['Supervisor']

FAKE_JAVA = textwrap.dedent('''\
    import json, os, pathlib, signal, subprocess, sys, time
    name = sys.argv[-1] if sys.argv[-1] in ('publish', 'foreground') else 'cdc'
    mode = os.environ.get('CAPTURE_TEST_MODE', 'wait')
    ready = pathlib.Path(name + '.ready')
    child_code = ''' + repr(textwrap.dedent('''\
        import pathlib, signal, sys, time
        ready = pathlib.Path(sys.argv[1])
        def stop(signum, frame):
            time.sleep(0.05)
            ready.with_suffix('.stopped').touch()
            sys.exit(0)
        signal.signal(signal.SIGTERM, stop if sys.argv[2] == 'graceful' else signal.SIG_IGN)
        ready.touch()
        time.sleep(60)
    ''')) + '''
    child = subprocess.Popen([sys.executable, '-c', child_code, str(ready), mode])
    while not ready.exists():
        time.sleep(0.01)
    record = pathlib.Path(name + '.children.json')
    temporary = record.with_suffix('.tmp')
    temporary.write_text(json.dumps([os.getpid(), child.pid]))
    temporary.replace(record)
    if mode == 'failure':
        sys.exit(7)
    if mode == 'orphan':
        sys.exit(0)
    # A publisher may handle TERM; group cleanup must still stop its descendants.
    if name == 'publish':
        signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(0))
    time.sleep(60)
''')


class CaptureSupervisorTest(unittest.TestCase):
    @contextmanager
    def fixture(self, **overrides):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            work = directory / 'worktree'
            work.mkdir()
            fake_bin = directory / 'bin'
            fake_bin.mkdir()
            java = fake_bin / 'java'
            java.write_text('#!' + sys.executable + '\n' + FAKE_JAVA)
            java.chmod(0o755)
            budget = {'benchmark': 'sysbench', 'controller_heap': '1g', 'cpu_affinity_count': 1,
                      'workload': 'oltp_read_write_no_selects', 'workload_requests': 0,
                      'working_directory': 'results/capture/source', 'poll_seconds': 0.02,
                      'cdc_directory': 'results/capture/sysbench-cdc', 'baseline_directory': 'results/inputs/sysbench-pixels',
                      'experiment_directory': 'results/pixels/sysbench',
                      'minimum_free_disk_bytes': 0, 'maximum_process_rss_bytes': 1 << 40}
            budget.update(overrides)
            (directory / 'budget.json').write_text(json.dumps(budget))
            try:
                yield directory, work, fake_bin
            finally:
                # Clean up test children even when the production supervisor fails the regression.
                for record in work.glob('*.children.json'):
                    leader, _ = json.loads(record.read_text())
                    try:
                        os.killpg(leader, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    @contextmanager
    def pipeline(self, *, existing_csv=False, failed=False, prefix=False, checked_trace=None, **options):
        with self.fixture(initial_rows=1, source_events=1, workload_requests=2, selection='sysbench',
                          cos_uri='s3://test/inputs', cos_trace='s3://test/trace', **options) as (directory, work, _):
            supervisor = Supervisor(directory)
            counts = dict(transactions=7, changes=3, businessChanges=2, markers=1)
            selected = dict(transactions=5, changes=1, businessChanges=1, markers=0) if prefix else counts
            evidence = dict(workloads=[supervisor.workload])
            if supervisor.benchmark == 'sysbench':
                evidence['completed_source_events'] = 1
            artifacts = {
                supervisor.cdc + '/manifest.json': dict(baseline_rows={'sbtest1': 1}, counts=counts,
                    source_evidence=evidence),
                supervisor.trace + '/manifest.json': dict(baseline_rows=1, baseline_operations=1, workload_operations=2),
                supervisor.experiment + '/result.json': dict(status='complete', selected_input=selected)}
            if existing_csv:
                artifacts[supervisor.csv + '/manifest.json'] = {}
            for name, document in artifacts.items():
                path = work / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(document))

            # Process-group behavior is exercised separately with real children. These sealed CLI
            # outputs isolate routing and acceptance from subprocess execution and Java validation.
            def stage(name, arguments):
                if arguments[0] == 'publish-input':
                    destinations = {'publish-csv': 's3://test/inputs/csv', 'publish-cdc': 's3://test/inputs/cdc',
                                    'publish-baseline': 's3://test/inputs/baseline', 'publish-trace': 's3://test/trace'}
                    self.assertEqual(destinations[name], arguments[2])
                if arguments[0] == 'check-cdc-input' and supervisor.benchmark == 'sysbench':
                    self.assertEqual(['check-cdc-input', supervisor.cdc, '1'], arguments)
                if arguments[0] == 'recover-cdc':
                    self.assertEqual(['/old/work', '/old/input'], arguments[2:])
                output = (dict(status='trace_integrity_and_supply_valid',
                               trace_directory=str(work / (checked_trace or supervisor.trace)))
                          if name == 'check-replay' else dict(status='passed', counts=counts))
                path = directory / 'stages' / name
                path.mkdir(parents=True)
                (path / 'stdout.json').write_text(json.dumps(output))
                supervisor.completed[name] = dict(returncode=7 if failed and name == 'publish-trace' else 0,
                                                   stop_reason=None)
            with patch('os.sched_setaffinity'), patch.object(supervisor, 'execute', side_effect=stage), \
                    patch.object(supervisor, 'publication',
                                 side_effect=lambda name, path, uri: stage(name, ['publish-input', supervisor.config, uri, path])):
                yield supervisor, counts, selected

    @contextmanager
    def launch(self, directory, fake_bin, mode):
        # Shorten the real shutdown grace in the test process, without a production test switch.
        runner = ('import runpy,sys; module=runpy.run_path(sys.argv[1]); '
                  'module["Supervisor"].STOP_GRACE_SECONDS=0.2; '
                  'sys.argv=sys.argv[1:]; module["main"]()')
        env = dict(os.environ, PATH=str(fake_bin) + os.pathsep + os.environ['PATH'], CAPTURE_TEST_MODE=mode)
        with (directory / 'supervisor.log').open('w') as log:
            process = subprocess.Popen([sys.executable, '-c', runner, str(SCRIPT), str(directory)], env=env,
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)

    def wait_children(self, work, name='cdc'):
        deadline = time.monotonic() + 5
        record = work / (name + '.children.json')
        while not record.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(record.exists(), list(work.iterdir()))
        return json.loads(record.read_text())

    def assert_stopped(self, children):
        for pid in children:
            stat = Path('/proc') / str(pid) / 'stat'
            if stat.exists():
                self.assertIn(stat.read_text().rsplit(')', 1)[1].split()[0], {'Z', 'X'})

    def test_failure_paths_stop_the_whole_group_before_releasing_ownership(self):
        for mode, trigger, error in [('wait', 'signal', 'stop signal'),
                                     ('failure', None, 'exit 7'),
                                     ('orphan', None, 'live descendants'),
                                     ('graceful', 'signal', 'stop signal')]:
            with self.subTest(mode=mode, trigger=trigger), self.fixture() as (directory, work, fake_bin):
                with self.launch(directory, fake_bin, mode) as process:
                    children = self.wait_children(work)
                    if trigger == 'signal':
                        process.send_signal(signal.SIGTERM)
                    self.assertNotEqual(0, process.wait(timeout=8))
                    status = json.loads((directory / 'status.json').read_text())
                    self.assertEqual('failed', status['status'])
                    self.assertIn(error, status['error'])
                    self.assertEqual([], status['cleanup_errors'])
                    self.assertEqual({}, status['active'])
                    self.assert_stopped(children)
                    result = json.loads((directory / 'stages/cdc/result.json').read_text())
                    self.assertTrue(result['group_stopped'])
                    self.assertEqual(result, status['completed']['cdc'])
                    if mode == 'failure':
                        self.assertEqual(7, result['returncode'])
                    if mode == 'graceful':
                        self.assertTrue((work / 'cdc.stopped').exists(), 'The descendant must get its shutdown grace')

    def test_resource_failure_is_recorded_without_starting_the_next_stage(self):
        with self.fixture(minimum_free_disk_bytes=1 << 60) as (directory, work, fake_bin):
            with self.launch(directory, fake_bin, 'wait') as process:
                self.assertNotEqual(0, process.wait(timeout=8))
                status = json.loads((directory / 'status.json').read_text())
                self.assertIn('free disk', status['error'])
                self.assertEqual('failed', status['status'])
                self.assertEqual({}, status['active'])
                self.assertFalse((directory / 'capture-acceptance.json').exists())
                self.assertFalse((directory / 'stages/baseline').exists())

    def test_cleanup_runs_even_when_the_failure_report_cannot_be_written(self):
        with self.fixture() as (directory, work, fake_bin), patch.object(Supervisor, 'STOP_GRACE_SECONDS', 0.2), \
                patch.object(os, 'sched_setaffinity'):
            supervisor = Supervisor(directory)
            supervisor.java = [str(fake_bin / 'java')]
            (directory / 'failure.txt').mkdir()
            with patch.dict(os.environ, CAPTURE_TEST_MODE='failure'), self.assertRaisesRegex(RuntimeError, 'exit 7'):
                supervisor.run()
            self.assert_stopped(self.wait_children(work))
            status = json.loads((directory / 'status.json').read_text())
            self.assertEqual('failed', status['status'])
            self.assertTrue(any(error.startswith('failure.txt:') for error in status['cleanup_errors']))

    def test_publication_failure_cleans_only_its_group(self):
        with self.fixture() as (directory, work, fake_bin), patch.object(Supervisor, 'STOP_GRACE_SECONDS', 0.2):
            supervisor = Supervisor(directory)
            supervisor.java = [str(fake_bin / 'java')]
            try:
                with patch.dict(os.environ, CAPTURE_TEST_MODE='failure'):
                    supervisor.start('publish-csv', ['publish'])
                publisher = self.wait_children(work, 'publish')
                supervisor.start('cdc', ['foreground'])
                foreground = self.wait_children(work, 'foreground')
                supervisor.wait('publish-csv')
                result = supervisor.completed['publish-csv']
                self.assertEqual(7, result['returncode'])
                self.assertEqual('Stage exited with live descendants', result['stop_reason'])
                self.assertTrue(result['group_stopped'])
                self.assert_stopped(publisher)
                self.assertIsNone(supervisor.active['cdc']['process'].poll())
                self.assertEqual({foreground[0]}, {job['process'].pid for job in supervisor.active.values()})
            finally:
                self.assertEqual([], supervisor.halt())
            self.assert_stopped(foreground)

    def test_elapsed_time_does_not_stop_a_live_stage_but_resource_and_signal_guards_still_do(self):
        with self.fixture() as (directory, work, fake_bin), patch.object(Supervisor, 'STOP_GRACE_SECONDS', 0.2):
            supervisor = Supervisor(directory)
            supervisor.java = [str(fake_bin / 'java')]
            try:
                supervisor.start('cdc', ['foreground'])
                children = self.wait_children(work, 'foreground')
                # Advancing the controller clock by a year must not cancel healthy finite work.
                future = time.monotonic() + 365 * 86400
                with patch('time.monotonic', return_value=future):
                    supervisor.tick()
                self.assertIsNone(supervisor.active['cdc']['process'].poll())
                supervisor.budget['maximum_process_rss_bytes'] = 1
                with self.assertRaisesRegex(RuntimeError, 'RSS exceeds'):
                    supervisor.tick()
                supervisor.budget['maximum_process_rss_bytes'] = 1 << 40
                supervisor.stop_signal(signal.SIGTERM, None)
                with self.assertRaisesRegex(RuntimeError, 'stop signal'):
                    supervisor.tick()
            finally:
                self.assertEqual([], supervisor.halt())
            self.assert_stopped(children)

    def test_detached_postgres_uses_its_runtime_and_existing_sources_are_not_adopted(self):
        with self.fixture() as (directory, work, fake_bin):
            supervisor = Supervisor(directory)
            supervisor.data.mkdir(parents=True)
            # A detached test process exposes the same executable/data identity as PostgreSQL.
            postgres = fake_bin / 'postgres'
            shutil.copyfile(Path(sys.executable).resolve(), postgres)
            postgres.chmod(0o755)
            control = fake_bin / 'pg_ctl'
            control.write_text('#!' + sys.executable + '\n' + textwrap.dedent('''\
                import json, os, pathlib, signal, sys
                data = pathlib.Path(sys.argv[sys.argv.index('-D') + 1])
                (data / 'stop-command.json').write_text(json.dumps(sys.argv))
                os.kill(int((data / 'postmaster.pid').read_text()), signal.SIGTERM)
            '''))
            control.chmod(0o755)
            command = [str(postgres), '-c', 'import os,pathlib,sys,time; '
                       'pathlib.Path(sys.argv[1], "postmaster.pid").write_text(str(os.getpid())); time.sleep(60)',
                       str(supervisor.data)]
            process = subprocess.Popen(command, start_new_session=True)
            try:
                deadline = time.monotonic() + 5
                while supervisor.postgres_pid() is None and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertEqual(process.pid, supervisor.postgres_pid())
                with self.assertRaisesRegex(RuntimeError, 'refusing to adopt'):
                    supervisor.start('cdc', [])
                self.assertEqual([], supervisor.halt())
                self.assertIsNone(process.poll(), 'An existing database is not owned by this supervisor')
                supervisor.source_started = True
                self.assertEqual([], supervisor.halt())
                self.assertEqual(-signal.SIGTERM, process.wait(timeout=5))
                invocation = json.loads((supervisor.data / 'stop-command.json').read_text())
                self.assertEqual(str(control), invocation[0])
            finally:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)

    def test_cleanup_failure_is_reported_without_replacing_the_original_failure(self):
        with self.fixture() as (directory, work, fake_bin):
            supervisor = Supervisor(directory)
            with patch('os.sched_setaffinity'), \
                    patch.object(supervisor, 'execute', side_effect=RuntimeError('source failure')), \
                    patch.object(supervisor, 'stop_jobs', side_effect=OSError('cleanup failure')):
                with self.assertRaisesRegex(RuntimeError, 'source failure'):
                    supervisor.run()
            status = json.loads((directory / 'status.json').read_text())
            self.assertEqual('source failure', status['error'])
            self.assertEqual(['cleanup failure'], status['cleanup_errors'])
            self.assertIn('source failure', (directory / 'failure.txt').read_text())

    def test_pipeline_records_publication_outcome_and_preserves_existing_evidence(self):
        cases = [
            ('fresh sysbench', {}, False, False, False),
            ('failed publication', {}, False, True, False),
            ('recovered sysbench', {'recover_source': {'working_directory': '/old/work', 'input_directory': '/old/input'}}, False, False, False),
            ('fresh hybench TP', {'benchmark': 'hybench', 'workload': 'tp', 'csv_directory': 'results/capture/hybench-csv'}, False, False, False),
            ('retained hybench CSV for XP', {'benchmark': 'hybench', 'workload': 'xp', 'csv_directory': 'results/capture/hybench-csv'}, True, False, False),
            ('reused CDC', {'reuse_cdc': True}, True, False, False),
            ('reused baseline', {'reuse_cdc': True, 'reuse_baseline': True}, True, False, False),
            # A sealed baseline fronts a newly captured CDC input, and the operation target stops
            # admission early, so Pixels applies a prefix of that input rather than all of it.
            ('reused baseline over a fresh CDC prefix', {'benchmark': 'hybench', 'workload': 'tp',
             'csv_directory': 'results/capture/hybench-csv', 'reuse_baseline': True}, True, False, True),
        ]
        for name, options, existing_csv, failed, prefix in cases:
            with self.subTest(case=name), self.pipeline(
                    existing_csv=existing_csv, failed=failed, prefix=prefix, **options) as (supervisor, counts, selected):
                directory = supervisor.directory
                hybench = supervisor.benchmark == 'hybench'
                supervisor.run()
                status_file = directory / 'status.json'
                previous = status_file.read_bytes()
                status = json.loads(previous)
                self.assertEqual('trace_complete_backup_failed' if failed else 'complete', status['status'])
                self.assertEqual({}, status['active'])
                stages = {'trace', 'check-replay', 'publish-csv', 'publish-cdc', 'publish-baseline', 'publish-trace'}
                stages.add('check-baseline' if supervisor.reuse_baseline else 'baseline')
                if supervisor.reuse_cdc:
                    stages.update(('check-csv', 'check-cdc'))
                else:
                    stages.add('cdc')
                    if hybench:
                        stages.add('check-csv' if existing_csv else 'csv')
                self.assertEqual(set(stages), set(status['completed']))
                capture = json.loads((directory / 'capture-acceptance.json').read_text())
                self.assertEqual('check-cdc' if supervisor.reuse_cdc else 'cdc', capture['validation_stage'])
                self.assertEqual(counts, capture['counts'])
                acceptance = json.loads((directory / 'trace-acceptance.json').read_text())
                self.assertEqual('passed', acceptance['status'])
                self.assertEqual(selected, acceptance['selected_input'])
                self.assertEqual('prefix' in acceptance['scope'], prefix)
                calibration = acceptance['calibration']
                if not hybench:
                    self.assertEqual('unsupported', calibration['status'])
                else:
                    # workload_operations=2 over the exported business changes selected_input reports.
                    self.assertEqual('measured', calibration['status'])
                    self.assertEqual(2000 if prefix else 1000, calibration['operations_per_1000_changes'])
                    self.assertEqual(2, calibration['captured_changes'])
                    self.assertEqual(1 if prefix else 2, calibration['exported_changes'])
                    self.assertEqual(not prefix, calibration['complete_input'])
                publication = json.loads((directory / 'publication.json').read_text())
                self.assertEqual(['publish-trace'] if failed else [], publication['failures'])
                self.assertEqual(3 if failed else 4, len(publication['receipts']))
                with self.assertRaises(FileExistsError):
                    Supervisor(directory)
                self.assertEqual(previous, status_file.read_bytes())

    def test_reuse_keeps_validation_and_never_prepares_source_or_baseline(self):
        for options, rejected, expected in [
                ({'reuse_cdc': True, 'reuse_baseline': True}, 'check-cdc', ['check-csv', 'check-cdc']),
                ({'benchmark': 'hybench', 'csv_directory': 'results/capture/hybench-csv'}, 'check-csv', ['check-csv'])]:
            with self.subTest(rejected=rejected), self.fixture(source_events=1, **options) as (directory, work, fake_bin):
                supervisor = Supervisor(directory)
                csv = work / supervisor.csv / 'manifest.json'
                csv.parent.mkdir(parents=True)
                csv.write_text('{}')
                calls = []
                def execute(name, arguments):
                    calls.append((name, arguments))
                    if name == rejected:
                        raise RuntimeError('invalid retained input')
                with patch('os.sched_setaffinity'), patch.object(supervisor, 'execute', side_effect=execute):
                    with self.assertRaisesRegex(RuntimeError, 'invalid retained input'):
                        supervisor.run()
                self.assertEqual(expected, [name for name, _ in calls])
                if rejected == 'check-cdc':
                    self.assertEqual('1', calls[-1][1][-1])
                self.assertFalse(supervisor.source_started)

    def test_operation_budget_requires_a_nonnegative_integer(self):
        for target in (-1, 1.5, True, '2'):
            with self.subTest(target=target), self.fixture(workload_requests=target) as (directory, _, _):
                with self.assertRaisesRegex(ValueError, 'workload_requests'):
                    Supervisor(directory)

    def test_required_budget_fields_are_named_when_missing(self):
        for field, overrides in [('workload_requests', {}), ('cdc_directory', {}), ('baseline_directory', {}),
                                 ('experiment_directory', {}), ('working_directory', {}),
                                 ('csv_directory', {'benchmark': 'hybench', 'workload': 'tp'})]:
            with self.subTest(field=field), self.fixture(**overrides) as (directory, _, _):
                path = directory / 'budget.json'
                budget = json.loads(path.read_text())
                budget.pop(field, None)
                path.write_text(json.dumps(budget))
                with self.assertRaisesRegex(ValueError, 'missing required field: ' + field):
                    Supervisor(directory)

    def test_resource_limits_are_validated_before_any_process_starts(self):
        cases = [('cpu_affinity_count', 0, 'positive integer'),
                 ('cpu_affinity_count', 1.0, 'positive integer'),
                 ('controller_heap', 8, 'JVM heap'),
                 ('controller_heap', '8g extra', 'JVM heap'),
                 ('controller_heap', '1.5g', 'JVM heap'),
                 ('poll_seconds', 0, 'positive number'),
                 ('poll_seconds', float('nan'), 'positive number'),
                 ('minimum_free_disk_bytes', -1, 'nonnegative integer'),
                 ('maximum_process_rss_bytes', True, 'nonnegative integer'),
                 ('maximum_input_bytes', '1', 'nonnegative integer'),
                 ('space_guards', {'/tmp': -1}, r'space_guards\[/tmp\]')]
        for field, value, error in cases:
            with self.subTest(field=field, value=value), self.fixture(**{field: value}) as (directory, _, _):
                with self.assertRaisesRegex(ValueError, error):
                    Supervisor(directory)
                self.assertFalse((directory / 'started.json').exists())

    def test_controller_affinity_cannot_exceed_the_cpus_this_process_may_use(self):
        allowed = len(os.sched_getaffinity(0))
        with self.fixture(cpu_affinity_count=allowed + 1) as (directory, _, _):
            with self.assertRaisesRegex(ValueError, 'exceeds the {} CPUs'.format(allowed)):
                Supervisor(directory)

    def test_input_size_measurement_failure_stops_the_run(self):
        with self.fixture(maximum_input_bytes=1 << 20) as (directory, work, fake_bin), \
                patch.object(Supervisor, 'STOP_GRACE_SECONDS', 0.2):
            supervisor = Supervisor(directory)
            supervisor.java = [str(fake_bin / 'java')]
            (work / supervisor.cdc).mkdir(parents=True)
            try:
                with patch('subprocess.run', side_effect=FileNotFoundError('du')):
                    with self.assertRaisesRegex(RuntimeError, 'Cannot account for input size'):
                        supervisor.tick()
            finally:
                self.assertEqual([], supervisor.halt())

    def test_newly_prepared_source_must_match_the_independent_run_budget(self):
        cases = [(events, ['oltp_read_write_no_selects'], 'source events differ') for events in (2, 1.0, True)]
        cases += [(1, workloads, 'Source workload differs') for workloads in
                  (['oltp_read_write'], ['oltp_read_write_no_selects', 'oltp_read_write'])]
        for events, workloads, error in cases:
            with self.subTest(events=events, workloads=workloads), self.fixture(initial_rows=1, source_events=events) as (directory, work, fake_bin):
                supervisor = Supervisor(directory)
                manifest = work / supervisor.cdc / 'manifest.json'
                manifest.parent.mkdir(parents=True)
                manifest.write_text(json.dumps(dict(baseline_rows={'sbtest1': 1},
                    counts=dict(transactions=2, changes=2, businessChanges=1, markers=1),
                    source_evidence=dict(workloads=workloads, completed_source_events=1))))
                calls = []
                with patch('os.sched_setaffinity'), patch.object(supervisor, 'execute', side_effect=lambda name, args: calls.append(name)):
                    with self.assertRaisesRegex(RuntimeError, error):
                        supervisor.run()
                self.assertEqual(['cdc'], calls)
                self.assertFalse((directory / 'capture-acceptance.json').exists())

    def test_replay_acceptance_rejects_a_check_of_another_trace(self):
        with self.pipeline(checked_trace='old-trace') as (supervisor, _, _):
            with self.assertRaisesRegex(RuntimeError, 'checked a different Trace'):
                supervisor.run()
            self.assertFalse((supervisor.directory / 'trace-acceptance.json').exists())
            self.assertNotIn('publish-trace', supervisor.completed)


if __name__ == '__main__':
    unittest.main()
