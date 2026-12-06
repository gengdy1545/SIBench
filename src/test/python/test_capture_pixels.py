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
                      'working_directory': 'results/capture/source', 'poll_seconds': 0.02,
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
                self.assertFalse((directory / 'stages/check-csv').exists())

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
        stages = ['cdc', 'check-csv', 'check-cdc', 'baseline', 'check-baseline', 'trace', 'check-replay',
                  'publish-csv', 'publish-cdc', 'publish-baseline', 'publish-trace']
        for failed in (False, True):
            with self.subTest(publication_failure=failed), self.fixture(
                    initial_rows=1, source_events=1, workload_requests=2, selection='sysbench',
                    cos_uri='s3://test/inputs', cos_trace='s3://test/trace') as (directory, work, fake_bin):
                supervisor = Supervisor(directory)
                counts = dict(transactions=7, changes=2, businessChanges=1, markers=1,
                              emptyTransactions=5, businessTransactions=1)
                artifacts = {
                    supervisor.cdc + '/manifest.json': dict(baseline_rows={'sbtest1': 1}, counts=counts,
                        source_evidence={'workloads': ['oltp_read_write_no_selects']}),
                    supervisor.trace + '/manifest.json': dict(baseline_rows=1, baseline_operations=1, workload_operations=2),
                    supervisor.experiment + '/result.json': dict(status='complete', selected_input=counts)}
                for name, document in artifacts.items():
                    path = work / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(json.dumps(document))
                # Presealed CLI outputs isolate orchestration from Java's artifact validation.
                cli = textwrap.dedent('''\
                    import json, signal, sys, time
                    if sys.argv[1] == 'check-cdc-input':
                        assert len(sys.argv) == 4 and sys.argv[3] == '1', sys.argv
                    if sys.argv[1] == 'publish-input' and sys.argv[-1].endswith('/trace') and ''' + repr(failed) + ''':
                        sys.exit(7)
                    print(json.dumps({'status': 'passed', 'counts': ''' + repr(counts) + '''}))
                ''')
                supervisor.java = [sys.executable, '-c', cli]
                try:
                    with patch('os.sched_setaffinity'):
                        supervisor.run()
                finally:
                    self.assertEqual([], supervisor.halt())
                status_file = directory / 'status.json'
                previous = status_file.read_bytes()
                status = json.loads(previous)
                self.assertEqual('trace_complete_backup_failed' if failed else 'complete', status['status'])
                self.assertEqual({}, status['active'])
                self.assertEqual(set(stages), set(status['completed']))
                self.assertEqual('passed', json.loads((directory / 'trace-acceptance.json').read_text())['status'])
                publication = json.loads((directory / 'publication.json').read_text())
                self.assertEqual(['publish-trace'] if failed else [], publication['failures'])
                self.assertEqual(3 if failed else 4, len(publication['receipts']))
                with self.assertRaises(FileExistsError):
                    Supervisor(directory)
                self.assertEqual(previous, status_file.read_bytes())

    def test_reuse_keeps_validation_and_never_prepares_source_or_baseline(self):
        with self.fixture(reuse_cdc=True, reuse_baseline=True, source_events=1) as (directory, work, fake_bin):
            supervisor = Supervisor(directory)
            calls = []
            def execute(name, arguments):
                calls.append((name, arguments))
                if name == 'check-cdc':
                    raise RuntimeError('invalid retained CDC')
            with patch('os.sched_setaffinity'), patch.object(supervisor, 'execute', side_effect=execute):
                with self.assertRaisesRegex(RuntimeError, 'invalid retained CDC'):
                    supervisor.run()
            self.assertEqual(['check-csv', 'check-cdc'], [name for name, _ in calls])
            self.assertEqual('check-cdc-input', calls[-1][1][0])
            self.assertEqual('1', calls[-1][1][-1])
            self.assertFalse(supervisor.source_started)
        with self.fixture(reuse_baseline=True) as (directory, work, fake_bin):
            with self.assertRaisesRegex(ValueError, 'sealed CDC'):
                Supervisor(directory)

    def test_source_recovery_is_an_explicit_owned_stage(self):
        with self.fixture(recover_source={'working_directory': '/old/work', 'input_directory': '/old/input'}) as (directory, work, fake_bin):
            supervisor = Supervisor(directory)
            calls = []
            def execute(name, arguments):
                calls.append((name, arguments))
                raise RuntimeError('invalid recovery source')
            with patch('os.sched_setaffinity'), patch.object(supervisor, 'execute', side_effect=execute):
                with self.assertRaisesRegex(RuntimeError, 'invalid recovery source'):
                    supervisor.run()
            self.assertEqual([('cdc', ['recover-cdc', supervisor.config, '/old/work', '/old/input'])], calls)


if __name__ == '__main__':
    unittest.main()
