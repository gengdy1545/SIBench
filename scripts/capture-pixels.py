#!/usr/bin/env python3
"""Run a resource-guarded Pixels capture pipeline from budget.json; persist every stage result."""
import argparse
import fcntl
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
import traceback
from typing import NamedTuple


def require(budget, name):
    """A required budget field; a missing key names the file, not a bare KeyError."""
    if name not in budget:
        raise ValueError('budget.json is missing required field: ' + name)
    return budget[name]


def nonnegative(name, value):
    if type(value) is not int or value < 0:
        raise ValueError('{} must be a nonnegative integer'.format(name))
    return value


def positive_integer(name, value):
    if type(value) is not int or value < 1:
        raise ValueError('{} must be a positive integer'.format(name))
    return value


def positive_number(name, value):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError('{} must be a positive number'.format(name))
    return value


HEAP_SIZE = re.compile(r'[1-9][0-9]*[kKmMgGtT]?')


def heap_size(name, value):
    """A JVM maximum heap such as 1g or 512m, exactly as -Xmx accepts it."""
    if not isinstance(value, str) or not HEAP_SIZE.fullmatch(value):
        raise ValueError('{} must be a JVM heap size such as 1g or 512m'.format(name))
    return value


def java_launcher():
    """The JDK on PATH, as every other stage command resolves it."""
    found = shutil.which('java')
    if found is None:
        raise ValueError('No java on PATH; set PATH or install a JDK 17')
    return found


def cgroup_memory():
    """The run's cgroup memory usage, from the v2 or v1 hierarchy that this host mounts."""
    roots = []
    try:
        for hierarchy, controllers, path in (line.split(':', 2) for line in Path('/proc/self/cgroup').read_text().splitlines()):
            if hierarchy == '0' and not controllers:
                roots.append((Path('/sys/fs/cgroup') / path.lstrip('/'), 'memory.current'))
            elif 'memory' in controllers.split(','):
                roots.append((Path('/sys/fs/cgroup/memory') / path.lstrip('/'), 'memory.usage_in_bytes'))
        for directory, name in roots:
            for group in (directory, *directory.parents):
                counter = group / name
                if counter.exists():
                    return int(counter.read_text())
    except (OSError, ValueError):
        pass
    return None


def write(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    os.replace(str(temporary), str(path))


class ProcessInfo(NamedTuple):
    parent: int
    group: int
    state: str
    rss: int
    cpu_ticks: int


def process_table():
    processes = {}
    for directory in Path('/proc').iterdir():
        if not directory.name.isdigit():
            continue
        try:
            fields = (directory / 'stat').read_text().rsplit(')', 1)[1].split()
            rss = int((directory / 'statm').read_text().split()[1]) * os.sysconf('SC_PAGE_SIZE')
            processes[int(directory.name)] = ProcessInfo(
                int(fields[1]), int(fields[2]), fields[0], rss, int(fields[11]) + int(fields[12]))
        except (OSError, ValueError, IndexError):
            pass
    return processes


class Supervisor:
    STOP_GRACE_SECONDS = 60
    KILL_WAIT_SECONDS = 10
    # Documented bounds: input size is sampled at most once per minute, and PostgreSQL stops with
    # its own pg_ctl under a 70-second limit after the controller's shutdown grace.
    INPUT_SAMPLE_SECONDS = 60
    INPUT_MEASURE_TIMEOUT_SECONDS = 15
    POSTGRES_STOP_SECONDS = 60
    POSTGRES_STOP_TIMEOUT_SECONDS = 70
    # Documented default for the controller's polling interval; a budget may override it.
    DEFAULT_POLL_SECONDS = 10

    def __init__(self, directory):
        self.directory = directory.resolve()
        if any((self.directory / name).exists() for name in ('started.json', 'status.json', 'failure.txt')):
            raise FileExistsError('Supervisor evidence already exists; use a fresh run directory')
        self.budget = json.loads((self.directory / 'budget.json').read_text())
        self.root = Path(self.budget.get('worktree', str(self.directory / 'worktree'))).resolve()
        self.benchmark = require(self.budget, 'benchmark')
        self.workload = require(self.budget, 'workload')
        self.reuse_cdc = self.budget.get('reuse_cdc', False)
        self.reuse_baseline = self.budget.get('reuse_baseline', False)
        # A sealed baseline may front a newly captured CDC input: the experiment refuses to start
        # unless both bind the same sealed CSV manifest, which is what makes TP and XP comparable.
        self.workload_requests = nonnegative('workload_requests', require(self.budget, 'workload_requests'))
        # Ask for CPUs this process may actually use; a larger count only oversubscribes its JVM.
        self.cpu_affinity_count = positive_integer('cpu_affinity_count', require(self.budget, 'cpu_affinity_count'))
        allowed = len(os.sched_getaffinity(0))
        if self.cpu_affinity_count > allowed:
            raise ValueError('cpu_affinity_count {} exceeds the {} CPUs this supervisor may use'.format(
                self.cpu_affinity_count, allowed))
        self.poll_seconds = positive_number('poll_seconds', self.budget.get('poll_seconds', self.DEFAULT_POLL_SECONDS))
        for name in ('minimum_free_disk_bytes', 'maximum_process_rss_bytes'):
            nonnegative(name, require(self.budget, name))
        nonnegative('maximum_input_bytes', self.budget.get('maximum_input_bytes', 0))
        self.space_guards = {path: nonnegative('space_guards[{}]'.format(path), minimum)
                             for path, minimum in self.budget.get('space_guards', {}).items()}
        self.last_input_check = 0.0
        self.last_input_bytes = 0
        self.started = time.time()
        self.active = {}
        self.completed = {}
        self.source_started = False
        self.interrupted = False
        self.current_phase = 'starting'
        self.java = [java_launcher(), '-Xmx' + heap_size('controller_heap', require(self.budget, 'controller_heap')),
                     '-XX:ActiveProcessorCount=' + str(self.cpu_affinity_count),
                     '-jar', str(self.root / 'build/sibench/sibench.jar')]
        self.config = str(self.root / self.budget.get('config', 'run-config/runtime.json'))
        self.cdc = require(self.budget, 'cdc_directory')
        # Sysbench exports its CSV baseline inside the CDC input; HyBench seals it separately.
        self.csv = (self.budget.get('csv_directory', self.cdc + '/baseline-input') if self.benchmark == 'sysbench'
                    else require(self.budget, 'csv_directory'))
        self.baseline = require(self.budget, 'baseline_directory')
        self.experiment = require(self.budget, 'experiment_directory')
        self.trace = self.experiment + '/trace'
        self.data = (self.root / require(self.budget, 'working_directory') / 'database/data').resolve()

    def status(self, state='running', **extra):
        write(self.directory / 'status.json', dict(status=state, stage=self.current_phase,
              supervisor_pid=os.getpid(), started_epoch=self.started, updated_epoch=time.time(),
              active={name: job['process'].pid for name, job in self.active.items()},
              completed=self.completed, **extra))

    def stop_signal(self, signum, frame):
        self.interrupted = True

    def postgres_pid(self):
        try:
            pid = int((self.data / 'postmaster.pid').read_text().splitlines()[0])
            args = Path('/proc/{}/cmdline'.format(pid)).read_bytes().split(b'\0')
            return pid if str(self.data).encode() in args else None
        except (OSError, ValueError, IndexError):
            return None

    def resources(self):
        processes = process_table()
        groups = {job['process'].pid for job in self.active.values()}
        selected = {pid for pid, info in processes.items() if info.group in groups}
        pg = self.postgres_pid()
        if pg:
            selected.add(pg)
        while True:
            previous = len(selected)
            selected.update(pid for pid, info in processes.items() if info.parent in selected)
            if len(selected) == previous:
                break
        # cgroup v1 and v2 name the same counter differently; report whichever this host mounts.
        cgroup_memory_bytes = cgroup_memory()
        return dict(epoch=time.time(), stage=self.current_phase,
                    disk_free_bytes=shutil.disk_usage(str(self.root)).free,
                    process_rss_bytes=sum(processes[p].rss for p in selected if p in processes),
                    cpu_ticks=sum(processes[p].cpu_ticks for p in selected if p in processes),
                    process_count=len(selected), postgres_pid=pg,
                    cgroup_memory_bytes=cgroup_memory_bytes,
                    guarded_free_bytes={p: shutil.disk_usage(p).free for p in self.space_guards})

    def start(self, name, arguments):
        if name == 'cdc' and self.postgres_pid():
            raise RuntimeError('Source PostgreSQL is already running; refusing to adopt it')
        directory = self.directory / 'stages' / name
        directory.mkdir(parents=True)
        command = self.java + arguments
        write(directory / 'command.json', dict(command=command, cwd=str(self.root), started_epoch=time.time()))
        output = (directory / 'stdout.json').open('w')
        errors = (directory / 'stderr.log').open('w')
        try:
            process = subprocess.Popen(command, cwd=str(self.root), stdout=output, stderr=errors,
                                       stdin=subprocess.DEVNULL, start_new_session=True)
        finally:
            output.close()
            errors.close()
        self.active[name] = dict(process=process, started=time.monotonic(), directory=directory)
        self.source_started |= name == 'cdc'
        self.status()

    def tick(self):
        if self.interrupted:
            raise RuntimeError('Supervisor received a stop signal')
        sample = self.resources()
        # Input size is sampled at most once per minute; the run budget bounds the CDC directory.
        if self.budget.get('maximum_input_bytes') and time.monotonic() - self.last_input_check >= self.INPUT_SAMPLE_SECONDS:
            self.last_input_bytes = self.measure_input()
            self.last_input_check = time.monotonic()
        sample['input_bytes'] = self.last_input_bytes
        with (self.directory / 'resources.jsonl').open('a') as output:
            output.write(json.dumps(sample) + '\n')
        if sample['disk_free_bytes'] < self.budget['minimum_free_disk_bytes']:
            raise RuntimeError('Local free disk is below the configured reserve')
        for path, minimum in self.space_guards.items():
            if sample['guarded_free_bytes'][path] < minimum:
                raise RuntimeError('Free space is below the reserve at ' + path)
        if self.budget.get('maximum_input_bytes') and self.last_input_bytes > self.budget['maximum_input_bytes']:
            raise RuntimeError('Input under ' + self.cdc + ' exceeds its explicit byte budget')
        if sample['process_rss_bytes'] > self.budget['maximum_process_rss_bytes']:
            raise RuntimeError('Owned process RSS exceeds the configured budget')
        for name, job in list(self.active.items()):
            process = job['process']
            code = process.poll()
            if code is not None:
                if code != 0 and not name.startswith('publish-'):
                    raise RuntimeError('{} failed with exit {}'.format(name, code))
                # A leader's exit does not establish that its process group has stopped.
                reason = 'Stage exited with live descendants' if self.live_jobs({name: job}) else None
                if reason and not name.startswith('publish-'):
                    raise RuntimeError('{}: {}'.format(name, reason))
                self.stop_jobs([name], reason)
        self.status()

    def measure_input(self):
        """Bytes under the CDC directory; a missing du or stalled mount fails instead of reporting zero."""
        directory = self.root / self.cdc
        if not directory.exists():
            return 0
        try:
            measured = subprocess.run(['du', '-sb', str(directory)], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                      universal_newlines=True, timeout=self.INPUT_MEASURE_TIMEOUT_SECONDS)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise RuntimeError('Cannot account for input size under ' + str(directory) + ': ' + str(error))
        if measured.returncode != 0:
            raise RuntimeError('Cannot account for input size under ' + str(directory) + ': ' + measured.stderr.strip())
        return int(measured.stdout.split()[0])

    def wait(self, name):
        while name in self.active:
            self.tick()
            if name in self.active:
                time.sleep(self.poll_seconds)

    @staticmethod
    def signal_groups(jobs, signum):
        for job in jobs.values():
            try:
                os.killpg(job['process'].pid, signum)
            except ProcessLookupError:
                pass

    @staticmethod
    def live_jobs(jobs):
        for job in jobs.values():
            job['process'].poll()  # Reap leaders; orphaned zombies have already exited.
        groups = {info.group for info in process_table().values() if info.state not in {'Z', 'X'}}
        return {name: job for name, job in jobs.items()
                if job['process'].returncode is None or job['process'].pid in groups}

    def wait_groups(self, jobs, seconds):
        deadline = time.monotonic() + seconds
        while True:
            remaining = self.live_jobs(jobs)
            if not remaining or time.monotonic() >= deadline:
                return remaining
            time.sleep(min(0.05, max(0, deadline - time.monotonic())))

    def stop_jobs(self, names, reason):
        jobs = {name: self.active[name] for name in names}
        self.signal_groups(jobs, signal.SIGTERM)
        remaining = self.wait_groups(jobs, self.STOP_GRACE_SECONDS)
        self.signal_groups(remaining, signal.SIGKILL)
        remaining = self.wait_groups(remaining, self.KILL_WAIT_SECONDS)
        for name, job in jobs.items():
            result = dict(returncode=job['process'].poll(), seconds=time.monotonic() - job['started'],
                          finished_epoch=time.time(), stop_reason=reason, group_stopped=name not in remaining)
            write(job['directory'] / 'result.json', result)
            if name not in remaining:
                self.completed[name] = result
                del self.active[name]
        if remaining:
            raise RuntimeError('Process groups did not stop: ' + ', '.join(remaining))

    def halt(self):
        errors = []
        try:
            self.stop_jobs(list(self.active), 'Supervisor stopped after failure')
        except Exception as error:
            errors.append(str(error))
        # PostgreSQL detaches from the capture group. Give the JVM its shutdown grace first,
        # then use that database process's own runtime if it survived the controller.
        pid = self.postgres_pid() if self.source_started else None
        if pid:
            try:
                executable = Path('/proc/{}/exe'.format(pid)).resolve(strict=True)
                if executable.name != 'postgres':
                    raise RuntimeError('Source PID is not PostgreSQL; refusing to stop it')
                command = [str(executable.with_name('pg_ctl')), '-D', str(self.data), '-m', 'fast',
                           '-t', str(self.POSTGRES_STOP_SECONDS), 'stop']
                with (self.directory / 'postgres-stop.log').open('a') as log:
                    subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                                   timeout=self.POSTGRES_STOP_TIMEOUT_SECONDS, check=True)
                if self.postgres_pid():
                    raise RuntimeError('Source PostgreSQL remains running after pg_ctl stop')
            except Exception as error:
                errors.append(str(error))
        return errors

    def calibration(self, document, manifest, selected, complete_input):
        """Divide exported operations by the business changes in that same selected input."""
        if self.benchmark != 'hybench':
            return dict(status='unsupported', reason='Sysbench sizes its source by events, not changes')
        exported = selected['businessChanges']
        if exported <= 0:
            return dict(status='not_measured', reason='Trace exported no business changes')
        operations = manifest['workload_operations']
        return dict(status='measured', workload=self.workload, complete_input=complete_input,
                      captured_changes=document['counts']['businessChanges'], exported_changes=exported,
                      workload_operations=operations,
                      operations_per_1000_changes=round(operations * 1000 / exported))

    def execute(self, name, arguments):
        self.current_phase = name
        self.start(name, arguments)
        self.wait(name)

    def publication(self, name, directory, uri):
        self.start(name, ['publish-input', self.config, uri, directory])

    def run(self):
        try:
            os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:self.cpu_affinity_count])
            write(self.directory / 'started.json', dict(pid=os.getpid(), started_epoch=self.started,
                  cpu_affinity=sorted(os.sched_getaffinity(0)), budget=self.budget))
            if self.reuse_cdc:
                self.execute('check-csv', ['check-csv-input', self.csv])
                check_cdc = ['check-cdc-input', self.cdc]
                if self.benchmark == 'sysbench':
                    check_cdc.append(str(self.budget['source_events']))
                self.execute('check-cdc', check_cdc)
            elif self.budget.get('recover_source'):
                recovery = self.budget['recover_source']
                self.execute('cdc', ['recover-cdc', self.config, recovery['working_directory'], recovery['input_directory']])
            elif self.benchmark == 'hybench':
                if (self.root / self.csv / 'manifest.json').exists():
                    self.execute('check-csv', ['check-csv-input', self.csv])
                else:
                    self.execute('csv', ['prepare-csv', self.config, self.csv])
                self.publication('publish-csv', self.csv, self.budget['cos_uri'].rstrip('/') + '/csv')
                self.execute('cdc', ['prepare-cdc', self.config, self.csv])
            else:
                self.execute('cdc', ['prepare-cdc', self.config])
            # Successful preparation already validates the complete artifact before publication.
            document = json.loads((self.root / self.cdc / 'manifest.json').read_text())
            checked_counts = (json.loads((self.directory / 'stages/check-cdc/stdout.json').read_text())['counts']
                              if self.reuse_cdc else document['counts'])
            expected_rows = self.budget['initial_rows']
            if sum(document['baseline_rows'].values()) != expected_rows:
                raise RuntimeError('Source baseline row count differs from the run budget')
            workload = self.workload
            if document['source_evidence']['workloads'] != [workload]:
                raise RuntimeError('Source workload differs from the run budget')
            if self.benchmark == 'sysbench':
                events = self.budget['source_events']
                if type(events) is not int or events <= 0 or document['source_evidence']['completed_source_events'] != events:
                    raise RuntimeError('Sysbench completed source events differ from the run budget')
            if self.benchmark == 'hybench':
                if document['counts']['markers'] != 1:
                    raise RuntimeError('HyBench workload must have one complete end marker')
                if checked_counts['businessChanges'] <= 0:
                    raise RuntimeError('HyBench workload has no business changes: ' + workload)
            write(self.directory / 'capture-acceptance.json', dict(status='passed', baseline_rows=expected_rows,
                  counts=checked_counts, validation_stage='check-cdc' if self.reuse_cdc else 'cdc',
                  scope='Validated original CSV and complete source CDC input'))
            if self.reuse_baseline:
                self.execute('check-baseline', ['check-pixels-baseline', self.baseline])
            if self.benchmark != 'hybench' or self.reuse_cdc:
                self.publication('publish-csv', self.csv, self.budget['cos_uri'].rstrip('/') + '/csv')
            if not self.reuse_baseline:
                self.execute('baseline', ['prepare-pixels-baseline', self.config, self.csv, self.baseline])
            self.wait('publish-csv')
            self.publication('publish-cdc', self.cdc, self.budget['cos_uri'].rstrip('/') + '/cdc')
            self.execute('trace', ['pixels-experiment', self.config, self.cdc, self.baseline, self.experiment])
            self.execute('check-replay', ['check-replay', self.config, self.budget['selection']])
            checked = json.loads((self.directory / 'stages/check-replay/stdout.json').read_text())
            if Path(checked['trace_directory']).resolve() != (self.root / self.trace).resolve():
                raise RuntimeError('Replay validation checked a different Trace than this experiment')
            manifest = json.loads((self.root / self.trace / 'manifest.json').read_text())
            if manifest['baseline_rows'] != expected_rows or manifest['baseline_operations'] != expected_rows:
                raise RuntimeError('Trace baseline differs from the run budget')
            if manifest['workload_operations'] < self.workload_requests:
                raise RuntimeError('Trace has fewer actual workload operations than requested')
            result = json.loads((self.root / self.experiment / 'result.json').read_text())
            if result['status'] != 'complete':
                raise RuntimeError('Pixels experiment did not complete')
            selected = result['selected_input']
            if self.workload_requests:
                # Reaching the target stops admission early, so the applied input may be a prefix.
                excess = [name for name, value in selected.items() if value > checked_counts[name]]
                if excess:
                    raise RuntimeError('Pixels applied more than the sealed CDC input: ' + ', '.join(sorted(excess)))
            elif selected != checked_counts:
                raise RuntimeError('Pixels did not apply the complete sealed CDC input')
            scope = ('Complete Pixels Trace over the whole sealed CDC input' if selected == checked_counts
                     else 'Pixels Trace at the requested operation target over a sealed CDC prefix')
            write(self.directory / 'trace-acceptance.json', dict(status='passed', baseline_rows=expected_rows,
                  workload_operations=manifest['workload_operations'], workload_requests=self.workload_requests,
                  selected_input=selected, input_counts=checked_counts,
                  calibration=self.calibration(document, manifest, selected, selected == checked_counts),
                  check_replay=self.completed['check-replay'],
                  scope=scope + '; replay-input validated, no Index Service performance test'))
            self.wait('publish-cdc')
            self.current_phase = 'publish-baseline'
            self.publication('publish-baseline', self.baseline, self.budget['cos_uri'].rstrip('/') + '/baseline')
            self.wait('publish-baseline')
            self.current_phase = 'publish-trace'
            self.publication('publish-trace', self.trace, self.budget['cos_trace'])
            self.wait('publish-trace')
            receipts = {}
            failures = []
            for name in ['publish-csv', 'publish-cdc', 'publish-baseline', 'publish-trace']:
                if self.completed[name]['returncode'] == 0 and self.completed[name]['stop_reason'] is None:
                    receipts[name] = json.loads((self.directory / 'stages' / name / 'stdout.json').read_text())
                else:
                    failures.append(name)
            write(self.directory / 'publication.json', dict(receipts=receipts, failures=failures, local_inputs_retained=True))
            self.current_phase = 'complete'
            self.status('complete' if not failures else 'trace_complete_backup_failed', finished_epoch=time.time())
        except BaseException as error:
            report = traceback.format_exc()
            # Stop owned processes before writing evidence: a full disk must not leave them running.
            cleanup_errors = self.halt()
            try:
                (self.directory / 'failure.txt').write_text(report)
            except OSError as diagnostic:
                cleanup_errors.append('failure.txt: ' + str(diagnostic))
            try:
                self.status('failed', error=str(error), cleanup_errors=cleanup_errors, finished_epoch=time.time())
            except OSError as diagnostic:
                print('Cannot record the failure: ' + str(diagnostic), file=sys.stderr)
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_directory', type=Path, help='Directory containing budget.json and stage evidence')
    args = parser.parse_args()
    with (args.run_directory / 'supervisor.lock').open('a') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        supervisor = Supervisor(args.run_directory)
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        for signum in [signal.SIGTERM, signal.SIGINT]:
            signal.signal(signum, supervisor.stop_signal)
        supervisor.run()


if __name__ == '__main__':
    main()
