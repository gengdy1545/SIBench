"""A common systemd slice for the index process and its existing EFS TLS helper.

Only used during an explicitly launched experiment. Helpers are restored, never terminated.
"""
import os
from pathlib import Path
import subprocess
import uuid


def call(args):
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=30).stdout


def identity(pid):
    text = Path('/proc', str(pid), 'stat').read_text()
    return text.rsplit(')', 1)[1].split()[19]  # field 22: process start ticks


def move(pid, destination):
    # No shell interpolation; only a PID and a cgroup path, never environment or credentials.
    call(['sudo', '-n', '/usr/bin/python3', '-c',
          'import pathlib,sys; pathlib.Path(sys.argv[2]).write_text(sys.argv[1])',
          str(pid), str(Path(destination) / 'cgroup.procs')])


class ServiceBudget:
    def __init__(self, resources, helpers):
        self.resources = resources
        self.helpers = helpers
        self.slice = 'sibench' + uuid.uuid4().hex[:12] + '.slice'
        self.path = None
        self.original = {}

    def open(self):
        call(['systemctl', '--user', 'start', self.slice])
        try:
            call(['systemctl', '--user', 'set-property', '--runtime', self.slice,
                  'CPUAccounting=yes', 'MemoryAccounting=yes', 'IOAccounting=yes',
                  'CPUQuota=' + self.resources['cpu_quota'],
                  'MemoryMax=' + self.resources['memory_max']])
            group = call(['systemctl', '--user', 'show', self.slice, '--value',
                          '--property=ControlGroup']).strip()
            if not group:
                raise RuntimeError('Shared service cgroup is absent')
            self.path = Path('/sys/fs/cgroup') / group.lstrip('/')
            if self.helpers:
                call(['sudo', '-n', 'mkdir', str(self.path / 'efs-helper')])
            for pid in self.helpers:
                root = Path('/proc', str(pid))
                group = next(line[3:] for line in (root / 'cgroup').read_text().splitlines()
                             if line.startswith('0::'))
                affinity = {int(tid.name): sorted(os.sched_getaffinity(int(tid.name)))
                            for tid in (root / 'task').iterdir()}
                self.original[pid] = {'identity': identity(pid), 'group': group,
                                      'affinity': affinity, 'main_affinity': sorted(os.sched_getaffinity(pid))}
                move(pid, self.path / 'efs-helper')
                call(['sudo', '-n', 'taskset', '-apc', self.resources['cpus'], str(pid)])
        except Exception:
            self.close()
            raise
        return self

    def describe(self):
        return {'slice': self.slice, 'cgroup': str(self.path), 'helpers': self.original,
                'scope': 'service JVM, native runtime, launcher and EFS TLS helper share CPU and charged-memory limits',
                'memory_accounting': 'migrating an existing helper does not transfer its prior memory charges; retain helper RSS separately, do not add it blindly to cgroup memory'}

    def close(self):
        failures = []
        for pid, original in self.original.items():
            try:
                if identity(pid) != original['identity']:
                    raise RuntimeError('EFS helper PID was reused')
                move(pid, Path('/sys/fs/cgroup') / original['group'].lstrip('/'))
                for thread in Path('/proc', str(pid), 'task').iterdir():
                    tid = int(thread.name)
                    cpus = original['affinity'].get(tid, original['main_affinity'])
                    call(['sudo', '-n', 'taskset', '-pc', ','.join(map(str, cpus)), str(tid)])
            except (OSError, subprocess.SubprocessError, RuntimeError) as error:
                failures.append(str(error))
        if failures:
            raise RuntimeError('Helper restoration incomplete; keep the slice and stop the matrix: ' + '; '.join(failures))
        self.original.clear()
        # Never stop a slice that still contains a helper or an unresolved service process.
        if self.path and self.path.exists():
            for path in self.path.rglob('cgroup.procs'):
                if path.read_text().strip():
                    raise RuntimeError('Service budget still contains processes; slice retained')
            helper = self.path / 'efs-helper'
            if helper.exists():
                call(['sudo', '-n', 'rmdir', str(helper)])
        call(['systemctl', '--user', 'stop', self.slice])
