#!/usr/bin/env python3
"""Linux observations for an index experiment. No recursive storage scans on the hot path."""
import datetime
import json
import gzip
import os
from pathlib import Path
import shutil
import subprocess
import time


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def read_file(path):
    try:
        return {"value": Path(path).read_text()}
    except OSError as error:
        return {"value": None, "unavailable": str(error)}


CGROUP_FILES = ("cpu.stat", "cpu.max", "cpu.pressure", "cpuset.cpus.effective",
                "memory.current", "memory.peak", "memory.max", "memory.stat",
                "memory.events", "memory.swap.current", "memory.pressure",
                "io.stat", "io.pressure", "pids.current", "cgroup.events")


def cgroup_sample(path):
    return {name: read_file(Path(path) / name) for name in CGROUP_FILES}


def require_no_oom(role, cgroup):
    raw = cgroup['memory.events']['value']
    if raw is None:
        raise OSError('Required memory.events unavailable: ' + role)
    counts = dict(line.split() for line in raw.splitlines())
    if int(counts['oom']) or int(counts['oom_kill']):
        raise RuntimeError('Memory allocation/OOM event in ' + role)


def process_sample(pid):
    root = Path('/proc') / str(pid)
    # Never collect command lines or environments: either may contain credentials.
    return {name: read_file(root / name) for name in ('stat', 'status', 'io', 'cgroup')}


def parse_cpu_list(text):
    result = set()
    for item in text.split(','):
        ends = item.split('-')
        if len(ends) == 1:
            result.add(int(ends[0]))
        elif len(ends) == 2 and int(ends[0]) <= int(ends[1]):
            result.update(range(int(ends[0]), int(ends[1]) + 1))
        else:
            raise ValueError('Invalid CPU list: ' + text)
    if not result or min(result) < 0:
        raise ValueError('CPU list must be nonempty and nonnegative')
    return result


def require_separate_cores(service, replay, topology):
    a, b = parse_cpu_list(service), parse_cpu_list(replay)
    if not (a | b) <= topology.keys():
        raise ValueError('CPU allocation includes unavailable CPUs')
    if {topology[cpu] for cpu in a} & {topology[cpu] for cpu in b}:
        raise ValueError('Service and replay share physical cores / SMT siblings')


def topology():
    result = {}
    for cpu in os.sched_getaffinity(0):
        root = Path('/sys/devices/system/cpu') / ('cpu' + str(cpu)) / 'topology'
        result[cpu] = (int((root / 'physical_package_id').read_text()),
                       int((root / 'core_id').read_text()))
    return result


def mount_sample(mount):
    """Mount-specific NFS counters, not all mounts or process I/O mistaken for NFS."""
    source = read_file('/proc/self/mountstats')
    if source['value'] is None:
        return source
    selected, lines = False, []
    for line in source['value'].splitlines():
        if line.startswith('device '):
            selected = (' mounted on ' + mount + ' with fstype nfs') in line
        if selected:
            lines.append(line)
    return {'value': '\n'.join(lines) if lines else None,
            'scope': 'one NFS mount; all users of this mount are included'}


class Observer:
    def __init__(self, output, mount, helpers=(), interfaces=()):
        self.output = gzip.open(output, 'xt') if str(output).endswith('.gz') else Path(output).open('x')
        self.mount = mount
        self.helpers = tuple(helpers)
        self.interfaces = tuple(interfaces)
        self.sequence = 0
        self.previous = None
        self.last_ena = 0

    def sample(self, phase, groups):
        started = time.monotonic_ns()
        line = {'sequence': self.sequence, 'phase': phase, 'at_utc': utc(),
                'monotonic_nanos': started,
                'interval_seconds': None if self.previous is None else (started - self.previous) / 1e9}
        self.sequence += 1
        self.previous = started
        line['host'] = {name: read_file('/proc/' + name) for name in (
            'stat', 'meminfo', 'diskstats', 'pressure/cpu', 'pressure/memory',
            'pressure/io', 'net/dev', 'net/snmp', 'net/netstat')}
        line['groups'] = {}
        for role, group in groups.items():
            path = Path(group)
            item = {'path': str(path), 'cgroup': cgroup_sample(path), 'processes': {}}
            processes = read_file(path / 'cgroup.procs')
            if processes['value'] is not None:
                for pid in processes['value'].split():
                    item['processes'][pid] = process_sample(int(pid))
            line['groups'][role] = item
        line['collector'] = process_sample(os.getpid())
        line['helpers'] = {str(pid): process_sample(pid) for pid in self.helpers}
        line['nfs'] = mount_sample(self.mount) if self.mount else {'value': None}
        line['network'] = {}
        for interface in self.interfaces:
            counters = Path('/sys/class/net') / interface / 'statistics'
            line['network'][interface] = {name: read_file(counters / name) for name in (
                'rx_bytes', 'tx_bytes', 'rx_packets', 'tx_packets', 'rx_dropped',
                'tx_dropped', 'rx_errors', 'tx_errors')}
        if started - self.last_ena >= 5_000_000_000:
            self.last_ena = started
            line['ena'] = {}
            for interface in self.interfaces:
                if not shutil.which('ethtool'):
                    line['ena'][interface] = {'value': None, 'unavailable': 'ethtool is not installed'}
                    continue
                try:
                    call = subprocess.run(['ethtool', '-S', interface], capture_output=True,
                                          text=True, timeout=2)
                    line['ena'][interface] = {'value': call.stdout if call.returncode == 0 else None,
                                              'exit_code': call.returncode, 'error': call.stderr}
                except (OSError, subprocess.TimeoutExpired) as error:
                    line['ena'][interface] = {'value': None, 'unavailable': str(error)}
        line['capture_seconds'] = (time.monotonic_ns() - started) / 1e9
        self.output.write(json.dumps(line, separators=(',', ':')) + '\n')
        self.output.flush()
        for role, group in line['groups'].items():
            if Path(group['path']).exists():
                for name in ('cpu.stat', 'memory.current', 'memory.events'):
                    if group['cgroup'][name]['value'] is None:
                        raise OSError('Required live cgroup metric unavailable: ' + group['path'] + '/' + name)
            if group['cgroup']['memory.events']['value'] is not None:
                require_no_oom(role, group['cgroup'])
        return line

    def close(self):
        self.output.close()


def require_measurements(stats, closed, events):
    """Check both producer lifecycles before deriving intervals or publishing a report."""
    for name, rows in (('service', stats), ('replay', events)):
        for number, row in enumerate(rows):
            if type(row.get('sequence')) is not int or row['sequence'] != number:
                raise ValueError(f'Invalid {name} sequence at record {number}')
    if (len(stats) < 2 or stats[0].get('event') != 'initial' or
            stats[-1].get('event') != 'pre_close' or
            any(row.get('event') != 'sample' for row in stats[1:-1]) or
            any(row['statistics']['complete'] is not True or 'error' in row for row in stats) or
            closed['complete'] is not True):
        raise ValueError('Incomplete final service / post-close measurements')

    expected = [('replay_start', 'between_phases')]
    for phase in ('baseline', 'workload'):
        expected.extend((kind, phase) for kind in ('phase_start', 'admission_stopped', 'phase_end'))
    expected.append(('replay_complete', 'between_phases'))
    phase = 'between_phases'
    step = 0
    for row in events:
        kind, label = row['event'], row['phase']
        if kind == 'sample':
            if not 0 < step < len(expected) or label != phase:
                raise ValueError('Unexpected replay sample outside its phase')
        else:
            if step == len(expected) or (kind, label) != expected[step]:
                raise ValueError(f'Unexpected replay event {kind} in {label}')
            step += 1
            phase = 'between_phases' if kind == 'phase_end' else label
        if label != 'between_phases' and not isinstance(row.get('client'), dict):
            raise ValueError('Missing replay client measurements in ' + label)
        if label == 'workload' and not row['client'].get('workload_window'):
            raise ValueError('Missing replay workload window')
    if step != len(expected):
        raise ValueError('Incomplete replay phase events')


def histogram_interval(before, after):
    """Subtract cumulative sparse buckets, never subtract percentiles or lifetime maxima."""
    previous = dict(before.get('sparse_buckets', []))
    buckets = []
    for bucket, count in after['sparse_buckets']:
        difference = count - previous.pop(bucket, 0)
        if difference < 0:
            raise ValueError('Histogram counter decreased')
        if difference:
            buckets.append((bucket, difference))
    if any(previous.values()):
        raise ValueError('Histogram buckets disappeared')
    count = after['count'] - before.get('count', 0)
    if count < 0 or count != sum(n for _, n in buckets):
        raise ValueError('Histogram counts do not reconcile')
    def upper(bucket):
        if bucket < 2048:
            return bucket
        shift = (bucket >> 10) - 1
        return ((1024 + (bucket & 1023)) << shift) | ((1 << shift) - 1)
    result = {'count': count, 'sparse_buckets': buckets, 'percentile_bound': 'upper',
              'max_ms': None, 'max_scope': 'not recoverable from cumulative maxima'}
    for percentile in (50, 95, 99):
        target, cumulative, value = (count * percentile + 99) // 100, 0, None
        for bucket, n in buckets:
            cumulative += n
            if cumulative >= target:
                value = upper(bucket) / 1e6
                break
        result['p%d_ms' % percentile] = value
    return result


def client_intervals(events):
    previous = {}
    for line in events:
        if 'client' not in line:
            continue
        phase = line['phase']
        old = previous.get(phase)
        previous[phase] = line
        if old is None:
            continue
        seconds = (line['monotonic_nanos'] - old['monotonic_nanos']) / 1e9
        if seconds <= 0:
            raise ValueError('Non-increasing sample time')
        a, b = old['client'], line['client']
        item = {'phase': phase, 'start_utc': old['at_utc'], 'end_utc': line['at_utc'],
                'seconds': seconds, 'latency_attribution': 'completion interval, not send interval'}
        for name in ('completed_operations', 'completed_rpcs', 'completed_transactions',
                     'failed_operations', 'timed_out_operations'):
            count = b[name] - a[name]
            if count < 0:
                raise ValueError('Client counter decreased: ' + name)
            item[name] = count
            item[name + '_per_second'] = count / seconds
        for name in ('write_latency', 'search_latency', 'transaction_latency'):
            item[name] = histogram_interval(a[name], b[name])
        # Older archives predate admission-inclusive samples.
        for name in ('backpressure_seconds', 'dependency_wait_seconds'):
            if name in a or name in b:
                item[name] = b[name] - a[name]
                if item[name] < 0:
                    raise ValueError('Client duration decreased: ' + name)
        inclusive = 'search_latency_including_replay_waits'
        if inclusive in a or inclusive in b:
            item[inclusive] = histogram_interval(a[inclusive], b[inclusive])
        window = b.get('workload_window')
        if window:
            start = datetime.datetime.fromisoformat(window['started_at_utc'].replace('Z', '+00:00'))
            cutoff = datetime.datetime.fromisoformat(window['cutoff_at_utc'].replace('Z', '+00:00'))
            first = datetime.datetime.fromisoformat(old['at_utc'].replace('Z', '+00:00'))
            last = datetime.datetime.fromisoformat(line['at_utc'].replace('Z', '+00:00'))
            item['window_scope'] = ('window' if start <= first and last <= cutoff else
                                    'tail' if first >= cutoff else 'crosses_cutoff')
        yield item


def service_intervals(samples, events):
    """Completion-interval service histograms; boundary-crossing intervals stay explicit."""
    boundaries = []
    for event in events:
        if event['event'] in ('phase_start', 'phase_end', 'admission_stopped'):
            at = datetime.datetime.fromisoformat(event['at_utc'].replace('Z', '+00:00')).timestamp()
            boundaries.append((at, event['phase'], event['event']))
        if 'client' in event and 'workload_window' in event['client']:
            window = event['client']['workload_window']
            at = datetime.datetime.fromisoformat(window['cutoff_at_utc'].replace('Z', '+00:00')).timestamp()
            boundaries.append((at, 'workload', 'cutoff'))
    boundaries = sorted(set(boundaries))
    for before, after in zip(samples, samples[1:]):
        start, end = before['time_millis'] / 1000, after['time_millis'] / 1000
        seconds = (after['monotonic_nanos'] - before['monotonic_nanos']) / 1e9
        if seconds <= 0:
            raise ValueError('Non-increasing service sample time')
        crossed = [entry for entry in boundaries if start < entry[0] <= end + after['capture_seconds']]
        preceding = [entry for entry in boundaries if entry[0] <= start]
        phase = preceding[-1][1:] if preceding else ('startup', 'unknown')
        result = {'start_epoch_seconds': start, 'end_epoch_seconds': end, 'seconds': seconds,
                  'phase_at_start': phase, 'crossed_boundaries': crossed,
                  'attribution': 'mixed' if crossed else 'within_sampled_phase',
                  'boundary_uncertainty_seconds': max(before['capture_seconds'], after['capture_seconds']) + .001,
                  'service': {}}
        for name, last in after['service'].items():
            first = before['service'][name]
            completed = last['requests'] - first['requests']
            failed = last['failed'] - first['failed']
            if not 0 <= failed <= completed:
                raise ValueError('Service counters do not reconcile')
            result['service'][name] = {'completed_rpcs': completed, 'failed_rpcs': failed,
                'rpcs_per_second': completed / seconds,
                'latency': histogram_interval(first['latency'], last['latency'])}
        yield result


def resource_summary(path, exits):
    """Time-weight gauges and difference CPU counters; sampled phase peaks are lower bounds."""
    phases, previous, samples, gaps, capture = {}, {}, 0, [], 0.0
    with gzip.open(path, 'rt') as stream:
        for line in stream:
            row = json.loads(line)
            samples += 1
            capture += row['capture_seconds']
            if row['interval_seconds'] is not None:
                gaps.append(row['interval_seconds'])
            for role, group in row['groups'].items():
                counters = group['cgroup']
                cpu, memory = counters['cpu.stat']['value'], counters['memory.current']['value']
                if cpu is None or memory is None:
                    continue
                cpu = int(dict(item.split() for item in cpu.splitlines())['usage_usec'])
                memory = int(memory)
                key = (row['phase'], role)
                result = phases.setdefault(key, {'phase': key[0], 'role': role,
                    'sampled_peak_memory_bytes': 0, 'covered_seconds': 0.0, 'cpu_seconds': 0.0,
                    'memory_byte_seconds': 0.0})
                result['sampled_peak_memory_bytes'] = max(result['sampled_peak_memory_bytes'], memory)
                old = previous.get(role)
                if old and old['phase'] == row['phase'] and old['path'] == group['path']:
                    seconds = (row['monotonic_nanos'] - old['time']) / 1e9
                    if seconds <= 0 or cpu < old['cpu']:
                        raise ValueError('Resource counters/time decreased')
                    result['covered_seconds'] += seconds
                    result['cpu_seconds'] += (cpu - old['cpu']) / 1e6
                    result['memory_byte_seconds'] += (memory + old['memory']) / 2 * seconds
                previous[role] = {'phase': row['phase'], 'path': group['path'],
                                  'time': row['monotonic_nanos'], 'cpu': cpu, 'memory': memory}
    for result in phases.values():
        seconds = result['covered_seconds']
        result['mean_cpu_cores'] = result['cpu_seconds'] / seconds if seconds else None
        result['mean_memory_bytes'] = result['memory_byte_seconds'] / seconds if seconds else None
    return {'samples': samples, 'max_sample_gap_seconds': max(gaps, default=None),
            'capture_seconds': capture, 'phases': list(phases.values()), 'final_groups': exits,
            'scope': 'phase intervals exclude boundary-crossing gaps; memory means use trapezoidal sampling; phase peaks are sampled lower bounds; final cgroup peaks include the complete JVM and launcher lifetime'}
