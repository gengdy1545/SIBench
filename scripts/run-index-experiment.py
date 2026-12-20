#!/usr/bin/env python3
"""Run one bounded, observed index comparison point from a run-local JSON configuration."""
import argparse
import fcntl
import datetime
import hashlib
import json
import os
from pathlib import Path
import signal
import shutil
import socket
import subprocess
import sys
import time
import uuid

from index_budget import ServiceBudget
import relive_experiment
from observe_index import (Observer, cgroup_sample, client_intervals, parse_cpu_list,
                           require_separate_cores, service_intervals, resource_summary, topology, utc)


def write_json(path, value):
    with Path(path).open('x') as output:
        json.dump(value, output, indent=2)
        output.write('\n')


def command(args, timeout=30):
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=timeout).stdout


def child(status_path, argv):
    """Keep the cgroup alive until its counters are captured after the JVM exits."""
    process = subprocess.Popen(argv)
    def forward(signum, _frame):
        if process.poll() is None:
            process.send_signal(signum)
    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)
    started = time.monotonic_ns()
    code = process.wait()
    group = next(line[3:] for line in Path('/proc/self/cgroup').read_text().splitlines()
                 if line.startswith('0::'))
    write_json(status_path, {'exit_code': code, 'finished_at_utc': utc(),
                            'started_monotonic_nanos': started,
                            'finished_monotonic_nanos': time.monotonic_ns(),
                            'cgroup': cgroup_sample(Path('/sys/fs/cgroup') / group.lstrip('/')),
                            'scope': 'JVM plus lightweight launcher; captured after JVM exit, before launcher exit'})
    return code if code >= 0 else 128 - code


def unit_status(unit):
    names = ('ActiveState', 'SubState', 'MainPID', 'ControlGroup', 'ExecMainStatus',
             'Result', 'CPUUsageNSec', 'MemoryPeak', 'IOReadBytes', 'IOWriteBytes')
    text = command(['systemctl', '--user', 'show', unit, *['--property=' + n for n in names]])
    return dict(line.split('=', 1) for line in text.splitlines() if '=' in line)


def environment_command(config, argv):
    # A non-login shell must obtain dependencies from the explicit environment script.
    # Do not put source in an if/|| condition: that disables errexit inside the script.
    script = 'set +x; set -e; source "$1"; shift; exec "$@"'
    return ['/bin/bash', '-c', script, '--', config['environment_script'], *argv]


def environment_probe(runtime_path, java):
    """Check the loaded child environment without exposing credentials or starting a backend."""
    import yaml
    aws = yaml.safe_load(Path(runtime_path).read_text())['object_storage']['aws']
    for setting in ('access_key_env', 'secret_key_env'):
        name = aws[setting]
        if not os.environ.get(name):
            raise ValueError('Required credential variable is unset: ' + name)
    binary = shutil.which('aws')
    if binary is None:
        raise ValueError('AWS CLI is absent from the child PATH')
    command([binary, '--version'], timeout=10)
    command([java, '-version'], timeout=10)
    return {'status': 'environment_preflight_passed', 'aws_binary': binary,
            'java': java, 'credential_variables_present': True,
            'scope': 'systemd child environment; no backend starts or storage authorization checks'}


def check_environment(config):
    """Use the same shell and user manager as launch, with an independent short lifetime."""
    unit = 'sibench-environment-' + uuid.uuid4().hex[:12] + '.service'
    argv = [sys.executable, str(Path(__file__).resolve()), '--environment-probe',
            str(Path(config['runtime']).resolve()), config['java']]
    args = ['systemd-run', '--user', '--quiet', '--wait', '--pipe', '--collect',
            '--unit=' + unit, '--service-type=exec',
            '--property=WorkingDirectory=' + config['repository'],
            '--property=RuntimeMaxSec=45', '--property=TimeoutStopSec=5',
            '--property=KillMode=control-group', *environment_command(config, argv)]
    try:
        return json.loads(command(args, timeout=55))
    except subprocess.TimeoutExpired:
        command(['systemctl', '--user', 'stop', unit], timeout=10)
        raise


def launch(config, role, output, argv):
    unit = 'sibench-' + role + '-' + uuid.uuid4().hex[:12] + '.service'
    resources = config['resources']['service' if role == 'maintenance' else role]
    properties = {'CPUAffinity': resources['cpus'].replace(',', ' '),
                  'CPUQuota': resources['cpu_quota'], 'MemoryMax': resources['memory_max'],
                  'CPUAccounting': 'yes', 'MemoryAccounting': 'yes', 'IOAccounting': 'yes',
                  'RemainAfterExit': 'yes', 'KillMode': 'mixed',
                  'TimeoutStopSec': str(config['limits']['shutdown_seconds']),
                  'WorkingDirectory': config['repository'],
                  'StandardOutput': 'append:' + str(output / (role + '.stdout.log')),
                  'StandardError': 'append:' + str(output / (role + '.stderr.log'))}
    launcher = [sys.executable, str(Path(__file__).resolve()), '--child',
                str(output / (role + '.exit.json')), '--', *argv]
    # Only the environment-script filename is passed to systemd, never credential values.
    share = role in ('service', 'maintenance') and config.get('service_slice')
    slice_args = ['--slice=' + config['service_slice']] if share else []
    command(['systemd-run', '--user', '--quiet', '--unit=' + unit, '--service-type=exec', *slice_args,
             *['--property=' + key + '=' + value for key, value in properties.items()],
             *environment_command(config, launcher)])
    return unit


class EventTail:
    def __init__(self, path):
        self.path, self.offset, self.pending = Path(path), 0, b''

    def poll(self):
        if not self.path.exists():
            return []
        with self.path.open('rb') as source:
            source.seek(self.offset)
            data = source.read()
            self.offset = source.tell()
        lines = (self.pending + data).split(b'\n')
        self.pending = lines.pop()
        return [json.loads(line) for line in lines if line]


def efs_identity(mount, filesystem_id):
    data = json.loads(command(['findmnt', '--json', '--target', mount, '-o', 'TARGET,FSTYPE,SOURCE,OPTIONS']))
    entry = data['filesystems'][0]
    if entry['target'] != mount or entry['fstype'] != 'nfs4' or 'vers=4.1' not in entry['options']:
        raise ValueError('The intended EFS NFSv4.1 mount is absent')
    # efs-utils state filenames identify the FS even when the NFS source is the TLS loopback proxy.
    candidates = list(Path('/var/run/efs').glob(filesystem_id + '.*'))
    if not candidates:
        raise ValueError('No efs-utils state for the intended filesystem')
    states = []
    for path in candidates:
        if not path.is_file():
            continue
        try:
            state = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if state.get('mountpoint') == mount and state.get('pid'):
            pid = int(state['pid'])
            if Path('/proc', str(pid), 'comm').read_text().strip() != 'efs-proxy':
                raise ValueError('EFS TLS proxy identity changed')
            states.append(pid)
    if not states:
        raise ValueError('Cannot bind EFS mount to its live TLS proxy')
    return {'mount': entry, 'filesystem_id': filesystem_id, 'proxy_pids': sorted(set(states))}


def validate(config):
    if Path(config['stop_file']).exists():
        raise ValueError('External STOP file exists; do not start another experiment')
    import yaml
    root = Path(config['repository']).resolve()
    runtime = yaml.safe_load(Path(config['runtime']).read_text())
    service = yaml.safe_load(Path(config['service']).read_text())
    workload_limit = runtime['replay'].get('workload_limit')
    if not workload_limit:
        raise ValueError('The observed runner requires a configured timed workload')
    require_separate_cores(config['resources']['service']['cpus'],
                           config['resources']['replay']['cpus'], topology())
    for name in ('startup_seconds', 'baseline_seconds', 'shutdown_seconds', 'overall_seconds'):
        if not 0 < config['limits'][name] <= 7 * 86400:
            raise ValueError('Invalid finite limit: ' + name)
    if not 0 <= config['limits']['maintenance_seconds'] <= 600:
        raise ValueError('Maintenance observation must be bounded by 600 seconds')
    if not 0.1 <= config.get('sample_seconds', 1) <= 60:
        raise ValueError('Invalid sampling interval')
    if runtime['object_storage']['aws']['region'] != config['region']:
        raise ValueError('Cloud metrics/inventory and backend regions differ')
    backend = service['service']['backend']
    if backend not in ('rocksdb_cloud', 'slatedb', 'relive'):
        raise ValueError('Unknown observed index backend')
    if backend != 'relive':
        if service['service']['storage'] != config['storage']:
            raise ValueError('Configured inventory namespace differs from backend storage')
        if not service['service']['wal']:
            raise ValueError('WAL must remain enabled')
    report = Path(config['report']).resolve()
    stats = (root / service['execution']['statistics']).resolve()
    for path in (report, report.with_name(report.name + '.events.jsonl'),
                 report.with_name(report.name + '.baseline.json'),
                 report.with_name(report.name + '.index-manifest.json'), stats,
                 stats.with_name(stats.name + '.closed.json'), report.parent / 'observations'):
        if path.exists():
            raise ValueError('Refusing reused output: ' + str(path))
    metadata = {'at_utc': utc(), 'cpu_topology': topology(), 'backend': backend,
                'statistics': str(stats), 'service_port': int(service['service']['port']),
                'workload_limit': workload_limit,
                'configuration': config,
                'scope': 'resource observations and bounded execution'}
    files = [config[key] for key in ('runtime', 'service', 'jar', 'environment_script')]
    if backend == 'relive':
        metadata['relive'] = relive_experiment.configuration(config, service['service'],
                                                              runtime['object_storage']['aws'])
        files.extend([metadata['relive']['client'], config['relive']['compactor_jar'],
                      relive_experiment.__file__])
    else:
        files.append(config['native_library'])
    if backend in ('rocksdb_cloud', 'relive'):
        identity = efs_identity(config['efs_mount'], config['efs_filesystem_id'])
        if backend == 'relive':
            relive_experiment.check_mount(identity)
        database = (root / (metadata['relive']['database'] if backend == 'relive'
                            else service['service']['path'])).resolve()
        if Path(config.get('database_path', '')).resolve() != database:
            raise ValueError('Inventory database_path differs from the backend path')
        if not database.is_relative_to(Path(config['efs_mount'])) or database.exists():
            raise ValueError('Cloud database needs a fresh path on the intended EFS mount')
        metadata['efs'] = identity
    metadata['files_sha256'] = {}
    for filename in files:
        path = (root / filename).resolve()
        with path.open('rb') as stream:
            metadata['files_sha256'][str(path)] = hashlib.file_digest(stream, 'sha256').hexdigest()
    metadata['source_commit'] = command(['git', '-C', str(root), 'rev-parse', 'HEAD']).strip()
    if command(['git', '-C', str(root), 'status', '--porcelain']).strip():
        raise ValueError('Commit experiment changes before running')
    return metadata


def aws_json(args):
    return json.loads(command(['aws', *args, '--output', 'json', '--no-cli-pager'], timeout=60))


def verify_fresh_storage(config):
    uri = config['storage']
    if not uri.startswith('s3://') or not uri.endswith('/'):
        raise ValueError('storage must name a run-specific s3:// prefix ending in /')
    bucket, prefix = uri[5:].split('/', 1)
    if not prefix or len(prefix.split('/')) < 3:
        raise ValueError('Refusing a broad S3 prefix')
    result = aws_json(['s3api', 'list-objects-v2', '--bucket', bucket, '--prefix', prefix,
                       '--max-keys', '1', '--no-paginate', '--region', config['region']])
    if result.get('KeyCount', 0):
        raise ValueError('S3 prefix is already used')
    versions = aws_json(['s3api', 'list-object-versions', '--bucket', bucket, '--prefix', prefix,
                         '--max-keys', '1', '--no-paginate', '--region', config['region']])
    uploads = aws_json(['s3api', 'list-multipart-uploads', '--bucket', bucket, '--prefix', prefix,
                        '--max-uploads', '1', '--no-paginate', '--region', config['region']])
    if versions.get('Versions') or versions.get('DeleteMarkers') or uploads.get('Uploads'):
        raise ValueError('S3 prefix contains retained versions, tombstones or multipart uploads')


def inventory(config):
    """After both JVMs stop; current object versions only, with an explicit coverage label."""
    bucket, prefix = config['storage'][5:].split('/', 1)
    count = size = 0
    token = None
    deadline = time.monotonic() + 300
    while True:
        if time.monotonic() > deadline:
            raise TimeoutError('Inventory deadline')
        args = ['s3api', 'list-objects-v2', '--bucket', bucket, '--prefix', prefix,
                '--no-paginate', '--region', config['region']]
        if token:
            args += ['--continuation-token', token]
        page = aws_json(args)
        count += len(page.get('Contents', []))
        size += sum(item['Size'] for item in page.get('Contents', []))
        token = page.get('NextContinuationToken')
        if not token:
            break
    result = {'s3_current_objects': count, 's3_current_logical_bytes': size,
            'scope': 'post-exit current versions; excludes noncurrent versions and incomplete multipart uploads',
            'at_utc': utc()}
    if config.get('database_path'):
        # Run after teardown only; recursive stat traffic must not perturb measured NFS traffic.
        path = config['database_path']
        result['efs_logical_bytes'] = int(command(['du', '-s', '-B1', '--apparent-size', path], timeout=120).split()[0])
        result['efs_allocated_bytes'] = int(command(['du', '-s', '-B1', path], timeout=120).split()[0])
    return result


def cloudwatch(config, start, end):
    queries = []
    if config.get('efs_filesystem_id'):
        for name in ('TotalIOBytes', 'MeteredIOBytes', 'DataReadIOBytes', 'DataWriteIOBytes',
                     'MetadataIOBytes', 'PercentIOLimit', 'PermittedThroughput'):
            queries.append(('AWS/EFS', name, [{'Name': 'FileSystemId', 'Value': config['efs_filesystem_id']}],
                            'Average' if name in ('PercentIOLimit', 'PermittedThroughput') else 'Sum'))
    if config.get('s3_metrics_filter_id'):
        bucket = config['storage'][5:].split('/', 1)[0]
        for name in ('AllRequests', 'GetRequests', 'PutRequests', '4xxErrors', '5xxErrors',
                     'BytesDownloaded', 'BytesUploaded'):
            queries.append(('AWS/S3', name, [{'Name': 'BucketName', 'Value': bucket},
                           {'Name': 'FilterId', 'Value': config['s3_metrics_filter_id']}], 'Sum'))
    specs = [{'Id': 'm' + str(i), 'MetricStat': {'Metric': {'Namespace': namespace,
              'MetricName': name, 'Dimensions': dimensions}, 'Period': 60, 'Stat': statistic},
              'ReturnData': True} for i, (namespace, name, dimensions, statistic) in enumerate(queries)]
    if not specs:
        return {'available': False, 'reason': 'No CloudWatch dimensions configured'}
    try:
        response = aws_json(['cloudwatch', 'get-metric-data', '--metric-data-queries', json.dumps(specs),
                             '--start-time', start, '--end-time', end, '--region', config['region']])
        return {'queries': specs, 'response': response, 'retrieved_at_utc': utc(),
                'scope': 'best-effort minute metrics; empty/delayed data is unavailable, not zero; EFS covers the whole filesystem; S3 filter coverage must be verified separately',
                's3_request_metrics': 'configured filter' if config.get('s3_metrics_filter_id') else 'N/A: no filter configured'}
    except (OSError, subprocess.SubprocessError) as error:
        return {'available': False, 'error': str(error)}


def run(config):
    metadata = validate(config)
    metadata['environment_check'] = check_environment(config)
    verify_fresh_storage(config)
    if 'relive' in metadata:
        relive_experiment.verify_table(config, metadata['relive'], aws_json)
        relive_experiment.verify_worker(config, aws_json)
    report = Path(config['report']).resolve()
    output = report.parent / 'observations'
    output.mkdir()
    write_json(output / 'configuration.json', metadata)
    events_path = report.with_name(report.name + '.events.jsonl')
    helpers = metadata.get('efs', {}).get('proxy_pids', [])
    observer = Observer(output / 'resources.jsonl.gz', config.get('efs_mount'), helpers,
                        config.get('interfaces', []))
    units, groups, terminal = {}, {}, {}
    budget = ServiceBudget(config['resources']['service'], helpers)
    started = time.monotonic()
    started_utc = utc()
    current_phase, phase_started = 'startup', started
    last_sample = last_guard = 0.0
    events = (output / 'supervisor.jsonl').open('x')
    def event(name, **fields):
        events.write(json.dumps({'event': name, 'at_utc': utc(),
                                'monotonic_nanos': time.monotonic_ns(), **fields}) + '\n')
        events.flush()
    def phase(name):
        nonlocal current_phase, phase_started
        current_phase, phase_started = name, time.monotonic()
        event('phase', phase=name)
    def observe(force=False):
        nonlocal last_sample
        now = time.monotonic()
        if not force and now - last_sample < config.get('sample_seconds', 1):
            return
        for role, unit in units.items():
            status = unit_status(unit)
            terminal[role] = status
            if status['ControlGroup']:
                groups[role] = str(Path('/sys/fs/cgroup') / status['ControlGroup'].lstrip('/'))
            else:
                groups.pop(role, None)
        observed_groups = dict(groups)
        if budget.path and budget.path.exists():
            observed_groups['service_total'] = str(budget.path)
        sample = observer.sample(current_phase, observed_groups)
        last_sample = now
        gap = sample['interval_seconds']
        if gap is not None and gap > config.get('maximum_sample_gap_seconds', 5 * config.get('sample_seconds', 1)):
            raise RuntimeError('Resource sampling gap exceeds its configured limit')
    def guard():
        nonlocal last_guard
        observe()
        if time.monotonic() - started > config['limits']['overall_seconds']:
            raise TimeoutError('Overall execution deadline')
        if time.monotonic() - last_guard < config.get('sample_seconds', 1):
            time.sleep(.1)
            return
        last_guard = time.monotonic()
        free = os.statvfs(output)
        if free.f_bavail * free.f_frsize < config.get('minimum_free_bytes', 10 * 1024**3):
            raise RuntimeError('Free disk limit')
        if Path(config['stop_file']).exists():
            raise RuntimeError('External stop requested')
        if 'maintenance' in units and (output / 'maintenance.exit.json').exists():
            raise RuntimeError('Relive maintenance exited before the service')
        if 'efs' in metadata and efs_identity(config['efs_mount'], config['efs_filesystem_id']) != metadata['efs']:
            raise RuntimeError('EFS mount or TLS proxy identity changed')
        for group in groups.values():
            path = Path(group) / 'memory.events'
            if path.exists():
                counters = dict(line.split() for line in path.read_text().splitlines())
                if int(counters.get('oom', 0)) or int(counters.get('oom_kill', 0)):
                    raise RuntimeError('Memory allocation/OOM event')
        time.sleep(0.1)
    def java(role):
        return [config['java'], '-Xmx' + config['resources'][role]['java_heap'],
                '-Xlog:gc*,safepoint:file=' + str(output / (role + '.gc.log')) + ':time,uptime,level,tags']
    failed = None
    try:
        event('begin')
        budget.open()
        config['service_slice'] = budget.slice
        write_json(output / 'service-budget.json', budget.describe())
        observe(True)
        port = metadata['service_port']
        with socket.socket() as probe:
            if probe.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError('Service port already in use')
        native = []
        if 'relive' in metadata:
            Path(metadata['relive']['database']).mkdir(parents=True, exist_ok=False)
        else:
            native.append('-Dsibench.' + metadata['backend'] + '.library=' + config['native_library'])
        units['service'] = launch(config, 'service', output, [*java('service'), *native, '-jar', config['jar'],
                                    'index-server', config['runtime'], config['service']])
        while True:
            guard()
            if (output / 'service.exit.json').exists():
                raise RuntimeError('Service exited before readiness')
            if time.monotonic() - phase_started > config['limits']['startup_seconds']:
                raise TimeoutError('Service startup deadline')
            if ' on port ' in (output / 'service.stdout.log').read_text():
                break
        if 'relive' in metadata:
            units['maintenance'] = launch(config, 'maintenance', output,
                                          [sys.executable, relive_experiment.__file__, str(output)])
        phase('preflight_and_baseline')
        units['replay'] = launch(config, 'replay', output, [*java('replay'), '-jar', config['jar'],
                                   'replay-service', config['runtime'], config['selector'], str(report),
                                   '--timing', str(output / 'replay-timing.json')])
        tail = EventTail(events_path)
        cutoff_epoch = None
        baseline_started = time.monotonic()
        while not (output / 'replay.exit.json').exists():
            guard()
            if (output / 'service.exit.json').exists():
                raise RuntimeError('Service exited during replay')
            for line in tail.poll():
                if line['event'] == 'phase_start':
                    phase(line['phase'])
                    window = line.get('client', {}).get('workload_window')
                    if window:
                        cutoff_epoch = datetime.datetime.fromisoformat(window['cutoff_at_utc'].replace('Z', '+00:00')).timestamp()
                elif line['event'] == 'admission_stopped':
                    phase(line['phase'] + '_drain')
            if current_phase == 'workload' and cutoff_epoch is not None and time.time() >= cutoff_epoch:
                phase('workload_tail')
            if current_phase in ('preflight_and_baseline', 'baseline', 'baseline_drain'):
                if time.monotonic() - baseline_started > config['limits']['baseline_seconds']:
                    raise TimeoutError('Baseline/preflight deadline')
        if json.loads((output / 'replay.exit.json').read_text())['exit_code'] != 0:
            raise RuntimeError('Replay failed; retain the first failure')
        result = json.loads(report.read_text())
        if result['status'] != 'passed':
            raise RuntimeError('Replay report did not pass')
        window = result['result']['workload']['dispatch']['workload_window']
        if window['stop_reason'] != 'duration_limit':
            raise RuntimeError('Early EOF is not a complete-duration experiment')
        phase('maintenance')
        while time.monotonic() - phase_started < config['limits']['maintenance_seconds']:
            guard()
            if (output / 'service.exit.json').exists():
                raise RuntimeError('Service exited during maintenance')
    except (Exception, KeyboardInterrupt) as error:
        failed = str(error) or type(error).__name__
        event('failure', error=failed)
    finally:
        phase('shutdown')
        # Drain maintenance before sealing. A successful close permits a final collection audit.
        for role in ('replay', 'service', 'maintenance'):
            if role not in units:
                continue
            unit = units[role]
            if role == 'service' and 'maintenance' in units and failed is None:
                try:
                    (output / 'maintenance.finish').touch(exist_ok=False)
                    deadline = time.monotonic() + config['limits']['shutdown_seconds']
                    while not (output / 'maintenance.drained').exists():
                        observe()
                        if (output / 'maintenance.exit.json').exists() or time.monotonic() > deadline:
                            raise RuntimeError('Maintenance failed to drain')
                        time.sleep(.1)
                except Exception as error:
                    failed = str(error) or type(error).__name__
                    event('shutdown_failure', role='maintenance', error=failed)
            try:
                if (role != 'maintenance' or failed) and not (output / (role + '.exit.json')).exists():
                    command(['systemctl', '--user', 'kill', '--kill-whom=main', '--signal=SIGTERM', unit])
                deadline = time.monotonic() + config['limits']['shutdown_seconds']
                while not (output / (role + '.exit.json')).exists():
                    observe()
                    if time.monotonic() > deadline:
                        raise TimeoutError('Unresolved shutdown: ' + role + '; do not start another run')
                    time.sleep(.1)
                observe(True)
                # The launcher captures cgroup totals before exiting; wait for the unit too.
                while unit_status(unit)['SubState'] == 'running':
                    if time.monotonic() > deadline:
                        raise TimeoutError('Launcher did not exit')
                    time.sleep(.1)
                terminal[role] = unit_status(unit)
                if role == 'maintenance' and failed is None:
                    if json.loads((output / 'maintenance.exit.json').read_text())['exit_code'] != 0:
                        raise RuntimeError('Relive maintenance or final collection audit failed')
                    if not (output / 'collection.json').is_file():
                        raise RuntimeError('Missing collection audit')
            except Exception as error:
                failed = failed or str(error)
                event('shutdown_failure', role=role, error=str(error))
        try:
            observe(True)
            if budget.path and budget.path.exists():
                write_json(output / 'service-budget-final.json', cgroup_sample(budget.path))
            budget.close()
        except Exception as error:
            failed = failed or str(error)
            event('budget_restore_failure', error=str(error))
        observer.close()
        event('processes_stopped', units=terminal)
        events.close()
    try:
        exits = {role: json.loads((output / (role + '.exit.json')).read_text())
                 for role in units if (output / (role + '.exit.json')).exists()}
        write_json(output / 'resource-summary.json', resource_summary(output / 'resources.jsonl.gz', exits))
    except Exception as error:
        failed = failed or str(error)
    if failed is None:
        try:
            stats_path = Path(metadata['statistics'])
            stats = [json.loads(line) for line in stats_path.read_text().splitlines()]
            closed = json.loads(stats_path.with_name(stats_path.name + '.closed.json').read_text())
            if not stats or not stats[-1]['statistics']['complete'] or 'error' in stats[-1] or not closed['complete']:
                raise RuntimeError('Incomplete final service / post-close measurements')
            records = [json.loads(line) for line in events_path.read_text().splitlines()]
            if records[-1]['event'] != 'replay_complete':
                raise RuntimeError('Missing final replay event')
            with (output / 'client-intervals.jsonl').open('x') as stream:
                for interval in client_intervals(records):
                    stream.write(json.dumps(interval) + '\n')
            with (output / 'service-intervals.jsonl').open('x') as stream:
                for interval in service_intervals(stats, records):
                    stream.write(json.dumps(interval) + '\n')
            write_json(output / 'storage-inventory.json', inventory(config))
            write_json(output / 'cloudwatch.json', cloudwatch(config, started_utc, utc()))
        except Exception as error:
            failed = str(error)
    write_json(output / 'outcome.json', {'status': 'failed' if failed else 'passed',
               'error': failed, 'finished_at_utc': utc(), 'units': terminal,
               'scope': 'one observed run; resource and request measurements retain their recorded scope'})
    if failed:
        raise RuntimeError(failed)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == '--child':
        return child(sys.argv[2], sys.argv[4:])
    if len(sys.argv) > 1 and sys.argv[1] == '--environment-probe':
        print(json.dumps(environment_probe(sys.argv[2], sys.argv[3])))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('configuration', type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--check', action='store_true', help='local read-only preflight, no service starts')
    mode.add_argument('--check-environment', action='store_true',
                      help='bounded systemd environment check; no backend starts, allowed with STOP present')
    args = parser.parse_args()
    config = json.loads(args.configuration.read_text())
    if args.check_environment:
        print(json.dumps(check_environment(config)))
    elif args.check:
        metadata = validate(config)
        print(json.dumps({'status': 'local_preflight_passed', 'backend': metadata['backend']}))
    else:
        with Path(config['lock_file']).open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            run(config)
    return 0


if __name__ == '__main__':
    sys.exit(main())
