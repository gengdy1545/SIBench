"""Verify replay evidence at publication and when reading a saved comparison."""
import hashlib
import json
import re


IDENTITY = ('index_binding', 'workload_trace_sha256', 'baseline_trace_sha256', 'last_source_version',
            'value_kind', 'write_ack', 'wal', 'replay_configuration')


def _sidecar(path, suffix, digest, label):
    data = path.with_name(path.name + suffix).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f'Mismatched {label} digest for {path}')
    return json.loads(data)


def _count(record, key):
    value = record[key]
    if type(value) is not int or value < 0:
        raise ValueError(f'Invalid replay count {key}')
    return value


def _read_replay(path):
    data = path.read_bytes()
    report = json.loads(data)
    if report.get('status') != 'passed':
        raise ValueError(f'Replay did not pass: {path}')
    manifest = _sidecar(path, '.index-manifest.json', report.get('index_manifest_sha256'),
                        'index manifest')
    execution = manifest.get('execution')
    if (execution not in ('observed', 'standalone') or
            (execution == 'observed') != ('observation_id' in manifest) or
            (execution == 'observed' and not manifest['observation_id'])):
        raise ValueError(f'Invalid replay execution identity: {path}')
    if (any(manifest.get(key) is None for key in IDENTITY) or
            any(not re.fullmatch('[0-9a-f]{64}', manifest[key])
                for key in ('baseline_trace_sha256', 'workload_trace_sha256'))):
        raise ValueError(f'Incomplete comparison identity: {path}')
    config = manifest['replay_configuration']
    preflight = report['preflight']
    if (preflight['status'] != 'trace_integrity_and_supply_valid' or
            preflight['configuration'] != config):
        raise ValueError(f'Inconsistent replay preflight: {path}')
    result = report['result']
    service = result['service']
    if (service['name'] != manifest['backend'] or service['wal'] is not manifest['wal'] or
            service['writeAck'] != manifest['write_ack'] or
            service['valueKind'].lower() != manifest['value_kind']):
        raise ValueError(f'Inconsistent service identity: {path}')
    for phase in ('baseline', 'workload'):
        summary = result[phase]
        dispatch = summary['dispatch']
        if dispatch['latency_unit'] != 'rpc':
            raise ValueError(f'Replay latency must be measured per RPC: {path}')
        if _count(dispatch, 'completed_operations') != _count(summary, 'operations'):
            raise ValueError(f'Inconsistent {phase} coverage: {path}')
    workload = result['workload']
    dispatch = workload['dispatch']
    if _count(manifest, 'last_source_version') != _count(dispatch, 'last_resolved_version'):
        raise ValueError(f'Inconsistent version coverage: {path}')
    window = dispatch.get('workload_window')
    if 'workload_limit' in config:
        limit = config['workload_limit']
        duration = _count(limit, 'duration_seconds')
        if (not window or not duration or not _count(limit, 'drain_timeout_seconds') or
                window['stop_reason'] != 'duration_limit' or window['window_seconds'] != duration or
                window['duration_seconds'] != duration or
                window['drain_timeout_seconds'] != limit['drain_timeout_seconds']):
            raise ValueError(f'Incomplete or inconsistent timed workload: {path}')
        completed = _count(window, 'completed_operations')
        if completed + _count(window, 'completed_after_window_operations') != workload['operations']:
            raise ValueError(f'Inconsistent timed operation coverage: {path}')
        if (window['operations_per_second'] != completed / duration or
                workload['operations_per_second'] != window['operations_per_second']):
            raise ValueError(f'Inconsistent timed throughput: {path}')
    elif window is not None or execution == 'observed':
        raise ValueError(f'Missing workload limit: {path}')
    return report, manifest, hashlib.sha256(data).hexdigest()


def verify_observation(path, metadata, jar_sha256):
    """Bind a finished JVM's artifacts to the supervisor's preflight and planned run."""
    report, manifest, digest = _read_replay(path)
    if manifest.get('observation_id') != metadata['observation_id']:
        raise ValueError('Replay observation identity differs from this run')
    if manifest['replay_configuration']['workload_limit'] != metadata['workload_limit']:
        raise ValueError('Replay workload limit differs from the planned workload limit')
    if manifest['build_sha256'] != jar_sha256:
        raise ValueError('Replay build differs from the configured jar')
    baseline = _sidecar(path, '.baseline.json', report.get('baseline_sha256'), 'baseline')
    if (baseline.get('status') != 'baseline_passed' or
            baseline['build_sha256'] != jar_sha256 or
            baseline['index_binding'] != manifest['index_binding'] or
            baseline['preflight'] != report['preflight'] or
            baseline['service'] != report['result']['service'] or
            baseline['result'] != report['result']['baseline']):
        raise ValueError(f'Incomplete or inconsistent baseline report: {path}')
    return {'.baseline.json': report['baseline_sha256'],
            '.index-manifest.json': report['index_manifest_sha256'], '': digest}


def load_published(path):
    """A copied observed report still requires its own successful supervisor outcome."""
    report, manifest, digest = _read_replay(path)
    if manifest['execution'] == 'observed':
        outcome_path = path.parent / 'observations' / 'outcome.json'
        outcome = json.loads(outcome_path.read_bytes()) if outcome_path.is_file() else {}
        if (outcome.get('status') != 'passed' or outcome.get('report_sha256') != digest or
                outcome.get('observation_id') != manifest['observation_id']):
            raise ValueError(f'Observed experiment did not pass for this report: {outcome_path}')
    identity = {key: manifest[key] for key in IDENTITY}
    # A faster backend can complete a longer prefix of the same timed input.
    if 'workload_limit' in identity['replay_configuration']:
        del identity['last_source_version']
    return report, identity, digest
