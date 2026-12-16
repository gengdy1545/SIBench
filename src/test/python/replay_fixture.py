"""Small independent replay artifact set shared by publication and plotting tests."""
import hashlib
import json


def write_replay(path, version, *, timed=True, duration=1800, reason='duration_limit',
                 observation_id=None):
    def sidecar(suffix, value):
        data = json.dumps(value).encode()
        path.with_name(path.name + suffix).write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    path.parent.mkdir(parents=True, exist_ok=True)
    config = {'client_count': 64}
    baseline = dict(operations=2, operations_per_second=2.0,
                    dispatch=dict(latency_unit='rpc', completed_operations=2))
    service = dict(name='slatedb', wal=True, writeAck='ACK_WAL', valueKind='ROW_ID')
    dispatch = dict(latency_unit='rpc', completed_operations=101, last_resolved_version=version)
    if timed:
        config['workload_limit'] = dict(duration_seconds=duration, drain_timeout_seconds=600)
        dispatch['workload_window'] = dict(**config['workload_limit'], stop_reason=reason,
            window_seconds=duration, completed_operations=100, completed_after_window_operations=1,
            operations_per_second=100/duration)
    preflight = dict(status='trace_integrity_and_supply_valid', configuration=config)
    manifest = dict(index_binding='same-input', workload_trace_sha256='a'*64,
                    baseline_trace_sha256='b'*64, last_source_version=version,
                    value_kind='row_id', write_ack='ACK_WAL', wal=True, replay_configuration=config,
                    build_sha256='c'*64, backend='slatedb', execution='standalone')
    if observation_id is not None:
        manifest.update(execution='observed', observation_id=observation_id)
    completed = dict(status='baseline_passed', index_binding=manifest['index_binding'],
                     build_sha256=manifest['build_sha256'], result=baseline,
                     preflight=preflight, service=service)
    report = dict(status='passed', preflight=preflight,
                  result=dict(baseline=baseline, service=service, workload=dict(
                      operations=101, operations_per_second=100/duration, dispatch=dispatch)),
                  index_manifest_sha256=sidecar('.index-manifest.json', manifest),
                  baseline_sha256=sidecar('.baseline.json', completed))
    path.write_text(json.dumps(report))
    return path
