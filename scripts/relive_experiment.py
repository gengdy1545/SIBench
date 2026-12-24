"""Storage checks and serial maintenance for an observed, single-shard Relive run."""
import base64
from collections import Counter
import datetime
import hashlib
import json
import math
from pathlib import Path
import re
import signal
import subprocess
import sys
import time


def worker_arguments(settings):
    if 'lambda_worker' not in settings:
        return []
    worker = settings['lambda_worker']
    limits = {'parallelism': 64, 'attempts': 5, 'range_bytes': 2**63 - 1}
    optional = {'invocation_timeout_ms': 3_600_000}
    required = {'function', *limits}
    if (not isinstance(worker, dict) or not required <= set(worker)
            or not set(worker) <= (required | set(optional))
            or not isinstance(worker['function'], str)
            or not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}:[1-9][0-9]*', worker['function'])
            or any(type(worker[k]) is not int or not 1 <= worker[k] <= limit for k, limit in limits.items())
            or any(k in worker and (type(worker[k]) is not int or not 1 <= worker[k] <= limit)
                   for k, limit in optional.items())):
        raise ValueError('Specify a versioned Lambda worker and bounded execution settings')
    args = ['--lambda', worker['function'], '--parallelism', str(worker['parallelism']),
            '--range-bytes', str(worker['range_bytes']), '--attempts', str(worker['attempts'])]
    if 'invocation_timeout_ms' in worker:
        args += ['--invocation-timeout-ms', str(worker['invocation_timeout_ms'])]
    return args


def configuration(config, service, aws):
    import yaml
    root = Path(config['repository'])
    client_path = (root / service['client']).resolve()
    client = yaml.safe_load(client_path.read_text())
    if len(client['shards']) != 1 or type(service['clients']) is not int or service['clients'] < 1:
        raise ValueError('Require one Relive shard and positive client count')
    db, store = client['metastore'], client['object_store']
    region = config['region']
    if db['backend'] != 'dynamodb' or any(x['region'] != region for x in (db, store)):
        raise ValueError('Relive requires DynamoDB and S3 in the experiment region')
    for settings, provider in ((db, 'dynamodb'), (store, 's3')):
        if settings['endpoint'].rstrip('/') != f'https://{provider}.{region}.amazonaws.com':
            raise ValueError('Relive endpoint differs from inventoried AWS region')
        for key in ('access_key_env', 'secret_key_env', 'session_token_env'):
            if settings.get(key) != aws.get(key):
                raise ValueError('Relive and replay must agree on the AWS credential variable names')
    if config['storage'] != f"s3://{store['bucket']}/{store['prefix']}/":
        raise ValueError('Relive S3 prefix differs from inventory')
    if not all(Path(p).is_absolute() for p in (client['cfs_root'], config['database_path'])):
        raise ValueError('Use an absolute Relive CFS directory')
    maintenance = config['relive']
    worker_arguments(maintenance)
    jar = Path(maintenance['compactor_jar'])
    if not jar.is_absolute() or not jar.is_file() or not maintenance['table_id']:
        raise ValueError('Missing compiler output or dedicated DynamoDB table ID')
    interval, timeout = maintenance['interval_seconds'], maintenance['timeout_seconds']
    runtime_ms = client.get('maintenance', {}).get('max_runtime_ms', 600000)
    if not math.isfinite(interval) or interval <= 0 or not 1 <= runtime_ms / 1000 < timeout < config['limits']['shutdown_seconds']:
        raise ValueError('Bound maintenance and allow time for shutdown')
    if not re.fullmatch(r'[1-9][0-9]*[mMgG]', maintenance['java_heap']):
        raise ValueError('Specify a positive maintenance heap in MiB or GiB')
    return {'client': str(client_path), 'clients': service['clients'], 'index': client['index'],
            'shard': client['shards'][0], 'database': client['cfs_root'], 'table': db['table'],
            'namespace': db['namespace'], 'client_sha256': hashlib.sha256(client_path.read_bytes()).hexdigest()}


def check_mount(identity):
    flags = set(identity['mount']['options'].split(','))
    if not {'rw', 'hard'} <= flags or flags.intersection(
            {'ro', 'soft', 'softerr', 'noac', 'lookupcache=none', 'actimeo=0'}):
        raise ValueError('Relive needs a writable hard NFS mount with attribute and lookup caches')


def verify_table(config, identity, aws_json):
    """Require a caller-provisioned table and unused catalog and shard partitions."""
    common = ['--region', config['region'], '--table-name', identity['table']]
    table = aws_json(['dynamodb', 'describe-table', *common])['Table']
    if table['TableId'] != config['relive']['table_id'] or table['TableStatus'] != 'ACTIVE':
        raise ValueError('Relive table identity or status mismatch')
    if {i['KeyType']: i['AttributeName'] for i in table['KeySchema']} != {'HASH': 'pk', 'RANGE': 'sk'}:
        raise ValueError('Unexpected metadata schema')
    types = {i['AttributeName']: i['AttributeType'] for i in table['AttributeDefinitions']}
    if types.get('pk') != 'S' or types.get('sk') != 'S':
        raise ValueError('Relive requires string metadata keys')
    catalog = identity['namespace'] + '#' + identity['index']
    for partition in (catalog, catalog + '#' + identity['shard']):
        page = aws_json(['dynamodb', 'query', *common, '--consistent-read', '--no-paginate',
                         '--limit', '1', '--select', 'COUNT', '--key-condition-expression', 'pk = :pk',
                         '--expression-attribute-values', json.dumps({':pk': {'S': partition}})])
        if page['Count'] or page.get('LastEvaluatedKey'):
            raise ValueError('Refusing existing Relive metadata')


def verify_worker(config, aws_json):
    settings = config['relive']
    if not worker_arguments(settings):
        return
    worker = settings['lambda_worker']
    result = aws_json(['lambda', 'get-function-configuration', '--region', config['region'],
                       '--function-name', worker['function'], '--query',
                       '[State,CodeSha256,Handler,Environment.Variables.RELIVE_BUCKET,Environment.Variables.RELIVE_PREFIX]'])
    digest = hashlib.sha256(Path(settings['compactor_jar']).read_bytes()).digest()
    if (result[:3] != ['Active', base64.b64encode(digest).decode(), 'org.relive.compactor.MaintenanceHandler']
            or config['storage'] != f's3://{result[3]}/{result[4]}/'):
        raise ValueError('Lambda worker identity, code or storage mismatch')


def collection_summary(report):
    """Describe reclaimable EFS bytes separately from unverified S3 candidates."""
    plan = report['collection']
    if plan['generation'] != report['generation'] or plan['eligible'] < plan['unchecked']:
        raise ValueError('Collection generation or candidate totals disagree')
    segments = report['segments']
    if segments['active'] or segments['ready'] or report['staleSegments']:
        raise ValueError('Unsealed Relive segments at shutdown')
    if min(plan[k] for k in ('eligible', 'eligibleBytes', 'unchecked', 'protectedByGrace',
                             'referenced', 'absent', 'orphans', 'orphanBytes', 'inProgress')) < 0:
        raise ValueError('Invalid collection counts')
    candidates = (plan['eligible'] + plan['protectedByGrace'] + plan['referenced'] +
                  plan['absent'] + plan['orphans'] + plan['inProgress'])
    files = plan['files']
    if len(files) != min(256, candidates):
        raise ValueError('Incomplete collection plan')
    layers = Counter(file['file'].split(':', 1)[0] for file in files)
    return {'generation': plan['generation'], 'grace_ms': plan['graceMillis'],
            'segments': segments, 'level0': report['level0'], 'level1': report['level1'],
            'listed_by_layer': dict(layers), 'omitted_candidates': candidates - len(files),
            'note': plan.get('note'),
            'eligible_efs_files': plan['eligible'] - plan['unchecked'],
            'eligible_efs_bytes': plan['eligibleBytes'], 'unchecked_l1_objects': plan['unchecked'],
            'protected_by_grace': plan['protectedByGrace'], 'still_referenced': plan['referenced'],
            'missing_retired': plan['absent'], 'backfilled': plan['backfilled'],
            'orphan_files': plan['orphans'], 'orphan_bytes': plan['orphanBytes'],
            'in_progress': plan['inProgress'], 'metadata': plan['metadata'],
            'scope': 'Plan only. No files deleted. Candidate list may be truncated. L1 bytes unknown.'}


def round_report(raw, shard):
    reports = [json.loads(line) for line in raw.splitlines() if line.strip()]
    if len(reports) != 1 or reports[0]['shard'] != shard:
        raise ValueError('Expected one maintenance report for the configured shard')
    report = reports[0]
    if report.get('failure') or not report['leased']:
        raise RuntimeError('Relive maintenance failed or could not acquire lease')
    return report


def maintain(output):
    """Run in the service slice. Drain before close, then audit without triggering more flushes."""
    metadata = json.loads((output / 'configuration.json').read_text())
    config, identity = metadata['configuration'], metadata['relive']
    settings = config['relive']
    command = [config['java'], '-Xmx' + settings['java_heap'], '-jar', settings['compactor_jar'],
               identity['client'], '--shard', identity['shard']]
    def run_round(audit):
        if hashlib.sha256(Path(identity['client']).read_bytes()).hexdigest() != identity['client_sha256']:
            raise ValueError('Relive client settings changed during the run')
        started = time.monotonic()
        utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
        extra = ['--no-flush', '--no-lower', '--no-checkpoint', '--plan-collection'] if audit else worker_arguments(settings)
        try:
            proc = subprocess.run([*command, *extra], text=True, stdout=subprocess.PIPE,
                                  timeout=settings['timeout_seconds'])
        except subprocess.TimeoutExpired as error:
            print(json.dumps({'started_utc': utc, 'duration_s': time.monotonic()-started,
                              'audit': audit, 'timeout': True,
                              'partial_report': (error.stdout or b'').decode(errors='replace')}), flush=True)
            raise
        print(json.dumps({'started_utc': utc, 'duration_s': time.monotonic()-started, 'audit': audit,
                          'exit_code': proc.returncode, 'report': proc.stdout}), flush=True)
        proc.check_returncode()
        report = round_report(proc.stdout, identity['shard'])
        if not audit and 'lambda_worker' in settings:
            for task in report['tasks']:
                phases = task['phases']
                if not 1 <= phases.get('worker_tasks', 0) <= phases.get('worker_calls', 0):
                    raise ValueError('Missing Lambda execution counters')
        return report
    closing = output / 'maintenance.finish'
    while not closing.exists():
        next_start = time.monotonic() + settings['interval_seconds']
        run_round(False)
        while not closing.exists() and time.monotonic() < next_start:
            time.sleep(min(.25, max(0, next_start-time.monotonic())))
    (output / 'maintenance.drained').touch(exist_ok=False)
    deadline = time.monotonic() + config['limits']['shutdown_seconds']
    while not (output / 'service.exit.json').exists():
        if time.monotonic() >= deadline:
            raise TimeoutError('Service did not close before collection')
        time.sleep(.25)
    closed = json.loads(Path(metadata['statistics'] + '.closed.json').read_text())
    if not closed['complete'] or closed['engine']['seal_failures'] or closed['engine']['clients'] != identity['clients']:
        raise RuntimeError('Missing client shutdown or failed seal')
    result = collection_summary(run_round(True))
    with (output / 'collection.json').open('x') as f:
        json.dump(result, f, indent=2)


if __name__ == '__main__':
    # Raising through subprocess.run terminates and reaps the current compactor on cancellation.
    def cancel(signum, frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, cancel)
    maintain(Path(sys.argv[1]))
