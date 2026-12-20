"""Optional cost observations for index matrices, independent of execution stop conditions."""
import json
import math
from pathlib import Path


def latest_json_record(path, event_names=None):
    """Read the newest newline-terminated record, optionally matching an event.

    Work backwards in chunks until a whole record is available. An unfinished final
    line is ignored. Malformed complete records raise instead of hiding damaged evidence.
    """
    try:
        stream = Path(path).open('rb')
    except FileNotFoundError:
        return None
    with stream:
        position = stream.seek(0, 2)
        fragments = []
        unfinished = True
        while position:
            size = min(position, 64 * 1024)
            position -= size
            stream.seek(position)
            pieces = stream.read(size).split(b'\n')
            for piece in reversed(pieces[1:]):
                fragments.append(piece)
                if unfinished:
                    unfinished = False
                else:
                    record = json.loads(b''.join(reversed(fragments)))
                    if event_names is None or record.get('event') in event_names:
                        return record
                fragments = []
            fragments.append(pieces[0])
        if not unfinished:
            record = json.loads(b''.join(reversed(fragments)))
            if event_names is None or record.get('event') in event_names:
                return record
    return None


def nfs_counters(mount='/mnt/efs'):
    result = {}
    mounted = False
    for line in Path('/proc/self/mountstats').read_text().splitlines():
        if line.startswith('device '):
            if mounted:
                break
            mounted = f' mounted on {mount} with fstype nfs4 ' in line
        if mounted:
            key, separator, tail = line.strip().partition(':')
            if separator and key.isupper() and tail.strip():
                result[key] = tuple(map(int, tail.split()))
    if 'READ' not in result or 'WRITE' not in result:
        raise ValueError('Missing NFS READ/WRITE counters')
    return result


def nfs_usage(before, after):
    read = write = payload_written = 0
    for operation, values in after.items():
        old = before.get(operation, (0,) * len(values))
        count, transmissions, _, sent, received, *_ = (a-b for a, b in zip(values, old))
        if min(count, transmissions, sent, received) < 0:
            raise ValueError('NFS mount counters reset')
        minimum = 4096
        if operation in ('READ', 'WRITE'):
            minimum = 32768
        estimate = sent + received + max(count, transmissions) * minimum
        if operation == 'READ':
            read += estimate
        else:
            write += estimate
        if operation == 'WRITE':
            payload_written += sent
    return read, write, payload_written


def price(prices, name):
    value = prices[name]
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError('Invalid price: ' + name)
    return value


def observe_costs(stats_path, before, previous, prices, elapsed_seconds, prior_spend,
                  *, final=False, mount='/mnt/efs'):
    """Return an estimate or explicit unavailability, without changing run state.

    The caller carries the returned state between groups. A missing previous state
    keeps the matrix total unavailable. Prices and assumptions belong to run settings.
    """
    try:
        if previous is None:
            raise ValueError('A previous group has no complete cost estimate')
        path = Path(stats_path)
        if final:
            latest = json.loads(path.with_name(path.name + '.closed.json').read_text())
            if not latest['complete']:
                raise ValueError('Incomplete post-close statistics')
        else:
            latest = latest_json_record(path)
        if latest is None:
            raise ValueError('No complete service statistics record available')
        operations = latest['engine']['object_requests']
        scope = latest['engine']['object_request_measurement']['scope']
        if scope == 'rocksdb_cloud_sdk_callbacks' and (
                before is None or not {'READ', 'WRITE'} <= before.keys()):
            raise ValueError('Missing EFS starting NFS counters for RocksDB-Cloud')
        cost = 0
        for kind, values in operations.items():
            rate = price(prices, 's3_tier2_request' if kind == 'read' else 's3_tier1_request')
            cost += 2 * values['requests'] * rate
        current = previous.copy()
        current['s3_requests'] += cost
        current['s3_written'] += operations['write']['bytes']
        if before is not None:
            read, write, payload = nfs_usage(before, nfs_counters(mount))
            current['efs_io'] += (
                read * price(prices, 'efs_read_gb') + write * price(prices, 'efs_write_gb')
            ) / 10**9
            current['efs_written'] += payload
        storage = (current['efs_written'] * price(prices, 'efs_storage_gb_month')
                   + current['s3_written'] * price(prices, 's3_storage_gb_month')) / 10**9 * 7 / 30
        ec2 = elapsed_seconds / 3600 * price(prices, 'ec2_hour')
        total = prior_spend + ec2 + current['efs_io'] + current['s3_requests'] + storage
        if not math.isfinite(total) or total < 0:
            raise ValueError('Invalid cost estimate')
        return {
            'available': True, 'estimated_usd': total, 'ec2_usd': ec2,
            'efs_io_usd': current['efs_io'], 's3_requests_usd': current['s3_requests'],
            'storage_reserve_usd': storage, 's3_scope': scope,
            'statistics_time_millis': latest.get('time_millis'),
            'closed_at_utc': latest.get('finished_at_utc'), 'state': current,
        }
    except Exception as error:
        # Optional accounting cannot stop replay. Preserve unavailability for the caller.
        return {'available': False, 'estimated_usd': None, 'state': None,
                'error': str(error) or type(error).__name__}
