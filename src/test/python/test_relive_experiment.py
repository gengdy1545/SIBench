import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[3] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
import relive_experiment as relive

spec = importlib.util.spec_from_file_location('index_observed', SCRIPTS / 'run-index-experiment.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class ReliveExperimentTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = root = Path(work.name).resolve()
        self.client = root / 'client.yaml'
        self.backend = {'backend': 'relive', 'client': str(self.client), 'clients': 8, 'port': 50551}
        self.doc = {'index': 'fixture', 'shards': ['a'], 'cfs_root': str(root/'efs'/'fresh'),
                    'maintenance': {'max_runtime_ms': 30000},
                    'metastore': {'backend': 'dynamodb', 'namespace': 'run', 'table': 'isolated',
                                  'region': 'us-east-2', 'endpoint': 'https://dynamodb.us-east-2.amazonaws.com'},
                    'object_store': {'bucket': 'fixture', 'prefix': 'work/run', 'region': 'us-east-2',
                                     'endpoint': 'https://s3.us-east-2.amazonaws.com'}}
        self.client.write_text(json.dumps(self.doc))
        self.settings = {'compactor_jar': str(root/'compactor.jar'), 'table_id': 'abc',
                         'interval_seconds': 30, 'timeout_seconds': 60, 'java_heap': '256m'}
        (root/'compactor.jar').touch()
        self.config = {'repository': str(root), 'java': '/java', 'jar': str(root/'compactor.jar'),
                       'runtime': str(root/'runtime.yaml'), 'service': str(root/'service.yaml'),
                       'storage': 's3://fixture/work/run/', 'environment_script': str(root/'test.sh'),
                       'region': 'us-east-2', 'report': str(root/'report.json'),
                       'stop_file': str(root/'STOP'), 'lock_file': str(root/'lock'),
                       'database_path': self.doc['cfs_root'],
                       'efs_mount': str(root/'efs'), 'efs_filesystem_id': 'fs-test', 'relive': self.settings,
                       'resources': {'service': {'cpus': '0', 'cpu_quota': '100%', 'memory_max': '1G'},
                                     'replay': {'cpus': '1'}},
                       'limits': {'startup_seconds': 5, 'baseline_seconds': 30, 'overall_seconds': 180,
                                  'maintenance_seconds': 10, 'shutdown_seconds': 90}}
        (root/'test.sh').touch()
        (root/'runtime.yaml').write_text(json.dumps({
            'target': {'service': {'endpoint': '127.0.0.1:50551'}},
            'replay': {'workload_limit': {'duration_seconds': 20, 'drain_timeout_seconds': 10}},
            'object_storage': {'aws': {'region': 'us-east-2', 'endpoint': 'https://s3.us-east-2.amazonaws.com'}}}))
        (root/'service.yaml').write_text(json.dumps({'service': self.backend,
                                                    'execution': {'statistics': str(root/'stats.jsonl')}}))
        self.report = {'shard': 'a', 'generation': 17, 'leased': True, 'staleSegments': [],
                       'level0': {'runs': 2, 'bytes': 100}, 'level1': {'runs': 3, 'bytes': 400},
                       'segments': {'active': 0, 'ready': 0, 'sealed': 3},
                       'collection': {'generation': 17, 'graceMillis': 900000, 'eligible': 4,
                                      'eligibleBytes': 120, 'unchecked': 2, 'referenced': 0,
                                      'absent': 0, 'protectedByGrace': 1, 'backfilled': 1,
                                      'orphans': 1, 'orphanBytes': 50, 'inProgress': 1, 'metadata': {},
                                      'files': [{'file': 'segment:abc'}, {'file': 'l0:def'}, {'file': 'l1:ghi'},
                                                {'file': 'l1:jkl'}, {'file': 'l0:mno'}, {'file': 'segment:pqr'},
                                                {'file': 'segment:stu'}]}}

    def validate(self):
        with patch.object(runner, 'topology', return_value={0: (0, 0), 1: (0, 1)}), \
             patch.object(runner, 'efs_identity', return_value={'proxy_pids': [1],
                          'mount': {'options': 'rw,hard,vers=4.1'}}), \
             patch.object(runner, 'command', side_effect=['fixture-commit', '']):
            return runner.validate(self.config)

    def test_embedded_client_identity_and_fresh_path(self):
        meta = self.validate()
        self.assertEqual(8, meta['relive']['clients'])
        self.assertIn(str(self.client), meta['files_sha256'])
        self.assertIn(self.settings['compactor_jar'], meta['files_sha256'])
        self.assertEqual([1], meta['efs']['proxy_pids'])
        Path(self.doc['cfs_root']).mkdir(parents=True)
        with self.assertRaisesRegex(ValueError, 'fresh path'):
            self.validate()

    def test_inventory_must_match_storage(self):
        self.config['storage'] = 's3://fixture/old/'
        with self.assertRaisesRegex(ValueError, 'prefix'):
            self.validate()
        self.config['storage'] = 's3://fixture/work/run/'
        self.doc['metastore']['endpoint'] = 'http://localhost:8000'
        self.client.write_text(json.dumps(self.doc))
        with self.assertRaisesRegex(ValueError, 'endpoint'):
            self.validate()

    def test_table_mismatch_and_used_partition(self):
        db = self.validate()['relive']
        active = {'Table': {'TableId': 'abc', 'TableStatus': 'ACTIVE', 'AttributeDefinitions': [
            {'AttributeName': 'pk', 'AttributeType': 'S'}, {'AttributeName': 'sk', 'AttributeType': 'S'}], 'KeySchema': [
            {'AttributeName': 'pk', 'KeyType': 'HASH'}, {'AttributeName': 'sk', 'KeyType': 'RANGE'}]}}
        with self.assertRaisesRegex(ValueError, 'identity'):
            relive.verify_table(self.config, db, lambda args: {'Table': {'TableId': 'other'}})
        attempts = iter([active, {'Count': 0}, {'Count': 1}])
        with self.assertRaisesRegex(ValueError, 'existing'):
            relive.verify_table(self.config, db, lambda args: next(attempts))

    def test_refuse_uncached_or_soft_mount(self):
        for option in ('noac', 'lookupcache=none', 'actimeo=0', 'soft', 'ro'):
            with self.assertRaisesRegex(ValueError, 'mount'):
                relive.check_mount({'mount': {'options': 'rw,hard,' + option}})

    def test_compactor_runtime_and_credential_mismatch(self):
        self.settings['timeout_seconds'] = 30
        with self.assertRaisesRegex(ValueError, 'maintenance'):
            self.validate()
        self.settings['timeout_seconds'] = 60
        self.doc['metastore']['access_key_env'] = 'UNEXPECTED'
        self.client.write_text(json.dumps(self.doc))
        with self.assertRaisesRegex(ValueError, 'credential'):
            self.validate()

    def test_lambda_worker_requires_a_pinned_artifact_and_bounded_options(self):
        self.assertEqual([], relive.worker_arguments(self.settings))
        worker = {'function': 'job:3', 'parallelism': 2, 'attempts': 3, 'range_bytes': 131072}
        self.settings['lambda_worker'] = worker
        self.assertEqual(['--lambda', 'job:3', '--parallelism', '2', '--range-bytes', '131072',
                          '--attempts', '3'], relive.worker_arguments(self.settings))
        self.settings['lambda_worker'] = dict(worker, invocation_timeout_ms=930000)
        self.assertEqual(['--lambda', 'job:3', '--parallelism', '2', '--range-bytes', '131072',
                          '--attempts', '3', '--invocation-timeout-ms', '930000'],
                         relive.worker_arguments(self.settings))
        self.settings['lambda_worker'] = worker
        result = ['Active', '47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=',
                  'org.relive.compactor.MaintenanceHandler', 'fixture', 'work/run']
        relive.verify_worker(self.config, lambda args: result)
        for i in range(len(result)):
            with self.assertRaisesRegex(ValueError, 'Lambda worker'):
                relive.verify_worker(self.config, lambda args: result[:i] + ['other'] + result[i+1:])
        for key, wrong in [('function', 'job'), ('function', 'job:live'), ('attempts', 0), ('parallelism', True),
                           ('range_bytes', -1), ('invocation_timeout_ms', 0), ('invocation_timeout_ms', 3600001),
                           ('unexpected', 1)]:
            self.settings['lambda_worker'] = dict(worker, **{key: wrong})
            with self.assertRaisesRegex(ValueError, 'Lambda worker'):
                self.validate()

    def test_maintenance_charged_to_service(self):
        self.config['service_slice'] = 'fixture.slice'
        with patch.object(runner, 'command') as invoke:
            runner.launch(self.config, 'maintenance', self.root, ['compactor'], 'fixture.service')
        args = invoke.call_args.args[0]
        self.assertIn('--unit=fixture.service', args)
        self.assertIn('--slice=fixture.slice', args)
        self.assertIn('--property=CPUAffinity=0', args)
        self.assertIn('--property=MemoryMax=1G', args)

    def test_lease_failure_and_wrong_shard(self):
        for report in (dict(self.report, leased=False), dict(self.report, failure='timeout'),
                       dict(self.report, shard='other')):
            with self.assertRaises((RuntimeError, ValueError)):
                relive.round_report(json.dumps(report), 'a')

    def test_retirement_never_counts_unverified_objects_as_efs(self):
        result = relive.collection_summary(self.report)
        self.assertEqual(0, result['omitted_candidates'])
        self.assertEqual({'segment': 3, 'l0': 2, 'l1': 2}, result['listed_by_layer'])
        self.assertEqual((2, 120, 2, 1), tuple(result[k] for k in
            ('eligible_efs_files', 'eligible_efs_bytes', 'unchecked_l1_objects', 'orphan_files')))
        self.report['segments']['ready'] = 1
        with self.assertRaisesRegex(ValueError, 'Unsealed'):
            relive.collection_summary(self.report)

    def test_truncated_list_does_not_limit_totals(self):
        plan = self.report['collection']
        plan['eligible'] = 300
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            relive.collection_summary(self.report)
        plan['files'] = [{'file': 'segment:' + str(i)} for i in range(256)]
        result = relive.collection_summary(self.report)
        self.assertEqual(47, result['omitted_candidates'])
        self.assertEqual(298, result['eligible_efs_files'])

    def test_audit_follows_close_and_never_runs_a_mutating_compaction(self):
        meta = self.validate()
        (self.root/'configuration.json').write_text(json.dumps(meta))
        (self.root/'maintenance.finish').touch()
        (self.root/'service.exit.json').touch()
        closed = {'complete': True, 'engine': {'clients': 8, 'seal_failures': 0}}
        Path(meta['statistics']+'.closed.json').write_text(json.dumps(closed))
        result = subprocess.CompletedProcess([], 0, stdout=json.dumps(self.report))
        with patch.object(relive.subprocess, 'run', return_value=result) as run, patch('builtins.print'):
            relive.maintain(self.root)
        self.assertEqual(['--no-flush', '--no-lower', '--no-checkpoint', '--plan-collection'],
                         run.call_args.args[0][-4:])
        self.assertTrue((self.root/'collection.json').is_file())

    def test_close_failure_blocks_audit(self):
        meta = self.validate()
        (self.root/'configuration.json').write_text(json.dumps(meta))
        (self.root/'maintenance.finish').touch()
        (self.root/'service.exit.json').touch()
        Path(meta['statistics']+'.closed.json').write_text(json.dumps({'complete': False}))
        with patch.object(relive.subprocess, 'run') as run, self.assertRaisesRegex(RuntimeError, 'seal'):
            relive.maintain(self.root)
        run.assert_not_called()
