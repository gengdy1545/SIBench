"""Regression coverage for optional cost observations over live JSONL."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'scripts'))
import index_costs


class IndexCostsTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / 'service.jsonl'
        self.previous = dict(efs_io=0, s3_requests=0, efs_written=0, s3_written=0)
        self.prices = dict(ec2_hour=1, efs_read_gb=1, efs_write_gb=2,
                           s3_storage_gb_month=3, efs_storage_gb_month=4,
                           s3_tier1_request=.001, s3_tier2_request=.0001)

    def record(self, requests=1, payload=0):
        return {'complete': True, 'time_millis': 1000, 'engine': {
            'object_requests': {'write': {'requests': requests, 'bytes': payload}},
            'object_request_measurement': {'scope': 'fixture_logical_operations'}}}

    def observe(self, **kwargs):
        return index_costs.observe_costs(self.path, None, self.previous, self.prices,
                                        3600, .25, **kwargs)

    def test_large_record_and_event_selection_cross_chunk_boundaries(self):
        first = {'event': 'phase', 'phase': 'baseline'}
        record = dict(self.record(), histogram='a' * (2 * 1024 * 1024), event='sample')
        self.path.write_text(json.dumps(first) + '\n' + json.dumps(record) + '\n')
        self.assertEqual(record, index_costs.latest_json_record(self.path))
        self.assertEqual(first, index_costs.latest_json_record(self.path, {'phase'}))
        self.assertEqual(1.252, self.observe()['estimated_usd'])

    def test_unfinished_record_waits_for_newline_even_if_json_is_valid(self):
        first, second = self.record(), self.record(requests=2)
        self.path.write_text(json.dumps(first) + '\n' + json.dumps(second))
        self.assertEqual(first, index_costs.latest_json_record(self.path))
        with self.path.open('a') as stream:
            stream.write('\n')
        self.assertEqual(second, index_costs.latest_json_record(self.path))
        self.path.write_text(json.dumps(first))
        self.assertIsNone(index_costs.latest_json_record(self.path))

    def test_large_partial_suffix_does_not_hide_previous_complete_record(self):
        first = self.record()
        self.path.write_text(json.dumps(first) + '\n{"padding":"' + 'a' * (1024 * 1024))
        self.assertEqual(first, index_costs.latest_json_record(self.path))

    def test_malformed_complete_record_reports_unavailability_without_using_older_one(self):
        self.path.write_text(json.dumps(self.record()) + '\n{broken}\n')
        with self.assertRaises(json.JSONDecodeError):
            index_costs.latest_json_record(self.path)
        sample = self.observe()
        self.assertFalse(sample['available'])
        self.assertIsNone(sample['estimated_usd'])
        self.assertIsNone(sample['state'])
        self.assertIn('error', sample)

    def test_missing_and_empty_samples_have_no_cost_total(self):
        for contents in (None, '', '{"engine":'):
            with self.subTest(contents=contents):
                if contents is not None:
                    self.path.write_text(contents)
                sample = self.observe()
                self.assertFalse(sample['available'])
                self.assertIsNone(sample['estimated_usd'])

    def test_high_cost_is_observed_and_close_requests_are_included(self):
        self.path.write_text(json.dumps(self.record(requests=200000)) + '\n')
        self.assertEqual(401.25, self.observe()['estimated_usd'])
        closed = self.path.with_name(self.path.name + '.closed.json')
        closed.write_text(json.dumps(self.record(requests=200001, payload=10**9)))
        sample = self.observe(final=True)
        self.assertAlmostEqual(401.952, sample['estimated_usd'])
        self.assertEqual(200001 * .002, sample['state']['s3_requests'])
        closed.write_text(json.dumps(dict(self.record(), complete=False)))
        self.assertFalse(self.observe(final=True)['available'])
        closed.unlink()
        self.assertFalse(self.observe(final=True)['available'])

    def test_cost_errors_do_not_raise_or_mutate_prior_state(self):
        self.path.write_text(json.dumps(self.record()) + '\n')
        initial = self.previous.copy()
        with patch.object(index_costs, 'nfs_counters', side_effect=OSError('unavailable')):
            sample = index_costs.observe_costs(self.path, {}, self.previous,
                                               self.prices, 3600, 0)
        self.assertFalse(sample['available'])
        self.assertIsNone(sample['estimated_usd'])
        self.assertEqual(initial, self.previous)
        self.previous = None
        self.assertFalse(self.observe()['available'])

    def test_rocksdb_cloud_requires_an_efs_starting_snapshot(self):
        record = self.record()
        record['engine']['object_request_measurement']['scope'] = 'rocksdb_cloud_sdk_callbacks'
        self.path.write_text(json.dumps(record) + '\n')
        for before in (None, {}):
            with self.subTest(before=before):
                sample = index_costs.observe_costs(self.path, before, self.previous, self.prices,
                                                   3600, .25)
                self.assertFalse(sample['available'])
                self.assertIsNone(sample['estimated_usd'])
                self.assertIn('EFS starting NFS counters', sample['error'])

    def test_positive_total_cannot_hide_a_negative_price(self):
        self.path.write_text(json.dumps(self.record()) + '\n')
        self.prices['s3_tier1_request'] = -.001
        sample = self.observe()
        self.assertFalse(sample['available'])
        self.assertIsNone(sample['estimated_usd'])
        self.assertIn('s3_tier1_request', sample['error'])

    def test_nfs_estimate_uses_transmissions_and_rejects_counter_resets(self):
        before = {'READ': (1, 1, 0, 10, 20, 0), 'WRITE': (1, 1, 0, 20, 10, 0)}
        after = {'READ': (2, 3, 0, 20, 40, 0), 'WRITE': (2, 2, 0, 40, 20, 0)}
        self.assertEqual((2 * 32768 + 30, 32768 + 30, 20),
                         index_costs.nfs_usage(before, after))
        with self.assertRaisesRegex(ValueError, 'reset'):
            index_costs.nfs_usage(after, before)


if __name__ == '__main__':
    unittest.main()
