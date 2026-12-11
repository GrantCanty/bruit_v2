import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from replay_dataset import Shards, build, enrich_support_metadata, filter_trades, find_legacy_frame_bounds, generation_exchange_bounds, iter_range, save_manifest
from replay_catalog import index_capture, timestamp_ns

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get('BRUIT_TEST_BINARY', ROOT/'rust/target/debug/bruit'))
SNAPSHOT = json.loads((ROOT/'rust/fixtures/l3_snapshot.json').read_text(), parse_float=str)


class DatasetTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def run_folder(self, name, second, qty='0.10000000'):
        import copy
        run = self.root/name
        (run/'raw').mkdir(parents=True)
        (run/'config.toml').write_text('symbols = ["BTC/USD"]\ndepth = 10\n')
        for feed in ('level3', 'trades'):
            records = [dict(kind='connected', generation=1, received_ms=100)]
            for i in range(3):
                timestamp = f'2026-12-10T12:00:{second+i:02d}Z'
                if feed == 'level3':
                    # Preserve native fixture decimal tokens, change only timestamp.
                    message = copy.deepcopy(SNAPSHOT)
                    message['data'][0]['timestamp'] = timestamp
                else:
                    message = dict(channel='trade', type='update', data=[dict(
                        symbol='BTC/USD', timestamp=timestamp, trade_id=second+i,
                        side='buy', qty=qty, price='44939.50000000', ord_type='limit')])
                records.append(dict(kind='message', generation=1, received_ms=101+i,
                                    received_offset_ns=i+1, message=message))
            records.append(dict(kind='disconnected', generation=1, received_ms=104))
            (run/f'raw/{feed}.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
        return run

    def test_partial_trade_batch_preserves_wire_tokens(self):
        line = b'{"kind":"message","message":{"channel":"trade","type":"update","data":[{"timestamp":"1970-01-01T00:00:00Z","price":1.230000000000001},{"timestamp":"1970-01-01T00:00:01Z","price":2.0000}]}}\n'
        result = filter_trades(line, 10**9, 2*10**9)
        self.assertIn(b'2.0000', result)
        self.assertNotIn(b'1.230000000000001', result)
        earlier = filter_trades(line, 0, 10**9)
        self.assertEqual(json.loads(earlier)['source_frame_exchange_ns'], 10**9)

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_external_job_bounds_keep_preroll_and_exclude_other_job_observations(self):
        run = self.run_folder('bounded',0)
        selection = {str(run.resolve()):dict(start_ns=timestamp_ns('2026-12-10T12:00:01Z'),
                                           end_ns=timestamp_ns('2026-12-10T12:00:02Z'))}
        output = self.root/'bounded-dataset'
        manifest=build([run],output,BINARY,max_output_bytes=10**7,reserve_bytes=1024,
                       source_selection=selection)
        self.assertEqual(manifest['source_selection'],selection)
        for feed in ('level3','trades'):
            items=list(iter_range(output,'2026-12-10T12:00:00Z','2026-12-10T12:00:03Z',feed,'BTC/USD'))
            active=[i for i in items if i['active_data_indices']]
            self.assertEqual(len(active),1)
            self.assertEqual(json.loads(active[0]['raw'])['message']['data'][0]['timestamp'],
                             '2026-12-10T12:00:01Z')
            if feed=='level3':self.assertTrue(any(i['role']=='reconstruction' for i in items))

    def test_external_selection_cannot_start_before_source_readiness(self):
        run=self.run_folder('before-ready',1)
        with self.assertRaisesRegex(ValueError,'exceeds authoritative'):
            build([run],self.root/'bad-bounds',BINARY,max_output_bytes=10**7,reserve_bytes=1024,
                  source_selection={str(run.resolve()):dict(start_ns=0,end_ns=None)})

    def test_equal_source_readiness_is_rejected_without_selecting_a_winner(self):
        old, new = self.run_folder('equal-old', 0), self.run_folder('equal-new', 0)
        output = self.root/'equal-dataset'
        with self.assertRaisesRegex(ValueError, 'equal source readiness'):
            build([new, old], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        manifest = json.loads((output/'manifest.json').read_text())
        self.assertFalse(manifest['accepted'])
        self.assertEqual(manifest['segments'], [])

    def test_missing_initial_symbol_snapshot_fails_closed(self):
        run = self.run_folder('missing-symbol', 0)
        (run/'config.toml').write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 10\n')
        output = self.root/'missing-dataset'
        with self.assertRaisesRegex(ValueError, 'Missing initial L3 snapshot'):
            build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        self.assertFalse(json.loads((output/'manifest.json').read_text())['accepted'])

    def test_selected_reconnect_missing_symbol_snapshot_fails_closed(self):
        import copy
        run = self.run_folder('missing-reconnect-symbol', 0)
        (run/'config.toml').write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 10\n')
        path = run/'raw/level3.jsonl'
        records = [json.loads(line) for line in path.read_text().splitlines()]
        eth = copy.deepcopy(records[1]);eth['message']['data'][0]['symbol'] = 'ETH/USD'
        records.insert(2, eth)
        records.append(dict(kind='connected', generation=2, received_ms=105))
        later = copy.deepcopy(records[1]);later.update(generation=2, received_ms=106)
        later['message']['data'][0]['timestamp'] = '2026-12-10T12:00:05Z'
        records.extend([later, dict(kind='disconnected', generation=2, received_ms=107)])
        path.write_text(''.join(json.dumps(row)+'\n' for row in records))
        output = self.root/'missing-reconnect-dataset'
        with self.assertRaisesRegex(ValueError, 'Selected generation lacks configured snapshots'):
            build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        manifest = json.loads((output/'manifest.json').read_text())
        self.assertFalse(manifest['accepted'])

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_source_ready_waits_for_latest_configured_symbol_snapshot(self):
        import copy
        run = self.run_folder('staggered-ready', 0)
        (run/'config.toml').write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 10\n')
        path = run/'raw/level3.jsonl'
        records = [json.loads(line) for line in path.read_text().splitlines()]
        eth = copy.deepcopy(records[2]);eth['message']['data'][0]['symbol'] = 'ETH/USD'
        records.insert(2, eth)
        path.write_text(''.join(json.dumps(row)+'\n' for row in records))
        output = self.root/'staggered-dataset'
        manifest = build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        ready = timestamp_ns('2026-12-10T12:00:01Z')
        self.assertEqual(manifest['sources'][0]['ready_ns'], ready)
        for symbol in ('BTC/USD', 'ETH/USD'):
            observations = list(iter_range(output, '2026-12-10T12:00:00Z',
                                '2026-12-10T12:00:03Z', 'level3', symbol))
            for item in observations:
                row = json.loads(item['raw'])
                for index in item['active_data_indices']:
                    self.assertGreaterEqual(timestamp_ns(row['message']['data'][index]['timestamp']), ready)

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_multi_symbol_masks_preserve_whole_envelopes_and_separate_warmup(self):
        import copy
        run = self.run_folder('multi-symbol', 0)
        (run/'config.toml').write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 10\n')
        for feed in ('level3', 'trades'):
            path = run/f'raw/{feed}.jsonl'
            records = [json.loads(line) for line in path.read_text().splitlines()]
            messages = []
            for record in records[1:-1]:
                original = record['message']['data'][0]
                extra = copy.deepcopy(original);extra['symbol'] = 'ETH/USD'
                if feed == 'level3':
                    # Kraken L3 requires one symbol per native envelope.
                    other = copy.deepcopy(record);other['message']['data'] = [extra]
                    messages.extend([record, other])
                else:
                    record['message']['data'].append(extra)
                    messages.append(record)
            records = [records[0]]+messages+[records[-1]]
            path.write_text(''.join(json.dumps(row)+'\n' for row in records))
        output = self.root/'multi-dataset'
        manifest = build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        self.assertTrue(manifest['accepted'])
        for feed in ('level3', 'trades'):
            selected = {}
            for symbol, index in (('BTC/USD', 0), ('ETH/USD', 0 if feed == 'level3' else 1)):
                items = list(iter_range(output, '2026-12-10T12:00:01Z',
                    '2026-12-10T12:00:02Z', feed, symbol, warmup_start='2026-12-10T12:00:00Z'))
                active = [r for r in items if r['active_data_indices']]
                warmup = [r for r in items if r['warmup_data_indices']]
                self.assertEqual(len(active), 1)
                self.assertEqual(len(warmup), 1)
                self.assertEqual(active[0]['active_data_indices'], [index])
                self.assertEqual(warmup[0]['warmup_data_indices'], [index])
                self.assertFalse(active[0]['warmup_data_indices'])
                self.assertFalse(warmup[0]['active_data_indices'])
                self.assertEqual(len(json.loads(active[0]['raw'])['message']['data']),
                                 1 if feed == 'level3' else 2)
                selected[symbol] = active[0]
            if feed == 'trades':
                self.assertEqual(selected['BTC/USD']['raw'], selected['ETH/USD']['raw'])
                self.assertEqual(selected['BTC/USD']['event_id'], selected['ETH/USD']['event_id'])
            else:
                self.assertNotEqual(selected['BTC/USD']['event_id'], selected['ETH/USD']['event_id'])

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_trade_batch_delivery_is_not_before_its_latest_execution(self):
        run = self.run_folder('batch', 0)
        path = run/'raw/trades.jsonl'
        with path.open() as source:
            records = [json.loads(line) for line in source]
        first = records[1]['message']['data'][0]
        extra = dict(first, trade_id=1, timestamp='2026-12-10T12:00:00.1Z')
        records[1]['message']['data'].append(extra)
        records[2]['message']['data'][0]['trade_id'] = 2
        records[3]['message']['data'][0]['trade_id'] = 3
        path.write_text(''.join(json.dumps(row)+'\n' for row in records))
        output = self.root/'batch-dataset'
        build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        selected = [item for item in iter_range(output, '2026-12-10T12:00:00Z',
                    '2026-12-10T12:00:00.05Z', 'trades', 'BTC/USD') if item['active_data_indices']]
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0]['active_data_indices'], [0])
        self.assertEqual(selected[0]['frame_exchange_ns'], timestamp_ns('2026-12-10T12:00:00.1Z'))

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_legacy_split_frame_availability_can_be_enriched_without_rewriting(self):
        from replay_checkpoints import fork_dataset
        old, new = self.run_folder('old', 0), self.run_folder('new', 1)
        path = old/'raw/trades.jsonl'
        with path.open() as source:
            records = [json.loads(line) for line in source]
        first = records[1]['message']['data'][0]
        first.update(trade_id=999, timestamp='2026-12-10T12:00:00.9Z')
        records[1]['message']['data'].append(dict(first, trade_id=1000,
                                                  timestamp='2026-12-10T12:00:01.1Z'))
        path.write_text(''.join(json.dumps(row)+'\n' for row in records))
        def legacy_filter(*args):
            line = filter_trades(*args)
            if line is None:
                return None
            row = json.loads(line, parse_float=str)
            row.pop('source_frame_exchange_ns', None)
            return (json.dumps(row)+'\n').encode()
        output = self.root/'legacy-frame'
        with patch('replay_dataset.filter_trades', legacy_filter):
            build([old, new], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        bounds = find_legacy_frame_bounds(output)
        self.assertEqual(list(bounds.values()), [timestamp_ns('2026-12-10T12:00:01.1Z')])
        enriched = self.root/'enriched-frame'
        manifest = fork_dataset(output, enriched)
        manifest['frame_exchange_bounds_ns'] = bounds
        save_manifest(enriched, manifest)
        items = [item for item in iter_range(enriched, '2026-12-10T12:00:00.9Z',
                 '2026-12-10T12:00:00.95Z', 'trades', 'BTC/USD') if item['active_data_indices']]
        self.assertEqual(items[0]['frame_exchange_ns'], timestamp_ns('2026-12-10T12:00:01.1Z'))

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_overlap_exchange_ownership_and_native_reconstruction(self):
        old, new = self.run_folder('old', 0), self.run_folder('new', 1)
        output = self.root/'dataset'
        manifest = build([new, old], output, BINARY, shard_bytes=300,
                         max_output_bytes=10**7, reserve_bytes=1024)
        self.assertTrue(manifest['accepted'])
        observations = []
        for item in iter_range(output, '2026-12-10T12:00:00Z', '2026-12-10T12:00:04Z', 'level3', 'BTC/USD'):
            row = json.loads(item['raw'])
            observations.extend(row['message']['data'][i]['timestamp'] for i in item['active_data_indices'])
        self.assertEqual(observations, [f'2026-12-10T12:00:0{i}Z' for i in range(4)])
        self.assertEqual(len(manifest['replay']['level3']), 2)
        self.assertEqual(len(manifest['replay']['trades']), 2)
        self.assertEqual((old/'raw/level3.jsonl').read_text().count('"kind": "message"'), 3)
        # A requested subrange carries earlier state but only one observation.
        items = list(iter_range(output, '2026-12-10T12:00:02Z', '2026-12-10T12:00:03Z', 'level3', 'BTC/USD'))
        self.assertTrue(any(x['role'] == 'reconstruction' for x in items))
        self.assertEqual(sum(bool(x['active_data_indices']) for x in items), 1)
        quiet = list(iter_range(output, '2026-12-10T12:00:00.2Z',
                                '2026-12-10T12:00:00.4Z', 'level3', 'BTC/USD'))
        self.assertTrue(quiet, 'A quiet interval still needs its starting book')
        self.assertFalse(any(x['active_data_indices'] for x in quiet))
        self.assertTrue(any(json.loads(x['raw']).get('message', {}).get('type') == 'snapshot' for x in quiet))
        shard = output/manifest['shards'][0]['path']
        shard.write_bytes(shard.read_bytes()+b' ')
        with self.assertRaisesRegex(ValueError, 'integrity'):
            list(iter_range(output, '2026-12-10T12:00:00Z', '2026-12-10T12:00:04Z', 'level3', 'BTC/USD'))

    def test_budget_and_failed_outputs(self):
        run = self.run_folder('run', 0)
        output = self.root/'small'
        with self.assertRaisesRegex(ValueError, 'budget'):
            build([run], output, BINARY, max_output_bytes=100, reserve_bytes=1024)
        self.assertFalse(json.loads((output/'manifest.json').read_text())['accepted'])
        with self.assertRaisesRegex(ValueError, 'not accepted'):
            list(iter_range(output, '2026-12-10T12:00:00Z', '2026-12-10T12:00:01Z', 'level3', 'BTC/USD'))
        resumed = build([run], output, BINARY, max_output_bytes=10**7,
                        reserve_bytes=1024, resume=True)
        self.assertTrue(resumed['accepted'])
        self.assertEqual(len(list(output.glob('failed-manifest-*.json'))), 1)

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_resume_verifies_nonempty_prefix(self):
        run = self.run_folder('run', 0)
        output = self.root/'interrupted'
        original = Shards.write
        calls = 0
        def interrupted(writer, *args):
            nonlocal calls
            calls += 1
            if calls == 3:
                raise ValueError('Injected interruption')
            return original(writer, *args)
        with patch.object(Shards, 'write', interrupted):
            with self.assertRaisesRegex(ValueError, 'Injected'):
                build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        prefix = (output/'level3/000000.jsonl').read_bytes()
        self.assertGreater(len(prefix), 100)
        manifest = build([run], output, BINARY, max_output_bytes=10**7,
                         reserve_bytes=1024, resume=True)
        self.assertTrue(manifest['accepted'])
        self.assertTrue((output/'level3/000000.jsonl').read_bytes().startswith(prefix))

    @unittest.skipUnless(BINARY.exists(), 'build bruit first')
    def test_legacy_support_enrichment_and_generation_edges(self):
        run = self.run_folder('run', 0)
        later = self.run_folder('later', 3)
        for feed in ('level3', 'trades'):
            path = run/f'raw/{feed}.jsonl'
            with path.open('a') as output, (later/f'raw/{feed}.jsonl').open() as source:
                for line in source:
                    row = json.loads(line)
                    row['generation'] = 2
                    row['received_ms'] += 100
                    output.write(json.dumps(row)+'\n')
        catalog = index_capture(run/'raw/level3.jsonl', 'level3', block_bytes=10**7)
        # A single block spans both generations; never borrow later support.
        for index, generation in enumerate(catalog['generations']):
            self.assertEqual(generation_exchange_bounds(catalog, generation),
                             (timestamp_ns(f'2026-12-10T12:00:0{index*3}Z'),
                              timestamp_ns(f'2026-12-10T12:00:0{index*3+2}Z')))
        output = self.root/'legacy'
        manifest = build([run], output, BINARY, max_output_bytes=10**7, reserve_bytes=1024)
        for segment in manifest['segments']:
            segment.pop('observed_support_max_ns')
        for source in manifest['sources']:
            for source_catalog in source['catalogs'].values():
                for generation in source_catalog['generations']:
                    generation.pop('exchange_min_ns')
                    generation.pop('exchange_max_ns')
        (output/'manifest.json').write_text(json.dumps(manifest))
        enriched = enrich_support_metadata(output)
        self.assertTrue(all('observed_support_max_ns' in s for s in enriched['segments']))
        self.assertFalse(enriched['metadata_revision']['raw_shards_changed'])
        self.assertEqual(len(list(output.glob('manifest.before-support-*.json'))), 1)


if __name__ == '__main__':
    unittest.main()
