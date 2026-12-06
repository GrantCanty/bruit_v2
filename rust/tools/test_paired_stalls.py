import datetime
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from analyze_paired_stalls import analyze, probe_window
from capture_paired_stalls import check_startup, parse_args
from contextlib import redirect_stderr
import io


def write_stream(root,name,walls,heartbeats=False,duplicate=False,clock_step=False):
    messages=[]
    for i,wall in enumerate(walls):
        event=datetime.datetime.fromtimestamp((10000+i*100)/1000,datetime.timezone.utc).isoformat().replace('+00:00','Z')
        symbol='BTC/USD' if i%2==0 else 'ETH/USD'
        payload='{"channel":"book","type":"update","data":[{"symbol":'+json.dumps(symbol)+',"timestamp":'+json.dumps(event)+',"price":1.2300,"event":'+str(i)+'}]}'
        messages.append((wall,payload))
        if duplicate and i==2:messages.append((wall,payload))
    if heartbeats:messages += [(wall,'{"channel":"heartbeat"}') for wall in [11000,12000,13000,14000,15000]]
    messages.sort(key=lambda row:row[0])
    lines=['{"kind":"connected","generation":1,"received_ms":9000}\n']
    for wall,payload in messages:
        offset=(wall-10000-(5000 if clock_step and wall>=16000 else 0))*1000000
        lines.append('{"kind":"message","generation":1,"received_ms":'+str(wall)+',"received_offset_ns":'+str(offset)+',"message":'+payload+'}\n')
    lines.append('{"kind":"disconnected","generation":1,"received_ms":20000}\n')
    (root/(name+'.jsonl')).write_text(''.join(lines))
    count=len(walls)+int(duplicate)
    probes=[{'kind':'ping_sent','generation':1,'sequence':1,'offset_ns':500000000,'wall_ms':10500},
            {'kind':'ping_rtt','generation':1,'sequence':1,'offset_ns':600000000,'wall_ms':10600,'elapsed_ns':100000000}]
    report={'events':count,'metrics':{'messages':len(messages),'book_updates':count,'recorded':len(lines),'stale_events':0,'shutdown_events':0,'queue_overflows':0},'latency_trace':probes}
    (root/(name+'.json')).write_text(json.dumps(report))


class PairedStallTests(unittest.TestCase):
    def test_long_durations_are_allowed_and_resource_validation_remains(self):
        for seconds in [10,3601,43200,86400]:
            self.assertEqual(parse_args(['--output','unused','--seconds',str(seconds)]).seconds,seconds)
        for option,value in [('--seconds','9'),('--max-capture-mib','0'),('--max-rss-mib','-1'),('--gap-ms','0'),('--startup-timeout-secs','0')]:
            with self.subTest(option=option), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                parse_args(['--output','unused',option,value])
            self.assertEqual(error.exception.code,2)

    def test_runner_stops_unready_children_and_retains_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);binary=root/'bin';binary.mkdir()
            fake=binary/'bruit'
            fake.write_text('#!/usr/bin/env python3\nimport time\ntime.sleep(30)\n')
            fake.chmod(0o755)
            output=root/'capture'
            process=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_paired_stalls.py')),
                                    '--bin-dir',str(binary),'--output',str(output),'--seconds','30',
                                    '--startup-timeout-secs','1'],capture_output=True,timeout=10)
            self.assertNotEqual(process.returncode,0)
            result=json.loads((output/'results.json').read_text())
            self.assertEqual(result['status'],'failed')
            self.assertIn('startup readiness timeout',result['error'])
            self.assertLess(result['elapsed_seconds'],5)
            self.assertFalse((output/'analysis').exists())

    def test_startup_deadline_requires_both_clients_to_have_validated_books(self):
        check_startup({},59,60)
        with self.assertRaisesRegex(RuntimeError,'a, b never validated'):
            check_startup({},60,60)
        with self.assertRaisesRegex(RuntimeError,'b never validated'):
            check_startup({'a':{'market_sessions_ready':1}},60,60)
        check_startup({name:{'market_sessions_ready':1,'market_ready':False} for name in ['a','b']},120,60)

    def test_empty_or_missing_symbol_capture_reports_failure_without_crashing(self):
        for walls in [[],[10000]]:
            with self.subTest(walls=walls), tempfile.TemporaryDirectory() as directory:
                root=Path(directory)
                for name in ['a','b']:write_stream(root,name,walls)
                result=analyze(root,root/'analysis')
                self.assertFalse(result['integrity_accepted'])
                self.assertFalse(result['matching_coverage_at_least_90_percent'])
                self.assertEqual(result['matching']['ETH/USD']['coverage'],[0,0])
                self.assertIsNone(result['matching']['ETH/USD']['b_minus_a_receipt_ms'])
                self.assertTrue((root/'analysis/results.json').exists())

    def run_case(self,root,**options):
        a=[10000,10100,16000,16010,16020,16030]
        b=a if options.pop('shared',False) else [10000,10100,10200,10300,10400,10500]
        write_stream(root,'a',a,heartbeats=options.get('heartbeats',False),clock_step=options.get('clock_step',False))
        write_stream(root,'b',b,duplicate=options.get('duplicate',False))
        return analyze(root,root/'analysis')

    def test_exact_matching_finds_one_connection_late_and_pong_inside_text_gap(self):
        with tempfile.TemporaryDirectory() as directory:
            report=self.run_case(Path(directory))
            self.assertTrue(report['integrity_accepted'])
            self.assertTrue(report['matching_coverage_at_least_90_percent'])
            gap=report['streams'][0]['text_gaps'][0]
            self.assertEqual(gap['observation'],'matched_aged_updates_arrived_later_on_this_connection')
            self.assertEqual(gap['source_probes_during_gap']['matching_pongs_received'],1)
            self.assertEqual(gap['matched_aged_updates'],4)
            self.assertFalse(gap['counterpart_overlapping_gaps'])

    def test_shared_gap_does_not_get_labeled_as_one_connection_late(self):
        with tempfile.TemporaryDirectory() as directory:
            report=self.run_case(Path(directory),shared=True)
            for stream in report['streams']:
                self.assertEqual(stream['text_gaps'][0]['observation'],'overlapping_text_gaps')
                self.assertEqual(stream['text_gaps'][0]['aged_source_minus_counterpart_receipt_ms']['p50'],0)

    def test_duplicate_payloads_are_excluded_and_coverage_failure_stays_visible(self):
        with tempfile.TemporaryDirectory() as directory:
            report=self.run_case(Path(directory),duplicate=True)
            self.assertFalse(report['matching_coverage_at_least_90_percent'])
            self.assertEqual(report['matching']['BTC/USD']['matched_unique_updates'],2)

    def test_market_pause_is_visible_even_when_heartbeats_keep_text_stream_active(self):
        with tempfile.TemporaryDirectory() as directory:
            report=self.run_case(Path(directory),heartbeats=True)
            self.assertFalse(report['streams'][0]['text_gaps'])
            self.assertTrue(report['streams'][0]['book_gaps'])
            self.assertEqual(report['streams'][0]['book_gaps'][0]['source_probes_during_gap']['matching_pongs_received'],1)

    def test_large_local_clock_step_prevents_strong_timing_attribution(self):
        with tempfile.TemporaryDirectory() as directory:
            report=self.run_case(Path(directory),clock_step=True)
            self.assertGreater(report['streams'][0]['maximum_wall_monotonic_delta_disagreement_ms'],1000)
            self.assertEqual(report['streams'][0]['old_age_episodes'][0]['observation'],'local_clock_discontinuity_weakens_timing_attribution')

    def test_clock_step_seen_by_probes_also_weakens_gap_attribution(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            write_stream(root,'a',[10000,10100,16000,16010,16020,16030])
            write_stream(root,'b',[10000,10100,10200,10300,10400,10500])
            report=json.loads((root/'a.json').read_text())
            report['latency_trace'][1]['wall_ms']+=1000
            (root/'a.json').write_text(json.dumps(report))
            result=analyze(root,root/'analysis')
            self.assertEqual(result['streams'][0]['maximum_probe_wall_monotonic_delta_disagreement_ms'],1000)
            self.assertEqual(result['streams'][0]['text_gaps'][0]['observation'],'local_clock_discontinuity_weakens_timing_attribution')

    def test_runtime_timers_are_retained_as_liveness_evidence_during_gap(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            write_stream(root,'a',[10000,10100,16000,16010,16020,16030])
            write_stream(root,'b',[10000,10100,10200,10300,10400,10500])
            rows=[{'timestamp':f'1970-01-01T00:00:{second:02d}Z','fields':{'message':'runtime metrics','messages':2}} for second in [12,14]]
            (root/'a.log').write_text(''.join(json.dumps(row)+'\n' for row in rows))
            result=analyze(root,root/'analysis')
            self.assertEqual(len(result['streams'][0]['text_gaps'][0]['source_runtime_metrics_during_gap']),2)
            self.assertNotIn('_metric_ticks',result['streams'][0])

    def test_pongs_at_gap_boundaries_do_not_prove_interior_responsiveness(self):
        probes=[{'kind':'ping_rtt','wall_ms':wall,'elapsed_ns':100} for wall in [1000,2000,3000]]
        result=probe_window(probes,1000,3000)
        self.assertEqual(result['matching_pongs_received'],1)
        self.assertEqual(result['events'][0]['wall_ms'],2000)


if __name__=='__main__':unittest.main()
