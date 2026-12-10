import json
from pathlib import Path
import tempfile
import unittest
from soak_status import summarize, recovery_events


class SoakStatusTests(unittest.TestCase):
    def test_paired_analysis_failure_retains_completed_client_report_without_acceptance(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);now=self.fixture(root,'failed')
            root.joinpath('paper-100-process.json').unlink()
            root.joinpath('results.json').write_text(json.dumps({'status':'failed','error':"'BTC/USD'",'clients':[{'name':'paper-100','command':['bruit','--duration-secs','1800']}]}))
            root.joinpath('paper-100.json').write_text(json.dumps({'metrics':{'messages':0,'reconnects':35}}))
            result=summarize(root,now=now)
            row=result['cases'][0]
            self.assertEqual(row['status'],'completed_client_report')
            self.assertEqual(row['original_requested_seconds'],1800)
            self.assertEqual(row['latest_counters']['messages'],0)
            self.assertEqual(row['latest_counters']['reconnects'],35)
            self.assertIsNone(row['completed_acceptance'])
            self.assertEqual(result['monitor_status_record'],'failed')

    def fixture(self, root, status='running', completed=None):
        root.joinpath('results.json').write_text(json.dumps({'status':status,'cases':[] if completed is None else [completed]}))
        rows=[{'elapsed_seconds':30,'peak_rss_kib':8000,'user_cpu_us':10,'system_cpu_us':20,'messages':10,'reconnects':0,'stale_events':0,'queue_overflows':0,'timestamp':'2026-01-01T00:00:30Z'},
              {'elapsed_seconds':7200,'peak_rss_kib':8032,'user_cpu_us':30,'system_cpu_us':40,'messages':1000,'reconnects':1,'stale_events':2,'queue_overflows':0,'timestamp':'2026-01-01T02:00:00Z'}]
        root.joinpath('paper-100-resources.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in rows)+'{"partial":')
        root.joinpath('paper-100-process.json').write_text(json.dumps({'pid':1,'command':['bruit','--duration-secs','86400']}))
        return 1767232800  # 2026-01-01 02:00 UTC

    def test_minimum_observation_never_turns_a_running_soak_into_acceptance(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);now=self.fixture(root)
            row=summarize(root,now=now,minimum_seconds=7200)['cases'][0]
            self.assertEqual(row['status'],'active_observation')
            self.assertTrue(row['minimum_observation_reached'])
            self.assertIsNone(row['completed_acceptance'])
            self.assertIsNone(row['latest_counters']['stale_exchange_events'])
            self.assertEqual(row['latest_counters']['stale_events'],2)
            self.assertEqual(row['resource_samples'],2)

    def test_stale_running_record_does_not_claim_a_live_process(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);now=self.fixture(root)
            row=summarize(root,now=now+3600)['cases'][0]
            self.assertEqual(row['status'],'stale_running_record')
            self.assertFalse(row['observation_recent'])

    def test_completed_failures_are_kept_and_final_counters_take_precedence(self):
        completed={'name':'paper-100','accepted':False,'functional_accepted':True,'freshness_accepted':False,
                   'failure_reasons':[], 'report':{'metrics':{'messages':2000,'stale_events':3,'stale_exchange_events':3}}}
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);now=self.fixture(root,'failed',completed)
            row=summarize(root,now=now+3600)['cases'][0]
            self.assertEqual(row['status'],'completed_result')
            self.assertFalse(row['completed_acceptance']['accepted'])
            self.assertEqual(row['latest_counters']['stale_exchange_events'],3)

    def test_resubscription_requires_two_post_subscription_samples_for_progress(self):
        def log(message,**fields):return {'timestamp':'2026-01-01T00:00:00Z','fields':dict(message=message,**fields)}
        logs=[log('runtime metrics',book_updates=10),log('market session lost; rebuilding books',generation=1,error='stream ended or timed out'),
              log('subscribed to market data',generation=3),log('runtime metrics',book_updates=20)]
        row=recovery_events(logs)[0]
        self.assertEqual(row['reason'],'unclassified_legacy')
        self.assertFalse(row['book_progress_after_resubscription'])
        self.assertIsNone(row['all_books_ready_at'])
        logs += [log('all configured books validated',generation=3,ready_elapsed_ns=123),log('runtime metrics',book_updates=30)]
        row=recovery_events(logs)[0]
        self.assertTrue(row['book_progress_after_resubscription'])
        self.assertEqual(row['subscription_to_ready_ns'],123)


if __name__=='__main__':unittest.main()
