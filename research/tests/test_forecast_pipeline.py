import json
import unittest

from research.causal_features import CausalGrid,Schema
from research.forecast_pipeline import collect_features,evaluate_fixed
from research.latency import Clock,Profile
from research.market_replay import MarketReplay
from research.native_replay import validated_history
from research.trade_replay import TradeReplay
from test_native_replay import BINARY,ROOT,capture


class ForecastPipelineTests(unittest.TestCase):
    @unittest.skipUnless(BINARY.exists(),'build l3_frames first')
    def test_native_book_and_equal_time_trade_batch_precede_grid_sample(self):
        messages=(ROOT/'rust/fixtures/l3_quantity_increase.jsonl').read_text().splitlines()
        history=list(validated_history(capture(messages),BINARY,10,symbol='BTC/USD'))
        at=next(r['native']['exchange_ns'] for r in reversed(history) if r['native']['kind']=='update')
        seconds,nanos=divmod(at,10**9)
        from datetime import datetime,timezone
        stamp=datetime.fromtimestamp(seconds,timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')+f'.{nanos:09d}Z'
        raw=[dict(kind='connected',generation=7,received_ms=0),
            dict(kind='message',generation=7,received_ms=1,message=dict(channel='trade',type='update',data=[
                dict(symbol='BTC/USD',trade_id=1,side='buy',price='101.0',qty='0.01000000',timestamp=stamp)]))]
        items=[dict(raw=(json.dumps(row)+'\n').encode(),segment=0,event_id=f'trade:{i}',wire_index=i,
            role='observation' if i else 'reconstruction',active_data_indices=[0] if i else [],
            warmup_data_indices=[],derived_checkpoint=False,frame_exchange_ns=at if i else None)
            for i,row in enumerate(raw)]
        clock=Clock(Profile.idealized(),0)
        book=MarketReplay(history,clock,stream='book:fixture')
        trades=TradeReplay(items,clock,stream='trade:fixture')
        grid=CausalGrid(Schema(10,100,0,10),dataset_id='fixture',scenario_id='idealized',epoch='g1:g7',
            symbol='BTC/USD',book_generation=1,trade_generation=7,coverage_start_ns=at-10,
            coverage_end_ns=at+100,start_ns=at,end_ns=at+30)
        result=collect_features(grid,book,trades)
        self.assertEqual(len(result['rows']),3)
        self.assertTrue(result['rows'][0]['eligible'])
        self.assertAlmostEqual(result['rows'][0]['features'][4],float(grid.book['top_depth'].__rtruediv__(__import__('decimal').Decimal('0.01'))),places=12)
        self.assertEqual(result['rows'][1]['features'][4],0)
        with self.assertRaises(ValueError):collect_features(grid,book,trades)
        # Verify native Rust l3_feature_grid matches Python CausalGrid within 1e-12
        grid_bin=BINARY.with_name('l3_feature_grid')
        if grid_bin.exists():
            import subprocess,tempfile
            from pathlib import Path
            with tempfile.TemporaryDirectory() as tmp:
                td=Path(tmp)
                l3_path=td/'l3.jsonl';tr_path=td/'trades.jsonl';out_path=td/'grid.jsonl';spec_path=td/'spec.json'
                l3_path.write_bytes(b''.join(c['raw'] for c in capture(messages)))
                tr_path.write_bytes(b''.join(c['raw'] for c in items))
                spec_path.write_text(json.dumps(dict(
                    symbol='BTC/USD',depth=10,depth_levels=10,step_ns=10,freshness_ns=100,
                    warmup_ns=0,trade_lookback_ns=10,coverage_start_ns=at-10,coverage_end_ns=at+100,
                    start_ns=at,end_ns=at+30,l3_gen=1,trade_gen=7,epoch='g1:g7',
                    l3_files=[str(l3_path)],trade_files=[str(tr_path)],output_path=str(out_path))))
                subprocess.run([str(grid_bin),str(spec_path)],check=True,capture_output=True)
                rust_rows=[json.loads(line) for line in out_path.read_text().splitlines()]
                self.assertEqual(len(rust_rows),len(result['rows']))
                for py_row,rs_row in zip(result['rows'],rust_rows):
                    self.assertEqual(rs_row['decision_ns'],py_row['decision_ns'])
                    self.assertEqual(rs_row['eligible'],py_row['eligible'])
                    self.assertEqual(rs_row['excluded_reason'],py_row['excluded_reason'])
                    self.assertEqual(rs_row['mid'],py_row['mid'])
                    for a,b in zip(py_row['features'],rs_row['features']):
                        self.assertAlmostEqual(a,b,places=12)
                # Also verify multiscale_v3 CSV emits 29 finite features matching base 0..6
                csv_out=td/'grid_v3.csv';v3_spec=td/'spec_v3.json'
                v3_spec.write_text(json.dumps(dict(
                    symbol='BTC/USD',depth=10,depth_levels=10,step_ns=10,freshness_ns=100,
                    warmup_ns=0,trade_lookback_ns=10,coverage_start_ns=at-10,coverage_end_ns=at+100,
                    start_ns=at,end_ns=at+30,l3_gen=1,trade_gen=7,epoch='g1:g7',
                    mode='multiscale_v3',output_format='csv',
                    l3_files=[str(l3_path)],trade_files=[str(tr_path)],output_path=str(csv_out))))
                subprocess.run([str(grid_bin),str(v3_spec)],check=True,capture_output=True)
                lines=csv_out.read_text().splitlines()
                self.assertEqual(len(lines),1+len(result['rows']))
                self.assertEqual(len(lines[0].split(',')),4+29)
                for py_row,line in zip(result['rows'],lines[1:]):
                    cols=line.split(',')
                    self.assertEqual(int(cols[0]),py_row['decision_ns'])
                    self.assertEqual(int(cols[2]),1 if py_row['eligible'] else 0)
                    v3_vals=[float(x) for x in cols[4:]]
                    self.assertEqual(len(v3_vals),29)
                    for a,b in zip(py_row['features'],v3_vals[:6]):
                        self.assertAlmostEqual(a,b,places=12)

    def test_fixed_evaluation_keeps_test_changes_out_of_all_models(self):
        def make():
            return [dict(id=str(i),eligible=True,decision_ns=i*10,epoch='fixture',continuity_id=1,
                mid=str(100+(i%3)/10),features=[1,float(i%3-1),0,0,1,0]) for i in range(3000)]
        kwargs=dict(horizons_ns=[10,20],step_ns=10,tick_size='0.1',train=(0,18000),
            validation=(18000,24000),test=(24000,30000),block_ns=40,repetitions=20)
        first=evaluate_fixed(make(),**kwargs)
        changed=make()
        for row in changed[2400:]:row['mid']='200';row['features'][1]=1000
        second=evaluate_fixed(changed,**kwargs)
        self.assertEqual(first['models'],second['models'])
        self.assertEqual(first['scores']['validation'],second['scores']['validation'])
        self.assertNotEqual(first['scores']['test'],second['scores']['test'])
        self.assertEqual(first['split_counts'],dict(train=1798,validation=598,test=598))
        for model in first['models'].values():
            self.assertLess(model['returns']['ridge']['provenance']['train_last_label_ns'],18000)


if __name__=='__main__':unittest.main()
