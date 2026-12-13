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
