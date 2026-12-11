import json
import unittest
from research.latency import Clock,Profile,Distribution,STAGES
from research.trade_replay import TradeReplay


def items(later=10):
    messages=[dict(kind='connected',generation=1,received_ms=0),
              dict(kind='message',generation=1,received_ms=1,received_offset_ns=100,
                   message=dict(channel='trade',type='update',data=[
                    dict(symbol='TEST/USD',trade_id=1,price='101.0000',qty='0.01000000',side='buy',timestamp='1970-01-01T00:00:00Z'),
                    dict(symbol='TEST/USD',trade_id=2,price='102.0000',qty='0.02000000',side='buy',timestamp=f'1970-01-01T00:00:00.{later:09d}Z')]))]
    return [dict(raw=(json.dumps(row)+'\n').encode(),segment=0,event_id=f'trade:{i}',wire_index=i,
                 role='observation' if i else 'reconstruction',active_data_indices=[0] if i else [],
                 warmup_data_indices=[],derived_checkpoint=False,frame_exchange_ns=later if i else None)
            for i,row in enumerate(messages)]


def clock(delay=100):
    stages={s:Distribution() for s in STAGES};stages['market_data']=Distribution(delay)
    return Clock(Profile('custom-trades',stages),42)


class TradeReplayTests(unittest.TestCase):
    def test_batch_is_not_visible_before_latest_execution_and_excludes_later_range_member(self):
        replay=TradeReplay(items(),clock(),stream='trades:source0:g1')
        replay.advance(109);self.assertFalse(replay.notifications)
        result=replay.run();self.assertEqual(result[0]['received_ns'],110)
        self.assertEqual(len(result[0]['active_trades']),1)
        self.assertEqual(result[0]['active_trades'][0]['qty'],'0.01000000')
        self.assertEqual(len(replay.clock.schedule),1)

    def test_filtered_frame_preserves_original_availability_and_masks_warmup(self):
        source=items();source[1]['frame_exchange_ns']=1000
        source[1]['active_data_indices']=[];source[1]['warmup_data_indices']=[0]
        replay=TradeReplay(source,clock(0),stream='trades:g1')
        notice=replay.run()[0]
        self.assertFalse(notice['active_trades']);self.assertEqual(len(notice['warmup_trades']),1)
        self.assertEqual(notice['received_ns'],1000)

    def test_invalid_bounds_duplicates_and_segment_switch_fail_closed(self):
        source=items();source[1]['frame_exchange_ns']=0
        with self.assertRaisesRegex(ValueError,'predates'):TradeReplay(source,clock(),stream='trades:g1')
        source=items();source.append(dict(source[1],wire_index=2))
        with self.assertRaisesRegex(ValueError,'duplicate'):TradeReplay(source,clock(),stream='trades:g1')
        source=items();source[1]['segment']=1
        with self.assertRaisesRegex(ValueError,'independent'):TradeReplay(source,clock(),stream='trades:g1')

    def test_cross_feed_delivery_is_independent_and_callback_cannot_mutate_saved_data(self):
        shared=clock();shared.delivery('l3:g1',0,'l3:0',1000000)
        replay=TradeReplay(items(),shared,stream='trades:g1')
        replay.run(lambda n:n['active_trades'].clear())
        self.assertEqual(replay.notifications[0]['received_ns'],110)
        self.assertTrue(replay.notifications[0]['active_trades'])
        with self.assertRaisesRegex(ValueError,'clock mapping'):
            TradeReplay(items(),Clock(Profile('observed',market_mode='observed'),1),stream='trades:g1')


if __name__ == '__main__':unittest.main()
