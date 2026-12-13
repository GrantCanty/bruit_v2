import copy
import unittest

from research.causal_features import CausalGrid,Schema,book_features,label_samples,purged_splits

BOOK=[['buy','bid','99','3',0,0],['sell','ask','101','1',0,0]]


def notice(at,*,exchange=None,reset=False,identity=None):
    return dict(symbol='BTC/USD',received_ns=at,exchange_ns=at if exchange is None else exchange,
                generation=2,reset=reset,event_id=identity or f'l3:{at}')


def trades(at,*,bound=None,identity=None):
    bound=at if bound is None else bound
    return dict(received_ns=at,frame_available_ns=bound,generation=7,event_id=identity or f'trade:{at}',
        active_trades=[dict(symbol='BTC/USD',trade_id=at,side='buy',price='101.0000',qty='0.01000000',
                           timestamp=f'1970-01-01T00:00:00.{min(bound,999999999):09d}Z')],warmup_trades=[])


class CausalFeatureTests(unittest.TestCase):
    def test_book_instrument_mismatch_fails_terminally(self):
        grid=self.grid();wrong=dict(notice(0),symbol='ETH/USD')
        with self.assertRaisesRegex(ValueError,'instrument'):grid.on_book(wrong,BOOK)
        with self.assertRaisesRegex(ValueError,'previously failed'):grid.on_book(notice(1),BOOK)

    def grid(self,*,freshness=100,warmup=0,lookback=10,start=0,end=100):
        return CausalGrid(Schema(10,freshness,warmup,lookback),dataset_id='fixture',scenario_id='idealized',
            epoch='source:l3g2:tradeg7',symbol='BTC/USD',book_generation=2,trade_generation=7,
            coverage_start_ns=0,coverage_end_ns=1000,start_ns=start,end_ns=end)

    def test_book_features_use_exact_levels_and_model_conversion_only_after_book_values(self):
        features=book_features(BOOK,1)
        self.assertEqual(features['mid'],'100')
        self.assertEqual(features['spread_bps'],200)
        self.assertEqual(features['depth_imbalance'],0.5)
        self.assertEqual(features['microprice_offset_bps'],50)

    def test_no_leading_backfill_and_whole_trade_frame_available_only_after_arrival(self):
        grid=self.grid();grid.on_book(notice(15,reset=True),BOOK)
        grid.on_trades(trades(30,bound=25));grid.advance(50)
        rows={r['decision_ns']:r for r in grid.samples}
        self.assertFalse(rows[0]['eligible']);self.assertIsNone(rows[0]['mid'])
        self.assertFalse(rows[10]['eligible'])
        self.assertEqual(rows[20]['features'][4],0)
        self.assertEqual(rows[30]['features'][4],0.0025)
        self.assertEqual(rows[40]['features'][4],0) # left edge is exclusive

    def test_features_are_scale_invariant_across_quantity_units(self):
        scaled_book=[['buy','bid','99','30',0,0],['sell','ask','101','10',0,0]]
        scaled_trade=trades(30,bound=25)
        scaled_trade['active_trades'][0]['qty']='0.10000000'
        a=self.grid();a.on_book(notice(15,reset=True),BOOK);a.on_trades(trades(30,bound=25));a.advance(40)
        b=self.grid();b.on_book(notice(15,reset=True),scaled_book);b.on_trades(scaled_trade);b.advance(40)
        self.assertEqual(a.samples[3]['features'],b.samples[3]['features'])

    def test_future_changes_cannot_alter_previous_feature_hashes(self):
        a=self.grid();b=self.grid()
        for grid in (a,b):grid.on_book(notice(0,reset=True),BOOK)
        later=copy.deepcopy(BOOK);later[1][2]='103'
        a.on_book(notice(60),BOOK);b.on_book(notice(60),later)
        a.advance(90);b.advance(90)
        self.assertEqual(a.samples[:6],b.samples[:6])
        self.assertNotEqual(a.samples[6]['mid'],b.samples[6]['mid'])

    def test_stale_gap_between_grid_ticks_censors_labels_after_recovery(self):
        grid=self.grid(freshness=5,lookback=1)
        grid.on_book(notice(0,reset=True),BOOK)
        grid.on_book(notice(10),BOOK)
        grid.on_book(notice(17),BOOK) # gap 16..17 lies between 10ns and 20ns grid points
        grid.advance(20)
        origin=next(r for r in grid.samples if r['decision_ns']==10)
        future=next(r for r in grid.samples if r['decision_ns']==20)
        self.assertTrue(origin['eligible']);self.assertTrue(future['eligible'])
        self.assertNotEqual(origin['continuity_id'],future['continuity_id'])
        labeled=label_samples(grid.samples,[10],step_ns=10,tick_size='0.1')
        self.assertFalse(labeled[1]['labels']['10']['valid'])

    def test_generation_error_is_terminal_and_does_not_refresh_old_book(self):
        grid=self.grid();grid.on_book(notice(0,reset=True),BOOK)
        wrong=notice(10);wrong['generation']=3
        with self.assertRaises(ValueError):grid.on_book(wrong,BOOK)
        with self.assertRaisesRegex(ValueError,'previously failed'):grid.advance(20)

    def test_horizon_censoring_move_threshold_and_split_purge(self):
        grid=self.grid(lookback=1,end=200)
        for at in range(0,200,10):
            book=copy.deepcopy(BOOK);book[0][2]=str(99+at//10);book[1][2]=str(101+at//10)
            grid.on_book(notice(at,reset=at==0),book)
        grid.advance(200)
        labeled=label_samples(grid.samples,[20],step_ns=10,tick_size='1')
        self.assertEqual(labeled[1]['labels']['20']['move'],'up')
        self.assertFalse(labeled[-1]['labels']['20']['valid'])
        split=purged_splits(labeled,train=(0,70),validation=(70,140),test=(140,200),horizons_ns=[20])
        self.assertTrue(split['train']);self.assertTrue(split['test'])
        self.assertTrue(all(r['labels']['20']['end_ns']<70 for r in split['train']))
        self.assertNotIn(50,[r['decision_ns'] for r in split['train']])

    def test_missing_grid_and_early_trade_batches_are_rejected(self):
        grid=self.grid();grid.on_book(notice(0,reset=True),BOOK);grid.advance(30)
        with self.assertRaisesRegex(ValueError,'Complete fixed grid'):
            label_samples(grid.samples[::2],[20],step_ns=10,tick_size='0.1')
        grid=self.grid()
        with self.assertRaisesRegex(ValueError,'early batch'):grid.on_trades(trades(10,bound=11))

    def test_derived_mid_may_need_more_precision_than_individual_wire_prices(self):
        grid=self.grid(start=10,lookback=1)
        book=[['buy','b','1.0000000000000000000000000001','1',0,0],
              ['sell','a','1.0000000000000000000000000002','1',0,0]]
        grid.on_book(notice(0,reset=True),book)
        newer=copy.deepcopy(book);newer[0][2]='1.0000000000000000000000000002'
        newer[1][2]='1.0000000000000000000000000003'
        grid.on_book(notice(20),newer);grid.advance(30)
        labeled=label_samples(grid.samples,[10],step_ns=10,tick_size='0.0000000000000000000000000001')
        self.assertEqual(labeled[0]['labels']['10']['move'],'up')
        self.assertGreater(labeled[0]['labels']['10']['log_return'],0)


if __name__=='__main__':unittest.main()
