"""Causal fixed-grid observations and censored return/move labels.

Consumes delivered native-book projections and whole TradeReplay notifications.
It does not consume reconciliation graphs, assign fills, or submit orders.
All book deltas must already have been applied/CRC-validated by the replay layer.
Model values are finite Python float64; source prices/quantities remain exact.
"""
from collections import deque
from dataclasses import dataclass,asdict
from decimal import Decimal
import hashlib
import json
import math
from functools import wraps

from research.execution import decimal,exact
from rust.tools.replay_catalog import timestamp_ns

FEATURES=('spread_bps','depth_imbalance','microprice_offset_bps',
          'trade_pressure','trade_to_depth_ratio','book_age_ms')
ALGORITHM='causal-received-grid-v2'


def fail_closed(method):
    @wraps(method)
    def wrapped(self,*args,**kwargs):
        if self.failed:raise ValueError('Feature epoch previously failed; start a new validated epoch')
        try:return method(self,*args,**kwargs)
        except BaseException:
            self.failed=True;self.valid=False;self.continuity+=1
            raise
    return wrapped


@dataclass(frozen=True)
class Schema:
    step_ns:int
    freshness_ns:int
    warmup_ns:int
    trade_lookback_ns:int
    depth_levels:int=10
    max_samples:int=100_000
    max_events:int=250_000

    def __post_init__(self):
        for key,value in asdict(self).items():
            if type(value) is not int or value<0 or (key!='warmup_ns' and value==0):
                raise ValueError('Explicit nonnegative warmup and positive integer feature limits required')

    def manifest(self):
        body=dict(algorithm=ALGORITHM,**asdict(self),features=list(FEATURES),numeric='float64',
            numerical_tolerance=dict(absolute=1e-12,relative=1e-10),
            sample_policy='All feed updates applied; sample latest delivered state on fixed grid, after equal-time deliveries',
            trade_window='Receipt-time (decision-lookback, decision], whole selected batches only',
            freshness_clock='Exchange-message high-water; raw exchange stamps remain distinct',
            boundary_policy='Independent coverage epoch; never backfill leading prices or bridge stale/reset intervals')
        return dict(body,sha256=hashlib.sha256(json.dumps(body,sort_keys=True,separators=(',',':')).encode()).hexdigest())


@exact
def book_features(projection,levels):
    seen=set();depth={'buy':{},'sell':{}}
    for row in projection:
        if len(row)!=6 or row[0] not in depth or row[1] in seen:raise ValueError('Invalid native projection identity/schema')
        seen.add(row[1]);price,quantity=decimal(row[2]),decimal(row[3])
        if min(price,quantity)<=0:raise ValueError('Positive exact book values required')
        depth[row[0]][price]=depth[row[0]].get(price,0)+quantity
    bids=sorted(depth['buy'],reverse=True);asks=sorted(depth['sell'])
    if not bids or not asks or bids[0]>=asks[0]:raise ValueError('Invalid/crossed native projection')
    bid,ask=bids[0],asks[0];mid=(bid+ask)/2
    bq,aq=depth['buy'][bid],depth['sell'][ask]
    total_bid=sum(depth['buy'][p] for p in bids[:levels]);total_ask=sum(depth['sell'][p] for p in asks[:levels])
    micro=(ask*bq+bid*aq)/(bq+aq)
    return dict(mid=str(mid),top_depth=total_bid+total_ask,spread_bps=float(10000*(ask-bid)/mid),
        depth_imbalance=float((total_bid-total_ask)/(total_bid+total_ask)),
        microprice_offset_bps=float(10000*(micro-mid)/mid))


class CausalGrid:
    def __init__(self,schema,*,dataset_id,scenario_id,epoch,symbol,book_generation,
                 trade_generation,coverage_start_ns,coverage_end_ns,start_ns,end_ns):
        if not isinstance(schema,Schema):raise ValueError('Versioned feature schema required')
        if any(not isinstance(s,str) or not s for s in (dataset_id,scenario_id,epoch,symbol)):
            raise ValueError('Dataset/scenario/epoch/instrument identities required')
        if (any(type(n) is not int or n<0 for n in (book_generation,trade_generation,
                coverage_start_ns,coverage_end_ns,start_ns,end_ns))
                or not coverage_start_ns<=start_ns<end_ns<=coverage_end_ns):
            raise ValueError('Explicit independent feed generations and supported epoch bounds required')
        if (end_ns-start_ns+schema.step_ns-1)//schema.step_ns>schema.max_samples:
            raise ValueError('Feature sample budget reached')
        self.schema=schema;self.dataset_id=dataset_id;self.scenario_id=scenario_id
        self.schema_sha256=schema.manifest()['sha256'];self.failed=False
        self.epoch=epoch;self.symbol=symbol;self.book_generation=book_generation
        self.trade_generation=trade_generation;self.coverage_start=coverage_start_ns
        self.coverage_end=coverage_end_ns;self.start=start_ns;self.end=end_ns;self.next=start_ns
        self.now=coverage_start_ns;self.last_sample=None;self.book=None;self.book_notice=None
        self.high_water=None;self.valid=False;self.valid_since=None;self.continuity=0
        self.trade_queue=deque();self.frame_ids=set();self.trade_ids=set();self.samples=[];self.events=0

    def configuration(self):
        return dict(schema=self.schema.manifest(),dataset_id=self.dataset_id,scenario_id=self.scenario_id,
            epoch=self.epoch,symbol=self.symbol,book_generation=self.book_generation,
            trade_generation=self.trade_generation,coverage=[self.coverage_start,self.coverage_end],
            sampling=[self.start,self.end],scope='Causal forecast observations; no fills, fees or executable PnL')

    def _expire(self,at):
        if self.valid and at>self.high_water+self.schema.freshness_ns:
            self.valid=False;self.valid_since=None;self.continuity+=1

    def _before(self,at,identity):
        if (type(at) is not int or at<self.now or at>=self.coverage_end
                or self.last_sample is not None and at<=self.last_sample
                or not isinstance(identity,str) or not identity or identity in self.frame_ids):
            raise ValueError('Past/duplicate/out-of-epoch observation refused')
        self.events+=1
        if self.events>self.schema.max_events:raise ValueError('Feature event budget reached')
        while self.next<at and self.next<self.end:
            self._sample(self.next);self.next+=self.schema.step_ns
        self._expire(at);self.now=at;self.frame_ids.add(identity)

    @fail_closed
    def on_book(self,notice,projection):
        at=notice['received_ns'];self._before(at,notice['event_id'])
        if (notice.get('symbol')!=self.symbol or notice['generation']!=self.book_generation
                or type(notice['exchange_ns']) is not int or not 0<=notice['exchange_ns']<=at):
            raise ValueError('Wrong book instrument/generation or noncausal clock')
        values=book_features(projection,self.schema.depth_levels)
        if notice['reset']:
            self.continuity+=1;self.valid=False;self.valid_since=None
        self.high_water=max(self.high_water or notice['exchange_ns'],notice['exchange_ns'])
        self.book=values;self.book_notice=dict(notice)
        fresh=at<=self.high_water+self.schema.freshness_ns
        if fresh and not self.valid:self.valid_since=at
        self.valid=fresh

    @fail_closed
    @exact
    def on_trades(self,notice):
        at=notice['received_ns'];self._before(at,notice['event_id'])
        bound=notice['frame_available_ns']
        if notice['generation']!=self.trade_generation or type(bound) is not int or not 0<=bound<=at:
            raise ValueError('Wrong trade generation or early batch arrival')
        buy=sell=decimal('0')
        for event in notice['active_trades']+notice['warmup_trades']:
            identity=(event['symbol'],event['trade_id'])
            if (event['symbol']!=self.symbol or identity in self.trade_ids or event['side'] not in ('buy','sell')
                    or timestamp_ns(event['timestamp'])>bound or min(decimal(event['qty']),decimal(event['price']))<=0):
                raise ValueError('Wrong/duplicate trade or constituent unavailable at frame time')
            if len(self.trade_ids)>=self.schema.max_events:raise ValueError('Feature trade-ID budget reached')
            self.trade_ids.add(identity)
            if event['side']=='buy':buy+=decimal(event['qty'])
            else:sell+=decimal(event['qty'])
        self.trade_queue.append((at,buy,sell))

    @exact
    def _sample(self,at):
        self._expire(at)
        while self.trade_queue and self.trade_queue[0][0]<=at-self.schema.trade_lookback_ns:self.trade_queue.popleft()
        reason=('leading_missing' if self.book is None else 'stale_book' if not self.valid else
            'warmup' if at-self.valid_since<self.schema.warmup_ns else
            'trade_window_before_coverage' if at-self.schema.trade_lookback_ns<self.coverage_start else None)
        values=None;mid=None
        if reason is None:
            buy=sum((row[1] for row in self.trade_queue),decimal('0'))
            sell=sum((row[2] for row in self.trade_queue),decimal('0'));total=buy+sell
            values=[self.book['spread_bps'],self.book['depth_imbalance'],self.book['microprice_offset_bps'],
                    float((buy-sell)/total) if total else 0.0,float(total/self.book['top_depth']),(at-self.high_water)/1_000_000]
            if not all(math.isfinite(x) for x in values):raise ValueError('Nonfinite model feature')
            mid=self.book['mid']
        identity=[self.dataset_id,self.scenario_id,self.epoch,self.symbol,at,self.schema_sha256]
        sample=dict(id=hashlib.sha256(json.dumps(identity,separators=(',',':')).encode()).hexdigest(),
            epoch=self.epoch,continuity_id=self.continuity,symbol=self.symbol,decision_ns=at,
            eligible=reason is None,excluded_reason=reason,features=values,mid=mid,
            book_event_id=self.book_notice['event_id'] if self.book_notice else None,
            book_exchange_ns=self.book_notice['exchange_ns'] if self.book_notice else None,
            book_exchange_high_water_ns=self.high_water,
            book_received_ns=self.book_notice['received_ns'] if self.book_notice else None)
        self.samples.append(sample);self.last_sample=at

    @fail_closed
    def advance(self,until):
        if type(until) is not int or not self.now<=until<=self.end:raise ValueError('Invalid feature timer advance')
        while self.next<=until and self.next<self.end:
            self._sample(self.next);self.next+=self.schema.step_ns
        self.now=until
        return self.samples


@exact
def label_samples(samples,horizons_ns,*,step_ns,tick_size,move_ticks=1):
    if (type(step_ns) is not int or step_ns<=0 or not horizons_ns or len(set(horizons_ns))!=len(horizons_ns)
            or any(type(h) is not int or h<=0 or h%step_ns for h in horizons_ns)
            or type(move_ticks) is not int or move_ticks<=0 or decimal(tick_size)<=0):
        raise ValueError('Positive grid-aligned horizons and exact move threshold required')
    index={s['decision_ns']:s for s in samples}
    if len(index)!=len(samples) or any(b['decision_ns']<=a['decision_ns'] for a,b in zip(samples,samples[1:])):
        raise ValueError('Strict chronological unique samples required')
    if any(b['decision_ns']-a['decision_ns']!=step_ns for a,b in zip(samples,samples[1:])):
        raise ValueError('Complete fixed grid including invalid observations required')
    threshold=decimal(tick_size)*move_ticks;result=[]
    for row in samples:
        labels={}
        for horizon in horizons_ns:
            future=index.get(row['decision_ns']+horizon)
            reason=('ineligible_origin' if not row['eligible'] else 'right_censored_or_missing_grid' if future is None else
                'coverage_or_epoch_boundary' if not future['eligible'] or future['epoch']!=row['epoch']
                    or future['continuity_id']!=row['continuity_id'] else None)
            label=dict(valid=reason is None,excluded_reason=reason,end_ns=row['decision_ns']+horizon)
            if reason is None:
                mids=(row['mid'],future['mid'])
                if any(not isinstance(m,str) or len(m)>128 for m in mids):raise ValueError('Exact derived mid strings required')
                current,reference=map(Decimal,mids)
                if any(not m.is_finite() or m<=0 for m in (current,reference)):raise ValueError('Invalid derived reference mid')
                change=reference-current
                label.update(log_return=math.log1p(float(change/current)),
                    move='up' if change>=threshold else 'down' if change<=-threshold else 'neutral',
                    reference_mid=str(reference))
            labels[str(horizon)]=label
        result.append(dict(row,labels=labels))
    return result


def purged_splits(samples,*,train,validation,test,horizons_ns):
    intervals=(train,validation,test)
    if (not horizons_ns or any(type(h) is not int or h<=0 for h in horizons_ns)
            or any(len(p)!=2 or any(type(n) is not int for n in p) or p[0]>=p[1] for p in intervals)
            or not train[1]<=validation[0] or not validation[1]<=test[0]):
        raise ValueError('Disjoint chronological train/validation/test intervals required')
    result={name:[] for name in ('train','validation','test')}
    for row in samples:
        if not row['eligible'] or any(not row['labels'][str(h)]['valid'] for h in horizons_ns):continue
        for name,(low,high) in zip(result,intervals):
            if low<=row['decision_ns']<high and all(row['labels'][str(h)]['end_ns']<high for h in horizons_ns):
                result[name].append(row)
    return result
