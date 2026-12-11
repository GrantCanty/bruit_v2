"""Independent batched-trade observations with explicit frame availability.

Use accepted, hash-verified replay_dataset.iter_range input. This validates the
Python envelope/trade contract; native retained trade replay remains separate.
"""
import heapq
import json

from rust.tools.replay_catalog import timestamp_ns
from research.execution import decimal


class TradeReplay:
    def __init__(self, items, clock, *, stream, observed_mapping=None, max_records=250_000,
                 max_trades=500_000):
        if (not isinstance(stream,str) or not stream or any(type(v) is not int or v<=0 for v in (max_records,max_trades))):
            raise ValueError('Stable trade stream and positive resource limits required')
        if clock.profile.market_mode=='observed' and observed_mapping is None:
            raise ValueError('Observed trades require explicit receipt clock mapping')
        self.clock=clock;self.events=[];self.notifications=[];self.now=0;self.accepted=False
        active=None;previous=None;last_ms=-1;last_offset=None;segment=None;count=0;seen=set()
        for number,item in enumerate(items):
            count+=1
            if count>max_records:raise ValueError('Trade record budget reached')
            if segment is None:segment=item['segment']
            if item['segment']!=segment:raise ValueError('Use independent trade replay epochs at segment boundaries')
            raw=item['raw']
            if not isinstance(raw,bytes) or len(raw)>16*1024**2 or not raw.endswith(b'\n'):
                raise ValueError('Invalid/oversized trade capture record')
            row=json.loads(raw,parse_float=str);generation=row['generation'];received=row['received_ms']
            if type(generation) is not int or generation<0 or type(received) is not int or received<last_ms:
                raise ValueError('Trade generation/receipt clock failure')
            last_ms=received;kind=row['kind']
            if kind=='connected':
                if active is not None or previous is not None:
                    raise ValueError('Use independent trade epochs after reconnect')
                active=previous=generation;last_offset=None;continue
            if active!=generation:raise ValueError('Trade record outside generation')
            if kind=='disconnected':
                raise ValueError('Closed trade generation needs explicit validity-boundary policy')
            if kind!='message':raise ValueError('Unknown trade record kind')
            offset=row.get('received_offset_ns')
            if offset is not None:
                if type(offset) is not int or offset<0 or last_offset is not None and offset<last_offset:
                    raise ValueError('Trade monotonic offset regression')
                last_offset=offset
            message=row['message']
            if message.get('success') is False:raise ValueError('Recorded trade subscription rejection')
            if message.get('channel')!='trade':continue
            if message.get('type')=='snapshot':continue  # historical executions are not new observations
            if message.get('type')!='update' or not message.get('data'):
                raise ValueError('Invalid trade update')
            stamps=[]
            for event in message['data']:
                identity=(event['symbol'],event['trade_id'])
                if (not isinstance(event['symbol'],str) or not event['symbol'] or type(event['trade_id']) is not int
                        or event['trade_id']<0 or identity in seen or event['side'] not in ('buy','sell')
                        or min(decimal(event['price']),decimal(event['qty']))<=0):
                    raise ValueError('Invalid/duplicate trade event')
                seen.add(identity);stamps.append(timestamp_ns(event['timestamp']))
                if len(seen)>max_trades:raise ValueError('Trade event budget reached')
            available=max(stamps)
            for bound in (row.get('source_frame_exchange_ns'),item.get('frame_exchange_ns')):
                if bound is not None:
                    if type(bound) is not int or bound<available:
                        raise ValueError('Trade frame availability predates constituent execution')
                    available=bound
            indices=list(item['active_data_indices']);warmup=list(item['warmup_data_indices'])
            selected=indices+warmup
            if len(set(selected))!=len(selected) or any(type(i) is not int or not 0<=i<len(stamps) for i in selected):
                raise ValueError('Invalid trade observation masks')
            if item.get('derived_checkpoint') or item.get('event_id') is None or item.get('wire_index') is None:
                raise ValueError('Trades require original stable frame identity')
            observed=observed_mapping(item) if observed_mapping else None
            delivered=clock.delivery(stream,item['wire_index'],item['event_id'],available,observed_ns=observed)
            # Schedule the envelope once, not each execution with an earlier clock.
            if selected:
                notice={'event_id':item['event_id'],'received_ns':delivered,'frame_available_ns':available,
                        'availability_basis':'latest_execution_lower_bound_not_measured_publication',
                        'generation':generation,'role':item['role'],
                        'active_trades':[dict(message['data'][i]) for i in indices],
                        'warmup_trades':[dict(message['data'][i]) for i in warmup]}
                heapq.heappush(self.events,(delivered,number,notice))
        if count==0:raise ValueError('Empty trade replay input')
        self.accepted=True

    def advance(self,until,on_trades=None):
        if not self.accepted or type(until) is not int or until<self.now:
            raise ValueError('Invalid trade playback time')
        while self.events and self.events[0][0]<=until:
            at,_,notice=heapq.heappop(self.events);self.now=at
            self.notifications.append(notice)
            if on_trades is not None:
                import copy
                on_trades(copy.deepcopy(notice))
        self.now=until

    def run(self,on_trades=None):
        if self.events:self.advance(max(e[0] for e in self.events),on_trades)
        return self.notifications
