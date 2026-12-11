"""Causal historical/strategy book playback of native-validated L3 frames.

This supplies market observations, not resolved executions. Do not feed native
quantity reductions to Simulator._trade or call them cancellations implicitly.
"""
import heapq

from research.native_replay import HistoricalBook


class MarketReplay:
    def __init__(self, history, clock, *, stream, bootstrap_received_ns=None,
                 observed_mapping=None, max_frames=200_000):
        if not isinstance(stream, str) or not stream or type(max_frames) is not int or max_frames <= 0:
            raise ValueError('Stable stream identity and frame budget required')
        if clock.profile.market_mode == 'observed' and observed_mapping is None:
            raise ValueError('Observed replay requires caller-declared receipt clock mapping')
        if bootstrap_received_ns is not None and (type(bootstrap_received_ns) is not int or bootstrap_received_ns < 0):
            raise ValueError('Explicit nonnegative checkpoint bootstrap arrival required')
        self.truth = HistoricalBook();self.view = HistoricalBook()
        self.clock = clock;self.events = [];self.now = 0
        self.notifications = [];self.accepted = False
        self._counter = 0;self._max_frames = max_frames
        segments = set();ends = 0;last_exchange = 0;seen_snapshot = False
        for number, item in enumerate(history):
            if number >= max_frames:
                raise ValueError('Market replay frame budget reached')
            segments.add(item['segment'])
            if len(segments) > 1:
                raise ValueError('Start independent replay epochs at source/generation boundaries')
            frame = item['native'];kind = frame['kind']
            if kind == 'validated_end':
                ends += 1
                continue
            if ends:
                raise ValueError('Native frames after validation end')
            if kind in ('connected', 'control'):
                continue
            if kind == 'disconnected':
                raise ValueError('Closed generation needs an explicit validity-boundary policy')
            if kind not in ('snapshot', 'update'):
                raise ValueError('Unsupported native frame')
            if not seen_snapshot and kind != 'snapshot':
                raise ValueError('Playback requires an initial snapshot')
            exchange = max(last_exchange, frame['exchange_ns'])
            last_exchange = exchange;seen_snapshot = True
            self._push(exchange, 0, 'truth', item)
            if item['derived_checkpoint']:
                if kind != 'snapshot' or bootstrap_received_ns is None or bootstrap_received_ns < exchange:
                    raise ValueError('Derived state requires explicit causal bootstrap availability')
                if item.get('active_data_indices') or item.get('warmup_data_indices'):
                    raise ValueError('Checkpoint seeds cannot become market observations')
                delivered = bootstrap_received_ns
                clock.last_delivery[stream] = max(delivered, clock.last_delivery.get(stream, delivered))
            else:
                if item.get('event_id') is None or item.get('wire_index') is None:
                    raise ValueError('Ordinary market frames need stable raw identities')
                observed = observed_mapping(item) if observed_mapping else None
                delivered = clock.delivery(stream, item['wire_index'], item['event_id'], exchange, observed_ns=observed)
            self._push(delivered, 1, 'delivery', item)
        if ends != 1 or not seen_snapshot:
            raise ValueError('A complete validated native prefix is required')
        self.accepted = True

    def _push(self, at, priority, kind, item):
        self._counter += 1
        heapq.heappush(self.events, (at, priority, self._counter, kind, item))

    def advance(self, until, on_market=None):
        if not self.accepted or type(until) is not int or until < self.now:
            raise ValueError('Invalid playback time or unaccepted history')
        while self.events and self.events[0][0] <= until:
            at, _, _, kind, item = heapq.heappop(self.events)
            self.now = at
            book = self.truth if kind == 'truth' else self.view
            frame = item['native']
            if book.generation is None:
                book.generation = frame['generation']
            book.apply(frame)
            if kind == 'delivery' and (item['active_data_indices'] or item['warmup_data_indices']):
                notification = {'event_id': item['event_id'], 'received_ns': at,
                                'symbol': frame['symbol'],
                                'kind': frame['kind'], 'generation': frame['generation'],
                                'reset': frame['kind'] == 'snapshot',
                                'exchange_ns': frame['exchange_ns'], 'role': item['role'],
                                'active_data_indices': list(item['active_data_indices']),
                                'warmup_data_indices': list(item['warmup_data_indices']),
                                'state_sha256': book.fingerprint()}
                if len(self.notifications) >= self._max_frames:
                    raise ValueError('Market notification budget reached')
                self.notifications.append(notification)
                if on_market is not None:
                    # No truth book/frame or future trade attribution in callback.
                    on_market(dict(notification), book.projection())
        self.now = until

    def run(self, on_market=None):
        if self.events:
            self.advance(max(event[0] for event in self.events), on_market)
        return self.notifications


def compact_reconstruction(history, lower_bound_ns):
    """Collapse verified reconstruction-only prefix for repeated book scenarios.

    This is ephemeral book initialization, not a persisted dataset checkpoint or
    a market frame. It cannot restore prehistory for features or outstanding
    delayed arrivals. MarketReplay still requires caller-declared bootstrap
    availability. No active or feature-warmup observations may be discarded.
    """
    if type(lower_bound_ns) is not int or lower_bound_ns < 0:
        raise ValueError('Nonnegative reconstruction boundary required')
    history = list(history)
    if len({r['segment'] for r in history}) != 1 or not history or history[-1]['native']['kind'] != 'validated_end':
        raise ValueError('One accepted native segment required for compaction')
    book = HistoricalBook();last = None;cut = 0;high_water = 0
    for index, item in enumerate(history):
        frame = item['native'];kind = frame['kind']
        if kind in ('snapshot', 'update'):
            if max(high_water, frame['exchange_ns']) >= lower_bound_ns:
                break
            if item['active_data_indices'] or item['warmup_data_indices']:
                raise ValueError('Cannot discard active or feature-warmup history')
            book.apply(frame);high_water = max(high_water, frame['exchange_ns'])
            if book.fingerprint() != item['state_sha256']:
                raise ValueError('Reconstruction source state changed')
            last = item
        elif kind in ('connected', 'control'):
            book.apply(frame)
        else:
            break
        cut = index+1
    if last is None:
        return history
    import json
    import zlib
    projection = book.projection()
    snapshot = dict(last['native'], kind='snapshot', exchange_ns=high_water,
                    upserts=projection, removed=[], edits=[], visible_orders=len(projection),
                    state_crc32=zlib.crc32(json.dumps(projection, ensure_ascii=False, separators=(',', ':')).encode()),
                    derived_from_validated_reconstruction=True)
    seed = dict(last, raw=None, native=snapshot, changes=[], historical_orders=projection,
                derived_checkpoint=True, event_id=None, wire_index=None, role='reconstruction',
                active_data_indices=[], warmup_data_indices=[])
    return [seed]+history[cut:]
