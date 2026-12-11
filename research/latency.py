"""Versioned, event-keyed latency scenarios; no global or action-count RNG.

All delays use integer nanoseconds. Profiles are assumptions until measured.
Save generated schedules when exact cross-runtime reproduction is required.
"""
from dataclasses import asdict, dataclass, field
import hashlib
import json
from types import MappingProxyType

STAGES = ('market_data', 'compute', 'order_out', 'cancel_out', 'exchange', 'ack_in', 'fill_in')
ALGORITHM = 'sha256-integer-jitter-geometric-tail-v1'


def draw(seed, component, event, label):
    payload = json.dumps([ALGORITHM, seed, component, event, label], separators=(',', ':')).encode()
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], 'big')


@dataclass(frozen=True)
class Distribution:
    nominal_ns: int = 0
    jitter_ns: int = 0
    tail_probability_ppm: int = 0
    tail_scale_ns: int = 0
    tail_max_ns: int = 0
    burst_group: str = ''
    burst_bucket_ns: int = 100_000_000
    burst_probability_ppm: int = 0
    burst_delay_ns: int = 0
    trace_ns: tuple = ()
    trace_repeat: bool = False
    trace_start_ns: int = 0
    trace_step_ns: int = 0

    def __post_init__(self):
        object.__setattr__(self, 'trace_ns', tuple(self.trace_ns))
        for key in ('nominal_ns', 'jitter_ns', 'tail_probability_ppm', 'tail_scale_ns',
                    'tail_max_ns', 'burst_bucket_ns', 'burst_probability_ppm', 'burst_delay_ns',
                    'trace_start_ns', 'trace_step_ns'):
            value = getattr(self, key)
            if type(value) is not int or value < 0:
                raise ValueError('Nonnegative integer latency parameters required')
        if max(self.tail_probability_ppm, self.burst_probability_ppm) > 1_000_000 or not self.burst_bucket_ns:
            raise ValueError('Invalid probability/bucket')
        if self.tail_probability_ppm and (not self.tail_scale_ns or not self.tail_max_ns):
            raise ValueError('Tail scale and bound required')
        if self.burst_probability_ppm and not self.burst_group:
            raise ValueError('Name correlated burst group explicitly')
        if len(self.trace_ns) > 1_000_000 or any(type(t) is not int or t < 0 for t in self.trace_ns):
            raise ValueError('Invalid or oversized delay trace')
        if self.trace_ns and any((self.nominal_ns, self.jitter_ns, self.tail_probability_ppm,
                                  self.burst_probability_ppm)):
            raise ValueError('Measured traces replace synthetic latency, not add it twice')

    def sample(self, seed, component, event, event_ns, trace_index=None):
        if self.trace_ns:
            if trace_index is None and self.trace_step_ns:
                trace_index = (event_ns-self.trace_start_ns)//self.trace_step_ns
            if type(trace_index) is not int or trace_index < 0:
                raise ValueError('Measured trace requires explicit stable event index')
            if trace_index >= len(self.trace_ns) and not self.trace_repeat:
                raise ValueError('Measured trace exhausted; repeating requires explicit opt-in')
            return self.trace_ns[trace_index % len(self.trace_ns)]
        jitter = draw(seed, component, event, 'jitter') % (2*self.jitter_ns+1) - self.jitter_ns
        tail = 0
        if draw(seed, component, event, 'tail-enabled') % 1_000_000 < self.tail_probability_ppm:
            bits = draw(seed, component, event, 'tail-size')
            zeros = (bits & -bits).bit_length()-1 if bits else 64
            tail = min(self.tail_max_ns, self.tail_scale_ns*(1 << zeros))
        burst = 0
        if self.burst_group:
            bucket = event_ns // self.burst_bucket_ns
            if draw(seed, 'burst:'+self.burst_group, bucket, 'enabled') % 1_000_000 < self.burst_probability_ppm:
                burst = self.burst_delay_ns
        return max(0, self.nominal_ns+jitter+tail+burst)


@dataclass(frozen=True)
class Profile:
    name: str
    stages: dict = field(default_factory=lambda: {stage: Distribution() for stage in STAGES})
    market_mode: str = 'synthetic'

    def __post_init__(self):
        if set(self.stages) != set(STAGES) or self.market_mode not in ('synthetic', 'observed'):
            raise ValueError('Declare every latency stage and supported market mode')
        if any(not isinstance(value, Distribution) for value in self.stages.values()):
            raise ValueError('Invalid latency distribution')
        if self.market_mode == 'observed' and self.stages['market_data'] != Distribution():
            raise ValueError('Observed arrival timing cannot also add synthetic market latency')
        object.__setattr__(self, 'stages', MappingProxyType(dict(self.stages)))

    def manifest(self):
        configuration = {'schema_version': 1, 'algorithm': ALGORITHM, 'name': self.name,
                         'market_mode': self.market_mode,
                         'stages': {key: asdict(value) for key, value in sorted(self.stages.items())}}
        configuration['sha256'] = hashlib.sha256(json.dumps(configuration, sort_keys=True).encode()).hexdigest()
        return configuration

    @classmethod
    def idealized(cls):
        return cls('idealized-zero-configured-delay')

    @classmethod
    def from_manifest(cls, configuration):
        if configuration.get('schema_version') != 1 or configuration.get('algorithm') != ALGORITHM:
            raise ValueError('Unsupported latency profile algorithm/schema')
        profile = cls(configuration['name'],
            {key: Distribution(**value) for key, value in configuration['stages'].items()},
            configuration['market_mode'])
        if profile.manifest()['sha256'] != configuration['sha256']:
            raise ValueError('Latency profile hash mismatch')
        return profile

    @classmethod
    def colocation(cls, nominal_rtt_ns=200_000, jitter_one_way_ns=25_000):
        if type(nominal_rtt_ns) is not int or nominal_rtt_ns < 0:
            raise ValueError('Nonnegative integer nominal RTT required')
        # Explicit symmetric split assumption, not measured exchange processing.
        one_way = nominal_rtt_ns//2
        network = Distribution(one_way, jitter_one_way_ns, 1000, 100_000, 10_000_000,
                               burst_group='network', burst_probability_ppm=100,
                               burst_delay_ns=5_000_000)
        stages = {stage: Distribution() for stage in STAGES}
        stages.update({stage: network for stage in ('market_data', 'order_out', 'cancel_out', 'ack_in', 'fill_in')})
        if nominal_rtt_ns % 2:
            inbound = asdict(network)
            inbound['nominal_ns'] += 1
            stages.update(ack_in=Distribution(**inbound), fill_in=Distribution(**inbound))
        return cls('nominal-colocation-symmetric-rtt-scenario', stages)


class Clock:
    def __init__(self, profile, seed, max_schedule=1_000_000):
        if type(seed) is not int or type(max_schedule) is not int or max_schedule <= 0:
            raise ValueError('Integer seed and positive schedule budget required')
        self.profile, self.seed, self.max_schedule = profile, seed, max_schedule
        self.schedule = []
        self.last_delivery = {}
        self.last_index = {}

    def sample(self, stage, event_id, event_ns, trace_index=None):
        if stage not in STAGES or not isinstance(event_id, str) or type(event_ns) is not int or event_ns < 0:
            raise ValueError('Invalid stage, stable event identity or time')
        if stage == 'market_data' and self.profile.market_mode == 'observed':
            raise ValueError('Use recorded arrival delivery, not a synthetic market sample')
        return self.profile.stages[stage].sample(self.seed, stage, event_id, event_ns, trace_index)

    def delivery(self, stream, wire_index, event_id, exchange_ns, observed_ns=None, trace_index=None):
        """Observed ns must already map receipt time onto the scenario clock.

        This function does not infer a clock offset or subtract timestamp clocks
        to call the result network latency. Streams include source/generation.
        """
        if (not isinstance(stream, str) or not stream or not isinstance(event_id, str)
                or type(exchange_ns) is not int or exchange_ns < 0
                or type(wire_index) is not int or wire_index < 0
                or wire_index <= self.last_index.get(stream, -1)):
            raise ValueError('Preserve strictly increasing recorded stream order')
        if len(self.schedule) >= self.max_schedule:
            raise ValueError('Saved schedule budget reached')
        if self.profile.market_mode == 'observed':
            if type(observed_ns) is not int or observed_ns < exchange_ns:
                raise ValueError('Observed timing requires explicit causal clock calibration')
            proposed = observed_ns
        else:
            proposed = exchange_ns+self.sample('market_data', event_id, exchange_ns, trace_index)
        delivered = max(proposed, self.last_delivery.get(stream, proposed))
        self.last_delivery[stream] = delivered
        self.last_index[stream] = wire_index
        self.schedule.append({'stream': stream, 'wire_index': wire_index, 'event_id': event_id,
                              'exchange_ns': exchange_ns, 'proposed_ns': proposed, 'delivered_ns': delivered,
                              'ordering_hold_ns': delivered-proposed})
        return delivered

    def manifest(self):
        return {'profile': self.profile.manifest(), 'seed': self.seed,
                'schedule': [dict(event) for event in self.schedule],
                'observed_clock_mapping': 'caller-declared canonical clock'}

    def order_path(self, event_id, decision_ns, cancel=False, trace_indices=None):
        indices = trace_indices or {}
        compute = self.sample('compute', event_id, decision_ns, indices.get('compute'))
        send = decision_ns+compute
        stage = 'cancel_out' if cancel else 'order_out'
        outward = self.sample(stage, event_id, send, indices.get(stage))
        network_arrival = send+outward
        processing = self.sample('exchange', event_id, network_arrival, indices.get('exchange'))
        return {'decision_ns': decision_ns, 'send_ns': send,
                'network_arrival_ns': network_arrival, 'exchange_action_ns': network_arrival+processing,
                'compute_ns': compute, 'outbound_ns': outward, 'exchange_processing_ns': processing}

    def enqueue_order(self, simulator, id, side, price, quantity, trace_indices=None, **flags):
        if simulator.clock is not self:
            raise ValueError('Simulator must use this clock for independent acknowledgment/fill paths')
        path = self.order_path(id, simulator.now, trace_indices=trace_indices)
        simulator.schedule(path['send_ns'], 'client_submit', id=id, side=side, price=price,
                           quantity=quantity, outbound_ns=path['exchange_action_ns']-path['send_ns'],
                           report_ns=0, **flags)
        return path

    def enqueue_cancel(self, simulator, id):
        if simulator.clock is not self:
            raise ValueError('Simulator must use this clock')
        path = self.order_path('cancel:'+id, simulator.now, cancel=True)
        simulator.schedule(path['send_ns'], 'client_cancel', id=id,
                           outbound_ns=path['exchange_action_ns']-path['send_ns'])
        return path
