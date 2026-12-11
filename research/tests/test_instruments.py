import copy
from decimal import Decimal
import unittest

from research.execution import Simulator, RiskRejection
from research.instruments import InstrumentRules, FeeScenario, RuleViolation
from research.latency import Clock, Profile


class InstrumentTests(unittest.TestCase):
    def rules(self, **kw):
        values = dict(name='synthetic-rules-v1', venue='test', symbol='TEST/USD',
                      as_of='2026-12-11T00:00:00Z', source='hand-worked synthetic scenario',
                      price_increment='0.1', quantity_increment='0.01', minimum_quantity='0.02',
                      minimum_notional='1.00', maximum_quantity='5')
        return InstrumentRules(**dict(values, **kw))

    def fees(self, **kw):
        values = dict(name='synthetic-fees-v1', venue='test', symbol='TEST/USD',
                      as_of='2026-12-11T00:00:00Z', source='declared test fee scenario',
                      maker_bps='-1', taker_bps='10')
        return FeeScenario(**dict(values, **kw))

    def sim(self, **kw):
        sim = Simulator('1000', '1', '-1', '10', '5', instrument_rules=self.rules(),
                        fee_scenario=self.fees(), **kw)
        sim.seed_book([dict(id='bid', side='buy', price='99', quantity='1'),
                       dict(id='ask', side='sell', price='101', quantity='1')])
        return sim

    def test_tick_lot_minimum_and_maximum_reject_without_rounding(self):
        rules = self.rules()
        rules.validate('100.0', '0.02')
        for price, qty, reason in [('100.01','0.02','tick'),('100','0.021','lot'),
                                   ('100','0.01','minimum quantity'),('1','0.02','notional'),
                                   ('100','5.01','maximum')]:
            with self.subTest(price=price,qty=qty), self.assertRaisesRegex(RuleViolation,reason):
                rules.validate(price,qty)
        sim = self.sim()
        with self.assertRaisesRegex(RiskRejection, 'tick'):
            sim.send_order('invalid','buy','99.01','0.1',0,0)
        self.assertFalse(sim.orders);self.assertEqual(sim.client_reserved(),(0,0))

    def test_exact_small_quantities_and_boolean_float_refusal(self):
        rules = self.rules(price_increment='0.0000000000000000000000000001',
                           quantity_increment='0.0000000000000000000000000001',
                           minimum_quantity='0.0000000000000000000000000001',
                           minimum_notional='0.0000000000000000000000000001')
        rules.validate('1.0000000000000000000000000001','0.0000000000000000000000000001')
        for value in (True, 1.1):
            with self.assertRaises(ValueError):rules.validate(value,'1')
        with self.assertRaises(ValueError):self.rules(price_increment=0.1)

    def test_versioned_roundtrip_and_tamper_detection(self):
        for obj in (self.rules(),self.fees()):
            manifest=obj.manifest()
            self.assertEqual(type(obj).from_manifest(manifest).manifest(),manifest)
            changed=copy.deepcopy(manifest);changed['source']='changed later'
            with self.assertRaisesRegex(ValueError, 'checksum'):
                type(obj).from_manifest(changed)
        with self.assertRaises(ValueError):self.rules(as_of='2026-12-11')
        with self.assertRaises(ValueError):self.rules(maximum_quantity='0.01')

    def test_fee_identity_matches_accounting_and_charged_fill(self):
        sim=self.sim();sim.send_order('ioc','buy','101','0.1',0,0,ioc=True);sim.advance(0)
        self.assertEqual(sim.fees,Decimal('0.0101'))
        self.assertEqual(sim.cash,Decimal('989.8899'))
        self.assertEqual(sim.configuration()['fee_scenario'],self.fees().manifest())
        with self.assertRaisesRegex(ValueError,'differs'):
            Simulator('1000','1','0','0','5',fee_scenario=self.fees())
        with self.assertRaisesRegex(ValueError,'identity'):
            Simulator('1000','1','-1','10','5',instrument_rules=self.rules(),fee_scenario=self.fees(symbol='OTHER/USD'))

    def test_delayed_client_rejection_does_not_create_exchange_order(self):
        clock=Clock(Profile.idealized(),42);sim=self.sim(clock=clock)
        clock.enqueue_order(sim,'off-lot','buy','99','0.011')
        sim.advance(0)
        self.assertNotIn('off-lot',sim.orders)
        self.assertEqual(sim.notifications[0]['kind_report'],'client_risk_rejection')
        self.assertEqual(sim.configuration()['acceptance_scope'],'declared_rule_scenario')


if __name__ == '__main__':unittest.main()
