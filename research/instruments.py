"""Versioned instrument and fee scenarios; no live exchange/account discovery."""
from dataclasses import dataclass, asdict
from datetime import datetime
from decimal import Decimal, localcontext
import hashlib
import json

from research.execution import decimal


class RuleViolation(ValueError):
    pass


def _identity(name, venue, symbol, as_of, source):
    if any(not isinstance(value, str) or not value.strip() for value in (name, venue, symbol, source)):
        raise ValueError('Scenario name, venue, symbol and provenance required')
    if not isinstance(as_of, str) or not as_of.endswith('Z'):
        raise ValueError('UTC as_of timestamp required')
    datetime.fromisoformat(as_of[:-1]+'+00:00')


def _manifest(kind, values):
    body = dict(schema_version=1, kind=kind, **values)
    checksum = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return dict(body, sha256=checksum)


@dataclass(frozen=True)
class InstrumentRules:
    name: str
    venue: str
    symbol: str
    as_of: str
    source: str
    price_increment: str
    quantity_increment: str
    minimum_quantity: str
    minimum_notional: str
    maximum_quantity: str | None = None

    def __post_init__(self):
        _identity(self.name, self.venue, self.symbol, self.as_of, self.source)
        for field in ('price_increment', 'quantity_increment', 'minimum_quantity', 'minimum_notional', 'maximum_quantity'):
            value = getattr(self, field)
            if value is None and field == 'maximum_quantity':
                continue
            if not isinstance(value, str):
                raise ValueError('Rule decimals must be explicit exact strings')
            number = decimal(value)
            if number <= 0:
                raise ValueError('Positive instrument rules required')
        if self.maximum_quantity is not None and decimal(self.maximum_quantity) < decimal(self.minimum_quantity):
            raise ValueError('Maximum quantity below minimum')

    def validate(self, price, quantity):
        price, quantity = decimal(price), decimal(quantity)
        with localcontext() as context:
            context.prec = 192
            if min(price, quantity) <= 0:
                raise RuleViolation('Positive order price and quantity required')
            if price % decimal(self.price_increment):
                raise RuleViolation('Price is off tick; implicit rounding is disabled')
            if quantity % decimal(self.quantity_increment):
                raise RuleViolation('Quantity is off lot; implicit rounding is disabled')
            if quantity < decimal(self.minimum_quantity):
                raise RuleViolation('Below minimum quantity')
            if self.maximum_quantity is not None and quantity > decimal(self.maximum_quantity):
                raise RuleViolation('Above maximum quantity')
            if price*quantity < decimal(self.minimum_notional):
                raise RuleViolation('Below minimum notional')

    def manifest(self):
        return _manifest('instrument_rules_scenario', asdict(self))

    @classmethod
    def from_manifest(cls, manifest):
        values = {key: value for key, value in manifest.items() if key not in ('sha256', 'schema_version', 'kind')}
        result = cls(**values)
        if result.manifest() != manifest:
            raise ValueError('Instrument rules schema/checksum mismatch')
        return result


@dataclass(frozen=True)
class FeeScenario:
    name: str
    venue: str
    symbol: str
    as_of: str
    source: str
    maker_bps: str
    taker_bps: str

    def __post_init__(self):
        _identity(self.name, self.venue, self.symbol, self.as_of, self.source)
        for value in (self.maker_bps, self.taker_bps):
            if not isinstance(value, str) or decimal(value).copy_abs() > 10000:
                raise ValueError('Explicit exact fee scenario within supported bounds required')

    def manifest(self):
        return _manifest('fee_scenario', asdict(self))

    @classmethod
    def from_manifest(cls, manifest):
        values = {key: value for key, value in manifest.items() if key not in ('sha256', 'schema_version', 'kind')}
        result = cls(**values)
        if result.manifest() != manifest:
            raise ValueError('Fee scenario schema/checksum mismatch')
        return result
