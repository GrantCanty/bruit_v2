use crate::{
    config::Config,
    error::{Error, Result},
    execution::{Fill, Portfolio, check_risk},
    market::{MarketView, now_ms},
    rest::RestClient,
    session::Epoch,
    strategy::{OrderIntent, Side},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::Path,
    sync::{Arc, atomic::Ordering},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum JournalEntry {
    Prepared {
        id: String,
        order: OrderIntent,
        time_ms: u64,
    },
    Accepted {
        id: String,
        txid: String,
    },
    Settled {
        id: String,
        result: Value,
    },
    Rejected {
        id: String,
    },
}
/// A locked append-only journal. Every intent is synced before submission.
pub struct Journal {
    file: File,
    pub pending: BTreeMap<String, OrderIntent>,
    seen: BTreeSet<String>,
    accepted: BTreeSet<String>,
}
impl Journal {
    pub fn open(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        file.try_lock()
            .map_err(|_| Error::Config("order journal already in use".into()))?;
        // A newly created journal's directory entry must survive a crash before
        // any durable intent can authorize an exchange submission.
        file.sync_all()?;
        #[cfg(unix)]
        File::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?
        .sync_all()?;
        let mut pending = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut accepted = BTreeSet::new();
        let mut reader = BufReader::new(&file);
        let mut line = String::new();
        while reader.read_line(&mut line)? != 0 {
            if !line.ends_with('\n') {
                return Err(Error::Protocol("incomplete order journal record".into()));
            }
            let entry: JournalEntry = serde_json::from_str(&line)?;
            transition(&mut pending, &mut seen, &mut accepted, &entry)?;
            line.clear();
        }
        Ok(Self {
            file,
            pending,
            seen,
            accepted,
        })
    }
    pub fn append(&mut self, entry: &JournalEntry) -> Result<()> {
        // Validate before touching durable state. Journal updates are outside the
        // market-data path; copies keep memory unchanged if a write/sync fails.
        let mut pending = self.pending.clone();
        let mut seen = self.seen.clone();
        let mut accepted = self.accepted.clone();
        transition(&mut pending, &mut seen, &mut accepted, entry)?;
        let mut bytes = serde_json::to_vec(entry)?;
        bytes.push(b'\n');
        self.file.write_all(&bytes)?;
        self.file.sync_data()?;
        self.pending = pending;
        self.seen = seen;
        self.accepted = accepted;
        Ok(())
    }
}
fn transition(
    pending: &mut BTreeMap<String, OrderIntent>,
    seen: &mut BTreeSet<String>,
    accepted: &mut BTreeSet<String>,
    entry: &JournalEntry,
) -> Result<()> {
    let invalid = || Error::Protocol("invalid order journal transition".into());
    match entry {
        JournalEntry::Prepared { id, order, .. } => {
            if id.is_empty()
                || seen.contains(id)
                || order.symbol.is_empty()
                || order.quantity <= Decimal::ZERO
                || order.limit_price <= Decimal::ZERO
            {
                return Err(invalid());
            }
            seen.insert(id.clone());
            pending.insert(id.clone(), order.clone());
        }
        JournalEntry::Accepted { id, txid } => {
            if !pending.contains_key(id) || accepted.contains(id) || txid.is_empty() {
                return Err(invalid());
            }
            accepted.insert(id.clone());
        }
        JournalEntry::Settled { id, .. } | JournalEntry::Rejected { id } => {
            if !pending.contains_key(id)
                || (matches!(entry, JournalEntry::Rejected { .. }) && accepted.contains(id))
            {
                return Err(invalid());
            }
            pending.remove(id);
            accepted.remove(id);
        }
    }
    Ok(())
}
#[derive(Clone)]
struct Instrument {
    rest_pair: String,
    base: String,
    quote: String,
    lot_decimals: u32,
    pair_decimals: u32,
    order_min: Decimal,
    cost_min: Decimal,
}
pub struct LiveBroker {
    rest: Arc<RestClient>,
    config: Config,
    journal: Journal,
    instruments: BTreeMap<String, Instrument>,
    pub portfolio: Portfolio,
    private_ready: Epoch,
    market_epoch: Epoch,
    initialized: bool,
    marked: BTreeSet<String>,
}
impl LiveBroker {
    pub async fn new(
        config: Config,
        rest: Arc<RestClient>,
        private_ready: Epoch,
        market_epoch: Epoch,
    ) -> Result<Self> {
        if !config.live.enabled {
            return Err(Error::Config("live.enabled must be true".into()));
        }
        let journal = Journal::open(&config.live.journal_path)?;
        let assets = rest.public("AssetPairs", &[]).await?;
        let mut instruments = BTreeMap::new();
        let all = assets
            .as_object()
            .ok_or_else(|| Error::Protocol("asset pair response".into()))?;
        for symbol in &config.symbols {
            let (key, p) = all
                .iter()
                .find(|(_, p)| {
                    p["wsname"]
                        .as_str()
                        .is_some_and(|s| s.replace("XBT/", "BTC/") == *symbol)
                })
                .ok_or_else(|| Error::Config(format!("unsupported instrument {symbol}")))?;
            let text = |name| {
                p[name]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| Error::Protocol(format!("missing instrument {name}")))
            };
            let lot_decimals = p["lot_decimals"]
                .as_u64()
                .ok_or_else(|| Error::Protocol("lot precision missing".into()))?
                as u32;
            let pair_decimals = p["pair_decimals"]
                .as_u64()
                .ok_or_else(|| Error::Protocol("price precision missing".into()))?
                as u32;
            instruments.insert(
                symbol.clone(),
                Instrument {
                    rest_pair: key.clone(),
                    base: text("base")?,
                    quote: text("quote")?,
                    lot_decimals,
                    pair_decimals,
                    order_min: decimal(&p["ordermin"])?,
                    cost_min: p
                        .get("costmin")
                        .map(decimal)
                        .transpose()?
                        .unwrap_or(Decimal::ZERO),
                },
            );
        }
        let mut broker = Self {
            rest,
            config,
            journal,
            instruments,
            portfolio: Portfolio::new(Decimal::ZERO),
            private_ready,
            market_epoch,
            initialized: false,
            marked: BTreeSet::new(),
        };
        broker.recover().await?;
        broker.refresh_balances().await?;
        Ok(broker)
    }
    pub fn observe(&mut self, view: &MarketView) {
        self.portfolio.mark(view);
        self.marked.insert(view.symbol.clone());
        if let Some(position) = self.portfolio.positions.get_mut(&view.symbol)
            && position.average_cost.is_zero()
            && position.quantity > Decimal::ZERO
        {
            position.average_cost = view.bid.price;
        }
        if !self.initialized && self.marked.len() == self.config.symbols.len() {
            self.portfolio.rebase();
            self.initialized = true;
        }
    }
    pub fn valuation_ready(&self) -> bool {
        self.initialized
    }
    pub fn position(&self, symbol: &str) -> Decimal {
        self.portfolio.position(symbol)
    }
    pub async fn recover(&mut self) -> Result<()> {
        let ids: Vec<_> = self.journal.pending.keys().cloned().collect();
        for id in ids {
            self.settle(&id).await?;
        }
        Ok(())
    }
    async fn refresh_balances(&mut self) -> Result<()> {
        let balances = self.rest.private("Balance", vec![]).await?;
        let quote = &self
            .instruments
            .values()
            .next()
            .ok_or_else(|| Error::Config("no instruments".into()))?
            .quote;
        self.portfolio.cash = balances
            .get(quote)
            .map(decimal)
            .transpose()?
            .unwrap_or(Decimal::ZERO);
        for (symbol, instrument) in &self.instruments {
            let quantity = balances
                .get(&instrument.base)
                .map(decimal)
                .transpose()?
                .unwrap_or(Decimal::ZERO);
            let position = self.portfolio.positions.entry(symbol.clone()).or_default();
            position.quantity = quantity;
        }
        Ok(())
    }
    pub async fn submit(&mut self, mut order: OrderIntent, view: &MarketView) -> Result<()> {
        let market_generation = self.market_epoch.load(Ordering::SeqCst);
        let private_generation = self.private_ready.load(Ordering::SeqCst);
        if private_generation == 0
            || view.generation != market_generation
            || !view.fresh(self.config.max_event_age_ms)
        {
            return Err(Error::Risk(
                "market/account stream unavailable or stale".into(),
            ));
        }
        if !self.journal.pending.is_empty() {
            return Err(Error::Uncertain("unresolved journal order".into()));
        }
        let open = self.rest.private("OpenOrders", vec![]).await?;
        if !open["open"]
            .as_object()
            .ok_or_else(|| Error::Protocol("open orders missing".into()))?
            .is_empty()
        {
            return Err(Error::Risk(
                "outstanding account orders require reconciliation".into(),
            ));
        }
        self.refresh_balances().await?;
        self.portfolio.mark(view);
        if !self.valuation_ready() {
            return Err(Error::Risk("waiting for all instrument valuations".into()));
        }
        let instrument = self
            .instruments
            .get(&order.symbol)
            .ok_or_else(|| Error::Risk("unconfigured symbol".into()))?
            .clone();
        order.quantity = order.quantity.round_dp_with_strategy(
            instrument.lot_decimals,
            rust_decimal::RoundingStrategy::ToZero,
        );
        order.limit_price = order.limit_price.round_dp_with_strategy(
            instrument.pair_decimals,
            if order.side == Side::Buy {
                rust_decimal::RoundingStrategy::ToNegativeInfinity
            } else {
                rust_decimal::RoundingStrategy::ToPositiveInfinity
            },
        );
        if order.quantity < instrument.order_min
            || order.quantity * order.limit_price < instrument.cost_min
        {
            return Err(Error::Risk("exchange minimum size/cost".into()));
        }
        check_risk(
            &order,
            view,
            &self.portfolio,
            &self.config.risk,
            self.config.simulation.fee_bps,
        )?;
        // Refreshes can take time; recheck both stream generations and market age.
        if self.market_epoch.load(Ordering::SeqCst) != market_generation
            || self.private_ready.load(Ordering::SeqCst) != private_generation
            || !view.fresh(self.config.max_event_age_ms)
        {
            return Err(Error::Risk("stream changed during reconciliation".into()));
        }
        let id = uuid::Uuid::new_v4().to_string();
        self.journal.append(&JournalEntry::Prepared {
            id: id.clone(),
            order: order.clone(),
            time_ms: now_ms(),
        })?;
        let params = vec![
            ("pair".into(), instrument.rest_pair),
            (
                "type".into(),
                if order.side == Side::Buy {
                    "buy"
                } else {
                    "sell"
                }
                .into(),
            ),
            ("ordertype".into(), "limit".into()),
            ("timeinforce".into(), "IOC".into()),
            ("oflags".into(), "fciq".into()),
            ("volume".into(), order.quantity.to_string()),
            ("price".into(), order.limit_price.to_string()),
            ("cl_ord_id".into(), id.clone()),
        ];
        let guard = || {
            if self.market_epoch.load(Ordering::SeqCst) != market_generation
                || self.private_ready.load(Ordering::SeqCst) != private_generation
                || !view.fresh(self.config.max_event_age_ms)
            {
                return Err(Error::Risk(
                    "market/account changed while waiting to send".into(),
                ));
            }
            Ok(())
        };
        match self.rest.private_guarded("AddOrder", params, guard).await {
            Ok(result) => {
                let txid = result["txid"][0]
                    .as_str()
                    .ok_or_else(|| Error::Uncertain(id.clone()))?
                    .to_owned();
                self.journal.append(&JournalEntry::Accepted {
                    id: id.clone(),
                    txid,
                })?;
                self.settle(&id).await?;
                self.refresh_balances().await?;
                Ok(())
            }
            Err(Error::Risk(reason)) => {
                self.journal.append(&JournalEntry::Rejected { id })?;
                Err(Error::Risk(reason))
            }
            Err(Error::Exchange(reason)) if definitive_rejection(&reason) => {
                self.journal.append(&JournalEntry::Rejected { id })?;
                Err(Error::Exchange(reason))
            }
            Err(_) => {
                // Never retry AddOrder. Search by durable client ID after a timeout.
                self.settle(&id).await.map_err(|_| Error::Uncertain(id))?;
                self.refresh_balances().await?;
                Ok(())
            }
        }
    }
    async fn settle(&mut self, id: &str) -> Result<()> {
        for _ in 0..5 {
            let params = vec![("cl_ord_id".into(), id.into())];
            let open = self.rest.private("OpenOrders", params.clone()).await?;
            if let Some(orders) = open["open"].as_object() {
                for (txid, order) in orders {
                    if order["cl_ord_id"].as_str() == Some(id) {
                        self.rest
                            .private("CancelOrder", vec![("txid".into(), txid.clone())])
                            .await?;
                    }
                }
            } else {
                return Err(Error::Protocol("open order response missing orders".into()));
            }
            let closed = self.rest.private("ClosedOrders", params).await?;
            let orders = closed["closed"]
                .as_object()
                .ok_or_else(|| Error::Protocol("closed order response missing orders".into()))?;
            let mut matching = orders
                .values()
                .filter(|o| o["cl_ord_id"].as_str() == Some(id));
            if let Some(order) = matching.next() {
                if matching.next().is_some() {
                    return Err(Error::Uncertain(
                        "multiple exchange orders match one client ID".into(),
                    ));
                }
                let intent = self
                    .journal
                    .pending
                    .get(id)
                    .ok_or_else(|| Error::Protocol("journal intent missing".into()))?;
                let quantity = decimal(&order["vol_exec"])?;
                let cost = decimal(&order["cost"])?;
                let fee = decimal(&order["fee"])?;
                if !matches!(
                    order["status"].as_str(),
                    Some("closed" | "canceled" | "expired")
                ) || quantity < Decimal::ZERO
                    || quantity > intent.quantity
                    || cost < Decimal::ZERO
                    || fee < Decimal::ZERO
                    || (quantity.is_zero() && (!cost.is_zero() || !fee.is_zero()))
                    || (quantity > Decimal::ZERO && cost <= Decimal::ZERO)
                {
                    return Err(Error::Uncertain(
                        "invalid or nonterminal order settlement".into(),
                    ));
                }
                if self.initialized && quantity > Decimal::ZERO {
                    self.portfolio.apply_fill(&Fill {
                        symbol: intent.symbol.clone(),
                        side: intent.side,
                        quantity,
                        price: cost / quantity,
                        fee,
                        time_ms: now_ms(),
                    })?;
                }
                self.journal.append(&JournalEntry::Settled {
                    id: id.into(),
                    result: order.clone(),
                })?;
                tracing::info!(client_order_id=id, status=?order["status"], "order reconciled");
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        Err(Error::Uncertain(id.into()))
    }
}
pub fn decimal(value: &Value) -> Result<Decimal> {
    let text = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    Decimal::from_str_exact(&text).map_err(|_| Error::Protocol("invalid decimal response".into()))
}

/// Unknown service/internal errors may have happened after acceptance.
/// Only explicit validation/auth/order rejections can safely close an intent.
pub fn definitive_rejection(reason: &str) -> bool {
    reason.split(';').all(|part| {
        let error = part.trim();
        error.starts_with("EOrder:")
            || error.starts_with("EAPI:")
            || error.starts_with("EGeneral:Invalid arguments")
    })
}
