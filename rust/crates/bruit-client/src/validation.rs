//! Read-only private-account preflight. This path never invokes order endpoints.
use crate::{
    error::{Error, Result},
    rest::RestClient,
    session,
};
use serde::Serialize;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
#[derive(Debug, Serialize)]
pub struct PrivateReadiness {
    pub balance_asset_count: usize,
    pub open_order_count: usize,
    pub private_stream_synchronized: bool,
    pub order_submission_attempted: bool,
    pub elapsed_ms: u64,
}
pub async fn private_readiness(
    rest: Arc<RestClient>,
    url: &str,
    budget: Duration,
) -> Result<PrivateReadiness> {
    if budget < Duration::from_secs(1) {
        return Err(Error::Config(
            "private check timeout must be at least one second".into(),
        ));
    }
    let started = Instant::now();
    let deadline = started + budget;
    let balances = timeout_at(deadline, rest.private("Balance", vec![]))
        .await
        .map_err(|_| Error::Disconnected)??;
    let balance_asset_count = balances
        .as_object()
        .ok_or_else(|| Error::Protocol("invalid balances response".into()))?
        .len();
    let open = timeout_at(deadline, rest.private("OpenOrders", vec![]))
        .await
        .map_err(|_| Error::Disconnected)??;
    let open_order_count = open["open"]
        .as_object()
        .ok_or_else(|| Error::Protocol("invalid open orders response".into()))?
        .len();
    let ready = Arc::new(AtomicU64::new(0));
    let stop = CancellationToken::new();
    let mut task = tokio::spawn(session::private_feed(
        rest,
        url.into(),
        ready.clone(),
        stop.clone(),
    ));
    let outcome=timeout_at(deadline,async {
        let mut stable=None;
        loop {
            tokio::select! {
                result=&mut task=>return result.map_err(|e|Error::Task(e.to_string()))?.and(Err(Error::Disconnected)),
                _=tokio::time::sleep(Duration::from_millis(10))=>{}
            }
            let generation=ready.load(Ordering::SeqCst);
            if generation==0 {stable=None;}
            else {match stable {
                Some((old,since)) if old==generation=>{if Instant::now().duration_since(since)>=Duration::from_millis(100) {return Ok(());}},
                _=>stable=Some((generation,Instant::now())),
            }}
        }
    }).await.map_err(|_|Error::Disconnected).and_then(|r|r);
    stop.cancel();
    ready.store(0, Ordering::SeqCst);
    if !task.is_finished() && timeout(Duration::from_secs(2), &mut task).await.is_err() {
        task.abort();
        let _ = task.await;
    }
    outcome?;
    Ok(PrivateReadiness {
        balance_asset_count,
        open_order_count,
        private_stream_synchronized: true,
        order_submission_attempted: false,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}
