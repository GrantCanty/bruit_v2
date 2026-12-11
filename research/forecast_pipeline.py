"""Bounded no-order forecast pipeline over accepted independent feed replays."""
from research.causal_features import CausalGrid, label_samples, purged_splits
from research.market_replay import MarketReplay
from research.trade_replay import TradeReplay
from research.prediction_baselines import (fit_return, predict_return, return_scores,
    fit_moves, predict_moves, move_scores, block_improvement)


def collect_features(grid, book, trades):
    """Merge delivered feeds; sample only after all equal-time notifications.

    MarketReplay construction must have exhausted the native validated prefix.
    This function never consumes truth projections, reductions or reconciliation.
    Replays and grid are single-use: never reuse partially advanced queues.
    """
    if (not isinstance(grid,CausalGrid) or not isinstance(book,MarketReplay)
            or not isinstance(trades,TradeReplay) or not book.accepted or not trades.accepted
            or book.now or trades.now or grid.samples or grid.events or grid.failed):
        raise ValueError('Fresh accepted feed replays and unused causal grid required')
    if book.clock is not trades.clock:raise ValueError('One declared scenario clock required')
    try:
        while True:
            times=[queue[0][0] for queue in (book.events,trades.events) if queue]
            if not times or min(times)>=grid.end:break
            at=min(times)
            # Truth-only book stages produce no callback. Every delivered selected
            # frame is applied before the timer, including book/trade timestamp ties.
            book.advance(at,grid.on_book)
            trades.advance(at,grid.on_trades)
            if at>=grid.coverage_start:grid.advance(at)
        grid.advance(grid.end)
    except BaseException:
        grid.failed=True;grid.valid=False
        raise
    return dict(configuration=grid.configuration(),rows=grid.samples,
        book_notifications=len(book.notifications),trade_notifications=len(trades.notifications),
        scope='Forecast observations only; no order simulation or PnL')


def evaluate_fixed(rows, *, horizons_ns, step_ns, tick_size, train, validation, test,
                   block_ns, repetitions=2000, seed=0):
    """All fixed models fit before any validation/test prediction is evaluated."""
    labels=label_samples(rows,horizons_ns,step_ns=step_ns,tick_size=tick_size)
    splits=purged_splits(labels,train=train,validation=validation,test=test,horizons_ns=horizons_ns)
    if any(len(part)<2 for part in splits.values()):raise ValueError('Insufficient eligible purged split rows')
    models={}
    for horizon in horizons_ns:
        models[str(horizon)]=dict(
            returns={kind:fit_return(splits['train'],horizon,kind=kind,penalty=1)
                     for kind in ('persistence','imbalance','ridge')},
            moves={kind:fit_moves(splits['train'],horizon,kind=kind,alpha=1)
                   for kind in ('frequency','imbalance_bins')})
    scores={}
    for name in ('validation','test'):
        data=splits[name];scores[name]={}
        for horizon in horizons_ns:
            fitted=models[str(horizon)]
            predictions={kind:[predict_return(model,row['features']) for row in data]
                         for kind,model in fitted['returns'].items()}
            scores[name][str(horizon)]=dict(
                returns={kind:return_scores(data,ps,horizon) for kind,ps in predictions.items()},
                moves={kind:move_scores(data,[predict_moves(model,r['features']) for r in data],horizon)
                       for kind,model in fitted['moves'].items()},
                paired_mse={kind:block_improvement(data,predictions['persistence'],predictions[kind],horizon,
                    step_ns=step_ns,block_ns=block_ns,repetitions=repetitions,seed=seed)
                    for kind in ('imbalance','ridge')})
    return dict(models=models,scores=scores,
        split_counts={name:len(data) for name,data in splits.items()},
        split_bounds=dict(train=train,validation=validation,test=test),
        total_rows=len(rows),ineligible_origins=sum(not r['eligible'] for r in rows),
        excluded_or_purged=len(rows)-sum(map(len,splits.values())),
        scope='Fixed forecast diagnostics; no strategy selection or execution claim')
