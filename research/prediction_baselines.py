"""CPU/stdlib forecast baselines with train-only transforms and proper scores.

No orders, fills or PnL. These forecasts cannot validate an execution edge.
"""
import hashlib
import json
import math
import random
from statistics import fmean

from research.causal_features import FEATURES

CLASSES=('down','neutral','up')


def _training(rows,horizon):
    if type(horizon) is not int or horizon<=0 or len(rows)<2:raise ValueError('Positive horizon and at least two training rows required')
    seen=set();previous=None
    for row in rows:
        if (row['id'] in seen or not row['eligible'] or not row['labels'][str(horizon)]['valid']
                or len(row['features'])!=len(FEATURES) or not all(math.isfinite(x) for x in row['features'])
                or not math.isfinite(row['labels'][str(horizon)]['log_return'])):
            raise ValueError('Training rows must be unique, finite and uncensored')
        at=row['decision_ns'];end=row['labels'][str(horizon)]['end_ns']
        if (type(at) is not int or at<0 or type(end) is not int or end!=at+horizon
                or previous is not None and at<=previous):
            raise ValueError('Training observations and label endpoints must be chronological')
        previous=at
        seen.add(row['id'])
    return dict(train_rows=len(rows),train_start_ns=min(r['decision_ns'] for r in rows),
        train_last_decision_ns=max(r['decision_ns'] for r in rows),
        train_last_label_ns=max(r['labels'][str(horizon)]['end_ns'] for r in rows),
        train_ids_sha256=hashlib.sha256(json.dumps([r['id'] for r in rows],separators=(',',':')).encode()).hexdigest())


def _solve(matrix,vector):
    rows=[list(r)+[v] for r,v in zip(matrix,vector)];size=len(vector)
    for col in range(size):
        pivot=max(range(col,size),key=lambda i:abs(rows[i][col]));rows[col],rows[pivot]=rows[pivot],rows[col]
        divisor=rows[col][col]
        if abs(divisor)<1e-15:raise ValueError('Singular baseline fit')
        rows[col]=[v/divisor for v in rows[col]]
        for i in range(size):
            if i==col:continue
            multiplier=rows[i][col];rows[i]=[a-multiplier*b for a,b in zip(rows[i],rows[col])]
    return [r[-1] for r in rows]


def fit_return(rows,horizon,*,kind='ridge',penalty=1.0):
    provenance=_training(rows,horizon)
    if kind not in ('persistence','imbalance','ridge') or not math.isfinite(penalty) or penalty<=0:
        raise ValueError('Declared supported baseline and positive fixed ridge penalty required')
    indices=[] if kind=='persistence' else [1] if kind=='imbalance' else list(range(len(FEATURES)))
    means=[fmean(r['features'][i] for r in rows) for i in indices]
    scales=[math.sqrt(fmean((r['features'][i]-m)**2 for r in rows)) or 1.0 for i,m in zip(indices,means)]
    model=dict(schema_version=1,kind=kind,horizon_ns=horizon,features=list(FEATURES),indices=indices,
        means=means,scales=scales,penalty=penalty,provenance=provenance,
        scope='Forecast only; zero return means persistence of the observable mid')
    if kind=='persistence':model['coefficients']=[0.0];return model
    width=len(indices)+1;matrix=[[0.0]*width for _ in range(width)];vector=[0.0]*width
    for row in rows:
        x=[1.0]+[(row['features'][i]-m)/s for i,m,s in zip(indices,means,scales)]
        y=row['labels'][str(horizon)]['log_return']
        for i in range(width):
            vector[i]+=x[i]*y
            for j in range(width):matrix[i][j]+=x[i]*x[j]
    for i in range(1,width):matrix[i][i]+=penalty
    model['coefficients']=_solve(matrix,vector)
    if not all(math.isfinite(x) for x in model['coefficients']):raise ValueError('Nonfinite baseline coefficients')
    return model


def predict_return(model,features):
    if len(features)!=len(FEATURES) or not all(math.isfinite(x) for x in features):raise ValueError('Finite schema-aligned features required')
    if model['kind']=='persistence':return 0.0
    x=[1.0]+[(features[i]-m)/s for i,m,s in zip(model['indices'],model['means'],model['scales'])]
    value=sum(a*b for a,b in zip(model['coefficients'],x))
    if not math.isfinite(value):raise ValueError('Nonfinite forecast')
    return value


def fit_moves(rows,horizon,*,kind='frequency',alpha=1.0):
    provenance=_training(rows,horizon)
    if kind not in ('frequency','imbalance_bins') or not math.isfinite(alpha) or alpha<=0:
        raise ValueError('Fixed empirical/binned probability baseline required')
    groups=[[float(alpha)]*3 for _ in range(1 if kind=='frequency' else 3)]
    for row in rows:
        label=row['labels'][str(horizon)]['move']
        if label not in CLASSES:raise ValueError('Unknown move target')
        group=0 if kind=='frequency' else _bin(row['features'][1])
        groups[group][CLASSES.index(label)]+=1
    return dict(schema_version=1,kind=kind,horizon_ns=horizon,classes=list(CLASSES),alpha=alpha,
                thresholds=[-1/3,1/3],probabilities=[[v/sum(group) for v in group] for group in groups],provenance=provenance)


def _bin(imbalance):return 0 if imbalance<-1/3 else 1 if imbalance<1/3 else 2


def predict_moves(model,features):
    if len(features)!=len(FEATURES) or not all(math.isfinite(x) for x in features):raise ValueError('Finite schema-aligned features required')
    return list(model['probabilities'][0 if model['kind']=='frequency' else _bin(features[1])])


def return_scores(rows,predictions,horizon):
    if not rows or len(rows)!=len(predictions) or not all(math.isfinite(p) for p in predictions):raise ValueError('Nonempty finite aligned evaluation required')
    target=[r['labels'][str(horizon)]['log_return'] for r in rows]
    if any(not r['eligible'] or not r['labels'][str(horizon)]['valid'] for r in rows) or not all(math.isfinite(y) for y in target):
        raise ValueError('Censored or nonfinite evaluation labels')
    mse=fmean((y-p)**2 for y,p in zip(target,predictions));zero=fmean(y*y for y in target)
    return dict(n=len(rows),mse=mse,mae=fmean(abs(y-p) for y,p in zip(target,predictions)),
                bias=fmean(p-y for y,p in zip(target,predictions)),skill_vs_zero=1-mse/zero if zero else None)


def move_scores(rows,probabilities,horizon):
    if not rows or len(rows)!=len(probabilities):raise ValueError('Aligned nonempty probability evaluation required')
    brier=[];logloss=[];correct=0;counts={c:0 for c in CLASSES};predicted={c:0 for c in CLASSES};hits={c:0 for c in CLASSES}
    for row,ps in zip(rows,probabilities):
        label=row['labels'][str(horizon)]
        if not row['eligible'] or not label['valid'] or len(ps)!=3 or any(not math.isfinite(p) or p<=0 or p>=1 for p in ps) or abs(sum(ps)-1)>1e-12:
            raise ValueError('Uncensored labels and proper strictly positive probabilities required')
        index=CLASSES.index(label['move']);winner=max(range(3),key=lambda i:ps[i])
        brier.append(sum((p-(i==index))**2 for i,p in enumerate(ps)));logloss.append(-math.log(ps[index]))
        counts[CLASSES[index]]+=1;predicted[CLASSES[winner]]+=1
        if winner==index:correct+=1;hits[CLASSES[index]]+=1
    return dict(n=len(rows),brier=fmean(brier),log_loss=fmean(logloss),accuracy=correct/len(rows),class_counts=counts,
        recall={c:hits[c]/counts[c] if counts[c] else None for c in CLASSES},
        precision={c:hits[c]/predicted[c] if predicted[c] else None for c in CLASSES})


def block_improvement(rows,baseline,candidate,horizon,*,step_ns,block_ns,repetitions=2000,seed=0):
    if (len(rows)!=len(baseline) or len(rows)!=len(candidate) or not rows or type(step_ns) is not int
            or type(block_ns) is not int or step_ns<=0 or block_ns<2*horizon or block_ns%step_ns
            or type(repetitions) is not int or not 1<=repetitions<=10000):
        raise ValueError('Fixed aligned temporal block design required')
    groups={};expected=block_ns//step_ns
    for row,b,c in zip(rows,baseline,candidate):
        target=row['labels'][str(horizon)]
        if not row['eligible'] or not target['valid'] or not all(math.isfinite(p) for p in (b,c,target['log_return'])):
            raise ValueError('Finite uncensored block comparisons required')
        y=target['log_return'];key=(row['epoch'],row['continuity_id'],row['decision_ns']//block_ns)
        groups.setdefault(key,[]).append((row['decision_ns'],(y-b)**2-(y-c)**2))
    blocks=[]
    for values in groups.values():
        times=sorted(t for t,_ in values)
        if (len(times)==expected and len(set(times))==expected
                and all(b-a==step_ns for a,b in zip(times,times[1:]))):
            blocks.append(fmean(v for _,v in values))
    result=dict(block_ns=block_ns,complete_blocks=len(blocks),excluded_partial_blocks=len(groups)-len(blocks),
                repetitions=repetitions,seed=seed,mean_improvement=fmean(blocks) if blocks else None,
                interpretation='Block bootstrap diagnostic, not independent ticks or independent-day evidence')
    if len(blocks)<20:result['status']='insufficient_temporal_blocks';return result
    rng=random.Random(seed)
    draws=sorted(fmean(rng.choice(blocks) for _ in blocks) for _ in range(repetitions))
    result.update(status='diagnostic_available',interval_95=[draws[int(.025*(repetitions-1))],draws[int(.975*(repetitions-1))]])
    return result
