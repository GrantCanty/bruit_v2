"""Conservative generation-boundary jobs from full-source sparse indexes.

Every estimated output includes original generation pre-roll. Splitting wall time
alone does not make a long single generation fit; those cases fail explicitly.
"""


def estimate(catalogs,low,high):
    # Charge dataset metadata/SQLite as well as physically retained feed bytes.
    total=catalogs['trades']['bytes']+100*catalogs['trades']['records']+64*1024**2
    l3=catalogs['level3']
    for generation in l3['generations']:
        if (generation['exchange_max_ns'] is None or generation['exchange_max_ns']<low
                or high is not None and generation['exchange_min_ns']>=high):continue
        blocks=[b for b in l3['blocks'] if b['start_byte']<generation['end_byte']
            and b['end_byte']>generation['start_byte'] and b['exchange_min_ns'] is not None
            and b['exchange_max_ns']>=low and (high is None or b['exchange_min_ns']<high)]
        if not blocks:continue
        # A selected delta needs everything from its own original generation start.
        last=min(generation['end_byte'],max(b['end_byte'] for b in blocks))
        total+=last-generation['start_byte']+generation['last_record']-generation['first_record']+1+512
    return total


def partition(catalogs,bounds,max_dataset_bytes):
    if type(max_dataset_bytes) is not int or max_dataset_bytes<=0:raise ValueError('Positive partition byte limit required')
    low,high=bounds['start_ns'],bounds['end_ns']
    cuts=sorted({g['exchange_max_ns']+1 for g in catalogs['level3']['generations']
        if g['exchange_max_ns'] is not None and g['exchange_max_ns']+1>low
        and (high is None or g['exchange_max_ns']+1<high)})
    if high is None and cuts:cuts=cuts[:-1]
    ends=cuts+[high]
    result=[]
    while True:
        eligible=[end for end in ends if (end is None or end>low)
                  and estimate(catalogs,low,end)<=max_dataset_bytes]
        if not eligible:
            raise ValueError('Original generation pre-roll cannot fit; checkpoint bootstrap or a larger declared job is required')
        end=eligible[-1]
        result.append(dict(start_ns=low,end_ns=end,estimated_dataset_bytes=estimate(catalogs,low,end)))
        if end==high:return result
        low=end
