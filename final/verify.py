import json,statistics
from pathlib import Path
p=Path('results')
d=json.loads((p/'data.json').read_text())
raw=[json.loads(i) for i in (p/'raw.jsonl').read_text().splitlines()]
assert len(raw)==d['raw']==len({(r['ts'],r['sensor']) for r in raw})==180
groups={};bad=[];alarms=[]
for r in raw:
    v=r['value'] if r['unit']=='C' else round((r['value']-32)*5/9,2)
    if not -40<=v<=60:bad.append(r);continue
    if v>30:alarms.append(dict(ts=r['ts'],sensor=r['sensor'],c=v))
    groups.setdefault((r['ts']-r['ts']%5,r['sensor']),[]).append((r['ts'],v))
assert alarms==d['alerts'] and bad==d['rejected']
assert len(groups)==len(d['windows'])==36
for w in d['windows']:
    pairs=groups.pop((w['start'],w['sensor']))
    values=[v for t,v in pairs]
    assert int(w['n'])==len(values) and w['last_c']==max(pairs)[1]
    assert min(values)==w['low_c'] and max(values)==w['high_c']
    assert abs(statistics.mean(values)-w['mean_c'])<=0.005001
print('OK: 180 unique readings, 36 windows, 2 rejected, 3 alerts')
