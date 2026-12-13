"""Read only committed files listed by Spark's file-sink metadata log.
For the short workshop, compaction logs (.compact) contain the full inventory.
"""
import argparse, json, pathlib
from urllib.parse import urlparse, unquote
import pyarrow.parquet as pq
p=argparse.ArgumentParser(); p.add_argument('layer',choices=['bronze','silver','rejects','gold','gold_sliding']); a=p.parse_args()
folder=pathlib.Path('output')/a.layer/'_spark_metadata'
logs=sorted((f for f in folder.glob('*') if f.name.split('.')[0].isdigit()),key=lambda f:int(f.name.split('.')[0]))
paths={}
for f in logs:
    if f.name.endswith('.compact'): paths.clear()
    for line in f.read_text().splitlines()[1:]:
        row=json.loads(line); path=unquote(urlparse(row['path']).path)
        if row.get('action')=='delete': paths.pop(path,None)
        else: paths[path]=True
if not paths: print('No committed data yet'); raise SystemExit(0)
t=pq.read_table(list(paths)); rows=t.to_pylist(); print('rows:',len(rows))
if a.layer=='silver':
    print('alerts:',sum(bool(r['alert']) for r in rows)); print('unique IDs:',len({r['event_id'] for r in rows}))
    if rows:
        vals=sorted(r['event_age_ms'] for r in rows if r['event_age_ms'] is not None)
        if vals: print('event age p95 (ms):',vals[max(0,(__import__('math').ceil(.95*len(vals))-1))])
if a.layer.startswith('gold'):
    print('unique keys:',len({(r['site_id'],r['window_start'],r['window_end']) for r in rows}),'/',len(rows))
    print('window widths (s):',{(r['window_end']-r['window_start']).total_seconds() for r in rows})
    print('starts not on a 20 s step:',sum(1 for r in rows if r['window_start'].timestamp()%20))
for row in rows[-10:]: print(row)