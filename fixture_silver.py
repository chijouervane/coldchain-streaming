import csv, os, sys
from datetime import datetime, timedelta, timezone
import pyarrow as pa, pyarrow.parquet as pq

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
SILVER = 'output/silver'
TMP = 'output/_fixture_tmp'          # hors du dossier source, même disque : le déplacement est atomique

SCHEMA = pa.schema([('event_id', pa.string()), ('site_id', pa.string()), ('event_time', pa.timestamp('us', tz='UTC')),
                    ('source', pa.string()), ('temp_c', pa.float64()), ('door_open', pa.bool_()), ('city', pa.string()),
                    ('max_temp_c', pa.float64()), ('alert', pa.bool_()), ('event_age_ms', pa.int64()),
                    ('topic', pa.string()), ('partition', pa.int32()), ('offset', pa.int64())])
PARTITION = {'S01': 0, 'S02': 1, 'S03': 1, 'S04': 2}

# (phase, site, décalage en s, type, valeur)
EVENTS = [
    ('initial', 'S01', 3, 'sensor', 7.0), ('initial', 'S01', 8, 'sensor', 2.0),
    ('initial', 'S01', 10, 'door', True), ('initial', 'S01', 14, 'door', False),
    ('initial', 'S01', 20, 'sensor', 5.0), ('initial', 'S01', 25, 'sensor', 7.0),
    ('initial', 'S01', 27, 'door', True), ('initial', 'S01', 40, 'sensor', 2.0),
    ('initial', 'S01', 45, 'door', False),
    ('initial', 'S02', 5, 'door', True), ('initial', 'S02', 19, 'door', False),
    ('advance', 'S03', 100, 'sensor', 3.0), ('advance', 'S03', 140, 'sensor', 3.0),
    ('late', 'S01', 8, 'sensor', 9.0),
    ('flush', 'S03', 180, 'sensor', 3.0),
]

def build(phase):
    sites = {r['site_id']: r for r in csv.DictReader(open('data/sites.csv'))}
    next_offset, rows = {}, []
    for i, (ph, site, off, kind, val) in enumerate(EVENTS, 1):
        topic = 'coldchain.sensors' if kind == 'sensor' else 'coldchain.doors'
        part = PARTITION[site]
        o = next_offset.get((topic, part), 0); next_offset[(topic, part)] = o + 1
        if ph != phase: continue
        mx = float(sites[site]['max_temp_c'])
        rows.append({'event_id': f'fx-{i:03d}', 'site_id': site, 'event_time': T0 + timedelta(seconds=off),
                     'source': kind, 'temp_c': val if kind == 'sensor' else None,
                     'door_open': val if kind == 'door' else None, 'city': sites[site]['city'],
                     'max_temp_c': mx, 'alert': bool(kind == 'sensor' and val > mx), 'event_age_ms': 1000,
                     'topic': topic, 'partition': part, 'offset': o})
    return rows

if __name__ == '__main__':
    phase = sys.argv[1] if len(sys.argv) > 1 else ''
    if phase not in ('initial', 'advance', 'late', 'flush'): raise SystemExit('usage: python fixture_silver.py initial|advance|late|flush')
    rows = build(phase)
    os.makedirs(TMP, exist_ok=True); os.makedirs(SILVER, exist_ok=True)
    tmp, final = f'{TMP}/{phase}.parquet', f'{SILVER}/fixture_{phase}.parquet'
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp)
    os.replace(tmp, final)
    print(phase, ':', len(rows), 'événements ->', final)