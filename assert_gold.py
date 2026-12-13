import json, math, pathlib
from datetime import datetime
from urllib.parse import urlparse, unquote

T0 = datetime(2026, 1, 1, 12, 0, 0)     # Spark écrit les timestamps en UTC, sans fuseau dans le Parquet

FIXE_COLS = ('events', 'sensor_count', 'avg_temp_c', 'max_temp_c', 'door_opens', 'alerts')
GLISS_COLS = FIXE_COLS + ('door_count', 'alert_rate', 'max_excess_c')
# (site, début en secondes depuis T0) -> valeurs attendues, calculées à la main
FIXE = {('S01', 0): (4, 2, 4.5, 7.0, 1, 1), ('S01', 20): (3, 2, 6.0, 7.0, 1, 2), ('S01', 40): (2, 1, 2.0, 2.0, 0, 0),
        ('S02', 0): (2, 0, None, None, 1, 0), ('S03', 100): (1, 1, 3.0, 3.0, 0, 0)}
S02 = (2, 0, None, None, 1, 0, 2, None, None)
GLISS = {('S01', -40): (4, 2, 4.5, 7.0, 1, 1, 2, 0.5, 3.0), ('S01', -20): (7, 4, 5.25, 7.0, 2, 3, 3, 0.75, 3.0),
         ('S01', 0): (9, 5, 4.6, 7.0, 2, 3, 4, 0.6, 3.0), ('S01', 20): (5, 3, 14 / 3, 7.0, 1, 2, 2, 2 / 3, 3.0),
         ('S01', 40): (2, 1, 2.0, 2.0, 0, 0, 1, 0.0, 0.0),
         ('S02', -40): S02, ('S02', -20): S02, ('S02', 0): S02,
         ('S03', 60): (1, 1, 3.0, 3.0, 0, 0, 0, 0.0, 0.0)}

def lire(couche):
    import pyarrow.parquet as pq
    dossier = pathlib.Path('output') / couche / '_spark_metadata'
    logs = sorted((f for f in dossier.glob('*') if f.name.split('.')[0].isdigit()), key=lambda f: int(f.name.split('.')[0]))
    chemins = {}
    for f in logs:
        if f.name.endswith('.compact'): chemins.clear()
        for ligne in f.read_text().splitlines()[1:]:
            r = json.loads(ligne); p = unquote(urlparse(r['path']).path)
            if r.get('action') == 'delete': chemins.pop(p, None)
            else: chemins[p] = True
    return pq.read_table(list(chemins)).to_pylist()

def egal(a, b):
    return (a is None and b is None) or (a is not None and b is not None and math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9))

def debut(r): return int((r['window_start'] - T0).total_seconds())

def verifier(nom, rows, attendu, cols, largeur):
    assert len(rows) == len(attendu), f'{nom}: {len(rows)} lignes, {len(attendu)} attendues'
    cles = [(r['site_id'], r['window_start'], r['window_end']) for r in rows]
    assert len(set(cles)) == len(cles), f'{nom}: clés dupliquées'
    for r in rows:
        assert (r['window_end'] - r['window_start']).total_seconds() == largeur, f'{nom}: largeur'
        assert debut(r) % 20 == 0, f'{nom}: début hors pas de 20 s'
        assert r['alerts'] <= r['sensor_count'] <= r['events'], f'{nom}: alerts/sensor_count/events incohérents'
        if r['sensor_count'] == 0:
            assert r['avg_temp_c'] is None and r['max_temp_c'] is None, f'{nom}: température non nulle sans capteur'
        if 'alert_rate' in r:
            attendu_rate = None if r['sensor_count'] == 0 else r['alerts'] / r['sensor_count']
            assert egal(r['alert_rate'], attendu_rate), f'{nom}: alert_rate'
            assert (r['max_excess_c'] is None) == (r['sensor_count'] == 0), f'{nom}: max_excess_c null'
    par_cle = {(r['site_id'], debut(r)): r for r in rows}
    for cle, vals in attendu.items():
        assert cle in par_cle, f'{nom}: fenêtre absente {cle}'
        for col, v in zip(cols, vals):
            assert egal(par_cle[cle][col], v), f'{nom}: {cle} {col} = {par_cle[cle][col]} (attendu {v})'
    print(nom, ': OK,', len(rows), 'lignes')

if __name__ == '__main__':
    fixe, gliss = lire('gold'), lire('gold_sliding')
    verifier('gold', fixe, FIXE, FIXE_COLS, 20)
    verifier('gold_sliding', gliss, GLISS, GLISS_COLS, 60)
    # frontières : l'événement S01 à +20 s n'est pas dans [0, 20[ et est dans 3 fenêtres glissantes
    s01 = [r for r in gliss if r['site_id'] == 'S01']
    assert sum(1 for r in s01 if debut(r) <= 20 < debut(r) + 60) == 3, "l'événement +20 s doit être dans 3 fenêtres glissantes"
    assert [r for r in fixe if r['site_id'] == 'S01' and debut(r) == 0][0]['events'] == 4, "l'événement +20 s est entré dans [0, 20["
    print('frontières : OK')