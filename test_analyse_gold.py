import json, os, shutil, tempfile
from datetime import datetime, timedelta
import analyse_gold as g

T0 = datetime(2026, 1, 1, 12, 0, 0)

def w(site, debut_s, sc=2, al=0, do=0):
    """Fenêtre Gold de 20 s commençant à T0 + debut_s secondes."""
    d = T0 + timedelta(seconds=debut_s)
    return {'site_id': site, 'window_start': d, 'window_end': d + timedelta(seconds=20),
            'sensor_count': sc, 'alerts': al, 'door_opens': do}

# 1. Statuts et frontières des règles
assert g.statut(w('S01', 0, sc=0, al=3, do=2)) == 'NO_SENSOR'
assert g.statut(w('S01', 0, al=2, do=1)) == 'CRITICAL'
assert g.statut(w('S01', 0, al=2, do=0)) == 'WARNING'
assert g.statut(w('S01', 0, al=1, do=1)) == 'WARNING'
assert g.statut(w('S01', 0, al=0, do=1)) == 'OK'

# 2. Deux fenêtres à risque consécutives -> un incident, alertes cumulées, fermé
rows = [w('S01', 0, al=1), w('S01', 20, al=2, do=1), w('S01', 40), w('S02', 100)]
inc = g.incidents(rows)
assert len(inc) == 1 and inc[0]['windows'] == 2 and inc[0]['alerts'] == 3
assert inc[0]['start'] == '2026-01-01T12:00:00Z' and inc[0]['end'] == '2026-01-01T12:00:40Z'
assert inc[0]['incident_id'] == 'S01-20260101T120000Z' and inc[0]['open_at_snapshot'] is False

# 3. Une seule fenêtre à risque -> pas d'incident
assert g.incidents([w('S01', 0, al=1), w('S01', 20)]) == []

# 4. Interruption par une fenêtre OK -> deux séries, la première de 2 fenêtres
inc = g.incidents([w('S01', 0, al=1), w('S01', 20, al=1), w('S01', 40), w('S01', 60, al=1), w('S01', 80)])
assert len(inc) == 1 and inc[0]['windows'] == 2

# 5. Trou temporel (fenêtre de 20 s absente) -> la série est interrompue
assert g.incidents([w('S01', 0, al=1), w('S01', 40, al=1)]) == []

# 6. NO_SENSOR interrompt la série ; un site sans capteur n'a pas d'incident
assert g.incidents([w('S01', 0, al=1), w('S01', 20, sc=0), w('S01', 40, al=1)]) == []
assert g.incidents([w('S02', 0, sc=0), w('S02', 20, sc=0)]) == []
assert g.dernier_etat([w('S02', 0, sc=0)])['sites']['S02']['status'] == 'NO_SENSOR'

# 7. Série qui atteint la dernière fenêtre connue -> ouverte ; l'id reste le même quand elle grandit
a = g.incidents([w('S01', 0, al=1), w('S01', 20, al=1)])
b = g.incidents([w('S01', 0, al=1), w('S01', 20, al=1), w('S01', 40, al=2, do=1)])
assert a[0]['open_at_snapshot'] and b[0]['open_at_snapshot']
assert a[0]['incident_id'] == b[0]['incident_id'] and a[0]['windows'] == 2 and b[0]['windows'] == 3
# ...et elle est fermée si un autre site a des fenêtres plus récentes
c = g.incidents([w('S01', 0, al=1), w('S01', 20, al=1), w('S02', 100)])
assert c[0]['open_at_snapshot'] is False

# 8. Réexécution : mêmes fichiers, aucun doublon (écriture atomique, recalcul complet)
d = tempfile.mkdtemp()
rows = [w('S01', 0, al=1), w('S01', 20, al=2, do=1), w('S02', 0, sc=0)]
for _ in range(2):
    g.ecrire(f'{d}/incidents.json', g.incidents(rows)); g.ecrire(f'{d}/latest_gold.json', g.dernier_etat(rows))
    assert len(json.load(open(f'{d}/incidents.json'))) == 1
assert not [f for f in os.listdir(d) if f.endswith('.tmp')]
shutil.rmtree(d)
print('tous les tests : OK')