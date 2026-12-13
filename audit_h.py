# audit_h.py : audit après un arrêt / redémarrage de Spark (jalon H)
# Usage : python audit_h.py <debut_utc> <fin_utc>
# Lecture seule : ne modifie aucune sortie. Code de retour 1 si un contrôle échoue.
import sys
from collections import Counter
from datetime import timedelta
from bilan_faults import lire, utc, en_utc      # réutilise la lecture des seuls fichiers committés par Spark

def doublons(cles):
    """Clés vues plus d'une fois."""
    return [c for c, n in Counter(cles).items() if n > 1]

def verifie(nom, cles):
    """Affiche OK / ÉCHEC pour un contrôle d'unicité et renvoie True si tout est unique."""
    d = doublons(cles)
    print(f"{'OK   ' if not d else 'ÉCHEC'} {nom} : {len(cles)} lignes, {len(d)} clé(s) en double" + (f" (ex. {d[:3]})" if d else ""))
    return not d

debut, fin = utc(sys.argv[1]), utc(sys.argv[2])
resultats = []

# 1. Bronze : un (topic, partition, offset) ne doit apparaître qu'une fois pendant la phase
bronze = [r for r in lire('bronze', ['topic', 'partition', 'offset', 'kafka_time']) if debut <= en_utc(r['kafka_time']) < fin]
resultats.append(verifie('Bronze (topic, partition, offset)', [(r['topic'], r['partition'], r['offset']) for r in bronze]))

# 2. Silver : un event_id ne doit apparaître qu'une fois (période nominale, sans doublons injectés)
silver = [r for r in lire('silver', ['event_id', 'event_time']) if debut <= en_utc(r['event_time']) < fin]
resultats.append(verifie('Silver (event_id)', [r['event_id'] for r in silver]))

# 3. Gold fixe et glissant : une seule ligne par (site_id, window_start, window_end)
for couche in ('gold', 'gold_sliding'):
    # les fenêtres glissantes commencent jusqu'à 60 s avant le début de la phase
    lignes = [r for r in lire(couche, ['site_id', 'window_start', 'window_end'])
              if debut - timedelta(seconds=60) <= en_utc(r['window_start']) < fin]
    resultats.append(verifie(f'{couche} (site_id, window_start, window_end)', [(r['site_id'], r['window_start'], r['window_end']) for r in lignes]))

print('audit :', 'OK' if all(resultats) else 'ÉCHEC')
sys.exit(0 if all(resultats) else 1)