import json, pathlib, sys
from datetime import datetime, timezone
from urllib.parse import urlparse, unquote
import pyarrow.parquet as pq

def utc(texte):
    """Texte ISO (ex. 2026-12-10T22:11:00Z) -> datetime avec fuseau UTC."""
    return datetime.fromisoformat(texte.replace('Z', '+00:00')).astimezone(timezone.utc)

def lire(couche, colonnes):
    """Lit les colonnes demandées d'une couche, en ne gardant que les fichiers committés par Spark."""
    dossier = pathlib.Path('output') / couche
    logs = sorted((f for f in (dossier / '_spark_metadata').glob('*') if f.name.split('.')[0].isdigit()), key=lambda f: int(f.name.split('.')[0]))
    chemins = {}
    for f in logs:
        if f.name.endswith('.compact'): chemins.clear()          # un fichier .compact contient l'inventaire complet
        for ligne in f.read_text().splitlines()[1:]:             # la première ligne est la version du journal
            r = json.loads(ligne); p = unquote(urlparse(r['path']).path)
            if r.get('action') == 'delete': chemins.pop(p, None)
            else: chemins[p] = True
    fichiers = [str(dossier / pathlib.Path(p).name) for p in chemins]
    return pq.read_table(fichiers, columns=colonnes).to_pylist() if fichiers else []

def event_id(raw):
    """event_id d'un message brut, ou None si le JSON est cassé ou n'a pas d'identifiant."""
    try: return json.loads(raw).get('event_id')
    except Exception: return None

def en_utc(dt):
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

if __name__ == '__main__':
    debut, fin = utc(sys.argv[1]), utc(sys.argv[2])              # phase : kafka_time dans [debut, fin[
    # Messages reçus pendant la phase, d'après l'heure d'écriture dans Kafka (kafka_time)
    bronze = [r for r in lire('bronze', ['raw', 'kafka_time']) if debut <= en_utc(r['kafka_time']) < fin]
    ids = [event_id(r['raw']) for r in bronze]
    avec_id = [i for i in ids if i is not None]                  # messages dont on lit l'event_id
    uniques = set(avec_id)
    silver = {r['event_id'] for r in lire('silver', ['event_id'])}
    rejets = [event_id(r['raw']) for r in lire('rejects', ['raw', 'kafka_time']) if debut <= en_utc(r['kafka_time']) < fin]
    rejets_ids = {i for i in rejets if i is not None}
    # Messages de la phase : Bronze (tous) = doublons + événements uniques
    doublons = len(avec_id) - len(uniques)                       # même event_id vu plusieurs fois
    en_silver = uniques & silver
    en_rejets = uniques & rejets_ids
    perdus = uniques - silver - rejets_ids                       # ni dans Silver ni dans rejects
    print('messages Bronze de la phase :', len(ids))
    print('  messages sans event_id lisible (JSON cassé) :', len(ids) - len(avec_id))
    print('  doublons (même event_id envoyé plusieurs fois) :', doublons)
    print('  événements uniques :', len(uniques))
    print('    dans Silver :', len(en_silver))
    print('    dans rejects (avec identifiant) :', len(en_rejets))
    print('    ni dans Silver ni dans rejects :', len(perdus))
    print('  rejets sans event_id lisible :', sum(1 for i in rejets if i is None))
    # Pour les événements perdus : ancienneté de l'événement au moment où Kafka l'a reçu
    anciens = []
    for r in bronze:
        i = event_id(r['raw'])
        if i in perdus:
            retard = (en_utc(r['kafka_time']) - utc(json.loads(r['raw'])['event_time'])).total_seconds()
            anciens.append(round(retard))
    print('retard (kafka_time - event_time, en s) des événements perdus :', sorted(anciens))