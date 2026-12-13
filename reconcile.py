import glob, json, math, os, pathlib
from datetime import datetime, timezone
from urllib.parse import urlparse, unquote

# Les six mesures du Gold fixe qu'on compare entre Gold (flux) et le recalcul (batch)
COLS = ('events', 'sensor_count', 'avg_temp_c', 'max_temp_c', 'door_opens', 'alerts')

def lire(couche):
    """Lit les lignes d'une couche (gold ou silver) et les renvoie sous forme de liste de dictionnaires."""
    import pyarrow.parquet as pq
    dossier = pathlib.Path('output') / couche / '_spark_metadata'
    if dossier.exists():
        # Projet réel : on ne lit que les fichiers committés par Spark, listés dans son journal _spark_metadata.
        # Un fichier absent du journal peut être à moitié écrit, il ne doit pas être lu.
        logs = sorted((f for f in dossier.glob('*') if f.name.split('.')[0].isdigit()), key=lambda f: int(f.name.split('.')[0]))
        chemins = {}
        for f in logs:
            if f.name.endswith('.compact'): chemins.clear()   # un fichier .compact contient l'inventaire complet
            for ligne in f.read_text().splitlines()[1:]:      # la première ligne est la version du journal
                r = json.loads(ligne); p = unquote(urlparse(r['path']).path)
                if r.get('action') == 'delete': chemins.pop(p, None)
                else: chemins[p] = True
        chemins = list(chemins)
    else:
        # Copie fixture : pas de _spark_metadata, on lit les fichiers contrôlés déposés par fixture_silver.py
        chemins = sorted(glob.glob(f'output/{couche}/*.parquet'))
    return pq.read_table(chemins).to_pylist()

def epoch(dt):
    """Convertit un datetime en secondes depuis 1970 (UTC).
    Gold, écrit par Spark, a des datetime sans fuseau (en UTC) ; Silver, écrit par la fixture, en a un."""
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()

def egal(a, b):
    """Compare deux valeurs : None avec None, et les flottants avec une tolérance (pas de == sur des flottants)."""
    return (a is None and b is None) or (a is not None and b is not None and math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9))

def recalcul(silver):
    """Gold fixe recalculé depuis Silver, en Python pur, sans watermark.
    Pas de code partagé avec aggregate() : le recalcul reste un contrôle indépendant."""
    agg = {}
    for r in silver:
        # Clé = (site, début de la fenêtre de 20 s) : on arrondit l'heure de l'événement vers le bas au multiple de 20 s
        cle = (r['site_id'], int(epoch(r['event_time']) // 20 * 20))
        a = agg.setdefault(cle, {'events': 0, 'temps': [], 'door_opens': 0, 'alerts': 0})
        a['events'] += 1                                          # events : toutes les lignes
        if r['temp_c'] is not None: a['temps'].append(r['temp_c'])  # températures présentes seulement
        if r['door_open']: a['door_opens'] += 1                   # observations de porte vraies
        if r['alert']: a['alerts'] += 1                           # alertes vraies
    return {cle: {'events': a['events'], 'sensor_count': len(a['temps']),
                  'avg_temp_c': sum(a['temps']) / len(a['temps']) if a['temps'] else None,   # null si aucun capteur
                  'max_temp_c': max(a['temps']) if a['temps'] else None,
                  'door_opens': a['door_opens'], 'alerts': a['alerts']} for cle, a in agg.items()}

def iso(ts):
    """Secondes depuis 1970 -> texte lisible en UTC, pour le rapport."""
    return datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

def comparer(gold_rows, batch):
    """Compare Gold et le recalcul, fenêtre par fenêtre, uniquement pour les fenêtres déjà finalisées dans Gold."""
    gold = {(r['site_id'], int(epoch(r['window_start']))): r for r in gold_rows}
    diffs, fenetres_diff = [], set()
    for cle, g in gold.items():                       # on part de Gold : seules ses fenêtres finalisées sont comparées
        b = batch.get(cle)
        if b is None:                                 # fenêtre présente dans Gold mais pas dans le recalcul
            diffs.append({'site_id': cle[0], 'window_start': iso(cle[1]), 'colonne': '*', 'gold': 'présente', 'batch': 'absente'})
            fenetres_diff.add(cle); continue
        for col in COLS:                              # une différence par colonne qui n'est pas égale
            if not egal(g[col], b[col]):
                diffs.append({'site_id': cle[0], 'window_start': iso(cle[1]), 'window_end': iso(cle[1] + 20), 'colonne': col, 'gold': g[col], 'batch': b[col]})
                fenetres_diff.add(cle)
    return {'fenetres_comparees': len(gold), 'fenetres_identiques': len(gold) - len(fenetres_diff),
            'fenetres_differentes': len(fenetres_diff), 'differences': diffs,
            # fenêtres que le batch connaît mais que Gold n'a pas encore finalisées : indiquées, pas comparées
            'fenetres_batch_non_finalisees': [{'site_id': c[0], 'window_start': iso(c[1])} for c in sorted(batch) if c not in gold]}

if __name__ == '__main__':
    # Lit Gold et Silver, recalcule depuis Silver, compare, puis écrit le rapport
    rapport = comparer(lire('gold'), recalcul(lire('silver')))
    os.makedirs('reports', exist_ok=True)
    tmp = 'reports/.reconcile.tmp'
    with open(tmp, 'w') as f: json.dump(rapport, f, indent=2)
    os.replace(tmp, 'reports/reconcile.json')          # écriture atomique ; Gold n'est jamais modifié, on ne fait que le lire
    print('fenêtres comparées :', rapport['fenetres_comparees'], '| identiques :', rapport['fenetres_identiques'], '| différentes :', rapport['fenetres_differentes'])
    for d in rapport['differences']: print(d)
    print('fenêtres du batch non finalisées dans Gold (non comparées) :', rapport['fenetres_batch_non_finalisees'])