import argparse, json, os, pathlib
from datetime import timezone
from urllib.parse import urlparse, unquote

RISQUE = ('WARNING', 'CRITICAL')       # statuts qui comptent dans un incident

def lire_gold(dossier):
    """Lit les fenêtres Gold finalisées : seulement les fichiers committés, listés dans _spark_metadata."""
    import pyarrow.parquet as pq
    dossier = pathlib.Path(dossier)
    logs = sorted((f for f in (dossier / '_spark_metadata').glob('*') if f.name.split('.')[0].isdigit()),
                  key=lambda f: int(f.name.split('.')[0]))
    chemins = {}
    for f in logs:
        if f.name.endswith('.compact'): chemins.clear()          # un fichier .compact contient l'inventaire complet
        for ligne in f.read_text().splitlines()[1:]:             # la première ligne est la version du journal
            r = json.loads(ligne); p = unquote(urlparse(r['path']).path)
            if r.get('action') == 'delete': chemins.pop(p, None)
            else: chemins[p] = True
    # Le chemin enregistré est celui du conteneur : on garde seulement le nom du fichier, relatif au dossier lu
    fichiers = [str(dossier / pathlib.Path(p).name) for p in chemins]
    return pq.read_table(fichiers).to_pylist() if fichiers else []

def iso(dt):
    """datetime -> texte UTC. Spark écrit des datetime sans fuseau (déjà en UTC)."""
    if dt.tzinfo: dt = dt.astimezone(timezone.utc)
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')

def statut(r):
    """Statut d'une fenêtre. L'ordre des règles compte : la première qui correspond gagne."""
    if r['sensor_count'] == 0: return 'NO_SENSOR'
    if r['alerts'] >= 2 and r['door_opens'] >= 1: return 'CRITICAL'
    if r['alerts'] >= 1: return 'WARNING'
    return 'OK'

def incidents(rows):
    """Incident = série maximale d'au moins 2 fenêtres consécutives du même site en WARNING ou CRITICAL.
    Consécutives : la fin de la fenêtre précédente égale le début de la suivante.
    Un statut OK ou NO_SENSOR, ou un trou dans le temps, interrompt la série."""
    if not rows: return []
    derniere_fin = max(r['window_end'] for r in rows)           # fin de la dernière fenêtre connue (tous sites)
    par_site = {}
    for r in rows: par_site.setdefault(r['site_id'], []).append(r)
    resultat = []
    for site, fenetres in par_site.items():
        fenetres.sort(key=lambda r: r['window_start'])
        serie = []
        for r in fenetres + [None]:                              # None : sentinelle qui ferme la dernière série
            risque = r is not None and statut(r) in RISQUE
            if risque and (not serie or serie[-1]['window_end'] == r['window_start']):
                serie.append(r)                                  # la série continue
                continue
            if len(serie) >= 2:                                  # la série s'arrête : on la garde si elle a au moins 2 fenêtres
                debut, fin = serie[0]['window_start'], serie[-1]['window_end']
                resultat.append({'incident_id': f"{site}-{iso(debut).replace('-', '').replace(':', '')}",   # stable : site + début
                                 'site_id': site, 'start': iso(debut), 'end': iso(fin),                   # fin exclusive
                                 'windows': len(serie), 'alerts': sum(w['alerts'] for w in serie),
                                 'open_at_snapshot': fin == derniere_fin})                                # ouverte si elle atteint la dernière fenêtre connue
            serie = [r] if risque else []                        # une fenêtre à risque après un trou démarre une nouvelle série
    return sorted(resultat, key=lambda i: (i['start'], i['site_id']))

def dernier_etat(rows):
    """Dernière fenêtre finalisée et statut de chaque site (sa fenêtre finalisée la plus récente)."""
    if not rows: return {'last_finalized_window': None, 'sites': {}}
    derniere = max(rows, key=lambda r: r['window_end'])
    sites = {}
    for r in sorted(rows, key=lambda r: r['window_start']):      # la dernière écriture par site est sa fenêtre la plus récente
        sites[r['site_id']] = {'window_start': iso(r['window_start']), 'window_end': iso(r['window_end']), 'status': statut(r)}
    return {'last_finalized_window': {'window_start': iso(derniere['window_start']), 'window_end': iso(derniere['window_end'])},
            'sites': dict(sorted(sites.items()))}

def ecrire(chemin, contenu):
    """Écriture atomique : fichier temporaire complet, puis remplacement. Le snapshot est recalculé en entier à chaque exécution."""
    tmp = chemin + '.tmp'
    with open(tmp, 'w') as f: json.dump(contenu, f, indent=2)
    os.replace(tmp, chemin)

if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--gold', default='output/gold')              # dossier Gold fixe à lire (jamais modifié)
    p.add_argument('--out', default='reports')                   # dossier des rapports
    a = p.parse_args()
    rows = lire_gold(a.gold)
    os.makedirs(a.out, exist_ok=True)
    ecrire(f'{a.out}/latest_gold.json', dernier_etat(rows))
    inc = incidents(rows)
    ecrire(f'{a.out}/incidents.json', inc)
    print('fenêtres Gold lues :', len(rows), '| incidents :', len(inc), '| ouverts :', sum(i['open_at_snapshot'] for i in inc))