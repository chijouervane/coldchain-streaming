import argparse, csv, glob, json, math, os, pathlib, statistics
from datetime import datetime, timezone
from urllib.parse import urlparse, unquote

def utc(texte):
    """Texte ISO (ex. 2026-12-10T21:00:00Z) -> datetime avec fuseau UTC."""
    # fromisoformat n'accepte pas toujours le 'Z' final : on le remplace par +00:00
    return datetime.fromisoformat(texte.replace('Z', '+00:00')).astimezone(timezone.utc)

def lire_jsonl(chemin, debut, fin):
    """Lit les progressions d'une requête et garde celles dont l'horodatage est dans [debut, fin[ (UTC)."""
    lots = []
    for ligne in open(chemin):                                   # une ligne JSON = la progression d'un lot
        if not ligne.strip(): continue                           # on ignore les lignes vides
        p = json.loads(ligne)
        t = utc(p['timestamp'])                                  # horodatage du lot, en UTC
        # début inclus, fin exclue ; si une borne est absente, on ne filtre pas de ce côté
        if (debut is None or t >= debut) and (fin is None or t < fin):
            lots.append(p)
    return lots

def resumer(nom, lots):
    """Résumé d'une requête. Seuls les lots actifs (numInputRows > 0) comptent."""
    # Un lot sans entrée (le trigger tourne à vide) ne doit pas fausser les médianes
    actifs = [p for p in lots if p.get('numInputRows', 0) > 0]
    r = {'query': nom, 'batches': len(actifs), 'input_rows': sum(p['numInputRows'] for p in actifs),
         'median_rows_per_s': None, 'median_trigger_ms': None, 'max_trigger_ms': None,
         'max_state_rows': None, 'max_state_memory_bytes': None, 'last_watermark': None}
    if actifs:
        # Débit traité médian : lignes traitées par seconde, médiane sur les lots actifs
        r['median_rows_per_s'] = round(statistics.median(p.get('processedRowsPerSecond', 0) for p in actifs), 1)
        # Durée du trigger : temps total d'un lot (triggerExecution), médiane et maximum
        durees = [p['durationMs']['triggerExecution'] for p in actifs if 'triggerExecution' in p.get('durationMs', {})]
        if durees:
            r['median_trigger_ms'] = statistics.median(durees); r['max_trigger_ms'] = max(durees)
    # État : on regarde tous les lots de l'intervalle (un lot sans donnée peut contenir l'état d'un watermark qui avance)
    # stateOperators n'existe que pour les requêtes avec état (fenêtres, déduplication) ; il reste None sinon
    ops = [o for p in lots for o in p.get('stateOperators', [])]
    if ops:
        r['max_state_rows'] = max(o.get('numRowsTotal', 0) for o in ops)          # lignes d'état conservées
        r['max_state_memory_bytes'] = max(o.get('memoryUsedBytes', 0) for o in ops)  # mémoire de l'état
    # Watermark : la dernière valeur vue dans l'intervalle (présent seulement pour les requêtes avec watermark)
    marques = [p['eventTime']['watermark'] for p in lots if 'watermark' in p.get('eventTime', {})]
    if marques: r['last_watermark'] = marques[-1]
    return r

def p95_silver(dossier, debut, fin):
    """p95 de event_age_ms dans Silver, limité aux événements dont event_time est dans [debut, fin[ (fichiers committés)."""
    import pyarrow.parquet as pq
    dossier = pathlib.Path(dossier)
    # On ne lit que les fichiers committés par Spark, listés dans son journal _spark_metadata
    logs = sorted((f for f in (dossier / '_spark_metadata').glob('*') if f.name.split('.')[0].isdigit()), key=lambda f: int(f.name.split('.')[0]))
    chemins = {}
    for f in logs:
        if f.name.endswith('.compact'): chemins.clear()          # un fichier .compact contient l'inventaire complet
        for ligne in f.read_text().splitlines()[1:]:             # la première ligne est la version du journal
            r = json.loads(ligne); p = unquote(urlparse(r['path']).path)
            if r.get('action') == 'delete': chemins.pop(p, None)
            else: chemins[p] = True
    # Le chemin enregistré est celui du conteneur : on garde le nom du fichier, relatif au dossier lu
    fichiers = [str(dossier / pathlib.Path(p).name) for p in chemins]
    if not fichiers: return None
    vals = []
    for r in pq.read_table(fichiers).to_pylist():
        t = r['event_time'] if r['event_time'].tzinfo else r['event_time'].replace(tzinfo=timezone.utc)
        # On ne garde que la phase demandée : event_time dans [debut, fin[
        if (debut is None or t >= debut) and (fin is None or t < fin) and r['event_age_ms'] is not None:
            vals.append(r['event_age_ms'])
    vals.sort()
    # p95 : la valeur au rang 95 % (méthode du rang le plus proche)
    return vals[max(0, math.ceil(.95 * len(vals)) - 1)] if vals else None

if __name__ == '__main__':
    # Paramètres de la ligne de commande
    a = argparse.ArgumentParser(description='Résumé des métriques Spark par requête sur un intervalle UTC [start, end[')
    a.add_argument('--dir', default='metrics')                   # dossier des fichiers <requête>.jsonl
    a.add_argument('--start'); a.add_argument('--end')           # intervalle UTC, ex. 2026-12-10T21:00:00Z
    a.add_argument('--queries', nargs='*')                       # limiter à certaines requêtes (ex. bronze silver)
    a.add_argument('--silver', help="dossier output/silver : ajoute le p95 de event_age_ms sur l'intervalle")
    a.add_argument('--export', help='fichier de sortie .json ou .csv (sinon console seulement)')
    a = a.parse_args()
    debut, fin = (utc(a.start) if a.start else None), (utc(a.end) if a.end else None)
    # Un résumé par requête : chaque fichier metrics/<requête>.jsonl est lu séparément
    resultats = []
    for chemin in sorted(glob.glob(f'{a.dir}/*.jsonl')):
        nom = pathlib.Path(chemin).stem                          # nom du fichier sans extension = nom de la requête
        if a.queries and nom not in a.queries: continue
        resultats.append(resumer(nom, lire_jsonl(chemin, debut, fin)))
    # Affichage console, une ligne par requête
    for r in resultats:
        print(r['query'], '| lots actifs', r['batches'], '| entrées', r['input_rows'], '| débit médian', r['median_rows_per_s'], 'lignes/s',
              '| trigger médian', r['median_trigger_ms'], 'ms, max', r['max_trigger_ms'], 'ms',
              '| état max', r['max_state_rows'], 'lignes,', r['max_state_memory_bytes'], 'octets | watermark', r['last_watermark'])
    # Chaque requête lit sa propre source : additionner leurs entrées compterait chaque événement plusieurs fois
    print('Les entrées de requêtes indépendantes ne sont pas additionnées : chaque requête lit sa propre source.')
    if a.silver: print("p95 event_age_ms Silver sur l'intervalle :", p95_silver(a.silver, debut, fin), 'ms')
    # Export facultatif : JSON (liste de dictionnaires) ou CSV (une ligne par requête)
    if a.export:
        if a.export.endswith('.json'): json.dump(resultats, open(a.export, 'w'), indent=2)
        else:
            with open(a.export, 'w', newline='') as f:
                w = csv.DictWriter(f, fieldnames=list(resultats[0])); w.writeheader(); w.writerows(resultats)
        print('exporté :', a.export)