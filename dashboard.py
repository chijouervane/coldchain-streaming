# dashboard.py : tableau de bord ColdChain (vue métier + vue technique) en page HTML statique
# Usage : python dashboard.py [--gold output/gold] [--sliding output/gold_sliding] [--sites data/sites.csv]
#                             [--metrics metrics] [--reconcile reports/reconcile.json] [--out reports/dashboard.html]
# Lecture seule : seuls les fichiers committés (journal _spark_metadata) sont lus, aucune sortie Spark n'est modifiée.
# Chaque exécution recalcule la page en entier : relancer la commande suffit pour rafraîchir.
import argparse, csv, glob, html, json, os, pathlib, statistics
from datetime import datetime, timedelta, timezone
from analyse_gold import lire_gold, statut, incidents, iso   # logique de statut et d'incidents déjà testée (J4/F)

# Seuils (secondes) au-delà desquels une donnée est signalée comme ancienne
REQUETE_ACTIVE_S = 30       # une requête sans progression depuis plus de 30 s est signalée
FENETRE_ANCIENNE_S = 120    # dernière fenêtre finalisée plus vieille que 120 s => données anciennes
SITE_SILENCIEUX_S = 40      # site en retard d'au moins 2 fenêtres (40 s) sur la dernière fenêtre de tous les sites

def en_utc(dt):
    """Spark écrit des datetime sans fuseau (déjà en UTC) : on leur donne le fuseau UTC."""
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

def duree(s):
    """Durée en secondes -> texte lisible (s, min, h, j)."""
    if s is None: return 'n/d'
    s = max(0, int(s))   # un commit survenu après l'instant de calcul ne doit jamais donner un âge négatif
    if s < 120: return f'{s} s'
    if s < 7200: return f'{s // 60} min'
    if s < 172800: return f'{s // 3600} h'
    return f'{s // 86400} j'

def num(v, unite='', nd=2, si_nul='n/d'):
    """Nombre avec son unité ; une valeur nulle est affichée explicitement (jamais une case vide)."""
    return si_nul if v is None else f'{v:.{nd}f}{unite}'

def fenetre(r, largeur):
    """Intervalle d'un agrégat : début inclus, fin exclue, avec sa largeur."""
    return f"[{iso(r['window_start'])} ; {iso(r['window_end'])}[ ({largeur})"

def dernier_commit(dossier):
    """Heure du dernier commit Spark d'une sortie : date du dernier fichier du journal _spark_metadata."""
    logs = [f for f in (pathlib.Path(dossier) / '_spark_metadata').glob('*') if f.name.split('.')[0].isdigit()]
    return datetime.fromtimestamp(max(f.stat().st_mtime for f in logs), timezone.utc) if logs else None

def dernier_par_site(rows):
    """Fenêtre la plus récente (fin la plus tardive) de chaque site."""
    res = {}
    for r in rows:
        if r['site_id'] not in res or r['window_end'] > res[r['site_id']]['window_end']: res[r['site_id']] = r
    return res

def etat_requetes(dossier, now):
    """État de chaque requête d'après son dernier lot enregistré dans metrics/<requête>.jsonl."""
    res = []
    for chemin in sorted(glob.glob(f'{dossier}/*.jsonl')):                      # un fichier par requête
        lots = [json.loads(l) for l in open(chemin) if l.strip()]
        if not lots: continue
        t = datetime.fromisoformat(lots[-1]['timestamp'].replace('Z', '+00:00'))  # heure du dernier lot
        actifs = [p for p in lots if p.get('numInputRows', 0) > 0][-10:]          # 10 derniers lots avec données
        trig = [p['durationMs']['triggerExecution'] for p in actifs if 'triggerExecution' in p.get('durationMs', {})]
        marques = [p['eventTime']['watermark'] for p in lots if 'watermark' in p.get('eventTime', {})]
        res.append({'nom': pathlib.Path(chemin).stem, 'dernier_lot': t, 'age': (now - t).total_seconds(),
                    'lignes': lots[-1].get('numInputRows'), 'trigger_ms': statistics.median(trig) if trig else None,
                    'debit': statistics.median(p.get('processedRowsPerSecond', 0) for p in actifs) if actifs else None,
                    'watermark': marques[-1] if marques else None})
    return res

def table(entetes, lignes):
    """Tableau HTML. Une cellule est un texte, ou (texte, classe_css) ; tout est échappé."""
    h = '<table><tr>' + ''.join(f'<th>{html.escape(e)}</th>' for e in entetes) + '</tr>'
    for ligne in lignes:
        h += '<tr>'
        for c in ligne:
            texte, classe = c if isinstance(c, tuple) else (c, '')              # (texte, couleur) ou texte seul
            h += f'<td class="{classe}">{html.escape(str(texte))}</td>'
        h += '</tr>'
    return h + '</table>'

CLASSE_STATUT = {'OK': 'bon', 'WARNING': 'moyen', 'CRITICAL': 'mauvais', 'NO_SENSOR': 'neutre'}   # couleur par statut métier

def main():
    # ---- Arguments : chemins des sources (par défaut ceux du projet) ----
    p = argparse.ArgumentParser()
    p.add_argument('--gold', default='output/gold')                  # Gold fixe (fenêtres 20 s)
    p.add_argument('--sliding', default='output/gold_sliding')       # Gold glissant (fenêtres 60 s, pas 20 s)
    p.add_argument('--sites', default='data/sites.csv')              # sites attendus et seuils de température
    p.add_argument('--metrics', default='metrics')                   # progression des requêtes Spark
    p.add_argument('--reconcile', default='reports/reconcile.json')  # résultat de reconcile.py
    p.add_argument('--out', default='reports/dashboard.html')        # page produite
    a = p.parse_args()
    now = datetime.now(timezone.utc)                                 # tous les âges sont calculés à cet instant
    with open(a.sites, newline='') as f: sites = {r['site_id']: r for r in csv.DictReader(f)}

    # ---- Lecture des fenêtres finalisées (fichiers committés uniquement) ----
    fixes, glissantes = lire_gold(a.gold), lire_gold(a.sliding)
    incs = incidents(fixes)                                          # séries d'au moins 2 fenêtres à risque
    fin_globale = max((en_utc(r['window_end']) for r in fixes), default=None)   # fin de la dernière fenêtre, tous sites
    age_fenetre = (now - fin_globale).total_seconds() if fin_globale else None
    alertes_globales = []                                            # bandeau d'avertissements, indépendants du statut métier
    if fin_globale is None: alertes_globales.append('Aucune fenêtre finalisée dans Gold.')
    elif age_fenetre > FENETRE_ANCIENNE_S:                           # données trop anciennes : on le dit clairement
        alertes_globales.append(f"DONNÉES ANCIENNES : dernière fenêtre finalisée terminée il y a {duree(age_fenetre)} ({iso(fin_globale)}).")

    # ---- Vue métier : une ligne par site attendu (data/sites.csv), même s'il est absent de Gold ----
    dernier_fixe, dernier_glissant = dernier_par_site(fixes), dernier_par_site(glissantes)
    lignes_fixes, lignes_glissantes, resume = [], [], []
    for sid, info in sites.items():
        nom = f"{sid} · {info['city']} (seuil {info['max_temp_c']} °C)"
        f, g = dernier_fixe.get(sid), dernier_glissant.get(sid)      # dernière fenêtre fixe et glissante du site
        # Présence des données : jugée à part du statut métier
        if f is None: presence = ('ABSENT : aucune fenêtre finalisée', 'mauvais')
        else:
            retard = (fin_globale - en_utc(f['window_end'])).total_seconds()   # retard sur la fenêtre la plus récente
            presence = (f'SILENCIEUX : {duree(retard)} de retard', 'mauvais') if retard >= SITE_SILENCIEUX_S else ('présent', 'bon')
        if f is None:
            lignes_fixes.append([nom] + ['n/d'] * 8 + [('n/d', 'neutre'), presence])    # site absent : valeurs nulles explicites
        else:
            st = statut(f)                                           # OK / WARNING / CRITICAL / NO_SENSOR
            lignes_fixes.append([nom, fenetre(f, '20 s'), f['events'], f['sensor_count'], num(f['avg_temp_c'], ' °C'),
                                 num(f['max_temp_c'], ' °C'), f['door_opens'], f['alerts'], f"âge {duree((now - en_utc(f['window_end'])).total_seconds())}",
                                 (st, CLASSE_STATUT[st]), presence])
            resume.append((sid, st, presence[0]))
        if g is None:
            lignes_glissantes.append([nom] + ['n/d'] * 6)
        else:
            # Taux d'alertes nul (None) quand la fenêtre n'a aucun capteur : on l'écrit explicitement
            taux = 'n/d (aucun capteur)' if g['alert_rate'] is None else f"{100 * g['alert_rate']:.1f} %"
            lignes_glissantes.append([nom, fenetre(g, '60 s, pas 20 s'), g['sensor_count'], g['alerts'], taux,
                                      num(g['max_excess_c'], ' °C'), g['door_count']])
        if f is None: resume.append((sid, 'n/d', presence[0]))

    # ---- Incidents et leur durée observée (fin exclue moins début) ----
    lignes_inc = []
    for i in incs:
        debut, fin = datetime.fromisoformat(i['start'].replace('Z', '+00:00')), datetime.fromisoformat(i['end'].replace('Z', '+00:00'))
        d = duree((fin - debut).total_seconds())
        # Une série ouverte atteint la dernière fenêtre connue : sa durée est un minimum, pas une durée finale
        lignes_inc.append([i['incident_id'], i['site_id'], i['start'], i['end'], ('≥ ' + d + ' (série ouverte)') if i['open_at_snapshot'] else d,
                           i['windows'], i['alerts'], ('OUVERT à l\'instantané' if i['open_at_snapshot'] else 'clos', 'moyen' if i['open_at_snapshot'] else 'neutre')])

    # ---- Vue technique : commits des sorties, état des requêtes, réconciliation ----
    lignes_sorties = []
    for nom, dossier in (('gold', a.gold), ('gold_sliding', a.sliding)):
        t = dernier_commit(dossier)                                  # dernier commit Spark de cette sortie
        lignes_sorties.append([nom, iso(t) if t else 'n/d', duree((now - t).total_seconds()) if t else 'n/d'])
    lignes_req = []
    for r in etat_requetes(a.metrics, now):
                # metrics/*.jsonl garde une ligne par lot : un flux au repos n'écrit plus rien.
        # "Aucun lot récent" signifie donc repos OU requête arrêtée ; les métriques ne permettent pas de trancher.
        ok = r['age'] <= REQUETE_ACTIVE_S                            # un lot récent a-t-il été enregistré ?
        etat = 'active (lot récent)' if ok else f"AUCUN LOT depuis {duree(r['age'])} (flux au repos ou requête arrêtée)"
        lignes_req.append([r['nom'], (etat, 'bon' if ok else 'moyen'),
                           iso(r['dernier_lot']), r['lignes'], num(r['trigger_ms'], ' ms', 0), num(r['debit'], ' lignes/s', 1), r['watermark'] or 'n/d'])
    if not lignes_req: alertes_globales.append(f"Aucune métrique trouvée dans {a.metrics}/ : état des requêtes inconnu.")
    if os.path.exists(a.reconcile):                                  # résultat de la dernière réconciliation
        rec = json.load(open(a.reconcile)); t = datetime.fromtimestamp(os.path.getmtime(a.reconcile), timezone.utc)
        ecarts = rec['fenetres_differentes']
        ligne_rec = [(f"{ecarts} fenêtre(s) différente(s)" if ecarts else 'aucun écart', 'mauvais' if ecarts else 'bon'), rec['fenetres_comparees'],
                     rec['fenetres_identiques'], len(rec['fenetres_batch_non_finalisees']), f"{iso(t)} (il y a {duree((now - t).total_seconds())})"]
    else:
        ligne_rec = [('non disponible : reconcile.py non exécuté', 'moyen'), 'n/d', 'n/d', 'n/d', 'n/d']

    # ---- Page HTML (style intégré, aucun service nécessaire) ----
    css = ('body{font-family:sans-serif;margin:20px}table{border-collapse:collapse;margin:8px 0 20px}th,td{border:1px solid #bbb;padding:4px 8px;font-size:13px}'
           'th{background:#eee}.bon{background:#d8f0d8}.moyen{background:#fff0c0}.mauvais{background:#f6cccc}.neutre{background:#e8e8e8}'
           '.bandeau{background:#f6cccc;border:1px solid #c00;padding:8px;margin:8px 0}')
    page = [f'<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta http-equiv="refresh" content="10"><title>ColdChain</title><style>{css}</style></head><body>',
            f'<h1>ColdChain : tableau de bord</h1><p>Instantané généré le <b>{iso(now)}</b>. Les âges sont calculés à cet instant et ne concernent que des fichiers committés. '
            'Une fenêtre n\'est visible qu\'après le passage du watermark : les résultats ne sont jamais plus frais que leur dernier commit.</p>']
    for m in alertes_globales: page.append(f'<div class="bandeau">{html.escape(m)}</div>')   # avertissements en tête de page
    page += ['<h2>Vue métier : dernière fenêtre fixe par site</h2>',
             table(['Site', 'Fenêtre fixe', 'Événements', 'Capteurs', 'Temp. moyenne', 'Temp. max', 'Ouvertures porte', 'Alertes', 'Âge de la fenêtre', 'Statut métier', 'Présence des données'], lignes_fixes),
             '<h2>Dernière fenêtre glissante par site</h2>',
             table(['Site', 'Fenêtre glissante', 'Capteurs', 'Alertes', 'Taux d\'alertes', 'Dépassement max', 'Événements porte'], lignes_glissantes),
             '<h2>Incidents (durée observée)</h2>',
             table(['Identifiant', 'Site', 'Début (UTC)', 'Fin exclue (UTC)', 'Durée observée', 'Fenêtres', 'Alertes', 'État'], lignes_inc) if lignes_inc else '<p>Aucun incident.</p>',
             '<h2>Vue technique : résultats</h2>', table(['Sortie', 'Dernier commit (UTC)', 'Âge du commit'], lignes_sorties),
             '<h2>État des requêtes</h2>', table(['Requête', 'État', 'Dernier lot (UTC)', 'Lignes du dernier lot', 'Trigger médian (10 derniers lots)', 'Débit médian', 'Watermark'], lignes_req),
             '<h2>Réconciliation (Gold fixe contre recalcul batch)</h2>',
             table(['Résultat', 'Fenêtres comparées', 'Identiques', 'Non finalisées (non comparées)', 'Calculée'], [ligne_rec]), '</body></html>']
    os.makedirs(os.path.dirname(a.out) or '.', exist_ok=True)
    tmp = a.out + '.tmp'                                             # fichier temporaire complet, puis remplacement
    with open(tmp, 'w') as f: f.write('\n'.join(page))
    os.replace(tmp, a.out)                                           # écriture atomique : jamais de page à moitié écrite

    # ---- Résumé console ----
    print(f"dashboard : {a.out} | {iso(now)} | fenêtres fixes {len(fixes)}, glissantes {len(glissantes)}, incidents {len(incs)}")
    for sid, st, pres in resume: print(f'  {sid} : statut {st} | {pres}')
    for m in alertes_globales: print('  !', m)

if __name__ == '__main__':
    main()