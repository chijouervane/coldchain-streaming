import argparse, json, pathlib, time
from datetime import datetime, timezone
from urllib.parse import urlparse, unquote
from confluent_kafka import KafkaException   
import pyarrow.parquet as pq

def dernier_offset(couche='bronze'):
    """Plus grand offset committé par (topic, partition) dans une couche (fichiers listés dans _spark_metadata)."""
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
    dernier = {}
    if fichiers:
        for r in pq.read_table(fichiers, columns=['topic', 'partition', 'offset']).to_pylist():
            cle = (r['topic'], r['partition'])
            dernier[cle] = max(dernier.get(cle, -1), r['offset'])   # on garde le plus grand offset vu par partition
    return dernier

def retards(consommateur, couche):
    """Retard de la couche sur le broker, par partition : liste de (topic, partition, tête, lu, retard)."""
    from confluent_kafka import TopicPartition
    dernier = dernier_offset(couche)
    res = []
    for topic in ('coldchain.sensors', 'coldchain.doors'):
        for part in range(3):
            bas, tete = consommateur.get_watermark_offsets(TopicPartition(topic, part), timeout=10)   # tête = prochain offset que le broker écrira
            lu = dernier.get((topic, part), bas - 1) + 1                                              # prochain offset à lire côté couche
            res.append((topic, part, tete, lu, tete - lu))                                            # retard = messages pas encore dans la couche
    return res

def retards_avec_reprise(c, couche, essais=5):
    """Appelle retards() et réessaie si le broker renvoie une erreur transitoire."""
    for tentative in range(1, essais + 1):
        try:
            return retards(c, couche)
        except KafkaException as e:            # ex. NOT_LEADER_FOR_PARTITION pendant un changement de leader
            if tentative == essais:            # dernière tentative : on laisse remonter l'erreur
                raise
            print(f"erreur Kafka transitoire ({e.args[0].name()}), tentative {tentative}/{essais - 1}")
            time.sleep(2)                      # courte pause avant de réessayer

def maintenant(): return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

if __name__ == '__main__':
    from confluent_kafka import Consumer
    a = argparse.ArgumentParser()
    a.add_argument('couche', nargs='?', default='bronze')
    a.add_argument('--attendre', action='store_true', help="boucle jusqu'à retard 0 et affiche la durée d'attente")
    a = a.parse_args()
    # Consommateur en lecture seule : il ne s'abonne à rien et ne valide aucun offset, donc il ne perturbe pas Spark
    c = Consumer({'bootstrap.servers': 'kafka:9092', 'group.id': 'lag-check', 'enable.auto.commit': False})
    debut = time.monotonic()
    while True:
        lignes = retards_avec_reprise(c, a.couche)
        total = sum(l[4] for l in lignes)
        if not a.attendre or total == 0: break
        print(maintenant(), 'retard total', total, '... attente')
        time.sleep(2)
    for topic, part, tete, lu, retard in lignes:
        print(f'{topic} partition {part} | tête broker {tete} | lu {lu} | retard {retard}')
    print(maintenant(), '| retard total :', total, '(0 = file drainée pour cette couche)')
    if a.attendre: print("durée d'attente jusqu'au drainage :", round(time.monotonic() - debut, 1), 's')
    c.close()