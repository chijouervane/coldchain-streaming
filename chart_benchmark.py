# chart_benchmark.py : trace les mesures des 3 scénarios du jalon G (J4)
# Les valeurs viennent des rapports metrics_report.py (requête Silver et p95 event_age_ms).
import os
import matplotlib
matplotlib.use("Agg")                      # pas d'écran nécessaire : on écrit un fichier PNG
import matplotlib.pyplot as plt

# Un libellé par scénario : charge et trigger utilisés
scenarios = ["1 nominal\n20 msg/s, trigger 5 s",
             "2 forte charge\n100 msg/s, trigger 5 s",
             "3 forte charge\n100 msg/s, trigger 2 s"]

p95_ms = [4928, 4796, 5475]                # p95 de event_age_ms de Silver (ms)
trigger_median_ms = [4726, 3294, 4084.5]   # durée médiane d'un lot Silver (ms)

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))

# Graphique 1 : fraîcheur des données (p95 de l'âge de l'événement dans Silver)
barres1 = ax1.bar(scenarios, p95_ms, color=["#4c72b0", "#4c72b0", "#c44e52"])
ax1.set_title("Fraîcheur : p95 de event_age_ms (Silver)")
ax1.set_ylabel("millisecondes")
ax1.bar_label(barres1, fmt="%.0f")         # affiche la valeur au-dessus de chaque barre

# Graphique 2 : coût d'un lot Silver (durée médiane de triggerExecution)
barres2 = ax2.bar(scenarios, trigger_median_ms, color=["#4c72b0", "#4c72b0", "#c44e52"])
ax2.set_title("Durée médiane d'un lot Silver")
ax2.set_ylabel("millisecondes")
ax2.bar_label(barres2, fmt="%.0f")

for ax in (ax1, ax2):
    ax.tick_params(axis="x", labelsize=8)  # libellés plus petits pour qu'ils tiennent

plt.tight_layout()
os.makedirs("reports", exist_ok=True)      # dossier des sorties du projet
plt.savefig("reports/benchmark_g.png", dpi=150)
print("écrit : reports/benchmark_g.png")