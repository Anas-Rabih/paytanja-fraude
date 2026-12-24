"""Mesure la latence des alertes en direct : heure Kafka de l'alerte moins ts du paiement.

À lancer avec le générateur et la détection en marche. Seuls comptent les paiements faits
pendant la mesure : ceux d'un rattrapage, déjà anciens, sont exclus.
L'écriture vers Cassandra doit suivre le flux au début et à la fin : la mesure se fait avec elle.
"""
import argparse
import json
import math
import time
from datetime import datetime

from confluent_kafka import TopicPartition

from streaming.kafka import ALERTES, TRANSACTIONS, bornes, consommateur, retard

OBJECTIF_S = 5
RETARD_MAX = 200     # messages : environ 10 s de flux, soit quelques lots en cours
DELAI_FINAL_S = 15   # laisser arriver les alertes lentes des derniers paiements


def centile(valeurs, p):
    """Plus petite valeur mesurée qui couvre p % des alertes."""
    return sorted(valeurs)[math.ceil(p / 100 * len(valeurs)) - 1]


def attendre_fin_rattrapage(limite=120):
    fin = time.time() + limite
    while time.time() < fin:
        retards = [retard(f"detection_{r}", TRANSACTIONS) for r in ("montant", "rafale", "cassandra")]
        if None not in retards and max(retards) <= RETARD_MAX:
            return retards[-1]
        time.sleep(1)
    raise SystemExit("La détection ne suit pas le flux : est-elle démarrée ?")


def mesurer(duree):
    """Retourne {regle: [latences en secondes]}, chaque alerte comptée à sa première arrivée."""
    client = consommateur()
    client.assign([TopicPartition(ALERTES, p, fin) for p, (_, fin) in bornes(client, ALERTES).items()])
    debut = time.time()
    latences, vues = {}, set()
    while time.time() < debut + duree + DELAI_FINAL_S:
        m = client.poll(0.5)
        if m is None:
            continue
        if m.error():
            raise SystemExit(f"Erreur Kafka : {m.error()}")
        a = json.loads(m.value())
        ts = datetime.fromisoformat(a["ts"]).timestamp()
        if (a["tx_id"], a["regle"]) in vues or not debut <= ts <= debut + duree:
            continue
        vues.add((a["tx_id"], a["regle"]))
        latences.setdefault(a["regle"], []).append(m.timestamp()[1] / 1000 - ts)
    client.close()
    return latences


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duree", type=int, default=300, help="secondes de flux mesurées")
    args = parser.parse_args()
    attendre_fin_rattrapage()
    print(f"Mesure pendant {args.duree} s...", flush=True)
    latences = mesurer(args.duree)
    print(f"Cassandra active, {attendre_fin_rattrapage()} messages en attente")
    toutes = [v for l in latences.values() for v in l]
    if not toutes:
        raise SystemExit("Aucune alerte pendant la mesure : le générateur tourne-t-il ?")
    print(f"{'règle':<10}{'alertes':>8}{'p50':>9}{'p95':>9}{'max':>9}")
    for nom, l in [*sorted(latences.items()), ("toutes", toutes)]:
        print(f"{nom:<10}{len(l):>8}" + "".join(f"{v:>7.2f} s" for v in (centile(l, 50), centile(l, 95), max(l))))
    reussi = centile(toutes, 95) < OBJECTIF_S
    print(f"Objectif p95 < {OBJECTIF_S} s : {'ATTEINT' if reussi else 'MANQUÉ'}")
    raise SystemExit(0 if reussi else 1)


if __name__ == "__main__":
    main()
