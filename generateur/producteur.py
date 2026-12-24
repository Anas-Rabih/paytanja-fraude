"""Envoie les paiements simulés dans le topic Kafka « transactions »."""
import argparse
import json
import os
import signal
import time

from confluent_kafka import Producer

from generateur.simulation import Simulateur

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")
TOPIC = "transactions"

CONFIG = {
    "broker.address.family": "v4",  # Docker publie sur 127.0.0.1 ; « localhost » tente d'abord IPv6
    "acks": "all",                 # attendre les répliques synchronisées (min.insync.replicas=2)
    "enable.idempotence": True,    # pas de doublon lors des réessais internes
    "compression.type": "zstd",
    "linger.ms": 20,
    "delivery.timeout.ms": 30000,  # signaler un échec après 30 s, au lieu de 5 min
}


def envoyer(producteur, simulateur, duree=None, arret=lambda: False):
    """Envoie en temps réel. Retourne les nombres de messages confirmés et en erreur."""
    stats = {"ok": 0, "erreur": 0, "fraudes": 0}

    def rapport(err, _msg):
        if err is None:
            stats["ok"] += 1
        else:
            stats["erreur"] += 1
            print("Échec de livraison :", err)

    fin = None if duree is None else time.time() + duree
    prochain_affichage = time.time() + 10
    for instant, tx in simulateur:
        # Attendre l'heure de l'événement en restant réactif à l'arrêt
        while (reste := instant - time.time()) > 0 and not arret():
            producteur.poll(min(reste, 0.2))
        if arret() or (fin is not None and instant >= fin):
            break
        valeur = json.dumps(tx, ensure_ascii=False).encode()
        while True:
            try:
                producteur.produce(TOPIC, key=tx["carte_id"], value=valeur, on_delivery=rapport)
                break
            except BufferError:  # file locale pleine (cluster en panne) : patienter
                producteur.poll(0.5)
        stats["fraudes"] += tx["fraude_injectee"] is not None
        producteur.poll(0)
        if time.time() >= prochain_affichage:
            print(stats, flush=True)
            prochain_affichage += 10
    producteur.flush(35)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duree", type=float, help="arrêt automatique après N secondes")
    args = parser.parse_args()

    demande = {"arret": False}
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: demande.update(arret=True))

    producteur = Producer({"bootstrap.servers": BOOTSTRAP, **CONFIG})
    print(f"Envoi vers {TOPIC} ({BOOTSTRAP}). Ctrl+C pour arrêter.")
    print("Bilan :", envoyer(producteur, Simulateur(time.time()), args.duree, lambda: demande["arret"]))


if __name__ == "__main__":
    main()
