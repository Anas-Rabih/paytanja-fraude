import json
import time
from collections import defaultdict, deque
from datetime import datetime
from itertools import takewhile

import pytest
from confluent_kafka import Producer

from generateur.producteur import CONFIG, envoyer
from generateur.simulation import NB_COMMERCANTS, VILLES, Simulateur, creer_cartes, creer_commercants

DUREE = 2 * 3600
DEBUT = 1_800_000_000


@pytest.fixture(scope="module")
def flux():
    return list(takewhile(lambda e: e[0] < DEBUT + DUREE, Simulateur(DEBUT, graine=7)))


def alertes_rafale(flux):
    """Plus de 5 transactions de la même carte en 60 s glissantes."""
    recents, alertes = defaultdict(deque), []
    for t, tx in flux:
        d = recents[tx["carte_id"]]
        d.append(t)
        while d[0] < t - 60:
            d.popleft()
        if len(d) > 5:
            alertes.append(tx)
    return alertes


def test_volume_et_dimensions(flux):
    assert len(flux) / DUREE >= 20
    assert len({tx["carte_id"] for _, tx in flux}) == 500
    assert {tx["ville"] for _, tx in flux} == set(VILLES)
    assert len({tx["commercant_id"] for _, tx in flux}) == NB_COMMERCANTS
    assert sum(map(len, creer_commercants().values())) == 100


def test_ordre_et_identifiants(flux):
    instants = [t for t, _ in flux]
    assert instants == sorted(instants)
    assert len({tx["tx_id"] for _, tx in flux}) == len(flux)
    t, tx = flux[0]
    assert abs(datetime.fromisoformat(tx["ts"]).timestamp() - t) < 0.002


def test_fraudes_minoritaires(flux):
    genres = [tx["fraude_injectee"] for _, tx in flux]
    assert set(genres) == {None, "montant", "rafale"}
    assert 0.002 < sum(g is not None for g in genres) / len(genres) < 0.02


def test_montants_frauduleux_depassent_dix_fois_la_moyenne(flux):
    moyenne = {c.carte_id: c.moyenne for c in creer_cartes()}
    fraudes = [tx for _, tx in flux if tx["fraude_injectee"] == "montant"]
    assert fraudes and all(tx["montant"] > 10 * moyenne[tx["carte_id"]] for tx in fraudes)


def test_paiements_normaux_ne_declenchent_presque_pas_rafale(flux):
    fausses = [tx for tx in alertes_rafale(flux) if tx["fraude_injectee"] != "rafale"]
    assert 0 < len(fausses) / len(flux) < 0.005  # rares, mais présentes : évaluation honnête


def test_rafales_detectables(flux):
    assert any(tx["fraude_injectee"] == "rafale" for tx in alertes_rafale(flux))


def test_profils_stables_et_tx_id_nouveaux_apres_relance():
    assert creer_cartes() == creer_cartes()
    a = {next(s)[1]["tx_id"] for s in [Simulateur(DEBUT, graine=1)] for _ in range(50)}
    b = {next(s)[1]["tx_id"] for s in [Simulateur(DEBUT, graine=1)] for _ in range(50)}
    assert not a & b


def test_envoi_sur_cluster_simule():
    """3 brokers simulés par librdkafka : vérifie la configuration et les accusés."""
    recus = []

    class Espion:
        def __init__(self):
            self.p = Producer({"bootstrap.servers": "ignore", "test.mock.num.brokers": 3, **CONFIG})

        def produce(self, topic, key, value, on_delivery):
            recus.append((topic, key, json.loads(value)))
            self.p.produce(topic, key=key, value=value, on_delivery=on_delivery)

        def __getattr__(self, nom):
            return getattr(self.p, nom)

    stats = envoyer(Espion(), Simulateur(time.time() - 30, graine=3), duree=2)
    assert stats["erreur"] == 0 and stats["ok"] == len(recus) > 0
    assert all(t == "transactions" and k == tx["carte_id"] for t, k, tx in recus)
