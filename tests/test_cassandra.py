"""Écriture vers Cassandra avec un vrai Spark et une fausse session, sans Docker."""
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from streaming import cassandra, kafka, regles
from streaming.bronze import KAFKA
from streaming.session import attendre_arret

T0 = datetime(2026, 12, 24, 10, 0, 0, 123000, tzinfo=timezone.utc)


def message(tx_id, ts="2026-12-24T10:00:00.123Z", carte="C0001", **champs):
    return json.dumps({"tx_id": tx_id, "carte_id": carte, "montant": 12.5, "ts": ts, **champs})


def preparer(spark, *valeurs):
    lot = spark.createDataFrame([(v, 0, i, T0) for i, v in enumerate(valeurs)], f"valeur STRING, {KAFKA}")
    return cassandra.preparer(lot).collect()


def test_lignes_preparees(spark):
    """L'heure exacte est gardée, quel que soit le fuseau de la machine, et l'étiquette n'est pas lue."""
    ligne, = preparer(spark, message("t1", commercant_id="M001", ville="Fès", fraude_injectee="montant"))
    assert ligne.asDict() == {
        "carte_id": "C0001", "ts": int(T0.timestamp() * 1000), "tx_id": "t1",
        "montant": Decimal("12.50"), "commercant_id": "M001", "ville": "Fès"}
    assert "fraude_injectee" not in cassandra.SCHEMA


def test_invalides_ecartes(spark):
    futur = (T0 + timedelta(seconds=regles.AVANCE_MAX_S + 1)).isoformat()
    lignes = preparer(spark, "pas du json", "{}", message("t1", carte=""), message("t2", ts=futur),
                      message("t3"))
    assert [l.tx_id for l in lignes] == ["t3"]  # un champ facultatif absent n'écarte pas


@pytest.fixture
def table(tmp_path, monkeypatch):
    """Session factice : table.id est l'UUID de la table, None si elle n'existe pas."""
    monkeypatch.setattr(kafka, "CHECKPOINTS", tmp_path)
    monkeypatch.setattr(cassandra, "CHECKPOINTS", tmp_path)
    etat = SimpleNamespace(id="uuid-1", dossier=tmp_path)
    etat.execute = lambda *_: SimpleNamespace(one=lambda: etat.id and SimpleNamespace(id=etat.id))
    return etat


def commencer_un_lot(dossier):
    (dossier / cassandra.NOM / "offsets").mkdir(parents=True)
    (dossier / cassandra.NOM / "offsets" / "0").touch()


def test_reprise_acceptee_si_la_table_est_la_meme(table):
    cassandra.verifier_table(table)
    commencer_un_lot(table.dossier)
    cassandra.verifier_table(table)


@pytest.mark.parametrize("nouvel_id", ["uuid-2", None])
def test_refuse_une_table_recreee_ou_absente(table, nouvel_id):
    cassandra.verifier_table(table)
    commencer_un_lot(table.dossier)
    table.id = nouvel_id
    with pytest.raises(SystemExit, match="recréée"):
        cassandra.verifier_table(table)
    with pytest.raises(RuntimeError, match="recréée"):  # même chose pendant l'exécution
        cassandra.ecrire_lot(table)(None, 0)


def test_refuse_si_make_up_n_a_pas_cree_la_table(table):
    table.id = None
    with pytest.raises(SystemExit, match="make up"):
        cassandra.verifier_table(table)


def test_echec_relance_sans_arreter_les_autres_requetes(spark, tmp_path):
    """La requête secondaire échoue une fois : même lot rejoué, l'essentielle n'est pas arrêtée."""
    spark.streams.resetTerminated()  # oublier les requêtes finies des tests précédents
    essais, relances = [], []

    def demarrer(nom, fonction):
        return (spark.readStream.format("rate").load().writeStream.queryName(nom).foreachBatch(fonction)
                .option("checkpointLocation", str(tmp_path / nom)).start())

    def ecrire(_, numero):
        essais.append(numero)
        if len(essais) == 1:
            raise RuntimeError("Cassandra en panne")
        essentielle.stop()  # fin du test : une requête arrêtée sans erreur met fin à l'attente

    def relancer():
        relances.append(essentielle.isActive)
        if len(relances) == 2:  # le premier essai de relance échoue
            demarrer("secondaire", ecrire)
        return len(relances) == 2

    essentielle = demarrer("essentielle", lambda *_: None)
    demarrer("secondaire", ecrire)
    session = SimpleNamespace(streams=spark.streams, stop=lambda: None)  # garder Spark pour la suite
    attendre_arret(session, ["essentielle"], relancer)
    assert relances == [True, True] and essais[:2] == [0, 0]
