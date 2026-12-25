"""Évaluation sur un petit jeu dont la précision et le rappel sont calculés à la main."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from test_batch import J, alerter, inserer, tx

from jobs import evaluation, gold, moyenne_carte, silver
from streaming import bronze

H10 = datetime(2026, 12, 24, 10, tzinfo=timezone.utc)
PERIODE = [(H10, H10 + timedelta(minutes=10))]


@pytest.fixture(autouse=True)
def tables(spark):
    for table in (bronze.TABLE, bronze.REJETS, bronze.ALERTES, silver.TABLE, gold.TABLE, moyenne_carte.TABLE):
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    bronze.creer_tables(spark)


def paiement(tx_id, carte, secondes, etiquette=None, montant=100):
    ts = (H10 + timedelta(seconds=secondes)).isoformat(timespec="milliseconds")
    return tx(tx_id, carte_id=carte, ts=ts, fraude_injectee=etiquette, montant=montant)


def rafale(nom, carte, debut, nb, etiquette="rafale"):
    """nb paiements espacés de 5 s : nom1, nom2, ..."""
    return [paiement(f"{nom}{i + 1}", carte, debut + 5 * i, etiquette) for i in range(nb)]


def chiffres(m):
    return m["vp"], m["fp"], m["fn"]


@pytest.fixture
def jeu(spark):
    """Moyenne de 100 pour chaque carte, détection active de 10:00 à 10:10."""
    veille = date(2026, 12, 23)
    cartes = spark.createDataFrame([(f"C{i}", Decimal(100)) for i in range(1, 6)],
                                   "carte_id STRING, montant DECIMAL(12,2)")
    moyenne_carte.ecrire(spark, moyenne_carte.calculer(cartes), veille)
    # Moyennes calculées après coup avec le jour évalué : la détection ne les a jamais lues
    moyenne_carte.ecrire(spark, moyenne_carte.calculer(cartes.withColumn("montant", cartes.montant * 5)), J)
    inserer(
        spark,
        # Deux rafales frauduleuses sur la même carte, et un paiement normal pris dans la première
        *rafale("a", "C1", 60, 8), paiement("normal", "C1", 97), *rafale("b", "C1", 300, 6),
        *rafale("legitime", "C2", 120, 7, None),
        *rafale("courte", "C3", 180, 4),  # trop courte pour la règle : manquée
        paiement("m3000", "C4", 10, "montant", 3000), paiement("m1100", "C4", 100, "montant", 1100),
        paiement("m900", "C4", 200, "montant", 900),
        paiement("achat1050", "C4", 300, None, 1050), paiement("achat850", "C4", 400, None, 850),
        # Hors période : la détection était arrêtée
        *rafale("tard", "C5", 1200, 8), paiement("tard_montant", "C5", 1300, "montant", 5000),
        paiement("amorcage", "C5", 200, "montant", 5000),
    )
    spark.sql(f"UPDATE {bronze.TABLE} SET kafka_offset = NULL WHERE tx_id = 'amorcage'")
    silver.construire(spark, J)
    alerter(spark, *[(t, "rafale") for t in ("a6", "a7", "a8", "normal", "b6", "legitime6", "legitime7")],
            *[(t, "montant") for t in ("m3000", "m1100", "achat1050")],
            ("tard6", "rafale"))  # signalée plus tard, au rattrapage : ne compte pas


def test_precision_et_rappel_calcules_a_la_main(spark, jeu, capsys):
    r = evaluation.evaluer(spark, J, PERIODE)
    assert r["paiements"] == 8 + 1 + 6 + 7 + 4 + 5

    montant, rafales = r["reel"]["montant"], r["reel"]["rafale"]
    assert chiffres(montant) == (2, 1, 1)  # précision 2/3, rappel 2/3
    assert montant["causes"] == {"gros achats légitimes": 1, "fraudes d'un autre type": 0}
    assert chiffres(rafales) == (4, 3, 14)  # précision 4/7, rappel 4/18
    assert rafales["causes"] == {"paiements normaux pris dans une rafale frauduleuse": 1,
                                 "rafales légitimes": 2, "fraudes d'un autre type": 0}
    assert (rafales["rafales_detectees"], rafales["rafales"]) == (2, 3)

    assert {f: chiffres(m) for f, m in r["sensibilite"]["montant"].items()} == {
        8: (3, 2, 0), 10: (2, 1, 1), 12: (1, 0, 2)}
    assert {s: (*chiffres(m), m["rafales_detectees"]) for s, m in r["sensibilite"]["rafale"].items()} == {
        5: (6, 4, 12, 2), 6: (4, 3, 14, 2), 7: (2, 2, 16, 1), 8: (1, 1, 17, 1)}
    assert r["controle"] == {"montant": (0, 0), "rafale": (0, 0)}

    evaluation.afficher(J, PERIODE, r)
    sortie = capsys.readouterr().out
    assert "57.1 % [" in sortie and "22.2 % [" in sortie  # 4/7 et 4/18
    assert "2 rafales détectées sur 3, 66.7 %" in sortie


def test_ecart_avec_les_alertes_envoyees_est_signale(spark, jeu):
    spark.sql(f"DELETE FROM {bronze.ALERTES} WHERE tx_id = 'm3000'")
    alerter(spark, ("m900", "montant"))
    r = evaluation.evaluer(spark, J, PERIODE)
    assert chiffres(r["reel"]["montant"]) == (2, 1, 1)  # les alertes réelles, pas le recalcul
    assert r["controle"] == {"montant": (1, 1), "rafale": (0, 0)}


def test_silver_perime_ou_absent_refuse(spark, jeu):
    inserer(spark, paiement("nouveau", "C1", 500))
    with pytest.raises(SystemExit, match="pas à jour"):
        evaluation.evaluer(spark, J, PERIODE)
    spark.sql(f"DROP TABLE {silver.TABLE}")
    with pytest.raises(SystemExit, match="Silver est absent"):
        evaluation.evaluer(spark, J, PERIODE)


def test_regroupement_des_rafales_et_rafale_coupee(spark):
    """Moins de 60 s : même rafale. 60 s : nouvelle rafale. Coupée par la période : pas comptée."""
    lignes = [(t, "C1", H10 + timedelta(seconds=s), "rafale")
              for t, s in (("x", -10), ("y", 10), ("z", 69.999), ("p", 129.999), ("q", 150))]
    prepares = evaluation.preparer(spark.createDataFrame(
        lignes, "tx_id STRING, carte_id STRING, ts TIMESTAMP, fraude_injectee STRING"), PERIODE)
    assert {l.tx_id: (l.rafale, l.rafale_entiere, l.dans_periode) for l in prepares.collect()} == {
        "x": (1, False, False), "y": (1, False, True), "z": (1, False, True),
        "p": (2, True, True), "q": (2, True, True)}
    m = evaluation.mesurer(prepares, spark.createDataFrame([("q",)], "tx_id STRING"), "rafale")
    assert (*chiffres(m), m["rafales"], m["rafales_detectees"]) == (1, 0, 3, 1, 1)


def test_wilson():
    assert evaluation.wilson(8, 10) == pytest.approx((0.4902, 0.9433), abs=1e-4)  # valeurs publiées
    assert evaluation.wilson(10, 10) == pytest.approx((0.7225, 1.0), abs=1e-4)
    assert evaluation.wilson(0, 0) is None
    assert evaluation.pourcent(0, 0) == "non défini"
