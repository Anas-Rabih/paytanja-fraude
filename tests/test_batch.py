"""Traitement quotidien : Silver, contrôle, Gold. Vrai Iceberg dans un dossier temporaire."""
import json
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from jobs import batch, controle_qualite, gold, moyenne_carte, silver
from jobs.demo_qualite import etat_gold
from streaming import bronze
from streaming.detection import Moyennes

J = date(2026, 12, 24)


@pytest.fixture(autouse=True)
def tables(spark):
    for table in (bronze.TABLE, bronze.REJETS, bronze.ALERTES, silver.TABLE, gold.TABLE, moyenne_carte.TABLE):
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    bronze.creer_tables(spark)


def tx(tx_id, jour=J, **champs):
    return {"tx_id": tx_id, "carte_id": "C0001", "commercant_id": "M001", "ville": "Fès", "lat": 34.0,
            "lon": -5.0, "montant": 100, "ts": f"{jour}T10:00:00.000Z", "fraude_injectee": None, **champs}


def inserer(spark, *transactions):
    """INSERT simple, sans le MERGE : permet de mettre des doublons dans Bronze."""
    recu = datetime(2026, 12, 24, 10, tzinfo=timezone.utc)
    lot = spark.createDataFrame([(json.dumps(t), 0, i, recu) for i, t in enumerate(transactions)],
                                f"valeur STRING, {bronze.KAFKA}")
    bronze.separer(lot)[0].writeTo(bronze.TABLE).append()


def alerter(spark, *alertes, jour=J):
    spark.createDataFrame([(t, "C0001", regle, 0.5, f"{jour}T10:00:00Z") for t, regle in alertes],
                          "tx_id STRING, carte_id STRING, regle STRING, score DOUBLE, ts STRING").selectExpr(
        "tx_id", "carte_id", "regle", "score", "timestamp(ts) AS ts", "0 AS kafka_partition",
        "0L AS kafka_offset", "timestamp(ts) AS kafka_ts").writeTo(bronze.ALERTES).append()


def test_silver_retire_les_copies_et_garde_les_anomalies(spark):
    inserer(spark, tx("a"), tx("a"), tx("b", montant=-5), tx("c", ville=None, fraude_injectee="montant"),
            tx("d"), tx("d", montant=999), tx("veille", date(2026, 12, 23)), tx("lendemain", date(2026, 12, 25)))
    silver.construire(spark, J)
    table = spark.table(silver.TABLE)
    assert sorted(l.tx_id for l in table.collect()) == ["a", "b", "c", "d", "d"]
    assert table.where("tx_id = 'c'").first().fraude_injectee == "montant"
    assert dict(table.dtypes)["montant"] == "decimal(12,2)" and dict(table.dtypes)["ts"] == "timestamp"
    assert {l.partition.jour for l in spark.table(f"{silver.TABLE}.partitions").collect()} == {J}


def test_jour_devenu_vide_est_vide_dans_silver(spark):
    autre = date(2026, 12, 23)
    inserer(spark, tx("a"), tx("b", autre))
    silver.construire(spark, J)
    silver.construire(spark, autre)
    spark.sql(f"DELETE FROM {bronze.TABLE} WHERE tx_id = 'a'")
    silver.construire(spark, J)
    assert [l.tx_id for l in spark.table(silver.TABLE).collect()] == ["b"]
    with pytest.raises(SystemExit, match="aucune transaction"):
        controle_qualite.valider(spark, J)


def test_chaque_anomalie_est_vue(spark):
    """Un jour par anomalie, pour que chacune soit vue seule."""
    cas = {"montants négatifs ou nuls": [{"montant": 0}], "villes inconnues": [{"ville": "Paris"}],
           "tx_id en double": [{"tx_id": "x"}, {"tx_id": "x", "montant": 7}],
           **{f"{c} manquant": [{c: None}] for c in ("commercant_id", "ville", "lat", "lon")}}
    jours = {nom: date(2026, 11, n) for n, nom in enumerate(cas, 1)}
    inserer(spark, *[tx(**{"tx_id": f"{nom}{i}", "jour": jours[nom], **champs})
                     for nom, lignes in cas.items() for i, champs in enumerate(lignes)])
    silver.creer_table(spark)
    # Ces champs-là sont déjà exigés par Bronze : on les vide directement dans Silver
    spark.table(bronze.TABLE).select(*silver.CHAMPS).selectExpr("*", "date(ts) AS jour").writeTo(silver.TABLE).append()
    for n, champ in enumerate(("tx_id", "carte_id", "montant", "ts"), 20):
        jours[f"{champ} manquant"] = date(2026, 11, n)
        spark.table(silver.TABLE).where("ville = 'Paris'").selectExpr(
            *[f"CAST(NULL AS {t}) AS {c}" if c == champ else "'Fès' AS ville" if c == "ville"
              else f"DATE'2026-11-{n}' AS jour" if c == "jour" else c
              for c, t in spark.table(silver.TABLE).dtypes]).writeTo(silver.TABLE).append()
    mesures = controle_qualite.mesurer(spark, list(jours.values()))
    for nom, jour in jours.items():
        assert {a for a in controle_qualite.ANOMALIES if mesures[jour][a]} == {nom}
    assert set(jours) == set(controle_qualite.ANOMALIES)


def test_kpi_transaction_avec_deux_alertes_comptee_une_fois(spark):
    inserer(spark, tx("a", montant=1000), tx("b", montant=10.5), tx("c", ville="Rabat", montant=3))
    alerter(spark, ("a", "montant"), ("a", "rafale"), ("b", "rafale"))
    batch.traiter(spark, J)
    kpi = sorted(tuple(l)[1:] for l in spark.table(gold.TABLE).collect())
    assert kpi == [("Fès", 2, Decimal("1010.50"), 1, 2), ("Rabat", 1, Decimal("3.00"), 0, 0)]


def test_deux_executions_donnent_le_meme_gold(spark):
    inserer(spark, *[tx(str(i), montant=10 + i, ville=v) for i, v in enumerate(["Fès", "Rabat", "Fès"])])
    alerter(spark, ("0", "rafale"))
    batch.traiter(spark, J)
    premiere = etat_gold(spark)
    batch.traiter(spark, J)
    seconde = etat_gold(spark)
    for table in premiere:
        assert premiere[table][1] == seconde[table][1]  # même contenu, sans ligne en double
        assert premiere[table][0] != seconde[table][0]  # la partition a bien été réécrite


def test_donnee_invalide_bloque_gold(spark):
    inserer(spark, tx("a"))
    batch.traiter(spark, J)
    avant = etat_gold(spark)
    inserer(spark, tx("b", montant=-50))
    with pytest.raises(SystemExit, match="1 montants négatifs"):
        batch.traiter(spark, J)
    for etape in (gold.construire, moyenne_carte.construire):  # même lancées directement
        with pytest.raises(SystemExit, match="Gold n'est pas modifié"):
            etape(spark, J)
    assert etat_gold(spark) == avant


def moyenne(spark, jour):
    return spark.table(moyenne_carte.TABLE).where(f"jour = DATE'{jour}'").first().moyenne


def test_moyenne_sept_jours_sans_alerte_ni_gros_montant_ni_jour_refuse(spark):
    trop_vieux, limite, refuse = date(2026, 12, 17), date(2026, 12, 18), date(2026, 12, 20)
    inserer(spark, tx("vieux", trop_vieux, montant=500), tx("limite", limite, montant=110),
            tx("ok", refuse, montant=300), tx("ko", refuse, montant=-1),
            tx("a", montant=90), tx("b", montant=100), tx("enorme", montant=5000), tx("alerte", montant=400))
    alerter(spark, ("alerte", "rafale"))
    for j in (trop_vieux, limite, refuse):
        silver.construire(spark, j)
    batch.traiter(spark, J)
    assert moyenne(spark, J) == 100  # 110, 90 et 100


def test_relancer_un_ancien_jour_ne_change_pas_la_moyenne_de_la_detection(spark):
    ancien = date(2026, 12, 20)
    inserer(spark, tx("a", ancien, montant=10), tx("b", montant=30))
    silver.construire(spark, ancien)
    batch.traiter(spark, J)
    batch.traiter(spark, ancien)
    assert moyenne(spark, ancien) == 10
    assert Moyennes().lire(spark).first().moyenne == 20


def test_table_de_l_etape_3_convertie_sans_etre_effacee(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS paytanja.gold")
    spark.sql(f"CREATE TABLE {moyenne_carte.TABLE} (carte_id STRING, moyenne DECIMAL(16,6), mediane DOUBLE, "
              "nb_gardes BIGINT, nb_exclus BIGINT) USING iceberg")
    spark.sql(f"INSERT INTO {moyenne_carte.TABLE} VALUES ('C0001', 42, 42, 1, 0)")
    assert Moyennes().lire(spark).first().moyenne == 42  # la détection peut encore démarrer
    inserer(spark, tx("a"), tx("b", date(2026, 12, 23), montant=60))
    batch.traiter(spark, J)
    batch.traiter(spark, date(2026, 12, 23))
    assert Moyennes().lire(spark).collect()[0].moyenne == 100
    assert spark.table(moyenne_carte.TABLE).count() == 2


def test_jours_manquants(spark):
    inserer(spark, *[tx(str(n), date(2026, 12, n)) for n in (21, 22, 23, 24)])
    silver.construire(spark, date(2026, 12, 22))
    assert batch.jours_manquants(spark, J) == [date(2026, 12, 21), date(2026, 12, 23)]
