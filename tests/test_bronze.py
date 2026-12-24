"""Bronze avec un vrai Spark et un vrai Iceberg, dans un dossier temporaire (sans Kafka)."""
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from generateur import amorcage
from generateur.simulation import creer_cartes
from streaming import bronze


@pytest.fixture(autouse=True)
def tables(spark):
    for table in (bronze.TABLE, bronze.REJETS, bronze.ALERTES):
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    bronze.creer_tables(spark)


def tx(tx_id, ts="2026-12-24T10:00:00.000Z", **champs):
    return json.dumps({"tx_id": tx_id, "carte_id": "C0001", "commercant_id": "M001", "ville": "Fès",
                       "lat": 34.0, "lon": -5.0, "montant": 120.5, "ts": ts,
                       "fraude_injectee": None, **champs})


def messages(spark, *valeurs):
    recu = datetime(2026, 12, 24, 10, tzinfo=timezone.utc)
    return spark.createDataFrame([(v, 0, i, recu) for i, v in enumerate(valeurs)],
                                 f"valeur STRING, {bronze.KAFKA}")


def test_reglages(spark):
    assert spark.conf.get("spark.sql.shuffle.partitions") == "6"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark._jvm.Runtime.getRuntime().maxMemory() <= 2 * 1024**3


def test_json_invalides_ecartes(spark):
    lot = messages(spark, tx("a"), "pas du json", '{"tx_id": "b"', tx("c", montant="abc"),
                   tx("d", ts="hier"), tx(None), "{}")
    valides, rejets = bronze.separer(lot)
    assert [l.tx_id for l in valides.collect()] == ["a"]
    assert sorted(l.kafka_offset for l in rejets.collect()) == [1, 2, 3, 4, 5, 6]


def test_valeurs_conservees(spark):
    bronze.fusionner(bronze.separer(messages(spark, tx("a", fraude_injectee="montant")))[0])
    ligne = spark.table(bronze.TABLE).selectExpr("*", "string(ts) AS ts_utc").first()
    assert (str(ligne.montant), ligne.ts_utc, ligne.fraude_injectee) == (
        "120.50", "2026-12-24 10:00:00", "montant")
    assert (ligne.kafka_partition, ligne.kafka_offset) == (0, 0) and ligne.kafka_ts is not None


def test_doublons_dans_le_lot_et_rejeu(spark):
    valides, rejets = bronze.separer(messages(spark, tx("a"), tx("a"), tx("b"), "invalide"))
    for _ in range(2):  # le second passage simule un lot rejoué après un arrêt brutal
        bronze.fusionner(valides)
        bronze.enregistrer_rejets(rejets)
    assert sorted(l.tx_id for l in spark.table(bronze.TABLE).collect()) == ["a", "b"]
    assert spark.table(bronze.REJETS).count() == 1


def test_alertes_une_ligne_par_transaction_et_regle(spark):
    def alerte(tx_id, regle):
        return json.dumps({"tx_id": tx_id, "carte_id": "C0001", "regle": regle, "score": 0.5,
                           "ts": "2026-12-24T10:00:00.000Z"})

    lot = messages(spark, alerte("a", "montant"), alerte("a", "rafale"), alerte("a", "rafale"), "invalide")
    valides, _ = bronze.separer(lot, bronze.SCHEMA_ALERTES, bronze.OBLIGATOIRES_ALERTES)
    for _ in range(2):
        bronze.fusionner(valides, bronze.ALERTES, ("tx_id", "regle"))
    lignes = spark.table(bronze.ALERTES).collect()
    assert sorted((l.tx_id, l.regle) for l in lignes) == [("a", "montant"), ("a", "rafale")]


def test_lot_a_cheval_sur_minuit(spark):
    lot = bronze.separer(messages(spark, tx("a", "2026-12-23T23:59:59.999Z"),
                                  tx("b", "2026-12-24T00:00:00.000Z")))[0]
    bronze.fusionner(lot)
    bronze.fusionner(lot)
    assert spark.table(bronze.TABLE).count() == 2


def test_merge_ne_lit_que_le_jour_du_lot(spark):
    """On détruit les fichiers des autres jours : le MERGE réussit, donc il ne les ouvre pas."""
    def lot(jour, *ids):
        return bronze.separer(messages(spark, *[tx(i, f"{jour}T10:00:00Z") for i in ids]))[0]

    for j in ("2026-12-21", "2026-12-22", "2026-12-23"):
        bronze.fusionner(lot(j, j))
    for f in spark.sql(f"SELECT file_path FROM {bronze.TABLE}.files").collect():
        if "2026-12-22" not in f.file_path:
            Path(f.file_path.removeprefix("file:")).unlink()

    bronze.fusionner(lot("2026-12-22", "2026-12-22", "nouveau"))
    du_jour = spark.table(bronze.TABLE).alias("c").where(bronze.filtre_jours(["2026-12-22"]))
    assert sorted(l.tx_id for l in du_jour.collect()) == ["2026-12-22", "nouveau"]
    with pytest.raises(Exception):  # témoin : une lecture complète échoue bien
        spark.table(bronze.TABLE).collect()


def test_amorcage_trois_jours_relancable(spark):
    aujourd_hui = date(2026, 12, 24)
    amorcage.amorcer(spark, aujourd_hui, duree=60)
    table = spark.table(bronze.TABLE)
    total = table.count()
    amorcage.amorcer(spark, aujourd_hui, duree=60)
    table = spark.table(bronze.TABLE)
    assert table.count() == total > 0
    assert sorted(l[0] for l in table.selectExpr("string(date(ts))").distinct().collect()) == [
        "2026-12-21", "2026-12-22", "2026-12-23"]
    assert {l.carte_id for l in table.collect()} <= {c.carte_id for c in creer_cartes()}
