"""Règles de détection avec un vrai Spark, sans Kafka."""
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from jobs import moyenne_carte
from streaming import regles
from streaming.bronze import KAFKA
from streaming.detection import Emetteur, Moyennes, traiter

T0 = datetime(2026, 12, 24, 10, 0, 0, tzinfo=timezone.utc)
MESSAGE = f"valeur STRING, {KAFKA}"


def tx(numero, secondes, montant=100, etiquette=None, carte="C0001"):
    ts = (T0 + timedelta(seconds=secondes)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return json.dumps({"tx_id": f"t{numero}", "carte_id": carte, "montant": montant, "ts": ts,
                       "fraude_injectee": etiquette})


def messages(spark, valeurs, recu=T0 + timedelta(minutes=1)):
    return spark.createDataFrame([(v, 0, i, recu) for i, v in enumerate(valeurs)], MESSAGE)


def ids_rafale(spark, *valeurs):
    return sorted({l.tx_id for l in regles.rafale(regles.valider(messages(spark, valeurs))).collect()})


class FauxProducteur:
    def __init__(self):
        self.recus = []

    def produce(self, topic, key, value, on_delivery):
        self.recus.append((key, json.loads(value)))

    def flush(self, _):
        return 0


def en_flux(spark, dossier, lots, entree=regles.valider, watermarks=None):
    """Passe les lots un par un dans la vraie requête à état. Retourne les alertes envoyées.

    Ajoute à la liste watermarks celui utilisé par chaque lot.
    """
    for valeurs in lots:
        messages(spark, valeurs).coalesce(1).write.mode("append").parquet(str(dossier / "source"))
    source = (spark.readStream.schema(MESSAGE).option("maxFilesPerTrigger", 1)
              .parquet(str(dossier / "source")))
    producteur = FauxProducteur()
    requete = (regles.rafale(entree(source)).writeStream.outputMode("update")
               .foreachBatch(traiter("rafale", Emetteur(producteur), lambda lot: lot))
               .option("checkpointLocation", str(dossier / "checkpoint"))
               .trigger(availableNow=True).start())
    requete.awaitTermination(90)
    assert len([p for p in requete.recentProgress if p.numInputRows]) == len(lots)
    if watermarks is not None:
        watermarks += [datetime.fromisoformat(p.eventTime["watermark"]) for p in requete.recentProgress]
    return producteur.recus


# --- Étiquette et entrée

def test_etiquette_jamais_lue(spark):
    lus = regles.valider(messages(spark, [tx(1, 0, etiquette="montant")]))
    assert "fraude_injectee" not in regles.SCHEMA
    assert lus.columns == ["tx_id", "carte_id", "montant", "ts"]
    # et changer l'étiquette ne change aucune alerte
    resultats = [ids_rafale(spark, *[tx(i, i, etiquette=e) for i in range(6)])
                 for e in (None, "montant", "rafale")]
    assert resultats == [["t5"]] * 3


def test_entree_ecarte_invalides_et_futur(spark):
    recu = 60  # secondes après T0, voir messages()
    valeurs = [tx(1, 0), "pas du json", "{}", tx(2, 0, montant="abc"), tx(3, recu + 61), tx(4, recu + 60)]
    assert sorted(l.tx_id for l in regles.valider(messages(spark, valeurs)).collect()) == ["t1", "t4"]


# --- Rafale

def test_cinq_paiements_aucune_alerte(spark):
    assert ids_rafale(spark, *[tx(i, i * 5) for i in range(5)]) == []


def test_six_paiements_une_alerte(spark):
    assert ids_rafale(spark, *[tx(i, i * 5) for i in range(6)]) == ["t5"]


def test_doublon_ignore(spark):
    assert ids_rafale(spark, *[tx(i, i * 5) for i in range(5)], tx(4, 20), tx(0, 0)) == []


def test_a_cheval_sur_deux_minutes(spark):
    assert ids_rafale(spark, *[tx(i, 45 + i * 5) for i in range(6)]) == ["t5"]


def test_chaque_transaction_a_partir_de_la_sixieme(spark):
    assert ids_rafale(spark, *[tx(i, i * 3) for i in range(9)]) == ["t5", "t6", "t7", "t8"]


def test_cartes_independantes(spark):
    assert ids_rafale(spark, *[tx(i, i, carte=f"C{i % 2}") for i in range(10)]) == []


def test_flux_sans_renvoi_de_la_meme_alerte(spark, tmp_path):
    lots = [[tx(i, i * 3) for i in range(4)],
            [tx(i, i * 3) for i in range(4, 8)],   # t5, t6 et t7 dans le même lot
            [tx(8, 24), tx(5, 15)],                # la fenêtre ressort, avec un doublon
            [tx(9, 27)]]
    recus = en_flux(spark, tmp_path, lots)
    assert sorted(a["tx_id"] for _, a in recus) == ["t5", "t6", "t7", "t8", "t9"]
    cle, alerte = min(recus, key=lambda r: r[1]["tx_id"])
    assert (cle, alerte) == ("C0001", {"tx_id": "t5", "carte_id": "C0001", "regle": "rafale",
                                       "score": 0.5, "ts": "2026-12-24T10:00:15.000Z"})


def test_un_ts_futur_ne_fait_pas_avancer_le_watermark(spark, tmp_path):
    # Spark applique le watermark d'un lot aux retards du lot d'après : il faut un lot entre les deux
    lots = [[tx(i, i * 3) for i in range(5)] + [tx("futur", 3600)], [tx(90, 12, carte="C0002")], [tx(5, 15)]]
    for d in ("avec", "sans"):
        (tmp_path / d).mkdir()
    assert [a["tx_id"] for _, a in en_flux(spark, tmp_path / "avec", lots)] == ["t5"]

    def sans_filtre(m):  # témoin : sans le filtre, le paiement suivant est perdu
        from pyspark.sql import functions as F
        return m.select(F.from_json("valeur", regles.SCHEMA).alias("tx")).select("tx.*")
    assert en_flux(spark, tmp_path / "sans", lots, sans_filtre) == []


def test_watermark_ne_depasse_jamais_l_heure_reelle(spark, tmp_path):
    """Même avec les ts les plus en avance possible, dont un juste au-delà de la tolérance.

    Tous les messages sont reçus à la même heure : le watermark doit rester derrière elle,
    et la rafale faite à cette heure doit être détectée.
    """
    recu = 60  # secondes après T0, voir messages()
    limite = recu + regles.AVANCE_MAX_S
    lots = [[tx("avance", limite, carte="C0002"), tx("rejete", limite + 1, carte="C0002")],
            [tx("autre", recu, carte="C0003")],
            [tx(i, recu + i * 0.1) for i in range(6)]]
    watermarks = []
    recus = en_flux(spark, tmp_path, lots, watermarks=watermarks)
    heure_reelle = T0 + timedelta(seconds=recu)
    # il a bien avancé jusqu'à sa borne (tolérance - délai), sans dépasser l'heure réelle
    assert max(watermarks) == heure_reelle + timedelta(seconds=regles.AVANCE_MAX_S - regles.WATERMARK_S)
    assert max(watermarks) < heure_reelle
    assert [a["tx_id"] for _, a in recus] == ["t5"]


# --- Montant et cache des moyennes

def test_montant_juste_sous_et_juste_au_dessus(spark):
    moyennes = spark.createDataFrame([("C0001", Decimal("100"))], "carte_id STRING, moyenne DECIMAL(16,6)")
    valeurs = [tx(1, 0, 999.99), tx(2, 0, 1000.00), tx(3, 0, 1000.01), tx(4, 0, 3000)]
    alertes = regles.montant(regles.valider(messages(spark, valeurs)), moyennes).collect()
    assert {l.tx_id: l.score for l in alertes} == {"t3": 0.5, "t4": 0.833}


def test_moyennes_rechargees_seulement_si_la_table_change(spark):
    def ecrire(valeur):
        moyenne_carte.ecrire(spark, moyenne_carte.calculer(spark.createDataFrame(
            [("A", Decimal(valeur))], "carte_id STRING, montant DECIMAL(12,2)")), date(2026, 12, 24))

    ecrire(100)
    m = Moyennes()
    premiere = m.lire(spark)
    assert premiere.first().moyenne == 100
    ecrire(200)
    assert m.lire(spark) is premiere  # moins d'une minute : pas de vérification
    m.prochaine_verification = 0
    deuxieme = m.lire(spark)
    assert deuxieme is not premiere and deuxieme.first().moyenne == 200
    m.prochaine_verification = 0
    assert m.lire(spark) is deuxieme  # vérifiée, inchangée : pas de rechargement


# --- Envoi

def test_echec_kafka_arrete_le_lot(spark):
    class EnPanne(FauxProducteur):
        def flush(self, _):
            return 1

    emetteur = Emetteur(EnPanne())
    lignes = regles.rafale(regles.valider(messages(spark, [tx(i, i) for i in range(6)]))).collect()
    with pytest.raises(RuntimeError):
        emetteur.envoyer(lignes)
    assert not emetteur.connues  # le rejeu du lot la renverra
