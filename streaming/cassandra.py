"""Cassandra : les dernières transactions de chaque carte, écrites par la détection."""
import os
from functools import lru_cache

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import ConstantReconnectionPolicy, DCAwareRoundRobinPolicy, TokenAwarePolicy
from pyspark.sql import functions as F

from streaming import regles
from streaming.kafka import a_deja_lu, checkpoint
from streaming.session import CHECKPOINTS

HOTES = os.getenv("CASSANDRA_HOTES", "127.0.0.1").split(",")
COHERENCE = os.getenv("CASSANDRA_COHERENCE", "ONE")  # production : LOCAL_QUORUM
DC = "dc_tanger"

NOM = "detection_cassandra"
TABLE = "paytanja.transactions_par_carte"
SCHEMA = f"{regles.SCHEMA}, commercant_id STRING, ville STRING"  # sans l'étiquette d'évaluation
COLONNES = ("carte_id", "ts", "tx_id", "montant", "commercant_id", "ville")
INSERTION = f"INSERT INTO {TABLE} ({', '.join(COLONNES)}) VALUES ({', '.join('?' * len(COLONNES))})"

TACHES = 2     # tâches Spark qui écrivent : les autres restent libres pour les alertes
EN_VOL = 64    # requêtes en attente de réponse, par tâche

INJOIGNABLE = (NoHostAvailable, DriverException)


# --- Connexion

def connecter():
    """Ouvre une session. Le niveau de cohérence s'applique aux lectures et aux écritures."""
    if COHERENCE not in ConsistencyLevel.name_to_value:
        raise SystemExit(f"CASSANDRA_COHERENCE inconnue : {COHERENCE}.")
    profil = ExecutionProfile(
        # envoyer chaque requête directement à un nœud qui possède la carte
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=DC)),
        consistency_level=ConsistencyLevel.name_to_value[COHERENCE],
        request_timeout=10,
    )
    cluster = Cluster(HOTES, execution_profiles={EXEC_PROFILE_DEFAULT: profil},
                      # par défaut, l'attente double à chaque échec, jusqu'à 10 min
                      reconnection_policy=ConstantReconnectionPolicy(2, None))
    try:
        return cluster.connect()
    except NoHostAvailable:
        cluster.shutdown()
        raise


def connecter_ou_quitter():
    try:
        return connecter()
    except NoHostAvailable:
        raise SystemExit(f"Cassandra ne répond pas ({', '.join(HOTES)}) : lancer make up.")


# --- Table recréée

def identifiant(session):
    """UUID donné par Cassandra à la création de la table : il change si elle est recréée."""
    ligne = session.execute(
        "SELECT id FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s",
        TABLE.split(".")).one()
    return str(ligne.id) if ligne else None


def fichier_identifiant():
    return CHECKPOINTS / f"{NOM}.table_id"


def table_connue(session):
    fichier = fichier_identifiant()
    return fichier.exists() and fichier.read_text() == identifiant(session)


def verifier_table(session):
    """Refuse de reprendre si la table a été recréée alors que le checkpoint existe.

    Le checkpoint dit que les anciens messages sont déjà écrits : ils manqueraient dans la
    table neuve, sans aucune erreur.
    """
    if a_deja_lu(NOM):
        if not table_connue(session):
            raise SystemExit(
                f"Table {TABLE} recréée ou absente alors que son checkpoint existe.\n"
                f"  Kafka intact : make up, puis rm -r {checkpoint(NOM)} (tout Kafka sera relu)\n"
                "  Sinon : make reset, puis make up")
        return
    if (actuel := identifiant(session)) is None:
        raise SystemExit(f"Table {TABLE} absente : lancer make up.")
    CHECKPOINTS.mkdir(exist_ok=True)
    fichier_identifiant().write_text(actuel)


# --- Écriture

def preparer(messages):
    """Mêmes contrôles que les règles. ts en millisecondes, le format interne de Cassandra :

    Spark donnerait à Python une date sans fuseau, à l'heure locale, que le pilote
    prendrait pour de l'UTC.
    """
    return (
        regles.valider(messages, SCHEMA)
        .where("carte_id <> ''")  # clé de partition vide interdite : le lot échouerait sans fin
        .withColumn("ts", F.unix_millis("ts"))
        .select(*COLONNES)
    )


@lru_cache(maxsize=1)
def client():
    """Une session et une requête préparée par processus Python de Spark, réutilisées à chaque lot."""
    session = connecter()
    insertion = session.prepare(INSERTION)
    insertion.is_idempotent = True  # même clé, mêmes valeurs : le pilote peut réessayer
    return session, insertion


def ecrire_partition(lignes):
    session, insertion = client()
    # Première erreur levée : la tâche échoue, donc le lot, qui n'est pas validé
    execute_concurrent_with_args(session, insertion, (tuple(l) for l in lignes),
                                 concurrency=EN_VOL, raise_on_first_error=True)


def ecrire_lot(session):
    """Fonction de lot. Un lot rejoué réécrit les mêmes lignes, sans doublon."""
    def lot_vers_cassandra(lot, _):
        if not table_connue(session):  # recréée pendant que le programme tourne
            raise RuntimeError(f"Table {TABLE} recréée ou absente.")
        lot.coalesce(TACHES).foreachPartition(ecrire_partition)
    return lot_vers_cassandra
