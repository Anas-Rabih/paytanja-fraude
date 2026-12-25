"""make reset sur des dossiers temporaires, sans toucher à Docker."""
import subprocess
import sys
from types import SimpleNamespace

import pytest

from streaming import reset


@pytest.fixture
def projet(tmp_path, monkeypatch):
    for nom in ("historique", "historique_alertes", "detection_montant", "detection_rafale"):
        (tmp_path / "checkpoints" / nom).mkdir(parents=True)
    (tmp_path / "lakehouse").mkdir()
    for constante, chemin in {"CHECKPOINTS": "checkpoints", "WAREHOUSE": "lakehouse",
                              "VERROU_BRONZE": "b", "VERROU_DETECTION": "d", "VERROU_BATCH": "q"}.items():
        monkeypatch.setattr(reset, constante, tmp_path / chemin)
    commandes = []
    monkeypatch.setattr(reset.subprocess, "run", lambda c, **_: commandes.append(c))
    session = SimpleNamespace(execute=lambda requete, **_: commandes.append(requete),
                              cluster=SimpleNamespace(shutdown=lambda: None))
    monkeypatch.setattr(reset, "ouvrir_cassandra", lambda: session)
    monkeypatch.setattr(reset.cassandra, "identifiant", lambda _: "uuid-1")
    return tmp_path, commandes


def test_efface_tous_les_checkpoints(projet, monkeypatch):
    dossier, commandes = projet
    monkeypatch.setattr("builtins.input", lambda _: "oui")
    reset.main()
    assert not (dossier / "checkpoints").exists() and not (dossier / "lakehouse").exists()
    assert commandes[0][-3:] == ["kafka-1", "kafka-2", "kafka-3"]
    assert commandes[1:] == ["TRUNCATE paytanja.transactions_par_carte"]


def test_cassandra_injoignable_rien_n_est_efface(projet, monkeypatch):
    dossier, commandes = projet
    monkeypatch.setattr("builtins.input", lambda _: "oui")

    def injoignable():
        raise SystemExit("Cassandra ne répond pas")
    monkeypatch.setattr(reset, "ouvrir_cassandra", injoignable)
    with pytest.raises(SystemExit, match="Cassandra"):
        reset.main()
    assert (dossier / "checkpoints" / "historique").exists() and not commandes


@pytest.mark.parametrize("verrou", ["d", "q"])  # détection, traitement quotidien
def test_refuse_sans_confirmation_ou_si_un_programme_tourne(projet, monkeypatch, verrou):
    dossier, commandes = projet
    monkeypatch.setattr("builtins.input", lambda _: "non")
    with pytest.raises(SystemExit):
        reset.main()
    monkeypatch.setattr("builtins.input", lambda _: "oui")
    # un verrou fcntl ne bloque que les autres processus
    autre = subprocess.Popen(
        [sys.executable, "-c", "import fcntl,sys; f=open(sys.argv[1],'a'); fcntl.lockf(f,fcntl.LOCK_EX);"
         "print('pris',flush=True); sys.stdin.read()", str(dossier / verrou)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    autre.stdout.readline()
    with pytest.raises(SystemExit, match="détection"):
        reset.main()
    autre.communicate()
    assert (dossier / "checkpoints" / "detection_rafale").exists() and not commandes
