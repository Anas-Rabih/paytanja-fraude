#!/usr/bin/env bash
# Lance Airflow sur 127.0.0.1:8080. Ctrl+C arrête tout.
#
# Pas « airflow standalone » : il ouvre un serveur de journaux sur toutes les interfaces
# (port 8793), et lance un triggerer qui ne sert pas ici.
set -euo pipefail
source "$(dirname "$0")/env.sh"

airflow db migrate >/dev/null
trap 'trap - EXIT; kill $(jobs -p) 2>/dev/null || true; wait || true' EXIT
trap 'exit 0' INT TERM
airflow scheduler --skip-serve-logs &
airflow dag-processor &
airflow api-server &
echo "Airflow : http://127.0.0.1:8080, utilisateur admin"
echo "Mot de passe : $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated"
wait -n   # si un composant tombe, on arrête les autres
echo "Un composant d'Airflow s'est arrêté : voir les messages ci-dessus." >&2
exit 1
