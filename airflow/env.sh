# Réglages d'Airflow, communs à son lancement et à ses tests. À charger avec « source ».
RACINE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$RACINE/.venv-airflow/bin:$PATH"
export AIRFLOW_HOME="${AIRFLOW_HOME_ESSAI:-$RACINE/.airflow}"   # base SQLite, journaux, mot de passe : ignoré par git
export AIRFLOW__CORE__DAGS_FOLDER="$RACINE/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1                     # par défaut 0.0.0.0, donc tout le réseau
export AIRFLOW__API__BASE_URL=http://127.0.0.1:8080
# Mémoire : le DAG n'a jamais deux tâches en même temps
export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__API__WORKERS=1
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
umask 077   # le mot de passe généré n'est lisible que par nous
