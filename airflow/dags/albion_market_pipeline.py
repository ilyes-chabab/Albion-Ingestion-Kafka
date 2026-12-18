"""
### Pipeline quotidien Albion Online

`create_topics` ➜ `ingest` ➜ `validate`

| Tâche | Script | Rôle |
|---|---|---|
| `create_topics` | `kafka/scripts/create_topics.py` | Crée les topics s'ils n'existent pas (sans effet sinon) |
| `ingest` | `kafka/scripts/producer.py --source connector` | Connecteur Hugging Face ➜ topic brut, seulement si le `sha` a changé |
| `validate` | `validation/validator.py --fail-on-alert` | Topic brut ➜ `.validated` / `.dlq` |

* Le `run_id` Airflow est transmis au producer : il se retrouve dans les headers Kafka,
  puis dans la DLQ et les logs du validateur.
* `validate` tourne même quand rien n'a été publié : il traite alors les éventuels messages
  restés en attente dans le topic brut (après un échec précédent, par exemple).
* Un taux de rejet supérieur au seuil (code de sortie 2) fait échouer `validate` **sans relance** :
  une relance ne retrouverait aucun nouveau message et masquerait l'alerte.
* Relancer une tâche ou une exécution ne crée pas de doublon (`sha` + empreintes du validateur).
* Paramètre `force` (« Trigger DAG w/ config ») : republie le dataset même si son `sha` n'a pas changé.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

PROJECT_DIR = Path(os.getenv("ALBION_PROJECT_DIR", "/opt/project"))
VALIDATOR_ALERT_EXIT_CODE = 2

log = logging.getLogger(__name__)


def run_script(script: str, *args: str, fatal_codes: tuple[int, ...] = ()) -> list[str]:
    """Lance un script du projet, recopie sa sortie dans les logs Airflow et contrôle son code de sortie.

    Code 0 : succès. Code dans fatal_codes : échec définitif (pas de relance).
    Autre code : échec, relancé selon `retries`.
    """
    cmd = [sys.executable, str(PROJECT_DIR / script), *args]
    log.info("commande : %s", " ".join(cmd))
    proc = subprocess.Popen(cmd, cwd=PROJECT_DIR, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    lines: list[str] = []
    try:
        for line in proc.stdout:
            line = line.rstrip("\n")
            lines.append(line)
            log.info("%s", line)
        code = proc.wait()
    finally:
        if proc.poll() is None:  # tâche interrompue (timeout, arrêt manuel) : ne pas laisser le script tourner
            proc.terminate()
            proc.wait(timeout=30)

    if code in fatal_codes:
        raise AirflowFailException(f"{script} : code de sortie {code} (échec définitif, pas de relance)")
    if code != 0:
        raise AirflowException(f"{script} : code de sortie {code}")
    return lines


def _last_json_block(lines: list[str]) -> dict | None:
    """Bilan JSON affiché en fin de script par le producer (dernier objet commençant par « { » en colonne 0)."""
    starts = [i for i, line in enumerate(lines) if line == "{"]
    if not starts:
        return None
    try:
        return json.loads("\n".join(lines[starts[-1]:]))
    except json.JSONDecodeError:
        return None


def _validator_summary(lines: list[str]) -> dict | None:
    """Bilan du validateur : sa ligne de log JSON « validation terminée »."""
    for line in reversed(lines):
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict) and entry.get("event") == "validation terminée":
            return entry
    return None


def create_topics() -> None:
    run_script("kafka/scripts/create_topics.py")


def ingest(run_id: str, params: dict) -> dict | None:
    args = ["--source", "connector", "--run-id", run_id]
    if params.get("force"):
        args.append("--force")  # republie même si le sha n'a pas changé (le validateur absorbe les doublons)
    lines = run_script("kafka/scripts/producer.py", *args)
    stats = _last_json_block(lines)
    if stats:
        log.info("ingestion : statut=%s, sha=%s, livrés=%s",
                 stats.get("status"), stats.get("dataset_sha"), stats.get("delivered"))
    return stats  # bilan visible dans l'onglet XCom de la tâche


def validate() -> dict | None:
    lines = run_script("validation/validator.py", "--fail-on-alert", fatal_codes=(VALIDATOR_ALERT_EXIT_CODE,))
    return _validator_summary(lines)


default_args = {
    "owner": "albion",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,  # 2 min, puis 4, puis 8
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="albion_market_pipeline",
    description="Hugging Face ➜ Kafka ➜ validation / DLQ, une fois par jour",
    doc_md=__doc__,
    schedule="@daily",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,  # pas de rattrapage des jours passés : la source est un snapshot, pas un historique
    max_active_runs=1,  # deux exécutions simultanées se disputeraient l'état (sha, validator.sqlite)
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    params={"force": Param(False, type="boolean",
                           description="Republier le dataset même si son sha n'a pas changé")},
    tags=["albion", "kafka", "ingestion"],
) as dag:
    t_create_topics = PythonOperator(task_id="create_topics", python_callable=create_topics)
    t_ingest = PythonOperator(task_id="ingest", python_callable=ingest)
    t_validate = PythonOperator(task_id="validate", python_callable=validate)

    t_create_topics >> t_ingest >> t_validate
