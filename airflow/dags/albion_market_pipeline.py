"""
### Pipeline quotidien Albion Online

`ingest` ➜ `publish_kafka` ➜ `validate` ➜ `transform`

| Tâche | Script | Rôle |
|---|---|---|
| `ingest` | `connectors/albion_connector.py` | Télécharge le Parquet depuis Hugging Face, seulement si le `sha` a changé |
| `publish_kafka` | `kafka/scripts/create_topics.py` puis `kafka/scripts/producer.py --source <parquet>` | Crée les topics s'ils n'existent pas, puis publie le fichier téléchargé dans le topic brut |
| `validate` | `validation/validator.py --fail-on-alert` | Contrôle le contrat : topic brut ➜ `.checked` (valides, inchangés) / `.dlq` |
| `transform` | `transformation/transformer.py` | Normalise et dédoublonne : `.checked` ➜ `.validated` |

* `ingest` ne touche pas à Kafka : il transmet à `publish_kafka` (par XCom) le `sha` et le chemin du fichier.
* Le `sha` n'est enregistré qu'après la livraison de tous les messages : si `publish_kafka` échoue,
  la version sera téléchargée et publiée à nouveau à la prochaine exécution.
* Le `run_id` Airflow est transmis au producer : il se retrouve dans les headers Kafka,
  puis dans la DLQ et les logs du validateur.
* `validate` et `transform` tournent même quand rien n'a été publié : ils traitent alors les éventuels
  messages restés en attente dans leur topic d'entrée (après un échec précédent, par exemple).
* Un taux de rejet supérieur au seuil (code de sortie 2) fait échouer `validate` **sans relance** :
  une relance ne retrouverait aucun nouveau message et masquerait l'alerte.
* Une alerte de `validate` arrête l'exécution avant `transform` : rien n'est transformé tant que l'alerte
  n'est pas comprise. Les messages valides attendent dans `.checked` et seront transformés à la reprise.
* Relancer une tâche ou une exécution ne crée pas de doublon (`sha`, positions mémorisées par le validateur,
  empreintes mémorisées par le transformateur).
* Paramètre `force` (« Trigger DAG w/ config ») : télécharge et republie le dataset même si son `sha` n'a pas changé.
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
    """Bilan JSON affiché en fin de script par le connecteur et le producer (dernier objet commençant par « { » en colonne 0)."""
    starts = [i for i, line in enumerate(lines) if line == "{"]
    if not starts:
        return None
    try:
        return json.loads("\n".join(lines[starts[-1]:]))
    except json.JSONDecodeError:
        return None


def _summary_log(lines: list[str], event: str) -> dict | None:
    """Bilan d'un consumer (validateur, transformateur) : sa ligne de log JSON `event`."""
    for line in reversed(lines):
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict) and entry.get("event") == event:
            return entry
    return None


def ingest(params: dict) -> dict:
    args = ["--force"] if params.get("force") else []  # télécharge même si le sha n'a pas changé
    lines = run_script("connectors/albion_connector.py", *args)
    result = _last_json_block(lines)
    if not result or result.get("status") not in ("downloaded", "unchanged"):
        raise AirflowException(f"bilan du connecteur illisible : {result}")
    log.info("ingestion : statut=%s, sha=%s, lignes=%s",
             result["status"], result.get("dataset_sha"), result.get("rows"))
    return result  # lu par publish_kafka, et visible dans l'onglet XCom de la tâche


def publish_kafka(run_id: str, ti) -> dict | None:
    run_script("kafka/scripts/create_topics.py")  # sans effet si les topics existent déjà

    ingested = ti.xcom_pull(task_ids="ingest")
    if not ingested:
        raise AirflowException("aucun bilan reçu de la tâche ingest")
    if ingested["status"] != "downloaded":
        log.info("dataset inchangé (sha=%s) : rien à publier", ingested.get("dataset_sha"))
        return {"status": "unchanged", "dataset_sha": ingested.get("dataset_sha"), "delivered": 0}

    lines = run_script("kafka/scripts/producer.py", "--source", ingested["file"],
                       "--dataset-sha", ingested["dataset_sha"], "--run-id", run_id)
    stats = _last_json_block(lines)
    if stats:
        log.info("publication : statut=%s, sha=%s, livrés=%s",
                 stats.get("status"), stats.get("dataset_sha"), stats.get("delivered"))
    return stats  # bilan visible dans l'onglet XCom de la tâche


def validate() -> dict | None:
    lines = run_script("validation/validator.py", "--fail-on-alert", fatal_codes=(VALIDATOR_ALERT_EXIT_CODE,))
    return _summary_log(lines, "validation terminée")


def transform() -> dict | None:
    lines = run_script("transformation/transformer.py")
    return _summary_log(lines, "transformation terminée")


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
    description="Hugging Face ➜ Kafka ➜ validation / DLQ ➜ transformation, une fois par jour",
    doc_md=__doc__,
    schedule="@daily",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,  # pas de rattrapage des jours passés : la source est un snapshot, pas un historique
    max_active_runs=1,  # deux exécutions simultanées se disputeraient l'état (sha, fichiers SQLite)
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    params={"force": Param(False, type="boolean",
                           description="Télécharger et republier le dataset même si son sha n'a pas changé")},
    tags=["albion", "kafka", "ingestion"],
) as dag:
    t_ingest = PythonOperator(task_id="ingest", python_callable=ingest)
    t_publish_kafka = PythonOperator(task_id="publish_kafka", python_callable=publish_kafka)
    t_validate = PythonOperator(task_id="validate", python_callable=validate)
    t_transform = PythonOperator(task_id="transform", python_callable=transform)

    t_ingest >> t_publish_kafka >> t_validate >> t_transform
