"""Producer Kafka : publie dans le topic des prix les messages produits par le connecteur.

Format attendu d'un message (celui de connectors/albion_connector.py) :
    {"source": "...", "extract_date": "...", "data": {"item_id": ..., "city": ..., "quality": ..., ...}}

Utilisation :
    python kafka/scripts/producer.py --source connector          # vraies données, si le dataset a changé
    python kafka/scripts/producer.py --source connector --force  # republier même sans changement
    python kafka/scripts/producer.py --source data/input/data/market_prices.parquet --dataset-sha <sha>
                                    # fichier déjà téléchargé par `albion_connector.py` (tâche ingest du DAG)
    python kafka/scripts/producer.py --source data/input/sample_market_prices.jsonl   # jeu d'exemple
"""
import argparse
import json
import sys
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional

from confluent_kafka import Producer

import config

PROJECT_ROOT = Path(__file__).resolve().parents[2]
KEY_FIELDS = ("item_id", "city", "quality")


def build_key(message: dict) -> str:
    """Clé métier : un même objet, dans une même ville, à une même qualité.

    Les champs sont lus dans l'enveloppe `data` du connecteur.
    """
    data = message.get("data")
    if not isinstance(data, dict):
        raise ValueError("champ 'data' absent ou invalide")
    missing = [f for f in KEY_FIELDS if data.get(f) in (None, "")]
    if missing:
        raise ValueError(f"champs de clé manquants : {missing}")
    return "|".join(str(data[f]) for f in KEY_FIELDS)


def _json_default(value):
    """Sérialise les types non JSON du Parquet (timestamps) au format ISO 8601."""
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def make_producer(bootstrap_servers: str = config.BOOTSTRAP_SERVERS) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            # Idempotence : un message renvoyé après un échec réseau n'est pas écrit deux fois
            # (implique acks=all et un ordre conservé par partition)
            "enable.idempotence": True,
            "acks": "all",
            "retries": 10,
            "retry.backoff.ms": 500,
            "delivery.timeout.ms": 120000,
            "linger.ms": 20,
            "compression.type": "lz4",
        }
    )


def publish(
    records: Iterable[dict],
    run_id: Optional[str] = None,
    topic: str = config.TOPIC_PRICES,
    producer: Optional[Producer] = None,
) -> dict:
    """Publie les enregistrements et renvoie des statistiques de livraison."""
    producer = producer or make_producer()
    run_id = run_id or str(uuid.uuid4())
    stats = {"run_id": run_id, "sent": 0, "delivered": 0, "failed": 0, "skipped": 0}
    per_partition: Counter = Counter()
    errors = []

    def on_delivery(err, msg):
        if err is not None:
            stats["failed"] += 1
            errors.append(str(err))
        else:
            stats["delivered"] += 1
            per_partition[msg.partition()] += 1

    for message in records:
        try:
            key = build_key(message)
        except ValueError as exc:
            # Sans clé, on ne peut pas partitionner correctement : le message est écarté
            stats["skipped"] += 1
            errors.append(f"message ignoré ({exc}) : {message}")
            continue

        headers = [
            ("message_id", str(uuid.uuid4())),  # identifiant de corrélation du message
            ("run_id", run_id),  # identifiant du lot (ex : run Airflow)
            ("produced_at", datetime.now(timezone.utc).isoformat()),
            ("source", str(message.get("source", "unknown"))),
        ]
        if message.get("dataset_sha"):
            headers.append(("dataset_sha", str(message["dataset_sha"])))  # version du dataset publiée
        while True:
            try:
                producer.produce(
                    topic,
                    key=key.encode("utf-8"),
                    value=json.dumps(message, ensure_ascii=False, default=_json_default).encode("utf-8"),
                    headers=headers,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                # File d'attente locale pleine : on laisse partir des messages puis on réessaie
                producer.poll(1)
        stats["sent"] += 1
        producer.poll(0)

    remaining = producer.flush(60)
    if remaining:
        stats["failed"] += remaining
        errors.append(f"{remaining} message(s) non livrés après flush")

    stats["per_partition"] = dict(sorted(per_partition.items()))
    stats["errors"] = errors[:20]
    return stats


def read_jsonl(path: str) -> Iterable[dict]:
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                yield json.loads(line)


def _load_connector():
    sys.path.insert(0, str(PROJECT_ROOT / "connectors"))
    import albion_connector  # import tardif : dépendances propres au connecteur

    return albion_connector


def read_connector(revision: Optional[str] = None) -> Iterable[dict]:
    """Messages extraits par le connecteur Hugging Face (étape 2)."""
    return _load_connector().extract_data(revision)


def publish_from_connector(run_id: Optional[str] = None, force: bool = False) -> dict:
    """Extraction incrémentale : ne publie que si le dataset a changé depuis la dernière ingestion.

    Le sha n'est enregistré qu'après la livraison de TOUS les messages : si la publication
    échoue, la version n'est pas marquée comme ingérée et sera retentée au prochain lancement.
    """
    connector = _load_connector()
    sha, is_new = connector.check_new_version()
    if not is_new and not force:
        return {"run_id": run_id, "dataset_sha": sha, "status": "unchanged", "sent": 0, "delivered": 0,
                "failed": 0, "skipped": 0}

    return _publish_version(connector, connector.extract_data(sha), sha, run_id)


def publish_from_parquet(path: str, dataset_sha: Optional[str] = None, run_id: Optional[str] = None) -> dict:
    """Publie un fichier Parquet déjà téléchargé par le connecteur (tâche `ingest` du DAG).

    Avec dataset_sha, la version est marquée comme ingérée une fois TOUS les messages livrés.
    """
    connector = _load_connector()
    records = connector.read_parquet(path, dataset_sha)
    if dataset_sha is None:
        stats = publish(records, run_id=run_id)
        stats["status"] = "published" if stats["failed"] == 0 else "failed"
        return stats
    return _publish_version(connector, records, dataset_sha, run_id)


def _publish_version(connector, records: Iterable[dict], sha: str, run_id: Optional[str]) -> dict:
    stats = publish(records, run_id=run_id)
    stats["dataset_sha"] = sha
    if stats["failed"] == 0:
        connector.save_last_sha(sha, run_id=stats["run_id"], rows=stats["delivered"])
        stats["status"] = "ingested"
    else:
        stats["status"] = "failed"  # sha non enregistré : la version sera republiée au prochain lancement
    return stats


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", required=True,
                        help="'connector' pour le connecteur Hugging Face, ou chemin d'un fichier "
                             ".parquet (déjà téléchargé) ou JSON Lines")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--force", action="store_true",
                        help="avec --source connector : republier même si le dataset n'a pas changé")
    parser.add_argument("--dataset-sha", default=None,
                        help="avec un fichier .parquet : version publiée, enregistrée comme ingérée après livraison")
    args = parser.parse_args()

    if args.source == "connector":
        stats = publish_from_connector(run_id=args.run_id, force=args.force)
    elif args.source.endswith(".parquet"):
        stats = publish_from_parquet(args.source, dataset_sha=args.dataset_sha, run_id=args.run_id)
    else:
        stats = publish(read_jsonl(args.source), run_id=args.run_id)
    print(json.dumps(stats, ensure_ascii=False, indent=2))
    return 0 if stats["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
