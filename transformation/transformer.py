"""Consumer de transformation : topic contrôlé -> validés (normalisés, sans doublon).

    albion.market.prices.checked  --(normaliser, dédoublonner)-->
        albion.market.prices.validated   enregistrements à plat, aux formats uniformes, sans doublon
        albion.market.prices.dlq         message impossible à transformer (ne devrait jamais arriver)

Les messages lus ont déjà passé le contrat (validation/validator.py) : seule la forme de sortie change.

Idempotent : l'empreinte du contenu de chaque enregistrement publié est mémorisée dans
data/state/transformer.sqlite (et la position des rares messages envoyés en DLQ). Un doublon
(même contenu, par exemple après une republication du même fichier avec --force) n'est donc
jamais écrit deux fois.

    python transformation/transformer.py               # traite les nouveaux messages
    python transformation/transformer.py --replay      # relit tout le topic contrôlé depuis le début
"""
import argparse
import json
import logging
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "kafka" / "scripts"))
import config  # noqa: E402  (bootstrap, noms des topics)
import transform  # noqa: E402
from create_topics import create_topics  # noqa: E402
from pipeline_common import SeenStore, json_logger, kafka_headers  # noqa: E402

GROUP_ID = os.getenv("KAFKA_TRANSFORMER_GROUP", "albion-market-transformer")
STATE_DB = PROJECT_ROOT / "data" / "state" / "transformer.sqlite"
FORWARDED_HEADERS = ("message_id", "run_id", "dataset_sha", "source", "source_position")

_log = json_logger("transformer")


def run(replay: bool = False, idle_timeout: float = 10.0) -> dict:
    create_topics(names=(config.TOPIC_VALIDATED, config.TOPIC_DLQ), verbose=False)
    store = SeenStore(STATE_DB)
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS, "enable.idempotence": True,
                         "acks": "all", "linger.ms": 20, "compression.type": "lz4"})

    def on_assign(c, partitions):
        if replay:
            for p in partitions:
                p.offset = OFFSET_BEGINNING
        c.assign(partitions)

    consumer.subscribe([config.TOPIC_CHECKED], on_assign=on_assign)

    stats = Counter()
    latest_observation = None  # date d'observation la plus récente (fraîcheur des données)
    delivery_errors = []
    started = time.monotonic()
    last_message_at = time.monotonic()

    def on_delivery(err, _msg):
        if err is not None:
            delivery_errors.append(str(err))

    try:
        while True:
            batch = consumer.consume(num_messages=500, timeout=1.0)
            if not batch:
                if time.monotonic() - last_message_at > idle_timeout:
                    break
                continue
            last_message_at = time.monotonic()
            pending = []  # empreintes à mémoriser une fois le lot livré
            batch_seen = set()

            for msg in batch:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        _log(logging.ERROR, "erreur kafka", error=str(msg.error()))
                    continue
                stats["read"] += 1
                headers = kafka_headers(msg)
                position = f"{msg.topic()}:{msg.partition()}:{msg.offset()}"

                # 1. Normaliser. Un échec ici veut dire que le contrat laisse passer un cas imprévu :
                #    le message part en DLQ au lieu de bloquer le topic.
                try:
                    message = json.loads(msg.value())
                    record = transform.normalize(message)
                except (ValueError, TypeError, KeyError, AttributeError) as exc:
                    if store.has("pos:" + position) or ("pos:" + position) in batch_seen:
                        continue  # déjà envoyé en DLQ lors d'un passage précédent (rejeu)
                    stats["failed"] += 1
                    error = f"transformation impossible : {type(exc).__name__}: {exc}"
                    dlq_record = {
                        "original_message": msg.value().decode("utf-8", "replace"),
                        "rejection_reason": error,
                        "errors": [error],
                        "rejection_stage": "transformation",
                        "rejection_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "source_topic": msg.topic(),
                        "source_partition": msg.partition(),
                        "source_offset": msg.offset(),
                        "source_key": msg.key().decode("utf-8", "replace") if msg.key() else None,
                        "validator_version": headers.get("validator_version"),
                        "correlation_id": headers.get("message_id"),
                        "run_id": headers.get("run_id"),
                    }
                    producer.produce(config.TOPIC_DLQ, key=msg.key(),
                                     value=json.dumps(dlq_record, ensure_ascii=False).encode(),
                                     headers=list(msg.headers() or []) + [("error_stage", b"transformation")],
                                     on_delivery=on_delivery)
                    _log(logging.WARNING, "transformation échouée", error=error,
                         correlation_id=headers.get("message_id"), position=position)
                    pending.append(("pos:" + position, "dlq"))
                    batch_seen.add("pos:" + position)
                    continue

                # 2. Dédoublonner sur l'empreinte du contenu normalisé
                fp = transform.fingerprint(record)
                if store.has("fp:" + fp) or ("fp:" + fp) in batch_seen:
                    stats["duplicates"] += 1
                    continue

                # 3. Nouveau contenu -> topic validated
                record["fingerprint"] = fp
                record["validated_at"] = headers.get("validated_at")
                record["transformed_at"] = datetime.now(timezone.utc).isoformat()
                out_headers = [(k, headers[k].encode()) for k in FORWARDED_HEADERS if headers.get(k)]
                producer.produce(config.TOPIC_VALIDATED, key=transform.business_key(record).encode(),
                                 value=json.dumps(record, ensure_ascii=False).encode(),
                                 headers=out_headers, on_delivery=on_delivery)
                stats["transformed"] += 1
                dates = [record[f"{f}_date"] for f in transform.PRICE_FIELDS if record[f"{f}_date"]]
                if dates:
                    latest_observation = max([latest_observation] + dates) if latest_observation else max(dates)
                pending.append(("fp:" + fp, "valid"))
                batch_seen.add("fp:" + fp)

            # Ordre : 1) livrer les sorties, 2) mémoriser, 3) commiter l'offset
            producer.flush(60)
            if delivery_errors:
                raise RuntimeError(f"{len(delivery_errors)} envoi(s) en échec : {delivery_errors[0]}")
            store.add_all(pending)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()
        store.close()

    summary = {
        "read": stats["read"], "transformed": stats["transformed"], "duplicates": stats["duplicates"],
        "failed": stats["failed"],
        "latest_observation": latest_observation,
        "duration_s": round(time.monotonic() - started, 1),
        "replay": replay,
    }
    _log(logging.INFO, "transformation terminée", **summary)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--replay", action="store_true", help="relire le topic contrôlé depuis le début")
    parser.add_argument("--idle-timeout", type=float, default=10.0)
    args = parser.parse_args()
    run(replay=args.replay, idle_timeout=args.idle_timeout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
