"""Transformation d'un message valide : normalisation, clé métier et empreinte.

Fonctions pures (sans Kafka), donc testables seules : voir transformation/test_transform.py.
Elles ne reçoivent que des messages déjà validés (topic albion.market.prices.checked) :
la forme des données est garantie par le contrat (validation/rules.py).
"""
import hashlib
import json
from datetime import datetime
from typing import Optional

KEY_FIELDS = ("item_id", "city", "quality")
PRICE_FIELDS = ("sell_price_min", "sell_price_max", "buy_price_min", "buy_price_max")


def _to_utc_iso(value: Optional[str]) -> Optional[str]:
    """'2026-11-04T06:45:00' -> '2026-11-04T06:45:00Z' (l'API Albion donne des heures UTC)."""
    if value is None:
        return None
    return datetime.fromisoformat(value[:19]).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize(message: dict) -> dict:
    """Message valide -> enregistrement à plat, aux formats uniformes.

    - prix à 0 (aucun ordre) -> null : un prix nul n'est pas un objet gratuit ;
    - prix décimaux -> entiers (la monnaie du jeu n'a pas de centimes) ;
    - dates -> ISO 8601 UTC avec suffixe Z.
    """
    data = message["data"]
    record = {
        "item_id": data["item_id"].strip(),
        "city": data["city"].strip(),
        "quality": int(data["quality"]),
    }
    for field in PRICE_FIELDS:
        price = data[field]
        record[field] = int(price) if price > 0 else None
        record[f"{field}_date"] = _to_utc_iso(data[f"{field}_date"]) if price > 0 else None
    record["dataset_sha"] = message.get("dataset_sha")
    record["extract_date"] = message["extract_date"]
    return record


def business_key(record: dict) -> str:
    return "|".join(str(record[f]) for f in KEY_FIELDS)


def fingerprint(record: dict) -> str:
    """Empreinte du contenu métier : deux observations identiques ont la même empreinte.

    Les métadonnées d'extraction (sha, date d'extraction) sont exclues : republier le même
    fichier donne donc les mêmes empreintes, et les doublons sont détectés.
    """
    content = {k: v for k, v in record.items() if k not in ("dataset_sha", "extract_date")}
    canonical = json.dumps(content, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
