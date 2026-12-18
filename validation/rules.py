"""Contrat de données : règles de validation d'un message de prix.

Fonctions pures (sans Kafka), donc testables seules : voir validation/test_rules.py.
La normalisation et l'empreinte sont dans transformation/transform.py (tâche transform du DAG).
"""
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

from jsonschema import Draft202012Validator

SCHEMA_PATH = Path(__file__).resolve().parent / "schemas" / "market_price.schema.json"
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
_validator = Draft202012Validator(SCHEMA)
CONTRACT_VERSION = SCHEMA["x-contract-version"]  # écrit dans la DLQ (validator_version)

PRICE_FIELDS = ("sell_price_min", "sell_price_max", "buy_price_min", "buy_price_max")


def schema_errors(message) -> List[str]:
    """Erreurs de structure et de type (JSON Schema), sous la forme 'chemin: message'."""
    errors = []
    for err in sorted(_validator.iter_errors(message), key=lambda e: list(e.absolute_path)):
        path = ".".join(str(p) for p in err.absolute_path) or "(racine)"
        errors.append(f"{path}: {err.message}")
    return errors


def _parse_utc(value: str) -> datetime:
    """Date ISO -> datetime UTC. Sans fuseau, l'heure est considérée comme UTC (cas de l'API Albion)."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def business_errors(data: dict, extract_date: Optional[str] = None) -> List[str]:
    """Règles de cohérence que JSON Schema ne sait pas exprimer simplement."""
    errors = []
    # Dates bien formées mais impossibles (mois 13, 30 février...) : le motif du schéma ne les voit pas
    for name, value in [("extract_date", extract_date)] + [(f"data.{f}_date", data[f"{f}_date"]) for f in PRICE_FIELDS]:
        if value is not None:
            try:
                _parse_utc(value)
            except ValueError:
                errors.append(f"{name}: date impossible {value}")
    if errors:
        return errors
    for field in PRICE_FIELDS:
        price, date = data[field], data[f"{field}_date"]
        if price > 0 and date is None:
            errors.append(f"data.{field}: prix {price:g} sans date")
        if price == 0 and date is not None:
            errors.append(f"data.{field}: date {date} sans prix")
        # Cohérence temporelle : un prix ne peut pas avoir été observé après son extraction
        if extract_date is not None and date is not None and _parse_utc(date) > _parse_utc(extract_date):
            errors.append(f"data.{field}_date: observation {date} postérieure à l'extraction {extract_date}")
    for side in ("sell", "buy"):
        low, high = data[f"{side}_price_min"], data[f"{side}_price_max"]
        if low > 0 and high > 0 and low > high:
            errors.append(f"data.{side}_price_min ({low:g}) > data.{side}_price_max ({high:g})")
    return errors


def validate(message) -> List[str]:
    """Toutes les erreurs du message ; liste vide = message valide."""
    errors = schema_errors(message)
    if errors:  # structure fausse : inutile d'appliquer les règles métier
        return errors
    return business_errors(message["data"], message["extract_date"])
