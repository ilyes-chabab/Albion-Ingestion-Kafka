"""Outils partagés par les consumers du pipeline (validateur, transformateur).

- logs structurés : une ligne JSON par événement ;
- SeenStore : mémoire SQLite des messages déjà traités, pour que rejouer un topic ne crée aucun doublon.
"""
import json
import logging
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path


class JsonFormatter(logging.Formatter):
    def format(self, record):
        entry = {"ts": datetime.now(timezone.utc).isoformat(), "level": record.levelname,
                 "logger": record.name, "event": record.getMessage()}
        entry.update(getattr(record, "fields", {}))
        return json.dumps(entry, ensure_ascii=False)


def json_logger(name: str):
    """Renvoie une fonction log(level, event, **champs) qui écrit une ligne JSON sur stdout."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)

    def log(level, event, **fields):
        logger.log(level, event, extra={"fields": fields})

    return log


class SeenStore:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path))
        self.db.execute("CREATE TABLE IF NOT EXISTS seen (id TEXT PRIMARY KEY, kind TEXT, seen_at TEXT)")

    def has(self, ident: str) -> bool:
        return self.db.execute("SELECT 1 FROM seen WHERE id = ?", (ident,)).fetchone() is not None

    def add_all(self, items):
        now = datetime.now(timezone.utc).isoformat()
        self.db.executemany("INSERT OR IGNORE INTO seen VALUES (?, ?, ?)", [(i, k, now) for i, k in items])
        self.db.commit()

    def close(self):
        self.db.close()


def kafka_headers(msg) -> dict:
    return {k: (v.decode("utf-8", "replace") if v else None) for k, v in (msg.headers() or [])}
