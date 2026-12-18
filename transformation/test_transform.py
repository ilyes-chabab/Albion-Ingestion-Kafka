"""Tests de la transformation (sans Kafka) :  python transformation/test_transform.py"""
import copy

import transform

# Message tel qu'il arrive dans albion.market.prices.checked (déjà validé, non transformé)
VALID = {
    "source": "HF_albion_online_market_prices",
    "dataset_sha": "7bec455e16acef0b4646d33a0ef646a53759ebc5",
    "extract_date": "2026-11-27T10:19:38.287640+00:00",
    "data": {
        "item_id": "T3_MAIN_ARCANESTAFF", "city": "Black Market", "quality": 2,
        "sell_price_min": 0.0, "sell_price_min_date": None,
        "sell_price_max": 0.0, "sell_price_max_date": None,
        "buy_price_min": 708.0, "buy_price_min_date": "2026-11-04T06:45:00",
        "buy_price_max": 3658.0, "buy_price_max_date": "2026-11-04T06:45:00",
    },
}


def test_normalize():
    record = transform.normalize(VALID)
    assert record["sell_price_min"] is None and record["sell_price_min_date"] is None, "prix à 0 -> null"
    assert record["buy_price_min"] == 708 and isinstance(record["buy_price_min"], int), "708.0 -> 708"
    assert record["buy_price_min_date"] == "2026-11-04T06:45:00Z", "date en UTC avec suffixe Z"
    assert "data" not in record and record["city"] == "Black Market", "enveloppe mise à plat"
    assert transform.business_key(record) == "T3_MAIN_ARCANESTAFF|Black Market|2"


def test_fingerprint_ignores_extraction_metadata():
    a = transform.normalize(VALID)
    other = copy.deepcopy(VALID)
    other["extract_date"], other["dataset_sha"] = "2026-12-01T00:00:00+00:00", "0" * 40
    b = transform.normalize(other)
    assert transform.fingerprint(a) == transform.fingerprint(b), "même contenu -> même empreinte"
    changed = copy.deepcopy(VALID)
    changed["data"]["buy_price_max"] = 3659.0
    c = transform.normalize(changed)
    assert transform.fingerprint(a) != transform.fingerprint(c), "contenu différent -> empreinte différente"


if __name__ == "__main__":
    for test in (test_normalize, test_fingerprint_ignores_extraction_metadata):
        test()
        print(f"OK {test.__name__}")
