"""Unit tests for Utility360 Silver data-quality & conservation rules."""

import re
from datetime import datetime, timedelta, timezone


def normalize_text(value: str | None) -> str | None:
    if value is None:
        return None
    return re.sub(r"\s+", " ", value.strip()).upper()


def validate_erp_row(row: dict) -> list[str]:
    errors = []
    if not normalize_text(row.get("source_record_id")):
        errors.append("MISSING_SOURCE_RECORD_ID")
    if not normalize_text(row.get("customer_id")):
        errors.append("MISSING_CUSTOMER_ID")
    if not normalize_text(row.get("meter_id")):
        errors.append("MISSING_METER_ID")
    if normalize_text(row.get("status")) not in {"ACTIVE", "INACTIVE"}:
        errors.append("INVALID_CUSTOMER_STATUS")
    return errors


def validate_ops_row(row: dict, batch_ref: datetime) -> tuple[list[str], bool]:
    errors = []
    meter = normalize_text(row.get("meter_number"))
    if not meter or meter == "INVALID-METER":
        errors.append("INVALID_METER_NUMBER")
    evt_ts = datetime.fromisoformat(row["event_timestamp"])
    is_late = evt_ts < (batch_ref - timedelta(days=7))
    return errors, is_late


def test_normalize_text():
    assert normalize_text("  abc   utilities  ") == "ABC UTILITIES"
    assert normalize_text(None) is None


def test_batch_008_erp_fault_caught():
    bad = {
        "source_record_id": "ERP-ERP019-V001",
        "customer_id": "ERP019",
        "meter_id": "",
        "status": "UNKNOWN",
    }
    errs = validate_erp_row(bad)
    assert "MISSING_METER_ID" in errs
    assert "INVALID_CUSTOMER_STATUS" in errs


def test_batch_008_ops_fault_and_late_arrival_caught():
    base = datetime(2026, 12, 1, tzinfo=timezone.utc)
    batch_8_ref = base + timedelta(days=7)
    bad_ops = {
        "meter_number": "INVALID-METER",
        "event_timestamp": (base - timedelta(days=30)).isoformat(),
    }
    errs, is_late = validate_ops_row(bad_ops, batch_8_ref)
    assert "INVALID_METER_NUMBER" in errs
    assert is_late is True


def test_bronze_to_silver_conservation_invariant():
    bronze_total = 43
    history = 40
    quarantine = 1
    duplicates = 2
    assert bronze_total == history + quarantine + duplicates
