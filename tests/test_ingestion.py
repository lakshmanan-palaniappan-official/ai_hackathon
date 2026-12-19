"""Unit tests for Utility360 Bronze ingestion helpers and idempotency."""

import hashlib
import json


def get_batch_number(batch_id: str) -> int:
    prefix, num = batch_id.split("_")
    if prefix != "BATCH":
        raise ValueError(f"Invalid batch ID: {batch_id}")
    val = int(num)
    if val < 1:
        raise ValueError(f"Invalid batch number: {val}")
    return val


def compute_record_hash(record: dict) -> str:
    canonical = json.dumps(record, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def test_batch_number_parsing():
    assert get_batch_number("BATCH_001") == 1
    assert get_batch_number("BATCH_008") == 8
    assert get_batch_number("BATCH_010") == 10


def test_record_hash_is_deterministic_across_key_order():
    r1 = {"customer_id": "ERP001", "meter_id": "MTR1001", "status": "ACTIVE"}
    r2 = {"status": "ACTIVE", "customer_id": "ERP001", "meter_id": "MTR1001"}
    assert compute_record_hash(r1) == compute_record_hash(r2)


def test_record_hash_changes_on_payload_mutation():
    r1 = {"customer_id": "ERP001", "meter_id": "MTR1001", "status": "ACTIVE"}
    r2 = {"customer_id": "ERP001", "meter_id": "MTR1001", "status": "UNKNOWN"}
    assert compute_record_hash(r1) != compute_record_hash(r2)


def test_manifest_idempotency_decision():
    def decide(already_landed: int, expected: int) -> str:
        if already_landed == 0:
            return "INGEST"
        if already_landed == expected:
            return "SKIPPED"
        return "COUNT_MISMATCH"

    assert decide(0, 5) == "INGEST"
    assert decide(5, 5) == "SKIPPED"
    assert decide(4, 5) == "COUNT_MISMATCH"
