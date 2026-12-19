# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — Synthetic Volume Scale-Up
# MAGIC
# MAGIC Adds one immutable, idempotent batch with 10,000 synthetic ERP customers
# MAGIC (CSV) and 10,000 matching Operations events (JSONL). Together with the
# MAGIC existing 86 Bronze source rows, this produces 20,086 source rows while
# MAGIC retaining the original BATCH_008 injected fault and its evidence.
# MAGIC
# MAGIC All data is deterministic and synthetic. Existing files are never
# MAGIC overwritten. The manifest is written last so Bronze ingestion can safely
# MAGIC discover a batch only after both source files are complete.

# COMMAND ----------

import csv
import io
import json
from datetime import datetime, timedelta, timezone

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"
BATCH_ID = "BATCH_011"
RECORDS_PER_SOURCE = 10_000
BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data"
ERP_DIR = f"{BASE_PATH}/erp/{BATCH_ID}"
OPS_DIR = f"{BASE_PATH}/operations/{BATCH_ID}"
ERP_FILE = f"{ERP_DIR}/customers.csv"
OPS_FILE = f"{OPS_DIR}/events.json"
MANIFEST_FILE = f"{BASE_PATH}/manifests/{BATCH_ID}.json"
BASE_TIMESTAMP = datetime(2026, 12, 11, tzinfo=timezone.utc)
NAMES = [
    "ABC Utilities", "Green Energy", "City Power", "North Grid",
    "River Utilities", "Sunrise Power", "Coastal Energy",
    "Metro Electricity", "Eastern Grid", "Western Energy",
]

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
dbutils.fs.mkdirs(f"{BASE_PATH}/manifests")

# COMMAND ----------

def path_exists(path):
    parent, name = path.rsplit("/", 1)
    try:
        return any(item.name.rstrip("/") == name for item in dbutils.fs.ls(parent))
    except Exception:
        return False


required = [ERP_FILE, OPS_FILE, MANIFEST_FILE]
present = [path_exists(path) for path in required]
if any(present):
    if all(present):
        manifest = json.loads(dbutils.fs.head(MANIFEST_FILE))
        if (
            manifest.get("batch_id") != BATCH_ID
            or manifest["sources"]["ERP"]["record_count"] != RECORDS_PER_SOURCE
            or manifest["sources"]["OPERATIONS"]["record_count"] != RECORDS_PER_SOURCE
        ):
            raise ValueError("Existing BATCH_011 manifest does not match the expected immutable scale batch.")
        print("BATCH_011 already exists with the expected record counts; no source data was changed.")
    else:
        raise RuntimeError(f"BATCH_011 is incomplete; no existing data was changed. Existing paths: {[p for p, ok in zip(required, present) if ok]}")
else:
    erp_records = []
    ops_records = []
    for offset in range(RECORDS_PER_SOURCE):
        customer_number = 100_001 + offset
        customer_id = f"ERP{customer_number:06d}"
        customer_name = f"{NAMES[offset % len(NAMES)]} {customer_number:06d}"
        meter_id = f"MTR{1_000_000 + customer_number}"
        address = f"{(customer_number % 999) + 1} Utility Way, Sector {(offset % 120) + 1:03d}"
        service_type = "RESIDENTIAL" if offset % 2 == 0 else "COMMERCIAL"
        updated_at = (BASE_TIMESTAMP + timedelta(seconds=offset)).isoformat()

        erp_records.append({
            "source_record_id": f"ERP-{customer_id}-V001",
            "customer_id": customer_id,
            "customer_name": customer_name,
            "meter_id": meter_id,
            "address": address,
            "status": "ACTIVE",
            "record_version": 1,
            "source_updated_at": updated_at,
            "service_type": service_type,
        })
        ops_records.append({
            "event_id": f"OPS-EVT-B011-{customer_id}-V001",
            "source_record_id": f"OPS-EVT-B011-{customer_id}-V001",
            "account_name": customer_name,
            "meter_number": meter_id,
            "location": address,
            "event_type": "METER_REGISTERED",
            "event_timestamp": updated_at,
            "service_type": service_type,
        })

    erp_csv = io.StringIO()
    writer = csv.DictWriter(erp_csv, fieldnames=list(erp_records[0]))
    writer.writeheader()
    writer.writerows(erp_records)
    ops_jsonl = "\n".join(json.dumps(row, separators=(",", ":")) for row in ops_records)

    dbutils.fs.mkdirs(ERP_DIR)
    dbutils.fs.mkdirs(OPS_DIR)
    dbutils.fs.put(ERP_FILE, erp_csv.getvalue(), overwrite=False)
    dbutils.fs.put(OPS_FILE, ops_jsonl, overwrite=False)

    manifest = {
        "batch_id": BATCH_ID,
        "batch_number": 11,
        "scenario": "SCALE_NORMAL",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "sources": {
            "ERP": {"format": "CSV", "file": ERP_FILE, "record_count": len(erp_records), "unique_record_count": len(erp_records), "schema_version": "2.0"},
            "OPERATIONS": {"format": "JSON", "file": OPS_FILE, "record_count": len(ops_records), "unique_record_count": len(ops_records), "schema_version": "2.0"},
        },
    }
    dbutils.fs.put(MANIFEST_FILE, json.dumps(manifest, indent=2), overwrite=False)
    print(f"Created immutable BATCH_011: {len(erp_records):,} ERP CSV + {len(ops_records):,} Operations JSONL = {len(erp_records) + len(ops_records):,} new synthetic source rows.")

# COMMAND ----------

# Read back the files and check the manifest contract before Bronze ingestion.
erp_count = spark.read.option("header", True).csv(ERP_FILE).count()
ops_count = spark.read.json(OPS_FILE).count()
assert erp_count == RECORDS_PER_SOURCE, f"ERP scale batch expected {RECORDS_PER_SOURCE:,}, found {erp_count:,}"
assert ops_count == RECORDS_PER_SOURCE, f"Operations scale batch expected {RECORDS_PER_SOURCE:,}, found {ops_count:,}"
print(f"BATCH_011 source verification passed: {erp_count + ops_count + 86:,} total rows including the original 86-row demonstration feed.")
