# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — Synthetic Source Simulator
# MAGIC
# MAGIC **Catalog:** `lakshmanan_palaniappan`  
# MAGIC **Schema:** `mdm`  
# MAGIC **Volume:** `raw_data`
# MAGIC
# MAGIC This notebook generates synthetic ERP customer CSV and Operations event JSON batches, including full load, incremental updates, schema evolution, replayed records, and one deliberately faulty batch.
# MAGIC
# MAGIC **Safety:** Existing source batches are never overwritten or deleted by this notebook. Review the batch configuration before running Cell 10.

# COMMAND ----------

import csv
import io
import json
import random

from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data"

ERP_PATH = f"{BASE_PATH}/erp"
OPS_PATH = f"{BASE_PATH}/operations"
MANIFEST_PATH = f"{BASE_PATH}/manifests"

# Fixed timestamp makes synthetic source data reproducible.
BASE_TIMESTAMP = datetime(2026, 12, 1, tzinfo=timezone.utc)

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"DESCRIBE VOLUME `{SCHEMA}`.`raw_data`").show(truncate=False)

for path in [ERP_PATH, OPS_PATH, MANIFEST_PATH]:
    dbutils.fs.mkdirs(path)

print("Utility360 source environment initialized.")
print("Catalog:", CATALOG)
print("Schema:", SCHEMA)
print("Base path:", BASE_PATH)

# COMMAND ----------

# Keep this False to preserve all existing generated source batches.
RESET_EXISTING_SIMULATOR_DATA = False

if RESET_EXISTING_SIMULATOR_DATA:
    raise RuntimeError(
        "Reset is disabled in this notebook to protect existing source batches. "
        "Do not enable it unless you explicitly intend to delete simulator data."
    )
else:
    print("Existing simulator data will be preserved.")

# COMMAND ----------

SOURCE_CONFIG = {
    "ERP": {
        "format": "csv",
        "path": ERP_PATH,
        "entity": "customer",
        "primary_key": "source_record_id",
        "business_key": "customer_id"
    },
    "OPERATIONS": {
        "format": "json",
        "path": OPS_PATH,
        "entity": "meter_event",
        "primary_key": "event_id",
        "business_key": "meter_number"
    }
}

print(json.dumps(SOURCE_CONFIG, indent=2))

# COMMAND ----------

CUSTOMER_NAMES = [
    "ABC Utilities",
    "Green Energy Ltd",
    "City Power",
    "North Grid",
    "River Utilities",
    "Sunrise Power",
    "Coastal Energy",
    "Metro Electricity",
    "Eastern Grid",
    "Western Energy"
]

SERVICE_TYPES = ["RESIDENTIAL", "COMMERCIAL"]


def get_batch_number(batch_id):
    """Convert BATCH_001 into integer 1."""
    try:
        prefix, number = batch_id.split("_")
        if prefix != "BATCH":
            raise ValueError()
        batch_number = int(number)
        if batch_number < 1:
            raise ValueError()
        return batch_number
    except (ValueError, AttributeError):
        raise ValueError(f"Invalid batch ID: {batch_id}")


def get_batch_id(batch_number):
    """Convert integer 1 into BATCH_001."""
    if not isinstance(batch_number, int) or batch_number < 1:
        raise ValueError("Batch number must be a positive integer.")
    return f"BATCH_{batch_number:03d}"


def get_new_customer_numbers(batch_number):
    """Return customers newly introduced in the current batch."""
    if batch_number == 1:
        return list(range(1, 6))
    first_new_number = 6 + 2 * (batch_number - 2)
    return [first_new_number, first_new_number + 1]


def get_existing_customer_numbers(batch_number):
    """Return customers available before the current batch."""
    if batch_number == 1:
        return []
    highest_existing_number = 5 + 2 * (batch_number - 2)
    return list(range(1, highest_existing_number + 1))


def get_update_target(batch_number):
    """Select one existing customer deterministically for an update."""
    eligible_customers = get_existing_customer_numbers(batch_number)
    if not eligible_customers:
        raise ValueError(
            f"No existing customers available for batch {batch_number}."
        )
    rng = random.Random(10000 + batch_number)
    return rng.choice(eligible_customers)


def get_replay_target(batch_number, updated_customer_number):
    """Select an existing customer other than the updated customer."""
    eligible_customers = [
        number
        for number in get_existing_customer_numbers(batch_number)
        if number != updated_customer_number
    ]
    if not eligible_customers:
        raise ValueError(
            f"No replay customer available for batch {batch_number}."
        )
    rng = random.Random(20000 + batch_number)
    return rng.choice(eligible_customers)


def get_customer_version(customer_number, batch_number):
    """Return the version number for this customer's current update."""
    previous_updates = 0
    for previous_batch in range(2, batch_number):
        if get_update_target(previous_batch) == customer_number:
            previous_updates += 1
    return 2 + previous_updates


def batch_timestamp(batch_number):
    """Return a deterministic timestamp for the batch."""
    return BASE_TIMESTAMP + timedelta(days=batch_number - 1)


print("Common generation utilities initialized.")

# COMMAND ----------

def make_customer(customer_number, version=1):
    """Create a synthetic customer entity."""
    customer_name = CUSTOMER_NAMES[
        (customer_number - 1) % len(CUSTOMER_NAMES)
    ]
    address = f"{customer_number * 10} Main Road"

    if version > 1:
        customer_name = f"{customer_name} Updated V{version}"
        address = f"{customer_number * 10} Updated Main Road"

    return {
        "customer_id": f"ERP{customer_number:03d}",
        "customer_name": customer_name,
        "meter_id": f"MTR{1000 + customer_number}",
        "address": address,
        "status": "ACTIVE",
        "service_type": SERVICE_TYPES[
            (customer_number - 1) % len(SERVICE_TYPES)
        ],
        "record_version": version
    }


def make_erp_record(customer, batch_number, updated_at):
    """Create one ERP source record."""
    version = customer["record_version"]

    record = {
        "source_record_id": (
            f"ERP-{customer['customer_id']}-V{version:03d}"
        ),
        "customer_id": customer["customer_id"],
        "customer_name": customer["customer_name"],
        "meter_id": customer["meter_id"],
        "address": customer["address"],
        "status": customer["status"],
        "record_version": version,
        "source_updated_at": updated_at.isoformat()
    }

    # Schema evolution: service_type is introduced in BATCH_002.
    if batch_number >= 2:
        record["service_type"] = customer["service_type"]

    return record


print("ERP record-generation functions initialized.")

# COMMAND ----------

def generate_erp_records(batch_id, scenario="NORMAL"):
    """
    BATCH_001: five initial customer records.
    BATCH_002 onwards: two new customers, one update, one replay.
    MIXED_FAULT: one invalid customer and one extra duplicate delivery.
    """
    batch_number = get_batch_number(batch_id)
    records = []

    # Initial full load.
    if batch_number == 1:
        for customer_number in get_new_customer_numbers(batch_number):
            customer = make_customer(customer_number)
            records.append(
                make_erp_record(customer, batch_number, BASE_TIMESTAMP)
            )
        return records

    # Two new customers.
    new_customer_numbers = get_new_customer_numbers(batch_number)
    new_customers = []

    for customer_number in new_customer_numbers:
        customer = make_customer(customer_number)
        new_customers.append(customer)
        records.append(
            make_erp_record(
                customer, batch_number, batch_timestamp(batch_number)
            )
        )

    # One updated existing customer.
    updated_number = get_update_target(batch_number)
    updated_version = get_customer_version(updated_number, batch_number)
    updated_customer = make_customer(updated_number, version=updated_version)

    records.append(
        make_erp_record(
            updated_customer, batch_number, batch_timestamp(batch_number)
        )
    )

    # Replay the original version of another existing customer.
    replay_number = get_replay_target(batch_number, updated_number)
    replay_customer = make_customer(replay_number, version=1)

    records.append(
        make_erp_record(replay_customer, batch_number, BASE_TIMESTAMP)
    )

    # Controlled fault injection.
    if scenario == "MIXED_FAULT":
        invalid_customer_id = new_customers[1]["customer_id"]

        for record in records:
            if record["customer_id"] == invalid_customer_id:
                record["meter_id"] = ""
                record["status"] = "UNKNOWN"

        # Add a second delivery of the first new record.
        records.append(records[0].copy())

    return records


print("ERP full and incremental source generator initialized.")

# COMMAND ----------

def make_operations_record(
    customer,
    event_id,
    event_type,
    event_timestamp,
    batch_number
):
    """Create one Operations source event."""
    account_name = customer["customer_name"]

    # Introduce realistic source-system naming variations.
    if customer["customer_id"] == "ERP001":
        account_name = "ABC Utility Services"
    elif customer["customer_id"] == "ERP003":
        account_name = "CityPower Limited"

    record = {
        "event_id": event_id,
        "source_record_id": event_id,
        "account_name": account_name,
        "meter_number": customer["meter_id"],
        "location": customer["address"],
        "event_type": event_type,
        "event_timestamp": event_timestamp.isoformat()
    }

    # Schema evolution: service_type is introduced in BATCH_002.
    if batch_number >= 2:
        record["service_type"] = customer["service_type"]

    return record


def generate_operations_records(batch_id, scenario="NORMAL"):
    """
    BATCH_001: initial registration events.
    BATCH_002 onwards: two new events, one update, one replay.
    MIXED_FAULT: invalid meter, late event, and extra duplicate delivery.
    """
    batch_number = get_batch_number(batch_id)
    records = []

    # Initial full load.
    if batch_number == 1:
        for customer_number in get_new_customer_numbers(batch_number):
            customer = make_customer(customer_number)
            event_id = f"OPS-EVT-{customer['customer_id']}-V001"

            records.append(
                make_operations_record(
                    customer=customer,
                    event_id=event_id,
                    event_type="METER_REGISTERED",
                    event_timestamp=BASE_TIMESTAMP,
                    batch_number=batch_number
                )
            )
        return records

    # Events for two new customers.
    new_customer_numbers = get_new_customer_numbers(batch_number)
    new_customers = []

    for customer_number in new_customer_numbers:
        customer = make_customer(customer_number)
        new_customers.append(customer)

        event_id = (
            f"OPS-EVT-B{batch_number:03d}-"
            f"{customer['customer_id']}-V001"
        )

        records.append(
            make_operations_record(
                customer=customer,
                event_id=event_id,
                event_type="METER_REGISTERED",
                event_timestamp=batch_timestamp(batch_number),
                batch_number=batch_number
            )
        )

    # Event for one updated existing customer.
    updated_number = get_update_target(batch_number)
    updated_version = get_customer_version(updated_number, batch_number)
    updated_customer = make_customer(updated_number, version=updated_version)

    update_event_id = (
        f"OPS-EVT-B{batch_number:03d}-"
        f"{updated_customer['customer_id']}-"
        f"V{updated_version:03d}"
    )

    records.append(
        make_operations_record(
            customer=updated_customer,
            event_id=update_event_id,
            event_type="CUSTOMER_UPDATED",
            event_timestamp=batch_timestamp(batch_number),
            batch_number=batch_number
        )
    )

    # Replay an original Operations event.
    replay_number = get_replay_target(batch_number, updated_number)
    replay_customer = make_customer(replay_number, version=1)
    replay_event_id = f"OPS-EVT-{replay_customer['customer_id']}-V001"

    records.append(
        make_operations_record(
            customer=replay_customer,
            event_id=replay_event_id,
            event_type="METER_REGISTERED",
            event_timestamp=BASE_TIMESTAMP,
            batch_number=batch_number
        )
    )

    # Controlled fault injection.
    if scenario == "MIXED_FAULT":
        invalid_meter_id = new_customers[1]["meter_id"]

        for record in records:
            if record["meter_number"] == invalid_meter_id:
                record["meter_number"] = "INVALID-METER"
                record["event_timestamp"] = (
                    BASE_TIMESTAMP - timedelta(days=30)
                ).isoformat()

        # Add a second delivery of the first new event.
        records.append(records[0].copy())

    return records


print("Operations full and incremental source generator initialized.")

# COMMAND ----------

def write_csv_file(records, path):
    """Write records to CSV without overwriting an existing file."""
    if not records:
        raise ValueError("Cannot write an empty CSV file.")

    output = io.StringIO()
    fieldnames = list(dict.fromkeys(
        key for record in records for key in record.keys()
    ))

    writer = csv.DictWriter(
        output,
        fieldnames=fieldnames,
        extrasaction="raise"
    )
    writer.writeheader()
    writer.writerows(records)

    dbutils.fs.put(path, output.getvalue(), overwrite=False)


def write_json_file(records, path):
    """Write JSON Lines: one JSON record per line."""
    if not records:
        raise ValueError("Cannot write an empty JSON file.")

    content = "\n".join(
        json.dumps(record, default=str) for record in records
    )
    dbutils.fs.put(path, content, overwrite=False)


def path_exists(path):
    """Check whether an exact file or directory exists."""
    parent, name = path.rsplit("/", 1)

    try:
        return any(
            item.name.rstrip("/") == name
            for item in dbutils.fs.ls(parent)
        )
    except Exception:
        return False


print("File-writing and path utilities initialized.")

# COMMAND ----------

def generate_source_batch(batch_id, scenario="NORMAL"):
    """
    Generate one ERP CSV, one Operations JSON file, and one manifest.
    Existing batch files are never overwritten.
    """
    allowed_scenarios = ["NORMAL", "MIXED_FAULT"]
    if scenario not in allowed_scenarios:
        raise ValueError(f"Unsupported scenario: {scenario}")

    batch_number = get_batch_number(batch_id)

    erp_batch_path = f"{ERP_PATH}/{batch_id}"
    ops_batch_path = f"{OPS_PATH}/{batch_id}"
    manifest_path = f"{MANIFEST_PATH}/{batch_id}.json"

    erp_file = f"{erp_batch_path}/customers.csv"
    ops_file = f"{ops_batch_path}/events.json"

    # Refuse to overwrite any existing part of this batch.
    existing_paths = [
        erp_batch_path, ops_batch_path, manifest_path
    ]
    existing = [path for path in existing_paths if path_exists(path)]

    if existing:
        raise ValueError(
            f"{batch_id} already has existing data: {existing}. "
            "Existing data has been preserved."
        )

    # Enforce sequential batch generation.
    for previous_batch in range(1, batch_number):
        previous_id = get_batch_id(previous_batch)

        required_previous_paths = [
            f"{ERP_PATH}/{previous_id}/customers.csv",
            f"{OPS_PATH}/{previous_id}/events.json",
            f"{MANIFEST_PATH}/{previous_id}.json"
        ]

        missing = [
            path for path in required_previous_paths
            if not path_exists(path)
        ]

        if missing:
            raise ValueError(
                f"Previous batch {previous_id} is incomplete. "
                f"Missing: {missing}"
            )

    erp_records = generate_erp_records(batch_id, scenario)
    ops_records = generate_operations_records(batch_id, scenario)

    dbutils.fs.mkdirs(erp_batch_path)
    dbutils.fs.mkdirs(ops_batch_path)

    write_csv_file(erp_records, erp_file)
    write_json_file(ops_records, ops_file)

    schema_version = "1.0" if batch_number == 1 else "2.0"

    manifest = {
        "batch_id": batch_id,
        "batch_number": batch_number,
        "scenario": scenario,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "sources": {
            "ERP": {
                "format": "CSV",
                "file": erp_file,
                "record_count": len(erp_records),
                "unique_record_count": len({
                    record["source_record_id"] for record in erp_records
                }),
                "schema_version": schema_version
            },
            "OPERATIONS": {
                "format": "JSON",
                "file": ops_file,
                "record_count": len(ops_records),
                "unique_record_count": len({
                    record["event_id"] for record in ops_records
                }),
                "schema_version": schema_version
            }
        }
    }

    # Write manifest last, so it represents a completed batch.
    dbutils.fs.put(
        manifest_path,
        json.dumps(manifest, indent=2),
        overwrite=False
    )

    print(f"Successfully generated {batch_id}")
    print(json.dumps(manifest, indent=2))
    return manifest


print("Batch generation function initialized.")

# COMMAND ----------

# Configure the number of batches and the intended fault batch.
LAST_BATCH_TO_GENERATE = 10
FAULT_BATCH_NUMBER = 8

if not 2 <= FAULT_BATCH_NUMBER <= LAST_BATCH_TO_GENERATE:
    raise ValueError(
        "FAULT_BATCH_NUMBER must be between 2 and LAST_BATCH_TO_GENERATE."
    )


def get_batch_file_status(batch_number):
    """Return the existence status of all required files for a batch."""
    batch_id = get_batch_id(batch_number)

    paths = {
        "erp": f"{ERP_PATH}/{batch_id}/customers.csv",
        "operations": f"{OPS_PATH}/{batch_id}/events.json",
        "manifest": f"{MANIFEST_PATH}/{batch_id}.json"
    }

    return {name: path_exists(path) for name, path in paths.items()}


# Find the first missing batch; detect partial batches and sequence gaps.
existing_batch_numbers = []
first_missing_batch = None

for batch_number in range(1, LAST_BATCH_TO_GENERATE + 1):
    status = get_batch_file_status(batch_number)
    existing_parts = sum(status.values())

    if existing_parts == 3:
        existing_batch_numbers.append(batch_number)
    elif existing_parts == 0:
        first_missing_batch = batch_number
        break
    else:
        raise RuntimeError(
            f"{get_batch_id(batch_number)} is incomplete. "
            f"File status: {status}. Existing data was not changed. "
            "Inspect this batch before continuing."
        )

if first_missing_batch is not None:
    for batch_number in range(
        first_missing_batch + 1,
        LAST_BATCH_TO_GENERATE + 1
    ):
        status = get_batch_file_status(batch_number)
        if any(status.values()):
            raise RuntimeError(
                f"Found {get_batch_id(batch_number)} after a missing batch. "
                "This creates a sequence gap. Existing data was preserved."
            )

print("Existing complete batches:", existing_batch_numbers)
print("First missing batch:", first_missing_batch)

if first_missing_batch is None:
    print("All configured batches already exist. Nothing to generate.")
else:
    for batch_number in range(
        first_missing_batch, LAST_BATCH_TO_GENERATE + 1
    ):
        batch_id = get_batch_id(batch_number)
        scenario = (
            "MIXED_FAULT"
            if batch_number == FAULT_BATCH_NUMBER
            else "NORMAL"
        )
        generate_source_batch(batch_id=batch_id, scenario=scenario)

print("Batch generation process completed.")

# COMMAND ----------

print("ERP batches")
display(dbutils.fs.ls(ERP_PATH))

print("Operations batches")
display(dbutils.fs.ls(OPS_PATH))

print("Batch manifests")
display(dbutils.fs.ls(MANIFEST_PATH))

# COMMAND ----------

# Change this value to inspect another batch.
INSPECT_BATCH = "BATCH_004"

get_batch_number(INSPECT_BATCH)

erp_file = f"{ERP_PATH}/{INSPECT_BATCH}/customers.csv"
ops_file = f"{OPS_PATH}/{INSPECT_BATCH}/events.json"

if not path_exists(erp_file):
    raise FileNotFoundError(f"ERP file not found: {erp_file}")
if not path_exists(ops_file):
    raise FileNotFoundError(f"Operations file not found: {ops_file}")

erp_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(erp_file)
)

ops_df = spark.read.json(ops_file)

print("ERP source records")
erp_df.printSchema()
display(erp_df)

print("Operations source records")
ops_df.printSchema()
display(ops_df)

# COMMAND ----------

TEST_BATCH_NUMBER = 4

new_numbers = get_new_customer_numbers(TEST_BATCH_NUMBER)
existing_numbers = get_existing_customer_numbers(TEST_BATCH_NUMBER)
updated_number = get_update_target(TEST_BATCH_NUMBER)
replay_number = get_replay_target(TEST_BATCH_NUMBER, updated_number)
updated_version = get_customer_version(updated_number, TEST_BATCH_NUMBER)

print("Test batch:", get_batch_id(TEST_BATCH_NUMBER))
print("New customer numbers:", new_numbers)
print("Eligible existing customers:", existing_numbers)
print("Selected customer for update:", updated_number)
print("Selected replay customer:", replay_number)
print("Updated customer version:", updated_version)

assert len(new_numbers) == 2
assert updated_number in existing_numbers
assert replay_number in existing_numbers
assert updated_number != replay_number
assert updated_version >= 2
assert not set(new_numbers).intersection(existing_numbers)

print("Customer selection and versioning checks passed.")

# COMMAND ----------

# Always validate the configured fault batch from Cell 10.
FAULT_BATCH = get_batch_id(FAULT_BATCH_NUMBER)

manifest_path = f"{MANIFEST_PATH}/{FAULT_BATCH}.json"
erp_file = f"{ERP_PATH}/{FAULT_BATCH}/customers.csv"
ops_file = f"{OPS_PATH}/{FAULT_BATCH}/events.json"

for required_path in [manifest_path, erp_file, ops_file]:
    if not path_exists(required_path):
        raise FileNotFoundError(
            f"Required fault-test file not found: {required_path}"
        )

manifest = json.loads(dbutils.fs.head(manifest_path))
actual_scenario = manifest.get("scenario")

print("Configured fault batch:", FAULT_BATCH)
print("Actual manifest scenario:", actual_scenario)

if actual_scenario != "MIXED_FAULT":
    raise ValueError(
        f"{FAULT_BATCH} was generated as {actual_scenario}, not MIXED_FAULT. "
        "Existing data has been preserved. Select a new unused batch number "
        "for fault injection, or validate a batch whose manifest is MIXED_FAULT."
    )

fault_erp_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(erp_file)
)
fault_ops_df = spark.read.json(ops_file)

# Empty CSV fields may be read as NULL, so check NULL and blank strings.
invalid_erp_df = fault_erp_df.filter(
    (
        F.col("meter_id").isNull()
        | (F.trim(F.col("meter_id")) == "")
    )
    & (F.col("status") == "UNKNOWN")
)
invalid_erp_count = invalid_erp_df.count()

invalid_ops_df = fault_ops_df.filter(
    F.col("meter_number") == "INVALID-METER"
)
invalid_ops_count = invalid_ops_df.count()

erp_total_count = fault_erp_df.count()
erp_unique_count = (
    fault_erp_df.select("source_record_id").distinct().count()
)
duplicate_erp_count = erp_total_count - erp_unique_count

ops_total_count = fault_ops_df.count()
ops_unique_count = (
    fault_ops_df.select("event_id").distinct().count()
)
duplicate_ops_count = ops_total_count - ops_unique_count

late_arrival_cutoff = (
    BASE_TIMESTAMP - timedelta(days=7)
).isoformat()

late_arrival_count = fault_ops_df.filter(
    F.col("event_timestamp") < F.lit(late_arrival_cutoff)
).count()

print("Fault batch:", FAULT_BATCH)
print("Scenario:", actual_scenario)
print("Invalid ERP records:", invalid_erp_count)
print("Invalid Operations records:", invalid_ops_count)
print("Duplicate ERP deliveries within batch:", duplicate_erp_count)
print("Duplicate Operations deliveries within batch:", duplicate_ops_count)
print("Late-arriving Operations records:", late_arrival_count)

print("Invalid ERP record details")
display(invalid_erp_df)

print("Invalid Operations record details")
display(invalid_ops_df)

assert invalid_erp_count == 1, (
    f"Expected 1 invalid ERP record, found {invalid_erp_count}"
)
assert invalid_ops_count == 1, (
    f"Expected 1 invalid Operations record, found {invalid_ops_count}"
)
assert duplicate_erp_count == 1, (
    f"Expected 1 duplicate ERP delivery, found {duplicate_erp_count}"
)
assert duplicate_ops_count == 1, (
    f"Expected 1 duplicate Operations delivery, found {duplicate_ops_count}"
)
assert late_arrival_count >= 1, (
    "Expected at least 1 late-arriving Operations event."
)

print("All fault-injection checks passed.")

# COMMAND ----------

erp_batch_001_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(f"{ERP_PATH}/BATCH_001/customers.csv")
)

erp_batch_002_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(f"{ERP_PATH}/BATCH_002/customers.csv")
)

ops_batch_001_df = spark.read.json(
    f"{OPS_PATH}/BATCH_001/events.json"
)
ops_batch_002_df = spark.read.json(
    f"{OPS_PATH}/BATCH_002/events.json"
)

assert "service_type" not in erp_batch_001_df.columns
assert "service_type" in erp_batch_002_df.columns
assert "service_type" not in ops_batch_001_df.columns
assert "service_type" in ops_batch_002_df.columns

print("ERP BATCH_001 schema:")
erp_batch_001_df.printSchema()

print("ERP BATCH_002 schema:")
erp_batch_002_df.printSchema()

print("Operations BATCH_001 schema:")
ops_batch_001_df.printSchema()

print("Operations BATCH_002 schema:")
ops_batch_002_df.printSchema()

print("Source schema evolution verified.")

# COMMAND ----------

batch_summary = []

for batch_number in range(1, LAST_BATCH_TO_GENERATE + 1):
    batch_id = get_batch_id(batch_number)

    erp_file = f"{ERP_PATH}/{batch_id}/customers.csv"
    ops_file = f"{OPS_PATH}/{batch_id}/events.json"
    manifest_path = f"{MANIFEST_PATH}/{batch_id}.json"

    required_paths = [erp_file, ops_file, manifest_path]
    missing_paths = [
        path for path in required_paths if not path_exists(path)
    ]

    if missing_paths:
        raise FileNotFoundError(
            f"{batch_id} is incomplete. Missing: {missing_paths}"
        )

    erp_batch = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(erp_file)
    )
    ops_batch = spark.read.json(ops_file)
    batch_manifest = json.loads(dbutils.fs.head(manifest_path))
    scenario = batch_manifest["scenario"]

    erp_count = erp_batch.count()
    erp_unique_count = (
        erp_batch.select("source_record_id").distinct().count()
    )

    ops_count = ops_batch.count()
    ops_unique_count = (
        ops_batch.select("event_id").distinct().count()
    )

    batch_summary.append((
        batch_id,
        scenario,
        erp_count,
        erp_unique_count,
        erp_count - erp_unique_count,
        ops_count,
        ops_unique_count,
        ops_count - ops_unique_count
    ))

summary_df = spark.createDataFrame(
    batch_summary,
    [
        "batch_id",
        "scenario",
        "erp_record_count",
        "erp_unique_record_count",
        "erp_duplicate_deliveries",
        "operations_record_count",
        "operations_unique_event_count",
        "operations_duplicate_deliveries"
    ]
)

display(summary_df.orderBy("batch_id"))
print("Source batch summary generated successfully.")