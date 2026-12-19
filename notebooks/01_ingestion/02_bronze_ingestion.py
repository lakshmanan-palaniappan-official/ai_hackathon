# Databricks notebook source
from datetime import datetime, timezone
import json

from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"

BASE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data"
ERP_PATH = f"{BASE_PATH}/erp"
OPS_PATH = f"{BASE_PATH}/operations"
MANIFEST_PATH = f"{BASE_PATH}/manifests"

ERP_TABLE = f"{CATALOG}.{SCHEMA}.bronze_erp_customers"
OPS_TABLE = f"{CATALOG}.{SCHEMA}.bronze_ops_events"
AUDIT_TABLE = f"{CATALOG}.{SCHEMA}.bronze_ingestion_audit"

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

spark.sql(
    f"DESCRIBE VOLUME `{SCHEMA}`.`raw_data`"
).show(truncate=False)

print("Catalog:", CATALOG)
print("Schema:", SCHEMA)
print("ERP table:", ERP_TABLE)
print("Operations table:", OPS_TABLE)
print("Audit table:", AUDIT_TABLE)

# COMMAND ----------

def table_exists(table_name):
    return spark.catalog.tableExists(table_name)


def read_manifest(manifest_path):
    return json.loads(dbutils.fs.head(manifest_path))


def list_manifest_paths():
    """Return manifest file paths in batch-number order."""

    items = dbutils.fs.ls(MANIFEST_PATH)

    paths = [
        item.path
        for item in items
        if item.name.endswith(".json")
        and item.name.startswith("BATCH_")
    ]

    return sorted(paths)


def normalize_source_columns_to_string(df):
    """Keep source values in a consistent string representation in Bronze."""

    for column_name in df.columns:
        df = df.withColumn(
            column_name,
            F.col(column_name).cast("string")
        )

    return df


def add_bronze_metadata(
    df,
    source_system,
    batch_id,
    source_file
):
    """Add lineage metadata and a deterministic hash of source values."""

    source_columns = sorted(df.columns)

    # Hash only source payload columns, excluding Bronze metadata.
    source_payload = F.to_json(
        F.struct(
            *[F.col(c).alias(c) for c in source_columns]
        ),
        options={"ignoreNullFields": "false"}
    )

    return (
        df
        .withColumn("source_system", F.lit(source_system))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("record_hash", F.sha2(source_payload, 256))
    )


def count_batch_rows(table_name, batch_id):

    if not table_exists(table_name):
        return 0

    return (
        spark.table(table_name)
        .filter(F.col("batch_id") == batch_id)
        .count()
    )


print("Bronze helper functions initialized.")

# COMMAND ----------

manifest_paths = list_manifest_paths()

if not manifest_paths:
    raise FileNotFoundError(
        f"No batch manifests found under {MANIFEST_PATH}. "
        "Run the source simulator first."
    )

manifest_records = []

for manifest_path in manifest_paths:

    manifest = read_manifest(manifest_path)

    manifest_records.append({
        "batch_id": manifest["batch_id"],
        "scenario": manifest["scenario"],
        "erp_file": manifest["sources"]["ERP"]["file"],
        "erp_expected_count": manifest["sources"]["ERP"]["record_count"],
        "ops_file": manifest["sources"]["OPERATIONS"]["file"],
        "ops_expected_count": manifest["sources"]["OPERATIONS"]["record_count"],
        "manifest_path": manifest_path
    })


manifest_df = spark.createDataFrame(manifest_records)

display(
    manifest_df.orderBy("batch_id")
)

print("Discovered manifest count:", len(manifest_records))

# COMMAND ----------

audit_schema = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("source_system", T.StringType(), False),
    T.StructField("source_file", T.StringType(), True),
    T.StructField("expected_record_count", T.LongType(), True),
    T.StructField("observed_record_count", T.LongType(), True),
    T.StructField("status", T.StringType(), False),
    T.StructField("message", T.StringType(), True),
    T.StructField("run_timestamp", T.TimestampType(), False)
])


if not table_exists(AUDIT_TABLE):

    empty_audit_df = spark.createDataFrame(
        [],
        audit_schema
    )

    (
        empty_audit_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(AUDIT_TABLE)
    )


print("Audit table is ready:", AUDIT_TABLE)

# COMMAND ----------

def append_audit_record(
    batch_id,
    source_system,
    source_file,
    expected_count,
    observed_count,
    status,
    message
):

    audit_row = [(
        batch_id,
        source_system,
        source_file,
        int(expected_count) if expected_count is not None else None,
        int(observed_count) if observed_count is not None else None,
        status,
        message,
        datetime.now(timezone.utc).replace(tzinfo=None)
    )]

    audit_df = spark.createDataFrame(
        audit_row,
        audit_schema
    )

    (
        audit_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(AUDIT_TABLE)
    )


def ingest_source_batch(
    batch_id,
    source_system,
    source_file,
    expected_count,
    file_format,
    target_table
):
    """Ingest one source file into its corresponding Bronze Delta table."""

    already_landed_count = count_batch_rows(
        target_table,
        batch_id
    )

    # Check whether this batch has already been ingested.
    if already_landed_count > 0:

        if already_landed_count != int(expected_count):

            message = (
                f"Existing Bronze rows for {batch_id}: "
                f"{already_landed_count}; manifest expects {expected_count}. "
                "No append performed."
            )

            append_audit_record(
                batch_id,
                source_system,
                source_file,
                expected_count,
                already_landed_count,
                "COUNT_MISMATCH",
                message
            )

            raise ValueError(message)

        message = (
            f"Skipped: batch already exists in {target_table} "
            f"with {already_landed_count} rows."
        )

        append_audit_record(
            batch_id,
            source_system,
            source_file,
            expected_count,
            already_landed_count,
            "SKIPPED",
            message
        )

        print(f"{source_system} {batch_id}: {message}")

        return "SKIPPED"


    # Read source payload.
    if file_format.lower() == "csv":

        source_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(source_file)
        )

    elif file_format.lower() == "json":

        source_df = spark.read.json(source_file)

    else:

        raise ValueError(
            f"Unsupported source format: {file_format}"
        )


    observed_source_count = source_df.count()

    # Validate source count against manifest.
    if observed_source_count != int(expected_count):

        message = (
            f"Source count mismatch for {batch_id}/{source_system}: "
            f"manifest={expected_count}, file={observed_source_count}."
        )

        append_audit_record(
            batch_id,
            source_system,
            source_file,
            expected_count,
            observed_source_count,
            "SOURCE_COUNT_MISMATCH",
            message
        )

        raise ValueError(message)


    # Preserve source values as strings in Bronze.
    source_df = normalize_source_columns_to_string(
        source_df
    )


    # Add Bronze metadata.
    bronze_df = add_bronze_metadata(
        source_df,
        source_system,
        batch_id,
        source_file
    )


    # Append and allow additive schema evolution.
    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(target_table)
    )


    # Validate the landed count.
    landed_count = count_batch_rows(
        target_table,
        batch_id
    )

    if landed_count != int(expected_count):

        message = (
            f"Bronze count mismatch after write for {batch_id}/{source_system}: "
            f"expected={expected_count}, landed={landed_count}."
        )

        append_audit_record(
            batch_id,
            source_system,
            source_file,
            expected_count,
            landed_count,
            "BRONZE_COUNT_MISMATCH",
            message
        )

        raise ValueError(message)


    message = (
        f"Successfully ingested {landed_count} records into {target_table}."
    )

    append_audit_record(
        batch_id,
        source_system,
        source_file,
        expected_count,
        landed_count,
        "SUCCESS",
        message
    )

    print(f"{source_system} {batch_id}: {message}")

    return "SUCCESS"


print("Bronze ingestion function initialized.")

# COMMAND ----------

ingestion_results = []

for item in sorted(
    manifest_records,
    key=lambda x: x["batch_id"]
):

    batch_id = item["batch_id"]

    # ERP CSV -> Bronze ERP table.
    erp_status = ingest_source_batch(
        batch_id=batch_id,
        source_system="ERP",
        source_file=item["erp_file"],
        expected_count=item["erp_expected_count"],
        file_format="csv",
        target_table=ERP_TABLE
    )

    ingestion_results.append((
        batch_id,
        "ERP",
        erp_status
    ))


    # Operations JSON -> Bronze Operations table.
    ops_status = ingest_source_batch(
        batch_id=batch_id,
        source_system="OPERATIONS",
        source_file=item["ops_file"],
        expected_count=item["ops_expected_count"],
        file_format="json",
        target_table=OPS_TABLE
    )

    ingestion_results.append((
        batch_id,
        "OPERATIONS",
        ops_status
    ))


results_df = spark.createDataFrame(
    ingestion_results,
    [
        "batch_id",
        "source_system",
        "ingestion_status"
    ]
)

display(
    results_df.orderBy("batch_id", "source_system")
)

# COMMAND ----------

erp_bronze_df = spark.table(ERP_TABLE)
ops_bronze_df = spark.table(OPS_TABLE)


print("ERP Bronze schema")
erp_bronze_df.printSchema()

print("Operations Bronze schema")
ops_bronze_df.printSchema()


print("ERP Bronze sample")
display(
    erp_bronze_df.orderBy(
        "batch_id",
        "source_record_id"
    )
)


print("Operations Bronze sample")
display(
    ops_bronze_df.orderBy(
        "batch_id",
        "event_id"
    )
)


# Metadata completeness checks.
required_metadata = [
    "source_system",
    "batch_id",
    "source_file",
    "ingestion_timestamp",
    "record_hash"
]


for table_name, df in [
    (ERP_TABLE, erp_bronze_df),
    (OPS_TABLE, ops_bronze_df)
]:

    missing_metadata_columns = [
        column_name
        for column_name in required_metadata
        if column_name not in df.columns
    ]

    assert not missing_metadata_columns, (
        f"{table_name} missing metadata columns: "
        f"{missing_metadata_columns}"
    )


    null_metadata_count = df.filter(
        F.col("source_system").isNull()
        | F.col("batch_id").isNull()
        | F.col("source_file").isNull()
        | F.col("ingestion_timestamp").isNull()
        | F.col("record_hash").isNull()
    ).count()


    assert null_metadata_count == 0, (
        f"{table_name} has {null_metadata_count} rows "
        "with null metadata."
    )


print("Bronze metadata validation passed.")

# COMMAND ----------

reconciliation_rows = []

for item in sorted(
    manifest_records,
    key=lambda x: x["batch_id"]
):

    batch_id = item["batch_id"]

    erp_landed = count_batch_rows(
        ERP_TABLE,
        batch_id
    )

    ops_landed = count_batch_rows(
        OPS_TABLE,
        batch_id
    )


    reconciliation_rows.append((
        batch_id,
        "ERP",
        int(item["erp_expected_count"]),
        int(erp_landed),
        int(item["erp_expected_count"]) == int(erp_landed)
    ))


    reconciliation_rows.append((
        batch_id,
        "OPERATIONS",
        int(item["ops_expected_count"]),
        int(ops_landed),
        int(item["ops_expected_count"]) == int(ops_landed)
    ))


reconciliation_df = spark.createDataFrame(
    reconciliation_rows,
    [
        "batch_id",
        "source_system",
        "source_expected_count",
        "bronze_landed_count",
        "reconciled"
    ]
)


display(
    reconciliation_df.orderBy(
        "batch_id",
        "source_system"
    )
)


failed_reconciliations = (
    reconciliation_df
    .filter(~F.col("reconciled"))
    .count()
)


assert failed_reconciliations == 0, (
    f"Found {failed_reconciliations} failed Bronze reconciliations."
)


print("All Bronze source-to-target counts reconciled.")

# COMMAND ----------

# This must match FAULT_BATCH_NUMBER in 01_source_simulator.
FAULT_BATCH_NUMBER = 8
FAULT_BATCH = f"BATCH_{FAULT_BATCH_NUMBER:03d}"


# Inspect invalid ERP records.
erp_faults = erp_bronze_df.filter(
    (F.col("batch_id") == FAULT_BATCH)
    & (
        F.col("meter_id").isNull()
        | (F.trim(F.col("meter_id")) == "")
    )
    & (F.col("status") == "UNKNOWN")
)


# Inspect invalid Operations records.
ops_faults = ops_bronze_df.filter(
    (F.col("batch_id") == FAULT_BATCH)
    & (F.col("meter_number") == "INVALID-METER")
)


print(
    "Invalid ERP records retained in Bronze:",
    erp_faults.count()
)

display(erp_faults)


print(
    "Invalid Operations records retained in Bronze:",
    ops_faults.count()
)

display(ops_faults)


# Duplicate deliveries within the configured fault batch.
erp_duplicate_groups = (
    erp_bronze_df
    .filter(F.col("batch_id") == FAULT_BATCH)
    .groupBy("source_record_id")
    .count()
    .filter(F.col("count") > 1)
)


ops_duplicate_groups = (
    ops_bronze_df
    .filter(F.col("batch_id") == FAULT_BATCH)
    .groupBy("event_id")
    .count()
    .filter(F.col("count") > 1)
)


print(
    "ERP duplicate key groups in fault batch:",
    erp_duplicate_groups.count()
)

display(erp_duplicate_groups)


print(
    "Operations duplicate key groups in fault batch:",
    ops_duplicate_groups.count()
)

display(ops_duplicate_groups)

# COMMAND ----------

audit_df = spark.table(AUDIT_TABLE)


display(
    audit_df.orderBy(
        F.col("run_timestamp").desc(),
        "batch_id",
        "source_system"
    )
)


print("Audit status summary")


display(
    audit_df
    .groupBy(
        "status",
        "source_system"
    )
    .count()
    .orderBy(
        "source_system",
        "status"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Expected outcome
# MAGIC
# MAGIC At the end of this notebook:
# MAGIC
# MAGIC - ERP source records are landed in `bronze_erp_customers`.
# MAGIC - Operations source records are landed in `bronze_ops_events`.
# MAGIC - Both tables contain source lineage metadata and a payload hash.
# MAGIC - Source schema evolution is supported through Delta `mergeSchema`.
# MAGIC - Bad records and duplicate deliveries remain visible in Bronze.
# MAGIC - Manifest counts reconcile to Bronze counts.
# MAGIC - The audit table records ingestion attempts.
# MAGIC
# MAGIC ## Important implementation notes
# MAGIC
# MAGIC This notebook uses batch-level idempotency.
# MAGIC
# MAGIC If a batch is already present in a target Bronze table with the expected number of rows, it is skipped.
# MAGIC
# MAGIC It does not perform row-level deduplication. Row-level duplicate handling belongs in Silver.
# MAGIC
# MAGIC If source files are changed after a batch has already landed, this notebook will not silently replace the Bronze batch. Treat source batches as immutable and use a new batch ID for changed test data.