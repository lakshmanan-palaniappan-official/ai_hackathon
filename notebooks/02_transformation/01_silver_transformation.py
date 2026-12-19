# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql import types as T

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"

BRONZE_ERP_TABLE = f"{CATALOG}.{SCHEMA}.bronze_erp_customers"
BRONZE_OPS_TABLE = f"{CATALOG}.{SCHEMA}.bronze_ops_events"

SILVER_ERP_HISTORY = f"{CATALOG}.{SCHEMA}.silver_erp_customer_history"
SILVER_ERP_CURRENT = f"{CATALOG}.{SCHEMA}.silver_erp_customers"
SILVER_OPS = f"{CATALOG}.{SCHEMA}.silver_ops_events"
SILVER_QUARANTINE = f"{CATALOG}.{SCHEMA}.silver_quarantine"
SILVER_DUPLICATES = f"{CATALOG}.{SCHEMA}.silver_duplicate_records"
SILVER_DQ_METRICS = f"{CATALOG}.{SCHEMA}.silver_dq_metrics"

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# Use UTC consistently for timestamp processing.
spark.conf.set("spark.sql.session.timeZone", "UTC")

print("Silver transformation initialized.")
print("Catalog:", CATALOG)
print("Schema:", SCHEMA)

# COMMAND ----------

required_tables = [
    BRONZE_ERP_TABLE,
    BRONZE_OPS_TABLE
]

for table_name in required_tables:

    if not spark.catalog.tableExists(table_name):
        raise ValueError(
            f"Required Bronze table does not exist: {table_name}. "
            "Run 02_bronze_ingestion first."
        )

    print(f"Found: {table_name}")


erp_bronze = spark.table(BRONZE_ERP_TABLE)
ops_bronze = spark.table(BRONZE_OPS_TABLE)

print("ERP Bronze records:", erp_bronze.count())
print("Operations Bronze records:", ops_bronze.count())

print("ERP columns:", erp_bronze.columns)
print("Operations columns:", ops_bronze.columns)

# COMMAND ----------

def ensure_columns(df, required_columns, optional_columns=None):

    optional_columns = optional_columns or []

    missing_required = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing_required:
        raise ValueError(
            f"Missing required source columns: {missing_required}"
        )

    for column_name in optional_columns:

        if column_name not in df.columns:
            df = df.withColumn(
                column_name,
                F.lit(None).cast("string")
            )

    return df


ERP_REQUIRED_COLUMNS = [
    "source_record_id",
    "customer_id",
    "customer_name",
    "meter_id",
    "address",
    "status",
    "record_version",
    "source_updated_at",
    "batch_id",
    "ingestion_timestamp",
    "source_file"
]

OPS_REQUIRED_COLUMNS = [
    "event_id",
    "account_name",
    "meter_number",
    "location",
    "event_type",
    "event_timestamp",
    "batch_id",
    "ingestion_timestamp",
    "source_file"
]


erp_bronze = ensure_columns(
    erp_bronze,
    ERP_REQUIRED_COLUMNS,
    ["service_type"]
)

ops_bronze = ensure_columns(
    ops_bronze,
    OPS_REQUIRED_COLUMNS,
    ["service_type"]
)

print("Required columns validated.")
print("Optional schema-evolution columns handled.")

# COMMAND ----------

def normalize_text(column_name):

    return F.upper(
        F.regexp_replace(
            F.trim(F.col(column_name)),
            r"\s+",
            " "
        )
    )


def add_batch_number(df):

    return df.withColumn(
        "batch_number",
        F.regexp_extract(
            F.col("batch_id"),
            r"BATCH_(\d+)",
            1
        ).cast("int")
    )


def add_dq_errors(df, error_conditions):

    error_expressions = [
        F.when(
            condition,
            F.lit(error_message)
        ).otherwise(F.lit(None).cast("string"))

        for condition, error_message in error_conditions
    ]

    return df.withColumn(
        "dq_error_reason",
        F.concat_ws("; ", *error_expressions)
    )


def add_canonical_hash(df, stable_columns):

    payload = F.to_json(
        F.struct(
            *[
                F.col(c).cast("string").alias(c)
                for c in stable_columns
            ]
        ),
        options={"ignoreNullFields": "false"}
    )

    return df.withColumn(
        "canonical_payload_hash",
        F.sha2(payload, 256)
    )


def write_silver_table(df, table_name):

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    print(
        f"Written {df.count()} records to {table_name}"
    )


def build_source_payload(df, source_columns):

    return F.to_json(
        F.struct(
            *[F.col(c) for c in source_columns]
        ),
        options={"ignoreNullFields": "false"}
    )


print("Reusable functions initialized.")

# COMMAND ----------

erp_standardized = (
    erp_bronze

    .withColumn(
        "customer_name_norm",
        normalize_text("customer_name")
    )

    .withColumn(
        "meter_id_norm",
        normalize_text("meter_id")
    )

    .withColumn(
        "address_norm",
        normalize_text("address")
    )

    .withColumn(
        "status_norm",
        normalize_text("status")
    )

    .withColumn(
        "service_type_norm",
        normalize_text("service_type")
    )

    .withColumn(
        "record_version_int",
        F.col("record_version").cast("int")
    )

    .withColumn(
        "source_updated_ts",
        F.to_timestamp("source_updated_at")
    )

    .transform(add_batch_number)
)


display(
    erp_standardized.select(
        "source_record_id",
        "customer_id",
        "customer_name",
        "customer_name_norm",
        "meter_id",
        "meter_id_norm",
        "address",
        "address_norm",
        "status",
        "status_norm",
        "service_type",
        "record_version_int",
        "source_updated_ts",
        "batch_id"
    )
)

# COMMAND ----------

erp_validated = add_dq_errors(
    erp_standardized,
    [
        (
            F.col("source_record_id").isNull()
            | (F.trim(F.col("source_record_id")) == ""),
            "MISSING_SOURCE_RECORD_ID"
        ),

        (
            F.col("customer_id").isNull()
            | (F.trim(F.col("customer_id")) == ""),
            "MISSING_CUSTOMER_ID"
        ),

        (
            F.col("customer_name_norm").isNull()
            | (F.col("customer_name_norm") == ""),
            "MISSING_CUSTOMER_NAME"
        ),

        (
            F.col("meter_id_norm").isNull()
            | (F.col("meter_id_norm") == ""),
            "MISSING_METER_ID"
        ),

        (
            F.col("address_norm").isNull()
            | (F.col("address_norm") == ""),
            "MISSING_ADDRESS"
        ),

        (
            F.col("status_norm").isNull()
            | (~F.col("status_norm").isin("ACTIVE", "INACTIVE")),
            "INVALID_CUSTOMER_STATUS"
        ),

        (
            F.col("record_version_int").isNull()
            | (F.col("record_version_int") < 1),
            "INVALID_RECORD_VERSION"
        ),

        (
            F.col("source_updated_ts").isNull(),
            "INVALID_SOURCE_UPDATED_TIMESTAMP"
        )
    ]
)


erp_validated = erp_validated.withColumn(
    "dq_status",
    F.when(
        F.col("dq_error_reason") == "",
        "VALID"
    ).otherwise("INVALID")
)


display(
    erp_validated.groupBy("dq_status").count()
)

display(
    erp_validated.filter(
        F.col("dq_status") == "INVALID"
    )
)

# COMMAND ----------

ops_standardized = (
    ops_bronze

    .withColumn(
        "account_name_norm",
        normalize_text("account_name")
    )

    .withColumn(
        "meter_number_norm",
        normalize_text("meter_number")
    )

    .withColumn(
        "location_norm",
        normalize_text("location")
    )

    .withColumn(
        "event_type_norm",
        normalize_text("event_type")
    )

    .withColumn(
        "service_type_norm",
        normalize_text("service_type")
    )

    .withColumn(
        "event_timestamp_ts",
        F.to_timestamp("event_timestamp")
    )

    .transform(add_batch_number)
)


display(
    ops_standardized.select(
        "event_id",
        "account_name",
        "account_name_norm",
        "meter_number",
        "meter_number_norm",
        "location",
        "location_norm",
        "event_type",
        "event_type_norm",
        "event_timestamp",
        "event_timestamp_ts",
        "batch_id"
    )
)

# COMMAND ----------

ops_validated = add_dq_errors(
    ops_standardized,
    [
        (
            F.col("event_id").isNull()
            | (F.trim(F.col("event_id")) == ""),
            "MISSING_EVENT_ID"
        ),

        (
            F.col("account_name_norm").isNull()
            | (F.col("account_name_norm") == ""),
            "MISSING_ACCOUNT_NAME"
        ),

        (
            F.col("meter_number_norm").isNull()
            | (F.col("meter_number_norm") == "")
            | (F.col("meter_number_norm") == "INVALID-METER"),
            "INVALID_METER_NUMBER"
        ),

        (
            F.col("location_norm").isNull()
            | (F.col("location_norm") == ""),
            "MISSING_LOCATION"
        ),

        (
            F.col("event_type_norm").isNull()
            | (~F.col("event_type_norm").isin(
                "METER_REGISTERED",
                "CUSTOMER_UPDATED"
            )),
            "INVALID_EVENT_TYPE"
        ),

        (
            F.col("event_timestamp_ts").isNull(),
            "INVALID_EVENT_TIMESTAMP"
        )
    ]
)


ops_validated = ops_validated.withColumn(
    "dq_status",
    F.when(
        F.col("dq_error_reason") == "",
        "VALID"
    ).otherwise("INVALID")
)


display(
    ops_validated.groupBy("dq_status").count()
)

display(
    ops_validated.filter(
        F.col("dq_status") == "INVALID"
    )
)

# COMMAND ----------

SIMULATOR_BASE_TIMESTAMP = "2026-12-01 00:00:00"

ops_validated = (
    ops_validated
    .withColumn(
        "batch_reference_ts",
        F.expr(
            "timestampadd("
            "DAY, batch_number - 1, "
            "TIMESTAMP '2026-12-01 00:00:00'"
            ")"
        )
    )
    .withColumn(
        "late_arrival_cutoff_ts",
        F.expr("batch_reference_ts - INTERVAL 7 DAYS")
    )
    .withColumn(
        "is_late_arrival",
        F.col("event_timestamp_ts") < F.col("late_arrival_cutoff_ts")
    )
)


display(
    ops_validated.groupBy(
        "is_late_arrival",
        "dq_status"
    ).count()
)


display(
    ops_validated.filter(
        F.col("is_late_arrival") == True
    )
)

# COMMAND ----------

ERP_STABLE_FIELDS = [
    "customer_id",
    "customer_name",
    "meter_id",
    "address",
    "status",
    "record_version",
    "source_updated_at"
]

OPS_STABLE_FIELDS = [
    "account_name",
    "meter_number",
    "location",
    "event_type",
    "event_timestamp"
]


erp_validated = add_canonical_hash(
    erp_validated,
    ERP_STABLE_FIELDS
)

ops_validated = add_canonical_hash(
    ops_validated,
    OPS_STABLE_FIELDS
)


print("Canonical hashes created.")

# COMMAND ----------

erp_conflict_keys = (
    erp_validated
    .filter(
        F.col("source_record_id").isNotNull()
        & (F.trim(F.col("source_record_id")) != "")
    )
    .groupBy("source_record_id")
    .agg(
        F.countDistinct(
            "canonical_payload_hash"
        ).alias("payload_versions")
    )
    .filter(F.col("payload_versions") > 1)
    .select("source_record_id")
)


ops_conflict_keys = (
    ops_validated
    .filter(
        F.col("event_id").isNotNull()
        & (F.trim(F.col("event_id")) != "")
    )
    .groupBy("event_id")
    .agg(
        F.countDistinct(
            "canonical_payload_hash"
        ).alias("payload_versions")
    )
    .filter(F.col("payload_versions") > 1)
    .select("event_id")
)


print(
    "Conflicting ERP source IDs:",
    erp_conflict_keys.count()
)

print(
    "Conflicting Operations event IDs:",
    ops_conflict_keys.count()
)


display(erp_conflict_keys)
display(ops_conflict_keys)

# COMMAND ----------

erp_invalid_records = erp_validated.filter(
    F.col("dq_status") == "INVALID"
)


erp_valid_candidates = erp_validated.filter(
    F.col("dq_status") == "VALID"
)


erp_conflicting_valid = (
    erp_valid_candidates
    .join(
        erp_conflict_keys,
        on="source_record_id",
        how="inner"
    )
)


erp_clean_candidates = (
    erp_valid_candidates
    .join(
        erp_conflict_keys,
        on="source_record_id",
        how="left_anti"
    )
)


print("ERP invalid records:", erp_invalid_records.count())
print("ERP valid records:", erp_valid_candidates.count())
print("ERP conflicting valid records:", erp_conflicting_valid.count())
print("ERP clean candidates:", erp_clean_candidates.count())

# COMMAND ----------

ops_invalid_records = ops_validated.filter(
    F.col("dq_status") == "INVALID"
)


ops_valid_candidates = ops_validated.filter(
    F.col("dq_status") == "VALID"
)


ops_conflicting_valid = (
    ops_valid_candidates
    .join(
        ops_conflict_keys,
        on="event_id",
        how="inner"
    )
)


ops_clean_candidates = (
    ops_valid_candidates
    .join(
        ops_conflict_keys,
        on="event_id",
        how="left_anti"
    )
)


print("Operations invalid records:", ops_invalid_records.count())
print("Operations valid records:", ops_valid_candidates.count())
print("Operations conflicting valid records:", ops_conflicting_valid.count())
print("Operations clean candidates:", ops_clean_candidates.count())

# COMMAND ----------

erp_raw_columns = erp_bronze.columns

erp_quarantine_invalid = (
    erp_invalid_records
    .select(
        F.lit("ERP").alias("source_system"),
        F.col("source_record_id").cast("string").alias(
            "source_record_key"
        ),
        F.col("batch_id"),
        F.lit("DQ_FAILURE").alias("quarantine_type"),
        F.col("dq_error_reason"),
        build_source_payload(
            erp_invalid_records,
            erp_raw_columns
        ).alias("source_payload")
    )
)


erp_quarantine_conflicts = (
    erp_conflicting_valid
    .select(
        F.lit("ERP").alias("source_system"),
        F.col("source_record_id").cast("string").alias(
            "source_record_key"
        ),
        F.col("batch_id"),
        F.lit("SOURCE_ID_CONFLICT").alias("quarantine_type"),
        F.lit(
            "CONFLICTING_PAYLOAD_FOR_SOURCE_RECORD_ID"
        ).alias("dq_error_reason"),
        build_source_payload(
            erp_conflicting_valid,
            erp_raw_columns
        ).alias("source_payload")
    )
)


erp_quarantine = erp_quarantine_invalid.unionByName(
    erp_quarantine_conflicts
)


display(erp_quarantine)

# COMMAND ----------

ops_raw_columns = ops_bronze.columns

ops_quarantine_invalid = (
    ops_invalid_records
    .select(
        F.lit("OPERATIONS").alias("source_system"),
        F.col("event_id").cast("string").alias(
            "source_record_key"
        ),
        F.col("batch_id"),
        F.lit("DQ_FAILURE").alias("quarantine_type"),
        F.col("dq_error_reason"),
        build_source_payload(
            ops_invalid_records,
            ops_raw_columns
        ).alias("source_payload")
    )
)


ops_quarantine_conflicts = (
    ops_conflicting_valid
    .select(
        F.lit("OPERATIONS").alias("source_system"),
        F.col("event_id").cast("string").alias(
            "source_record_key"
        ),
        F.col("batch_id"),
        F.lit("SOURCE_ID_CONFLICT").alias("quarantine_type"),
        F.lit(
            "CONFLICTING_PAYLOAD_FOR_EVENT_ID"
        ).alias("dq_error_reason"),
        build_source_payload(
            ops_conflicting_valid,
            ops_raw_columns
        ).alias("source_payload")
    )
)


ops_quarantine = ops_quarantine_invalid.unionByName(
    ops_quarantine_conflicts
)


quarantine_df = erp_quarantine.unionByName(
    ops_quarantine
)


display(quarantine_df)

# COMMAND ----------

erp_dedup_window = (
    Window
    .partitionBy("source_record_id")
    .orderBy(
        F.col("batch_number").asc(),
        F.col("ingestion_timestamp").asc(),
        F.col("canonical_payload_hash").asc()
    )
)


erp_ranked = erp_clean_candidates.withColumn(
    "delivery_rank",
    F.row_number().over(erp_dedup_window)
)


erp_history_clean = (
    erp_ranked
    .filter(F.col("delivery_rank") == 1)
    .drop("delivery_rank")
)


erp_duplicate_rows = (
    erp_ranked
    .filter(F.col("delivery_rank") > 1)
    .withColumn(
        "duplicate_reason",
        F.lit("REPEATED_SOURCE_RECORD_ID")
    )
)


print("ERP clean candidates:", erp_clean_candidates.count())
print("ERP history retained:", erp_history_clean.count())
print("ERP duplicate deliveries:", erp_duplicate_rows.count())


display(erp_duplicate_rows)

# COMMAND ----------

ops_dedup_window = (
    Window
    .partitionBy("event_id")
    .orderBy(
        F.col("batch_number").asc(),
        F.col("ingestion_timestamp").asc(),
        F.col("canonical_payload_hash").asc()
    )
)


ops_ranked = ops_clean_candidates.withColumn(
    "delivery_rank",
    F.row_number().over(ops_dedup_window)
)


ops_events_clean = (
    ops_ranked
    .filter(F.col("delivery_rank") == 1)
    .drop("delivery_rank")
)


ops_duplicate_rows = (
    ops_ranked
    .filter(F.col("delivery_rank") > 1)
    .withColumn(
        "duplicate_reason",
        F.lit("REPEATED_EVENT_ID")
    )
)


print("Operations clean candidates:", ops_clean_candidates.count())
print("Operations events retained:", ops_events_clean.count())
print("Operations duplicate deliveries:", ops_duplicate_rows.count())


display(ops_duplicate_rows)

# COMMAND ----------

latest_source_window = (
    Window
    .partitionBy("customer_id")
    .orderBy(
        F.col("record_version_int").desc_nulls_last(),
        F.col("source_updated_ts").desc_nulls_last(),
        F.col("batch_number").desc_nulls_last(),
        F.col("source_record_id").desc_nulls_last()
    )
)


latest_source_state = (
    erp_validated
    .join(
        erp_conflict_keys.withColumn(
            "source_id_conflict",
            F.lit(True)
        ),
        on="source_record_id",
        how="left"
    )
    .withColumn(
        "source_id_conflict",
        F.coalesce(
            F.col("source_id_conflict"),
            F.lit(False)
        )
    )
    .withColumn(
        "source_state_rank",
        F.row_number().over(latest_source_window)
    )
    .filter(F.col("source_state_rank") == 1)
    .select(
        "customer_id",
        F.col("source_record_id").alias(
            "latest_source_record_id"
        ),
        F.col("record_version_int").alias(
            "latest_source_version"
        ),
        F.col("dq_status").alias(
            "latest_source_dq_status"
        ),
        "source_id_conflict"
    )
)


customer_current_window = (
    Window
    .partitionBy("customer_id")
    .orderBy(
        F.col("record_version_int").desc(),
        F.col("source_updated_ts").desc(),
        F.col("batch_number").desc()
    )
)


erp_current_base = (
    erp_history_clean
    .withColumn(
        "customer_rank",
        F.row_number().over(customer_current_window)
    )
    .filter(F.col("customer_rank") == 1)
    .drop("customer_rank")
)


erp_current = (
    erp_current_base
    .join(
        latest_source_state,
        on="customer_id",
        how="left"
    )
    .withColumn(
        "latest_source_version_rejected",
        (
            (F.col("latest_source_dq_status") == "INVALID")
            | F.col("source_id_conflict")
        )
        & (
            F.col("latest_source_record_id")
            != F.col("source_record_id")
        )
    )
    .withColumn(
        "is_eligible_for_matching",
        ~F.coalesce(
            F.col("latest_source_version_rejected"),
            F.lit(False)
        )
    )
)


print("ERP history records:", erp_history_clean.count())
print("Current ERP customer records:", erp_current.count())

display(
    erp_current.select(
        "customer_id",
        "source_record_id",
        "record_version_int",
        "customer_name_norm",
        "meter_id_norm",
        "latest_source_record_id",
        "latest_source_version",
        "latest_source_dq_status",
        "latest_source_version_rejected",
        "is_eligible_for_matching"
    ).orderBy("customer_id")
)

# COMMAND ----------

erp_duplicates_output = (
    erp_duplicate_rows
    .select(
        F.lit("ERP").alias("source_system"),
        F.col("source_record_id").cast("string").alias(
            "source_record_key"
        ),
        F.col("batch_id"),
        F.col("duplicate_reason"),
        build_source_payload(
            erp_duplicate_rows,
            erp_raw_columns
        ).alias("source_payload")
    )
)


ops_duplicates_output = (
    ops_duplicate_rows
    .select(
        F.lit("OPERATIONS").alias("source_system"),
        F.col("event_id").cast("string").alias(
            "source_record_key"
        ),
        F.col("batch_id"),
        F.col("duplicate_reason"),
        build_source_payload(
            ops_duplicate_rows,
            ops_raw_columns
        ).alias("source_payload")
    )
)


duplicate_records_df = erp_duplicates_output.unionByName(
    ops_duplicates_output
)


display(duplicate_records_df)

# COMMAND ----------

write_silver_table(
    erp_history_clean,
    SILVER_ERP_HISTORY
)

write_silver_table(
    erp_current,
    SILVER_ERP_CURRENT
)

write_silver_table(
    ops_events_clean,
    SILVER_OPS
)

write_silver_table(
    quarantine_df,
    SILVER_QUARANTINE
)

write_silver_table(
    duplicate_records_df,
    SILVER_DUPLICATES
)


print("Silver data tables written successfully.")

# COMMAND ----------

run_timestamp = spark.sql(
    "SELECT current_timestamp() AS run_timestamp"
).first()["run_timestamp"]


metrics = [
    ("ERP", "SOURCE_RECORDS", erp_bronze.count()),
    ("ERP", "INVALID_RECORDS", erp_invalid_records.count()),
    ("ERP", "CONFLICTING_RECORDS", erp_conflicting_valid.count()),
    ("ERP", "DUPLICATE_DELIVERIES", erp_duplicate_rows.count()),
    ("ERP", "CLEAN_HISTORY_RECORDS", erp_history_clean.count()),
    ("ERP", "CURRENT_CUSTOMERS", erp_current.count()),
    (
        "ERP",
        "CUSTOMERS_WITH_REJECTED_LATEST_SOURCE",
        erp_current.filter(
            F.col("latest_source_version_rejected")
        ).count()
    ),

    ("OPERATIONS", "SOURCE_RECORDS", ops_bronze.count()),
    ("OPERATIONS", "INVALID_RECORDS", ops_invalid_records.count()),
    ("OPERATIONS", "CONFLICTING_RECORDS", ops_conflicting_valid.count()),
    ("OPERATIONS", "DUPLICATE_DELIVERIES", ops_duplicate_rows.count()),
    ("OPERATIONS", "CLEAN_EVENTS", ops_events_clean.count()),
    (
        "OPERATIONS",
        "LATE_ARRIVALS",
        ops_events_clean.filter(
            F.col("is_late_arrival")
        ).count()
    )
]


metrics_schema = T.StructType([
    T.StructField("source_system", T.StringType(), False),
    T.StructField("metric_name", T.StringType(), False),
    T.StructField("metric_value", T.LongType(), False)
])


metrics_df = (
    spark.createDataFrame(metrics, metrics_schema)
    .withColumn(
        "run_timestamp",
        F.lit(run_timestamp).cast("timestamp")
    )
)


write_silver_table(
    metrics_df,
    SILVER_DQ_METRICS
)


display(
    spark.table(SILVER_DQ_METRICS)
    .orderBy("source_system", "metric_name")
)

# COMMAND ----------

erp_source_count = erp_bronze.count()

erp_accounted_count = (
    erp_quarantine.count()
    + erp_duplicate_rows.count()
    + erp_history_clean.count()
)


ops_source_count = ops_bronze.count()

ops_accounted_count = (
    ops_quarantine.count()
    + ops_duplicate_rows.count()
    + ops_events_clean.count()
)


print("ERP source records:", erp_source_count)
print("ERP accounted records:", erp_accounted_count)

print("Operations source records:", ops_source_count)
print("Operations accounted records:", ops_accounted_count)


assert erp_source_count == erp_accounted_count, (
    "ERP Bronze-to-Silver reconciliation failed."
)

assert ops_source_count == ops_accounted_count, (
    "Operations Bronze-to-Silver reconciliation failed."
)


# Check uniqueness of source identifiers in clean tables.
assert (
    erp_history_clean
    .groupBy("source_record_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
) == 0, "Duplicate ERP source IDs remain in Silver history."


assert (
    ops_events_clean
    .groupBy("event_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
) == 0, "Duplicate Operations event IDs remain in Silver."


# Check uniqueness of current customer snapshot.
assert (
    erp_current
    .groupBy("customer_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
) == 0, "Duplicate customer IDs found in current snapshot."


print("Bronze-to-Silver reconciliation passed.")
print("Silver source-key uniqueness checks passed.")

# COMMAND ----------

print("1. ERP customer history")

display(
    spark.table(SILVER_ERP_HISTORY)
    .orderBy("customer_id", "record_version_int")
)


print("2. Current ERP customer snapshot")

display(
    spark.table(SILVER_ERP_CURRENT)
    .orderBy("customer_id")
)


print("3. Operations events")

display(
    spark.table(SILVER_OPS)
    .orderBy("event_timestamp_ts")
)


print("4. Quarantined records")

display(
    spark.table(SILVER_QUARANTINE)
)


print("5. Duplicate deliveries")

display(
    spark.table(SILVER_DUPLICATES)
)


print("6. Silver data-quality metrics")

display(
    spark.table(SILVER_DQ_METRICS)
)

# COMMAND ----------

silver_tables = [
    SILVER_ERP_HISTORY,
    SILVER_ERP_CURRENT,
    SILVER_OPS,
    SILVER_QUARANTINE,
    SILVER_DUPLICATES,
    SILVER_DQ_METRICS
]


for table_name in silver_tables:

    if not spark.catalog.tableExists(table_name):
        raise ValueError(
            f"Silver table was not created: {table_name}"
        )

    print(
        table_name,
        "->",
        spark.table(table_name).count(),
        "records"
    )


assert spark.table(SILVER_QUARANTINE).count() > 0, (
    "Expected invalid or conflicting source records in quarantine."
)


assert spark.table(SILVER_DUPLICATES).count() > 0, (
    "Expected duplicate source deliveries."
)


print("Silver transformation completed successfully.")

# COMMAND ----------

FAULT_BATCH_NUMBER = 8
FAULT_BATCH = f"BATCH_{FAULT_BATCH_NUMBER:03d}"


# ERP injected fault: blank meter ID and UNKNOWN status.
erp_fault_records = erp_invalid_records.filter(
    (F.col("batch_id") == FAULT_BATCH)
    & (F.col("meter_id_norm").isNull()
       | (F.col("meter_id_norm") == ""))
    & (F.col("status_norm") == "UNKNOWN")
)


# Operations injected fault: invalid meter number.
ops_fault_records = ops_invalid_records.filter(
    (F.col("batch_id") == FAULT_BATCH)
    & (F.col("meter_number_norm") == "INVALID-METER")
)


# Late-arriving event in the fault batch.
ops_late_fault_records = ops_validated.filter(
    (F.col("batch_id") == FAULT_BATCH)
    & (F.col("is_late_arrival") == True)
)


# Duplicate deliveries in the fault batch.
erp_fault_duplicates = erp_duplicate_rows.filter(
    F.col("batch_id") == FAULT_BATCH
)

ops_fault_duplicates = ops_duplicate_rows.filter(
    F.col("batch_id") == FAULT_BATCH
)


print("ERP invalid injected records:", erp_fault_records.count())
print("Operations invalid injected records:", ops_fault_records.count())
print("Late-arriving Operations records:", ops_late_fault_records.count())
print("ERP duplicate deliveries:", erp_fault_duplicates.count())
print("Operations duplicate deliveries:", ops_fault_duplicates.count())


display(erp_fault_records)
display(ops_fault_records)
display(ops_late_fault_records)
display(erp_fault_duplicates)
display(ops_fault_duplicates)


assert erp_fault_records.count() > 0, (
    "Expected ERP fault was not found in the configured fault batch."
)

assert ops_fault_records.count() > 0, (
    "Expected Operations invalid meter was not found."
)

assert ops_late_fault_records.count() > 0, (
    "Expected late-arriving Operations event was not found."
)

assert (
    erp_fault_duplicates.count()
    + ops_fault_duplicates.count()
) > 0, "Expected duplicate delivery was not found."


print("Injected failure scenario validation passed.")

# COMMAND ----------

silver_tables = [
    SILVER_ERP_HISTORY,
    SILVER_ERP_CURRENT,
    SILVER_OPS,
    SILVER_QUARANTINE,
    SILVER_DUPLICATES,
    SILVER_DQ_METRICS
]


for table_name in silver_tables:

    if not spark.catalog.tableExists(table_name):
        raise ValueError(
            f"Silver table was not created: {table_name}"
        )

    print(
        table_name,
        "->",
        spark.table(table_name).count(),
        "records"
    )


assert erp_source_count == erp_accounted_count
assert ops_source_count == ops_accounted_count

print("-----------------------------------")
print("UTILITY360 SILVER LAYER COMPLETED")
print("-----------------------------------")