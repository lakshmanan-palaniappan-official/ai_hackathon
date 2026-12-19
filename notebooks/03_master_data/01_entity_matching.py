# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql import types as T

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"

ERP_CURRENT_TABLE = f"{CATALOG}.{SCHEMA}.silver_erp_customers"
OPS_EVENTS_TABLE = f"{CATALOG}.{SCHEMA}.silver_ops_events"

OPS_CURRENT_TABLE = f"{CATALOG}.{SCHEMA}.silver_ops_accounts_current"
MATCH_CANDIDATES_TABLE = f"{CATALOG}.{SCHEMA}.silver_entity_match_candidates"
MATCHES_TABLE = f"{CATALOG}.{SCHEMA}.silver_entity_matches"
UNMATCHED_ERP_TABLE = f"{CATALOG}.{SCHEMA}.silver_unmatched_erp"
UNMATCHED_OPS_TABLE = f"{CATALOG}.{SCHEMA}.silver_unmatched_ops"
MATCH_CONFLICTS_TABLE = f"{CATALOG}.{SCHEMA}.silver_match_conflicts"

HIGH_CONFIDENCE_THRESHOLD = 0.85
REVIEW_THRESHOLD = 0.60

METER_WEIGHT = 0.50
NAME_WEIGHT = 0.30
ADDRESS_WEIGHT = 0.20

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
spark.conf.set("spark.sql.session.timeZone", "UTC")

print("Entity matching initialized.")

# COMMAND ----------

def write_silver_table(df, table_name):
    """
    Write a derived Silver Delta table.
    Overwrite is intentional because matching outputs
    are recalculated from the latest Silver inputs.
    """

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    print(f"Successfully written: {table_name}")

# COMMAND ----------

required_tables = [
    ERP_CURRENT_TABLE,
    OPS_EVENTS_TABLE
]

for table_name in required_tables:

    if not spark.catalog.tableExists(table_name):
        raise ValueError(
            f"Missing required Silver table: {table_name}. "
            "Run the Silver transformation notebook first."
        )

    print("Found:", table_name)


erp_source = spark.table(ERP_CURRENT_TABLE)
ops_source = spark.table(OPS_EVENTS_TABLE)

print("ERP current records:", erp_source.count())
print("Operations event records:", ops_source.count())

# COMMAND ----------

ERP_REQUIRED = [
    "customer_id",
    "source_record_id",
    "customer_name_norm",
    "meter_id_norm",
    "address_norm",
    "is_eligible_for_matching"
]

OPS_REQUIRED = [
    "event_id",
    "account_name_norm",
    "meter_number_norm",
    "location_norm",
    "event_timestamp_ts",
    "batch_number"
]


def validate_columns(df, required_columns, source_name):

    missing = [
        c for c in required_columns
        if c not in df.columns
    ]

    if missing:
        raise ValueError(
            f"{source_name} is missing columns: {missing}"
        )


validate_columns(
    erp_source,
    ERP_REQUIRED,
    "ERP current"
)

validate_columns(
    ops_source,
    OPS_REQUIRED,
    "Operations events"
)

print("Input schemas validated.")

# COMMAND ----------

erp_matching = (
    erp_source
    .filter(
        F.col("is_eligible_for_matching") == True
    )
    .select(
        F.col("customer_id").alias("erp_customer_id"),
        F.col("source_record_id").alias("erp_source_record_id"),
        F.col("customer_name").alias("erp_customer_name"),
        F.col("customer_name_norm").alias("erp_name_norm"),
        F.col("meter_id").alias("erp_meter_id"),
        F.col("meter_id_norm").alias("erp_meter_norm"),
        F.col("address").alias("erp_address"),
        F.col("address_norm").alias("erp_address_norm"),
        F.col("service_type_norm").alias("erp_service_type"),
        F.col("record_version_int").alias("erp_record_version"),
        F.col("source_updated_ts").alias("erp_updated_at")
    )
)


print("ERP eligible for matching:", erp_matching.count())

display(erp_matching)   

# COMMAND ----------

ops_window = (
    Window
    .partitionBy("meter_number_norm")
    .orderBy(
        F.col("event_timestamp_ts").desc(),
        F.col("batch_number").desc(),
        F.col("event_id").desc()
    )
)


ops_current = (
    ops_source
    .withColumn(
        "event_rank",
        F.row_number().over(ops_window)
    )
    .filter(F.col("event_rank") == 1)
    .select(
        F.col("event_id").alias("ops_event_id"),
        F.col("account_name").alias("ops_account_name"),
        F.col("account_name_norm").alias("ops_name_norm"),
        F.col("meter_number").alias("ops_meter_number"),
        F.col("meter_number_norm").alias("ops_meter_norm"),
        F.col("location").alias("ops_location"),
        F.col("location_norm").alias("ops_location_norm"),
        F.col("service_type_norm").alias("ops_service_type"),
        F.col("event_type_norm").alias("ops_event_type"),
        F.col("event_timestamp_ts").alias("ops_updated_at"),
        F.col("batch_id").alias("ops_batch_id")
    )
)


print("Current Operations accounts:", ops_current.count())

display(ops_current)

# COMMAND ----------

erp_duplicate_keys = (
    erp_matching
    .groupBy("erp_customer_id")
    .count()
    .filter(F.col("count") > 1)
)

ops_duplicate_keys = (
    ops_current
    .groupBy("ops_meter_norm")
    .count()
    .filter(F.col("count") > 1)
)


if erp_duplicate_keys.count() > 0:
    display(erp_duplicate_keys)
    raise ValueError("ERP customer IDs are not unique.")

if ops_duplicate_keys.count() > 0:
    display(ops_duplicate_keys)
    raise ValueError("Operations meter identifiers are not unique.")


print("Source-side matching keys are unique.")

# COMMAND ----------

erp_for_pairs = erp_matching
ops_for_pairs = ops_current


def blocked_pairs(left_key, right_key):
    """Return plausible pairs for one normalized blocking key."""
    left = erp_for_pairs.alias("erp")
    right = ops_for_pairs.alias("ops")
    return left.join(
        right,
        F.col(f"erp.{left_key}") == F.col(f"ops.{right_key}"),
        "inner",
    )


# Keep candidate generation bounded as the customer master grows. The prior
# constant-key join built the full ERP x Operations Cartesian product (100M
# rows at 10K records per source). Exact normalized meter, name, or location
# blocks retain likely cross-system candidates; the weighted Levenshtein score
# below still compares all three attributes and keeps the existing review rules.
all_pairs = (
    blocked_pairs("erp_meter_norm", "ops_meter_norm")
    .unionByName(blocked_pairs("erp_name_norm", "ops_name_norm"))
    .unionByName(blocked_pairs("erp_address_norm", "ops_location_norm"))
    .dropDuplicates(["erp_customer_id", "ops_meter_norm"])
)

print("Blocked ERP/Operations candidate pairs:", all_pairs.count())

# COMMAND ----------

def similarity_score(left_col, right_col):

    max_length = F.greatest(
        F.length(left_col),
        F.length(right_col)
    )

    return (
        F.when(
            left_col.isNull() | right_col.isNull(),
            F.lit(0.0)
        )
        .when(
            max_length == 0,
            F.lit(0.0)
        )
        .otherwise(
            1.0
            - (
                F.levenshtein(left_col, right_col)
                / max_length
            )
        )
    )


scored_pairs = (
    all_pairs

    .withColumn(
        "meter_score",
        F.when(
            F.col("erp_meter_norm") == F.col("ops_meter_norm"),
            F.lit(1.0)
        ).otherwise(F.lit(0.0))
    )

    .withColumn(
        "name_score",
        similarity_score(
            F.col("erp_name_norm"),
            F.col("ops_name_norm")
        )
    )

    .withColumn(
        "address_score",
        similarity_score(
            F.col("erp_address_norm"),
            F.col("ops_location_norm")
        )
    )

    .withColumn(
        "meter_exact_match",
        F.col("meter_score") == 1.0
    )
)


display(
    scored_pairs.select(
        "erp_customer_id",
        "ops_meter_norm",
        "erp_name_norm",
        "ops_name_norm",
        "meter_score",
        "name_score",
        "address_score",
        "meter_exact_match"
    )
)

# COMMAND ----------

scored_pairs = scored_pairs.withColumn(
    "match_score",
    F.round(
        (
            F.col("meter_score") * F.lit(METER_WEIGHT)
            + F.col("name_score") * F.lit(NAME_WEIGHT)
            + F.col("address_score") * F.lit(ADDRESS_WEIGHT)
        ),
        4
    )
)


display(
    scored_pairs.select(
        "erp_customer_id",
        "ops_meter_norm",
        "meter_score",
        "name_score",
        "address_score",
        "match_score"
    ).orderBy(
        F.col("match_score").desc()
    )
)

# COMMAND ----------

candidate_pairs = scored_pairs.filter(
    (F.col("meter_exact_match") == True)
    | (F.col("name_score") >= 0.45)
    | (F.col("address_score") >= 0.80)
)


print("Generated candidate pairs:", candidate_pairs.count())

display(
    candidate_pairs.orderBy(
        F.col("match_score").desc()
    )
)

# COMMAND ----------

erp_best = (
    candidate_pairs
    .groupBy("erp_customer_id")
    .agg(
        F.max("match_score").alias("erp_best_score")
    )
)

ops_best = (
    candidate_pairs
    .groupBy("ops_meter_norm")
    .agg(
        F.max("match_score").alias("ops_best_score")
    )
)


candidate_pairs = (
    candidate_pairs
    .join(erp_best, on="erp_customer_id", how="left")
    .join(ops_best, on="ops_meter_norm", how="left")
    .withColumn(
        "is_erp_best",
        F.col("match_score") == F.col("erp_best_score")
    )
    .withColumn(
        "is_ops_best",
        F.col("match_score") == F.col("ops_best_score")
    )
    .withColumn(
        "is_mutual_best",
        F.col("is_erp_best") & F.col("is_ops_best")
    )
)


# Count ties at the best score on each side.
erp_ties = (
    candidate_pairs
    .filter(F.col("is_erp_best"))
    .groupBy("erp_customer_id")
    .agg(
        F.count("*").alias("erp_best_tie_count")
    )
)

ops_ties = (
    candidate_pairs
    .filter(F.col("is_ops_best"))
    .groupBy("ops_meter_norm")
    .agg(
        F.count("*").alias("ops_best_tie_count")
    )
)


candidate_pairs = (
    candidate_pairs
    .join(erp_ties, on="erp_customer_id", how="left")
    .join(ops_ties, on="ops_meter_norm", how="left")
    .withColumn(
        "erp_best_tie_count",
        F.coalesce(F.col("erp_best_tie_count"), F.lit(0))
    )
    .withColumn(
        "ops_best_tie_count",
        F.coalesce(F.col("ops_best_tie_count"), F.lit(0))
    )
)


display(
    candidate_pairs.select(
        "erp_customer_id",
        "ops_meter_norm",
        "match_score",
        "is_erp_best",
        "is_ops_best",
        "is_mutual_best",
        "erp_best_tie_count",
        "ops_best_tie_count"
    ).orderBy(F.col("match_score").desc())
)

# COMMAND ----------

candidate_pairs = (
    candidate_pairs

    .withColumn(
        "meter_conflict",
        (
            F.col("meter_exact_match") == False
        )
        & (
            F.col("name_score") >= 0.70
        )
        & (
            F.col("address_score") >= 0.70
        )
    )

    .withColumn(
        "is_ambiguous",
        (
            F.col("is_mutual_best") == False
        )
        | (
            F.col("erp_best_tie_count") > 1
        )
        | (
            F.col("ops_best_tie_count") > 1
        )
    )

    .withColumn(
        "match_status",
        F.when(
            F.col("meter_conflict"),
            "REVIEW_METER_CONFLICT"
        )
        .when(
            F.col("is_ambiguous")
            & (F.col("match_score") >= REVIEW_THRESHOLD),
            "REVIEW_AMBIGUOUS"
        )
        .when(
            F.col("is_mutual_best")
            & (F.col("match_score") >= HIGH_CONFIDENCE_THRESHOLD),
            "HIGH_CONFIDENCE_CANDIDATE"
        )
        .when(
            F.col("is_mutual_best")
            & (F.col("match_score") >= REVIEW_THRESHOLD),
            "REVIEW_REQUIRED"
        )
        .otherwise("LOW_CONFIDENCE")
    )
)


display(
    candidate_pairs.select(
        "erp_customer_id",
        "ops_meter_norm",
        "meter_score",
        "name_score",
        "address_score",
        "match_score",
        "meter_conflict",
        "is_ambiguous",
        "match_status"
    ).orderBy(F.col("match_score").desc())
)

# COMMAND ----------

candidate_output = candidate_pairs.select(
    "erp_customer_id",
    "erp_source_record_id",
    "erp_customer_name",
    "erp_name_norm",
    "erp_meter_id",
    "erp_meter_norm",
    "erp_address",
    "erp_address_norm",

    "ops_event_id",
    "ops_account_name",
    "ops_name_norm",
    "ops_meter_number",
    "ops_meter_norm",
    "ops_location",
    "ops_location_norm",

    "meter_score",
    "name_score",
    "address_score",
    "match_score",

    "meter_exact_match",
    "meter_conflict",
    "is_mutual_best",
    "is_ambiguous",

    "erp_best_tie_count",
    "ops_best_tie_count",

    "match_status"
)


write_silver_table(
    candidate_output,
    MATCH_CANDIDATES_TABLE
)


display(
    spark.table(MATCH_CANDIDATES_TABLE)
    .orderBy(F.col("match_score").desc())
)

# COMMAND ----------

matches_df = (
    candidate_output
    .filter(
        F.col("match_status").isin(
            "HIGH_CONFIDENCE_CANDIDATE",
            "REVIEW_REQUIRED",
            "REVIEW_AMBIGUOUS",
            "REVIEW_METER_CONFLICT"
        )
    )
    .withColumn(
        "review_decision",
        F.lit("PENDING")
    )
    .withColumn(
        "reviewed_by",
        F.lit(None).cast("string")
    )
    .withColumn(
        "reviewed_at",
        F.lit(None).cast("timestamp")
    )
)


write_silver_table(
    matches_df,
    MATCHES_TABLE
)


display(
    spark.table(MATCHES_TABLE)
    .orderBy(
        F.col("match_score").desc()
    )
)

# COMMAND ----------

conflicts_df = (
    candidate_output
    .filter(
        F.col("match_status").isin(
            "REVIEW_AMBIGUOUS",
            "REVIEW_METER_CONFLICT"
        )
    )
    .withColumn(
        "conflict_reason",
        F.when(
            F.col("match_status") == "REVIEW_METER_CONFLICT",
            "NAME_AND_ADDRESS_SIMILAR_BUT_METER_IDS_DIFFER"
        )
        .when(
            F.col("match_status") == "REVIEW_AMBIGUOUS",
            "MULTIPLE_OR_NON_MUTUAL_MATCH_CANDIDATES"
        )
    )
)


write_silver_table(
    conflicts_df,
    MATCH_CONFLICTS_TABLE
)


display(conflicts_df)

# COMMAND ----------

matched_erp_ids = (
    matches_df
    .select("erp_customer_id")
    .distinct()
)


unmatched_erp = (
    erp_matching
    .join(
        matched_erp_ids,
        on="erp_customer_id",
        how="left_anti"
    )
)


unmatched_erp = unmatched_erp.withColumn(
    "unmatched_reason",
    F.lit("NO_VIABLE_OPERATIONS_CANDIDATE")
)


write_silver_table(
    unmatched_erp,
    UNMATCHED_ERP_TABLE
)


print("Unmatched ERP customers:", unmatched_erp.count())

display(unmatched_erp)

# COMMAND ----------

matched_ops_ids = (
    matches_df
    .select("ops_meter_norm")
    .distinct()
)


unmatched_ops = (
    ops_current
    .join(
        matched_ops_ids,
        on="ops_meter_norm",
        how="left_anti"
    )
)


unmatched_ops = unmatched_ops.withColumn(
    "unmatched_reason",
    F.lit("NO_VIABLE_ERP_CANDIDATE")
)


write_silver_table(
    unmatched_ops,
    UNMATCHED_OPS_TABLE
)


print("Unmatched Operations accounts:", unmatched_ops.count())

display(unmatched_ops)

# COMMAND ----------

write_silver_table(
    ops_current,
    OPS_CURRENT_TABLE
)

print("Current Operations account table created.")

display(
    spark.table(OPS_CURRENT_TABLE)
)

# COMMAND ----------

match_metrics = [
    ("TOTAL_ERP_CUSTOMERS", erp_matching.count()),

    ("TOTAL_OPERATIONS_ACCOUNTS", ops_current.count()),

    ("TOTAL_POSSIBLE_PAIRS", all_pairs.count()),

    ("TOTAL_CANDIDATE_PAIRS", candidate_output.count()),

    (
        "HIGH_CONFIDENCE_CANDIDATES",
        matches_df.filter(
            F.col("match_status") == "HIGH_CONFIDENCE_CANDIDATE"
        ).count()
    ),

    (
        "REVIEW_REQUIRED",
        matches_df.filter(
            F.col("match_status") == "REVIEW_REQUIRED"
        ).count()
    ),

    (
        "AMBIGUOUS_MATCHES",
        matches_df.filter(
            F.col("match_status") == "REVIEW_AMBIGUOUS"
        ).count()
    ),

    (
        "METER_CONFLICTS",
        matches_df.filter(
            F.col("match_status") == "REVIEW_METER_CONFLICT"
        ).count()
    ),

    ("UNMATCHED_ERP", unmatched_erp.count()),

    ("UNMATCHED_OPERATIONS", unmatched_ops.count())
]


match_metrics_schema = T.StructType([
    T.StructField("metric_name", T.StringType(), False),
    T.StructField("metric_value", T.LongType(), False)
])


match_metrics_df = (
    spark.createDataFrame(
        match_metrics,
        match_metrics_schema
    )
    .withColumn(
        "run_timestamp",
        F.current_timestamp()
    )
)


MATCH_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_match_metrics"
)


write_silver_table(
    match_metrics_df,
    MATCH_METRICS_TABLE
)


display(
    spark.table(MATCH_METRICS_TABLE)
)

# COMMAND ----------

display(
    spark.table(MATCHES_TABLE)
    .filter(
        F.col("match_status") == "HIGH_CONFIDENCE_CANDIDATE"
    )
    .select(
        "erp_customer_id",
        "erp_customer_name",
        "ops_account_name",
        "erp_meter_norm",
        "ops_meter_norm",
        "meter_score",
        "name_score",
        "address_score",
        "match_score",
        "review_decision"
    )
    .orderBy(F.col("match_score").desc())
)

# COMMAND ----------

display(
    spark.table(MATCH_CONFLICTS_TABLE)
    .select(
        "erp_customer_id",
        "erp_customer_name",
        "ops_account_name",
        "erp_meter_norm",
        "ops_meter_norm",
        "name_score",
        "address_score",
        "match_score",
        "match_status",
        "conflict_reason"
    )
)

# COMMAND ----------

# Check that all scores are between 0 and 1.
invalid_scores = candidate_output.filter(
    (F.col("match_score") < 0)
    | (F.col("match_score") > 1)
    | F.col("match_score").isNull()
)

assert invalid_scores.count() == 0, (
    "Invalid match scores found."
)


# High-confidence candidates must have exact meter agreement.
invalid_high_confidence = matches_df.filter(
    (F.col("match_status") == "HIGH_CONFIDENCE_CANDIDATE")
    & (F.col("meter_exact_match") == False)
)

assert invalid_high_confidence.count() == 0, (
    "High-confidence candidate has conflicting meter identifiers."
)


# No source-side ID should appear more than once in the actionable
# match table as a high-confidence candidate.
high_confidence = matches_df.filter(
    F.col("match_status") == "HIGH_CONFIDENCE_CANDIDATE"
)


duplicate_high_confidence_erp = (
    high_confidence
    .groupBy("erp_customer_id")
    .count()
    .filter(F.col("count") > 1)
)


duplicate_high_confidence_ops = (
    high_confidence
    .groupBy("ops_meter_norm")
    .count()
    .filter(F.col("count") > 1)
)


assert duplicate_high_confidence_erp.count() == 0, (
    "ERP customer appears in multiple high-confidence matches."
)

assert duplicate_high_confidence_ops.count() == 0, (
    "Operations meter appears in multiple high-confidence matches."
)


print("Entity matching validation passed.")

# COMMAND ----------

matching_tables = [
    OPS_CURRENT_TABLE,
    MATCH_CANDIDATES_TABLE,
    MATCHES_TABLE,
    UNMATCHED_ERP_TABLE,
    UNMATCHED_OPS_TABLE,
    MATCH_CONFLICTS_TABLE,
    MATCH_METRICS_TABLE
]


for table_name in matching_tables:

    if not spark.catalog.tableExists(table_name):
        raise ValueError(
            f"Expected matching table not found: {table_name}"
        )

    print(
        table_name,
        "->",
        spark.table(table_name).count(),
        "records"
    )


print("-----------------------------------")
print("UTILITY360 ENTITY MATCHING COMPLETED")
print("-----------------------------------")
