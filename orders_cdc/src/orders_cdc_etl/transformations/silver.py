"""Silver: cleaned, deduplicated, typed current state of each source table.

Per source table:

    bronze_<t> ──► <t>_changes (temp view: flatten, cast, dedupe, evaluate DQ rules)
                      ├─ valid rows   ──► AUTO CDC (SCD1) ──► silver_<t>          current state
                      └─ failed rows  ──► silver_quarantine                       visible, never dropped

plus silver_customers_history (AUTO CDC SCD2) and silver_order_status_history.

Design decisions (docs/adr):
- Sequencing by event time (ts_ms), not arrival time: late / out-of-order events can't overwrite newer data.
- Soft deletes: a delete keeps the row with _is_deleted = true. Because deletes are just
  newer versions, a delete that arrives before its create is handled by sequencing alone.
- Rules and actions come from docs/dq-spec.md.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = spark.conf.get("catalog")  # spark is provided by the pipeline
SILVER = spark.conf.get("silver_schema")  


def silver_name(table: str) -> str:
    return f"{CATALOG}.{SILVER}.{table}"


ORDER_STATUSES = ("placed", "paid", "shipped", "delivered", "cancelled")
PAYMENT_STATUSES = ("success", "failed")


def in_list(column: str, values) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


# Target columns and types per table, plus the row-level rules that send a row to quarantine
# (reason -> SQL condition that is TRUE when the row is BAD) and warn-only expectations
# (name -> SQL condition that is TRUE when the row is GOOD).
TABLES = {
    "categories": {
        "key": "category_id",
        "columns": {"category_id": "BIGINT", "name": "STRING", "parent_category_id": "BIGINT"},
        "quarantine_if": {},
        "warn": {},
        "comment": "Product categories, two-level hierarchy (parent_category_id NULL = top level).",
    },
    "products": {
        "key": "product_id",
        "columns": {
            "product_id": "BIGINT",
            "name": "STRING",
            "brand": "STRING",
            "category_id": "BIGINT",
            "is_active": "BOOLEAN",
        },
        "quarantine_if": {},
        "warn": {},
        "comment": "Product catalogue. Prices are not here: the price at time of sale lives on order lines.",
    },
    "customers": {
        "key": "customer_id",
        "columns": {
            "customer_id": "BIGINT",
            "name": "STRING",
            "email": "STRING",
            "phone": "STRING",
            "city": "STRING",
            "country": "STRING",
            "loyalty_tier": "STRING",
            "updated_at": "TIMESTAMP",
        },
        "quarantine_if": {},
        "warn": {
            "valid_email": "email IS NULL OR email RLIKE '^[^@]+@[^@]+$'",
            "country_is_iso2": "country IS NULL OR length(country) = 2",
        },
        "comment": "Customers, current state. loyalty_tier is NULL before the source added the column.",
    },
    "orders": {
        "key": "order_id",
        "columns": {
            "order_id": "BIGINT",
            "customer_id": "BIGINT",
            "status": "STRING",
            "order_ts": "TIMESTAMP",
            "currency": "STRING",
        },
        "quarantine_if": {"invalid_status": f"NOT ({in_list('status', ORDER_STATUSES)})"},
        "warn": {"currency_is_thb": "currency = 'THB'"},
        "comment": "Order headers, current status.",
    },
    "order_items": {
        "key": "order_item_id",
        "columns": {
            "order_item_id": "BIGINT",
            "order_id": "BIGINT",
            "product_id": "BIGINT",
            "quantity": "INT",
            "unit_price": "DECIMAL(12,2)",
            "discount_amount": "DECIMAL(12,2)",
        },
        "quarantine_if": {
            "non_positive_quantity": "quantity <= 0",
            "negative_price_or_discount": "unit_price < 0 OR discount_amount < 0",
            "discount_exceeds_line": "discount_amount > quantity * unit_price",
        },
        "warn": {},
        "comment": "Order lines with the price agreed at time of sale.",
    },
    "payments": {
        "key": "payment_id",
        "columns": {
            "payment_id": "BIGINT",
            "order_id": "BIGINT",
            "method": "STRING",
            "amount": "DECIMAL(12,2)",
            "status": "STRING",
            "paid_ts": "TIMESTAMP",
        },
        "quarantine_if": {
            "amount_not_a_valid_number": "amount IS NULL",
            "negative_amount": "amount < 0",
            "invalid_status": f"NOT ({in_list('status', PAYMENT_STATUSES)})",
        },
        "warn": {},
        "comment": "Payment attempts (successful and failed). amount arrives as text and is cast to DECIMAL.",
    },
}

METADATA = ["_event_ts", "_is_deleted", "_source_file", "_ingest_ts"]


# --------------------------------------------------------------------------- quarantine (one table, many flows)

dp.create_streaming_table(
    name=silver_name("silver_quarantine"),
    comment="Rows that failed a data-quality rule in silver (see docs/dq-spec.md). Never silently dropped.",
    table_properties={"quality": "silver"},
)


def define_table(table: str, spec: dict) -> None:
    key, columns = spec["key"], spec["columns"]
    changes_view, valid_view = f"{table}_changes", f"{table}_valid"

    @dp.temporary_view(name=changes_view, comment=f"Flattened, typed, deduplicated change events for {table}.")
    @dp.expect("no_rescued_data", "_rescued_data IS NULL")
    def changes():
        bronze = spark.readStream.table(f"bronze_{table}")
        # 'before' is only a struct once the table has seen an update or delete; until then Auto Loader
        # infers it as an always-NULL string (e.g. payments, which are insert-only).
        struct_images = [c for c in ("after", "before") if isinstance(bronze.schema[c].dataType, T.StructType)]
        available = {f for c in struct_images for f in bronze.schema[c].dataType.fieldNames()}
        # A delete has no 'after': take the values from 'before'.
        row = F.coalesce(*[F.col(c) for c in struct_images]) if len(struct_images) > 1 else F.col(struct_images[0])
        typed = [
            # try_cast: a value that can't be cast becomes NULL (and then fails a rule) instead of failing the run
            (F.expr(f"try_cast(_row.{c} AS {t})") if c in available else F.lit(None).cast(t)).alias(c)
            for c, t in columns.items()
        ]
        df = (
            bronze.withColumn("_row", row)
            .withColumn("_dedupe_key", F.col(f"_row.{key}"))
            # At-least-once delivery: an exact re-delivery has the same key, event time and op.
            # No watermark, so dedupe state grows with the data. Fine at this volume (see dq-spec.md).
            .dropDuplicates(["_dedupe_key", "ts_ms", "op"])
            .select(
                *typed,
                "op",
                "ts_ms",
                F.timestamp_millis("ts_ms").alias("_event_ts"),
                (F.col("op") == "d").alias("_is_deleted"),
                "_source_file",
                "_ingest_ts",
                "_rescued_data",
                F.to_json(F.struct("op", "ts_ms", "before", "after")).alias("_raw_payload"),
            )
        )
        rules = {
            "null_primary_key": f"{key} IS NULL",
            "null_event_ts": "ts_ms IS NULL",
            "invalid_op": "op IS NULL OR op NOT IN ('c', 'u', 'd', 'r')",
            **spec["quarantine_if"],
        }
        failures = [F.when(F.expr(f"coalesce({cond}, false)"), F.lit(reason)) for reason, cond in rules.items()]
        return df.withColumn("_dq_errors", F.filter(F.array(*failures), lambda x: x.isNotNull()))

    def valid():
        return (
            spark.readStream.table(changes_view)
            .filter(F.size("_dq_errors") == 0)
            .select(*columns, *METADATA)
        )

    if spec["warn"]:  # warn-only rules: rows are kept, violations are counted in the event log
        valid = dp.expect_all(spec["warn"])(valid)
    dp.temporary_view(name=valid_view, comment=f"{table} change events that passed every quarantine rule.")(valid)

    target = silver_name(f"silver_{table}")
    dp.create_streaming_table(
        name=target,
        comment=f"Silver, current state (SCD1). {spec['comment']} Deleted rows are kept with _is_deleted = true.",
        table_properties={"quality": "silver"},
    )
    dp.create_auto_cdc_flow(
        target=target,
        source=valid_view,
        keys=[key],
        sequence_by="_event_ts",
        stored_as_scd_type=1,
    )

    @dp.append_flow(target=silver_name("silver_quarantine"), name=f"quarantine_{table}")
    def quarantine():
        return (
            spark.readStream.table(changes_view)  # noqa: F821
            .filter(F.size("_dq_errors") > 0)
            .select(
                F.lit(table).alias("source_table"),
                F.array_join("_dq_errors", ", ").alias("reason"),
                F.col(key).cast("STRING").alias("record_key"),
                "op",
                "_event_ts",
                F.col("_raw_payload").alias("raw_payload"),
                "_source_file",
                "_ingest_ts",
            )
        )


for _table, _spec in TABLES.items():
    define_table(_table, _spec)


# --------------------------------------------------------------------------- history tables

dp.create_streaming_table(
    name=silver_name("silver_customers_history"),
    comment=(
        "Silver, full customer history (SCD2): one row per version, valid from __START_AT until __END_AT "
        "(NULL = current). Source for gold dim_customer."
    ),
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target=silver_name("silver_customers_history"),
    source="customers_valid",
    keys=["customer_id"],
    sequence_by="_event_ts",
    stored_as_scd_type=2,
    # Bookkeeping columns change on every event; they must not create new versions on their own.
    track_history_except_column_list=["updated_at", "_event_ts", "_source_file", "_ingest_ts"],
)


@dp.materialized_view(
    name=silver_name("silver_order_status_history"),
    comment=(
        "Silver, when each order first reached each status (one row per order and status). "
        "Source for gold fact_order_lifecycle."
    ),
    table_properties={"quality": "silver"},
)
def order_status_history():
    events = spark.read.table("bronze_orders")
    return (
        events.filter(F.col("op").isin("c", "u"))
        .select(
            F.col("after.order_id").alias("order_id"),
            F.col("after.status").alias("status"),
            F.timestamp_millis("ts_ms").alias("status_ts"),
        )
        # same quarantine rules as silver_orders: no key, unknown status
        .filter(F.col("order_id").isNotNull() & F.col("status").isin(*ORDER_STATUSES))
        .groupBy("order_id", "status")
        .agg(F.min("status_ts").alias("status_ts"))
    )
