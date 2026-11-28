"""Bronze: raw change events, exactly as they arrived.

One append-only streaming table per source table, fed by Auto Loader from the
landing Volume (<landing_path>/<table>/arrival_date=YYYY-MM-DD/batch_NNNNN.json).

Rules for this layer (see docs/project-plan.md, section 2):
- Nothing is cleaned, deduplicated or dropped. Duplicates, late events and malformed
  records are kept, so silver can always be rebuilt by replaying bronze.
- Schema evolution is on: new fields (e.g. loyalty_tier) are added as columns.
- Anything that doesn't fit the schema lands in _rescued_data instead of being lost.
- Metadata columns record where and when each row came from.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")

SOURCE_TABLES = {
    "categories": "Category hierarchy (two levels).",
    "products": "Product catalogue.",
    "customers": "Customer master data. loyalty_tier appears after the schema change.",
    "orders": "Order headers and status changes.",
    "order_items": "Order lines. Lines can be hard-deleted shortly after the order is placed.",
    "payments": "Payment attempts. amount arrives as a string.",
}


def define_bronze_table(source_table: str, description: str) -> None:
    @dp.table(
        name=f"bronze_{source_table}",
        comment=f"Bronze, raw CDC events for source table '{source_table}', append-only. {description}",
        table_properties={"quality": "bronze", "source_table": source_table},
    )
    def bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("cloudFiles.partitionColumns", "arrival_date")
            # The generator writes *.json.tmp and renames when complete; only pick up finished files.
            .option("pathGlobFilter", "*.json")
            .load(f"{LANDING_PATH}/{source_table}/")
            # Keep every column as it arrived (including any new top-level field), then add metadata.
            .select(
                "*",
                F.col("_metadata.file_path").alias("_source_file"),
                F.col("_metadata.file_modification_time").alias("_file_modified_ts"),
                F.current_timestamp().alias("_ingest_ts"),
            )
            .withColumn("arrival_date", F.col("arrival_date").cast("date"))
        )


for _table, _description in SOURCE_TABLES.items():
    define_bronze_table(_table, _description)
