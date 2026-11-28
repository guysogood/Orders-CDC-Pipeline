"""Scenario test: silver current state == the source database's true state.

The generator keeps the true contents of the simulated source database in
<landing>/_state/state.json. After the pipeline has processed every arrived file,
each silver_<table> (rows with _is_deleted = false) must equal that state exactly,
whatever duplicates, late / out-of-order events, early deletes and malformed rows
were injected on the way.

Excluded on both sides: keys with events still held back as "late" (they haven't
arrived yet, so silver can't know about them).

Run on Databricks (job task or one-time run):
    reconcile_silver.py --catalog orders_dev --landing /Volumes/orders_dev/raw/landing
Raises SystemExit(1) on any mismatch.
"""

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KEYS = {
    "categories": "category_id",
    "products": "product_id",
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}
COLUMNS = {
    "categories": {"category_id": "BIGINT", "name": "STRING", "parent_category_id": "BIGINT"},
    "products": {
        "product_id": "BIGINT",
        "name": "STRING",
        "brand": "STRING",
        "category_id": "BIGINT",
        "is_active": "BOOLEAN",
    },
    "customers": {
        "customer_id": "BIGINT",
        "name": "STRING",
        "email": "STRING",
        "phone": "STRING",
        "city": "STRING",
        "country": "STRING",
        "loyalty_tier": "STRING",
        "updated_at": "TIMESTAMP",
    },
    "orders": {
        "order_id": "BIGINT",
        "customer_id": "BIGINT",
        "status": "STRING",
        "order_ts": "TIMESTAMP",
        "currency": "STRING",
    },
    "order_items": {
        "order_item_id": "BIGINT",
        "order_id": "BIGINT",
        "product_id": "BIGINT",
        "quantity": "INT",
        "unit_price": "DECIMAL(12,2)",
        "discount_amount": "DECIMAL(12,2)",
    },
    "payments": {
        "payment_id": "BIGINT",
        "order_id": "BIGINT",
        "method": "STRING",
        "amount": "DECIMAL(12,2)",
        "status": "STRING",
        "paid_ts": "TIMESTAMP",
    },
}


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--silver-schema", default="silver")
    p.add_argument("--landing", required=True)
    args = p.parse_args(argv)

    spark = SparkSession.builder.getOrCreate()
    with open(f"{args.landing}/_state/state.json") as f:
        state = json.load(f)

    pending = {}
    for e in state["deferred"]:
        table = e["source"]["table"]
        row = e["after"] if e["after"] is not None else e["before"]
        pending.setdefault(table, set()).add(row.get(KEYS[table]))

    failed = False
    print(f"state after batch {state['next_batch'] - 1}; {len(state['deferred'])} events still in flight")
    for table, cols in COLUMNS.items():
        key = KEYS[table]
        skip = {k for k in pending.get(table, set()) if k is not None}

        def as_text(v):
            if v is None:
                return None
            return str(v).lower() if isinstance(v, bool) else str(v)

        truth_rows = [
            tuple(as_text(row.get(c)) for c in cols)  # loyalty_tier is absent before the drift -> NULL
            for k, row in state["data"][table].items()
            if int(k) not in skip
        ]
        # Build with every column as STRING, then cast exactly like silver does.
        truth = spark.createDataFrame(truth_rows, schema=", ".join(f"{c} STRING" for c in cols)).select(
            *[F.expr(f"try_cast({c} AS {t})").alias(c) for c, t in cols.items()]
        )

        silver_all = spark.read.table(f"{args.catalog}.{args.silver_schema}.silver_{table}")
        silver_all = silver_all.filter(~F.col(key).isin(list(skip))) if skip else silver_all
        silver = silver_all.filter(~F.col("_is_deleted")).select(*cols)

        missing = truth.exceptAll(silver)  # in the source, not (or different) in silver
        extra = silver.exceptAll(truth)  # in silver, not (or different) in the source
        n_missing, n_extra = missing.count(), extra.count()
        deleted_but_alive = (
            silver_all.filter(F.col("_is_deleted")).select(key).join(truth.select(key), key, "inner").count()
        )
        dupes = silver_all.groupBy(key).count().filter("count > 1").count()
        ok = n_missing == 0 and n_extra == 0 and deleted_but_alive == 0 and dupes == 0
        failed |= not ok
        print(
            f"{'OK  ' if ok else 'FAIL'} {table:12s} truth={len(truth_rows):6d} silver_live={silver.count():6d} "
            f"missing_or_different={n_missing} extra_or_different={n_extra} "
            f"deleted_but_in_source={deleted_but_alive} duplicate_keys={dupes} in_flight_skipped={len(skip)}"
        )
        if not ok:
            missing.show(5, truncate=False)
            extra.show(5, truncate=False)

    print("RECONCILIATION", "FAILED" if failed else "PASSED")
    return 1 if failed else 0


if __name__ == "__main__":
    # Only raise on failure: Databricks marks a task failed on any SystemExit, even exit code 0.
    if main() != 0:
        raise SystemExit(1)
