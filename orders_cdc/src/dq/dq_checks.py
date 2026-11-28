"""Table-level data-quality checks (docs/dq-spec.md, T1-T11), run after every pipeline refresh.

Row-level rules are enforced inside the pipeline (expectations + quarantine). The checks here need
whole tables: uniqueness, SCD2 consistency, reconciliation, freshness and rates.

Every result is appended to <catalog>.<ops_schema>.dq_results (for the pipeline-health dashboard).
If any check fails, the task raises at the end, which fails the job run and sends the failure email.

T9 (row-count reconciliation against the source) is covered by tests/scenario/reconcile_silver.py,
which compares silver with the generator's true state row by row.
"""

import argparse
from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark.sql import SparkSession


@dataclass
class Check:
    check_id: str
    dimension: str
    description: str
    sql: str  # returns one row with a numeric column `measured`, optionally a string column `details`
    comparison: str  # "<=" or "<"
    threshold: float


def checks(b: str, s: str, g: str) -> list[Check]:
    return [
        Check(
            "T1",
            "uniqueness",
            "One current dim_customer row per customer_id",
            f"""SELECT count(*) - count(DISTINCT customer_id) AS measured
                FROM {g}.dim_customer WHERE is_current AND customer_key <> -1""",
            "<=",
            0,
        ),
        Check(
            "T2",
            "uniqueness",
            "No duplicate order lines in fact_order_items",
            f"SELECT count(*) - count(DISTINCT order_item_id) AS measured FROM {g}.fact_order_items",
            "<=",
            0,
        ),
        Check(
            "T3",
            "uniqueness",
            "Surrogate keys unique in every dimension (also catches xxhash64 collisions)",
            f"""SELECT (SELECT count(*) - count(DISTINCT customer_key) FROM {g}.dim_customer)
                     + (SELECT count(*) - count(DISTINCT product_key) FROM {g}.dim_product)
                     + (SELECT count(*) - count(DISTINCT payment_method_key) FROM {g}.dim_payment_method)
                     + (SELECT count(*) - count(DISTINCT date_key) FROM {g}.dim_date) AS measured""",
            "<=",
            0,
        ),
        Check(
            "T4",
            "consistency",
            "dim_customer SCD2 ranges have no gaps, overlaps or empty ranges",
            f"""WITH r AS (
                  SELECT valid_from, valid_to,
                         lead(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS next_from
                  FROM {g}.dim_customer WHERE customer_key <> -1)
                SELECT count_if((next_from IS NOT NULL AND valid_to <> next_from) OR valid_from >= valid_to)
                       AS measured FROM r""",
            "<=",
            0,
        ),
        Check(
            "T5",
            "completeness",
            "Share of fact rows pointing at an unknown (-1) dimension member",
            f"""SELECT (SELECT count_if(customer_key = -1 OR product_key = -1) FROM {g}.fact_order_items)
                       / (SELECT greatest(count(*), 1) FROM {g}.fact_order_items) AS measured""",
            "<",
            0.01,
        ),
        Check(
            "T6",
            "consistency",
            "Order total in fact_order_lifecycle = sum of its order lines",
            f"""WITH l AS (SELECT order_id, sum(net_amount) AS lines FROM {g}.fact_order_items GROUP BY order_id)
                SELECT count_if(abs(f.order_net_amount - coalesce(l.lines, 0)) > 0.005) AS measured
                FROM {g}.fact_order_lifecycle f LEFT JOIN l USING (order_id)""",
            "<=",
            0,
        ),
        Check(
            "T7",
            "consistency",
            "Share of orders whose successful payments exceed the order total (tolerates late events still in flight)",
            f"""WITH p AS (SELECT order_id, sum(amount) AS paid FROM {g}.fact_payments
                           WHERE is_successful GROUP BY order_id)
                SELECT count_if(p.paid > f.order_net_amount + 0.005) / greatest(count(*), 1) AS measured
                FROM {g}.fact_order_lifecycle f LEFT JOIN p USING (order_id)""",
            "<",
            0.005,
        ),
        Check(
            "T8",
            "reconciliation",
            "Gold revenue = silver revenue (non-cancelled, non-deleted lines)",
            f"""SELECT abs(
                  (SELECT coalesce(sum(net_amount), 0) FROM {g}.fact_order_items WHERE NOT is_cancelled)
                - (SELECT coalesce(sum(i.quantity * i.unit_price - i.discount_amount), 0)
                   FROM {s}.silver_order_items i LEFT JOIN {s}.silver_orders o USING (order_id)
                   WHERE NOT i._is_deleted AND coalesce(o.status, '') <> 'cancelled')) AS measured""",
            "<",
            0.01,
        ),
        Check(
            "T10",
            "timeliness",
            "Hours since silver last ingested new data (real clock, not simulated time)",
            f"""SELECT (unix_timestamp(current_timestamp()) - unix_timestamp(max(_ingest_ts))) / 3600.0 AS measured
                FROM {s}.silver_orders""",
            "<",
            24,
        ),
        Check(
            "T11",
            "validity",
            "Quarantine rate of the latest arrival day (quarantined rows / ingested rows)",
            f"""WITH latest AS (SELECT max(arrival_date) AS d FROM {b}.bronze_orders),
                ingested AS (
                  SELECT count(*) AS n FROM (
                    SELECT arrival_date FROM {b}.bronze_orders UNION ALL
                    SELECT arrival_date FROM {b}.bronze_order_items UNION ALL
                    SELECT arrival_date FROM {b}.bronze_payments UNION ALL
                    SELECT arrival_date FROM {b}.bronze_customers UNION ALL
                    SELECT arrival_date FROM {b}.bronze_products UNION ALL
                    SELECT arrival_date FROM {b}.bronze_categories) b
                  WHERE b.arrival_date = (SELECT d FROM latest)),
                quarantined AS (
                  SELECT count(*) AS n FROM {s}.silver_quarantine
                  WHERE _source_file LIKE concat('%arrival_date=', (SELECT d FROM latest), '/%'))
                SELECT (SELECT n FROM quarantined) / greatest((SELECT n FROM ingested), 1) AS measured,
                       concat('arrival_date=', (SELECT d FROM latest)) AS details""",
            "<",
            0.05,
        ),
    ]


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--bronze-schema", default="bronze")
    p.add_argument("--silver-schema", default="silver")
    p.add_argument("--gold-schema", default="gold")
    p.add_argument("--ops-schema", default="ops")
    p.add_argument("--run-id", default="manual")
    args = p.parse_args(argv)

    spark = SparkSession.builder.getOrCreate()
    c = args.catalog
    s, g, ops = f"{c}.{args.silver_schema}", f"{c}.{args.gold_schema}", f"{c}.{args.ops_schema}"
    checked_at = datetime.now(UTC)

    results = []
    for chk in checks(f"{c}.{args.bronze_schema}", s, g):
        row = spark.sql(chk.sql).collect()[0].asDict()
        measured = float(row["measured"]) if row["measured"] is not None else None
        passed = measured is not None and (
            measured <= chk.threshold if chk.comparison == "<=" else measured < chk.threshold
        )
        results.append(
            (
                str(args.run_id),
                checked_at,
                chk.check_id,
                chk.dimension,
                chk.description,
                measured,
                chk.comparison,
                float(chk.threshold),
                passed,
                row.get("details"),
            )
        )
        print(
            f"{'PASS' if passed else 'FAIL'} {chk.check_id:4s} {measured!s:>24} {chk.comparison} {chk.threshold:<8} "
            f"{chk.description}"
        )

    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {ops}.dq_results (
              run_id STRING COMMENT 'Job run id, or manual',
              checked_at TIMESTAMP COMMENT 'When the checks ran (UTC)',
              check_id STRING COMMENT 'Check id from docs/dq-spec.md',
              dimension STRING COMMENT 'Data-quality dimension',
              description STRING COMMENT 'What the check measures',
              measured DOUBLE COMMENT 'Measured value',
              comparison STRING COMMENT 'How measured is compared with threshold',
              threshold DOUBLE COMMENT 'Pass threshold',
              passed BOOLEAN COMMENT 'True if the check passed',
              details STRING COMMENT 'Extra context, e.g. the arrival day checked')
            COMMENT 'History of table-level data-quality checks (src/dq/dq_checks.py).'"""
    )
    schema = (
        "run_id STRING, checked_at TIMESTAMP, check_id STRING, dimension STRING, description STRING, "
        "measured DOUBLE, comparison STRING, threshold DOUBLE, passed BOOLEAN, details STRING"
    )
    spark.createDataFrame(results, schema=schema).write.mode("append").saveAsTable(f"{ops}.dq_results")

    failed = [r[2] for r in results if not r[8]]
    print(
        f"{len(results) - len(failed)}/{len(results)} checks passed"
        + (f"; FAILED: {', '.join(failed)}" if failed else "")
    )
    return 1 if failed else 0


if __name__ == "__main__":
    # Only raise on failure: Databricks marks a task failed on any SystemExit, even exit code 0.
    if main() != 0:
        raise SystemExit("Data-quality checks failed, see the task output and docs/runbook.md")
