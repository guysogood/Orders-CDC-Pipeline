"""Governance for one environment: mask functions, tags and grants. Idempotent: safe to rerun.

    setup_governance.py --catalog orders_dev  --env dev
    setup_governance.py --catalog orders_prod --env prod

Run it once per environment, and again after changing it. Run it BEFORE the first pipeline run in a new
environment: gold.dim_customer applies the mask functions created here.

Access model (docs/adr/000-free-edition-constraints.md):
- Layer-based access: analysts read gold only; bronze and silver hold raw PII and are for engineers.
- Column masks on email and phone in gold: visible only to members of the pii_readers group.
- Free Edition has only workspace-local groups. Masks can check them (is_member), but Unity Catalog
  GRANTs need account-level groups. Grants that can't be applied are reported and skipped, not failed,
  so the same script works unchanged on a full Databricks account.
"""

import argparse

from pyspark.sql import SparkSession

PII_READERS = "pii_readers"
ANALYSTS = "analysts"
ENGINEERS = "data_engineers"

PII_COLUMNS = {
    # table (relative to catalog) -> {column: tag value}
    "gold.dim_customer": {"email": "email", "phone": "phone"},
    "silver.silver_customers": {"email": "email", "phone": "phone"},
    "silver.silver_customers_history": {"email": "email", "phone": "phone"},
}
GOLD_TABLES = [
    "dim_customer",
    "dim_product",
    "dim_date",
    "dim_payment_method",
    "dim_order_status",
    "fact_order_items",
    "fact_payments",
    "fact_order_lifecycle",
    "fact_daily_order_backlog",
]


def statements(catalog: str, env: str) -> list[tuple[str, str]]:
    c = catalog
    stmts = [
        (
            "mask function: email",
            f"""CREATE OR REPLACE FUNCTION {c}.ops.mask_email(email STRING)
                RETURNS STRING
                COMMENT 'Column mask: full email for members of {PII_READERS}, otherwise s***@domain'
                RETURN CASE WHEN is_member('{PII_READERS}') THEN email
                            WHEN email IS NULL THEN NULL
                            ELSE concat(left(email, 1), '***@', split_part(email, '@', 2)) END""",
        ),
        (
            "mask function: phone",
            f"""CREATE OR REPLACE FUNCTION {c}.ops.mask_phone(phone STRING)
                RETURNS STRING
                COMMENT 'Column mask: full phone for members of {PII_READERS}, otherwise last 4 digits only'
                RETURN CASE WHEN is_member('{PII_READERS}') THEN phone
                            WHEN phone IS NULL THEN NULL
                            ELSE concat('***-***-', right(phone, 4)) END""",
        ),
    ]
    # Tags (only on tables that exist; the pipeline creates them).
    for t in GOLD_TABLES:
        stmts.append((f"tags: gold.{t}", f"ALTER TABLE {c}.gold.{t} SET TAGS ('layer' = 'gold', 'domain' = 'sales')"))
    for table, cols in PII_COLUMNS.items():
        for col, kind in cols.items():
            stmts.append(
                (f"pii tag: {table}.{col}", f"ALTER TABLE {c}.{table} ALTER COLUMN {col} SET TAGS ('pii' = '{kind}')")
            )

    # Grants. Engineers own every environment; analysts read gold in prod only.
    stmts += [
        (f"grant: {ENGINEERS} all on catalog", f"GRANT ALL PRIVILEGES ON CATALOG {c} TO `{ENGINEERS}`"),
    ]
    if env == "prod":
        stmts += [
            (f"grant: {ANALYSTS} use catalog", f"GRANT USE CATALOG ON CATALOG {c} TO `{ANALYSTS}`"),
            (f"grant: {ANALYSTS} read gold", f"GRANT USE SCHEMA, SELECT ON SCHEMA {c}.gold TO `{ANALYSTS}`"),
        ]
    return stmts


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--env", choices=["dev", "prod"], required=True)
    args = p.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()

    applied, skipped, failed = 0, [], []
    for label, sql in statements(args.catalog, args.env):
        try:
            spark.sql(sql)
            applied += 1
            print(f"OK    {label}")
        except Exception as e:  # noqa: BLE001 - report every statement, then decide
            msg = str(e)
            if "PRINCIPAL_DOES_NOT_EXIST" in msg:
                skipped.append(label)
                print(f"SKIP  {label}: group is workspace-local, Unity Catalog grants need an account group")
            elif "TABLE_OR_VIEW_NOT_FOUND" in msg:
                skipped.append(label)
                print(f"SKIP  {label}: table doesn't exist yet (run the pipeline, then rerun this script)")
            else:
                failed.append(label)
                print(f"FAIL  {label}: {msg[:300]}")

    print(f"{applied} applied, {len(skipped)} skipped, {len(failed)} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    # Only raise on failure: Databricks marks a task failed on any SystemExit, even exit code 0.
    if main() != 0:
        raise SystemExit("Governance setup had failures, see the output above")
