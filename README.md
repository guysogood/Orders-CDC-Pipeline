# Orders CDC Pipeline on Databricks

This pipeline turns a simulated e-commerce database's **change data capture (CDC) feed** into a tested, analyst-ready **Kimball star schema**, using a medallion architecture on Databricks. The feed is deliberately messy: duplicates, late and out-of-order events, a delete arriving before its create, schema drift and malformed records. The project shows how each problem is handled, and proves it by reconciling the output with the true source data.

It's a portfolio project for data engineering, built on **Databricks Free Edition**. Its focus is **data modeling** and **pipeline correctness**.

```mermaid
flowchart LR
    G["Python generator<br/>(Faker, seeded)"] -->|"Debezium-style JSON<br/>+ ground-truth log"| V[("UC Volume<br/>raw.landing")]
    V -->|Auto Loader| B["Bronze<br/>6 append-only<br/>streaming tables"]
    B -->|"dedupe · cast · DQ rules"| Q["silver_quarantine"]
    B -->|"AUTO CDC (SCD1 / SCD2)"| S["Silver<br/>current state +<br/>customer & status history"]
    S -->|materialized views| GD["Gold star schema<br/>5 dimensions · 4 facts"]
    GD --> DQ["dq_checks<br/>T1–T11"]
    DQ --> D["Pipeline-health<br/>dashboard"]
    Q --> D
```

Everything (pipeline, job, dashboard) is deployed as code with a **Declarative Automation Bundle** from a Git folder, and runs on serverless compute.

---

## What it demonstrates

| Topic | Where |
|---|---|
| **CDC done right:** sequencing by event time, so late or out-of-order events never overwrite newer data; soft deletes; idempotent reruns | `silver.py`, AUTO CDC with `sequence_by` |
| **Dimensional modeling:** declared grains, conformed and role-playing dimensions, degenerate keys, transaction, accumulating-snapshot and periodic-snapshot facts | [star-schema.md](docs/star-schema.md), [grain-declarations.md](docs/grain-declarations.md) |
| **SCD2 with point-in-time joins:** each order links to the customer as they were on the order day; gaps-and-islands collapses versions that only changed SCD1 attributes | `gold.py` → `dim_customer` |
| **Deterministic surrogate keys** (`xxhash64`) and **unknown members** (−1) that let facts self-heal | [ADR-004](docs/adr/004-unknown-vs-inferred-member.md), [ADR-006](docs/adr/006-surrogate-keys.md) |
| **Schema evolution:** a new column (`loyalty_tier`) appears mid-stream and the pipeline adapts | Auto Loader `addNewColumns` |
| **Data quality:** row rules → quarantine (never dropped silently); table checks → history table and alerts | [dq-spec.md](docs/dq-spec.md), `src/dq/dq_checks.py` |
| **Testing against ground truth:** the generator logs every injected anomaly and keeps the true source state | `tests/` |
| **Operations:** orchestrated job, retries, failure email, runbook, pipeline-health dashboard, failure drill | [runbook.md](docs/runbook.md) |
| **Governance:** PII column masks, tags, lineage, layer-based access | `src/governance/setup_governance.py` |

## Results (dev, as of simulated day 2026-03-08)

| Check | Result |
|---|---|
| Silver vs. the true source state, row by row, all 6 tables (`tests/scenario/reconcile_silver.py`) | ✅ Identical, apart from events still in flight |
| Quarantine vs. injected malformed records (by rule) | ✅ Counts match exactly |
| Gold revenue vs. Silver revenue | ✅ Equal to the cent: 563,823,449.73 THB |
| Table-level DQ checks T1–T11 | ✅ 10/10 pass on normal days |
| Failure drill: 20% malformed records | ✅ T11 measured 17.0% quarantine, the job failed and the email alert arrived; other layers kept flowing |
| Generator unit tests | ✅ 15/15, including "same seed → byte-identical files" and "replaying the feed rebuilds the source state" |

Data volume: 19,865 orders, 36,090 order lines and 4,906 customers (10,871 SCD2 versions), plus 1,228 quarantined records across 67 simulated days.

An example the model gets right: **revenue by loyalty tier as of the time of purchase** is a plain star join, because `fact_order_items.customer_key` already points at the customer version valid on the order day. Orders placed before the tier column existed stay `unknown`, even though those customers have a tier today.

```sql
SELECT c.loyalty_tier, sum(f.net_amount) AS revenue
FROM gold.fact_order_items f
JOIN gold.dim_customer c ON c.customer_key = f.customer_key
WHERE NOT f.is_cancelled
GROUP BY 1;
```

More queries, including the fan-out trap and how to fix it: [`business_questions.sql`](orders_cdc/src/analysis/business_questions.sql).

---

## Repository layout

```
docs/                          design: ERD, grains, star schema, data dictionary, DQ spec, runbook, ADRs
orders_cdc/                    the Databricks bundle
├── databricks.yml             targets dev / prod (catalogs orders_dev / orders_prod), variables
├── resources/                 pipeline, daily job, dashboard (YAML)
├── src/
│   ├── generator/generate.py  simulated CDC feed with injected anomalies + ground truth
│   ├── orders_cdc_etl/transformations/
│   │   ├── bronze.py          Auto Loader → 6 bronze streaming tables
│   │   ├── silver.py          dedupe, cast, DQ rules, quarantine, AUTO CDC, history tables
│   │   └── gold.py            star schema (materialized views)
│   ├── dq/dq_checks.py        table-level checks T1–T11
│   ├── governance/            mask functions, tags, grants (idempotent)
│   ├── dashboards/            pipeline-health dashboard
│   └── analysis/              business-question SQL
└── tests/
    ├── test_generator.py      unit tests (local, pytest)
    └── scenario/reconcile_silver.py   silver == true source state (runs on Databricks)
```

## How to run it

**Prerequisites:**
- a Databricks workspace (Free Edition works)
- this repo cloned as a **Git folder** in the workspace

1. **Create the catalogs and landing Volume** (once, in the SQL editor; repeat with `orders_prod`):
   ```sql
   CREATE CATALOG IF NOT EXISTS orders_dev;
   CREATE SCHEMA IF NOT EXISTS orders_dev.raw;
   CREATE SCHEMA IF NOT EXISTS orders_dev.bronze;
   CREATE SCHEMA IF NOT EXISTS orders_dev.silver;
   CREATE SCHEMA IF NOT EXISTS orders_dev.gold;
   CREATE SCHEMA IF NOT EXISTS orders_dev.ops;
   CREATE VOLUME IF NOT EXISTS orders_dev.raw.landing;
   ```
2. **Create the `pii_readers` group** (Settings → Identity and access → Groups). Optionally also create `analysts` and `data_engineers`.
3. **Deploy the bundle:** open `orders_cdc/databricks.yml` → Deployments panel → target `dev` → **Deploy**. From a terminal, use `databricks bundle deploy -t dev` instead.
4. **Run governance** for the catalog. This creates the mask functions that Gold uses, so do it before the first pipeline run:
   ```bash
   databricks jobs submit --json '{"run_name":"governance","tasks":[{"task_key":"gov","environment_key":"default","spark_python_task":{"python_file":"/Workspace/Users/<you>/<git-folder>/orders_cdc/src/governance/setup_governance.py","parameters":["--catalog","orders_dev","--env","dev"]}}],"environments":[{"environment_key":"default","spec":{"environment_version":"5"}}]}'
   ```
5. **Run the `orders_cdc_daily` job.** The first run builds 60 days of history; each later run adds one simulated day. Job parameters control volume and mess: `rate`, `duplicate_pct`, `late_pct`, `malformed_pct`, `inject_drift`.
6. **Verify:** run `tests/scenario/reconcile_silver.py --catalog orders_dev --landing /Volumes/orders_dev/raw/landing` the same way as step 4. It prints `RECONCILIATION PASSED`.

**Local unit tests:**
```bash
cd orders_cdc && pip install faker==40.63.0 pytest ruff && pytest tests/test_generator.py && ruff check .
```

## Design decisions

| ADR | Decision |
|---|---|
| [000](docs/adr/000-free-edition-constraints.md) | Free Edition: dev and prod are catalogs in one workspace, one pipeline, serverless only; what was tested and what isn't available |
| [001](docs/adr/001-scd2-customer-location-and-tier.md) | SCD2 on customer city, country, tier; SCD1 on name, email, phone |
| [002](docs/adr/002-order-line-grain.md) | Sales fact at order-line grain |
| [003](docs/adr/003-prices-in-the-fact.md) | Prices live in the fact, not the product dimension |
| [004](docs/adr/004-unknown-vs-inferred-member.md) | Unknown member (−1) + recomputed Gold instead of inferred members |
| [005](docs/adr/005-cancellations-and-deletes.md) | Cancellation flag, soft deletes in Silver, reversing entries for future refunds |
| [006](docs/adr/006-surrogate-keys.md) | Deterministic `xxhash64` surrogate keys |

Also documented: [source ERD](docs/erd-source.md), [business questions → model](docs/business-questions.md), [grain declarations](docs/grain-declarations.md), [star schema](docs/star-schema.md), [data dictionary](docs/data-dictionary.md), [DQ spec](docs/dq-spec.md), [runbook](docs/runbook.md) and the [original project plan](docs/project-plan.md).

## Operations
- **Job:** `orders_cdc_daily` runs `generate → refresh_pipeline → dq_checks`.
  - Retries on infrastructure failures; none on data checks.
  - One run at a time (extra runs queue).
  - Email on failure.
  - Daily schedule, paused by default.
- **Monitoring:** the pipeline event log is published to `ops.pipeline_event_log` and DQ results to `ops.dq_results`. Both feed the **pipeline-health dashboard**: freshness, quarantine rate with its alert line, rows per layer, update history, DQ results.
- **When something fails:** see the [runbook](docs/runbook.md). Note that a CANCELED update followed by a `SCHEMA_CHANGE` restart is **normal**: it's Auto Loader adapting to a new column.

## Known limitations (Databricks Free Edition)
- **No service principals or account console.** Prod runs as a user.
- **No account-level groups.** Unity Catalog `GRANT`s to groups can't be applied. The governance script declares them and reports them as skipped. Column masks still work, because they check workspace groups with `is_member()`.
- **One workspace.** dev and prod are separated by catalog, not by workspace.
- **Daily compute quota.** Data volumes are kept small, and runs happen on demand.

---
