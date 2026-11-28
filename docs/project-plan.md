# Post-Cert Project: Orders CDC Pipeline on Databricks

**Status:** planned, to build after passing the Databricks Certified Data Engineer Associate exam.
**Last updated:** 2026-11-26

**About the names in this document:** product names were checked against docs.databricks.com on 2026-11-26 (the Free Edition limitations page and the bundles-in-the-workspace pages). The exact AUTO CDC syntax still needs checking in the docs while writing the Silver code.

| Old name (from memory) | Current name |
|---|---|
| Delta Live Tables / declarative pipelines | **Lakeflow Spark Declarative Pipelines** (Python module `dlt` / `pyspark.pipelines`) |
| Workflows / jobs | **Lakeflow Jobs** |
| Databricks Asset Bundles | **Declarative Automation Bundles** (still `databricks.yml`, `databricks bundle ...`) |
| `APPLY CHANGES INTO` | **AUTO CDC** (`create_auto_cdc_flow` / `AUTO CDC INTO`; `sequence_by`, `apply_as_deletes`, `stored_as_scd_type`) |
| SQL dashboards | **AI/BI dashboards** (Lakeview) |

---

## Development environment (decided)

- **Workspace:** Databricks **Free Edition** (the workspace URL and login are kept out of the repo; CI reads them from GitHub Secrets).
- **Code lives in the workspace:** in a **Git folder** connected to the project's GitHub repo. Edit, commit, push and pull from the workspace.
- **Bundle authored and deployed from the workspace UI:** use Git folder → Create → Bundle (Lakeflow ETL pipeline template). Open in editor → Deployments panel to Deploy a target and to Run resources (▶). Dev deploys are source-linked, so they run the files in the Git folder directly.
- **CI/CD:** GitHub Actions running the Databricks CLI, authenticated with a token stored in GitHub Secrets. The workspace UI cannot deploy anywhere else, so automation goes through the CLI.

### Free Edition constraints and how the design handles them

| Limit | Design response |
|---|---|
| Serverless compute only, no custom clusters | All pipelines, jobs and notebooks run serverless; no cluster configs in the bundle |
| One active pipeline per pipeline type | **One** pipeline holds bronze, silver and gold, split across several source files |
| One workspace and one metastore per account, no account console | dev and prod are **two bundle targets in the same workspace**, with separate catalogs `orders_dev` and `orders_prod`; prod uses `mode: production` |
| Service principals probably unavailable | prod runs as the user; record this in an ADR as a production extension |
| Max 5 concurrent job tasks | Fine for generate → pipeline refresh → DQ checks |
| One SQL warehouse, 2X-Small | Enough for the dashboard and model-comparison queries at this data volume |
| Outbound internet limited to trusted domains | Test `%pip install faker` early; if it is blocked, write the generator with the Python standard library only |
| Daily fair-use compute quota (compute shuts down for the rest of the day if exceeded) | Small data volumes, compute on demand, no tight schedules |
| No support or SLA, non-commercial use only | Fine for a portfolio project |

Not covered by the limits page, so test in Phase 0: multiple catalogs, column masks and row filters, job email alerts, Volumes.

---

## Goal

Turn a stream of change events from a simulated e-commerce database into clean, analyst-ready tables, with the tests, deployment and monitoring a real data engineering team would have. A second goal is to practice the data modeling and data management fundamentals that data engineering interviews focus on.

## Scenario

An online store's operational database (customers, orders, payments) changes constantly. Analysts need accurate daily reports and customer history without querying the production database. The pipeline delivers that.

## Architecture

```
Python generator (Faker)
   -> change-event files (JSON) in a Unity Catalog Volume
   -> Bronze (Auto Loader, raw + metadata)
   -> Silver (dedupe, order, AUTO CDC updates/deletes, customer history, quality checks)
   -> Gold (star schema: facts + dimensions)
   -> AI/BI dashboard
```

Bronze, Silver and Gold run as one Lakeflow Spark Declarative Pipeline. Everything is deployed with a Declarative Automation Bundle from a workspace Git folder, and tested and promoted by GitHub Actions.

## Tool stack (scoped to what a data engineer does)

- Databricks: Auto Loader, Lakeflow Spark Declarative Pipelines, Lakeflow Jobs, Unity Catalog, Delta, AI/BI dashboards, Git folders
- Python + Faker: data generator
- Git + GitHub Actions: CI/CD
- Declarative Automation Bundles: deployment as code
- pytest + ruff: tests and linting

**Out of scope on purpose** (mention in the README as "production extensions"): real CDC with Debezium + Kafka, Terraform, streaming ingestion, an external BI tool, service-principal-run prod, a separate prod workspace.

---

## Components

### 1. Data generator
- Tables: customers, categories, products, orders, order_items, payments
- Initial load: a few thousand customers, tens of thousands of orders (kept small for the Free Edition quota)
- Ongoing changes: ~60% inserts, ~35% updates, ~5% deletes
- Debezium-style events: `op`, `ts_ms`, `before`, `after`, `source.table`
- Written as batch files to `/Volumes/<catalog>/raw/landing/<table>/<date>/`
- Injected mess: ~2% duplicates, out-of-order updates, late arrivals, a mid-run schema change (new column `loyalty_tier`), malformed records, a delete arriving before its create
- CLI flags: `--seed`, `--rate`, `--duplicate-pct`, `--inject-drift`
- Ground-truth log of everything injected, so tests can check how the pipeline handled it

### 2. Bronze
- Auto Loader ingests files incrementally, one bronze streaming table per source table
- Keep the raw payload untouched, plus metadata (`_source_file`, `_ingest_ts`)
- Schema evolution on, with `_rescued_data` for unexpected fields
- Append-only, so a full replay is always possible

### 3. Silver
- Deduplicate on primary key + event timestamp
- AUTO CDC with `sequence_by = event_ts`, so the newest event wins regardless of arrival order
- Apply inserts, updates and deletes through AUTO CDC (`apply_as_deletes` on `op = 'd'`)
- Cleaned entity tables (near-3NF, mirroring the source), a customer change history (AUTO CDC SCD2, or rebuilt from ordered events) and an order status history
- Data quality expectations: non-null keys, valid amounts, valid status values
- Quarantine table for failing rows, visible rather than silently dropped
- Type casting and standardisation

### 4. Gold (star schema; see "Data modeling and design")
- Dimensions: dim_customer (SCD2), dim_product, dim_date, dim_payment_method, dim_order_status
- Facts: fact_order_items, fact_payments, fact_order_lifecycle (accumulating snapshot), fact_daily_order_backlog (periodic snapshot)
- Clear names and column comments for analysts

### 5. Orchestration and monitoring
- One Lakeflow Job with task dependencies (generate → pipeline refresh → DQ checks), retries and email failure alerts
- Run on demand, or on an infrequent schedule to stay within the quota
- AI/BI dashboard on the pipeline event log: rows processed, rows quarantined, freshness
- Short runbook: what to check when each stage fails

### 6. Governance
- Separate dev and prod catalogs (`orders_dev`, `orders_prod`) in the same workspace
- Least-privilege grants. Prod would be run by a service principal; on Free Edition it is run by the user, and this is documented
- Column masking on PII fields (email, phone), if supported on Free Edition (test in Phase 0)
- Lineage visible from bronze to gold in Catalog Explorer

### 7. Testing and CI/CD
- Unit tests for the transformation logic (dedup, ordering, SCD2 boundaries). Put the logic in plain Python functions so pytest can run it without Spark
- Scenario tests driven by the ground-truth log (a notebook or job task):
  - The same event delivered twice → result unchanged
  - Updates out of order → latest wins
  - Delete event → row removed or closed correctly
  - New column appears → pipeline keeps running
  - Malformed record → lands in quarantine, run doesn't fail
  - Full reprocess from raw files → identical gold output
- GitHub Actions: on a PR, run `ruff`, `pytest` and `databricks bundle validate`; on merge to main, run `databricks bundle deploy -t prod` (dev is deployed from the workspace UI)

## Repo structure

```
/generator         data generator + tests
/pipelines         bronze.py, silver.py, gold.py (one pipeline)
/tests             unit and scenario tests
/resources         bundle config (job, pipeline, dashboard)
/docs              ERDs, data dictionary, grain declarations, ADRs, DQ spec, runbook, this plan
databricks.yml     bundle definition (dev, prod targets in one workspace)
.github/workflows  CI/CD
README.md
```

---

## Step-by-step build plan

### Phase 0: Setup and checks (½ day)
1. In the workspace, use Create → Git folder from the GitHub repo.
2. In the Git folder, use Create → Bundle with the Lakeflow ETL pipeline template. Deploy to dev once to confirm deploys work.
3. Edit `databricks.yml`: target `dev` (catalog `orders_dev`) and target `prod` (catalog `orders_prod`, `mode: production`).
4. In a notebook, test what Free Edition allows: creating two catalogs, creating a Volume, `%pip install faker`, a column-mask function, and job email alerts.
5. Record what is blocked as ADR-000, "Free Edition constraints".

**Done when:** an empty bundle deploys and the list of available features is known.

### Phase 1: Paper design (Week 0, no code)
6. Draw the source ERD.
7. Write the business questions.
8. Apply the Kimball four steps to each business process and write `grain-declarations.md`.
9. Draw the star schema.
10. Write the first ADRs: SCD2 on customer city and tier; order-line grain; prices in the fact; unknown vs. inferred member; reversing entries vs. soft deletes.
11. Write the first draft of `dq-spec.md`.

**Done when:** every business question maps to specific tables and columns.

### Phase 2: Generator (Week 1, first half)
12. Write `/generator/generate.py` producing Debezium-style events, with the flags listed above.
13. Write the files to the Volume landing path.
14. Inject the planned mess cases.
15. Write the ground-truth log.
16. Add a `generate` notebook or job task, plus pytest for the generator.

**Done when:** a fixed seed produces identical files on two runs.

### Phase 3: Bronze (Week 1, second half)
17. Write `/pipelines/bronze.py`: one Auto Loader table per source table.
18. Add metadata columns and `_rescued_data`, and turn schema evolution on.
19. Deploy and run on dev.

**Done when:** bronze row counts equal the generator output and the drift column appears without a failure.

### Phase 4: Silver (Week 2)
20. Write `/pipelines/silver.py` with casting, expectations, and a quarantine table.
21. Add AUTO CDC into the current-state tables (`sequence_by`, deletes).
22. Build the customer history and order status history tables.
23. Check the results against the mock data in the appendix.

**Done when:** duplicates are gone, the latest event wins, and bad rows are in quarantine.

### Phase 5: Gold (Week 3, first half)
24. Build the dimensions, including the −1 unknown members and SCD2 for dim_customer.
25. Build the facts, with point-in-time customer lookups.
26. Add column comments and PII tags.
27. Sanity check: net revenue by tier at time of order is unknown = 3350.00 and gold = 1500.00 (see the appendix).

**Done when:** all business questions can be answered in SQL.

### Phase 6: Orchestration, dashboard, governance (Week 3, second half)
28. Add a job in `/resources/` (generate → pipeline_refresh → dq_checks) with retries and email alerts.
29. Build an AI/BI dashboard covering business metrics (revenue, funnel, backlog) and pipeline health (event log, quarantine rate, freshness), and add it to the bundle.
30. Add column masks, prod catalog grants, and check lineage.

**Done when:** one click runs the whole chain and the dashboard updates.

### Phase 7: Tests and CI/CD (Week 4, first half)
31. Write unit tests in `/tests`.
32. Write scenario tests against the ground-truth log, including the full-reprocess check.
33. Add GitHub Actions: PR runs ruff, pytest and bundle validate; merge to main deploys prod (token stored in GitHub Secrets).

**Done when:** a PR goes green and merging deploys prod.

### Phase 8: Docs and wrap-up (Week 4, second half)
34. Run the model comparison (3NF vs. star vs. OBT) and write it up as an ADR.
35. Write `data-dictionary.md` and the runbook.
36. Write the README: diagram, setup steps, design decisions, Free Edition constraints, production extensions.
37. Final test: drop the dev catalog, then redeploy and rerun from scratch.

**Done when:** every item in the Definition of done is ticked.

Throughout: commit to GitHub at the end of each phase, keep data volumes small, and use one pipeline.

---

## Practical notes
- The CDC feed is simulated (the generator writes events directly) instead of real Debezium, because a local Postgres or Kafka can't be reached from a cloud workspace without tunnelling. Everything downstream is the same.
- Free Edition is serverless-only and has quotas (see the constraints table above).
- Run compute on demand, not 24/7.
- Optional baseline: a public dataset (for example Olist Brazilian e-commerce on Kaggle) with the generator replaying changes on top. Check its license before publishing.

## Definition of done
- A clean-slate deploy works from one action (one workspace Deploy, or one `databricks bundle deploy`)
- All scenario tests pass in CI
- The dashboard shows pipeline health
- The README has a diagram, setup steps, design decisions, the runbook, and the Free Edition constraints
- /docs has the ERDs, data dictionary, grain declarations, ADRs and DQ spec
- The README has a "production extensions" section (mention these, don't build them): real CDC with Debezium + Kafka, Terraform for cloud setup, streaming ingestion for lower latency, service-principal-run prod, a separate prod workspace

---

## Data modeling and design

Interviews focus heavily on data management fundamentals and data modeling. This part of the project is built to practice that.

### Knowledge map (what to know for interviews)
- **Data modeling:** normalization (1NF to 3NF) vs. denormalization; Kimball dimensional modeling (facts, dimensions, star vs. snowflake, always declare the grain first); fact types (transaction, periodic snapshot, accumulating snapshot); surrogate vs. natural keys; conformed, degenerate and junk dimensions; SCD Types 1, 2 and 3; Data Vault; One Big Table; medallion architecture; reading and drawing ERDs
- **Data management:** OLTP vs. OLAP, row vs. columnar storage, warehouse vs. lake vs. lakehouse, ETL vs. ELT, batch vs. streaming, partitioning/clustering/indexing, data quality dimensions, governance (lineage, catalog, access control, PII, retention), metadata and data contracts
- **Pipeline design:** idempotency, incremental vs. full loads, watermarks, CDC and merge/upsert, deletes, late-arriving and out-of-order data, backfills, schema evolution, delivery guarantees, retries, dead-letter tables, alerting
- **SQL:** window functions, CTEs, joins and fan-out pitfalls, deduplication, gaps-and-islands

### Design process (Kimball four steps)
For each business process: pick the process, declare the grain, identify the dimensions, identify the facts. Do this on paper first and record each choice as an ADR.

### Layer mapping

| Layer | Model | Purpose |
|---|---|---|
| Bronze | Raw change events as received | Replayable source of truth |
| Silver | Cleaned, deduplicated entity tables (near-3NF) plus customer change history and order status history | Trusted, conformed current state |
| Gold | Star schema | Analyst-facing, optimized for queries |

### Source model (OLTP, 3NF); draw as an ERD
- customers (customer_id PK, name, email, phone, city, country, loyalty_tier, updated_at)
- categories (category_id PK, name, parent_category_id)
- products (product_id PK, name, brand, category_id FK, is_active)
- orders (order_id PK, customer_id FK, status, order_ts, currency)
- order_items (order_item_id PK, order_id FK, product_id FK, quantity, unit_price, discount_amount)
- payments (payment_id PK, order_id FK, method, amount, status, paid_ts)

### Business questions the model must answer
- Revenue by product category by day, week and month
- Revenue by customer segment (loyalty tier) as of the time of purchase
- Order funnel: placed → paid → shipped → delivered, and where orders drop off
- Average time from order to payment and to delivery
- Repeat-purchase rate and customer lifetime value
- Open-order backlog by status, per day
- Payment success rate by method

If the model can't answer a question, the model is wrong.

### Gold star schema

**Dimensions**

| Table | Key | Attributes | Change handling |
|---|---|---|---|
| dim_customer | customer_key (surrogate), customer_id (natural) | name, email (masked), phone, city, country, loyalty_tier, valid_from, valid_to, is_current | SCD2 on city, country, loyalty_tier. SCD1 on name and phone (corrections). |
| dim_product | product_key, product_id | name, brand, category, parent_category (flattened) | SCD1 on name. SCD2 on category. |
| dim_date | date_key (yyyymmdd int) | date, day, week, month, quarter, year, is_weekend | Static, generated once |
| dim_payment_method | payment_method_key | method, method_group | Small, SCD1 |
| dim_order_status | status_key | status, is_terminal | Static |

Each dimension also has an unknown member row (key = -1) for orphan facts.

**Facts**

| Table | Type | Grain | Keys | Measures |
|---|---|---|---|---|
| fact_order_items | Transaction | One row per order line | customer_key, product_key, order_date_key, degenerate order_id and order_item_id | quantity, unit_price, discount, gross_amount, net_amount |
| fact_payments | Transaction | One row per payment attempt | customer_key, payment_date_key, payment_method_key, degenerate order_id and payment_id | amount, is_successful |
| fact_order_lifecycle | Accumulating snapshot | One row per order, updated as milestones occur | customer_key, role-playing date keys (placed, paid, shipped, delivered, cancelled) | hours_placed_to_paid, hours_paid_to_shipped, hours_shipped_to_delivered |
| fact_daily_order_backlog | Periodic snapshot | One row per day per order status | date_key, status_key | order_count, total_value |

Notes:
- Prices live in the fact, not the product dimension, because the price at the time of sale is a fact about the sale.
- order_id is a degenerate dimension: an identifier with no attributes of its own.
- dim_date plays several roles in the lifecycle fact (a role-playing dimension).

### Hard problems to handle on purpose

| Problem | Design decision |
|---|---|
| Surrogate keys | Choose identity columns or a deterministic hash of natural key + valid_from. Check the docs for current Delta identity-column behaviour in pipelines, and document why |
| Late-arriving fact (older than the current dimension version) | Point-in-time join: match the dimension row where event_ts is between valid_from and valid_to |
| Early-arriving fact (customer not yet in the dimension) | Either an inferred member row flagged is_inferred and filled in later, or the unknown member (-1). Pick one and justify it. |
| Cancelled orders / deletes | Soft-delete flag vs. removal vs. reversing entries. Reversing entries keep sums auditable. |
| Order status changes | Status belongs in the lifecycle fact, not the line-level fact |
| SCD2 on out-of-order events | Rebuild validity ranges from ordered history (AUTO CDC `sequence_by` does this) instead of appending blindly |
| Schema drift (loyalty_tier added mid-run) | Backfill earlier history as NULL / "unknown", and record it as a data contract change |

### Data quality spec (per table)
- Uniqueness: one current row per customer_id, no duplicate order_item_id
- Completeness: non-null keys, no orphan foreign keys (or mapped to unknown)
- Validity: quantity > 0, amount >= 0, status in the allowed list
- Consistency: order total = sum of lines, payments <= order total
- Timeliness: gold refreshed within an agreed freshness window
- Reconciliation: gold revenue = silver revenue for the same period

### Physical design decisions to document
- Partitioning vs. liquid clustering on the large facts (don't over-partition at this volume; explain why)
- File sizing and compaction (predictive optimization on managed tables)
- Whether to declare primary and foreign keys as informational constraints (check the Unity Catalog docs)
- Column comments and tags (PII, owner, domain)

### Model comparison experiment
Answer the same business questions on three designs, and measure query complexity, runtime, storage, and how easy it is to change a dimension:
- 3NF (silver tables as-is): many joins
- Star schema (gold): few joins, cleaner SQL
- One big table: no joins, but redundant and harder to change

Write the findings up as an ADR.

### SQL to practice against the model
- Revenue by category by month (basic star join)
- Customer tier at time of order (SCD2 point-in-time join)
- Funnel conversion by stage (conditional aggregation)
- Repeat-purchase rate (window functions)
- Top 3 products per category (ROW_NUMBER)
- Fan-out trap: join orders to both items and payments, show the double counting, then fix it

### Design deliverables in /docs
- erd-source and star-schema diagrams
- data-dictionary.md (every gold column: description, type, source)
- grain-declarations.md (one sentence per fact)
- adr/: short records covering Free Edition constraints; why SCD2 on customer location and tier; why order-line grain; why prices live in the fact; inferred member vs. unknown member; reversing entries vs. soft deletes; 3NF vs. star vs. OBT results
- dq-spec.md

---

## Appendix: sample mock data (illustrative, consistent across layers)

Two customers, three orders, and a few messy events, traced from source to gold.

### Source tables (OLTP current state)

customers (loyalty_tier was added in March, after the schema drift)

| customer_id | name | email | phone | city | country | loyalty_tier | updated_at |
|---|---|---|---|---|---|---|---|
| 101 | Somchai Prasert | somchai@example.com | 081-234-5678 | Phuket | TH | gold | 2026-03-01 08:00 |
| 102 | Anna Weber | anna.w@example.com | 090-111-2222 | Chiang Mai | TH | bronze | 2026-01-06 09:00 |

categories

| category_id | name | parent_category_id |
|---|---|---|
| 1 | Electronics | NULL |
| 2 | Headphones | 1 |
| 3 | Home | NULL |

products

| product_id | name | brand | category_id | is_active |
|---|---|---|---|---|
| 501 | Wireless Earbuds | Sonic | 2 | true |
| 502 | Desk Lamp | Lumo | 3 | true |

orders

| order_id | customer_id | status | order_ts | currency |
|---|---|---|---|---|
| 9001 | 101 | delivered | 2026-02-01 14:03 | THB |
| 9002 | 102 | cancelled | 2026-02-03 09:20 | THB |
| 9003 | 101 | shipped | 2026-03-05 18:45 | THB |

order_items

| order_item_id | order_id | product_id | quantity | unit_price | discount_amount |
|---|---|---|---|---|---|
| 70001 | 9001 | 501 | 2 | 1500.00 | 100.00 |
| 70002 | 9001 | 502 | 1 | 450.00 | 0.00 |
| 70003 | 9002 | 502 | 1 | 450.00 | 0.00 |
| 70004 | 9003 | 501 | 1 | 1500.00 | 0.00 |

payments

| payment_id | order_id | method | amount | status | paid_ts |
|---|---|---|---|---|---|
| 8001 | 9001 | credit_card | 3350.00 | success | 2026-02-01 14:05 |
| 8002 | 9003 | promptpay | 1500.00 | success | 2026-03-05 18:47 |
| 8003 | 9002 | credit_card | 450.00 | failed | 2026-02-03 09:21 |

### Bronze (raw change events in arrival order, plus raw JSON payload, _source_file, _ingest_ts, _rescued_data)

bronze_customers

| _source_file | op | event_ts | customer_id | city | loyalty_tier | Note |
|---|---|---|---|---|---|---|
| f001.json | c | 2026-01-05 10:00 | 101 | Bangkok | (absent) | Created before the column existed |
| f001.json | c | 2026-01-06 09:00 | 102 | Chiang Mai | (absent) | |
| f003.json | u | 2026-03-01 08:00 | 101 | Phuket | gold | New field, schema evolves |
| f004.json | u | 2026-02-10 12:30 | 101 | Phuket | (absent) | Late / out of order |
| f004.json | u | 2026-02-10 12:30 | 101 | Phuket | (absent) | Duplicate of previous row |

bronze_orders

| _source_file | op | event_ts | order_id | customer_id | status | Note |
|---|---|---|---|---|---|---|
| f001.json | c | 2026-02-01 14:03 | 9001 | 101 | placed | |
| f002.json | u | 2026-02-01 14:05 | 9001 | 101 | paid | |
| f002.json | u | 2026-02-02 10:00 | 9001 | 101 | shipped | |
| f002.json | u | 2026-02-04 16:30 | 9001 | 101 | delivered | |
| f002.json | c | 2026-02-03 09:20 | 9002 | 102 | placed | |
| f002.json | u | 2026-02-03 09:30 | 9002 | 102 | cancelled | |
| f003.json | c | 2026-03-05 18:45 | 9003 | 101 | placed | |
| f003.json | u | 2026-03-05 18:47 | 9003 | 101 | paid | |
| f003.json | u | 2026-03-06 11:00 | 9003 | 101 | shipped | |
| f003.json | c | 2026-03-06 12:00 | NULL | 102 | placed | Malformed, no key |

bronze_payments (amount arrives as a string)

| _source_file | op | event_ts | payment_id | order_id | amount | Note |
|---|---|---|---|---|---|---|
| f002.json | c | 2026-02-01 14:05 | 8001 | 9001 | "3350.00" | |
| f003.json | c | 2026-03-05 18:47 | 8002 | 9003 | "1500.00" | |
| f003.json | c | 2026-03-07 10:00 | 8004 | 9003 | "-50.00" | Invalid negative amount |

products, categories and order_items follow the same bronze shape.

### Silver

silver_customers_history (deduped, ordered by event_ts)

| customer_id | event_ts | city | loyalty_tier |
|---|---|---|---|
| 101 | 2026-01-05 10:00 | Bangkok | NULL |
| 101 | 2026-02-10 12:30 | Phuket | NULL |
| 101 | 2026-03-01 08:00 | Phuket | gold |
| 102 | 2026-01-06 09:00 | Chiang Mai | NULL |

silver_customers (current state)

| customer_id | name | email | city | country | loyalty_tier |
|---|---|---|---|---|---|
| 101 | Somchai Prasert | somchai@example.com | Phuket | TH | gold |
| 102 | Anna Weber | anna.w@example.com | Chiang Mai | TH | NULL |

silver_orders (current state)

| order_id | customer_id | status | order_ts |
|---|---|---|---|
| 9001 | 101 | delivered | 2026-02-01 14:03 |
| 9002 | 102 | cancelled | 2026-02-03 09:20 |
| 9003 | 101 | shipped | 2026-03-05 18:45 |

silver_order_status_history

| order_id | status | status_ts |
|---|---|---|
| 9001 | placed | 2026-02-01 14:03 |
| 9001 | paid | 2026-02-01 14:05 |
| 9001 | shipped | 2026-02-02 10:00 |
| 9001 | delivered | 2026-02-04 16:30 |
| 9002 | placed | 2026-02-03 09:20 |
| 9002 | cancelled | 2026-02-03 09:30 |
| 9003 | placed | 2026-03-05 18:45 |
| 9003 | paid | 2026-03-05 18:47 |
| 9003 | shipped | 2026-03-06 11:00 |

silver_order_items, silver_products and silver_categories have the same rows as the source, with proper types and metadata columns (`_event_ts`, `_is_deleted`).

silver_payments (typed, invalid row removed): the same three rows as the source payments table, with amount as a decimal.

quarantine

| source_table | reason | raw_payload | ingest_ts |
|---|---|---|---|
| orders | order_id is null | {"op":"c","customer_id":102,...} | 2026-03-06 12:01 |
| payments | amount < 0 | {"payment_id":8004,"amount":"-50.00",...} | 2026-03-07 10:01 |

### Gold

dim_customer (SCD2 on city and tier, with unknown member)

| customer_key | customer_id | name | email_masked | city | loyalty_tier | valid_from | valid_to | is_current |
|---|---|---|---|---|---|---|---|---|
| -1 | -1 | Unknown | NULL | Unknown | Unknown | 1900-01-01 | 9999-12-31 | true |
| 1 | 101 | Somchai Prasert | s***@example.com | Bangkok | unknown | 2026-01-05 | 2026-02-10 | false |
| 2 | 101 | Somchai Prasert | s***@example.com | Phuket | unknown | 2026-02-10 | 2026-03-01 | false |
| 3 | 101 | Somchai Prasert | s***@example.com | Phuket | gold | 2026-03-01 | 9999-12-31 | true |
| 4 | 102 | Anna Weber | a***@example.com | Chiang Mai | unknown | 2026-01-06 | 9999-12-31 | true |

dim_product (category flattened)

| product_key | product_id | name | brand | category | parent_category |
|---|---|---|---|---|---|
| -1 | -1 | Unknown | Unknown | Unknown | Unknown |
| 1 | 501 | Wireless Earbuds | Sonic | Headphones | Electronics |
| 2 | 502 | Desk Lamp | Lumo | Home | Home |

dim_payment_method

| payment_method_key | method | method_group |
|---|---|---|
| -1 | Unknown | Unknown |
| 1 | credit_card | Card |
| 2 | promptpay | Bank transfer / QR |

dim_order_status

| status_key | status | is_terminal |
|---|---|---|
| 1 | placed | false |
| 2 | paid | false |
| 3 | shipped | false |
| 4 | delivered | true |
| 5 | cancelled | true |

dim_date (sample rows)

| date_key | date | day_of_week | month | quarter | year | is_weekend |
|---|---|---|---|---|---|---|
| 20260201 | 2026-02-01 | Sunday | 2 | 1 | 2026 | true |
| 20260203 | 2026-02-03 | Tuesday | 2 | 1 | 2026 | false |
| 20260305 | 2026-03-05 | Thursday | 3 | 1 | 2026 | false |

fact_order_items (grain: one row per order line; customer_key is a point-in-time lookup)

| order_item_id | order_id | customer_key | product_key | order_date_key | qty | unit_price | discount | gross | net | is_cancelled |
|---|---|---|---|---|---|---|---|---|---|---|
| 70001 | 9001 | 1 | 1 | 20260201 | 2 | 1500 | 100 | 3000 | 2900 | false |
| 70002 | 9001 | 1 | 2 | 20260201 | 1 | 450 | 0 | 450 | 450 | false |
| 70003 | 9002 | 4 | 2 | 20260203 | 1 | 450 | 0 | 450 | 450 | true |
| 70004 | 9003 | 3 | 1 | 20260305 | 1 | 1500 | 0 | 1500 | 1500 | false |

Customer 101 is key 1 for the February order (Bangkok, tier unknown) and key 3 for the March order (Phuket, gold).

fact_payments (grain: one row per payment attempt)

| payment_id | order_id | customer_key | payment_date_key | payment_method_key | amount | is_successful |
|---|---|---|---|---|---|---|
| 8001 | 9001 | 1 | 20260201 | 1 | 3350.00 | true |
| 8002 | 9003 | 3 | 20260305 | 2 | 1500.00 | true |
| 8003 | 9002 | 4 | 20260203 | 1 | 450.00 | false |

fact_order_lifecycle (accumulating snapshot; updated in place as milestones occur)

| order_id | customer_key | placed | paid | shipped | delivered | cancelled | hrs_placed_to_paid | hrs_paid_to_shipped | hrs_shipped_to_delivered |
|---|---|---|---|---|---|---|---|---|---|
| 9001 | 1 | 20260201 | 20260201 | 20260202 | 20260204 | NULL | 0.03 | 19.92 | 54.50 |
| 9002 | 4 | 20260203 | NULL | NULL | NULL | 20260203 | NULL | NULL | NULL |
| 9003 | 3 | 20260305 | 20260305 | 20260306 | NULL | NULL | 0.03 | 16.22 | NULL |

fact_daily_order_backlog (periodic snapshot: open orders at end of day, by status)

| date_key | status_key | order_count | total_value |
|---|---|---|---|
| 20260201 | 2 (paid) | 1 | 3350.00 |
| 20260202 | 3 (shipped) | 1 | 3350.00 |
| 20260203 | 3 (shipped) | 1 | 3350.00 |
| 20260305 | 2 (paid) | 1 | 1500.00 |
| 20260306 | 3 (shipped) | 1 | 1500.00 |

Order 9002 never appears: it was cancelled, a terminal status, on the day it was placed. Order 9001 drops out after delivery on 2026-02-04.

### How the mess was handled

| Mess in bronze | Where fixed | Result |
|---|---|---|
| Duplicate customer event | Silver dedupe on key + event timestamp | One row kept |
| Late Feb 10 event arriving after the Mar 1 event | Silver orders by event_ts (AUTO CDC `sequence_by`) | History in the correct order; current state still gold |
| New loyalty_tier field | Bronze schema evolution | Older history NULL, shown as "unknown" in the dimension |
| Null order_id and negative amount | Silver expectations | Rows land in quarantine; the run doesn't fail |
| Amount as a string | Silver casting | Decimal type |
| Customer changed over time | Gold SCD2 + point-in-time lookup | Each order links to the customer as they were on the order day |

Sanity check, net revenue by loyalty tier at time of order (non-cancelled lines): unknown = 3350.00, gold = 1500.00. The February order is not retroactively credited to the "gold" customer.

---

## Future work to consider

Not part of the core 4-week build. Pick these up only after the core is finished, roughly in this priority order. Rule: a finished project with clear design reasoning beats a sprawling half-finished one. List anything not built under "future work" in the README.

### Worth adding (cheap, high interview value; mostly writing and design)
- **Business context:** a one-page brief covering stakeholders, the decisions they make from the data, and SLAs (for example, dashboard fresh by 8am, 99% of runs succeed)
- **Metric definitions:** one agreed definition of "revenue" (gross vs. net, cancelled orders, refunds, currency), written down and implemented once in gold
- **Gold load strategy:** state whether gold updates by incremental merge or full rebuild, and what happens when a late event changes history that the fact tables already reflect (the hardest part of the design)
- **Backfill and reprocessing runbook:** "silver logic had a bug for two weeks; fix it", demonstrated with the replayable bronze layer
- **Failure drill and postmortem:** break the pipeline on purpose (corrupt file, schema change, upstream a day late), then write a short blameless postmortem
- **Alert thresholds and freshness:** define what triggers an alert (quarantine rate above a threshold, no new data in X hours), not just that alerts exist
- **Refunds and returns:** add a refunds table, which forces a design decision (reversing entries vs. updating the fact)
- **Currency handling:** multi-currency orders with an exchange-rate dimension

### Nice to have
- **Scale test:** one run with millions of rows, reporting runtime, file counts and what was tuned (compaction, clustering). Watch the Free Edition daily quota
- **Cost report:** what one run costs and what was done to reduce it
- **Data contract:** a versioned schema agreement between the "source team" (generator) and the pipeline, with a change process
- **End-to-end test:** a fixed-seed generator run, a full pipeline run, and an assertion that gold equals the expected output derived from the ground-truth log
- **Access model:** roles such as analyst, engineer and auditor, and what each can see

### Known coverage gaps (be ready to discuss in interviews)
- No streaming (scoped out on purpose; a small separate streaming project would fill this)
- Databricks-only stack: many companies also use dbt and an external orchestrator such as Airflow. A small dbt layer on top of gold is a lightweight way to show familiarity
- No real source integration: the generator stands in for Debezium or a real API; be ready to explain how the real version would differ
- No ML or feature work (normal for a DE project; adding it is not recommended)
- Single Free Edition workspace: no separate prod workspace and no service principals; be ready to explain the production setup
