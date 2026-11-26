# Data quality spec

These are the rules each layer must satisfy and how each rule is enforced. They are checked in two places:
- **In the pipeline:** Lakeflow Spark Declarative Pipelines expectations, applied row by row while the data flows.
- **After the pipeline:** a `dq_checks` job task runs SQL assertions that need whole tables (uniqueness, reconciliation, freshness).

## Enforcement actions

| Action | Pipeline mechanism | Use for |
|---|---|---|
| **Warn** | `@dp.expect` | Suspicious but usable; the row is kept and the violation counted in the event log |
| **Quarantine** | `@dp.expect_or_drop` on the clean table **plus** a `quarantine` table holding the inverse condition | Bad rows that must not reach gold but must stay visible |
| **Fail** | `@dp.expect_or_fail` | Problems that make the whole run untrustworthy. Use sparingly, because one bad row stops the pipeline |
| **Alert** | `dq_checks` task fails → job email notification | Table-level checks and thresholds |

Principle: **row-level problems quarantine, systemic problems alert.** A single malformed record must never fail the run (scenario test).

## Bronze

Bronze accepts everything, so it has no rules that drop rows.

| Rule | Action |
|---|---|
| `_rescued_data IS NULL` | Warn (a non-null value means an unexpected field or type; schema drift is noticed here first) |
| `op IN ('c','u','d','r')` | Warn (bad ops are quarantined in silver) |

## Silver (row-level expectations)

| Table | Rule | Dimension | Action |
|---|---|---|---|
| all | Primary key IS NOT NULL | Completeness | Quarantine |
| all | `event_ts IS NOT NULL` | Completeness | Quarantine |
| all | `op IN ('c','u','d','r')` | Validity | Quarantine |
| customers | `email RLIKE '^[^@]+@[^@]+$'` | Validity | Warn |
| customers | `country` is a 2-letter code | Validity | Warn |
| orders | `status IN ('placed','paid','shipped','delivered','cancelled')` | Validity | Quarantine |
| orders | `currency = 'THB'` | Validity | Warn (multi-currency is future work) |
| order_items | `quantity > 0` | Validity | Quarantine |
| order_items | `unit_price >= 0 AND discount_amount >= 0` | Validity | Quarantine |
| order_items | `discount_amount <= quantity * unit_price` | Consistency | Quarantine |
| payments | `amount >= 0` (cast from string succeeds) | Validity | Quarantine |
| payments | `status IN ('success','failed')` | Validity | Quarantine |

**Quarantine table** (`silver.quarantine`) has the columns `source_table`, `reason`, `raw_payload`, `_source_file`, `_ingest_ts`.

## Silver and gold (table-level checks in `dq_checks`)

| # | Check | Dimension | Pass condition | On fail |
|---|---|---|---|---|
| T1 | One current row per customer | Uniqueness | `COUNT(*) = COUNT(DISTINCT customer_id)` in `dim_customer WHERE is_current` | Alert |
| T2 | No duplicate order lines | Uniqueness | `order_item_id` unique in `fact_order_items` | Alert |
| T3 | Surrogate keys unique | Uniqueness | `customer_key` / `product_key` unique per dimension (also catches hash collisions, ADR-006) | Alert |
| T4 | SCD2 ranges don't overlap | Consistency | For each `customer_id`, `valid_to` of a version = `valid_from` of the next; exactly one `is_current` | Alert |
| T5 | Orphan facts are rare | Completeness | Rows with `customer_key = -1` or `product_key = -1` < **1%** of the fact | Alert above threshold |
| T6 | Order total = sum of lines | Consistency | Every order's `order_net_amount` in the lifecycle fact = `SUM(net_amount)` of its lines | Alert |
| T7 | Payments don't exceed order total | Consistency | Successful payments per order ≤ order net amount | Alert |
| T8 | Revenue reconciles | Reconciliation | Gold `SUM(net_amount)` = silver revenue computed from `order_items` (non-cancelled, non-deleted) for the same period | Alert |
| T9 | Row counts reconcile | Reconciliation | silver current-state rows + deletes + quarantined ≈ distinct keys in bronze | Alert |
| T10 | Gold is fresh | Timeliness | `MAX(_ingest_ts)` in silver is within **24 h** of now when the job runs | Alert |
| T11 | Quarantine rate is normal | Validity | Rows quarantined this run < **5%** of rows ingested (the generator injects about 2–3%) | Alert above threshold |

The thresholds (1%, 5%, 24 h) are starting values. They are tuned once real runs show the normal noise level, and the final values are recorded here.

## Mapping to scenario tests

| Scenario test | Checks that prove it |
|---|---|
| Same event delivered twice → unchanged | T2, T9 |
| Updates out of order → latest wins | T4, plus comparing current state to the ground-truth log |
| Delete → row removed or closed | T8, T9 |
| New column appears → pipeline survives | Bronze `_rescued_data` warning; run succeeds |
| Malformed record → quarantine, run doesn't fail | T11, plus quarantine row matched to the ground-truth log |
| Full reprocess → identical gold | Gold table checksums before and after (keys deterministic, ADR-006) |
