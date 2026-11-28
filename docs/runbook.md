# Runbook: orders_cdc_daily

This page says what to check when the job fails, and how to handle the common operations.

## The job

```
generate ──► refresh_pipeline ──► dq_checks
```

| Task | What it does | Retries |
|---|---|---|
| `generate` | Writes the next simulated day of CDC events to `/Volumes/<catalog>/raw/landing` | 2, 2 min apart |
| `refresh_pipeline` | Incremental update of the `orders_cdc_etl` pipeline: bronze → silver → gold | 2, 2 min apart |
| `dq_checks` | Table-level checks T1–T11 ([dq-spec.md](dq-spec.md)); results go to `<catalog>.ops.dq_results` | none |

- A failure in any task fails the run, and **an email goes to the user who deployed the job**.
- `max_concurrent_runs: 1` with job queueing on: a run started while another is running is **queued** and starts when the first one finishes. Two generator runs never overlap.
- Where to look first:
  - the **pipeline-health dashboard**
  - **Jobs & Pipelines → orders_cdc_daily →** the failed run **→** the failed task's output

---

## `generate` failed

| Symptom in the task output | Cause | Fix |
|---|---|---|
| `State in ... was created with seed X, not Y` | The `seed` job parameter changed | Use the original seed (42), or reset the landing Volume (below) to start a new dataset |
| `ModuleNotFoundError: faker` | Environment not built / PyPI unreachable | Rerun. If it persists, check the `generator` environment in the job and whether pypi.org is reachable |
| Timeout or a cluster error | Transient serverless issue | Retries handle it. If all 3 attempts failed, rerun the job |

The generator is safe to rerun: a failed attempt doesn't advance `_state/state.json`. That file is written last, after all batch files.

## `refresh_pipeline` failed

Open the pipeline (**Jobs & Pipelines → orders_cdc_etl**) and select the failed update. The red flow shows the error. Or query the event log:

```sql
SELECT timestamp, origin.flow_name, message, error.exceptions[0].message AS error
FROM orders_dev.ops.pipeline_event_log
WHERE level = 'ERROR'
ORDER BY timestamp DESC LIMIT 20;
```

| Symptom | Cause | Fix |
|---|---|---|
| An update **CANCELED**, followed by a new update with cause **SCHEMA_CHANGE** | Auto Loader saw a new column (e.g. `loyalty_tier`) and restarted the stream with the new schema | **Nothing, this is normal.** Check that the follow-up update completed |
| `FIELD_NOT_FOUND` / `UNRESOLVED_COLUMN` in a silver or gold flow | Code refers to a column bronze doesn't have (yet) | Fix the code; silver uses `try_cast` and checks the available fields for this reason |
| `MASK` function not found in gold | Governance setup not run for this catalog | Run `src/governance/setup_governance.py --catalog <catalog> --env <env>`, then rerun |
| A gold materialized view fails after a schema change | Declared schema no longer matches the query | Fix `gold.py`. If needed, full-refresh **only that view** (selective refresh) |

**Full refresh, use with care:**
- Gold (materialized views): safe, they are recomputed from silver anyway.
- Silver: safe, rebuilt from bronze. Bronze is append-only and keeps everything.
- **Bronze: avoid.** It re-reads every file in the landing Volume. That's fine only while all landing files still exist. If old files were ever cleaned up, the data is gone.

## `dq_checks` failed

The task output lists every check as PASS or FAIL. History is in `ops.dq_results` and on the dashboard.

| Check | Meaning when it fails | What to do |
|---|---|---|
| T1 / T4 | `dim_customer` has two current versions, or broken validity ranges | Look at that customer's rows in `silver_customers_history` (`__START_AT` / `__END_AT`); usually a logic bug in the gaps-and-islands step of `gold.py` |
| T2 / T3 | Duplicate keys in a fact or dimension | Duplicates slipped through silver dedupe, or (T3) a hash collision. Find the key with `GROUP BY ... HAVING count(*) > 1` |
| T5 | More than 1% of facts point at the unknown member (−1) | Facts arrived without their dimension row. If it's small and drops on the next run, it's late data (self-heals). If it persists, check silver for missing customers/products |
| T6 / T7 | Order totals and payments disagree beyond the tolerance | A few orders are normal (late events in flight). A jump means a line/payment is being lost: compare silver vs. bronze for those orders |
| T8 | Gold revenue ≠ silver revenue | Gold logic error (join fan-out, a filter). Never expected; treat as a bug |
| T10 | No new data for more than 24 h | The job hasn't run (schedule paused?), or `generate` writes nothing new |
| T11 | Quarantine rate of the latest day ≥ 5% | **Upstream data problem.** `SELECT reason, count(*) FROM <catalog>.silver.silver_quarantine GROUP BY 1` for the latest `arrival_date`. Data is not lost: bad rows sit in quarantine; good rows continued |

A failed DQ check doesn't roll anything back. Gold is already refreshed. The alert tells you **not to trust today's numbers** until it's explained.

---

## Operations

**Run one extra day now.** Jobs & Pipelines → orders_cdc_daily → Run now. Or run with different parameters: Run now with different settings.

**Turn on the daily schedule.** In the job, Schedules & Triggers → Unpause. Mind the Free Edition daily compute quota.

**Schema-drift demo.** Run the job with `inject_drift = true` (only matters the first time; afterwards the column already exists).

**Give someone access to PII.** Add them to the `pii_readers` group (Settings → Identity and access → Groups). The mask functions check membership with `is_member()`.

**Reset dev from scratch.** This deletes all dev data.
1. Pause the schedule.
2. Delete everything under `/Volumes/orders_dev/raw/landing/`, including `_state` and `_ground_truth`.
3. Run a **full refresh** of the pipeline. Bronze becomes empty because there are no files.
4. Run the job. The first run rebuilds 60 days of history, identical to before with seed 42.
5. Run `tests/scenario/reconcile_silver.py` to confirm silver matches the source.
