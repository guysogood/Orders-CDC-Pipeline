# ADR-000: Build on Databricks Free Edition

- **Status:** Accepted
- **Date:** 2026-11-26

## Context

The project runs on a Databricks **Free Edition** workspace. The documented limits (docs.databricks.com, "Free Edition limitations", read 2026-11-26) are:

- serverless compute only
- one SQL warehouse (2X-Small)
- one active pipeline per pipeline type
- at most 5 concurrent job tasks
- one workspace and one metastore, with no account console
- outbound internet limited to trusted domains
- a daily fair-use compute quota

Several features this project needs aren't covered by that page, so they were tested directly in the workspace on 2026-11-26.

## Phase 0 test results

| Feature | Test | Result |
|---|---|---|
| Multiple catalogs | `CREATE CATALOG orders_dev` / `orders_prod` | ✅ Works |
| Unity Catalog Volume | `CREATE VOLUME orders_dev.raw.landing`, write a file from a serverless job | ✅ Works |
| Column masks | SQL UDF + `MASK` on an email column, `SELECT` returned `s***@example.com` | ✅ Works |
| PyPI packages on serverless | One-time serverless job with `faker` as an environment dependency | ✅ Works (Faker 40.63.0) |
| Bundles deployed from the workspace UI | `orders_cdc` bundle deployed to dev from a Git folder | ✅ Works |
| Service principals | `service-principals list` API is reachable (none exist) | ⚠️ Not tested further; no account console to manage them |
| Workspace groups (Phase 6) | Created `analysts`, `data_engineers`, `pii_readers` | ✅ Works, but only as **workspace-local** groups |
| Column masks checking a group | `is_member('pii_readers')` in the mask function | ✅ Works. `is_account_group_member()` returns false: there are no account groups |
| Unity Catalog GRANT to a group | `GRANT ... TO analysts` | ❌ `PRINCIPAL_DOES_NOT_EXIST`: UC grants need **account-level** groups |
| Tags on pipeline tables | Table and column tags on streaming tables and materialized views | ✅ Works and survives refreshes |

## Decision

1. **Environments.** dev and prod are two bundle targets in the **same workspace**, separated by catalog: `orders_dev` and `orders_prod`. Each catalog has the schemas `raw` (with the `landing` Volume), `bronze`, `silver` and `gold`.
2. **One pipeline.** Bronze, silver and gold live in a single Lakeflow Spark Declarative Pipeline (`orders_cdc_etl`). It publishes to `bronze` by default and to `silver` / `gold` through fully qualified names taken from the pipeline configuration (`catalog`, `silver_schema`, `gold_schema`, `landing_path`).
3. **Compute.** Everything runs serverless. No cluster definitions appear in the bundle.
4. **Prod identity.** Prod runs as the developer's user, not a service principal.
4a. **Access control (Phase 6).**
    - Column masks on PII use workspace-local groups (`is_member`).
    - The intended UC grants (analysts read `gold` in prod, engineers own both catalogs) are kept in `src/governance/setup_governance.py`. On Free Edition they are reported as skipped. On a full account with account groups, the same script applies them unchanged.
5. **Volumes.** Data volumes stay small (thousands of customers, tens of thousands of orders), and runs happen on demand to stay within the daily quota.

## Consequences

- dev and prod share the workspace's quota and the one SQL warehouse, so a heavy dev run can slow prod.
- Catalog-level isolation is enough to show the dev → prod promotion pattern, but it isn't workspace isolation.
- Grants can't be enforced per group on Free Edition, so layer-based access (analysts read gold only) is declared but not active.
- Running prod as a user is not least-privilege. In a real company prod would run as a service principal in a separate workspace. This is listed under "production extensions" in the README.
