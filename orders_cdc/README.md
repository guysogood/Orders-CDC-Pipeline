# orders_cdc bundle

This folder is the Declarative Automation Bundle for the project. It contains the pipeline, the daily job, the dashboard and their code.

The overview, setup steps and design are in the [main README](../README.md).

- **Deploy:** open `databricks.yml` → Deployments panel → choose a target → **Deploy**, or run `databricks bundle deploy -t dev`.
- **Targets:** `dev` (catalog `orders_dev`, development mode) and `prod` (catalog `orders_prod`, production mode).
- **Resources:**
  - `resources/orders_cdc_etl.pipeline.yml`: the bronze → silver → gold pipeline
  - `resources/orders_cdc_daily.job.yml`: the daily job
  - `resources/pipeline_health.dashboard.yml`: the dashboard
