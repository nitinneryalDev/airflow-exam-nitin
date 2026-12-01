# Orders pipeline (Airflow 3, Astro CLI)

Daily pipeline that reads order CSVs, validates them, loads them into Postgres and
publishes a daily summary. A second DAG reports the top customers.

## DAGs

**`orders_pipeline`** (`@daily`, start 2026-11-01, `catchup=False`)

1. `wait_for_folder` - `FileSensor` (reschedule mode, 30 s poke, 5 min timeout) waits for `include/data/landing/<ds>/`.
2. `list_files` - lists the CSVs of that date.
3. `clean_file` - dynamic task mapping, one task per CSV. Valid rows are kept, rejected rows are written to `include/data/rejected/<ds>/` with a `reject_reason` column.
4. `merge_and_dedupe` - merges all files; a duplicate `order_id` on the same day is loaded once and is not counted as rejected.
5. `load_orders` - upsert into `orders` (`ON CONFLICT (order_id) DO UPDATE`).
6. `write_summary` - upsert one row per date into `daily_order_summary` and updates the Asset `daily_order_summary`.

**`orders_report`** - scheduled on the Asset `daily_order_summary`; logs the top 3 customers by total delivered amount.

Defaults: `retries=2`, `retry_delay=1 min`, `execution_timeout=5 min`, and an `on_failure_callback` that logs DAG name, task name and run date.

## Validation rules (`include/validation.py`)

A row is rejected when `order_id` is missing or not an integer, `customer_id` is empty, or `amount` is not a number greater than 0.
`status` is trimmed and upper-cased. `delivered_amount` = sum of `amount` of valid `DELIVERED` orders of the day.

## Rerun safety (idempotency)

* `orders` is upserted by `order_id`, so re-running a date updates rows instead of duplicating them.
* `daily_order_summary` is upserted by `summary_date`.
* The date comes from the logical date (`ds`), never from the system clock, so backfills and reruns use the right day.

## Setup

Requirements: Docker Desktop and the Astro CLI.

1. Create the sample data:
   ```
   python3 setup_exam.py
   ```
2. Start a Postgres container for the orders database (choose your own password):
   ```
   docker run -d --name orders-postgres -e POSTGRES_USER=<user> -e POSTGRES_PASSWORD=<password> \
     -e POSTGRES_DB=orders_db -p 5434:5432 postgres:16
   ```
3. Create the tables:
   ```sql
   CREATE TABLE orders (
       order_id    INT PRIMARY KEY,
       customer_id TEXT NOT NULL,
       order_date  DATE NOT NULL,
       amount      NUMERIC(10,2) NOT NULL,
       status      TEXT NOT NULL
   );
   CREATE TABLE daily_order_summary (
       summary_date     DATE PRIMARY KEY,
       order_count      INT NOT NULL,
       delivered_amount NUMERIC(12,2) NOT NULL,
       rejected_rows    INT NOT NULL
   );
   ```
4. Start Airflow: `astro dev start` (UI: http://localhost:13300).
5. Create the connections in the UI (Admin > Connections) or with the CLI. **Credentials are never stored in the code or the repo.**
   * `orders_db` - Postgres, host `host.docker.internal`, port `5434`, database `orders_db`, user/password from step 2.
   * `fs_default` - File (path), used by the FileSensor.

## Run

* Trigger `orders_pipeline` from the UI with a logical date that has landing data (for example `2026-11-01`).
* `orders_report` runs automatically when `write_summary` succeeds (run type "Asset Triggered").

### Backfill 1-3 Nov 2026

UI: open `orders_pipeline` > Backfill, from `2026-11-01` to `2026-11-03`.
CLI: `astro dev run backfill create --dag-id orders_pipeline --from-date 2026-11-01 --to-date 2026-11-03`

## Screenshots

Backfill 1-3 Nov 2026 (`orders_pipeline` grid view):

![orders_pipeline grid](docs/pipeline_grid.png)

`orders_report` task log with the top 3 customers:

![orders_report log](docs/report_log.png)

## Tests

```
astro dev pytest tests/test_dag_import.py
astro dev pytest tests/test_validation.py
```

* `test_dag_import.py` - all DAGs import without errors; key settings (`catchup=False`, `retries=2`) are present.
* `test_validation.py` - unit tests for the row validation rules.

## Production notes

* Use a `_SUCCESS` marker file so the sensor does not start on partially arrived files.
* Keep connections in a secrets backend, not in the metadata DB or code.
* Add alerting (email/Slack) inside the failure callback.
# airflow-exam-nitin
