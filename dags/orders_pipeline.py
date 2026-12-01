import csv
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from airflow.sdk import DAG, task
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.validation import clean_row
from include.assets import summary_asset
from include.defaults import default_args

BASE = Path("/usr/local/airflow/include/data")

with DAG(
    dag_id="orders_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    default_args=default_args,
) as dag:

    # Reschedule mode frees the worker between pokes.
    wait_for_folder = FileSensor(
        task_id="wait_for_folder",
        filepath="/usr/local/airflow/include/data/landing/{{ ds }}",
        fs_conn_id="fs_default",
        mode="reschedule",
        poke_interval=30,
        timeout=300,
    )

    @task
    def list_files(ds=None):
        # ds = logical date, not the system clock
        folder = BASE / "landing" / ds
        return sorted(str(p) for p in folder.glob("*.csv"))

    # Runs once per CSV (dynamic mapping).
    @task
    def clean_file(path, ds=None):
        valid, rejected = [], []
        with open(path, newline="") as f:
            for row in csv.DictReader(f):
                good, reason = clean_row(row)
                if good:
                    valid.append(good)
                else:
                    rejected.append({**row, "reject_reason": reason})

        if rejected:
            out_dir = BASE / "rejected" / ds
            out_dir.mkdir(parents=True, exist_ok=True)
            out_file = out_dir / Path(path).name
            with open(out_file, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(rejected[0].keys()))
                writer.writeheader()
                writer.writerows(rejected)

        return {"valid": valid, "rejected_count": len(rejected)}

    @task
    def merge_and_dedupe(results):
        seen = {}
        rejected_total = 0
        for result in results:
            rejected_total += result["rejected_count"]
            for row in result["valid"]:
                # a duplicate order_id is loaded once and is not counted as rejected
                if row["order_id"] not in seen:
                    seen[row["order_id"]] = row
        return {"orders": list(seen.values()), "rejected_total": rejected_total}

    @task
    def load_orders(merged_result):
        orders = merged_result["orders"]
        hook = PostgresHook(postgres_conn_id="orders_db")

        # Upsert: a rerun updates rows instead of creating duplicates.
        sql = """
            INSERT INTO orders (order_id, customer_id, order_date, amount, status)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO UPDATE SET
                customer_id = EXCLUDED.customer_id,
                order_date  = EXCLUDED.order_date,
                amount      = EXCLUDED.amount,
                status      = EXCLUDED.status
        """
        rows = [
            (o["order_id"], o["customer_id"], o["order_date"], o["amount"], o["status"])
            for o in orders
        ]

        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.executemany(sql, rows)
            conn.commit()
        finally:
            conn.close()

        return len(rows)

    # outlets: when this task succeeds, it updates the Asset and triggers orders_report.
    @task(outlets=[summary_asset])
    def write_summary(merged_result, loaded_count, ds=None):
        # loaded_count is unused, it only makes this task run after load_orders
        orders = merged_result["orders"]
        order_count = len(orders)
        # Decimal keeps money exact; amount is a string in XCom
        delivered_amount = sum(
            Decimal(o["amount"]) for o in orders if o["status"] == "DELIVERED"
        )
        rejected_rows = merged_result["rejected_total"]

        # Upsert: one row per date, safe to rerun.
        sql = """
            INSERT INTO daily_order_summary (summary_date, order_count, delivered_amount, rejected_rows)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (summary_date) DO UPDATE SET
                order_count      = EXCLUDED.order_count,
                delivered_amount = EXCLUDED.delivered_amount,
                rejected_rows    = EXCLUDED.rejected_rows
        """
        hook = PostgresHook(postgres_conn_id="orders_db")
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, (ds, order_count, delivered_amount, rejected_rows))
            conn.commit()
        finally:
            conn.close()

    files = list_files()
    cleaned = clean_file.expand(path=files)
    merged = merge_and_dedupe(cleaned)
    loaded = load_orders(merged)
    write_summary(merged, loaded)
    wait_for_folder >> files
