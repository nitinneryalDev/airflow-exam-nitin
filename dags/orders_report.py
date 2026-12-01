import logging

from airflow.sdk import DAG, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from datetime import datetime

from include.assets import summary_asset
from include.defaults import default_args    # same shared settings as orders_pipeline

log = logging.getLogger(__name__)

with DAG(
    dag_id="orders_report",
    schedule=[summary_asset],              # runs when the Asset is updated, not on a time schedule
    start_date=datetime(2026, 11, 1),
    catchup=False,
    default_args=default_args,
) as dag:

    @task
    def top_customers():
        # Total DELIVERED amount per customer across all loaded orders, top 3.
        sql = """
            SELECT customer_id, SUM(amount) AS total
            FROM orders
            WHERE status = 'DELIVERED'
            GROUP BY customer_id
            ORDER BY total DESC
            LIMIT 3
        """
        hook = PostgresHook(postgres_conn_id="orders_db")
        rows = hook.get_records(sql)       # [(customer_id, total), ...]

        for rank, (customer_id, total) in enumerate(rows, start=1):
            log.info("Top %s: customer=%s delivered_amount=%s", rank, customer_id, total)
        return [(c, str(t)) for c, t in rows]   # strings keep the XCom JSON-safe

    top_customers()
