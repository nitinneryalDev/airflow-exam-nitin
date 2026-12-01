from airflow.sdk import Asset

# Shared Asset: orders_pipeline updates it, orders_report is scheduled on it.
# Defined once so both DAGs use exactly the same name.
summary_asset = Asset("daily_order_summary")
