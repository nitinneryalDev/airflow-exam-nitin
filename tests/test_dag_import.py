from airflow.models import DagBag


def get_dagbag():
    # DagBag imports every file in dags/ the same way Airflow does.
    return DagBag(include_examples=False)


def test_no_import_errors():
    dagbag = get_dagbag()
    assert dagbag.import_errors == {}, f"Import errors: {dagbag.import_errors}"


def test_orders_pipeline_loaded():
    dagbag = get_dagbag()
    dag = dagbag.dags.get("orders_pipeline")
    assert dag is not None
    assert dag.catchup is False
    assert dag.default_args["retries"] == 2
    assert "wait_for_folder" in dag.task_ids
    assert "write_summary" in dag.task_ids


def test_orders_report_loaded():
    dagbag = get_dagbag()
    assert dagbag.dags.get("orders_report") is not None
