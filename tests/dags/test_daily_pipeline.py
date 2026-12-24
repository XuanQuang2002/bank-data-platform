from itertools import pairwise
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

DAGS_FOLDER = Path(__file__).parents[2] / "src" / "dags"


@pytest.fixture(scope="module")
def dag_bag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_dags_import_without_errors(dag_bag: DagBag) -> None:
    assert dag_bag.import_errors == {}


def test_daily_pipeline_runs_tasks_in_order(dag_bag: DagBag) -> None:
    # dags[...] reads the parsed file; get_dag() would query the metadata database.
    dag = dag_bag.dags["daily_pipeline"]
    order = ["wait_for_day", "reference_tables", "silver", "gold", "dbt_build"]

    assert sorted(dag.task_ids) == sorted(order)
    for upstream, downstream in pairwise(order):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}
