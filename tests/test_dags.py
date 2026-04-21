"""Tests to validate DAG integrity and structure."""

import pytest
from unittest.mock import patch, MagicMock
from airflow.models import DagBag


DAG_FOLDER = "dags/"


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder=DAG_FOLDER, include_examples=False)


class TestDagIntegrity:
    def test_no_import_errors(self, dagbag):
        assert not dagbag.import_errors, (
            f"DAG import errors: {dagbag.import_errors}"
        )

    def test_expected_dags_present(self, dagbag):
        expected_dags = {"hello_world", "etl_pipeline", "data_quality_checks"}
        assert expected_dags.issubset(set(dagbag.dag_ids)), (
            f"Missing DAGs: {expected_dags - set(dagbag.dag_ids)}"
        )

    def test_dags_have_tags(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.tags, f"DAG '{dag_id}' has no tags"

    def test_dags_have_description(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.description, f"DAG '{dag_id}' has no description"

    def test_catchup_disabled(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert not dag.catchup, f"DAG '{dag_id}' has catchup enabled"

    def test_default_args_retries(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            default_args = dag.default_args
            assert "retries" in default_args, (
                f"DAG '{dag_id}' missing retries in default_args"
            )


class TestHelloWorldDag:
    def test_task_count(self, dagbag):
        dag = dagbag.get_dag("hello_world")
        assert len(dag.tasks) == 3

    def test_task_ids(self, dagbag):
        dag = dagbag.get_dag("hello_world")
        task_ids = {task.task_id for task in dag.tasks}
        assert task_ids == {"hello_task", "print_date", "bash_hello"}

    def test_task_dependencies(self, dagbag):
        dag = dagbag.get_dag("hello_world")
        hello_task = dag.get_task("hello_task")
        print_date = dag.get_task("print_date")
        bash_hello = dag.get_task("bash_hello")

        assert print_date in hello_task.downstream_list
        assert bash_hello in print_date.downstream_list


class TestEtlPipelineDag:
    def test_dag_exists(self, dagbag):
        assert "etl_pipeline" in dagbag.dag_ids

    def test_task_groups(self, dagbag):
        dag = dagbag.get_dag("etl_pipeline")
        task_ids = {task.task_id for task in dag.tasks}
        assert "extract.extract_data" in task_ids
        assert "extract.validate_data" in task_ids
        assert "transform.transform_data" in task_ids
        assert "load.load_data" in task_ids
        assert "send_notification" in task_ids

    def test_schedule_interval(self, dagbag):
        dag = dagbag.get_dag("etl_pipeline")
        assert dag.schedule_interval == "@hourly"


class TestDataQualityDag:
    def test_dag_exists(self, dagbag):
        assert "data_quality_checks" in dagbag.dag_ids

    def test_branch_task_exists(self, dagbag):
        dag = dagbag.get_dag("data_quality_checks")
        task_ids = {task.task_id for task in dag.tasks}
        assert "route_quality" in task_ids

    def test_all_branch_paths_exist(self, dagbag):
        dag = dagbag.get_dag("data_quality_checks")
        task_ids = {task.task_id for task in dag.tasks}
        assert "quality_passed" in task_ids
        assert "quality_failed" in task_ids


class TestEtlFunctions:
    def test_extract_data_returns_records(self):
        from dags.etl_pipeline_dag import extract_data
        mock_ti = MagicMock()
        context = {"ti": mock_ti}
        result = extract_data(**context)
        assert isinstance(result, list)
        assert len(result) > 0
        mock_ti.xcom_push.assert_called_once_with(key="raw_data", value=result)

    def test_validate_data_filters_invalid(self):
        from dags.etl_pipeline_dag import validate_data
        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = [
            {"id": 1, "name": "Alice", "amount": 100.0},
            {"id": 2, "name": "Bob", "amount": -5.0},
            {"id": 3, "name": "Charlie", "amount": 0},
        ]
        context = {"ti": mock_ti}
        result = validate_data(**context)
        assert len(result) == 1
        assert result[0]["name"] == "Alice"

    def test_transform_data_uppercases_names(self):
        from dags.etl_pipeline_dag import transform_data
        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = [
            {"id": 1, "name": "alice", "amount": 100.50},
        ]
        context = {"ti": mock_ti}
        result = transform_data(**context)
        assert result[0]["name"] == "ALICE"
        assert result[0]["amount_cents"] == 10050

    def test_route_on_quality_pass(self):
        from dags.data_quality_dag import route_on_quality
        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = 0.98
        context = {"ti": mock_ti}
        assert route_on_quality(**context) == "quality_passed"

    def test_route_on_quality_fail(self):
        from dags.data_quality_dag import route_on_quality
        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = 0.80
        context = {"ti": mock_ti}
        assert route_on_quality(**context) == "quality_failed"
