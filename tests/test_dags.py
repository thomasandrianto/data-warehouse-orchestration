import pytest
from airflow.models import DagBag

@pytest.fixture
def dagbag():
    return DagBag(dag_folder='dags/', include_examples=False)

def test_dag_loaded(dagbag):
    """Test apakah semua DAG berhasil di-load oleh Airflow"""
    assert dagbag.import_errors == {}
    assert len(dagbag.dags) > 0

def test_dag_structure(dagbag):
    """Test apakah setiap DAG memiliki setidaknya satu task"""
    for dag_id, dag in dagbag.dags.items():
        assert len(dag.tasks) > 0