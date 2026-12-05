import ast
from pathlib import Path

DAG_FILE = Path("dags/nyc_taxi_pipeline_dag.py")


def test_dag_file_exists_and_valid_python_syntax():
    assert DAG_FILE.exists(), "File DAG tidak ditemukan"
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None


def test_dag_contains_required_tasks_and_alerting():
    source = DAG_FILE.read_text(encoding="utf-8")
    required_tokens = [
        "nyc_taxi_end_to_end_pipeline",
        "on_failure_callback",
        "notify_failure",
        "ingest_nyc_taxi",
        "validate_and_quarantine",
        "clean_and_transform",
        "load_star_schema",
        "run_analytics",
        "@monthly",
    ]
    for token in required_tokens:
        assert token in source, f"Komponen wajib DAG hilang: {token}"
