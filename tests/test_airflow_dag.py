"""Tests for the GeoPulse Airflow DAG integration."""

import sys
import types
from types import SimpleNamespace

import pytest

from src.member1_data_eng.orchestration.dags import mobility_etl_pipeline_dag as dag_module


def test_dag_module_imports_without_airflow():
    """The module remains importable when Airflow is not installed."""
    assert callable(dag_module.run_geopulse_pipeline)

    if not dag_module.AIRFLOW_AVAILABLE:
        assert dag_module.dag is None


def test_pipeline_callable_returns_success_summary(monkeypatch):
    """The Airflow callable returns the orchestrator summary."""
    expected = {"overall_status": "SUCCESS", "stages_failed": 0}

    class FakeOrchestrator:
        def run_pipeline(self, **kwargs):
            assert kwargs == {"run_generation": False, "fail_fast": True}
            return SimpleNamespace(
                overall_status="SUCCESS",
                stages_failed=0,
                execution_id="TEST_EXEC_001",
                to_dict=lambda: expected,
            )

    fake_module = types.ModuleType(
        "src.member1_data_eng.pipeline.pipeline_orchestrator"
    )
    fake_module.GeoPulsePipelineOrchestrator = FakeOrchestrator
    monkeypatch.setitem(
        sys.modules,
        "src.member1_data_eng.pipeline.pipeline_orchestrator",
        fake_module,
    )

    assert dag_module.run_geopulse_pipeline() == expected


def test_pipeline_callable_raises_on_failed_summary(monkeypatch):
    """Airflow must receive an exception when the pipeline reports failure."""

    class FakeOrchestrator:
        def run_pipeline(self, **kwargs):
            return SimpleNamespace(
                overall_status="FAILED",
                stages_failed=1,
                execution_id="TEST_EXEC_002",
                to_dict=lambda: {"overall_status": "FAILED"},
            )

    fake_module = types.ModuleType(
        "src.member1_data_eng.pipeline.pipeline_orchestrator"
    )
    fake_module.GeoPulsePipelineOrchestrator = FakeOrchestrator
    monkeypatch.setitem(
        sys.modules,
        "src.member1_data_eng.pipeline.pipeline_orchestrator",
        fake_module,
    )

    with pytest.raises(dag_module.AirflowException, match="1 failed stages"):
        dag_module.run_geopulse_pipeline()
