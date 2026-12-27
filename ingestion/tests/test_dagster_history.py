"""Dagster history cleanup: what it deletes, and above all what it must not."""

from __future__ import annotations

from typing import Any

import pytest
from dagster import DagsterInstance, DagsterRunStatus, build_asset_context
from dagster._core.test_utils import create_run_for_test

from quantumlane_ingestion.assets import dagster_history as dh
from quantumlane_ingestion.definitions import defs

MINUTE_JOB = dh.HIGH_FREQUENCY_JOBS[0]


def _cleanup(instance: DagsterInstance) -> dict[str, Any]:
    context = build_asset_context(instance=instance)
    dh.dagster_history_cleanup(context)
    return {k: v.value for k, v in (context.get_output_metadata("result") or {}).items()}


@pytest.fixture
def everything_is_old(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dh, "KEEP_DAYS", -1)  # the cutoff is tomorrow


def test_only_finished_minute_job_runs_are_deleted(everything_is_old: None) -> None:
    with DagsterInstance.ephemeral() as instance:
        for job in dh.HIGH_FREQUENCY_JOBS:
            for status in dh.FINISHED:
                create_run_for_test(instance, job_name=job, status=status)
        keep = {
            create_run_for_test(instance, job_name=job, status=status).run_id
            for job, status in (
                (MINUTE_JOB, DagsterRunStatus.STARTED),
                (MINUTE_JOB, DagsterRunStatus.STARTING),
                ("parquet_export_daily_job", DagsterRunStatus.SUCCESS),
            )
        }
        metadata = _cleanup(instance)
        assert {r.run_id for r in instance.get_runs()} == keep
        assert (metadata["runs_deleted"], metadata["backlog_left"]) == (9, False)


def test_recent_runs_are_kept() -> None:
    with DagsterInstance.ephemeral() as instance:
        create_run_for_test(instance, job_name=MINUTE_JOB, status=DagsterRunStatus.SUCCESS)
        assert _cleanup(instance)["runs_deleted"] == 0
        assert instance.get_runs_count() == 1


def test_a_backlog_stops_at_the_time_budget(
    everything_is_old: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(dh, "TIME_BUDGET_SECONDS", -1)
    with DagsterInstance.ephemeral() as instance:
        create_run_for_test(instance, job_name=MINUTE_JOB, status=DagsterRunStatus.SUCCESS)
        metadata = _cleanup(instance)
        assert (metadata["runs_deleted"], metadata["backlog_left"]) == (0, True)
        assert instance.get_runs_count() == 1


def test_it_targets_real_jobs_and_is_scheduled() -> None:
    """A renamed job would silently stop being cleaned."""
    repository = defs.get_repository_def()
    assert set(dh.HIGH_FREQUENCY_JOBS) <= set(repository.job_names)
    minute_jobs = {
        s.job_name for s in repository.schedule_defs if str(s.cron_schedule).split()[1] == "*"
    }
    assert minute_jobs == set(dh.HIGH_FREQUENCY_JOBS)  # a new frequent job needs a decision
    assert "dagster_history_daily" in {s.name for s in repository.schedule_defs}
