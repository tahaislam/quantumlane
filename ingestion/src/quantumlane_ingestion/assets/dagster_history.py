"""
Bounds Dagster's own metadata database.

Dagster keeps every run and its events forever; `retention:` in dagster.yaml only covers
schedule and sensor ticks. At ~3,000 runs a day that is ~3 GB a month. It filled the disk
in August 2026 and was cut by hand in September (docs/INCIDENTS.md, #12).
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta

from dagster import DagsterRunStatus, MetadataValue, RunsFilter, asset

# `context` is deliberately unannotated; see ttc.py.

KEEP_DAYS = 30

# Only the high-frequency jobs: they are practically all of the volume. Daily jobs keep
# their history, because that is how the UI knows which export partitions were done.
HIGH_FREQUENCY_JOBS = ("ttc_realtime_30s_job", "freshness_1m_job", "ttc_alerts_5m_job")

# Never a queued or running one, however old: run monitoring owns those.
FINISHED = [DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED]

# A normal night is ~3,000 runs. The budget is for a backlog: it is worked off over several
# nights instead of holding one of the three run slots for an hour.
TIME_BUDGET_SECONDS = 600
BATCH = 500


@asset(
    name="dagster_history_cleanup",
    group_name="ops",
    compute_kind="python",
    description=f"Deletes finished runs of the every-minute jobs after {KEEP_DAYS} days.",
)
def dagster_history_cleanup(context) -> None:
    """
    Delete old finished runs, oldest first, with their events, tags and captured logs.

    Uses Dagster's own API, not SQL on its tables, so a Dagster upgrade can't turn this into
    a corrupting query. Postgres reuses the freed space, which stops the growth, but the
    files don't shrink: see RUNBOOKS.md#dagster-history to reclaim disk after a backlog.
    """
    instance = context.instance
    before = datetime.now(UTC) - timedelta(days=KEEP_DAYS)
    deadline = time.monotonic() + TIME_BUDGET_SECONDS
    deleted: dict[str, int] = {}
    unfinished = False

    for job in HIGH_FREQUENCY_JOBS:
        deleted[job] = 0
        old = RunsFilter(job_name=job, statuses=FINISHED, created_before=before)
        while not unfinished:
            records = instance.get_run_records(old, limit=BATCH, ascending=True)
            if not records:
                break
            for record in records:
                if time.monotonic() > deadline:
                    unfinished = True
                    break
                run_id = record.dagster_run.run_id
                instance.delete_run(run_id)
                instance.compute_log_manager.delete_logs(prefix=[run_id])
                deleted[job] += 1

    if unfinished:
        context.log.warning("Time budget used up; the rest of the backlog waits for tomorrow.")
    context.add_output_metadata(
        {
            "runs_deleted": MetadataValue.int(sum(deleted.values())),
            "by_job": MetadataValue.json(deleted),
            "backlog_left": MetadataValue.bool(unfinished),
            "created_before": MetadataValue.text(before.isoformat()),
        }
    )
