"""
Airflow DAG: ``github_compliance_monitor``.

Runs daily at 00:00 UTC and executes three tasks in order:

    extract >> transform >> load

* ``extract`` fetches PR metadata, reviews, status checks, and commits
  from the configured GitHub organization and writes a raw JSON dump.
* ``transform`` validates that JSON with a JSON-Schema, applies the
  compliance rules with Pandas, and produces a DataFrame + summary.
* ``load`` persists the DataFrame as Parquet and writes a summary JSON.

Data is passed between tasks using Airflow XComs (small pointers) and
the filesystem (large payloads).
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict

# Make ``src`` importable when the DAG file is evaluated by Airflow.
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402

from src.config import as_repo_relative, resolve_repo_path  # noqa: E402
from src.extract import run_extract  # noqa: E402
from src.load import run_load  # noqa: E402
from src.logger import get_logger  # noqa: E402
from src.transform import run_transform  # noqa: E402

log = get_logger("scytale.dag")


DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "scytale",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


def _extract(**context: Any) -> str:
    """Airflow callable for the extract step.

    Uses ``ts_nodash`` (e.g. ``20260421T000000``) as the run id so that
    retries of the same logical run write to the same filename. Returns
    the raw JSON path so downstream tasks can pull it via XCom.
    """
    run_id = context.get("ts_nodash") or context.get("ds_nodash")
    result = run_extract(run_id=run_id)
    log.info(
        "Extract task finished: repos=%d prs=%d path=%s",
        result.repositories,
        result.pull_requests,
        result.output_path,
    )
    return result.output_path


def _transform(**context: Any) -> str:
    """Airflow callable for the transform step.

    Reads the raw JSON via XCom, runs the transform, then writes the
    resulting DataFrame to a temporary JSON-lines file and pushes its
    path so the load step can re-hydrate it.
    """
    ti = context["ti"]
    raw_path = ti.xcom_pull(task_ids="extract")
    if not raw_path:
        raise RuntimeError("No raw path received from extract task.")
    run_id = context.get("ts_nodash") or context.get("ds_nodash")

    df, summary = run_transform(raw_path)

    # Persist the intermediate frame to disk so the load task can read
    # it without forcing XCom to carry a potentially-large payload.
    from src.config import SETTINGS, ensure_directories

    ensure_directories()
    interim_dir = SETTINGS.processed_dir / "_interim"
    interim_dir.mkdir(parents=True, exist_ok=True)
    df_path = interim_dir / f"compliance_{run_id}.parquet"
    summary_path = interim_dir / f"compliance_{run_id}.summary.json"

    df.to_parquet(df_path, engine="pyarrow", index=False)
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)

    ti.xcom_push(key="summary_path", value=as_repo_relative(summary_path))
    log.info(
        "Transform task finished: rows=%d compliant=%d rate=%.2f%%",
        summary["total_prs"],
        summary["compliant_prs"],
        summary["compliance_rate"] * 100,
    )
    return as_repo_relative(df_path)


def _load(**context: Any) -> Dict[str, Any]:
    """Airflow callable for the load step: persist Parquet + summary."""
    import pandas as pd

    ti = context["ti"]
    df_path = ti.xcom_pull(task_ids="transform")
    summary_path = ti.xcom_pull(task_ids="transform", key="summary_path")
    if not df_path or not summary_path:
        raise RuntimeError("Transform outputs missing from XCom.")

    run_id = context.get("ts_nodash") or context.get("ds_nodash")

    df = pd.read_parquet(resolve_repo_path(df_path))
    with open(resolve_repo_path(summary_path), "r", encoding="utf-8") as fh:
        summary = json.load(fh)

    result = run_load(df=df, summary=summary, run_id=run_id)
    log.info(
        "Load task finished: rows=%d parquet=%s summary=%s",
        result.rows_written,
        result.parquet_path,
        result.summary_path,
    )
    return {
        "parquet_path": result.parquet_path,
        "summary_path": result.summary_path,
        "rows_written": result.rows_written,
    }


with DAG(
    dag_id="github_compliance_monitor",
    description="Daily GitHub PR compliance monitoring for the Scytale-exercise org.",
    default_args=DEFAULT_ARGS,
    schedule="0 0 * * *",  # Daily at 12:00 AM UTC
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["scytale", "compliance", "github"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=_extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=_transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=_load,
    )

    extract_task >> transform_task >> load_task
