"""
@File    :   rop_fl003_0300_erp_gcp_auditDataform.py
@Time    :   2026-12-21
@Author  :   Gabriel SURIER
@Purpose :   Log every action of one Dataform invocation into ops.ts_log_dataform.

@Description :
The DAG passes the full name of the Dataform invocation it has just run, in
ROP_DATAFORM_INVOCATION. Each action of this invocation is read from the Dataform
API, then completed with its BigQuery job (statement type, DML statistics, bytes
billed) and the row count of its table. Metadata calls only, nothing is billed.
One row per action, failed or skipped included, goes into ops.ts_log_dataform.
No NULL: '#', 0 and 9999-12-31 are the defaults. Google reads the credentials.
"""

# pylint: disable=invalid-name
# The module name follows the project naming sheet, which is not snake_case.

import logging
import sys
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from typing import Final
from zoneinfo import ZoneInfo

from google.api_core.exceptions import GoogleAPIError, NotFound
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import bigquery, dataform_v1

# The protobuf classes are generated at import time, pylint cannot see them.
from google.protobuf.timestamp_pb2 import Timestamp  # pylint: disable=no-name-in-module
from pydantic import ValidationError
from sqlalchemy import Engine
from sqlalchemy.exc import SQLAlchemyError

from shared.rop_common.rop_db import build_engine, reflect_table
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import DatabaseSettings, DataformAuditSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "erp_gcp_auditDataform"
LOG_TABLE: Final[str] = "ops.ts_log_dataform"
PARIS: Final[ZoneInfo] = ZoneInfo("Europe/Paris")
UNKNOWN_CD: Final[str] = "#"
UNKNOWN_TS: Final[datetime] = datetime(9999, 12, 31, tzinfo=UTC)


@contextmanager
def google_call(what: str) -> Iterator[None]:
    """Turns a failed Google API call into an IngestionError.

    Example: with google_call("Job abc"): ... raises 'Job abc not readable: <error>'.

    Args:
        what: The thing being read, at the start of the error message.

    Yields:
        Nothing, the call to protect runs in the body of the with.

    Raises:
        IngestionError: If the body raises a Google API error.
    """
    try:
        yield
    except GoogleAPIError as exc:
        raise IngestionError(f"{what} not readable: {exc}") from exc


def open_clients(
    settings: DataformAuditSettings,
) -> tuple[dataform_v1.DataformClient, bigquery.Client]:
    """Opens the Dataform and BigQuery clients with the credentials of the environment.

    Args:
        settings: The project and the location of the BigQuery jobs.

    Returns:
        The Dataform client and the BigQuery client.

    Raises:
        IngestionError: If Google finds no credentials.
    """
    try:
        return dataform_v1.DataformClient(), bigquery.Client(
            project=settings.rop_gcp_project, location=settings.rop_bq_location
        )
    except DefaultCredentialsError as exc:
        raise IngestionError(
            "No Google credentials, check GOOGLE_APPLICATION_CREDENTIALS"
        ) from exc


def list_actions(
    client: dataform_v1.DataformClient, invocation_name: str
) -> list[dataform_v1.WorkflowInvocationAction]:
    """Reads every action of one workflow invocation.

    Args:
        client: The Dataform client.
        invocation_name: Full name of the workflow invocation.

    Returns:
        The actions of the invocation, in the order given by Dataform.
    """
    request = dataform_v1.QueryWorkflowInvocationActionsRequest(name=invocation_name)
    with google_call(f"Actions of {invocation_name}"):
        return list(client.query_workflow_invocation_actions(request=request))


def get_job(client: bigquery.Client, job_id: str) -> bigquery.QueryJob | None:
    """Reads the BigQuery job of an action, if it has one.

    Args:
        client: The BigQuery client.
        job_id: The id of the job, empty when the action never started.

    Returns:
        The job, or None when the action has no job.
    """
    if not job_id:
        return None
    with google_call(f"Job {job_id}"):
        job = client.get_job(job_id)
    return job if isinstance(job, bigquery.QueryJob) else None


def sum_dml_stats(
    client: bigquery.Client, job: bigquery.QueryJob | None
) -> bigquery.DmlStats:
    """Adds the DML statistics of a job and of its child jobs.

    Dataform runs each action as a script: the script itself has no DML statistics,
    they are on its child jobs, one per statement.
    Example: a script whose MERGE inserts 3 rows and updates 2 gives (3, 0, 2).

    Args:
        client: The BigQuery client.
        job: The job of the action, None when the action never started.

    Returns:
        The rows inserted, deleted and updated, 0 for a job without DML.
    """
    if job is None:
        return bigquery.DmlStats()
    jobs: list[bigquery.QueryJob | None] = [job]
    if job.num_child_jobs:
        with google_call(f"Child jobs of {job.job_id}"):
            children = list(client.list_jobs(parent_job=job.job_id))
        jobs += [get_job(client, child.job_id) for child in children]
    stats = [item.dml_stats for item in jobs if item is not None and item.dml_stats]
    return bigquery.DmlStats(
        inserted_row_count=sum(item.inserted_row_count for item in stats),
        deleted_row_count=sum(item.deleted_row_count for item in stats),
        updated_row_count=sum(item.updated_row_count for item in stats),
    )


def count_rows(client: bigquery.Client, target: dataform_v1.Target) -> int:
    """Reads the number of rows of a table from its metadata, 0 for a view.

    Example: raw.raw_customer after the load gives the rows of the delta.

    Args:
        client: The BigQuery client.
        target: The Dataform target of the action.

    Returns:
        The number of rows, 0 if the table does not exist or is a view.
    """
    table_id = f"{target.database}.{target.schema}.{target.name}"
    rows = 0
    # A table that does not exist has no rows, any other Google error is raised.
    with google_call(f"Metadata of {table_id}"), suppress(NotFound):
        rows = int(client.get_table(table_id).num_rows or 0)
    return rows


def to_utc(value: Timestamp) -> datetime:
    """Converts a protobuf timestamp to a UTC datetime, the unknown date when unset.

    Example: an action that never started has an empty start time, which gives
    9999-12-31 00:00 UTC.

    Args:
        value: A timestamp of the Dataform API.

    Returns:
        The timestamp in UTC, or 9999-12-31 00:00 UTC.
    """
    if not value.seconds and not value.nanos:
        return UNKNOWN_TS
    return value.ToDatetime(tzinfo=UTC)


def job_columns(
    job: bigquery.QueryJob | None, dml: bigquery.DmlStats, failure_reason: str
) -> dict[str, object]:
    """Builds the columns that come from the BigQuery job, with the project defaults.

    Args:
        job: The BigQuery job of the action, None when the action never started.
        dml: The rows changed by the job and its child jobs.
        failure_reason: The failure reason given by Dataform, empty if none.

    Returns:
        The job columns of the log row, keyed by column name.
    """
    if job is None:
        return {
            "ts_log_job_id": UNKNOWN_CD,
            "ts_log_statement_type_cd": UNKNOWN_CD,
            "ts_log_inserted_row_num": 0,
            "ts_log_updated_row_num": 0,
            "ts_log_deleted_row_num": 0,
            "ts_log_bytes_billed_num": 0,
            "ts_log_error_desc": failure_reason or UNKNOWN_CD,
        }
    error = (job.error_result or {}).get("message")
    return {
        "ts_log_job_id": job.job_id,
        "ts_log_statement_type_cd": job.statement_type or job.job_type,
        "ts_log_inserted_row_num": dml.inserted_row_count,
        "ts_log_updated_row_num": dml.updated_row_count,
        "ts_log_deleted_row_num": dml.deleted_row_count,
        "ts_log_bytes_billed_num": int(job.total_bytes_billed or 0),
        "ts_log_error_desc": error or failure_reason or UNKNOWN_CD,
    }


def build_row(
    action: dataform_v1.WorkflowInvocationAction,
    job: bigquery.QueryJob | None,
    dml: bigquery.DmlStats,
    row_num: int,
    invocation_id: str,
) -> dict[str, object]:
    """Builds the log row of one action, with the defaults of the project.

    Args:
        action: The Dataform action.
        job: Its BigQuery job, None when the action never started.
        dml: The rows changed by the job and its child jobs.
        row_num: The number of rows of the target table.
        invocation_id: The id of the workflow invocation.

    Returns:
        The row to insert, keyed by column name.
    """
    now = datetime.now(UTC)
    return {
        **job_columns(job, dml, action.failure_reason),
        "ts_log_invocation_id": invocation_id,
        "ts_log_layer_cd": action.target.schema or UNKNOWN_CD,
        "ts_log_table_desc": action.target.name or UNKNOWN_CD,
        "ts_log_action_state_cd": action.state.name,
        "ts_log_table_row_num": row_num,
        "ts_log_start_ts": to_utc(action.invocation_timing.start_time),
        "ts_log_end_ts": to_utc(action.invocation_timing.end_time),
        # Paris local time for reading, ts_log_run_ts stays the UTC reference.
        "tec_load_ts": now.astimezone(PARIS).replace(tzinfo=None),
        "ts_log_run_ts": now,
    }


def collect_rows(
    df_client: dataform_v1.DataformClient,
    bq_client: bigquery.Client,
    invocation_name: str,
) -> list[dict[str, object]]:
    """Builds one log row per action of the invocation.

    Args:
        df_client: The Dataform client.
        bq_client: The BigQuery client.
        invocation_name: Full name of the workflow invocation.

    Returns:
        The rows to insert, one per action.
    """
    invocation_id = invocation_name.rsplit("/", 1)[-1]
    rows = []
    for action in list_actions(df_client, invocation_name):
        job = get_job(bq_client, action.bigquery_action.job_id)
        row_num = count_rows(bq_client, action.target) if job is not None else 0
        dml = sum_dml_stats(bq_client, job)
        rows.append(build_row(action, job, dml, row_num, invocation_id))
    return rows


def insert_rows(engine: Engine, rows: list[dict[str, object]]) -> int:
    """Inserts the log rows in one transaction.

    Args:
        engine: The SQLAlchemy engine bound to the PostgreSQL database.
        rows: The rows to insert.

    Returns:
        The number of rows inserted.
    """
    if not rows:
        return 0
    table = reflect_table(engine, LOG_TABLE)
    with engine.begin() as connection:
        connection.execute(table.insert(), rows)
    return len(rows)


def main(invocation_name: str | None = None) -> int:
    """Logs every action of one Dataform invocation.

    A failed Dataform action is logged, not raised: the run task of the DAG already
    fails in that case. Only an audit that cannot read or write fails here.

    Args:
        invocation_name: Full name of the invocation, None to read it from
            ROP_DATAFORM_INVOCATION, set by the DAG.

    Returns:
        0 when the actions are logged, 1 when the audit fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        settings = (
            DataformAuditSettings()
            if invocation_name is None
            else DataformAuditSettings(rop_dataform_invocation=invocation_name)
        )
        df_client, bq_client = open_clients(settings)
        rows = collect_rows(df_client, bq_client, settings.rop_dataform_invocation)
        inserted = insert_rows(build_engine(DatabaseSettings()), rows)
    except (IngestionError, SQLAlchemyError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1
    failed = sum(1 for row in rows if row["ts_log_action_state_cd"] == "FAILED")
    logger.info(
        "OK flow=%s invocation=%s actions=%d failed=%d",
        FLOW_NAME,
        settings.rop_dataform_invocation,
        inserted,
        failed,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
