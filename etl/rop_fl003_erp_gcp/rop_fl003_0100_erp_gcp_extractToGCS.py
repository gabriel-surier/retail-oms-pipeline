"""
@File    :   rop_fl003_0100_erp_gcp_extractToGCS.py
@Time    :   2026-12-16
@Author  :   Gabriel SURIER
@Purpose :   Extract the oms tables into Parquet files on Cloud Storage, INIT or DELTA.

@Description :
One Parquet file per table is written to gs://<bucket>/<PREFIX>/<table>.parquet and
replaced at every run, so a rerun gives the same files. The mode is ROP_LOAD_MOD,
like in the API ERP flow: INIT writes every row of the tables, any other value is
DELTA and writes the rows with an updated_ts from J-ROP_DELTA_DAYS to J-1. The outbox
is insert only and has no updated_ts: its window is on event_ts. It is the source of
raw.status_event_history.
Every row carries tec_load_ts, the extraction date in UTC, the same for all the tables
of a run. The later load into BigQuery raw reads these files.
The Parquet schema is explicit, so an empty window still gives a valid file with
the right columns and types.
Extra dependencies beyond the declared stack: google-cloud-storage and pyarrow.
Credentials: Google reads GOOGLE_APPLICATION_CREDENTIALS, nothing is stored here.
"""

# pylint: disable=invalid-name
# The module name follows the project naming sheet, which is not snake_case.

import io
import logging
import sys
from datetime import UTC, datetime, timedelta
from typing import Final

import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core.exceptions import GoogleAPIError
from google.auth.exceptions import DefaultCredentialsError
from google.cloud.storage import Bucket, Client
from pydantic import ValidationError
from sqlalchemy import Engine, select
from sqlalchemy.exc import SQLAlchemyError

from shared.rop_common.rop_db import build_engine, reflect_table
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import DatabaseSettings, GcsSettings, OmsSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "erp_gcp_extractToGCS"
PREFIX: Final[str] = "rop_fl003_0100_erp_gcp_extractToGCS/raw"
SCHEMA_NAME: Final[str] = "oms."
WINDOW_COLUMN: Final[str] = "updated_ts"
# Tables without updated_ts, with the column that carries their window.
WINDOW_COLUMNS: Final[dict[str, str]] = {"oms.outbox": "event_ts"}
LOAD_COLUMN: Final[str] = "tec_load_ts"
# Value of ROP_LOAD_MOD that extracts every row, any other value is DELTA.
INIT_MODE: Final[str] = "INIT"
# ASSUMPTION: oms timestamps are naive UTC, so the files carry them as UTC timestamps.
TS: Final[pa.DataType] = pa.timestamp("us", tz="UTC")
# Columns read from the oms tables, extract_table adds tec_load_ts to each file.
SCHEMAS: Final[dict[str, pa.Schema]] = {
    "oms.customer": pa.schema(
        [
            ("customer_id", pa.int32()),
            ("customer_cd", pa.string()),
            ("segment_cd", pa.string()),
            ("country_cd", pa.string()),
            ("created_ts", TS),
            ("updated_ts", TS),
        ]
    ),
    "oms.product": pa.schema(
        [
            ("product_id", pa.int32()),
            ("product_cd", pa.string()),
            ("created_ts", TS),
            ("updated_ts", TS),
            ("category_cd", pa.string()),
            ("brand_name", pa.string()),
            ("product_name", pa.string()),
            ("unit_price_amt", pa.decimal128(10, 2)),
            ("is_active", pa.bool_()),
        ]
    ),
    "oms.carrier": pa.schema(
        [
            ("carrier_id", pa.int32()),
            ("carrier_cd", pa.string()),
            ("carrier_name", pa.string()),
            ("service_cd", pa.string()),
            ("promised_days_num", pa.int32()),
            ("is_active", pa.bool_()),
            ("created_ts", TS),
            ("updated_ts", TS),
        ]
    ),
    "oms.sales_order": pa.schema(
        [
            ("order_id", pa.int32()),
            ("order_cd", pa.string()),
            ("customer_id", pa.int32()),
            ("carrier_id", pa.int32()),
            ("created_ts", TS),
            ("updated_ts", TS),
        ]
    ),
    "oms.order_line": pa.schema(
        [
            ("order_line_id", pa.int64()),
            ("line_cd", pa.string()),
            ("order_id", pa.int32()),
            ("created_ts", TS),
            ("product_id", pa.int32()),
            ("quantity_num", pa.int32()),
            ("unit_price_amt", pa.decimal128(10, 2)),
            ("vat_rate_num", pa.decimal128(5, 2)),
            ("updated_ts", TS),
            ("deleted_ts", TS),
        ]
    ),
    "oms.outbox": pa.schema(
        [
            ("outbox_id", pa.int64()),
            ("event_id", pa.int64()),
            ("event_cd", pa.string()),
            ("order_id", pa.int32()),
            ("customer_id", pa.int32()),
            ("status_cd", pa.string()),
            ("event_ts", TS),
        ]
    ),
}


def compute_window(delta_days: int, now: datetime) -> tuple[datetime, datetime]:
    """Computes the extraction window, from J-delta_days to J-1 included.

    Both bounds are naive UTC midnights, like the oms timestamps. The end is
    excluded. Example: now = 2026-12-16 01:00 UTC and delta_days = 5 give
    2026-12-11 00:00 and 2026-12-16 00:00.

    Args:
        delta_days: The number of days to extract, at least 1.
        now: The current time, with a time zone.

    Returns:
        The start (included) and the end (excluded) of the window.

    Raises:
        IngestionError: If delta_days is lower than 1.
    """
    if delta_days < 1:
        raise IngestionError(f"ROP_DELTA_DAYS must be at least 1, got {delta_days}")
    # ASSUMPTION: the days are UTC days, the night run is at 02:00 Paris, same date.
    end = now.astimezone(UTC).replace(
        hour=0, minute=0, second=0, microsecond=0, tzinfo=None
    )
    return end - timedelta(days=delta_days), end


def pick_window(
    load_mod: str, delta_days: int, now: datetime
) -> tuple[datetime, datetime] | None:
    """Picks the rows to extract from the load mode.

    INIT gives no window, so every row of the tables is extracted. Any other mode
    is DELTA, the last delta_days days. Example: INIT gives None, DELTA at
    2026-12-16 01:00 UTC with 5 days gives 2026-12-11 00:00 to 2026-12-16 00:00.

    Args:
        load_mod: The load mode of the run, ROP_LOAD_MOD.
        delta_days: The number of days of the DELTA window, ROP_DELTA_DAYS.
        now: The current time, with a time zone.

    Returns:
        The start (included) and the end (excluded) of the window, None for INIT.
    """
    if load_mod == INIT_MODE:
        return None
    return compute_window(delta_days, now)


def select_rows(
    engine: Engine,
    table_name: str,
    columns: list[str],
    window: tuple[datetime, datetime] | None,
) -> list[dict[str, object]]:
    """Reads the rows of a table, all of them or only those of the window.

    Args:
        engine: The SQLAlchemy engine bound to the OLTP database.
        table_name: The table as schema.table, for example 'oms.customer'.
        columns: The columns to read, in the order of the Parquet file.
        window: The start (included) and the end (excluded) of the window column of
            the table, or None to read every row.

    Returns:
        One dict per row, keyed by column name.

    Raises:
        IngestionError: If the table does not have one of the columns.
    """
    table = reflect_table(engine, table_name)
    missing = [name for name in columns if name not in table.c]
    if missing:
        raise IngestionError(f"Columns missing in table {table.fullname}: {missing}")
    statement = select(*(table.c[name] for name in columns))
    if window is not None:
        window_ts = table.c[WINDOW_COLUMNS.get(table_name, WINDOW_COLUMN)]
        statement = statement.where(window_ts >= window[0], window_ts < window[1])
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(statement).mappings()]


def build_arrow_table(rows: list[dict[str, object]], schema: pa.Schema) -> pa.Table:
    """Builds an Arrow table with the given schema, empty if there is no row.

    Example: a row with created_ts 2026-12-15 10:00 (naive) gets the time zone UTC.

    Args:
        rows: The rows to write, keyed by column name.
        schema: The Arrow schema of the file.

    Returns:
        The table, with the types of the schema.

    Raises:
        IngestionError: If a value does not fit the type of its column.
    """
    utc_rows = [
        {
            name: value.replace(tzinfo=UTC) if isinstance(value, datetime) else value
            for name, value in row.items()
        }
        for row in rows
    ]
    try:
        return pa.Table.from_pylist(utc_rows, schema=schema)
    except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
        raise IngestionError(f"Rows do not fit the Parquet schema: {exc}") from exc


def to_parquet_bytes(table: pa.Table) -> bytes:
    """Serializes an Arrow table as the content of a Parquet file.

    Args:
        table: The table to serialize.

    Returns:
        The bytes of the Parquet file.
    """
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def open_bucket(settings: GcsSettings) -> Bucket:
    """Opens the bucket with the credentials found in the environment.

    Args:
        settings: The name of the bucket.

    Returns:
        The bucket, not checked until the first upload.

    Raises:
        IngestionError: If Google finds no credentials.
    """
    try:
        client = Client()
    except DefaultCredentialsError as exc:
        raise IngestionError(
            "No Google credentials, check GOOGLE_APPLICATION_CREDENTIALS"
        ) from exc
    return client.bucket(settings.rop_gcs_bucket)


def upload_parquet(bucket: Bucket, blob_name: str, data: bytes) -> None:
    """Writes a file in the bucket, and replaces it if it already exists.

    Args:
        bucket: The target bucket.
        blob_name: The path of the file in the bucket.
        data: The content of the file.

    Raises:
        IngestionError: If Cloud Storage refuses the upload.
    """
    try:
        bucket.blob(blob_name).upload_from_string(
            data, content_type="application/octet-stream"
        )
    except GoogleAPIError as exc:
        raise IngestionError(f"Upload of {blob_name} failed: {exc}") from exc


def extract_table(
    engine: Engine,
    bucket: Bucket,
    table_name: str,
    window: tuple[datetime, datetime] | None,
    load_ts: datetime,
) -> int:
    """Extracts one table to its Parquet file, in full or for the window.

    Args:
        engine: The SQLAlchemy engine bound to the OLTP database.
        bucket: The target bucket.
        table_name: The table as schema.table, a key of SCHEMAS.
        window: The start (included) and the end (excluded) of the window column of
            the table, or None to extract every row.
        load_ts: The extraction date in UTC, written in tec_load_ts on every row.

    Returns:
        The number of rows written.
    """
    schema = SCHEMAS[table_name]
    rows = select_rows(engine, table_name, schema.names, window)
    stamped_rows = [{**row, LOAD_COLUMN: load_ts} for row in rows]
    file_schema = schema.append(pa.field(LOAD_COLUMN, TS))
    data = to_parquet_bytes(build_arrow_table(stamped_rows, file_schema))
    blob_name = f"{PREFIX}/{table_name.removeprefix(SCHEMA_NAME)}.parquet"
    upload_parquet(bucket, blob_name, data)
    logger.info("OK table=%s rows=%d file=%s", table_name, len(rows), blob_name)
    return len(rows)


def main() -> int:
    """Extracts every table, in full (INIT) or for the DELTA window, and logs it.

    A failure stops the run, the files already written are replaced at the next
    run. The DAG must load BigQuery only after this task succeeds.

    Returns:
        0 when the flow succeeds, 1 when it fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        now = datetime.now(UTC)
        oms = OmsSettings()
        # ASSUMPTION: the INIT tables fit in memory, like the INIT events of flow 2.
        window = pick_window(oms.rop_load_mod, oms.rop_delta_days, now)
        engine = build_engine(DatabaseSettings())
        bucket = open_bucket(GcsSettings())
        total = sum(
            extract_table(engine, bucket, name, window, now) for name in SCHEMAS
        )
    except (IngestionError, SQLAlchemyError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1
    logger.info(
        "OK flow=%s mode=%s window=%s rows=%d",
        FLOW_NAME,
        oms.rop_load_mod,
        window,
        total,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
