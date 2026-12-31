"""
@File    :   rop_api.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Shared steps of the API ERP flows: fetch the events, derive keys, insert

@Description :
Every flow rop_fl002 reads the same events from the OMS API, then keeps the part
that belongs to its own table. This module holds what the four flows share.
"""

import logging
import os
from collections.abc import Iterable, Sequence
from datetime import datetime, time
from typing import Annotated, Final
from zoneinfo import ZoneInfo

import httpx
import pandas as pd
from pydantic import Field, TypeAdapter
from sqlalchemy import Engine, Table
from sqlalchemy.dialects.postgresql import insert

from shared.generator.rop_generator import LineChanged, OrderCreated, StatusChanged
from shared.rop_common.rop_db import to_records
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_settings import INIT_MODE, ApiSettings, OmsSettings

logger = logging.getLogger(__name__)

# One NDJSON line is one event, the "kind" field tells which model to use.
EVENT_ADAPTER: Final[TypeAdapter[OrderCreated | StatusChanged | LineChanged]] = (
    TypeAdapter(
        Annotated[
            OrderCreated | StatusChanged | LineChanged, Field(discriminator="kind")
        ]
    )
)


class ExtractionError(IngestionError):
    """Raised when the API cannot be called, or sends a code or a window we reject."""


def ask_bound(name: str, timezone: ZoneInfo) -> datetime:
    """Asks a bound of the DELTA window in the terminal, for a run without the DAG.

    Example: '2026-12-29 10:00' gives 2026-12-29 10:00+01:00 with Europe/Paris.

    Args:
        name: The environment variable to fill, ROP_WINDOW_START or ROP_WINDOW_END.
        timezone: The time zone of an answer that has none.

    Returns:
        The bound, with a time zone.

    Raises:
        ExtractionError: If there is no terminal, or the answer is not a date.
    """
    try:
        answer = input(f"{name} ({timezone.key}, YYYY-MM-DD HH:MM): ").strip()
    except EOFError as exc:
        # A container has no terminal: the DAG must give the window.
        raise ExtractionError(f"Mode DELTA needs {name}") from exc
    try:
        bound = datetime.fromisoformat(answer)
    except ValueError as exc:
        raise ExtractionError(f"{name}: {answer!r} is not a date") from exc
    if bound.tzinfo is None:
        bound = bound.replace(tzinfo=timezone)
    # The next workflows of the same run read it here, so it is asked only once.
    os.environ[name] = bound.isoformat()
    return bound


def build_requests(
    oms: OmsSettings, api: ApiSettings, now: datetime
) -> list[tuple[str, dict[str, str]]]:
    """Builds the API calls of the run from the load mode.

    INIT reads the history up to yesterday, then today up to now. DELTA reads the
    window given by the DAG, or asks for it when the flow is run by hand.
    Example: INIT at 2026-12-02 10:00 Paris gives /oms/events?start_date=2026-01-01
    then the window from 2026-12-02 00:00+01:00 to now.

    Args:
        oms: The simulation settings, with the load mode and the init date.
        api: The API settings, with the DELTA window.
        now: The current moment, with a time zone.

    Returns:
        The path and the query parameters of each call, in the order to run them.

    Raises:
        ExtractionError: If the DELTA window is missing, or has no time zone.
    """
    paris = ZoneInfo(oms.rop_timezone)
    if oms.rop_load_mod == INIT_MODE:
        today = datetime.combine(now.astimezone(paris).date(), time.min, tzinfo=paris)
        return [
            (api.rop_events_path, {"start_date": oms.rop_init_date.isoformat()}),
            (
                api.rop_window_path,
                {"start_ts": today.isoformat(), "end_ts": now.isoformat()},
            ),
        ]
    start = api.rop_window_start or ask_bound("ROP_WINDOW_START", paris)
    end = api.rop_window_end or ask_bound("ROP_WINDOW_END", paris)
    if start.tzinfo is None or end.tzinfo is None:
        raise ExtractionError("ROP_WINDOW_START and ROP_WINDOW_END need a time zone")
    return [
        (
            api.rop_window_path,
            {"start_ts": start.isoformat(), "end_ts": end.isoformat()},
        )
    ]


def parse_events(
    lines: Iterable[str],
) -> list[OrderCreated | StatusChanged | LineChanged]:
    """Turns NDJSON lines into events, ignoring the blank lines.

    Example: '{"kind":"status_changed",...}' gives a StatusChanged.

    Args:
        lines: The lines of the API response.

    Returns:
        The events, in the order of the lines.
    """
    return [EVENT_ADAPTER.validate_json(line) for line in lines if line.strip()]


def fetch_events(
    oms: OmsSettings, api: ApiSettings, now: datetime
) -> list[OrderCreated | StatusChanged | LineChanged]:
    """Calls the API and returns the events, in the order of the simulated dates.

    ASSUMPTION: the INIT history fits in memory as a list of events.

    Args:
        oms: The simulation settings.
        api: The API settings.
        now: The current moment, with a time zone.

    Returns:
        The events of every call, in the order of the calls.

    Raises:
        ExtractionError: If a call fails or the answer is not a success.
    """
    events: list[OrderCreated | StatusChanged | LineChanged] = []
    try:
        with httpx.Client(
            base_url=api.rop_api_url, timeout=api.rop_api_timeout_s
        ) as client:
            for path, params in build_requests(oms, api, now):
                with client.stream("GET", path, params=params) as response:
                    response.raise_for_status()
                    events.extend(parse_events(response.iter_lines()))
    except httpx.HTTPError as exc:
        raise ExtractionError(f"API call failed: {exc}") from exc
    logger.info("events read=%d", len(events))
    return events


def derive_key(code: str, prefix: str) -> int:
    """Derives the integer key of a source code.

    Example: derive_key('CMD-0000100001', 'CMD') returns 100001.

    Args:
        code: The source code, as PREFIX-digits.
        prefix: The expected prefix, without the dash.

    Returns:
        The digits of the code as an integer.

    Raises:
        ExtractionError: If the code does not have the expected format.
    """
    head, _, digits = code.partition("-")
    if head != prefix or not (digits.isascii() and digits.isdigit()):
        raise ExtractionError(f"Code {code!r} does not match {prefix}-<digits>")
    return int(digits)


def insert_new_rows(
    frame: pd.DataFrame, engine: Engine, table: Table, conflict_columns: Sequence[str]
) -> int:
    """Inserts the rows in one transaction, ignoring those already stored.

    Example: a second run with the same rows inserts nothing and changes nothing.

    Args:
        frame: The rows to insert, with column names matching the table columns.
        engine: The SQLAlchemy engine bound to the database.
        table: The reflected target table.
        conflict_columns: The columns of the primary or unique key to test.

    Returns:
        The number of rows really inserted.
    """
    if frame.empty:
        return 0
    # RETURNING gives back the inserted rows only: rowcount is -1 with executemany.
    statement = (
        insert(table)
        .on_conflict_do_nothing(index_elements=list(conflict_columns))
        .returning(*table.primary_key.columns)
    )
    with engine.begin() as connection:
        result = connection.execute(statement, to_records(frame))
        return len(result.all())
