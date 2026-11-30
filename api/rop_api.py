"""
@File    :   rop_api.py
@Time    :   2026-11-28
@Author  :   Gabriel SURIER
@Purpose :   Serve the simulated OMS events on demand (pull source), plus a health route

The API is read only. It computes the simulator events from a start date to the limit
date (yesterday, Paris calendar) and never writes in the OLTP: the only database
access is the one-time read of the catalog (oms.product, oms.carrier) at startup.
A window route gives the events of an explicit interval, up to now, for the DAG that
runs every 5 minutes.
Usage from the project root: uvicorn api.rop_api:app

"""

import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, time, timedelta
from itertools import batched
from typing import Annotated, Final, Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict

from shared.generator.rop_generator import (
    PARIS,
    Catalog,
    LineChanged,
    OrderCreated,
    StatusChanged,
    generate_events,
    load_catalog,
)
from shared.rop_common.rop_db import build_engine
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import DatabaseSettings, OmsSettings

logger = logging.getLogger(__name__)

NDJSON: Final[str] = "application/x-ndjson"
# Events per chunk sent to the client: one chunk per event is far too slow.
CHUNK_SIZE: Final[int] = 1000


class ApiError(IngestionError):
    """Raised when the requested dates cannot be served."""


class HealthResponse(BaseModel):
    """Body of GET /oms/health, both dates in UTC."""

    model_config = ConfigDict(frozen=True)

    status: Literal["ok"]
    started_at: datetime
    checked_at: datetime


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    """Reads the settings and the catalog once, before the first request.

    A changed catalog needs a restart of the API, as the catalog is never reloaded.
    Example: after a new load of oms.product, restart the API to simulate with it.

    Args:
        application: The FastAPI application that keeps the state.

    Yields:
        Nothing: the application serves its requests until it stops.
    """
    configure_logging()
    engine = build_engine(DatabaseSettings())
    try:
        application.state.catalog = load_catalog(engine)
    finally:
        engine.dispose()
    application.state.settings = OmsSettings()
    application.state.started_at = datetime.now(UTC)
    logger.info("API started, catalog loaded")
    yield


app = FastAPI(title="ROP OMS mock API", lifespan=lifespan)


def get_limit_date() -> date:
    """Returns the limit date of the API: the last day exposed, yesterday in Paris.

    The hour does not matter. It is read here, upstream of the extraction, so the
    extraction never reads the clock and a test can replace this function.
    Example: 2026-11-29 10:00 in Paris returns 2026-11-28.

    Returns:
        The calendar date of yesterday in the Paris time zone.
    """
    return datetime.now(PARIS).date() - timedelta(days=1)


def get_now() -> datetime:
    """Returns the current moment, the upper bound of the window route.

    It is read here, upstream of the extraction, so the extraction never reads the
    clock and a test can replace this function.

    Returns:
        The current moment, with the UTC time zone.
    """
    return datetime.now(UTC)


def _paris_midnight_utc(day: date) -> datetime:
    """Converts a Paris calendar day into its midnight, as a naive UTC moment.

    Example: 2026-01-01 gives 2025-12-31 23:00, as Paris is UTC+1 in winter.

    Args:
        day: The calendar day in Paris.

    Returns:
        The first moment of that day, naive and in UTC, as the simulator expects.
    """
    local = datetime.combine(day, time.min, tzinfo=PARIS)
    return local.astimezone(UTC).replace(tzinfo=None)


def _to_naive_utc(moment: datetime, name: str) -> datetime:
    """Converts a moment with a time zone into a naive UTC one.

    Example: 2026-11-30T11:00:00+01:00 gives 2026-11-30 10:00.

    Args:
        moment: The moment to convert, which must carry a time zone.
        name: The parameter name, used in the error message.

    Returns:
        The same moment in UTC, without time zone, as the simulator expects.

    Raises:
        ApiError: If the moment has no time zone.
    """
    if moment.tzinfo is None:
        raise ApiError(f"{name} {moment} has no time zone, use ISO 8601 like ...Z")
    return moment.astimezone(UTC).replace(tzinfo=None)


def extract_events(
    start_date: date,
    limit_date: date,
    catalog: Catalog,
    seed: int,
    init_date: date,
) -> list[OrderCreated | StatusChanged | LineChanged]:
    """Returns the simulator events from start_date to the end of limit_date (Paris).

    The window goes from midnight of start_date to midnight of the day after
    limit_date, so every event of limit_date is included.
    Example: start_date 2026-01-01 and limit_date 2026-01-02 cover both days.

    Args:
        start_date: First day to extract, included, Paris calendar.
        limit_date: Last day to extract, included, Paris calendar.
        catalog: Products and carriers read from the PostgreSQL tables.
        seed: Seed of the simulation (ROP_SEED).
        init_date: First simulated day (ROP_INIT_DATE).

    Returns:
        The events of the window, sorted by the simulator.

    Raises:
        ApiError: If start_date is before init_date or after limit_date.
    """
    if start_date < init_date:
        raise ApiError(f"start_date {start_date} is before the init date {init_date}")
    if start_date > limit_date:
        raise ApiError(f"start_date {start_date} is after the limit date {limit_date}")
    window_start = _paris_midnight_utc(start_date)
    window_end = _paris_midnight_utc(limit_date + timedelta(days=1))
    return generate_events(window_start, window_end, catalog, seed, init_date)


def extract_window(
    start_ts: datetime,
    end_ts: datetime,
    now: datetime,
    catalog: Catalog,
    settings: OmsSettings,
) -> list[OrderCreated | StatusChanged | LineChanged]:
    """Returns the simulator events of the window [start_ts, end_ts).

    Example: 10:00 and 10:05 UTC give the events dated from 10:00:00 to 10:04:59.

    Args:
        start_ts: Start of the window, included, with a time zone.
        end_ts: End of the window, excluded, with a time zone.
        now: The current moment, with a time zone, given by get_now.
        catalog: Products and carriers read from the PostgreSQL tables.
        settings: Seed and init date of the simulation (ROP_SEED, ROP_INIT_DATE).

    Returns:
        The events of the window, sorted by the simulator. An empty window gives [].

    Raises:
        ApiError: If a date has no time zone, if start_ts is not before end_ts, if
            start_ts is before the init date or if end_ts is after now.
    """
    start = _to_naive_utc(start_ts, "start_ts")
    end = _to_naive_utc(end_ts, "end_ts")
    if start >= end:
        raise ApiError(f"start_ts {start_ts} is not before end_ts {end_ts}")
    if start < _paris_midnight_utc(settings.rop_init_date):
        raise ApiError(f"start_ts {start_ts} is before the init date")
    if end > _to_naive_utc(now, "now"):
        raise ApiError(f"end_ts {end_ts} is after now {now}")
    return generate_events(
        start, end, catalog, settings.rop_seed, settings.rop_init_date
    )


def _to_ndjson(
    events: list[OrderCreated | StatusChanged | LineChanged],
) -> Iterator[str]:
    """Serializes the events by chunks, so the response is streamed.

    Example: one OrderCreated gives '{"kind":"order_created",...}' and a newline.

    Args:
        events: The events to serialize.

    Yields:
        CHUNK_SIZE JSON lines at most, each line ending with a newline.
    """
    for chunk in batched(events, CHUNK_SIZE):
        yield "".join(f"{event.model_dump_json()}\n" for event in chunk)


@app.get("/oms/health")
def read_health(request: Request) -> HealthResponse:
    """Tells that the API is up, since when, and when it was called.

    Example: {"status": "ok", "started_at": "2026-11-28T08:00:00Z", ...}.

    Args:
        request: The request, which gives access to the state of the application.

    Returns:
        The status, the startup date and the date of this call, in UTC.
    """
    return HealthResponse(
        status="ok",
        started_at=request.app.state.started_at,
        checked_at=datetime.now(UTC),
    )


@app.get("/oms/events", response_class=StreamingResponse)
def read_events(
    request: Request,
    start_date: Annotated[
        date, Query(description="First day to extract, YYYY-MM-DD, Paris calendar.")
    ],
    limit_date: Annotated[date, Depends(get_limit_date)],
) -> StreamingResponse:
    """Streams the simulated events from start_date to limit_date, one JSON per line.

    Example: GET /oms/events?start_date=2026-01-01 returns the history until limit_date.

    Args:
        request: The request, which gives access to the state of the application.
        start_date: First day to extract, included.
        limit_date: Last day to extract, given by get_limit_date.

    Returns:
        The events as NDJSON, in the order of the simulated dates.

    Raises:
        HTTPException: With status 422 if start_date is out of range.
    """
    settings: OmsSettings = request.app.state.settings
    catalog: Catalog = request.app.state.catalog
    try:
        events = extract_events(
            start_date, limit_date, catalog, settings.rop_seed, settings.rop_init_date
        )
    except ApiError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    logger.info(
        "start_date=%s limit_date=%s events=%d", start_date, limit_date, len(events)
    )
    return StreamingResponse(_to_ndjson(events), media_type=NDJSON)


@app.get("/oms/events/window", response_class=StreamingResponse)
def read_window(
    request: Request,
    start_ts: Annotated[
        datetime, Query(description="Window start, included, ISO 8601 with time zone.")
    ],
    end_ts: Annotated[
        datetime, Query(description="Window end, excluded, ISO 8601 with time zone.")
    ],
    now: Annotated[datetime, Depends(get_now)],
) -> StreamingResponse:
    """Streams the simulated events of the window [start_ts, end_ts), one JSON per line.

    Example: GET /oms/events/window?start_ts=2026-11-30T10:00:00Z&end_ts=...T10:05:00Z.

    Args:
        request: The request, which gives access to the state of the application.
        start_ts: Start of the window, included.
        end_ts: End of the window, excluded.
        now: The current moment, given by get_now.

    Returns:
        The events as NDJSON, in the order of the simulated dates. Empty if none.

    Raises:
        HTTPException: With status 422 if the window is not valid.
    """
    settings: OmsSettings = request.app.state.settings
    catalog: Catalog = request.app.state.catalog
    try:
        events = extract_window(start_ts, end_ts, now, catalog, settings)
    except ApiError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    logger.info("start_ts=%s end_ts=%s events=%d", start_ts, end_ts, len(events))
    return StreamingResponse(_to_ndjson(events), media_type=NDJSON)
