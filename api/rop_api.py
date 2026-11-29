"""
@File    :   rop_api.py
@Time    :   2026-11-28
@Author  :   Gabriel SURIER
@Purpose :   Serve the simulated OMS events on demand (pull source), plus a health route

The API is read only. It computes the simulator events from a start date to the limit
date (yesterday, Paris calendar) and never writes in the OLTP: the only database
access is the one-time read of the catalog (oms.product, oms.carrier) at startup.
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
    """Raised when the requested start date cannot be served."""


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
