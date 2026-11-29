"""
@File    :   test_rop_api.py
@Time    :   2026-11-28
@Author  :   Gabriel SURIER
@Purpose :   Test the mock API routes without a database: catalog and limit date injected
"""

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from api.rop_api import ApiError, app, extract_events, get_limit_date
from shared.generator.rop_generator import (
    CARRIER_CODES,
    Carrier,
    Catalog,
    Product,
    generate_events,
)
from shared.rop_common.rop_settings import OmsSettings

SEED = 20260101
INIT_DATE = date(2026, 1, 1)
LIMIT_DATE = date(2026, 1, 10)
KINDS = {"order_created", "status_changed", "line_updated", "line_deleted"}
CATALOG = Catalog(
    products=tuple(Product(f"PRD-{n:03d}", Decimal(10 + n)) for n in range(1, 31)),
    carriers=tuple(
        Carrier(code, days)
        for code, days in zip(CARRIER_CODES, (2, 3, 4, 5), strict=True)
    ),
)


def fixed_limit_date() -> date:
    """Replaces get_limit_date, so the tests do not depend on the clock.

    Returns:
        The fixed limit date.
    """
    return LIMIT_DATE


@pytest.fixture(name="client")
def fixture_client() -> Iterator[TestClient]:
    """Builds a client on the app with a fixed catalog, settings and limit date.

    The lifespan is not run, as the client is not used as a context manager: the
    state normally read from PostgreSQL and from the environment is set here.

    Yields:
        A test client that needs neither a database nor an environment file.
    """
    app.state.catalog = CATALOG
    app.state.settings = OmsSettings.model_construct(
        rop_seed=SEED, rop_init_date=INIT_DATE
    )
    app.state.started_at = datetime(2026, 1, 10, 8, 0, tzinfo=UTC)
    app.dependency_overrides[get_limit_date] = fixed_limit_date
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_health_gives_status_and_dates(client: TestClient) -> None:
    """GET /oms/health returns ok, the startup date and a call date after it.

    Args:
        client: The test client of the fixture.
    """
    response = client.get("/oms/health")
    body = response.json()
    started_at = datetime.fromisoformat(body["started_at"])
    checked_at = datetime.fromisoformat(body["checked_at"])
    assert response.status_code == 200
    assert body["status"] == "ok"
    assert started_at == datetime(2026, 1, 10, 8, 0, tzinfo=UTC)
    assert checked_at.tzinfo is not None
    assert checked_at > started_at


def test_events_stream_one_valid_event_per_line(client: TestClient) -> None:
    """GET /oms/events returns NDJSON, as many lines as the simulator has events.

    Args:
        client: The test client of the fixture.
    """
    response = client.get("/oms/events", params={"start_date": "2026-01-08"})
    lines = response.text.splitlines()
    expected = extract_events(date(2026, 1, 8), LIMIT_DATE, CATALOG, SEED, INIT_DATE)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/x-ndjson")
    assert len(lines) == len(expected) > 0
    assert {json.loads(line)["kind"] for line in lines} <= KINDS


def test_events_from_limit_date_stay_inside_that_day_paris(client: TestClient) -> None:
    """A start date equal to the limit date returns only that day, Paris time.

    Args:
        client: The test client of the fixture.
    """
    response = client.get("/oms/events", params={"start_date": LIMIT_DATE.isoformat()})
    moments = [
        datetime.fromisoformat(json.loads(line)["event_ts"])
        for line in response.text.splitlines()
    ]
    # Paris is UTC+1 in January: the limit date is
    # [2026-01-09 23:00, 2026-01-10 23:00) in UTC.
    assert moments
    assert min(moments) >= datetime(2026, 1, 9, 23, 0)
    assert max(moments) < datetime(2026, 1, 10, 23, 0)


def test_events_include_the_whole_limit_date() -> None:
    """The window ends at midnight after the limit date, not at the current time."""
    events = extract_events(LIMIT_DATE, LIMIT_DATE, CATALOG, SEED, INIT_DATE)
    full_day = generate_events(
        datetime(2026, 1, 9, 23, 0),
        datetime(2026, 1, 10, 23, 0),
        CATALOG,
        SEED,
        INIT_DATE,
    )
    assert events == full_day


def test_same_call_gives_same_response(client: TestClient) -> None:
    """Two calls with the same date return the same text.

    Args:
        client: The test client of the fixture.
    """
    first = client.get("/oms/events", params={"start_date": "2026-01-05"}).text
    second = client.get("/oms/events", params={"start_date": "2026-01-05"}).text
    assert first == second


@pytest.mark.parametrize("start_date", ["2025-12-31", "2026-01-11"])
def test_events_reject_out_of_range_dates(client: TestClient, start_date: str) -> None:
    """A date before the init date or after the limit date is refused with a 422.

    Args:
        client: The test client of the fixture.
        start_date: A date outside [init date, limit date].
    """
    response = client.get("/oms/events", params={"start_date": start_date})
    assert response.status_code == 422
    assert "start_date" in response.json()["detail"]


def test_events_reject_invalid_date_format(client: TestClient) -> None:
    """A value that is not a date, or a missing date, is refused with a 422.

    Args:
        client: The test client of the fixture.
    """
    response = client.get("/oms/events", params={"start_date": "yesterday"})
    assert response.status_code == 422
    assert client.get("/oms/events").status_code == 422


def test_extract_events_raises_api_error() -> None:
    """The extraction raises ApiError, which the route turns into a 422."""
    with pytest.raises(ApiError):
        extract_events(date(2025, 12, 31), LIMIT_DATE, CATALOG, SEED, INIT_DATE)
    with pytest.raises(ApiError):
        extract_events(date(2026, 1, 11), LIMIT_DATE, CATALOG, SEED, INIT_DATE)
