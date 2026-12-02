"""
@File    :   rop_fl002_0400_api_erp_outbox.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Extract the status events from the OMS API and insert them into oms.outbox.

@Description :
Every order_created and status_changed event carries one status event. The row keeps
the event_ts of the event, never the server time. A status event already stored (same
event_cd and status_cd) is ignored. Run it last: the order and its lines must exist,
and the insert notifies the publisher.
"""

import logging
import sys
from datetime import UTC, datetime
from typing import Final

import pandas as pd
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from shared.generator.rop_generator import (
    LineChanged,
    OrderCreated,
    OutboxMessage,
    StatusChanged,
)
from shared.rop_common.rop_api import derive_key, fetch_events, insert_new_rows
from shared.rop_common.rop_db import build_engine, reflect_table
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import ApiSettings, DatabaseSettings, OmsSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "api_erp_outbox"
TABLE_NAME: Final[str] = "oms.outbox"
# ASSUMPTION: outbox_id is left to the identity column, so it grows in insert order.
COLUMNS: Final[tuple[str, ...]] = (
    "event_id",
    "event_cd",
    "order_id",
    "customer_id",
    "status_cd",
    "event_ts",
)
CONFLICT_COLUMNS: Final[tuple[str, ...]] = ("event_cd", "status_cd")


def select_status_events(
    events: list[OrderCreated | StatusChanged | LineChanged],
) -> list[OutboxMessage]:
    """Collects the status events, in the order of the events.

    Args:
        events: The events of the run, in the order of the simulated dates.

    Returns:
        The status event of every order_created and status_changed event.
    """
    return [
        event.status_event
        for event in events
        if isinstance(event, (OrderCreated, StatusChanged))
    ]


def build_outbox_frame(
    events: list[OrderCreated | StatusChanged | LineChanged],
) -> pd.DataFrame:
    """Builds the outbox rows from the status events.

    Example: EVT-00001000012 (paid) gives event_id 1000012.

    Args:
        events: The events of the run, in the order of the simulated dates.

    Returns:
        One row per status event, with the columns of oms.outbox except outbox_id.
    """
    rows = [
        {
            "event_id": derive_key(message.event_cd, "EVT"),
            "event_cd": message.event_cd,
            "order_id": derive_key(message.order_cd, "CMD"),
            "customer_id": derive_key(message.customer_cd, "CLI"),
            "status_cd": message.status_cd,
            "event_ts": message.event_ts,
        }
        for message in select_status_events(events)
    ]
    return pd.DataFrame(rows, columns=list(COLUMNS))


def main() -> int:
    """Runs the outbox extraction and integration, and logs the outcome.

    Returns:
        0 when the flow succeeds, 1 when it fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        oms_settings = OmsSettings()
        events = fetch_events(oms_settings, ApiSettings(), datetime.now(UTC))
        frame = build_outbox_frame(events)
        engine = build_engine(DatabaseSettings())
        table = reflect_table(engine, TABLE_NAME)
        inserted = insert_new_rows(frame, engine, table, CONFLICT_COLUMNS)
    except (IngestionError, SQLAlchemyError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1
    logger.info(
        "OK flow=%s table=%s rows_read=%d rows_inserted=%d",
        FLOW_NAME,
        TABLE_NAME,
        len(frame),
        inserted,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
