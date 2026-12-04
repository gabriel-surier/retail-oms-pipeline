"""
@File    :   rop_fl002_0200_api_erp_sales_order.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Extract the orders from the OMS API and insert them into oms.sales_order.

@Description :
An order comes from its order_created event, with the created_ts of the event. The
carrier code is turned into carrier_id and checked against oms.carrier.
Run it after the customer flow (0100), the order has a foreign key on the customer.
"""

import logging
import sys
from datetime import UTC, datetime
from typing import Final

import pandas as pd
from pydantic import ValidationError
from sqlalchemy import Engine, select
from sqlalchemy.exc import SQLAlchemyError

from shared.generator.rop_generator import LineChanged, OrderCreated, StatusChanged
from shared.rop_common.rop_api import (
    ExtractionError,
    derive_key,
    fetch_events,
    insert_new_rows,
)
from shared.rop_common.rop_db import build_engine, reflect_table
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import ApiSettings, DatabaseSettings, OmsSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "api_erp_sales_order"
TABLE_NAME: Final[str] = "oms.sales_order"
CARRIER_TABLE_NAME: Final[str] = "oms.carrier"
COLUMNS: Final[tuple[str, ...]] = (
    "order_id",
    "order_cd",
    "customer_id",
    "carrier_id",
    "created_ts",
    "updated_ts",
)


def load_carrier_ids(engine: Engine) -> set[int]:
    """Reads the carrier ids stored in oms.carrier.

    Args:
        engine: The SQLAlchemy engine bound to the database.

    Returns:
        The set of carrier ids.
    """
    carrier = reflect_table(engine, CARRIER_TABLE_NAME)
    with engine.connect() as connection:
        return {
            int(value) for value in connection.scalars(select(carrier.c.carrier_id))
        }


def build_order_frame(
    events: list[OrderCreated | StatusChanged | LineChanged], carrier_ids: set[int]
) -> pd.DataFrame:
    """Builds the order rows from the order_created events.

    Example: carrier_cd TRP-002 gives carrier_id 2.

    Args:
        events: The events of the run, in the order of the simulated dates.
        carrier_ids: The carrier ids known in oms.carrier.

    Returns:
        One row per order, with the columns of oms.sales_order.

    Raises:
        ExtractionError: If an order has a carrier that is not in oms.carrier.
    """
    rows = [
        {
            "order_id": derive_key(event.order.order_cd, "CMD"),
            "order_cd": event.order.order_cd,
            "customer_id": derive_key(event.order.customer_cd, "CLI"),
            "carrier_id": derive_key(event.order.carrier_cd, "TRP"),
            "created_ts": event.order.created_ts,
            "updated_ts": event.order.updated_ts,
        }
        for event in events
        if isinstance(event, OrderCreated)
    ]
    frame = pd.DataFrame(rows, columns=list(COLUMNS))
    unknown = sorted(set(frame["carrier_id"]) - carrier_ids)
    if unknown:
        raise ExtractionError(f"Carrier ids not in {CARRIER_TABLE_NAME}: {unknown}")
    return frame


def main() -> int:
    """Runs the order extraction and integration, and logs the outcome.

    Returns:
        0 when the flow succeeds, 1 when it fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        oms_settings = OmsSettings()
        events = fetch_events(oms_settings, ApiSettings(), datetime.now(UTC))
        engine = build_engine(DatabaseSettings())
        frame = build_order_frame(events, load_carrier_ids(engine))
        table = reflect_table(engine, TABLE_NAME)
        inserted = insert_new_rows(frame, engine, table, ["order_id"])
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
