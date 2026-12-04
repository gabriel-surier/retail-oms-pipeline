"""
@File    :   rop_fl002_0100_api_erp_customer.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Extract the customers from the OMS API and insert them into oms.customer.

@Description :
The API sends the customer with every new order. A customer is created once, at its
first order, with the created_ts of that order, and is never updated afterwards.
"""

import logging
import sys
from datetime import UTC, datetime
from typing import Final

import pandas as pd
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from shared.generator.rop_generator import LineChanged, OrderCreated, StatusChanged
from shared.rop_common.rop_api import derive_key, fetch_events, insert_new_rows
from shared.rop_common.rop_db import build_engine, reflect_table
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import ApiSettings, DatabaseSettings, OmsSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "api_erp_customer"
TABLE_NAME: Final[str] = "oms.customer"
COLUMNS: Final[tuple[str, ...]] = (
    "customer_id",
    "customer_cd",
    "segment_cd",
    "country_cd",
    "created_ts",
    "updated_ts",
)


def build_customer_frame(
    events: list[OrderCreated | StatusChanged | LineChanged],
) -> pd.DataFrame:
    """Builds the customer rows from the order_created events.

    Only the first order of a customer is kept, so created_ts is the date of that
    order. Example: two orders of CLI-000007 give one row with customer_id 7.

    Args:
        events: The events of the run, in the order of the simulated dates.

    Returns:
        One row per customer, with the columns of oms.customer.
    """
    rows = [
        {
            "customer_id": derive_key(event.customer.customer_cd, "CLI"),
            "customer_cd": event.customer.customer_cd,
            "segment_cd": event.customer.segment_cd,
            "country_cd": event.customer.country_cd,
            "created_ts": event.customer.created_ts,
            "updated_ts": event.customer.updated_ts,
        }
        for event in events
        if isinstance(event, OrderCreated)
    ]
    return pd.DataFrame(rows, columns=list(COLUMNS)).drop_duplicates(
        "customer_id", keep="first"
    )


def main() -> int:
    """Runs the customer extraction and integration, and logs the outcome.

    Returns:
        0 when the flow succeeds, 1 when it fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        oms_settings = OmsSettings()
        events = fetch_events(oms_settings, ApiSettings(), datetime.now(UTC))
        frame = build_customer_frame(events)
        engine = build_engine(DatabaseSettings())
        table = reflect_table(engine, TABLE_NAME)
        inserted = insert_new_rows(frame, engine, table, ["customer_id"])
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
