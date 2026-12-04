"""
@File    :   rop_fl002_0300_api_erp_order_line.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Extract the order lines from the OMS API and upsert them into oms.order_line.

@Description :
A line comes from order_created, then it can change (line_updated, quantity) or be
logically deleted (line_deleted, deleted_ts). Each message carries the full line, so
the last message of a line in the run is the row to store. The price and the VAT rate
are copied as sent. Run it after the order flow (0200).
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
    OrderLineMessage,
    StatusChanged,
)
from shared.rop_common.rop_api import derive_key, fetch_events
from shared.rop_common.rop_db import build_engine, reflect_table, upsert_frame
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import ApiSettings, DatabaseSettings, OmsSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "api_erp_order_line"
TABLE_NAME: Final[str] = "oms.order_line"
COLUMNS: Final[tuple[str, ...]] = (
    "order_line_id",
    "line_cd",
    "order_id",
    "product_id",
    "quantity_num",
    "unit_price_amt",
    "vat_rate_num",
    "created_ts",
    "updated_ts",
    "deleted_ts",
)


def select_lines(
    events: list[OrderCreated | StatusChanged | LineChanged],
) -> list[OrderLineMessage]:
    """Collects the line messages of the events, in the order of the events.

    Args:
        events: The events of the run, in the order of the simulated dates.

    Returns:
        The lines of the created orders, then of the changes, as they were sent.
    """
    lines: list[OrderLineMessage] = []
    for event in events:
        if isinstance(event, OrderCreated):
            lines.extend(event.lines)
        elif isinstance(event, LineChanged):
            lines.append(event.line)
    return lines


def build_line_frame(
    events: list[OrderCreated | StatusChanged | LineChanged],
) -> pd.DataFrame:
    """Builds the order line rows, one per line, from the last message of the line.

    One upsert cannot touch a row twice, so a line created and changed in the same
    run is reduced to its last message. Example: LIG-000010000101 gives
    order_line_id 10000101, order_id 100001 and product PRD-003 gives product_id 3.

    Args:
        events: The events of the run, in the order of the simulated dates.

    Returns:
        One row per line, with the columns of oms.order_line.
    """
    rows = [
        {
            "order_line_id": derive_key(line.line_cd, "LIG"),
            "line_cd": line.line_cd,
            "order_id": derive_key(line.order_cd, "CMD"),
            "product_id": derive_key(line.product_cd, "PRD"),
            "quantity_num": line.quantity_num,
            "unit_price_amt": line.unit_price_amt,
            "vat_rate_num": line.vat_rate_num,
            "created_ts": line.created_ts,
            "updated_ts": line.updated_ts,
            "deleted_ts": line.deleted_ts,
        }
        for line in select_lines(events)
    ]
    return pd.DataFrame(rows, columns=list(COLUMNS)).drop_duplicates(
        "order_line_id", keep="last"
    )


def main() -> int:
    """Runs the order line extraction and integration, and logs the outcome.

    Returns:
        0 when the flow succeeds, 1 when it fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        oms_settings = OmsSettings()
        events = fetch_events(oms_settings, ApiSettings(), datetime.now(UTC))
        frame = build_line_frame(events)
        engine = build_engine(DatabaseSettings())
        table = reflect_table(engine, TABLE_NAME)
        upserted = upsert_frame(frame, engine, table) if not frame.empty else 0
    except (IngestionError, SQLAlchemyError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1
    logger.info(
        "OK flow=%s table=%s rows_read=%d rows_upserted=%d",
        FLOW_NAME,
        TABLE_NAME,
        len(frame),
        upserted,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
