"""
@File    :   rop_fl004_0100_erp_gcp_publisher.py
@Time    :   2026-12-29
@Author  :   Gabriel SURIER
@Purpose :   Publish the new rows of oms.outbox to Pub/Sub, as a permanent service.

@Description :
The trigger of oms.outbox wakes the service up at each insert (LISTEN/NOTIFY), and the
table is also read every ROP_PUBLISHER_POLL_S seconds in case a notification is lost.
The rows after the last checkpoint are published in batches, then the last outbox_id
is added to ops.publish_checkpoint. A crash between the two publishes the batch again:
the delivery is at-least-once, the consumer removes the duplicates on event_id.
At the very first start the service begins at the end of the outbox: the history goes
to BigQuery through flow 3. Any error ends the service, Docker restarts it.
"""

import logging
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Final
from zlib import crc32
from zoneinfo import ZoneInfo

import psycopg
from google.api_core.exceptions import GoogleAPIError
from google.auth.exceptions import DefaultCredentialsError
from google.cloud.pubsub_v1 import PublisherClient
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, RowMapping, Table, func, insert, select
from sqlalchemy.exc import SQLAlchemyError

from shared.rop_common.rop_db import build_engine, reflect_table
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_events import StatusEvent
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import DatabaseSettings, PublisherSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "erp_gcp_publisher"
OUTBOX_NAME: Final[str] = "oms.outbox"
CHECKPOINT_NAME: Final[str] = "ops.publish_checkpoint"
# Channel of the trigger trg_outbox_notify (03 - Triggers.sql).
LISTEN_STATEMENT: Final[str] = "LISTEN outbox_inserted"
PARIS: Final[ZoneInfo] = ZoneInfo("Europe/Paris")


def open_publisher() -> PublisherClient:
    """Opens the Pub/Sub client, on the emulator if PUBSUB_EMULATOR_HOST is set.

    Returns:
        The publisher client.

    Raises:
        IngestionError: If Google finds no credentials.
    """
    try:
        return PublisherClient()
    except DefaultCredentialsError as exc:
        raise IngestionError(
            "No Google credentials, check GOOGLE_APPLICATION_CREDENTIALS"
        ) from exc


def is_duplicated(event_cd: str, duplicate_pct: int) -> bool:
    """Tells if an event is published twice. The choice is stable between two runs.

    Args:
        event_cd: The source code of the event.
        duplicate_pct: The percentage of the events to publish twice.

    Returns:
        True for about duplicate_pct percent of the events.
    """
    return crc32(event_cd.encode()) % 100 < duplicate_pct


def build_message(row: RowMapping) -> bytes:
    """Builds the JSON message of an outbox row.

    Example: {"event_id": 1000011, "event_cd": "EVT-00001000011", "order_id": 100001,
    "customer_id": 1, "status_cd": "created", "event_ts": "2026-01-01T08:00:00Z"}.

    Args:
        row: The outbox row.

    Returns:
        The message, encoded in UTF-8.
    """
    # ASSUMPTION: event_ts is naive UTC and never NULL, flow 2 always sets it.
    event_ts: datetime = row["event_ts"]
    # The columns that are not in the message, like outbox_id, are ignored.
    event = StatusEvent.model_validate(
        {**row, "event_ts": event_ts.replace(tzinfo=UTC)}
    )
    return event.model_dump_json().encode()


def write_checkpoint(engine: Engine, checkpoint: Table, outbox_id: int) -> None:
    """Adds the last published outbox_id to the checkpoint table.

    Args:
        engine: The SQLAlchemy engine bound to the OLTP database.
        checkpoint: The reflected ops.publish_checkpoint table.
        outbox_id: The last outbox_id of the batch.
    """
    # Paris time, like ops.ts_log_dataform: for reading only.
    load_ts = datetime.now(PARIS).replace(tzinfo=None)
    with engine.begin() as connection:
        connection.execute(
            insert(checkpoint).values(last_outbox_id=outbox_id, tec_load_ts=load_ts)
        )


def read_checkpoint(engine: Engine, outbox: Table, checkpoint: Table) -> int:
    """Reads the last published outbox_id, or starts at the end of the outbox.

    Args:
        engine: The SQLAlchemy engine bound to the OLTP database.
        outbox: The reflected oms.outbox table.
        checkpoint: The reflected ops.publish_checkpoint table.

    Returns:
        The outbox_id after which the rows are published.
    """
    with engine.connect() as connection:
        last_id = connection.scalar(select(func.max(checkpoint.c.last_outbox_id)))
        end_id = connection.scalar(select(func.max(outbox.c.outbox_id)))
    if last_id is not None:
        return int(last_id)
    start_id = int(end_id or 0)
    write_checkpoint(engine, checkpoint, start_id)
    logger.warning("no checkpoint, start after outbox_id=%d", start_id)
    return start_id


def read_batch(
    engine: Engine, outbox: Table, last_id: int, batch_size: int
) -> Sequence[RowMapping]:
    """Reads the next outbox rows, in the order of outbox_id.

    Args:
        engine: The SQLAlchemy engine bound to the OLTP database.
        outbox: The reflected oms.outbox table.
        last_id: The last outbox_id already published.
        batch_size: The maximum number of rows.

    Returns:
        The rows to publish, empty when the service is up to date.
    """
    # ASSUMPTION: flow 2 is the only writer and runs one at a time, so no row with a
    # lower outbox_id can be committed after a higher one.
    statement = (
        select(outbox)
        .where(outbox.c.outbox_id > last_id)
        .order_by(outbox.c.outbox_id)
        .limit(batch_size)
    )
    with engine.connect() as connection:
        return connection.execute(statement).mappings().all()


def publish_batch(
    publisher: PublisherClient,
    topic: str,
    rows: Sequence[RowMapping],
    settings: PublisherSettings,
) -> int:
    """Publishes the rows and waits until Pub/Sub has stored every message.

    Args:
        publisher: The publisher client.
        topic: The full name of the topic.
        rows: The outbox rows to publish.
        settings: The percentage of duplicates and the timeout of a message.

    Returns:
        The number of messages sent, simulated duplicates included.

    Raises:
        IngestionError: If Pub/Sub refuses a message or does not answer in time.
    """
    duplicate_pct = settings.rop_publisher_duplicate_pct
    messages = [
        build_message(row)
        for row in rows
        for _ in range(2 if is_duplicated(row["event_cd"], duplicate_pct) else 1)
    ]
    try:
        futures = [publisher.publish(topic, message) for message in messages]
        for future in futures:
            future.result(timeout=settings.rop_publisher_timeout_s)
    except (GoogleAPIError, TimeoutError) as exc:
        raise IngestionError(f"Publication to {topic} failed: {exc!r}") from exc
    return len(messages)


def wait_for_insert(listener: Connection, poll_s: float) -> None:
    """Waits for a notification of the outbox trigger, or for the end of the delay.

    Args:
        listener: The connection that ran LISTEN, in autocommit.
        poll_s: The longest wait, in seconds.

    Raises:
        IngestionError: If the driver is not psycopg or the connection is lost.
    """
    driver = listener.connection.driver_connection
    if not isinstance(driver, psycopg.Connection):
        raise IngestionError("LISTEN needs the driver postgresql+psycopg")
    try:
        # The payload is not used: the rows are read from the checkpoint.
        for _ in driver.notifies(timeout=poll_s, stop_after=1):
            pass
    except psycopg.Error as exc:
        raise IngestionError(f"Connection to PostgreSQL lost: {exc}") from exc


def run(settings: PublisherSettings, engine: Engine) -> None:
    """Publishes the outbox forever.

    Args:
        settings: The topic, the size of a batch and the delay between two reads.
        engine: The SQLAlchemy engine bound to the OLTP database.
    """
    publisher = open_publisher()
    topic = publisher.topic_path(settings.rop_gcp_project, settings.rop_pubsub_topic)
    outbox = reflect_table(engine, OUTBOX_NAME)
    checkpoint = reflect_table(engine, CHECKPOINT_NAME)
    with engine.connect() as connection:
        # Listen before the first read, so no insert falls between the two.
        listener = connection.execution_options(isolation_level="AUTOCOMMIT")
        listener.exec_driver_sql(LISTEN_STATEMENT)
        last_id = read_checkpoint(engine, outbox, checkpoint)
        logger.info("LISTEN topic=%s last_outbox_id=%d", topic, last_id)
        while True:
            rows = read_batch(
                engine, outbox, last_id, settings.rop_publisher_batch_size
            )
            if not rows:
                wait_for_insert(listener, settings.rop_publisher_poll_s)
                continue
            sent = publish_batch(publisher, topic, rows, settings)
            last_id = int(rows[-1]["outbox_id"])
            write_checkpoint(engine, checkpoint, last_id)
            logger.info(
                "OK events=%d messages=%d last_outbox_id=%d", len(rows), sent, last_id
            )


def main() -> int:
    """Runs the service until it is stopped by hand or an error occurs.

    Returns:
        0 when it is stopped by hand, 1 when it fails.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    try:
        run(PublisherSettings(), build_engine(DatabaseSettings()))
    except KeyboardInterrupt:
        logger.info("STOP flow=%s", FLOW_NAME)
        return 0
    except (IngestionError, SQLAlchemyError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
