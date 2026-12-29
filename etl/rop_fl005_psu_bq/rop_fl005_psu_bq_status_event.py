"""
@File    :   rop_fl005_psu_bq_status_event.py
@Time    :   2026-12-29
@Author  :   Gabriel SURIER
@Purpose :   Stream the status events from Pub/Sub to raw.raw_status_event with Beam.

@Description :
Permanent service on the DirectRunner. Every message received gives one row, simulated
duplicates included: the raw layer does not filter, the next layers deduplicate on
event_id. A message that is not a status event is logged and skipped. The DirectRunner
acknowledges a message before BigQuery has stored it, so a crash can lose the messages
in flight: the full history comes from the night batch (flow 3), not from this table.
"""

import logging
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Final

import apache_beam as beam
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
from apache_beam.io.gcp.pubsub import PubsubMessage, ReadFromPubSub
from apache_beam.options.pipeline_options import PipelineOptions
from google.api_core.exceptions import DeadlineExceeded, GoogleAPIError
from google.auth.exceptions import GoogleAuthError
from pydantic import ValidationError

from shared.rop_common.rop_events import StatusEvent
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import StreamSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "psu_bq_status_event"
# The DirectRunner that reads Pub/Sub, named so Beam does not try the Prism runner.
RUNNER: Final[str] = "BundleBasedDirectRunner"
# It prints a traceback at each read without message, main() logs the real errors.
RUNNER_LOGGER: Final[str] = "apache_beam.runners.direct.executor"


def build_row(message: PubsubMessage) -> Iterator[dict[str, object]]:
    """Builds the row of a message, or logs and skips an invalid message.

    Example: the message 123 of the event 1000011 gives {"message_id": "123",
    "event_id": 1000011, ..., "received_ts": "2026-12-29T17:30:00+00:00"}.

    Args:
        message: The Pub/Sub message.

    Yields:
        The row to insert, with its dates in UTC.
    """
    try:
        event = StatusEvent.model_validate_json(message.data)
    except ValidationError as error:
        logger.error("SKIP message_id=%s %s", message.message_id, error)
        return
    now = datetime.now(UTC).isoformat()
    yield {
        "message_id": message.message_id,
        **event.model_dump(mode="json"),
        "published_ts": message.publish_time.isoformat(),
        "received_ts": now,
        "tec_load_ts": now,
    }


def run_pipeline(settings: StreamSettings) -> None:
    """Runs the pipeline until it fails, a streaming pipeline has no end.

    Args:
        settings: The project, the subscription and the target table.
    """
    project = settings.rop_gcp_project
    subscription = (
        f"projects/{project}/subscriptions/{settings.rop_pubsub_subscription}"
    )
    table = f"{project}:{settings.rop_raw_status_event_table}"
    options = PipelineOptions(flags=[], runner=RUNNER, streaming=True, project=project)
    logger.info("READ subscription=%s table=%s", subscription, table)
    with beam.Pipeline(options=options) as pipeline:
        _ = (
            pipeline
            | "Read" >> ReadFromPubSub(subscription=subscription, with_attributes=True)
            | "BuildRow" >> beam.FlatMap(build_row)
            # By default an insert refused by BigQuery is retried, never dropped.
            | "Write"
            >> WriteToBigQuery(
                table,
                method=WriteToBigQuery.Method.STREAMING_INSERTS,
                create_disposition=BigQueryDisposition.CREATE_NEVER,
            )
        )


def main() -> int:
    """Runs the service until it is stopped by hand or an error occurs.

    Returns:
        0 when it is stopped by hand, 1 when it fails.
    """
    configure_logging()
    logging.getLogger(RUNNER_LOGGER).setLevel(logging.CRITICAL)
    logger.info("START flow=%s", FLOW_NAME)
    try:
        settings = StreamSettings()
        while True:
            try:
                run_pipeline(settings)
            except DeadlineExceeded:
                # The DirectRunner stops after about 2 minutes without any message.
                logger.info("IDLE no message, read again")
    except KeyboardInterrupt:
        logger.info("STOP flow=%s", FLOW_NAME)
        return 0
    except (GoogleAPIError, GoogleAuthError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1


if __name__ == "__main__":
    sys.exit(main())
