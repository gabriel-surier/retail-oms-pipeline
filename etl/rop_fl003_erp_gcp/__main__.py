"""
@File    :   __main__.py (03_rop_fl003_erp_gcp_main)
@Time    :   2026-12-16
@Author  :   Gabriel SURIER
@Purpose :   Run the ERP to GCP workflows in order: extract the OLTP tables to GCS.

@Description :
Only the extract to Cloud Storage (0100) exists for now, the next workflows of the
flow are added to WORKFLOWS in the order of the night batch.
Each workflow stays runnable alone, as a script or through its own main() function.
A failing workflow always ends in an IngestionError. The flag ROP_STOP_ON_ERROR
only decides whether the next workflows still run first.
Usage from the project root: python -m etl.rop_fl003_erp_gcp
"""

import logging
from collections.abc import Callable
from typing import Final

from etl.rop_fl003_erp_gcp import rop_fl003_0100_erp_gcp_extractToGCS
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import WorkflowSettings

logger = logging.getLogger(__name__)

WORKFLOWS: Final[tuple[tuple[str, Callable[[], int]], ...]] = (
    (
        rop_fl003_0100_erp_gcp_extractToGCS.__name__,
        rop_fl003_0100_erp_gcp_extractToGCS.main,
    ),
)


def main(stop_on_error: bool = True) -> None:
    """Runs the workflows in order and raises an error if one of them failed.

    Args:
        stop_on_error: True to raise at the first failure and skip the next
            workflows, False to log the failure, run the next workflows and
            raise once all of them have run.

    Raises:
        IngestionError: If at least one workflow failed.
    """
    configure_logging()
    failed: list[str] = []
    for name, workflow in WORKFLOWS:
        if workflow() == 0:
            continue
        if stop_on_error:
            raise IngestionError(f"Workflow {name} failed, next workflows skipped")
        logger.error("Workflow %s failed, continuing with the next ones", name)
        failed.append(name)
    if failed:
        raise IngestionError(f"Workflows failed: {failed}")


if __name__ == "__main__":
    main(stop_on_error=WorkflowSettings().rop_stop_on_error)
