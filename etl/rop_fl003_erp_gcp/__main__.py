"""
@File    :   __main__.py (03_rop_fl003_erp_gcp_main)
@Time    :   2026-12-16
@Author  :   Gabriel SURIER
@Purpose :   Run the ERP to GCP workflows in order: extract the OLTP tables to GCS,
             run Dataform, then audit its invocation.

@Description :
The extract to Cloud Storage (0100), the Dataform run (0200) and its audit (0300) are
chained here, in the order of the night batch. The audit receives the name of the
invocation from 0200, and runs even if Dataform failed. Airflow runs each workflow in
its own task, this main is for a run by hand, for example from a PC in dev.
Each workflow stays runnable alone, as a script or through its own main() function.
A failing workflow always ends in an IngestionError. The flag ROP_STOP_ON_ERROR
only decides whether the next workflows still run first.
Usage from the project root: python -m etl.rop_fl003_erp_gcp
"""

import logging
import sys
from collections.abc import Callable
from typing import Final

from etl.rop_fl003_erp_gcp import (
    rop_fl003_0100_erp_gcp_extractToGCS,
    rop_fl003_0200_erp_gcp_runDataform,
    rop_fl003_0300_erp_gcp_auditDataform,
)
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import WorkflowSettings

logger = logging.getLogger(__name__)

# Workflows before Dataform. Dataform and its audit are chained in main, the audit
# needs the invocation name.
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
    status, invocation_name = rop_fl003_0200_erp_gcp_runDataform.run()
    if status != 0:
        failed.append(rop_fl003_0200_erp_gcp_runDataform.__name__)
    # Audit a failed run too: its log tells which action failed.
    if invocation_name:
        if rop_fl003_0300_erp_gcp_auditDataform.main(invocation_name) != 0:
            failed.append(rop_fl003_0300_erp_gcp_auditDataform.__name__)
    if failed:
        raise IngestionError(f"Workflows failed: {failed}")


if __name__ == "__main__":
    # Exit without a traceback: the one of the failed workflow is already logged.
    try:
        main(stop_on_error=WorkflowSettings().rop_stop_on_error)
    except IngestionError as error:
        logger.error("FAIL %s", error)
        sys.exit(1)
