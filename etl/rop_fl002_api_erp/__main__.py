"""
@File    :   __main__.py (02_rop_fl002_api_erp_main)
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Run the API ERP workflows in order: customer, order, order line, outbox.

@Description :
The order follows the foreign keys: the order needs its customer, the line needs its
order, and the outbox row is written last so the publisher finds the full order.
Each workflow stays runnable alone, as a script or through its own main() function.
A failing workflow always ends in an IngestionError. The flag --continue-on-error
only decides whether the next workflows still run first.
Usage from the project root: python -m etl.rop_fl002_api_erp
"""

import logging
import sys
from collections.abc import Callable
from typing import Final

from etl.rop_fl002_api_erp import (
    rop_fl002_0100_api_erp_customer,
    rop_fl002_0200_api_erp_sales_order,
    rop_fl002_0300_api_erp_order_line,
    rop_fl002_0400_api_erp_outbox,
)
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import WorkflowSettings

logger = logging.getLogger(__name__)

WORKFLOWS: Final[tuple[tuple[str, Callable[[], int]], ...]] = (
    (
        rop_fl002_0100_api_erp_customer.__name__,
        rop_fl002_0100_api_erp_customer.main,
    ),
    (
        rop_fl002_0200_api_erp_sales_order.__name__,
        rop_fl002_0200_api_erp_sales_order.main,
    ),
    (
        rop_fl002_0300_api_erp_order_line.__name__,
        rop_fl002_0300_api_erp_order_line.main,
    ),
    (
        rop_fl002_0400_api_erp_outbox.__name__,
        rop_fl002_0400_api_erp_outbox.main,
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
    # Exit without a traceback: the one of the failed workflow is already logged.
    try:
        main(stop_on_error=WorkflowSettings().rop_stop_on_error)
    except IngestionError as error:
        logger.error("FAIL %s", error)
        sys.exit(1)
