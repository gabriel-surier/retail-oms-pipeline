"""
@File    :   __main__.py (04_rop_fl004_erp_gcp_pubsub_main)
@Time    :   2026-12-29
@Author  :   Gabriel SURIER
@Purpose :   Run the publisher service of the outbox.

@Description :
The flow has one permanent service, so there is no list of workflows to chain.
Usage from the project root: python -m etl.rop_fl004_erp_gcp_pubsub
"""

import sys

from etl.rop_fl004_erp_gcp_pubsub import rop_fl004_0100_erp_gcp_publisher

if __name__ == "__main__":
    sys.exit(rop_fl004_0100_erp_gcp_publisher.main())
