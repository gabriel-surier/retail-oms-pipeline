"""
@File    :   __main__.py (05_rop_fl005_psu_bq_main)
@Time    :   2026-12-29
@Author  :   Gabriel SURIER
@Purpose :   Run the Beam streaming service of the status events.

@Description :
The flow has one permanent service, so there is no list of workflows to chain.
Usage from the project root: python -m etl.rop_fl005_psu_bq
"""

import sys

from etl.rop_fl005_psu_bq import rop_fl005_psu_bq_status_event

if __name__ == "__main__":
    sys.exit(rop_fl005_psu_bq_status_event.main())
