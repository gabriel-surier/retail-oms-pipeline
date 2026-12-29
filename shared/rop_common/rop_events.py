"""
@File    :   rop_events.py
@Time    :   2026-12-29
@Author  :   Gabriel SURIER
@Purpose :   Provides the message shared by the publisher and the Beam stream
"""

from pydantic import AwareDatetime, BaseModel


class StatusEvent(BaseModel):
    """Pub/Sub message of one status change: written by rop_fl004, read by rop_fl005."""

    event_id: int
    event_cd: str
    order_id: int
    customer_id: int
    status_cd: str
    event_ts: AwareDatetime
