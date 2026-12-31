"""
@File    :   rop_settings.py
@Time    :   2026-11-02
@Author  :   Gabriel SURIER
@Purpose :   Provides the application settings, one pydantic class per group
"""

from datetime import date, datetime
from pathlib import Path
from typing import Annotated, Final

from pydantic import StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT: Final[Path] = Path(__file__).resolve().parent.parent.parent
# Value of ROP_LOAD_MOD that loads the whole history, any other value is DELTA.
INIT_MODE: Final[str] = "INIT"


class RopSettings(BaseSettings):
    """Base of the settings groups: one .env file, keys of other groups ignored."""

    # hide_input_in_errors: a validation error never prints a password in the log.
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env", extra="ignore", hide_input_in_errors=True
    )


class FileSettings(RopSettings):
    """Paths of the source files and of their metadata YAML files."""

    rop_products_csv_path: Path = PROJECT_ROOT / "data" / "products.csv"
    rop_carriers_file_path: Path = PROJECT_ROOT / "data" / "carriers.csv"
    rop_products_metadata_path: Path = PROJECT_ROOT / "metadata" / "products_csv.yaml"
    rop_carriers_metadata_path: Path = PROJECT_ROOT / "metadata" / "carriers_csv.yaml"


class WorkflowSettings(RopSettings):
    """Behaviour of the workflow runner."""

    # True stops at the first failing workflow, False runs the others then raises.
    rop_stop_on_error: bool = True


class GcsSettings(RopSettings):
    """Cloud Storage bucket of the extracts, the credentials come from Google."""

    rop_gcs_bucket: str


class DataformRunSettings(RopSettings):
    """Dataform repository to run, branch to compile and waiting times."""

    # Full name: projects/<project>/locations/<location>/repositories/<repository>
    rop_dataform_repository: str
    # ASSUMPTION: Dataform runs the SQL as sa-oms-dataform (setup_gcp.sh).
    rop_dataform_service_account: str = (
        "sa-oms-dataform@develop-retail-oms.iam.gserviceaccount.com"
    )
    # Branch of the Git repository linked to Dataform: main in prod, develop in dev.
    rop_dataform_git_commitish: str = "main"
    # Seconds between two reads of the invocation.
    rop_dataform_delay: int = 30
    # Seconds after which the invocation is cancelled and the workflow fails.
    rop_dataform_timeout: int = 3600


class DataformAuditSettings(RopSettings):
    """Project of the BigQuery jobs and Dataform invocation to audit."""

    rop_gcp_project: str
    rop_bq_location: str = "europe-west9"
    # Full name of the workflow invocation, passed by the DAG from the run task.
    rop_dataform_invocation: str


class PublisherSettings(RopSettings):
    """Pub/Sub topic of the status events and rhythm of the publisher."""

    rop_gcp_project: str
    rop_pubsub_topic: str = "rop-orders-events"
    # Seconds between two reads of the outbox when no notification arrives.
    rop_publisher_poll_s: float = 2.0
    # Rows published, then recorded in ops.publish_checkpoint, in one batch.
    rop_publisher_batch_size: int = 500
    # Percentage of the events published twice, to simulate at-least-once delivery.
    rop_publisher_duplicate_pct: int = 1
    # Seconds to wait for Pub/Sub to store a message, the service fails after that.
    rop_publisher_timeout_s: float = 60.0


class StreamSettings(RopSettings):
    """Pub/Sub subscription read by Beam and BigQuery table it feeds."""

    rop_gcp_project: str
    rop_pubsub_subscription: str = "rop-orders-events-sub"
    # Dataset and table, in the project rop_gcp_project.
    rop_raw_status_event_table: str = "raw.raw_status_event"


class OmsSettings(RopSettings):
    """Parameters of the oms simulation, not used by the ERP ingestion."""

    # Upper case for every flow, so 'init' is not taken for a DELTA.
    rop_load_mod: Annotated[
        str, StringConstraints(strip_whitespace=True, to_upper=True)
    ]
    rop_delta_days: int
    rop_init_date: date
    rop_seed: int
    rop_timezone: str


class DatabaseSettings(RopSettings):
    """PostgreSQL credentials, missing values raise at startup."""

    rop_postgres_user: str
    rop_postgres_password: str
    rop_postgres_db: str
    rop_postgres_port: int
    rop_postgres_driver: str
    rop_postgres_host: str


class ApiSettings(RopSettings):
    """Access to the OMS API and, in DELTA mode, the window given by the DAG."""

    # An empty variable (manual run, no data interval) counts as not set.
    model_config = SettingsConfigDict(env_ignore_empty=True)

    rop_api_url: str
    rop_events_path: str
    rop_window_path: str
    rop_api_timeout_s: float = 120.0
    # Both bounds are ISO 8601 with a time zone, set from the Airflow data interval.
    rop_window_start: datetime | None = None
    rop_window_end: datetime | None = None
