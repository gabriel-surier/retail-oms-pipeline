"""
@File    :   rop_fl002_0000_api_erp_main.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Create the Airflow DAG that loads the OMS API events into the OLTP

@Description :
Scheduled runs load one window of ROP_REPLAY_INTERVAL_MIN minutes, the Airflow data
interval, with the four flows in foreign key order: customer, order, line, outbox.
A manual run chooses its load with the parameter load_mod: DELTA (the last
ROP_REPLAY_INTERVAL_MIN minutes), DELTA_N5 (the last 5 days) or INIT (the whole
history). The container only receives INIT or DELTA, the window carries the rest.
max_active_runs=1 keeps the runs, scheduled or manual, strictly one after the other.
"""

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Param, Variable
from airflow.sdk.definitions.param import ParamsDict

logger = logging.getLogger(__name__)

ETL_IMAGE = "{{ var.value.ROP_ETL_IMAGE }}"
ETL_NETWORK = "db-net"
ETL_COMMAND = "python -m etl.rop_fl002_api_erp"

# Read from the Airflow Variable each time the file is parsed: change
# ROP_REPLAY_INTERVAL_MIN in the console to change the schedule (minutes, 1 or more).
REPLAY_INTERVAL_MIN = int(
    str(Variable.get("ROP_REPLAY_INTERVAL_MIN", default="5")).strip()
)

# ASSUMPTION: the hosts follow docker-compose.yaml: service postgres, container
# rop-api listening on port 8000, reached through the db-net network.
VARIABLE_KEYS = {
    "ROP_LOAD_MOD": "DELTA",
    "ROP_DELTA_DAYS": "1",
    "ROP_INIT_DATE": "2026-01-01",
    "ROP_SEED": "42",
    "ROP_TIMEZONE": "Europe/Paris",
    "ROP_POSTGRES_HOST": "postgres",
    "ROP_POSTGRES_USER": "",
    "ROP_POSTGRES_PASSWORD": "",
    "ROP_POSTGRES_DB": "",
    "ROP_POSTGRES_PORT": "5432",
    "ROP_POSTGRES_DRIVER": "postgresql+psycopg",
    "ROP_API_URL": "http://rop-api:8000",
    "ROP_EVENTS_PATH": "/oms/events",
    "ROP_WINDOW_PATH": "/oms/events/window",
    "ROP_INIT_MODE": "INIT",
}

# Start of the window of the run. Scheduled run: its data interval. Manual run (its
# data interval is empty): the last REPLAY_INTERVAL_MIN minutes, or the last 5 days
# with DELTA_N5. Every flow is idempotent, so replaying a period is safe.
WINDOW_START_TEMPLATE = (
    "{% if data_interval_end %}"
    "{% if params.load_mod == 'DELTA_N5' %}"
    "{{ data_interval_end.subtract(days=5).isoformat() }}"
    "{% elif data_interval_start != data_interval_end %}"
    "{{ data_interval_start.isoformat() }}"
    "{% else %}"
    f"{{{{ data_interval_end.subtract(minutes={REPLAY_INTERVAL_MIN}).isoformat() }}}}"
    "{% endif %}{% endif %}"
)

# Every key of VARIABLE_KEYS becomes a templated container variable. The load mode
# and the window come from the run, so they replace the values of the variables.
# An empty window (INIT run without data interval) is ignored by the settings.
ETL_ENVIRONMENT = {
    "AIRFLOW_CTX_DAG_RUN_ID": "{{ run_id }}",
    "AIRFLOW_CTX_EXECUTION_DATE": "{{ ts }}",
    **{key: "{{ resolve_value('" + key + "') }}" for key in VARIABLE_KEYS},
    "ROP_LOAD_MOD": "{{ 'INIT' if params.load_mod == 'INIT' else 'DELTA' }}",
    "ROP_WINDOW_START": WINDOW_START_TEMPLATE,
    "ROP_WINDOW_END": (
        "{{ data_interval_end.isoformat() if data_interval_end else '' }}"
    ),
}

default_args = {
    "owner": "gabriel.surier",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def resolve(key: str) -> tuple[str, str]:
    """Resolve a key from Airflow Variable, then environment, then default.

    Called at runtime only (task execution or template rendering), so a
    variable created at any time is picked up on the next run.

    Args:
        key: Name of the variable to resolve, must be in VARIABLE_KEYS.

    Returns:
        A tuple (value, source), source being "airflow_variable", "env"
        or "default".
    """
    value = Variable.get(key, default=None)
    if value is not None:
        return value, "airflow_variable"
    value = os.getenv(key)
    if value is not None:
        return value, "env"
    return VARIABLE_KEYS[key], "default"


def resolve_value(key: str) -> str:
    """Return only the resolved value, for use in Jinja templates.

    Args:
        key: Name of the variable to resolve, must be in VARIABLE_KEYS.

    Returns:
        The resolved value, whatever its source.
    """
    return resolve(key)[0]


def log_and_resolve_variables() -> None:
    """Log each resolved variable with its source.

    Values from Airflow Variables or defaults are logged (masked by
    Airflow when the key name is sensitive). Any value coming from the
    environment (.env) is hidden and triggers a warning.
    """
    for key in VARIABLE_KEYS:
        value, source = resolve(key)
        if source == "env":
            logger.warning("%s loaded from .env (value hidden)", key)
        else:
            logger.info("%s=%s (source=%s)", key, value, source)


with DAG(
    dag_id="rop_fl002_0000_api_erp_main",
    default_args=default_args,
    description="retail oms pipeline workflow # 02",
    # ASSUMPTION: catchup is off, so start_date only anchors the schedule and a
    # missed period is replayed by hand with load_mod=DELTA_N5 (idempotent flows).
    start_date=pendulum.datetime(2026, 12, 2, tz="Europe/Paris"),
    # Schedule: Admin > Variables > ROP_REPLAY_INTERVAL_MIN, whole minutes (default 5).
    # Manual run: parameter load_mod = DELTA (last N min), DELTA_N5 (last 5 days) or INIT.
    schedule=timedelta(minutes=REPLAY_INTERVAL_MIN),
    catchup=False,
    max_active_runs=1,
    params=ParamsDict(
        {
            "load_mod": Param(
                "DELTA",
                enum=["DELTA", "DELTA_N5", "INIT"],
                description="DELTA: window of the run, DELTA_N5: last 5 days, INIT: all",
            )
        }
    ),
    tags={"rop", "demo"},
    user_defined_macros={"resolve_value": resolve_value},
) as dag:

    log_variables = PythonOperator(
        task_id="log_and_resolve_variables",
        python_callable=log_and_resolve_variables,
    )

    run_main = DockerOperator(
        task_id="rop_fl002_0000_api_erp_run_main",
        image=ETL_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=ETL_NETWORK,
        command=ETL_COMMAND,
        environment=ETL_ENVIRONMENT,
        auto_remove="success",
        mount_tmp_dir=False,
    )

    log_variables >> run_main  # pylint: disable=pointless-statement
