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
from airflow.sdk.log import mask_secret

logger = logging.getLogger(__name__)

ETL_IMAGE = "{{ var.value.ROP_ETL_IMAGE }}"
# Read at parse time (not a templated field), the DAG does not import if it is missing.
ROP_ETL_NETWORK = str(Variable.get("ROP_ETL_NETWORK")).strip()
ETL_COMMAND = "python -m etl.rop_fl002_api_erp"

# Read from the Airflow Variable each time the file is parsed: change
# ROP_REPLAY_INTERVAL_MIN in the console to change the schedule (minutes, 1 or more).
REPLAY_INTERVAL_MIN = int(
    str(Variable.get("ROP_REPLAY_INTERVAL_MIN", default="5")).strip()
)

# ASSUMPTION: the hosts follow docker-compose.yaml: service postgres, container
# rop-api listening on port 8000, reached through the db-net network.
VARIABLE_KEYS = {
    "ROP_STOP_ON_ERROR": "true",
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
}

# Read by this DAG only, never passed to the container, with the default used by the
# DAG, empty for a mandatory variable. Only for the log.
GLOBAL_KEYS = {
    "ROP_ETL_IMAGE": "",
    "ROP_ETL_NETWORK": "",
    "ROP_REPLAY_INTERVAL_MIN": "5",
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


def is_secret(key: str) -> bool:
    """Tell from its name if a variable holds a secret.

    Args:
        key: Name of the variable.

    Returns:
        True for a password, a secret or a token.
    """
    return any(word in key for word in ("PASSWORD", "SECRET", "TOKEN"))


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
        if is_secret(key):
            # Airflow masks its own Variables, not the values of the environment.
            mask_secret(value)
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


def log_variable(key: str, value: str, source: str) -> None:
    """Log the value and the source of a variable, ****** for a secret.

    Args:
        key: Name of the variable.
        value: Its value.
        source: "airflow_variable", "env" or "default".
    """
    shown = "******" if is_secret(key) else value
    # A value of the .env is a warning: it should be an Airflow Variable.
    level = logging.WARNING if source == "env" else logging.INFO
    logger.log(level, "%s=%s (source=%s)", key, shown, source)


def log_and_resolve_variables() -> None:
    """Log the variables read by this DAG, then those passed to the container."""
    logger.info("************LOG GLOBAL ENV**************")
    for key, fallback in GLOBAL_KEYS.items():
        value = Variable.get(key, default=None)
        if value is None:
            log_variable(key, fallback, "default")
        else:
            log_variable(key, value, "airflow_variable")
    logger.info("************END GLOBAL LOG**************")
    logger.info("************LOG WORKFLOW ENV************")
    for key in VARIABLE_KEYS:
        log_variable(key, *resolve(key))
    logger.info("************END LOG WORKFLOW************")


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
        network_mode=ROP_ETL_NETWORK,
        command=ETL_COMMAND,
        environment=ETL_ENVIRONMENT,
        auto_remove="success",
        mount_tmp_dir=False,
    )

    log_variables >> run_main  # pylint: disable=pointless-statement
