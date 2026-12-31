"""
@File    :   rop_fl003_0000_erp_gcp_main.py
@Time    :   2026-12-16
@Author  :   Gabriel SURIER
@Purpose :   Create the Airflow DAG of the night batch: extract, Dataform, audit

@Description :
Three tasks, one per workflow. 0100 extracts the last ROP_DELTA_DAYS days (J-5 to
J-1 by default) of the oms tables to Parquet files on Cloud Storage, or the whole
tables when a manual run sets the parameter load_mod to INIT. 0200 runs Dataform
and passes the name of its invocation, as the XCom of the task, to 0300, which
logs the actions of the invocation. 0300 runs even when 0200 fails. The files are
replaced at every run, so a rerun gives the same result. max_active_runs=1 keeps
the runs, scheduled or manual, strictly one after the other.
"""

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.exceptions import DockerContainerFailedException
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Context, Param, Variable
from airflow.sdk.definitions.param import ParamsDict
from airflow.sdk.log import mask_secret
from docker.types import Mount

logger = logging.getLogger(__name__)

ETL_IMAGE = "{{ var.value.ROP_ETL_IMAGE }}"
# Read at parse time (not templated fields), the DAG does not import if one is missing.
# ASSUMPTION: this network reaches the Internet through the Docker gateway.
ROP_ETL_NETWORK = str(Variable.get("ROP_ETL_NETWORK")).strip()

# Keys mounted read-only: sa-oms-gcs for 0100, sa-airflow for 0200 and 0300.
ROP_GCS_KEY_HOST_PATH = str(Variable.get("ROP_GCS_KEY_HOST_PATH")).strip()
ROP_GCS_KEY_CONTAINER_PATH = str(Variable.get("ROP_GCS_KEY_CONTAINER_PATH")).strip()
ROP_AIRFLOW_KEY_HOST_PATH = str(Variable.get("ROP_AIRFLOW_KEY_HOST_PATH")).strip()
ROP_AIRFLOW_KEY_CONTAINER_PATH = str(
    Variable.get("ROP_AIRFLOW_KEY_CONTAINER_PATH")
).strip()

# Fallback values, the real ones are set in Admin > Variables.
# ASSUMPTION: the database host follows docker-compose.yaml, service postgres.
VARIABLE_KEYS = {
    "ROP_STOP_ON_ERROR": "true",
    "ROP_LOAD_MOD": "DELTA",
    "ROP_DELTA_DAYS": "5",
    "ROP_INIT_DATE": "2026-01-01",
    "ROP_SEED": "42",
    "ROP_TIMEZONE": "Europe/Paris",
    "ROP_POSTGRES_HOST": "postgres",
    "ROP_POSTGRES_USER": "",
    "ROP_POSTGRES_PASSWORD": "",
    "ROP_POSTGRES_DB": "",
    "ROP_POSTGRES_PORT": "5432",
    "ROP_POSTGRES_DRIVER": "postgresql+psycopg",
    "ROP_GCS_BUCKET": "demo-oms-bucket",
    "ROP_GCP_PROJECT": "develop-retail-oms",
    "ROP_RAW_STATUS_EVENT_TABLE": "raw.raw_status_event",
    "ROP_DATAFORM_REPOSITORY": (
        "projects/develop-retail-oms/locations/europe-west9/repositories/dev-oms-dataform"
    ),
    "ROP_DATAFORM_GIT_COMMITISH": "main",
    "ROP_DATAFORM_DELAY": "30",
    "ROP_DATAFORM_TIMEOUT": "3600",
}

# Read by this DAG only, never passed to the container, with the default used by the
# DAG, empty for a mandatory variable. Only for the log.
GLOBAL_KEYS = {
    "ROP_ETL_IMAGE": "",
    "ROP_ETL_NETWORK": "",
    "ROP_GCS_KEY_HOST_PATH": "",
    "ROP_GCS_KEY_CONTAINER_PATH": "",
    "ROP_AIRFLOW_KEY_HOST_PATH": "",
    "ROP_AIRFLOW_KEY_CONTAINER_PATH": "",
    "ROP_FL003_SCHEDULE": "0 2 * * *",
}

# Every key of VARIABLE_KEYS becomes a templated container variable. The load mode
# comes from the run, so it replaces the value of the variable: INIT extracts every
# row, any other value is DELTA.
ETL_ENVIRONMENT = {
    "AIRFLOW_CTX_DAG_RUN_ID": "{{ run_id }}",
    "AIRFLOW_CTX_EXECUTION_DATE": "{{ ts }}",
    **{key: "{{ resolve_value('" + key + "') }}" for key in VARIABLE_KEYS},
    "ROP_LOAD_MOD": "{{ 'INIT' if params.load_mod == 'INIT' else 'DELTA' }}",
}

default_args = {
    "owner": "gabriel.surier",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# The ancestors are the ones of DockerOperator, not a design choice of this class.
class DataformDockerOperator(DockerOperator):  # pylint: disable=too-many-ancestors
    """DockerOperator that keeps the invocation name as XCom when the container fails.

    Airflow pushes the last log line only if the container succeeds. A failed Dataform
    run still has an invocation, which the audit must read, so the name is pushed
    before the failure is raised.
    """

    def execute(self, context: Context) -> list[str] | str | None:
        """Runs the container and pushes the invocation name, even on failure.

        Args:
            context: The Airflow context of the task instance.

        Returns:
            The last log line of the container, as DockerOperator does.

        Raises:
            DockerContainerFailedException: If the container fails, after the push.
        """
        try:
            return super().execute(context)
        except DockerContainerFailedException as exc:
            last_line = str(exc.logs[-1]) if exc.logs else ""
            # Only a full invocation name is passed: any other last line is an error.
            if last_line.startswith("projects/"):
                context["ti"].xcom_push(key="return_value", value=last_line)
            raise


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
    dag_id="rop_fl003_0000_erp_gcp_main",
    default_args=default_args,
    description="retail oms pipeline workflow # 03",
    start_date=pendulum.datetime(2026, 12, 16, tz="Europe/Paris"),
    # Schedule: Admin > Variables > ROP_FL003_SCHEDULE, a cron (Europe/Paris), default
    # "0 2 * * *" every night at 02:00. Example: "30 3 * * 1-5" weekdays 03:30.
    schedule=str(Variable.get("ROP_FL003_SCHEDULE", default="0 2 * * *")).strip(),
    catchup=False,
    max_active_runs=1,
    # Manual run: parameter load_mod = DELTA (last ROP_DELTA_DAYS days) or INIT (all).
    params=ParamsDict(
        {
            "load_mod": Param(
                "DELTA",
                enum=["DELTA", "INIT"],
                description="DELTA: last ROP_DELTA_DAYS days, INIT: whole tables",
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

    run_extract = DockerOperator(
        task_id="rop_fl003_0100_erp_gcp_run_extract",
        image=ETL_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=ROP_ETL_NETWORK,
        command="python -m etl.rop_fl003_erp_gcp.rop_fl003_0100_erp_gcp_extractToGCS",
        environment={
            **ETL_ENVIRONMENT,
            "GOOGLE_APPLICATION_CREDENTIALS": ROP_GCS_KEY_CONTAINER_PATH,
        },
        mounts=[
            Mount(
                source=ROP_GCS_KEY_HOST_PATH,
                target=ROP_GCS_KEY_CONTAINER_PATH,
                type="bind",
                read_only=True,
            )
        ],
        auto_remove="success",
        mount_tmp_dir=False,
    )

    # No retry: a second invocation after a failure would run the SQL, and bill it,
    # again for the same error.
    run_dataform = DataformDockerOperator(
        task_id="rop_fl003_0200_erp_gcp_run_dataform",
        image=ETL_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=ROP_ETL_NETWORK,
        command="python -m etl.rop_fl003_erp_gcp.rop_fl003_0200_erp_gcp_runDataform",
        environment={
            **ETL_ENVIRONMENT,
            "GOOGLE_APPLICATION_CREDENTIALS": ROP_AIRFLOW_KEY_CONTAINER_PATH,
        },
        mounts=[
            Mount(
                source=ROP_AIRFLOW_KEY_HOST_PATH,
                target=ROP_AIRFLOW_KEY_CONTAINER_PATH,
                type="bind",
                read_only=True,
            )
        ],
        auto_remove="success",
        mount_tmp_dir=False,
        retries=0,
    )

    # The invocation name is the XCom of the Dataform task, empty if it never started.
    run_audit = DockerOperator(
        task_id="rop_fl003_0300_erp_gcp_run_audit",
        image=ETL_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=ROP_ETL_NETWORK,
        command="python -m etl.rop_fl003_erp_gcp.rop_fl003_0300_erp_gcp_auditDataform",
        environment={
            **ETL_ENVIRONMENT,
            "GOOGLE_APPLICATION_CREDENTIALS": ROP_AIRFLOW_KEY_CONTAINER_PATH,
            "ROP_DATAFORM_INVOCATION": (
                "{{ (ti.xcom_pull(task_ids='rop_fl003_0200_erp_gcp_run_dataform')"
                " or '') | trim }}"
            ),
        },
        mounts=[
            Mount(
                source=ROP_AIRFLOW_KEY_HOST_PATH,
                target=ROP_AIRFLOW_KEY_CONTAINER_PATH,
                type="bind",
                read_only=True,
            )
        ],
        auto_remove="success",
        mount_tmp_dir=False,
        trigger_rule="all_done",
    )

    # pylint: disable-next=pointless-statement
    log_variables >> run_extract >> run_dataform >> run_audit
