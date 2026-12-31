"""
@File    :   test_dag_contract.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Unit test of the contract between the DAG variables and the settings
"""

import ast
from pathlib import Path
from typing import Final

import pytest

from shared.rop_common.rop_settings import (
    PROJECT_ROOT,
    ApiSettings,
    DatabaseSettings,
    DataformRunSettings,
    GcsSettings,
    OmsSettings,
    RopSettings,
    StreamSettings,
)

DAGS_DIR: Final[Path] = PROJECT_ROOT / "orchestration" / "dags"
# Each DAG with the settings groups its container needs.
DAG_SETTINGS: Final[dict[str, tuple[type[RopSettings], ...]]] = {
    "rop_fl001_0000_csv_erp_main.py": (DatabaseSettings,),
    "rop_fl002_0000_api_erp_main.py": (DatabaseSettings, OmsSettings, ApiSettings),
    # DataformAuditSettings is not here: its invocation comes from the run task (XCom).
    "rop_fl003_0000_erp_gcp_main.py": (
        DatabaseSettings,
        OmsSettings,
        GcsSettings,
        DataformRunSettings,
        StreamSettings,
    ),
}


def read_variable_keys(path: Path) -> set[str]:
    """Reads the keys of VARIABLE_KEYS in a DAG file, without importing Airflow.

    Args:
        path: Path of the DAG file.

    Returns:
        The keys of the VARIABLE_KEYS dictionary.

    Raises:
        AssertionError: If the file has no VARIABLE_KEYS dictionary.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign):
            continue
        if any(
            isinstance(target, ast.Name) and target.id == "VARIABLE_KEYS"
            for target in node.targets
        ):
            keys: dict[str, str] = ast.literal_eval(node.value)
            return set(keys)
    raise AssertionError(f"VARIABLE_KEYS not found in {path}")


@pytest.mark.parametrize("dag_file", sorted(DAG_SETTINGS))
def test_variable_keys_cover_settings(dag_file: str) -> None:
    """Checks that every required setting is passed by the DAG to the container.

    Args:
        dag_file: The DAG file name in the dags folder.
    """
    required = {
        name.upper()
        for settings in DAG_SETTINGS[dag_file]
        for name, field in settings.model_fields.items()
        if field.is_required()
    }

    missing = sorted(required - read_variable_keys(DAGS_DIR / dag_file))

    assert not missing, f"Required settings missing in VARIABLE_KEYS: {missing}"
