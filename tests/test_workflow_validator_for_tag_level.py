import os
from typing import Any

import pytest
import yaml

pytestmark = pytest.mark.unit

from tests.wapi_adapter import UnitTestWorkflowAPIAdapter
from workflow.workflow_validator import ValidationLevel, WorkflowValidator

_NO_SUCH_JOB_WORKFLOW_FILE: str = os.path.join(
    os.path.dirname(__file__), "workflow-definitions", "no-such-job.yaml"
)
with open(_NO_SUCH_JOB_WORKFLOW_FILE, "r", encoding="utf8") as workflow_file:
    _NO_SUCH_JOB_WORKFLOW: dict[str, Any] = yaml.safe_load(workflow_file)
assert _NO_SUCH_JOB_WORKFLOW


@pytest.fixture
def wapi():
    wapi_adapter = UnitTestWorkflowAPIAdapter()
    yield wapi_adapter


def test_validate_no_such_job(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=_NO_SUCH_JOB_WORKFLOW,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_example_nop_file(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", "example-nop-fail.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_duplicate_step_names(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", "duplicate-step-names.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 2
    assert error.error_msg == ["Duplicate step names found: step-1"]


def test_validate_example_smiles_to_file(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", "example-smiles-to-file.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_example_two_step_nop(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", "example-two-step-nop.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_shortcut_example_1(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", "shortcut-example-1.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_simple_python_molprops(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", "simple-python-molprops.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_simple_python_molprops_with_options(wapi):
    # Arrange
    wapi_adapter = wapi
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__),
        "workflow-definitions",
        "simple-python-molprops-with-options.yaml",
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow

    # Act
    error = WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def _validate_tag_level(wapi_adapter, basename: str):
    workflow_filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", f"{basename}.yaml"
    )
    with open(workflow_filename, "r", encoding="utf8") as workflow_file:
        workflow: dict[str, Any] = yaml.load(workflow_file, Loader=yaml.FullLoader)
    assert workflow
    return WorkflowValidator.validate(
        level=ValidationLevel.TAG,
        workflow_definition=workflow,
        wapi_adapter=wapi_adapter,
    )


def test_validate_example_diamond(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = _validate_tag_level(wapi_adapter, "example-diamond")

    # Assert
    assert error.error_num == 0
    assert error.error_msg is None


def test_validate_unknown_step_dependency(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = _validate_tag_level(wapi_adapter, "unknown-step-dependency")

    # Assert
    assert error.error_num == 3
    assert error.error_msg == ["Step 'step-2' depends on unknown step 'no-such-step'"]


def test_validate_example_unsatisfiable_step(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = _validate_tag_level(wapi_adapter, "example-unsatisfiable-step")

    # Assert
    assert error.error_num == 3
    assert error.error_msg == ["Step 'consumer' depends on unknown step 'no-such-step'"]


def test_validate_step_dependency_self_cycle(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = _validate_tag_level(wapi_adapter, "step-dependency-self-cycle")

    # Assert
    assert error.error_num == 4
    assert error.error_msg == ["Steps in a dependency cycle: step-1"]


def test_validate_step_dependency_two_step_cycle(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = _validate_tag_level(wapi_adapter, "step-dependency-two-step-cycle")

    # Assert
    assert error.error_num == 4
    assert error.error_msg == ["Steps in a dependency cycle: step-a, step-b"]


def test_validate_step_dependency_long_cycle(wapi):
    # Arrange
    wapi_adapter = wapi

    # Act
    error = _validate_tag_level(wapi_adapter, "step-dependency-long-cycle")

    # Assert
    assert error.error_num == 4
    assert error.error_msg == ["Steps in a dependency cycle: step-a, step-b, step-c"]
