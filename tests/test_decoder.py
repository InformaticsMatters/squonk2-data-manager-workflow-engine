import os
from typing import Any

import pytest
import yaml

pytestmark = pytest.mark.unit

from workflow import decoder

# Pre-load some example workflows...
_MINIMAL_WORKFLOW_FILE: str = os.path.join(
    os.path.dirname(__file__), "workflow-definitions", "minimal.yaml"
)
with open(_MINIMAL_WORKFLOW_FILE, "r", encoding="utf8") as workflow_file:
    _MINIMAL_WORKFLOW: dict[str, Any] = yaml.safe_load(workflow_file)
assert _MINIMAL_WORKFLOW

_SHORTCUT_EXAMPLE_1_WORKFLOW_FILE: str = os.path.join(
    os.path.dirname(__file__), "workflow-definitions", "shortcut-example-1.yaml"
)
with open(_SHORTCUT_EXAMPLE_1_WORKFLOW_FILE, "r", encoding="utf8") as workflow_file:
    _SHORTCUT_EXAMPLE_1_WORKFLOW: dict[str, Any] = yaml.safe_load(workflow_file)
assert _SHORTCUT_EXAMPLE_1_WORKFLOW

_SIMPLE_PYTHON_MOLPROPS_WORKFLOW_FILE: str = os.path.join(
    os.path.dirname(__file__), "workflow-definitions", "simple-python-molprops.yaml"
)
with open(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW_FILE, "r", encoding="utf8") as workflow_file:
    _SIMPLE_PYTHON_MOLPROPS_WORKFLOW: dict[str, Any] = yaml.safe_load(workflow_file)
assert _SIMPLE_PYTHON_MOLPROPS_WORKFLOW

_SIMPLE_PYTHON_MOLPROPS_WITH_OPTIONS_WORKFLOW_FILE: str = os.path.join(
    os.path.dirname(__file__),
    "workflow-definitions",
    "simple-python-molprops-with-options.yaml",
)
with open(
    _SIMPLE_PYTHON_MOLPROPS_WITH_OPTIONS_WORKFLOW_FILE, "r", encoding="utf8"
) as workflow_file:
    _SIMPLE_PYTHON_MOLPROPS_WITH_OPTIONS_WORKFLOW: dict[str, Any] = yaml.safe_load(
        workflow_file
    )
assert _SIMPLE_PYTHON_MOLPROPS_WITH_OPTIONS_WORKFLOW

_STEP_SPECIFICATION_VARIABLE_NAMES_WORKFLOW_FILE: str = os.path.join(
    os.path.dirname(__file__),
    "workflow-definitions",
    "step-specification-variable-names.yaml",
)
with open(
    _STEP_SPECIFICATION_VARIABLE_NAMES_WORKFLOW_FILE, "r", encoding="utf8"
) as workflow_file:
    _STEP_SPECIFICATION_VARIABLE_NAMES_WORKFLOW: dict[str, Any] = yaml.safe_load(
        workflow_file
    )
assert _STEP_SPECIFICATION_VARIABLE_NAMES_WORKFLOW


def test_validate_schema_for_minimal():
    # Arrange

    # Act
    error = decoder.validate_schema(_MINIMAL_WORKFLOW)

    # Assert
    assert error is None


def test_minimal_get_step_names():
    # Arrange

    # Act
    names = decoder.get_step_names(_MINIMAL_WORKFLOW)

    # Assert
    assert names == ["step-1"]


def test_workflow_without_name():
    # Arrange
    workflow = _MINIMAL_WORKFLOW.copy()
    _ = workflow.pop("name", None)

    # Act
    error = decoder.validate_schema(workflow)

    # Assert
    assert error == "'name' is a required property"


def test_workflow_name_with_spaces():
    # Arrange
    workflow = _MINIMAL_WORKFLOW.copy()
    workflow["name"] = "workflow with spaces"

    # Act
    error = decoder.validate_schema(workflow)

    # Assert
    assert (
        error == "'workflow with spaces' does not match '^[a-z][a-z0-9-]{0,63}$(?<!-)'"
    )


def test_validate_schema_for_shortcut_example_1():
    # Arrange

    # Act
    error = decoder.validate_schema(_SHORTCUT_EXAMPLE_1_WORKFLOW)

    # Assert
    assert error is None


def test_validate_schema_for_simple_python_molprops():
    # Arrange

    # Act
    error = decoder.validate_schema(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW)

    # Assert
    assert error is None


def test_validate_schema_for_step_specification_variable_names():
    # Arrange

    # Act
    error = decoder.validate_schema(_STEP_SPECIFICATION_VARIABLE_NAMES_WORKFLOW)

    # Assert
    assert error is None


def test_get_workflow_variables_for_smiple_python_molprops():
    # Arrange

    # Act
    wf_variables = decoder.get_workflow_variable_names(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW)

    # Assert
    assert len(wf_variables) == 2
    assert "candidateMolecules" in wf_variables
    assert "clusteredMolecules" in wf_variables


def test_get_workflow_description():
    # Arrange

    # Act
    description = decoder.get_description(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW)

    # Assert
    assert description == "A simple python experimental workflow"


def test_get_workflow_name():
    # Arrange

    # Act
    name = decoder.get_name(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW)

    # Assert
    assert name == "python-workflow"


def test_get_workflow_steps():
    # Arrange

    # Act
    steps = decoder.get_steps(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW)

    # Assert
    assert len(steps) == 2
    assert steps[0]["name"] == "step1"
    assert steps[1]["name"] == "step2"


def test_get_step_dependencies_when_step_has_none():
    # Arrange
    step = decoder.get_step(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW, "step1")

    # Act
    dependencies = decoder.get_step_dependencies(step_definition=step)

    # Assert
    assert dependencies == set()


def test_get_step_dependencies_when_step_has_one():
    # Arrange
    step = decoder.get_step(_SIMPLE_PYTHON_MOLPROPS_WORKFLOW, "step2")

    # Act
    dependencies = decoder.get_step_dependencies(step_definition=step)

    # Assert
    assert dependencies == {"step1"}


def test_get_step_dependencies_when_step_has_no_plumbing():
    # Arrange
    step = decoder.get_step(_MINIMAL_WORKFLOW, "step-1")
    assert "plumbing" not in step

    # Act
    dependencies = decoder.get_step_dependencies(step_definition=step)

    # Assert
    assert dependencies == set()


def _load_workflow(basename: str) -> dict[str, Any]:
    filename: str = os.path.join(
        os.path.dirname(__file__), "workflow-definitions", f"{basename}.yaml"
    )
    with open(filename, "r", encoding="utf8") as w_file:
        workflow: dict[str, Any] = yaml.safe_load(w_file)
    assert workflow
    return workflow


def test_get_unknown_step_dependencies_when_there_are_none():
    # Arrange
    workflow = _load_workflow("simple-python-molprops")

    # Act
    unknown = decoder.get_unknown_step_dependencies(workflow)

    # Assert
    assert unknown == {}


def test_get_unknown_step_dependencies_when_there_is_one():
    # Arrange
    workflow = _load_workflow("unknown-step-dependency")

    # Act
    unknown = decoder.get_unknown_step_dependencies(workflow)

    # Assert
    assert unknown == {"step-2": {"no-such-step"}}


def test_get_steps_in_dependency_cycles_when_there_are_none():
    # Arrange
    workflow = _load_workflow("example-diamond")

    # Act
    steps = decoder.get_steps_in_dependency_cycles(workflow)

    # Assert
    assert steps == set()


def test_get_steps_in_dependency_cycles_for_self_dependency():
    # Arrange
    workflow = _load_workflow("step-dependency-self-cycle")

    # Act
    steps = decoder.get_steps_in_dependency_cycles(workflow)

    # Assert
    assert steps == {"step-1"}


def test_get_steps_in_dependency_cycles_for_two_step_cycle():
    # Arrange
    workflow = _load_workflow("step-dependency-two-step-cycle")

    # Act
    steps = decoder.get_steps_in_dependency_cycles(workflow)

    # Assert
    assert steps == {"step-a", "step-b"}


def test_get_steps_in_dependency_cycles_for_long_cycle_excludes_other_steps():
    # Arrange
    workflow = _load_workflow("step-dependency-long-cycle")

    # Act
    steps = decoder.get_steps_in_dependency_cycles(workflow)

    # Assert
    assert steps == {"step-a", "step-b", "step-c"}


def test_get_steps_in_dependency_cycles_ignores_unknown_steps():
    # Arrange
    workflow = _load_workflow("unknown-step-dependency")

    # Act
    steps = decoder.get_steps_in_dependency_cycles(workflow)

    # Assert
    assert steps == set()
