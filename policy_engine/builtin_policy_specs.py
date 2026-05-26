"""Built-in policy type specifications for standard Airflow hooks.

Maps each `PolicyType` to:
- module containing the rules;
- function extracting object identifier for logs;
- matcher function validating that the object fits this policy type.
"""

try:
    from airflow.sdk import DAG
    from airflow.sdk.bases.operator import BaseOperator
except ImportError:
    from airflow.models import DAG, BaseOperator

from policy_engine.policies import (
    context_rules,
    dag_rules,
    pod_rules,
    task_instance_rules,
    task_rules,
)
from policy_engine.policy_registry import PolicySpec
from policy_engine.policy_types import PolicyIdGetter, PolicyType


def _attr_id_getter(attr_name: str) -> PolicyIdGetter:
    """Returns object identifier getter by attribute name."""

    def _get_id(obj: object) -> str:
        return str(getattr(obj, attr_name, 'N/A'))

    return _get_id


def _task_like_matcher(obj: object) -> bool:
    """Checks if the object can be treated as a task-like entity."""
    return isinstance(obj, BaseOperator) or hasattr(obj, 'task_id')


def _task_instance_matcher(obj: object) -> bool:
    """Checks if the object resembles TaskInstance or compatible entity."""
    return hasattr(obj, 'task') or hasattr(obj, 'task_id')


def _task_instance_id_getter(obj: object) -> str:
    """Returns task_id for TaskInstance-like object."""
    task_id = getattr(obj, 'task_id', None)
    if task_id is not None:
        return str(task_id)

    task = getattr(obj, 'task', None)
    nested_task_id = getattr(task, 'task_id', None)
    if nested_task_id is not None:
        return str(nested_task_id)

    return 'N/A'


def _pod_matcher(obj: object) -> bool:
    """Checks if the object resembles a Kubernetes Pod."""
    return hasattr(obj, 'metadata') or hasattr(obj, 'name')


def _pod_id_getter(obj: object) -> str:
    """Returns Pod name from `metadata.name` or fallback `name` field."""
    metadata = getattr(obj, 'metadata', None)
    name = getattr(metadata, 'name', None)
    if name is not None:
        return str(name)

    return str(getattr(obj, 'name', 'N/A'))


def _context_matcher(obj: object) -> bool:
    """Checks if the object is an Airflow context-like dictionary."""
    return isinstance(obj, dict)


def _context_id_getter(obj: object) -> str:
    """Returns DAG or task identifier from context dictionary."""
    if not isinstance(obj, dict):
        return 'N/A'

    dag = obj.get('dag')
    dag_id = getattr(dag, 'dag_id', None)
    if dag_id is not None:
        return str(dag_id)

    task = obj.get('task')
    task_id = getattr(task, 'task_id', None)
    if task_id is not None:
        return str(task_id)

    return 'N/A'


BUILTIN_POLICY_SPECS = {
    PolicyType.DAG: PolicySpec(
        module=dag_rules,
        id_getter=_attr_id_getter('dag_id'),
        matcher=lambda obj: isinstance(obj, DAG),
    ),
    PolicyType.TASK: PolicySpec(
        module=task_rules,
        id_getter=_attr_id_getter('task_id'),
        matcher=_task_like_matcher,
    ),
    PolicyType.TASK_INSTANCE: PolicySpec(
        module=task_instance_rules,
        id_getter=_task_instance_id_getter,
        matcher=_task_instance_matcher,
    ),
    PolicyType.POD: PolicySpec(
        module=pod_rules,
        id_getter=_pod_id_getter,
        matcher=_pod_matcher,
    ),
    PolicyType.CONTEXT: PolicySpec(
        module=context_rules,
        id_getter=_context_id_getter,
        matcher=_context_matcher,
    ),
}
