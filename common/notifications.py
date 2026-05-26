"""Callback registry for notifications.

Contains standard callback functions used by policies
for automatic injection into DAG and task objects.

Note: in production environment, there may be real implementations
with integration into monitoring systems (Slack, PagerDuty, etc.)
"""
import logging
from collections.abc import Callable
from enum import Enum

from airflow.utils.context import Context

logger = logging.getLogger(__name__)


def default_on_failure_callback(context: Context) -> None:
    """Stub: basic callback on task failure."""
    dag_id = context.get('dag_run', {}).dag_id if isinstance(context.get('dag_run'), dict) else getattr(context.get('dag_run'), 'dag_id', 'N/A')
    task_id = context.get('task_instance', {})
    task_id_str = getattr(task_id, 'task_id', 'N/A') if hasattr(task_id, 'task_id') else str(task_id)
    logger.info('[DEFAULT_FAILURE] DAG=%s, Task=%s', dag_id, task_id_str)


def default_on_success_callback(context: Context) -> None:
    """Stub: basic callback on task success."""
    dag_id = context.get('dag_run', {}).dag_id if isinstance(context.get('dag_run'), dict) else getattr(context.get('dag_run'), 'dag_id', 'N/A')
    task_id = context.get('task_instance', {})
    task_id_str = getattr(task_id, 'task_id', 'N/A') if hasattr(task_id, 'task_id') else str(task_id)
    logger.info('[DEFAULT_SUCCESS] DAG=%s, Task=%s', dag_id, task_id_str)


class FailureCallbacks(str, Enum):
    """Enum of available failure callbacks."""

    DEFAULT = 'default_on_failure_callback'


class SuccessCallbacks(str, Enum):
    """Enum of available success callbacks."""

    DEFAULT = 'default_on_success_callback'


ON_FAILURE_CALLBACKS: dict[str, Callable[[Context], None]] = {
    FailureCallbacks.DEFAULT: default_on_failure_callback,
}

ON_SUCCESS_CALLBACKS: dict[str, Callable[[Context], None]] = {
    SuccessCallbacks.DEFAULT: default_on_success_callback,
}
