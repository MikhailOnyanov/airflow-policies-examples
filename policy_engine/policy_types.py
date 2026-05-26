from collections.abc import Callable
from enum import Enum

PolicyMatcher = Callable[[object], bool]
PolicyIdGetter = Callable[[object], str]


class PolicyType(Enum):
    """Airflow policy types."""

    DAG = 'dag'
    TASK = 'task'
    TASK_INSTANCE = 'task_instance'
    POD = 'pod'
    CONTEXT = 'context'
