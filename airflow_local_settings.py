"""
Airflow Local Settings - entry point for cluster policies.

Loaded by Airflow at startup and applies policies to DAG and task objects.
Structure follows Common Mount Points:
    ./config/airflow_local_settings.py  -> /opt/airflow/config/airflow_local_settings.py

When mounting the policies directory, PYTHONPATH must include the parent directory:
    export PYTHONPATH=/opt/airflow/plugins:$PYTHONPATH
"""

import logging
from collections.abc import Callable

from airflow.exceptions import AirflowClusterPolicyViolation, AirflowClusterPolicySkipDag

try:
    from airflow.sdk import DAG
    from airflow.sdk.bases.operator import BaseOperator
except ImportError:
    from airflow.models import DAG, BaseOperator

from common.notifications import FailureCallbacks
from policy_engine.logic import PolicyType, check_rules, init_cluster_policies

logger = logging.getLogger(__name__)

RULES_INITIALIZATION = {
    'dag': {},
    'task': {
        'set_default_on_failure_callbacks': {
            'default_callbacks': {FailureCallbacks.DEFAULT},
        },
    },
}

ENABLED_RULES_NAMES = {
    'checks_dag_failure_notifications',
    'checks_dag_required_tags',
    'dag_requires_doc_md',
    'dag_requires_description',
    'dag_requires_non_default_owner',
}

_ALLOWED_TAGS = {'integration', 'stream:integration'}

EXCLUDED_PATHS = [
    '/test_dags/',
    '/archive/',
]

init_cluster_policies(RULES_INITIALIZATION)


def _not_excluded_dag_file(dag: DAG) -> bool:
    """Returns True if the DAG is not in excluded paths."""
    fileloc = getattr(dag, 'fileloc', None)
    if not fileloc:
        return True
    normalized = fileloc.replace('\\', '/').lower()
    return all(excluded not in normalized for excluded in EXCLUDED_PATHS)


def _is_integration_dag(dag: DAG) -> bool:
    """Returns True if the DAG has at least one allowed tag."""
    tags = getattr(dag, 'tags', None)
    if not tags:
        return False
    tags_lower = {tag.lower() for tag in tags}
    return bool(tags_lower & _ALLOWED_TAGS)


_filters = {
    'not_test_dag_file': _not_excluded_dag_file,
    'is_integration_dag': _is_integration_dag,
}


def _apply_filters(dag: DAG) -> bool:
    """Checks if the DAG passes all filters."""
    return all(fn(dag) for fn in _filters.values())


def dag_policy(dag: DAG) -> None:
    """Validates DAG via policy engine.

    Filters are applied before rules:
    - DAG must not be in excluded paths
    - DAG must have an allowed tag
    """
    if not _apply_filters(dag):
        logger.debug('DAG %s skipped by filters.', dag.dag_id)
        return

    check_rules(PolicyType.DAG, dag, ENABLED_RULES_NAMES)


def task_policy(task: BaseOperator) -> None:
    """Validates and mutates task via policy engine."""
    check_rules(PolicyType.TASK, task, ENABLED_RULES_NAMES)
