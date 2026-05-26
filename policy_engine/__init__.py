"""
Policy Engine Layer for Airflow cluster policies.

Directory structure follows Airflow Common Mount Points conventions:
    /opt/airflow/plugins   -> ./plugins (external hooks, operators, sensors)
    /opt/airflow/config   -> ./config (airflow_local_settings.py)
    /opt/airflow/dags     -> ./dags (dag files)

In this example, the policy engine is located in policy_engine/,
and common components (callbacks, utilities) are in common/.

In a containerized Airflow environment, the typical mount structure is:
    ./config/airflow_local_settings.py  -> /opt/airflow/config/airflow_local_settings.py
    ./plugins/                           -> /opt/airflow/plugins/
    ./common/                            -> /opt/airflow/plugins/common/ (common components)
"""

from policy_engine.base_rule import Actions, Rule
from policy_engine.logic import check_rules, init_cluster_policies
from policy_engine.policy_types import PolicyType
