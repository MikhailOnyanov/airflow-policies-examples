# Airflow Policy Engine Layer

## Description

Demonstration project for Apache Airflow cluster policies, prepared for an Habr article.

Policies are applied at Airflow entry points, validate DAG and task objects, and can:

- reject an object via `AirflowClusterPolicyViolation`;
- mutate an object in place if a specific rule implements mutation;
- log a warning or auto-fix if the rule is run in the appropriate mode.

## Project Structure

```
airflow_policies_article/
├── airflow_local_settings.py      # Airflow entry point
├── common/
│   └── notifications.py          # Callback registry (stub)
├── policy_engine/
│   ├── __init__.py              # Public API
│   ├── base_rule.py             # Base Rule class and Actions
│   ├── policy_types.py          # PolicyType enum
│   ├── policy_registry.py       # Registry and PolicyHandler
│   ├── policy_loader.py         # Rule loading from modules
│   ├── logic.py                 # init_cluster_policies, check_rules
│   ├── builtin_policy_specs.py  # Built-in specifications
│   └── policies/
│       ├── dag_rules.py         # DAG rules
│       ├── task_rules.py        # Task rules
│       ├── context_rules.py     # Empty (extension point)
│       ├── pod_rules.py         # Empty (extension point)
│       └── task_instance_rules.py  # Empty (extension point)
└── pyproject.toml
```

## Common Mount Points

The project follows Airflow conventions for mounting directories in a containerized environment:

| Host | Container | Purpose |
|------|-----------|------------|
| `./config/` | `/opt/airflow/config/` | `airflow_local_settings.py` |
| `./plugins/` | `/opt/airflow/plugins/` | Custom operators, hooks, sensors |
| `./common/` | `/opt/airflow/plugins/common/` | Common components (callbacks, utilities) |
| `./dags/` | `/opt/airflow/dags/` | DAG files |

In this project, common components are placed in `common/`, similar to `plugins/` in the standard structure.

## How Policies Work

### 1. Initialization

When `airflow_local_settings.py` is loaded, the following is called:

```python
from policy_engine.logic import init_cluster_policies

RULES_INITIALIZATION = {
    'dag': {},
    'task': {
        'set_default_on_failure_callbacks': {
            'default_callbacks': {FailureCallbacks.DEFAULT},
        },
    },
}

init_cluster_policies(RULES_INITIALIZATION)
```

### 2. Policy Entry Point

Airflow calls functions from `airflow_local_settings.py`:

```python
dag_policy(dag)    # DAG validation
task_policy(task)  # Task validation and mutation
```

### 3. Validation via Registry

```python
from policy_engine.logic import check_rules
from policy_engine.policy_types import PolicyType

ENABLED_RULES = {
    'checks_dag_failure_notifications',
    'dag_requires_doc_md',
    'dag_requires_description',
    'dag_requires_non_default_owner',
}

check_rules(PolicyType.DAG, dag, ENABLED_RULES)
check_rules(PolicyType.TASK, task, ENABLED_RULES)
```

## Rule Modes

Each rule inherits from `Rule` and operates in one of three modes:

| Mode | Behavior |
|------|----------|
| `RAISE` | Raises an exception on violation |
| `WARN` | Only logs the violation |
| `FIX` | Automatically fixes the object |

## DAG Rules

### `dag_requires_description`
Validates that the DAG has a non-empty `description` field.

### `dag_requires_non_default_owner`
Validates that the DAG has an `owner` different from the default value.

### `dag_requires_doc_md`
Validates that the DAG has a non-empty `doc_md` field.

### `checks_dag_required_tags`
Validates the presence of required tags in `key:value` format. Validated tags:

- `owner`, `team`, `environment`, `tier` — required and non-empty
- `environment` — restricted set: `dev`, `test`, `staging`, `prod`, `production`
- `tier` — restricted set: `critical`, `high`, `medium`, `low`

### `checks_dag_failure_notifications`
Validates that the DAG has email notifications on failure.

## Task Rules

### `set_default_on_failure_callbacks`
Augments task `on_failure_callback` with default callbacks:

- if `callback = None` — sets the default list
- if `callback = callable` — wraps in a list
- if `callback = list` — appends missing ones

## Extension: Adding a New Rule

### Option 1. Add to Existing Type

```python
# In dag_rules.py
class DagMaxTimeout(Rule):
    name = 'dag_max_timeout'
    description = 'DAG must not have a timeout greater than 24 hours.'

    def _apply(self, dag: DAG) -> None:
        if dag.dagrun_timeout and dag.dagrun_timeout.total_seconds() > 86400:
            raise AirflowClusterPolicyViolation(
                f"DAG '{dag.dag_id}' exceeds the maximum timeout."
            )
```

### Option 2. Register a Separate Module

```python
from policy_engine.logic import register_policy_module

register_policy_module(
    module=my_rules,
    policy_type=PolicyType.TASK,
)
```

## Dependencies

- Python >= 3.10
- Apache Airflow (2.x or 3.x)

To import `policy_engine` and `common`, ensure that the `airflow_policies_article` directory is accessible in `PYTHONPATH` or is part of `plugins`.

## Syntax Check

```bash
python3 -m compileall airflow_policies_article/
```
# airflow-policies-examples
