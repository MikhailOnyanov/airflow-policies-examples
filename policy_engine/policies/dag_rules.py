"""Rules for DAG policies."""
import logging
from typing import ClassVar

from airflow.configuration import conf
from airflow.exceptions import AirflowClusterPolicyViolation

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow.models import DAG

from policy_engine.base_rule import Rule

logger = logging.getLogger(__name__)

EXPECTED_TAG_PARTS = 2


class DagRequiresDescription(Rule):
    name = 'dag_requires_description'
    description = 'DAG must not have an empty description.'

    def _apply(self, dag: DAG) -> None:
        if not dag.description or dag.description.strip() == '':
            msg = f"DAG '{dag.dag_id}' must have a non-empty description field."
            raise AirflowClusterPolicyViolation(msg)


class DagRequiresNonDefaultOwner(Rule):
    name = 'dag_requires_non_default_owner'
    description = 'DAG must have a non-default owner.'

    def _apply(self, dag: DAG) -> None:
        default_owner = conf.get('operators', 'default_owner')
        if not dag.owner or dag.owner.lower() == default_owner:
            msg = f'owner is not set or equals default: {dag.owner}'
            raise AirflowClusterPolicyViolation(msg)


class DagRequiresDocMd(Rule):
    name = 'dag_requires_doc_md'
    description = 'DAG must have a doc_md description.'

    def _apply(self, dag: DAG) -> None:
        if not getattr(dag, 'doc_md', None):
            msg = (
                f"DAG '{dag.dag_id}' must have a doc_md variable "
                'with a non-empty markdown description.'
            )
            raise AirflowClusterPolicyViolation(msg)


class DagRequiredTags(Rule):
    """Validates presence of required tags in key:value format.

    Optional tags are allowed.
    Undescribed tags are not an error.
    """

    name = 'checks_dag_required_tags'
    description = 'DAG must contain required tags in key:value format.'

    REQUIRED_TAGS: ClassVar[dict[str, set[str] | None]] = {
        'owner': None,
        'team': None,
        'environment': {'dev', 'test', 'staging', 'prod', 'production'},
        'tier': {'critical', 'high', 'medium', 'low'},
    }
    REQUIRED_NOT_EMPTY_TAGS: ClassVar[set[str]] = {'owner', 'team', 'environment', 'tier'}
    TAG_SPLIT_SEPARATOR: ClassVar[str] = ':'

    @classmethod
    def _parse_tags(cls, tags: list[str]) -> dict[str, list[str]]:
        parsed: dict[str, list[str]] = {}
        for tag in tags:
            splitted_tag = tag.split(cls.TAG_SPLIT_SEPARATOR)
            if len(splitted_tag) != EXPECTED_TAG_PARTS:
                continue

            key, value = splitted_tag[0].lower(), splitted_tag[1].strip().lower()
            parsed.setdefault(key, []).append(value)

        return parsed

    @classmethod
    def _validate_required_tag(
        cls,
        key: str,
        values: list[str],
        allowed_values: set[str] | None,
    ) -> list[str]:
        errors: list[str] = []

        if key in cls.REQUIRED_NOT_EMPTY_TAGS and any(value.strip() == '' for value in values):
            errors.append(f"Tag '{key}' value cannot be empty.")

        if allowed_values is None:
            return errors

        invalid = [value for value in values if value not in allowed_values]
        if invalid:
            errors.append(
                f"Invalid tag '{key}' values: {', '.join(invalid)}. "
                f"Allowed: {', '.join(sorted(allowed_values))}.",
            )

        return errors

    @classmethod
    def _collect_tag_errors(cls, parsed: dict[str, list[str]]) -> list[str]:
        errors: list[str] = []
        for key, allowed_values in cls.REQUIRED_TAGS.items():
            if key not in parsed:
                errors.append(f"Missing required tag '{key}'.")
                continue

            errors.extend(cls._validate_required_tag(key, parsed[key], allowed_values))

        return errors

    def _apply(self, dag: DAG) -> None:
        tags = getattr(dag, 'tags', None)
        if not tags:
            msg = f"DAG '{dag.dag_id}' must contain tags in key:value format."
            raise AirflowClusterPolicyViolation(msg)

        parsed = self._parse_tags(tags)
        errors = self._collect_tag_errors(parsed)

        if errors:
            message = (
                f"DAG '{dag.dag_id}' failed required tags validation:\n"
                + '\n'.join(f'- {err}' for err in errors)
            )
            logger.warning(message)
            raise AirflowClusterPolicyViolation(message)


class DagHasFailureNotification(Rule):
    name = 'checks_dag_failure_notifications'
    description = 'DAG must have failure notification (email).'

    def _apply(self, dag: DAG) -> None:
        errors: list[str] = []

        email_recipients = getattr(dag, 'default_args', {}).get('email') or getattr(
            dag,
            'email',
            None,
        )
        email_on_failure = getattr(dag, 'default_args', {}).get('email_on_failure')

        if (
            not email_recipients
            or not isinstance(email_recipients, (list, tuple))
            or not any(email_recipients)
        ):
            errors.append(
                "Missing email recipients list ('email' key must be set).",
            )

        if not email_on_failure:
            errors.append("'email_on_failure' flag must be set to True.")

        if errors:
            msg = (
                f"DAG '{dag.dag_id}' missing required failure notification settings:\n- "
                + '\n- '.join(errors)
            )
            raise AirflowClusterPolicyViolation(msg)
