from dataclasses import dataclass, field
from types import ModuleType

from airflow.exceptions import AirflowClusterPolicyViolation

from policy_engine.base_rule import Rule
from policy_engine.policy_types import PolicyIdGetter, PolicyMatcher, PolicyType


@dataclass(frozen=True)
class PolicySpec:
    """Policy type definition and how to handle it."""

    module: ModuleType
    id_getter: PolicyIdGetter
    matcher: PolicyMatcher | None = field(default=None, repr=False)


@dataclass
class PolicyHandler:
    """Handler for a specific policy type."""

    rules: list[Rule] = field(default_factory=list)
    id_getter: PolicyIdGetter = field(default=lambda _obj: 'N/A', repr=False)
    matcher: PolicyMatcher | None = field(default=None, repr=False)

    def supports(self, obj: object) -> bool:
        """Checks if the object is suitable for this handler."""
        return True if self.matcher is None else self.matcher(obj)

    def get_obj_id(self, obj: object) -> str:
        """Returns the object identifier for logs and errors."""
        return self.id_getter(obj)

    def check(self, obj: object, enabled_rules: set[str]) -> None:
        """Applies rules to an object."""
        notices = []
        for rule in self.rules:
            if rule.name in enabled_rules:
                try:
                    rule.run(obj)
                except AirflowClusterPolicyViolation as ex:
                    notices.append(str(ex))

        if notices:
            separator = f'\n{"=" * 100}\n'
            obj_id = self.get_obj_id(obj)
            msg = (
                f'{obj.__class__.__name__} {obj_id} policy violation:\n'
                f'\n{separator.join(notices)}\n'
            )
            raise AirflowClusterPolicyViolation(msg)


class PolicyRegistry:
    """Registry for policy dispatching by object type."""

    def __init__(self) -> None:
        self._handlers: dict[PolicyType, PolicyHandler] = {}

    def clear(self) -> None:
        """Clears all registered policy handlers."""
        self._handlers.clear()

    def register(
        self,
        policy_type: PolicyType,
        rules: list[Rule],
        id_getter: PolicyIdGetter,
        matcher: PolicyMatcher | None = None,
    ) -> None:
        """Registers rules for an object type."""
        self._handlers[policy_type] = PolicyHandler(
            rules=rules,
            id_getter=id_getter,
            matcher=matcher,
        )

    def get(self, policy_type: PolicyType) -> PolicyHandler | None:
        """Returns handler for a specific policy type."""
        return self._handlers.get(policy_type)
