import inspect
import logging
from types import ModuleType

from policy_engine.base_rule import Actions, Rule

logger = logging.getLogger(__name__)


def collect_rules_from_module(module: ModuleType) -> list[type[Rule]]:
    """Collects rule classes from a given module."""
    return [
        obj
        for _, obj in inspect.getmembers(module, inspect.isclass)
        if issubclass(obj, Rule) and obj is not Rule
    ]


def init_rules_with_mode(
    rules: list[type[Rule]],
    policy_mode: Actions,
    init_args: dict[str, dict[str, object]],
) -> list[Rule]:
    """Initializes rule objects with the specified mode."""
    result = []
    for cls in rules:
        if cls.name in init_args:
            result.append(cls(mode=policy_mode, **init_args[cls.name]))
        else:
            result.append(cls(mode=policy_mode))
    return result


def load_rules_from_module(
    module: ModuleType,
    policy_mode: Actions,
    init_args: dict[str, dict[str, object]],
) -> list[Rule]:
    """Loads and initializes rules from a module."""
    rules = init_rules_with_mode(
        collect_rules_from_module(module),
        policy_mode=policy_mode,
        init_args=init_args,
    )
    logger.info(
        'Loaded %d rules: %s',
        len(rules),
        [r.__class__.__name__ for r in rules],
    )
    return rules
