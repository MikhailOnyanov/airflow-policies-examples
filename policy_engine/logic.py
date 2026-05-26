import logging
from types import ModuleType

from policy_engine.base_rule import Actions
from policy_engine.builtin_policy_specs import BUILTIN_POLICY_SPECS
from policy_engine.policy_loader import load_rules_from_module
from policy_engine.policy_registry import PolicyRegistry
from policy_engine.policy_types import PolicyIdGetter, PolicyMatcher, PolicyType

logger = logging.getLogger(__name__)

DEFAULT_RULE_MODE = Actions.RAISE

_policy_registry = PolicyRegistry()


def init_cluster_policies(initialization_rules: dict[str, dict]) -> None:
    """Initializes Airflow cluster policies."""
    _policy_registry.clear()

    initialized_rules: dict[str, int] = {}
    for policy_type, spec in BUILTIN_POLICY_SPECS.items():
        rules = load_rules_from_module(
            spec.module,
            DEFAULT_RULE_MODE,
            initialization_rules.get(policy_type.value, {}),
        )
        _policy_registry.register(
            policy_type=policy_type,
            rules=rules,
            id_getter=spec.id_getter,
            matcher=spec.matcher,
        )
        initialized_rules[policy_type.value] = len(rules)

    logger.info('Cluster policies initialized: %s', initialized_rules)


def check_rules(
    policy_type: PolicyType,
    obj: object,
    enabled_rules: set[str],
) -> None:
    """Applies rules to an object via registry."""
    handler = _policy_registry.get(policy_type)
    if handler is None:
        msg = f'No policy registered for type {policy_type.value}'
        raise NotImplementedError(msg)

    if not handler.supports(obj):
        msg = (
            f'Object type {type(obj).__name__} is not supported '
            f'for {policy_type.value} policy'
        )
        raise TypeError(msg)

    obj_id = handler.get_obj_id(obj)
    logger.info(
        'Starting %s policy check for %s with ID: %s, enabled rules: %s',
        policy_type.value,
        obj.__class__.__name__,
        obj_id,
        enabled_rules,
    )
    handler.check(obj, enabled_rules)
    logger.info('%s policy check OK for %s', policy_type.value.upper(), obj_id)


def register_policy_module(
    module: ModuleType,
    policy_type: PolicyType,
    policy_mode: Actions | None = None,
    init_args: dict[str, dict] | None = None,
    matcher: PolicyMatcher | None = None,
    id_getter: PolicyIdGetter | None = None,
) -> None:
    """Registers a module with rules in the registry."""
    mode = policy_mode or DEFAULT_RULE_MODE
    args = init_args or {}
    rules = load_rules_from_module(module, mode, args)
    spec = BUILTIN_POLICY_SPECS.get(policy_type)
    resolved_matcher = matcher if matcher is not None else (spec.matcher if spec else None)
    resolved_id_getter = id_getter or (spec.id_getter if spec else (lambda _obj: 'N/A'))
    _policy_registry.register(
        policy_type=policy_type,
        rules=rules,
        id_getter=resolved_id_getter,
        matcher=resolved_matcher,
    )
    logger.info(
        'Registered %s policy module with %d rules',
        policy_type.value,
        len(rules),
    )
