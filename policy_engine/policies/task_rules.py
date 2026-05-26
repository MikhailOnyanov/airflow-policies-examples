"""Rules for task policies."""
import logging
import pprint
from collections.abc import Callable

from airflow.exceptions import AirflowException
from airflow.models.dag import DagStateChangeCallback

try:
    from airflow.sdk import BaseOperator
    from airflow.sdk.bases.notifier import BaseNotifier
    from airflow.sdk.definitions.mappedoperator import MappedOperator
except ImportError:
    from airflow.models import BaseOperator, MappedOperator
    from airflow.notifications.basenotifier import BaseNotifier

from common.notifications import ON_FAILURE_CALLBACKS

from policy_engine.base_rule import Actions, Rule

logger = logging.getLogger(__name__)


class SetDefaultOnFailureCallbacks(Rule):
    name = 'set_default_on_failure_callbacks'
    description = 'Each task must have alerting callbacks.'

    def __init__(self, default_callbacks: set[str], mode: Actions = Actions.FIX) -> None:
        super().__init__(mode)
        self.default_callbacks = [
            ON_FAILURE_CALLBACKS[cb] for cb in default_callbacks if cb in ON_FAILURE_CALLBACKS
        ]
        if not self.default_callbacks:
            msg = (
                'Got 0 on_failure_callbacks in SetDefaultOnFailureCallbacks.\n'
                f'Check Variables: {default_callbacks}.\n'
                f'It should be one of {list(ON_FAILURE_CALLBACKS.keys())}'
            )
            raise AirflowException(msg)

    def _apply(self, task: BaseOperator) -> None:
        logger.info('Applying policy %s to %s.', self.name, task.task_id)
        self._apply_callback_to_target(task)

    def _apply_callback_to_target(self, target: BaseOperator | MappedOperator) -> None:
        """Applies callback logic to regular or mapped operator."""

        def cb_name(cb: None | DagStateChangeCallback | BaseNotifier) -> str:
            return getattr(cb, '__name__', cb.__class__.__name__)

        original_cb = getattr(target, 'on_failure_callback', None)

        logger.debug('Original on_failure_callback %s, %s', original_cb, type(original_cb))

        if not original_cb:
            logger.debug("No 'on_failure_callback' attribute at all.")
            target.on_failure_callback = self.default_callbacks
            logger.info(
                'Set default callbacks: %s',
                [cb_name(cb) for cb in self.default_callbacks],
            )
        elif callable(original_cb):
            logger.debug("Attribute 'on_failure_callback' is a single callable.")

            if original_cb not in self.default_callbacks:
                target.on_failure_callback = [original_cb, *self.default_callbacks]
                logger.info(
                    'Adding callbacks %s to: %s',
                    [cb_name(cb) for cb in self.default_callbacks],
                    cb_name(original_cb),
                )
            elif len(self.default_callbacks) == 1:
                logger.info(
                    'Existing and default callback match (%s), no changes.',
                    cb_name(original_cb),
                )
            else:
                cb_list = [original_cb]
                cb_list.extend(cb for cb in self.default_callbacks if cb not in cb_list)
                target.on_failure_callback = cb_list
                logger.info('Added default_callbacks to existing callback.')
        elif isinstance(original_cb, list):
            logger.debug("Attribute 'on_failure_callback' is a list of callable.")

            to_add = [cb for cb in self.default_callbacks if cb not in original_cb]

            logger.debug('Existing callbacks: %s, to_add: %s', original_cb, to_add)

            if to_add:
                logger.info(
                    'Adding new callbacks %s to existing: %s',
                    [cb_name(cb) for cb in to_add],
                    [cb_name(cb) for cb in original_cb],
                )

                target.on_failure_callback.extend(to_add)
                logger.debug(
                    'After extend: type=%s, id=%s, repr=%s',
                    type(target.on_failure_callback),
                    id(target.on_failure_callback),
                    pprint.pformat(target.on_failure_callback),
                )

                if not self.check_if_methods_in_list(to_add, target.on_failure_callback):
                    logger.debug(
                        'Required callbacks (%s) where NOT added to %s! Trying setattr.',
                        to_add,
                        target,
                    )
                    target.on_failure_callback = [*original_cb, *to_add]
                    logger.debug(
                        'After setattr: type=%s, id=%s, repr=%s',
                        type(target.on_failure_callback),
                        id(target.on_failure_callback),
                        pprint.pformat(target.on_failure_callback),
                    )

                    if not self.check_if_methods_in_list(to_add, target.on_failure_callback):
                        logger.debug(
                            "Can't set default callbacks %s to %s.",
                            self.default_callbacks,
                            target,
                        )
                        logger.error(
                            'default_callbacks were not set for operator %s '
                            'due to unknown reason, policy %s needs debugging.',
                            original_cb,
                            self.name,
                        )

            else:
                logger.info('All default_callbacks already set, no changes.')

    @staticmethod
    def check_if_methods_in_list(
        source_list: list[Callable],
        destination_list: list[Callable],
    ) -> bool:
        """Checks that all required methods are present in the target list."""
        return all(method in destination_list for method in source_list)
