import logging
from abc import ABC, abstractmethod
from enum import Enum

from airflow.exceptions import AirflowClusterPolicyViolation

logger = logging.getLogger(__name__)


class Actions(Enum):
    """System reactions to policy violations."""

    RAISE = 'raise'
    WARN = 'warn'
    FIX = 'fix'


class Rule(ABC):
    """Base class for all rules."""

    name: str = ''
    description: str = ''

    def __init__(self, mode: Actions = Actions.RAISE) -> None:
        self.action = mode

    @abstractmethod
    def _apply(self, obj: object) -> None:
        """Applies the policy."""

    def _fix(self, _obj: object) -> None:
        """Mutates an object to satisfy policy requirements.

        Default is no-op.
        Override only in rules that actually support
        automatic fixing in `Actions.FIX` mode.
        """
        _ = _obj

    def run(self, obj: object) -> None:
        """Runs the rule check for an object."""
        try:
            self._apply(obj)
        except AirflowClusterPolicyViolation as ex:
            msg = f'[{self.name}] {self.description}\n{ex}'
            if self.action == Actions.WARN:
                logger.warning(msg)
            elif self.action == Actions.FIX:
                logger.info('[AUTO-FIX] %s', msg)
                self._fix(obj)
            else:
                logger.exception(msg)
                raise AirflowClusterPolicyViolation(msg) from ex
        except Exception:
            logger.exception('[%s] Unexpected error. Skipping policy', self.name)
