"""Common components module for policies.

Located in common/ similar to plugins/ in Common Mount Points.
Contains callbacks and utilities available to the policy engine.
"""

from common.notifications import FailureCallbacks, SuccessCallbacks

__all__ = ['FailureCallbacks', 'SuccessCallbacks']
