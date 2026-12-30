# Copyright 2026 ScyllaDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Tells the application what the error a request ended with says about
whether the request ran.
"""

import enum
from collections.abc import Mapping

from cassandra import (FunctionFailure, InvalidRequest, RateLimitReached, ReadFailure,
                       ReadTimeout, Unauthorized, Unavailable, UnsupportedOperation)
from cassandra.cluster import NoHostAvailable
from cassandra.connection import ConnectionBusy
from cassandra.pool import NoConnectionsAvailable
from cassandra.protocol import (FunctionFailureMessage, InvalidRequestException,
                                IsBootstrappingErrorMessage, OverloadedErrorMessage,
                                PreparedQueryNotFound, ProtocolException,
                                RateLimitReachedException, ReadFailureMessage,
                                ReadTimeoutErrorMessage, SyntaxException,
                                UnauthorizedErrorMessage, UnavailableErrorMessage)

__all__ = ['ErrorCategory', 'error_category']


class ErrorCategory(enum.Enum):
    """
    What an error says about whether the request ran.
    """

    CONCLUSIVE = 'conclusive'
    """
    The request had no effect, and sending it again gets the same error.
    """

    INTERMITTENT = 'intermittent'
    """
    The request had no effect, and sending it again may succeed.
    """

    UNCERTAIN = 'uncertain'
    """
    The request may have run, or may still run.
    """


_CONCLUSIVE = (
    SyntaxException,
    InvalidRequest, InvalidRequestException,
    Unauthorized, UnauthorizedErrorMessage,
    FunctionFailure, FunctionFailureMessage,
    ProtocolException,
    UnsupportedOperation,
)

_INTERMITTENT = (
    Unavailable, UnavailableErrorMessage,
    OverloadedErrorMessage,
    IsBootstrappingErrorMessage,
    ReadTimeout, ReadTimeoutErrorMessage,
    ReadFailure, ReadFailureMessage,
    PreparedQueryNotFound,
    NoConnectionsAvailable, ConnectionBusy,
)


def error_category(error):
    """
    Returns the :class:`ErrorCategory` of `error`, the exception a request
    ended with. It accepts any exception and never raises.

    The categories are the same for eventually and strongly consistent tables:

    * :attr:`~ErrorCategory.CONCLUSIVE`: SYNTAX_ERROR, INVALID,
      UNAUTHORIZED, FUNCTION_FAILURE and PROTOCOL_ERROR, and
      :exc:`~cassandra.UnsupportedOperation`, which the driver raises before
      sending. The driver also raises :exc:`~cassandra.InvalidRequest` before
      sending, for a keyspace conflict on the connection that
      :attr:`.Cluster.allow_control_connection_query_fallback` lets sessions
      share. Some of these conflicts end, and the request may then succeed.
    * :attr:`~ErrorCategory.INTERMITTENT`: UNAVAILABLE, OVERLOADED,
      IS_BOOTSTRAPPING, UNPREPARED, READ_TIMEOUT, READ_FAILURE, a rate limit
      error from the coordinator, and a request the driver could not send
      because no connection to the node was free.
    * :attr:`~ErrorCategory.UNCERTAIN`: everything else, such as
      WRITE_TIMEOUT, WRITE_FAILURE, SERVER_ERROR, a rate limit error from a
      replica, :exc:`~cassandra.OperationTimedOut` and a lost connection.

    Don't rely on the category for a counter update, a lightweight
    transaction, or an unlogged batch that writes to several partitions. Some
    servers report UNAVAILABLE or OVERLOADED after one of these took effect, in
    full or in part, and the driver may already have sent it again after
    UNAVAILABLE.

    :exc:`~cassandra.cluster.NoHostAvailable` holds the last error from each
    node the driver tried. It is uncertain if any of them is, else
    conclusive if any of them is, else intermittent. It is intermittent when
    it holds no errors: the driver had no node to send the request to.

    Some errors are uncertain only because the driver can't tell whether the
    request was sent:

    * A plain :exc:`~cassandra.connection.ConnectionException`: the driver
      also uses it for a node it skipped because the node was down.
    * :exc:`~cassandra.OperationTimedOut`: the driver also raises it when
      the timeout expires before the request is sent.
    * :exc:`TypeError` and :exc:`ValueError`: the driver raises them for bad
      bound values, but also passes on an error from decoding a response.

    The function reads only `error`. A statement not marked
    :attr:`~cassandra.query.Statement.is_idempotent` is sent again only after
    an intermittent error by :class:`~cassandra.policies.RetryPolicy` and
    :class:`~cassandra.policies.FallthroughRetryPolicy`, so the category
    covers every attempt. It may not cover them:

    * for a statement marked idempotent, which the driver may have sent more
      than once, also by speculative execution;
    * with :class:`~cassandra.policies.ExponentialBackoffRetryPolicy`,
      :class:`~cassandra.policies.DowngradingConsistencyRetryPolicy`, or a
      custom policy that sends a statement again after an uncertain error.

    Example::

        try:
            session.execute(statement)
        except Exception as e:
            category = error_category(e)
            if category is ErrorCategory.INTERMITTENT:
                ...  # it had no effect: send it again
            elif category is ErrorCategory.UNCERTAIN:
                ...  # find out whether it ran before sending it again
            else:
                raise
    """
    if isinstance(error, NoHostAvailable):
        return _category_of_attempts(error.errors)
    if isinstance(error, RateLimitReached):
        return _category_of_rate_limit(error.rejected_by_coordinator)
    if isinstance(error, RateLimitReachedException):
        return _category_of_rate_limit((error.info or {}).get('rejected_by_coordinator'))
    if isinstance(error, _CONCLUSIVE):
        return ErrorCategory.CONCLUSIVE
    if isinstance(error, _INTERMITTENT):
        return ErrorCategory.INTERMITTENT
    return ErrorCategory.UNCERTAIN


def _category_of_rate_limit(rejected_by_coordinator):
    return ErrorCategory.INTERMITTENT if rejected_by_coordinator else ErrorCategory.UNCERTAIN


def _category_of_attempts(errors):
    if not isinstance(errors, Mapping):
        return ErrorCategory.UNCERTAIN
    # The driver may still be adding errors from another thread.
    found = {error_category(e) for e in list(errors.values())}
    for category in (ErrorCategory.UNCERTAIN, ErrorCategory.CONCLUSIVE):
        if category in found:
            return category
    return ErrorCategory.INTERMITTENT
