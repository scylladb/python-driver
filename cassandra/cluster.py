# Copyright DataStax, Inc.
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
This module houses the main classes you will interact with,
:class:`.Cluster` and :class:`.Session`.
"""

import atexit
import datetime
from enum import Enum
from binascii import hexlify
from collections import defaultdict, namedtuple
from collections.abc import Mapping
from concurrent.futures import (Future, InvalidStateError, ThreadPoolExecutor,
                                FIRST_COMPLETED, wait as wait_futures)
from copy import copy
from functools import partial, reduce, wraps
from itertools import groupby, count, chain
import enum
import logging
import os
from typing import Any, Dict, Optional, Union, Tuple
from warnings import warn
from random import random
import re
import queue
import socket
import time
from threading import get_ident, Lock, RLock, Thread, Event
import uuid

try:
    from threading import _register_atexit as _register_threading_atexit
except ImportError:
    _register_threading_atexit = None

import weakref
from weakref import WeakValueDictionary

from cassandra import (ConsistencyLevel, AuthenticationFailed, OperationTimedOut, UnsupportedOperation,
                       SchemaTargetType, DriverException, ProtocolVersion,
                       UnresolvableContactPoints, DependencyException, InvalidRequest)
from cassandra import _lifecycle
from cassandra.auth import _proxy_execute_key, PlainTextAuthProvider
from cassandra.client_routes import ClientRoutesChangeType, ClientRoutesConfig, _ClientRoutesHandler
from cassandra.connection import (ClientRoutesEndPointFactory, ConnectionException, ConnectionShutdown,
                                  ConnectionSendError,
                                  ConnectionHeartbeat, ProtocolVersionUnsupported,
                                  EndPoint, DefaultEndPoint, DefaultEndPointFactory,
                                  SniEndPointFactory, UnixSocketEndPoint,
                                  ConnectionBusy, locally_supported_compressions)
from cassandra.ssl_session_cache import SSLSessionCache
from cassandra.cqltypes import UserType
import cassandra.cqltypes as types
from cassandra.encoder import Encoder
from cassandra.protocol import (QueryMessage, ResultMessage,
                                ErrorMessage, ReadTimeoutErrorMessage,
                                WriteTimeoutErrorMessage,
                                UnavailableErrorMessage,
                                OverloadedErrorMessage,
                                PrepareMessage, ExecuteMessage,
                                PreparedQueryNotFound,
                                IsBootstrappingErrorMessage,
                                TruncateError, ServerError,
                                BatchMessage, _NO_ROUTING_STATEMENT, RESULT_KIND_PREPARED,
                                RESULT_KIND_SET_KEYSPACE, RESULT_KIND_ROWS,
                                RESULT_KIND_SCHEMA_CHANGE, ProtocolHandler,
                                RESULT_KIND_VOID, ProtocolException)
from cassandra.metadata import Metadata, Token, protect_name, murmur3, _NodeInfo
from cassandra.policies import (TokenAwarePolicy, DCAwareRoundRobinPolicy, SimpleConvictionPolicy,
                                ExponentialReconnectionPolicy, HostDistance,
                                RetryPolicy, IdentityTranslator, NoSpeculativeExecutionPlan,
                                NoSpeculativeExecutionPolicy)
from cassandra.pool import (Host, _ReconnectionHandler, _HostReconnectionHandler,
                            HostConnection,
                            NoConnectionsAvailable)
from cassandra.query import (SimpleStatement, PreparedStatement, BoundStatement,
                             BatchStatement, bind_params, QueryTrace, TraceUnavailable,
                             named_tuple_factory, dict_factory, tuple_factory, FETCH_SIZE_UNSET)
from cassandra.tablets import Tablet, choose_tablet_version_block, random_tablet_version_block
from cassandra.timestamps import MonotonicTimestampGenerator
from cassandra.util import _resolve_contact_points_to_string_map, Version, maybe_add_timeout_to_query

from cassandra.datastax import cloud as dscloud
from cassandra.application_info import ApplicationInfoBase
from cassandra.driver_config import DriverConfigReporter

try:
    from weakref import WeakSet
except ImportError:
    from cassandra.util import WeakSet  # NOQA

def _try_libev_import():
    try:
        from cassandra.io.libevreactor import LibevConnection
        return (LibevConnection,None)
    except DependencyException as e:
        return (None, e)

def _try_asyncore_import():
    try:
        from cassandra.io.asyncorereactor import AsyncoreConnection
        return (AsyncoreConnection,None)
    except DependencyException as e:
        return (None, e)

def _try_asyncio_import():
    from cassandra.io.asyncioreactor import AsyncioConnection
    return (AsyncioConnection, None)

def _connection_reduce_fn(val,import_fn):
    (rv, excs) = val
    # If we've already found a workable Connection class return immediately
    if rv:
        return val
    (import_result, exc) = import_fn()
    if exc:
        excs.append(exc)
    return (rv or import_result, excs)

conn_fns = (_try_libev_import, _try_asyncore_import, _try_asyncio_import)
(conn_class, excs) = reduce(_connection_reduce_fn, conn_fns, (None,[]))
if not conn_class:
    raise DependencyException("Exception loading connection class dependencies", excs)
DefaultConnection = conn_class

# Forces load of utf8 encoding module to avoid deadlock that occurs
# if code that is being imported tries to import the module in a separate
# thread.
# See http://bugs.python.org/issue10923
"".encode('utf8')

log = logging.getLogger(__name__)

_GRAPH_PAGING_MIN_DSE_VERSION = Version('6.8.0')

_NOT_SET = object()


def _cancel_and_notify(future):
    # A bare Future's cancel() doesn't wake concurrent.futures.wait() callers;
    # only set_running_or_notify_cancel() does (executors call it themselves).
    if future.cancel():
        try:
            future.set_running_or_notify_cancel()
        except RuntimeError:
            pass  # already notified


class _PoolIntentCompletion(object):
    """Coordinates completion proxies for one pending intent chain."""

    __slots__ = ('_lock', '_owner', '_waiters', '_done',
                 '_outcome_kind', '_outcome')

    def __init__(self):
        self._lock = Lock()
        self._owner = None
        self._waiters = []
        self._done = False
        self._outcome_kind = None
        self._outcome = None

    def claim(self, owner):
        with self._lock:
            if self._done:
                return None
            completion = Future()
            self._owner = owner
            self._waiters.append(completion)
            return completion

    def is_owner_pending(self, owner):
        with self._lock:
            return not self._done and self._owner is owner

    def is_pending(self):
        with self._lock:
            return not self._done

    def new_waiter(self):
        with self._lock:
            completion = Future()
            if not self._done:
                self._waiters.append(completion)
                return completion
            outcome_kind = self._outcome_kind
            outcome = self._outcome

        self._settle((completion,), outcome_kind, outcome)
        return completion

    def _complete(self, owner, outcome_kind, outcome=None):
        with self._lock:
            if self._done or self._owner is not owner:
                return
            self._done = True
            self._owner = None
            self._outcome_kind = outcome_kind
            self._outcome = outcome
            waiters = self._waiters
            self._waiters = []

        self._settle(waiters, outcome_kind, outcome)

    @staticmethod
    def _set_result(waiters, result):
        for waiter in waiters:
            try:
                waiter.set_result(result)
            except InvalidStateError:
                # Cancelling a completion proxy must not affect owning work
                # or the other waiters for that work.
                pass

    @staticmethod
    def _set_exception(waiters, exception):
        for waiter in waiters:
            try:
                waiter.set_exception(exception)
            except InvalidStateError:
                # Cancelling a completion proxy must not affect owning work
                # or the other waiters for that work.
                pass

    @staticmethod
    def _cancel(waiters):
        for waiter in waiters:
            _cancel_and_notify(waiter)

    @classmethod
    def _settle(cls, waiters, outcome_kind, outcome):
        if outcome_kind == 'result':
            cls._set_result(waiters, outcome)
        elif outcome_kind == 'exception':
            cls._set_exception(waiters, outcome)
        else:
            cls._cancel(waiters)

    def complete_from_work(self, owner, work_future,
                           successful_result=_NOT_SET):
        try:
            if work_future.cancelled():
                self._complete(owner, 'cancelled')
                return
            exception = work_future.exception()
            if exception is not None:
                self._complete(owner, 'exception', exception)
                return
            result = (work_future.result()
                      if successful_result is _NOT_SET
                      else successful_result)
        except Exception as exc:
            self._complete(owner, 'exception', exc)
            return
        self._complete(owner, 'result', result)

    def complete_result(self, owner, result):
        self._complete(owner, 'result', result)

    def complete_exception(self, owner, exception):
        self._complete(owner, 'exception', exception)


class _PoolIntent(object):
    """
    Tracks ownership and scheduling semantics for pool creation work.

    ``pool_lifecycle_token`` is inherited by superseding intents until the
    pool lifecycle state is cleared. Newer claims supersede older work within
    a lifecycle. ``distance`` records the load-balancing decision.
    """
    __slots__ = ('host', 'pool_lifecycle_token', 'distance',
                 'completion', '_completion', '_completion_owner',
                 '_creation_generation', '_creation_pool', 'on_pool_recovered',
                 '_ignored_cleanup', '_creation_work', '_recovery_generation',
                 '_recovery_schedule')

    def __init__(self, host, pool_lifecycle_token, completion=None,
                 on_pool_recovered=None, ignored_cleanup=None,
                 creation_work=None, recovery_generation=None,
                 recovery_schedule=None):
        self.host = host
        self.pool_lifecycle_token = pool_lifecycle_token
        self.on_pool_recovered = on_pool_recovered
        self._ignored_cleanup = ignored_cleanup
        self._creation_work = creation_work
        self._recovery_generation = recovery_generation
        self._recovery_schedule = recovery_schedule
        self.distance = _NOT_SET
        self._creation_generation = _NOT_SET
        self._creation_pool = _NOT_SET
        self._completion_owner = object()
        if completion is None:
            completion = _PoolIntentCompletion()
        completion_future = completion.claim(self._completion_owner)
        if completion_future is None:
            if (ignored_cleanup is not None and
                    not ignored_cleanup.is_pending()):
                self._ignored_cleanup = None
            completion = _PoolIntentCompletion()
            completion_future = completion.claim(self._completion_owner)
        self._completion = completion
        self.completion = completion_future

    def complete_from_work(self, work_future):
        self._completion.complete_from_work(
            self._completion_owner, work_future)

    def complete_success_from_work(self, work_future):
        self._completion.complete_from_work(
            self._completion_owner, work_future, successful_result=True)

    def new_completion_waiter(self):
        return self._completion.new_waiter()

    def owns_pending_creation(self, generation, pool):
        return (self.distance is not _NOT_SET and
                self.distance != HostDistance.IGNORED and
                self._creation_generation is generation and
                self._creation_pool is pool and
                self._completion.is_owner_pending(
                    self._completion_owner))

    def reserve_ignored_cleanup(self):
        # Reserve under Session/Host guards before submitting detached work.
        # Its fixed owner survives transfers of the current intent completion.
        cleanup = _PoolIntentCompletion()
        owner = object()
        cleanup.claim(owner)
        self._ignored_cleanup = cleanup
        return cleanup, owner

    def complete_result(self, result):
        if (result is True and self.distance == HostDistance.IGNORED and
                self._ignored_cleanup is not None):
            self._ignored_cleanup.new_waiter().add_done_callback(
                self.complete_success_from_work)
        else:
            self._completion.complete_result(self._completion_owner, result)

    def complete_exception(self, exception):
        self._completion.complete_exception(
            self._completion_owner, exception)


class _PoolAdditionCallback(object):
    """Retain the ADD authority that requested a session pool."""

    def __init__(self, lifecycle, host, generation, addition_token, callback):
        self.lifecycle = lifecycle
        self.host = host
        self.generation = generation
        self.addition_token = addition_token
        self.callback = callback

    def is_current(self):
        return (self.lifecycle.readiness_is_current(
                    self.host, self.generation) and
                self.lifecycle.addition_is_current(
                    self.host, self.addition_token))

    def is_completed_current(self):
        return (self.lifecycle.readiness_is_current(
                    self.host, self.generation) and
                getattr(self.host, '_ready_addition_token', None) is
                self.addition_token)

    def __call__(self, recovery):
        self.callback(recovery)


class _PoolCreationAttempt(object):
    """Accepted pool-creation state, captured under Session and Host locks.

    Keep this snapshot separate from reconciliation's earlier expected state
    and from the mutable reservation used by background connection work.
    Callers of the ownership and stale-result helpers hold Session._lock and
    Host.lock, in that order, just as they do during admission.
    """

    __slots__ = ('host', 'endpoint', 'generation', 'expected_pool', 'intent',
                 'distance')

    def __init__(self, host, generation, expected_pool, intent, distance):
        self.host = host
        self.endpoint = host.endpoint
        self.generation = generation
        self.expected_pool = expected_pool
        self.intent = intent
        self.distance = distance

    def owns_locked(self, session):
        return session._owns_pool_generation_locked(
            self.host, self.generation, self.expected_pool, self.endpoint)


class NoHostAvailable(Exception):
    """
    Raised when an operation is attempted but all connections are
    busy, defunct, closed, or resulted in errors when used.
    """

    errors = None
    """
    A map from hosts or connection-candidate labels to the exceptions that
    prevented their use. Keys may be :class:`cassandra.pool.Host` objects,
    endpoint strings, or host-ID labels for unresolved policy candidates.
    If all initial pools fail with control fallback disabled, it is instead
    a list of the host addresses that could not be connected.
    """

    def __init__(self, message, errors):
        Exception.__init__(self, message, errors)
        self.errors = errors


class SchemaAgreementScope(str, Enum):
    """Scope selectors for :meth:`.Session.wait_for_schema_agreement`."""

    RACK = 'rack'
    DC = 'dc'
    CLUSTER = 'cluster'


def _future_completed(future):
    """ Helper for run_in_executor() """
    exc = future.exception()
    if exc:
        log.debug("Failed to run task on executor", exc_info=exc)


def run_in_executor(f):
    """
    A decorator to run the given method in the ThreadPoolExecutor.

    The wrapper returns the submitted Future, or None when the cluster is
    shutting down or the executor rejected the submission, in which case the
    wrapped method never runs.
    """

    @wraps(f)
    def new_f(self, *args, **kwargs):

        if self.is_shutdown:
            return
        try:
            lifecycle_method = getattr(f, '_lifecycle_method', None)
            if lifecycle_method is not None:
                future = self._lifecycle.submit_async(
                    self.executor, lifecycle_method, self, *args, **kwargs)
                if future is None:
                    return None
            else:
                future = self.executor.submit(f, self, *args, **kwargs)
            future.add_done_callback(_future_completed)
            return future
        except Exception:
            log.exception("Failed to submit task to executor")

    return new_f


_clusters_for_shutdown = set()
_clusters_for_shutdown_lock = Lock()
_cluster_scheduler_shutdown_started = False


def _clear_clusters_for_shutdown_after_fork():
    """Forget parent-owned clusters and locks in a fork child."""
    global _clusters_for_shutdown_lock, _cluster_scheduler_shutdown_started
    _clusters_for_shutdown_lock = Lock()
    _cluster_scheduler_shutdown_started = False
    _clusters_for_shutdown.clear()


def _register_cluster_shutdown(cluster):
    """Track a cluster unless scheduler shutdown has already started."""
    with _clusters_for_shutdown_lock:
        if not _cluster_scheduler_shutdown_started:
            _clusters_for_shutdown.add(cluster)
            return True
        return False


def _discard_cluster_shutdown(cluster):
    """Stop tracking a cluster after explicit shutdown."""
    with _clusters_for_shutdown_lock:
        _clusters_for_shutdown.discard(cluster)


def _shutdown_cluster_schedulers():
    """Stop registered schedulers without aborting interpreter shutdown."""
    global _cluster_scheduler_shutdown_started
    with _clusters_for_shutdown_lock:
        _cluster_scheduler_shutdown_started = True
        clusters = _clusters_for_shutdown.copy()
    for cluster in clusters:
        try:
            cluster.scheduler.shutdown()
        except Exception:
            # Exceptions from threading atexit callbacks prevent the remaining
            # callbacks and non-daemon thread joins from running.
            log.exception("Failed to shut down Cluster scheduler")


def _shutdown_clusters():
    """Shut down registered clusters during normal atexit processing."""
    with _clusters_for_shutdown_lock:
        # Copy because shutdown removes clusters from the global set.
        clusters = _clusters_for_shutdown.copy()
    for cluster in clusters:
        cluster.shutdown()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_clear_clusters_for_shutdown_after_fork)


# concurrent.futures is imported before this registration and installs its
# _python_exit callback first. threading runs callbacks in reverse order, so
# schedulers stop before ThreadPoolExecutor disables submissions. Full cluster
# shutdown remains an ordinary atexit callback so application threads finish
# before their connections close.
if _register_threading_atexit is not None:
    try:
        _register_threading_atexit(_shutdown_cluster_schedulers)
    except RuntimeError:
        # Keep imports from failing when concurrent.futures was initialized before
        # threading shutdown started. No scheduler cleanup callback can run now,
        # so reject clusters through the same path as completed cleanup.
        with _clusters_for_shutdown_lock:
            _cluster_scheduler_shutdown_started = True
        log.warning("Could not register Cluster scheduler shutdown during interpreter shutdown")
else:
    # Unknown runtimes may not expose CPython's pre-thread-shutdown hook. Keep
    # the driver importable there, but make the loss of early cleanup visible.
    log.warning("Cluster schedulers cannot be stopped before executor teardown: "
                "threading._register_atexit is unavailable")
atexit.register(_shutdown_clusters)


def default_lbp_factory():
    if murmur3 is not None:
        return TokenAwarePolicy(DCAwareRoundRobinPolicy())
    return DCAwareRoundRobinPolicy()


class ContinuousPagingOptions(object):

    class PagingUnit(object):
        BYTES = 1
        ROWS = 2

    page_unit = None
    """
    Value of PagingUnit. Default is PagingUnit.ROWS.

    Units refer to the :attr:`~.Statement.fetch_size` or :attr:`~.Session.default_fetch_size`.
    """

    max_pages = None
    """
    Max number of pages to send
    """

    max_pages_per_second = None
    """
    Max rate at which to send pages
    """

    max_queue_size = None
    """
    The maximum queue size for caching pages, only honored for protocol version DSE_V2 and higher,
    by default it is 4 and it must be at least 2.
    """

    def __init__(self, page_unit=PagingUnit.ROWS, max_pages=0, max_pages_per_second=0, max_queue_size=4):
        self.page_unit = page_unit
        self.max_pages = max_pages
        self.max_pages_per_second = max_pages_per_second
        if max_queue_size < 2:
            raise ValueError('ContinuousPagingOptions.max_queue_size must be 2 or greater')
        self.max_queue_size = max_queue_size

    def page_unit_bytes(self):
        return self.page_unit == ContinuousPagingOptions.PagingUnit.BYTES


def _addrinfo_or_none(contact_point, port):
    """
    A helper function that wraps socket.getaddrinfo and returns None
    when it fails to, e.g. resolve one of the hostnames. Used to address
    PYTHON-895.
    """
    try:
        return socket.getaddrinfo(contact_point, port,
                                  socket.AF_UNSPEC, socket.SOCK_STREAM)
    except socket.gaierror:
        log.debug('Could not resolve hostname "{}" '
                  'with port {}'.format(contact_point, port))
        return None


def _execution_profile_to_string(name):
    default_profiles = {
        EXEC_PROFILE_DEFAULT: 'EXEC_PROFILE_DEFAULT',
    }

    if name in default_profiles:
        return default_profiles[name]

    return '"%s"' % (name,)


class ExecutionProfile(object):
    load_balancing_policy = None
    """
    An instance of :class:`.policies.LoadBalancingPolicy` or one of its subclasses.

    Used in determining host distance for establishing connections, and routing requests.

    Defaults to ``TokenAwarePolicy(DCAwareRoundRobinPolicy())`` if not specified
    """

    retry_policy = None
    """
    An instance of :class:`.policies.RetryPolicy` instance used when :class:`.Statement` objects do not have a
    :attr:`~.Statement.retry_policy` explicitly set.

    Defaults to :class:`.RetryPolicy` if not specified
    """

    consistency_level = ConsistencyLevel.LOCAL_QUORUM
    """
    :class:`.ConsistencyLevel` used when not specified on a :class:`.Statement`.
    """

    serial_consistency_level = ConsistencyLevel.LOCAL_SERIAL
    """
    Serial :class:`.ConsistencyLevel` used when not specified on a :class:`.Statement` (for LWT conditional statements).
    Defaults to :attr:`.ConsistencyLevel.LOCAL_SERIAL`. Set to :const:`None` to
    omit the serial consistency field and use the server's ``SERIAL`` default.
    """

    request_timeout = 10.0
    """
    Request timeout used when not overridden in :meth:`.Session.execute`
    """

    row_factory = staticmethod(named_tuple_factory)
    """
    A callable to format results, accepting ``(colnames, rows)`` where ``colnames`` is a list of column names, and
    ``rows`` is a list of tuples, with each tuple representing a row of parsed values.

    Some example implementations:

    - :func:`cassandra.query.tuple_factory` - return a result row as a tuple
    - :func:`cassandra.query.named_tuple_factory` - return a result row as a named tuple
    - :func:`cassandra.query.dict_factory` - return a result row as a dict
    - :func:`cassandra.query.ordered_dict_factory` - return a result row as an OrderedDict
    """

    speculative_execution_policy = None
    """
    An instance of :class:`.policies.SpeculativeExecutionPolicy`

    Defaults to :class:`.NoSpeculativeExecutionPolicy` if not specified
    """

    continuous_paging_options = None
    """
    *Note:* This feature is implemented to facilitate server integration testing. It is not intended for general use in the Python driver.
    See :attr:`.Statement.fetch_size` or :attr:`Session.default_fetch_size` for configuring normal paging.

    When set, requests will use DSE's continuous paging, which streams multiple pages without
    intermediate requests.

    This has the potential to materialize all results in memory at once if the consumer cannot keep up. Use options
    to constrain page size and rate.

    This is only available for DSE clusters.
    """

    # indicates if lbp was set explicitly or uses default values
    _load_balancing_policy_explicit = False
    _consistency_level_explicit = False

    def __init__(self, load_balancing_policy=_NOT_SET, retry_policy=None,
                 consistency_level=_NOT_SET, serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL,
                 request_timeout=10.0, row_factory=named_tuple_factory, speculative_execution_policy=None,
                 continuous_paging_options=None):

        if load_balancing_policy is _NOT_SET:
            self._load_balancing_policy_explicit = False
            self.load_balancing_policy = default_lbp_factory()
        else:
            self._load_balancing_policy_explicit = True
            self.load_balancing_policy = load_balancing_policy

        if consistency_level is _NOT_SET:
            self._consistency_level_explicit = False
            self.consistency_level = ConsistencyLevel.LOCAL_QUORUM
        else:
            self._consistency_level_explicit = True
            self.consistency_level = consistency_level

        self.retry_policy = retry_policy or RetryPolicy()

        if (serial_consistency_level is not None and
                not ConsistencyLevel.is_serial(serial_consistency_level)):
            raise ValueError("serial_consistency_level must be either "
                             "ConsistencyLevel.SERIAL "
                             "or ConsistencyLevel.LOCAL_SERIAL.")
        self.serial_consistency_level = serial_consistency_level

        self.request_timeout = request_timeout
        self.row_factory = row_factory
        self.speculative_execution_policy = speculative_execution_policy or NoSpeculativeExecutionPolicy()
        self.continuous_paging_options = continuous_paging_options


class ProfileManager(object):

    def __init__(self, pools_allowed: bool=True):
        self.profiles = dict()
        self.pools_allowed = pools_allowed

    def _profiles_without_explicit_lbps(self):
        names = (profile_name for
                 profile_name, profile in self.profiles.items()
                 if not profile._load_balancing_policy_explicit)
        return tuple(
            'EXEC_PROFILE_DEFAULT' if n is EXEC_PROFILE_DEFAULT else n
            for n in names
        )

    def distance(self, host):
        if not self.pools_allowed:
            return HostDistance.IGNORED
        distances = set(p.load_balancing_policy.distance(host) for p in self.profiles.values())
        return HostDistance.LOCAL_RACK if HostDistance.LOCAL_RACK in distances else \
            HostDistance.LOCAL if HostDistance.LOCAL in distances else \
            HostDistance.REMOTE if HostDistance.REMOTE in distances else \
            HostDistance.IGNORED

    def populate(self, cluster, hosts):
        for p in self.profiles.values():
            p.load_balancing_policy.populate(cluster, hosts)

    def check_supported(self):
        for p in self.profiles.values():
            p.load_balancing_policy.check_supported()

    def on_up(self, host):
        if not self.pools_allowed:
            return
        for p in self.profiles.values():
            if host._is_removed:
                return
            p.load_balancing_policy.on_up(host)

    def on_down(self, host):
        if not self.pools_allowed:
            return
        for p in self.profiles.values():
            try:
                p.load_balancing_policy.on_down(host)
            except Exception:
                log.exception("Error in load balancing policy down handler for host %s", host)
            if host._is_removed:
                return

    def on_add(self, host):
        for p in self.profiles.values():
            if host._is_removed:
                return
            p.load_balancing_policy.on_add(host)

    def on_remove(self, host):
        for p in self.profiles.values():
            try:
                p.load_balancing_policy.on_remove(host)
            except Exception:
                log.exception("Error in load balancing policy remove handler for host %s", host)

    @property
    def default(self):
        """
        internal-only; no checks are done because this entry is populated on cluster init
        """
        return self.profiles[EXEC_PROFILE_DEFAULT]


EXEC_PROFILE_DEFAULT = object()
"""
Key for the ``Cluster`` default execution profile, used when no other profile is selected in
``Session.execute(execution_profile)``.

Use this as the key in ``Cluster(execution_profiles)`` to override the default profile.
"""


class ShardAwareOptions:
    disable = None
    disable_shardaware_port = False

    def __init__(self, opts=None, disable=None, disable_shardaware_port=None):
        self.disable = disable
        self.disable_shardaware_port = disable_shardaware_port
        if opts:
            if isinstance(opts, ShardAwareOptions):
                self.__dict__.update(opts.__dict__)
            elif isinstance(opts, dict):
                self.__dict__.update(opts)


class _ConfigMode(object):
    UNCOMMITTED = 0
    LEGACY = 1
    PROFILES = 2


class ControlConnectionQueryFallback(enum.Enum):
    """
    Controls how application queries use the control connection when node pools
    are unavailable.

    ``Disabled`` requires a usable node pool for application queries. If the
    driver cannot establish one during session startup, it raises
    :class:`NoHostAvailable`.

    ``Fallback`` still attempts to create node pools, but allows application
    queries to fall back to the control connection when no usable node pool is
    available. Session startup is allowed to proceed even if the initial pool
    attempts all fail.

    ``SkipPoolCreation`` disables node-pool creation for the session and uses
    the control-connection fallback path for application queries.

    The first session using fallback binds the shared control connection to its
    keyspace, including :const:`None`. Other sessions may use fallback only
    while their keyspace matches that binding; a different keyspace is
    rejected. The binding is released once every session holding it has been
    shut down or garbage collected and its fallback requests have drained,
    after which a later session may take it over. A session without a keyspace
    cannot use the prior connection state for ordinary queries when another
    keyspace was selected: CQL offers no way back to "no keyspace". An explicit
    ``USE`` from an already-created sole fallback Session may select a new
    keyspace instead.

    An explicit ``USE`` statement, including :meth:`.Session.set_keyspace`,
    may change the binding when its Session is the only one using fallback.
    A second Session cannot use the shared connection during the change.
    Queries already in flight from the changing Session may observe either
    keyspace; wait for them before changing keyspaces if ordering matters.

    The fallback path is not used for requests targeted to an explicit host.
    """

    Disabled = "Disabled"
    Fallback = "Fallback"
    SkipPoolCreation = "SkipPoolCreation"


class Cluster(object):
    """
    The main class to use when interacting with a Cassandra cluster.
    Typically, one instance of this class will be created for each
    separate Cassandra cluster that your application interacts with.

    Example usage::

        >>> from cassandra.cluster import Cluster
        >>> cluster = Cluster(['192.168.1.1', '192.168.1.2'])
        >>> session = cluster.connect()
        >>> session.execute("CREATE KEYSPACE ...")
        >>> ...
        >>> cluster.shutdown()

    ``Cluster`` and ``Session`` also provide context management functions
    which implicitly handle shutdown when leaving scope.
    """

    contact_points = ['127.0.0.1']
    """
    The list of contact points to try connecting for cluster discovery. A
    contact point can be a string (ip or hostname), a tuple (ip/hostname, port) or a
    :class:`.connection.EndPoint` instance.

    Defaults to loopback interface.

    Note: When using :class:`.DCAwareRoundRobinPolicy` with no explicit
    local_dc set (as is the default), the DC is chosen from an arbitrary
    host in contact_points. In this case, contact_points should contain
    only nodes from a single, local DC.

    Note: In the next major version, if you specify contact points, you will
    also be required to also explicitly specify a load-balancing policy. This
    change will help prevent cases where users had hard-to-debug issues
    surrounding unintuitive default load-balancing policy behavior.
    """
    # tracks if contact_points was set explicitly or with default values
    _contact_points_explicit = None

    port = 9042
    """
    The server-side port to open connections to. Defaults to 9042.
    """

    cql_version = None
    """
    If a specific version of CQL should be used, this may be set to that
    string version.  Otherwise, the highest CQL version supported by the
    server will be automatically used.
    """

    protocol_version = ProtocolVersion.V5
    """
    The maximum version of the native protocol to use.

    See :class:`.ProtocolVersion` for more information about versions.

    If not set in the constructor, the driver will automatically downgrade
    version based on a negotiation with the server, but it is most efficient
    to set this to the maximum supported by your version of ScyllaDB.
    Setting this will also prevent conflicting versions negotiated if your
    cluster is upgraded.

    """

    allow_beta_protocol_version = False

    no_compact = False

    """
    Setting true injects a flag in all messages that makes the server accept and use "beta" protocol version.
    Used for testing new protocol features incrementally before the new version is complete.
    """

    compression: Union[bool, str, None] = True
    """
    Controls compression for communications between the driver and Cassandra.
    If left as the default of :const:`True`, either lz4 or snappy compression
    may be used, depending on what is supported by both the driver
    and Cassandra.  If both are fully supported, lz4 will be preferred.
    lz4 is chosen this way only when the ``lz4`` package is installed; the
    built-in Cython LZ4 codec alone is used only when 'lz4' is requested.

    You may also set this to 'snappy' or 'lz4' to request that specific
    compression type.

    Setting this to :const:`False` or :const:`None` disables compression.
    """

    _application_info: Optional[ApplicationInfoBase] = None

    @property
    def application_info(self) -> Optional[ApplicationInfoBase]:
        """
        An instance of any subclass of :class:`.application_info.ApplicationInfoBase`.

        Defaults to None

        When set makes driver sends information about application that uses driver in startup frame
        """
        return self._application_info

    _auth_provider = None
    _auth_provider_callable = None

    @property
    def auth_provider(self):
        """
        When :attr:`~.Cluster.protocol_version` is 2 or higher, this should
        be an instance of a subclass of :class:`~cassandra.auth.AuthProvider`,
        such as :class:`~.PlainTextAuthProvider`.


        When not using authentication, this should be left as :const:`None`.
        """
        return self._auth_provider

    @auth_provider.setter  # noqa
    def auth_provider(self, value):
        if not value:
            self._auth_provider = value
            return

        try:
            self._auth_provider_callable = value.new_authenticator
        except AttributeError:
            if self.protocol_version > 1:
                raise TypeError("auth_provider must implement the cassandra.auth.AuthProvider "
                                "interface when protocol_version >= 2")
            elif not callable(value):
                raise TypeError("auth_provider must be callable when protocol_version == 1")
            self._auth_provider_callable = value

        self._auth_provider = value

    _load_balancing_policy = None
    @property
    def load_balancing_policy(self):
        """
        An instance of :class:`.policies.LoadBalancingPolicy` or
        one of its subclasses.

        .. versionchanged:: 2.6.0

        Defaults to :class:`~.TokenAwarePolicy` (:class:`~.DCAwareRoundRobinPolicy`).
        when using CPython (where the murmur3 extension is available). :class:`~.DCAwareRoundRobinPolicy`
        otherwise. Default local DC will be chosen from contact points.

        **Please see** :class:`~.DCAwareRoundRobinPolicy` **for a discussion on default behavior with respect to
        DC locality and remote nodes.**
        """
        return self._load_balancing_policy

    @load_balancing_policy.setter
    def load_balancing_policy(self, lbp):
        if self._config_mode == _ConfigMode.PROFILES:
            raise ValueError("Cannot set Cluster.load_balancing_policy while using Configuration Profiles. Set this in a profile instead.")
        self._load_balancing_policy = lbp
        self._config_mode = _ConfigMode.LEGACY

    @property
    def _default_load_balancing_policy(self):
        return self.profile_manager.default.load_balancing_policy

    reconnection_policy = ExponentialReconnectionPolicy(1.0, 600.0)
    """
    An instance of :class:`.policies.ReconnectionPolicy`. Defaults to an instance
    of :class:`.ExponentialReconnectionPolicy` with a base delay of one second and
    a max delay of ten minutes.
    """

    _default_retry_policy = RetryPolicy()
    @property
    def default_retry_policy(self):
        """
        A default :class:`.policies.RetryPolicy` instance to use for all
        :class:`.Statement` objects which do not have a :attr:`~.Statement.retry_policy`
        explicitly set.
        """
        return self._default_retry_policy

    @default_retry_policy.setter
    def default_retry_policy(self, policy):
        if self._config_mode == _ConfigMode.PROFILES:
            raise ValueError("Cannot set Cluster.default_retry_policy while using Configuration Profiles. Set this in a profile instead.")
        self._default_retry_policy = policy
        self._config_mode = _ConfigMode.LEGACY

    conviction_policy_factory = SimpleConvictionPolicy
    """
    A factory function which creates instances of
    :class:`.policies.ConvictionPolicy`.  Defaults to
    :class:`.policies.SimpleConvictionPolicy`.
    """

    address_translator = IdentityTranslator()
    """
    :class:`.policies.AddressTranslator` instance to be used in translating server node addresses
    to driver connection addresses.
    """

    connect_to_remote_hosts = True
    """
    If left as :const:`True`, hosts that are considered :attr:`~.HostDistance.REMOTE`
    by the :attr:`~.Cluster.load_balancing_policy` will have a connection
    opened to them.  Otherwise, they will not have a connection opened to them.

    Note that the default load balancing policy ignores remote hosts by default.

    .. versionadded:: 2.1.0
    """

    metrics_enabled = False
    """
    Whether or not metric collection is enabled.  If enabled, :attr:`.metrics`
    will be an instance of :class:`~cassandra.metrics.Metrics`.
    """

    metrics = None
    """
    An instance of :class:`cassandra.metrics.Metrics` if :attr:`.metrics_enabled` is
    :const:`True`, else :const:`None`.
    """

    ssl_options = None
    """
    Using ssl_options without ssl_context is deprecated and will be removed in the
    next major release.

    An optional dict which will be used as kwargs for ``ssl.SSLContext.wrap_socket``
    when new sockets are created. This should be used when client encryption is enabled
    in Cassandra.

    The following documentation only applies when ssl_options is used without ssl_context.

    By default, a ``ca_certs`` value should be supplied (the value should be
    a string pointing to the location of the CA certs file), and you probably
    want to specify ``ssl_version`` as ``ssl.PROTOCOL_TLS`` to match
    Cassandra's default protocol.

    .. versionchanged:: 3.3.0

    In addition to ``wrap_socket`` kwargs, clients may also specify ``'check_hostname': True`` to verify the cert hostname
    as outlined in RFC 2818 and RFC 6125. Note that this requires the certificate to be transferred, so
    should almost always require the option ``'cert_reqs': ssl.CERT_REQUIRED``. Note also that this functionality was not built into
    Python standard library until (2.7.9, 3.2). To enable this mechanism in earlier versions, patch ``ssl.match_hostname``
    with a custom or `back-ported function <https://pypi.org/project/backports.ssl_match_hostname/>`_.

    .. versionchanged:: 3.29.0

    ``ssl.match_hostname`` has been deprecated since Python 3.7 (and removed in Python 3.12).  This functionality is now implemented
    via ``ssl.SSLContext.check_hostname``.  All options specified above (including ``check_hostname``) should continue to behave in a
    way that is consistent with prior implementations.
    """

    ssl_context = None
    """
    An optional ``ssl.SSLContext`` instance which will be used when new sockets are created.
    This should be used when client encryption is enabled in Cassandra.

    ``wrap_socket`` options can be set using :attr:`~Cluster.ssl_options`. ssl_options will
    be used as kwargs for ``ssl.SSLContext.wrap_socket``.

    .. versionadded:: 3.17.0
    """

    # ssl_session_cache is a property, defined with the rest of the TLS
    # session resumption code below.
    sockopts = None
    """
    An optional list of tuples which will be used as arguments to
    ``socket.setsockopt()`` for all created sockets.

    Note: some drivers find setting TCPNODELAY beneficial in the context of
    their execution model. It was not found generally beneficial for this driver.
    To try with your own workload, set ``sockopts = [(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)]``
    """

    max_schema_agreement_wait = 10
    """
    The maximum duration (in seconds) that the driver will wait for schema
    agreement across the cluster. Defaults to ten seconds.
    If set <= 0, the driver will bypass schema agreement waits altogether.
    """

    metadata = None
    """
    An instance of :class:`cassandra.metadata.Metadata`.
    """

    connection_class = DefaultConnection
    """
    This determines what event loop system will be used for managing
    I/O with Cassandra.  These are the current options:

    * :class:`cassandra.io.asyncorereactor.AsyncoreConnection`
    * :class:`cassandra.io.libevreactor.LibevConnection`
    * EXPERIMENTAL: :class:`cassandra.io.asyncioreactor.AsyncioConnection`

    By default, ``AsyncoreConnection`` will be used, which uses
    the ``asyncore`` module in the Python standard library.

    If ``libev`` is installed, ``LibevConnection`` will be used instead.

    ``AsyncioConnection``, which uses the ``asyncio`` module in the Python
    standard library, is also available, but currently experimental. Note that
    it requires ``asyncio`` features that were only introduced in the 3.4 line
    in 3.4.6, and in the 3.5 line in 3.5.1.
    """

    control_connection_timeout = 2.0
    """
    A timeout, in seconds, for queries made by the control connection, such
    as querying the current schema and information about nodes in the cluster.
    If set to :const:`None`, there will be no timeout for these queries.
    """

    allow_control_connection_query_fallback: ControlConnectionQueryFallback = ControlConnectionQueryFallback.Disabled
    """
    Controls whether application queries may fall back to the control connection.

    ``Disabled`` keeps the old behavior.
    ``Fallback`` enables control-connection fallback when no usable node pools exist.
    ``SkipPoolCreation`` skips node-pool creation and uses the control connection fallback path.
    The first fallback session binds the shared control connection to its keyspace;
    later fallback sessions must use the same keyspace.
    This fallback is still not used for requests targeted to an explicit host.
    """

    idle_heartbeat_interval = 30
    """
    Interval, in seconds, on which to heartbeat idle connections. This helps
    keep connections open through network devices that expire idle connections.
    It also helps discover bad connections early in low-traffic scenarios.
    Setting to zero disables heartbeats.
    """

    idle_heartbeat_timeout = 30
    """
    Timeout, in seconds, on which the heartbeat wait for idle connection responses.
    Lowering this value can help to discover bad connections earlier.
    """

    schema_event_refresh_window = 2
    """
    Window, in seconds, within which a schema component will be refreshed after
    receiving a schema_change event.

    The driver delays a random amount of time in the range [0.0, window)
    before executing the refresh. This serves two purposes:

    1.) Spread the refresh for deployments with large fanout from C* to client tier,
    preventing a 'thundering herd' problem with many clients refreshing simultaneously.

    2.) Remove redundant refreshes. Redundant events arriving within the delay period
    are discarded, and only one refresh is executed.

    Setting this to zero will execute refreshes immediately.

    Setting this negative will disable schema refreshes in response to push events
    (refreshes will still occur in response to schema change responses to DDL statements
    executed by Sessions of this Cluster).
    """

    topology_event_refresh_window = 10
    """
    Window, in seconds, within which the node and token list will be refreshed after
    receiving a topology_change event.

    Setting this to zero will execute refreshes immediately.

    Setting this negative will disable node refreshes in response to push events.

    See :attr:`.schema_event_refresh_window` for discussion of rationale
    """

    status_event_refresh_window = 2
    """
    Window, in seconds, within which the driver will start the reconnect after
    receiving a status_change event.

    Setting this to zero will connect immediately.

    This is primarily used to avoid 'thundering herd' in deployments with large fanout from cluster to clients.
    When nodes come up, clients attempt to reprepare prepared statements (depending on :attr:`.reprepare_on_up`), and
    establish connection pools. This can cause a rush of connections and queries if not mitigated with this factor.
    """

    prepare_on_all_hosts = True
    """
    Specifies whether statements should be prepared on all hosts, or just one.

    This can reasonably be disabled on long-running applications with numerous clients preparing statements on startup,
    where a randomized initial condition of the load balancing policy can be expected to distribute prepares from
    different clients across the cluster.
    """

    reprepare_on_up = True
    """
    Specifies whether all known prepared statements should be prepared on a node when it comes up.

    May be used to avoid overwhelming a node on return, or if it is supposed that the node was only marked down due to
    network. If statements are not reprepared, they are prepared on the first execution, causing
    an extra roundtrip for one or more client requests.
    """

    connect_timeout = 5
    """
    Timeout, in seconds, for creating new connections.

    This timeout covers the entire connection negotiation, including TCP
    establishment, options passing, and authentication.
    """

    timestamp_generator = None
    """
    An object, shared between all sessions created by this cluster instance,
    that generates timestamps when client-side timestamp generation is enabled.
    By default, each :class:`Cluster` uses a new
    :class:`~.MonotonicTimestampGenerator`.

    Applications can set this value for custom timestamp behavior. See the
    documentation for :meth:`Session.timestamp_generator`.
    """

    driver_config_reporting_enabled = True
    """
    A boolean indicating whether the driver describes its effective
    configuration to the cluster while setting up the control connection, so
    that operators can inspect the settings of a client while investigating an
    incident. The description is sent as the ``DRIVER_CONFIG`` startup option
    and ScyllaDB exposes it in the ``client_options`` column of its clients
    table.

    :attr:`~.Cluster.session_id`, which every connection reports, is not
    affected by this setting.

    Read when a connection is opened, so changing it takes effect on the
    connections established afterwards and leaves the open ones alone.

    Defaults to :const:`True`.
    """

    _session_id = None

    @property
    def session_id(self):
        """
        A :class:`uuid.UUID` identifying this ``Cluster``, generated when it is
        created and never changing afterwards.

        Every connection this ``Cluster`` opens -- the control connection as
        well as the pools of each of its :class:`~.Session` objects -- reports
        it to the cluster as the ``SESSION_ID`` startup option, where ScyllaDB
        exposes it in the ``client_options`` column of its clients table.
        Logging it, or attaching it to a support bundle, is what allows
        client-side observations to be matched against those rows instead of
        correlating them by address and port.

        The option is named after the convention shared with the other ScyllaDB
        drivers, where a "session" is what this driver calls a ``Cluster``. It is
        unrelated to :attr:`.Session.session_id`, which identifies a ``Session``
        within the client and is never reported to the cluster.
        """
        return self._session_id

    cloud = None
    """
    A dict of the cloud configuration. Example::

        {
            # path to the secure connect bundle
            'secure_connect_bundle': '/path/to/secure-connect-dbname.zip',

            # optional config options
            'use_default_tempdir': True  # use the system temp dir for the zip extraction
        }

    The zip file will be temporarily extracted in the same directory to
    load the configuration and certificates.
    """

    shard_aware_options = None
    """
    Can be set with :class:`ShardAwareOptions` or with a dict, to disable the automatic shardaware,
    or to disable the shardaware port (advanced shardaware)
    """

    column_encryption_policy = None
    """
    An instance of :class:`cassandra.policies.ColumnEncryptionPolicy` specifying encryption materials to be
    used for columns in this cluster.
    """

    metadata_request_timeout: Optional[float] = None
    """
    Specifies a server-side timeout (in seconds) for all internal driver queries,
    such as schema metadata lookups and cluster topology requests.

    The timeout is enforced by appending `USING TIMEOUT <timeout>` to queries
    executed by the driver.

    - A value of `0` disables explicit timeout enforcement. In this case,
      the driver does not add `USING TIMEOUT`, and the timeout is determined
      by the server's defaults.
    - Only supported when connected to Scylla clusters.
    - If not explicitly set, defaults to the value of `control_connection_timeout`.
    """

    @property
    def schema_metadata_enabled(self):
        """
        Flag indicating whether internal schema metadata is updated.

        When disabled, the driver does not populate Cluster.metadata.keyspaces on connect, or on schema change events. This
        can be used to speed initial connection, and reduce load on client and server during operation. Turning this off
        gives away token aware request routing, and programmatic inspection of the metadata model.
        """
        return self.control_connection._schema_meta_enabled

    @schema_metadata_enabled.setter
    def schema_metadata_enabled(self, enabled):
        self.control_connection._schema_meta_enabled = bool(enabled)

    @property
    def schema_metadata_page_size(self):
        """
        Number controling page size when schema metadata is fetched.
        """
        return self.control_connection._schema_meta_page_size

    @schema_metadata_page_size.setter
    def schema_metadata_page_size(self, size):
        self.control_connection._schema_meta_page_size = size

    @property
    def token_metadata_enabled(self):
        """
        Flag indicating whether internal token metadata is updated.

        When disabled, the driver does not query node token information on connect, or on topology change events. This
        can be used to speed initial connection, and reduce load on client and server during operation. It is most useful
        in large clusters using vnodes, where the token map can be expensive to compute. Turning this off
        gives away token aware request routing, and programmatic inspection of the token ring.
        """
        return self.control_connection._token_meta_enabled

    @token_metadata_enabled.setter
    def token_metadata_enabled(self, enabled):
        self.control_connection._token_meta_enabled = bool(enabled)

    endpoint_factory = None
    """
    An :class:`~.connection.EndPointFactory` instance to use internally when creating
    a socket connection to a node. You can ignore this unless you need a special
    connection mechanism.
    """

    profile_manager = None
    _config_mode = _ConfigMode.UNCOMMITTED

    sessions = None
    control_connection = None
    scheduler = None
    executor = None
    is_shutdown = False
    _is_setup = False
    _prepared_statements = None
    _prepared_statement_lock = None
    _idle_heartbeat = None
    _ssl_session_cache = _NOT_SET
    _ssl_session_cache_created = None
    # Held only while the cache above is constructed, and nothing else is held
    # underneath it: making one is not something that can take part in an
    # ordering with the pool locks, which self._lock would.
    _ssl_session_cache_lock = None
    _protocol_version_explicit = False
    _discount_down_events = True

    _user_types = None
    """
    A map of {keyspace: {type_name: UserType}}
    """

    _listeners = None
    _listener_lock = None

    def __init__(self,
                 contact_points=_NOT_SET,
                 port=9042,
                 compression: Union[bool, str, None] = True,
                 auth_provider=None,
                 load_balancing_policy=None,
                 reconnection_policy=None,
                 default_retry_policy=None,
                 conviction_policy_factory=None,
                 metrics_enabled=False,
                 connection_class=None,
                 ssl_options=None,
                 sockopts=None,
                 cql_version=None,
                 protocol_version=_NOT_SET,
                 executor_threads=2,
                 max_schema_agreement_wait=10,
                 control_connection_timeout=2.0,
                 idle_heartbeat_interval=30,
                 schema_event_refresh_window=2,
                 topology_event_refresh_window=10,
                 connect_timeout=5,
                 schema_metadata_enabled=True,
                 token_metadata_enabled=True,
                 schema_metadata_page_size=1000,
                 address_translator=None,
                 status_event_refresh_window=2,
                 prepare_on_all_hosts=True,
                 reprepare_on_up=True,
                 execution_profiles=None,
                 allow_beta_protocol_version=False,
                 timestamp_generator=None,
                 idle_heartbeat_timeout=30,
                 no_compact=False,
                 ssl_context=None,
                 endpoint_factory=None,
                 cloud=None,
                 scylla_cloud=None,
                 shard_aware_options=None,
                 metadata_request_timeout: Optional[float] = None,
                 column_encryption_policy=None,
                 application_info:Optional[ApplicationInfoBase]=None,
                 client_routes_config:Optional[ClientRoutesConfig]=None,
                 allow_control_connection_query_fallback:Optional[ControlConnectionQueryFallback]=ControlConnectionQueryFallback.Disabled,
                 driver_config_reporting_enabled=True,
                 ssl_session_cache=_NOT_SET
                 ):
        """
        ``executor_threads`` defines the number of threads in a pool for handling asynchronous tasks such as
        establishing connection pools or refreshing metadata.

        Any of the mutable Cluster attributes may be set as keyword arguments to the constructor.
        """

        # Handle port passed as string
        if isinstance(port, str):
            if not port.isdigit():
                raise ValueError("Only numeric values are supported for port (%s)" % port)
            port = int(port)

        if port < 1 or port > 65535:
            raise ValueError("Invalid port number (%s) (1-65535)" % port)

        if not isinstance(allow_control_connection_query_fallback, ControlConnectionQueryFallback):
            raise TypeError(
                "allow_control_connection_query_fallback must be a ControlConnectionQueryFallback value")

        if connection_class is not None:
            self.connection_class = connection_class

        if scylla_cloud is not None:
            raise NotImplementedError("scylla_cloud was removed and not supported anymore")

        if cloud is not None:
            self.cloud = cloud
            if contact_points is not _NOT_SET or endpoint_factory or ssl_context or ssl_options:
                raise ValueError("contact_points, endpoint_factory, ssl_context, and ssl_options "
                                 "cannot be specified with a cloud configuration")

            cloud_config = dscloud.get_cloud_config(cloud)

            ssl_context = cloud_config.ssl_context
            ssl_options = {'check_hostname': True}
            if (auth_provider is None and cloud_config.username
                    and cloud_config.password):
                auth_provider = PlainTextAuthProvider(cloud_config.username, cloud_config.password)

            endpoint_factory = SniEndPointFactory(cloud_config.sni_host, cloud_config.sni_port)
            contact_points = [
                endpoint_factory.create_from_sni(host_id)
                for host_id in cloud_config.host_ids
            ]

        if contact_points is not None:
            if contact_points is _NOT_SET:
                self._contact_points_explicit = False
                contact_points = ['127.0.0.1']
            else:
                self._contact_points_explicit = True

            if isinstance(contact_points, str):
                raise TypeError("contact_points should not be a string, it should be a sequence (e.g. list) of strings")

            if None in contact_points:
                raise ValueError("contact_points should not contain None (it can resolve to localhost)")
            self.contact_points = contact_points

        self.port = port

        if column_encryption_policy is not None:
            self.column_encryption_policy = column_encryption_policy

        if client_routes_config is not None and endpoint_factory is not None:
            raise ValueError("client_routes_config and endpoint_factory are mutually exclusive")

        self._client_routes_handler = None
        if client_routes_config is not None:
            if not isinstance(client_routes_config, ClientRoutesConfig):
                raise TypeError("client_routes_config must be a ClientRoutesConfig instance")

            # SSL hostname verification is incompatible with client routes:
            # connections go through NLB proxies whose addresses won't match
            # server certificates.
            _check_hostname_enabled = False
            if ssl_context is not None and ssl_context.check_hostname:
                _check_hostname_enabled = True
            if ssl_options is not None and ssl_options.get('check_hostname', False):
                _check_hostname_enabled = True
            if _check_hostname_enabled:
                raise ValueError(
                    "SSL hostname verification (check_hostname=True) is currently incompatible "
                    "with client_routes_config. When using client routes, connections "
                    "go through NLB proxies whose addresses won't match server "
                    "certificates. Disable hostname verification in the SSL "
                    "context or ssl_options, while retaining CA verification. "
                    "See the Client Routes TLS guide: "
                    "https://python-driver.docs.scylladb.com/master/"
                    "connectivity/client-routes.html#tls"
                )

            ssl_enabled = ssl_context is not None or ssl_options is not None
            self._client_routes_handler = _ClientRoutesHandler(client_routes_config, ssl_enabled=ssl_enabled)

            if contact_points is _NOT_SET or not self._contact_points_explicit:
                seed_addrs = [dep.connection_addr_override for dep in client_routes_config.proxies
                             if dep.connection_addr_override]
                if seed_addrs:
                    self.contact_points = seed_addrs
                    self._contact_points_explicit = True
                    log.info("[client routes] Using %d deployment connection addresses as contact points",
                            len(seed_addrs))

        if self._client_routes_handler is not None:
            endpoint_factory = ClientRoutesEndPointFactory(self._client_routes_handler, self.port)
        self.endpoint_factory = endpoint_factory or DefaultEndPointFactory(port=self.port)
        self.endpoint_factory.configure(self)

        self._resolve_hostnames()

        if isinstance(compression, bool) or compression is None:
            compression = bool(compression)
            if compression and not locally_supported_compressions:
                log.error(
                    "Compression is enabled, but no compression libraries are available. "
                    "Disabling compression, consider installing one of the Python packages: lz4 and/or python-snappy."
                )
                compression = False
        elif isinstance(compression, str):
            if not locally_supported_compressions.get(compression):
                raise ValueError(
                    "Compression '%s' was requested, but it is not available. "
                    "Consider installing the corresponding Python package." % compression
                )
        else:
            raise TypeError(
                "The 'compression' option must be either a string (e.g., 'lz4' or 'snappy') "
                "or a boolean (True to enable any available compression, False to disable it)."
            )
        self.compression = compression

        if protocol_version is not _NOT_SET:
            self.protocol_version = protocol_version
            self._protocol_version_explicit = True
        self.allow_beta_protocol_version = allow_beta_protocol_version

        self.no_compact = no_compact

        self.auth_provider = auth_provider

        if load_balancing_policy is not None:
            if isinstance(load_balancing_policy, type):
                raise TypeError("load_balancing_policy should not be a class, it should be an instance of that class")
            self.load_balancing_policy = load_balancing_policy
        else:
            self._load_balancing_policy = default_lbp_factory()  # set internal attribute to avoid committing to legacy config mode

        if reconnection_policy is not None:
            if isinstance(reconnection_policy, type):
                raise TypeError("reconnection_policy should not be a class, it should be an instance of that class")
            self.reconnection_policy = reconnection_policy

        if default_retry_policy is not None:
            if isinstance(default_retry_policy, type):
                raise TypeError("default_retry_policy should not be a class, it should be an instance of that class")
            self.default_retry_policy = default_retry_policy

        if conviction_policy_factory is not None:
            if not callable(conviction_policy_factory):
                raise ValueError("conviction_policy_factory must be callable")
            self.conviction_policy_factory = conviction_policy_factory

        if address_translator is not None:
            if isinstance(address_translator, type):
                raise TypeError("address_translator should not be a class, it should be an instance of that class")
            self.address_translator = address_translator

        if application_info is not None:
            if not isinstance(application_info, ApplicationInfoBase):
                raise TypeError(
                    "application_info should be an instance of any ApplicationInfoBase class")
            self._application_info = application_info

        if timestamp_generator is not None:
            if not callable(timestamp_generator):
                raise ValueError("timestamp_generator must be callable")
            self.timestamp_generator = timestamp_generator
        else:
            self.timestamp_generator = MonotonicTimestampGenerator()

        self.profile_manager = ProfileManager(
            pools_allowed=allow_control_connection_query_fallback != ControlConnectionQueryFallback.SkipPoolCreation)
        self.profile_manager.profiles[EXEC_PROFILE_DEFAULT] = ExecutionProfile(
            self.load_balancing_policy,
            self.default_retry_policy,
            request_timeout=Session._default_timeout,
            row_factory=Session._row_factory
        )

        # legacy mode if either of these is not default
        if load_balancing_policy or default_retry_policy:
            if execution_profiles:
                raise ValueError("Clusters constructed with execution_profiles should not specify legacy parameters "
                                 "load_balancing_policy or default_retry_policy. Configure this in a profile instead.")

            self._config_mode = _ConfigMode.LEGACY
            warn("Legacy execution parameters will be removed in 4.0. Consider using "
                 "execution profiles.", DeprecationWarning)

        else:
            profiles = self.profile_manager.profiles
            if execution_profiles:
                profiles.update(execution_profiles)
                self._config_mode = _ConfigMode.PROFILES

        if self._contact_points_explicit and not self.cloud:  # avoid this warning for cloud users.
            if self._config_mode is _ConfigMode.PROFILES:
                default_lbp_profiles = self.profile_manager._profiles_without_explicit_lbps()
                if default_lbp_profiles:
                    log.warning(
                        'Cluster.__init__ called with contact_points '
                        'specified, but load-balancing policies are not '
                        'specified in some ExecutionProfiles. In the next '
                        'major version, this will raise an error; please '
                        'specify a load-balancing policy. '
                        '(contact_points = {cp}, '
                        'EPs without explicit LBPs = {eps})'
                        ''.format(cp=contact_points, eps=default_lbp_profiles))
            else:
                if load_balancing_policy is None:
                    log.warning(
                        'Cluster.__init__ called with contact_points '
                        'specified, but no load_balancing_policy. In the next '
                        'major version, this will raise an error; please '
                        'specify a load-balancing policy. '
                        '(contact_points = {cp}, lbp = {lbp})'
                        ''.format(cp=contact_points, lbp=load_balancing_policy))

        self.metrics_enabled = metrics_enabled

        if ssl_options and not ssl_context:
            warn('Using ssl_options without ssl_context is '
                 'deprecated and will result in an error in '
                 'the next major release. Please use ssl_context '
                 'to prepare for that release.',
                 DeprecationWarning)

        self.ssl_options = ssl_options
        self.ssl_context = ssl_context

        self._ssl_session_cache_lock = Lock()
        self._ssl_session_cache = ssl_session_cache

        # Materialized once: these are applied to every socket the cluster opens
        # and are read again to build the configuration report, so a one-shot
        # iterable would leave whichever consumer ran second with nothing at all.
        # Something that is not a sequence of options at all is kept as it was
        # given, so that it still fails where it always did -- on the socket, at
        # connect time -- rather than turning a constructor that used to build
        # into one that raises.
        try:
            self.sockopts = list(sockopts) if sockopts is not None else None
        except TypeError:
            self.sockopts = sockopts
        self.cql_version = cql_version
        self.max_schema_agreement_wait = max_schema_agreement_wait
        self.control_connection_timeout = control_connection_timeout
        self.allow_control_connection_query_fallback = allow_control_connection_query_fallback
        self.metadata_request_timeout = self.control_connection_timeout if metadata_request_timeout is None else metadata_request_timeout
        self.idle_heartbeat_interval = idle_heartbeat_interval
        self.idle_heartbeat_timeout = idle_heartbeat_timeout
        self.schema_event_refresh_window = schema_event_refresh_window
        self.topology_event_refresh_window = topology_event_refresh_window
        self.status_event_refresh_window = status_event_refresh_window
        self.connect_timeout = connect_timeout
        self.prepare_on_all_hosts = prepare_on_all_hosts
        self.reprepare_on_up = reprepare_on_up
        self.shard_aware_options = ShardAwareOptions(opts=shard_aware_options)

        if (client_routes_config is not None
                and not client_routes_config.advanced_shard_awareness):
            self.shard_aware_options.disable_shardaware_port = True

        self._lifecycle = _lifecycle.LifecycleCoordinator(self)
        self._listeners = set()
        self._listener_lock = Lock()

        # let Session objects be GC'ed (and shutdown) when the user no longer
        # holds a reference.
        self.sessions = WeakSet()
        self.metadata = Metadata()
        self.control_connection = None
        self._prepared_statements = WeakValueDictionary()
        self._prepared_statement_lock = Lock()

        self._user_types = defaultdict(dict)

        self.executor = ThreadPoolExecutor(max_workers=executor_threads)
        self.scheduler = _Scheduler(self.executor)

        self._lock = RLock()

        if self.metrics_enabled:
            from cassandra.metrics import Metrics
            self.metrics = Metrics(weakref.proxy(self))

        # Both are read by _make_connection_kwargs, so they have to be in place
        # before anything can open a connection.
        #
        # The session id is generated unconditionally: every connection reports
        # it, whatever driver_config_reporting_enabled is set to.
        self._session_id = uuid.uuid4()
        self.driver_config_reporting_enabled = driver_config_reporting_enabled
        # Built whatever the flag says, so that the flag is the only thing that
        # decides whether a connection reports: see _make_connection_kwargs. The
        # reporter holds no state, so an unused one costs nothing.
        self._driver_config_reporter = DriverConfigReporter(self)

        self.control_connection = ControlConnection(
            self, self.control_connection_timeout,
            self.schema_event_refresh_window, self.topology_event_refresh_window,
            self.status_event_refresh_window,
            schema_metadata_enabled, token_metadata_enabled,
            schema_meta_page_size=schema_metadata_page_size)

    def _resolve_hostnames(self):
        raw_contact_points = []
        for cp in [cp for cp in self.contact_points if not isinstance(cp, EndPoint)]:
            raw_contact_points.append(cp if isinstance(cp, tuple) else (cp, self.port))

        self.endpoints_resolved = [cp for cp in self.contact_points if isinstance(cp, EndPoint)]
        endpoint_map = {repr(ep): '{ip}:{port}'.format(ip=ep.address, port=ep.port)
                        for ep in self.endpoints_resolved}
        strs_resolved_map = _resolve_contact_points_to_string_map(raw_contact_points)
        self.endpoints_resolved.extend(list(chain(
            *[
                [DefaultEndPoint(ip, port) for ip, port in xs if ip is not None]
                for xs in strs_resolved_map.values() if xs is not None
            ]
        )))

        endpoint_map.update(
            {key: ['{ip}:{port}'.format(ip=ip, port=port) for ip, port in value]
             for key, value in strs_resolved_map.items() if value is not None}
        )

        if self.contact_points and (not self.endpoints_resolved):
            # only want to raise here if the user specified CPs but resolution failed
            raise UnresolvableContactPoints(endpoint_map)

    def register_user_type(self, keyspace, user_type, klass):
        """
        Registers a class to use to represent a particular user-defined type.
        Query parameters for this user-defined type will be assumed to be
        instances of `klass`.  Result sets for this user-defined type will
        be instances of `klass`.  If no class is registered for a user-defined
        type, a namedtuple will be used for result sets, and non-prepared
        statements may not encode parameters for this type correctly.

        `keyspace` is the name of the keyspace that the UDT is defined in.

        `user_type` is the string name of the UDT to register the mapping
        for.

        `klass` should be a class with attributes whose names match the
        fields of the user-defined type.  The constructor must accept kwargs
        for each of the fields in the UDT.

        This method should only be called after the type has been created
        within Cassandra.

        Example::

            cluster = Cluster(protocol_version=3)
            session = cluster.connect()
            session.set_keyspace('mykeyspace')
            session.execute("CREATE TYPE address (street text, zipcode int)")
            session.execute("CREATE TABLE users (id int PRIMARY KEY, location address)")

            # create a class to map to the "address" UDT
            class Address(object):

                def __init__(self, street, zipcode):
                    self.street = street
                    self.zipcode = zipcode

            cluster.register_user_type('mykeyspace', 'address', Address)

            # insert a row using an instance of Address
            session.execute("INSERT INTO users (id, location) VALUES (%s, %s)",
                            (0, Address("123 Main St.", 78723)))

            # results will include Address instances
            results = session.execute("SELECT * FROM users")
            row = results[0]
            print(row.id, row.location.street, row.location.zipcode)

        """
        if self.protocol_version < 3:
            log.warning("User Type serialization is only supported in native protocol version 3+ (%d in use). "
                        "CQL encoding for simple statements will still work, but named tuples will "
                        "be returned when reading type %s.%s.", self.protocol_version, keyspace, user_type)

        self._user_types[keyspace][user_type] = klass
        for session in tuple(self.sessions):
            session.user_type_registered(keyspace, user_type, klass)
        UserType.evict_udt_class(keyspace, user_type)

    def add_execution_profile(self, name, profile, pool_wait_timeout=5):
        """
        Adds an :class:`.ExecutionProfile` to the cluster. This makes it available for use by ``name`` in :meth:`.Session.execute`
        and :meth:`.Session.execute_async`. This method will raise if the profile already exists.

        Normally profiles will be injected at cluster initialization via ``Cluster(execution_profiles)``. This method
        provides a way of adding them dynamically.

        Adding a new profile updates the connection pools according to the specified ``load_balancing_policy``. By default,
        this method will wait up to five seconds for the pool creation to complete, so the profile can be used immediately
        upon return. This behavior can be controlled using ``pool_wait_timeout`` (see
        `concurrent.futures.wait <https://docs.python.org/3/library/concurrent.futures.html#concurrent.futures.wait>`_
        for timeout semantics).
        """
        if not isinstance(profile, ExecutionProfile):
            raise TypeError("profile must be an instance of ExecutionProfile")
        if self._config_mode == _ConfigMode.LEGACY:
            raise ValueError("Cannot add execution profiles when legacy parameters are set explicitly.")
        if name in self.profile_manager.profiles:
            raise ValueError("Profile {} already exists".format(name))
        contact_points_but_no_lbp = (
            self._contact_points_explicit and not
            profile._load_balancing_policy_explicit)
        if contact_points_but_no_lbp:
            log.warning(
                'Tried to add an ExecutionProfile with name {name}. '
                '{self} was explicitly configured with contact_points, but '
                '{ep} was not explicitly configured with a '
                'load_balancing_policy. In the next major version, trying to '
                'add an ExecutionProfile without an explicitly configured LBP '
                'to a cluster with explicitly configured contact_points will '
                'raise an exception; please specify a load-balancing policy '
                'in the ExecutionProfile.'
                ''.format(name=_execution_profile_to_string(name), self=self, ep=profile))

        self.profile_manager.profiles[name] = profile
        profile.load_balancing_policy.populate(self, self.metadata.all_hosts())
        # on_up after populate allows things like DCA LBP to choose default local dc
        for host in filter(lambda h: h.is_up, self.metadata.all_hosts()):
            profile.load_balancing_policy.on_up(host)
        futures = set()
        for session in tuple(self.sessions):
            self._set_default_dbaas_consistency(session)
            futures.update(session.update_created_pools())
        _, not_done = wait_futures(futures, pool_wait_timeout)
        if not_done:
            raise OperationTimedOut("Failed to create all new connection pools in the %ss timeout." % pool_wait_timeout,
                                    timeout=pool_wait_timeout)

    @property
    def ssl_session_cache(self):
        """
        A :class:`~cassandra.ssl_session_cache.SSLSessionCache` shared by every
        connection this cluster opens, letting them resume TLS sessions instead of
        performing a full handshake each time.  This matters most for the group of
        per-shard connections opened to a node at once, and for reconnections.

        One is created on first use when :attr:`~Cluster.ssl_context` is set.
        Nothing is settled before then: this answers against whatever
        :attr:`~Cluster.ssl_context` and :attr:`~Cluster.connection_class` are in
        force when it is read, so configuring TLS at any point still gets a cache,
        and swapping in a connection class that cannot resume turns resumption off
        rather than handing that class a keyword it does not take.

        A cache created here is reachable only through this attribute, so it and
        the sessions in it go when the cluster does.  A cache passed in stays the
        caller's: :meth:`~.Cluster.shutdown` leaves its entries alone, so several
        clusters -- at the same time or one after another -- can share the
        sessions in it.  Its entries hold the ``SSLContext`` they were established
        with, bounded by the cache's
        :attr:`~cassandra.ssl_session_cache.SSLSessionCache.max_size`; call
        :meth:`~cassandra.ssl_session_cache.SSLSessionCache.clear` to release
        them.

        Assigning it is honoured whenever, and a cache that cannot be used reads
        back as :const:`None` rather than being left to fill with nothing.  Why
        it cannot be used is said once, by :meth:`~.Cluster.connect`, which is
        the only place that says it: a cache assigned after that reads back as
        :const:`None` just the same, without a second word about it.

        Pass ``ssl_session_cache=None`` to :class:`.Cluster` to turn resumption
        off, or pass your own instance to size it or to share it between
        clusters::

            from cassandra.ssl_session_cache import SSLSessionCache

            cluster = Cluster(ssl_context=ssl_context,
                              ssl_session_cache=SSLSessionCache(max_size=64))

        What resumption asks of the reactor, and of the server -- Scylla issues
        session tickets only when told to, before 2026.3 -- is described under
        :ref:`security`.  Where any of that is missing no cache is created and
        this reads as :const:`None`, and connections handshake in full as they
        did before.  Over TLS 1.2 a server that issues no tickets still assigns
        a session id, so the cache may hold an entry it will not honour;
        offering that costs nothing and the handshake simply completes in
        full."""
        if not self._tls_session_resumption_available():
            return None
        if self._ssl_session_cache is not _NOT_SET:
            return self._ssl_session_cache
        if self._ssl_session_cache_created is None:
            # Reached from whichever threads are opening connections, which for
            # a cluster configured with TLS after connect() is several pools at
            # once.  Two of them both finding nothing here would each make a
            # cache and the later one would win, leaving the connections of the
            # other to fill an object nothing can reach and never resume from.
            with self._ssl_session_cache_lock:
                if self._ssl_session_cache_created is None:
                    self._ssl_session_cache_created = SSLSessionCache()
        return self._ssl_session_cache_created

    @ssl_session_cache.setter
    def ssl_session_cache(self, cache):
        self._ssl_session_cache = cache

    def _tls_session_resumption_available(self):
        """
        Whether a session could be resumed at all: it has to be replayable onto
        the same ``SSLContext``, and the reactor has to give the driver a chance
        to offer it before the handshake.  connection_class is not required to
        derive from Connection, so one that does not report the capability is
        treated as lacking it rather than raising.
        """
        return (self.ssl_context is not None and
                getattr(self.connection_class,
                        'supports_tls_session_resumption', False))

    def _report_tls_session_resumption(self):
        """
        Say, once, why a cluster configured for TLS will not resume sessions.

        A cache the caller asked for and cannot have is a warning: asking for
        resumption and silently getting none is worse than not having it, since
        the attribute reads as None and nothing is ever cached, which is also
        what a server that issues no tickets looks like.

        Where nothing was asked for it is only a note.  Resumption is on by
        default wherever it works, so a cluster that configured TLS and will
        not get it has something worth finding -- a Python 3.12 or newer
        without the libev extension resolves to the asyncio reactor, which
        cannot restore a session -- but nobody asked, so this is not news to
        interrupt anyone with.  A cluster with no TLS at all is told nothing:
        there is nothing there to resume.
        """
        if self._tls_session_resumption_available():
            return
        if self.ssl_context is None and self.ssl_options is None:
            return

        if self.ssl_context is None:
            reason = ('no ssl_context is configured, and a session cannot be '
                      'replayed onto the fresh context each connection builds '
                      'from ssl_options')
        else:
            reason = ('%s cannot restore a session before the handshake' %
                      getattr(self.connection_class, '__name__',
                              self.connection_class))

        if (self._ssl_session_cache is _NOT_SET
                or self._ssl_session_cache is None):
            log.debug('TLS session resumption is unavailable here, so every '
                      'connection will perform a full handshake: %s.', reason)
        else:
            log.warning('ssl_session_cache is set but TLS session resumption '
                        'is unavailable here, so no sessions will be cached: '
                        '%s.', reason)

    def connection_factory(self, endpoint, host_conn = None, *args, **kwargs):
        """
        Called to create a new connection with proper configuration.
        Intended for internal use only.
        """
        kwargs = self._make_connection_kwargs(endpoint, kwargs)
        return self.connection_class.factory(endpoint, self.connect_timeout, host_conn, *args, **kwargs)

    def _make_connection_factory(self, host, *args, **kwargs):
        kwargs = self._make_connection_kwargs(host.endpoint, kwargs)
        return partial(self.connection_class.factory, host.endpoint, self.connect_timeout, *args, **kwargs)

    def _make_connection_kwargs(self, endpoint, kwargs_dict):
        if self._auth_provider_callable:
            kwargs_dict.setdefault('authenticator', self._auth_provider_callable(endpoint.address))

        kwargs_dict.setdefault('port', self.port)
        kwargs_dict.setdefault('compression', self.compression)
        kwargs_dict.setdefault('sockopts', self.sockopts)
        kwargs_dict.setdefault('ssl_options', self.ssl_options)
        kwargs_dict.setdefault('ssl_context', self.ssl_context)
        ssl_session_cache = self.ssl_session_cache
        if ssl_session_cache is not None:
            # Set only where resumption is possible, so this is also the test
            # for that: a connection class that does not accept the keyword
            # should not have to grow one for a cluster that will never cache a
            # session.
            kwargs_dict.setdefault('ssl_session_cache', ssl_session_cache)
        kwargs_dict.setdefault('cql_version', self.cql_version)
        kwargs_dict.setdefault('protocol_version', self.protocol_version)
        kwargs_dict.setdefault('user_type_map', self._user_types)
        kwargs_dict.setdefault('allow_beta_protocol_version', self.allow_beta_protocol_version)
        kwargs_dict.setdefault('no_compact', self.no_compact)
        kwargs_dict.setdefault('application_info', self.application_info)

        # Assigned rather than defaulted, unlike everything above: both describe
        # this Cluster to the server, so a caller must not be able to substitute
        # them. A connection reports whatever session id it is handed, which
        # would break the correlation the option exists for, and a reporter
        # passed in here would report a configuration that
        # driver_config_reporting_enabled turned off.
        kwargs_dict['session_id'] = self.session_id
        kwargs_dict['driver_config_reporter'] = \
            self._driver_config_reporter if self.driver_config_reporting_enabled else None

        return kwargs_dict

    def protocol_downgrade(self, host_endpoint, previous_version):
        if self._protocol_version_explicit:
            raise DriverException("ProtocolError returned from server while using explicitly set client protocol_version %d" % (previous_version,))
        new_version = ProtocolVersion.get_lower_supported(previous_version)
        if new_version < ProtocolVersion.MIN_SUPPORTED:
            raise DriverException(
                "Cannot downgrade protocol version below minimum supported version: %d" % (ProtocolVersion.MIN_SUPPORTED,))

        log.warning("Downgrading core protocol version from %d to %d for %s. "
                    "To avoid this, it is best practice to explicitly set Cluster(protocol_version) to the version supported by your cluster. "
                    "https://python-driver.docs.scylladb.com/stable/api/cassandra/cluster.html#cassandra.cluster.Cluster.protocol_version", self.protocol_version, new_version, host_endpoint)
        self.protocol_version = new_version

    def _populate_hosts(self):
        self.profile_manager.populate(
            weakref.proxy(self), self.metadata.all_hosts())
        self.load_balancing_policy.populate(
            weakref.proxy(self), self.metadata.all_hosts()
        )

    def connect(self, keyspace=None, wait_for_all_pools=False):
        """
        Creates and returns a new :class:`~.Session` object.

        If `keyspace` is specified, that keyspace will be the default keyspace for
        operations on the ``Session``.

        `wait_for_all_pools` specifies whether this call should wait for all connection pools to be
        established or attempted. Default is `False`, which means it will return when the first
        successful connection is established. Remaining pools are added asynchronously.
        """
        reject_late_connect = False
        shutdown_rejected_cluster = False
        with self._lock:
            if self.is_shutdown:
                raise DriverException("Cluster is already shut down")

            if not self._is_setup:
                log.debug("Connecting to cluster, contact points: %s; protocol version: %s",
                          self.contact_points, self.protocol_version)
                self.connection_class.initialize_reactor()

            if not _register_cluster_shutdown(self):
                # threading shutdown callbacks run before non-daemon
                # application threads are joined. A thread can therefore
                # reach connect() after scheduler cleanup. Existing clusters
                # remain registered for ordinary atexit cleanup. A new cluster
                # must claim shutdown here, but cleanup cannot wait for its
                # executor while this call may itself be running on a worker.
                reject_late_connect = True
                if not self._is_setup:
                    self.is_shutdown = True
                    shutdown_rejected_cluster = True

            elif not self._is_setup:
                self._report_tls_session_resumption()

                try:
                    self.control_connection.connect()
                    self._populate_hosts()

                    log.debug("Control connection created")
                except Exception:
                    log.exception("Control connection failed to connect, "
                                  "shutting down Cluster:")
                    self.shutdown()
                    raise

                self.profile_manager.check_supported()  # todo: rename this method

                if self.idle_heartbeat_interval:
                    self._idle_heartbeat = ConnectionHeartbeat(
                        self.idle_heartbeat_interval,
                        self.get_connection_holders,
                        timeout=self.idle_heartbeat_timeout
                    )
                self._is_setup = True

        if reject_late_connect:
            if shutdown_rejected_cluster:
                self._shutdown(wait_for_executor=False)
            raise DriverException(
                "Cannot connect a Cluster during interpreter shutdown")

        session = self._new_session(keyspace)
        if wait_for_all_pools:
            wait_futures(session._initial_connect_futures)

        self._set_default_dbaas_consistency(session)

        return session

    def _set_default_dbaas_consistency(self, session):
        if session.cluster.metadata.dbaas:
            for profile in self.profile_manager.profiles.values():
                if not profile._consistency_level_explicit:
                    profile.consistency_level = ConsistencyLevel.LOCAL_QUORUM
            session._default_consistency_level = ConsistencyLevel.LOCAL_QUORUM

    def get_connection_holders(self):
        holders = []
        for s in tuple(self.sessions):
            holders.extend(s.get_pools())
        holders.append(self.control_connection)
        return holders

    def get_all_pools(self):
        pools = []
        for s in tuple(self.sessions):
            pools.extend(s.get_pools())
        return pools

    def is_shard_aware(self):
        pools = self.get_all_pools()
        return bool(pools and pools[0].host.sharding_info)

    def shard_aware_stats(self):
        if self.is_shard_aware():
            return {str(pool.host.endpoint): {'shards_count': pool.host.sharding_info.shards_count,
                                              'connected': len(pool._connections.keys())}
                    for pool in self.get_all_pools()}

    def shutdown(self):
        """
        Closes all sessions and connection associated with this Cluster.
        To ensure all connections are properly closed, **you should always
        call shutdown() on a Cluster instance when you are done with it**.

        Once shutdown, a Cluster should not be used for any purpose.
        """
        with self._lock:
            if self.is_shutdown:
                return
            else:
                self.is_shutdown = True

        # Once interpreter scheduler cleanup has begun, executor teardown is
        # imminent and this call may itself be running on an executor worker.
        self._shutdown(
            wait_for_executor=not _cluster_scheduler_shutdown_started)

    def _shutdown(self, wait_for_executor):
        """Finish cleanup after shutdown has been claimed under ``self._lock``."""

        self._lifecycle.close()
        if self._lifecycle.delivering:
            wait_for_executor = False

        if self._idle_heartbeat:
            self._idle_heartbeat.stop()

        self.scheduler.shutdown()

        self.control_connection.shutdown()

        for session in tuple(self.sessions):
            session.shutdown()

        self.executor.shutdown(wait=wait_for_executor)

        if self.metrics_enabled and self.metrics:
            self.metrics.shutdown()

        # Nothing to do here for ssl_session_cache: a cache created for this
        # cluster is reachable only through it and goes when it does, and a
        # cache the caller supplied is the caller's to empty -- deleting rows
        # in it here would defeat sharing one so that sessions outlive a
        # cluster.  See the attribute's documentation.
        _discard_cluster_shutdown(self)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.shutdown()

    def _new_session(self, keyspace):
        session = Session(self, self.metadata.all_hosts(), keyspace)
        self._session_register_user_types(session)
        self.sessions.add(session)
        return session

    def _session_register_user_types(self, session):
        for keyspace, type_map in self._user_types.items():
            for udt_name, klass in type_map.items():
                session.user_type_registered(keyspace, udt_name, klass)

    def _cleanup_failed_on_up_handling(self, host):
        if not self._is_current_host(host):
            return
        self.profile_manager.on_down(host)
        if not self._is_current_host(host):
            return
        self.control_connection.on_down(host)
        for session in tuple(self.sessions):
            if not self._is_current_host(host):
                return
            session.remove_pool(host)

        if self._is_current_host(host):
            self._start_reconnector(host, is_host_addition=False)

    def _is_current_host(self, host):
        return self._lifecycle.is_current(host)

    def _on_up_pools_completed(self, host, results, generation=None,
                               advance_health=False):
        # Retirement can publish while a callback runs. Fence every remaining
        # effect; the FIFO delivers removal after the current notification.
        try:
            if not self._lifecycle.readiness_is_current(host, generation):
                return

            # all futures have completed at this point
            for exc in [f for f in results if isinstance(f, Exception)]:
                log.error("Unexpected failure while marking node %s up:", host, exc_info=exc)
                self._cleanup_failed_on_up_handling(host)
                return

            if not all(results):
                log.debug("Connection pool could not be created, not marking node %s up", host)
                self._cleanup_failed_on_up_handling(host)
                return

            if results:
                log.info("Connection pools established for node %s", host)
            if not self._lifecycle.mark_ready(
                    host, readiness_generation=generation,
                    advance_health=advance_health):
                return
            self._notify_pending_add(host, generation)
            for listener in self.listeners:
                try:
                    if not self._lifecycle.dispatch_current(
                            host, listener.on_up,
                            readiness_generation=generation):
                        return
                except Exception:
                    log.exception(
                        "Error notifying listener that host %s is up", host)

            # see if there are any pools to add or remove now that the host is marked up
            for session in tuple(self.sessions):
                if not self._lifecycle.readiness_is_current(host, generation):
                    return
                session.update_created_pools()
        finally:
            self._lifecycle.finish_up(host, generation)

    def on_up(self, host):
        """
        Intended for internal use only.
        """
        self._lifecycle.submit_readiness(host, self._on_up)

    def _on_up(self, host, generation):
        if self.is_shutdown or self.allow_control_connection_query_fallback == ControlConnectionQueryFallback.SkipPoolCreation:
            return

        if not self._lifecycle.begin_up(host, generation):
            return
        log.debug("Starting to handle up status of node %s", host)

        try:
            reconnector = host.get_and_set_reconnection_handler(None)
            if reconnector:
                reconnector.cancel()
            if not self._lifecycle.readiness_is_current(host, generation):
                return
            distance = self.profile_manager.distance(host)
            if not self._lifecycle.readiness_is_current(host, generation):
                return
            if distance != HostDistance.IGNORED:
                self._prepare_host(
                    host, partial(self._on_up_prepared, host, generation),
                    partial(self._on_up_preparation_failed, host, generation))
            else:
                self._on_up_prepared(host, generation)
        except Exception:
            self._on_up_preparation_failed(host, generation)
            raise

    def _on_up_preparation_failed(self, host, generation):
        if not self._lifecycle.readiness_is_current(host, generation):
            return
        try:
            self._cleanup_failed_on_up_handling(host)
        finally:
            self._lifecycle.finish_up(host, generation)

    def _on_up_prepared(self, host, generation):
        if not self._lifecycle.readiness_is_current(host, generation):
            return
        futures = set()
        try:
            for session in tuple(self.sessions):
                if not self._lifecycle.dispatch_current(
                        host, session.remove_pool, readiness_generation=generation):
                    return

            log.debug("Signalling to load balancing policies that host %s is up", host)
            if not self._lifecycle.dispatch_current(
                        host, self.profile_manager.on_up, readiness_generation=generation):
                return

            log.debug("Signalling to control connection that host %s is up", host)
            if not self._lifecycle.dispatch_current(
                        host, self.control_connection.on_up, readiness_generation=generation):
                return

            log.debug("Attempting to open new connection pools for host %s", host)
            for session in tuple(self.sessions):
                if not self._lifecycle.readiness_is_current(host, generation):
                    return
                future = session.add_or_renew_pool(host, is_host_addition=False)
                if future is not None:
                    futures.add(future)

            # Queue empty results too, keeping listener errors outside the
            # preparation-failure handler after readiness is published.
            self._lifecycle.collect_futures(
                futures, partial(self._on_up_pools_completed, host,
                                 generation=generation,
                                 advance_health=not futures))
        except Exception:
            log.exception("Unexpected failure handling node %s being marked up:", host)
            for future in futures:
                future.cancel()

            raise

    def _start_reconnector(self, host, is_host_addition,
                           on_add_reconnection=None, start=True,
                           down_event_generation=None, restart=False,
                           addition_token=None):
        with host.lock:
            if not self._lifecycle.down_is_current(host, down_event_generation):
                return None
            if (addition_token is not None and
                    not self._lifecycle.addition_is_current(host, addition_token)):
                return None
            if restart and (host.is_up is not False or
                            host._currently_handling_node_up or
                            host.is_currently_reconnecting()):
                return None
            if (host._pending_host_addition and
                    on_add_reconnection is None):
                on_add_reconnection = \
                    host._pending_host_addition_callback

        if (on_add_reconnection is None and
                self.profile_manager.distance(host) == HostDistance.IGNORED):
            return None

        schedule = self.reconnection_policy.new_schedule()

        # in order to not hold references to this Cluster open and prevent
        # proper shutdown when the program ends, we'll just make a closure
        # of the current Cluster attributes to create new Connections with
        conn_factory = self._make_connection_factory(host)
        on_add = (self.on_add if on_add_reconnection is None
                  else on_add_reconnection)

        # Pair installation with lifecycle removal. If installation wins,
        # on_remove() will clear and cancel this handler; if removal wins, do
        # not leave retry work attached to a terminal Host object.
        with host.lock:
            if not self._lifecycle.down_is_current(host, down_event_generation):
                return None
            if (addition_token is not None and
                    not self._lifecycle.addition_is_current(host, addition_token)):
                return None
            if restart and (host.is_up is not False or
                            host._currently_handling_node_up or
                            host.is_currently_reconnecting()):
                return None
            if is_host_addition or host._pending_host_addition:
                self._lifecycle.remember_addition(host, on_add_reconnection)
            is_host_addition = host._pending_host_addition
            reconnector = _HostReconnectionHandler(
                host, conn_factory, is_host_addition, on_add, self.on_up,
                self.scheduler, schedule,
                host.get_and_set_reconnection_handler, new_handler=None)
            old_reconnector = host._reconnection_handler
            host._reconnection_handler = reconnector
        if old_reconnector:
            log.debug("Old host reconnector found for %s, cancelling", host)
            old_reconnector.cancel()

        if start:
            log.debug("Starting reconnector for host %s", host)
            reconnector.start()
        return reconnector

    @run_in_executor
    @_lifecycle.event
    def on_down_potentially_blocking(self, host, is_host_addition,
                                     down_event_generation,
                                     on_add_reconnection=None):
        try:
            # The load balancing policies go first, so that the query plan the
            # control connection's reconnect walks no longer offers the host
            # that just went down; otherwise the reconnect submitted below can
            # start before the policies have dropped it and burn a
            # connect_timeout on a dead node. Callbacks are guarded because
            # on_down() reports successful dispatch to callers that rely on a
            # reconnection being started.
            try:
                if not self._lifecycle.dispatch_current(
                        host, self.profile_manager.on_down,
                        generation=down_event_generation):
                    return
            except Exception:
                log.exception("Error in load balancing policy down handler for host %s", host)
            try:
                if not self._lifecycle.dispatch_current(
                        host, self.control_connection.on_down,
                        generation=down_event_generation):
                    return
            except Exception:
                log.exception("Error in control connection down handler for host %s", host)
            for session in tuple(self.sessions):
                try:
                    if not self._lifecycle.dispatch_current(
                            host, session.on_down, generation=down_event_generation):
                        return
                except Exception:
                    log.exception("Error marking host %s down in session", host)

            for listener in self.listeners:
                try:
                    if not self._lifecycle.dispatch_current(
                            host, listener.on_down, generation=down_event_generation):
                        return
                except Exception:
                    log.exception("Error in host state listener down handler for host %s", host)

            with host.lock:
                if not self._lifecycle.down_is_current(host, down_event_generation):
                    return
            # Policy callbacks and schedule construction run unlocked. The
            # final installation rechecks this generation under host.lock.
            self._start_reconnector(
                host, is_host_addition,
                on_add_reconnection=on_add_reconnection,
                down_event_generation=down_event_generation)
        finally:
            self._lifecycle.finish_down(host, down_event_generation)

    @run_in_executor
    def _restart_reconnector(self, host, is_host_addition,
                             down_event_generation,
                             on_add_reconnection=None):
        try:
            with host.lock:
                if (not self._lifecycle.down_is_current(host, down_event_generation) or
                        host.is_up is not False or
                        host._currently_handling_node_up or
                        host.is_currently_reconnecting()):
                    return
            self._start_reconnector(
                host, is_host_addition,
                on_add_reconnection=on_add_reconnection,
                down_event_generation=down_event_generation, restart=True)
        finally:
            self._lifecycle.finish_down(host, down_event_generation)

    def on_down(self, host, is_host_addition, expect_host_to_be_down=False,
                on_add_reconnection=None, _pool_failure=None):
        """
        Intended for internal use only.

        Returns whether DOWN handling was dispatched.
        """
        if self.is_shutdown or self.allow_control_connection_query_fallback == ControlConnectionQueryFallback.SkipPoolCreation:
            return False

        health_generation = self._lifecycle.observe_health(host)
        if health_generation is None:
            return False

        # Custom distance policies may refresh topology. Do not invoke them
        # under the Host state lock needed by terminal publication. Recovery
        # or pool publication during inspection invalidates this observation.
        connected = False
        if (self._discount_down_events and
                self.profile_manager.distance(host) != HostDistance.IGNORED):
            for session in tuple(self.sessions):
                # This failure will shut down its pool, including any healthy
                # sibling shards. Only independent pools can discount DOWN.
                if (isinstance(_pool_failure,
                               _lifecycle.ConnectionFailureReservation) and
                        session is _pool_failure.session):
                    continue
                pool_state = session.get_pool_state().get(host)
                if pool_state:
                    connected |= pool_state['open_count'] > 0

        return self._lifecycle.dispatch_down(
            host, health_generation, is_host_addition, connected,
            expect_host_to_be_down,
            on_add_reconnection, _pool_failure)

    def on_add(self, host, refresh_nodes=True,
               reconcile_pools_on_failure=False,
               set_up_if_ignored=False, _retry_callback_errors=None):
        if _retry_callback_errors is None:
            _retry_callback_errors = reconcile_pools_on_failure
        on_add_reconnection = None
        if reconcile_pools_on_failure:
            on_add_reconnection = partial(
                self.on_add, refresh_nodes=True,
                reconcile_pools_on_failure=True, set_up_if_ignored=True)
            if not _retry_callback_errors:
                on_add_reconnection.keywords['_retry_callback_errors'] = False

        def deliver(host, generation):
            try:
                self._on_add(host, generation, refresh_nodes,
                             reconcile_pools_on_failure, set_up_if_ignored,
                             on_add_reconnection, _retry_callback_errors)
            except Exception:
                self._on_add_preparation_failed(
                    host, _retry_callback_errors, generation)
                raise
        with self._lifecycle.transaction():
            # Preserve discovery intent even if DOWN supersedes this queued
            # readiness attempt. Its recovery must still complete an ADD.
            if not self._lifecycle.begin_addition(host, on_add_reconnection):
                return
            self._lifecycle.submit_readiness(host, deliver)

    def _on_add(self, host, generation, refresh_nodes=True,
                reconcile_pools_on_failure=False,
                set_up_if_ignored=False, on_add_reconnection=None,
                retry_callback_errors=None):
        if retry_callback_errors is None:
            retry_callback_errors = reconcile_pools_on_failure
        if self.is_shutdown:
            return

        if not self._lifecycle.readiness_is_current(host, generation):
            return
        if reconcile_pools_on_failure and on_add_reconnection is None:
            # The initial replacement add runs inside a topology refresh, but
            # delayed retries do not. A successful probe also establishes
            # liveness when the policy no longer assigns the host a pool.
            on_add_reconnection = partial(
                self.on_add, refresh_nodes=True,
                reconcile_pools_on_failure=True,
                set_up_if_ignored=True)
            if not retry_callback_errors:
                on_add_reconnection.keywords['_retry_callback_errors'] = False

        with host.lock:
            if (not self._lifecycle.readiness_is_current(host, generation) or
                    not self._lifecycle.begin_addition(host, on_add_reconnection)):
                return
            addition_token = self._lifecycle.claim_addition(host)

        log.debug("Handling new host %r and notifying listeners", host)

        try:
            self.profile_manager.on_add(host)
            if not self._lifecycle.readiness_is_current(host, generation):
                return
            self.control_connection.on_add(host, refresh_nodes)
            if not self._lifecycle.readiness_is_current(host, generation):
                return
            distance = self.profile_manager.distance(host)
        except Exception:
            if retry_callback_errors:
                raise
            log.exception("Error in host addition policy/control callback for %s", host)
            self._lifecycle.abandon_addition(host, generation, addition_token)
            return
        if not self._lifecycle.readiness_is_current(host, generation):
            return
        if distance != HostDistance.IGNORED:
            self._prepare_host(
                host, partial(self._on_add_prepared, host, distance,
                              reconcile_pools_on_failure, set_up_if_ignored,
                              on_add_reconnection, generation, addition_token),
                partial(self._on_add_preparation_failed, host,
                        retry_callback_errors, generation, addition_token))
            return
        self._on_add_prepared(host, distance, reconcile_pools_on_failure,
                              set_up_if_ignored, on_add_reconnection, generation,
                              addition_token)

    def _on_add_preparation_failed(self, host, retry_callback_errors=True,
                                   generation=None, addition_token=None):
        # Keep the ADD reservation only while this attempt still owns recovery.
        # UP can supersede scheduled retries without changing DOWN's generation.
        with host.lock:
            if (not self._lifecycle.readiness_is_current(host, generation) or
                    host.is_up or host._currently_handling_node_up or
                    (addition_token is not None and
                     not self._lifecycle.addition_is_current(host, addition_token))):
                return
            host._endpoint_add_retry_pending = True
            # Preparation retries retain replacement-style pool cleanup,
            # but must not turn ordinary ADD callback errors into retries.
            host._endpoint_add_retry_callback_errors = retry_callback_errors
        self._schedule_failed_endpoint_add_retry(host)

    def _on_add_prepared(self, host, distance, reconcile_pools_on_failure,
                         set_up_if_ignored, on_add_reconnection, generation,
                         addition_token):
        if (not self._lifecycle.readiness_is_current(host, generation) or
                not self._lifecycle.addition_is_current(host, addition_token)):
            return
        if distance == HostDistance.IGNORED:
            log.debug("Not adding connection pool for new host %r because the "
                      "load balancing policy has marked it as IGNORED", host)
            self._finalize_add(
                host, set_up=set_up_if_ignored, generation=generation,
                addition_token=addition_token)
            return

        futures = set()
        pool_futures = {}
        recovered_slots = {}
        closed_slots = set()
        failed_slots = None

        def finish_recovered_add():
            if failed_slots is not None:
                required_slots = failed_slots - closed_slots
                if not required_slots.issubset(recovered_slots):
                    return
                recoveries = tuple(recovered_slots[slot]
                                   for slot in sorted(required_slots))
                self._finalize_add(host, generation=generation,
                                   addition_token=addition_token,
                                   advance_health=False,
                                   pool_recoveries=recoveries)

        def pool_recovered(slot, recovery):
            # Initial aggregation and recovery completions share the FIFO.
            with host.lock:
                if (not host._pending_host_addition or
                        not self._lifecycle.readiness_is_current(
                            host, generation) or
                        not self._lifecycle.addition_is_current(
                            host, addition_token)):
                    return
            if recovery is None:
                if slot in closed_slots:
                    return
                closed_slots.add(slot)
                recovered_slots.pop(slot, None)
                future = pool_futures.get(slot)
                if future is not None:
                    _cancel_and_notify(future)
            else:
                if slot in closed_slots:
                    return
                previous = recovered_slots.get(slot)
                if (previous is not None and
                        previous.pool is recovery.pool and
                        previous.generation is recovery.generation and
                        previous.intent is recovery.intent):
                    return
                recovered_slots[slot] = recovery
            finish_recovered_add()

        def pools_completed(futures_results):
            nonlocal failed_slots
            if not self._lifecycle.addition_is_current(host, addition_token):
                return
            log.debug('All futures have completed for added host %s', host)

            if closed_slots:
                futures_results = []
                for slot, future in pool_futures.items():
                    if slot in closed_slots:
                        continue
                    try:
                        futures_results.append(future.result())
                    except Exception as exc:
                        futures_results.append(exc)
            failures = [f for f in futures_results if isinstance(f, Exception)]
            if failures:
                for exc in failures:
                    log.error("Unexpected failure while adding node %s, will not mark up:", host, exc_info=exc)
            elif not all(futures_results):
                log.warning("Connection pool could not be created, not marking node %s up", host)
            else:
                self._finalize_add(host, generation=generation,
                                   addition_token=addition_token,
                                   advance_health=False)
                return

            if not reconcile_pools_on_failure:
                # A healthy sibling pool can discount DOWN. Once aggregate
                # ADD has failed it no longer owns ordinary pool creation;
                # let that session reconcile without tearing down live pools.
                self._lifecycle.release_addition(host, addition_token)
                failed_slots = set()
                for slot, future in pool_futures.items():
                    try:
                        succeeded = bool(future.result())
                    except Exception:
                        succeeded = False
                    if not succeeded:
                        failed_slots.add(slot)
                finish_recovered_add()
                return

            # A same-endpoint replacement removes its predecessor without
            # reconciling pools because doing so can race this addition. If
            # the replacement fails, _finalize_add() cannot provide that
            # reconciliation either, so restore it without immediately
            # recreating a pool for the host whose addition just failed.
            if reconcile_pools_on_failure and not self.is_shutdown:
                # A pool created by another session can cause the failure's
                # DOWN signal to be discounted, and not every failure convicts
                # the host. Aggregate replacement handling therefore owns
                # cleanup and makes sure retry work exists.
                with host.lock:
                    if not self._lifecycle.addition_is_current(
                            host, addition_token):
                        return
                    host.set_down()
                sessions = tuple(self.sessions)
                try:
                    self.profile_manager.on_down(host)
                except Exception:
                    log.exception(
                        "Error in policy DOWN cleanup for failed replacement "
                        "host %s", host)
                for session in sessions:
                    if not self._lifecycle.addition_is_current(
                            host, addition_token):
                        return
                    try:
                        session.remove_pool(host)
                    except Exception:
                        log.exception(
                            "Error removing pool in session %s for failed "
                            "replacement host %s",
                            session, host)

                if not self._lifecycle.addition_is_current(
                        host, addition_token):
                    return

                authentication_failed = any(
                    result is None for result in futures_results)
                pending_reconnector = None
                if authentication_failed:
                    # signal_connection_failure() may have queued a restart
                    # before this aggregate result identified authentication
                    # as terminal. Supersede that task as well as any handler
                    # it managed to install, and allow a later DOWN event to
                    # start fresh handling.
                    with host.lock:
                        if not self._lifecycle.addition_is_current(
                                host, addition_token):
                            return
                        old_reconnector = self._lifecycle.supersede_down(host)
                        self._lifecycle.release_addition(host, addition_token)
                    if old_reconnector:
                        old_reconnector.cancel()
                else:
                    pending_reconnector = self._start_reconnector(
                        host, is_host_addition=True,
                        on_add_reconnection=on_add_reconnection,
                        start=False, addition_token=addition_token)

                # Reconcile only after attempting every partial replacement
                # pool removal and establishing retry ownership. Freeze the
                # host set while removal of this object is excluded, so a stale
                # callback cannot discover and duplicate-create a newer
                # same-endpoint replacement.
                try:
                    with host.lock:
                        if not self._lifecycle.addition_is_current(
                                host, addition_token):
                            return
                        reconciliation_hosts = tuple(
                            self.metadata.all_hosts())

                    for session in sessions:
                        if not self._lifecycle.addition_is_current(
                                host, addition_token):
                            return
                        try:
                            session.update_created_pools(
                                excluded_host=host,
                                hosts=reconciliation_hosts)
                        except Exception:
                            log.exception(
                                "Error reconciling pools in session %s after "
                                "failed replacement host %s",
                                session, host)
                finally:
                    if pending_reconnector:
                        with host.lock:
                            active = (
                                self._lifecycle.addition_is_current(
                                    host, addition_token) and
                                host._reconnection_handler is
                                pending_reconnector)
                            if not active:
                                host._clear_reconnection_handler(
                                    pending_reconnector)
                        if active:
                            log.debug(
                                "Starting reconnector for host %s", host)
                            pending_reconnector.start()
                        else:
                            pending_reconnector.cancel()

        for slot, session in enumerate(tuple(self.sessions)):
            if on_add_reconnection is None:
                future = session.add_or_renew_pool(
                    host, is_host_addition=True,
                    _on_pool_recovered=_PoolAdditionCallback(
                        self._lifecycle, host, generation, addition_token,
                        partial(pool_recovered, slot)))
            else:
                future = session.add_or_renew_pool(
                    host, is_host_addition=True,
                    on_add_reconnection=on_add_reconnection)
            if future is not None:
                futures.add(future)
                pool_futures[slot] = future

        if not futures:
            self._finalize_add(host, generation=generation,
                               addition_token=addition_token)
            return

        self._lifecycle.collect_futures(futures, pools_completed)

    @_lifecycle.event
    def _finalize_add(self, host, set_up=True, generation=None,
                      addition_token=None, advance_health=True,
                      pool_recoveries=()):
        if not self._lifecycle.mark_ready(
                host, set_up, readiness_generation=generation,
                addition_token=addition_token, advance_health=advance_health,
                pool_recoveries=pool_recoveries):
            return

        self._notify_pending_add(host, generation)

        # see if there are any pools to add or remove now that the host is marked up
        for session in tuple(self.sessions):
            if not self._lifecycle.readiness_is_current(host, generation):
                return
            session.update_created_pools()

    def _notify_pending_add(self, host, generation):
        if not self._lifecycle.claim_addition_notification(host, generation):
            return False
        for listener in self.listeners:
            try:
                if not self._lifecycle.dispatch_current(
                        host, listener.on_add, readiness_generation=generation):
                    break
            except Exception:
                log.exception("Error in host addition listener for %s", host)
        return True

    def on_remove(self, host, trigger_reconciliation=True,
                  suppress_callback_errors=False, refresh_nodes=True):
        """Retire a host and queue its ordered removal notifications.

        ``suppress_callback_errors`` is accepted for compatibility and has no
        effect. Removal callback exceptions are always logged, and remaining
        cleanup continues. Queued notifications cannot propagate exceptions
        to the caller.
        """
        self._lifecycle.retire(
            host, trigger_reconciliation=trigger_reconciliation,
            refresh_nodes=refresh_nodes)

    def _notify_host_removed(self, host, trigger_reconciliation,
                             suppress_callback_errors, refresh_nodes=True):
        if self.is_shutdown:
            return

        log.debug("[cluster] Removing host %s", host)

        def notify(callback, *args, **kwargs):
            if self.is_shutdown:
                return False
            if not suppress_callback_errors:
                callback(*args, **kwargs)
                return True
            try:
                callback(*args, **kwargs)
            except Exception:
                log.exception("Error notifying removal of host %s", host)
                return False
            return True

        notify(self.profile_manager.on_remove, host)
        for session in tuple(self.sessions):
            if not notify(session.on_remove, host,
                          trigger_reconciliation=trigger_reconciliation):
                notify(session.remove_pool, host)
        for listener in self.listeners:
            notify(listener.on_remove, host)
        options = dict(trigger_reconciliation=trigger_reconciliation)
        if not refresh_nodes:
            options["refresh_nodes"] = False
        notify(self.control_connection.on_remove, host, **options)

        reconnection_handler = host.get_and_set_reconnection_handler(None)
        if reconnection_handler:
            try:
                reconnection_handler.cancel()
            except Exception:
                log.exception("Error cancelling removed host reconnector")

    def signal_connection_failure(self, host, connection_exc,
                                  is_host_addition,
                                  expect_host_to_be_down=False,
                                  on_add_reconnection=None, _pool_failure=None):
        """Return whether the failure caused DOWN handling to be dispatched."""
        if _pool_failure is not None and not _pool_failure.is_current():
            return False
        is_down = host.signal_connection_failure(connection_exc)
        if not is_down:
            return False
        options = {} if _pool_failure is None else {'_pool_failure': _pool_failure}
        if on_add_reconnection is None:
            return self.on_down(
                host, is_host_addition, expect_host_to_be_down, **options)
        return self.on_down(
            host, is_host_addition, expect_host_to_be_down,
            on_add_reconnection=on_add_reconnection, **options)

    @_lifecycle.transaction
    def add_host(self, endpoint, datacenter=None, rack=None, signal=True,
                 refresh_nodes=True, host_id=None,
                 reconcile_pools_on_failure=False,
                 replace_existing_id=True):
        """
        Called when the control connection discovers a node. Resolve a known
        host ID before considering the endpoint, which may have a new owner.
        Returns a Host instance, and a flag indicating whether it was new in
        the metadata. A known host ID at another endpoint goes through the
        endpoint replacement path when signaling is enabled; otherwise it
        raises ``ValueError``.

        ``reconcile_pools_on_failure`` restores reconciliation deferred by a
        same-endpoint replacement if creating the replacement pool fails.
        ``replace_existing_id=False`` fences a topology row whose host ID
        appeared after that refresh captured its host snapshot.
        Intended for internal use only.
        """
        if host_id is None:
            existing_host = self.metadata.get_host(endpoint)
            if existing_host is not None:
                return existing_host, False

        candidate = Host(endpoint, self.conviction_policy_factory, datacenter,
                         rack, host_id=host_id)
        return self._lifecycle.publish_host(
            candidate, signal, refresh_nodes, reconcile_pools_on_failure,
            replace_existing_id)

    def replace_host_endpoint(self, host, endpoint, datacenter=None, rack=None):
        """Move a host ID to a new endpoint with a fresh Host lifecycle.

        The old object is retired permanently. Publishing a new object makes
        in-flight pool and reconnection work on the old route fail its normal
        lifecycle checks; sessions and policies see remove/add notifications.
        """
        return self.replace_hosts_endpoints(
            [(host, endpoint, datacenter, rack)])[0]

    @_lifecycle.transaction
    def replace_hosts_endpoints(self, moves):
        """Publish all moving Hosts before retiring and adding their routes."""
        replacements = []
        for host, endpoint, datacenter, rack in moves:
            replacement = Host(
                endpoint, self.conviction_policy_factory,
                datacenter if datacenter is not None else host.datacenter,
                rack if rack is not None else host.rack, host_id=host.host_id)
            # Lifecycle state belongs to the old route, but node metadata
            # must already be visible when removal/addition callbacks run.
            for name in (
                    'broadcast_address', 'broadcast_port',
                    'broadcast_rpc_address', 'broadcast_rpc_port',
                    'listen_address', 'listen_port', 'release_version',
                    'dse_version', 'dse_workload', 'dse_workloads',
                    'sharding_info'):
                setattr(replacement, name, getattr(host, name))
            replacements.append((host, replacement))
        control_connection = self.control_connection
        connection = control_connection._connection
        bound_host = (vars(connection).get('_control_connection_host')
                      if connection is not None else None)
        if connection is not None and bound_host is None:
            for host, _ in replacements:
                if (self.metadata.get_host_by_host_id(host.host_id) is host and
                        control_connection._connection_matches_host(connection, host)):
                    # Resolve an unbound socket while the old endpoint index
                    # still identifies the lifecycle it actually reached.
                    connection._control_connection_host = host
                    bound_host = host
                    break
        reconnect_control = connection is not None and any(
            bound_host is host or
            (bound_host is None and
             control_connection._connection_matches_host(connection, host))
            for host, _ in replacements)

        self._lifecycle.publish_replacements(
            replacements, control_connection.reconnect if reconnect_control else None)
        return [replacement for _, replacement in replacements]

    def _schedule_failed_endpoint_add_retry(self, host):
        if self.is_shutdown:
            return
        with host.lock:
            if host._is_removed:
                return
            attempts = getattr(host, '_endpoint_add_retry_attempts', 0)
            host._endpoint_add_retry_attempts = attempts + 1
        delay = min(30, 2 ** min(attempts, 5))
        try:
            self.scheduler.schedule(delay, self.retry_failed_endpoint_add, host)
        except Exception:
            # A later topology refresh can retry scheduling this addition.
            log.exception("Error scheduling addition retry for moved host %s",
                          host)

    def retry_failed_endpoint_add(self, host):
        """Retry a published endpoint replacement whose synchronous add failed."""
        self._lifecycle.submit_readiness(host, self._retry_failed_endpoint_add)

    def _retry_failed_endpoint_add(self, host, generation):
        # A superseded retry leaves its intent for fresh recovery after DOWN.
        with host.lock:
            if (not self._lifecycle.readiness_is_current(host, generation) or
                    not getattr(host, '_endpoint_add_retry_pending', False)):
                return
            # Claim this retry so overlapping topology refreshes do not
            # run policy and pool setup for the same Host at once.
            host._endpoint_add_retry_pending = False
            retry_callback_errors = getattr(
                host, '_endpoint_add_retry_callback_errors', True)
        try:
            self._on_add(host, generation, refresh_nodes=False,
                         reconcile_pools_on_failure=True,
                         retry_callback_errors=retry_callback_errors)
        except Exception:
            log.exception("Error retrying addition of moved host %s", host)
            self._on_add_preparation_failed(
                host, retry_callback_errors, generation)

    def remove_host(self, host, trigger_reconciliation=True,
                    suppress_callback_errors=False, refresh_nodes=True):
        """Unpublish a current host and queue its lifecycle cleanup.

        ``suppress_callback_errors`` is accepted for compatibility and has no
        effect. Removal callback exceptions are always logged, and remaining
        cleanup continues. Queued notifications cannot propagate exceptions
        to the caller.
        """
        self._lifecycle.remove(
            host, trigger_reconciliation=trigger_reconciliation,
            refresh_nodes=refresh_nodes)

    def register_listener(self, listener):
        """
        Adds a :class:`cassandra.policies.HostStateListener` subclass instance to
        the list of listeners to be notified when a host is added, removed,
        marked up, or marked down.
        """
        with self._listener_lock:
            self._listeners.add(listener)

    def unregister_listener(self, listener):
        """ Removes a registered listener. """
        with self._listener_lock:
            self._listeners.remove(listener)

    @property
    def listeners(self):
        with self._listener_lock:
            return self._listeners.copy()

    def _ensure_core_connections(self):
        """
        If any host has fewer than the configured number of core connections
        open, attempt to open connections until that number is met.
        """
        for session in tuple(self.sessions):
            for pool in tuple(session._pools.values()):
                pool.ensure_core_connections()

    @staticmethod
    def _validate_refresh_schema(keyspace, table, usertype, function, aggregate):
        if any((table, usertype, function, aggregate)):
            if not keyspace:
                raise ValueError("keyspace is required to refresh specific sub-entity {table, usertype, function, aggregate}")
            if sum(1 for e in (table, usertype, function) if e) > 1:
                raise ValueError("{table, usertype, function, aggregate} are mutually exclusive")

    @staticmethod
    def _target_type_from_refresh_args(keyspace, table, usertype, function, aggregate):
        if aggregate:
            return SchemaTargetType.AGGREGATE
        elif function:
            return SchemaTargetType.FUNCTION
        elif usertype:
            return SchemaTargetType.TYPE
        elif table:
            return SchemaTargetType.TABLE
        elif keyspace:
            return SchemaTargetType.KEYSPACE
        return None

    def get_control_connection_host(self):
        """
        Returns the control connection host metadata.
        """
        connection = self.control_connection._connection
        return self.control_connection._get_host_for_connection(connection)

    def refresh_schema_metadata(self, max_schema_agreement_wait=None):
        """
        Synchronously refresh all schema metadata.

        By default, the timeout for this operation is governed by :attr:`~.Cluster.max_schema_agreement_wait`
        and :attr:`~.Cluster.control_connection_timeout`.

        Passing max_schema_agreement_wait here overrides :attr:`~.Cluster.max_schema_agreement_wait`.

        Setting max_schema_agreement_wait <= 0 will bypass schema agreement and refresh schema immediately.

        An Exception is raised if schema refresh fails for any reason.
        """
        if not self.control_connection.refresh_schema(schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("Schema metadata was not refreshed. See log for details.")

    def refresh_keyspace_metadata(self, keyspace, max_schema_agreement_wait=None):
        """
        Synchronously refresh keyspace metadata. This applies to keyspace-level information such as replication
        and durability settings. It does not refresh tables, types, etc. contained in the keyspace.

        See :meth:`~.Cluster.refresh_schema_metadata` for description of ``max_schema_agreement_wait`` behavior
        """
        if not self.control_connection.refresh_schema(target_type=SchemaTargetType.KEYSPACE, keyspace=keyspace,
                                                      schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("Keyspace metadata was not refreshed. See log for details.")

    def refresh_table_metadata(self, keyspace, table, max_schema_agreement_wait=None):
        """
        Synchronously refresh table metadata. This applies to a table, and any triggers or indexes attached
        to the table.

        See :meth:`~.Cluster.refresh_schema_metadata` for description of ``max_schema_agreement_wait`` behavior
        """
        if not self.control_connection.refresh_schema(target_type=SchemaTargetType.TABLE, keyspace=keyspace, table=table,
                                                      schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("Table metadata was not refreshed. See log for details.")

    def refresh_materialized_view_metadata(self, keyspace, view, max_schema_agreement_wait=None):
        """
        Synchronously refresh materialized view metadata.

        See :meth:`~.Cluster.refresh_schema_metadata` for description of ``max_schema_agreement_wait`` behavior
        """
        if not self.control_connection.refresh_schema(target_type=SchemaTargetType.TABLE, keyspace=keyspace, table=view,
                                                      schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("View metadata was not refreshed. See log for details.")

    def refresh_user_type_metadata(self, keyspace, user_type, max_schema_agreement_wait=None):
        """
        Synchronously refresh user defined type metadata.

        See :meth:`~.Cluster.refresh_schema_metadata` for description of ``max_schema_agreement_wait`` behavior
        """
        if not self.control_connection.refresh_schema(target_type=SchemaTargetType.TYPE, keyspace=keyspace, type=user_type,
                                                      schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("User Type metadata was not refreshed. See log for details.")

    def refresh_user_function_metadata(self, keyspace, function, max_schema_agreement_wait=None):
        """
        Synchronously refresh user defined function metadata.

        ``function`` is a :class:`cassandra.UserFunctionDescriptor`.

        See :meth:`~.Cluster.refresh_schema_metadata` for description of ``max_schema_agreement_wait`` behavior
        """
        if not self.control_connection.refresh_schema(target_type=SchemaTargetType.FUNCTION, keyspace=keyspace, function=function,
                                                      schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("User Function metadata was not refreshed. See log for details.")

    def refresh_user_aggregate_metadata(self, keyspace, aggregate, max_schema_agreement_wait=None):
        """
        Synchronously refresh user defined aggregate metadata.

        ``aggregate`` is a :class:`cassandra.UserAggregateDescriptor`.

        See :meth:`~.Cluster.refresh_schema_metadata` for description of ``max_schema_agreement_wait`` behavior
        """
        if not self.control_connection.refresh_schema(target_type=SchemaTargetType.AGGREGATE, keyspace=keyspace, aggregate=aggregate,
                                                      schema_agreement_wait=max_schema_agreement_wait, force=True):
            raise DriverException("User Aggregate metadata was not refreshed. See log for details.")

    def refresh_nodes(self, force_token_rebuild=False):
        """
        Synchronously publish refreshed node-list and token metadata.

        DC/rack location transitions and lifecycle notifications are delivered
        in order outside metadata locks.
        If another notification is running (including this call from a
        listener), this method can return before the queued notifications run.
        A newer accepted refresh supersedes an older in-flight snapshot.

        `force_token_rebuild` can be used to rebuild the token map metadata, even if no new nodes are discovered.

        An Exception is raised if node refresh fails for any reason.
        """
        if not self.control_connection.refresh_node_list_and_token_map(force_token_rebuild):
            raise DriverException("Node list was not refreshed. See log for details.")

    def set_meta_refresh_enabled(self, enabled):
        """
        *Deprecated:* set :attr:`~.Cluster.schema_metadata_enabled` :attr:`~.Cluster.token_metadata_enabled` instead

        Sets a flag to enable (True) or disable (False) all metadata refresh queries.
        This applies to both schema and node topology.

        Disabling this is useful to minimize refreshes during multiple changes.

        Meta refresh must be enabled for the driver to become aware of any cluster
        topology changes or schema updates.
        """
        warn("Cluster.set_meta_refresh_enabled is deprecated and will be removed in 4.0. Set "
             "Cluster.schema_metadata_enabled and Cluster.token_metadata_enabled instead.", DeprecationWarning)
        self.schema_metadata_enabled = enabled
        self.token_metadata_enabled = enabled

    @classmethod
    def _send_chunks(cls, connection, host, chunks, set_keyspace=False):
        for ks_chunk in chunks:
            messages = [PrepareMessage(query=s.query_string,
                                       keyspace=s.keyspace if set_keyspace else None)
                        for s in ks_chunk]
            # TODO: make this timeout configurable somehow?
            responses = connection.wait_for_responses(*messages, timeout=5.0, fail_on_error=False)
            for success, response in responses:
                if not success:
                    log.debug("Got unexpected response when preparing "
                              "statement on host %s: %r", host, response)

    def _prepare_host(self, host, continuation, failed):
        # Empty preparation keeps the common notification path synchronous.
        if not self.reprepare_on_up or not self._prepared_statements:
            continuation()
            return
        token = self._lifecycle.begin_preparation(host)
        if token is None:
            return

        def completed(future):
            def deliver():
                if not self._lifecycle.finish_preparation(host, token):
                    return
                try:
                    future.result()
                    continuation()
                except Exception:
                    log.exception("Error preparing host %s for readiness", host)
                    failed()
            self._lifecycle.submit(deliver)

        try:
            future = self.executor.submit(self._prepare_all_queries, host)
        except Exception:
            self._lifecycle.finish_preparation(host, token)
            raise
        future.add_done_callback(completed)

    def _prepare_all_queries(self, host):
        if not self._prepared_statements or not self.reprepare_on_up:
            return

        log.debug("Preparing all known prepared statements against host %s", host)
        connection = None
        try:
            connection = self.connection_factory(host.endpoint)
            statements = list(self._prepared_statements.values())
            if ProtocolVersion.uses_keyspace_flag(self.protocol_version):
                # V5 protocol and higher, no need to set the keyspace
                chunks = []
                for i in range(0, len(statements), 10):
                    chunks.append(statements[i:i + 10])
                    self._send_chunks(connection, host, chunks, True)
            else:
                for keyspace, ks_statements in groupby(statements, lambda s: s.keyspace):
                    if keyspace is not None:
                        connection.set_keyspace_blocking(keyspace)

                    # prepare 10 statements at a time
                    ks_statements = list(ks_statements)
                    chunks = []
                    for i in range(0, len(ks_statements), 10):
                        chunks.append(ks_statements[i:i + 10])
                    self._send_chunks(connection, host, chunks)

            log.debug("Done preparing all known prepared statements against host %s", host)
        except OperationTimedOut as timeout:
            log.warning("Timed out trying to prepare all statements on host %s: %s", host, timeout)
        except (ConnectionException, socket.error) as exc:
            log.warning("Error trying to prepare all statements on host %s: %r", host, exc)
        except Exception:
            log.exception("Error trying to prepare all statements on host %s", host)
        finally:
            if connection:
                connection.close()

    def add_prepared(self, query_id, prepared_statement):
        with self._prepared_statement_lock:
            self._prepared_statements[query_id] = prepared_statement

class Session(object):
    """
    A collection of connection pools for each host in the cluster.
    Instances of this class should not be created directly, only
    using :meth:`.Cluster.connect()`.

    Queries and statements can be executed through ``Session`` instances
    using the :meth:`~.Session.execute()` and :meth:`~.Session.execute_async()`
    methods.

    Example usage::

        >>> session = cluster.connect()
        >>> session.set_keyspace("mykeyspace")
        >>> session.execute("SELECT * FROM mycf")

    """

    cluster = None
    hosts = None
    keyspace = None
    is_shutdown = False
    session_id = None

    _row_factory = staticmethod(named_tuple_factory)
    @property
    def row_factory(self):
        """
        The format to return row results in.  By default, each
        returned row will be a named tuple.  You can alternatively
        use any of the following:

        - :func:`cassandra.query.tuple_factory` - return a result row as a tuple
        - :func:`cassandra.query.named_tuple_factory` - return a result row as a named tuple
        - :func:`cassandra.query.dict_factory` - return a result row as a dict
        - :func:`cassandra.query.ordered_dict_factory` - return a result row as an OrderedDict

        """
        return self._row_factory

    @row_factory.setter
    def row_factory(self, rf):
        self._validate_set_legacy_config('row_factory', rf)

    _default_timeout = 10.0

    @property
    def default_timeout(self):
        """
        A default timeout, measured in seconds, for queries executed through
        :meth:`.execute()` or :meth:`.execute_async()`.  This default may be
        overridden with the `timeout` parameter for either of those methods.

        Setting this to :const:`None` will cause no timeouts to be set by default.

        Please see :meth:`.ResponseFuture.result` for details on the scope and
        effect of this timeout.

        .. versionadded:: 2.0.0
        """
        return self._default_timeout

    @default_timeout.setter
    def default_timeout(self, timeout):
        self._validate_set_legacy_config('default_timeout', timeout)

    _default_consistency_level = ConsistencyLevel.LOCAL_QUORUM

    @property
    def default_consistency_level(self):
        """
        *Deprecated:* use execution profiles instead
        The default :class:`~ConsistencyLevel` for operations executed through
        this session.  This default may be overridden by setting the
        :attr:`~.Statement.consistency_level` on individual statements.
        Defaults to :attr:`~ConsistencyLevel.LOCAL_QUORUM`.

        .. versionadded:: 1.2.0

        .. versionchanged:: 3.0.0

            default changed from ONE to LOCAL_ONE

        """
        return self._default_consistency_level

    @default_consistency_level.setter
    def default_consistency_level(self, cl):
        """
        *Deprecated:* use execution profiles instead
        """
        warn("Setting the consistency level at the session level will be removed in 4.0. Consider using "
             "execution profiles and setting the desired consistency level to the EXEC_PROFILE_DEFAULT profile."
             , DeprecationWarning)
        self._validate_set_legacy_config('default_consistency_level', cl)

    _default_serial_consistency_level = ConsistencyLevel.LOCAL_SERIAL

    @property
    def default_serial_consistency_level(self):
        """
        The default :class:`~ConsistencyLevel` for serial phase of  conditional updates executed through
        this session.  This default may be overridden by setting the
        :attr:`~.Statement.serial_consistency_level` on individual statements.
        Defaults to :attr:`~ConsistencyLevel.LOCAL_SERIAL`. Set to :const:`None`
        to omit the serial consistency field and use the server's ``SERIAL``
        default.

        Only valid for ``protocol_version >= 2``.

        """
        return self._default_serial_consistency_level

    @default_serial_consistency_level.setter
    def default_serial_consistency_level(self, cl):
        if (cl is not None and
                not ConsistencyLevel.is_serial(cl)):
            raise ValueError("default_serial_consistency_level must be either "
                             "ConsistencyLevel.SERIAL "
                             "or ConsistencyLevel.LOCAL_SERIAL.")

        self._validate_set_legacy_config('default_serial_consistency_level', cl)

    max_trace_wait = 2.0
    """
    The maximum amount of time (in seconds) the driver will wait for trace
    details to be populated server-side for a query before giving up.
    If the `trace` parameter for :meth:`~.execute()` or :meth:`~.execute_async()`
    is :const:`True`, the driver will repeatedly attempt to fetch trace
    details for the query (using exponential backoff) until this limit is
    hit.  If the limit is passed, an error will be logged and the
    :attr:`.Statement.trace` will be left as :const:`None`. """

    default_fetch_size = 5000
    """
    By default, this many rows will be fetched at a time. Setting
    this to :const:`None` will disable automatic paging for large query
    results.  The fetch size can be also specified per-query through
    :attr:`.Statement.fetch_size`.

    This only takes effect when protocol version 2 or higher is used.
    See :attr:`.Cluster.protocol_version` for details.

    .. versionadded:: 2.0.0
    """

    use_client_timestamp = True
    """
    When using protocol version 3 or higher, write timestamps may be supplied
    client-side at the protocol level.  (Normally they are generated
    server-side by the coordinator node.)  Note that timestamps specified
    within a CQL query will override this timestamp.

    .. versionadded:: 2.1.0
    """

    timestamp_generator = None
    """
    When :attr:`use_client_timestamp` is set, sessions call this object and use
    the result as the timestamp.  (Note that timestamps specified within a CQL
    query will override this timestamp.)  By default, a new
    :class:`~.MonotonicTimestampGenerator` is created for
    each :class:`Cluster` instance.

    Applications can set this value for custom timestamp behavior.  For
    example, an application could share a timestamp generator across
    :class:`Cluster` objects to guarantee that the application will use unique,
    increasing timestamps across clusters, or set it to to ``lambda:
    int(time.time() * 1e6)`` if losing records over clock inconsistencies is
    acceptable for the application. Custom :attr:`timestamp_generator` s should
    be callable, and calling them should return an integer representing microseconds
    since some point in time, typically UNIX epoch.

    .. versionadded:: 3.8.0
    """

    encoder = None
    """
    A :class:`~cassandra.encoder.Encoder` instance that will be used when
    formatting query parameters for non-prepared statements.  This is not used
    for prepared statements (because prepared statements give the driver more
    information about what CQL types are expected, allowing it to accept a
    wider range of python types).

    The encoder uses a mapping from python types to encoder methods (for
    specific CQL types).  This mapping can be be modified by users as they see
    fit.  Methods of :class:`~cassandra.encoder.Encoder` should be used for mapping
    values if possible, because they take precautions to avoid injections and
    properly sanitize data.

    Example::

        cluster = Cluster()
        session = cluster.connect("mykeyspace")
        session.encoder.mapping[tuple] = session.encoder.cql_encode_tuple

        session.execute("CREATE TABLE mytable (k int PRIMARY KEY, col tuple<int, ascii>)")
        session.execute("INSERT INTO mytable (k, col) VALUES (%s, %s)", [0, (123, 'abc')])

    .. versionadded:: 2.1.0
    """

    client_protocol_handler = ProtocolHandler
    """
    Specifies a protocol handler that will be used for client-initiated requests (i.e. no
    internal driver requests). This can be used to override or extend features such as
    message or type ser/des.

    The default pure python implementation is :class:`cassandra.protocol.ProtocolHandler`.

    When compiled with Cython, there are also built-in faster alternatives. See :ref:`faster_deser`
    """

    session_id = None
    """
    A UUID that uniquely identifies this Session. This will be generated automatically.

    This is not the identifier reported to the cluster in the ``SESSION_ID``
    startup option: that one is per-:class:`~.Cluster` and shared by every
    connection, see :attr:`.Cluster.session_id`.
    """

    _lock = None
    _pools = None
    _pool_generations = None
    _pool_intents = None
    _pool_creation_work = None
    _profile_manager = None
    _metrics = None
    _request_init_callbacks = None

    def __init__(self, cluster, hosts, keyspace=None):
        self.cluster = cluster
        self.hosts = hosts
        self.keyspace = keyspace

        self._lock = RLock()
        self._pools = {}
        self._pool_generations = {}
        self._pool_intents = {}
        self._pool_creation_work = {}
        self._profile_manager = cluster.profile_manager
        self._metrics = cluster.metrics
        self._request_init_callbacks = []
        self._protocol_version = self.cluster.protocol_version

        self.encoder = Encoder()

        # create connection pools in parallel
        self._initial_connect_futures = set()
        fallback_mode = self.cluster.allow_control_connection_query_fallback
        if fallback_mode is not ControlConnectionQueryFallback.SkipPoolCreation:
            for host in hosts:
                future = self.add_or_renew_pool(host, is_host_addition=False)
                if future:
                    self._initial_connect_futures.add(future)

            futures = wait_futures(self._initial_connect_futures, return_when=FIRST_COMPLETED)
            while futures.not_done and not any(f.result() for f in futures.done):
                futures = wait_futures(futures.not_done, return_when=FIRST_COMPLETED)

            # Only Disabled requires an initial pool to come up.
            if not any(f.result() for f in self._initial_connect_futures) and \
                    fallback_mode is ControlConnectionQueryFallback.Disabled:
                msg = "Unable to connect to any servers"
                if self.keyspace:
                    msg += " using keyspace '%s'" % self.keyspace
                raise NoHostAvailable(msg, [h.address for h in hosts])

        # Only SkipPoolCreation is a fallback Session for its whole life, so
        # only it takes the binding up front. Under Fallback the pools may well
        # come up moments later, and _query_control_connection() takes the
        # binding if and when a query actually needs the shared connection;
        # claiming it here would fail connect() over a transient blip and then
        # hold the binding for the Session's lifetime.
        if fallback_mode is ControlConnectionQueryFallback.SkipPoolCreation:
            control_connection = self.cluster.control_connection
            conflict = control_connection._attach_application_session(self.keyspace, self)
            if conflict is not None:
                raise InvalidRequest(conflict)

        self.session_id = uuid.uuid4()

        if self.cluster.column_encryption_policy is not None:
            try:
                self.client_protocol_handler = type(
                    str(self.session_id) + "-ProtocolHandler",
                    (ProtocolHandler,),
                    {"column_encryption_policy": self.cluster.column_encryption_policy})
            except AttributeError:
                log.info("Unable to set column encryption policy for session")
            raise Exception(
                "column_encryption_policy is temporary disabled, until https://github.com/scylladb/python-driver/issues/365 is sorted out")

        log.debug('Started Session with session_id {}'.format(self.session_id))

    def execute(self, query, parameters=None, timeout=_NOT_SET, trace=False,
                custom_payload=None, execution_profile=EXEC_PROFILE_DEFAULT,
                paging_state=None, host=None, execute_as=None):
        """
        Execute the given query and synchronously wait for the response.

        If an error is encountered while executing the query, an Exception
        will be raised.

        `query` may be a query string or an instance of :class:`cassandra.query.Statement`.

        `parameters` may be a sequence or dict of parameters to bind.  If a
        sequence is used, ``%s`` should be used the placeholder for each
        argument.  If a dict is used, ``%(name)s`` style placeholders must
        be used.

        `timeout` should specify a floating-point timeout (in seconds) after
        which an :exc:`.OperationTimedOut` exception will be raised if the query
        has not completed.  If not set, the timeout defaults to the request_timeout of the selected ``execution_profile``.
        If set to :const:`None`, there is no timeout. Please see :meth:`.ResponseFuture.result` for details on
        the scope and effect of this timeout.

        If `trace` is set to :const:`True`, the query will be sent with tracing enabled.
        The trace details can be obtained using the returned :class:`.ResultSet` object.

        `custom_payload` is a :ref:`custom_payload` dict to be passed to the server.
        If `query` is a Statement with its own custom_payload. The message payload
        will be a union of the two, with the values specified here taking precedence.

        `execution_profile` is the execution profile to use for this request. It can be a key to a profile configured
        via :meth:`Cluster.add_execution_profile` or an instance (from :meth:`Session.execution_profile_clone_update`,
        for example

        `paging_state` is an optional paging state, reused from a previous :class:`ResultSet`.

        `host` is the :class:`cassandra.pool.Host` that should handle the
        query.
        It is resolved by ``host_id`` against this cluster's current metadata,
        so a cached Host from a previous Cluster or endpoint can be reused.
        The current host and its current endpoint are used. An unknown host ID
        fails with :class:`NoHostAvailable`, without targeting another node.
        If the resolved current host is down or
        not yet connected, the query will fail with :class:`NoHostAvailable`. Using this is
        discouraged except in a few cases, e.g., querying node-local tables and applying schema changes.

        `execute_as` the user that will be used on the server to execute the request. This is only available
        on a DSE cluster.
        """

        return self.execute_async(query, parameters, trace, custom_payload, timeout, execution_profile, paging_state, host, execute_as).result()

    def execute_async(self, query, parameters=None, trace=False, custom_payload=None,
                      timeout=_NOT_SET, execution_profile=EXEC_PROFILE_DEFAULT,
                      paging_state=None, host=None, execute_as=None):
        """
        Execute the given query and return a :class:`~.ResponseFuture` object
        which callbacks may be attached to for asynchronous response
        delivery.  You may also call :meth:`~.ResponseFuture.result()`
        on the :class:`.ResponseFuture` to synchronously block for results at
        any time.

        See :meth:`Session.execute` for parameter definitions.

        Example usage::

            >>> session = cluster.connect()
            >>> future = session.execute_async("SELECT * FROM mycf")

            >>> def log_results(results):
            ...     for row in results:
            ...         log.info("Results: %s", row)

            >>> def log_error(exc):
            >>>     log.error("Operation failed: %s", exc)

            >>> future.add_callbacks(log_results, log_error)

        Async execution with blocking wait for results::

            >>> future = session.execute_async("SELECT * FROM mycf")
            >>> # do other stuff...

            >>> try:
            ...     results = future.result()
            ... except Exception:
            ...     log.exception("Operation failed:")

        """
        custom_payload = custom_payload if custom_payload else {}
        if execute_as:
            custom_payload[_proxy_execute_key] = execute_as.encode()

        future = self._create_response_future(
            query, parameters, trace, custom_payload, timeout,
            execution_profile, paging_state, host)
        future._protocol_handler = self.client_protocol_handler
        self._on_request(future)
        future.send_request()
        return future

    def execute_concurrent(self, statements_and_parameters, concurrency=100,
                           raise_on_first_error=True, results_generator=False,
                           execution_profile=EXEC_PROFILE_DEFAULT):
        """
        Execute a sequence of ``(statement, parameters)`` pairs concurrently.
        Each ``parameters`` item must be a sequence or :const:`None`.

        `concurrency` limits the number of requests in flight. It must be
        an integer greater than zero.

        If `raise_on_first_error` is :const:`True`, execution stops scheduling
        new statements after the first failed request. Without
        `results_generator`, that request's exception is raised. With
        `results_generator`, earlier results are yielded first and the
        exception is raised when iteration reaches the failed statement.

        If `results_generator` is :const:`False`, results are returned after
        all requests finish. If it is :const:`True`, an iterator yields results
        in input order as they become available, reducing peak memory use.

        `execution_profile` is passed to :meth:`execute_async` for every
        request. In legacy configuration mode, each request uses
        :attr:`default_timeout`; otherwise it uses the selected execution
        profile's ``request_timeout``.

        Returns ``ExecutionResult(success, result_or_exc)`` namedtuples in the
        same order as the input. A failed result contains its exception; a
        successful result contains its query result.

        Example usage::

            select_statement = session.prepare("SELECT * FROM users WHERE id=?")
            statements_and_params = [
                (select_statement, (user_id,)) for user_id in user_ids
            ]
            results = session.execute_concurrent(
                statements_and_params, raise_on_first_error=False)

            for success, result in results:
                if not success:
                    handle_error(result)
                else:
                    process_user(result[0])

        Consumers of a results iterator must not block or issue synchronous
        requests from the I/O event thread, because doing so can deadlock.

        .. versionadded:: 3.29.13
        """
        from cassandra.concurrent import execute_concurrent
        return execute_concurrent(
            self, statements_and_parameters, concurrency,
            raise_on_first_error, results_generator, execution_profile)

    def execute_concurrent_with_args(self, statement, parameters, *args, **kwargs):
        """
        Execute one statement concurrently with a sequence of parameter sets.

        Each item in `parameters` must be a sequence or :const:`None`.
        Additional arguments are passed to :meth:`execute_concurrent`.

        Example usage::

            statement = session.prepare(
                "INSERT INTO mytable (a, b) VALUES (1, ?)")
            parameters = [(x,) for x in range(1000)]
            session.execute_concurrent_with_args(
                statement, parameters, concurrency=50)

        .. versionadded:: 3.29.13
        """
        from cassandra.concurrent import execute_concurrent_with_args
        return execute_concurrent_with_args(
            self, statement, parameters, *args, **kwargs)

    def execute_concurrent_async(self, statements_and_parameters,
                                 concurrency=100,
                                 raise_on_first_error=False,
                                 execution_profile=EXEC_PROFILE_DEFAULT):
        """
        Start a sequence of ``(statement, parameters)`` pairs concurrently.

        This method returns a :class:`concurrent.futures.Future` without
        blocking the caller. `concurrency` limits the number of requests in
        flight and must be an integer greater than zero; invalid values raise
        immediately instead of through the future. `execution_profile` is
        passed to :meth:`execute_async` for every request. In legacy
        configuration mode, each request uses :attr:`default_timeout`;
        otherwise it uses the selected execution profile's
        ``request_timeout``.

        Unlike :meth:`execute_concurrent`, `raise_on_first_error` defaults to
        :const:`False`. The future then resolves to an input-ordered list of
        ``ExecutionResult(success, result_or_exc)`` namedtuples after every
        request finishes. If `raise_on_first_error` is :const:`True`, the
        future is completed with the first request exception and no new
        statements are scheduled. Requests already in flight are not
        cancelled; their results are discarded.

        The input is consumed on the session's executor threads, one item
        ahead of submission, so iterating it must not block. The future fails
        regardless of `raise_on_first_error` if iterating the input raises or
        yields an item that is not a ``(statement, parameters)`` pair, or if
        the session shuts down before the input is consumed. Results collected
        before such a failure are discarded.

        The future is already running when returned, so :meth:`cancel()
        <concurrent.futures.Future.cancel>` returns :const:`False`.

        An empty input resolves to an empty list. The aggregate future is
        completed on a short-lived daemon thread rather than the session's
        executor or an I/O reactor thread. Callbacks registered before
        completion run on that thread.

        .. versionadded:: 3.29.13
        """
        from cassandra.concurrent import execute_concurrent_async
        return execute_concurrent_async(
            self, statements_and_parameters, concurrency,
            raise_on_first_error, execution_profile)

    def _create_response_future(self, query, parameters, trace, custom_payload,
                                timeout, execution_profile=EXEC_PROFILE_DEFAULT,
                                paging_state=None, host=None):
        """ Returns the ResponseFuture before calling send_request() on it """

        prepared_statement = None

        if isinstance(query, str):
            query = SimpleStatement(query)
        elif isinstance(query, PreparedStatement):
            query = query.bind(parameters)

        if self.cluster._config_mode == _ConfigMode.LEGACY:
            if execution_profile is not EXEC_PROFILE_DEFAULT:
                raise ValueError("Cannot specify execution_profile while using legacy parameters.")

            if timeout is _NOT_SET:
                timeout = self.default_timeout

            cl = query.consistency_level if query.consistency_level is not None else self.default_consistency_level
            serial_cl = query.serial_consistency_level if query.serial_consistency_level is not None else self.default_serial_consistency_level

            retry_policy = query.retry_policy or self.cluster.default_retry_policy
            row_factory = self.row_factory
            load_balancing_policy = self.cluster.load_balancing_policy
            spec_exec_policy = None
            continuous_paging_options = None
        else:
            execution_profile = self._maybe_get_execution_profile(execution_profile)

            if timeout is _NOT_SET:
                timeout = execution_profile.request_timeout

            cl = query.consistency_level if query.consistency_level is not None else execution_profile.consistency_level
            serial_cl = query.serial_consistency_level if query.serial_consistency_level is not None else execution_profile.serial_consistency_level
            continuous_paging_options = execution_profile.continuous_paging_options

            retry_policy = query.retry_policy or execution_profile.retry_policy
            row_factory = execution_profile.row_factory
            load_balancing_policy = execution_profile.load_balancing_policy
            spec_exec_policy = execution_profile.speculative_execution_policy

        fetch_size = query.fetch_size
        if fetch_size is FETCH_SIZE_UNSET:
            fetch_size = self.default_fetch_size

        start_time = time.time()
        if self.use_client_timestamp:
            timestamp = self.cluster.timestamp_generator()
        else:
            timestamp = None

        # Snapshot passed to the ResponseFuture for decoding skip_meta responses; only
        # bound statements carry cached result metadata (set in the BoundStatement branch).
        bound_result_metadata = _NOT_SET

        # Compute the ring token once, here on the request path, and pass it
        # explicitly to the two consumers that run while sending: the
        # tablet_version_block below and shard selection in the pool (via the
        # ResponseFuture). The token is a pure function of the routing key and
        # the cluster's partitioner, so computing it here keeps cluster-dependent
        # state off the statement and avoids races when a statement is shared
        # across concurrent requests. The load balancing policy computes its own
        # token from the same routing key when ordering replicas.
        # can_support_partitioner() is what makes this safe to do unconditionally:
        # a Murmur3 cluster whose murmur3 helper is unavailable cannot hash a key
        # at all (Murmur3Token.hash_fn raises NoMurmur3), and the default load
        # balancing policy drops token awareness in that case. Without the check
        # this path would raise on every prepared-statement execution instead.
        routing_token = None
        routing_key = query.routing_key
        if routing_key is not None:
            metadata = self.cluster.metadata
            token_map = metadata.token_map
            if token_map is not None and metadata.can_support_partitioner():
                routing_token = token_map.token_class.from_key(routing_key)

        if isinstance(query, SimpleStatement):
            query_string = query.query_string
            statement_keyspace = query.keyspace if ProtocolVersion.uses_keyspace_flag(self._protocol_version) else None
            if parameters:
                query_string = bind_params(query_string, parameters, self.encoder)
            message = QueryMessage(
                query_string, cl, serial_cl,
                fetch_size, paging_state, timestamp,
                continuous_paging_options, statement_keyspace)
        elif isinstance(query, BoundStatement):
            prepared_statement = query.prepared_statement
            # Snapshot metadata and its id as one atomic pair so the message never
            # carries the id of one schema version alongside a skip_meta decision
            # made for another. skip_meta is requested only when there is both an
            # id to validate it with and cached metadata to decode against: while
            # a statement has no cached metadata there is nothing to decode a
            # metadata-less response with, so the server must send it.
            # Whether skip_meta and the id actually reach the wire is decided per
            # connection at serialization time (see ExecuteMessage.send_body).
            # Continuous paging sessions are excluded: Connection.process_msg hardcodes
            # result_metadata=None for every page after the first (it isn't threaded
            # through the paging session), so a skip_meta response has nothing to
            # decode page 2+ against.
            result_metadata, result_metadata_id = prepared_statement.result_metadata_and_id
            bound_result_metadata = result_metadata

            # The tablet_version_block value is connection-independent, so compute
            # it once here instead of copying the message per send attempt. The
            # serializer emits it only when the serving connection negotiated
            # TABLETS_ROUTING_V2 (see ExecuteMessage.send_body).
            message = ExecuteMessage(
                prepared_statement.query_id, query.values, cl,
                serial_cl, fetch_size, paging_state, timestamp,
                skip_meta=bool(result_metadata) and result_metadata_id is not None
                          and continuous_paging_options is None,
                continuous_paging_options=continuous_paging_options,
                result_metadata_id=result_metadata_id,
                tablet_version_block=self._compute_tablet_version_block(query, routing_key, routing_token))
        elif isinstance(query, BatchStatement):
            if self._protocol_version < 2:
                raise UnsupportedOperation(
                    "BatchStatement execution is only supported with protocol version "
                    "2 or higher (supported in Cassandra 2.0 and higher).  Consider "
                    "setting Cluster.protocol_version to 2 to support this operation.")
            statement_keyspace = query.keyspace if ProtocolVersion.uses_keyspace_flag(self._protocol_version) else None
            # As for EXECUTE, the routing hint is connection-independent, and the
            # serializer emits it only when the serving connection negotiated
            # TABLETS_ROUTING_V2 (see BatchMessage.send_body). The server ignores
            # the block of a batch that names no routing statement. Otherwise,
            # it checks the block against the tablet of the partition the
            # routing statement writes, which is the one the batch is routed by.
            routing_statement = query._get_routing_statement()
            if routing_statement is None:
                routing_statement_index = _NO_ROUTING_STATEMENT
                tablet_version_block = 0
            else:
                routing_statement_index = routing_statement.index
                tablet_version_block = self._compute_tablet_version_block(
                    query, routing_key, routing_token)
            message = BatchMessage(
                query.batch_type, query._statements_and_parameters, cl,
                serial_cl, timestamp, statement_keyspace,
                routing_statement_index=routing_statement_index,
                tablet_version_block=tablet_version_block)

        message.tracing = trace
        message.update_custom_payload(query.custom_payload)
        message.update_custom_payload(custom_payload)
        message.allow_beta_protocol_version = self.cluster.allow_beta_protocol_version

        spec_exec_plan = spec_exec_policy.new_plan(query.keyspace or self.keyspace, query) if query.is_idempotent and spec_exec_policy else None
        return ResponseFuture(
            self, message, query, timeout, metrics=self._metrics,
            prepared_statement=prepared_statement, retry_policy=retry_policy, row_factory=row_factory,
            load_balancer=load_balancing_policy, start_time=start_time, speculative_execution_plan=spec_exec_plan,
            continuous_paging_state=None, host=host, bound_result_metadata=bound_result_metadata,
            routing_token=routing_token)

    def _compute_tablet_version_block(self, query, routing_key: Optional[bytes],
                                      routing_token: Optional[Token]) -> int:
        """
        Compute the tablet_version_block byte for a BoundStatement, or for the
        routing statement of a BatchStatement.

        Always returns an int in [0, 255]. A non-token-aware query (no routing
        key) can never resolve to a tablet, so the server never version-checks
        it; we send 0 and skip the work. Otherwise, when no cached tablet is
        known for the routing key (unknown keyspace/table, vnode table, cold
        cache, or a missing token map) a random block is returned; the server
        treats that as a version miss and replies with fresh routing info.

        ``routing_key`` and ``routing_token`` are the statement's routing key and
        the ring token derived from it, both resolved once per request by the
        caller (see :meth:`_create_response_future`) and passed in so the send
        path has a single source of truth for them. ``routing_token`` is ``None``
        both when there is no routing key and when no token map was available, so
        telling those two cases apart needs the routing key as well -- taking it
        as an argument rather than re-reading ``query.routing_key`` keeps the two
        values here guaranteed to describe the same statement. For a batch, they
        describe the partition its routing statement writes.

        This is computed once per request at message construction; the value is
        connection-independent, and the serializer emits it only on connections
        that negotiated TABLETS_ROUTING_V2 (see ExecuteMessage.send_body and
        BatchMessage.send_body).
        """
        if routing_key is None:
            # Non-token-aware query: the server won't version-check it, so skip
            # generating random bits and just send 0.
            return 0

        keyspace = query.keyspace or self.keyspace
        table = query.table
        if not keyspace or not table:
            # We don't even know which table we're targeting. Don't waste
            # CPU cycles on generating a random byte.
            return 0

        if routing_token is None:
            # We're targeting a specific partition of some table,
            # so the returned routing information can still be
            # useful. Make it possible to obtain it.
            return random_tablet_version_block()

        # A single lookup: get_tablet_for_key already reports a table with no
        # cached tablets (a vnode table, or a tablet table on cold start) as
        # None, and going through the mutable cache twice would leave a window
        # for the tablet to disappear between the checks.
        tablet = self.cluster.metadata._tablets.get_tablet_for_key(keyspace, table, routing_token)
        if tablet is None or tablet.tablet_version is None:
            # A version miss on the server, which replies with fresh routing info.
            return random_tablet_version_block()

        return choose_tablet_version_block(tablet.tablet_version)

    def get_execution_profile(self, name):
        """
        Returns the execution profile associated with the provided ``name``.

        :param name: The name (or key) of the execution profile.
        """
        profiles = self.cluster.profile_manager.profiles
        try:
            return profiles[name]
        except KeyError:
            eps = [_execution_profile_to_string(ep) for ep in profiles.keys()]
            raise ValueError("Invalid execution_profile: %s; valid profiles are: %s." % (
                _execution_profile_to_string(name), ', '.join(eps)))

    def _maybe_get_execution_profile(self, ep):
        return ep if isinstance(ep, ExecutionProfile) else self.get_execution_profile(ep)

    def execution_profile_clone_update(self, ep, **kwargs):
        """
        Returns a clone of the ``ep`` profile.  ``kwargs`` can be specified to update attributes
        of the returned profile.

        This is a shallow clone, so any objects referenced by the profile are shared. This means Load Balancing Policy
        is maintained by inclusion in the active profiles. It also means updating any other rich objects will be seen
        by the active profile. In cases where this is not desirable, be sure to replace the instance instead of manipulating
        the shared object.
        """
        clone = copy(self._maybe_get_execution_profile(ep))
        for attr, value in kwargs.items():
            setattr(clone, attr, value)
        return clone

    def add_request_init_listener(self, fn, *args, **kwargs):
        """
        Adds a callback with arguments to be called when any request is created.

        It will be invoked as `fn(response_future, *args, **kwargs)` after each client request is created,
        and before the request is sent. This can be used to create extensions by adding result callbacks to the
        response future.

        `response_future` is the :class:`.ResponseFuture` for the request.

        Note that the init callback is done on the client thread creating the request, so you may need to consider
        synchronization if you have multiple threads. Any callbacks added to the response future will be executed
        on the event loop thread, so the normal advice about minimizing cycles and avoiding blocking apply (see Note in
        :meth:`.ResponseFuture.add_callbacks`.

        See `this example <https://github.com/datastax/python-driver/blob/master/examples/request_init_listener.py>`_ in the
        source tree for an example.
        """
        self._request_init_callbacks.append((fn, args, kwargs))

    def remove_request_init_listener(self, fn, *args, **kwargs):
        """
        Removes a callback and arguments from the list.

        See :meth:`.Session.add_request_init_listener`.
        """
        self._request_init_callbacks.remove((fn, args, kwargs))

    def _on_request(self, response_future):
        for fn, args, kwargs in self._request_init_callbacks:
            fn(response_future, *args, **kwargs)

    def prepare(self, query, custom_payload=None, keyspace=None):
        """
        Prepares a query string, returning a :class:`~cassandra.query.PreparedStatement`
        instance which can be used as follows::

            >>> session = cluster.connect("mykeyspace")
            >>> query = "INSERT INTO users (id, name, age) VALUES (?, ?, ?)"
            >>> prepared = session.prepare(query)
            >>> session.execute(prepared, (user.id, user.name, user.age))

        Or you may bind values to the prepared statement ahead of time::

            >>> prepared = session.prepare(query)
            >>> bound_stmt = prepared.bind((user.id, user.name, user.age))
            >>> session.execute(bound_stmt)

        Of course, prepared statements may (and should) be reused::

            >>> prepared = session.prepare(query)
            >>> for user in users:
            ...     bound = prepared.bind((user.id, user.name, user.age))
            ...     session.execute(bound)

        Alternatively, if :attr:`~.Cluster.protocol_version` is 5 or higher
        (requires Cassandra 4.0+), the keyspace can be specified as a
        parameter. This will allow you to avoid specifying the keyspace in the
        query without specifying a keyspace in :meth:`~.Cluster.connect`. It
        even will let you prepare and use statements against a keyspace other
        than the one originally specified on connection:

            >>> analyticskeyspace_prepared = session.prepare(
            ...     "INSERT INTO user_activity id, last_activity VALUES (?, ?)",
            ...     keyspace="analyticskeyspace")  # note the different keyspace

        **Important**: PreparedStatements should be prepared only once.
        Preparing the same query more than once will likely affect performance.

        `custom_payload` is a key value map to be passed along with the prepare
        message. See :ref:`custom_payload`.
        """
        message = PrepareMessage(query=query, keyspace=keyspace)
        future = ResponseFuture(self, message, query=None, timeout=self.default_timeout)
        try:
            future.send_request()
            response = future.result().one()
        except Exception:
            log.exception("Error preparing query:")
            raise

        prepared_keyspace = keyspace if keyspace else None
        prepared_statement = PreparedStatement.from_message(
            response.query_id, response.bind_metadata, response.pk_indexes, self.cluster.metadata, query, prepared_keyspace,
            self._protocol_version, response.column_metadata, response.result_metadata_id, response.is_lwt, self.cluster.column_encryption_policy)
        prepared_statement.custom_payload = future.custom_payload

        self.cluster.add_prepared(response.query_id, prepared_statement)

        if self.cluster.prepare_on_all_hosts:
            host = future._current_host
            try:
                self.prepare_on_all_hosts(prepared_statement.query_string, host, prepared_keyspace)
            except Exception:
                log.exception("Error preparing query on all hosts:")

        return prepared_statement

    def prepare_on_all_hosts(self, query, excluded_host, keyspace=None):
        """
        Prepare the given query on all hosts, excluding ``excluded_host``.
        Intended for internal use only.
        """
        futures = []
        for pool in tuple(self._pools.values()):
            host = pool.host
            if host != excluded_host and host.is_up:
                future = ResponseFuture(self, PrepareMessage(query=query, keyspace=keyspace),
                                            None, self.default_timeout)

                # we don't care about errors preparing against specific hosts,
                # since we can always prepare them as needed when the prepared
                # statement is used.  Just log errors and continue on.
                try:
                    request_id = future._query(host)
                except Exception:
                    log.exception("Error preparing query for host %s:", host)
                    continue

                if request_id is None:
                    # the error has already been logged by ResponseFuture
                    log.debug("Failed to prepare query for host %s: %r",
                              host, future._errors.get(host))
                    continue

                futures.append((host, future))

        for host, future in futures:
            try:
                future.result()
            except Exception:
                log.exception("Error preparing query for host %s:", host)

    def shutdown(self):
        """
        Close all connections.  ``Session`` instances should not be used
        for any purpose after being shutdown.
        """
        with self._lock:
            if self.is_shutdown:
                return
            else:
                self.is_shutdown = True
                pool_generations = self._pool_generations
                if pool_generations is not None:
                    pool_generations.clear()
                pool_intents = self._pool_intents
                add_completions = ()
                if pool_intents is not None:
                    add_completions = tuple(
                        getattr(intent, 'on_pool_recovered', None)
                        for intent in pool_intents.values())
                    pool_intents.clear()
                initial_connect_futures = tuple(
                    getattr(self, '_initial_connect_futures', ()))
                pool_creation_work = self._pool_creation_work or {}
                initial_connect_work = tuple(
                    pool_creation_work[future]
                    for future in initial_connect_futures
                    if future in pool_creation_work)

        for completed in add_completions:
            if completed is not None:
                try:
                    # Queue before handing off so pool completion cannot
                    # overtake the closed-slot marker in the lifecycle FIFO.
                    submitted = self.cluster._lifecycle.submit_async(
                        self.cluster.executor, completed, None)
                    if submitted is None:
                        # Rejected admission must still close the slot before
                        # cancellation can deliver its pool completion.
                        self.cluster._lifecycle.submit(completed, None)
                except Exception:
                    log.exception(
                        "Error scheduling closed-session ADD completion")

        # PYTHON-673. If shutdown was called shortly after session init, avoid
        # a race by cancelling any initial connection attempts haven't started,
        # then blocking on any that have.
        for future in initial_connect_work:
            future.cancel()
        wait_futures(initial_connect_work)

        for future in initial_connect_futures:
            _cancel_and_notify(future)
        wait_futures(initial_connect_futures)

        for pool in tuple(self._pools.values()):
            pool.shutdown()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.shutdown()

    def __del__(self):
        try:
            # Ensure all connections are closed, in case the Session object is deleted by the GC
            self.shutdown()
        except:
            # Ignore all errors. Shutdown errors can be caught by the user
            # when cluster.shutdown() is called explicitly.
            pass

    def _pool_state_locked(self, host):
        pool_generations = self._pool_generations
        if pool_generations is None:
            # Some tests construct Session instances without __init__.
            pool_generations = self._pool_generations = {}
        return pool_generations.get(host), self._pools.get(host)

    def _pool_matches_host(self, host, pool):
        # Host equality is based on host_id, so an equal replacement Host can
        # retrieve a pool created for a different object and endpoint.
        pool_state = vars(pool)
        return (pool_state.get('host', host) is host and
                pool_state.get('endpoint', host.endpoint) == host.endpoint)

    def _pool_intents_locked(self):
        pool_intents = self._pool_intents
        if pool_intents is None:
            # Some tests construct Session instances without __init__.
            pool_intents = self._pool_intents = {}
        return pool_intents

    def _submit_pool_creation_work(self, intent, creation, owner, fn):
        """Submit reserved creation work and retain its executor future."""
        completion = intent.completion
        with self._lock:
            work_future = self.submit(fn)
            add_done_callback = (
                getattr(work_future, 'add_done_callback', None)
                if work_future is not None else None)
            if callable(add_done_callback):
                work = self._pool_creation_work
                if work is None:
                    work = self._pool_creation_work = {}
                work[completion] = work_future

        if callable(add_done_callback):
            add_done_callback(partial(
                self._pool_creation_work_done, completion))
            add_done_callback(partial(creation.complete_from_work, owner))
        else:
            creation.complete_result(owner, work_future)
        return work_future

    def _pool_creation_work_done(self, completion, work_future):
        with self._lock:
            work = self._pool_creation_work
            if (work is not None and
                    work.get(completion) is work_future):
                work.pop(completion, None)

    def _claim_pool_intent_locked(self, host):
        pool_intents = self._pool_intents_locked()
        current_intent = pool_intents.get(host)
        same_host = (
            current_intent is not None and current_intent.host is host)
        pool_lifecycle_token = (
            current_intent.pool_lifecycle_token
            if same_host else object())
        completion = current_intent._completion if same_host else None
        retain_add_recovery = same_host and host._pending_host_addition
        if same_host and not retain_add_recovery:
            generation, pool = self._pool_state_locked(host)
            # Keep an active missing-slot chain through its own ADD completion.
            # Unrelated later claims still drop the completed callback.
            retain_add_recovery = (
                generation is not None and pool is None and
                current_intent._recovery_generation is generation and
                self._owns_add_recovery_locked(
                    host, current_intent, current_intent.on_pool_recovered))
        on_pool_recovered = (
            current_intent.on_pool_recovered
            if retain_add_recovery else None)
        ignored_cleanup = (
            current_intent._ignored_cleanup if same_host else None)
        creation_work = current_intent._creation_work if same_host else None
        # Pending ADD still needs the raw outcome before FIFO delivery.
        if (creation_work is not None and creation_work.done() and
                not host._pending_host_addition):
            creation_work = None
        recovery_generation = (current_intent._recovery_generation
                               if retain_add_recovery else None)
        intent = _PoolIntent(
            host, pool_lifecycle_token, completion=completion,
            on_pool_recovered=on_pool_recovered,
            ignored_cleanup=ignored_cleanup,
            creation_work=creation_work,
            recovery_generation=recovery_generation,
            recovery_schedule=(current_intent._recovery_schedule
                               if recovery_generation is not None else None))
        pool_intents[host] = intent
        return intent

    def _owns_add_recovery_locked(self, host, intent, addition):
        return (isinstance(addition, _PoolAdditionCallback) and
                addition.host is host and
                addition.lifecycle is self.cluster._lifecycle and
                intent is not None and
                ((host._pending_host_addition and
                  intent.on_pool_recovered is addition and
                  addition.is_current()) or
                 (not host._pending_host_addition and
                  host.is_up in (True, None) and
                  addition.is_completed_current())))

    def _owns_pool_generation_locked(self, host, generation,
                                     expected_pool, endpoint=_NOT_SET):
        return (not self.is_shutdown and
                not host._is_removed and
                self.cluster.metadata.get_host_by_host_id(host.host_id) is host and
                (endpoint is _NOT_SET or host.endpoint == endpoint) and
                self._pool_generations.get(host) is generation and
                self._pools.get(host) is expected_pool)

    def _stale_pool_creation_result_locked(self, attempt,
                                           ignored_intent_is_success=False):
        host = attempt.host
        with self.cluster.metadata._host_ownership_guard(host) as owns_host:
            if not owns_host:
                return False
            current_pool = self._pools.get(host)
            current_intent = self._pool_intents_locked().get(host)
            retained_pool_is_live = (
                not self.is_shutdown and
                not host._is_removed and
                current_pool is not None and
                current_pool is not attempt.expected_pool and
                not current_pool.is_shutdown and
                self._pool_matches_host(host, current_pool))
            if (retained_pool_is_live and
                    current_intent is attempt.intent):
                current_pool.host_distance = attempt.distance
            ignored_intent_owns_cleanup = (
                ignored_intent_is_success and
                not self.is_shutdown and
                not host._is_removed and
                current_intent is not None and
                current_intent is not attempt.intent and
                current_intent.distance == HostDistance.IGNORED)
            return ((self.is_shutdown and not host._is_removed) or
                    retained_pool_is_live or
                    ignored_intent_owns_cleanup)

    def _handle_pool_creation_failure(self, attempt, dispatch_failure,
                                      owning_result, retryable=True):
        host = attempt.host
        with self._lock:
            with host.lock, self.cluster.metadata._host_ownership_guard(host):
                intent = self._pool_intents_locked().get(host)
                compatible_work = (
                    intent is not None and
                    intent.pool_lifecycle_token is
                    attempt.intent.pool_lifecycle_token and
                    intent._creation_work is not None and
                    intent._creation_work is attempt.intent._creation_work and
                    intent.on_pool_recovered is
                    attempt.intent.on_pool_recovered and
                    self._owns_add_recovery_locked(
                        host, intent, intent.on_pool_recovered))
                if ((intent is not attempt.intent and not compatible_work) or
                        not attempt.owns_locked(self)):
                    return self._stale_pool_creation_result_locked(attempt)
                failure_generation = object()
                self._pool_generations[host] = failure_generation
                intent._recovery_generation = (
                    failure_generation if retryable else None)
                reservation = _lifecycle.PoolFailureReservation(
                    self, host, failure_generation, attempt.expected_pool,
                    intent, attempt.endpoint)
        # Conviction/distance callbacks can refresh topology. Retain ownership
        # in a token and recheck it atomically with DOWN admission instead of
        # holding session/host locks through arbitrary policy code.
        dispatch_failure(reservation)
        return owning_result

    def _handle_pool_intent_policy_error(self, host, intent, error):
        intent.complete_exception(error)
        # A policy error cannot discard the original creation outcome.
        if (intent.on_pool_recovered is not None and
                intent._creation_work is not None):
            self._observe_pool_creation_for_add(
                host, intent, _work_completed=intent._creation_work)
        with self._lock, host.lock:
            generation, pool = self._pool_state_locked(host)
            owns_add = (self._pool_intents.get(host) is intent and
                        self._owns_add_recovery_locked(
                            host, intent, intent.on_pool_recovered))
            if (generation is None and pool is None and owns_add and
                    intent._recovery_generation is not None):
                generation = object()
                self._pool_generations[host] = generation
                intent._recovery_generation = generation
            retry_add = (generation is not None and pool is None and
                         intent._recovery_generation is generation and
                         owns_add)
            if retry_add:
                failure = _lifecycle.PoolFailureReservation(
                    self, host, generation, None, intent, host.endpoint)
        if retry_add:
            work_completed = (intent._ignored_cleanup.new_waiter()
                              if intent._ignored_cleanup is not None
                              else intent._creation_work)
            self._recover_failed_pool_creation(
                failure, True, _work_completed=work_completed)

    def add_or_renew_pool(self, host, is_host_addition,
                          on_add_reconnection=None, _expected_state=None,
                          _expected_intent=_NOT_SET, _distance=_NOT_SET,
                          _recovery_schedule=None, _on_pool_recovered=None,
                          _add_recovery=None):
        """
        For internal use only.
        """
        if (self.cluster.allow_control_connection_query_fallback is
                ControlConnectionQueryFallback.SkipPoolCreation):
            return None

        is_direct_add = _expected_intent is _NOT_SET
        claimed_pool = _NOT_SET
        while True:
            if is_direct_add:
                with self._lock:
                    if self.is_shutdown:
                        return None
                    with (host.lock,
                          self.cluster.metadata._host_ownership_guard(host) as owns_host):
                        if host._is_removed or not owns_host:
                            removed_future = Future()
                            removed_future.set_result(False)
                            return removed_future
                        intent = self._claim_pool_intent_locked(host)
                        if _on_pool_recovered is not None:
                            if (intent.on_pool_recovered is not
                                    _on_pool_recovered):
                                intent._recovery_generation = None
                                intent._recovery_schedule = None
                            intent.on_pool_recovered = _on_pool_recovered
                        if claimed_pool is _NOT_SET:
                            claimed_pool = self._pools.get(host)
                try:
                    distance = self._profile_manager.distance(host)
                except Exception as exc:
                    self._handle_pool_intent_policy_error(host, intent, exc)
                    raise
            else:
                intent = _expected_intent
                if _on_pool_recovered is not None:
                    with self._lock:
                        if intent.on_pool_recovered is not _on_pool_recovered:
                            intent._recovery_generation = None
                            intent._recovery_schedule = None
                        intent.on_pool_recovered = _on_pool_recovered
                try:
                    if _distance is _NOT_SET:
                        distance = self._profile_manager.distance(host)
                    else:
                        distance = _distance
                except Exception as exc:
                    intent.complete_exception(exc)
                    raise

            if intent.on_pool_recovered is not None:
                self._observe_pool_creation_for_add(host, intent)

            terminal_result = _NOT_SET
            superseding_intent = None
            return_live_success = False
            return_none = False
            pool_to_shutdown = None
            with self._lock:
                if self.is_shutdown:
                    terminal_result = None
                    return_none = True
                else:
                    with (host.lock,
                          self.cluster.metadata._host_ownership_guard(host) as owns_host):
                        pool_intents = self._pool_intents_locked()
                        current_intent = pool_intents.get(host)
                        if not owns_host or host._is_removed:
                            if current_intent is intent:
                                pool_intents.pop(host, None)
                            terminal_result = False
                            return_none = not is_direct_add
                        elif current_intent is not intent:
                            same_lifecycle = (
                                current_intent is not None and
                                current_intent.pool_lifecycle_token is
                                intent.pool_lifecycle_token)
                            if not same_lifecycle:
                                terminal_result = False
                                return_none = not is_direct_add
                            else:
                                superseding_intent = current_intent
                        else:
                            current_generation, current_pool = \
                                self._pool_state_locked(host)
                            newer_pool_is_live = (
                                is_direct_add and
                                current_pool is not None and
                                current_pool is not claimed_pool and
                                not current_pool.is_shutdown and
                                self._pool_matches_host(host, current_pool))
                            if distance == HostDistance.IGNORED:
                                intent.distance = distance
                                intent._recovery_generation = object()
                                pool_host = getattr(
                                    current_pool, 'host', host)
                                pool_belongs_to_lifecycle = (
                                    current_pool is None or
                                    pool_host is host or
                                    getattr(pool_host, '_is_removed', False))
                                if pool_belongs_to_lifecycle:
                                    self._pool_generations.pop(host, None)
                                    pool_to_shutdown = \
                                        self._pools.pop(host, None)
                                    if pool_to_shutdown is not None:
                                        cleanup, cleanup_owner = \
                                            intent.reserve_ignored_cleanup()
                                terminal_result = True
                                return_none = True
                            elif newer_pool_is_live:
                                current_pool.host_distance = distance
                                terminal_result = True
                                return_live_success = True
                            elif _expected_state is not None:
                                expected_generation, expected_pool = \
                                    _expected_state
                                state_changed = (
                                    current_generation is not
                                    expected_generation or
                                    current_pool is not expected_pool)
                                if state_changed:
                                    live_pool = (
                                        current_pool is not None and
                                        not current_pool.is_shutdown and
                                        self._pool_matches_host(host, current_pool))
                                    if live_pool:
                                        current_pool.host_distance = distance
                                    terminal_result = bool(live_pool)
                                    return_none = True
                                elif (host.is_up not in (True, None) and
                                      not self._owns_add_recovery_locked(
                                          host, intent, _add_recovery)):
                                    self._pool_generations.pop(host, None)
                                    if pool_intents.get(host) is intent:
                                        pool_intents.pop(host, None)
                                    terminal_result = False
                                    return_none = True

                            if terminal_result is _NOT_SET:
                                intent.distance = distance
                                expected_pool = current_pool
                                generation = current_generation
                                if generation is None:
                                    generation = object()
                                    self._pool_generations[host] = generation
                                intent._creation_generation = generation
                                intent._creation_pool = expected_pool
                                creation = _PoolIntentCompletion()
                                creation_owner = object()
                                intent._creation_work = creation.claim(
                                    creation_owner)
                                # Required creation replaces the current
                                # cleanup dependency, not its older waiters.
                                intent._ignored_cleanup = None
                                attempt = _PoolCreationAttempt(
                                    host, generation, expected_pool, intent,
                                    distance)

            if pool_to_shutdown is not None:
                cleanup_failure = Future()

                def complete_shutdown_error(exc):
                    cleanup.complete_exception(cleanup_owner, exc)
                    intent.complete_exception(exc)
                    cleanup_failure.set_exception(exc)
                    return cleanup_failure

                try:
                    shutdown_future = self._shutdown_detached_pool(
                        pool_to_shutdown,
                        on_shutdown_error=complete_shutdown_error)
                except Exception as exc:
                    cleanup.complete_exception(cleanup_owner, exc)
                    intent.complete_exception(exc)
                    raise
                if shutdown_future is cleanup_failure:
                    return shutdown_future
                add_done_callback = getattr(
                    shutdown_future, 'add_done_callback', None)
                if callable(add_done_callback):
                    add_done_callback(partial(
                        cleanup.complete_from_work, cleanup_owner,
                        successful_result=True))
                else:
                    cleanup.complete_result(cleanup_owner, True)
            if terminal_result is not _NOT_SET:
                intent.complete_result(terminal_result)
            if return_live_success:
                retained_future = Future()
                retained_future.set_result(True)
                return retained_future
            if superseding_intent is not None:
                completion = superseding_intent.new_completion_waiter()
                if not is_direct_add and completion.done():
                    return None
                return completion
            if return_none:
                return None
            if terminal_result is not _NOT_SET:
                removed_future = Future()
                removed_future.set_result(terminal_result)
                return removed_future
            break

        def run_add_or_renew_pool():
            """Build and publish a pool while its attempt retains ownership."""
            with self._lock:
                with host.lock, self.cluster.metadata._host_ownership_guard(host):
                    if not attempt.owns_locked(self):
                        return self._stale_pool_creation_result_locked(
                            attempt, ignored_intent_is_success=True)

            connection_errors = []

            def recover_if_down_discounted(reservation, dispatched):
                if (not dispatched and attempt.expected_pool is None and
                        on_add_reconnection is None):
                    self._recover_failed_pool_creation(
                        reservation, is_host_addition, _recovery_schedule,
                        _add_recovery=_add_recovery)

            def dispatch_connection_failure(reservation):
                connection_exc = connection_errors[0]
                log.warning(
                    "Failed to create connection pool for new host %s:",
                    host, exc_info=connection_exc)
                # The host itself will still be marked down, so pass a
                # special flag to make sure the reconnector is created.
                dispatched = False
                try:
                    if on_add_reconnection is None:
                        dispatched = self.cluster.signal_connection_failure(
                            host, connection_exc, is_host_addition,
                            expect_host_to_be_down=True,
                            _pool_failure=reservation)
                    else:
                        dispatched = self.cluster.signal_connection_failure(
                            host, connection_exc, is_host_addition,
                            expect_host_to_be_down=True,
                            on_add_reconnection=on_add_reconnection,
                            _pool_failure=reservation)
                finally:
                    recover_if_down_discounted(reservation, dispatched)

            # Share the creation generation with background socket work;
            # publication below switches it to exact installed pool identity.
            ownership = _lifecycle.PoolOwnershipReservation(
                self, attempt.host, attempt.endpoint, attempt.generation,
                attempt.expected_pool)
            try:
                new_pool = HostConnection(attempt.host, attempt.distance, self,
                                          _ownership=ownership)
            except AuthenticationFailed as auth_exc:
                authentication_exc = ConnectionException(
                    str(auth_exc), endpoint=host)

                def dispatch_authentication_failure(reservation):
                    if on_add_reconnection is None:
                        self.cluster.signal_connection_failure(
                            host, authentication_exc, is_host_addition,
                            _pool_failure=reservation)
                    else:
                        self.cluster.signal_connection_failure(
                            host, authentication_exc, is_host_addition,
                            on_add_reconnection=on_add_reconnection,
                            _pool_failure=reservation)

                # Replacement aggregation uses None to distinguish a
                # non-retryable authentication failure from other falsey
                # pool-creation results.
                owning_result = (
                    None if on_add_reconnection is not None else False)
                return self._handle_pool_creation_failure(
                    attempt, dispatch_authentication_failure, owning_result,
                    retryable=False)
            except Exception as conn_exc:
                connection_errors.append(conn_exc)
                return self._handle_pool_creation_failure(
                    attempt, dispatch_connection_failure, False)

            while True:
                publish_pool = False
                stale_candidate = False
                stale_result = False
                unusable_candidate = False
                connection_required = (
                    attempt.distance != HostDistance.REMOTE or
                    self.cluster.connect_to_remote_hosts)
                # This short guard excludes membership changes, not
                # background connection creation or keyspace waits under
                # the pool work lock.
                with new_pool._membership_lock:
                    with self._lock:
                        with host.lock:
                            with new_pool._lock_usable_connection() as connected:
                                with self.cluster.metadata._host_ownership_guard(host):
                                    if (
                                        not ownership.owns_locked(new_pool) or
                                        not attempt.owns_locked(self) or
                                        (_add_recovery is not None and
                                         not self._owns_add_recovery_locked(
                                             host, attempt.intent,
                                             _add_recovery))
                                    ):
                                        stale_candidate = True
                                        stale_result = \
                                            self._stale_pool_creation_result_locked(
                                                attempt,
                                                ignored_intent_is_success=True)
                                    else:
                                        keyspace = self.keyspace
                                        if (connection_required and
                                                not connected):
                                            unusable_candidate = True
                                        elif new_pool._keyspace == keyspace:
                                            current_intent = \
                                                self._pool_intents_locked().get(host)
                                            previous = attempt.expected_pool
                                            if (current_intent is not attempt.intent and
                                                    previous is not None and
                                                    not previous.is_shutdown):
                                                new_pool.host_distance = \
                                                    previous.host_distance
                                            self._pools[host] = new_pool
                                            self._pool_generations[host] = object()
                                            # Publication ends this failure
                                            # chain, even while ADD is pending.
                                            intent = current_intent
                                            intent._recovery_generation = None
                                            intent._recovery_schedule = None
                                            if not host._pending_host_addition:
                                                (
                                                  attempt.intent._creation_work
                                                ) = None
                                            ownership.published = True
                                            ownership.expected_pool = None
                                            if connected:
                                                host._health_generation += 1
                                            publish_pool = True

                if stale_candidate:
                    log.debug(
                        "Discarding pool created after ownership changed "
                        "for host %s", host)
                    new_pool.shutdown()
                    return stale_result

                if unusable_candidate:
                    connection_errors.append(ConnectionShutdown(
                        "Pool lost its connections before publication",
                        attempt.endpoint))
                    try:
                        return self._handle_pool_creation_failure(
                            attempt, dispatch_connection_failure, False)
                    finally:
                        new_pool.shutdown()

                if publish_pool:
                    log.debug("Added pool for host %s to session", host)
                    if attempt.expected_pool:
                        attempt.expected_pool.shutdown()
                    return True

                set_keyspace_event = Event()
                errors_returned = []

                def callback(pool, errors):
                    errors_returned.extend(errors)
                    set_keyspace_event.set()

                new_pool._set_keyspace_for_all_conns(keyspace, callback)
                set_keyspace_event.wait(self.cluster.connect_timeout)
                if not set_keyspace_event.is_set() or errors_returned:
                    def dispatch_keyspace_failure(reservation):
                        log.warning(
                            "Failed setting keyspace for pool after "
                            "keyspace changed during connect: %s",
                            errors_returned)
                        dispatched = False
                        try:
                            if on_add_reconnection is None:
                                dispatched = self.cluster.on_down(
                                    host, is_host_addition,
                                    _pool_failure=reservation)
                            else:
                                dispatched = self.cluster.on_down(
                                    host, is_host_addition,
                                    expect_host_to_be_down=True,
                                    on_add_reconnection=on_add_reconnection,
                                    _pool_failure=reservation)
                        finally:
                            recover_if_down_discounted(reservation, dispatched)

                    try:
                        return self._handle_pool_creation_failure(
                            attempt, dispatch_keyspace_failure, False)
                    finally:
                        new_pool.shutdown()

        try:
            work_future = self._submit_pool_creation_work(
                attempt.intent, creation, creation_owner,
                run_add_or_renew_pool)
        except Exception as exc:
            creation.complete_exception(creation_owner, exc)
            attempt.intent.complete_exception(exc)
            raise
        if work_future is None:
            attempt.intent.complete_result(None)
            return None
        add_done_callback = getattr(
            work_future, 'add_done_callback', None)
        if not callable(add_done_callback):
            attempt.intent.complete_result(work_future)
            return work_future
        add_done_callback(attempt.intent.complete_from_work)
        return attempt.intent.completion

    def _observe_pool_creation_for_add(self, host, intent,
                                       _work_completed=None):
        """Complete the original ADD slot after its current work succeeds."""
        session_ref = weakref.ref(self)
        lifecycle = self.cluster._lifecycle
        pool_lifecycle_token = intent.pool_lifecycle_token
        observed_completion = intent._completion
        on_recovered = intent.on_pool_recovered

        def completed(completion):
            try:
                if completion.result() is not True:
                    return
            except Exception:
                return
            session = session_ref()
            if session is None:
                return
            with session._lock:
                current_intent = session._pool_intents.get(host)
                if (session.is_shutdown or current_intent is None or
                        current_intent.pool_lifecycle_token is not
                        pool_lifecycle_token or
                        current_intent._completion is not
                        observed_completion or
                        current_intent.on_pool_recovered is not on_recovered):
                    return
                pool = session._pools.get(host)
                generation = session._pool_generations.get(host)
                ignored = current_intent.distance == HostDistance.IGNORED
                if ignored:
                    if current_intent._completion.is_pending():
                        return
                    try:
                        ignored_completion = (
                            current_intent.new_completion_waiter())
                        if ignored_completion.result() is not True:
                            return
                    except Exception:
                        return
            if pool is not None or ignored:
                on_recovered(_lifecycle.PoolRecoveryReservation(
                    session, pool, generation, current_intent))

        completion = (intent.new_completion_waiter()
                      if _work_completed is None else _work_completed)
        completion.add_done_callback(partial(lifecycle.submit, completed))

    def _recover_failed_pool_creation(self, reservation, is_host_addition,
                                      schedule=None, _work_completed=None,
                                      _add_recovery=None):
        """Retry a missing pool while the failed creation owns its slot."""
        session_ref = weakref.ref(self)
        lifecycle = self.cluster._lifecycle
        host = reservation.host
        generation = reservation.generation
        failed_intent = reservation.intent
        endpoint = reservation.endpoint
        addition = (_add_recovery if _add_recovery is not None
                    else failed_intent.on_pool_recovered)
        with reservation.locked():
            if (not reservation.owns_locked() or
                    (isinstance(addition, _PoolAdditionCallback) and
                     not self._owns_add_recovery_locked(
                         host, failed_intent, addition))):
                return
            failed_intent._recovery_generation = generation
            if schedule is None:
                schedule = failed_intent._recovery_schedule
        if schedule is None:
            schedule = iter(self.cluster.reconnection_policy.new_schedule())
        with reservation.locked():
            if not reservation.owns_locked():
                return
            # Outside policy-error claims replace the intent and its timer,
            # but must keep the active chain's backoff and exhaustion count.
            failed_intent._recovery_schedule = schedule

        def can_recover_locked(session):
            if isinstance(addition, _PoolAdditionCallback):
                if not session._owns_add_recovery_locked(
                        host, failed_intent, addition):
                    return False
                if is_host_addition and host._pending_host_addition:
                    return True
            return host.is_up in (True, None)

        def recover():
            session = session_ref()
            if session is None:
                return
            failure = _lifecycle.PoolFailureReservation(
                session, host, generation, None, failed_intent, endpoint)
            with (session._lock, host.lock,
                  session.cluster.metadata._host_ownership_guard(host)):
                if (session.cluster.is_shutdown or
                        not can_recover_locked(session) or
                        not failure.owns_locked()):
                    return
                intent = session._claim_pool_intent_locked(host)
                # A current ordinary ADD may still own a down host. Its
                # intent fences creation without the up-host state gate.
                expected_state = ((generation, None)
                                  if host.is_up in (True, None) else None)
            pending = _lifecycle.PoolFailureReservation(
                session, host, generation, None, intent, endpoint)
            try:
                completion = session.add_or_renew_pool(
                    host, is_host_addition,
                    _expected_state=expected_state,
                    _expected_intent=intent, _recovery_schedule=schedule,
                    **({'_add_recovery': addition}
                       if isinstance(addition, _PoolAdditionCallback) else {}))
            except Exception:
                log.exception("Error recovering session pool for %s", host)
                session._recover_failed_pool_creation(
                    pending, is_host_addition, schedule,
                    _add_recovery=addition)
                return
            # Unstarted work never reaches its failure dispatcher.
            # Retryable failures admit recovery for their new token.
            if completion is None:
                session._recover_failed_pool_creation(
                    pending, is_host_addition, schedule,
                    _add_recovery=addition)
            else:
                def retry_completed(completed):
                    try:
                        succeeded = completed.result() is True
                    except Exception:
                        succeeded = False
                    if succeeded:
                        return
                    session._recover_failed_pool_creation(
                        pending, is_host_addition, schedule,
                        _add_recovery=addition)

                intent.new_completion_waiter().add_done_callback(
                    lambda completed: lifecycle.submit(
                        retry_completed, completed))

        def schedule_retry(completed):
            session = session_ref()
            if session is None:
                return
            failure = _lifecycle.PoolFailureReservation(
                session, host, generation, None, failed_intent, endpoint)
            if not failure.is_current():
                return
            with host.lock:
                if (session.cluster.is_shutdown or
                        not can_recover_locked(session)):
                    return
            try:
                delay = next(schedule)
            except StopIteration:
                with failure.locked():
                    if (failure.owns_locked() and
                            failed_intent._recovery_generation is generation):
                        failed_intent._recovery_generation = None
                        failed_intent._recovery_schedule = None
                log.warning(
                    "Session pool creation recovery schedule exhausted "
                    "for %s", host)
                return
            session.cluster.scheduler.schedule(
                delay, partial(lifecycle.submit, recover))

        # Public completion can settle before owning work finishes cleanup.
        # Wait on actual work or a private waiter before retrying.
        if _work_completed is None:
            _work_completed = failed_intent._creation_work
        if _work_completed is None:
            _work_completed = failed_intent.new_completion_waiter()
        _work_completed.add_done_callback(
            partial(lifecycle.submit, schedule_retry))

    def _recover_pool(self, failed_pool):
        """Retry a retired session pool when cluster DOWN was discounted.

        Keep the failed pool as the recovery token. Normal reconciliation
        fences pool creation; replacing or removing this exact pool ends
        these retries without disturbing another session's healthy pool.
        Failed creation, including authentication failure, remains retryable
        here while this session still owns the retired pool.

        Timers and completion callbacks join the lifecycle FIFO before
        reconciling pools or advancing the retry schedule.
        """
        session_ref = weakref.ref(self)
        lifecycle = self.cluster._lifecycle
        host = failed_pool.host
        with self._lock, host.lock:
            intent = self._pool_intents_locked().get(host)
            addition = (intent.on_pool_recovered
                        if intent is not None else None)
            if not self._owns_add_recovery_locked(host, intent, addition):
                addition = None
        schedule = iter(self.cluster.reconnection_policy.new_schedule())

        def current_session():
            """Find the session while this failed pool still owns recovery."""
            session = session_ref()
            if session is None:
                return None
            with session._lock, host.lock:
                if (session.is_shutdown or session.cluster.is_shutdown or
                        host._is_removed or
                        (addition is not None and
                         not session._owns_add_recovery_locked(
                             host, session._pool_intents.get(host),
                             addition)) or
                        (host.is_up not in (True, None) and
                         addition is None) or
                        session._pools.get(host) is not failed_pool or
                        not failed_pool.is_shutdown or
                        session.cluster.metadata.get_host_by_host_id(
                            host.host_id) is not host):
                    return None
            return session

        def retry(completed=None):
            """Observe completion and schedule the next configured attempt."""
            if completed is not None:
                try:
                    completed.result()
                except Exception:
                    log.debug("Session pool recovery failed for %s", host,
                              exc_info=True)
            session = current_session()
            if session is None:
                return
            try:
                delay = next(schedule)
            except StopIteration:
                log.warning(
                    "Session pool recovery schedule exhausted for %s", host)
                return
            session.cluster.scheduler.schedule(
                delay, partial(lifecycle.submit, recover))

        def recover():
            """Reconcile this host without adopting a newer pool lifecycle."""
            session = current_session()
            if session is None:
                return
            try:
                futures = session.update_created_pools(
                    hosts=(host,), _expected_pool=failed_pool,
                    _add_recovery=addition)
            except Exception:
                log.exception("Error recovering session pool for %s", host)
                retry()
                return
            if futures:
                # Reconciliation of this single host has one completion.
                for future in futures:
                    future.add_done_callback(partial(lifecycle.submit, retry))
            else:
                retry()

        # Connection return may run on a reactor or heartbeat thread. Admit
        # recovery without making that caller deliver lifecycle callbacks.
        lifecycle.submit_async(self.cluster.executor, retry)

    def _shutdown_detached_pool(self, pool, on_shutdown_error=None):
        """Close an unindexed pool even when asynchronous cleanup is rejected.

        Call outside the session and host locks: synchronous shutdown may
        wait for connection work that needs those locks.

        If submission is declined, report a synchronous shutdown failure to
        ``on_shutdown_error`` when supplied and return its result instead of
        raising it. Submission exceptions always propagate, even when fallback
        shutdown also fails.
        """
        try:
            shutdown_future = self.submit(pool.shutdown)
        except Exception:
            # The pool is no longer indexed. Close it here if shutdown
            # could not be submitted, so a retry does not lose it.
            try:
                pool.shutdown()
            except Exception:
                log.exception(
                    "Error closing pool for %s after shutdown "
                    "submission failed",
                    pool.host)
            raise
        if shutdown_future is None:
            # Session shutdown no longer sees this detached pool and
            # submit() declined its cleanup.
            try:
                pool.shutdown()
            except Exception as exc:
                if on_shutdown_error is None:
                    raise
                log.exception(
                    "Error closing detached pool for %s after shutdown "
                    "submission was declined", pool.host)
                return on_shutdown_error(exc)
        return shutdown_future

    def remove_pool(self, host):
        intent_to_fail = None
        with self._lock:
            with host.lock:
                pool_intents = self._pool_intents
                current_intent = (
                    pool_intents.get(host)
                    if pool_intents is not None else None)
                current_pool = self._pools.get(host)
                replacement_owns_intent = (
                    host._is_removed and
                    current_intent is not None and
                    current_intent.host is not host)
                replacement_owns_pool = (
                    host._is_removed and
                    current_pool is not None and
                    current_pool.host is not host)
                replacement_creation_pending = (
                    replacement_owns_intent and
                    current_intent.owns_pending_creation(
                        self._pool_generations.get(host), current_pool))

                if (pool_intents is not None and
                        not replacement_owns_intent):
                    intent_to_fail = pool_intents.pop(host, None)

                if (replacement_owns_pool or
                        replacement_creation_pending):
                    pool = None
                else:
                    pool = self._pools.pop(host, None)
                    if pool is not None or not replacement_owns_intent:
                        self._pool_generations.pop(host, None)
        if intent_to_fail is not None:
            intent_to_fail.complete_result(False)
        if pool:
            log.debug("Removed connection pool for %r", host)
            return self._shutdown_detached_pool(pool)
        else:
            return None

    def update_created_pools(self, excluded_host=None, hosts=None,
                             _expected_pool=None, _add_recovery=None):
        """
        When the set of live nodes change, the loadbalancer will change its
        mind on host distances. It might change it on the node that came/left
        but also on other nodes (for instance, if a node dies, another
        previously ignored node may be now considered).

        This method ensures that all hosts for which a pool should exist
        have one, and hosts that shouldn't don't.

        ``excluded_host`` suppresses a new attempt for a host whose pool
        creation has just failed while still reconciling all other hosts.
        ``hosts`` may freeze the metadata snapshot used for reconciliation.
        ``_expected_pool`` confines recovery to the exact failed pool, even
        when removal or replacement occurs during distance calculation.
        ``_add_recovery`` retains the original ADD authority for this recovery.

        For internal use only.
        """
        if (self.cluster.allow_control_connection_query_fallback is
                ControlConnectionQueryFallback.SkipPoolCreation):
            return set()

        with self._lock:
            if self.is_shutdown:
                return set()

        if hosts is None:
            hosts = self.cluster.metadata.all_hosts()

        futures = set()
        for host in hosts:
            if excluded_host is not None and host == excluded_host:
                continue

            with self._lock:
                if self.is_shutdown:
                    break
                with (host.lock,
                      self.cluster.metadata._host_ownership_guard(host) as owns_host):
                    owns_add_recovery = self._owns_add_recovery_locked(
                        host, self._pool_intents_locked().get(host),
                        _add_recovery)
                    if (not owns_host or host._is_removed or
                            (host._lifecycle_pending and
                             not owns_add_recovery)):
                        continue
                    if (_expected_pool is not None and
                            self._pools.get(host) is not _expected_pool):
                        continue
                    # In-flight on_add/on_up owns pool creation for a down host;
                    # superseding it would settle its result False with no retry.
                    if host.is_up is False and not owns_add_recovery and (
                            host._pending_host_addition or
                            host._currently_handling_node_up):
                        continue
                    intent = self._claim_pool_intent_locked(host)

            try:
                distance = self._profile_manager.distance(host)
            except Exception as exc:
                self._handle_pool_intent_policy_error(host, intent, exc)
                raise
            if intent.on_pool_recovered is not None:
                self._observe_pool_creation_for_add(host, intent)
            pool_to_shutdown = None
            expected_state = None
            future = None
            superseding_intent = None
            terminal_result = _NOT_SET

            with self._lock:
                if self.is_shutdown:
                    terminal_result = None
                else:
                    with (host.lock,
                          self.cluster.metadata._host_ownership_guard(host) as owns_host):
                        current_intent = \
                            self._pool_intents_locked().get(host)
                        if (not owns_host or host._is_removed or
                                (_expected_pool is not None and
                                 self._pools.get(host) is not _expected_pool)):
                            if current_intent is intent:
                                self._pool_intents_locked().pop(host, None)
                            terminal_result = False
                        elif (_add_recovery is not None and
                              not self._owns_add_recovery_locked(
                                  host, intent, _add_recovery)):
                            terminal_result = False
                        elif current_intent is not intent:
                            if (current_intent is not None and
                                    current_intent.pool_lifecycle_token is
                                    intent.pool_lifecycle_token):
                                superseding_intent = current_intent
                            else:
                                terminal_result = False

                        if (terminal_result is _NOT_SET and
                                superseding_intent is None):
                            generation, pool = self._pool_state_locked(host)
                            expected_state = generation, pool
                            intent.distance = distance

                            # We don't eagerly set is_up on previously ignored
                            # hosts. None allows attempts when an ignored host
                            # becomes eligible for a pool.
                            if distance == HostDistance.IGNORED:
                                intent._recovery_generation = object()
                                self._pool_generations.pop(host, None)
                                pool_to_shutdown = self._pools.pop(host, None)
                                if pool_to_shutdown is None:
                                    terminal_result = True
                                else:
                                    cleanup, cleanup_owner = \
                                        intent.reserve_ignored_cleanup()
                            elif pool is not None and not pool.is_shutdown:
                                pool.host_distance = distance
                                terminal_result = True
                            elif (host.is_up not in (True, None) and
                                  not self._owns_add_recovery_locked(
                                      host, intent, _add_recovery)):
                                self._pool_generations.pop(host, None)
                                if current_intent is intent:
                                    self._pool_intents_locked().pop(
                                        host, None)
                                expected_state = None
                                terminal_result = False

            if terminal_result is not _NOT_SET:
                intent.complete_result(terminal_result)
                if (distance == HostDistance.IGNORED and
                        intent._ignored_cleanup is not None):
                    future = intent.completion
            if superseding_intent is not None:
                superseding_completion = \
                    superseding_intent.new_completion_waiter()
                if not superseding_completion.done():
                    futures.add(superseding_completion)
                continue

            if pool_to_shutdown is not None:
                try:
                    work_future = self._shutdown_detached_pool(
                        pool_to_shutdown)
                except Exception as exc:
                    cleanup.complete_exception(cleanup_owner, exc)
                    intent.complete_exception(exc)
                    log.exception(
                        "Error scheduling or running ignored-pool shutdown "
                        "for %s", host)
                    cleanup_failure = Future()
                    cleanup_failure.set_exception(exc)
                    futures.add(cleanup_failure)
                    continue
                add_done_callback = getattr(
                    work_future, 'add_done_callback', None)
                if callable(add_done_callback):
                    add_done_callback(partial(
                        cleanup.complete_from_work, cleanup_owner,
                        successful_result=True))
                    future = intent.completion
                else:
                    cleanup.complete_result(cleanup_owner, True)
                    future = work_future
                intent.complete_result(True)
            elif (distance != HostDistance.IGNORED and
                  expected_state is not None and
                  (expected_state[1] is None or
                   expected_state[1].is_shutdown)):
                future = self.add_or_renew_pool(
                    host, False, _expected_state=expected_state,
                    _expected_intent=intent, _distance=distance,
                    **({'_add_recovery': _add_recovery}
                       if _add_recovery is not None else {}))

            if future:
                futures.add(future)
        return futures

    def on_down(self, host):
        """
        Called by the parent Cluster instance when a node is marked down.
        Only intended for internal use.
        """
        future = self.remove_pool(host)
        if future:
            # Queue this pool-removal completion through the lifecycle FIFO so
            # its reconciliation follows active host notifications.
            future.add_done_callback(
                lambda f: self.cluster._lifecycle.submit(self.update_created_pools))

    def on_remove(self, host, trigger_reconciliation=True):
        """Remove this host's pool and optionally reconcile remaining pools."""
        if trigger_reconciliation:
            self.on_down(host)
        else:
            self.remove_pool(host)

    def set_keyspace(self, keyspace):
        """
        Set the default keyspace for all queries made through this Session.
        This operation blocks until complete.

        On the control-connection fallback path, raises
        :class:`.InvalidRequest` if another Session is using the shared
        connection or another keyspace change is in progress.
        """
        self.execute('USE %s' % (protect_name(keyspace),))

    def _set_keyspace_for_all_pools(self, keyspace, callback):
        """
        Asynchronously sets the keyspace on all pools.  When all
        pools have set all of their connections, `callback` will be
        called with a dictionary of all errors that occurred, keyed
        by the `Host` that they occurred against.
        """
        with self._lock:
            self.keyspace = keyspace
            remaining_callbacks = set(self._pools.values())
        errors = {}

        if not remaining_callbacks:
            callback(errors)
            return

        def pool_finished_setting_keyspace(pool, host_errors):
            remaining_callbacks.remove(pool)
            if host_errors:
                errors[pool.host] = host_errors

            if not remaining_callbacks:
                callback(errors)

        for pool in tuple(self._pools.values()):
            pool._set_keyspace_for_all_conns(keyspace, pool_finished_setting_keyspace)

    def wait_for_schema_agreement(self, wait_time: Optional[float] = None,
                                  scope: SchemaAgreementScope = SchemaAgreementScope.CLUSTER) -> bool:
        """
        Wait for connected hosts in the selected scope to report the same
        schema version from ``system.local``.

        By default, the timeout for this operation is governed by
        :attr:`~.Cluster.max_schema_agreement_wait` and
        :attr:`~.Cluster.control_connection_timeout`.

        Passing ``wait_time`` here overrides
        :attr:`~.Cluster.max_schema_agreement_wait`. If provided, ``wait_time``
        must be greater than 0.

        ``scope`` determines which connected hosts participate in the check.
        Pass :attr:`SchemaAgreementScope.RACK`, :attr:`SchemaAgreementScope.DC`,
        or :attr:`SchemaAgreementScope.CLUSTER`.
        The default is :attr:`SchemaAgreementScope.CLUSTER`. ``RACK`` narrows
        the check to connected hosts in the local rack only. ``DC`` checks
        connected hosts in the local datacenter. ``CLUSTER`` queries every
        connected host across all datacenters.

        :param wait_time: Override for
            :attr:`~.Cluster.max_schema_agreement_wait`, should be positive
            number.
        :param scope: Restricts the check to connected hosts in the local rack,
            local datacenter, or whole connected cluster.
        :returns: ``True`` when the selected connected hosts agree on schema,
            otherwise ``False``.
        :raises ValueError: If ``wait_time`` is provided and is not greater
            than 0.
        :raises ValueError: If ``scope`` is not one of the schema agreement
            scope values.
        """

        if wait_time is not None and wait_time <= 0:
            raise ValueError("wait_time must be greater than 0")

        if scope not in (SchemaAgreementScope.RACK, SchemaAgreementScope.DC, SchemaAgreementScope.CLUSTER):
            raise ValueError(
                "scope must be SchemaAgreementScope.RACK, .DC, or .CLUSTER"
            )

        total_timeout = wait_time if wait_time is not None else self.cluster.max_schema_agreement_wait
        if total_timeout <= 0:
            raise ValueError("total_timeout must be greater than 0")

        deadline = time.time() + total_timeout
        schema_mismatches = None
        scope_label = 'local rack' if scope is SchemaAgreementScope.RACK else (
            'local datacenter' if scope is SchemaAgreementScope.DC else 'cluster')

        while time.time() < deadline:
            schema_mismatches = self._get_schema_mismatches_for_scope(deadline, scope)
            if schema_mismatches is None:
                return True

            log.debug("[session] Connected hosts in the %s still disagree on schema, trying again", scope_label)
            remaining = deadline - time.time()
            if remaining > 0:
                time.sleep(min(0.2, remaining))

        log.warning("[session] Connected hosts in the %s are reporting a schema disagreement: %s",
                    scope_label, schema_mismatches)
        return False

    def _get_schema_mismatches_for_scope(self, deadline: float,
                                         scope: SchemaAgreementScope) -> Optional[Dict[Any, Any]]:
        hosts = self._get_schema_agreement_hosts(scope)
        mismatches = defaultdict(list)
        errors = {}
        scope_label = 'local rack' if scope is SchemaAgreementScope.RACK else (
            'local datacenter' if scope is SchemaAgreementScope.DC else 'cluster')

        if not hosts:
            errors[scope.value] = ConnectionException(
                "No connected hosts available in the %s" % (scope_label,)
            )
            return {'unavailable': errors}

        metadata_request_timeout = self.cluster.control_connection._metadata_request_timeout
        query = maybe_add_timeout_to_query(ControlConnection._SELECT_SCHEMA_LOCAL, metadata_request_timeout)

        schema_version_futures = []
        for host in hosts:
            try:
                schema_version_future = self._query_local_schema_version(host, query, deadline)
            except Exception as exc:
                errors[host.endpoint] = exc
                continue

            schema_version_futures.append((host, schema_version_future))

        if schema_version_futures:
            # Start all host queries first, then wait for the whole batch.
            remaining = max(0.0, deadline - time.time())
            if remaining > 0:
                wait_futures([future for _, future in schema_version_futures], timeout=remaining)

            for host, future in schema_version_futures:
                if future.done():
                    try:
                        rows = future.result()
                    except Exception as exc:
                        errors[host.endpoint] = exc
                        continue

                    row = rows.one()
                    schema_version = getattr(row, "schema_version", None) if row is not None else None
                    mismatches[schema_version].append(host.endpoint)
                else:
                    errors[host.endpoint] = OperationTimedOut(last_host=host, timeout=max(0.0, deadline - time.time()))

        if len(mismatches) == 1 and None not in mismatches and not errors:
            log.debug("[session] Connected hosts in the %s agree on schema", scope_label)
            return None

        if errors:
            mismatches['unavailable'] = errors
        return dict(mismatches)

    def _get_schema_agreement_hosts(self, scope: SchemaAgreementScope) -> Tuple[Host, ...]:
        if scope is SchemaAgreementScope.RACK:
            allowed_distances = (HostDistance.LOCAL_RACK,)
        elif scope is SchemaAgreementScope.DC:
            allowed_distances = (HostDistance.LOCAL_RACK, HostDistance.LOCAL)
        else:
            allowed_distances = (HostDistance.LOCAL_RACK, HostDistance.LOCAL, HostDistance.REMOTE)

        hosts = []
        for pool in tuple(self._pools.values()):
            host = pool.host
            if (host.is_up
                    and not pool.is_shutdown
                    and self._profile_manager.distance(host) in allowed_distances):
                hosts.append(host)
        return tuple(hosts)

    def _query_local_schema_version(self, host: Host, query: str, deadline: float) -> Future:
        remaining = max(0.0, deadline - time.time())
        try:
            response_future = self.execute_async(
                query,
                timeout=self._schema_agreement_query_timeout(remaining),
                host=host,
            )
        except OperationTimedOut as timeout:
            log.debug("[session] Timed out waiting for schema version from %s: %s", host, timeout)
            raise
        except Exception as exc:
            log.debug("[session] Error querying schema version from %s: %s", host, exc)
            raise

        # execute_async returns cassandra.cluster.ResponseFuture, which does not have bulk waiting logic for it.
        # That is why _query_local_schema_version returns concurrent.futures.Future
        #  so that schema agreement logic could use concurrent.futures.wait_futures to wait on them.
        # schema_version_future is an adapter between cassandra.cluster.ResponseFuture and concurrent.futures.Future
        # to make things work
        schema_version_future = Future()

        def _set_result(result, result_future=schema_version_future, response_future=response_future):
            if result_future.done():
                return
            try:
                result_future.set_result(ResultSet(response_future, result))
            except Exception as exc:
                result_future.set_exception(exc)

        def _set_exception(exc, result_future=schema_version_future):
            if result_future.done():
                return
            result_future.set_exception(exc)

        try:
            response_future.add_callbacks(_set_result, _set_exception)
        except Exception as exc:
            log.debug("[session] Error registering schema version callback from %s: %s", host, exc)
            raise

        return schema_version_future

    def _schema_agreement_query_timeout(self, remaining: float) -> float:
        control_timeout = self.cluster.control_connection._timeout
        if control_timeout is None:
            return max(0.0, remaining)
        return max(0.0, min(control_timeout, remaining))

    def user_type_registered(self, keyspace, user_type, klass):
        """
        Called by the parent Cluster instance when the user registers a new
        mapping from a user-defined type to a class.  Intended for internal
        use only.
        """
        try:
            ks_meta = self.cluster.metadata.keyspaces[keyspace]
        except KeyError:
            raise UserTypeDoesNotExist(
                'Keyspace %s does not exist or has not been discovered by the driver' % (keyspace,))

        try:
            type_meta = ks_meta.user_types[user_type]
        except KeyError:
            raise UserTypeDoesNotExist(
                'User type %s does not exist in keyspace %s' % (user_type, keyspace))

        field_names = type_meta.field_names

        def encode(val):
            return '{ %s }' % ' , '.join('%s : %s' % (
                field_name,
                self.encoder.cql_encode_all_types(getattr(val, field_name, None))
            ) for field_name in field_names)

        self.encoder.mapping[klass] = encode

    def submit(self, fn, *args, **kwargs):
        """ Internal """
        if not self.is_shutdown:
            return self.cluster.executor.submit(fn, *args, **kwargs)

    def get_pool_state(self):
        return dict((pool.host, pool.get_state()) for pool in tuple(self._pools.values()))

    def get_pools(self):
        return self._pools.values()

    def _validate_set_legacy_config(self, attr_name, value):
        if self.cluster._config_mode == _ConfigMode.PROFILES:
            raise ValueError("Cannot set Session.%s while using Configuration Profiles. Set this in a profile instead." % (attr_name,))
        setattr(self, '_' + attr_name, value)
        self.cluster._config_mode = _ConfigMode.LEGACY


class UserTypeDoesNotExist(Exception):
    """
    An attempt was made to use a user-defined type that does not exist.

    .. versionadded:: 2.1.0
    """
    pass


class _ControlReconnectionHandler(_ReconnectionHandler):
    """
    Internal
    """

    # on_reconnection() installs the connection as the control connection,
    # so it must outlive the handler run that opened it.
    _keeps_connection = True

    def __init__(self, control_connection, scheduler, schedule):
        # The run-completed callback releases this handler's own slot. It is
        # identity-checked, so a run that finishes after another thread has
        # installed a replacement leaves that replacement alone. Anything that
        # evicts a handler must also cancel it, or the evicted one keeps
        # retrying where nothing can find it.
        _ReconnectionHandler.__init__(self, scheduler, schedule, self._release)
        self.control_connection = weakref.proxy(control_connection)
        # Remember a failed connection that caused this retry run. If the
        # finite schedule is exhausted without a reconnect trigger retained
        # from its final running attempt, the heartbeat will keep returning
        # this same object and must not restart the schedule.
        # A healthy connection may also be replaced after a topology event;
        # exhausting that attempt must not suppress recovery if the connection
        # fails later for an independent reason.
        connection = control_connection._connection
        self._failed_connection = connection \
            if connection is not None and (
                connection.is_defunct or connection.is_closed) else None
        # A reconnect trigger that arrives while an attempt is actually
        # running is normally covered by that attempt. If this turns out to be
        # the final failed attempt, though, there is no later retry to own the
        # trigger, so _release() must hand it back to reconnect().
        self._is_running = False
        self._run_generation = 0
        self._reconnect_requested = False
        # A proactive handler may be waiting while its still-healthy control
        # connection fails. Its remaining retries own the immediate recovery,
        # but the failure must receive a fresh schedule if those retries are
        # exhausted. Unlike a trigger received during a running attempt, this
        # state therefore survives every non-final handler run.
        self._new_failure_detected = False

    def run(self):
        try:
            control_connection = self.control_connection
            with control_connection._reconnection_lock:
                self._run_generation += 1
                run_generation = self._run_generation
                self._is_running = True
        except ReferenceError:
            return _ReconnectionHandler.run(self)

        try:
            _ReconnectionHandler.run(self)
        finally:
            try:
                with control_connection._reconnection_lock:
                    # A zero-delay retry may already be running on another
                    # worker. Only the invocation that most recently claimed
                    # the state may clear it.
                    if self._run_generation == run_generation:
                        self._is_running = False
            except ReferenceError:
                pass

    def try_reconnect(self):
        return self.control_connection._reconnect_internal()

    def on_reconnection(self, connection):
        try:
            # Resolving the attribute is what dereferences the weak proxy, so
            # it is bound here rather than called directly: a ReferenceError
            # raised from inside _set_new_connection() would mean the
            # connection was already adopted, and must not be closed.
            set_new_connection = self.control_connection._set_new_connection
        except ReferenceError:
            # The ControlConnection was collected while we were retrying. The
            # handler has already marked the connection as handed off, so
            # nothing else would ever close it.
            connection.close()
            return
        set_new_connection(connection)

    def on_exception(self, exc, next_delay):
        # Every reason to stop retrying is worth retrying here: an attempt
        # covers the whole query plan, so an authentication failure is a
        # failure of the host it happened to reach, not of the cluster.
        log.debug("Error trying to reconnect control connection: %r", exc)

        if next_delay is None:
            # The schedule is exhausted, so this handler will never run again.
            # Release the slot it occupies while remembering the connection
            # whose retries were exhausted. A trigger retained from this final
            # running attempt starts a fresh schedule; otherwise heartbeats for
            # the same defunct connection must not reset the finite schedule.
            self._release(exhausted=True)
        else:
            # This failure already has another scheduled attempt to own any
            # trigger that arrived while it was running.
            try:
                control_connection = self.control_connection
                with control_connection._reconnection_lock:
                    self._is_running = False
                    self._reconnect_requested = False
            except ReferenceError:
                pass

        return True

    def _release(self, exhausted=False):
        reconnect_requested = False
        try:
            control_connection = self.control_connection
            with control_connection._reconnection_lock:
                if control_connection._reconnection_handler is self:
                    control_connection._reconnection_handler = None
                    reconnect_requested = exhausted and (
                        self._reconnect_requested or
                        self._new_failure_detected)
                    self._reconnect_requested = False
                    self._new_failure_detected = False
                    if (exhausted and not reconnect_requested and
                            self._failed_connection is not None and
                            control_connection._connection is
                            self._failed_connection):
                        control_connection._reconnection_exhausted_connection = \
                            self._failed_connection
        except ReferenceError:
            pass  # our weak reference to the ControlConnection is no good

        if reconnect_requested:
            control_connection.reconnect()


def _watch_callback(obj_weakref, method_name, *args, **kwargs):
    """
    A callback handler for the ControlConnection that tolerates
    weak references.
    """
    obj = obj_weakref()
    if obj is None:
        return
    getattr(obj, method_name)(*args, **kwargs)


def _clear_watcher(conn, expiring_weakref):
    """
    Called when the ControlConnection object is about to be finalized.
    This clears watchers on the underlying Connection object.
    """
    try:
        conn.control_conn_disposed()
    except ReferenceError:
        pass


class ControlConnection(object):
    """
    Internal
    """

    _SELECT_PEERS = "SELECT peer, data_center, host_id, rack, release_version, rpc_address, schema_version, tokens FROM system.peers"
    _SELECT_PEERS_NO_TOKENS_TEMPLATE = "SELECT host_id, peer, data_center, rack, rpc_address, {nt_col_name}, release_version, schema_version FROM system.peers"
    _SELECT_LOCAL_COLUMNS = ("broadcast_address, cluster_name, data_center, host_id, "
                             "listen_address, partitioner, rack, release_version, "
                             "rpc_address, schema_version")
    _SELECT_LOCAL = "SELECT {0}, tokens FROM system.local WHERE key='local'".format(_SELECT_LOCAL_COLUMNS)
    _SELECT_LOCAL_NO_TOKENS = "SELECT {0} FROM system.local WHERE key='local'".format(_SELECT_LOCAL_COLUMNS)
    # Used only when token_metadata_enabled is set to False
    _SELECT_LOCAL_NO_TOKENS_RPC_ADDRESS = "SELECT rpc_address FROM system.local WHERE key='local'"

    _SELECT_SCHEMA_PEERS_TEMPLATE = "SELECT peer, host_id, {nt_col_name}, schema_version FROM system.peers"
    _SELECT_SCHEMA_LOCAL = "SELECT schema_version FROM system.local WHERE key='local'"

    _SELECT_PEERS_V2 = "SELECT * FROM system.peers_v2"
    _SELECT_PEERS_NO_TOKENS_V2 = "SELECT host_id, peer, peer_port, data_center, rack, native_address, native_port, release_version, schema_version FROM system.peers_v2"
    _SELECT_SCHEMA_PEERS_V2 = "SELECT host_id, peer, peer_port, native_address, native_port, schema_version FROM system.peers_v2"

    _MINIMUM_NATIVE_ADDRESS_DSE_VERSION = Version("6.0.0")

    class PeersQueryType(object):
        """internal Enum for _peers_query"""
        PEERS = 0
        PEERS_SCHEMA = 1

    _is_shutdown = False
    _timeout = None
    _protocol_version = None
    _metadata_request_timeout = None

    _schema_event_refresh_window = None
    _topology_event_refresh_window = None
    _status_event_refresh_window = None

    _schema_meta_enabled = True
    _token_meta_enabled = True
    _schema_meta_page_size = 1000

    _uses_peers_v2 = True

    # for testing purposes
    _time = time

    def __init__(self, cluster, timeout,
                 schema_event_refresh_window,
                 topology_event_refresh_window,
                 status_event_refresh_window,
                 schema_meta_enabled=True,
                 token_meta_enabled=True,
                 schema_meta_page_size=1000):
        # use a weak reference to allow the Cluster instance to be GC'ed (and
        # shutdown) since implementing __del__ disables the cycle detector
        self._cluster = weakref.proxy(cluster)
        self._connection = None
        self._pending_client_routes_refreshes = {}
        self._timeout = timeout

        self._schema_event_refresh_window = schema_event_refresh_window
        self._topology_event_refresh_window = topology_event_refresh_window
        self._status_event_refresh_window = status_event_refresh_window
        self._schema_meta_enabled = schema_meta_enabled
        self._token_meta_enabled = token_meta_enabled
        self._schema_meta_page_size = schema_meta_page_size

        self._lifecycle = self._cluster._lifecycle
        self._lock = RLock()
        self._schema_agreement_lock = Lock()

        self._reconnection_handler = None
        self._reconnection_lock = RLock()
        # A finite retry schedule may be exhausted while the heartbeat still
        # owns and returns the same defunct connection. Keep that identity so
        # heartbeat passes do not create a fresh schedule indefinitely.
        self._reconnection_exhausted_connection = None
        self._reconnect_pending = False
        # Set when reconnect() is called while an attempt is already pending.
        # If that attempt fails without installing a retry handler, its final
        # action consumes this flag by queuing one follow-up attempt.
        self._reconnect_requested = False
        # Bumped every time _reconnect_pending is raised. An attempt clears the
        # flag only while it still owns it: _set_new_connection() drops the flag
        # as the connection goes in, so a newer reconnect() can claim it before
        # the attempt that installed the connection reaches its finally clause,
        # and clearing it there would strand the attempt that newer flag owns.
        self._reconnect_pending_seq = 0
        # Bumped every time a connection is installed. _reconnect() compares it
        # across its attempt to tell whether another attempt got there first.
        self._connection_generation = 0

        self._event_schedule_times = {}

        # The first fallback Session binds application use of the shared
        # control connection to one keyspace (including None). Keeping that
        # binding stable avoids connection-level USE state leaking between
        # Sessions without adding a dispatcher to this exceptional path.
        # The binding is released once every Session holding it is gone and its
        # requests have drained, so a later Session can take it over. Response
        # callbacks keep this lock while handing one fallback request off to
        # the next; it must be re-entrant because some connections deliver a
        # response synchronously from send_msg().
        self._application_query_lock = RLock()
        self._application_keyspace = _NOT_SET
        self._application_sessions = WeakSet()
        # A new Session is provisional until one of its fallback sends
        # succeeds. Count concurrent attempts so one failure cannot discard an
        # attachment another attempt is about to confirm.
        self._application_session_claims = {}
        self._application_requests_in_flight = 0
        self._application_orphaned_requests = set()
        self._application_keyspace_change = None
        # Stream IDs can be reused before an older send finishes unwinding.
        self._application_internal_keyspace_changes = {}
        self._application_keyspace_waiters = []

    def connect(self):
        if self._is_shutdown:
            return

        self._protocol_version = self._cluster.protocol_version
        self._set_new_connection(self._reconnect_internal())

        # _set_new_connection declines to install anything once shutdown() has
        # run, so there may be no connection to ask.
        if self._connection:
            self._cluster.metadata.dbaas = self._connection._product_type == dscloud.DATASTAX_CLOUD_PRODUCT_TYPE

    def _set_new_connection(self, conn):
        """
        Adopt `conn` as the control connection, closing the one it replaces.

        Also ends any reconnection in progress: a handler parked in the slot is
        cancelled and cleared, because it would otherwise be mistaken for one
        still retrying and its next attempt would replace this connection.

        If the ControlConnection has already been shut down, `conn` is not
        installed at all -- nothing would ever use it or close it on our
        behalf, so it is closed here instead.
        """
        # Whatever put this connection in place, the reconnection is over. A
        # handler left parked in the slot would be mistaken for one still
        # retrying, and its next attempt would replace this connection.
        #
        # _reconnection_lock is held across the install so that the generation
        # bump is visible to any _reconnect() that is about to decide whether
        # another attempt beat it; releasing it first leaves a window where a
        # failing attempt reads the old generation and parks a handler over
        # this healthy connection.
        pending_routes = ()
        with self._reconnection_lock:
            if self._reconnection_handler:
                self._reconnection_handler.cancel()
                self._reconnection_handler = None

            # A connection is in place, so an error on it must be able to queue
            # a fresh attempt rather than be collapsed into the one ending here.
            self._reconnect_pending = False
            self._reconnect_requested = False

            with self._lock:
                if self._is_shutdown:
                    # shutdown() won the race, so nothing would ever use this
                    # connection or close it on our behalf.
                    old, orphan = None, conn
                else:
                    old, orphan = self._connection, None
                    self._connection = conn
                    self._reconnection_exhausted_connection = None
                    self._connection_generation += 1
                    pending_routes = tuple(
                        self._pending_client_routes_refreshes)
                    self._pending_client_routes_refreshes.clear()

        for args in pending_routes:
            self._cluster.scheduler.schedule_unique(
                0, self._handle_client_routes_refresh, *args)

        if old:
            log.debug("[control connection] Closing old connection %r, replacing with %r", old, conn)
            old.close()

        if orphan:
            log.debug("[control connection] Control connection is shut down, closing new connection %r", orphan)
            orphan.close()

    def _attach_application_session(self, keyspace, session, changing_keyspace=False):
        """Bind application use of the control connection to ``keyspace``.

        The first fallback ``Session`` takes the binding; other Sessions may
        share it while they use the same keyspace. Once every Session holding
        the binding has been shut down or collected and its fallback requests
        have drained, the binding is reclaimed and a later Session can take it
        over.

        Returns ``None`` when the binding was taken or shared, otherwise a
        message explaining the conflict.
        """
        with self._application_query_lock:
            keyspace = keyspace or None
            self._prune_application_sessions()

            other_sessions = any(
                other is not session for other in self._application_sessions)
            if self._application_keyspace_change is not None and \
                    self._application_keyspace_change[2] is not session:
                return ("Control-connection fallback is already attached; "
                        "keyspace change is in progress")
            if changing_keyspace and other_sessions:
                return "Cannot change keyspace while another Session uses control-connection fallback"
            current_connection_has_orphans = \
                self._current_connection_has_application_orphans()
            binding_is_busy = self._application_requests_in_flight or \
                current_connection_has_orphans

            # Even the Session that owns the binding cannot change it while a
            # request is active. A recovered node pool may have changed the
            # Session keyspace while an earlier control-connection USE or query
            # is still outstanding, and allowing the next fallback request to
            # rebind would put both keyspaces on the shared connection at once.
            if self._application_keyspace is not _NOT_SET and \
                    self._application_keyspace != keyspace and \
                    (other_sessions or binding_is_busy):
                return ("Control-connection fallback is already attached to "
                        "keyspace %r; cannot use it from a Session using "
                        "keyspace %r" % (self._application_keyspace, keyspace))

            if keyspace is None and not changing_keyspace:
                # Reclaiming from a gone Session cannot undo the USE it left on
                # the shared connection: CQL has no way back to "no keyspace".
                leftover = self._leftover_application_keyspace()
                if leftover is not None:
                    return ("Control-connection fallback was attached to keyspace "
                            "%r by a Session that is gone, and the shared "
                            "connection cannot be reset to no keyspace; create a "
                            "Session using keyspace %r instead" % (leftover, leftover))

            self._application_keyspace = keyspace
            self._application_sessions.add(session)
            return None

    def _begin_application_keyspace_change(self, connection, request_id, session):
        with self._application_query_lock:
            if self._application_keyspace_change is not None:
                return False
            self._application_keyspace_change = (connection, request_id, session)
            return True

    def _finish_application_keyspace_change(self, connection, request_id):
        with self._application_query_lock:
            change = self._application_keyspace_change
            if change is not None and change[:2] == (connection, request_id):
                self._application_keyspace_change = None

    def _finish_internal_keyspace_change(self, connection, request_id, change):
        with self._application_query_lock:
            key = (connection, request_id)
            if (change is None or
                    self._application_internal_keyspace_changes.get(key) is not change):
                return
            del self._application_internal_keyspace_changes[key]
            if self._application_internal_keyspace_changes:
                return
            waiters = self._application_keyspace_waiters
            self._application_keyspace_waiters = []
        for future, host, retry_context in waiters:
            if future._is_final():
                continue
            try:
                submitted = future.session.submit(
                    future._retry_task, False, host,
                    retry_context=retry_context)
            except Exception as exc:
                future._set_final_exception(exc)
            else:
                if submitted is None:
                    future._set_final_exception(ConnectionShutdown(
                        "Session shut down before changing keyspace"))

    def _discard_application_session(self, session):
        """Undo an attachment when its first fallback request was not sent."""
        with self._application_query_lock:
            self._application_session_claims.pop(session, None)
            self._application_sessions.discard(session)
            if not self._application_sessions and \
                    not self._application_requests_in_flight and \
                    not self._current_connection_has_application_orphans():
                self._application_keyspace = _NOT_SET

    def _begin_application_session_claim(self, session, new_session):
        """Track a send that can confirm a provisional Session attachment."""
        with self._application_query_lock:
            if new_session:
                self._application_session_claims[session] = 0
            if session not in self._application_session_claims:
                return None
            self._application_session_claims[session] += 1
            return session

    def _finish_application_session_claim(self, session, request_sent):
        """Confirm an attachment, or discard it after all initial sends fail."""
        if session is None:
            return
        with self._application_query_lock:
            claims = self._application_session_claims.get(session)
            if claims is None:
                return
            if request_sent:
                del self._application_session_claims[session]
            elif claims > 1:
                self._application_session_claims[session] = claims - 1
            else:
                self._discard_application_session(session)

    def _prune_application_sessions(self):
        """Drop shut-down owners after shared-connection requests have drained."""
        if self._application_requests_in_flight:
            return
        for session in tuple(self._application_sessions):
            if session.is_shutdown:
                self._application_sessions.discard(session)

    def _leftover_application_keyspace(self):
        """The keyspace a released binding left the shared connection in, if any."""
        connection = self._connection
        # A reconnect replaces the connection, and a fresh one starts out with
        # no keyspace, so the leftover USE state went away with the old one.
        if connection is None or connection.keyspace is None:
            return None
        return connection.keyspace

    def _current_connection_has_application_orphans(self):
        return any(
            connection is self._connection
            for connection, _ in self._application_orphaned_requests)

    def _get_application_keyspace(self):
        with self._application_query_lock:
            return self._application_keyspace

    def _handle_orphaned_application_response(self, connection, request_id,
                                               response):
        """Retire a timed-out fallback stream without resuming its request."""
        try:
            if isinstance(response, ResultMessage) and \
                    response.kind == RESULT_KIND_SET_KEYSPACE:
                connection.keyspace = response.new_keyspace
        finally:
            with self._application_query_lock:
                self._application_orphaned_requests.discard(
                    (connection, request_id))

    def _try_connect_to_hosts(self):
        errors = {}

        lbp = self._cluster.load_balancing_policy \
            if self._cluster._config_mode == _ConfigMode.LEGACY else self._cluster._default_load_balancing_policy

        def policy_endpoints():
            for host in lbp.make_query_plan():
                current = self._cluster.metadata.get_host_by_host_id(
                    host.host_id)
                if current is None:
                    errors["Host ID %s" % host.host_id] = ConnectionException(
                        "Host ID is not known to this cluster")
                    log.debug(
                        "[control connection] Skipping unknown host ID %s "
                        "from policy", host.host_id)
                else:
                    yield current.endpoint

        for endpoint in chain(policy_endpoints(),
                              self._cluster.endpoints_resolved):
            try:
                return (self._try_connect(endpoint), None)
            except Exception as exc:
                errors[str(endpoint)] = exc
                log.warning("[control connection] Error connecting to %s:", endpoint, exc_info=True)
            if self._is_shutdown:
                raise DriverException("[control connection] Reconnection in progress during shutdown")

        return (None, errors)

    def _reconnect_internal(self):
        """
        Tries to connect to each host in the query plan until one succeeds
        or every attempt fails. If successful, a new Connection will be
        returned.  Otherwise, :exc:`NoHostAvailable` will be raised
        with an "errors" arg mapping endpoint strings or unknown host-ID
        labels to the exceptions that prevented selection or connection.
        """
        (conn, _) = self._try_connect_to_hosts()
        if conn is not None:
            return conn

        # Try to re-resolve hostnames as a fallback when all hosts are unreachable
        self._cluster._resolve_hostnames()

        self._cluster._populate_hosts()

        (conn, errors) = self._try_connect_to_hosts()
        if conn is not None:
            return conn

        raise NoHostAvailable("Unable to connect to any servers", errors)

    def _try_connect(self, endpoint):
        """
        Creates a new Connection, registers for pushed events, and refreshes
        node/token and schema metadata.
        """
        log.debug("[control connection] Opening new connection to %s", endpoint)

        while True:
            try:
                connection = self._cluster.connection_factory(endpoint, is_control_connection=True)
                if self._is_shutdown:
                    connection.close()
                    raise DriverException("Reconnecting during shutdown")
                break
            except ProtocolVersionUnsupported as e:
                self._cluster.protocol_downgrade(endpoint, e.startup_version)
            except ProtocolException as e:
                # protocol v5 is out of beta in C* >=4.0-beta5 and is now the default driver
                # protocol version. If the protocol version was not explicitly specified,
                # and that the server raises a beta protocol error, we should downgrade.
                if not self._cluster._protocol_version_explicit and e.is_beta_protocol_error:
                    self._cluster.protocol_downgrade(endpoint, self._cluster.protocol_version)
                else:
                    raise

        log.debug("[control connection] Established new connection %r, "
                  "registering watchers and refreshing schema and topology",
                  connection)

        # Indirect way to determine if conencted to a ScyllaDB cluster, which does not support peers_v2
        # If sharding information is available, it's a ScyllaDB cluster, so do not use peers_v2 table.
        if connection.features.sharding_info is not None:
            self._uses_peers_v2 = False

        # Only ScyllaDB supports "USING TIMEOUT"
        # Sharding information signals it is ScyllaDB
        self._metadata_request_timeout = None if connection.features.sharding_info is None or not self._cluster.metadata_request_timeout \
            else datetime.timedelta(seconds=self._cluster.metadata_request_timeout)

        # use weak references in both directions
        # _clear_watcher will be called when this ControlConnection is about to be finalized
        # _watch_callback will get the actual callback from the Connection and relay it to
        # this object (after a dereferencing a weakref)
        self_weakref = weakref.ref(self, partial(_clear_watcher, weakref.proxy(connection)))
        try:
            watchers = {
                "TOPOLOGY_CHANGE": partial(_watch_callback, self_weakref, '_handle_topology_change'),
                "STATUS_CHANGE": partial(_watch_callback, self_weakref, '_handle_status_change'),
                "SCHEMA_CHANGE": partial(_watch_callback, self_weakref, '_handle_schema_change')
            }

            if self._cluster._client_routes_handler is not None:
                watchers["CLIENT_ROUTES_CHANGE"] = partial(_watch_callback, self_weakref, '_handle_client_routes_change')

            connection.register_watchers(watchers, register_timeout=self._timeout)

            if self._cluster._client_routes_handler is not None:
                self._cluster._client_routes_handler.initialize(
                    connection,
                    self._timeout)

            revision = self._lifecycle.reserve_refresh()
            sel_peers = self._get_peers_query(self.PeersQueryType.PEERS, connection)
            sel_local = self._SELECT_LOCAL if self._token_meta_enabled else self._SELECT_LOCAL_NO_TOKENS
            peers_query = QueryMessage(query=maybe_add_timeout_to_query(sel_peers, self._metadata_request_timeout),
                                       consistency_level=ConsistencyLevel.ONE)
            local_query = QueryMessage(query=maybe_add_timeout_to_query(sel_local, self._metadata_request_timeout),
                                       consistency_level=ConsistencyLevel.ONE)
            (peers_success, peers_result), (local_success, local_result) = connection.wait_for_responses(
                peers_query, local_query, timeout=self._timeout, fail_on_error=False)

            if not local_success:
                raise local_result

            if not peers_success:
                # error with the peers v2 query, fallback to peers v1
                self._uses_peers_v2 = False
                sel_peers = self._get_peers_query(self.PeersQueryType.PEERS, connection)
                peers_query = QueryMessage(query=maybe_add_timeout_to_query(sel_peers, self._metadata_request_timeout),
                                           consistency_level=ConsistencyLevel.ONE)
                peers_result = connection.wait_for_response(
                    peers_query, timeout=self._timeout)

            # Learn this connection's version before asking for columns
            # absent from older Cassandra and Scylla's system.local.
            local_rows = dict_factory(local_result.column_names,
                                      local_result.parsed_rows)
            if local_rows and local_rows[0].get('release_version'):
                local_query_with_ports = self._get_local_query(
                    connection, local_rows[0]['release_version'])
                if local_query_with_ports != sel_local:
                    try:
                        success, result = connection.wait_for_response(
                            QueryMessage(
                                query=local_query_with_ports,
                                consistency_level=ConsistencyLevel.ONE),
                            timeout=self._timeout, fail_on_error=False)
                        if not success:
                            raise result
                        local_result = result
                    except InvalidRequest:
                        # Some compatible servers report Cassandra 4+
                        # without supporting its local port columns.
                        connection._local_port_columns_supported = False
                        log.debug("[control connection] Local port columns "
                                  "are unavailable; retaining compatible "
                                  "metadata",
                                  exc_info=True)

            shared_results = (peers_result, local_result)
            self._refresh_node_list_and_token_map(
                connection, preloaded_results=shared_results, revision=revision)
            self._refresh_schema(connection, preloaded_results=shared_results, schema_agreement_wait=-1)
        except Exception:
            connection.close()
            raise

        return connection

    def reconnect(self):
        if self._is_shutdown:
            return

        # Collapse attempts that are queued but have not started yet. Without
        # this, a burst of errors queues one _reconnect() each, and every one
        # of them past the first cancels the reconnection handler the previous
        # one installed and restarts its backoff schedule.
        #
        # An in-flight reconnection handler is already retrying on its own
        # schedule, and _reconnect() would cancel it and restart that schedule
        # from its initial delay. The check lives here rather than in the
        # callers so that it covers every entry point: return_connection() is
        # driven by the heartbeat and fires once per idle_heartbeat_interval
        # for as long as the control connection stays defunct, which would
        # otherwise reset the backoff on every pass and stop it ever growing.
        # The lock is an RLock, so callers already holding it re-enter safely.
        with self._reconnection_lock:
            if self._reconnection_handler is not None:
                handler = self._reconnection_handler
                if handler._is_running:
                    handler._reconnect_requested = True

                # A handler can have been started proactively while the
                # current connection was healthy. If that connection fails
                # during the handler's backoff, the remaining proactive retry
                # still goes first, but exhaustion must hand this independent
                # failure a fresh schedule. Record it once so recurring
                # heartbeats for an already-failed connection do not extend a
                # finite schedule indefinitely.
                connection = self._connection
                if (handler._failed_connection is None and
                        connection is not None and
                        (connection.is_defunct or connection.is_closed)):
                    handler._failed_connection = connection
                    handler._new_failure_detected = True
                log.debug("[control connection] Reconnection already in progress, "
                          "not starting another one")
                return
            if self._reconnect_pending:
                log.debug("[control connection] A reconnection attempt is "
                          "already queued")
                # Do not discard this trigger. The pending attempt may fail
                # before it installs a handler that owns future retries.
                self._reconnect_requested = True
                return
            pending_seq = self._raise_reconnect_pending()

        submitted = None
        try:
            submitted = self._submit(self._reconnect)
        finally:
            if submitted is None:
                # Nothing was queued, so nothing will clear the flag. This has
                # to hold even when the submission raised, or no further
                # reconnection would ever be attempted.
                self._clear_reconnect_pending(pending_seq)

    def _raise_reconnect_pending(self):
        """
        Mark a reconnection attempt as pending and return a token identifying
        it. Only the holder of the newest token may clear the flag again.
        """
        with self._reconnection_lock:
            self._reconnect_pending = True
            self._reconnect_pending_seq += 1
            return self._reconnect_pending_seq

    def _clear_reconnect_pending(self, pending_seq):
        """
        Clear the pending flag, unless a newer attempt has claimed it since
        `pending_seq` was handed out -- that attempt is the one the flag now
        stands for, and dropping it would let a burst of errors queue several
        concurrent reconnects.
        """
        with self._reconnection_lock:
            if self._reconnect_pending_seq == pending_seq:
                self._reconnect_pending = False
                self._reconnect_requested = False

    def _finish_reconnect(self, pending_seq):
        """
        Finish an active attempt, preserving any trigger it collapsed unless
        a connection or reconnection handler now owns future work.
        """
        follow_up_seq = None
        with self._reconnection_lock:
            if self._reconnect_pending_seq != pending_seq:
                return

            if (self._is_shutdown or
                    self._reconnection_handler is not None or
                    not self._reconnect_requested):
                self._reconnect_pending = False
                self._reconnect_requested = False
                return

            # Keep the pending flag raised while handing the retained trigger
            # to the executor, so another burst still collapses into this one.
            self._reconnect_requested = False
            self._reconnect_pending_seq += 1
            follow_up_seq = self._reconnect_pending_seq

        submitted = None
        try:
            submitted = self._submit(self._reconnect)
        finally:
            if submitted is None:
                self._clear_reconnect_pending(follow_up_seq)

    def _reconnect(self):
        # _reconnect_pending stays set for as long as this attempt runs.
        # _reconnect_internal() walks the whole query plan twice with a DNS
        # re-resolution in between, which routinely outlasts
        # idle_heartbeat_interval when the cluster is unreachable; clearing the
        # flag here would let every heartbeat in that window queue another
        # attempt, each one cancelling the handler the previous one installed
        # and restarting its backoff from the initial delay.
        pending_seq = self._raise_reconnect_pending()

        with self._lock:
            generation = self._connection_generation

        log.debug("[control connection] Attempting to reconnect")
        try:
            if self._is_shutdown:
                return
            self._set_new_connection(self._reconnect_internal())
        except (NoHostAvailable, UnresolvableContactPoints):
            with self._reconnection_lock:
                if self._is_shutdown:
                    return

                with self._lock:
                    if self._connection_generation != generation:
                        # An attempt that overlapped this one installed a
                        # connection while we were failing. Parking a handler
                        # now would block every later reconnect() for the whole
                        # backoff and then replace a healthy connection.
                        log.debug("[control connection] Reconnect failed but "
                                  "another attempt succeeded, not scheduling "
                                  "retries")
                        return

                # make a retry schedule (which includes backoff)
                schedule = self._cluster.reconnection_policy.new_schedule()

                # cancel existing reconnection attempts
                if self._reconnection_handler:
                    self._reconnection_handler.cancel()

                # when a connection is successfully made, _set_new_connection
                # will be called with the new connection and will clear out
                # our _reconnection_handler
                handler = _ControlReconnectionHandler(
                    self, self._cluster.scheduler, schedule)
                self._reconnection_handler = handler
                try:
                    handler.start()
                except StopIteration:
                    # An empty schedule means that the policy permits no
                    # retries. Treat it like a finite schedule exhausted by a
                    # failed handler run so heartbeats for the same defunct
                    # connection do not start it over indefinitely.
                    handler._release(exhausted=True)
                except Exception:
                    # A handler that never started would sit in the slot
                    # forever, and reconnect() would take it for one still
                    # retrying.
                    if self._reconnection_handler is handler:
                        self._reconnection_handler = None
                    raise
        except Exception:
            log.debug("[control connection] error reconnecting", exc_info=True)
            raise
        finally:
            # The attempt is over either way: a connection is installed (the
            # flag was already cleared as it went in), a handler is parked and
            # collapses later attempts on its own, or a retained trigger queues
            # one follow-up after a failure that left no durable retry work.
            self._finish_reconnect(pending_seq)

    def _submit(self, *args, **kwargs):
        try:
            if not self._cluster.is_shutdown:
                return self._cluster.executor.submit(*args, **kwargs)
        except ReferenceError:
            pass
        return None

    def shutdown(self):
        """Stop recovery and discard events awaiting a connection."""
        # Publish shutdown while holding the same lock used to install retry
        # handlers, so a failing attempt cannot add one after cancellation.
        with self._reconnection_lock:
            with self._lock:
                if self._is_shutdown:
                    return
                self._is_shutdown = True
                log.debug("Shutting down control connection")
                connection = self._connection
                self._connection = None
                self._pending_client_routes_refreshes.clear()

            if self._reconnection_handler:
                self._reconnection_handler.cancel()

        if connection:
            connection.close()

    def refresh_schema(self, force=False, **kwargs):
        try:
            if self._connection:
                return self._refresh_schema(self._connection, force=force, **kwargs)
        except ReferenceError:
            pass  # our weak reference to the Cluster is no good
        except Exception:
            log.debug("[control connection] Error refreshing schema", exc_info=True)
            self._signal_error()
        return False

    def _refresh_schema(self, connection, preloaded_results=None, schema_agreement_wait=None, force=False, **kwargs):
        if self._cluster.is_shutdown:
            return False

        agreed = self._wait_for_schema_agreement(connection=connection,
                                                preloaded_results=preloaded_results,
                                                wait_time=schema_agreement_wait)

        if not self._schema_meta_enabled and not force:
            log.debug("[control connection] Skipping schema refresh because schema metadata is disabled")
            return False

        if not agreed:
            log.debug("Skipping schema refresh due to lack of schema agreement")
            return False

        self._cluster.metadata.refresh(
            connection,
            self._timeout,
            fetch_size=self._schema_meta_page_size,
            metadata_request_timeout=self._metadata_request_timeout,
            **kwargs)

        return True

    def refresh_node_list_and_token_map(self, force_token_rebuild=False):
        try:
            if self._connection:
                self._refresh_node_list_and_token_map(self._connection, force_token_rebuild=force_token_rebuild)
                return True
        except ReferenceError:
            pass  # our weak reference to the Cluster is no good
        except Exception:
            log.debug("[control connection] Error refreshing node list and token map", exc_info=True)
            self._signal_error()
        return False

    def _refresh_node_list_and_token_map(self, connection, preloaded_results=None,
                                         force_token_rebuild=False, revision=None):
        if revision is None:
            revision = self._lifecycle.reserve_refresh(force_token_rebuild)
        if preloaded_results:
            log.debug("[control connection] Refreshing node list and token map using preloaded results")
            peers_result = preloaded_results[0]
            local_result = preloaded_results[1]
        else:
            cl = ConsistencyLevel.ONE
            sel_peers = self._get_peers_query(self.PeersQueryType.PEERS, connection)
            if not self._token_meta_enabled:
                log.debug("[control connection] Refreshing node list without token map")
            else:
                log.debug("[control connection] Refreshing node list and token map")
            sel_local = self._get_local_query(connection)
            peers_query = QueryMessage(query=maybe_add_timeout_to_query(sel_peers, self._metadata_request_timeout),
                                       consistency_level=cl)
            local_query = QueryMessage(query=maybe_add_timeout_to_query(sel_local, self._metadata_request_timeout),
                                       consistency_level=cl)
            compatible_query = (self._SELECT_LOCAL
                                if self._token_meta_enabled
                                else self._SELECT_LOCAL_NO_TOKENS)
            if sel_local == compatible_query:
                peers_result, local_result = connection.wait_for_responses(
                    peers_query, local_query, timeout=self._timeout)
            else:
                peers_response, local_response = connection.wait_for_responses(
                    peers_query, local_query, timeout=self._timeout,
                    fail_on_error=False)
                peers_success, peers_result = peers_response
                local_success, local_result = local_response
                if not peers_success:
                    connection.defunct(peers_result)
                    raise peers_result
                if not local_success and not isinstance(local_result,
                                                        InvalidRequest):
                    connection.defunct(local_result)
                    raise local_result
                if not local_success:
                    connection._local_port_columns_supported = False
                    local_query = QueryMessage(
                        query=maybe_add_timeout_to_query(
                            compatible_query, self._metadata_request_timeout),
                        consistency_level=cl)
                    local_result = connection.wait_for_response(
                        local_query, timeout=self._timeout)

        rows = dict_factory(peers_result.column_names, peers_result.parsed_rows)
        local_row = None
        if local_result.parsed_rows:
            local_row = dict_factory(local_result.column_names,
                                     local_result.parsed_rows)[0]
            rows.insert(0, local_row)
        prepared = [(row, self._cluster.endpoint_factory.create(row))
                    for row in rows if self._is_valid_peer(row)]
        with self._lifecycle.transaction():
            if not self._lifecycle.accept_refresh(revision):
                if not self._lifecycle.closed:
                    self._bind_stale_candidate(connection, prepared, local_row)
                return
            force_token_rebuild |= self._lifecycle.force_rebuild_required(revision)
            self._apply_node_list_and_token_map(
                connection, prepared, local_row, force_token_rebuild)
            if force_token_rebuild:
                self._lifecycle.complete_token_rebuild(revision)

    def _bind_stale_candidate(self, connection, prepared, local_row):
        """Bind socket-local identity without publishing an older topology."""
        if vars(connection).get('_control_connection_host') is not None:
            return
        for row, endpoint in prepared:
            if row is not local_row:
                continue
            host_id = row.get('host_id')
            host = self._cluster.metadata.get_host_by_host_id(host_id)
            original = getattr(connection, 'original_endpoint', connection.endpoint)
            if (host is not None and not host._is_removed and
                    host.endpoint in (endpoint, original)):
                connection._control_connection_host_id = host_id
                connection._control_connection_host = host
                return
        # A candidate socket whose observed identity/route was superseded
        # must be retried, not installed against the new endpoint owner.
        raise ConnectionException("Control connection topology snapshot is stale",
                                  connection.endpoint)

    def _apply_node_list_and_token_map(
            self, connection, prepared, local_row, force_token_rebuild):
        partitioner = local_row.get('partitioner') if local_row else None
        token_map = {}
        found_host_ids = set()
        found_endpoints = set()
        if local_row:
            self._cluster.metadata.cluster_name = local_row['cluster_name']

        # Check metadata.partitioner to see if we haven't built anything yet. If
        # every node in the cluster was in the contact points, we won't discover
        # any new nodes, so we need this additional check.  (See PYTHON-90)
        should_rebuild_token_map = force_token_rebuild or self._cluster.metadata.partitioner is None
        accepted_rows = []
        for row, factory_endpoint in prepared:
            host_id = row.get("host_id")

            # Use the factory endpoint for duplicate detection even when a Unix
            # socket is retained as the route to the local host.
            if factory_endpoint in found_endpoints:
                log.warning("Found multiple hosts with the same endpoint(%s). Excluding peer %s - %s", factory_endpoint, row.get("peer"), host_id)
                continue

            if host_id in found_host_ids:
                log.warning("Found multiple hosts with the same host_id (%s). Excluding peer %s", host_id, row.get("peer"))
                continue

            found_host_ids.add(host_id)
            found_endpoints.add(factory_endpoint)
            if row is local_row:
                connection._control_connection_host_id = host_id
            existing_host = self._cluster.metadata.get_host_by_host_id(host_id)
            accepted_rows.append((row, factory_endpoint, host_id, existing_host))

        # Retire absent routes before queuing any ADD notifications. SNI and
        # client-routes endpoints include identity, so a UUID replacement need
        # not collide with its predecessor's endpoint. Policies must release
        # that predecessor's remote-host slot before classifying new hosts.
        # Same-endpoint displacement retains its atomic replacement path.
        for old_host_id, old_host in self._cluster.metadata.all_hosts_items():
            if (old_host_id not in found_host_ids and
                    old_host.endpoint not in found_endpoints):
                should_rebuild_token_map = True
                self._cluster.remove_host(
                    old_host, refresh_nodes=False, suppress_callback_errors=True)

        # Determine all moves from the same topology snapshot, then publish
        # them together. An endpoint may be released by a later row (including
        # a swap), so row-by-row replacement cannot establish ownership.
        moves = []
        for row, factory_endpoint, host_id, existing_host in accepted_rows:
            if (existing_host is None or existing_host._is_removed or
                    self._cluster.metadata.get_host_by_host_id(host_id)
                    is not existing_host):
                continue
            if (isinstance(existing_host.endpoint, UnixSocketEndPoint) and
                    not (local_row is not None and row is not local_row and
                         existing_host.endpoint == connection.original_endpoint)):
                endpoint = existing_host.endpoint
            else:
                endpoint = factory_endpoint
            if endpoint != existing_host.endpoint:
                moves.append((existing_host, endpoint,
                              row.get("data_center"), row.get("rack")))

        moving_ids = {host.host_id for host, _, _, _ in moves}
        # A stationary owner cannot release its endpoint. Prune dependent
        # moves as well, since their sources then remain occupied.
        while True:
            valid_moves = []
            for move in moves:
                owner = self._cluster.metadata.get_host(move[1])
                if (owner is None or owner.host_id in moving_ids or
                        owner.host_id not in found_host_ids):
                    valid_moves.append(move)
            valid_ids = {host.host_id for host, _, _, _ in valid_moves}
            if valid_ids == moving_ids:
                break
            moves, moving_ids = valid_moves, valid_ids

        # Owners absent from this snapshot can be retired before publication.
        for _, endpoint, _, _ in moves:
            owner = self._cluster.metadata.get_host(endpoint)
            if owner is not None and owner.host_id not in found_host_ids:
                self._cluster.remove_host(
                    owner, trigger_reconciliation=False,
                    suppress_callback_errors=True)
                should_rebuild_token_map = True

        moved_hosts = {}
        rejected_move_ids = set()
        if moves:
            try:
                replacements = self._cluster.replace_hosts_endpoints(moves)
            except _lifecycle.EndpointMoveRejected:
                log.warning(
                    "[control connection] Endpoint moves changed during refresh; skipping stale batch",
                    exc_info=True)
                # Keep each source at its current route for this snapshot.
                # Rebuild tokens from rows that still match current Hosts.
                rejected_move_ids = moving_ids.copy()
                moves = []
                moving_ids.clear()
            else:
                moved_hosts = {host.host_id: replacement
                               for (host, _, _, _), replacement in zip(moves, replacements)}
            should_rebuild_token_map = True

        # Move known hosts before adding new ones. A new host may take an
        # endpoint that a known host releases in this same topology result.
        accepted_rows.sort(key=lambda item: item[3] is None)
        for row, factory_endpoint, host_id, existing_host in accepted_rows:
            replacement = moved_hosts.get(host_id)
            if (replacement is not None and
                    (self._cluster.metadata.get_host_by_host_id(host_id)
                     is not replacement or replacement._is_removed)):
                log.debug("[control connection] Skipping stale moved host %s", host_id)
                current_host = self._cluster.metadata.get_host_by_host_id(host_id)
                tokens = row.get("tokens")
                if (current_host is not None and not current_host._is_removed and
                        partitioner and tokens and self._token_meta_enabled):
                    token_map[current_host] = tokens
                should_rebuild_token_map = True
                continue
            if (existing_host is not None and
                    host_id not in moved_hosts and
                    (self._cluster.metadata.get_host_by_host_id(host_id)
                     is not existing_host or
                     existing_host._is_removed)):
                log.debug("[control connection] Skipping stale row for host %s", host_id)
                current_host = self._cluster.metadata.get_host_by_host_id(host_id)
                tokens = row.get("tokens")
                if (current_host is not None and not current_host._is_removed and
                        partitioner and tokens and self._token_meta_enabled):
                    token_map[current_host] = tokens
                should_rebuild_token_map = True
                continue

            # Preserve an existing Host's Unix route unless this connection
            # reached a different local host through that socket.
            if (existing_host is not None and
                    isinstance(existing_host.endpoint, UnixSocketEndPoint) and
                    not (local_row is not None and row is not local_row and
                         existing_host.endpoint == connection.original_endpoint)):
                endpoint = existing_host.endpoint
            elif (existing_host is None and row is local_row and
                    isinstance(connection.original_endpoint,
                               UnixSocketEndPoint)):
                endpoint = connection.original_endpoint
            else:
                endpoint = factory_endpoint

            host = moved_hosts.get(host_id, existing_host)
            if (host is existing_host and host is not None and
                    host_id not in moving_ids and endpoint != host.endpoint):
                if host_id not in rejected_move_ids:
                    log.warning(
                        "[control connection] Retaining host %s at %s: endpoint %s remains occupied",
                        host_id, host.endpoint, endpoint)
                endpoint = host.endpoint
            endpoint_owner = self._cluster.metadata.get_host(endpoint)
            datacenter = row.get("data_center")
            rack = row.get("rack")
            reconcile_pools_on_failure = False

            if endpoint_owner is not None and endpoint_owner.host_id != host_id:
                if host is not None or endpoint_owner.host_id in found_host_ids:
                    log.warning(
                        "[control connection] Skipping host %s: endpoint %s belongs to host %s",
                        host_id, endpoint, endpoint_owner.host_id)
                    current_host = self._cluster.metadata.get_host_by_host_id(host_id)
                    tokens = row.get("tokens")
                    if (current_host is not None and not current_host._is_removed and
                            partitioner and tokens and self._token_meta_enabled):
                        token_map[current_host] = tokens
                    should_rebuild_token_map = True
                    continue
                # add_host publishes the new owner before notifying removal
                # and reconciles pools if addition fails.
                reconcile_pools_on_failure = True

            if host is not None and host.endpoint != endpoint:
                log.warning("[control connection] Skipping host %s: endpoint changed during refresh",
                            host_id)
                current_host = self._cluster.metadata.get_host_by_host_id(host_id)
                tokens = row.get("tokens")
                if (current_host is not None and not current_host._is_removed and
                        partitioner and tokens and self._token_meta_enabled):
                    token_map[current_host] = tokens
                should_rebuild_token_map = True
                continue

            if host is None:
                log.debug("[control connection] Found new host to connect to: %s", endpoint)
                try:
                    host, _ = self._cluster.add_host(
                        endpoint, datacenter=datacenter, rack=rack, signal=True,
                        refresh_nodes=False, host_id=host_id,
                        reconcile_pools_on_failure=reconcile_pools_on_failure,
                        replace_existing_id=False)
                except ValueError:
                    current_host = self._cluster.metadata.get_host_by_host_id(host_id)
                    if current_host is None or current_host.endpoint == endpoint:
                        raise
                    log.warning(
                        "[control connection] Host %s moved to %s during refresh; skipping stale row",
                        host_id, current_host.endpoint)
                    tokens = row.get("tokens")
                    if partitioner and tokens and self._token_meta_enabled:
                        token_map[current_host] = tokens
                    should_rebuild_token_map = True
                    continue
                should_rebuild_token_map = True
            else:
                should_rebuild_token_map |= self._update_location_info(host, datacenter, rack)

            host.broadcast_address = _NodeInfo.get_broadcast_address(row)
            host.broadcast_port = _NodeInfo.get_broadcast_port(row)
            host.broadcast_rpc_address = _NodeInfo.get_broadcast_rpc_address(row)
            host.broadcast_rpc_port = _NodeInfo.get_broadcast_rpc_port(row)
            host.release_version = row.get("release_version")
            host.dse_version = row.get("dse_version")
            host.dse_workload = row.get("workload")
            host.dse_workloads = row.get("workloads")

            if row is local_row:
                host.listen_address = row.get("listen_address")
                connection._control_connection_host_id = host_id
                # Keep the exact Host lifecycle reached by this socket. A
                # later endpoint move creates a new Host with the same ID.
                bound_host = vars(connection).get('_control_connection_host')
                if (bound_host is None or
                        (bound_host.host_id == host_id and
                         bound_host.endpoint == host.endpoint and
                         self._cluster.metadata.get_host_by_host_id(host_id)
                         is not bound_host)):
                    connection._control_connection_host = host

            tokens = row.get("tokens", None)
            if partitioner and tokens and self._token_meta_enabled:
                token_map[host] = tokens
            self._cluster.metadata.update_host(host, old_endpoint=endpoint)
            if (host_id not in moved_hosts and
                    getattr(host, '_endpoint_add_retry_pending', False)):
                # Query preparation in on_add can block on a slow node.
                # Keep the topology refresh moving while the scheduler runs
                # the retry through the lifecycle notification queue.
                self._cluster.scheduler.schedule_unique(
                    0, self._cluster.retry_failed_endpoint_add, host)

        for old_host_id, old_host in self._cluster.metadata.all_hosts_items():
            if (old_host_id not in found_host_ids and
                    old_host.endpoint in found_endpoints):
                should_rebuild_token_map = True
                log.debug("[control connection] Removing host not found in peers metadata: %r", old_host)
                self._cluster.remove_host(
                    old_host, refresh_nodes=False, suppress_callback_errors=True)

        log.debug("[control connection] Finished fetching ring info")
        if partitioner and should_rebuild_token_map:
            log.debug("[control connection] Rebuilding token map due to topology changes")
            self._cluster.metadata.rebuild_token_map(partitioner, token_map)

    @staticmethod
    def _is_valid_peer(row):
        broadcast_rpc = _NodeInfo.get_broadcast_rpc_address(row)
        host_id = row.get("host_id")

        if not broadcast_rpc:
            log.warning(
                "Found an invalid row for peer - missing broadcast_rpc (full row: %s). Ignoring host." %
                row)
            return False

        if not host_id:
            log.warning(
                "Found an invalid row for peer - missing host_id (broadcast_rpc: %s). Ignoring host." %
                broadcast_rpc)
            return False

        if not isinstance(host_id, uuid.UUID) or host_id.int == 0:
            log.warning(
                "Found an invalid row for peer - invalid host_id %r (broadcast_rpc: %s). Ignoring host." %
                (host_id, broadcast_rpc))
            return False

        if not row.get("data_center"):
            log.warning(
                "Found an invalid row for peer - missing data_center (broadcast_rpc: %s, host_id: %s). Ignoring host." %
                (broadcast_rpc, host_id))
            return False

        if not row.get("rack"):
            log.warning(
                "Found an invalid row for peer - missing rack (broadcast_rpc: %s, host_id: %s). Ignoring host." %
                (broadcast_rpc, host_id))
            return False

        if "tokens" in row and not row.get("tokens"):
            log.debug(
                "Found a zero-token node - tokens is None (broadcast_rpc: %s, host_id: %s). Ignoring host." %
                (broadcast_rpc, host_id))
            return False

        return True

    def _update_location_info(self, host, datacenter, rack):
        return self._lifecycle.update_location(host, datacenter, rack)

    def _delay_for_event_type(self, event_type, delay_window):
        # this serves to order processing correlated events (received within the window)
        # the window and randomization still have the desired effect of skew across client instances
        next_time = self._event_schedule_times.get(event_type, 0)
        now = self._time.time()
        if now <= next_time:
            this_time = next_time + 0.01
            delay = this_time - now
        else:
            delay = random() * delay_window
            this_time = now + delay
        self._event_schedule_times[event_type] = this_time
        return delay

    def _refresh_nodes_if_not_up(self, host):
        """
        Used to mitigate refreshes for nodes that are already known.
        Some versions of the server send superfluous NEW_NODE messages in addition to UP events.
        """
        if not host or not host.is_up:
            self.refresh_node_list_and_token_map()

    def _handle_topology_change(self, event):
        change_type = event["change_type"]
        addr, port = event["address"]
        host = self._cluster.metadata.get_host(addr, port)
        if change_type == "NEW_NODE" or change_type == "MOVED_NODE":
            if self._topology_event_refresh_window >= 0:
                delay = self._delay_for_event_type('topology_change', self._topology_event_refresh_window)
                self._cluster.scheduler.schedule_unique(delay, self._refresh_nodes_if_not_up, host)
        elif change_type == "REMOVED_NODE":
            self._cluster.scheduler.schedule_unique(0, self._cluster.remove_host, host)

    def _handle_status_change(self, event):
        change_type = event["change_type"]
        addr, port = event["address"]
        host = self._cluster.metadata.get_host(addr, port)
        if change_type == "UP":
            delay = self._delay_for_event_type('status_change', self._status_event_refresh_window)
            if host is None:
                # this is the first time we've seen the node
                self._cluster.scheduler.schedule_unique(delay, self.refresh_node_list_and_token_map)
            else:
                self._cluster.scheduler.schedule_unique(delay, self._cluster.on_up, host)
        elif change_type == "DOWN":
            # Note that there is a slight risk we can receive the event late and thus
            # mark the host down even though we already had reconnected successfully.
            # This is unlikely and will not have much consequence because we'll try reconnecting
            # right away, so we favor the detection to make the Host.is_up more accurate.
            if host is not None:
                # this will be run by the scheduler
                self._cluster.on_down(host, is_host_addition=False)

    def _handle_client_routes_change(self, event: Dict[str, Any]) -> None:
        """
        Handle CLIENT_ROUTES_CHANGE event from the server.

        This event indicates that the system.client_routes table has been updated
        and we need to refresh our route mappings.
        """
        if self._cluster._client_routes_handler is None:
            log.warning("[control connection] Received CLIENT_ROUTES_CHANGE but no handler configured")
            return

        raw_change_type = event.get("change_type")
        try:
            change_type = ClientRoutesChangeType(raw_change_type)
        except ValueError:
            log.warning("[control connection] Unknown CLIENT_ROUTES_CHANGE type: %s", raw_change_type)
            return

        connection_ids = tuple(event.get("connection_ids", []))
        host_ids = tuple(event.get("host_ids", []))

        self._cluster.scheduler.schedule_unique(
            0,
            self._handle_client_routes_refresh,
            self._timeout, change_type, connection_ids, host_ids
        )

    def _handle_client_routes_refresh(self, timeout, change_type,
                                      connection_ids, host_ids):
        """Refresh current routes or retain events for adoption."""
        try:
            with self._lock:
                if self._is_shutdown:
                    return
                connection = self._connection
                defer = (connection is None or connection.is_closed or
                         connection.is_defunct)
                if defer:
                    args = (timeout, change_type, connection_ids, host_ids)
                    # Adoption drains events without polling.
                    self._pending_client_routes_refreshes[args] = None
            if defer:
                if connection is not None:
                    # Respect exhausted retry policies during recovery.
                    self.return_connection(connection)
                return
            self._cluster._client_routes_handler.handle_client_routes_change(
                connection, timeout, change_type, connection_ids, host_ids)
        except ReferenceError:
            pass  # our weak reference to the Cluster is no good
        except Exception:
            log.debug("[control connection] Error handling CLIENT_ROUTES_CHANGE", exc_info=True)
            self._signal_error()

    def _handle_schema_change(self, event):
        if self._schema_event_refresh_window < 0:
            return
        delay = self._delay_for_event_type('schema_change', self._schema_event_refresh_window)
        self._cluster.scheduler.schedule_unique(delay, self.refresh_schema, **event)

    def wait_for_schema_agreement(self, connection=None, preloaded_results=None, wait_time=None):
        """
        Wait for schema agreement from the control connection's metadata view.

        This method is intended for internal metadata refresh flows. External
        callers should use :meth:`.Session.wait_for_schema_agreement` instead.

        The control connection observes schema agreement from its own
        perspective, which may include hosts the session is not using, and it
        may fail when the control connection itself is transiently unhealthy.
        That can produce false positives or failures that do not reflect
        whether a session can safely proceed.

        .. deprecated:: 3.30.0
           Use :meth:`.Session.wait_for_schema_agreement` instead.
        """
        warn("ControlConnection.wait_for_schema_agreement is deprecated and will be removed in 4.0. "
             "Use Session.wait_for_schema_agreement instead. "
             "This method is for internal metadata refresh use only.",
             DeprecationWarning, stacklevel=2)
        return self._wait_for_schema_agreement(connection=connection,
                                               preloaded_results=preloaded_results,
                                               wait_time=wait_time)

    def _wait_for_schema_agreement(self, connection=None, preloaded_results=None, wait_time=None):
        total_timeout = wait_time if wait_time is not None else self._cluster.max_schema_agreement_wait
        if total_timeout <= 0:
            return True

        # Each schema change typically generates two schema refreshes, one
        # from the response type and one from the pushed notification. Holding
        # a lock is just a simple way to cut down on the number of schema queries
        # we'll make.
        with self._schema_agreement_lock:
            if self._is_shutdown:
                return

            # Track whether a specific connection was requested (e.g. after DDL,
            # we must query the coordinator node). If not, we use (and can refresh)
            # the control connection.
            explicit_connection = bool(connection)
            if not connection:
                connection = self._connection

            if preloaded_results:
                log.debug("[control connection] Attempting to use preloaded results for schema agreement")

                peers_result = preloaded_results[0]
                local_result = preloaded_results[1]
                schema_mismatches = self._get_schema_mismatches(peers_result, local_result, connection.endpoint)
                if schema_mismatches is None:
                    return True

            log.debug("[control connection] Waiting for schema agreement")
            start = self._time.time()
            elapsed = 0
            cl = ConsistencyLevel.ONE
            schema_mismatches = None
            # The error of the last check, if it got no response, and the
            # endpoint of the connection which the check was sent on.
            check_error = None
            check_error_endpoint = None
            select_peers_query = self._get_peers_query(self.PeersQueryType.PEERS_SCHEMA, connection)

            while elapsed < total_timeout:
                peers_query = QueryMessage(query=maybe_add_timeout_to_query(select_peers_query, self._metadata_request_timeout),
                                           consistency_level=cl)
                local_query = QueryMessage(query=maybe_add_timeout_to_query(self._SELECT_SCHEMA_LOCAL, self._metadata_request_timeout),
                                           consistency_level=cl)
                try:
                    remaining = total_timeout - elapsed
                    timeout = min(self._timeout, remaining) if self._timeout is not None else remaining
                    peers_result, local_result = connection.wait_for_responses(
                        peers_query, local_query, timeout=timeout)
                except OperationTimedOut as timeout:
                    log.debug("[control connection] Timed out waiting for "
                              "response during schema agreement check: %s", timeout)
                    check_error = timeout
                    check_error_endpoint = connection.endpoint
                    elapsed = self._time.time() - start
                    continue
                except ConnectionShutdown as e:
                    if self._is_shutdown:
                        log.debug("[control connection] Aborting wait for schema match due to shutdown")
                        return None
                    if explicit_connection:
                        raise
                    # The control connection was closed (e.g. the node was stopped).
                    # Wait briefly and try again with whatever connection the control
                    # connection has by now (it may have reconnected to another node).
                    log.debug("[control connection] Connection closed during schema agreement "
                              "check; will retry with a new control connection")
                    check_error = e
                    check_error_endpoint = connection.endpoint
                    remaining = total_timeout - (self._time.time() - start)
                    if remaining > 0:
                        self._time.sleep(min(0.2, remaining))
                    elapsed = self._time.time() - start
                    new_conn = self._connection
                    if new_conn is not None and new_conn is not connection:
                        connection = new_conn
                        select_peers_query = self._get_peers_query(
                            self.PeersQueryType.PEERS_SCHEMA, connection)
                    continue

                check_error = None
                schema_mismatches = self._get_schema_mismatches(peers_result, local_result, connection.endpoint)
                if schema_mismatches is None:
                    return True

                log.debug("[control connection] Schemas mismatched, trying again")
                elapsed = self._time.time() - start
                remaining = total_timeout - elapsed
                if remaining > 0:
                    self._time.sleep(min(0.2, remaining))
                elapsed = self._time.time() - start

            if check_error is not None:
                log.warning("Could not check schema agreement on node %s: %s",
                            check_error_endpoint, check_error)
            else:
                log.warning("Node %s is reporting a schema disagreement: %s",
                            connection.endpoint, schema_mismatches)
            return False

    def _get_schema_mismatches(self, peers_result, local_result, local_address):
        peers_result = dict_factory(peers_result.column_names, peers_result.parsed_rows)

        versions = defaultdict(set)
        if local_result.parsed_rows:
            local_row = dict_factory(local_result.column_names, local_result.parsed_rows)[0]
            if local_row.get("schema_version"):
                versions[local_row.get("schema_version")].add(local_address)

        for row in peers_result:
            schema_ver = row.get('schema_version')
            if not schema_ver:
                continue
            host_id = row.get('host_id')
            if host_id is not None:
                peer = self._cluster.metadata.get_host_by_host_id(host_id)
            else:
                endpoint = self._cluster.endpoint_factory.create(row)
                peer = self._cluster.metadata.get_host(endpoint)
            if peer and peer.is_up is not False:
                versions[schema_ver].add(peer.endpoint)

        if len(versions) == 1:
            log.debug("[control connection] Schemas match")
            return None

        return dict((version, list(nodes)) for version, nodes in versions.items())

    def _get_host_for_connection(self, connection):
        if connection is None:
            return None

        bound_host = vars(connection).get('_control_connection_host')
        if bound_host is not None:
            current = self._cluster.metadata.get_host_by_host_id(
                bound_host.host_id)
            return bound_host if current is bound_host else None

        host_id = getattr(connection, '_control_connection_host_id', None)
        if host_id is not None:
            return self._cluster.metadata.get_host_by_host_id(host_id)

        original_endpoint = getattr(connection, 'original_endpoint', None)
        if original_endpoint is not None:
            host = self._cluster.metadata.get_host(original_endpoint)
            if host is not None:
                return host

        return self._cluster.metadata.get_host(connection.endpoint)

    def _connection_matches_host(self, connection, host):
        if connection is None:
            return False

        bound_host = vars(connection).get('_control_connection_host')
        if bound_host is not None:
            return bound_host is host

        host_id = getattr(connection, '_control_connection_host_id', None)
        if host_id is not None:
            return host_id == host.host_id

        return self._get_host_for_connection(connection) is host

    def _get_local_query(self, connection, release_version=None):
        if release_version is None:
            host = self._get_host_for_connection(connection)
            release_version = (host.release_version
                               if host is not None else None)
        columns = self._SELECT_LOCAL_COLUMNS
        try:
            supports_ports = (release_version and
                              Version(release_version).major >= 4)
        except ValueError:
            supports_ports = False
        if (supports_ports and connection.features.sharding_info is None and
                vars(connection).get('_local_port_columns_supported', True)):
            columns += ", broadcast_port, rpc_port"
        if self._token_meta_enabled:
            columns += ", tokens"
        return "SELECT {0} FROM system.local WHERE key='local'".format(columns)

    def _get_peers_query(self, peers_query_type, connection=None):
        """
        Determine the peers query to use.

        :param peers_query_type: Should be one of PeersQueryType enum.

        If _uses_peers_v2 is True, return the proper peers_v2 query (no templating).
        Else, apply the logic below to choose the peers v1 address column name:

        Given a connection:

        - find the server product version running on the connection's host,
        - use that to choose the column name for the transport address (see APOLLO-1130), and
        - use that column name in the provided peers query template.
        """
        if peers_query_type not in (self.PeersQueryType.PEERS, self.PeersQueryType.PEERS_SCHEMA):
            raise ValueError("Invalid peers query type: %s" % peers_query_type)

        if self._uses_peers_v2:
            if peers_query_type == self.PeersQueryType.PEERS:
                query = self._SELECT_PEERS_V2 if self._token_meta_enabled else self._SELECT_PEERS_NO_TOKENS_V2
            else:
                query = self._SELECT_SCHEMA_PEERS_V2
        else:
            if peers_query_type == self.PeersQueryType.PEERS and self._token_meta_enabled:
                query = self._SELECT_PEERS
            else:
                query_template = (self._SELECT_SCHEMA_PEERS_TEMPLATE
                                  if peers_query_type == self.PeersQueryType.PEERS_SCHEMA
                                  else self._SELECT_PEERS_NO_TOKENS_TEMPLATE)
                connection_host = self._get_host_for_connection(
                    connection)
                host_release_version = None if connection_host is None else connection_host.release_version
                host_dse_version = None if connection_host is None else connection_host.dse_version
                uses_native_address_query = (
                    host_dse_version and Version(host_dse_version) >= self._MINIMUM_NATIVE_ADDRESS_DSE_VERSION)

                if uses_native_address_query:
                    query = query_template.format(nt_col_name="native_transport_address")
                elif host_release_version:
                    query = query_template.format(nt_col_name="rpc_address")
                else:
                    query = self._SELECT_PEERS

        return query

    def _signal_error(self):
        with self._lock:
            if self._is_shutdown:
                return

            # If DOWN handling is dispatched, its control connection callback
            # will reconnect. Otherwise reconnect directly.
            if self._connection and self._connection.is_defunct:
                connection = self._connection
                host = self._get_host_for_connection(connection)
                if host and self._cluster.signal_connection_failure(
                        host, connection.last_error,
                        is_host_addition=False):
                    return

        # If the connection is not defunct, the host is unresolved, or DOWN
        # handling was suppressed, reconnect manually. reconnect() leaves an
        # in-flight reconnection handler alone on its own schedule.
        self.reconnect()

    def on_up(self, host):
        pass

    def on_down(self, host):

        conn = self._connection
        if not self._connection_matches_host(conn, host):
            return

        log.debug("[control connection] Control connection host (%s) is "
                  "considered down, starting reconnection", host)
        # this will result in a task being submitted to the executor to reconnect
        self.reconnect()

    def on_add(self, host, refresh_nodes=True):
        if refresh_nodes:
            self.refresh_node_list_and_token_map(force_token_rebuild=True)

    def on_remove(self, host, trigger_reconciliation=True, refresh_nodes=True):
        if not trigger_reconciliation:
            # Same-endpoint replacement reconciliation is already running on
            # either the current connection or a candidate that its caller
            # owns. Starting another reconnect here can race that candidate's
            # publication and close the newly published connection.
            return

        c = self._connection
        if self._connection_matches_host(c, host):
            log.debug("[control connection] Control connection host (%s) is being removed. Reconnecting", host)
            # refresh will be done on reconnect
            self.reconnect()
        elif refresh_nodes:
            self.refresh_node_list_and_token_map(force_token_rebuild=True)

    def get_connections(self):
        c = getattr(self, '_connection', None)
        return [c] if c else []

    def return_connection(self, connection):
        if connection is self._connection and (connection.is_defunct or connection.is_closed):
            with self._reconnection_lock:
                if connection is self._reconnection_exhausted_connection:
                    log.debug("[control connection] Reconnection schedule is "
                              "exhausted for the defunct connection")
                    return
            self.reconnect()


def _stop_scheduler(scheduler, thread):
    try:
        if not scheduler.is_shutdown:
            scheduler.shutdown()
    except ReferenceError:
        pass

    thread.join()


class _Scheduler(Thread):

    _queue = None
    _scheduled_tasks = None
    _executor = None
    is_shutdown = False

    def __init__(self, executor):
        self._queue = queue.PriorityQueue()
        self._scheduled_tasks = set()
        self._count = count()
        self._executor = executor
        self._lock = Lock()
        self._shutdown_complete = Event()
        self._shutdown_owner = None

        Thread.__init__(self, name="Task Scheduler")
        self.daemon = True
        self.start()

    def shutdown(self):
        try:
            log.debug("Shutting down Cluster Scheduler")
        except AttributeError:
            # this can happen on interpreter shutdown
            pass
        shutdown_owner = get_ident()
        with self._lock:
            if self.is_shutdown:
                if self._shutdown_complete.is_set() or \
                        self._shutdown_owner == shutdown_owner:
                    return
                wait_for_shutdown = True
            else:
                self.is_shutdown = True
                self._shutdown_owner = shutdown_owner
                wait_for_shutdown = False

        if wait_for_shutdown:
            self._shutdown_complete.wait()
            return

        try:
            self._queue.put_nowait((0, 0, None, None))
            self.join()
            self._drain_shutdown_callbacks()
        finally:
            self._shutdown_complete.set()

    def _drain_shutdown_callbacks(self):
        shutdown_callbacks = []
        with self._lock:
            while True:
                try:
                    _, _, task, on_shutdown = self._queue.get_nowait()
                except queue.Empty:
                    break
                if task is not None:
                    self._scheduled_tasks.discard(task)
                    if on_shutdown is not None:
                        shutdown_callbacks.append(on_shutdown)

        for callback in shutdown_callbacks:
            self._run_shutdown_callback(callback)

    def schedule(self, delay, fn, *args, **kwargs):
        return self._insert_task(delay, (fn, args, tuple(kwargs.items())))

    def schedule_with_shutdown(self, delay, on_shutdown, fn, *args, **kwargs):
        """Schedule a task and notify it if shutdown prevents it from running."""
        return self._insert_task(
            delay, (fn, args, tuple(kwargs.items())), on_shutdown=on_shutdown)

    def schedule_unique(self, delay, fn, *args, **kwargs):
        task = (fn, args, tuple(kwargs.items()))
        if task not in self._scheduled_tasks:
            self._insert_task(delay, task)
        else:
            log.debug("Ignoring schedule_unique for already-scheduled task: %r", task)

    def _insert_task(self, delay, task, on_shutdown=None):
        with self._lock:
            if not self.is_shutdown:
                run_at = time.time() + delay
                self._scheduled_tasks.add(task)
                self._queue.put_nowait(
                    (run_at, next(self._count), task, on_shutdown))
                return True

        if on_shutdown is not None:
            self._run_shutdown_callback(on_shutdown)
        try:
            log.debug("Ignoring scheduled task after shutdown: %r", task)
        except AttributeError:
            # this can happen on interpreter shutdown
            pass
        return False

    @staticmethod
    def _run_shutdown_callback(callback):
        try:
            callback()
        except Exception:
            try:
                log.exception("Scheduled task shutdown callback failed")
            except AttributeError:
                # this can happen on interpreter shutdown
                pass

    def run(self):
        while True:
            if self.is_shutdown:
                return

            try:
                while True:
                    run_at, i, task, on_shutdown = self._queue.get(block=True, timeout=None)
                    task_to_submit = None
                    stop = False
                    with self._lock:
                        if self.is_shutdown:
                            stop = True
                            if task is not None:
                                # Leave shutdown callbacks to shutdown(), after
                                # this thread has stopped. Running one here can
                                # deadlock if it re-enters scheduler shutdown
                                # while the shutdown owner is joining us.
                                self._queue.put_nowait(
                                    (run_at, i, task, on_shutdown))
                        elif run_at <= time.time():
                            self._scheduled_tasks.discard(task)
                            task_to_submit = task
                        else:
                            self._queue.put_nowait((run_at, i, task, on_shutdown))

                    if stop:
                        return
                    if task_to_submit is not None:
                        fn, args, kwargs = task_to_submit
                        future = self._executor.submit(
                            fn, *args, **dict(kwargs))
                        future.add_done_callback(self._log_if_failed)
                    else:
                        break
            except queue.Empty:
                pass

            time.sleep(0.1)

    def _log_if_failed(self, future):
        exc = future.exception()
        if exc:
            log.warning(
                "An internally scheduled tasked failed with an unhandled exception:",
                exc_info=exc)


def refresh_schema_and_set_result(control_conn, response_future, connection, **kwargs):
    try:
        log.debug("Refreshing schema in response to schema change. "
                  "%s", kwargs)
        response_future.is_schema_agreed = control_conn._refresh_schema(connection, **kwargs)
    except Exception:
        log.exception("Exception refreshing schema in response to schema change:")
        response_future.session.submit(control_conn.refresh_schema, **kwargs)
    finally:
        response_future._set_final_result(None)


# State retained by one policy retry, including its internal USE/PREPARE work.
_RetryContext = namedtuple(
    '_RetryContext', 'reuse_connection host error page_generation message',
    defaults=(None,))


class ResponseFuture(object):
    """
    An asynchronous response delivery mechanism that is returned from calls
    to :meth:`.Session.execute_async()`.

    There are two ways for results to be delivered:
     - Synchronously, by calling :meth:`.result()`
     - Asynchronously, by attaching callback and errback functions via
       :meth:`.add_callback()`, :meth:`.add_errback()`, and
       :meth:`.add_callbacks()`.
    """

    query = None
    """
    The :class:`~.Statement` instance that is being executed through this
    :class:`.ResponseFuture`.
    """

    is_schema_agreed = True
    """
    For DDL requests, this may be set ``False`` if the schema agreement poll after the response fails.

    Always ``True`` for non-DDL requests.
    """

    request_encoded_size = None
    """
    Size of the request message sent
    """

    coordinator_host = None
    """
    The host from which we received a response
    """

    attempted_hosts = None
    """
    A list of hosts tried, including all speculative executions, retries, and pages
    """

    session = None
    row_factory = None
    message = None
    default_timeout = None

    _retry_policy = None
    _profile_manager = None

    _req_id = None
    _final_result = _NOT_SET
    _col_names = None
    _col_types = None
    _final_exception = None
    _query_traces = None
    _callbacks = None
    _errbacks = None
    _current_host = None
    _connection = None
    _request_pool = None
    _request_callback = None
    _query_retries = 0
    _start_time = None
    _metrics = None
    _paging_state = None
    _custom_payload = None
    _warnings = None
    _timer = None
    # Set when the timeout fired before any request was sent (no connection
    # yet). From then on _query() must not send: the deadline has passed.
    _timeout_before_send = False
    _protocol_handler = ProtocolHandler
    _spec_execution_plan = NoSpeculativeExecutionPlan()
    _continuous_paging_session = None
    _host = None
    _control_connection_query_attempted = False
    _control_connection_query_socket = None
    _TABLET_ROUTING_CTYPE = None
    _TABLET_ROUTING_V2_CTYPE = None
    _bound_result_metadata = None

    _warned_timeout = False

    def __init__(self, session, message, query, timeout, metrics=None, prepared_statement=None,
                 retry_policy=RetryPolicy(), row_factory=None, load_balancer=None, start_time=None,
                 speculative_execution_plan=None, continuous_paging_state=None, host=None,
                 bound_result_metadata=_NOT_SET, routing_token=None):
        self.session = session
        # TODO: normalize handling of retry policy and row factory
        self.row_factory = row_factory or session.row_factory
        self._load_balancer = load_balancer or session.cluster._default_load_balancing_policy
        self.message = message
        self.query = query
        self.timeout = timeout
        self._retry_policy = retry_policy
        self._metrics = metrics
        self.prepared_statement = prepared_statement
        # Metadata snapshotted alongside the message's result_metadata_id at construction
        # time (see Session._create_response_future). Decoding a skip_meta response uses
        # this so the metadata decoded-with always pairs with the id the message sent,
        # even if a concurrent METADATA_CHANGED replaces the prepared statement's cache in
        # between. Defaults to [] for unprepared statements (no cached metadata).
        self._bound_result_metadata = [] if bound_result_metadata is _NOT_SET else bound_result_metadata
        self._callback_lock = Lock()
        # Makes the timeout's "no connection yet" decision and send admission
        # (flag check + _connection assignment) atomic. Page publication also
        # takes it under _callback_lock so admission cannot read mixed pages.
        # The timeout takes it alone, and send admission takes it while
        # holding its connection or control-connection lock.
        self._send_admission_lock = Lock()
        self._start_time = start_time or time.time()
        self._host = host
        self._routing_token = routing_token
        self._control_connection_query_attempted = False
        self._page_generation = 0
        self._retry_aborted = False
        self._spec_execution_plan = speculative_execution_plan or self._spec_execution_plan
        self.query_plan = self._make_query_plan()
        self._event = Event()
        self._errors = {}
        self._callbacks = []
        self._errbacks = []
        # Maps fallback (connection, request id) pairs to the callback this
        # future installed. Request ids may be reused as soon as a response
        # callback returns, while the future can remain pending for a retry,
        # reprepare, or schema agreement. Keep the callback identity as well as
        # the id so a later timeout cannot detach an unrelated request that
        # reused the same stream.
        self._control_connection_requests = {}
        self._control_connection_keyspace_change = None
        self.attempted_hosts = []
        self._start_timer()
        self._continuous_paging_state = continuous_paging_state

    @property
    def _time_remaining(self):
        if self.timeout is None:
            return None
        return (self._start_time + self.timeout) - time.time()

    def _start_timer(self, page_generation=None):
        if page_generation is None:
            page_generation = self._page_generation
        with self._send_admission_lock:
            if (page_generation != self._page_generation or self._is_final() or
                    self._timer is not None):
                return
            spec_delay = self._spec_execution_plan.next_execution(self._current_host)
            if spec_delay >= 0:
                if self._time_remaining is None or self._time_remaining > spec_delay:
                    self._create_timer(spec_delay, self._on_speculative_execute,
                                       page_generation)
                    return
            if self._time_remaining is not None:
                self._create_timer(self._time_remaining, self._on_timeout,
                                   page_generation)

    def _create_timer(self, delay, callback, page_generation):
        # Caller holds admission. Retain the page that admitted this work.
        self._timer = self.session.cluster.connection_class.create_timer(
            delay, partial(callback, page_generation=page_generation))

    def _cancel_timer(self):
        if self._timer:
            self._timer.cancel()

    def _on_timeout(self, _attempts=0, page_generation=None):
        """
        Called when the request associated with this ResponseFuture times out.

        This function may reschedule itself. The ``_attempts`` parameter tracks
        the number of times this has happened. This parameter should only be
        set in those cases, where ``_on_timeout`` reschedules itself.
        """
        # PYTHON-853: for short timeouts, we sometimes race with our __init__
        # and fire before any send has set _connection. Record that the
        # timeout fired (_timeout_before_send). Send admission checks the flag
        # under the same lock, so no send can publish _connection after this:
        # a send already in progress gives its borrowed stream back, and
        # send_request() then times the request out itself. The rescheduled
        # call is only a backstop that times the request out if nothing else
        # has; it no longer waits for a connection to orphan. If admission
        # won the lock first, _connection is set and this branch is skipped.
        if page_generation is None:
            page_generation = self._page_generation
        with self._send_admission_lock:
            if page_generation != self._page_generation or self._is_final():
                return
            connection = self._connection
            defer = self._connection is None and _attempts < 3 and \
                not self._timeout_before_send
            if defer:
                self._timeout_before_send = True
                self._create_timer(
                    0.01, partial(self._on_timeout, _attempts=_attempts + 1),
                    page_generation)
                return

        conn_in_flight = None
        if connection is not None:
            control_connection_request = connection.is_control_connection
            if control_connection_request:
                self._orphan_control_connection_request(
                    connection, None, page_generation=page_generation)
            pool = None
            try:
                # A completed fallback stream may already have been reused by
                # control traffic while this future waits for follow-up work.
                # _orphan_control_connection_request() verifies ownership; if
                # it does not own the stream, leave the current request alone.
                if not control_connection_request:
                    retry_timeout = False
                    with connection.lock:
                        with self._send_admission_lock:
                            if page_generation != self._page_generation or self._is_final():
                                return
                            if self._connection is not connection:
                                retry_timeout = True
                            else:
                                request_id = self._req_id
                                request = connection._requests[request_id]
                                callback = request[0] if isinstance(request, tuple) else request
                                # A completed attempt's stream may already belong
                                # to another future while this one waits to retry.
                                owns_request = (self._request_callback is None or
                                                callback is self._request_callback())
                                if owns_request:
                                    pool = self._request_pool
                                    connection._requests.pop(request_id)
                                    if (pool and not pool.is_shutdown) or \
                                            connection.is_control_connection:
                                        connection.orphaned_request_ids.add(request_id)
                                        if len(connection.orphaned_request_ids) >= \
                                                connection.orphaned_threshold:
                                            connection.orphaned_threshold_reached = True
                    if retry_timeout:
                        self._on_timeout(_attempts, page_generation=page_generation)
                        return
            # PYTHON-1044
            # This request might have been removed from the connection after the latter was defunct by heartbeat.
            # We should still raise OperationTimedOut to reject the future so that the main event thread will not
            # wait for it endlessly
            except KeyError:
                if not self.is_schema_agreed:
                    # The request was also removed when its response arrived:
                    # a schema change result, which now waits for schema
                    # agreement. Report that instead of a defunct connection.
                    errors = self._schema_agreement_timeout_errors()
                else:
                    key = "Connection defunct by heartbeat"
                    errors = {key: "Client request timeout. See Session.execute[_async](timeout)"}
                self._set_final_exception(OperationTimedOut(errors, self._current_host,
                                                            timeout=self.timeout,
                                                            in_flight=connection.in_flight),
                                          page_generation=page_generation)
                return

            # Capture connection stats before pool.return_connection() can alter state
            conn_in_flight = connection.in_flight

            # Fallback requests never belong to a Session pool. A pool may
            # recover while the future waits for retry/schema work, but the
            # completed fallback stream must not be returned through that pool.
            if pool and not pool.is_shutdown:
                # Do not return the stream ID to the pool yet. We cannot reuse it
                # because the node might still be processing the query and will
                # return a late response to that query - if we used such stream
                # before the response to the previous query has arrived, the new
                # query could get a response from the old query
                pool.return_connection(connection, stream_was_orphaned=True)

        errors = self._errors
        if not errors:
            if self.is_schema_agreed:
                if self._current_host is None:
                    key = 'no host queried before timeout'
                elif self._connection is not None and self._connection.is_control_connection:
                    control_host = self.session.cluster.get_control_connection_host()
                    key = str(control_host.endpoint) if control_host is not None else str(self._connection.endpoint)
                else:
                    # The fallback records the bare endpoint when the control
                    # host is unknown, and may be refused before it sends.
                    key = str(getattr(self._current_host, 'endpoint',
                                      self._current_host))
                errors = {key: "Client request timeout. See Session.execute[_async](timeout)"}
            else:
                errors = self._schema_agreement_timeout_errors()

        self._set_final_exception(OperationTimedOut(errors, self._current_host,
                                                    timeout=self.timeout,
                                                    in_flight=conn_in_flight),
                                  page_generation=page_generation)

    def _schema_agreement_timeout_errors(self):
        connection = self.session.cluster.control_connection._connection
        host = str(connection.endpoint) if connection else 'unknown'
        return {host: "Request timed out while waiting for schema agreement. See Session.execute[_async](timeout) and Cluster.max_schema_agreement_wait."}

    def _on_speculative_execute(self, page_generation=None):
        if page_generation is None:
            page_generation = self._page_generation
        with self._send_admission_lock:
            if page_generation != self._page_generation or self._is_final():
                return
            self._timer = None
        if not self._event.is_set():

            # Check the deadline before the PYTHON-836 guard below. That guard
            # only exists to keep speculative queries from running ahead of the
            # main thread's first query; it must not swallow an expired client
            # timeout. The driver's own USE on the control-connection fallback
            # path is sent with record_attempt=False, so attempted_hosts stays
            # empty for its whole round trip - and if that USE keeps failing and
            # retrying, the 0.01s reschedule below would spin forever instead of
            # ever timing the request out.
            if self._time_remaining is not None and self._time_remaining <= 0:
                self._on_timeout(page_generation=page_generation)
                return

            # PYTHON-836, the speculative queries must be after
            # the query is sent from the main thread, otherwise the
            # query from the main thread may raise NoHostAvailable
            # if the _query_plan has been exhausted by the speculative queries.
            # This also prevents a race condition accessing the iterator.
            # We reschedule this call until the main thread has succeeded
            # making a query
            if not self.attempted_hosts:
                with self._send_admission_lock:
                    if page_generation == self._page_generation and not self._is_final():
                        self._create_timer(0.01, self._on_speculative_execute,
                                           page_generation)
                return

            self.send_request(error_no_hosts=False, is_speculative=True,
                              page_generation=page_generation)
            self._start_timer(page_generation=page_generation)

    def _make_query_plan(self):
        # set the query_plan according to the load balancing policy,
        # or to the explicit host target if set
        if self._host:
            # returning a single value effectively disables retries
            return iter([self._host])
        else:
            # convert the list/generator/etc to an iterator so that subsequent
            # calls to send_request (which retries may do) will resume where
            # they last left off
            return iter(self._load_balancer.make_query_plan(self.session.keyspace, self.query))

    def send_request(self, error_no_hosts=True, is_speculative=False,
                     retry_context=None,
                     page_generation=None, message=None):
        """ Internal """
        if page_generation is None:
            page_generation = self._page_generation
        # Internal PREPARE/keyspace callbacks may return here before the
        # application resend. Keep its policy destination across that work.
        with self._callback_lock:
            if (page_generation != self._page_generation or
                    not self._retry_context_is_current(retry_context)):
                return True
            query_plan = self.query_plan
        excluded_host = retry_error = None
        if not is_speculative and retry_context is not None:
            if retry_context.reuse_connection:
                return self._retry_same_host(retry_context)
            excluded_host, retry_error = retry_context.host, retry_context.error
        # query_plan is an iterator, so this will resume where we last left
        # off if send_request() is called multiple times
        for host in query_plan:
            if not isinstance(host, Host):
                self._set_final_exception(TypeError(
                    "Query plan entries must be Host instances"))
                return True
            if excluded_host is not None and self._same_retry_host(host, excluded_host):
                continue
            # Public targets and extension query plans may retain a Host from
            # an older Cluster or endpoint generation. Resolve only new
            # selections; internal attempt callbacks keep their original owner.
            selected_host = host
            host = self.session.cluster.metadata.get_host_by_host_id(
                host.host_id)
            if host is None:
                host_id = selected_host.host_id
                self._errors[selected_host] = ConnectionException(
                    "Host ID %s is not known to this cluster" % host_id)
                log.debug("Skipping unknown host ID %s from query plan",
                          host_id)
                req_id = None
            elif host._is_removed or host.is_up is False:
                self._errors[host] = ConnectionException(
                    "Host has been marked down or removed")
                log.debug("Skipping unavailable current host ID %s "
                          "from query plan",
                          host.host_id)
                req_id = None
            else:
                req_id = self._query(host, message=message, is_speculative=is_speculative,
                                     retry_context=retry_context,
                                     page_generation=page_generation)
            if (page_generation != self._page_generation or
                    not self._retry_context_is_current(retry_context)):
                return True
            if req_id is _NOT_SET:
                # The failed send has a retry decision or final result.
                return True
            if req_id is not None:
                return True
            if self._timeout_before_send or (
                    self._time_remaining is not None and self._time_remaining <= 0):
                self._on_timeout(page_generation=page_generation)
                return True
        if (page_generation != self._page_generation or
                not self._retry_context_is_current(retry_context)):
            return True
        if self._timeout_before_send:
            # The timeout fired before anything was sent: report it rather
            # than NoHostAvailable, and don't fall back after the deadline.
            self._on_timeout(page_generation=page_generation)
            return True
        if error_no_hosts:
            if self._fallback_to_control_connection():
                req_id = self._query_control_connection(
                    message=message, retry_context=retry_context,
                    page_generation=page_generation)
                if req_id is _NOT_SET:
                    return True
                if req_id is not None:
                    # _send_control_connection_message() already recorded the
                    # id of the message actually in flight. Re-assigning here
                    # would clobber it with the USE id on the keyspace path.
                    return True

            if (page_generation != self._page_generation or
                    not self._retry_context_is_current(retry_context)):
                return True
            if self._timeout_before_send or (self._time_remaining is not None and
                                             self._time_remaining <= 0):
                # The timeout fired or the deadline expired during fallback
                # selection. Nothing was sent, so the timeout takes precedence.
                self._on_timeout(page_generation=page_generation)
                return True
            self._set_final_exception(retry_error if retry_error is not None else NoHostAvailable(
                "Unable to complete the operation against any hosts", self._errors),
                retry_context=retry_context)
        return False

    def _has_usable_node_pool(self):
        try:
            pools = tuple(self.session._pools.values())
        except (AttributeError, TypeError):
            return False

        return any(pool and not pool.is_shutdown for pool in pools)

    def _fallback_to_control_connection(self):
        fallback_mode = self.session.cluster.allow_control_connection_query_fallback
        if fallback_mode is ControlConnectionQueryFallback.Disabled:
            return False
        if self._host:
            return False
        if self._control_connection_query_attempted:
            control = self.session.cluster.control_connection
            socket = control._connection if control is not None else None
            if (self._control_connection_query_socket is None or
                    socket is self._control_connection_query_socket):
                return False
        if fallback_mode is ControlConnectionQueryFallback.SkipPoolCreation:
            return True
        return not self._has_usable_node_pool()

    def _borrow_control_connection(self, connection):
        control_connection = self.session.cluster.control_connection
        with control_connection._application_query_lock:
            with connection.lock:
                if connection.in_flight >= connection.max_request_id:
                    raise NoConnectionsAvailable("All request IDs are currently in use")
                connection.in_flight += 1
                request_id = connection.get_request_id()
            control_connection._application_requests_in_flight += 1
            return request_id

    def _release_control_connection_request(self, connection, request_id,
                                            provisional_session=None):
        control_connection = self.session.cluster.control_connection
        with control_connection._application_query_lock:
            request_key = (connection, request_id)
            active_request = self._control_connection_requests.pop(
                request_key, None)
            orphaned_request = request_key in \
                control_connection._application_orphaned_requests
            if orphaned_request:
                control_connection._application_orphaned_requests.discard(
                    request_key)

            # A timeout may have taken ownership while send_msg() was still
            # encoding and then send_msg() may fail before pushing any bytes.
            # Retire either form of ownership exactly once in that case.
            if active_request is not None or orphaned_request:
                with connection.lock:
                    connection.in_flight -= 1
                    connection.request_ids.append(request_id)
                    connection._requests.pop(request_id, None)
                    connection.orphaned_request_ids.discard(request_id)
                if active_request is not None:
                    control_connection._application_requests_in_flight -= 1
            control_connection._finish_application_session_claim(
                provisional_session, False)

    def _handle_control_connection_response(self, connection, request_id, cb,
                                            response):
        control_connection = self.session.cluster.control_connection
        with connection.lock:
            connection.in_flight -= 1
        # Keep this request counted while its callback may synchronously hand
        # off to another physical fallback request. This closes the zero-in-
        # flight window between the driver's USE response and the application
        # query it sends next without holding the binding lock during encoding.
        try:
            cb(response)
        finally:
            with control_connection._application_query_lock:
                request_key = (connection, request_id)
                if self._control_connection_requests.pop(
                        request_key, None) is not None:
                    control_connection._application_requests_in_flight -= 1

    def _orphan_control_connection_request(self, connection, request_id,
                                           page_generation=None):
        """Detach a timed-out fallback request while retaining a safe barrier.

        The normal response callback owns the application in-flight count. A
        timeout removes that callback, so replace it with a cleanup-only
        callback and release the count here. The orphan remains a binding
        barrier until its late response arrives because a timed-out ``USE`` can
        still change the physical connection keyspace.
        """
        control_connection = self.session.cluster.control_connection
        with control_connection._application_query_lock:
            with connection.lock:
                with self._send_admission_lock:
                    if page_generation is not None:
                        if (page_generation != self._page_generation or self._is_final() or
                                connection is not self._connection):
                            return False
                        request_id = self._req_id
                    orphan_key = (connection, request_id)
                    expected_callback = self._control_connection_requests.get(
                        orphan_key)
                    if expected_callback is None:
                        return False
                    try:
                        callback, decoder, result_metadata = \
                            connection._requests[request_id]
                    except KeyError:
                        return False

                    if callback is not expected_callback:
                        return False
                    callback = partial(
                        control_connection._handle_orphaned_application_response,
                        connection, request_id)
                    connection._requests[request_id] = \
                        (callback, decoder, result_metadata)
                    connection.orphaned_request_ids.add(request_id)
                    if len(connection.orphaned_request_ids) >= connection.orphaned_threshold:
                        connection.orphaned_threshold_reached = True

            self._control_connection_requests.pop(orphan_key, None)
            control_connection._application_requests_in_flight -= 1
            control_connection._application_orphaned_requests.add(orphan_key)
            internal_change = control_connection._application_internal_keyspace_changes.get(
                orphan_key)
            if internal_change is not None:
                connection.defunct(ConnectionException(
                    "Timed out setting control-connection keyspace", connection.endpoint))
                control_connection._finish_internal_keyspace_change(
                    connection, request_id, internal_change)
            if control_connection._application_keyspace_change is not None and \
                    control_connection._application_keyspace_change[:2] == orphan_key:
                control_connection._application_keyspace_change = None
                connection.defunct(ConnectionException(
                    "Timed out changing control-connection keyspace", connection.endpoint))
            return True

    def _is_keyspace_change_query(self, message=None):
        message = self.message if message is None else message
        if not isinstance(message, QueryMessage):
            return False
        query = getattr(message.query, 'query_string', message.query)
        if isinstance(query, (bytes, bytearray)):
            try:
                query = query.decode('utf8')
            except UnicodeDecodeError:
                return False
        return isinstance(query, str) and \
            re.match(r'^(?:\s|(?:--|//)[^\r\n]*(?:\r\n?|\n|$)|/\*(?:[^*]|\*(?!/))*\*/)*USE\b',
                     query, re.IGNORECASE) is not None

    def _set_control_connection_keyspace(self, connection, host, keyspace,
                                         message=None, cb=None, request_id=_NOT_SET,
                                         provisional_session=None, retry_context=None,
                                         keyspace_change=None, page_generation=None):
        use_message = QueryMessage(
            query='USE %s' % protect_name(keyspace),
            consistency_level=ConsistencyLevel.ONE)
        control_connection = self.session.cluster.control_connection
        if page_generation is None:
            page_generation = self._page_generation

        keyspace_set = partial(
            self._control_connection_keyspace_set, connection, host, message, cb,
            request_id, retry_context, keyspace_change, page_generation)

        # Returns None on failure; the caller reports the retained retry error
        # or NoHostAvailable. Keep finalization in that caller.
        sent = self._send_control_connection_message(
            message=use_message, cb=keyspace_set, connection=connection,
            host=host, record_attempt=False, record_size=False,
            request_id=request_id,
            provisional_session=provisional_session, retry_context=retry_context,
            page_generation=page_generation)
        if sent is None:
            control_connection._finish_internal_keyspace_change(
                connection, request_id, keyspace_change)
            if page_generation == self._page_generation and \
                    not self._timeout_before_send and not self._is_final() and \
                    self._retry_context_is_current(retry_context) and \
                    not isinstance(self._errors.get(host),
                                   (ConnectionBusy, NoConnectionsAvailable)):
                connection.defunct(ConnectionException(
                    "Failed sending control-connection keyspace setup", connection.endpoint))
        return sent

    def _control_connection_keyspace_set(self, connection, host, message, cb,
                                         request_id, retry_context,
                                         keyspace_change, page_generation,
                                         response):
        # Keep callback state in ordinary frame locals, rather than closure
        # cells that survive frame.clear() on a completed failed send.
        control_connection = self.session.cluster.control_connection
        if isinstance(response, ResultMessage) and response.kind == RESULT_KIND_SET_KEYSPACE:
            connection.keyspace = response.new_keyspace
        if (page_generation != self._page_generation or self._is_final() or
                not self._retry_context_is_current(retry_context)):
            control_connection._finish_internal_keyspace_change(
                connection, request_id, keyspace_change)
            return
        control_connection._finish_internal_keyspace_change(
            connection, request_id, keyspace_change)
        if isinstance(response, ResultMessage) and response.kind == RESULT_KIND_SET_KEYSPACE:
            if self._send_control_connection_message(
                    message=message, cb=cb, connection=connection, host=host,
                    retry_context=retry_context,
                    page_generation=page_generation) is None:
                if isinstance(message, PrepareMessage):
                    if cb is not None:
                        # The PREPARE continuation owns the application message
                        # and retry destination, including after nested USE.
                        cb(self._errors.get(host) or ConnectionException(
                            "Failed sending internal PREPARE", connection.endpoint))
                    else:
                        self._retry_after_prepare_failure(
                            False, retry_context, page_generation, message)
                else:
                    self.send_request(retry_context=retry_context,
                                      page_generation=page_generation,
                                      message=message)
        elif (isinstance(message, PrepareMessage) and cb is not None and
              (retry_context is not None or isinstance(response, ConnectionException))):
            cb(response)
        elif isinstance(response, ErrorMessage):
            if retry_context is not None:
                self._errors[host] = response.to_exception()
                self._retry_after_prepare_failure(
                    False, retry_context, page_generation, message)
            else:
                self._set_final_exception(response.to_exception())
        elif isinstance(response, ConnectionException):
            self._errors[host] = response
            # Internal USE does not consult application policy. Retain any
            # existing policy destination; without one, legacy recovery can
            # retry a flapping control connection until the client deadline.
            self.session.submit(self._retry_task, False, host, page_generation,
                                retry_context=retry_context)
        elif isinstance(response, Exception):
            if retry_context is not None:
                self._retry_after_prepare_failure(
                    False, retry_context, page_generation, message)
            else:
                self._set_final_exception(response)
        else:
            if retry_context is not None:
                self._retry_after_prepare_failure(
                    False, retry_context, page_generation, message)
            else:
                self._set_final_exception(ConnectionException(
                    "Unexpected response while setting the control-connection keyspace: %r" %
                    (response,), connection.endpoint))

    def _send_control_connection_message(self, message=None, cb=None, connection=None,
                                         host=None, record_attempt=True, record_size=True,
                                         request_id=_NOT_SET,
                                         provisional_session=None, retry_context=None,
                                         page_generation=None):
        if message is None:
            message = self._retry_message(retry_context)

        if connection is None:
            control_connection = self.session.cluster.control_connection
            connection = control_connection._connection if control_connection else None
        if not connection:
            self._errors['control connection'] = ConnectionException("Control connection is not connected")
            return None

        if host is None:
            host = self.session.cluster.get_control_connection_host() or connection.endpoint
        self._current_host = host

        if request_id is _NOT_SET:
            request_id = None
        request_sent = False
        deadline_expired = False
        send_error = None
        if page_generation is None:
            page_generation = self._page_generation
        use_retry_policy = (record_attempt and
                            not isinstance(message, PrepareMessage))
        previous_connection = self._connection
        previous_pool = self._request_pool
        previous_req_id = self._req_id
        try:
            if request_id is None:
                request_id = self._borrow_control_connection(connection)
            result_meta = self._bound_result_metadata
            if cb is None:
                cb = partial(self._set_result, host, connection, None,
                             page_generation=page_generation,
                             retry_context=retry_context, message=message)
            cb = partial(self._handle_control_connection_response, connection,
                         request_id, cb)

            control_connection = self.session.cluster.control_connection
            with control_connection._application_query_lock:
                self._control_connection_requests[(connection, request_id)] = cb
                # A timeout or page transition can block admission after
                # borrowing. The finally block returns the unused stream.
                with self._send_admission_lock:
                    if (page_generation == self._page_generation and
                            self._retry_context_is_current(retry_context) and
                            self._time_remaining is not None and self._time_remaining <= 0):
                        deadline_expired = self._timeout_before_send = True
                    if (self._timeout_before_send or
                            page_generation != self._page_generation or
                            not self._retry_context_is_current(retry_context) or
                            self._is_final()):
                        return None
                    self._connection = connection
                    self._request_pool = None
                    self._req_id = request_id

            log.debug("No usable node pools; falling back to control connection for host %s", host)
            # Record the stream id before sending, not after. The reply can be
            # handled re-entrantly - a SET_KEYSPACE reply sends the real message
            # from inside this very call - and that nested send has to be the one
            # whose id survives in _req_id. Assigning after send_msg() would put
            # the already-completed USE id there instead, so a later timeout would
            # orphan the wrong stream and leave the real request in _requests.
            encoded_size = connection.send_msg(message, request_id, cb=cb,
                                               encoder=self._protocol_handler.encode_message,
                                               decoder=self._protocol_handler.decode_message,
                                               result_metadata=result_meta)
            request_sent = True
            control_connection._finish_application_session_claim(
                provisional_session, True)
            if record_size:
                self.request_encoded_size = encoded_size
            if record_attempt:
                self.attempted_hosts.append(host)
            return request_id
        except NoConnectionsAvailable as exc:
            log.debug("Control connection is at capacity")
            self._errors[host] = exc
        except ConnectionBusy as exc:
            log.debug("Control connection is busy")
            self._errors[host] = exc
        except ConnectionSendError as exc:
            log.debug("Error pushing request to control connection", exc_info=True)
            self._errors[host] = exc
            send_error = exc
            if self._metrics is not None:
                self._metrics.on_connection_error()
            with connection.lock:
                request = connection._requests.get(request_id)
                if request is not None and request[0] is cb:
                    connection._requests.pop(request_id, None)
            connection.defunct(exc)
            control_connection.return_connection(connection)
        except Exception as exc:
            log.debug("Error querying control connection", exc_info=True)
            self._errors[host] = exc
            if self._metrics is not None:
                self._metrics.on_connection_error()
        finally:
            if request_id is not None and not request_sent:
                # Only roll back if nothing else claimed _req_id in the meantime,
                # so a nested send that did go out keeps its id.
                if self._connection is connection and self._req_id == request_id:
                    self._connection = previous_connection
                    self._request_pool = previous_pool
                    self._req_id = previous_req_id
                self._release_control_connection_request(
                    connection, request_id, provisional_session)

            if (deadline_expired and page_generation == self._page_generation and
                    self._retry_context_is_current(retry_context)):
                self._on_timeout(page_generation=page_generation)

        if send_error is not None and use_retry_policy:
            # The push may have queued application bytes. Release the stream,
            # provisional session and keyspace marker before policy can resend.
            control_connection._finish_application_keyspace_change(
                connection, request_id)
            try:
                if not self._is_final() and self._retry_context_is_current(retry_context):
                    self._handle_request_error(send_error, host, page_generation,
                                               retry_context=retry_context, message=message)
            except Exception as exc:
                self._set_final_exception(
                    exc, page_generation=page_generation)
            return _NOT_SET

        return None

    def _query_control_connection(self, message=None, cb=None, connection=None, host=None,
                                  retry_context=None, page_generation=None):
        if page_generation is None:
            page_generation = self._page_generation
        if (page_generation != self._page_generation or
                not self._retry_context_is_current(retry_context)):
            return _NOT_SET
        control_connection = self.session.cluster.control_connection
        if control_connection is None:
            self._errors['control connection'] = ConnectionException(
                "Control connection is not connected")
            return None

        if message is None:
            message = self._retry_message(retry_context)
        changing_keyspace = self._is_keyspace_change_query(message)

        # Hold this from binding through borrowing a stream. The send itself is
        # outside the lock so protocol encoding cannot stall response handling.
        with control_connection._application_query_lock:
            if connection is None:
                connection = control_connection._connection
                if (self._control_connection_query_attempted and
                        connection is self._control_connection_query_socket):
                    return None
            if connection is None:
                self._errors['control connection'] = ConnectionException(
                    "Control connection is not connected")
                return None

            self._control_connection_query_attempted = True
            self._control_connection_query_socket = connection

            # Reconnection can replace control._connection independently of
            # this lock. Retain the physical connection's bound node identity
            # even when metadata has replaced that Host after an endpoint move.
            host = (vars(connection).get('_control_connection_host')
                    or control_connection._get_host_for_connection(connection)
                    or connection.endpoint)
            if not self._retry_host_allowed(host, retry_context):
                return None

            keyspace = self.session.keyspace or None
            if changing_keyspace and control_connection._application_keyspace_change is not None:
                if retry_context is not None:
                    return None
                self._set_final_exception(InvalidRequest(
                    "A control-connection keyspace change is already in progress"))
                return _NOT_SET
            if changing_keyspace and \
                    control_connection._application_internal_keyspace_changes:
                control_connection._prune_application_sessions()
                if any(other is not self.session for other in
                       control_connection._application_sessions):
                    if retry_context is not None:
                        return None
                    self._set_final_exception(InvalidRequest(
                        "Cannot change keyspace while another Session uses "
                        "control-connection fallback"))
                else:
                    control_connection._application_keyspace_waiters.append(
                        (self, host, retry_context))
                return _NOT_SET
            new_application_session = \
                self.session not in control_connection._application_sessions
            conflict = control_connection._attach_application_session(
                keyspace, self.session, changing_keyspace=changing_keyspace)
            if conflict is not None:
                if retry_context is not None:
                    return None
                self._set_final_exception(InvalidRequest(conflict))
                return _NOT_SET
            provisional_session = \
                control_connection._begin_application_session_claim(
                    self.session, new_application_session)

            if host is None:
                host = self.session.cluster.get_control_connection_host() or connection.endpoint

            try:
                request_id = self._borrow_control_connection(connection)
            except NoConnectionsAvailable as exc:
                log.debug("Control connection is at capacity")
                self._errors[host] = exc
                control_connection._finish_application_session_claim(
                    provisional_session, False)
                return None
            except Exception as exc:
                log.debug("Error borrowing control connection", exc_info=True)
                self._errors[host] = exc
                control_connection._finish_application_session_claim(
                    provisional_session, False)
                if self._metrics is not None:
                    self._metrics.on_connection_error()
                return None

            # Capture this while holding the binding lock. A concurrent USE
            # may finish before this request reaches the send path; using the
            # later marker state would issue an internal USE for the old
            # session keyspace and undo the completed change.
            overlapping_change = control_connection._application_keyspace_change
            needs_internal_use = (not changing_keyspace and
                                  overlapping_change is None and
                                  keyspace is not None and
                                  connection.keyspace != keyspace)
            if changing_keyspace:
                control_connection._begin_application_keyspace_change(
                    connection, request_id, self.session)
            elif needs_internal_use:
                keyspace_change = object()
                control_connection._application_internal_keyspace_changes[
                    (connection, request_id)] = keyspace_change

        if changing_keyspace:
            def keyspace_changed(response):
                if isinstance(response, ResultMessage):
                    if response.kind != RESULT_KIND_SET_KEYSPACE:
                        error = ConnectionException(
                            "Unexpected result while changing control-connection keyspace",
                            connection.endpoint)
                        control_connection._finish_application_keyspace_change(
                            connection, request_id)
                        connection.defunct(error)
                        self._set_final_exception(error)
                        return
                    with control_connection._application_query_lock:
                        control_connection._application_keyspace = response.new_keyspace
                        self.session.keyspace = response.new_keyspace
                    # _set_result may finish through an asynchronous pool
                    # callback. Hold the marker until the future completes.
                    self._control_connection_keyspace_change = \
                        (control_connection, connection, request_id)
                else:
                    control_connection._finish_application_keyspace_change(
                        connection, request_id)
                try:
                    self._set_result(host, connection, None, response,
                                     page_generation=page_generation,
                                     retry_context=retry_context, message=message)
                finally:
                    if self._is_final():
                        # A timeout may have finalized this future while the
                        # reply callback was already running.
                        self._finish_control_connection_keyspace_change()

            sent = self._send_control_connection_message(
                message=message, cb=keyspace_changed, connection=connection,
                host=host, request_id=request_id,
                provisional_session=provisional_session, retry_context=retry_context,
                page_generation=page_generation)
            if sent is None:
                control_connection._finish_application_keyspace_change(
                    connection, request_id)
                if page_generation == self._page_generation and \
                        self._retry_context_is_current(retry_context) and \
                        not self._is_final() and not self._timeout_before_send and \
                        not isinstance(self._errors.get(host),
                                       (ConnectionBusy, NoConnectionsAvailable)):
                    connection.defunct(ConnectionException(
                        "Failed sending control-connection keyspace change", connection.endpoint))
            return sent

        if overlapping_change is not None and \
                overlapping_change[2] is self.session:
            return self._send_control_connection_message(
                message=message, cb=cb, connection=connection, host=host,
                request_id=request_id,
                provisional_session=provisional_session, retry_context=retry_context,
                page_generation=page_generation)

        if needs_internal_use:
            return self._set_control_connection_keyspace(
                connection, host, keyspace, message=message, cb=cb,
                request_id=request_id,
                provisional_session=provisional_session, retry_context=retry_context,
                keyspace_change=keyspace_change, page_generation=page_generation)

        return self._send_control_connection_message(
            message=message, cb=cb, connection=connection, host=host,
            request_id=request_id,
            provisional_session=provisional_session, retry_context=retry_context,
                page_generation=page_generation)

    def _query(self, host, message=None, cb=None, is_speculative=False, retry_context=None,
               page_generation=None, cb_with_owner=False):
        if page_generation is None:
            page_generation = self._page_generation
        if (page_generation != self._page_generation or
                not self._retry_context_is_current(retry_context)):
            return _NOT_SET
        if message is None:
            message = self._retry_message(retry_context)

        use_retry_policy = (not is_speculative and
                            cb is None and
                            not isinstance(message, PrepareMessage))

        if not self._retry_host_allowed(host, retry_context):
            return None
        self._control_connection_query_attempted = False

        pool = self.session._pools.get(host)
        if not pool:
            self._errors[host] = ConnectionException("Host has been marked down or removed")
            return None
        elif pool.is_shutdown:
            self._errors[host] = ConnectionException("Pool is shutdown")
            return None
        elif not self.session._pool_matches_host(host, pool):
            self._errors[host] = ConnectionException("Pool does not belong to host endpoint")
            return None

        previous_host = self._current_host
        previous_connection = self._connection
        connection = None
        previous_req_id = self._req_id
        previous_pool = self._request_pool
        previous_callback = self._request_callback
        request_id = None
        request_sent = False
        deadline_expired = False
        replace_failed_connection = False
        send_error = None
        try:
            # TODO get connectTimeout from cluster settings
            borrow_options = {'allow_keyspace_mismatch': True} \
                if self._is_keyspace_change_query(message) else {}
            if self.query:
                # Pass the ring token computed once for this request so the pool
                # can select the shard without re-hashing the routing key.
                connection, request_id = pool.borrow_connection(
                    timeout=2.0, routing_key=self.query.routing_key,
                    keyspace=self.query.keyspace, table=self.query.table,
                    routing_token=self._routing_token, **borrow_options)
            else:
                connection, request_id = pool.borrow_connection(
                    timeout=2.0, **borrow_options)
            # Check the metadata owner at final admission under the host lock.
            # This prevents terminal retirement until send begins. Metadata
            # publication uses its own lock and may follow admission.
            # An admitted attempt keeps its original pool and stream owners.
            with host.lock:
                if (host.is_up is False or
                        not self.session.cluster._lifecycle.is_current(host)):
                    self._errors[host] = ConnectionException(
                        "Host is down or no longer current in this cluster")
                    log.debug(
                        "Host ID %s became unavailable while borrowing "
                        "connection", host.host_id)
                    return None
                if (pool.is_shutdown or
                        self.session._pools.get(host) is not pool or
                        not self.session._pool_matches_host(host, pool)):
                    self._errors[host] = ConnectionException(
                        "Pool changed while borrowing connection")
                    return None
                result_meta = self._bound_result_metadata

                if cb is None:
                    cb = partial(self._set_result, host, connection, pool,
                                 page_generation=page_generation,
                                 is_speculative=is_speculative,
                                 retry_context=retry_context, message=message)
                elif cb_with_owner:
                    # Recovery must return the owners borrowed for this send,
                    # even if the preceding attempt used another pool/socket.
                    cb = partial(cb, connection=connection, pool=pool)

                # Timeout reads the connection, pool, and stream under this
                # lock. Keep it until send_msg installs the callback, so it
                # cannot observe a partial attempt or an unsent stream.
                connection.lock.acquire()
                try:
                    with self._send_admission_lock:
                        if (page_generation == self._page_generation and
                                self._retry_context_is_current(retry_context) and
                                self._time_remaining is not None and self._time_remaining <= 0):
                            deadline_expired = self._timeout_before_send = True
                        if (self._timeout_before_send or
                                page_generation != self._page_generation or
                                not self._retry_context_is_current(retry_context) or
                                self._is_final()):
                            # Release the borrowed stream in finally when a
                            # timeout or page transition blocks admission.
                            return None
                        self._current_host = host
                        self._connection = connection
                    self._request_pool = pool
                    self._req_id = request_id
                    self._request_callback = weakref.ref(cb)
                    self.request_encoded_size = connection.send_msg(
                        message, request_id, cb=cb,
                        encoder=self._protocol_handler.encode_message,
                        decoder=self._protocol_handler.decode_message,
                        result_metadata=result_meta)
                    request_sent = True
                finally:
                    connection.lock.release()
            self.attempted_hosts.append(host)
            return request_id
        except NoConnectionsAvailable as exc:
            log.debug("All connections for host %s are at capacity", host)
            self._errors[host] = exc
        except ConnectionBusy as exc:
            log.debug("Connection for host %s is busy", host)
            self._errors[host] = exc
        except ConnectionSendError as exc:
            log.debug("Error pushing request to host %s", host, exc_info=True)
            self._errors[host] = exc
            send_error = exc
            if self._metrics is not None:
                self._metrics.on_connection_error()
            if connection:
                with connection.lock:
                    connection._requests.pop(request_id, None)
                    connection.orphaned_request_ids.discard(request_id)
                    if self._connection is connection and self._req_id == request_id:
                        self._connection = previous_connection
                        self._current_host = previous_host
                        self._req_id = previous_req_id
                        self._request_pool = previous_pool
                        self._request_callback = previous_callback
                # Claim the local failure before defunct() invokes other
                # requests' callbacks. If another reactor already retired the
                # connection, preserve its host failure reporting.
                connection.defunct(exc)
                with connection.lock:
                    replace_failed_connection = (
                        connection.is_defunct and connection.last_error is exc)
        except Exception as exc:
            log.debug("Error querying host %s", host, exc_info=True)
            self._errors[host] = exc
            if self._metrics is not None:
                self._metrics.on_connection_error()
        finally:
            if request_id is not None and not request_sent:
                with connection.lock:
                    if self._connection is connection and self._req_id == request_id:
                        self._connection = previous_connection
                        self._current_host = previous_host
                        self._req_id = previous_req_id
                        self._request_pool = previous_pool
                        self._request_callback = previous_callback
                    connection._requests.pop(request_id, None)
                    connection.orphaned_request_ids.discard(request_id)
                    if not connection.is_defunct:
                        connection.request_ids.append(request_id)
                if replace_failed_connection:
                    pool.return_connection(connection, replace_only=True)
                else:
                    pool.return_connection(connection)

            if (deadline_expired and page_generation == self._page_generation and
                    self._retry_context_is_current(retry_context)):
                self._on_timeout(page_generation=page_generation)

        if send_error is not None and use_retry_policy:
            # A failed push may have queued bytes. Finish cleanup before
            # consulting application policy or scheduling a retry.
            try:
                if not self._is_final() and self._retry_context_is_current(retry_context):
                    self._handle_request_error(send_error, host, page_generation,
                                               retry_context=retry_context, message=message)
            except Exception as exc:
                self._set_final_exception(
                    exc, page_generation=page_generation)
            return _NOT_SET

        return None

    @property
    def has_more_pages(self):
        """
        Returns :const:`True` if there are more pages left in the
        query results, :const:`False` otherwise.  This should only
        be checked after the first page has been returned.

        .. versionadded:: 2.0.0
        """
        return self._paging_state is not None

    @property
    def warnings(self):
        """
        Warnings returned from the server, if any. This will only be
        set for protocol_version 4+.

        Warnings may be returned for such things as oversized batches,
        or too many tombstones in slice queries.

        Ensure the future is complete before trying to access this property
        (call :meth:`.result()`, or after callback is invoked).
        Otherwise, it may throw if the response has not been received.
        """
        # TODO: When timers are introduced, just make this wait
        if not self._event.is_set():
            raise DriverException("warnings cannot be retrieved before ResponseFuture is finalized")
        return self._warnings

    @property
    def custom_payload(self):
        """
        The custom payload returned from the server, if any. This will only be
        set by Cassandra servers implementing a custom QueryHandler, and only
        for protocol_version 4+.

        Ensure the future is complete before trying to access this property
        (call :meth:`.result()`, or after callback is invoked).
        Otherwise, it may throw if the response has not been received.

        :return: :ref:`custom_payload`.
        """
        # TODO: When timers are introduced, just make this wait
        if not self._event.is_set():
            raise DriverException("custom_payload cannot be retrieved before ResponseFuture is finalized")
        return self._custom_payload

    def start_fetching_next_page(self):
        """
        If there are more pages left in the query result, this asynchronously
        starts fetching the next page.  If there are no pages left, :exc:`.QueryExhausted`
        is raised.  Also see :attr:`.has_more_pages`.

        This should only be called after the first page has been returned.

        .. versionadded:: 2.0.0
        """
        if not self._paging_state:
            raise QueryExhausted()

        with self._callback_lock:
            if self._retry_aborted:
                raise self._final_exception

        query_plan = self._make_query_plan()

        with self._callback_lock:
            if self._retry_aborted:
                raise self._final_exception
            with self._send_admission_lock:
                self._page_generation += 1
                self.query_plan = query_plan
                self.message = copy(self.message)
                self.message.paging_state = self._paging_state
                self._event.clear()
                self._final_result = _NOT_SET
                self._final_exception = None
                self._control_connection_query_attempted = False
                self._timeout_before_send = False
                self._connection = None
                self._request_pool = None
                self._req_id = None
                self._request_callback = None
        self._start_timer()
        self.send_request()

    def _reprepare(self, prepare_message, host, connection, pool, query_id=None,
                   is_speculative=False, retry_context=None, page_generation=None,
                   message=None):
        if message is None:
            message = self._retry_message(retry_context)
        if page_generation is None:
            page_generation = self._page_generation
        if (page_generation != self._page_generation or
                not self._retry_context_is_current(retry_context)):
            return
        def cb(response, connection=connection, pool=pool):
            execute = partial(self._execute_after_prepare, host, connection, pool,
                              expected_query_id=query_id, is_speculative=is_speculative,
                              retry_context=retry_context, page_generation=page_generation,
                              message=message)
            ownership_lock = Lock()
            claimed = False

            def run():
                nonlocal claimed
                with ownership_lock:
                    if claimed:
                        return
                    claimed = True
                execute(response)

            try:
                submitted = self.session.submit(run)
            except Exception as exc:
                error = exc
            else:
                if submitted is not None or not self.session.is_shutdown:
                    return
                error = ConnectionShutdown("Session shut down before PREPARE continuation")
            # Submission can raise after queueing. Only the task or this
            # rejection path may own cleanup and completion.
            with ownership_lock:
                if claimed:
                    return
                claimed = True
            if pool:
                pool.return_connection(connection)
            if (page_generation != self._page_generation or self._is_final() or
                    not self._retry_context_is_current(retry_context)):
                return
            if isinstance(response, ErrorMessage):
                error = self._errors[host] = response.to_exception()
            elif isinstance(response, Exception):
                self._errors[host] = response
            if self._time_remaining is not None and self._time_remaining <= 0:
                self._on_timeout(page_generation=page_generation)
            else:
                self._set_final_exception(
                    retry_context.error if retry_context is not None else error,
                    retry_context=retry_context, page_generation=page_generation)

        if pool is None and connection is not None and connection.is_control_connection:
            request_id = self._query_control_connection(
                prepare_message, cb=cb, connection=connection, host=host,
                retry_context=retry_context, page_generation=page_generation)
        else:
            request_id = self._query(
                host, prepare_message, cb=cb, retry_context=retry_context,
                page_generation=page_generation, cb_with_owner=True)
        if request_id is None:
            self._retry_after_prepare_failure(
                is_speculative, retry_context, page_generation, message)

    def _retry_after_prepare_failure(self, is_speculative, retry_context,
                                     page_generation=None, message=None):
        if page_generation is None:
            page_generation = (retry_context.page_generation if retry_context is not None
                               else self._page_generation)
        if (page_generation != self._page_generation or
                not self._retry_context_is_current(retry_context)):
            return
        if not is_speculative and retry_context is not None and retry_context.reuse_connection:
            # Re-executing without PREPARE on the same host can loop forever on
            # UNPREPARED, especially with no client timeout. No other host is
            # permitted by this policy decision.
            if self._time_remaining is not None and self._time_remaining <= 0:
                self._on_timeout(page_generation=page_generation)
            else:
                self._set_final_exception(retry_context.error, retry_context=retry_context)
            return
        self.send_request(is_speculative=is_speculative,
                          error_no_hosts=not is_speculative,
                          retry_context=retry_context, page_generation=page_generation,
                          message=message)

    def _cache_tablet_from_payload(self, payload_key, ctype):
        """
        Parse a tablets-routing ``custom_payload`` entry and cache the Tablet.

        ``ctype`` is the tuple type for the negotiated extension. The V1 and V2
        layouts differ only by a trailing ``tablet_version`` field, and
        ``Tablet.from_row`` accepts that as an optional final argument, so
        unpacking the decoded tuple positionally serves both. The tablet is
        cached under the effective keyspace (the statement's, else the
        session's) so a prepared statement executed in a session keyspace lands
        under the same key ``_compute_tablet_version_block`` looks it up by;
        otherwise that lookup always misses.
        """
        info = self._custom_payload.get(payload_key)
        protocol = self.session.cluster.protocol_version
        tablet = Tablet.from_row(*ctype.from_binary(info, protocol))
        keyspace = self.query.keyspace or self.session.keyspace
        table = self.query.table
        if tablet and keyspace and table:
            self.session.cluster.metadata._tablets.add_tablet(keyspace, table, tablet)

    def _set_result(self, host, connection, pool, response, page_generation=None,
                    is_speculative=False, retry_context=None, message=None):
        if page_generation is None:
            page_generation = self._page_generation
        if message is None:
            message = self._retry_message(retry_context)
        try:
            if (self._is_final() or not self._retry_context_is_current(retry_context) or
                    page_generation != self._page_generation):
                # Late (e.g. speculative) or previous-page response: only give the connection back.
                if pool and not pool.is_shutdown:
                    pool.return_connection(connection)
                return

            self.coordinator_host = host
            if pool and not pool.is_shutdown:
                pool.return_connection(connection)

            trace_id = getattr(response, 'trace_id', None)
            if trace_id:
                if not self._query_traces:
                    self._query_traces = []
                self._query_traces.append(QueryTrace(trace_id, self.session))

            self._warnings = getattr(response, 'warnings', None)
            self._custom_payload = getattr(response, 'custom_payload', None)

            if self._custom_payload and connection is not None:
                # Parse the routing payload according to what the connection that
                # *served this request* negotiated, not the control connection:
                # different nodes may negotiate different extensions, and each
                # payload key matches the extension its own connection negotiated.
                if connection.features.tablets_routing_v2 and 'tablets-routing-v2' in self._custom_payload:
                    ctype = ResponseFuture._TABLET_ROUTING_V2_CTYPE
                    if ctype is None:
                        ctype = types.lookup_casstype('TupleType(LongType, LongType, ListType(TupleType(UUIDType, Int32Type)), LongType)')
                        ResponseFuture._TABLET_ROUTING_V2_CTYPE = ctype
                    self._cache_tablet_from_payload('tablets-routing-v2', ctype)
                elif connection.features.tablets_routing_v1 and 'tablets-routing-v1' in self._custom_payload:
                    ctype = ResponseFuture._TABLET_ROUTING_CTYPE
                    if ctype is None:
                        ctype = types.lookup_casstype('TupleType(LongType, LongType, ListType(TupleType(UUIDType, Int32Type)))')
                        ResponseFuture._TABLET_ROUTING_CTYPE = ctype
                    self._cache_tablet_from_payload('tablets-routing-v1', ctype)

            if isinstance(response, ResultMessage):
                if response.kind == RESULT_KIND_SET_KEYSPACE:
                    session = getattr(self, 'session', None)
                    if connection is not None:
                        connection.keyspace = response.new_keyspace
                    # since we're running on the event loop thread, we need to
                    # use a non-blocking method for setting the keyspace on
                    # all connections in this session, otherwise the event
                    # loop thread will deadlock waiting for keyspaces to be
                    # set.  This uses a callback chain which ends with
                    # self._set_keyspace_completed() being called in the
                    # event loop thread.
                    if session:
                        session._set_keyspace_for_all_pools(
                            response.new_keyspace, self._set_keyspace_completed)
                elif response.kind == RESULT_KIND_SCHEMA_CHANGE:
                    # refresh the schema before responding, but do it in another
                    # thread instead of the event loop thread
                    self.is_schema_agreed = False
                    self.session.submit(
                        refresh_schema_and_set_result,
                        self.session.cluster.control_connection,
                        self, connection, **response.schema_change_event)
                elif response.kind == RESULT_KIND_ROWS:
                    self._paging_state = response.paging_state
                    self._col_names = response.column_names
                    self._col_types = response.column_types
                    new_result_metadata_id = getattr(response, 'result_metadata_id', None)
                    if self.prepared_statement and new_result_metadata_id is not None:
                        if response.column_metadata:
                            # METADATA_CHANGED: replace metadata and its id as one
                            # atomic pair so a concurrent reader can never pair the
                            # new id with the old metadata (the server would then
                            # skip sending metadata and rows would be decoded
                            # against stale columns, with no recovery).
                            # (this also re-arms the anomaly warning below)
                            self.prepared_statement.update_result_metadata(
                                response.column_metadata, new_result_metadata_id)
                        elif not self.prepared_statement._warned_missing_column_metadata:
                            # Anomalous response: a new id without the metadata it
                            # describes. Cache neither — adopting the id alone would
                            # create exactly the stale-metadata/fresh-id state
                            # described above. Keeping the old pair means the next
                            # EXECUTE sends the old id, the server detects the
                            # mismatch, and the driver recovers with full metadata.
                            # Log once per statement (not per execute) while the
                            # anomaly persists.
                            self.prepared_statement._warned_missing_column_metadata = True
                            log.warning(
                                "Server sent a new result_metadata_id but no column metadata "
                                "for prepared statement %r. Ignoring both; the cached metadata "
                                "and id are left unchanged.",
                                getattr(self.prepared_statement, 'query_id', None)
                            )
                    if getattr(self.message, 'continuous_paging_options', None):
                        self._handle_continuous_paging_first_response(connection, response)
                    else:
                        self._set_final_result(self.row_factory(response.column_names, response.parsed_rows))
                elif response.kind == RESULT_KIND_VOID:
                    self._set_final_result(None)
                else:
                    self._set_final_result(response)
            elif isinstance(response, ErrorMessage):
                retry_policy = self._retry_policy

                if isinstance(response, ReadTimeoutErrorMessage):
                    if self._metrics is not None:
                        self._metrics.on_read_timeout()
                    retry = retry_policy.on_read_timeout(
                        self.query, retry_num=self._query_retries, **response.info)
                elif isinstance(response, WriteTimeoutErrorMessage):
                    if self._metrics is not None:
                        self._metrics.on_write_timeout()
                    retry = retry_policy.on_write_timeout(
                        self.query, retry_num=self._query_retries, **response.info)
                elif isinstance(response, UnavailableErrorMessage):
                    if self._metrics is not None:
                        self._metrics.on_unavailable()
                    retry = retry_policy.on_unavailable(
                        self.query, retry_num=self._query_retries, **response.info)
                elif isinstance(response, (OverloadedErrorMessage,
                                           IsBootstrappingErrorMessage,
                                           TruncateError, ServerError)):
                    log.warning("Host %s error: %s.", host, response.summary)
                    if self._metrics is not None:
                        self._metrics.on_other_error()
                    # Policy decision: TruncateError is surfaced directly, never retried.
                    if isinstance(response, TruncateError):
                        self._set_final_exception(response.to_exception())
                        return
                    cl = getattr(message, 'consistency_level', None)
                    retry = retry_policy.on_request_error(
                        self.query, cl, error=response,
                        retry_num=self._query_retries)
                elif isinstance(response, PreparedQueryNotFound):
                    if self.prepared_statement:
                        query_id = self.prepared_statement.query_id
                        assert query_id == response.info, \
                            "Got different query ID in server response (%s) than we " \
                            "had before (%s)" % (response.info, query_id)
                    else:
                        query_id = response.info

                    try:
                        prepared_statement = self.session.cluster._prepared_statements[query_id]
                    except KeyError:
                        if not self.prepared_statement:
                            log.error("Tried to execute unknown prepared statement: id=%s",
                                      query_id.encode('hex'))
                            self._set_final_exception(response)
                            return
                        else:
                            prepared_statement = self.prepared_statement
                            self.session.cluster._prepared_statements[query_id] = prepared_statement

                    current_keyspace = self._connection.keyspace
                    prepared_keyspace = prepared_statement.keyspace
                    if not ProtocolVersion.uses_keyspace_flag(self.session.cluster.protocol_version) \
                            and prepared_keyspace  and current_keyspace != prepared_keyspace:
                        self._set_final_exception(
                            ValueError("The Session's current keyspace (%s) does "
                                       "not match the keyspace the statement was "
                                       "prepared with (%s)" %
                                       (current_keyspace, prepared_keyspace)))
                        return

                    log.debug("Re-preparing unrecognized prepared statement against host %s: %s",
                              host, prepared_statement.query_string)
                    prepared_keyspace = prepared_statement.keyspace \
                        if ProtocolVersion.uses_keyspace_flag(self.session.cluster.protocol_version) else None
                    prepare_message = PrepareMessage(query=prepared_statement.query_string,
                                                     keyspace=prepared_keyspace)
                    # since this might block, run on the executor to avoid hanging
                    # the event loop thread
                    self.session.submit(self._reprepare, prepare_message, host, connection, pool,
                                        query_id=query_id, is_speculative=is_speculative,
                                        retry_context=retry_context, message=message,
                                        page_generation=page_generation)
                    return
                else:
                    if hasattr(response, 'to_exception'):
                        self._set_final_exception(response.to_exception())
                    else:
                        self._set_final_exception(response)
                    return

                self._handle_retry_decision(retry, response, host, page_generation,
                                            message)
            elif isinstance(response, ConnectionException):
                if self._metrics is not None:
                    self._metrics.on_connection_error()
                if not isinstance(response, ConnectionShutdown):
                    self._connection.defunct(response)
                self._handle_request_error(response, host, page_generation, retry_context, message)
            elif isinstance(response, Exception):
                if hasattr(response, 'to_exception'):
                    self._set_final_exception(response.to_exception())
                else:
                    self._set_final_exception(response)
            else:
                # we got some other kind of response message
                msg = "Got unexpected message: %r" % (response,)
                exc = ConnectionException(msg, host)
                self._cancel_timer()
                self._connection.defunct(exc)
                self._set_final_exception(exc)
        except Exception as exc:
            # almost certainly caused by a bug, but we need to set something here
            log.exception("Unexpected exception while handling result in ResponseFuture:")
            self._set_final_exception(
                exc, page_generation=page_generation)

    def _handle_continuous_paging_first_response(self, connection, response):
        self._continuous_paging_session = connection.new_continuous_paging_session(response.stream_id,
                                                                                   self._protocol_handler.decode_message,
                                                                                   self.row_factory,
                                                                                   self._continuous_paging_state)
        self._continuous_paging_session.on_message(response)
        self._set_final_result(self._continuous_paging_session.results())

    def _set_keyspace_completed(self, errors):
        if not errors:
            self._set_final_result(None)
        else:
            self._set_final_exception(ConnectionException(
                "Failed to set keyspace on all hosts: %s" % (errors,)))

    def _execute_after_prepare(self, host, connection, pool, response, expected_query_id=None,
                               is_speculative=False, retry_context=None, page_generation=None,
                               message=None):
        """
        Handle the response to our attempt to prepare a statement.
        If it succeeded, run the original query again against the same host.
        """
        if message is None:
            message = self._retry_message(retry_context)
        if pool:
            pool.return_connection(connection)

        if (self._final_exception is not None or
                (self._is_final() and not (isinstance(response, ResultMessage) and
                                          response.kind == RESULT_KIND_PREPARED)) or
                not self._retry_context_is_current(retry_context) or
                (page_generation is not None and page_generation != self._page_generation)):
            return

        if isinstance(response, ResultMessage):
            if response.kind == RESULT_KIND_PREPARED:
                if self.prepared_statement:
                    expected_query_id = self.prepared_statement.query_id
                if expected_query_id is not None and expected_query_id != response.query_id:
                    if (not is_speculative and retry_context is not None and
                            retry_context.reuse_connection):
                        self._retry_after_prepare_failure(
                            False, retry_context, page_generation, message)
                        return
                    self._set_final_exception(DriverException(
                        "ID mismatch while trying to reprepare (expected {expected}, got {got}). "
                        "This prepared statement won't work anymore. "
                        "This usually happens when you run a 'USE...' "
                        "query after the statement was prepared.".format(
                            expected=hexlify(expected_query_id), got=hexlify(response.query_id)
                        )
                    ))
                    return
                if self.prepared_statement:
                    # Replace all bind metadata for subsequent binds, including
                    # names and types. Keep the original routing indexes and this
                    # request's serialized values; type/layout changes require a
                    # fresh prepare and bind.
                    self.prepared_statement.column_metadata = response.bind_metadata
                    # Update the metadata/id pair atomically from exactly what this
                    # reprepare response carries. Falling back to the previously
                    # cached id when this response has none would risk pairing it
                    # with metadata from a different schema version than the one the
                    # old id was computed for (e.g. schema changed and reverted
                    # between the two PREPAREs) - a stale-but-plausible id a later
                    # id-aware execute could send without the server detecting the
                    # mismatch. Dropping it instead triggers the same self-healing
                    # b'' sentinel path a never-prepared id would.
                    self.prepared_statement.update_result_metadata(
                        response.column_metadata, response.result_metadata_id)
                else:
                    prepared_statement = self.session.cluster._prepared_statements.get(
                        response.query_id)
                    if prepared_statement is not None:
                        prepared_statement.column_metadata = response.bind_metadata

                # A concurrent successful attempt still benefits from refreshed
                # prepared metadata, but must not send another EXECUTE.
                if self._is_final():
                    return
                # Borrow again from the same host after successful PREPARE.
                if pool is None and connection is not None and connection.is_control_connection:
                    request_id = self._query_control_connection(
                        message=message, connection=connection, host=host,
                        retry_context=retry_context, page_generation=page_generation)
                else:
                    request_id = self._query(
                        host, message=message, is_speculative=is_speculative,
                        retry_context=retry_context, page_generation=page_generation)
                if request_id is None:
                    # Continue only within the retained policy destination.
                    self.send_request(is_speculative=is_speculative,
                                      error_no_hosts=not is_speculative,
                                      retry_context=retry_context, page_generation=page_generation,
                                      message=message)
            else:
                self._set_final_exception(ConnectionException(
                    "Got unexpected response when preparing statement "
                    "on host %s: %s" % (host, response)))
        elif isinstance(response, ErrorMessage):
            if not is_speculative and retry_context is not None:
                self._errors[host] = response.to_exception()
                self._retry_after_prepare_failure(
                    is_speculative, retry_context, page_generation, message)
            elif hasattr(response, 'to_exception'):
                self._set_final_exception(response.to_exception())
            else:
                self._set_final_exception(response)
        elif isinstance(response, (ConnectionException, ConnectionBusy, NoConnectionsAvailable)):
            log.debug("Connection error when preparing statement on host %s: %s",
                      host, response)
            self._errors[host] = response
            self._retry_after_prepare_failure(
                is_speculative, retry_context, page_generation, message)
        elif isinstance(response, Exception) and retry_context is not None:
            self._errors[host] = response
            self._retry_after_prepare_failure(
                is_speculative, retry_context, page_generation, message)
        else:
            self._set_final_exception(ConnectionException(
                "Got unexpected response type when preparing "
                "statement on host %s: %s" % (host, response)))

    def _is_final(self):
        # A late response (e.g. speculative, or after client timeout) must not re-fire callbacks.
        return self._final_result is not _NOT_SET or self._final_exception is not None

    def _finish_control_connection_keyspace_change(self, page_generation=None):
        with self._callback_lock:
            if page_generation is not None and (
                    page_generation != self._page_generation or self._is_final()):
                return
            change = self._control_connection_keyspace_change
        if change is None:
            return
        control_connection, connection, request_id = change
        # Query paths take the control lock before _callback_lock. Keep that
        # order, and finish the marker before another USE can reuse its stream.
        with control_connection._application_query_lock:
            with self._callback_lock:
                if (self._control_connection_keyspace_change is not change or
                        (page_generation is not None and (
                            page_generation != self._page_generation or self._is_final()))):
                    return
                self._control_connection_keyspace_change = None
            control_connection._finish_application_keyspace_change(
                connection, request_id)

    def _set_final_result(self, response, page_generation=None):
        if page_generation is None:
            page_generation = self._page_generation
        self._finish_control_connection_keyspace_change(page_generation)
        with self._callback_lock:
            if (self._retry_aborted or self._is_final() or
                    page_generation != self._page_generation):
                return
            # Capture this page's timer before making completion visible. A
            # callback may immediately start another page.
            with self._send_admission_lock:
                timer = self._timer
                self._final_result = response
                self._event.set()
            # save off current callbacks inside lock for execution outside it
            # -- prevents case where _final_result is set, then a callback is
            # added and executed on the spot, then executed again as a
            # registered callback
            to_call = tuple(
                partial(fn, response, *args, **kwargs)
                for (fn, args, kwargs) in self._callbacks
            )

        if timer:
            timer.cancel()
        if self._metrics is not None:
            self._metrics.request_timer.addValue(time.time() - self._start_time)

        # apply each callback
        for callback_partial in to_call:
            callback_partial()

    def _set_final_exception(self, response,
                             retry_abort_generation=_NOT_SET, retry_context=None,
                             page_generation=None):
        if page_generation is None:
            page_generation = (retry_context.page_generation if retry_context is not None
                               else self._page_generation)
        abort_retry = retry_abort_generation is not _NOT_SET
        if (page_generation != self._page_generation or
                (abort_retry and retry_abort_generation != page_generation)):
            return
        self._finish_control_connection_keyspace_change(page_generation)

        with self._callback_lock:
            if (self._retry_aborted or page_generation != self._page_generation or
                    not self._retry_context_is_current(retry_context)):
                return
            if abort_retry:
                if retry_abort_generation != self._page_generation or \
                        self._final_result is not _NOT_SET or \
                        self._final_exception is not None:
                    return
            elif self._is_final():
                return
            with self._send_admission_lock:
                if abort_retry:
                    self._retry_aborted = True
                timer = self._timer
                self._final_exception = response
                self._event.set()
            # save off current errbacks inside lock for execution outside it --
            # prevents case where _final_exception is set, then an errback is
            # added and executed on the spot, then executed again as a
            # registered errback
            to_call = tuple(
                partial(fn, response, *args, **kwargs)
                for (fn, args, kwargs) in self._errbacks
            )

        if timer:
            timer.cancel()
        if self._metrics is not None:
            self._metrics.request_timer.addValue(time.time() - self._start_time)

        # apply each callback
        for callback_partial in to_call:
            callback_partial()

    def _handle_request_error(self, response, host, page_generation=None, retry_context=None,
                              message=None):
        if page_generation is None:
            page_generation = self._page_generation
        if message is None:
            message = self._retry_message(retry_context)
        cl = getattr(message, 'consistency_level', None)
        retry = self._retry_policy.on_request_error(
            self.query, cl, error=response, retry_num=self._query_retries)
        self._handle_retry_decision(retry, response, host, page_generation, message)

    def _handle_retry_decision(self, retry_decision, response, host, page_generation=None,
                               message=None):

        def exception_from_response(response):
            if hasattr(response, 'to_exception'):
                return response.to_exception()
            else:
                return response
        if len(retry_decision) == 2:
            retry_type, consistency = retry_decision
            delay = 0
        elif len(retry_decision) == 3:
            retry_type, consistency, delay = retry_decision

        if page_generation is not None and page_generation != self._page_generation:
            return
        error = exception_from_response(response)
        self._errors[host] = error
        if retry_type in (RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST):
            reuse = retry_type == RetryPolicy.RETRY
            self._retry(reuse, consistency, host, delay, retry_error=error,
                        page_generation=page_generation, message=message, increment_retry=True)
        elif retry_type is RetryPolicy.RETHROW:
            self._set_final_exception(error, page_generation=page_generation)
        else:  # IGNORE
            if self._metrics is not None:
                self._metrics.on_ignore()
            self._set_final_result(None, page_generation=page_generation)

    def _retry(self, reuse_connection, consistency_level, host, delay,
               retry_error=None, page_generation=None, message=None, increment_retry=False):
        with self._callback_lock:
            if self._is_final() or (page_generation is not None and
                                    page_generation != self._page_generation):
                return
            page_generation = self._page_generation
            if increment_retry:
                self._query_retries += 1
            # Each delayed attempt keeps the effective consistency selected for
            # its own failure, including through internal USE/PREPARE recovery.
            retry_message = copy(self.message if message is None else message)
            original_cl = getattr(retry_message, 'consistency_level', None)
            if consistency_level is not None:
                if (ConsistencyLevel.is_serial(original_cl) and
                        not ConsistencyLevel.is_serial(consistency_level)):
                    log.debug("Retry policy attempted to downgrade serial consistency %s to %s; "
                              "keeping original consistency level.",
                              ConsistencyLevel.value_to_name.get(original_cl, original_cl),
                              ConsistencyLevel.value_to_name.get(consistency_level, consistency_level))
                else:
                    retry_message.consistency_level = consistency_level
                    # Only an explicit override changes future attempts/pages.
                    # A None override retains this failed attempt's snapshot.
                    self.message = copy(self.message)
                    self.message.consistency_level = consistency_level

        if self._metrics is not None:
            self._metrics.on_retry()
        # don't retry on the event loop thread
        self.session.cluster.scheduler.schedule_with_shutdown(
            delay, partial(self._abort_retry, page_generation),
            self._retry_task, reuse_connection, host, page_generation,
            retry_error=retry_error, retry_message=retry_message)

    def _abort_retry(self, page_generation):
        self._set_final_exception(ConnectionShutdown(
            "Cluster scheduler was shut down before the retry could run"),
            retry_abort_generation=page_generation)

    @staticmethod
    def _same_retry_host(first, second):
        if (isinstance(first, Host) and isinstance(second, Host) and
                first.host_id is not None and second.host_id is not None):
            return first.host_id == second.host_id
        return getattr(first, 'endpoint', first) == getattr(second, 'endpoint', second)

    def _retry_task(self, reuse_connection, host, page_generation=None,
                    retry_error=None, retry_context=None, retry_message=None):
        if self._is_final() or (page_generation is not None and
                                page_generation != self._page_generation) or \
                not self._retry_context_is_current(retry_context):
            return

        if page_generation is None:
            with self._callback_lock:
                page_generation = (retry_context.page_generation if retry_context is not None
                                   else self._page_generation)

        # Internal work can recover without consulting application policy,
        # while retaining a prior policy destination for the eventual resend.
        if retry_error is None and retry_context is not None:
            reuse_connection = retry_context.reuse_connection
            host, retry_error = retry_context.host, retry_context.error
        if retry_error is None:
            if self._control_connection_query_attempted:
                self._control_connection_query_attempted = False
                self.send_request(page_generation=page_generation)
                return
            if reuse_connection and self._query(host, page_generation=page_generation) is not None:
                return
            self.send_request(page_generation=page_generation)
            return

        if self._time_remaining is not None and self._time_remaining <= 0:
            self._on_timeout(page_generation=page_generation)
            return

        self._clear_failed_send_frames(retry_error)

        # Capture this per attempt. An independent speculative retry must not
        # replace the destination of an earlier PREPARE or keyspace continuation.
        if retry_message is None:
            retry_message = self._retry_message(retry_context)
        retry_context = _RetryContext(
            reuse_connection, host, retry_error, page_generation, retry_message)
        self._control_connection_query_attempted = False
        if not reuse_connection:
            self.send_request(retry_context=retry_context, page_generation=page_generation)
            return

        self._retry_same_host(retry_context)

    @staticmethod
    def _clear_failed_send_frames(retry_error):
        # Our completed send frames can retain preceding retry contexts. Errors
        # and causes may be shared with other futures and application code: only
        # clear driver-owned send frames, preserving all application frames.
        # Only failed sends retain encoded payloads. Shared shutdown errors
        # can contain growing application tracebacks and need no frame cleanup.
        errors = ([retry_error] if issubclass(type(retry_error), ConnectionSendError)
                  else [])
        seen = set()
        seen_frames = set()
        while errors:
            error = errors.pop()
            if not issubclass(type(error), BaseException) or id(error) in seen:
                continue
            seen.add(id(error))
            tb = error.__traceback__
            while tb is not None:
                frame = tb.tb_frame
                while frame is not None and id(frame) not in seen_frames:
                    seen_frames.add(id(frame))
                    module = frame.f_globals.get('__name__')
                    name = frame.f_code.co_name.rsplit('.', 1)[-1]
                    if ((module == __name__ and name in
                         ('_query', '_query_control_connection',
                          '_set_control_connection_keyspace',
                          '_control_connection_keyspace_set',
                          '_handle_control_connection_response',
                          '_send_control_connection_message', 'send_request',
                          '_retry_same_host', '_retry_task')) or
                            (module == 'cassandra.connection' and name == 'send_msg')):
                        try:
                            frame.clear()
                        except RuntimeError:
                            # Immediate retries may still be in the send stack.
                            pass
                    frame = frame.f_back
                tb = tb.tb_next
            errors.extend(cause for cause in (error.__cause__, error.__context__)
                          if cause is not None)

    def _retry_message(self, retry_context):
        if retry_context is not None and retry_context.message is not None:
            return retry_context.message
        return self.message

    def _retry_context_is_current(self, retry_context):
        return retry_context is None or retry_context.page_generation == self._page_generation

    def _retry_host_allowed(self, host, retry_context):
        if retry_context is None:
            return True
        return (self._same_retry_host(host, retry_context.host) ==
                retry_context.reuse_connection)

    def _retry_same_host(self, retry_context):
        host = retry_context.host
        page_generation = retry_context.page_generation
        if self._is_final() or not self._retry_context_is_current(retry_context):
            return True
        if self._time_remaining is not None and self._time_remaining <= 0:
            self._on_timeout(page_generation=page_generation)
            return True
        query_host = host
        if isinstance(host, Host) and host.host_id is not None:
            query_host = self.session.cluster.metadata.get_host_by_host_id(host.host_id)
        if query_host is not None and self._query(query_host, retry_context=retry_context) is not None:
            return True
        if not self._retry_context_is_current(retry_context):
            return True
        if self._fallback_to_control_connection():
            if self._query_control_connection(retry_context=retry_context) is not None:
                return True
        if not self._retry_context_is_current(retry_context):
            return True
        if self._timeout_before_send or (self._time_remaining is not None and
                                         self._time_remaining <= 0):
            self._on_timeout(page_generation=page_generation)
        else:
            self._set_final_exception(retry_context.error, retry_context=retry_context)
        return False

    def result(self):
        """
        Return the final result or raise an Exception if errors were
        encountered.  If the final result or error has not been set
        yet, this method will block until it is set, or the timeout
        set for the request expires.

        Timeout is specified in the Session request execution functions.
        If the timeout is exceeded, an :exc:`cassandra.OperationTimedOut` will be raised.
        This is a client-side timeout. For more information
        about server-side coordinator timeouts, see :class:`.policies.RetryPolicy`.

        Example usage::

            >>> future = session.execute_async("SELECT * FROM mycf")
            >>> # do other stuff...

            >>> try:
            ...     rows = future.result()
            ...     for row in rows:
            ...         ... # process results
            ... except Exception:
            ...     log.exception("Operation failed:")

        """
        self._event.wait()
        if self._final_result is not _NOT_SET:
            return ResultSet(self, self._final_result)
        else:
            raise self._final_exception

    def get_query_trace_ids(self):
        """
        Returns the trace session ids for this future, if tracing was enabled (does not fetch trace data).
        """
        return [trace.trace_id for trace in self._query_traces]

    def get_query_trace(self, max_wait=None, query_cl=ConsistencyLevel.LOCAL_ONE):
        """
        Fetches and returns the query trace of the last response, or `None` if tracing was
        not enabled.

        Note that this may raise an exception if there are problems retrieving the trace
        details from Cassandra. If the trace is not available after `max_wait`,
        :exc:`cassandra.query.TraceUnavailable` will be raised.

        If the ResponseFuture is not done (async execution) and you try to retrieve the trace,
        :exc:`cassandra.query.TraceUnavailable` will be raised.

        `query_cl` is the consistency level used to poll the trace tables.
        """
        if self._final_result is _NOT_SET and self._final_exception is None:
            raise TraceUnavailable(
                "Trace information was not available. The ResponseFuture is not done.")

        if self._query_traces:
            return self._get_query_trace(len(self._query_traces) - 1, max_wait, query_cl)

    def get_all_query_traces(self, max_wait_per=None, query_cl=ConsistencyLevel.LOCAL_ONE):
        """
        Fetches and returns the query traces for all query pages, if tracing was enabled.

        See note in :meth:`~.get_query_trace` regarding possible exceptions.
        """
        if self._query_traces:
            return [self._get_query_trace(i, max_wait_per, query_cl) for i in range(len(self._query_traces))]
        return []

    def _get_query_trace(self, i, max_wait, query_cl):
        trace = self._query_traces[i]
        if not trace.events:
            trace.populate(max_wait=max_wait, query_cl=query_cl)
        return trace

    def add_callback(self, fn, *args, **kwargs):
        """
        Attaches a callback function to be called when the final results arrive.

        By default, `fn` will be called with the results as the first and only
        argument.  If `*args` or `**kwargs` are supplied, they will be passed
        through as additional positional or keyword arguments to `fn`.

        If an error is hit while executing the operation, a callback attached
        here will not be called.  Use :meth:`.add_errback()` or :meth:`add_callbacks()`
        if you wish to handle that case.

        If the final result has already been seen when this method is called,
        the callback will be called immediately (before this method returns).

        Note: in the case that the result is not available when the callback is added,
        the callback is executed by IO event thread. This means that the callback
        should not block or attempt further synchronous requests, because no further
        IO will be processed until the callback returns.

        **Important**: if the callback you attach results in an exception being
        raised, **the exception will be ignored**, so please ensure your
        callback handles all error cases that you care about.

        Usage example::

            >>> session = cluster.connect("mykeyspace")

            >>> def handle_results(rows, start_time, should_log=False):
            ...     if should_log:
            ...         log.info("Total time: %f", time.time() - start_time)
            ...     ...

            >>> future = session.execute_async("SELECT * FROM users")
            >>> future.add_callback(handle_results, time.time(), should_log=True)

        """
        run_now = False
        with self._callback_lock:
            # Always add fn to self._callbacks, even when we're about to
            # execute it, to prevent races with functions like
            # start_fetching_next_page that reset _final_result
            self._callbacks.append((fn, args, kwargs))
            if self._final_result is not _NOT_SET:
                run_now = True
        if run_now:
            fn(self._final_result, *args, **kwargs)
        return self

    def add_errback(self, fn, *args, **kwargs):
        """
        Like :meth:`.add_callback()`, but handles error cases.
        An Exception instance will be passed as the first positional argument
        to `fn`.
        """
        run_now = False
        with self._callback_lock:
            # Always add fn to self._errbacks, even when we're about to execute
            # it, to prevent races with functions like start_fetching_next_page
            # that reset _final_exception
            self._errbacks.append((fn, args, kwargs))
            if self._final_exception:
                run_now = True
        if run_now:
            fn(self._final_exception, *args, **kwargs)
        return self

    def add_callbacks(self, callback, errback,
                      callback_args=(), callback_kwargs=None,
                      errback_args=(), errback_kwargs=None):
        """
        A convenient combination of :meth:`.add_callback()` and
        :meth:`.add_errback()`.

        Example usage::

            >>> session = cluster.connect()
            >>> query = "SELECT * FROM mycf"
            >>> future = session.execute_async(query)

            >>> def log_results(results, level='debug'):
            ...     for row in results:
            ...         log.log(level, "Result: %s", row)

            >>> def log_error(exc, query):
            ...     log.error("Query '%s' failed: %s", query, exc)

            >>> future.add_callbacks(
            ...     callback=log_results, callback_kwargs={'level': 'info'},
            ...     errback=log_error, errback_args=(query,))

        """
        self.add_callback(callback, *callback_args, **(callback_kwargs or {}))
        self.add_errback(errback, *errback_args, **(errback_kwargs or {}))

    def clear_callbacks(self):
        with self._callback_lock:
            self._callbacks = []
            self._errbacks = []

    def __str__(self):
        result = "(no result yet)" if self._final_result is _NOT_SET else self._final_result
        return "<ResponseFuture: query='%s' request_id=%s result=%s exception=%s coordinator_host=%s>" \
               % (self.query, self._req_id, result, self._final_exception, self.coordinator_host)
    __repr__ = __str__


class QueryExhausted(Exception):
    """
    Raised when :meth:`.ResponseFuture.start_fetching_next_page()` is called and
    there are no more pages.  You can check :attr:`.ResponseFuture.has_more_pages`
    before calling to avoid this.

    .. versionadded:: 2.0.0
    """
    pass


class ResultSet(object):
    """
    An iterator over the rows from a query result. Also supplies basic equality
    and indexing methods for backward-compatability. These methods materialize
    the entire result set (loading all pages), and should only be used if the
    total result size is understood. Warnings are emitted when paged results
    are materialized in this fashion.

    You can treat this as a normal iterator over rows::

        >>> from cassandra.query import SimpleStatement
        >>> statement = SimpleStatement("SELECT * FROM users", fetch_size=10)
        >>> for user_row in session.execute(statement):
        ...     process_user(user_row)

    Whenever there are no more rows in the current page, the next page will
    be fetched transparently.  However, note that it *is* possible for
    an :class:`Exception` to be raised while fetching the next page, just
    like you might see on a normal call to ``session.execute()``.
    """

    def __init__(self, response_future, initial_response):
        self.response_future = response_future
        self.column_names = response_future._col_names
        self.column_types = response_future._col_types
        self._set_current_rows(initial_response)
        self._page_iter = None
        self._list_mode = False

    @property
    def has_more_pages(self):
        """
        True if the last response indicated more pages; False otherwise
        """
        return self.response_future.has_more_pages

    @property
    def current_rows(self):
        """
        The list of current page rows. May be empty; this does not mean
        there is no more data. Use `has_more_pages()` for that.
        """
        return self._current_rows or []

    def all(self):
        """
        Returns all the remaining rows as a list. This is basically
        a convenient shortcut to `list(result_set)`.

        This function is not recommended for queries that return a large number of elements.
        """
        return list(self)

    def one(self):
        """
        Return a single row of the results or None if empty. This is basically
        a shortcut to `result_set.current_rows[0]` and should only be used when
        you know a query returns a single row. Consider using an iterator if the
        ResultSet contains more than one row.
        """
        row = None
        if self._current_rows:
            try:
                row = self._current_rows[0]
            except TypeError:  # generator object is not subscriptable, PYTHON-1026
                row = next(iter(self._current_rows))

        return row

    def __iter__(self):
        if self._list_mode:
            return iter(self._current_rows)
        self._page_iter = iter(self._current_rows)
        return self

    def next(self):
        try:
            return next(self._page_iter)
        except StopIteration:
            if not self.response_future.has_more_pages:
                if not self._list_mode:
                    self._current_rows = []
                raise

        if not self.response_future._continuous_paging_session:
            self.fetch_next_page()
            self._page_iter = iter(self._current_rows)

            # Some servers can return empty pages in this case; Scylla is known to do
            # so in some circumstances.  Guard against this by recursing to handle
            # the next(iter) call.  If we have an empty page in that case it will
            # get handled by the StopIteration handler when we recurse.
            return self.next()

        return next(self._page_iter)

    __next__ = next

    def fetch_next_page(self):
        """
        Manually, synchronously fetch the next page. Supplied for manually retrieving pages
        and inspecting :meth:`~.current_page`. It is not necessary to call this when iterating
        through results; paging happens implicitly in iteration.
        """
        if self.response_future.has_more_pages:
            self.response_future.start_fetching_next_page()
            result = self.response_future.result()
            self._current_rows = result._current_rows  # ResultSet has already _set_current_rows to the appropriate form
        else:
            self._current_rows = []

    def _set_current_rows(self, result):
        if isinstance(result, Mapping):
            self._current_rows = [result] if result else []
            return
        try:
            iter(result)  # can't check directly for generator types because cython generators are different
            self._current_rows = result
        except TypeError:
            self._current_rows = [result] if result else []

    def _fetch_all(self):
        self._current_rows = list(self)
        self._page_iter = None

    def _enter_list_mode(self, operator):
        if self._list_mode:
            return
        if self._page_iter:
            raise RuntimeError("Cannot use %s when results have been iterated." % operator)
        if self.response_future.has_more_pages:
            log.warning("Using %s on paged results causes entire result set to be materialized.", operator)
        self._fetch_all()  # done regardless of paging status in case the row factory produces a generator
        self._list_mode = True

    def __eq__(self, other):
        self._enter_list_mode("equality operator")
        return self._current_rows == other

    def __getitem__(self, i):
        if i == 0:
            warn("ResultSet indexing support will be removed in 4.0. Consider using "
                 "ResultSet.one() to get a single row.", DeprecationWarning)
        self._enter_list_mode("index operator")
        return self._current_rows[i]

    def __nonzero__(self):
        return bool(self._current_rows)

    __bool__ = __nonzero__

    def get_query_trace(self, max_wait_sec=None):
        """
        Gets the last query trace from the associated future.
        See :meth:`.ResponseFuture.get_query_trace` for details.
        """
        return self.response_future.get_query_trace(max_wait_sec)

    def get_all_query_traces(self, max_wait_sec_per=None):
        """
        Gets all query traces from the associated future.
        See :meth:`.ResponseFuture.get_all_query_traces` for details.
        """
        return self.response_future.get_all_query_traces(max_wait_sec_per)

    def cancel_continuous_paging(self):
        try:
            self.response_future._continuous_paging_session.cancel()
        except AttributeError:
            raise DriverException("Attempted to cancel paging with no active session. This is only for requests with ContinuousPagingOptions.")

    batch_regex = re.compile(r'^\s*BEGIN\s+[a-zA-Z]*\s*BATCH')

    @property
    def was_applied(self):
        """
        For LWT results, returns whether the transaction was applied.

        Result is indeterminate if called on a result that was not an LWT request or on
        a :class:`.query.BatchStatement` containing LWT. In the latter case either all the batch
        succeeds or fails.

        Only valid when one of the internal row factories is in use.
        """
        if self.response_future.row_factory not in (named_tuple_factory, dict_factory, tuple_factory):
            raise RuntimeError("Cannot determine LWT result with row factory %s" % (self.response_future.row_factory,))

        is_batch_statement = isinstance(self.response_future.query, BatchStatement) \
                            or (isinstance(self.response_future.query, SimpleStatement) and self.batch_regex.match(self.response_future.query.query_string))
        if is_batch_statement and (not self.column_names or self.column_names[0] != "[applied]"):
            raise RuntimeError("No LWT were present in the BatchStatement")

        if not is_batch_statement and len(self.current_rows) != 1:
            raise RuntimeError("LWT result should have exactly one row. This has %d." % (len(self.current_rows)))

        row = self.current_rows[0]
        if isinstance(row, tuple):
            return row[0]
        else:
            return row['[applied]']

    @property
    def paging_state(self):
        """
        Server paging state of the query. Can be `None` if the query was not paged.

        The driver treats paging state as opaque, but it may contain primary key data, so applications may want to
        avoid sending this to untrusted parties.
        """
        return self.response_future._paging_state
