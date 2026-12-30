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
Connection pooling and host management.
"""
from concurrent.futures import Future
from contextlib import contextmanager
from functools import total_ordering
import logging
import time
import random
import copy
import uuid
from threading import Lock, RLock, Condition
import weakref
try:
    from weakref import WeakSet
except ImportError:
    from cassandra.util import WeakSet  # NOQA

from cassandra import AuthenticationFailed, _lifecycle
from cassandra.connection import (ConnectionException, ConnectionSendError, EndPoint,
                                  DefaultEndPoint, UnixSocketEndPoint, ClientRoutesEndPoint)
from cassandra.policies import HostDistance

# Default for routing_tablet: "not looked up" (None means looked up, no tablet).
_TABLET_NOT_LOOKED_UP = object()

log = logging.getLogger(__name__)
_NOT_SET = object()


class NoConnectionsAvailable(Exception):
    """
    All existing connections to a given host are busy, or there are
    no open connections.
    """
    pass


@total_ordering
class Host(object):
    """
    Represents a single Cassandra node.
    """

    broadcast_address = None
    """
    broadcast address configured for the node, *if available*:

    'system.local.broadcast_address' or 'system.peers.peer' (Cassandra 2-3)
    'system.local.broadcast_address' or 'system.peers_v2.peer' (Cassandra 4)

    This is not present in the ``system.local`` table for older versions of Cassandra.
    """

    broadcast_port = None
    """
    broadcast port configured for the node, *if available*:

    'system.local.broadcast_port' or 'system.peers_v2.peer_port' (Cassandra 4)

    This is queried even when :attr:`~.Cluster.token_metadata_enabled` is
    ``False``, if the server supports port metadata.
    """

    broadcast_rpc_address = None
    """
    The broadcast rpc address of the node:

    'system.local.rpc_address' or 'system.peers.rpc_address' (Cassandra 3)
    'system.local.rpc_address' or 'system.peers.native_transport_address (DSE  6+)'
    'system.local.rpc_address' or 'system.peers_v2.native_address (Cassandra 4)'
    """

    broadcast_rpc_port = None
    """
    The broadcast rpc port of the node, *if available*:
    
    'system.local.rpc_port' or 'system.peers.native_transport_port' (DSE 6+)
    'system.local.rpc_port' or 'system.peers_v2.native_port' (Cassandra 4)
    """

    listen_address = None
    """
    listen address configured for the node, *if available*:

    'system.local.listen_address'

    This is only available in the ``system.local`` table for newer versions of Cassandra. Usually the
    same as ``broadcast_address`` unless configured differently in cassandra.yaml.
    """

    listen_port = None
    """
    listen port configured for the node, *if available*:

    'system.local.listen_port'

    This is only available in the ``system.local`` table for newer versions of Cassandra. It is also not
    queried if :attr:`~.Cluster.token_metadata_enabled` is ``False``.
    """

    conviction_policy = None
    """
    A :class:`~.ConvictionPolicy` instance for determining when this node should
    be marked up or down.
    """

    is_up = None
    """
    :const:`True` if the node is considered up, :const:`False` if it is
    considered down, and :const:`None` if it is not known if the node is
    up or down.
    """

    release_version = None
    """
    release_version as queried from the control connection system tables
    """

    dse_version = None
    """
    dse_version as queried from the control connection system tables. Only populated when connecting to
    DSE with this property available. Not queried if :attr:`~.Cluster.token_metadata_enabled` is ``False``.
    """

    dse_workload = None
    """
    DSE workload queried from the control connection system tables. Only populated when connecting to
    DSE with this property available. Not queried if :attr:`~.Cluster.token_metadata_enabled` is ``False``.
    This is a legacy attribute that does not portray multiple workloads in a uniform fashion.
    See also :attr:`~.Host.dse_workloads`.
    """

    dse_workloads = None
    """
    DSE workloads set, queried from the control connection system tables. Only populated when connecting to
    DSE with this property available (added in DSE 5.1).
    Not queried if :attr:`~.Cluster.token_metadata_enabled` is ``False``.
    """

    _host_id = None
    _datacenter = None
    _rack = None
    _reconnection_handler = None
    lock = None

    _currently_handling_node_up = False
    _currently_handling_node_down = False
    _down_event_generation = 0
    _health_generation = 0
    _lifecycle_pending = False
    _pending_host_addition = False
    _pending_host_addition_notification = False
    _pending_host_addition_callback = None

    sharding_info = None

    def __init__(self, endpoint, conviction_policy_factory, datacenter=None, rack=None, host_id=None):
        if endpoint is None:
            raise ValueError("endpoint may not be None")
        if conviction_policy_factory is None:
            raise ValueError("conviction_policy_factory may not be None")

        if not isinstance(host_id, uuid.UUID):
            raise TypeError("host_id must be a uuid.UUID")
        if host_id.int == 0:
            raise ValueError("host_id may not be the nil UUID")

        self._endpoint = endpoint if isinstance(endpoint, EndPoint) else DefaultEndPoint(endpoint)
        self._host_id = host_id
        self._is_removed = False
        self.conviction_policy = conviction_policy_factory(self)
        self.set_location_info(datacenter, rack)
        self.lock = RLock()

    @property
    def endpoint(self):
        """
        The read-only :class:`~.connection.EndPoint` to connect to the node.

        When the endpoint changes, the driver replaces this Host with a new
        object carrying the same :attr:`host_id` and retires the old object.
        """
        return self._endpoint

    @property
    def address(self):
        """
        The IP address of the endpoint. This is the RPC address the driver uses when connecting to the node.
        """
        # backward compatibility
        return self.endpoint.address

    @property
    def host_id(self):
        """
        The immutable unique identifier of the Cassandra node.
        """
        return self._host_id

    @property
    def datacenter(self):
        """ The datacenter the node is in.  """
        return self._datacenter

    @property
    def rack(self):
        """ The rack the node is in.  """
        return self._rack

    def set_location_info(self, datacenter, rack):
        """
        Sets the datacenter and rack for this node. Intended for internal
        use (by the control connection, which periodically checks the
        ring topology) only.
        """
        self._datacenter = datacenter
        self._rack = rack

    def set_up(self):
        if not self.is_up:
            log.debug("Host %s is now marked up", self.endpoint)
        self.conviction_policy.reset()
        self.is_up = True

    def set_down(self):
        self.is_up = False

    def signal_connection_failure(self, connection_exc):
        return self.conviction_policy.add_failure(connection_exc)

    def is_currently_reconnecting(self):
        return self._reconnection_handler is not None

    def get_and_set_reconnection_handler(self, new_handler):
        """
        Atomically replaces the reconnection handler for this
        host.  Intended for internal use only.
        """
        with self.lock:
            old = self._reconnection_handler
            self._reconnection_handler = new_handler
            return old

    def _clear_reconnection_handler(self, handler):
        with self.lock:
            if self._reconnection_handler is not handler:
                return False
            self._reconnection_handler = None
            return not self._is_removed

    def __eq__(self, other):
        if not isinstance(other, Host):
            return NotImplemented
        return self.host_id == other.host_id

    def __hash__(self):
        return hash(self.host_id)

    def __lt__(self, other):
        if not isinstance(other, Host):
            return NotImplemented
        return self.host_id < other.host_id

    def __str__(self):
        return str(self.endpoint)

    def __repr__(self):
        dc = (" %s" % (self._datacenter,)) if self._datacenter else ""
        return "<%s: %s%s>" % (self.__class__.__name__, self.endpoint, dc)


class _ReconnectionHandler(object):
    """
    Abstract class for attempting reconnections with a given
    schedule and scheduler.
    """

    _cancelled = False
    _clear_handler_before_reconnection = False

    # Whether on_reconnection() keeps the connection it is handed. A handler
    # that only uses it to probe the host leaves this False and run() closes
    # the connection for it.
    _keeps_connection = False

    def __init__(self, scheduler, schedule, callback, *callback_args, **callback_kwargs):
        self.scheduler = scheduler
        self.schedule = schedule
        self.callback = callback
        self.callback_args = callback_args
        self.callback_kwargs = callback_kwargs

    def start(self):
        if self._cancelled:
            log.debug("Reconnection handler was cancelled before starting")
            return

        first_delay = next(self.schedule)
        self.scheduler.schedule(first_delay, self.run)

    def run(self):
        if self._cancelled:
            return

        conn = None
        handed_off = False
        try:
            conn = self.try_reconnect()
        except Exception as exc:
            try:
                next_delay = next(self.schedule)
            except StopIteration:
                # the schedule has been exhausted
                next_delay = None

            # call on_exception for logging purposes even if next_delay is None
            if self.on_exception(exc, next_delay):
                if next_delay is None:
                    log.warning(
                        "Will not continue to retry reconnection attempts "
                        "due to an exhausted retry schedule")
                else:
                    self.scheduler.schedule(next_delay, self.run)
        else:
            if not self._cancelled:
                # Mark the handoff before it happens: on_reconnection() adopts
                # the connection and may then raise (installing the new control
                # connection closes the old one, which runs user callbacks). If
                # the flag were set afterwards, that raise would leave us
                # closing a connection the subclass is already using.
                handed_off = self._keeps_connection
                if (self._clear_handler_before_reconnection and
                        not self._release_reconnection_handler()):
                    return
                self.on_reconnection(conn)
                if not self._clear_handler_before_reconnection:
                    self._release_reconnection_handler()
        finally:
            if conn and not handed_off:
                conn.close()

    def cancel(self):
        self._cancelled = True

    def _release_reconnection_handler(self):
        self.callback(*(self.callback_args), **(self.callback_kwargs))
        return True

    def try_reconnect(self):
        """
        Subclasses must implement this method.  It should attempt to
        open a new Connection and return it; if a failure occurs, an
        Exception should be raised.
        """
        raise NotImplementedError()

    def on_reconnection(self, connection):
        """
        Called when a new Connection is successfully opened.  Nothing is
        done by default.
        """
        pass

    def on_exception(self, exc, next_delay):
        """
        Called when an Exception is raised when trying to connect.
        `exc` is the Exception that was raised and `next_delay` is the
        number of seconds (as a float) that the handler will wait before
        attempting to connect again.

        Subclasses should return :const:`False` if no more attempts to
        connection should be made, :const:`True` otherwise.  The default
        behavior is to always retry unless the error is an
        :exc:`.AuthenticationFailed` instance.
        """
        if isinstance(exc, AuthenticationFailed):
            return False
        else:
            return True


class _HostReconnectionHandler(_ReconnectionHandler):

    # Host reconnection callbacks can synchronously start another reconnector
    # when rebuilding pools fails. Clear this handler first so that failure is
    # not suppressed as already reconnecting and post-callback cleanup cannot
    # clear the successor.
    _clear_handler_before_reconnection = True

    def __init__(self, host, connection_factory, is_host_addition, on_add, on_up, *args, **kwargs):
        _ReconnectionHandler.__init__(self, *args, **kwargs)
        self.is_host_addition = is_host_addition
        self.on_add = on_add
        self.on_up = on_up
        self.host = host
        self.connection_factory = connection_factory

    def start(self):
        try:
            _ReconnectionHandler.start(self)
        except StopIteration:
            # An empty schedule means this handler will never run.
            self._release_slot()

    def _release_slot(self):
        with self.host.lock:
            if self.host._reconnection_handler is self:
                self.host._reconnection_handler = None

    def try_reconnect(self):
        return self.connection_factory()

    def _release_reconnection_handler(self):
        return self.host._clear_reconnection_handler(self)

    def on_reconnection(self, connection):
        log.info("Successful reconnection to %s, marking node up if it isn't already", self.host)
        if self.is_host_addition:
            self.on_add(self.host)
        else:
            self.on_up(self.host)

    def on_exception(self, exc, next_delay):
        if isinstance(exc, AuthenticationFailed):
            keep_retrying = False
        else:
            log.warning("Error attempting to reconnect to %s, scheduling retry in %s seconds: %s",
                        self.host, next_delay, exc)
            log.debug("Reconnection error details", exc_info=True)
            keep_retrying = True

        if not keep_retrying or next_delay is None:
            # This handler will never run again. Release the slot it occupies,
            # or a later DOWN event will mistake it for a live reconnector.
            self._release_slot()

        return keep_retrying


class HostConnection(object):
    """
    When using v3 of the native protocol, this is useddue to the increased in-flight capacity
    of individual connections.
    """

    host = None
    host_distance = None
    is_shutdown = False
    shutdown_on_error = False

    _session = None
    _lock = None
    _keyspace = None

    # If the number of excess connections exceeds the number of shards times
    # the number below, all excess connections will be closed.
    max_excess_connections_per_shard_multiplier = 3

    supports_tablet_routing = False

    def __init__(self, host, host_distance, session, _ownership=None):
        self.host = host
        self.endpoint = host.endpoint
        self.host_distance = host_distance
        self._session = weakref.proxy(session)
        self._session_ref = weakref.ref(session)
        self._lock = Lock()
        # Failure reservations hold membership while return_connection and
        # shutdown re-enter it.
        self._membership_lock = RLock()
        self._ownership = _ownership or _lifecycle.PoolOwnershipReservation(
            session, host, self.endpoint)
        # this is used in conjunction with the connection streams. Not using the connection lock because the connection can be replaced in the lifetime of the pool.
        self._stream_available_condition = Condition(Lock())
        self._replacement_connections = {}
        self._connecting = set()
        self._connection_attempts = {}
        self._connections = {}
        self._pending_connections = []
        # A pool of additional connections which are not used but affect how Scylla
        # assigns shards to them. Scylla tends to assign the shard which has
        # the lowest number of connections. If connections are not distributed
        # evenly at the moment, we might need to open several dummy connections
        # to other shards before Scylla returns a connection to the shards we are
        # interested in.
        # After we get at least one connection for each shard, we can close
        # the additional connections.
        self._excess_connections = set()
        # Contains connections which shouldn't be used anymore
        # and are waiting until all requests time out or complete
        # so that we can dispose of them.
        self._trash = set()
        self._shard_connections_futures = []
        self.advanced_shardaware_block_until = 0
        self._client_routes_shard_mismatch_warned = False

        if host_distance == HostDistance.IGNORED:
            log.debug("Not opening connection to ignored host %s", self.host)
            self._ownership.published = _ownership is None
            return
        elif host_distance == HostDistance.REMOTE and not session.cluster.connect_to_remote_hosts:
            log.debug("Not opening connection to remote host %s", self.host)
            self._ownership.published = _ownership is None
            return

        log.debug("Initializing connection for host %s", self.host)
        first_connection = session.cluster.connection_factory(self.endpoint, on_orphaned_stream_released=self.on_orphaned_stream_released)
        log.debug("First connection created to %s for shard_id=%s", self.host, first_connection.features.shard_id)
        self._keyspace = session.keyspace
        try:
            published = self._sync_keyspace(first_connection, expected=None)
        except Exception:
            first_connection.close()
            raise
        if not published:
            first_connection.close()
            return
        if first_connection.features.sharding_info and not self._session.cluster.shard_aware_options.disable:
            with self._connection_guard() as current:
                if current:
                    self.host.sharding_info = first_connection.features.sharding_info
            if not current:
                self.shutdown()
                return
            try:
                self._open_connections_for_all_shards(
                    first_connection.features.shard_id)
            except Exception:
                self.shutdown()
                raise

        self.supports_tablet_routing = first_connection.features.tablets_routing_v1 \
                                       or first_connection.features.tablets_routing_v2

        log.debug("Finished initializing connection for host %s", self.host)
        self._ownership.published = _ownership is None

    def _get_connection_for_routing_key(self, routing_key=None, keyspace=None, table=None, routing_token=None,
                                        routing_tablet=_TABLET_NOT_LOOKED_UP):
        if self.is_shutdown:
            raise ConnectionException(
                "Pool for %s is shutdown" % (self.host,), self.host)

        if not self._connections:
            raise NoConnectionsAvailable()

        shard_id = None
        if not self._session.cluster.shard_aware_options.disable and self.host.sharding_info and routing_key:
            # Reuse the token computed once for this request when available, so
            # the routing-key hash runs once per request instead of again here;
            # fall back to hashing the routing key directly otherwise. The caller
            # leaves the token unset when the cluster's partitioner cannot be
            # hashed (see Session._create_response_future), so the fallback has to
            # make the same check rather than retry a hash that would raise.
            metadata = self._session.cluster.metadata
            t = routing_token
            if t is None and metadata.token_map is not None and metadata.can_support_partitioner():
                t = metadata.token_map.token_class.from_key(routing_key)
            if t is not None and self.supports_tablet_routing and table is not None:
                if routing_tablet is not _TABLET_NOT_LOOKED_UP:
                    # The caller already did the lookup; None means no tablet.
                    tablet = routing_tablet
                else:
                    if keyspace is None:
                        keyspace = self._keyspace
                    tablet = self._session.cluster.metadata._tablets.get_tablet_for_key(keyspace, table, t)

                # In both V1 and V2 the request is sent to this host, so we pick
                # the shard that this host owns for the tablet. Leader-aware host
                # selection (V2) happens earlier, in the load balancing policy.
                if tablet is not None:
                    shard_id = tablet.get_replica_shard_id(self.host.host_id)

            if shard_id is None and t is not None:
                shard_id = self.host.sharding_info.shard_id_from_token(t.value)

        conn = self._connections.get(shard_id)

        # missing shard aware connection to shard_id, let's schedule an
        # optimistic try to connect to it
        if shard_id is not None:
            if conn:
                if conn.orphaned_threshold_reached and shard_id not in self._connecting:
                    # The connection has met its orphaned stream ID limit
                    # and needs to be replaced. Start opening a connection
                    # to the same shard and replace when it is opened.
                    self._submit_shard_attempt(shard_id, _coalesce=True)
                    log.debug(
                        "Connection to shard_id=%i reached orphaned stream limit, replacing on host %s (%s/%i)",
                        shard_id,
                        self.host,
                        len(self._connections),
                        self.host.sharding_info.shards_count
                    )
            elif shard_id not in self._connecting:
                # rate controlled optimistic attempt to connect to a missing shard
                self._submit_shard_attempt(shard_id, _coalesce=True)
                log.debug(
                    "Trying to connect to missing shard_id=%i on host %s (%s/%i)",
                    shard_id,
                    self.host,
                    len(self._connections),
                    self.host.sharding_info.shards_count
                )

        if conn and not conn.is_closed:
            return conn
        active_connections = [conn for conn in list(self._connections.values()) if not conn.is_closed]
        if active_connections:
            return random.choice(active_connections)
        return random.choice(list(self._connections.values()))

    def borrow_connection(self, timeout, routing_key=None, keyspace=None, table=None,
                          routing_token=None, allow_keyspace_mismatch=False,
                          routing_tablet=_TABLET_NOT_LOOKED_UP):
        conn = self._get_connection_for_routing_key(routing_key, keyspace, table, routing_token, routing_tablet)
        start = time.time()
        remaining = timeout
        last_retry = False
        while True:
            if conn.is_closed:
                # The connection might have been closed in the meantime - if so, try again
                conn = self._get_connection_for_routing_key(routing_key, keyspace, table, routing_token)
                if conn.is_closed:
                    # Selection prefers open connections, so all of them are
                    # closed and waiting cannot free a stream. Make this the
                    # last retry now, so the request fails on this host at
                    # once and moves on instead of waiting out the timeout.
                    last_retry = True
            with conn.lock:
                if (allow_keyspace_mismatch or conn.keyspace == self._keyspace) and \
                        (not conn.is_closed or last_retry) and \
                        conn.in_flight < conn.max_request_id:
                    # On last retry we ignore connection status, since it is better to return closed connection than
                    #  raise Exception
                    conn.in_flight += 1
                    return conn, conn.get_request_id()
            if not allow_keyspace_mismatch and conn.keyspace != self._keyspace:
                alternate = next((candidate for candidate in tuple(self._connections.values())
                                  if candidate is not conn and not candidate.is_closed and
                                  candidate.keyspace == self._keyspace), None)
                if alternate is not None:
                    conn = alternate
                    continue
                # Waiting here could block the reactor thread that must
                # deliver the pending USE response. Let the request try another
                # host or fail while this pool finishes synchronizing.
                raise NoConnectionsAvailable(
                    "No connection has the current session keyspace")
            if timeout is not None:
                remaining = timeout - time.time() + start
                if remaining < 0:
                    # When timeout reached we try to get connection last time and break if it fails
                    if last_retry:
                        break
                    last_retry = True
                    continue
            if conn.is_closed:
                # Never wait on a closed connection: select again if it closed
                # after the check above, or give up if it was the last retry.
                if last_retry:
                    break
                continue
            with self._stream_available_condition:
                self._stream_available_condition.wait(remaining)
            # Look the tablet up again: it may have moved during the wait.
            conn = self._get_connection_for_routing_key(
                routing_key, keyspace, table, routing_token)

        if not allow_keyspace_mismatch and conn.keyspace != self._keyspace:
            raise NoConnectionsAvailable(
                "No connection has the current session keyspace")
        raise NoConnectionsAvailable("All request IDs are currently in use")

    def return_connection(self, connection, stream_was_orphaned=False,
                          replace_only=False, heartbeat_failed=False):
        """Release request accounting and handle this pool's failures."""
        if not stream_was_orphaned:
            with connection.lock:
                connection.in_flight -= 1
            with self._stream_available_condition:
                self._stream_available_condition.notify()

        if connection.is_defunct or connection.is_closed:
            # Claim the transport before pool work: a redundant reactor
            # callback must return while that work waits for its response.
            with connection.lock:
                if connection.signaled_error and not replace_only and \
                        (not self.shutdown_on_error or
                         (isinstance(connection.last_error, ConnectionSendError) and
                          not heartbeat_failed)):
                    return
                report_failure = not replace_only and not connection.signaled_error
                connection.signaled_error = True
            reservation = _lifecycle.ConnectionFailureReservation(self, connection)
            with reservation.locked():
                current = reservation.owns_locked()
            if not current:
                with self._lock:
                    self._trash.discard(connection)
                # A stale completion still releases its stream above, but its
                # failed transport cannot affect the current pool or shard.
                connection.close()
                return

            is_down = False
            if report_failure:
                log.debug("Defunct or closed connection (%s) returned to pool, potentially "
                          "marking host %s as down", id(connection), self.host)
                is_down = self.host.signal_connection_failure(connection.last_error)

            if self.shutdown_on_error and not is_down and not replace_only:
                is_down = True

            if is_down:
                # Retire before inspecting other sessions: concurrent failures
                # must not discount each other's doomed sibling connections.
                self.shutdown(_failure=reservation)
                if reservation.is_current():
                    dispatched = self._session.cluster.on_down(
                        self.host, is_host_addition=False,
                        _pool_failure=reservation)
                    if not dispatched:
                        self._session._recover_pool(self)
                elif not reservation.retired:
                    with self._lock:
                        self._trash.discard(connection)
                    connection.close()
            else:
                schedule_replacement = False
                with reservation.locked():
                    if reservation.owns_locked():
                        with self._membership_lock:
                            self._connections.pop(connection.features.shard_id)
                        self._replacement_connections[
                            connection.features.shard_id] = connection
                        schedule_replacement = True
                if not schedule_replacement:
                    with self._lock:
                        self._trash.discard(connection)
                connection.close()
                if schedule_replacement:
                    self._session.submit(self._replace, connection)
        elif connection in self._trash:
            with connection.lock:
                no_pending_requests = connection.in_flight <= len(connection.orphaned_request_ids)
            if no_pending_requests:
                with self._lock:
                    close_connection = False
                    if connection in self._trash:
                        self._trash.remove(connection)
                        close_connection = True
                if close_connection:
                    log.debug("Closing trashed connection (%s) to %s", id(connection), self.host)
                    connection.close()

    def on_orphaned_stream_released(self):
        """
        Called when a response for an orphaned stream (timed out on the client
        side) was received.
        """
        with self._stream_available_condition:
            self._stream_available_condition.notify()

    def _replace(self, connection):
        reservation = _lifecycle.ConnectionFailureReservation(
            self, connection, replacing=True)
        if not reservation.is_current():
            with self._lock:
                shard_id = connection.features.shard_id
                if self._replacement_connections.get(shard_id) is connection:
                    self._replacement_connections.pop(shard_id)
            return
        new_connection = None
        published = False
        reserved = False
        retry = False
        attempt = None
        expected = _NOT_SET
        shard_id = connection.features.shard_id
        try:
            # Reserve the slot and an attempt token under the work lock.
            with self._lock:
                with self._connection_guard() as current_owner:
                    current = self._connections.get(shard_id)
                    if (not current_owner or
                            (current is not None and current is not connection) or
                            (current is None and
                             self._replacement_connections.get(shard_id) is not connection)):
                        return
                    self._connections.pop(shard_id, None)
                log.debug("Replacing connection (%s) to %s",
                          id(connection), self.host)
                self._replacement_connections[shard_id] = connection
                reserved = True
                if (self.host.sharding_info and not
                        self._session.cluster.shard_aware_options.disable):
                    self._submit_shard_attempt(shard_id)
                else:
                    attempt = self._begin_shard_attempt(shard_id)
                if attempt is None:
                    # A shard attempt took over, or none could start: drop
                    # the reservation in the same lock hold.
                    reserved = False
                    if self._replacement_connections.get(shard_id) is connection:
                        self._replacement_connections.pop(shard_id)
                    return

            # Connecting and USE wait for the reactor, which may first need
            # the work lock to retire this pool, so prepare the candidate
            # without it. The attempt token fences this unlocked work.
            new_connection = self._session.cluster.connection_factory(
                self.endpoint,
                on_orphaned_stream_released=self.on_orphaned_stream_released)
            log.debug("Received replacement connection (%s) to %s, "
                      "assigned shard_id=%s", id(new_connection),
                      self.host,
                      new_connection.features.shard_id)
            with self._connection_guard(attempt) as current_owner:
                expected = self._connections.get(new_connection.features.shard_id)
            # A lost owner falls through to closing the unpublished candidate.
            if current_owner and (
                    expected is None or expected.orphaned_threshold_reached):
                published = None
                while published is None:
                    self._presync_keyspace(new_connection, attempt, expected)
                    # Publish under the work lock. _sync_keyspace() revalidates
                    # ownership, the attempt, the slot and the keyspace, and
                    # returns None if the target keyspace changed meanwhile.
                    with self._lock:
                        published = self._sync_keyspace(
                            new_connection, attempt=attempt, expected=expected,
                            allow_use=False)
        except Exception as exc:
            with self._lock:
                # Only the original owner may retry a failed connection.
                with self._connection_guard(
                        attempt, new_connection, expected) as current_owner:
                    retry = (current_owner and
                             self._replacement_connections.get(shard_id)
                             is connection)
                if retry:
                    log.warning("Failed reconnecting %s. Retrying: %s",
                                self.endpoint, exc)
                    try:
                        retry = self._session.submit(
                            self._replace, connection) is not None
                    except Exception as retry_exc:
                        retry = False
                        with self._connection_guard() as current_owner:
                            report_error = (
                                current_owner and
                                self._replacement_connections.get(shard_id)
                                is connection)
                        if report_error:
                            log.warning(
                                "Failed scheduling reconnection to %s: %s",
                                self.endpoint, retry_exc)
        finally:
            if attempt is not None:
                self._finish_shard_attempt(attempt)
            if reserved and not retry:
                with self._lock:
                    if self._replacement_connections.get(shard_id) is connection:
                        self._replacement_connections.pop(shard_id)
        if new_connection is not None and not published:
            log.debug("Closing unpublished replacement connection (%s) to %s",
                      id(new_connection), self.host)
            new_connection.close()

    def shutdown(self, _failure=None):
        log.debug("Shutting down connections to %s", self.host)
        if _failure is None:
            # Revoke before waiting for work that may be synchronizing USE.
            with self._membership_lock:
                self._ownership.retired = True
        shutdown_lock = _failure.locked() if _failure is not None else self._lock
        with shutdown_lock:
            if (_failure is not None and not _failure.owns_locked()):
                return
            with self._membership_lock:
                if self.is_shutdown:
                    return
                if _failure is not None:
                    # Only this reservation may retain failure authority after
                    # its own guarded retirement clears the shard slots.
                    _failure.retired = True
                self._ownership.retired = True
                self.is_shutdown = True
                connections_to_close = self._connections.copy()
                self._connections.clear()
                self._connection_attempts.clear()
                self._connecting.clear()
                futures_to_cancel = tuple(self._shard_connections_futures)
            with self._stream_available_condition:
                self._stream_available_condition.notify_all()

            self._replacement_connections.clear()
            pending_connections_to_close = self._pending_connections.copy()
            self._pending_connections.clear()

        for future in futures_to_cancel:
            future.cancel()

        # connection.close can call pool.return_connection, which will
        #  obtain self._lock via self._stream_available_condition.
        # So, it never should be called within self._lock context
        for connection in connections_to_close.values():
            log.debug("Closing connection (%s) to %s", id(connection), self.host)
            connection.close()

        for connection in pending_connections_to_close:
            log.debug("Closing pending connection (%s) to %s", id(connection), self.host)
            connection.close()

        self._close_excess_connections()

        trash_conns = None
        with self._lock:
            if self._trash:
                trash_conns = self._trash
                self._trash = set()

        if trash_conns:
            for conn in trash_conns:
                conn.close()

    def _close_excess_connections(self, _attempt=None):
        guard = (self._connection_guard(_attempt) if _attempt is not None
                 else self._membership_lock)
        with self._lock:
            with guard as current:
                if _attempt is not None and not current:
                    return
                if not self._excess_connections:
                    return
                conns = self._excess_connections.copy()
                self._excess_connections.clear()

        for c in conns:
            log.debug("Closing excess connection (%s) to %s", id(c), self.host)
            c.close()

    def disable_advanced_shard_aware(self, secs):
        """
        Log the generic shard mismatch warning, which suggests NAT, then stop
        choosing source ports in this pool for ``secs`` seconds.

        Takes ``self._lock``, which is not reentrant: callers must not hold it.
        """
        log.warning("disabling advanced_shard_aware for %i seconds, could be that this client is behind NAT?", secs)
        self._block_advanced_shard_aware(secs)

    def _block_advanced_shard_aware(self, secs):
        """
        Stop choosing source ports in this pool for ``secs`` seconds, without
        logging: the caller says why.

        Takes ``self._lock``, which is not reentrant: callers must not hold it.
        """
        with self._lock:
            self.advanced_shardaware_block_until = max(time.time() + secs, self.advanced_shardaware_block_until)

    def _on_unexpected_shard(self, requested_shard_id, actual_shard_id, endpoint):
        """
        Handle a shard-aware connection that landed on a shard other than the
        one its source port requested: stop choosing source ports for a while.
        ``endpoint`` is the one the connection was opened with, which tells
        whether it went through a client route.

        Takes ``self._lock``, which is not reentrant: callers must not hold it.
        """
        secs = 10 * 60
        through_route = (isinstance(endpoint, ClientRoutesEndPoint)
                         and endpoint._resolved_through_route)
        if not through_route:
            self.disable_advanced_shard_aware(secs)
            return

        # Under client routes the usual cause is an endpoint that does not
        # carry the source port, which repeats on every retry: say so once per
        # pool, then keep quiet. Connections to missing shards open
        # concurrently, so decide under the lock which one warns.
        with self._lock:
            first_mismatch = not self._client_routes_shard_mismatch_warned
            self._client_routes_shard_mismatch_warned = True
        log_fn = log.warning if first_mismatch else log.debug
        log_fn("[client routes] Shard-aware connection to %s requested shard %d but landed on shard %s. "
               "The client routes endpoint of this host probably does not forward the source port "
               "to the node's shard-aware port (for example with PROXY protocol v2). Not choosing "
               "source ports in this host's pool for %d seconds. Set "
               "ClientRoutesConfig(advanced_shard_awareness=False) if this deployment does not "
               "preserve the source port.",
               self.host, requested_shard_id, actual_shard_id, secs)
        self._block_advanced_shard_aware(secs)

    def _get_shard_aware_endpoint(self):
        """
        Return an endpoint for the advertised shard-aware port, if usable.

        Plaintext clusters use shard_aware_port. SSL-enabled clusters use only
        shard_aware_port_ssl; if it is absent, return None so the pool opens a
        regular SSL connection instead of falling back to the plaintext port.
        Explicit ssl_options={}, like ssl_context, marks the cluster SSL-enabled.
        Unix sockets bypass advertised TCP ports and source-port shard targeting.

        For a client routes endpoint, the shard-aware port only replaces the
        port it falls back to. Whether a route exists is decided when the
        connection resolves the endpoint: with one, it dials the port that
        system.client_routes publishes for the node, and the route's endpoint
        is responsible for carrying the source port to the node's shard-aware
        listener; without one, it is reached at the node's own address on the
        shard-aware port, like any other endpoint. Each call returns a new
        copy, which records the path its connection took.
        """
        if isinstance(self.endpoint, UnixSocketEndPoint):
            return None

        if (self.advanced_shardaware_block_until and self.advanced_shardaware_block_until > time.time()) or \
           self._session.cluster.shard_aware_options.disable_shardaware_port:
            return None

        cluster = self._session.cluster
        ssl_enabled = cluster.ssl_context is not None or cluster.ssl_options is not None

        if ssl_enabled:
            shard_aware_port = self.host.sharding_info.shard_aware_port_ssl
        else:
            shard_aware_port = self.host.sharding_info.shard_aware_port
        if not shard_aware_port:
            return None

        endpoint = copy.copy(self.endpoint)
        if isinstance(endpoint, ClientRoutesEndPoint):
            # Without a route it falls back to its original address and port.
            endpoint._original_port = shard_aware_port
            endpoint._resolved_through_route = None
        else:
            endpoint._port = shard_aware_port
        # The same node, with the same TLS credentials, whichever address
        # and port this copy dials: it offers and refreshes the session
        # cached for the node rather than one of its own.
        endpoint._tls_session_cache_key_override = \
            self.endpoint.tls_session_cache_key
        return endpoint

    @contextmanager
    def _connection_guard(self, attempt=None, conn=None, expected=_NOT_SET):
        # Membership -> Session -> Host matches pool publication. Never take
        # the work lock or run I/O/callbacks inside these short guards.
        with self._membership_lock:
            with self._ownership.locked():
                current = self._ownership.owns_locked(self)
                if attempt is not None:
                    shard_id, token = attempt
                    current = (current and
                               self._connection_attempts.get(shard_id) is token)
                if conn is not None and expected is not _NOT_SET:
                    current = (current and self._connections.get(
                        conn.features.shard_id) is expected)
                yield current

    def _begin_shard_attempt(self, shard_id, _coalesce=False):
        with self._connection_guard() as current:
            if not current or (_coalesce and shard_id in self._connecting):
                return None
            # Tokens fence late completions and cleanup independently of
            # creation generations and exact installed pool ownership.
            token = object()
            self._connection_attempts[shard_id] = token
            self._connecting.add(shard_id)
            return shard_id, token

    def _finish_shard_attempt(self, attempt):
        shard_id, token = attempt
        with self._membership_lock:
            if self._connection_attempts.get(shard_id) is token:
                self._connection_attempts.pop(shard_id)
                self._connecting.discard(shard_id)

    def _submit_shard_attempt(self, shard_id, _coalesce=False):
        attempt = self._begin_shard_attempt(shard_id, _coalesce=_coalesce)
        if attempt is None:
            return
        try:
            future = self._session.submit(
                self._open_connection_to_missing_shard, shard_id, attempt)
        except Exception:
            self._finish_shard_attempt(attempt)
            raise
        if isinstance(future, Future):
            with self._membership_lock:
                self._shard_connections_futures.append(future)
                cancel_pending = self._ownership.retired or self.is_shutdown

            def finished(completed):
                with self._membership_lock:
                    self._shard_connections_futures.remove(completed)
                if completed.cancelled():
                    self._finish_shard_attempt(attempt)

            future.add_done_callback(finished)
            if cancel_pending:
                # Submission can return after shutdown took its snapshot.
                # cancel() runs callbacks, so keep it outside membership.
                future.cancel()
        if future is None:
            self._finish_shard_attempt(attempt)

    def _open_connection_to_missing_shard(self, shard_id, _attempt=None):
        """Open an optimistic shard connection, retaining its original owner.

        The server may assign another shard. Capture that slot when it is
        known, then require it to remain unchanged through keyspace setup.
        """
        attempt = _attempt or self._begin_shard_attempt(shard_id)
        if attempt is None:
            return
        conn = None
        retained = False
        old_conn = None
        expected = _NOT_SET
        try:
            with self._connection_guard(attempt) as current:
                if not current:
                    return
            shard_aware_endpoint = self._get_shard_aware_endpoint()
            if shard_aware_endpoint:
                conn = self._session.cluster.connection_factory(
                    shard_aware_endpoint, host_conn=self,
                    on_orphaned_stream_released=self.on_orphaned_stream_released,
                    shard_id=shard_id,
                    total_shards=self.host.sharding_info.shards_count)
                conn.original_endpoint = self.endpoint
            else:
                conn = self._session.cluster.connection_factory(
                    self.endpoint, host_conn=self,
                    on_orphaned_stream_released=self.on_orphaned_stream_released)

            log.debug("Received connection (%s) to %s for shard_id=%i, "
                      "assigned shard_id=%s", id(conn), self.host, shard_id,
                      conn.features.shard_id)
            with self._connection_guard(attempt) as current:
                if not current:
                    return
                expected = self._connections.get(conn.features.shard_id)
            if shard_aware_endpoint and shard_id != conn.features.shard_id:
                # A different assigned shard may indicate NAT or a proxy
                # changed the source port. Back off advanced shard awareness
                # for a while.
                self._on_unexpected_shard(shard_id, conn.features.shard_id,
                                          shard_aware_endpoint)

            if expected is None or expected.orphaned_threshold_reached:
                retained = None
                while retained is None:
                    # The reactor delivers the USE reply, and it may first
                    # need the work lock to retire this pool after another
                    # socket fails. Never wait for USE while holding it.
                    self._presync_keyspace(conn, attempt, expected)
                    with self._lock:
                        retained = self._sync_keyspace(
                            conn, attempt=attempt, expected=expected,
                            allow_use=False)
                        if retained:
                            old_conn = expected
                            if old_conn is not None:
                                remaining = old_conn.in_flight - len(old_conn.orphaned_request_ids)
                                if remaining:
                                    self._trash.add(old_conn)
                                    log.debug("Draining replaced connection (%s) "
                                              "to %s, shard_id=%s: %i requests",
                                              id(old_conn), self.host,
                                              old_conn.features.shard_id,
                                              remaining)
                                    old_conn = None
                if retained:
                    log.debug("Published connection (%s) to %s, shard_id=%s",
                              id(conn), self.host, conn.features.shard_id)
                if retained and self.num_missing_or_needing_replacement == 0:
                    self._close_excess_connections(_attempt=attempt)
            else:
                if len(self._excess_connections) >= self._excess_connection_limit:
                    self._close_excess_connections(_attempt=attempt)
                with self._connection_guard(attempt, conn, expected) as current:
                    if current and self.num_missing_or_needing_replacement != 0:
                        self._excess_connections.add(conn)
                        retained = True
                if retained:
                    log.debug("Keeping excess connection (%s) to %s, "
                              "shard_id=%s", id(conn), self.host,
                              conn.features.shard_id)
        except Exception as exc:
            with self._connection_guard(
                    attempt, conn, conn if retained else expected) as current:
                report_error = current
            if report_error:
                log.error(
                    "Failed to open connection to %s, on shard_id=%i: %s",
                    self.host, shard_id, exc)
                raise
        finally:
            self._finish_shard_attempt(attempt)
            # close() can return requests or run callbacks; keep it outside
            # both ownership guards and the pool work lock.
            if conn is not None and not retained:
                log.debug("Closing unpublished connection (%s) to %s, "
                          "shard_id=%s", id(conn), self.host,
                          conn.features.shard_id)
                conn.close()
            if old_conn is not None:
                log.debug("Closing replaced connection (%s) to %s, "
                          "shard_id=%s",
                          id(old_conn), self.host, old_conn.features.shard_id)
                old_conn.close()

    def _open_connections_for_all_shards(self, skip_shard_id=None):
        """Schedule shard attempts, including for an unpublished candidate."""
        with self._lock:
            if self.is_shutdown:
                return
            for shard_id in range(self.host.sharding_info.shards_count):
                if skip_shard_id is not None and skip_shard_id == shard_id:
                    continue
                self._submit_shard_attempt(shard_id)

    def _presync_keyspace(self, conn, attempt=None, expected=_NOT_SET):
        """Run USE for the current target before taking the work lock."""
        with self._connection_guard(attempt, conn, expected) as current:
            target = self._keyspace if current else None
        if target and conn.keyspace != target:
            conn.set_keyspace_blocking(target)

    def _sync_keyspace(self, conn, attempt=None, expected=_NOT_SET,
                       allow_use=True):
        """Synchronize and publish only while pool, attempt and slot still own.

        Network waits carry no ownership guards. Revalidate after each wait,
        including corrective USE when the pool target changed concurrently.

        A caller holding the work lock passes allow_use=False: a pending USE
        then returns None instead of waiting, so the caller can release the
        lock, run _presync_keyspace() and retry.
        """
        while True:
            with self._connection_guard(attempt, conn, expected) as current:
                if not current:
                    return False
                target = self._keyspace
            if target and conn.keyspace != target:
                if not allow_use:
                    return None
                conn.set_keyspace_blocking(target)
            with self._connection_guard(attempt, conn, expected) as current:
                if not current:
                    return False
                if self._keyspace != target:
                    continue
                self._connections[conn.features.shard_id] = conn
                break
        with self._stream_available_condition:
            self._stream_available_condition.notify_all()
        return True

    def _set_keyspace_for_all_conns(self, keyspace, callback):
        """
        Asynchronously sets the keyspace for all connections.  When all
        connections have been set, `callback` will be called with two
        arguments: this pool, and a list of any errors that occurred.
        """
        # Pair the target and member snapshot with final synchronized
        # insertion. Never take the broad work lock here: it can await
        # this reply thread.
        with self._membership_lock:
            self._keyspace = keyspace
            remaining_callbacks = set(self._connections.values())
        remaining_callbacks_lock = Lock()
        errors = []

        if not remaining_callbacks:
            callback(self, errors)
            return

        def connection_finished_setting_keyspace(conn, error,
                                                 release_connection=True):
            # set_keyspace_async reserves one stream for every call. Retire
            # this reply before a corrective USE reserves the next stream.
            if release_connection:
                self.return_connection(conn)
            else:
                # A synchronous send error already returned the stream, but
                # a defunct connection still needs normal pool replacement.
                self.return_connection(conn, stream_was_orphaned=True)
            if error is None and self._keyspace and conn.keyspace != self._keyspace:
                # An older USE may finish after a newer one on this shared
                # connection. Converge on the current pool target before the
                # callback publishes this connection as synchronized.
                try:
                    conn.set_keyspace_async(
                        self._keyspace, connection_finished_setting_keyspace)
                except Exception as exc:
                    error = exc
                else:
                    return
            with remaining_callbacks_lock:
                remaining_callbacks.remove(conn)
                if error:
                    errors.append(error)
                all_finished = not remaining_callbacks
            with self._stream_available_condition:
                self._stream_available_condition.notify_all()

            if all_finished:
                callback(self, errors)

        for conn in list(remaining_callbacks):
            try:
                conn.set_keyspace_async(keyspace, connection_finished_setting_keyspace)
            except Exception as exc:
                # A synchronous send failure has already returned its stream
                # in Connection.set_keyspace_async; no reply callback follows.
                connection_finished_setting_keyspace(
                    conn, exc, release_connection=False)

    def get_connections(self):
        connections = self._connections
        return list(connections.values()) if connections else []

    @contextmanager
    def _lock_usable_connection(self):
        # Publication owns _membership_lock, then Session and Host locks.
        # Host must precede Connection, matching ResponseFuture's send path.
        if not self.is_shutdown:
            for connection in self._connections.values():
                with connection.lock:
                    if not (connection.is_closed or connection.is_defunct):
                        # Keep this member usable through health publication.
                        yield True
                        return
        yield False

    def get_state(self):
        in_flights = [c.in_flight for c in list(self._connections.values())]
        orphan_requests = [c.orphaned_request_ids for c in list(self._connections.values())]
        return {'shutdown': self.is_shutdown, 'open_count': self.open_count, \
                'in_flights': in_flights, 'orphan_requests': orphan_requests}

    @property
    def num_missing_or_needing_replacement(self):
        return self.host.sharding_info.shards_count \
            - sum(1 for c in list(self._connections.values()) if not c.orphaned_threshold_reached)

    @property
    def open_count(self):
        return sum([1 if c and not (c.is_closed or c.is_defunct) else 0 for c in list(self._connections.values())])

    @property
    def _excess_connection_limit(self):
        return self.host.sharding_info.shards_count * self.max_excess_connections_per_shard_multiplier
