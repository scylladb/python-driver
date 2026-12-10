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

import gc
import time
import unittest
import uuid
import weakref

from collections import deque
from io import BytesIO
from threading import Barrier, Event, RLock, Thread, current_thread
from unittest.mock import Mock, MagicMock, ANY, patch

from cassandra import (ConsistencyLevel, DriverException, InvalidRequest, Unavailable,
                       SchemaTargetType, SchemaChangeType, OperationTimedOut)
from cassandra._lifecycle import LifecycleCoordinator
from cassandra.metadata import Metadata
from cassandra.cqltypes import Int32Type, ListType
from cassandra.cluster import (Cluster, Session, ResponseFuture, NoHostAvailable, ProtocolVersion,
                               ControlConnection, ControlConnectionQueryFallback, _NOT_SET,
                               _SessionKeyspaceChange)
from cassandra.connection import (Connection, ConnectionBusy, ConnectionException,
                                  ConnectionSendError, ConnectionShutdown,
                                  DefaultEndPoint, _Frame)
from cassandra.protocol import (ReadTimeoutErrorMessage, WriteTimeoutErrorMessage,
                                UnavailableErrorMessage, ResultMessage, QueryMessage,
                                ExecuteMessage, BatchMessage, ColumnMetadata,
                                OverloadedErrorMessage, IsBootstrappingErrorMessage,
                                PreparedQueryNotFound, PrepareMessage, ServerError,
                                InvalidRequestException,
                                RESULT_KIND_ROWS, RESULT_KIND_SET_KEYSPACE, RESULT_KIND_VOID,
                                RESULT_KIND_SCHEMA_CHANGE, RESULT_KIND_PREPARED,
                                ProtocolHandler, _NO_ROUTING_STATEMENT)
from cassandra.policies import (RetryPolicy, ExponentialBackoffRetryPolicy,
                                FallthroughRetryPolicy, SimpleConvictionPolicy)
from cassandra.pool import Host, NoConnectionsAvailable
from cassandra.query import (SimpleStatement, PreparedStatement, BoundStatement,
                             BatchStatement)
from cassandra.tablets import Tablet
from tests.unit.utils import move_host
from tests.util import assertEqual, assertIsInstance
import pytest


class PoolMap(dict):
    """Track lookups while preserving a real pool mapping."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.get = Mock(wraps=super().get)


class ResponseFutureTests(unittest.TestCase):

    @staticmethod
    def make_host(endpoint):
        return Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())

    def setUp(self):
        self.host1 = self.make_host('ip1')
        self.host2 = self.make_host('ip2')

    def make_owned_pool_session(self, host):
        session = self.make_basic_session()
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = [host]
        session.cluster.metadata.add_or_return_host(host)
        session._pools = {}
        return session

    def make_owned_pool(self, host, request_id=1):
        connection = Mock(spec=Connection)
        connection.lock = RLock()
        connection._requests = {}
        connection.request_ids = deque()
        connection.orphaned_request_ids = set()
        connection.orphaned_threshold = 256
        connection.orphaned_threshold_reached = False
        connection.in_flight = 0
        connection.is_control_connection = False
        connection.is_defunct = False

        def borrow_connection(**kwargs):
            connection.in_flight += 1
            return connection, request_id

        def return_connection(conn, stream_was_orphaned=False):
            if not stream_was_orphaned:
                conn.in_flight -= 1

        def send_msg(message, stream_id, cb, **kwargs):
            connection._requests[stream_id] = cb
            return 128

        connection.send_msg.side_effect = send_msg
        pool = Mock(host=host, endpoint=host.endpoint, is_shutdown=False)
        pool.borrow_connection.side_effect = borrow_connection
        pool.return_connection.side_effect = return_connection
        return pool, connection

    def test_timeout_returns_stream_to_borrowed_pool_after_replacement(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        old_pool, connection = self.make_owned_pool(host)
        session._pools[host] = old_pool
        rf = self.make_response_future(session)
        assert rf._query(host) == 1

        replacement = move_host(host, DefaultEndPoint('127.0.0.2'))
        new_pool, _ = self.make_owned_pool(replacement)
        session._pools = {replacement: new_pool}
        rf._on_timeout()

        old_pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        new_pool.return_connection.assert_not_called()
        assert connection.orphaned_request_ids == {1}

    def test_query_rejects_changed_endpoint_and_equal_replacement_host(self):
        host_id = uuid.uuid4()
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
        session = self.make_owned_pool_session(host)
        pool, connection = self.make_owned_pool(host)
        session._pools[host] = pool
        rf = self.make_response_future(session)

        replacement = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
        assert rf._query(replacement) is None
        moved = move_host(host, DefaultEndPoint('127.0.0.2'))
        new_pool, new_connection = self.make_owned_pool(moved)
        session._pools = {moved: new_pool}
        assert rf._query(host) is None
        pool.borrow_connection.assert_not_called()
        new_pool.borrow_connection.assert_not_called()
        connection.send_msg.assert_not_called()
        new_connection.send_msg.assert_not_called()

    def test_admitted_request_completes_through_original_pool_after_endpoint_move(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        old_pool, connection = self.make_owned_pool(host)
        session._pools[host] = old_pool
        rf = self.make_response_future(session)
        assert rf._query(host) == 1

        replacement = move_host(host, DefaultEndPoint('127.0.0.2'))
        new_pool, _ = self.make_owned_pool(replacement)
        session._pools = {replacement: new_pool}
        response = ResultMessage(RESULT_KIND_ROWS)
        response.column_names = ['value']
        response.column_types = []
        response.parsed_rows = [(42,)]
        connection._requests.pop(1)(response)

        assert rf._event.is_set()
        assert rf.result().one() == (['value'], [(42,)])
        assert rf._request_pool is old_pool
        assert connection.in_flight == 0
        old_pool.return_connection.assert_called_once_with(connection)
        new_pool.return_connection.assert_not_called()
        new_pool.borrow_connection.assert_not_called()

    def test_explicit_host_from_previous_cluster_uses_current_host(self):
        host_id = uuid.uuid4()
        retained_host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
        current_host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
        with Cluster() as previous_cluster:
            previous_cluster.metadata.add_or_return_host(retained_host)

        with Cluster() as current_cluster:
            current_cluster.metadata.add_or_return_host(current_host)
            session = self.make_owned_pool_session(current_host)
            session.cluster.metadata = current_cluster.metadata
            pool, connection = self.make_owned_pool(current_host)
            session._pools[current_host] = pool

            rf = self.make_response_future(session, host=retained_host)

            assert rf.send_request()
            assert rf._current_host is current_host
            connection.send_msg.assert_called_once()
            # Resolving the public target does not relax internal pool ownership.
            assert rf._query(retained_host) is None
            assert connection.send_msg.call_count == 1

    def test_explicit_host_rejects_unknown_identity_and_current_removal(self):
        for scenario in ('unknown', 'changed_identity', 'current_removed'):
            with self.subTest(scenario=scenario):
                host_id = uuid.uuid4()
                retained_host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
                current_host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
                if scenario == 'changed_identity':
                    current_host = Host('127.0.0.1', SimpleConvictionPolicy,
                                        host_id=uuid.uuid4())
                elif scenario == 'current_removed':
                    current_host._is_removed = True
                session = self.make_owned_pool_session(current_host)
                if scenario == 'unknown':
                    session.cluster.metadata.remove_host(current_host)
                pool, connection = self.make_owned_pool(current_host)
                session._pools[current_host] = pool

                rf = self.make_response_future(session, host=retained_host)

                assert not rf.send_request()
                assert isinstance(rf._final_exception, NoHostAvailable)
                pool.borrow_connection.assert_not_called()
                connection.send_msg.assert_not_called()

    def test_query_returns_stream_when_host_loses_admission(self):
        for scenario in ('down', 'metadata_removed'):
            with self.subTest(scenario=scenario):
                host = self.make_host('127.0.0.1')
                session = self.make_owned_pool_session(host)
                pool, connection = self.make_owned_pool(host)
                session._pools[host] = pool
                borrow = pool.borrow_connection.side_effect

                def lose_admission(**kwargs):
                    result = borrow(**kwargs)
                    if scenario == 'down':
                        host.is_up = False
                    else:
                        session.cluster.metadata.remove_host(host)
                    return result

                pool.borrow_connection.side_effect = lose_admission
                rf = self.make_response_future(session)
                assert rf._query(host) is None
                connection.send_msg.assert_not_called()
                pool.return_connection.assert_called_once_with(connection)
                assert connection.in_flight == 0
                assert list(connection.request_ids) == [1]
                assert rf._connection is None

    def test_query_restores_borrowed_stream_when_endpoint_changes_during_borrow(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        pool, connection = self.make_owned_pool(host)
        session._pools[host] = pool
        borrow = pool.borrow_connection.side_effect

        def change_endpoint(**kwargs):
            result = borrow(**kwargs)
            move_host(host, DefaultEndPoint('127.0.0.2'))
            return result

        pool.borrow_connection.side_effect = change_endpoint
        rf = self.make_response_future(session)
        assert rf._query(host) is None
        pool.return_connection.assert_called_once_with(connection)
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [1]
        connection.send_msg.assert_not_called()
        assert rf._current_host is None

    def test_stale_borrow_preserves_previous_attempt_state(self):
        first_host = Host('127.0.0.1', SimpleConvictionPolicy,
                          host_id=uuid.uuid4())
        second_host = Host('127.0.0.2', SimpleConvictionPolicy,
                           host_id=uuid.uuid4())
        session = self.make_owned_pool_session(first_host)
        first_pool, first_connection = self.make_owned_pool(first_host)
        second_pool, second_connection = self.make_owned_pool(second_host)
        session._pools = {first_host: first_pool, second_host: second_pool}
        session.cluster.metadata.add_or_return_host(second_host)
        rf = self.make_response_future(session)
        assert rf._query(first_host) == 1
        borrow = second_pool.borrow_connection.side_effect

        def change_endpoint(**kwargs):
            result = borrow(**kwargs)
            move_host(second_host, DefaultEndPoint('127.0.0.3'))
            return result

        second_pool.borrow_connection.side_effect = change_endpoint
        assert rf._query(second_host) is None
        assert rf._current_host is first_host
        assert rf._connection is first_connection
        assert rf._request_pool is first_pool
        assert rf._req_id == 1
        second_connection.send_msg.assert_not_called()

    def test_retry_uses_replacement_pool(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        old_pool, old_connection = self.make_owned_pool(host)
        session._pools[host] = old_pool
        rf = self.make_response_future(session)
        assert rf._query(host) == 1

        replacement = move_host(host, DefaultEndPoint('127.0.0.2'))
        new_pool, new_connection = self.make_owned_pool(replacement, request_id=2)
        session._pools = {replacement: new_pool}
        session.cluster.metadata.remove_host(host)
        session.cluster.metadata.add_or_return_host(replacement)
        assert rf._query(replacement) == 2
        new_connection.send_msg.assert_called_once()
        old_connection.send_msg.assert_called_once()
        assert rf._request_pool is new_pool

    def test_endpoint_move_waits_to_retire_host_until_send_begins(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        pool, connection = self.make_owned_pool(host)
        session._pools[host] = pool
        old_endpoint = host.endpoint
        change_started = Event()
        change_done = Event()
        threads = []

        def send_msg(message, stream_id, cb, **kwargs):
            def change_endpoint():
                change_started.set()
                move_host(host, DefaultEndPoint('127.0.0.2'))
                change_done.set()

            thread = Thread(target=change_endpoint)
            threads.append(thread)
            thread.start()
            assert change_started.wait(1)
            assert not change_done.wait(0.01)
            assert host.endpoint == old_endpoint
            assert not host._is_removed
            connection._requests[stream_id] = cb
            return 128

        connection.send_msg.side_effect = send_msg
        rf = self.make_response_future(session)
        assert rf._query(host) == 1
        assert change_done.wait(1)
        threads[0].join(1)
        assert host._is_removed
        assert host.endpoint == old_endpoint

    def test_sends_to_different_hosts_can_progress_together(self):
        first_host = Host('127.0.0.1', SimpleConvictionPolicy,
                          host_id=uuid.uuid4())
        second_host = Host('127.0.0.2', SimpleConvictionPolicy,
                           host_id=uuid.uuid4())
        session = self.make_owned_pool_session(first_host)
        first_pool, first_connection = self.make_owned_pool(first_host)
        second_pool, second_connection = self.make_owned_pool(second_host)
        session._pools = {first_host: first_pool, second_host: second_pool}
        session.cluster.metadata.add_or_return_host(second_host)
        first_send_started = Event()
        release_first_send = Event()
        first_result = []

        def slow_send(message, stream_id, cb, **kwargs):
            first_send_started.set()
            assert release_first_send.wait(2)
            first_connection._requests[stream_id] = cb
            return 128

        first_connection.send_msg.side_effect = slow_send
        first_future = self.make_response_future(session)
        second_future = self.make_response_future(session)
        first_thread = Thread(
            target=lambda: first_result.append(first_future._query(first_host)))
        first_thread.start()
        try:
            assert first_send_started.wait(1)
            assert second_future._query(second_host) == 1
            assert first_thread.is_alive()
            second_connection.send_msg.assert_called_once()
        finally:
            release_first_send.set()
            first_thread.join(2)
        assert not first_thread.is_alive()
        assert first_result == [1]

    def test_timeout_waits_for_send_to_install_callback(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        pool, connection = self.make_owned_pool(host)
        session._pools[host] = pool
        rf = self.make_response_future(session)
        timeout_started = Event()
        timeout_done = Event()
        timeout_threads = []

        def send_msg(message, stream_id, cb, **kwargs):
            def timeout():
                timeout_started.set()
                rf._on_timeout()
                timeout_done.set()

            thread = Thread(target=timeout)
            timeout_threads.append(thread)
            thread.start()
            assert timeout_started.wait(1)
            assert not timeout_done.wait(0.01)
            connection._requests[stream_id] = cb
            return 128

        connection.send_msg.side_effect = send_msg
        assert rf._query(host) == 1
        assert timeout_done.wait(1)
        timeout_threads[0].join(1)
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        assert connection.orphaned_request_ids == {1}

    def make_timeout_claimed_future(self):
        host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = self.make_owned_pool_session(host)
        pool, connection = self.make_owned_pool(host)
        session._pools[host] = pool
        rf = self.make_response_future(session)
        return rf, pool, connection

    @staticmethod
    def assert_timed_out(rf):
        # Bounded wait: the fixture mocks timers and transport, so if a
        # regression leaves the future pending, result() would block forever.
        assert rf._event.wait(1), "future was not completed"
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_timeout_claimed_stops_the_send(self):
        # Without the GIL the timer of a tiny timeout can fire before
        # _query() sets _connection. The request must then time out instead
        # of being sent and succeeding after its deadline.
        rf, pool, connection = self.make_timeout_claimed_future()
        create_timer = rf.session.cluster.connection_class.create_timer
        create_timer.reset_mock()

        rf._on_timeout()
        # PYTHON-853: with no connection yet, the timeout records the flag
        # and reschedules itself once instead of failing at once.
        create_timer.assert_called_once()
        assert not rf._event.is_set()

        assert rf.send_request() is True
        connection.send_msg.assert_not_called()
        pool.borrow_connection.assert_called_once()
        pool.return_connection.assert_called_once_with(connection)
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [1]
        assert rf._connection is None
        self.assert_timed_out(rf)

    def test_rescheduled_timeout_without_connection_times_out(self):
        rf, _pool, connection = self.make_timeout_claimed_future()
        create_timer = rf.session.cluster.connection_class.create_timer
        create_timer.reset_mock()

        rf._on_timeout()
        rf._on_timeout(_attempts=1)
        # No further reschedule: the request times out at once.
        create_timer.assert_called_once()
        self.assert_timed_out(rf)
        # A send that only now gets to run must not go out.
        assert rf._query(next(iter(rf.session._pools))) is None
        connection.send_msg.assert_not_called()

    def test_rescheduled_timeout_orphans_request_sent_meanwhile(self):
        # Synthetic guard for the rescheduled call: when it runs with the
        # flag set and finds a connection, it orphans the request. With
        # _send_admission_lock a pooled send cannot set _connection after the
        # flag, so the state is built by hand: send first, then set the flag.
        rf, pool, connection = self.make_timeout_claimed_future()
        host = next(iter(rf.session._pools))
        assert rf._query(host) == 1
        rf._timeout_claimed = True
        rf._on_timeout(_attempts=1)
        assert connection.orphaned_request_ids == {1}
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        self.assert_timed_out(rf)

    def test_timeout_waits_for_send_admission(self):
        # The timer reads "no connection yet" and sets the flag under the
        # same lock _query() holds while it checks the flag and sets
        # _connection. Here the timer enters that lock while _query() is
        # inside admission. Its _connection read can only happen after
        # admission ends, so it sees the connection and orphans the request
        # instead of setting the flag. If the timer side skipped the lock,
        # it would never reach AdmissionLock and the wait below would fail.
        rf, pool, connection = self.make_timeout_claimed_future()
        host = next(iter(rf.session._pools))
        timer_entering = Event()
        timeout_done = Event()
        timeout_threads = []
        timer_waited = []
        real_lock = rf._send_admission_lock

        def timeout():
            rf._on_timeout()
            timeout_done.set()

        class AdmissionLock(object):
            def __enter__(self):
                if timeout_threads and current_thread() is timeout_threads[0]:
                    timer_entering.set()
                    real_lock.acquire()
                    return self
                real_lock.acquire()
                if not timeout_threads:
                    thread = Thread(target=timeout)
                    timeout_threads.append(thread)
                    thread.start()
                    # Wait until the timer reaches the admission lock while
                    # this admission holds it. Asserted below: an assert here
                    # would be swallowed by _query()'s error handling.
                    timer_waited.append(timer_entering.wait(1))
                return self

            def __exit__(self, *exc):
                real_lock.release()

        rf._send_admission_lock = AdmissionLock()
        request_id = rf._query(host)
        assert timer_waited == [True], "timer did not take the admission lock"
        assert request_id == 1
        assert timeout_done.wait(1)
        timeout_threads[0].join(1)
        assert rf._timeout_claimed is False
        connection.send_msg.assert_called_once()
        assert connection.orphaned_request_ids == {1}
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        self.assert_timed_out(rf)

    def test_timeout_claimed_with_exhausted_plan(self):
        # An empty (or exhausted) query plan must still report the timeout,
        # not NoHostAvailable, and must not fall back to the control
        # connection after the deadline.
        rf, pool, _connection = self.make_timeout_claimed_future()
        rf.query_plan = iter([])
        rf._on_timeout()
        with patch.object(rf, '_fallback_to_control_connection') as fallback:
            assert rf.send_request() is True
        fallback.assert_not_called()
        pool.borrow_connection.assert_not_called()
        self.assert_timed_out(rf)

    def make_timeout_before_fallback_future(self, keyspace=None):
        session = self._make_fallback_session(keyspace=keyspace)
        connection = self.make_control_connection()
        control_connection = session.cluster.control_connection
        control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = \
            self.make_host(connection.endpoint)
        rf = self.make_response_future(session)
        return rf, control_connection, connection

    def assert_fallback_not_sent(self, rf, control_connection, connection):
        connection.send_msg.assert_not_called()
        connection.defunct.assert_not_called()
        # The borrowed stream went back without sending a request.
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]
        assert rf._connection is None
        self.assert_timed_out(rf)

    def test_timeout_before_fallback_starts(self):
        # The timer fires after send_request()'s post-loop flag check but
        # before the control-connection fallback is chosen. The fallback
        # must not send, and the request must time out, not raise
        # NoHostAvailable.
        rf, control_connection, connection = \
            self.make_timeout_before_fallback_future()
        fallback = rf._fallback_to_control_connection

        def timer_fires_then_fallback():
            rf._on_timeout()
            assert rf._timeout_claimed
            return fallback()

        with patch.object(rf, '_fallback_to_control_connection',
                          side_effect=timer_fires_then_fallback):
            assert rf.send_request() is True
        self.assert_fallback_not_sent(rf, control_connection, connection)

    def test_timeout_before_fallback_without_control_host(self):
        # Without control-host metadata the fallback records the bare
        # endpoint as the current host. A refused send must still time out
        # with that endpoint as the error key.
        rf, control_connection, connection = \
            self.make_timeout_before_fallback_future()
        rf.session.cluster.get_control_connection_host.return_value = None
        borrow = rf._borrow_control_connection

        def borrow_then_timer_fires(conn):
            request_id = borrow(conn)
            rf._on_timeout()
            return request_id

        with patch.object(rf, '_borrow_control_connection',
                          side_effect=borrow_then_timer_fires):
            assert rf.send_request() is True
        self.assert_fallback_not_sent(rf, control_connection, connection)
        with pytest.raises(OperationTimedOut) as exc_info:
            rf.result()
        assert list(exc_info.value.errors) == ['control-host']

    def test_timeout_during_fallback_before_admission(self):
        # The timer fires while the fallback holds a borrowed stream and is
        # about to send the driver's own USE. Admission refuses the send,
        # the stream is returned and the connection is kept.
        rf, control_connection, connection = \
            self.make_timeout_before_fallback_future(keyspace='ks1')
        borrow = rf._borrow_control_connection

        def borrow_then_timer_fires(conn):
            request_id = borrow(conn)
            rf._on_timeout()
            return request_id

        with patch.object(rf, '_borrow_control_connection',
                          side_effect=borrow_then_timer_fires):
            assert rf.send_request() is True
        self.assert_fallback_not_sent(rf, control_connection, connection)

    def test_timeout_during_fallback_use_before_admission(self):
        # Application USE is opaque. A timer that fires after its stream
        # is borrowed must stop the send and keep the connection.
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        control_connection = session.cluster.control_connection
        control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = \
            self.make_host(connection.endpoint)
        query = SimpleStatement("USE ks2")
        rf = ResponseFuture(
            session,
            QueryMessage(query=query.query_string,
                         consistency_level=ConsistencyLevel.ONE),
            query, 1)
        borrow = rf._borrow_control_connection

        def borrow_then_timer_fires(conn):
            request_id = borrow(conn)
            rf._on_timeout()
            return request_id

        with patch.object(rf, '_borrow_control_connection',
                          side_effect=borrow_then_timer_fires):
            assert rf.send_request() is True
        assert session.keyspace is None
        self.assert_fallback_not_sent(rf, control_connection, connection)

    def test_timeout_while_declining_fallback(self):
        # Fallback disabled: the timer fires after the post-loop flag check,
        # while send_request() decides not to fall back. The request must
        # still time out instead of failing with NoHostAvailable.
        rf, pool, _connection = self.make_timeout_claimed_future()
        rf.query_plan = iter([])
        assert rf.session.cluster.allow_control_connection_query_fallback is \
            ControlConnectionQueryFallback.Disabled
        fallback = rf._fallback_to_control_connection

        def timer_fires_then_decline():
            rf._on_timeout()
            assert rf._timeout_claimed
            return fallback()

        with patch.object(rf, '_fallback_to_control_connection',
                          side_effect=timer_fires_then_decline) as patched:
            assert rf.send_request() is True
        patched.assert_called_once()
        pool.borrow_connection.assert_not_called()
        self.assert_timed_out(rf)

    def test_next_page_clears_timeout_claimed(self):
        rf, _pool, connection = self.make_timeout_claimed_future()
        rf._timeout_claimed = True
        rf._paging_state = b'next'
        rf.start_fetching_next_page()
        assert rf._timeout_claimed is False
        connection.send_msg.assert_called_once()

    def make_basic_session(self):
        s = Mock(spec=Session)
        s.keyspace = None
        s.is_shutdown = False
        s.cluster.is_shutdown = False
        s.cluster.metadata = Metadata()
        for host in (self.host1, self.host2):
            s.cluster.metadata.add_or_return_host(host)
        s.cluster._lifecycle = LifecycleCoordinator(s.cluster)
        s._pool_matches_host.side_effect = (
            lambda host, pool: Session._pool_matches_host(s, host, pool))
        s._pools = PoolMap({
            host: self.make_pool(host) for host in (self.host1, self.host2)})
        s.row_factory = lambda col_names, rows: [(col_names, rows)]
        s.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Disabled
        s.cluster.control_connection = ControlConnection(
            s.cluster, timeout=1,
            schema_event_refresh_window=0,
            topology_event_refresh_window=0,
            status_event_refresh_window=0)
        return s

    def make_pool(self, host=None):
        host = self.host1 if host is None else host
        pool = Mock(host=host, endpoint=host.endpoint)
        pool.is_shutdown = False
        pool.borrow_connection.return_value = [Mock(), Mock()]
        return pool

    def make_control_connection(self):
        connection = Mock(spec=Connection)
        connection.endpoint = 'control-host'
        connection.lock = RLock()
        connection.in_flight = 0
        connection.max_request_id = 100
        connection.request_ids = deque()
        connection._requests = {}
        connection.orphaned_request_ids = set()
        connection._sender_released_request_ids = set()
        connection.orphaned_threshold = 75
        connection.orphaned_threshold_reached = False
        connection.is_control_connection = True
        connection.is_defunct = False
        connection.is_closed = False
        connection.keyspace = None
        connection.get_request_id.return_value = 7
        connection.send_msg.return_value = 128
        # These tests exercise control-connection query fallback, not tablet
        # routing; default the tablet features off so _set_result skips
        # tablet-payload parsing for the mocked responses.
        connection.features.tablets_routing_v2 = False
        connection.features.tablets_routing_v1 = False
        return connection

    def make_session(self):
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        return session

    def make_response_future(self, session, host=None):
        query = SimpleStatement("SELECT * FROM foo")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)
        return ResponseFuture(session, message, query, 1, host=host)

    def test_invalid_query_plan_entry_completes_future(self):
        for path in ('initial', 'retry', 'speculative'):
            for invalid_host in ('ip1', object(), []):
                with self.subTest(path=path, invalid_host=invalid_host):
                    session = self.make_session()
                    plan = [invalid_host, self.host2]
                    if path != 'initial':
                        plan.insert(0, self.host1)
                    policy = session.cluster._default_load_balancing_policy
                    policy.make_query_plan.return_value = plan
                    query = SimpleStatement("SELECT * FROM foo")
                    message = QueryMessage(
                        query=query, consistency_level=ConsistencyLevel.ONE)
                    rf = ResponseFuture(session, message, query, None)
                    errback = Mock()
                    rf.add_errback(errback)

                    if path == 'initial':
                        assert rf.send_request()
                    else:
                        assert rf.send_request()
                        assert rf.attempted_hosts == [self.host1]
                        if path == 'retry':
                            rf._retry_task(False, self.host1)
                        else:
                            rf._on_speculative_execute()

                    assert rf._event.is_set()
                    with self.assertRaisesRegex(TypeError, 'Host instances'):
                        rf.result()
                    errback.assert_called_once_with(rf._final_exception)
                    skipped_pool = session._pools[self.host2]
                    skipped_pool.borrow_connection.assert_not_called()

    def test_query_releases_borrowed_request_id_when_send_fails(self):
        for failure in (ConnectionBusy("busy"), ConnectionException("write failed")):
            with self.subTest(failure=failure):
                session = self.make_session()
                pool = session._pools[self.host1]
                connection = Connection(DefaultEndPoint('127.0.0.1'))
                initial_request_ids = set(connection.request_ids)
                connection.orphaned_threshold_reached = True
                connection._socket_writable = True
                if isinstance(failure, ConnectionBusy):
                    connection._socket_writable = False
                else:
                    connection.push = Mock(side_effect=failure)

                def borrow_connection(**kwargs):
                    with connection.lock:
                        connection.in_flight += 1
                        return connection, connection.get_request_id()

                def return_connection(conn, replace_only=False):
                    with conn.lock:
                        conn.in_flight -= 1

                pool.borrow_connection.side_effect = borrow_connection
                pool.return_connection.side_effect = return_connection

                rf = self.make_response_future(session)
                assert rf._query(self.host1) is None
                assert connection.in_flight == 0
                assert set(connection.request_ids) == initial_request_ids
                assert len(connection.request_ids) == len(initial_request_ids)
                assert not connection._requests
                assert connection.orphaned_threshold_reached
                pool.return_connection.assert_called_once_with(connection)

    def test_query_send_failure_retires_timed_out_stream(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection(DefaultEndPoint('127.0.0.1'))
        initial_request_ids = set(connection.request_ids)
        host = self.host1

        def borrow_connection(**kwargs):
            with connection.lock:
                connection.in_flight += 1
                return connection, connection.get_request_id()

        def return_connection(conn, stream_was_orphaned=False):
            if not stream_was_orphaned:
                with conn.lock:
                    conn.in_flight -= 1

        pool.borrow_connection.side_effect = borrow_connection
        pool.return_connection.side_effect = return_connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, None, None)
            rf._on_timeout()
            connection._requests.pop(request_id, None)
            raise ConnectionException('write failed')

        connection.send_msg = send_msg
        assert rf._query(host) is None
        assert connection.in_flight == 0
        assert set(connection.request_ids) == initial_request_ids
        assert not connection.orphaned_request_ids
        assert not connection._requests
        assert pool.return_connection.call_count == 2

    def test_query_send_failure_clears_timeout_target_before_id_reuse(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection(DefaultEndPoint('127.0.0.1'))
        connection.request_ids.clear()
        connection.request_ids.append(0)
        host = self.host1
        callback = Mock()

        def borrow_connection(**kwargs):
            with connection.lock:
                connection.in_flight += 1
                return connection, connection.get_request_id()

        rf = self.make_response_future(session)

        def return_connection(conn):
            with conn.lock:
                conn.in_flight -= 1
                reused_id = conn.get_request_id()
                conn.in_flight += 1
                conn._requests[reused_id] = (callback, None, None)
            rf._on_timeout()
            assert conn._requests[reused_id][0] is callback

        pool.borrow_connection.side_effect = borrow_connection
        pool.return_connection.side_effect = return_connection
        connection.send_msg = Mock(side_effect=ConnectionBusy('busy'))

        assert rf._query(host) is None
        assert connection._requests[0][0] is callback
        assert not connection.orphaned_request_ids
        assert connection.in_flight == 1

    def test_query_send_failure_restores_previous_timeout_connection(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        previous_connection = Connection(DefaultEndPoint('127.0.0.1'))
        failed_connection = Connection(DefaultEndPoint('127.0.0.2'))
        failed_connection.request_ids.clear()
        failed_connection.request_ids.append(0)
        previous_connection._requests[0] = (Mock(), None, None)
        previous_connection.in_flight = 1
        previous_host = self.host2
        failed_host = self.host1
        unrelated_callback = Mock()

        def borrow_connection(**kwargs):
            with failed_connection.lock:
                failed_connection.in_flight += 1
                return failed_connection, failed_connection.get_request_id()

        def return_connection(conn, stream_was_orphaned=False):
            if conn is failed_connection:
                with conn.lock:
                    conn.in_flight -= 1
                    reused_id = conn.get_request_id()
                    conn.in_flight += 1
                    conn._requests[reused_id] = (unrelated_callback, None, None)

        pool.borrow_connection.side_effect = borrow_connection
        pool.return_connection.side_effect = return_connection
        rf = self.make_response_future(session)
        rf._connection = previous_connection
        rf._current_host = previous_host
        rf._req_id = 0
        failed_connection.send_msg = Mock(side_effect=ConnectionBusy('busy'))

        assert rf._query(failed_host) is None
        assert rf._connection is previous_connection
        assert rf._current_host is previous_host
        assert rf._req_id == 0
        rf._on_timeout()
        assert failed_connection._requests[0][0] is unrelated_callback
        assert not failed_connection.orphaned_request_ids

    def make_mock_response(self, col_names, rows):
        return Mock(spec=ResultMessage, kind=RESULT_KIND_ROWS, column_names=col_names, parsed_rows=rows, paging_state=None, col_types=None)

    def test_result_message(self):
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        pool = session._pools[self.host1]
        pool.is_shutdown = False

        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.send_request()

        rf.session._pools.get.assert_any_call(self.host1)
        pool.borrow_connection.assert_called_once_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)

        connection.send_msg.assert_called_once_with(rf.message, 1, cb=ANY, encoder=ProtocolHandler.encode_message, decoder=ProtocolHandler.decode_message, result_metadata=[])

        expected_result = (object(), object())
        rf._set_result(None, None, None, self.make_mock_response(expected_result[0], expected_result[1]))
        result = rf.result()[0]
        assert result == expected_result

    def test_unknown_result_class(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.send_request()
        rf._set_result(None, None, None, object())
        with pytest.raises(ConnectionException):
            rf.result()

    def make_failed_push_future(self, retry_policy, is_idempotent=False):
        session = self.make_session()
        connections = []
        for i, host in enumerate((self.host1, self.host2), 1):
            connection = Connection(DefaultEndPoint('127.0.0.%d' % i))
            connection.close = Mock()
            connection.push = Mock()
            pool = session._pools[host]

            def borrow(connection=connection, **kwargs):
                with connection.lock:
                    connection.in_flight += 1
                    return connection, connection.get_request_id()

            def give_back(connection, replace_only=False):
                with connection.lock:
                    connection.in_flight -= 1

            pool.borrow_connection.side_effect = borrow
            pool.return_connection.side_effect = give_back
            connections.append(connection)

        queued = []

        def failed_push(data):
            queued.append(data)
            raise OSError('failed after queueing request bytes')

        connections[0].push.side_effect = failed_push
        query = SimpleStatement(
            "UPDATE ks.counters SET n = n + 1 WHERE k = 0",
            is_idempotent=is_idempotent)
        message = QueryMessage(query=query.query_string,
                               consistency_level=ConsistencyLevel.ONE)
        rf = ResponseFuture(session, message, query, 10,
                            retry_policy=retry_policy)
        return rf, connections, queued

    def test_failed_push_obeys_fallthrough_for_both_idempotency_flags(self):
        for is_idempotent in (False, True):
            with self.subTest(is_idempotent=is_idempotent):
                policy = Mock(wraps=FallthroughRetryPolicy())
                rf, (first, second), queued = self.make_failed_push_future(
                    policy, is_idempotent)
                assert rf.send_request()
                assert queued
                assert isinstance(rf._final_exception, ConnectionSendError)
                policy.on_request_error.assert_called_once_with(
                    rf.query, ConsistencyLevel.ONE,
                    error=rf._final_exception, retry_num=0)
                second.push.assert_not_called()
                scheduler = rf.session.cluster.scheduler
                scheduler.schedule_with_shutdown.assert_not_called()
                assert rf._req_id is None

    def test_failed_push_cleans_up_before_policy_decision(self):
        policy = Mock(spec=RetryPolicy)
        rf, (first, second), queued = self.make_failed_push_future(policy)
        pool = rf.session._pools[self.host1]

        def decide(*args, **kwargs):
            assert first.is_defunct
            assert first.in_flight == 0
            assert not first._requests
            assert not first.orphaned_request_ids
            assert rf._connection is None
            assert rf._request_pool is None
            assert rf._req_id is None
            pool.return_connection.assert_called_once_with(
                first, replace_only=True)
            return RetryPolicy.RETHROW, None

        policy.on_request_error.side_effect = decide
        assert rf.send_request()
        policy.on_request_error.assert_called_once()
        assert isinstance(rf._final_exception, ConnectionSendError)
        second.push.assert_not_called()

    def test_failed_push_preserves_retry_host_and_delay(self):
        for decision in (RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST):
            with self.subTest(decision=decision):
                policy = Mock(spec=RetryPolicy)
                policy.on_request_error.return_value = (
                    decision, ConsistencyLevel.QUORUM, 0.5)
                rf, (first, second), queued = self.make_failed_push_future(
                    policy)
                assert rf.send_request()
                scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
                scheduler.assert_called_once_with(
                    0.5, ANY, rf._retry_task, decision == RetryPolicy.RETRY,
                    self.host1, rf._page_generation)
                second.push.assert_not_called()
                assert rf.message.consistency_level == ConsistencyLevel.QUORUM
                assert rf._query_retries == 1

                # A same-host retry must borrow a new connection.
                if decision == RetryPolicy.RETRY:
                    pool = rf.session._pools[self.host1]
                    replacement_pool = rf.session._pools[self.host2]
                    pool.borrow_connection.side_effect = (
                        replacement_pool.borrow_connection.side_effect)
                args = scheduler.call_args.args
                args[2](*args[3:])
                second.push.assert_called_once()
                expected_host = (self.host1 if decision == RetryPolicy.RETRY
                                 else self.host2)
                assert rf._current_host is expected_host

    def test_failed_push_immediate_retry_preserves_active_stream(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy, is_idempotent=True)
        second.request_ids.clear()
        second.request_ids.append(17)

        def schedule(delay, on_shutdown, fn, *args):
            fn(*args)

        scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
        scheduler.side_effect = schedule
        assert rf.send_request()
        assert queued
        policy.on_request_error.assert_called_once_with(
            rf.query, ConsistencyLevel.ONE,
            error=rf._errors[self.host1], retry_num=0)
        scheduler.assert_called_once_with(
            0, ANY, rf._retry_task, False, self.host1, rf._page_generation)
        second.push.assert_called_once()
        assert rf._connection is second
        assert rf._req_id == 17
        assert 17 in second._requests

    def test_failed_push_default_policy_schedules_next_host(self):
        rf, (first, second), queued = self.make_failed_push_future(
            RetryPolicy(), is_idempotent=True)
        assert rf.send_request()
        scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
        scheduler.assert_called_once_with(
            0, ANY, rf._retry_task, False, self.host1, rf._page_generation)
        second.push.assert_not_called()

    def test_failed_push_ignore_finishes_without_second_send(self):
        policy = Mock(spec=RetryPolicy)
        policy.on_request_error.return_value = RetryPolicy.IGNORE, None
        rf, (first, second), queued = self.make_failed_push_future(policy)
        assert rf.send_request()
        assert rf._is_final()
        assert rf._final_exception is None
        assert rf._final_result is None
        second.push.assert_not_called()

    def test_failed_push_policy_exception_is_propagated(self):
        policy = Mock(spec=RetryPolicy)
        error = ValueError('policy failed')
        policy.on_request_error.side_effect = error
        rf, (first, second), queued = self.make_failed_push_future(policy)
        assert rf.send_request()
        assert rf._final_exception is error
        second.push.assert_not_called()
        assert first.in_flight == 0

    def test_failure_before_push_keeps_next_host_fallback(self):
        policy = Mock(wraps=FallthroughRetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy)
        first._socket_writable = False
        assert rf.send_request()
        assert not queued
        policy.on_request_error.assert_not_called()
        second.push.assert_called_once()

    def test_failed_internal_prepare_keeps_next_host_fallback(self):
        policy = Mock(wraps=FallthroughRetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy)
        prepare = PrepareMessage(query=rf.query.query_string)
        rf.query_plan = iter([self.host2])
        rf._reprepare(prepare, self.host1, first,
                      rf.session._pools[self.host1])
        assert queued
        policy.on_request_error.assert_not_called()
        assert first.in_flight == 0
        second.push.assert_called_once()
        assert rf._current_host is self.host2
        assert rf._req_id in second._requests

    def test_failed_public_prepare_skips_retry_policy(self):
        policy = Mock(wraps=FallthroughRetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy)
        rf.message = PrepareMessage(query=rf.query.query_string)
        assert rf._query(self.host1) is None
        assert queued
        policy.on_request_error.assert_not_called()
        assert first.in_flight == 0
        assert not rf._is_final()

    def test_failed_public_prepare_keeps_next_host_fallback(self):
        policy = Mock(wraps=FallthroughRetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy)
        rf.message = PrepareMessage(query=rf.query.query_string)
        assert rf.send_request()
        assert queued
        policy.on_request_error.assert_not_called()
        assert first.in_flight == 0
        second.push.assert_called_once()
        assert rf._current_host is self.host2
        assert rf._req_id in second._requests

    def test_failed_speculative_push_preserves_primary_result(self):
        for retry_policy in (FallthroughRetryPolicy(), RetryPolicy()):
            with self.subTest(retry_policy=type(retry_policy).__name__):
                policy = Mock(wraps=retry_policy)
                rf, (primary, speculative), queued = (
                    self.make_failed_push_future(policy, is_idempotent=True))
                primary.push.side_effect = None
                speculative.push.side_effect = OSError(
                    'speculative push failed')
                rf.row_factory = lambda names, rows: rows
                assert rf.send_request()
                primary_request_id = rf._req_id

                rf._on_speculative_execute()

                policy.on_request_error.assert_not_called()
                scheduler = rf.session.cluster.scheduler
                scheduler.schedule_with_shutdown.assert_not_called()
                assert rf._query_retries == 0
                assert not rf._is_final()
                assert speculative.is_defunct
                assert speculative.in_flight == 0
                assert rf._connection is primary
                assert rf._req_id == primary_request_id
                rf._set_result(
                    self.host1, primary, rf.session._pools[self.host1],
                    self.make_mock_response(['value'], [('primary',)]))
                assert list(rf.result()) == [('primary',)]

    def test_query_retires_connection_when_push_fails_after_queueing(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection('1.2.3.4')
        connection.close = Mock()
        queued = []

        def push(data):
            queued.append(data)
            raise ConnectionException("wake failed")

        connection.push = Mock(side_effect=push)
        base_defunct = connection.defunct

        def defunct_override(exc):
            base_defunct(exc)

        connection.defunct = defunct_override

        request_id = connection.request_ids.popleft()
        other_request_id = connection.request_ids.popleft()
        connection.in_flight += 2
        pool.borrow_connection.return_value = (connection, request_id)
        connection._requests[other_request_id] = (
            lambda error: pool.return_connection(connection),
            ProtocolHandler.decode_message, None)

        def return_connection(conn, replace_only=False):
            if not replace_only:
                assert conn.signaled_error
            with conn.lock:
                conn.in_flight -= 1

        pool.return_connection.side_effect = return_connection

        query = SimpleStatement("SELECT * FROM foo")
        message = QueryMessage(query=query.query_string, consistency_level=ConsistencyLevel.ONE)
        rf = ResponseFuture(session, message, query, 1)
        previous_connection = Connection('5.6.7.8')
        previous_pool = Mock()
        rf._connection = previous_connection
        rf._current_host = 'previous_host'
        rf._req_id = 7
        rf._request_pool = previous_pool

        rf._retry_policy = FallthroughRetryPolicy()
        assert rf._query(self.host1) is _NOT_SET
        assert [call.kwargs for call in pool.return_connection.call_args_list] == \
            [{}, {'replace_only': True}]
        connection.close.assert_called_once_with()
        assert queued
        assert connection.is_defunct
        assert connection.in_flight == 0
        assert request_id not in connection.request_ids
        assert not connection._requests
        assert rf._connection is previous_connection
        assert rf._current_host == 'previous_host'
        assert rf._req_id == 7
        assert rf._request_pool is previous_pool

    def test_query_preserves_other_defunct_failure_after_push_error(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection('1.2.3.4')
        request_id = connection.request_ids.popleft()
        connection.in_flight += 1
        pool.borrow_connection.return_value = (connection, request_id)

        connection.close = Mock()

        def send_msg(*args, **kwargs):
            connection.defunct(ConnectionException('socket failed'))
            raise ConnectionSendError('push failed', connection.endpoint)

        connection.send_msg = send_msg
        rf = self.make_response_future(session)
        rf._retry_policy = FallthroughRetryPolicy()
        assert rf._query(self.host1) is _NOT_SET
        assert not connection.signaled_error
        assert connection.last_error.args[0] == 'socket failed'
        pool.return_connection.assert_called_once_with(connection)

    def test_query_releases_request_id_when_connection_is_busy(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection('1.2.3.4')
        connection._socket_writable = False
        request_id = connection.request_ids.popleft()
        connection.in_flight += 1
        pool.borrow_connection.return_value = (connection, request_id)

        def return_connection(conn):
            with conn.lock:
                conn.in_flight -= 1

        pool.return_connection.side_effect = return_connection

        rf = self.make_response_future(session)
        assert rf._query(self.host1) is None
        pool.return_connection.assert_called_once_with(connection)
        assert connection.in_flight == 0
        assert request_id in connection.request_ids
        assert not connection._requests

    def test_failed_query_does_not_timeout_reused_request_id(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection('1.2.3.4')
        connection._socket_writable = False
        request_id = connection.request_ids.popleft()
        connection.request_ids.clear()
        connection.in_flight += 1
        pool.borrow_connection.return_value = (connection, request_id)

        rf = self.make_response_future(session)
        rf._set_final_exception = Mock()
        callback = Mock()

        def return_connection(conn, stream_was_orphaned=False):
            if stream_was_orphaned:
                return
            conn.in_flight -= 1
            reused_id = conn.request_ids.popleft()
            assert reused_id == request_id
            conn._requests[reused_id] = (callback, ProtocolHandler.decode_message, None)
            conn.in_flight += 1
            rf._on_timeout()

        pool.return_connection.side_effect = return_connection
        assert rf._query(self.host1) is None
        assert request_id in connection._requests
        assert request_id not in connection.orphaned_request_ids
        callback.assert_not_called()

    def test_query_clears_timeout_orphan_when_encoding_fails(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Connection('1.2.3.4')
        connection.orphaned_threshold = 1
        request_id = connection.request_ids.popleft()
        connection.in_flight += 1
        pool.borrow_connection.return_value = (connection, request_id)

        def return_connection(conn, stream_was_orphaned=False):
            if not stream_was_orphaned:
                with conn.lock:
                    conn.in_flight -= 1

        pool.return_connection.side_effect = return_connection
        rf = self.make_response_future(session)
        rf._set_final_exception = Mock()

        def encode(*args, **kwargs):
            rf._on_timeout()
            assert connection.orphaned_threshold_reached
            raise ConnectionException("encoding failed")

        rf._protocol_handler = Mock(encode_message=encode)
        assert rf._query(self.host1) is None
        assert connection.in_flight == 0
        assert request_id in connection.request_ids
        assert request_id not in connection.orphaned_request_ids
        assert connection.orphaned_threshold_reached
        assert not connection._requests

    def test_set_keyspace_result(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf.send_request()

        result = Mock(spec=ResultMessage,
                      kind=RESULT_KIND_SET_KEYSPACE,
                      results="keyspace1")
        rf._set_result(None, None, None, result)
        rf._set_keyspace_completed({})
        assert not rf.result()

    def test_schema_change_result(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf.send_request()

        event_results={'target_type': SchemaTargetType.TABLE, 'change_type': SchemaChangeType.CREATED,
                       'keyspace': "keyspace1", "table": "table1"}
        result = Mock(spec=ResultMessage,
                      kind=RESULT_KIND_SCHEMA_CHANGE,
                      schema_change_event=event_results)
        connection = Mock()
        # Skip tablet-payload parsing for this mocked response/connection pair.
        connection.features.tablets_routing_v2 = False
        connection.features.tablets_routing_v1 = False
        rf._set_result(None, connection, None, result)
        session.submit.assert_called_once_with(ANY, ANY, rf, connection, **event_results)

    def test_other_result_message_kind(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf.send_request()
        result = Mock(spec=ResultMessage, kind=999, results=[1, 2, 3])
        rf._set_result(None, None, None, result)
        assert rf.result()[0] == result

    def test_heartbeat_defunct_deadlock(self):
        """
        Heartbeat defuncts all connections and clears request queues. Response future times out and even
        if it has been removed from request queue, timeout exception must be thrown. Otherwise event loop
        will deadlock on eventual ResponseFuture.result() call.

        PYTHON-1044
        """

        connection = MagicMock(spec=Connection)
        connection._requests = {}
        connection.in_flight = 5
        connection.orphaned_request_ids = set()

        pool = self.make_pool()
        pool.borrow_connection.return_value = [connection, 1]

        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        session._pools[self.host1] = pool

        query = SimpleStatement("SELECT * FROM foo")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        rf = ResponseFuture(session, message, query, 1)
        rf.send_request()

        # Simulate Connection.error_all_requests() after heartbeat defuncts
        connection._requests = {}

        # Simulate ResponseFuture timing out
        rf._on_timeout()
        with pytest.raises(OperationTimedOut, match="Connection defunct by heartbeat") as exc_info:
            rf.result()
        assert exc_info.value.timeout == 1
        assert exc_info.value.in_flight == 5

    def test_timeout_while_waiting_for_schema_agreement(self):
        """
        A schema change result removes the request from the connection's request
        queue, like a defunct connection does, and then waits for schema agreement.
        A timeout during that wait must be reported as a timeout while waiting for
        schema agreement - the server did apply the schema change - not as a
        connection defunct by heartbeat.
        """

        connection = MagicMock(spec=Connection)
        connection._requests = {}
        connection.in_flight = 5
        connection.orphaned_request_ids = set()
        connection.features.tablets_routing_v2 = False
        connection.features.tablets_routing_v1 = False

        pool = self.make_pool()
        pool.borrow_connection.return_value = [connection, 1]

        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        session._pools[self.host1] = pool

        query = SimpleStatement("DROP KEYSPACE ks")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        rf = ResponseFuture(session, message, query, 1)
        rf.send_request()

        # Simulate the arrival of the schema change result: the connection has
        # removed the request from its queue, and the result waits for schema
        # agreement in session.submit(), which this mock session never runs.
        connection._requests = {}
        result = Mock(spec=ResultMessage,
                      kind=RESULT_KIND_SCHEMA_CHANGE,
                      schema_change_event={'target_type': SchemaTargetType.KEYSPACE,
                                           'change_type': SchemaChangeType.DROPPED,
                                           'keyspace': "ks"})
        rf._set_result(None, connection, pool, result)
        session.submit.assert_called_once()

        # Simulate ResponseFuture timing out
        rf._on_timeout()
        with pytest.raises(OperationTimedOut, match="waiting for schema agreement") as exc_info:
            rf.result()
        assert "Connection defunct by heartbeat" not in str(exc_info.value)
        assert exc_info.value.timeout == 1

    def test_read_timeout_error_message(self):
        session = self.make_session()
        query = SimpleStatement("SELECT * FROM foo")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        rf = ResponseFuture(session, message, query, 1)
        rf.send_request()

        result = Mock(spec=ReadTimeoutErrorMessage, info={"data_retrieved": "", "required_responses":2,
                                                           "received_responses":1, "consistency": 1})
        rf._set_result(None, None, None, result)

        with pytest.raises(Exception):
            rf.result()

    def test_write_timeout_error_message(self):
        session = self.make_session()
        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        rf = ResponseFuture(session, message, query, 1)
        rf.send_request()

        result = Mock(spec=WriteTimeoutErrorMessage, info={"write_type": 1, "required_responses":2,
                                                           "received_responses":1, "consistency": 1})
        rf._set_result(None, None, None, result)
        with pytest.raises(Exception):
            rf.result()

    def test_unavailable_error_message(self):
        session = self.make_session()
        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        query.retry_policy = Mock()
        query.retry_policy.on_unavailable.return_value = (RetryPolicy.RETHROW, None)
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        rf = ResponseFuture(session, message, query, 1)
        rf._query_retries = 1
        rf.send_request()

        result = Mock(spec=UnavailableErrorMessage, info={"required_replicas":2, "alive_replicas": 1, "consistency": 1})
        rf._set_result(None, None, None, result)
        with pytest.raises(Exception):
            rf.result()

    def test_request_error_with_prepare_message(self):
        session = self.make_session()
        query = SimpleStatement("SELECT * FROM foobar")
        retry_policy = Mock()
        retry_policy.on_request_error.return_value = (RetryPolicy.RETHROW, None)
        message = PrepareMessage(query=query)

        rf = ResponseFuture(session, message, query, 1, retry_policy=retry_policy)
        rf._query_retries = 1
        rf.send_request()
        result = Mock(spec=OverloadedErrorMessage)
        result.to_exception.return_value = result
        rf._set_result(None, None, None, result)
        assert isinstance(rf._final_exception, OverloadedErrorMessage)

        rf = ResponseFuture(session, message, query, 1, retry_policy=retry_policy)
        rf._query_retries = 1
        rf.send_request()
        result = Mock(spec=ConnectionException)
        rf._set_result(None, None, None, result)
        assert isinstance(rf._final_exception, ConnectionException)

    def test_retry_policy_says_ignore(self):
        session = self.make_session()
        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        retry_policy = Mock()
        retry_policy.on_unavailable.return_value = (RetryPolicy.IGNORE, None)
        rf = ResponseFuture(session, message, query, 1, retry_policy=retry_policy)
        rf.send_request()

        result = Mock(spec=UnavailableErrorMessage, info={})
        rf._set_result(None, None, None, result)
        assert not rf.result()

    def test_retry_policy_says_retry(self):
        session = self.make_session()
        pool = session._pools[self.host1]

        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.QUORUM)

        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        retry_policy = Mock()
        retry_policy.on_unavailable.return_value = (RetryPolicy.RETRY, ConsistencyLevel.ONE)
        rf = ResponseFuture(session, message, query, 1, retry_policy=retry_policy)
        rf.send_request()

        rf.session._pools.get.assert_any_call(self.host1)
        pool.borrow_connection.assert_called_once_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        connection.send_msg.assert_called_once_with(rf.message, 1, cb=ANY, encoder=ProtocolHandler.encode_message, decoder=ProtocolHandler.decode_message, result_metadata=[])

        result = Mock(spec=UnavailableErrorMessage, info={})
        host = self.host1
        rf._set_result(host, None, None, result)

        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._retry_task, True, host, 0)
        assert 1 == rf._query_retries

        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 2)

        # simulate the executor running this
        rf._retry_task(True, host)

        # it should try again with the same host since this was
        # an UnavailableException
        rf.session._pools.get.assert_called_with(host)
        pool.borrow_connection.assert_called_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        connection.send_msg.assert_called_with(rf.message, 2, cb=ANY, encoder=ProtocolHandler.encode_message, decoder=ProtocolHandler.decode_message, result_metadata=[])

    def test_retry_with_different_host(self):
        session = self.make_session()
        pool = session._pools[self.host1]

        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.query.is_idempotent = True
        rf.message.consistency_level = ConsistencyLevel.QUORUM
        rf.send_request()

        rf.session._pools.get.assert_any_call(self.host1)
        pool.borrow_connection.assert_called_once_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        connection.send_msg.assert_called_once_with(rf.message, 1, cb=ANY, encoder=ProtocolHandler.encode_message, decoder=ProtocolHandler.decode_message, result_metadata=[])
        assert ConsistencyLevel.QUORUM == rf.message.consistency_level

        result = Mock(spec=OverloadedErrorMessage, info={})
        host = self.host1
        rf._set_result(host, None, None, result)

        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._retry_task, False, host, 0)
        # query_retries does get incremented for Overloaded/Bootstrapping errors (since 3.18)
        assert 1 == rf._query_retries

        pool = session._pools[self.host2]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 2)
        # simulate the executor running this
        rf._retry_task(False, host)

        # it should try with a different host
        rf.session._pools.get.assert_called_with(self.host2)
        pool.borrow_connection.assert_called_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        connection.send_msg.assert_called_with(rf.message, 2, cb=ANY, encoder=ProtocolHandler.encode_message, decoder=ProtocolHandler.decode_message, result_metadata=[])

        # the consistency level should be the same
        assert ConsistencyLevel.QUORUM == rf.message.consistency_level

    def test_all_retries_fail(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.send_request()
        rf.session._pools.get.assert_any_call(self.host1)

        result = Mock(spec=IsBootstrappingErrorMessage, info={})
        host = self.host1
        rf._set_result(host, None, None, result)

        # simulate the executor running this
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._retry_task, False, host, 0)

        rf._retry_task(False, host)

        # it should try with a different host
        rf.session._pools.get.assert_called_with(self.host2)

        result = Mock(spec=IsBootstrappingErrorMessage, info={})
        rf._set_result(host, None, None, result)

        # simulate the executor running this
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_with(
            ANY, ANY, rf._retry_task, False, host, 0)
        rf._retry_task(False, host)

        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_exponential_retry_policy_fail(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        query = SimpleStatement("SELECT * FROM foo")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)
        rf = ResponseFuture(session, message, query, 1, retry_policy=ExponentialBackoffRetryPolicy(2))
        rf.send_request()
        rf.session._pools.get.assert_any_call(self.host1)

        result = Mock(spec=IsBootstrappingErrorMessage, info={})
        host = self.host1
        rf._set_result(host, None, None, result)

        # simulate the executor running this
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._retry_task, False, host, 0)

        delay = rf.session.cluster.scheduler.schedule_with_shutdown.mock_calls[-1][1][0]
        assert delay > 0.05
        rf._retry_task(False, host)

    def test_retry_is_failed_when_scheduler_shuts_down(self):
        session = self.make_session()
        rf = self.make_response_future(session)

        rf._abort_retry(rf._page_generation)

        with pytest.raises(ConnectionShutdown, match="scheduler was shut down"):
            rf.result()

    def test_retry_abort_does_not_replace_completed_result(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        result = object()
        callback = Mock()
        errback = Mock()
        rf.add_callbacks(callback, errback)

        rf._set_final_result(result)
        rf._abort_retry(rf._page_generation)

        assert rf._final_result is result
        assert rf._final_exception is None
        callback.assert_called_once_with(result)
        errback.assert_not_called()

    def test_result_does_not_replace_completed_retry_abort(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        callback = Mock()
        errback = Mock()
        rf.add_callbacks(callback, errback)

        rf._abort_retry(rf._page_generation)
        rf._set_final_result(object())

        with pytest.raises(ConnectionShutdown, match="scheduler was shut down"):
            rf.result()
        callback.assert_not_called()
        errback.assert_called_once()

    def test_retry_abort_does_not_replace_completed_exception(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        error = RuntimeError('request failed')
        errback = Mock()
        rf.add_errback(errback)

        rf._set_final_exception(error)
        rf._abort_retry(rf._page_generation)

        with pytest.raises(RuntimeError, match='request failed'):
            rf.result()
        errback.assert_called_once_with(error)

    def test_exception_does_not_replace_completed_retry_abort(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        errback = Mock()
        rf.add_errback(errback)

        rf._abort_retry(rf._page_generation)
        rf._set_final_exception(RuntimeError('late failure'))
        rf._abort_retry(rf._page_generation)

        with pytest.raises(ConnectionShutdown, match='scheduler was shut down'):
            rf.result()
        errback.assert_called_once()

    def test_retry_abort_race_has_one_completion(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        result = object()
        callback = Mock()
        errback = Mock()
        rf.add_callbacks(callback, errback)
        barrier = Barrier(3)

        def set_result():
            barrier.wait()
            rf._set_final_result(result)

        def abort_retry():
            barrier.wait()
            rf._abort_retry(rf._page_generation)

        threads = [Thread(target=set_result), Thread(target=abort_retry)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join(5)
            assert not thread.is_alive()

        assert rf._event.is_set()
        assert callback.call_count + errback.call_count == 1
        if rf._retry_aborted:
            assert rf._final_result is _NOT_SET
            assert isinstance(rf._final_exception, ConnectionShutdown)
        else:
            assert rf._final_result is result
            assert rf._final_exception is None

    def test_stale_retry_abort_does_not_abort_next_page(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf._retry(False, None, Mock(), 0)
        on_shutdown = session.cluster.scheduler.schedule_with_shutdown.call_args.args[1]
        first_result = object()
        rf._paging_state = b'next-page'
        rf._set_final_result(first_result)
        rf.send_request = Mock()

        rf.start_fetching_next_page()
        current_timer = Mock()
        rf._timer = current_timer
        on_shutdown()

        assert not rf._event.is_set()
        assert rf._final_result is _NOT_SET
        assert rf._final_exception is None
        assert not rf._retry_aborted
        current_timer.cancel.assert_not_called()

        second_result = object()
        rf._set_final_result(second_result)
        assert rf._final_result is second_result

    def test_next_page_after_retry_abort_fails_immediately(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf._paging_state = b'next-page'
        rf._make_query_plan = Mock()
        rf.send_request = Mock()
        rf._abort_retry(rf._page_generation)

        with pytest.raises(ConnectionShutdown, match='scheduler was shut down'):
            rf.start_fetching_next_page()

        assert rf._event.is_set()
        assert rf._retry_aborted
        rf._make_query_plan.assert_not_called()
        rf.send_request.assert_not_called()

    def test_next_page_query_plan_failure_preserves_completed_page(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        result = object()
        rf._paging_state = b'next-page'
        rf._set_final_result(result)
        rf._make_query_plan = Mock(side_effect=RuntimeError('plan failed'))

        with pytest.raises(RuntimeError, match='plan failed'):
            rf.start_fetching_next_page()

        assert rf._event.is_set()
        assert rf._final_result is result
        assert rf._final_exception is None
        assert rf._page_generation == 0

    def test_all_pools_shutdown(self):
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        for pool in session._pools.values():
            pool.is_shutdown = True

        rf = ResponseFuture(session, Mock(), Mock(), 1)
        rf.send_request()
        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_fallback_disabled_by_default(self):
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        session._pools = {}
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection

        rf = self.make_response_future(session)
        rf.send_request()

        connection.send_msg.assert_not_called()
        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_fallback_without_connection(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        control_connection = session.cluster.control_connection
        control_connection._connection = None

        rf = self.make_response_future(session)
        assert not rf.send_request()

        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_fallback_keyspace_response_is_query_opaque(self):
        for query_string in ('USE newks', '-- comment\rUSE newks',
                             '/* comment */ USE newks', b'USE newks',
                             'opaque application statement'):
            with self.subTest(query_string=query_string):
                session = self._make_fallback_session()
                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection

                def set_keyspace(keyspace, callback, **kwargs):
                    session.keyspace = keyspace
                    callback({})

                session._set_keyspace_for_all_pools.side_effect = set_keyspace
                query = SimpleStatement(query_string)
                rf = ResponseFuture(session, QueryMessage(query=query_string,
                                    consistency_level=ConsistencyLevel.ONE), query, 1)
                assert rf.send_request()
                assert connection.send_msg.call_count == 1
                connection.send_msg.call_args.kwargs['cb'](
                    Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                         new_keyspace='newks'))
                assert session.keyspace == 'newks'
                assert connection.keyspace == 'newks'
                assert rf._event.wait(1), "future was not completed"
                assert rf.result() is not None

    def test_control_connection_fallback_use_allows_other_session(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        session.cluster.control_connection._connection = connection
        other = self._make_fallback_session(cluster=session.cluster, keyspace='ks1')
        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(other, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        assert connection.send_msg.call_args.args[0] is rf.message

        def set_keyspace(keyspace, callback, **kwargs):
            other.keyspace = keyspace
            callback({})

        other._set_keyspace_for_all_pools.side_effect = set_keyspace
        connection.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks2'))
        assert rf._event.wait(1)
        assert rf.result() is not None
        assert other.keyspace == 'ks2'
        assert session.keyspace == 'ks1'

    def test_control_connection_fallback_allows_overlapping_use(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        futures = []
        for query_string in ('USE ks1', 'USE ks2'):
            query = SimpleStatement(query_string)
            rf = ResponseFuture(session, QueryMessage(query=query_string,
                                consistency_level=ConsistencyLevel.ONE), query, 1)
            assert rf.send_request()
            assert rf._final_exception is None
            futures.append(rf)
        assert [call.args[0] for call in connection.send_msg.call_args_list] == \
            [rf.message for rf in futures]

    def test_control_connection_fallback_setups_do_not_serialize_requests(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8, 9]
        session.cluster.control_connection._connection = connection
        first = self.make_response_future(session)
        assert first.send_request()
        query = SimpleStatement('USE ks2')
        changing = ResponseFuture(session, QueryMessage(query='USE ks2',
                                  consistency_level=ConsistencyLevel.ONE), query, 1)
        assert changing.send_request()
        assert [call.args[0].query for call in connection.send_msg.call_args_list] == \
            ['USE ks1', 'USE ks1']
        connection.send_msg.call_args_list[1].kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks1'))
        assert connection.send_msg.call_args_list[2].args[0] is changing.message
        assert first._final_exception is None

    def test_same_keyspace_sessions_share_pending_initial_setup(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        session2 = self._make_fallback_session(
            cluster=session1.cluster, keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session1.cluster.control_connection._connection = connection

        first = self.make_response_future(session1)
        second = self.make_response_future(session2)
        assert first.send_request()
        assert second.send_request()
        assert second._final_exception is None
        assert [call.args[0].query for call in connection.send_msg.call_args_list] == \
            ['USE ks1', 'USE ks1']

    def test_control_connection_fallback_use_callback_can_start_next_use(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection

        def set_keyspace(keyspace, callback, **kwargs):
            session.keyspace = keyspace
            callback({})

        session._set_keyspace_for_all_pools.side_effect = set_keyspace

        query = SimpleStatement('USE ks2')
        first = ResponseFuture(session, QueryMessage(query='USE ks2',
                               consistency_level=ConsistencyLevel.ONE), query, 1)
        next_futures = []

        def start_next_use(_result):
            next_query = SimpleStatement('USE ks3')
            second = ResponseFuture(session, QueryMessage(query='USE ks3',
                                    consistency_level=ConsistencyLevel.ONE),
                                    next_query, 1)
            second.send_request()
            next_futures.append(second)

        first.add_callback(start_next_use)
        assert first.send_request()
        connection.send_msg.call_args_list[0].kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks2'))
        assert len(next_futures) == 1
        assert next_futures[0]._final_exception is None
        assert connection.send_msg.call_count == 2

    def test_control_connection_fallback_pending_use_allows_queries(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8, 9]
        session.cluster.control_connection._connection = connection
        query = SimpleStatement('USE ks2')
        changing = ResponseFuture(session, QueryMessage(query='USE ks2',
                                  consistency_level=ConsistencyLevel.ONE), query, 1)
        other = self._make_fallback_session(cluster=session.cluster, keyspace='ks1')
        futures = [changing, self.make_response_future(session),
                   self.make_response_future(other)]
        for rf in futures:
            assert rf.send_request()
            assert rf._final_exception is None
        assert [call.args[0] for call in connection.send_msg.call_args_list] == \
            [rf.message for rf in futures]

    def test_control_connection_fallback_rejected_use_keeps_old_keyspace(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        control_connection._connection = connection
        query = SimpleStatement('USE missing_ks')
        rf = ResponseFuture(session, QueryMessage(query='USE missing_ks',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        connection.send_msg.call_args.kwargs['cb'](
            InvalidRequestException(0x2200, 'Keyspace missing', None))
        with pytest.raises(InvalidRequest, match='Keyspace missing'):
            rf.result()
        assert session.keyspace == 'ks1'
        assert connection.keyspace == 'ks1'
        next_query = self.make_response_future(session)
        assert next_query.send_request()
        assert connection.send_msg.call_args.args[0] is next_query.message

    def test_control_connection_fallback_accepts_server_result_for_opaque_use(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        connection.send_msg.call_args.kwargs['cb'](
            self.make_mock_response(['value'], [('one',)]))
        assert rf._event.wait(1)
        assert rf.result().one() == (['value'], [('one',)])
        connection.defunct.assert_not_called()

    def test_failed_internal_use_cleanup_preserves_reused_stream_callback(self):
        for retire_transport in (False, True):
            with self.subTest(retire_transport=retire_transport):
                self._check_failed_internal_use_cleanup(retire_transport)

    def _check_failed_internal_use_cleanup(self, retire_transport):
        session = self._make_fallback_session(keyspace='ks2')
        control = session.cluster.control_connection
        connection = Connection('control-host')
        connection.is_control_connection = True
        connection.request_ids = deque([7])
        connection.highest_request_id = 7
        connection.keyspace = 'ks1'
        connection.close = Mock()
        if not retire_transport:
            # Isolate stale cleanup so the replacement can answer successfully.
            connection.defunct = Mock()
        control._connection = connection
        first = self.make_response_future(session)
        second = self.make_response_future(session)
        second.query.is_idempotent = True
        first.message.query = first.query.query_string
        second.message.query = second.query.query_string
        sends = []
        replacement_ids = []

        def respond(request_id, response):
            callback = connection._requests.pop(request_id)[0]
            callback(response)
            connection.request_ids.append(request_id)

        def push(data):
            sends.append(data)
            if len(sends) == 1:
                respond(7, InvalidRequestException(0x2200, 'USE rejected', None))
                replacement_ids.append(second._query_control_connection())
                # A reactor wake-up can fail after queuing the frame. Exercise
                # the real send_msg cleanup and ConnectionSendError conversion.
                raise OSError('wake failed after queuing')

        connection.push = Mock(side_effect=push)
        # The synchronous server error owns the first outcome even
        # though its sender subsequently reports a transport wake-up
        # failure.
        assert first._query_control_connection() is _NOT_SET
        assert replacement_ids == [7]
        assert isinstance(first._final_exception, InvalidRequest)
        assert isinstance(first._errors[first._current_host], ConnectionSendError)
        if retire_transport:
            assert connection.is_defunct
            assert isinstance(second._errors[second._current_host], ConnectionShutdown)
            assert second._query_retries == 1
            session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
                0, ANY, second._retry_task, False, second._current_host, 0)
            assert (second._errors[second._current_host].__cause__ is
                    first._errors[first._current_host])
            assert not connection._requests
            assert not second._control_connection_requests
            assert connection.in_flight == 0
            return

        connection.defunct.assert_called()
        assert 7 in connection._requests
        assert not second._is_final()

        respond(7, Mock(
            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
            new_keyspace='ks2'))
        assert len(sends) == 3
        respond(8, self.make_mock_response(['value'], [(1,)]))
        assert second._event.is_set()
        second.result()
        assert not connection._requests
        assert sorted(connection.request_ids) == [7, 8]
        assert connection.in_flight == 0

    def test_control_connection_fallback_timed_out_use_allows_next_query(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg
        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        rf._on_timeout()
        with pytest.raises(OperationTimedOut):
            rf.result()
        connection.defunct.assert_not_called()
        next_query = self.make_response_future(session)
        assert next_query.send_request()
        assert connection.send_msg.call_args.args[0] is next_query.message
        late_cb, _, _ = connection._requests.pop(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='ks2'))
        assert connection.keyspace == 'ks2'
        assert session.keyspace == 'ks1'
        assert not rf._control_connection_requests

    def test_control_connection_fallback_busy_use_send_keeps_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.send_msg.side_effect = ConnectionBusy('busy')
        control_connection._connection = connection

        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert not rf.send_request()
        with pytest.raises(NoHostAvailable):
            rf.result()
        connection.defunct.assert_not_called()

    def test_control_connection_fallback_unknown_use_send_retires_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.send_msg.side_effect = ConnectionSendError(
            'unknown write state', connection.endpoint)
        control_connection._connection = connection

        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert not rf.send_request()
        with pytest.raises(NoHostAvailable):
            rf.result()
        connection.defunct.assert_called_once()

    def test_late_use_reply_after_timeout_updates_only_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control_connection._connection = connection

        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        # The reactor has popped the callback but has not called it yet.
        # Timeout cannot orphan a request absent from connection._requests.
        rf._on_timeout()
        with pytest.raises(OperationTimedOut):
            rf.result()
        session.keyspace = 'newer_ks'
        connection.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks2'))
        assert connection.keyspace == 'ks2'
        assert session.keyspace == 'newer_ks'
        session._set_keyspace_for_all_pools.assert_not_called()
        assert connection.in_flight == 0

    def test_timeout_after_response_admission_preserves_newer_default(self):
        session = self._make_fallback_session(keyspace='ks1')
        session._lock = RLock()
        session._set_keyspace_for_all_pools.side_effect = (
            lambda *args, **kwargs: Session._set_keyspace_for_all_pools(
                session, *args, **kwargs))
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(
            query=query.query_string, consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        callback = connection.send_msg.call_args.kwargs['cb']
        admission_lock = rf._send_admission_lock
        newer_changes = []

        class ResponseAdmissionLock:
            response_admitted = False

            def __enter__(self):
                admission_lock.acquire()

            def __exit__(self, *args):
                admission_lock.release()
                if not self.response_admitted:
                    self.response_admitted = True
                    # Timeout wins after the first response check.
                    # Complete a newer change before the old response
                    # starts propagation.
                    rf._on_timeout()
                    query = _SessionKeyspaceChange('USE newer_ks')
                    newer = ResponseFuture(session, QueryMessage(
                        query=query.query_string,
                        consistency_level=ConsistencyLevel.ONE), query, 1)
                    newer_changes.append(newer)
                    newer.send_request()
                    connection.send_msg.call_args.kwargs['cb'](Mock(
                        spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                        new_keyspace='newer_ks'))

        rf._send_admission_lock = ResponseAdmissionLock()
        callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                      new_keyspace='ks2'))
        assert len(newer_changes) == 1
        newer = newer_changes[0]
        assert newer._event.wait(1), "newer change did not complete"
        newer.result()
        assert rf._event.wait(1), "old future did not time out"
        assert session.keyspace == 'newer_ks'
        assert connection.keyspace == 'newer_ks'
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_control_connection_fallback_accepts_stream_id_zero(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.SkipPoolCreation
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        session.keyspace = 'ks'

        connection = self.make_control_connection()
        connection.get_request_id.return_value = 0
        session.cluster.control_connection._connection = connection

        rf = self.make_response_future(session)
        assert rf.send_request()
        assert rf._req_id == 0
        assert rf._final_exception is None
        assert connection.send_msg.call_args[0][0].query == 'USE ks'

    def test_control_connection_fallback_initializes_session_keyspace(self):
        session1 = self.make_basic_session()
        session1.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.SkipPoolCreation
        session1.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session1._pools = {}
        session1.keyspace = 'ks1'

        session2 = self.make_basic_session()
        session2.cluster = session1.cluster
        session2._pools = {}
        session2.keyspace = 'ks1'

        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8, 9]
        session1.cluster.control_connection._connection = connection
        control_host = self.make_host(connection.endpoint)
        session1.cluster.get_control_connection_host.return_value = control_host

        rf1 = self.make_response_future(session1)
        rf2 = self.make_response_future(session2)
        assert rf1.send_request()

        assert connection.send_msg.call_count == 1
        assert connection.send_msg.call_args_list[0][0][0].query == 'USE ks1'

        connection.send_msg.call_args_list[0][1]['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
        assert connection.send_msg.call_count == 2
        assert connection.send_msg.call_args_list[1][0][0] is rf1.message

        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(['value'], [('one',)]))
        assert rf2.send_request()
        assert connection.send_msg.call_count == 3
        assert connection.send_msg.call_args_list[2][0][0] is rf2.message
        connection.send_msg.call_args_list[2][1]['cb'](
            self.make_mock_response(['value'], [('two',)]))

        assert rf1.result().one() == (['value'], [('one',)])
        assert rf2.result().one() == (['value'], [('two',)])
        assert connection.keyspace == 'ks1'

    def test_control_connection_fallback_empty_keyspace_behaves_as_unset(self):
        session1 = self._make_fallback_session(keyspace='')
        session2 = self._make_fallback_session(
            cluster=session1.cluster, keyspace=None)

        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session1.cluster.control_connection._connection = connection

        rf1 = self.make_response_future(session1)
        rf2 = self.make_response_future(session2)
        assert rf1.send_request()
        assert rf2.send_request()

        assert connection.send_msg.call_count == 2
        assert connection.send_msg.call_args_list[0][0][0] is rf1.message
        assert connection.send_msg.call_args_list[1][0][0] is rf2.message
        assert connection.keyspace is None

    def test_control_connection_fallback_allows_different_session_defaults(self):
        for first_keyspace, second_keyspace in (
                ('ks1', 'ks2'), ('ks1', None), (None, 'ks1')):
            with self.subTest(first_keyspace=first_keyspace,
                              second_keyspace=second_keyspace):
                first = self._make_fallback_session(keyspace=first_keyspace)
                second = self._make_fallback_session(
                    cluster=first.cluster, keyspace=second_keyspace)
                connection = self.make_control_connection()
                connection.keyspace = first_keyspace
                connection.get_request_id.side_effect = [7, 8]
                first.cluster.control_connection._connection = connection
                first_rf = self.make_response_future(first)
                second_rf = self.make_response_future(second)
                assert first_rf.send_request()
                assert second_rf.send_request()
                assert first_rf._final_exception is None
                assert second_rf._final_exception is None
                assert connection.send_msg.call_count == 2
                expected = 'USE ' + second_keyspace if second_keyspace else None
                if expected:
                    assert connection.send_msg.call_args.args[0].query == expected
                else:
                    assert connection.send_msg.call_args.args[0] is second_rf.message

    def test_control_connection_fallback_changed_default_allows_active_request(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        first = self.make_response_future(session)
        assert first.send_request()
        session.keyspace = 'ks2'
        second = self.make_response_future(session)
        assert second.send_request()
        assert connection.send_msg.call_args.args[0].query == 'USE ks2'
        assert first._final_exception is None
        assert second._final_exception is None

    def test_control_connection_fallback_req_id_tracks_real_message(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = (
            self.make_host(connection.endpoint))

        def send_msg(message, request_id, cb=None, **kwargs):
            lock = connection.lock
            lock_available = []

            def probe_lock():
                acquired = lock.acquire(False)
                lock_available.append(acquired)
                if acquired:
                    lock.release()

            probe = Thread(target=probe_lock)
            probe.start()
            probe.join()
            assert lock_available == [True]
            # the SET_KEYSPACE reply lands before send_msg() returns, so the real
            # query is sent re-entrantly from inside this very call
            if getattr(message, 'query', None) == 'USE ks1':
                connection.keyspace = 'ks1'
                cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                        new_keyspace='ks1'))
            return 128

        connection.send_msg.side_effect = send_msg

        rf = self.make_response_future(session)
        assert rf.send_request()

        # 7 is the USE's stream id, 8 the real query's. _req_id has to be 8: on a
        # later timeout it is the id popped from _requests and orphaned, so the
        # USE id here would leave the real request in flight and unorphaned.
        assert [c[0][1] for c in connection.send_msg.call_args_list] == [7, 8]
        assert rf._req_id == 8

    def test_control_connection_fallback_req_id_restored_when_send_fails(self):
        session = self._make_fallback_session(keyspace=None)
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = (
            self.make_host(connection.endpoint))
        connection.send_msg.side_effect = ConnectionBusy('no streams')

        rf = self.make_response_future(session)
        rf._req_id = 42
        # nothing could be sent, so the future ends as NoHostAvailable
        assert not rf.send_request()

        # a request that never went out must not leave its id behind for
        # _on_timeout() to orphan
        assert rf._req_id == 42

    def test_control_connection_fallback_retires_connection_on_push_failure(self):
        session = self._make_fallback_session(keyspace=None)
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        session.cluster.control_connection.reconnect = Mock()
        session.cluster.control_connection.return_connection = Mock(
            wraps=session.cluster.control_connection.return_connection)
        session.cluster.get_control_connection_host.return_value = (
            self.make_host(connection.endpoint))
        connection.send_msg.side_effect = ConnectionSendError('wake failed', connection.endpoint)

        rf = self.make_response_future(session)
        assert not rf.send_request()
        connection.defunct.assert_called_once()
        session.cluster.control_connection.return_connection.assert_called_once_with(connection)
        assert not connection._requests
        assert not rf._control_connection_requests

    def test_control_connection_fallback_does_not_reconnect_replacement(self):
        session = self._make_fallback_session(keyspace=None)
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        replacement = self.make_control_connection()
        control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = Mock(
            endpoint=connection.endpoint)

        def fail_after_replacement(*args, **kwargs):
            control_connection._connection = replacement
            raise ConnectionSendError('wake failed', connection.endpoint)

        connection.send_msg.side_effect = fail_after_replacement
        control_connection.reconnect = Mock()

        rf = self.make_response_future(session)
        assert not rf.send_request()
        control_connection.reconnect.assert_not_called()

    def test_control_connection_fallback_concurrent_send_preserves_other_stream(self):
        session = self._make_fallback_session(keyspace='ks1')
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8, 9]
        control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = \
            self.make_host(connection.endpoint)

        first_send_started = Event()
        second_send_started = Event()
        release_first_send = Event()
        release_second_send = Event()

        def send_msg(message, request_id, **kwargs):
            if request_id == 7:
                first_send_started.set()
                assert release_first_send.wait(5)
                raise ConnectionBusy('no streams')
            if request_id == 8:
                second_send_started.set()
                assert release_second_send.wait(5)
            return 128

        connection.send_msg.side_effect = send_msg
        rf1 = self.make_response_future(session)
        first_result = []
        first_thread = Thread(target=lambda: first_result.append(rf1.send_request()))
        first_thread.start()
        assert first_send_started.wait(5)

        rf2 = self.make_response_future(session)
        second_result = []
        second_thread = Thread(
            target=lambda: second_result.append(rf2.send_request()))
        second_thread.start()
        assert second_send_started.wait(5)

        # A failed send must release only its own stream, even while
        # another send is still returning from the transport.
        release_first_send.set()
        first_thread.join(5)
        assert not first_thread.is_alive()
        assert first_result == [False]

        release_second_send.set()
        second_thread.join(5)
        assert not second_thread.is_alive()
        assert second_result == [True]

        assert not rf1._control_connection_requests
        assert (connection, 8) in rf2._control_connection_requests
        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(['value'], [('two',)]))

        assert not rf2._control_connection_requests
        assert connection.in_flight == 0

    def test_speculative_execute_honours_expired_deadline_without_attempts(self):
        session = self.make_basic_session()
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        rf = self.make_response_future(session)
        rf.timeout = 1
        rf._start_time = time.time() - 5
        rf.attempted_hosts = []
        rf._on_timeout = Mock()
        session.cluster.connection_class.create_timer.reset_mock()

        rf._on_speculative_execute()

        # the PYTHON-836 "no attempt recorded yet" guard must not swallow an
        # already-expired client timeout: the driver's own USE is sent with
        # record_attempt=False, so a retrying USE would otherwise reschedule
        # this callback every 10ms forever and the request would never time out
        rf._on_timeout.assert_called_once_with()
        session.cluster.connection_class.create_timer.assert_not_called()

    def test_speculative_timeout_during_first_send_orphans_real_stream(self):
        session = self.make_basic_session()
        host = self.host1
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = [host]

        pool = self.make_pool()
        connection = Mock(spec=Connection)
        connection.lock = RLock()
        connection._requests = {}
        connection.in_flight = 1
        connection.is_control_connection = False
        connection.orphaned_request_ids = set()
        connection.orphaned_threshold = 75
        connection.orphaned_threshold_reached = False
        pool.borrow_connection.return_value = (connection, 11)
        session._pools = {host: pool}

        send_started = Event()
        release_send = Event()

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            send_started.set()
            assert release_send.wait(5)
            return 128

        connection.send_msg.side_effect = send_msg
        rf = self.make_response_future(session)
        send_result = []
        send_thread = Thread(target=lambda: send_result.append(rf.send_request()))
        send_thread.start()
        assert send_started.wait(5)

        # send_request() has not returned to copy its local request id yet, but
        # the timeout must still detach the callback send_msg() installed.
        assert not rf.attempted_hosts
        assert rf._req_id == 11
        rf._start_time = time.time() - 5
        timeout_started = Event()

        def timeout():
            timeout_started.set()
            rf._on_speculative_execute()

        timeout_thread = Thread(target=timeout)
        timeout_thread.start()
        assert timeout_started.wait(1)
        assert timeout_thread.is_alive()

        release_send.set()
        send_thread.join(5)
        timeout_thread.join(5)
        assert not send_thread.is_alive()
        assert not timeout_thread.is_alive()
        assert send_result == [True]
        assert 11 not in connection._requests
        assert 11 in connection.orphaned_request_ids
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        with pytest.raises(OperationTimedOut):
            rf.result()

    def _make_fallback_session(self, cluster=None, keyspace=None):
        session = self.make_basic_session()
        if cluster is not None:
            session.cluster = cluster
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.SkipPoolCreation
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        session.keyspace = keyspace
        return session

    def test_control_connection_fallback_new_session_after_shutdown(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8, 9]
        session1.cluster.control_connection._connection = connection
        session1.cluster.get_control_connection_host.return_value = (
            self.make_host(connection.endpoint))

        assert self.make_response_future(session1).send_request()
        assert connection.send_msg.call_args_list[0][0][0].query == 'USE ks1'
        connection.send_msg.call_args_list[0][1]['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(['value'], [('one',)]))

        # Another Session can use the same physical connection after
        # shutdown.
        session1.is_shutdown = True

        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace='ks2')
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()

        assert rf2._final_exception is None
        assert connection.send_msg.call_args_list[-1][0][0].query == 'USE ks2'

    def test_control_connection_fallback_shutdown_during_setup_does_not_send_query(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        assert rf.send_request()
        session.is_shutdown = True
        connection.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks1'))
        assert connection.send_msg.call_count == 1
        assert connection.keyspace == 'ks1'
        assert rf._event.wait(1), "future was not completed"
        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_set_keyspace_replaces_dropped_default(self):
        session = self._make_fallback_session(keyspace='dropped_ks')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        raw_query = SimpleStatement('USE new_ks')
        raw_future = ResponseFuture(
            session, QueryMessage(raw_query.query_string, ConsistencyLevel.ONE),
            raw_query, 1)
        assert raw_future.send_request()
        assert connection.send_msg.call_args.args[0].query == 'USE dropped_ks'
        connection.send_msg.call_args.kwargs['cb'](
            InvalidRequestException(0x2200, 'Keyspace missing', None))
        assert raw_future._event.wait(1), "future was not completed"
        with pytest.raises(InvalidRequest, match='Keyspace missing'):
            raw_future.result()

        Session.set_keyspace(session, 'new_ks')
        query = session.execute.call_args.args[0]
        message = QueryMessage(query.query_string, ConsistencyLevel.ONE)
        rf = ResponseFuture(session, message, query, 1)

        def set_keyspace(keyspace, callback, **kwargs):
            session.keyspace = keyspace
            callback({})

        session._set_keyspace_for_all_pools.side_effect = set_keyspace
        assert rf.send_request()
        assert connection.send_msg.call_args.args[0].query == 'USE new_ks'
        connection.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='new_ks'))
        assert rf._event.wait(1), "future was not completed"
        rf.result()
        assert session.keyspace == 'new_ks'
        assert connection.keyspace == 'new_ks'
        assert connection.send_msg.call_count == 2

    def test_control_connection_setup_encoding_failure_keeps_connection(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = Connection(DefaultEndPoint('127.0.0.1'))
        connection.is_control_connection = True
        connection.defunct = Mock()
        connection.push = Mock()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        rf._protocol_handler = Mock()
        rf._protocol_handler.encode_message.side_effect = ValueError('encoding failed')
        initial_request_ids = set(connection.request_ids)

        assert not rf.send_request()
        assert rf._event.wait(1), "future was not completed"
        with pytest.raises(NoHostAvailable):
            rf.result()
        connection.push.assert_not_called()
        connection.defunct.assert_not_called()
        assert not connection._requests
        assert not rf._control_connection_requests
        assert connection.in_flight == 0
        assert set(connection.request_ids) == initial_request_ids

    def test_control_connection_fallback_unset_default_uses_physical_keyspace(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        connection.keyspace = 'existing_ks'
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        assert rf.send_request()
        assert connection.send_msg.call_args.args[0] is rf.message
        assert session.keyspace is None

    def test_control_connection_fallback_setup_send_failure_keeps_physical_keyspace(self):
        session = self._make_fallback_session(keyspace='ks2')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.send_msg.side_effect = ConnectionBusy('no streams')
        session.cluster.control_connection._connection = connection
        failed = self.make_response_future(session)
        assert not failed.send_request()
        assert connection.keyspace == 'ks1'
        connection.send_msg.side_effect = None
        other = self._make_fallback_session(cluster=session.cluster)
        rf = self.make_response_future(other)
        assert rf.send_request()
        assert connection.send_msg.call_args.args[0] is rf.message

    def test_control_connection_fallback_unset_default_after_reconnect(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        session1.cluster.control_connection._connection = connection
        connection.keyspace = 'ks1'
        session1.is_shutdown = True

        # A reconnect leaves a fresh physical connection with no
        # keyspace.
        reconnected = self.make_control_connection()
        session1.cluster.control_connection._connection = reconnected
        session1.cluster.get_control_connection_host.return_value = \
            Mock(endpoint=reconnected.endpoint)

        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace=None)
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()

        assert rf2._final_exception is None
        assert reconnected.send_msg.call_args_list[0][0][0] is rf2.message

    def test_control_connection_fallback_when_no_usable_pools(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.SkipPoolCreation
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        session._pools = {}
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        control_host = self.make_host(connection.endpoint)
        session.cluster.get_control_connection_host.return_value = control_host

        rf = self.make_response_future(session)
        assert rf.send_request()

        connection.send_msg.assert_called_once_with(
            rf.message, 7, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])
        assert connection.in_flight == 1
        assert rf.attempted_hosts == [control_host]

        cb = connection.send_msg.call_args[1]['cb']
        expected_result = (object(), object())
        cb(self.make_mock_response(expected_result[0], expected_result[1]))

        assert connection.in_flight == 0
        assert rf.result()[0] == expected_result

    def test_control_connection_fallback_retries_after_server_error(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        session._pools = {}
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        control_host = self.make_host(connection.endpoint)
        session.cluster.get_control_connection_host.return_value = control_host

        rf = self.make_response_future(session)
        rf.query.is_idempotent = True
        assert rf.send_request()

        first_response = Mock(spec=ServerError, info={})
        first_response.summary = 'boom'
        first_response.to_exception.return_value = first_response
        connection.send_msg.call_args[1]['cb'](first_response)

        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._retry_task, False, control_host, 0)

        # The retry decision must come from the future state, not the live connection reference.
        rf._connection = Mock(is_control_connection=False)

        rf._retry_task(False, control_host)

        assert connection.send_msg.call_count == 2
        assert connection.send_msg.call_args_list[1][0][0] is rf.message
        assert connection.send_msg.call_args_list[1][0][1] == 8
        assert rf.attempted_hosts == [control_host, control_host]

        expected_result = (object(), object())
        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(expected_result[0], expected_result[1]))

        assert connection.in_flight == 0
        assert rf.result()[0] == expected_result

    def test_control_connection_fallback_fetches_next_page(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        session._pools = {}
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        control_host = self.make_host(connection.endpoint)
        session.cluster.get_control_connection_host.return_value = control_host

        rf = self.make_response_future(session)
        assert rf.send_request()

        first_response = self.make_mock_response(['col'], [(1,)])
        first_response.paging_state = b'next-page'
        connection.send_msg.call_args[1]['cb'](first_response)

        assert rf.result().current_rows == [(['col'], [(1,)])]
        assert rf.has_more_pages

        rf.start_fetching_next_page()

        assert connection.send_msg.call_count == 2
        assert connection.send_msg.call_args_list[1][0][0] is rf.message
        assert connection.send_msg.call_args_list[1][0][1] == 8
        assert rf.message.paging_state == b'next-page'

        second_response = self.make_mock_response(['col'], [(2,)])
        connection.send_msg.call_args_list[1][1]['cb'](second_response)

        assert connection.in_flight == 0
        assert rf.result().current_rows == [(['col'], [(2,)])]

    def test_control_connection_fallback_reprepares_prepared_statement(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        session.cluster.protocol_version = ProtocolVersion.V4
        session.keyspace = "FooKeyspace"
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        session._pools = {}
        session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)

        query_id = b'a' * 16
        prepared_statement = Mock(
            query_id=query_id,
            query_string="SELECT * FROM foobar",
            keyspace="FooKeyspace",
            result_metadata=[],
            result_metadata_id=None)
        session.cluster._prepared_statements = {query_id: prepared_statement}

        connection = self.make_control_connection()
        connection.keyspace = "FooKeyspace"
        connection.get_request_id.side_effect = [7, 8, 9]
        session.cluster.control_connection._connection = connection
        control_host = self.make_host(connection.endpoint)
        session.cluster.get_control_connection_host.return_value = control_host

        rf = self.make_response_future(session)
        rf.prepared_statement = prepared_statement
        assert rf.send_request()

        missing = Mock(spec=PreparedQueryNotFound, info=query_id)
        connection.send_msg.call_args_list[0][1]['cb'](missing)

        assert connection.send_msg.call_count == 2
        prepare_message = connection.send_msg.call_args_list[1][0][0]
        assert isinstance(prepare_message, PrepareMessage)
        assert prepare_message.query == "SELECT * FROM foobar"
        assert connection.send_msg.call_args_list[1][0][1] == 8

        prepared_response = Mock(
            spec=ResultMessage,
            kind=RESULT_KIND_PREPARED,
            query_id=query_id,
            column_metadata=[],
            result_metadata_id=None)
        connection.send_msg.call_args_list[1][1]['cb'](prepared_response)

        assert connection.send_msg.call_count == 3
        assert connection.send_msg.call_args_list[2][0][0] is rf.message
        assert connection.send_msg.call_args_list[2][0][1] == 9

        expected_result = (['col'], [(1,)])
        connection.send_msg.call_args_list[2][1]['cb'](
            self.make_mock_response(expected_result[0], expected_result[1]))

        assert connection.in_flight == 0
        assert rf.result()[0] == expected_result

    def test_control_connection_fallback_reprepare_send_failure_retries(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        connection = self.make_control_connection()
        connection.send_msg.side_effect = ConnectionBusy()
        session.cluster.control_connection._connection = connection
        host = self.make_host(connection.endpoint)

        rf = self.make_response_future(session)
        rf.send_request = Mock()
        rf._reprepare(PrepareMessage("SELECT * FROM foo"), host, connection, None)

        rf.send_request.assert_called_once_with()

    def test_control_connection_fallback_sends_indented_query_unchanged(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        query = SimpleStatement('\n' + ' ' * 10000 + 'USE newks')
        rf = ResponseFuture(session, QueryMessage(query=query.query_string,
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        assert connection.send_msg.call_args.args[0] is rf.message
        assert rf.message.query == query.query_string

    def test_control_connection_fallback_use_failure_reports_error_once(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        session.keyspace = 'ks'

        connection = self.make_control_connection()
        connection.keyspace = None
        connection.send_msg.side_effect = ConnectionBusy()
        session.cluster.control_connection._connection = connection

        rf = self.make_response_future(session)
        errback = Mock()
        rf.add_errback(errback)
        rf.send_request()

        # the USE message could not be sent; the failure is reported exactly once
        assert errback.call_count == 1
        assert connection.in_flight == 0
        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_fallback_setup_failure_honors_rethrow(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        rf._retry_policy = FallthroughRetryPolicy()
        assert rf.send_request()
        connection.send_msg.call_args.kwargs['cb'](
            ConnectionException('setup failed', connection.endpoint))
        assert connection.send_msg.call_count == 1
        session.submit.assert_not_called()
        assert not rf._control_connection_requests
        assert connection.in_flight == 0
        assert rf._event.wait(1), "future was not completed"
        with pytest.raises(ConnectionException, match='setup failed'):
            rf.result()
        connection.defunct.assert_called_once()
        session.cluster.scheduler.schedule_with_shutdown.assert_not_called()

    def test_control_connection_fallback_rejects_closed_transport(self):
        for state in ('is_closed', 'is_defunct'):
            for keyspace in (None, 'ks'):
                with self.subTest(state=state, keyspace=keyspace):
                    session = self._make_fallback_session(keyspace=keyspace)
                    connection = self.make_control_connection()
                    setattr(connection, state, True)
                    session.cluster.control_connection._connection = connection
                    rf = self.make_response_future(session)

                    assert not rf.send_request()

                    assert rf._event.is_set()
                    with pytest.raises(NoHostAvailable):
                        rf.result()
                    connection.get_request_id.assert_not_called()
                    connection.send_msg.assert_not_called()
                    assert connection.in_flight == 0

    def test_control_connection_setup_retry_stops_without_replacement(self):
        for state in ('is_closed', 'is_defunct'):
            with self.subTest(state=state):
                session = self._make_fallback_session(keyspace='ks')
                connection = self.make_control_connection()
                control = session.cluster.control_connection
                control._connection = connection
                # Reconnection can still be pending or have exhausted
                # its schedule when the request's immediate retry runs.
                control.return_connection = Mock()
                failure = ConnectionShutdown('setup socket failed', connection.endpoint)

                def fail_send(*args, **kwargs):
                    setattr(connection, state, True)
                    raise failure

                connection.send_msg.side_effect = fail_send
                query = SimpleStatement('SELECT * FROM foo', is_idempotent=True)
                message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)
                rf = ResponseFuture(session, message, query, None)
                rf._retry_policy = RetryPolicy()
                host = session.cluster.get_control_connection_host.return_value

                assert rf.send_request()
                session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
                    0, ANY, rf._retry_task, False, host, 0)
                rf._retry_task(False, host, 0)

                assert rf._event.is_set()
                with pytest.raises(NoHostAvailable):
                    rf.result()
                connection.send_msg.assert_called_once()
                session.cluster.scheduler.schedule_with_shutdown.assert_called_once()
                assert connection.in_flight == 0
                assert not rf._control_connection_requests
                assert not rf._control_connection_keyspace_requests

    def test_control_connection_setup_unmarked_failure_does_not_retry(self):
        for synchronous in (False, True):
            with self.subTest(synchronous=synchronous):
                session = self._make_fallback_session(keyspace='ks')
                connection = self.make_control_connection()
                control = session.cluster.control_connection
                control._connection = connection
                control.return_connection = Mock()
                failure = ConnectionShutdown('setup failed', connection.endpoint)
                query = SimpleStatement('SELECT * FROM foo')
                message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)
                rf = ResponseFuture(session, message, query, None)
                rf._retry_policy = RetryPolicy()
                if synchronous:
                    connection.send_msg.side_effect = failure

                assert rf.send_request()
                if not synchronous:
                    connection.send_msg.call_args.kwargs['cb'](failure)

                assert rf._event.is_set()
                with pytest.raises(ConnectionShutdown) as caught:
                    rf.result()
                assert caught.value is failure
                assert connection.send_msg.call_args.args[0].query == 'USE ks'
                connection.send_msg.assert_called_once()
                session.cluster.scheduler.schedule_with_shutdown.assert_not_called()
                assert rf._query_retries == 0
                assert connection.in_flight == 0
                assert not rf._control_connection_requests
                assert not rf._control_connection_keyspace_requests

    def test_control_connection_setup_transport_failure_honors_retry(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        host = self.make_host(connection.endpoint)
        session.cluster.get_control_connection_host.return_value = host
        rf = self.make_response_future(session)
        rf._retry_policy = Mock(spec=RetryPolicy)
        rf._retry_policy.on_request_error.return_value = (
            RetryPolicy.RETRY_NEXT_HOST, None)
        assert rf.send_request()
        failure = ConnectionShutdown('old socket closed', connection.endpoint)
        replacement = self.make_control_connection()
        replacement.get_request_id.side_effect = [8, 9]
        control = session.cluster.control_connection
        connection.is_closed = True
        control.reconnect = Mock(side_effect=(
            lambda: setattr(control, '_connection', replacement)))
        connection.send_msg.call_args.kwargs['cb'](failure)
        control.reconnect.assert_called_once_with()

        rf._retry_policy.on_request_error.assert_called_once_with(
            rf.query, ConsistencyLevel.ONE, error=failure, retry_num=0)
        session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            0, ANY, rf._retry_task, False, host, 0)
        replacement.send_msg.assert_not_called()
        rf._retry_task(False, host, 0)
        assert replacement.send_msg.call_args.args[0].query == 'USE ks'
        replacement.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks'))
        assert replacement.send_msg.call_args.args[0] is rf.message
        replacement.send_msg.call_args.kwargs['cb'](
            self.make_mock_response(['value'], [(42,)]))
        assert rf._event.wait(1), "future was not completed"
        assert rf.result().one() == (['value'], [(42,)])
        assert connection.in_flight == 0
        assert replacement.in_flight == 0
        assert connection.send_msg.call_count == 1

    def test_control_connection_setup_send_failure_honors_retry(self):
        for failure_type in (ConnectionSendError, ConnectionShutdown,
                             ConnectionException):
            for decision in (RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST):
                for immediate in (False, True):
                    with self.subTest(failure=failure_type, decision=decision,
                                      immediate=immediate):
                        session = self._make_fallback_session(keyspace='ks')
                        control = session.cluster.control_connection
                        connection = self.make_control_connection()
                        replacement = self.make_control_connection()
                        replacement.get_request_id.side_effect = [8, 9]
                        control._connection = connection
                        control.return_connection = Mock(side_effect=(
                            lambda conn: setattr(control, '_connection', replacement)))
                        host = self.make_host(connection.endpoint)
                        session.cluster.get_control_connection_host.return_value = host
                        failure = failure_type('setup send failed', connection.endpoint)
                        connection.send_msg.side_effect = failure
                        rf = self.make_response_future(session)
                        start_time = rf._start_time
                        rf._retry_policy = Mock(spec=RetryPolicy)
                        delay = 0 if immediate else 0.25

                        def choose_retry(*args, **kwargs):
                            assert connection.in_flight == 0
                            assert not rf._control_connection_requests
                            assert not connection._requests
                            return decision, ConsistencyLevel.QUORUM, delay

                        rf._retry_policy.on_request_error.side_effect = choose_retry
                        if immediate:
                            session.cluster.scheduler.schedule_with_shutdown.side_effect = (
                                lambda delay, shutdown, callback, *args: callback(*args))
                        assert rf.send_request()
                        if failure_type is ConnectionSendError:
                            # The reactor may have extracted this
                            # callback before the failed push
                            # relinquished the setup attempt.
                            connection.send_msg.call_args.kwargs['cb'](Mock(
                                spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                                new_keyspace='ks'))
                            assert connection.send_msg.call_count == 1
                            assert connection.in_flight == 0
                        rf._retry_policy.on_request_error.assert_called_once_with(
                            rf.query, ConsistencyLevel.ONE, error=failure, retry_num=0)
                        session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
                            delay, ANY, rf._retry_task,
                            decision == RetryPolicy.RETRY, host, 0)
                        if not immediate:
                            replacement.send_msg.assert_not_called()
                            rf._retry_task(decision == RetryPolicy.RETRY, host, 0)
                        assert rf._req_id == 8
                        assert replacement.send_msg.call_args.args[0].query == 'USE ks'
                        replacement.send_msg.call_args.kwargs['cb'](Mock(
                            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                            new_keyspace='ks'))
                        assert rf._req_id == 9
                        assert replacement.send_msg.call_args.args[0] is rf.message
                        assert rf.message.consistency_level == ConsistencyLevel.QUORUM
                        replacement.send_msg.call_args.kwargs['cb'](
                            self.make_mock_response(['value'], [(42,)]))
                        assert rf._event.wait(1), "retry did not complete"
                        assert rf.result().one() == (['value'], [(42,)])
                        assert rf._start_time == start_time
                        assert connection.in_flight == replacement.in_flight == 0
                        assert not rf._control_connection_requests
                        assert not rf._control_connection_keyspace_requests
                        control.return_connection.assert_called_once_with(connection)

    def test_setup_response_before_send_error_keeps_application_error_owner(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        control = session.cluster.control_connection
        control._connection = connection
        control.return_connection = Mock()
        rf = self.make_response_future(session)
        rf._retry_policy = Mock(spec=RetryPolicy)
        rf._retry_policy.on_request_error.return_value = (
            RetryPolicy.RETRY_NEXT_HOST, None)
        setup_error = ConnectionSendError('setup push failed', connection.endpoint)
        application_error = ConnectionShutdown('socket closed', connection.endpoint)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, None, None)
            if message is not rf.message:
                connection._requests.pop(request_id)
                cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                        new_keyspace='ks'))
                raise setup_error
            return 128

        def defunct(exc):
            callbacks = tuple(connection._requests.values())
            connection._requests.clear()
            for callback, _, _ in callbacks:
                callback(application_error)

        connection.send_msg.side_effect = send_msg
        connection.defunct.side_effect = defunct
        assert rf.send_request()
        rf._retry_policy.on_request_error.assert_called_once_with(
            rf.query, ConsistencyLevel.ONE, error=application_error, retry_num=0)
        assert rf._query_retries == 1
        assert connection.send_msg.call_count == 2
        assert connection.in_flight == 0
        assert not rf._control_connection_requests
        assert not rf._control_connection_keyspace_requests
        assert not rf._event.is_set()
        session.cluster.scheduler.schedule_with_shutdown.assert_called_once()

    def test_control_connection_setup_send_failure_reports_policy_error(self):
        for failure_type in (ConnectionSendError, ConnectionShutdown,
                             ConnectionException):
            for decision in ((RetryPolicy.RETHROW, None),
                             (RetryPolicy.IGNORE, None),
                             (RetryPolicy.IGNORE, None, 0.1)):
                with self.subTest(failure=failure_type, decision=decision):
                    session = self._make_fallback_session(keyspace='ks')
                    connection = self.make_control_connection()
                    control = session.cluster.control_connection
                    control._connection = connection
                    control.return_connection = Mock()
                    failure = failure_type('setup send failed', connection.endpoint)
                    connection.send_msg.side_effect = failure
                    rf = self.make_response_future(session)
                    rf._retry_policy = Mock(spec=RetryPolicy)
                    rf._retry_policy.on_request_error.return_value = decision
                    assert rf.send_request()
                    assert rf._event.wait(1), "setup failure did not complete"
                    with pytest.raises(failure_type, match='setup send failed'):
                        rf.result()
                    assert rf._final_exception is failure
                    rf._retry_policy.on_request_error.assert_called_once_with(
                        rf.query, ConsistencyLevel.ONE, error=failure, retry_num=0)
                    assert connection.in_flight == 0
                    assert not rf._control_connection_requests
                    assert not rf._control_connection_keyspace_requests
                    control.return_connection.assert_called_once_with(connection)
                    session.cluster.scheduler.schedule_with_shutdown.assert_not_called()

    def test_control_connection_setup_failure_cannot_be_ignored(self):
        for decision in ((RetryPolicy.IGNORE, None),
                         (RetryPolicy.IGNORE, None, 0.1)):
            with self.subTest(decision=decision):
                session = self._make_fallback_session(keyspace='ks')
                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection
                rf = self.make_response_future(session)
                rf._retry_policy = Mock(spec=RetryPolicy)
                rf._retry_policy.on_request_error.return_value = decision
                assert rf.send_request()
                failure = ConnectionException('setup failed', connection.endpoint)
                connection.send_msg.call_args.kwargs['cb'](failure)

                rf._retry_policy.on_request_error.assert_called_once_with(
                    rf.query, ConsistencyLevel.ONE, error=failure, retry_num=0)
                assert rf._event.wait(1), "future was not completed"
                with pytest.raises(ConnectionException, match='setup failed'):
                    rf.result()
                assert rf._final_exception is failure
                assert connection.send_msg.call_count == 1
                assert connection.in_flight == 0
                assert not rf._control_connection_requests
                session.cluster.scheduler.schedule_with_shutdown.assert_not_called()

    def test_control_connection_unexpected_setup_reply_retires_connection(self):
        void_response = ResultMessage.recv_body(
            BytesIO(RESULT_KIND_VOID.to_bytes(4, 'big')),
            ProtocolVersion.V4, None, {}, None, None)
        for response in (object(), void_response, self.make_mock_response([], [])):
            with self.subTest(response=response):
                session = self._make_fallback_session(keyspace='ks')
                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection
                control_connection = session.cluster.control_connection
                control_connection.return_connection = Mock(
                    wraps=control_connection.return_connection)
                rf = self.make_response_future(session)
                assert rf.send_request()
                connection.send_msg.call_args.kwargs['cb'](response)

                assert rf._event.wait(1), "future was not completed"
                with pytest.raises(ConnectionException):
                    rf.result()
                connection.defunct.assert_called_once()
                control_connection.return_connection.assert_called_once_with(
                    connection)
                assert connection.send_msg.call_count == 1
                assert connection.in_flight == 0
                assert not rf._control_connection_requests

    def test_control_connection_fallback_reprepare_sets_keyspace_first(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        session.keyspace = 'ks'

        connection = self.make_control_connection()
        connection.keyspace = None
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        host = self.make_host(connection.endpoint)

        rf = self.make_response_future(session)
        prepare_message = PrepareMessage("SELECT * FROM foo")
        rf._reprepare(prepare_message, host, connection, None)

        # the control connection is switched to the session keyspace
        # first
        assert connection.send_msg.call_count == 1
        assert connection.send_msg.call_args_list[0][0][0].query == 'USE ks'

        connection.send_msg.call_args_list[0][1]['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks'))

        # ...and only then is the PrepareMessage sent, with the reprepare callback
        assert connection.send_msg.call_count == 2
        assert connection.send_msg.call_args_list[1][0][0] is prepare_message
        assert connection.send_msg.call_args_list[1][0][1] == 8

        prepared_response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED)
        connection.send_msg.call_args_list[1][1]['cb'](prepared_response)
        session.submit.assert_called_once_with(
            rf._execute_after_prepare, host, connection, None, prepared_response,
            expected_query_id=None)

    def test_control_connection_fallback_not_used_when_pool_can_serve(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        pool = self.make_pool()
        pool.borrow_connection.side_effect = NoConnectionsAvailable()
        session._pools = {self.host1: pool}
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection

        rf = self.make_response_future(session)
        rf.send_request()

        connection.send_msg.assert_not_called()
        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_fallback_orphans_stream_on_timeout(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        control_host = Host(
            connection.endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        session.cluster.get_control_connection_host.return_value = control_host
        data_pool = self.make_pool(control_host)
        session._pools = {}

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg

        rf = self.make_response_future(session)
        rf.send_request()
        # Model a node pool appearing while the control request is in flight.
        session._pools = {control_host: data_pool}
        rf._on_timeout()

        assert 7 in connection.orphaned_request_ids
        assert connection.in_flight == 1
        data_pool.return_connection.assert_not_called()
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_control_connection_timeout_before_callback_installation(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            # Admission published the stream, but send_msg has not
            # installed its callback yet. Post-send cleanup must detach
            # the late install.
            rf._on_timeout()
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg
        assert rf.send_request()
        assert rf._event.wait(1)
        with pytest.raises(OperationTimedOut):
            rf.result()
        assert connection.orphaned_request_ids == {7}
        assert connection.in_flight == 1
        late_cb, _, _ = connection._requests.pop(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='late_ks'))
        assert connection.in_flight == 0
        assert not connection.orphaned_request_ids
        assert not rf._control_connection_requests
        assert connection.keyspace == 'late_ks'
        assert session.keyspace is None
        session._set_keyspace_for_all_pools.assert_not_called()
        connection.defunct.assert_not_called()

    def test_control_connection_post_send_does_not_reorphan_released_stream(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            rf._on_timeout()
            assert connection.orphaned_request_ids == {request_id}
            # process_msg releases the orphan before popping its
            # callback. The sending thread then returns and runs
            # post-send cleanup.
            with connection.lock:
                connection.in_flight -= 1
                connection.orphaned_request_ids.remove(request_id)
            return 128

        connection.send_msg.side_effect = send_msg
        assert rf.send_request()
        assert connection.in_flight == 0
        assert not connection.orphaned_request_ids
        assert not rf._orphan_control_connection_request(connection, 7)
        late_cb, _, _ = connection._requests.pop(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='late_ks'))
        # process_msg returns the ID after its callback finishes.
        connection.request_ids.append(7)
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]
        assert not connection.orphaned_request_ids
        assert not rf._control_connection_requests
        assert connection.keyspace == 'late_ks'
        assert session.keyspace is None
        assert rf._event.wait(1)
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_control_connection_response_pop_cannot_race_orphan_replacement(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        assert rf.send_request()
        callback = connection.send_msg.call_args.kwargs['cb']
        orphan_check_finished = Event()
        callback_read = Event()
        callback_popped = Event()
        errors = []
        lock = RLock()

        class RacingLock:
            released = False

            def __enter__(self):
                lock.acquire()

            def __exit__(self, *args):
                lock.release()
                if current_thread() is reactor and not self.released:
                    self.released = True
                    # Pause after the reactor's orphan check. Timeout
                    # may now read a callback only if the reactor has
                    # not removed it.
                    orphan_check_finished.set()
                    assert callback_read.wait(1), "orphan check did not run"

        class RacingRequests(dict):
            def get(self, key, default=None):
                value = super().get(key, default)
                callback_read.set()
                assert callback_popped.wait(1), "reactor did not remove callback"
                return value

            def pop(self, key, *args):
                value = super().pop(key, *args)
                callback_popped.set()
                return value

        response = self.make_mock_response([], [])
        connection.lock = RacingLock()
        connection._requests = RacingRequests({7: (callback, lambda *args: response, None)})
        connection._continuous_paging_sessions = {}
        connection._on_orphaned_stream_released = None

        def receive():
            try:
                Connection.process_msg(connection, _Frame(
                    version=4, flags=0, stream=7, opcode=ResultMessage.opcode,
                    body_offset=9, end_pos=9), b'')
            except BaseException as exc:
                errors.append(exc)

        reactor = Thread(target=receive, daemon=True)
        reactor.start()
        try:
            assert orphan_check_finished.wait(1), "reactor did not check orphan state"
            rf._orphan_control_connection_request(connection, 7)
        finally:
            callback_read.set()
            callback_popped.set()
            reactor.join(2)
        assert not reactor.is_alive(), "reactor did not finish"
        assert not errors
        connection.defunct.assert_not_called()
        assert rf._event.wait(1), "response did not complete"
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]
        assert not connection.orphaned_request_ids
        assert not connection._requests
        assert not rf._control_connection_requests

    def test_control_connection_timeout_fences_callback_before_finalization(self):
        for keyspace in (None, 'ks'):
            with self.subTest(keyspace=keyspace):
                session = self._make_fallback_session(keyspace=keyspace)
                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection
                rf = self.make_response_future(session)
                set_final_exception = rf._set_final_exception
                rf._set_final_exception = Mock()

                def send_msg(message, request_id, cb, **kwargs):
                    rf._on_timeout()
                    assert not rf._is_final()
                    assert not connection.orphaned_request_ids
                    connection._requests[request_id] = (cb, None, None)
                    return 128

                connection.send_msg.side_effect = send_msg
                assert rf.send_request()
                assert connection.orphaned_request_ids == {7}
                assert rf._control_connection_requests[(connection, 7)] is None
                assert connection.defunct.call_count == (keyspace is not None)
                timeout_error = rf._set_final_exception.call_args.args[0]
                set_final_exception(timeout_error)
                assert rf._event.wait(1), "future was not completed"
                with pytest.raises(OperationTimedOut):
                    rf.result()

    def test_control_connection_timeout_claim_blocks_keyspace_continuations(self):
        for setup in (False, True):
            with self.subTest(setup=setup):
                session = self._make_fallback_session(keyspace='ks1')
                connection = self.make_control_connection()
                connection.keyspace = None if setup else 'ks1'
                session.cluster.control_connection._connection = connection
                query = SimpleStatement('USE ks2')
                rf = ResponseFuture(
                    session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                    query, 1)
                set_final_exception = rf._set_final_exception
                rf._set_final_exception = Mock()
                reported_keyspace = 'ks1' if setup else 'ks2'

                def set_keyspace(keyspace, callback, **kwargs):
                    session.keyspace = keyspace
                    callback({})

                session._set_keyspace_for_all_pools.side_effect = set_keyspace

                def send_msg(message, request_id, cb, **kwargs):
                    rf._on_timeout()
                    assert rf._timeout_claimed
                    assert not rf._is_final()
                    # The timeout missed the uninstalled callback. A
                    # reply then arrives before timeout finalization.
                    connection._requests[request_id] = (cb, None, None)
                    response_cb, _, _ = connection._requests.pop(request_id)
                    response_cb(Mock(spec=ResultMessage,
                                     kind=RESULT_KIND_SET_KEYSPACE,
                                     new_keyspace=reported_keyspace))
                    return 128

                connection.send_msg.side_effect = send_msg
                assert rf.send_request()
                assert connection.keyspace == reported_keyspace
                assert session.keyspace == 'ks1'
                session._set_keyspace_for_all_pools.assert_not_called()
                rf._set_final_exception.assert_called_once()
                assert not rf._event.is_set()
                assert connection.send_msg.call_count == 1
                assert connection.in_flight == 0
                assert not rf._control_connection_requests
                set_final_exception(rf._set_final_exception.call_args.args[0])
                self.assert_timed_out(rf)
                connection.defunct.assert_not_called()

    def test_control_connection_timeout_before_setup_continuation_admission(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        assert rf.send_request()
        set_final_exception = rf._set_final_exception
        rf._set_final_exception = Mock()
        send_message = rf._send_control_connection_message

        def timeout_then_send(**kwargs):
            rf._on_timeout()
            return send_message(**kwargs)

        rf._send_control_connection_message = timeout_then_send
        connection.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks'))

        assert connection.send_msg.call_count == 1
        assert connection.in_flight == 0
        rf._set_final_exception.assert_called_once()
        set_final_exception(rf._set_final_exception.call_args.args[0])
        self.assert_timed_out(rf)

    def test_control_connection_post_send_preserves_next_page_on_reused_stream(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, None, None)
            if connection.send_msg.call_count == 1:
                response = self.make_mock_response(['col'], [(1,)])
                response.paging_state = b'next-page'
                connection._requests.pop(request_id)
                cb(response)
                # Page one has completed, but its send has not returned.
                rf.start_fetching_next_page()
            return 128

        connection.send_msg.side_effect = send_msg
        assert rf.send_request()
        assert connection.send_msg.call_count == 2
        assert not connection.orphaned_request_ids
        assert connection.in_flight == 1
        cb, _, _ = connection._requests.pop(7)
        cb(self.make_mock_response(['col'], [(2,)]))
        assert rf._event.wait(1), "future was not completed"
        assert rf.result().current_rows == [(['col'], [(2,)])]
        assert connection.in_flight == 0

    def test_old_control_send_failure_preserves_the_next_page(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        connection.is_defunct = connection.is_closed = False
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, None, None)
            if connection.send_msg.call_count == 1:
                response = self.make_mock_response(['col'], [(1,)])
                response.paging_state = b'next-page'
                connection._requests.pop(request_id)
                cb(response)
                rf.start_fetching_next_page()
                raise ConnectionSendError('old wake-up failed', connection.endpoint)
            return 128

        connection.send_msg.side_effect = send_msg
        assert rf.send_request()
        assert connection.send_msg.call_count == 2
        assert not rf._is_final()
        callback, _, _ = connection._requests.pop(7)
        callback(self.make_mock_response(['col'], [(2,)]))
        assert rf._event.wait(1)
        assert rf.result().current_rows == [(['col'], [(2,)])]
        assert connection.in_flight == 0

    def test_control_connection_orphan_does_not_retain_future_or_payload(self):
        class Payload(bytearray):
            pass

        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        # A Mock would retain the original callback and message in its
        # call history, independently of the connection's replacement
        # callback.
        connection.send_msg = send_msg
        payload = Payload(b'write parameter')
        message = ExecuteMessage(b'query-id', [payload], ConsistencyLevel.ONE)
        rf = ResponseFuture(session, message, SimpleStatement('opaque query'), None)
        assert rf.send_request()
        rf._on_timeout()
        assert rf._event.is_set()
        connection.defunct.assert_not_called()
        assert connection.orphaned_request_ids == {7}
        future_ref = weakref.ref(rf)
        payload_ref = weakref.ref(payload)
        del rf, message, payload
        gc.collect()

        assert future_ref() is None
        assert payload_ref() is None
        # Physical cleanup still works after the completed future is
        # gone.
        late_cb, _, _ = connection._requests.pop(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='late_ks'))
        assert connection.keyspace == 'late_ks'
        assert connection.in_flight == 0
        assert not connection.orphaned_request_ids
        assert session.keyspace is None

    def test_control_connection_failed_encoding_after_timeout_releases_once(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            rf._on_timeout()
            assert connection.orphaned_request_ids == {request_id}
            raise ConnectionException('encoding failed', connection.endpoint)

        connection.send_msg.side_effect = send_msg
        rf.send_request()
        assert rf._event.wait(1)
        with pytest.raises(OperationTimedOut):
            rf.result()
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]
        assert not connection._requests
        assert not connection.orphaned_request_ids
        assert not rf._control_connection_requests
        rf._release_control_connection_request(connection, 7)
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]

    def test_control_connection_failed_send_after_reactor_releases_orphan(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            rf._on_timeout()
            # A response reached process_msg while the transport was
            # still returning from send_msg; the reactor now owns the
            # final release.
            with connection.lock:
                connection.in_flight -= 1
                connection.orphaned_request_ids.remove(request_id)
            raise ConnectionException('send failed', connection.endpoint)

        connection.send_msg.side_effect = send_msg
        rf.send_request()
        assert rf._event.wait(1)
        with pytest.raises(OperationTimedOut):
            rf.result()
        assert connection.in_flight == 0
        assert not connection.request_ids
        assert not rf._control_connection_requests
        late_cb, _, _ = connection._requests.pop(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='late_ks'))
        connection.request_ids.append(7)
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]
        assert not connection.orphaned_request_ids
        assert connection.keyspace == 'late_ks'
        assert session.keyspace is None

    def test_control_connection_timeout_does_not_orphan_reused_stream(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg
        rf = self.make_response_future(session)
        assert rf.send_request()

        # Complete the physical fallback request with a schema change. The
        # future remains pending while schema agreement runs, but stream 7 is
        # no longer owned by it and may be reused by control traffic.
        response_cb, _, _ = connection._requests.pop(7)
        response_cb(Mock(spec=ResultMessage,
                         kind=RESULT_KIND_SCHEMA_CHANGE,
                         schema_change_event={}))
        assert not rf._event.is_set()
        assert not rf._control_connection_requests

        unrelated_cb = Mock()
        unrelated_decoder = Mock()
        unrelated_metadata = Mock()
        unrelated_request = \
            (unrelated_cb, unrelated_decoder, unrelated_metadata)
        connection._requests[7] = unrelated_request
        connection.in_flight = 1
        recovered_pool = self.make_pool(rf._current_host)
        session._pools = {rf._current_host: recovered_pool}

        rf._on_timeout()

        assert connection._requests[7] is unrelated_request
        assert not connection.orphaned_request_ids
        recovered_pool.return_connection.assert_not_called()
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_control_connection_retry_gap_preserves_reused_stream(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        rf.query.is_idempotent = True
        assert rf.send_request()
        connection.send_msg.call_args.kwargs['cb'](ConnectionShutdown(
            'retry required', connection.endpoint))
        unrelated = (Mock(), Mock(), [])
        connection._requests[7] = unrelated
        connection.in_flight = 1
        # Stop the retry after it clears the attempt flag, before
        # admission.
        rf.send_request = Mock(side_effect=rf._on_timeout)
        rf._retry_task(False, rf._current_host, 0)
        assert rf._event.wait(1)
        with pytest.raises(OperationTimedOut):
            rf.result()
        assert connection._requests[7] is unrelated
        assert connection.in_flight == 1
        assert not connection.orphaned_request_ids

    def test_control_connection_fallback_late_setup_does_not_touch_replacement(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.is_defunct = False
        connection.is_closed = False
        connection.defunct.side_effect = lambda exc: setattr(connection, 'is_defunct', True)
        control_connection.reconnect = Mock()
        control_connection._connection = connection

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg
        rf = self.make_response_future(session)
        assert rf.send_request()
        rf._on_timeout()
        connection.defunct.assert_called_once()
        control_connection.reconnect.assert_called_once_with()
        replacement = self.make_control_connection()
        replacement.keyspace = 'newer_ks'
        control_connection._connection = replacement
        other = self._make_fallback_session(cluster=session.cluster)
        next_query = self.make_response_future(other)
        assert next_query.send_request()
        late_cb, _, _ = connection._requests.pop(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='ks1'))
        assert connection.send_msg.call_count == 1
        assert connection.keyspace == 'ks1'
        assert replacement.keyspace == 'newer_ks'
        assert replacement.send_msg.call_args.args[0] is next_query.message
        assert session.keyspace == 'ks1'
        assert rf._event.wait(1), "future was not completed"
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_control_connection_fallback_timeout_without_metadata_host_uses_connection_endpoint(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        session.cluster.get_control_connection_host.return_value = None
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg

        rf = self.make_response_future(session)
        assert rf.send_request()
        rf._on_timeout()

        with pytest.raises(OperationTimedOut) as exc_info:
            rf.result()

        assert exc_info.value.errors == {
            'control-host': 'Client request timeout. See Session.execute[_async](timeout)'
        }

    def test_first_pool_shutdown(self):
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        # first return a pool with is_shutdown=True, then is_shutdown=False
        pool_shutdown = self.make_pool()
        pool_shutdown.is_shutdown = True
        pool_ok = self.make_pool(self.host2)
        pool_ok.is_shutdown = False
        session._pools = PoolMap({
            self.host1: pool_shutdown, self.host2: pool_ok})

        rf = self.make_response_future(session)
        rf.send_request()

        expected_result = (object(), object())
        rf._set_result(None, None, None, self.make_mock_response(expected_result[0], expected_result[1]))

        result = rf.result()[0]
        assert result == expected_result

    def test_timeout_getting_connection_from_pool(self):
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]

        # the first pool will raise an exception on borrow_connection()
        exc = NoConnectionsAvailable()
        first_pool = self.make_pool(self.host1)
        first_pool.borrow_connection.side_effect = exc

        # the second pool will return a connection
        second_pool = self.make_pool(self.host2)
        connection = Mock(spec=Connection)
        second_pool.borrow_connection.return_value = (connection, 1)

        session._pools = PoolMap({
            self.host1: first_pool, self.host2: second_pool})

        rf = self.make_response_future(session)
        rf.send_request()

        expected_result = (object(), object())
        rf._set_result(None, None, None, self.make_mock_response(expected_result[0], expected_result[1]))
        assert rf.result()[0] == expected_result

        # make sure the exception is recorded correctly
        assert rf._errors == {self.host1: exc}

    def test_callback(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf.send_request()

        callback = Mock()
        expected_result = (object(), object())
        arg = "positional"
        kwargs = {'one': 1, 'two': 2}
        rf.add_callback(callback, arg, **kwargs)

        rf._set_result(None, None, None, self.make_mock_response(expected_result[0], expected_result[1]))

        result = rf.result()[0]
        assert result == expected_result

        callback.assert_called_once_with([expected_result], arg, **kwargs)

        # this should get called immediately now that the result is set
        rf.add_callback(assertEqual, [expected_result])

    def test_errback(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        rf = ResponseFuture(session, message, query, 1)
        rf._query_retries = 1
        rf.send_request()

        rf.add_errback(assertIsInstance, Exception)

        result = Mock(spec=UnavailableErrorMessage, info={"required_replicas":2, "alive_replicas": 1, "consistency": 1})
        result.to_exception.return_value = Exception()

        rf._set_result(None, None, None, result)
        with pytest.raises(Exception):
            rf.result()

        # this should get called immediately now that the error is set
        rf.add_errback(assertIsInstance, Exception)

    def test_multiple_callbacks(self):
        session = self.make_session()
        rf = self.make_response_future(session)
        rf.send_request()

        callback = Mock()
        expected_result = (object(), object())
        arg = "positional"
        kwargs = {'one': 1, 'two': 2}
        rf.add_callback(callback, arg, **kwargs)

        callback2 = Mock()
        arg2 = "another"
        kwargs2 = {'three': 3, 'four': 4}
        rf.add_callback(callback2, arg2, **kwargs2)

        rf._set_result(None, None, None, self.make_mock_response(expected_result[0], expected_result[1]))

        result = rf.result()[0]
        assert result == expected_result

        callback.assert_called_once_with([expected_result], arg, **kwargs)
        callback2.assert_called_once_with([expected_result], arg2, **kwargs2)

    def test_multiple_errbacks(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        retry_policy = Mock()
        retry_policy.on_unavailable.return_value = (RetryPolicy.RETHROW, None)
        rf = ResponseFuture(session, message, query, 1, retry_policy=retry_policy)
        rf.send_request()

        callback = Mock()
        arg = "positional"
        kwargs = {'one': 1, 'two': 2}
        rf.add_errback(callback, arg, **kwargs)

        callback2 = Mock()
        arg2 = "another"
        kwargs2 = {'three': 3, 'four': 4}
        rf.add_errback(callback2, arg2, **kwargs2)

        expected_exception = Unavailable("message", 1, 2, 3)
        result = Mock(spec=UnavailableErrorMessage, info={"required_replicas":2, "alive_replicas": 1, "consistency": 1})
        result.to_exception.return_value = expected_exception
        rf._set_result(None, None, None, result)
        rf._event.set()
        with pytest.raises(Exception):
            rf.result()

        callback.assert_called_once_with(expected_exception, arg, **kwargs)
        callback2.assert_called_once_with(expected_exception, arg2, **kwargs2)

    def test_add_callbacks(self):
        session = self.make_session()
        query = SimpleStatement("INSERT INFO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)

        # test errback
        rf = ResponseFuture(session, message, query, 1)
        rf._query_retries = 1
        rf.send_request()

        rf.add_callbacks(
            callback=assertEqual, callback_args=([{'col': 'val'}],),
            errback=assertIsInstance, errback_args=(Exception,))

        result = Mock(spec=UnavailableErrorMessage,
                      info={"required_replicas":2, "alive_replicas": 1, "consistency": 1})
        result.to_exception.return_value = Exception()
        rf._set_result(None, None, None, result)
        with pytest.raises(Exception):
            rf.result()

        # test callback
        rf = ResponseFuture(session, message, query, 1)
        rf.send_request()

        callback = Mock()
        expected_result = (object(), object())
        arg = "positional"
        kwargs = {'one': 1, 'two': 2}
        rf.add_callbacks(
            callback=callback, callback_args=(arg,), callback_kwargs=kwargs,
            errback=assertIsInstance, errback_args=(Exception,))

        rf._set_result(None, None, None, self.make_mock_response(expected_result[0], expected_result[1]))
        assert rf.result()[0] == expected_result

        callback.assert_called_once_with([expected_result], arg, **kwargs)

    def test_prepared_query_not_found(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.send_request()

        session.cluster.protocol_version = ProtocolVersion.V4
        session.cluster._prepared_statements = MagicMock(dict)
        prepared_statement = session.cluster._prepared_statements.__getitem__.return_value
        prepared_statement.query_string = "SELECT * FROM foobar"
        prepared_statement.keyspace = "FooKeyspace"
        rf._connection.keyspace = "FooKeyspace"

        result = Mock(spec=PreparedQueryNotFound, info='a' * 16)
        rf._set_result(None, None, None, result)

        assert session.submit.call_args
        args, kwargs = session.submit.call_args
        assert rf._reprepare == args[-5]
        assert isinstance(args[-4], PrepareMessage)
        assert args[-4].query == "SELECT * FROM foobar"

    def test_prepared_query_not_found_bad_keyspace(self):
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.send_request()

        session.cluster.protocol_version = ProtocolVersion.V4
        session.cluster._prepared_statements = MagicMock(dict)
        prepared_statement = session.cluster._prepared_statements.__getitem__.return_value
        prepared_statement.query_string = "SELECT * FROM foobar"
        prepared_statement.keyspace = "FooKeyspace"
        rf._connection.keyspace = "BarKeyspace"

        result = Mock(spec=PreparedQueryNotFound, info='a' * 16)
        rf._set_result(None, None, None, result)
        with pytest.raises(ValueError):
            rf.result()

    def test_repeat_orig_query_after_succesful_reprepare(self):
        query_id = b'abc123'  # Just a random binary string so we don't hit id mismatch exception
        session = self.make_session()
        rf = self.make_response_future(session)

        response = Mock(spec=ResultMessage,
                        kind=RESULT_KIND_PREPARED,
                        result_metadata_id=b'foo')
        response.results = (None, None, None, None, None)
        response.query_id = query_id

        rf._query = Mock(return_value=True)
        rf._execute_after_prepare('host', None, None, response)
        rf._query.assert_called_once_with('host')

        rf.prepared_statement = PreparedStatement(
            column_metadata=[], query_id=query_id, routing_key_indexes=None,
            query="SELECT * FROM foo", keyspace='ks', protocol_version=4,
            result_metadata=[], result_metadata_id=None)
        rf._query = Mock(return_value=True)
        rf._execute_after_prepare('host', None, None, response)
        rf._query.assert_called_once_with('host')
        assert rf.prepared_statement.result_metadata_id == b'foo'

    def test_unprepared_refreshes_bind_names_without_rebinding(self):
        for batch in (False, True):
            for old_name, new_name in (('IN(ck)', 'in(ck)'),
                                       ('in(ck)', 'IN(ck)')):
                with self.subTest(batch=batch, old_name=old_name):
                    self.check_unprepared_bind_metadata(batch, False, old_name, new_name)

    def test_unprepared_replaces_named_bind_metadata_without_rebinding(self):
        for batch in (False, True):
            with self.subTest(batch=batch):
                self.check_unprepared_bind_metadata(batch, True, None, None)

    def test_unprepared_refreshes_only_the_reachable_statement(self):
        for batch in (False, True):
            with self.subTest(batch=batch):
                self.check_unprepared_bind_metadata(batch, False, 'IN(ck)', 'in(ck)',
                                                    separate_cached=True)

    def test_unprepared_mismatch_rejects_before_metadata_update_or_replay(self):
        for batch in (False, True):
            with self.subTest(batch=batch):
                self.check_unprepared_bind_metadata(batch, False, 'IN(ck)', 'in(ck)',
                                                    mismatched=True)

    def check_unprepared_bind_metadata(self, batch, named, old_name, new_name,
                                       mismatched=False, separate_cached=False):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        session.cluster.protocol_version = ProtocolVersion.V4
        session.keyspace = 'ks'
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = [self.host1]
        session._pools = {}
        session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)

        query_id = b'bind-markers'
        list_type = ListType.apply_parameters([Int32Type])
        names = ('partition', 'ids') if named else ('pk', old_name)
        metadata = [ColumnMetadata('ks', 'tbl', names[0], Int32Type),
                    ColumnMetadata('ks', 'tbl', names[1], list_type)]
        marker_query = ('UPDATE ks.tbl SET v = 0 WHERE pk = :partition AND ck IN :ids'
                        if named else 'UPDATE ks.tbl SET v = 0 WHERE pk = ? AND ck IN ?')
        prepared = PreparedStatement(
            metadata, query_id, [0], marker_query, 'ks', 4, [], None)
        bound = prepared.bind({'ids': [2, 3], 'partition': 1} if named else (1, [2, 3]))
        serialized = list(bound.values)
        routing_key = bound.routing_key
        if batch:
            query = BatchStatement().add(bound)
            message = BatchMessage(query.batch_type, query._statements_and_parameters,
                                   ConsistencyLevel.ONE)
        else:
            query = bound
            message = ExecuteMessage(query_id, bound.values, ConsistencyLevel.ONE)
        other = PreparedStatement(metadata, b'other-query', [0], marker_query,
                                  'ks', 4, [], None)
        cached = (PreparedStatement(metadata, query_id, [0], marker_query,
                                    'ks', 4, [], None) if separate_cached else prepared)
        session.cluster._prepared_statements = {query_id: cached, other.query_id: other}
        original_body = BytesIO()
        message.send_body(original_body, 4)

        connection = self.make_control_connection()
        connection.keyspace = 'ks'
        connection.get_request_id.side_effect = [7, 8, 9]
        session.cluster.control_connection._connection = connection
        host = self.make_host(connection.endpoint)
        session.cluster.get_control_connection_host.return_value = host
        future = ResponseFuture(session, message, query, 1,
                                prepared_statement=None if batch else prepared)
        assert future.send_request()
        connection.send_msg.call_args_list[0][1]['cb'](
            PreparedQueryNotFound(code=0x2500, message='evicted', info=query_id))
        assert connection.send_msg.call_count == 2
        assert isinstance(connection.send_msg.call_args_list[1][0][0], PrepareMessage)

        response = ResultMessage(RESULT_KIND_PREPARED)
        response.query_id = other.query_id if mismatched else query_id
        response.bind_metadata = [metadata[0], ColumnMetadata(
            'ks', 'tbl', 'ids' if named else new_name, list_type)]
        response.pk_indexes = [1]
        response.column_metadata = []
        response.result_metadata_id = None
        connection.send_msg.call_args_list[1][1]['cb'](response)

        if mismatched:
            assert connection.send_msg.call_count == 2
            assert future._event.is_set()
            with pytest.raises(DriverException, match='ID mismatch'):
                future.result()
            assert prepared.column_metadata is metadata
            assert other.column_metadata is metadata
            assert bound.values == serialized
            assert bound.routing_key == routing_key
            failed_body = BytesIO()
            message.send_body(failed_body, 4)
            assert failed_body.getvalue() == original_body.getvalue()
            return

        assert connection.send_msg.call_count == 3
        assert connection.send_msg.call_args_list[2][0][0] is message
        refreshed = cached if batch else prepared
        # Named metadata is equal by value; identity proves it was replaced too.
        assert refreshed.column_metadata is response.bind_metadata
        assert refreshed.routing_key_indexes == [0]
        if separate_cached:
            unchanged = prepared if batch else cached
            assert unchanged.column_metadata is metadata
        assert bound.values == serialized
        assert bound.routing_key == routing_key
        retried_body = BytesIO()
        message.send_body(retried_body, 4)
        assert retried_body.getvalue() == original_body.getvalue()
        rebound = refreshed.bind({'ids': [4], 'partition': 1} if named else (1, [4]))
        assert list_type.deserialize(rebound.values[1], 4) == [4]
        assert rebound.routing_key == routing_key
        connection.send_msg.call_args_list[2][1]['cb'](
            self.make_mock_response([], []))
        assert future._event.is_set()
        future.result()

    def test_reprepare_id_mismatch_does_not_update_or_retry(self):
        future = self.make_response_future(self.make_session())
        prepared = self._make_prepared_statement([], None, query_id=b'old-id')
        prepared.column_metadata = [ColumnMetadata('ks', 'tbl', 'IN(ck)', Int32Type)]
        original_metadata = prepared.column_metadata
        future.prepared_statement = prepared
        future._query = Mock()
        response = ResultMessage(RESULT_KIND_PREPARED)
        response.query_id = b'new-id'
        response.bind_metadata = [ColumnMetadata('ks', 'tbl', 'in(ck)', Int32Type)]
        future._execute_after_prepare('host', None, None, response)
        assert prepared.column_metadata is original_metadata
        assert 'ID mismatch' in str(future._final_exception)
        future._query.assert_not_called()

    def test_execute_after_prepare_updates_result_metadata_id(self):
        """
        After a PreparedQueryNotFound triggers a reprepare, _execute_after_prepare
        must update both prepared_statement.result_metadata and
        prepared_statement.result_metadata_id when the PREPARE response carries a
        new metadata id.  Deleting those update lines must break this test.
        """
        query_id = b'reprepare_qid'
        session = self.make_session()
        rf = self.make_response_future(session)

        new_meta = [('ks', 'tb', 'new_col', Mock())]
        response = Mock(spec=ResultMessage,
                        kind=RESULT_KIND_PREPARED,
                        result_metadata_id=b'new_hash',
                        column_metadata=new_meta)
        response.query_id = query_id

        rf.prepared_statement = self._make_prepared_statement(
            [('ks', 'tb', 'old_col', Mock())], b'old_hash', query_id=query_id)
        # Pretend the anomaly warning already fired for this statement.
        rf.prepared_statement._warned_missing_column_metadata = True

        rf._query = Mock(return_value=True)
        rf._execute_after_prepare('host', None, None, response)

        # Both metadata fields must be refreshed from the reprepare response.
        assert rf.prepared_statement.result_metadata is new_meta
        assert rf.prepared_statement.result_metadata_id == b'new_hash'
        assert rf.prepared_statement.result_metadata_and_id == (new_meta, b'new_hash')
        # Recovering the metadata re-arms the anomaly warning, on this path too.
        assert rf.prepared_statement._warned_missing_column_metadata is False
        rf._query.assert_called_once_with('host')

    def test_execute_after_prepare_no_metadata_id_in_response_clears_id(self):
        """
        When the PREPARE response does not carry a result_metadata_id (e.g. the
        extension is not active on the reprepare connection), _execute_after_prepare
        must clear the cached result_metadata_id rather than keep the previous one:
        carrying it forward could pair a stale id with the freshly reprepared column
        metadata (e.g. if the schema changed and reverted between the two PREPAREs,
        the old id could become valid again for the current schema while paired
        locally with an intermediate schema's metadata, with no server-side mismatch
        to catch it). Clearing it instead lets the next id-aware execute re-acquire a
        correctly paired id via the same b'' sentinel / METADATA_CHANGED self-healing
        path a never-prepared statement uses.
        """
        query_id = b'reprepare_qid2'
        session = self.make_session()
        rf = self.make_response_future(session)

        new_meta = [('ks', 'tb', 'col', Mock())]
        response = Mock(spec=ResultMessage,
                        kind=RESULT_KIND_PREPARED,
                        result_metadata_id=None,
                        column_metadata=new_meta)
        response.query_id = query_id

        rf.prepared_statement = self._make_prepared_statement(
            [('ks', 'tb', 'old_col', Mock())], b'old_hash', query_id=query_id)

        rf._query = Mock(return_value=True)
        rf._execute_after_prepare('host', None, None, response)

        # result_metadata is refreshed (always); result_metadata_id is cleared, not
        # carried forward from the old pair.
        assert rf.prepared_statement.result_metadata is new_meta
        assert rf.prepared_statement.result_metadata_id is None

    def test_timeout_does_not_release_stream_id(self):
        """
        Make sure that stream ID is not reused immediately after client-side
        timeout. Otherwise, a new request could reuse the stream ID and would
        risk getting a response for the old, timed out query.
        """
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1, self.host2]
        pool = self.make_pool()
        session._pools[self.host1] = pool
        connection = Mock(spec=Connection, lock=RLock(), _requests={}, request_ids=deque(),
                orphaned_request_ids=set(), orphaned_threshold=256, in_flight=3,
                is_control_connection=False)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.send_request()

        connection._requests[1] = (connection._handle_options_response, ProtocolHandler.decode_message, [])

        rf._on_timeout()
        pool.return_connection.assert_called_once_with(connection, stream_was_orphaned=True)
        with pytest.raises(OperationTimedOut, match="Client request timeout") as exc_info:
            rf.result()
        assert exc_info.value.timeout == 1
        assert exc_info.value.in_flight == 3

        assert len(connection.request_ids) == 0, \
            "Request IDs should be empty but it's not: {}".format(connection.request_ids)

    def test_single_host_query_plan_exhausted_after_one_retry(self):
        """
        Test that when a specific host is provided, the query plan is properly
        exhausted after one attempt and doesn't cause infinite retries.
        
        This test reproduces the issue where providing a single host in the query plan
        (via the host parameter) would cause infinite retries on server errors because
        the query_plan was a list instead of an iterator.
        """
        session = self.make_basic_session()
        pool = self.make_pool()
        session._pools[self.host1] = pool
        
        # Create a specific host
        specific_host = self.host1
        
        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)
        
        query = SimpleStatement("INSERT INTO foo (a, b) VALUES (1, 2)", is_idempotent=True)
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)
        
        # Create ResponseFuture with a specific host (this is the key to reproducing the bug)
        rf = ResponseFuture(session, message, query, 1, host=specific_host)
        rf.send_request()
        
        # Verify initial request was sent
        rf.session._pools.get.assert_any_call(specific_host)
        pool.borrow_connection.assert_called_once_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        connection.send_msg.assert_called_once_with(rf.message, 1, cb=ANY, encoder=ProtocolHandler.encode_message, decoder=ProtocolHandler.decode_message, result_metadata=[])
        
        # Simulate a ServerError response (which triggers RETRY_NEXT_HOST by default)
        result = Mock(spec=ServerError, info={})
        result.to_exception.return_value = result
        rf._set_result(specific_host, None, None, result)
        
        # The retry should be scheduled
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._retry_task, False, specific_host, 0)
        assert 1 == rf._query_retries
        
        # Reset mocks to track next calls
        pool.borrow_connection.reset_mock()
        connection.send_msg.reset_mock()
        
        # Now simulate the retry task executing
        # The bug would cause this to succeed and retry again infinitely
        # The fix ensures the iterator is exhausted after the first try
        rf._retry_task(False, specific_host)
        
        # After the retry, send_request should be called but the query_plan iterator
        # should be exhausted, so no new request should be sent
        # Instead, it should set a NoHostAvailable exception
        assert rf._final_exception is not None
        assert isinstance(rf._final_exception, NoHostAvailable)

    # -------------------------------------------------------------------------
    # Helpers for SCYLLA_USE_METADATA_ID tests
    # -------------------------------------------------------------------------

    def _make_rows_response(self, result_metadata_id=None, column_metadata=None):
        """
        Return a real ResultMessage(kind=RESULT_KIND_ROWS) with all attributes
        that _set_result accesses pre-set, so it passes isinstance checks and
        doesn't trigger unexpected code paths.
        """
        response = ResultMessage(kind=RESULT_KIND_ROWS)
        response.paging_state = None
        response.column_names = ['col']
        response.parsed_rows = []
        response.column_types = []
        response.column_metadata = column_metadata
        response.result_metadata_id = result_metadata_id
        response.trace_id = None
        response.warnings = None
        response.custom_payload = None
        return response

    def _make_prepared_statement(self, result_metadata, result_metadata_id, query_id=b'qid'):
        return PreparedStatement(
            column_metadata=[], query_id=query_id, routing_key_indexes=None,
            query="SELECT * FROM foo", keyspace='ks', protocol_version=4,
            result_metadata=result_metadata, result_metadata_id=result_metadata_id)

    def _make_execute_response_future(self, session, connection, prepared_statement):
        """
        Return a ResponseFuture whose message is an ExecuteMessage and which
        has a prepared_statement set, as _create_response_future would build it.
        """
        execute_msg = ExecuteMessage(b'qid', [], ConsistencyLevel.ONE)
        query = SimpleStatement("SELECT * FROM foo")
        rf = ResponseFuture(
            session, execute_msg, query, timeout=1,
            prepared_statement=prepared_statement,
            # mirror _create_response_future: snapshot the metadata paired with the id
            bound_result_metadata=prepared_statement.result_metadata,
        )
        pool = session._pools[self.host1]
        pool.borrow_connection.return_value = (connection, 1)
        return rf

    def _create_execute_future(self, prepared_statement, continuous_paging_options=None):
        """
        Drive the real Session._create_response_future (with a mock session) for
        a statement bound to `prepared_statement`, returning the ResponseFuture.
        This exercises the ExecuteMessage construction path where skip_meta and
        result_metadata_id are decided from the statement's metadata pair.
        """
        session = self.make_session()
        profile = session._maybe_get_execution_profile.return_value
        profile.consistency_level = ConsistencyLevel.ONE
        profile.serial_consistency_level = None
        profile.continuous_paging_options = continuous_paging_options
        profile.speculative_execution_policy = None
        profile.load_balancing_policy.make_query_plan.return_value = (
            [self.host1])
        session.default_fetch_size = 5000
        session.use_client_timestamp = False
        bound = BoundStatement(prepared_statement).bind(())
        return Session._create_response_future(
            session, bound, parameters=None, trace=False, custom_payload=None, timeout=1)

    # -------------------------------------------------------------------------
    # _set_result: METADATA_CHANGED update path
    # -------------------------------------------------------------------------

    def test_set_result_updates_metadata_when_metadata_changed(self):
        """
        When the EXECUTE response carries a new result_metadata_id (server
        detected a schema change), _set_result must update both
        prepared_statement.result_metadata and prepared_statement.result_metadata_id.
        """
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = False
        pool.borrow_connection.return_value = (connection, 1)

        old_meta = [('ks', 'tb', 'old_col', Mock())]
        new_meta = [('ks', 'tb', 'new_col', Mock())]
        ps = self._make_prepared_statement(old_meta, b'old_id')

        rf = self.make_response_future(session)
        rf.prepared_statement = ps
        rf.send_request()

        response = self._make_rows_response(
            result_metadata_id=b'new_id',
            column_metadata=new_meta,
        )
        rf._set_result(None, None, None, response)

        assert ps.result_metadata is new_meta
        assert ps.result_metadata_id == b'new_id'
        # the pair is replaced as one unit — a snapshot can never be torn
        assert ps.result_metadata_and_id == (new_meta, b'new_id')

    def test_set_result_does_not_update_metadata_when_metadata_id_absent(self):
        """
        When the EXECUTE response has no result_metadata_id (normal skip-meta
        path — server metadata unchanged), _set_result must leave the
        prepared_statement's cached metadata untouched.
        """
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = False
        pool.borrow_connection.return_value = (connection, 1)

        old_meta = [('ks', 'tb', 'col', Mock())]
        ps = self._make_prepared_statement(old_meta, b'old_id')

        rf = self.make_response_future(session)
        rf.prepared_statement = ps
        rf.send_request()

        # result_metadata_id is None → server sent full metadata, no hash update
        response = self._make_rows_response(
            result_metadata_id=None,
            column_metadata=old_meta,
        )
        rf._set_result(None, None, None, response)

        assert ps.result_metadata is old_meta
        assert ps.result_metadata_id == b'old_id'

    def test_set_result_warns_when_metadata_id_but_no_column_metadata(self):
        """
        If the server sends a new result_metadata_id but no column metadata
        (protocol violation), _set_result must emit a WARNING and cache
        NEITHER value: adopting the new id while keeping the old metadata would
        make the server skip sending metadata on subsequent executes (the ids
        match) while the driver decodes with stale metadata — with no recovery.
        Keeping the old pair means the next EXECUTE sends the old id, the server
        detects the mismatch, and the driver recovers with full metadata.
        """
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = False
        pool.borrow_connection.return_value = (connection, 1)

        old_meta = [('ks', 'tb', 'col', Mock())]
        ps = self._make_prepared_statement(old_meta, b'old_id')

        rf = self.make_response_future(session)
        rf.prepared_statement = ps
        rf.send_request()

        # column_metadata is falsy (empty list) but result_metadata_id is set
        response = self._make_rows_response(
            result_metadata_id=b'new_id',
            column_metadata=[],
        )

        with self.assertLogs('cassandra.cluster', level='WARNING') as log_ctx:
            rf._set_result(None, None, None, response)

        assert any('result_metadata_id' in msg for msg in log_ctx.output)
        # nothing is cached from the anomalous response
        assert ps.result_metadata_and_id == (old_meta, b'old_id')

    def test_set_result_warns_when_metadata_id_but_column_metadata_is_none(self):
        """
        Like the empty-list variant above, but column_metadata=None (attribute
        absent rather than explicitly empty).  Both None and [] are falsy, so
        the warning branch is taken and the cached pair is left unchanged.
        """
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = False
        pool.borrow_connection.return_value = (connection, 1)

        old_meta = [('ks', 'tb', 'col', Mock())]
        ps = self._make_prepared_statement(old_meta, b'old_id')

        rf = self.make_response_future(session)
        rf.prepared_statement = ps
        rf.send_request()

        response = self._make_rows_response(
            result_metadata_id=b'new_id',
            column_metadata=None,
        )

        with self.assertLogs('cassandra.cluster', level='WARNING') as log_ctx:
            rf._set_result(None, None, None, response)

        assert any('result_metadata_id' in msg for msg in log_ctx.output)
        assert ps.result_metadata_and_id == (old_meta, b'old_id')

    def test_set_result_no_metadata_statement_adopts_metadata_changed(self):
        """
        A statement whose PREPARE returned NO_METADATA for the result columns
        (result_metadata None while the id is live) is not special-cased. A
        METADATA_CHANGED response updates its cached pair like any other
        statement's: the id describes the metadata the server sent alongside it,
        and a server that later produces different result metadata must report the
        id mismatch — the same contract every other statement already relies on to
        avoid decoding rows against stale columns.
        """
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = True
        pool.borrow_connection.return_value = (connection, 1)

        ps = self._make_prepared_statement(None, b'old_id')

        rf = self.make_response_future(session)
        rf.prepared_statement = ps
        rf.send_request()

        new_meta = [('ks', 'tb', '[applied]', Mock())]
        response = self._make_rows_response(
            result_metadata_id=b'new_id',
            column_metadata=new_meta,
        )

        # Ordinary METADATA_CHANGED handling, so no anomaly warning either.
        with patch('cassandra.cluster.log.warning') as warning:
            rf._set_result(None, None, None, response)
        warning.assert_not_called()

        assert ps.result_metadata_and_id == (new_meta, b'new_id')

    def test_set_result_anomalous_metadata_id_warns_once_and_rearms(self):
        """
        The anomalous-response warning (new id, no column metadata) is logged
        once per prepared statement, not once per execute: a persistently
        misbehaving server must not spam the log. A successful METADATA_CHANGED
        in between re-arms the warning so a later recurrence is logged again.
        """
        session = self.make_session()
        pool = session._pools[self.host1]
        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = False
        pool.borrow_connection.return_value = (connection, 1)

        old_meta = [('ks', 'tb', 'col', Mock())]
        ps = self._make_prepared_statement(old_meta, b'old_id')

        def new_rf():
            # _set_result completes the future, and later responses are ignored.
            rf = self.make_response_future(session)
            rf.prepared_statement = ps
            rf.send_request()
            return rf

        anomalous = self._make_rows_response(result_metadata_id=b'new_id', column_metadata=[])

        # First anomalous response: warns once.
        with self.assertLogs('cassandra.cluster', level='WARNING') as first:
            new_rf()._set_result(None, None, None, anomalous)
        assert sum('result_metadata_id' in msg for msg in first.output) == 1

        # Second identical anomalous response: no new warning (deduped).
        with patch('cassandra.cluster.log.warning') as warning:
            new_rf()._set_result(None, None, None, anomalous)
        warning.assert_not_called()
        assert ps.result_metadata_and_id == (old_meta, b'old_id')

        # A genuine METADATA_CHANGED recovers the metadata and re-arms the warning.
        new_meta = [('ks', 'tb', 'new_col', Mock())]
        new_rf()._set_result(None, None, None,
                       self._make_rows_response(result_metadata_id=b'new_id', column_metadata=new_meta))
        assert ps.result_metadata_and_id == (new_meta, b'new_id')

        # After recovery, the anomaly warns again.
        with self.assertLogs('cassandra.cluster', level='WARNING') as after:
            new_rf()._set_result(None, None, None, anomalous)
        assert sum('result_metadata_id' in msg for msg in after.output) == 1

    def test_create_execute_message_with_metadata_and_id(self):
        """
        When the prepared statement carries both a result_metadata_id and usable
        cached result_metadata, _create_response_future must build the
        ExecuteMessage with skip_meta=True and the metadata id attached. Whether
        either actually reaches the wire is decided per connection at
        serialization time (ExecuteMessage.send_body).
        """
        ps = self._make_prepared_statement([('ks', 'tbl', 'col', Mock())], b'meta_hash')

        rf = self._create_execute_future(ps)

        assert rf.message.skip_meta is True
        assert rf.message.result_metadata_id == b'meta_hash'

    def test_create_execute_message_without_metadata_id(self):
        """
        A statement prepared before the extension was active (result_metadata_id
        is None) must never request skip_meta — the driver has no hash the server
        could validate the cached metadata against.
        """
        ps = self._make_prepared_statement([('ks', 'tbl', 'col', Mock())], None)

        rf = self._create_execute_future(ps)

        assert rf.message.skip_meta is False
        assert rf.message.result_metadata_id is None

    def test_create_execute_message_result_metadata_none(self):
        """
        A statement can carry a result_metadata_id while its PREPARE response set
        NO_METADATA for the result columns, leaving result_metadata as None —
        Cassandra does this for conditional statements (Scylla instead describes
        them up front, see the conditional-statement integration test). skip_meta
        must stay off: the server would omit column definitions while the driver
        has nothing cached to decode with. The id still rides on the message so
        id-aware connections always send it.
        """
        ps = self._make_prepared_statement(None, b'lwt_hash')

        rf = self._create_execute_future(ps)

        assert rf.message.skip_meta is False
        assert rf.message.result_metadata_id == b'lwt_hash'

    def test_create_execute_message_result_metadata_empty(self):
        """
        Statements returning zero result columns (plain INSERT/UPDATE/DELETE)
        have result_metadata == []. Like the None case, skip_meta stays off —
        there is no metadata worth skipping.
        """
        ps = self._make_prepared_statement([], b'meta_hash')

        rf = self._create_execute_future(ps)

        assert rf.message.skip_meta is False
        assert rf.message.result_metadata_id == b'meta_hash'

    def test_create_execute_message_continuous_paging_disables_skip_meta(self):
        """
        Continuous paging sessions must never get skip_meta=True, even with a
        statement that otherwise qualifies (valid cached metadata + id):
        Connection.process_msg hardcodes result_metadata=None for every page
        after the first (it isn't threaded through the paging session), so a
        skip_meta response would leave nothing to decode page 2+ against.
        """
        ps = self._make_prepared_statement([('ks', 'tbl', 'col', Mock())], b'meta_hash')

        rf = self._create_execute_future(ps, continuous_paging_options=Mock())

        assert rf.message.skip_meta is False
        assert rf.message.result_metadata_id == b'meta_hash'

    # -------------------------------------------------------------------------
    # BatchMessage construction: TABLETS_ROUTING_V2 routing hint
    # -------------------------------------------------------------------------

    @staticmethod
    def _make_keyed_prepared_statement():
        return PreparedStatement.from_message(
            query_id=b'qid',
            column_metadata=[ColumnMetadata('ks', 'tbl', 'pk', Int32Type)],
            pk_indexes=[0],
            cluster_metadata=None,
            query="INSERT INTO ks.tbl (pk) VALUES (?)",
            prepared_keyspace='ks',
            protocol_version=4,
            result_metadata=[],
            result_metadata_id=None,
            is_lwt=False,
        )

    def _create_batch_future(self, batch, tablet=None,
                             has_token_map=True, can_support_partitioner=True):
        """
        Drive the real Session._create_response_future (with a mock session) for
        `batch`, with `tablet` as the only cached tablet, returning the
        ResponseFuture. The token of a routing key is ('token', routing_key),
        unless there's no token map or the partitioner can't hash keys.
        """
        session = self.make_session()
        profile = session._maybe_get_execution_profile.return_value
        profile.consistency_level = ConsistencyLevel.ONE
        profile.serial_consistency_level = None
        profile.continuous_paging_options = None
        profile.speculative_execution_policy = None
        profile.load_balancing_policy.make_query_plan.return_value = ['ip1']
        session.default_fetch_size = 5000
        session.use_client_timestamp = False
        session._protocol_version = 4
        session._compute_tablet_version_block = \
            lambda *args: Session._compute_tablet_version_block(session, *args)
        session.cluster.metadata = Mock()
        session.cluster.metadata.token_map.token_class.from_key.side_effect = lambda key: ('token', key)
        session.cluster.metadata.can_support_partitioner.return_value = can_support_partitioner
        if not has_token_map:
            session.cluster.metadata.token_map = None
        session.cluster.metadata._tablets.get_tablet_for_key.return_value = tablet
        return Session._create_response_future(
            session, batch, parameters=None, trace=False, custom_payload=None, timeout=1)

    def test_create_batch_message_names_the_routing_statement(self):
        """
        A batch routed by a bound statement names it in the routing hint, with a
        block of the cached tablet_version of the tablet it is routed to.
        """
        tablet_version = 0x0123456789ABCDEF
        batch = BatchStatement()
        batch.add("INSERT INTO ks.tbl (pk) VALUES (0)")
        batch.add(self._make_keyed_prepared_statement(), (1,))

        rf = self._create_batch_future(batch, Tablet(tablet_version=tablet_version))

        session = rf.session
        session.cluster.metadata._tablets.get_tablet_for_key.assert_called_once_with('ks', 'tbl', rf._routing_token)
        assert rf.message.routing_statement_index == 1
        block = rf.message.tablet_version_block
        assert (tablet_version >> (block >> 4) * 4) & 0xF == block & 0xF

    def test_create_batch_message_hashes_the_routing_key_once(self):
        """
        A batch routed by the routing key of its routing statement gets the
        token of that key computed once, both for routing and for the block.
        """
        tablet_version = 0x0123456789ABCDEF
        batch = BatchStatement()
        batch.add(self._make_keyed_prepared_statement(), (1,))

        rf = self._create_batch_future(batch, Tablet(tablet_version=tablet_version))

        rf.session.cluster.metadata.token_map.token_class.from_key.assert_called_once_with(
            Int32Type.serialize(1, 4))
        rf.session.cluster.metadata._tablets.get_tablet_for_key.assert_called_once_with(
            'ks', 'tbl', ('token', Int32Type.serialize(1, 4)))
        assert rf.message.routing_statement_index == 0
        block = rf.message.tablet_version_block
        assert (tablet_version >> (block >> 4) * 4) & 0xF == block & 0xF

    def test_create_batch_message_with_random_block_without_token(self):
        """
        Without a token map, or when the partitioner can't hash keys, there's no
        token, so there's no tablet to choose the block for. The server computes
        the token itself, so the routing statement is still named, and the block
        is random, so that the server most likely returns routing information.
        """
        for without_token in ({'has_token_map': False}, {'can_support_partitioner': False}):
            with self.subTest(**without_token):
                batch = BatchStatement()
                batch.add(self._make_keyed_prepared_statement(), (1,))

                with patch('cassandra.cluster.random_tablet_version_block', return_value=0x5A):
                    rf = self._create_batch_future(batch, Tablet(tablet_version=0x0123456789ABCDEF),
                                                   **without_token)

                metadata = rf.session.cluster.metadata
                # Without a token map, nothing could compute a token.
                if metadata.token_map is not None:
                    metadata.token_map.token_class.from_key.assert_not_called()
                metadata._tablets.get_tablet_for_key.assert_not_called()
                assert rf._routing_token is None
                assert rf.message.routing_statement_index == 0
                assert rf.message.tablet_version_block == 0x5A

    def test_create_batch_message_with_random_block_on_cache_miss(self):
        """Without a cached tablet_version, the block is random, so that the
        server most likely returns routing information."""
        batch = BatchStatement()
        batch.add(self._make_keyed_prepared_statement(), (1,))

        with patch('cassandra.cluster.random_tablet_version_block', return_value=0x5A):
            rf = self._create_batch_future(batch, None)

        assert rf.message.routing_statement_index == 0
        assert rf.message.tablet_version_block == 0x5A

    def test_create_batch_message_without_routing_statement(self):
        """
        A batch routed by no statement the server can compute the token from
        names no routing statement, and its block is 0: the server ignores it.
        """
        batch = BatchStatement()
        batch.add(SimpleStatement("INSERT INTO ks.tbl (pk) VALUES (1)", keyspace='ks',
                                  routing_key=Int32Type.serialize(1, 4)))

        rf = self._create_batch_future(batch, Tablet(tablet_version=0x0123456789ABCDEF))

        assert rf.message.routing_statement_index == _NO_ROUTING_STATEMENT
        assert rf.message.tablet_version_block == 0
        rf.session.cluster.metadata._tablets.get_tablet_for_key.assert_not_called()

    def test_create_batch_message_without_routing_statement_after_routing_attribute_change(self):
        """
        Once the user changes the keyspace or the table of a batch, the routing
        information returned for its routing statement would be cached under
        another table. Once the user changes its routing key, the block would
        be chosen for another partition than the one the server checks it
        against. Either way, the batch names no routing statement, and its
        block is 0.
        """
        for attribute, value in (('keyspace', 'other_ks'), ('table', 'other'),
                                 ('routing_key', Int32Type.serialize(2, 4))):
            with self.subTest(attribute=attribute):
                batch = BatchStatement()
                batch.add(self._make_keyed_prepared_statement(), (1,))
                tablet = Tablet(tablet_version=0x0123456789ABCDEF)
                assert self._create_batch_future(batch, tablet).message.routing_statement_index == 0

                setattr(batch, attribute, value)
                rf = self._create_batch_future(batch, tablet)

                assert rf.message.routing_statement_index == _NO_ROUTING_STATEMENT
                assert rf.message.tablet_version_block == 0
                rf.session.cluster.metadata._tablets.get_tablet_for_key.assert_not_called()

    def test_create_batch_message_without_routing_statement_for_routing_key_set_before_any_statement(self):
        """
        A batch whose routing key was set before any statement was added names
        no routing statement, and its block is 0. It's routed by that routing
        key. Setting an equal routing key after the statement was added keeps
        the statement named.
        """
        routing_key = Int32Type.serialize(2, 4)
        tablet = Tablet(tablet_version=0x0123456789ABCDEF)

        batch = BatchStatement()
        batch.routing_key = routing_key
        batch.add(self._make_keyed_prepared_statement(), (1,))
        rf = self._create_batch_future(batch, tablet)

        assert rf._routing_token == ('token', routing_key)
        assert rf.message.routing_statement_index == _NO_ROUTING_STATEMENT
        assert rf.message.tablet_version_block == 0

        batch = BatchStatement()
        batch.add(self._make_keyed_prepared_statement(), (1,))
        batch.routing_key = Int32Type.serialize(1, 4)
        rf = self._create_batch_future(batch, tablet)

        assert rf._routing_token == ('token', Int32Type.serialize(1, 4))
        assert rf.message.routing_statement_index == 0

    def test_late_response_after_final_is_ignored(self):
        # e.g. a speculative response arriving after a client timeout or after another speculative response won
        for first, second in ((OperationTimedOut(), ['late']),
                              (['first'], ['late']),
                              (['first'], OperationTimedOut())):
            rf = self.make_response_future(self.make_session())
            callback, errback = Mock(), Mock()
            rf.add_callbacks(callback, errback)
            for outcome in (first, second):
                if isinstance(outcome, Exception):
                    rf._set_final_exception(outcome)
                else:
                    rf._set_final_result(outcome)
            assert callback.call_count + errback.call_count == 1
            if isinstance(first, Exception):
                with pytest.raises(OperationTimedOut):
                    rf.result()
            else:
                assert rf.result().current_rows == first

    def test_late_response_does_not_touch_state_or_retry(self):
        # A late response (e.g. speculative) must not change paging state or schedule a retry.
        session = self.make_session()
        rf = self.make_response_future(session)
        rf.send_request()
        rf._set_final_result(['first'])
        rf._paging_state = b'first-page'
        rf.coordinator_host = 'winner'
        schedule = session.cluster.scheduler.schedule_with_shutdown
        schedule.reset_mock()

        rows = self.make_mock_response(['x'], [(1,)])
        rows.paging_state = b'late-page'
        rf._set_result('late-host', None, None, rows)
        rf._set_result('late-host', None, None, ConnectionException("late", 'late-host'))

        assert rf._paging_state == b'first-page'
        assert rf.coordinator_host == 'winner'
        assert schedule.call_count == 0

        rf.send_request = Mock()
        rf._retry_task(False, 'late-host')
        assert rf.send_request.call_count == 0

    def test_previous_page_response_does_not_complete_next_page(self):
        # A late speculative reply or retry for page N must not complete page N+1.
        session = self.make_session()
        connection = (
            session._pools[self.host1].borrow_connection.return_value[0])
        rf = self.make_response_future(session)
        rf.send_request()
        rf.send_request()  # speculative execution of page 1
        connection.send_msg.assert_called_once()
        winner_cb = connection.send_msg.call_args.kwargs['cb']
        late_connection = (
            session._pools[self.host2].borrow_connection.return_value[0])
        late_connection.send_msg.assert_called_once()
        late_cb = late_connection.send_msg.call_args.kwargs['cb']
        page1 = self.make_mock_response(['x'], [(1,)])
        page1.paging_state = b'page-2'
        page1.custom_payload = None
        winner_cb(page1)
        rf._retry(False, None, 'late-host', 0)
        retry_task, *retry_args = session.cluster.scheduler.schedule_with_shutdown.call_args.args[2:]

        rf.start_fetching_next_page()
        rf.send_request = Mock()
        late_cb(page1)
        retry_task(*retry_args)

        assert not rf._event.is_set()
        assert rf._paging_state == b'page-2'
        assert rf.send_request.call_count == 0

    def test_query_does_not_mutate_execute_message(self):
        """
        _query() must send the ExecuteMessage exactly as constructed: all
        per-connection decisions (whether the id field and the skip_meta flag hit
        the wire) happen at serialization time from the connection's negotiated
        features. Mutating the shared message per attempt would race with
        speculative executions sending the same message on another connection.
        """
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        session._pools[self.host1] = self.make_pool()

        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = True
        session._pools[self.host1].borrow_connection.return_value = (
            (connection, 1))

        ps = self._make_prepared_statement([('ks', 'tbl', 'col', Mock())], b'meta_hash')
        rf = self._make_execute_response_future(session, connection, ps)
        original_skip_meta = rf.message.skip_meta
        original_id = rf.message.result_metadata_id

        rf.send_request()

        connection.send_msg.assert_called_once()
        sent_message = connection.send_msg.call_args[0][0]
        assert sent_message is rf.message
        assert rf.message.skip_meta is original_skip_meta
        assert rf.message.result_metadata_id is original_id
        assert not hasattr(rf.message, 'use_metadata_id')

    def test_query_decodes_with_construction_snapshot_not_live_cache(self):
        """
        The metadata handed to the decoder must be the snapshot taken when the message
        was built (paired with the id the immutable message carries), not a fresh read of
        the prepared statement's cache. Otherwise a concurrent METADATA_CHANGED landing
        between construction and send could pair the message's id with a different schema
        version's metadata — the torn read the atomic pair was meant to prevent.
        """
        session = self.make_basic_session()
        policy = session.cluster._default_load_balancing_policy
        policy.make_query_plan.return_value = [self.host1]
        session._pools[self.host1] = self.make_pool()

        connection = Mock(spec=Connection)
        connection.protocol_version = 4
        connection.features = Mock()
        connection.features.use_metadata_id = True
        session._pools[self.host1].borrow_connection.return_value = (
            (connection, 1))

        meta_v1 = [('ks', 'tbl', 'col_v1', Mock())]
        ps = self._make_prepared_statement(meta_v1, b'id1')
        rf = self._make_execute_response_future(session, connection, ps)
        # snapshot captured at construction, independent of the live pair
        assert rf._bound_result_metadata is meta_v1

        # a concurrent METADATA_CHANGED replaces the statement's cached pair
        ps.update_result_metadata([('ks', 'tbl', 'col_v2', Mock())], b'id2')
        assert rf._bound_result_metadata is meta_v1

        rf.send_request()

        connection.send_msg.assert_called_once()
        # _query decodes with the construction snapshot, not the mutated cache
        assert connection.send_msg.call_args.kwargs['result_metadata'] is meta_v1
