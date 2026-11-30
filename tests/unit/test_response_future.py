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

import time
import gc
import platform
import weakref
from functools import partial
import unittest
import uuid

from collections import deque
from io import BytesIO
from threading import Barrier, Event, Lock, RLock, Thread, current_thread
from unittest.mock import Mock, MagicMock, ANY, patch

from cassandra import (ConsistencyLevel, DriverException, InvalidRequest, Unavailable,
                       SchemaTargetType, SchemaChangeType, OperationTimedOut)
from cassandra._lifecycle import LifecycleCoordinator
from cassandra.metadata import Metadata
from cassandra.cqltypes import Int32Type, ListType
from cassandra.cluster import (Cluster, Session, ResponseFuture, NoHostAvailable, ProtocolVersion,
                               ControlConnection, ControlConnectionQueryFallback, _NOT_SET)
from cassandra.connection import (Connection, ConnectionBusy, ConnectionException,
                                  ConnectionSendError, ConnectionShutdown,
                                  DefaultEndPoint)
from cassandra.protocol import (ReadTimeoutErrorMessage, WriteTimeoutErrorMessage,
                                UnavailableErrorMessage, ResultMessage, QueryMessage,
                                ExecuteMessage, BatchMessage, ColumnMetadata,
                                OverloadedErrorMessage, IsBootstrappingErrorMessage,
                                PreparedQueryNotFound, PrepareMessage, ServerError,
                                InvalidRequestException,
                                RESULT_KIND_ROWS, RESULT_KIND_SET_KEYSPACE, RESULT_KIND_VOID,
                                RESULT_KIND_SCHEMA_CHANGE, RESULT_KIND_PREPARED,
                                ProtocolHandler)
from cassandra.policies import (RetryPolicy, ExponentialBackoffRetryPolicy,
                                FallthroughRetryPolicy, SimpleConvictionPolicy)
from cassandra.pool import Host, NoConnectionsAvailable
from cassandra.query import (SimpleStatement, PreparedStatement, BoundStatement,
                             BatchStatement)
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

    @staticmethod
    def record_request(connection, message, request_id, cb, **kwargs):
        connection._requests[request_id] = (cb, None, None)
        return 128

    @staticmethod
    def make_worker(fn, failures, completed=None, daemon=False):
        def run():
            try:
                fn()
            except Exception as exc:
                failures.append(exc)
            finally:
                if completed is not None:
                    completed.set()
        return Thread(target=run, daemon=daemon)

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

        connection.send_msg.side_effect = partial(self.record_request, connection)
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
        connection._requests.pop(1)[0](response)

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
            connection._requests[stream_id] = (cb, None, None)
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
            first_connection._requests[stream_id] = (cb, None, None)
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
            connection._requests[stream_id] = (cb, None, None)
            return 128

        connection.send_msg.side_effect = send_msg
        assert rf._query(host) == 1
        assert timeout_done.wait(1)
        timeout_threads[0].join(1)
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        assert connection.orphaned_request_ids == {1}

    def make_timeout_before_send_future(self):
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

    def test_timeout_before_send_stops_the_send(self):
        # Without the GIL the timer of a tiny timeout can fire before
        # _query() sets _connection. The request must then time out instead
        # of being sent and succeeding after its deadline.
        rf, pool, connection = self.make_timeout_before_send_future()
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
        rf, _pool, connection = self.make_timeout_before_send_future()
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
        rf, pool, connection = self.make_timeout_before_send_future()
        host = next(iter(rf.session._pools))
        assert rf._query(host) == 1
        rf._timeout_before_send = True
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
        rf, pool, connection = self.make_timeout_before_send_future()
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
        assert rf._timeout_before_send is False
        connection.send_msg.assert_called_once()
        assert connection.orphaned_request_ids == {1}
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        self.assert_timed_out(rf)

    def test_timeout_before_send_with_exhausted_plan(self):
        # An empty (or exhausted) query plan must still report the timeout,
        # not NoHostAvailable, and must not fall back to the control
        # connection after the deadline.
        rf, pool, _connection = self.make_timeout_before_send_future()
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
        # The borrowed stream went back and the session was not bound.
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [7]
        assert control_connection._application_requests_in_flight == 0
        assert not control_connection._application_sessions
        assert not control_connection._application_internal_keyspace_changes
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
            assert rf._timeout_before_send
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
        # The user's own USE goes through the keyspace-change branch of the
        # fallback. A timer that fires after the stream is borrowed must stop
        # the send, end the keyspace change and keep the connection.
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
        assert control_connection._application_keyspace_change is None
        assert session.keyspace is None
        self.assert_fallback_not_sent(rf, control_connection, connection)

    def test_timeout_while_declining_fallback(self):
        # Fallback disabled: the timer fires after the post-loop flag check,
        # while send_request() decides not to fall back. The request must
        # still time out instead of failing with NoHostAvailable.
        rf, pool, _connection = self.make_timeout_before_send_future()
        rf.query_plan = iter([])
        assert rf.session.cluster.allow_control_connection_query_fallback is \
            ControlConnectionQueryFallback.Disabled
        fallback = rf._fallback_to_control_connection

        def timer_fires_then_decline():
            rf._on_timeout()
            assert rf._timeout_before_send
            return fallback()

        with patch.object(rf, '_fallback_to_control_connection',
                          side_effect=timer_fires_then_decline) as patched:
            assert rf.send_request() is True
        patched.assert_called_once()
        pool.borrow_connection.assert_not_called()
        self.assert_timed_out(rf)

    def test_next_page_clears_timeout_before_send(self):
        rf, _pool, connection = self.make_timeout_before_send_future()
        rf._timeout_before_send = True
        rf._paging_state = b'next'
        rf.start_fetching_next_page()
        assert rf._timeout_before_send is False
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
        connection.orphaned_threshold = 75
        connection.orphaned_threshold_reached = False
        connection.is_control_connection = True
        connection.is_defunct = False
        connection.is_closed = False
        connection._socket_writable = True
        connection.protocol_version = ProtocolVersion.V4
        connection.compressor = None
        connection.allow_beta_protocol_version = False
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
        message = QueryMessage(query=query.query_string, consistency_level=ConsistencyLevel.ONE)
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
                connection.close = Mock()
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
                rf.message.query = rf.query.query_string
                rf._retry_policy = RetryPolicy()
                result = rf._query(self.host1)
                if isinstance(failure, ConnectionBusy):
                    assert result is None
                    assert set(connection.request_ids) == initial_request_ids
                    pool.return_connection.assert_called_once_with(connection)
                else:
                    assert result is _NOT_SET
                    assert set(connection.request_ids) == \
                        initial_request_ids - {0}
                    pool.return_connection.assert_called_once_with(
                        connection, replace_only=True)
                assert connection.in_flight == 0
                ids = connection.request_ids
                assert len(ids) == len(set(ids))
                assert not connection._requests
                assert connection.orphaned_threshold_reached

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

        sent_message = connection.send_msg.call_args.args[0]
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_once_with(
            sent_message, 1, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])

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

            def give_back(connection, replace_only=False,
                          stream_was_orphaned=False):
                with connection.lock:
                    if not stream_was_orphaned:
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

    def test_scoped_completion_preserves_next_page_timer_and_event(self):
        for exceptional in (False, True):
            with self.subTest(exceptional=exceptional):
                rf, (_, second), _ = self.make_failed_push_future(RetryPolicy())
                previous_timer, next_timer = Mock(), Mock()
                rf._timer = previous_timer
                advanced = []

                def advance_after_publication():
                    if advanced:
                        return
                    advanced.append(True)
                    rf._paging_state = b'next'
                    rf._load_balancer.make_query_plan.return_value = [self.host2]
                    rf.start_fetching_next_page()
                    rf._timer = next_timer

                previous_timer.cancel.side_effect = advance_after_publication
                if exceptional:
                    rf._set_final_exception(ValueError('old page'), page_generation=0)
                else:
                    rf._set_final_result(None, page_generation=0)
                previous_timer.cancel.assert_called_once()
                next_timer.cancel.assert_not_called()
                assert not rf._event.is_set()
                assert not rf._is_final()
                assert rf._connection is second

    def test_ignore_clears_only_winning_pages_continuation(self):
        for generation in (0, 1):
            with self.subTest(generation=generation):
                rf, _, _ = self.make_failed_push_future(RetryPolicy())
                rf._paging_state = b'next'
                rf._handle_retry_decision((RetryPolicy.IGNORE, None),
                                         ConnectionShutdown('lost'), self.host1,
                                         page_generation=generation)
                assert rf._is_final() == (generation == 0)
                assert rf.has_more_pages == (generation != 0)

    def test_losing_rows_cannot_restore_ignored_page_metadata(self):
        rf, (connection, _), _ = self.make_failed_push_future(RetryPolicy())
        response = self.make_mock_response(['loser'], [(1,)])
        response.paging_state = b'losing-continuation'
        response.column_types = [Int32Type]
        original_names, original_types = rf._col_names, rf._col_types

        def ignore_while_returning_stream(*args):
            rf._handle_retry_decision((RetryPolicy.IGNORE, None),
                                     ConnectionShutdown('lost'), self.host1,
                                     page_generation=0)

        pool = rf.session._pools[self.host1]
        pool.return_connection.side_effect = ignore_while_returning_stream
        rf._set_result(self.host1, connection, pool, response, page_generation=0)

        assert rf._final_result is None
        assert not rf.has_more_pages
        assert rf._col_names is original_names
        assert rf._col_types is original_types

    def test_response_policy_exception_respects_deadline(self):
        for expired in (False, True):
            with self.subTest(expired=expired):
                policy = Mock(spec=RetryPolicy)
                rf, (connection, _), _ = self.make_failed_push_future(policy)
                connection.push.side_effect = None
                request_id = rf._query(self.host1)
                callback = connection._requests.pop(request_id)[0]
                clock = [rf._start_time]
                failure = ValueError('policy failed')

                def fail_policy(*args, **kwargs):
                    if expired:
                        clock[0] += rf.timeout + 1
                    raise failure

                policy.on_request_error.side_effect = fail_policy
                with patch('cassandra.cluster.time.time', side_effect=lambda: clock[0]):
                    callback(Mock(spec=OverloadedErrorMessage, info={}))
                if expired:
                    assert isinstance(rf._final_exception, OperationTimedOut)
                else:
                    assert rf._final_exception is failure

    def test_blocked_query_plan_does_not_block_timeout(self):
        rf, (connection, _), _ = self.make_failed_push_future(RetryPolicy())
        entered, release, timed_out = Event(), Event(), Event()
        failures = []

        def plan():
            entered.set()
            if not release.wait(5):
                raise RuntimeError('query plan was not released')
            yield self.host1

        rf.query_plan = plan()
        sending = self.make_worker(rf.send_request, failures)
        timing_out = self.make_worker(
            partial(rf._on_timeout, _attempts=3), failures, completed=timed_out)
        sending.start()
        try:
            assert entered.wait(5)
            timing_out.start()
            assert timed_out.wait(2)
            assert isinstance(rf._final_exception, OperationTimedOut)
        finally:
            release.set()
            sending.join(5)
            if timing_out.ident is not None:
                timing_out.join(5)
        assert not sending.is_alive() and not timing_out.is_alive()
        assert not failures
        connection.push.assert_not_called()

    def test_speculative_timer_does_not_wait_for_busy_query_plan(self):
        rf, (connection, _), _ = self.make_failed_push_future(RetryPolicy())
        connection.push.side_effect = None
        rf._query(self.host1)
        rf._timer = None
        rf._spec_execution_plan = Mock()
        rf._spec_execution_plan.next_execution.side_effect = [0.1, -1]
        rf._start_timer()
        speculative_timer = rf.session.cluster.connection_class.create_timer.call_args.args[1]
        entered, release, serviced = Event(), Event(), Event()
        failures = []

        def plan():
            entered.set()
            if not release.wait(5):
                raise RuntimeError('query plan was not released')
            yield self.host2

        def service_timers():
            speculative_timer()
            deadline = rf.session.cluster.connection_class.create_timer.call_args.args
            assert deadline[0] > 0
            assert deadline[1].func == rf._on_timeout
            deadline[1]()

        rf.query_plan = plan()
        sender = self.make_worker(
            partial(rf.send_request, error_no_hosts=False, page_generation=0), failures)
        reactor = self.make_worker(service_timers, failures, completed=serviced)
        sender.start()
        try:
            assert entered.wait(5)
            reactor.start()
            assert serviced.wait(2)
            assert isinstance(rf._final_exception, OperationTimedOut)
        finally:
            release.set()
            sender.join(5)
            if reactor.ident is not None:
                reactor.join(5)
        assert not sender.is_alive() and not reactor.is_alive()
        assert not failures
        connection.push.assert_called_once()
        assert isinstance(rf._final_exception, OperationTimedOut)

    def test_stale_speculative_send_does_not_count_as_new_page_work(self):
        rf, (primary, current), _ = self.make_failed_push_future(RetryPolicy())
        primary.push.side_effect = None
        rf.timeout = None
        rf.send_request()
        primary_callback = primary._requests.pop(rf._req_id)[0]
        send_request = rf.send_request

        def advance_before_send(*args, **kwargs):
            response = self.make_mock_response(['value'], [(1,)])
            response.paging_state = b'next'
            primary_callback(response)
            rf._load_balancer.make_query_plan.return_value = [self.host2]
            with patch.object(rf, 'send_request', send_request):
                rf.start_fetching_next_page()
            timer = rf._timer
            send_request(*args, **kwargs)
            assert rf._timer is timer

        with patch.object(rf, 'send_request', side_effect=advance_before_send):
            rf._on_speculative_execute()
        assert rf._page_generation == 1
        current.defunct(ConnectionShutdown('new page failed'))
        args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
        args[2](*args[3:])
        assert isinstance(rf._final_exception, NoHostAvailable)
        rf.session.submit.assert_not_called()

    def test_speculation_runs_while_metadata_workers_are_busy(self):
        rf, (primary, healthy), _ = self.make_failed_push_future(RetryPolicy())
        primary.push.side_effect = None
        rf.send_request()
        release = Event()
        entered = [Event(), Event()]

        def metadata_work(started):
            started.set()
            if not release.wait(5):
                raise RuntimeError('metadata worker was not released')

        with Cluster(contact_points=[], executor_threads=2) as cluster:
            rf.session.cluster.executor = cluster.executor
            workers = [cluster.executor.submit(metadata_work, event) for event in entered]
            sent = Event()
            healthy.push.side_effect = lambda data: sent.set()
            try:
                assert all(event.wait(2) for event in entered)
                rf._on_speculative_execute(page_generation=0)
                assert sent.wait(2)
                assert all(not worker.done() for worker in workers)
                healthy._requests.pop(rf._req_id)[0](ResultMessage(kind=RESULT_KIND_VOID))
                assert rf._final_result is None
                assert rf._final_exception is None
            finally:
                release.set()
                for worker in workers:
                    worker.result(5)

    def test_speculative_plan_exception_keeps_error_diagnostic(self):
        rf, (primary, _), _ = self.make_failed_push_future(RetryPolicy())
        primary.push.side_effect = None

        def plan():
            yield self.host1
            raise ValueError('query plan failed')

        rf.query_plan = plan()
        rf.send_request()
        with self.assertLogs('cassandra.cluster', level='ERROR') as logs:
            rf._on_speculative_execute(page_generation=0)
        assert 'query plan failed' in logs.output[0]
        assert not rf._is_final()
        assert len(rf._pending_attempts) == 1

    def test_query_plan_waiter_exits_on_completion_or_shutdown(self):
        for terminal in ('completion', 'shutdown'):
            with self.subTest(terminal=terminal):
                rf, (primary, _), _ = self.make_failed_push_future(RetryPolicy())
                primary.push.side_effect = None
                rf.send_request()
                waiting, finished = Event(), Event()
                lock = Lock()

                class ObservedLock:
                    def acquire(self, *args, **kwargs):
                        waiting.set()
                        return lock.acquire(*args, **kwargs)

                    def release(self):
                        lock.release()

                    def __enter__(self):
                        self.acquire()
                        return self

                    def __exit__(self, *exc):
                        self.release()

                rf._query_plan_lock = ObservedLock()
                lock.acquire()
                with Cluster(contact_points=[]) as cluster:
                    rf.session.cluster.executor = cluster.executor
                    cluster.sessions.add(rf.session)
                    rf.session.shutdown.side_effect = lambda: setattr(
                        rf.session, 'is_shutdown', True)
                    retry = cluster.executor.submit(rf.send_request,
                                                    page_generation=0)
                    shutdown = Thread(target=lambda: (cluster.shutdown(), finished.set()))
                    try:
                        assert waiting.wait(2)
                        if terminal == 'completion':
                            rf._set_final_result(None)
                            assert retry.result(2)
                        shutdown.start()
                        assert finished.wait(2)
                        assert retry.result(2)
                        assert lock.locked()
                    finally:
                        lock.release()
                        retry.result(5)
                        if shutdown.ident is not None:
                            shutdown.join(5)
                    assert not shutdown.is_alive()

    def test_blocked_speculative_plan_does_not_prevent_interpreter_exit(self):
        import subprocess
        import sys
        import textwrap
        from pathlib import Path
        import cassandra.cluster as cluster_module

        script = textwrap.dedent("""
            import importlib.util
            import sys
            from threading import Event
            from unittest.mock import Mock
            import cassandra

            spec = importlib.util.spec_from_file_location('cassandra.cluster', sys.argv[1])
            module = importlib.util.module_from_spec(spec)
            sys.modules['cassandra.cluster'] = module
            cassandra.cluster = module
            spec.loader.exec_module(module)
            from cassandra.cluster import Cluster, Session
            from cassandra.io.asyncioreactor import AsyncioConnection
            from cassandra.policies import RetryPolicy
            from tests.unit.test_response_future import ResponseFutureTests

            fixture = ResponseFutureTests()
            fixture.setUp()
            rf, (primary, _), _ = fixture.make_failed_push_future(RetryPolicy())
            primary.push.side_effect = None
            rf.send_request()
            cluster = Cluster(contact_points=[])
            cluster.connection_class = AsyncioConnection
            AsyncioConnection.initialize_reactor()
            session = Session.__new__(Session)
            session.cluster = cluster
            session.is_shutdown = False
            session.shutdown = lambda: None
            rf.session = session
            entered = Event()
            release = Event()
            def plan():
                entered.set()
                release.wait()
                yield fixture.host2
            rf.query_plan = plan()
            rf._timer = None
            rf._spec_execution_plan = Mock()
            rf._spec_execution_plan.next_execution.return_value = 0.01
            rf._start_timer()
            assert entered.wait(5), 'speculative iterator did not start'
            rf._set_final_result(None)
            cluster.shutdown()
        """)
        subprocess.run([sys.executable, '-c', script, cluster_module.__file__],
                       cwd=Path(__file__).resolve().parents[2],
                       check=True, capture_output=True, text=True, timeout=10)

    def test_late_speculative_rows_cannot_mutate_next_page(self):
        rf, (primary, speculative), _ = self.make_failed_push_future(RetryPolicy())
        primary.push.side_effect = None
        rf.session.cluster.connection_class.create_timer.side_effect = lambda *args: Mock()
        rf.send_request()
        primary_callback = primary._requests.pop(rf._req_id)[0]
        rf.send_request(error_no_hosts=False, is_speculative=True)
        speculative_callback = speculative._requests.pop(rf._req_id)[0]
        response = self.make_mock_response(['value'], [(1,)])
        response.paging_state = b'next'
        primary_callback(response)
        rf._load_balancer.make_query_plan.return_value = [self.host1]
        rf.start_fetching_next_page()
        timer, callback = rf._timer, rf._request_callback
        metadata = rf._paging_state, rf._col_names, rf._col_types
        late = self.make_mock_response(['stale'], [(2,)])
        late.paging_state = b'wrong'
        speculative_callback(late)
        assert rf._page_generation == 1
        assert rf._final_result is _NOT_SET
        assert rf._final_exception is None
        assert not rf._event.is_set()
        assert (rf._paging_state, rf._col_names, rf._col_types) == metadata
        assert rf._timer is timer
        assert rf._request_callback is callback
        timer.cancel.assert_not_called()
        assert speculative.in_flight == 0
        primary._requests.pop(rf._req_id)[0](ResultMessage(kind=RESULT_KIND_VOID))

    def test_blocked_old_query_plan_does_not_block_next_page(self):
        rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
        first.push.side_effect = None
        rf._query(self.host1)
        primary = first._requests.pop(rf._req_id)[0]
        entered, release, advanced = Event(), Event(), Event()
        failures = []

        def old_plan():
            entered.set()
            if not release.wait(5):
                raise RuntimeError('old query plan was not released')
            yield self.host1

        rf.query_plan = old_plan()
        old_sender = self.make_worker(
            partial(rf.send_request, error_no_hosts=False, page_generation=0), failures)
        page_sender = self.make_worker(
            rf.start_fetching_next_page, failures, completed=advanced)
        old_sender.start()
        try:
            assert entered.wait(5)
            response = self.make_mock_response(['value'], [(1,)])
            response.paging_state = b'next'
            primary(response)
            rf._load_balancer.make_query_plan.return_value = [self.host2]
            page_sender.start()
            assert advanced.wait(2)
            second.push.assert_called_once()
            assert rf._page_generation == 1
            assert not rf._is_final()
        finally:
            release.set()
            old_sender.join(5)
            if page_sender.ident is not None:
                page_sender.join(5)
        assert not old_sender.is_alive() and not page_sender.is_alive()
        assert not failures
        first.push.assert_called_once()

    def test_coalesced_speculative_failure_completes_exhausted_page(self):
        for healthy_attempt in (False, True):
            with self.subTest(healthy_attempt=healthy_attempt):
                policy = Mock(wraps=RetryPolicy())
                rf, (shared, healthy), _ = self.make_failed_push_future(policy)
                rf.timeout = None
                shared.push.side_effect = None
                rf.query_plan = iter([self.host1, self.host1] +
                                     ([self.host2] if healthy_attempt else []))
                assert rf.send_request()
                assert rf.send_request(error_no_hosts=False, is_speculative=True)
                if healthy_attempt:
                    assert rf.send_request(error_no_hosts=False, is_speculative=True)
                # error_all_requests invokes the newest callback first: the
                # speculative stream owns this shared connection's failure.
                shared.defunct(ConnectionShutdown('shared connection lost'))
                policy.on_request_error.assert_called_once()
                scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
                args = scheduler.call_args.args
                args[2](*args[3:])
                assert shared.in_flight == 0
                if healthy_attempt:
                    assert not rf._is_final()
                    callback = healthy._requests.pop(rf._req_id)[0]
                    callback(ResultMessage(kind=RESULT_KIND_VOID))
                    assert rf._final_result is None
                    assert rf._final_exception is None
                else:
                    assert isinstance(rf._final_exception, NoHostAvailable)
                assert rf._event.is_set()

    def test_exhausted_primary_retry_waits_for_speculative_response(self):
        for healthy_attempt in (False, True):
            with self.subTest(healthy_attempt=healthy_attempt):
                rf, (primary, healthy), _ = self.make_failed_push_future(RetryPolicy())
                primary.push.side_effect = None
                rf.timeout = None
                rf.query_plan = iter([self.host1] +
                                     ([self.host2] if healthy_attempt else []))
                assert rf.send_request()
                if healthy_attempt:
                    assert rf.send_request(error_no_hosts=False, is_speculative=True)
                    healthy_callback = healthy._requests.pop(rf._req_id)[0]
                primary.defunct(ConnectionShutdown('primary connection lost'))
                args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
                args[2](*args[3:])
                if healthy_attempt:
                    assert not rf._is_final()
                    healthy_callback(ResultMessage(kind=RESULT_KIND_VOID))
                    assert rf._final_result is None
                    assert rf._final_exception is None
                else:
                    assert isinstance(rf._final_exception, NoHostAvailable)
                assert primary.in_flight == healthy.in_flight == 0
                assert rf._event.is_set()

    def test_primary_exhaustion_keeps_late_failure_and_timeout_semantics(self):
        for outcome in ('late_error', 'timeout', 'no_timeout'):
            with self.subTest(outcome=outcome):
                policy = Mock(spec=RetryPolicy)
                policy.on_request_error.side_effect = [
                    (RetryPolicy.RETRY_NEXT_HOST, None), (RetryPolicy.RETHROW, None)]
                rf, (primary, healthy), _ = self.make_failed_push_future(policy)
                primary.push.side_effect = None
                if outcome == 'no_timeout':
                    rf.timeout = None
                rf.query_plan = iter([self.host1, self.host2])
                rf.send_request()
                rf.send_request(error_no_hosts=False, is_speculative=True)
                healthy_id = rf._req_id
                primary.defunct(ConnectionShutdown('primary failed'))
                args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
                args[2](*args[3:])
                assert not rf._is_final()

                if outcome == 'late_error':
                    healthy.defunct(ConnectionShutdown('speculative failed'))
                    assert isinstance(rf._final_exception, ConnectionShutdown)
                    assert str(rf._final_exception) == 'speculative failed'
                elif outcome == 'timeout':
                    rf._on_timeout(_attempts=3)
                    assert isinstance(rf._final_exception, OperationTimedOut)
                    assert healthy_id in healthy.orphaned_request_ids
                else:
                    waiting, done = Event(), Event()
                    failures, results = [], []
                    event = rf._event

                    class ObservedEvent:
                        def wait(self, *args, **kwargs):
                            waiting.set()
                            return event.wait(*args, **kwargs)

                        def __getattr__(self, name):
                            return getattr(event, name)

                    rf._event = ObservedEvent()

                    def result():
                        results.append(rf.result())

                    consumer = self.make_worker(
                        result, failures, completed=done, daemon=True)
                    consumer.start()
                    try:
                        assert waiting.wait(5)
                        assert not done.wait(0.02)
                    finally:
                        try:
                            healthy._requests.pop(healthy_id)[0](
                                ResultMessage(kind=RESULT_KIND_VOID))
                            consumer.join(5)
                            assert not consumer.is_alive()
                        finally:
                            # Also release the consumer if completion regresses.
                            rf._event.set()
                            consumer.join(5)
                    assert done.is_set()
                    assert not failures
                    assert len(results) == 1 and not results[0]
                    assert rf._final_exception is None

    def test_exhausted_speculative_plan_waits_for_queued_schema_work(self):
        rf, (connection, _), _ = self.make_failed_push_future(RetryPolicy())
        connection.push.side_effect = None
        rf.query_plan = iter([self.host1])
        assert rf.send_request()
        callback = connection._requests.pop(rf._req_id)[0]
        assert not rf.send_request(error_no_hosts=False, is_speculative=True)

        def finish_schema(control, future, connection, **kwargs):
            future._set_final_result(None)

        with patch('cassandra.cluster.refresh_schema_and_set_result',
                   side_effect=finish_schema):
            callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SCHEMA_CHANGE,
                          schema_change_event={}))
            assert not rf._is_final()
            args, kwargs = rf.session.submit.call_args
            args[0](*args[1:], **kwargs)
        assert rf._final_result is None
        assert rf._final_exception is None

    def test_coalesced_exhaustion_waits_for_other_queued_retries(self):
        rf, (shared, other), _ = self.make_failed_push_future(RetryPolicy())
        rf.timeout = None
        shared.push.side_effect = None
        rf.query_plan = iter([self.host1, self.host1, self.host2])
        assert rf.send_request()
        assert rf.send_request(error_no_hosts=False, is_speculative=True)
        assert rf.send_request(error_no_hosts=False, is_speculative=True)
        shared.defunct(ConnectionShutdown('shared connection lost'))
        other.defunct(ConnectionShutdown('other connection lost'))
        calls = rf.session.cluster.scheduler.schedule_with_shutdown.call_args_list
        assert len(calls) == 2
        args = calls[0].args
        args[2](*args[3:])
        assert not rf._is_final()
        args = calls[1].args
        args[2](*args[3:])
        assert isinstance(rf._final_exception, NoHostAvailable)

    def test_scheduled_retries_keep_their_selected_consistency(self):
        rf, (_, second), _ = self.make_failed_push_future(RetryPolicy())
        rf._retry(False, ConsistencyLevel.QUORUM, self.host1, 0)
        rf._retry(False, ConsistencyLevel.ONE, self.host1, 0)
        scheduled = rf.session.cluster.scheduler.schedule_with_shutdown.call_args_list
        rf.query_plan = iter([self.host2])
        encoded = []

        def encode(message, *args, **kwargs):
            encoded.append(message.consistency_level)
            return ProtocolHandler.encode_message(message, *args, **kwargs)

        rf._protocol_handler = Mock(wraps=ProtocolHandler)
        rf._protocol_handler.encode_message.side_effect = encode
        args = scheduled[0].args
        args[2](*args[3:])
        assert encoded == [ConsistencyLevel.QUORUM]
        second.push.assert_called_once()
        assert rf.message.consistency_level == ConsistencyLevel.ONE

    def test_stale_query_preserves_next_page_fallback_cleanup(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        control = session.cluster.control_connection
        control._connection = connection

        connection.send_msg.side_effect = partial(self.record_request, connection)
        rf = self.make_response_future(session)
        rf.send_request()
        query_attempt = rf._query_attempt

        def advance_then_query(*args, **kwargs):
            connection._requests.pop(7)[0](
                self.make_mock_response(['v'], [(1,)]))
            rf._paging_state = b'next'
            rf.start_fetching_next_page()
            return query_attempt(*args, **kwargs)

        with patch.object(rf, '_query_attempt', side_effect=advance_then_query):
            rf._query(self.host1, page_generation=0)
        assert rf._page_generation == 1
        assert rf._control_connection_query_attempted
        rf._on_timeout()
        assert isinstance(rf._final_exception, OperationTimedOut)
        assert control._application_requests_in_flight == 0
        assert not rf._control_connection_requests
        assert (connection, 8) in control._application_orphaned_requests

    def test_fallback_deadline_does_not_wait_for_custom_encoding(self):
        session = self._make_fallback_session()
        connection = Connection(DefaultEndPoint('127.0.0.3'),
                                is_control_connection=True)
        connection.push = Mock()
        control = session.cluster.control_connection
        control._connection = connection
        rf = self.make_response_future(session)
        encoding, release, timed_out = Event(), Event(), Event()
        failures = []

        def encode(message, *args, **kwargs):
            encoding.set()
            if not release.wait(5):
                raise RuntimeError('fallback encoder was not released')
            return ProtocolHandler.encode_message(message, *args, **kwargs)

        rf._protocol_handler = Mock(wraps=ProtocolHandler)
        rf._protocol_handler.encode_message.side_effect = encode
        rf._retry(False, None, self.host1, 0, page_generation=0)
        scheduled = session.cluster.scheduler.schedule_with_shutdown.call_args.args

        sending = self.make_worker(
            partial(scheduled[2], *scheduled[3:]), failures, daemon=True)
        timer = self.make_worker(
            partial(rf._on_timeout, _attempts=3), failures, completed=timed_out, daemon=True)
        sending.start()
        try:
            assert encoding.wait(5)
            timer.start()
            assert timed_out.wait(1), 'deadline blocked on fallback encoding'
            assert isinstance(rf._final_exception, OperationTimedOut)
            assert rf._event.is_set()
        finally:
            release.set()
            sending.join(5)
            if timer.ident is not None:
                timer.join(5)
        assert not sending.is_alive() and not timer.is_alive()
        assert not failures
        connection.push.assert_not_called()
        rf._protocol_handler.encode_message.assert_called_once()
        assert connection.in_flight == control._application_requests_in_flight == 0
        assert not connection._requests
        assert not rf._control_connection_requests
        assert not control._application_orphaned_requests

    @unittest.skipUnless(platform.python_implementation() == 'CPython',
                         'Requires immediate reference-count reclamation')
    def test_completed_request_releases_future_without_cyclic_collection(self):
        def complete(fallback, exceptional):
            rf, (connection, _), _ = self.make_failed_push_future(RetryPolicy())
            rf = ResponseFuture(rf.session, rf.message, rf.query, None,
                                retry_policy=RetryPolicy())
            connection.push.side_effect = None
            if fallback:
                connection.is_control_connection = True
                request_id = rf._query_control_connection(
                    connection=connection, host=self.host1)
            else:
                request_id = rf._query(self.host1)
            response = (ValueError('completed') if exceptional else
                        self.make_mock_response(['v'], [(b'payload',)]))
            connection._requests.pop(request_id)[0](response)
            if exceptional:
                assert rf._final_exception is response
            else:
                assert rf.result().current_rows == [(['v'], [(b'payload',)])]
            return weakref.ref(rf)

        enabled = gc.isenabled()
        gc.disable()
        try:
            for fallback in (False, True):
                for exceptional in (False, True):
                    with self.subTest(fallback=fallback, exceptional=exceptional):
                        reference = complete(fallback, exceptional)
                        assert reference() is None
        finally:
            if enabled:
                gc.enable()

    def test_fallback_rechecks_page_after_custom_encoding(self):
        session = self._make_fallback_session()
        connection = Connection(DefaultEndPoint('127.0.0.3'),
                                is_control_connection=True)
        connection.push = Mock()
        control = session.cluster.control_connection
        control._connection = connection
        rf = self.make_response_future(session)
        encoding, release = Event(), Event()
        failures = []

        def encode(message, *args, **kwargs):
            if not encoding.is_set():
                encoding.set()
                if not release.wait(5):
                    error = RuntimeError('page advance blocked on fallback encoding')
                    failures.append(error)
                    raise error
            return ProtocolHandler.encode_message(message, *args, **kwargs)

        rf._protocol_handler = Mock(wraps=ProtocolHandler)
        rf._protocol_handler.encode_message.side_effect = encode

        sending = self.make_worker(
            partial(rf._query_control_connection, page_generation=0), failures, daemon=True)
        sending.start()
        try:
            assert encoding.wait(5)
            rf._set_final_result(None)
            rf._paging_state = b'next'
            rf.start_fetching_next_page()
        finally:
            release.set()
            sending.join(5)
        assert not sending.is_alive()
        assert not failures
        connection.push.assert_called_once()
        assert rf._page_generation == 1
        assert not rf._is_final()
        assert connection.in_flight == control._application_requests_in_flight == 1
        assert len(connection._requests) == len(rf._control_connection_requests) == 1
        connection._requests.pop(rf._req_id)[0](ResultMessage(kind=RESULT_KIND_VOID))
        assert connection.in_flight == control._application_requests_in_flight == 0
        assert not rf._control_connection_requests

    def test_retry_cannot_cross_page_while_borrowing(self):
        for reuse in (False, True):
            with self.subTest(reuse=reuse):
                rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
                first.push.side_effect = None
                target_host = self.host1 if reuse else self.host2
                page_host = self.host2 if reuse else self.host1
                target = first if reuse else second
                pool = rf.session._pools[target_host]
                borrow = pool.borrow_connection.side_effect
                rf._retry(reuse, None, self.host1, 0)
                args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
                rf.query_plan = iter([target_host])

                def advance_during_borrow(**kwargs):
                    rf._set_final_result(None)
                    rf._paging_state = b'next'
                    rf._load_balancer.make_query_plan.return_value = [page_host]
                    rf.start_fetching_next_page()
                    return borrow(**kwargs)

                pool.borrow_connection.side_effect = advance_during_borrow
                args[2](*args[3:])
                target.push.assert_not_called()
                assert target.in_flight == 0
                assert not target._requests
                assert rf._page_generation == 1
                assert not rf._is_final()
                assert rf._current_host is page_host

    def test_retry_enforces_deadline_after_borrow(self):
        for reuse in (False, True):
            with self.subTest(reuse=reuse):
                rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
                first.push.side_effect = None
                rf._retry(reuse, None, self.host1, 0)
                args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
                target_host = self.host1 if reuse else self.host2
                target = first if reuse else second
                pool = rf.session._pools[target_host]
                borrow = pool.borrow_connection.side_effect
                rf.query_plan = iter([target_host])
                clock = [rf._start_time]

                def expire_during_borrow(**kwargs):
                    clock[0] += rf.timeout + 1
                    return borrow(**kwargs)

                pool.borrow_connection.side_effect = expire_during_borrow
                with patch('cassandra.cluster.time.time', side_effect=lambda: clock[0]):
                    args[2](*args[3:])
                target.push.assert_not_called()
                assert target.in_flight == 0
                assert not target._requests
                assert isinstance(rf._final_exception, OperationTimedOut)

    def test_next_page_primary_does_not_send_after_borrow_timeout(self):
        rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
        first.push.side_effect = None
        rf._query(self.host1)
        response = self.make_mock_response(['value'], [(1,)])
        response.paging_state = b'next'
        first._requests.pop(rf._req_id)[0](response)
        rf._load_balancer.make_query_plan.return_value = [self.host2]
        pool = rf.session._pools[self.host2]
        borrow = pool.borrow_connection.side_effect

        def expire_while_borrowing(**kwargs):
            rf._on_timeout(_attempts=3, page_generation=1)
            return borrow(**kwargs)

        pool.borrow_connection.side_effect = expire_while_borrowing
        rf.start_fetching_next_page()

        assert isinstance(rf._final_exception, OperationTimedOut)
        second.push.assert_not_called()
        assert second.in_flight == 0
        assert not second._requests

    def test_running_ordinary_error_cannot_complete_next_page(self):
        for interruption in ('return', 'conversion'):
            with self.subTest(interruption=interruption):
                rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
                first.push.side_effect = None
                rf._query(self.host1)
                pool = rf.session._pools[self.host1]
                give_back = pool.return_connection.side_effect
                next_timer = []
                rf.session.cluster.connection_class.create_timer.side_effect = \
                    lambda *args: Mock()

                def advance_page():
                    rf._set_final_result(None, page_generation=0)
                    rf._paging_state = b'next'
                    rf._load_balancer.make_query_plan.return_value = [self.host2]
                    rf.start_fetching_next_page()
                    next_timer.append(rf._timer)
                    return InvalidRequest('old page error')

                error = InvalidRequestException(
                    code=0x2200, message='old page error', info={})
                if interruption == 'return':
                    def advance_while_returning_connection(connection):
                        give_back(connection)
                        advance_page()
                    pool.return_connection.side_effect = advance_while_returning_connection
                else:
                    error.to_exception = Mock(side_effect=advance_page)
                first._requests.pop(rf._req_id)[0](error)

                assert rf._page_generation == 1
                assert not rf._is_final()
                assert not rf._event.is_set()
                assert rf._connection is second
                next_timer[0].cancel.assert_not_called()

    def test_timeout_preserves_reused_streams_callback(self):
        rf, (first, _), _ = self.make_failed_push_future(RetryPolicy())
        first.push.side_effect = None
        request_id = rf._query(self.host1)
        other = ResponseFuture(rf.session, rf.message, rf.query, 10,
                               retry_policy=RetryPolicy())
        replacement = partial(other._set_result, self.host1, first,
                              rf.session._pools[self.host1], page_generation=0)
        first._requests[request_id] = (replacement, None, None)
        rf.session._pools[self.host1].return_connection.reset_mock()
        rf._on_timeout()
        assert first._requests[request_id][0] is replacement
        assert request_id not in first.orphaned_request_ids
        assert first.in_flight == 1
        rf.session._pools[self.host1].return_connection.assert_not_called()
        assert isinstance(rf._final_exception, OperationTimedOut)

    def test_reprepare_timeout_orphans_its_own_callback(self):
        rf, (connection, _), _ = self.make_failed_push_future(RetryPolicy())
        connection.push.side_effect = None
        pool = rf.session._pools[self.host1]
        rf._reprepare(PrepareMessage(query=rf.query.query_string),
                      self.host1, connection, pool)
        request_id = rf._req_id
        callback = connection._requests[request_id][0]
        assert callback.func == rf._complete_request
        assert callback.args[0].func == rf._reprepare_response
        pool.return_connection.reset_mock()

        rf._on_timeout()

        assert request_id not in connection._requests
        assert request_id in connection.orphaned_request_ids
        pool.return_connection.assert_called_once_with(
            connection, stream_was_orphaned=True)
        assert isinstance(rf._final_exception, OperationTimedOut)

    def test_reprepare_response_returns_pool_capacity_after_completion(self):
        for queued_before_completion in (False, True):
            with self.subTest(queued_before_completion=queued_before_completion):
                rf, (connection, healthy), _ = self.make_failed_push_future(RetryPolicy())
                connection.push.side_effect = None
                pool = rf.session._pools[self.host1]
                rf._query(self.host2)
                primary = healthy._requests.pop(rf._req_id)[0]
                rf._reprepare(PrepareMessage(query=rf.query.query_string),
                              self.host1, connection, pool)
                callback = connection._requests.pop(rf._req_id)[0]
                response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED)
                pool.return_connection.reset_mock()
                rf.session.submit.reset_mock()

                if queued_before_completion:
                    callback(response)
                primary(self.make_mock_response(['value'], [(1,)]))
                if queued_before_completion:
                    args = rf.session.submit.call_args.args
                    args[0](*args[1:])
                else:
                    callback(response)

                pool.return_connection.assert_called_once_with(connection)
                assert connection.in_flight == 0
                assert healthy.in_flight == 0
                connection.push.assert_called_once()
                healthy.push.assert_called_once()
                assert rf._final_exception is None
                assert rf._final_result == [(['value'], [(1,)])]

    def test_reprepare_returns_the_connection_borrowed_for_prepare(self):
        for completed in (False, True):
            with self.subTest(completed=completed):
                rf, (original, borrowed), _ = self.make_failed_push_future(RetryPolicy())
                pool = rf.session._pools[self.host1]

                def borrow(**kwargs):
                    borrowed.in_flight += 1
                    return borrowed, borrowed.get_request_id()

                pool.borrow_connection.side_effect = borrow
                rf._reprepare(PrepareMessage(query=rf.query.query_string),
                              self.host1, original, pool)
                callback = borrowed._requests.pop(rf._req_id)[0]
                if completed:
                    rf._set_final_result(None)
                callback(Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED,
                              query_id=b'abc', bind_metadata=[]))
                pool.return_connection.assert_called_once_with(borrowed)
                assert original.in_flight == borrowed.in_flight == 0
                if not completed:
                    args = rf.session.submit.call_args.args
                    args[0](*args[1:])
                    borrowed._requests.pop(rf._req_id)[0](
                        ResultMessage(kind=RESULT_KIND_VOID))
                    assert original.in_flight == borrowed.in_flight == 0
                assert rf._final_result is None

    def test_scoped_completion_releases_keyspace_change_before_event(self):
        for exceptional in (False, True):
            with self.subTest(exceptional=exceptional):
                session = self._make_fallback_session()
                connection = self.make_control_connection()
                control = session.cluster.control_connection
                control._connection = connection
                query = SimpleStatement('USE ks2')
                rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                                    consistency_level=ConsistencyLevel.ONE), query, 10)
                rf.send_request()
                connection.send_msg.call_args.kwargs['cb'](Mock(
                    spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                    new_keyspace='ks2'))
                assert control._application_keyspace_change is not None

                class CompletionEvent(Event):
                    def set(self):
                        assert control._application_keyspace_change is None
                        super().set()

                rf._event = CompletionEvent()
                if exceptional:
                    rf._on_timeout(_attempts=3)
                    assert isinstance(rf._final_exception, OperationTimedOut)
                else:
                    rf._set_final_result(None, page_generation=0)
                    assert rf._final_result is None
                assert rf._event.is_set()

    def test_failed_push_restores_the_target_published_during_borrow(self):
        rf, (_, primary), _ = self.make_failed_push_future(RetryPolicy())
        pool = rf.session._pools[self.host1]
        borrow = pool.borrow_connection.side_effect
        primary_ids = []

        def borrow_after_primary_send(**kwargs):
            primary_ids.append(rf._query(self.host2))
            return borrow(**kwargs)

        pool.borrow_connection.side_effect = borrow_after_primary_send
        rf._query(self.host1)
        assert rf._connection is primary
        assert rf._req_id == primary_ids[0]
        rf._on_timeout(_attempts=3)
        assert primary_ids[0] not in primary._requests
        assert primary_ids[0] in primary.orphaned_request_ids

    def test_failed_push_rollback_preserves_live_timeout_target(self):
        restored, inspected, timed_out = Event(), Event(), Event()
        acquired, failures = [], []
        primary = None

        class ObservedFuture(ResponseFuture):
            def __setattr__(self, name, value):
                super().__setattr__(name, value)
                if (name == '_connection' and value is primary and
                        getattr(self, 'observe_restore', False)):
                    self.observe_restore = False
                    restored.set()
                    if not inspected.wait(5):
                        raise RuntimeError('timeout did not inspect admission')
                    if acquired[-1] and not timed_out.wait(5):
                        raise RuntimeError('unlocked timeout did not finish')

        with patch(__name__ + '.ResponseFuture', ObservedFuture):
            rf, (_, primary), _ = self.make_failed_push_future(RetryPolicy())
        primary_id = rf._query(self.host2)
        real_callback_lock = rf._callback_lock

        class ObservedCallbackLock:
            def __enter__(self):
                if current_thread() is timer:
                    held = real_callback_lock.acquire(False)
                    acquired.append(held)
                    inspected.set()
                    if not held:
                        real_callback_lock.acquire()
                else:
                    real_callback_lock.acquire()
                return self

            def __exit__(self, *exc):
                real_callback_lock.release()

        def timeout():
            if not restored.wait(5):
                raise RuntimeError('rollback was not reached')
            rf._on_timeout(_attempts=3)

        timer = self.make_worker(timeout, failures, completed=timed_out)
        rf._callback_lock = ObservedCallbackLock()
        rf.observe_restore = True
        timer.start()
        try:
            rf._query(self.host1)
        finally:
            timer.join(5)
        assert not timer.is_alive()
        assert not failures
        assert acquired[0] is False
        assert primary_id not in primary._requests
        assert primary_id in primary.orphaned_request_ids
        assert isinstance(rf._final_exception, OperationTimedOut)

    def test_next_page_gets_a_fresh_client_deadline(self):
        session = self.make_session()
        session._pools[self.host1], _ = self.make_owned_pool(self.host1)
        session._pools[self.host2], second = self.make_owned_pool(self.host2)
        rf = self.make_response_future(session)
        clock = [rf._start_time]
        rf._query(self.host1)
        rf._set_final_result(None)
        rf._paging_state = b'next'
        rf._load_balancer.make_query_plan.return_value = [self.host2]
        clock[0] += rf.timeout + 1
        timer_factory = rf.session.cluster.connection_class.create_timer
        timer_factory.reset_mock()
        with patch('cassandra.cluster.time.time', side_effect=lambda: clock[0]):
            rf.start_fetching_next_page()
            assert rf._time_remaining == rf.timeout
        assert timer_factory.call_args.args[0] == rf.timeout
        assert rf._connection is second
        assert not rf._is_final()

    def make_blocked_speculative_timer(self):
        rf = self.make_response_future(self.make_session())
        rf._timer = None
        factory = rf.session.cluster.connection_class.create_timer
        factory.reset_mock()
        factory.side_effect = lambda *args: Mock()
        entered, release = Event(), Event()
        failures = []

        def next_execution(host):
            if not entered.is_set():
                entered.set()
                assert release.wait(5), 'speculative plan was not released'
            return 0.5

        rf._spec_execution_plan = Mock()
        rf._spec_execution_plan.next_execution.side_effect = next_execution

        worker = self.make_worker(
            partial(rf._start_timer, page_generation=0), failures, daemon=True)
        return rf, entered, release, failures, worker

    def test_speculative_plan_can_register_callback(self):
        rf = self.make_response_future(self.make_session())
        rf._timer = None
        callback = Mock()
        lock = Lock()

        class BoundedCallbackLock:
            def __enter__(self):
                assert lock.acquire(timeout=0.2), 'callback lock reentry blocked'

            def __exit__(self, *exc):
                lock.release()

        rf._callback_lock = BoundedCallbackLock()
        rf._spec_execution_plan = Mock()

        def next_execution(host):
            rf.add_callback(callback)
            return 0.5

        rf._spec_execution_plan.next_execution.side_effect = next_execution
        rf._start_timer()
        rf._set_final_result(None)
        callback.assert_called_once_with(None)

    def test_slow_speculative_plan_does_not_block_completion(self):
        rf, entered, release, failures, worker = self.make_blocked_speculative_timer()
        completed = Event()

        completion = self.make_worker(
            partial(rf._set_final_result, None, page_generation=0), failures,
            completed=completed, daemon=True)
        try:
            worker.start()
            assert entered.wait(1)
            completion.start()
            assert completed.wait(1), 'completion waited for speculative plan'
            assert rf._event.is_set()
        finally:
            release.set()
            worker.join(5)
            if completion.ident is not None:
                completion.join(5)
        assert not worker.is_alive() and not completion.is_alive()
        assert not failures
        rf.session.cluster.connection_class.create_timer.assert_not_called()

    def test_competing_timer_starts_do_not_wait_or_consume_another_plan_slot(self):
        rf, entered, release, failures, worker = self.make_blocked_speculative_timer()
        completed = Event()

        contender = self.make_worker(
            partial(rf._start_timer, page_generation=0), failures,
            completed=completed, daemon=True)
        try:
            worker.start()
            assert entered.wait(1)
            contender.start()
            assert completed.wait(1), 'timer start waited for speculative plan'
            rf._spec_execution_plan.next_execution.assert_called_once()
        finally:
            release.set()
            worker.join(5)
            if contender.ident is not None:
                contender.join(5)
        assert not worker.is_alive() and not contender.is_alive()
        assert not failures
        rf.session.cluster.connection_class.create_timer.assert_called_once()

    def test_timeout_timer_is_preserved_when_speculative_plan_returns(self):
        rf, entered, release, failures, worker = self.make_blocked_speculative_timer()
        completed = Event()

        deadline = self.make_worker(
            partial(rf._on_timeout, page_generation=0), failures,
            completed=completed, daemon=True)
        try:
            worker.start()
            assert entered.wait(1)
            deadline.start()
            assert completed.wait(1), 'timeout waited for speculative plan'
            assert rf._timeout_before_send
            timer = rf._timer
        finally:
            release.set()
            worker.join(5)
            if deadline.ident is not None:
                deadline.join(5)
        assert not worker.is_alive() and not deadline.is_alive()
        assert not failures
        assert rf._timer is timer
        rf.session.cluster.connection_class.create_timer.assert_called_once()

    def test_timer_plan_wait_uses_current_page_deadline(self):
        rf = self.make_response_future(self.make_session())
        rf._timer = None
        rf._timer_plan_generation = 0
        rf._page_generation = 1
        rf._spec_execution_plan = Mock()
        factory = rf.session.cluster.connection_class.create_timer
        factory.reset_mock()
        clock = [rf._start_time + rf.timeout - 0.005]
        with patch('cassandra.cluster.time.time', side_effect=lambda: clock[0]):
            rf._start_timer(page_generation=1)
            delay, deadline = factory.call_args.args
            assert delay == pytest.approx(0.005, abs=1e-6)
            clock[0] += 0.006
            # The transport normally has a request by the time its deadline
            # expires; bypass the separate pre-send timeout backstop here.
            deadline(_attempts=3)
        assert isinstance(rf._final_exception, OperationTimedOut)
        factory.assert_called_once()
        rf._spec_execution_plan.next_execution.assert_not_called()

    def test_new_page_waits_for_speculative_plan_without_blocking_or_losing_deadline(self):
        rf, entered, release, failures, worker = self.make_blocked_speculative_timer()
        completed = Event()
        rf.send_request = Mock()

        def next_page():
            rf._set_final_result(None, page_generation=0)
            rf._paging_state = b'next'
            rf.start_fetching_next_page()

        paging = self.make_worker(next_page, failures, completed=completed, daemon=True)
        factory = rf.session.cluster.connection_class.create_timer
        try:
            worker.start()
            assert entered.wait(1)
            paging.start()
            assert completed.wait(1), 'new page waited for speculative plan'
            assert rf._page_generation == 1
            rf._spec_execution_plan.next_execution.assert_called_once()
            factory.assert_called_once()
            delay, deadline = factory.call_args.args
            assert delay > 0.01
            assert delay <= rf.timeout
            assert deadline.func == rf._on_timeout
            waiting_timer = rf._timer
            rf._start_timer(page_generation=1)
            factory.assert_called_once()
        finally:
            release.set()
            worker.join(5)
            if paging.ident is not None:
                paging.join(5)
        assert not worker.is_alive() and not paging.is_alive()
        assert not failures
        waiting_timer.cancel.assert_called_once()
        assert rf._timer is not waiting_timer
        assert rf._spec_execution_plan.next_execution.call_count == 2
        assert factory.call_count == 2
        assert factory.call_args.args[0] == 0.5

    def test_speculative_plan_exception_releases_timer_selection(self):
        rf = self.make_response_future(self.make_session())
        rf._timer = None
        factory = rf.session.cluster.connection_class.create_timer
        factory.reset_mock()
        rf._spec_execution_plan = Mock()
        rf._spec_execution_plan.next_execution.side_effect = [ValueError('plan failed'), 0.5]
        with pytest.raises(ValueError, match='plan failed'):
            rf._start_timer()
        rf._start_timer()
        factory.assert_called_once()
        assert rf._spec_execution_plan.next_execution.call_count == 2

    def test_no_deadline_page_waits_without_polling_then_selects_its_timer(self):
        for plan_fails in (False, True):
            with self.subTest(plan_fails=plan_fails):
                rf, entered, release, failures, worker = self.make_blocked_speculative_timer()
                rf.timeout = None
                rf.send_request = Mock()
                factory = rf.session.cluster.connection_class.create_timer
                next_execution = rf._spec_execution_plan.next_execution.side_effect

                def select_timer(host):
                    delay = next_execution(host)
                    if plan_fails and rf._spec_execution_plan.next_execution.call_count == 1:
                        raise ValueError('old page plan failed')
                    return delay

                rf._spec_execution_plan.next_execution.side_effect = select_timer
                try:
                    worker.start()
                    assert entered.wait(1)
                    rf._set_final_result(None, page_generation=0)
                    rf._paging_state = b'next'
                    rf.start_fetching_next_page()
                    assert rf._page_generation == 1
                    # Repeated contenders must neither allocate polling timers
                    # nor consume the custom plan while its old call is active.
                    rf._start_timer(page_generation=1)
                    rf._start_timer(page_generation=1)
                    factory.assert_not_called()
                    rf._spec_execution_plan.next_execution.assert_called_once()
                finally:
                    release.set()
                    worker.join(5)
                assert not worker.is_alive()
                assert len(failures) == int(plan_fails)
                if plan_fails:
                    assert str(failures[0]) == 'old page plan failed'
                assert rf._timer_plan_generation is None
                assert rf._spec_execution_plan.next_execution.call_count == 2
                factory.assert_called_once()
                delay, callback = factory.call_args.args
                assert delay == 0.5
                assert callback.keywords['page_generation'] == 1

    def test_no_deadline_plan_release_preserves_completion_or_competing_timer(self):
        for completed in (False, True):
            with self.subTest(completed=completed):
                rf, entered, release, failures, worker = self.make_blocked_speculative_timer()
                rf.timeout = None
                rf.send_request = Mock()
                factory = rf.session.cluster.connection_class.create_timer
                timer = Mock()
                try:
                    worker.start()
                    assert entered.wait(1)
                    rf._set_final_result(None, page_generation=0)
                    rf._paging_state = b'next'
                    rf.start_fetching_next_page()
                    factory.assert_not_called()
                    if completed:
                        rf._set_final_result(None, page_generation=1)
                    else:
                        with rf._callback_lock:
                            rf._timer = timer
                finally:
                    release.set()
                    worker.join(5)
                assert not worker.is_alive()
                assert not failures
                assert rf._timer_plan_generation is None
                rf._spec_execution_plan.next_execution.assert_called_once()
                factory.assert_not_called()
                if not completed:
                    assert rf._timer is timer

    def test_previous_page_timer_cannot_touch_next_page(self):
        for speculative in (False, True):
            with self.subTest(speculative=speculative):
                rf, (first, _), _ = self.make_failed_push_future(RetryPolicy())
                first.push.side_effect = None
                factory = rf.session.cluster.connection_class.create_timer
                if speculative:
                    rf._spec_execution_plan = Mock()
                    rf._spec_execution_plan.next_execution.return_value = 0.1
                    rf._timer = None
                    rf._start_timer()
                old_callback = factory.call_args.args[1]
                rf._query(self.host1)
                rf._set_final_result(None)
                rf._paging_state = b'next'
                rf._load_balancer.make_query_plan.return_value = [self.host2]
                rf.start_fetching_next_page()
                current_timer = rf._timer
                sent = list(rf.attempted_hosts)
                old_callback()
                assert rf._timer is current_timer
                assert rf.attempted_hosts == sent
                assert not rf._is_final()

    def test_prepare_overload_retries_without_a_consistency_field(self):
        rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
        first.push.side_effect = None
        rf.message = PrepareMessage(query=rf.query.query_string)
        assert rf.send_request()
        callback = first._requests.pop(rf._req_id)[0]
        callback(Mock(spec=OverloadedErrorMessage, info={}))
        assert not rf._is_final()
        scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
        args = scheduler.call_args.args
        assert args[-1] is _NOT_SET
        args[2](*args[3:])
        second.push.assert_called_once()
        assert rf._connection is second

    def test_none_retry_consistency_uses_the_failed_attempt(self):
        policy = Mock(spec=RetryPolicy)
        policy.on_request_error.side_effect = [
            (RetryPolicy.RETRY_NEXT_HOST, ConsistencyLevel.ONE),
            (RetryPolicy.RETRY_NEXT_HOST, None)]
        rf, connections, _ = self.make_failed_push_future(policy)
        connections[0].push.side_effect = None
        rf.message.consistency_level = ConsistencyLevel.QUORUM
        callbacks = []
        for host, connection in zip((self.host1, self.host2), connections):
            request_id = rf._query(host)
            callbacks.append(connection._requests.pop(request_id)[0])
        for callback in callbacks:
            callback(Mock(spec=OverloadedErrorMessage, info={}))
        calls = rf.session.cluster.scheduler.schedule_with_shutdown.call_args_list
        assert [c.args[-1] for c in calls] == [
            ConsistencyLevel.ONE, ConsistencyLevel.QUORUM]
        assert [c.args[1] for c in policy.on_request_error.call_args_list] == [
            ConsistencyLevel.QUORUM, ConsistencyLevel.QUORUM]

    def test_speculative_response_retry_keeps_main_attempt(self):
        for response in (ConnectionShutdown('lost'),
                         Mock(spec=OverloadedErrorMessage, info={})):
            with self.subTest(response=type(response).__name__):
                rf, (primary, speculative), _ = self.make_failed_push_future(
                    RetryPolicy())
                primary.push.side_effect = None
                assert rf.send_request()
                primary_id = rf._req_id
                primary_callback = primary._requests[primary_id][0]
                assert rf.send_request(error_no_hosts=False)
                callback = speculative._requests.pop(rf._req_id)[0]
                callback(response)
                scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
                args = scheduler.call_args.args
                assert args[-2] is False
                args[2](*args[3:])
                assert not rf._is_final()
                primary._requests.pop(primary_id)
                primary_callback(ResultMessage(kind=RESULT_KIND_VOID))
                assert rf._final_exception is None
                assert rf._event.is_set()

    def test_speculative_response_retry_preserves_push_classification(self):
        policy = Mock(spec=RetryPolicy)

        def retry_overload(query, consistency, error, retry_num):
            decision = (RetryPolicy.RETRY if
                        isinstance(error, OverloadedErrorMessage) else
                        RetryPolicy.RETHROW)
            return decision, None

        policy.on_request_error.side_effect = retry_overload
        rf, (primary, speculative), _ = self.make_failed_push_future(policy)
        fail_push = primary.push.side_effect
        primary.push.side_effect = None
        assert rf.send_request()
        primary_id = rf._req_id
        primary_callback = primary._requests[primary_id][0]
        rf._on_speculative_execute()
        callback = speculative._requests.pop(rf._req_id)[0]
        callback(Mock(spec=OverloadedErrorMessage, info={}))
        scheduled = rf.session.cluster.scheduler.schedule_with_shutdown
        args = scheduled.call_args.args
        speculative.push.side_effect = fail_push
        args[2](*args[3:])

        policy.on_request_error.assert_called_once()
        assert not rf._is_final()
        assert not primary.is_defunct
        primary._requests.pop(primary_id)
        primary_callback(ResultMessage(kind=RESULT_KIND_VOID))
        assert rf._final_exception is None
        assert rf._event.is_set()
        assert primary.in_flight == speculative.in_flight == 0

    def test_stale_retry_does_not_consume_next_page_hosts(self):
        rf, (_, second), _ = self.make_failed_push_future(RetryPolicy())
        rf._page_generation = 1
        rf.query_plan = iter([self.host2])
        assert rf.send_request(page_generation=0)
        assert next(rf.query_plan) is self.host2
        second.push.assert_not_called()

    def test_old_retry_preserves_next_pages_control_timeout_ownership(self):
        entered, release, advanced = Event(), Event(), Event()
        failures = []
        retry = advancing = None

        class ObservedFuture(ResponseFuture):
            def __getattribute__(self, name):
                value = super().__getattribute__(name)
                if (name == '_control_connection_query_attempted' and
                        current_thread() is retry and not entered.is_set()):
                    entered.set()
                    if not release.wait(5):
                        raise RuntimeError('retry flag read was not released')
                return value

        session = self._make_fallback_session()
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        control = session.cluster.control_connection
        control._connection = connection

        connection.send_msg.side_effect = partial(self.record_request, connection)
        with patch(__name__ + '.ResponseFuture', ObservedFuture):
            rf = self.make_response_future(session)
        rf.send_request()
        rf._retry(False, None, self.host1, 0, page_generation=0)
        scheduled = session.cluster.scheduler.schedule_with_shutdown.call_args.args
        callback_lock = rf._callback_lock
        observed_advance = []

        class ObservedCallbackLock:
            def __enter__(self):
                if current_thread() is advancing and not observed_advance:
                    observed_advance.append(True)
                    if callback_lock.acquire(False):
                        return self
                    release.set()
                callback_lock.acquire()
                return self

            def __exit__(self, *exc):
                callback_lock.release()

        send_request = rf.send_request

        def send_after_advance(*args, **kwargs):
            if current_thread() is retry and not advanced.wait(5):
                raise RuntimeError('next page was not admitted')
            return send_request(*args, **kwargs)

        def advance_page():
            try:
                response = self.make_mock_response(['value'], [(1,)])
                response.paging_state = b'next'
                connection._requests.pop(7)[0](response)
                rf.start_fetching_next_page()
            except Exception as exc:
                failures.append(exc)
            finally:
                advanced.set()
                release.set()

        rf._callback_lock = ObservedCallbackLock()
        retry = self.make_worker(partial(scheduled[2], *scheduled[3:]), failures)
        advancing = Thread(target=advance_page)
        with patch.object(rf, 'send_request', side_effect=send_after_advance):
            retry.start()
            try:
                assert entered.wait(5)
                advancing.start()
                assert advanced.wait(5)
            finally:
                advanced.set()
                release.set()
                retry.join(5)
                if advancing.ident is not None:
                    advancing.join(5)
        assert not retry.is_alive() and not advancing.is_alive()
        assert not failures
        assert rf._page_generation == 1
        assert connection.send_msg.call_count == 2
        assert control._application_requests_in_flight == 1
        rf._on_timeout(_attempts=3, page_generation=1)
        assert isinstance(rf._final_exception, OperationTimedOut)
        assert control._application_requests_in_flight == 0
        assert not rf._control_connection_requests
        assert (connection, 8) in control._application_orphaned_requests
        late_callback = connection._requests.pop(8)[0]
        with connection.lock:
            connection.in_flight -= 1
            connection.orphaned_request_ids.remove(8)
        late_callback(ResultMessage(kind=RESULT_KIND_VOID))
        assert connection.in_flight == 0
        assert not control._application_orphaned_requests

    def test_control_retry_keeps_consistency_through_internal_use(self):
        for keyspace in (None, 'ks'):
            with self.subTest(keyspace=keyspace):
                session = self._make_fallback_session(keyspace=keyspace)
                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection
                rf = self.make_response_future(session)
                rf._retry(False, ConsistencyLevel.QUORUM, self.host1, 0)
                args = session.cluster.scheduler.schedule_with_shutdown.call_args.args
                rf.message.consistency_level = ConsistencyLevel.ONE
                args[2](*args[3:])
                if keyspace:
                    connection.send_msg.call_args.kwargs['cb'](
                        Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                             new_keyspace=keyspace))
                message = connection.send_msg.call_args.args[0]
                assert message.query == rf.message.query
                assert message.consistency_level == ConsistencyLevel.QUORUM

    def test_exhausted_plan_checks_deadline_before_fallback(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        rf._start_time -= rf.timeout + 1
        assert rf.send_request()
        assert isinstance(rf._final_exception, OperationTimedOut)
        connection.send_msg.assert_not_called()

    def test_control_error_response_keeps_attempt_consistency(self):
        for keyspace in (None, 'ks'):
            for response in (ConnectionShutdown('lost'),
                             Mock(spec=OverloadedErrorMessage, info={})):
                with self.subTest(keyspace=keyspace, response=type(response)):
                    session = self._make_fallback_session(keyspace=keyspace)
                    connection = self.make_control_connection()
                    session.cluster.control_connection._connection = connection
                    rf = self.make_response_future(session)
                    policy = Mock(spec=RetryPolicy)
                    policy.on_request_error.return_value = (
                        RetryPolicy.RETRY_NEXT_HOST, None)
                    rf._retry_policy = policy
                    rf.send_request(page_generation=0,
                                    consistency_level=ConsistencyLevel.QUORUM)
                    if keyspace:
                        connection.send_msg.call_args.kwargs['cb'](
                            Mock(spec=ResultMessage,
                                 kind=RESULT_KIND_SET_KEYSPACE,
                                 new_keyspace=keyspace))
                    callback = connection.send_msg.call_args.kwargs['cb']
                    callback(response)
                    assert policy.on_request_error.call_args.args[1] == \
                        ConsistencyLevel.QUORUM
                    scheduler = session.cluster.scheduler
                    scheduled = scheduler.schedule_with_shutdown
                    assert scheduled.call_args.args[-1] == \
                        ConsistencyLevel.QUORUM

    def test_control_retry_rechecks_page_after_borrow_and_use(self):
        for phase in ('borrow', 'use'):
            with self.subTest(phase=phase):
                session = self._make_fallback_session(
                    keyspace='ks' if phase == 'use' else None)
                connection = self.make_control_connection()
                control = session.cluster.control_connection
                control._connection = connection
                rf = self.make_response_future(session)

                def advance_page():
                    rf._set_final_result(None)
                    rf._paging_state = b'next'
                    with patch.object(rf, 'send_request', return_value=True):
                        rf.start_fetching_next_page()
                    rf._req_id = 99

                borrow = rf._borrow_control_connection

                def borrow_then_advance(conn):
                    request_id = borrow(conn)
                    advance_page()
                    return request_id

                if phase == 'borrow':
                    with patch.object(rf, '_borrow_control_connection',
                                      side_effect=borrow_then_advance):
                        rf.send_request(
                            page_generation=0,
                            consistency_level=ConsistencyLevel.QUORUM)
                else:
                    rf.send_request(page_generation=0,
                                    consistency_level=ConsistencyLevel.QUORUM)
                    callback = connection.send_msg.call_args.kwargs['cb']
                    advance_page()
                    callback(Mock(spec=ResultMessage,
                                  kind=RESULT_KIND_SET_KEYSPACE,
                                  new_keyspace='ks'))
                assert connection.send_msg.call_count == (phase == 'use')
                assert not rf._is_final()
                assert not rf._event.is_set()
                assert rf._req_id == 99
                assert connection.in_flight == 0
                assert control._application_requests_in_flight == 0
                assert not control._application_internal_keyspace_changes

    def test_internal_use_retry_submission_handles_shutdown(self):
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=1) as executor:
            pass
        for owner in ('session', 'cluster', 'active'):
            with self.subTest(owner=owner):
                session = self._make_fallback_session(keyspace='ks')
                connection = self.make_control_connection()
                control = session.cluster.control_connection
                control._connection = connection
                session.cluster.executor = executor
                session.submit.side_effect = partial(Session.submit, session)
                query = SimpleStatement('SELECT * FROM foo')
                rf = ResponseFuture(
                    session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                    query, None)
                assert rf.send_request()
                assert not rf._plan_exhausted
                if owner != 'active':
                    target = session if owner == 'session' else session.cluster
                    target.is_shutdown = True
                callback = connection.send_msg.call_args.kwargs['cb']
                if owner == 'active':
                    with self.assertRaises(RuntimeError):
                        callback(ConnectionShutdown('USE connection lost'))
                    assert not rf._is_final()
                else:
                    callback(ConnectionShutdown('USE connection lost'))
                    assert rf._event.wait(1)
                    with self.assertRaises(ConnectionShutdown):
                        rf.result()
                session.submit.assert_called_once()
                assert connection.send_msg.call_count == 1
                assert not rf._pending_attempts
                assert connection.in_flight == control._application_requests_in_flight == 0
                assert not control._application_internal_keyspace_changes

    def test_fallback_rejects_unusable_transport_before_encoding(self):
        for state in ('busy', 'closed', 'defunct'):
            with self.subTest(state=state):
                session = self._make_fallback_session()
                connection = Connection(DefaultEndPoint('127.0.0.3'),
                                        is_control_connection=True)
                connection.push = Mock()
                if state == 'busy':
                    connection._socket_writable = False
                elif state == 'closed':
                    connection.is_closed = True
                    connection.last_error = ValueError('server closed connection')
                else:
                    connection.is_defunct = True
                    connection.last_error = ValueError('retired')
                control = session.cluster.control_connection
                control._connection = connection
                rf = self.make_response_future(session)
                rf._protocol_handler = Mock(wraps=ProtocolHandler)
                assert rf._query_control_connection(host=self.host1) is None
                expected = ConnectionBusy if state == 'busy' else ConnectionShutdown
                assert isinstance(rf._errors[self.host1], expected)
                if state != 'busy':
                    assert str(rf._errors[self.host1]).endswith(
                        ': %s' % connection.last_error)
                rf._protocol_handler.encode_message.assert_not_called()
                connection.push.assert_not_called()
                assert connection.in_flight == control._application_requests_in_flight == 0
                assert not connection._requests
                assert not rf._control_connection_requests
                assert not rf._pending_attempts

    def test_failed_internal_use_keeps_retry_context(self):
        for advance in (False, True):
            with self.subTest(advance=advance):
                session = self._make_fallback_session(keyspace='ks')
                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection
                rf = self.make_response_future(session)
                rf.send_request(page_generation=0,
                                consistency_level=ConsistencyLevel.QUORUM)
                callback = connection.send_msg.call_args.kwargs['cb']
                callback(ConnectionShutdown('USE connection lost'))
                submitted = session.submit.call_args.args
                assert submitted[5:] == (0, True, ConsistencyLevel.QUORUM)
                if advance:
                    rf._set_final_result(None)
                    rf._paging_state = b'next'
                    with patch.object(rf, 'send_request', return_value=True):
                        rf.start_fetching_next_page()
                submitted[0](*submitted[1:])
                if advance:
                    assert connection.send_msg.call_count == 1
                    assert not rf._is_final()
                else:
                    connection.send_msg.call_args.kwargs['cb'](
                        Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                             new_keyspace='ks'))
                    message = connection.send_msg.call_args.args[0]
                    assert message.consistency_level == ConsistencyLevel.QUORUM

    def test_stale_internal_use_handoff_does_not_count_as_new_page_work(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        rf.timeout = None
        rf.send_request(page_generation=0)
        callback = connection.send_msg.call_args.kwargs['cb']
        submit = rf._submit_attempt

        def advance_before_submission(*args, **kwargs):
            rf._set_final_result(None)
            rf._paging_state = b'next'
            with patch.object(rf, 'send_request', return_value=True):
                rf.start_fetching_next_page()
            submit(*args, **kwargs)

        with patch.object(rf, '_submit_attempt', side_effect=advance_before_submission):
            callback(ConnectionShutdown('old USE failed'))
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Disabled
        rf.query_plan = iter(())
        rf.send_request()
        assert rf._page_generation == 1
        assert isinstance(rf._final_exception, NoHostAvailable)
        session.submit.assert_not_called()

    def test_completion_latency_uses_completed_pages_start_time(self):
        for exceptional in (False, True):
            with self.subTest(exceptional=exceptional):
                rf = self.make_response_future(self.make_session())
                rf._metrics = Mock()
                clock = [100.0]
                rf._start_time = clock[0]

                def advance_page():
                    assert rf._event.is_set()
                    clock[0] = 110.0
                    rf._paging_state = b'next'
                    with patch.object(rf, 'send_request', return_value=True):
                        rf.start_fetching_next_page()

                clock[0] = 105.0
                with patch.object(
                        rf._timer, 'cancel',
                        side_effect=advance_page), \
                        patch('cassandra.cluster.time.time',
                              side_effect=lambda: clock[0]):
                    if exceptional:
                        rf._set_final_exception(ValueError('old page'),
                                                page_generation=0)
                    else:
                        rf._set_final_result(None, page_generation=0)
                rf._metrics.request_timer.addValue.assert_called_once_with(5.0)

    def test_control_deadline_expiring_during_internal_use(self):
        session = self._make_fallback_session(keyspace='ks')
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        rf = self.make_response_future(session)
        assert rf.send_request()
        callback = connection.send_msg.call_args.kwargs['cb']
        rf._start_time -= rf.timeout + 1
        callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                      new_keyspace='ks'))
        assert connection.send_msg.call_count == 1
        assert isinstance(rf._final_exception, OperationTimedOut)

    def test_stale_timeout_does_not_orphan_control_next_page(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection

        connection.send_msg.side_effect = partial(self.record_request, connection)
        rf = self.make_response_future(session)
        assert rf.send_request()
        orphan = rf._orphan_control_connection_request

        def advance_then_orphan(*args, **kwargs):
            request_id = rf._req_id
            callback = connection._requests.pop(request_id)[0]
            callback(self.make_mock_response(['v'], [(1,)]))
            rf._paging_state = b'next'
            connection.get_request_id.return_value = request_id
            rf.start_fetching_next_page()
            return orphan(*args, **kwargs)

        with patch.object(rf, '_orphan_control_connection_request',
                          side_effect=advance_then_orphan):
            rf._on_timeout()
        assert not rf._is_final()
        assert rf._req_id not in connection.orphaned_request_ids
        assert session.cluster.control_connection._application_requests_in_flight == 1
        callback = connection._requests.pop(rf._req_id)[0]
        callback(self.make_mock_response(['v'], [(2,)]))
        assert rf._final_exception is None

    def test_page_transition_waits_until_send_is_encoded(self):
        rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
        first.push.side_effect = None
        encoding, release, page_contended = Event(), Event(), Event()
        encoded_pages, failures = [], []
        rf._protocol_handler = Mock(wraps=ProtocolHandler)

        def encode(message, *args, **kwargs):
            if not encoding.is_set():
                encoding.set()
                assert release.wait(5)
            encoded_pages.append(message.paging_state)
            return ProtocolHandler.encode_message(message, *args, **kwargs)

        rf._protocol_handler.encode_message.side_effect = encode

        admission = rf._send_admission_lock

        class ObservedAdmission:
            def __enter__(self):
                if current_thread() is advancing and not page_contended.is_set():
                    acquired = admission.acquire(blocking=False)
                    if acquired:
                        admission.release()
                        raise AssertionError('page admission overtook encoding')
                    page_contended.set()
                admission.acquire()

            def __exit__(self, *args):
                admission.release()

        rf._send_admission_lock = ObservedAdmission()

        def send():
            assert rf._query(self.host1) is not None

        def advance():
            rf._set_final_result(None)
            rf._paging_state = b'next'
            rf._load_balancer.make_query_plan.return_value = [self.host2]
            rf.start_fetching_next_page()

        sending = self.make_worker(send, failures, daemon=True)
        advancing = self.make_worker(advance, failures, daemon=True)
        sending.start()
        try:
            assert encoding.wait(5)
            advancing.start()
            assert page_contended.wait(5)
        finally:
            release.set()
            sending.join(5)
            if advancing.ident is not None:
                advancing.join(5)
        assert not sending.is_alive() and not advancing.is_alive()
        assert not failures
        assert encoded_pages == [None, b'next']
        assert rf._connection is second
        assert rf._req_id in second._requests
        assert not rf._event.is_set()

    def test_response_policy_cannot_affect_next_page(self):
        for decision in (RetryPolicy.IGNORE, RetryPolicy.RETHROW,
                         RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST, 'raise'):
            with self.subTest(decision=decision):
                policy = Mock(spec=RetryPolicy)
                rf, (first, second), _ = self.make_failed_push_future(policy)
                first.push.side_effect = None
                request_id = rf._query(self.host1)
                callback = first._requests.pop(request_id)[0]

                def advance_in_policy(*args, **kwargs):
                    rf._set_final_result(None)
                    rf._paging_state = b'next'
                    rf._load_balancer.make_query_plan.return_value = [self.host2]
                    rf.start_fetching_next_page()
                    if decision == 'raise':
                        raise ValueError('old policy')
                    return decision, ConsistencyLevel.QUORUM

                policy.on_request_error.side_effect = advance_in_policy
                callback(ConnectionShutdown('old page'))
                assert not rf._is_final()
                assert not rf._event.is_set()
                assert rf._connection is second
                assert rf._query_retries == 0
                assert rf.message.consistency_level == ConsistencyLevel.ONE
                rf.session.cluster.scheduler.schedule_with_shutdown.assert_not_called()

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

    def test_failed_push_coalesces_shared_connection_retry(self):
        for deferred_callbacks in (False, True):
            with self.subTest(deferred_callbacks=deferred_callbacks):
                policy = Mock(spec=RetryPolicy)
                policy.on_request_error.return_value = (
                    RetryPolicy.RETRY_NEXT_HOST, ConsistencyLevel.QUORUM, 0.5)
                rf, (first, second), queued = self.make_failed_push_future(
                    policy, is_idempotent=True)
                failed_push = first.push.side_effect
                first.push.side_effect = None
                assert rf._query(self.host1) is not None
                first.push.side_effect = failed_push
                rf.query_plan = iter((self.host1, self.host2))

                with patch('cassandra.connection.Thread') as callback_thread:
                    if deferred_callbacks:
                        # Process another request first, leaving this future's
                        # outstanding attempt for the background batch.
                        first._requests[100] = (Mock(), None, None)
                    with patch.object(Connection, 'CALLBACK_ERR_THREAD_THRESHOLD', 0):
                        assert rf.send_request()
                    if deferred_callbacks:
                        callback_thread.assert_called_once()
                        callback_thread.call_args.kwargs['target']()
                    else:
                        callback_thread.assert_not_called()

                assert queued
                assert first.in_flight == 0
                assert not first._requests
                assert not first.orphaned_request_ids
                policy.on_request_error.assert_called_once_with(
                    rf.query, ConsistencyLevel.ONE,
                    error=first.last_error, retry_num=0)
                scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
                scheduler.assert_called_once_with(
                    0.5, ANY, rf._run_attempt, ANY, rf._retry_task, False,
                    self.host1, rf._page_generation, True,
                    rf.message.consistency_level)
                assert rf._query_retries == 1
                second.push.assert_not_called()
                args = scheduler.call_args.args
                args[2](*args[3:])
                second.push.assert_called_once()
                assert rf.message.consistency_level == ConsistencyLevel.QUORUM

    def test_connection_shutdown_coalesces_outstanding_attempts(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        assert rf._query(self.host1) is not None
        assert rf._query(self.host1) is not None

        first.defunct(ConnectionShutdown('connection lost'))

        policy.on_request_error.assert_called_once()
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once()
        assert rf._query_retries == 1
        assert first.in_flight == 0
        assert not first._requests
        second.push.assert_not_called()

    def test_failed_push_preserves_another_attempts_connection_claim(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy)
        failed_push = first.push.side_effect
        first.push.side_effect = None
        request_id = rf._query(self.host1)
        callback = first._requests.pop(request_id)[0]

        # A sibling callback has already won ownership when this push fails.
        # Deliver it after borrowing the second stream, before raising the
        # push error, to keep the ordering deterministic.
        def fail_after_sibling_callback(data):
            callback(ConnectionShutdown('connection lost'))
            failed_push(data)

        first.push.side_effect = fail_after_sibling_callback
        assert rf._query(self.host1) is _NOT_SET

        assert queued
        policy.on_request_error.assert_called_once()
        assert isinstance(policy.on_request_error.call_args.kwargs['error'],
                          ConnectionShutdown)
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once()
        assert rf._query_retries == 1
        assert first.in_flight == 0
        assert not first._requests
        second.push.assert_not_called()

    def test_concurrent_connection_errors_schedule_one_retry(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, _), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        assert rf._query(self.host1) is not None
        assert rf._query(self.host1) is not None
        callbacks = [request[0] for request in first._requests.values()]
        first._requests.clear()
        barrier = Barrier(3)

        def fail(callback):
            barrier.wait(5)
            callback(ConnectionShutdown('connection lost'))

        threads = [Thread(target=fail, args=(callback,), daemon=True)
                   for callback in callbacks]
        for thread in threads:
            thread.start()
        try:
            barrier.wait(5)
        finally:
            for thread in threads:
                thread.join(5)
        assert all(not thread.is_alive() for thread in threads)

        policy.on_request_error.assert_called_once()
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once()
        assert first.in_flight == 0

    def test_connection_error_retires_callback_connection(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        request_id = rf._query(self.host1)
        assert request_id is not None
        assert rf._query(self.host2) is not None
        callback = first._requests.pop(request_id)[0]

        callback(ConnectionException('first connection failed'))

        assert first.is_defunct
        assert not second.is_defunct
        assert first.in_flight == 0
        assert second.in_flight == 1
        policy.on_request_error.assert_called_once()
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once()

    def test_connection_failures_retry_independently(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        assert rf._query(self.host1) is not None
        assert rf._query(self.host2) is not None

        first.defunct(ConnectionShutdown('first connection lost'))
        second.defunct(ConnectionShutdown('second connection lost'))

        assert policy.on_request_error.call_count == 2
        assert rf.session.cluster.scheduler.schedule_with_shutdown.call_count == 2
        assert rf._query_retries == 2
        assert first.in_flight == second.in_flight == 0

    def test_shared_connection_failure_retries_each_future(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, _), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        message = QueryMessage(query=rf.query.query_string,
                               consistency_level=ConsistencyLevel.ONE)
        other = ResponseFuture(rf.session, message, rf.query, 10,
                               retry_policy=policy)
        assert rf._query(self.host1) is not None
        assert other._query(self.host1) is not None

        first.defunct(ConnectionShutdown('connection lost'))

        assert policy.on_request_error.call_count == 2
        assert rf.session.cluster.scheduler.schedule_with_shutdown.call_count == 2
        assert rf._query_retries == other._query_retries == 1
        assert first.in_flight == 0

    def test_late_connection_error_does_not_affect_next_page(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        assert rf._query(self.host1) is not None
        assert rf._query(self.host1) is not None
        with patch('cassandra.connection.Thread') as callback_thread:
            with patch.object(Connection, 'CALLBACK_ERR_THREAD_THRESHOLD', 0):
                first.defunct(ConnectionShutdown('connection lost'))
            finish_callbacks = callback_thread.call_args.kwargs['target']

        assert rf._query(self.host2) is not None
        callback = next(iter(second._requests.values()))[0]
        second._requests.clear()
        callback(ResultMessage(kind=RESULT_KIND_VOID))
        rf._paging_state = b'next-page'
        rf._load_balancer.make_query_plan.return_value = [self.host2]
        rf.start_fetching_next_page()

        finish_callbacks()
        policy.on_request_error.assert_called_once()
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once()
        assert rf._query_retries == 1
        second.defunct(ConnectionShutdown('current-page error'))

        assert policy.on_request_error.call_count == 2
        assert rf.session.cluster.scheduler.schedule_with_shutdown.call_count == 2
        assert rf._query_retries == 2
        assert first.in_flight == second.in_flight == 0

    def test_connection_error_claim_resets_on_next_page(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), _ = self.make_failed_push_future(policy)
        first.push.side_effect = None
        request_id = rf._query(self.host1)
        callback = first._requests.pop(request_id)[0]
        # Inject the error callback without closing the transport so the same
        # connection object can exercise ownership on both pages.
        callback(ConnectionShutdown('first-page error'))
        policy.on_request_error.assert_called_once()

        request_id = rf._query(self.host2)
        callback = second._requests.pop(request_id)[0]
        callback(ResultMessage(kind=RESULT_KIND_VOID))
        rf._paging_state = b'next-page'
        rf._load_balancer.make_query_plan.return_value = [self.host1]
        rf.start_fetching_next_page()
        callback = next(iter(first._requests.values()))[0]
        first._requests.clear()
        callback(ConnectionShutdown('second-page error'))

        assert policy.on_request_error.call_count == 2
        assert rf.session.cluster.scheduler.schedule_with_shutdown.call_count == 2
        assert rf._query_retries == 2
        assert first.in_flight == second.in_flight == 0

    def test_stale_failed_push_does_not_claim_current_page(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), queued = self.make_failed_push_future(policy)
        failed_push = first.push.side_effect

        def fail_after_page_advance(data):
            rf._set_final_result(None)
            rf._paging_state = b'next-page'
            rf._load_balancer.make_query_plan.return_value = [self.host2]
            rf.start_fetching_next_page()
            failed_push(data)

        first.push.side_effect = fail_after_page_advance
        assert rf._query(self.host1) is _NOT_SET

        assert queued
        policy.on_request_error.assert_not_called()
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_not_called()
        assert rf._query_retries == 0
        assert rf._connection is second
        assert rf._req_id in second._requests
        assert first.in_flight == 0
        assert second.in_flight == 1
        # A stale push must not consume this connection's current-page claim.
        assert rf._claim_connection_error(first, rf._page_generation)

    def test_query_binds_current_page_after_borrowing_connection(self):
        rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
        first.push.side_effect = None
        pool = rf.session._pools[self.host1]
        borrow = pool.borrow_connection.side_effect

        def borrow_after_page_advance(**kwargs):
            rf._set_final_result(None)
            rf._paging_state = b'next-page'
            rf._load_balancer.make_query_plan.return_value = [self.host2]
            rf.start_fetching_next_page()
            return borrow(**kwargs)

        pool.borrow_connection.side_effect = borrow_after_page_advance
        request_id = rf._query(self.host1)
        callback = first._requests.pop(request_id)[0]
        callback(ResultMessage(kind=RESULT_KIND_VOID))

        # This attempt encoded the current page, so its response must be able
        # to complete that page even if borrowing began on the previous page.
        assert rf._is_final()
        assert rf._final_exception is None
        assert first.in_flight == 0
        assert second.in_flight == 1

    def test_failed_speculative_push_enforces_deadline(self):
        policy = Mock(spec=RetryPolicy)
        rf, (first, second), _ = self.make_failed_push_future(policy)
        request_id = rf._query(self.host2)
        failed_push = first.push.side_effect
        clock = [rf._start_time]

        def expire_during_push(data):
            clock[0] += rf.timeout + 1
            failed_push(data)

        first.push.side_effect = expire_during_push
        with patch('cassandra.cluster.time.time',
                   side_effect=lambda: clock[0]):
            rf._on_speculative_execute()

        assert isinstance(rf._final_exception, OperationTimedOut)
        policy.on_request_error.assert_not_called()
        assert first.in_flight == 0
        assert not first._requests
        assert request_id not in second._requests
        assert request_id in second.orphaned_request_ids

    def test_failed_push_policy_cannot_exceed_deadline(self):
        for decision in (RetryPolicy.IGNORE, 'raise'):
            with self.subTest(decision=decision):
                policy = Mock(spec=RetryPolicy)
                rf, (first, second), _ = self.make_failed_push_future(policy)
                request_id = rf._query(self.host2)
                clock = [rf._start_time]

                def expire_during_policy(*args, **kwargs):
                    clock[0] += rf.timeout + 1
                    if decision == 'raise':
                        raise ValueError('policy failed after deadline')
                    return decision, None

                policy.on_request_error.side_effect = expire_during_policy
                with patch('cassandra.cluster.time.time',
                           side_effect=lambda: clock[0]):
                    rf._query(self.host1, error_no_hosts=False)

                assert isinstance(rf._final_exception, OperationTimedOut)
                assert first.in_flight == 0
                assert not first._requests
                assert request_id not in second._requests
                assert request_id in second.orphaned_request_ids

    def test_failed_push_uses_encoded_consistency(self):
        policy = Mock(spec=RetryPolicy)
        policy.on_request_error.side_effect = [
            (RetryPolicy.RETRY_NEXT_HOST, ConsistencyLevel.QUORUM),
            (RetryPolicy.RETHROW, None)]
        rf, (first, second), _ = self.make_failed_push_future(policy)
        encoded_consistency = []

        def encode(message, *args, **kwargs):
            encoded_consistency.append(message.consistency_level)
            return ProtocolHandler.encode_message(message, *args, **kwargs)

        rf._protocol_handler = Mock(wraps=ProtocolHandler)
        rf._protocol_handler.encode_message.side_effect = encode
        request_id = rf._query(self.host2)
        callback = second._requests.pop(request_id)[0]
        failed_push = first.push.side_effect

        def fail_after_other_attempt(data):
            callback(ConnectionShutdown('other connection failed'))
            failed_push(data)

        first.push.side_effect = fail_after_other_attempt
        assert rf._query(self.host1) is _NOT_SET

        assert encoded_consistency == [ConsistencyLevel.ONE] * 2
        assert rf.message.consistency_level == ConsistencyLevel.QUORUM
        assert [call.args[1] for call in
                policy.on_request_error.call_args_list] == encoded_consistency
        assert first.in_flight == second.in_flight == 0

    def test_failed_push_policy_cannot_affect_next_page(self):
        for decision in (RetryPolicy.IGNORE, RetryPolicy.RETHROW,
                         RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST,
                         'raise'):
            with self.subTest(decision=decision):
                policy = Mock(spec=RetryPolicy)
                rf, (first, second), _ = self.make_failed_push_future(policy)
                page_timer = Mock()

                def advance_page(*args, **kwargs):
                    rf._set_final_result(None)
                    rf._paging_state = b'next-page'
                    rf._load_balancer.make_query_plan.return_value = [
                        self.host2]
                    rf.start_fetching_next_page()
                    rf._timer = page_timer
                    if decision == 'raise':
                        raise ValueError('previous-page policy failed')
                    return decision, ConsistencyLevel.QUORUM

                policy.on_request_error.side_effect = advance_page
                assert rf._query(self.host1) is _NOT_SET

                assert not rf._event.is_set()
                assert rf._final_exception is None
                assert rf._final_result is _NOT_SET
                assert rf._query_retries == 0
                assert rf.message.consistency_level == ConsistencyLevel.ONE
                assert rf._connection is second
                assert rf._req_id in second._requests
                assert first.in_flight == 0
                assert second.in_flight == 1
                page_timer.cancel.assert_not_called()
                scheduler = rf.session.cluster.scheduler
                scheduler.schedule_with_shutdown.assert_not_called()

    def test_failed_push_decision_rechecks_page_before_state_changes(self):
        for decision in (RetryPolicy.IGNORE, RetryPolicy.RETHROW,
                         RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST,
                         'raise'):
            with self.subTest(decision=decision):
                policy = Mock(spec=RetryPolicy)
                if decision == 'raise':
                    policy.on_request_error.side_effect = ValueError('policy')
                else:
                    policy.on_request_error.return_value = (
                        decision, ConsistencyLevel.QUORUM)
                rf, (first, second), _ = self.make_failed_push_future(policy)
                finish_first_page = rf._set_final_result
                if decision == RetryPolicy.IGNORE:
                    method = '_set_final_result'
                elif decision in (RetryPolicy.RETHROW, 'raise'):
                    method = '_set_final_exception'
                else:
                    method = '_retry'
                apply_decision = getattr(rf, method)
                page_timer = Mock()

                def advance_before_applying(*args, **kwargs):
                    finish_first_page(None)
                    rf._paging_state = b'next-page'
                    rf._load_balancer.make_query_plan.return_value = [
                        self.host2]
                    rf.start_fetching_next_page()
                    rf._timer = page_timer
                    apply_decision(*args, **kwargs)

                with patch.object(rf, method,
                                  side_effect=advance_before_applying):
                    assert rf._query(self.host1) is _NOT_SET

                assert not rf._event.is_set()
                assert rf._final_exception is None
                assert rf._final_result is _NOT_SET
                assert rf.message.consistency_level == ConsistencyLevel.ONE
                assert rf._connection is second
                assert rf._req_id in second._requests
                assert first.in_flight == 0
                assert second.in_flight == 1
                page_timer.cancel.assert_not_called()
                scheduler = rf.session.cluster.scheduler
                scheduler.schedule_with_shutdown.assert_not_called()

    def test_failed_speculative_push_preserves_main_attempt(self):
        policy = Mock(wraps=RetryPolicy())
        rf, (first, second), _ = self.make_failed_push_future(policy)
        request_id = rf._query(self.host2)
        callback = second._requests[request_id][0]
        rf.query_plan = iter([self.host1])
        rf._fallback_to_control_connection = Mock(return_value=False)

        rf._on_speculative_execute()
        scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
        scheduler.assert_not_called()
        policy.on_request_error.assert_not_called()

        assert not rf._event.is_set()
        assert rf._final_exception is None
        rf._fallback_to_control_connection.assert_not_called()
        second._requests.pop(request_id)
        callback(ResultMessage(kind=RESULT_KIND_VOID))
        assert rf._event.is_set()
        assert rf._final_exception is None
        assert first.in_flight == second.in_flight == 0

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
                    0.5, ANY, rf._run_attempt, ANY, rf._retry_task,
                    decision == RetryPolicy.RETRY,
                    self.host1, rf._page_generation, True,
                    rf.message.consistency_level)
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
        rf, (first, second), queued = self.make_failed_push_future(policy)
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
            0, ANY, rf._run_attempt, ANY, rf._retry_task, False,
            self.host1, rf._page_generation, True, rf.message.consistency_level)
        second.push.assert_called_once()
        assert rf._connection is second
        assert rf._req_id == 17
        assert 17 in second._requests

    def test_failed_push_default_policy_schedules_next_host(self):
        rf, (first, second), queued = self.make_failed_push_future(
            RetryPolicy())
        assert rf.send_request()
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            0, ANY, rf._run_attempt, ANY, rf._retry_task, False,
            self.host1, rf._page_generation, True, rf.message.consistency_level)
        second.push.assert_not_called()

    def test_queued_retry_completes_when_shutdown_prevents_send(self):
        for owner in ('session', 'cluster'):
            for busy_plan in (False, True):
                with self.subTest(owner=owner, busy_plan=busy_plan):
                    rf, (first, second), _ = self.make_failed_push_future(
                        RetryPolicy())
                    rf.timeout = None
                    assert rf.send_request()
                    assert first.in_flight == 0
                    scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
                    args = scheduler.call_args.args
                    token = args[3]
                    assert token[0] == rf._page_generation
                    assert rf._pending_attempts == {token}
                    target = rf.session if owner == 'session' else rf.session.cluster
                    target.is_shutdown = True
                    if busy_plan:
                        rf._query_plan_lock.acquire()
                    finished = Event()
                    failures = []

                    retry = self.make_worker(
                        partial(args[2], *args[3:]), failures, completed=finished, daemon=True)
                    retry.start()
                    try:
                        assert finished.wait(1), (
                            'shutdown retry waited for query-plan lock')
                    finally:
                        if busy_plan:
                            rf._query_plan_lock.release()
                        retry.join(5)
                    assert not retry.is_alive()
                    assert not failures
                    assert rf._event.wait(1)
                    with self.assertRaises(ConnectionShutdown):
                        rf.result()
                    assert not rf._pending_attempts
                    second.push.assert_not_called()

    def test_rejected_retry_completes_without_retaining_pending_work(self):
        rf, (first, second), _ = self.make_failed_push_future(RetryPolicy())
        failure = RuntimeError('retry scheduler rejected work')
        scheduler = rf.session.cluster.scheduler.schedule_with_shutdown
        scheduler.side_effect = failure

        assert rf.send_request()
        assert rf._event.is_set()
        with self.assertRaises(RuntimeError) as raised:
            rf.result()
        assert raised.exception is failure
        assert not rf._pending_attempts
        assert first.in_flight == 0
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
        session.submit.assert_called_once_with(
            rf._run_attempt, ANY, ANY, ANY, rf, connection, **event_results)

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
        connection.is_control_connection = False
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
        sent_message = connection.send_msg.call_args.args[0]
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_once_with(
            sent_message, 1, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])

        result = Mock(spec=UnavailableErrorMessage, info={})
        host = self.host1
        rf._set_result(host, None, None, result)

        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            True, host, 0, True, rf.message.consistency_level)
        assert 1 == rf._query_retries

        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 2)

        # simulate the executor running this
        rf._retry_task(True, host)

        # it should try again with the same host since this was
        # an UnavailableException
        rf.session._pools.get.assert_called_with(host)
        pool.borrow_connection.assert_called_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        sent_message = connection.send_msg.call_args.args[0]
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_with(
            sent_message, 2, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])

    def test_retry_with_different_host(self):
        session = self.make_session()
        pool = session._pools[self.host1]

        connection = Mock(spec=Connection)
        pool.borrow_connection.return_value = (connection, 1)

        rf = self.make_response_future(session)
        rf.message.consistency_level = ConsistencyLevel.QUORUM
        rf.send_request()

        rf.session._pools.get.assert_any_call(self.host1)
        pool.borrow_connection.assert_called_once_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        sent_message = connection.send_msg.call_args.args[0]
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_once_with(
            sent_message, 1, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])
        assert ConsistencyLevel.QUORUM == rf.message.consistency_level

        result = Mock(spec=OverloadedErrorMessage, info={})
        host = self.host1
        rf._set_result(host, None, None, result)

        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            False, host, 0, True, rf.message.consistency_level)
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
        sent_message = connection.send_msg.call_args.args[0]
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_with(
            sent_message, 2, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])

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

        result = Mock(spec=IsBootstrappingErrorMessage, info={}, custom_payload=None)
        host = self.host1
        connection.send_msg.call_args.kwargs['cb'](result)

        # simulate the executor running this
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            False, host, 0, True, rf.message.consistency_level)

        args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
        args[2](*args[3:])

        # it should try with a different host
        rf.session._pools.get.assert_called_with(self.host2)

        result = Mock(spec=IsBootstrappingErrorMessage, info={}, custom_payload=None)
        second_connection = session._pools[self.host2].borrow_connection.return_value[0]
        second_connection.send_msg.call_args.kwargs['cb'](result)

        # simulate the executor running this
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_with(
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            False, self.host2, 0, True, rf.message.consistency_level)
        args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
        args[2](*args[3:])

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
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            False, host, 0, True, rf.message.consistency_level)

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

    def test_control_connection_fallback_does_not_bind_without_connection(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}
        control_connection = session.cluster.control_connection
        control_connection._connection = None

        rf = self.make_response_future(session)
        assert not rf.send_request()

        assert not control_connection._application_sessions
        assert control_connection._get_application_keyspace() is _NOT_SET
        with pytest.raises(NoHostAvailable):
            rf.result()

    def test_control_connection_fallback_allows_sole_session_use(self):
        for query_string in (
                "USE newks",
                "-- select another keyspace\nUSE newks",
                "-- select another keyspace\rUSE newks",
                "// select another keyspace\nUSE newks",
                "/* select another keyspace */ USE newks",
                b"USE newks",
                b"-- select another keyspace\rUSE newks"):
            with self.subTest(query_string=query_string):
                session = self.make_basic_session()
                session.cluster.allow_control_connection_query_fallback = \
                    ControlConnectionQueryFallback.Fallback
                policy = session.cluster._default_load_balancing_policy
                policy.make_query_plan.return_value = [self.host1]
                session._pools = {}

                connection = self.make_control_connection()
                session.cluster.control_connection._connection = connection
                session._set_keyspace_for_all_pools.side_effect = \
                    lambda keyspace, callback: callback({})

                query = SimpleStatement(query_string)
                rf = ResponseFuture(
                    session,
                    QueryMessage(query=query.query_string, consistency_level=ConsistencyLevel.ONE),
                    query, 1)
                assert rf.send_request()
                control_connection = session.cluster.control_connection
                assert connection.send_msg.call_count == 1
                assert control_connection._application_keyspace_change is not None
                connection.send_msg.call_args.kwargs['cb'](
                    Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                         new_keyspace='newks'))
                assert session.keyspace == 'newks'
                assert connection.keyspace == 'newks'
                assert control_connection._get_application_keyspace() == 'newks'
                assert control_connection._application_keyspace_change is None
                assert rf.result() is not None

    def test_control_connection_fallback_use_rejects_other_session(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None

        other = self._make_fallback_session(cluster=session.cluster, keyspace='ks1')
        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(other, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        with pytest.raises(InvalidRequest, match='another Session'):
            rf.result()
        connection.send_msg.assert_not_called()

    def test_control_connection_fallback_use_blocks_second_use(self):
        session = self._make_fallback_session()
        connection = self.make_control_connection()
        session.cluster.control_connection._connection = connection
        query = SimpleStatement('USE ks1')
        first = ResponseFuture(session, QueryMessage(query='USE ks1',
                               consistency_level=ConsistencyLevel.ONE), query, 1)
        second = ResponseFuture(session, QueryMessage(query='USE ks2',
                                consistency_level=ConsistencyLevel.ONE), query, 1)
        assert first.send_request()
        assert second.send_request()
        with pytest.raises(InvalidRequest, match='already in progress'):
            second.result()
        assert connection.send_msg.call_count == 1

    def test_control_connection_fallback_use_waits_for_initial_keyspace_setup(self):
        session = self._make_fallback_session(keyspace='ks1')
        def submit(callback, *args):
            callback(*args)
            return object()

        session.submit.side_effect = submit
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8, 9, 10, 11]
        session.cluster.control_connection._connection = connection
        first = self.make_response_future(session)
        assert first.send_request()
        assert connection.send_msg.call_args.args[0].query == 'USE ks1'

        query = SimpleStatement('USE ks2')
        changing = ResponseFuture(session, QueryMessage(query='USE ks2',
                                  consistency_level=ConsistencyLevel.ONE), query, 1)
        assert changing.send_request()
        assert changing._final_exception is None
        assert connection.send_msg.call_count == 1

        # Another ordinary request still performs its own keyspace setup;
        # it must not run unqualified before the first USE completes.
        next_request = self.make_response_future(session)
        assert next_request.send_request()
        assert connection.send_msg.call_args_list[1].args[0].query == 'USE ks1'
        first_use_callback = connection.send_msg.call_args_list[0].kwargs['cb']
        second_use_callback = connection.send_msg.call_args_list[1].kwargs['cb']
        first_use_callback(Mock(spec=ResultMessage,
                                kind=RESULT_KIND_SET_KEYSPACE,
                                new_keyspace='ks1'))
        assert not any(call.args[0].query == 'USE ks2'
                       for call in connection.send_msg.call_args_list)
        second_use_callback(Mock(spec=ResultMessage,
                                 kind=RESULT_KIND_SET_KEYSPACE,
                                 new_keyspace='ks1'))
        assert any(call.args[0].query == 'USE ks2'
                   for call in connection.send_msg.call_args_list)

    def test_exhausted_retry_waits_for_control_keyspace_waiter(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8, 9]
        session.cluster.control_connection._connection = connection
        first = self.make_response_future(session)
        assert first.send_request()
        setup_callback = connection.send_msg.call_args.kwargs['cb']

        query = SimpleStatement('USE ks2')
        changing = ResponseFuture(session, QueryMessage(query='USE ks2',
                                  consistency_level=ConsistencyLevel.ONE), query, None)
        changing._retry(False, ConsistencyLevel.QUORUM, self.host1, 0)
        assert not changing.send_request(error_no_hosts=False, is_speculative=True)
        scheduled = session.cluster.scheduler.schedule_with_shutdown.call_args.args
        scheduled[2](*scheduled[3:])
        assert not changing._is_final()
        assert connection.send_msg.call_count == 1
        token = session.cluster.control_connection._application_keyspace_waiters[0][2]
        assert changing._pending_attempts == {token}
        changing.message.consistency_level = ConsistencyLevel.ONE

        setup_callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                            new_keyspace='ks1'))
        assert not changing._is_final()
        args = session.submit.call_args.args
        assert args[1] is token
        assert changing._pending_attempts == {token}
        args[0](*args[1:])
        assert connection.send_msg.call_args.args[0].query == 'USE ks2'
        assert connection.send_msg.call_args.args[0].consistency_level == ConsistencyLevel.QUORUM
        connection.send_msg.call_args.kwargs['cb'](Mock(
            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks2'))
        session._set_keyspace_for_all_pools.call_args.args[1]({})
        assert changing._final_result is None
        assert changing._final_exception is None

    def test_busy_control_keyspace_handoff_waits_for_live_response(self):
        session = self._make_fallback_session(keyspace='ks1')
        pool, pooled_connection = self.make_owned_pool(self.host1)
        pooled_connection.features.tablets_routing_v2 = False
        pooled_connection.features.tablets_routing_v1 = False
        session._pools[self.host1] = pool
        rf = self.make_response_future(session)
        rf.row_factory = lambda names, rows: rows
        rf._query(self.host1, page_generation=0)
        response_callback = pooled_connection._requests[1][0]
        session._pools = {}
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        assert rf.send_request(page_generation=0)
        setup_callback = connection.send_msg.call_args.kwargs['cb']
        connection.send_msg.side_effect = ConnectionBusy('application send refused')

        setup_callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                            new_keyspace='ks1'))

        assert not rf._is_final()
        assert not rf._event.is_set()
        response_callback(self.make_mock_response(['value'], [(1,)]))
        assert rf._event.is_set()
        assert list(rf.result()) == [(1,)]
        assert pooled_connection.in_flight == 0
        assert connection.in_flight == 0
        assert session.cluster.control_connection._application_requests_in_flight == 0

    def test_control_keyspace_waiter_handles_failed_or_stale_handoff(self):
        for outcome in ('shutdown', 'raise', 'runtime', 'shutdown_runtime', 'timeout'):
            with self.subTest(outcome=outcome):
                session = self._make_fallback_session(keyspace='ks1')
                connection = self.make_control_connection()
                connection.get_request_id.side_effect = [7, 8]
                session.cluster.control_connection._connection = connection
                first = self.make_response_future(session)
                first.send_request()
                setup_callback = connection.send_msg.call_args.kwargs['cb']
                query = SimpleStatement('USE ks2')
                changing = ResponseFuture(session, QueryMessage(query='USE ks2',
                                          consistency_level=ConsistencyLevel.ONE), query, None)
                changing._retry(False, ConsistencyLevel.ONE, self.host1, 0)
                changing.send_request(error_no_hosts=False, is_speculative=True)
                scheduled = session.cluster.scheduler.schedule_with_shutdown.call_args.args
                scheduled[2](*scheduled[3:])
                assert not changing._is_final()

                if outcome == 'shutdown':
                    session.submit.return_value = None
                elif outcome == 'raise':
                    session.submit.side_effect = ValueError('executor failed')
                elif outcome in ('runtime', 'shutdown_runtime'):
                    session.is_shutdown = outcome == 'shutdown_runtime'
                    session.submit.side_effect = RuntimeError('executor failed')
                else:
                    changing._on_timeout(_attempts=3)
                setup_callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                                    new_keyspace='ks1'))
                expected = {'shutdown': ConnectionShutdown, 'raise': ValueError,
                            'runtime': RuntimeError, 'shutdown_runtime': RuntimeError,
                            'timeout': OperationTimedOut}[outcome]
                assert isinstance(changing._final_exception, expected)
                assert not changing._pending_attempts
                assert not any(call.args[0].query == 'USE ks2'
                               for call in connection.send_msg.call_args_list)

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
        session._set_keyspace_for_all_pools.side_effect = \
            lambda keyspace, callback: callback({})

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

    def test_control_connection_fallback_sequential_keyspace_changes_and_queries(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control = session.cluster.control_connection
        control._connection = connection

        def set_keyspace(keyspace, callback):
            session.keyspace = keyspace
            callback({})

        session._set_keyspace_for_all_pools.side_effect = set_keyspace
        for keyspace in ('ks2', 'ks3'):
            query = SimpleStatement('USE ' + keyspace)
            future = ResponseFuture(session, QueryMessage(query.query_string,
                                    ConsistencyLevel.ONE), query, 1)
            assert future.send_request()
            connection.send_msg.call_args.kwargs['cb'](Mock(
                spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                new_keyspace=keyspace))
            assert future._event.is_set()
            future.result()
            assert session.keyspace == connection.keyspace == keyspace
            assert control._application_keyspace_change is None

            future = self.make_response_future(session)
            assert future.send_request()
            assert connection.send_msg.call_args.args[0].query == future.message.query
            connection.send_msg.call_args.kwargs['cb'](
                self.make_mock_response(['value'], [(keyspace,)]))
            assert future._event.is_set()
            assert future.result().one() == (['value'], [(keyspace,)])
            assert control._application_requests_in_flight == 0
            connection.defunct.assert_not_called()

    def test_control_connection_fallback_use_blocks_new_session(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        query = SimpleStatement('USE ks2')
        changing = ResponseFuture(session, QueryMessage(query='USE ks2',
                                  consistency_level=ConsistencyLevel.ONE), query, 1)
        assert changing.send_request()

        same_session_query = self.make_response_future(session)
        assert same_session_query.send_request()
        sent_message = connection.send_msg.call_args_list[1].args[0]
        assert vars(sent_message) == vars(same_session_query.message)

        other = self._make_fallback_session(cluster=session.cluster, keyspace='ks1')
        other_query = self.make_response_future(other)
        assert other_query.send_request()
        with pytest.raises(InvalidRequest, match='in progress'):
            other_query.result()
        assert connection.send_msg.call_count == 2

    def test_control_connection_fallback_rejected_use_keeps_old_binding(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None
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
        assert control_connection._get_application_keyspace() == 'ks1'
        assert control_connection._application_keyspace_change is None

    def test_control_connection_fallback_unexpected_use_result_retires_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None
        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        connection.send_msg.call_args.kwargs['cb'](ResultMessage(RESULT_KIND_ROWS))
        with pytest.raises(ConnectionException, match='Unexpected result'):
            rf.result()
        connection.defunct.assert_called_once()
        assert control_connection._get_application_keyspace() == 'ks1'

    def test_failed_use_cannot_clear_reused_stream_barrier(self):
        for failure in ('response', 'send'):
            with self.subTest(failure=failure):
                session = self._make_fallback_session(keyspace='ks1')
                connection = self.make_control_connection()
                connection.keyspace = 'ks1'
                control = session.cluster.control_connection
                control._connection = connection

                def make_use_future(keyspace):
                    query = SimpleStatement('USE ' + keyspace)
                    return ResponseFuture(
                        session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                        query, 10)

                first = make_use_future('ks2')
                if failure == 'send':
                    connection.send_msg.side_effect = ConnectionBusy('busy')
                    assert first._query_control_connection() is None
                else:
                    connection.send_msg.side_effect = partial(self.record_request, connection)
                    assert first._query_control_connection() == 7
                    connection._requests.pop(7)[0](Mock(
                        spec=OverloadedErrorMessage, info={}))
                assert not first._is_final()
                assert control._application_keyspace_change is None

                connection.send_msg.side_effect = partial(self.record_request, connection)
                second = make_use_future('ks3')
                assert second._query_control_connection() == 7
                marker = control._application_keyspace_change
                assert marker is not None
                assert second._control_connection_keyspace_change is None

                first._set_final_exception(ValueError('first request finished'))
                assert first._control_connection_keyspace_change is None
                assert control._application_keyspace_change is marker
                assert not second._is_final()

                connection._requests.pop(7)[0](Mock(
                    spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                    new_keyspace='ks3'))
                assert second._control_connection_keyspace_change is not None
                assert control._application_keyspace_change is marker
                second._set_final_exception(ValueError('second request finished'))
                assert control._application_keyspace_change is None

    def test_in_flight_use_barrier_survives_another_attempts_completion(self):
        for outcome in ('success', 'error'):
            with self.subTest(outcome=outcome):
                session = self.make_owned_pool_session(self.host1)
                session.keyspace = 'ks1'
                session.cluster.allow_control_connection_query_fallback = \
                    ControlConnectionQueryFallback.SkipPoolCreation
                pool, pooled = self.make_owned_pool(self.host1)
                session._pools[self.host1] = pool
                control = session.cluster.control_connection
                connection = self.make_control_connection()
                connection.keyspace = 'ks1'
                control._connection = connection

                def set_keyspace(keyspace, callback):
                    session.keyspace = keyspace
                    callback({})

                connection.send_msg.side_effect = partial(self.record_request, connection)
                session._set_keyspace_for_all_pools.side_effect = set_keyspace
                query = SimpleStatement('USE ks2', is_idempotent=True)
                rf = ResponseFuture(session, QueryMessage(query.query_string,
                                    ConsistencyLevel.ONE), query, 10)
                assert rf.send_request()
                pooled_callback = pooled._requests.pop(1)[0]
                # A remaining pool attempt does not prevent SkipPoolCreation
                # fallback when another attempt exhausts the shared plan.
                assert rf.send_request()
                marker = control._application_keyspace_change
                assert marker is not None
                assert connection._requests.get(7) is not None
                if outcome == 'success':
                    response = Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                                    new_keyspace='ks2')
                else:
                    response = InvalidRequestException(0x2200, 'other attempt failed', None)
                pooled_callback(response)
                assert rf._is_final()
                assert pooled.in_flight == 0
                assert control._application_keyspace_change is marker

                newer_query = SimpleStatement('USE ks3')
                newer = ResponseFuture(session, QueryMessage(newer_query.query_string,
                                       ConsistencyLevel.ONE), newer_query, 10)
                assert newer._query_control_connection() is _NOT_SET
                assert isinstance(newer._final_exception, InvalidRequest)
                connection.send_msg.assert_called_once()
                previous_keyspace = session.keyspace
                previous_calls = session._set_keyspace_for_all_pools.call_count

                def retire(error):
                    assert control._application_keyspace_change is marker
                    assert rf._callback_lock.acquire(blocking=False)
                    rf._callback_lock.release()
                    connection.is_defunct = True

                connection.defunct.side_effect = retire
                connection._requests.pop(7)[0](Mock(
                    spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                    new_keyspace='ks2'))
                assert session.keyspace == previous_keyspace
                assert control._application_keyspace == 'ks1'
                assert session._set_keyspace_for_all_pools.call_count == previous_calls
                connection.defunct.assert_called_once()
                assert connection.is_defunct
                assert control._application_keyspace_change is None
                assert rf._control_connection_keyspace_change is None
                assert connection.in_flight == 0

    def test_failed_use_cleanup_cannot_clear_reentrant_replacement_barrier(self):
        session = self._make_fallback_session(keyspace='ks1')
        control = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control._connection = connection
        first_query, second_query = SimpleStatement('USE ks2'), SimpleStatement('USE ks3')
        first = ResponseFuture(session, QueryMessage(first_query.query_string,
                               ConsistencyLevel.ONE), first_query, 10)
        second = ResponseFuture(session, QueryMessage(second_query.query_string,
                                ConsistencyLevel.ONE), second_query, 10)
        replacement = []

        def send(message, request_id, cb, **kwargs):
            if message.query == 'USE ks2':
                cb(Mock(spec=OverloadedErrorMessage, info={}))
                assert second._query_control_connection() == 7
                replacement.append(control._application_keyspace_change)
                raise ConnectionBusy('failed after immediate response')
            connection._requests[request_id] = (cb, None, None)
            return 128

        connection.send_msg.side_effect = send
        assert first._query_control_connection() is None
        assert control._application_keyspace_change is replacement[0]
        assert second._control_connection_keyspace_change is None
        assert not second._is_final()
        first._set_final_exception(ValueError('first request finished'))
        assert control._application_keyspace_change is replacement[0]
        connection._requests.pop(7)[0](Mock(
            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
            new_keyspace='ks3'))
        assert second._control_connection_keyspace_change is not None
        assert control._application_keyspace_change is replacement[0]
        second._set_final_result(None)
        assert control._application_keyspace_change is None

    def test_failed_internal_use_cleanup_preserves_reused_stream_barrier(self):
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
        assert first._query_control_connection() is None
        assert replacement_ids == [7]
        assert isinstance(first._final_exception, InvalidRequest)
        assert isinstance(first._errors[first._current_host], ConnectionSendError)
        if retire_transport:
            assert connection.is_defunct
            assert not control._application_internal_keyspace_changes
            assert isinstance(second._errors[second._current_host], ConnectionShutdown)
            session.submit.assert_called_once()
            assert not connection._requests
            assert not second._control_connection_requests
            assert control._application_requests_in_flight == connection.in_flight == 0
            return

        connection.defunct.assert_called()
        assert (connection, 7) in control._application_internal_keyspace_changes
        assert not second._is_final()

        respond(7, Mock(
            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
            new_keyspace='ks2'))
        assert not control._application_internal_keyspace_changes
        assert len(sends) == 3
        respond(8, self.make_mock_response(['value'], [(1,)]))
        assert second._event.is_set()
        second.result()
        assert not connection._requests
        assert sorted(connection.request_ids) == [7, 8]
        assert control._application_requests_in_flight == connection.in_flight == 0

    def test_control_connection_fallback_timed_out_use_retires_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None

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
        connection.defunct.assert_called_once()
        assert control_connection._application_keyspace_change is None
        assert control_connection._get_application_keyspace() == 'ks1'

    def test_control_connection_fallback_busy_use_send_keeps_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.send_msg.side_effect = ConnectionBusy('busy')
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None

        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert not rf.send_request()
        with pytest.raises(NoHostAvailable):
            rf.result()
        connection.defunct.assert_not_called()
        assert control_connection._application_keyspace_change is None
        assert control_connection._get_application_keyspace() == 'ks1'

    def test_control_connection_fallback_unknown_use_send_retires_connection(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.send_msg.side_effect = RuntimeError('unknown write state')
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None

        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert not rf.send_request()
        with pytest.raises(NoHostAvailable):
            rf.result()
        connection.defunct.assert_called_once()
        assert control_connection._application_keyspace_change is None

    def test_late_use_reply_releases_keyspace_change_after_timeout(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks1', session) is None

        query = SimpleStatement('USE ks2')
        rf = ResponseFuture(session, QueryMessage(query='USE ks2',
                            consistency_level=ConsistencyLevel.ONE), query, 1)
        assert rf.send_request()
        # The reactor has popped the callback but has not called it yet.
        # Timeout cannot orphan a request absent from connection._requests.
        rf._on_timeout()
        with pytest.raises(OperationTimedOut):
            rf.result()
        connection.send_msg.call_args.kwargs['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                 new_keyspace='ks2'))
        assert control_connection._application_keyspace_change is None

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

    def test_control_connection_fallback_binds_first_session_keyspace(self):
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
        assert vars(connection.send_msg.call_args_list[1][0][0]) == \
            vars(rf1.message)

        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(['value'], [('one',)]))
        assert rf2.send_request()
        assert connection.send_msg.call_count == 3
        assert vars(connection.send_msg.call_args_list[2][0][0]) == \
            vars(rf2.message)
        connection.send_msg.call_args_list[2][1]['cb'](
            self.make_mock_response(['value'], [('two',)]))

        assert rf1.result().one() == (['value'], [('one',)])
        assert rf2.result().one() == (['value'], [('two',)])
        assert connection.keyspace == 'ks1'
        assert session1.cluster.control_connection._get_application_keyspace() == 'ks1'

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
        assert vars(connection.send_msg.call_args_list[0][0][0]) == \
            vars(rf1.message)
        assert vars(connection.send_msg.call_args_list[1][0][0]) == \
            vars(rf2.message)
        assert connection.keyspace is None
        assert session1.cluster.control_connection._get_application_keyspace() is None

    def test_control_connection_fallback_rejects_different_session_keyspace(self):
        for first_keyspace, second_keyspace in (
                ('ks1', 'ks2'), ('ks1', None), (None, 'ks1')):
            with self.subTest(first_keyspace=first_keyspace,
                              second_keyspace=second_keyspace):
                session1 = self.make_basic_session()
                session1.cluster.allow_control_connection_query_fallback = \
                    ControlConnectionQueryFallback.SkipPoolCreation
                session1.cluster._default_load_balancing_policy.make_query_plan.return_value = []
                session1._pools = {}
                session1.keyspace = first_keyspace

                session2 = self.make_basic_session()
                session2.cluster = session1.cluster
                session2._pools = {}
                session2.keyspace = second_keyspace

                connection = self.make_control_connection()
                session1.cluster.control_connection._connection = connection
                assert session1.cluster.control_connection._attach_application_session(
                    first_keyspace, session1) is None

                rf2 = self.make_response_future(session2)
                assert rf2.send_request()

                connection.send_msg.assert_not_called()
                assert rf2._req_id is None
                with pytest.raises(InvalidRequest, match='already attached'):
                    rf2.result()

    def test_control_connection_fallback_rebinds_same_session_new_keyspace(self):
        session1 = self.make_basic_session()
        control_connection = session1.cluster.control_connection
        connection = self.make_control_connection()
        control_connection._connection = connection

        assert control_connection._attach_application_session('ks1', session1) is None
        connection.keyspace = 'ks1'

        # the session holding the binding is not in conflict with itself: it
        # may rebind to the keyspace it switched to
        assert control_connection._attach_application_session('ks2', session1) is None
        assert control_connection._get_application_keyspace() == 'ks2'

        session2 = self.make_basic_session()
        session2.cluster = session1.cluster
        conflict = control_connection._attach_application_session('ks1', session2)
        assert conflict is not None and 'already attached' in conflict

    def test_control_connection_fallback_blocks_self_rebind_while_request_active(self):
        session = self._make_fallback_session(keyspace='ks1')
        control_connection = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8]
        control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = \
            self.make_host(connection.endpoint)

        rf1 = self.make_response_future(session)
        assert rf1.send_request()
        assert control_connection._application_requests_in_flight == 1

        # Simulate set_keyspace() succeeding through a recovered node pool
        # while the old-keyspace fallback query is still outstanding.
        session.keyspace = 'ks2'
        rf2 = self.make_response_future(session)
        assert rf2.send_request()
        with pytest.raises(InvalidRequest, match='already attached'):
            rf2.result()
        assert connection.send_msg.call_count == 1

        connection.send_msg.call_args_list[0][1]['cb'](
            self.make_mock_response(['value'], [('one',)]))

        # Once the old request drains, the sole owner may safely rebind.
        rf3 = self.make_response_future(session)
        assert rf3.send_request()
        assert connection.send_msg.call_args_list[1][0][0].query == 'USE ks2'

    def test_control_connection_fallback_req_id_tracks_real_message(self):
        session = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        session.cluster.control_connection._connection = connection
        session.cluster.get_control_connection_host.return_value = (
            self.make_host(connection.endpoint))

        def send_msg(message, request_id, cb=None, **kwargs):
            lock = session.cluster.control_connection._application_query_lock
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
        assert not session.cluster.control_connection._application_sessions
        assert session.cluster.control_connection._get_application_keyspace() is _NOT_SET
        assert session.cluster.control_connection._application_requests_in_flight == 0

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

    def test_control_connection_fallback_concurrent_send_preserves_session(self):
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

        # Even before the second send returns successfully, its pending claim
        # prevents the first failure from discarding their shared Session.
        release_first_send.set()
        first_thread.join(5)
        assert not first_thread.is_alive()
        assert first_result == [False]
        assert session in control_connection._application_sessions

        release_second_send.set()
        second_thread.join(5)
        assert not second_thread.is_alive()
        assert second_result == [True]

        # The successful concurrent request claimed the provisional binding.
        # Finishing the failed first send must not release its live Session.
        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(['value'], [('two',)]))
        assert control_connection._application_requests_in_flight == 0
        assert session in control_connection._application_sessions
        assert control_connection._get_application_keyspace() == 'ks1'

        other_session = self._make_fallback_session(
            cluster=session.cluster, keyspace='ks2')
        other_rf = self.make_response_future(other_session)
        assert other_rf.send_request()
        with pytest.raises(InvalidRequest, match='already attached'):
            other_rf.result()

        rf3 = self.make_response_future(session)
        assert rf3.send_request()
        assert vars(connection.send_msg.call_args_list[2][0][0]) == \
            vars(rf3.message)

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
        rf._on_timeout.assert_called_once_with(page_generation=0)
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

    def test_control_connection_fallback_rebinds_after_owner_shutdown(self):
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

        # the binding is released once its only owner is gone and its request
        # has drained
        session1.is_shutdown = True

        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace='ks2')
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()

        assert rf2._final_exception is None
        assert connection.send_msg.call_args_list[-1][0][0].query == 'USE ks2'
        assert session1.cluster.control_connection._get_application_keyspace() == 'ks2'

    def test_control_connection_fallback_reclaim_ignores_other_control_requests(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        control_connection = session1.cluster.control_connection
        connection = self.make_control_connection()
        control_connection._connection = connection

        assert control_connection._attach_application_session('ks1', session1) is None
        session1.is_shutdown = True
        # Heartbeats and metadata refreshes also contribute to this connection-
        # wide counter; they must not keep a fallback binding alive.
        connection.in_flight = 1

        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace='ks2')
        assert control_connection._attach_application_session('ks2', session2) is None
        assert control_connection._get_application_keyspace() == 'ks2'

    def test_control_connection_fallback_keeps_shutdown_owner_until_requests_drain(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8, 9]
        session1.cluster.control_connection._connection = connection
        session1.cluster.get_control_connection_host.return_value = (
            self.make_host(connection.endpoint))

        rf1 = self.make_response_future(session1)
        assert rf1.send_request()
        assert connection.send_msg.call_args_list[0][0][0].query == 'USE ks1'
        session1.is_shutdown = True

        # The driver's USE is still in flight, so shutdown cannot release the
        # binding to a Session using another keyspace.
        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace='ks2')
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()
        with pytest.raises(InvalidRequest, match='already attached'):
            rf2.result()

        connection.send_msg.call_args_list[0][1]['cb'](
            Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
        assert vars(connection.send_msg.call_args_list[1][0][0]) == \
            vars(rf1.message)

        # USE drained, but application query remains in flight and keeps the
        # shutdown owner bound.
        session3 = self._make_fallback_session(cluster=session1.cluster, keyspace='ks2')
        rf3 = self.make_response_future(session3)
        assert rf3.send_request()
        with pytest.raises(InvalidRequest, match='already attached'):
            rf3.result()

        connection.send_msg.call_args_list[1][1]['cb'](
            self.make_mock_response(['value'], [('one',)]))

        # Once both physical requests drain, another keyspace can take over.
        session4 = self._make_fallback_session(cluster=session1.cluster, keyspace='ks2')
        rf4 = self.make_response_future(session4)
        assert rf4.send_request()
        assert rf4._final_exception is None
        assert connection.send_msg.call_args_list[2][0][0].query == 'USE ks2'
        assert session1.cluster.control_connection._get_application_keyspace() == 'ks2'

    def test_control_connection_fallback_reclaim_without_keyspace_rejected(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        session1.cluster.control_connection._connection = connection
        assert session1.cluster.control_connection._attach_application_session(
            'ks1', session1) is None
        connection.keyspace = 'ks1'
        session1.is_shutdown = True

        # the shared connection is still in 'ks1' and CQL cannot unset it
        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace=None)
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()

        connection.send_msg.assert_not_called()
        with pytest.raises(InvalidRequest, match='cannot be reset to no keyspace'):
            rf2.result()

    def test_control_connection_fallback_reports_connection_leftover_keyspace(self):
        session1 = self._make_fallback_session(keyspace='ks2')
        control_connection = session1.cluster.control_connection
        connection = self.make_control_connection()
        control_connection._connection = connection
        assert control_connection._attach_application_session('ks2', session1) is None
        # The desired binding can move ahead of the USE that changes the
        # physical connection. Report the connection's actual state.
        connection.keyspace = 'ks1'
        session1.is_shutdown = True

        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace=None)
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()

        with pytest.raises(InvalidRequest, match="keyspace 'ks1'"):
            rf2.result()

    def test_control_connection_fallback_send_failure_preserves_physical_keyspace(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        control_connection = session1.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.send_msg.side_effect = ConnectionBusy('no streams')
        control_connection._connection = connection
        assert control_connection._attach_application_session(
            'ks1', session1) is None
        session1.is_shutdown = True

        # The new owner is provisionally attached, but its USE ks2 cannot be
        # sent and the logical attachment is discarded.
        session2 = self._make_fallback_session(
            cluster=session1.cluster, keyspace='ks2')
        rf2 = self.make_response_future(session2)
        assert not rf2.send_request()
        assert control_connection._get_application_keyspace() is _NOT_SET
        assert connection.keyspace == 'ks1'

        # The discarded logical binding must not hide the physical ks1 state.
        session3 = self._make_fallback_session(
            cluster=session1.cluster, keyspace=None)
        rf3 = self.make_response_future(session3)
        assert rf3.send_request()
        with pytest.raises(InvalidRequest, match="keyspace 'ks1'"):
            rf3.result()
        assert connection.send_msg.call_count == 1

    def test_control_connection_fallback_reclaim_without_keyspace_after_reconnect(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        connection = self.make_control_connection()
        session1.cluster.control_connection._connection = connection
        assert session1.cluster.control_connection._attach_application_session(
            'ks1', session1) is None
        connection.keyspace = 'ks1'
        session1.is_shutdown = True

        # a reconnect leaves a fresh connection with no keyspace, so the
        # leftover USE state is gone and the binding is freely reclaimable
        reconnected = self.make_control_connection()
        session1.cluster.control_connection._connection = reconnected
        session1.cluster.get_control_connection_host.return_value = \
            Mock(endpoint=reconnected.endpoint)

        session2 = self._make_fallback_session(cluster=session1.cluster, keyspace=None)
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()

        assert rf2._final_exception is None
        assert vars(reconnected.send_msg.call_args_list[0][0][0]) == \
            vars(rf2.message)
        assert session1.cluster.control_connection._get_application_keyspace() is None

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

        sent_message = connection.send_msg.call_args.args[0]
        assert sent_message is not rf.message
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_once_with(
            sent_message, 7, cb=ANY, encoder=ANY,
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
        assert rf.send_request()

        first_response = Mock(spec=ServerError, info={})
        first_response.summary = 'boom'
        first_response.to_exception.return_value = first_response
        connection.send_msg.call_args[1]['cb'](first_response)

        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            False, control_host, 0, True,
            rf.message.consistency_level)

        # The retry decision must come from the future state, not the live connection reference.
        rf._connection = Mock(is_control_connection=False)

        scheduled = rf.session.cluster.scheduler.schedule_with_shutdown
        args = scheduled.call_args.args
        args[2](*args[3:])

        assert connection.send_msg.call_count == 2
        assert vars(connection.send_msg.call_args_list[1][0][0]) == \
            vars(rf.message)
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
        assert vars(connection.send_msg.call_args_list[1][0][0]) == \
            vars(rf.message)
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
        assert vars(connection.send_msg.call_args_list[2][0][0]) == \
            vars(rf.message)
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

    def test_control_connection_fallback_rejects_indented_use(self):
        session = self.make_basic_session()
        session.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.Fallback
        session.cluster._default_load_balancing_policy.make_query_plan.return_value = []
        session._pools = {}

        indent = '\n' + ' ' * 26
        rf = self.make_response_future(session)

        # A deeply indented statement must be classified without the leading
        # whitespace sending the matcher into exponential backtracking.
        indented_use = QueryMessage(query=indent + 'USE newks',
                                    consistency_level=ConsistencyLevel.ONE)
        indented_select = QueryMessage(query=indent + 'SELECT * FROM foo',
                                       consistency_level=ConsistencyLevel.ONE)

        start = time.time()
        assert rf._is_keyspace_change_query(indented_use)
        assert not rf._is_keyspace_change_query(indented_select)
        assert time.time() - start < 2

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
        assert not session.cluster.control_connection._application_sessions
        assert session.cluster.control_connection._get_application_keyspace() is _NOT_SET
        assert session.cluster.control_connection._application_requests_in_flight == 0
        with pytest.raises(NoHostAvailable):
            rf.result()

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

        # the control connection is switched to the session keyspace first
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
            rf._run_attempt, ANY, rf._execute_after_prepare,
            host, connection, None, prepared_response,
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
        assert session.cluster.control_connection._application_requests_in_flight == 0
        assert (connection, 7) in \
            session.cluster.control_connection._application_orphaned_requests
        data_pool.return_connection.assert_not_called()
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_failed_same_page_pool_attempt_preserves_fallback_timeout_cleanup(self):
        session = self._make_fallback_session(keyspace='ks1')
        control = session.cluster.control_connection
        connection = self.make_control_connection()
        connection.keyspace = 'ks1'
        connection.get_request_id.side_effect = [7, 8, 9]
        control._connection = connection

        connection.send_msg.side_effect = partial(self.record_request, connection)
        future = self.make_response_future(session)
        assert future.send_request()
        assert control._application_requests_in_flight == 1

        # A speculative sender selected this host before fallback admission,
        # but reaches its missing pool after the fallback query was sent.
        assert future._query(
            self.host1, page_generation=future._page_generation,
            is_speculative=True, error_no_hosts=False) is None
        assert not future._control_connection_query_attempted
        assert future._connection is connection
        future._on_timeout()
        assert future._event.is_set()
        with pytest.raises(OperationTimedOut):
            future.result()
        assert control._application_requests_in_flight == 0
        assert (connection, 7) in control._application_orphaned_requests

        late_callback = connection._requests.pop(7)[0]
        with connection.lock:
            connection.in_flight -= 1
            connection.orphaned_request_ids.remove(7)
        late_callback(self.make_mock_response(['value'], [(1,)]))
        assert not control._application_orphaned_requests

        # A later keyspace change through a recovered pool has completed.
        # The next fallback query can now update the shared connection.
        session.keyspace = 'ks2'
        next_future = self.make_response_future(session)
        assert next_future.send_request()
        assert connection.send_msg.call_args.args[0].query == 'USE ks2'
        connection._requests.pop(8)[0](Mock(
            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
            new_keyspace='ks2'))
        connection._requests.pop(9)[0](
            self.make_mock_response(['value'], [(2,)]))
        assert next_future._event.is_set()
        next_future.result()
        assert control._application_requests_in_flight == connection.in_flight == 0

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
        assert session.cluster.control_connection._application_requests_in_flight == 0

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
        assert session.cluster.control_connection._application_requests_in_flight == 0
        assert not session.cluster.control_connection._application_orphaned_requests
        with pytest.raises(OperationTimedOut):
            rf.result()

    def test_control_connection_fallback_timeout_barrier_ends_on_late_use(self):
        session1 = self._make_fallback_session(keyspace='ks1')
        control_connection = session1.cluster.control_connection
        connection = self.make_control_connection()
        connection.get_request_id.side_effect = [7, 8]
        control_connection._connection = connection
        session1.cluster.get_control_connection_host.return_value = \
            self.make_host(connection.endpoint)

        def send_msg(message, request_id, cb, **kwargs):
            connection._requests[request_id] = \
                (cb, kwargs.get('decoder'), kwargs.get('result_metadata'))
            return 128

        connection.send_msg.side_effect = send_msg

        rf1 = self.make_response_future(session1)
        assert rf1.send_request()
        assert connection.send_msg.call_args_list[0][0][0].query == 'USE ks1'
        rf1._on_timeout()
        session1.is_shutdown = True

        # Active accounting is released at timeout, but the orphaned USE still
        # prevents a different keyspace from sharing the physical connection.
        assert control_connection._application_requests_in_flight == 0
        session2 = self._make_fallback_session(
            cluster=session1.cluster, keyspace='ks2')
        rf2 = self.make_response_future(session2)
        assert rf2.send_request()
        with pytest.raises(InvalidRequest, match='already attached'):
            rf2.result()

        # Process the late SET_KEYSPACE response through the cleanup-only
        # callback installed by the timeout. It must not send rf1's query.
        late_cb, _, _ = connection._requests.pop(7)
        with connection.lock:
            connection.in_flight -= 1
            connection.orphaned_request_ids.remove(7)
        late_cb(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                     new_keyspace='ks1'))
        assert connection.send_msg.call_count == 1
        assert not control_connection._application_orphaned_requests
        assert connection.keyspace == 'ks1'

        # With the late USE retired, a new owner can safely switch keyspaces.
        session3 = self._make_fallback_session(
            cluster=session1.cluster, keyspace='ks2')
        rf3 = self.make_response_future(session3)
        assert rf3.send_request()
        assert connection.send_msg.call_args_list[1][0][0].query == 'USE ks2'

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
        assert vars(connection.send_msg.call_args_list[2][0][0]) == \
            vars(message)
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

        connection._requests[1] = (connection.send_msg.call_args.kwargs['cb'],
                                   ProtocolHandler.decode_message, [])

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
        
        query = SimpleStatement("INSERT INTO foo (a, b) VALUES (1, 2)")
        message = QueryMessage(query=query, consistency_level=ConsistencyLevel.ONE)
        
        # Create ResponseFuture with a specific host (this is the key to reproducing the bug)
        rf = ResponseFuture(session, message, query, 1, host=specific_host)
        rf.send_request()
        
        # Verify initial request was sent
        rf.session._pools.get.assert_any_call(specific_host)
        pool.borrow_connection.assert_called_once_with(timeout=ANY, routing_key=ANY, keyspace=ANY, table=ANY, routing_token=ANY)
        sent_message = connection.send_msg.call_args.args[0]
        assert vars(sent_message) == vars(rf.message)
        connection.send_msg.assert_called_once_with(
            sent_message, 1, cb=ANY, encoder=ProtocolHandler.encode_message,
            decoder=ProtocolHandler.decode_message, result_metadata=[])
        
        # Simulate a ServerError response (which triggers RETRY_NEXT_HOST by default)
        result = Mock(spec=ServerError, info={}, custom_payload=None)
        result.to_exception.return_value = result
        connection.send_msg.call_args.kwargs['cb'](result)
        
        # The retry should be scheduled
        rf.session.cluster.scheduler.schedule_with_shutdown.assert_called_once_with(
            ANY, ANY, rf._run_attempt, ANY, rf._retry_task,
            False, specific_host, 0, True,
            rf.message.consistency_level)
        assert 1 == rf._query_retries
        
        # Reset mocks to track next calls
        pool.borrow_connection.reset_mock()
        connection.send_msg.reset_mock()
        
        # Now simulate the retry task executing
        # The bug would cause this to succeed and retry again infinitely
        # The fix ensures the iterator is exhausted after the first try
        args = rf.session.cluster.scheduler.schedule_with_shutdown.call_args.args
        args[2](*args[3:])
        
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
        assert sent_message is not rf.message
        assert vars(sent_message) == vars(rf.message)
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
