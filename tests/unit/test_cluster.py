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
import unittest

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import nullcontext
import gc
import logging
import multiprocessing
from queue import PriorityQueue
import socket
import ssl
import threading
import time
import weakref
from threading import Event, Lock, RLock, Thread
from types import SimpleNamespace

from unittest.mock import ANY, Mock, call, patch
import uuid

from cassandra import ConsistencyLevel, DriverException, Timeout, Unavailable, RequestExecutionException, ReadTimeout, WriteTimeout, CoordinationFailure, ReadFailure, WriteFailure, FunctionFailure, AlreadyExists,\
    InvalidRequest, Unauthorized, AuthenticationFailed, OperationTimedOut, UnsupportedOperation, RequestValidationException, ConfigurationException, ProtocolVersion
from cassandra.cluster import _Scheduler, Session, Cluster, ControlConnection, ResultSet, SchemaAgreementScope, ControlConnectionQueryFallback, default_lbp_factory, \
    ExecutionProfile, ProfileManager, ResponseFuture, _ConfigMode, EXEC_PROFILE_DEFAULT, \
    _NOT_SET, refresh_schema_and_set_result
from cassandra.connection import (Connection, ConnectionBusy, ConnectionException,
                                  DefaultEndPoint)
from cassandra.protocol import OverloadedErrorMessage, ProtocolHandler
from cassandra.ssl_session_cache import SSLSessionCache
from cassandra.driver_config import DriverConfigReporter
from cassandra.metadata import Metadata
from cassandra.pool import Host, _HostReconnectionHandler
from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy, HostDistance, RetryPolicy, RoundRobinPolicy, DowngradingConsistencyRetryPolicy, SimpleConvictionPolicy
from cassandra.query import SimpleStatement, dict_factory, named_tuple_factory, tuple_factory
from tests.unit.utils import (mock_session_pools, move_host, new_session_with_pool_state,
                              run_isolated_subprocess)
from tests import connection_class
import pytest


log = logging.getLogger(__name__)


class ExceptionTypeTest(unittest.TestCase):

    def test_exception_types(self):
        """
        PYTHON-443
        Sanity check to ensure we don't unintentionally change class hierarchy of exception types
        """
        assert issubclass(Unavailable, DriverException)
        assert issubclass(Unavailable, RequestExecutionException)

        assert issubclass(ReadTimeout, DriverException)
        assert issubclass(ReadTimeout, RequestExecutionException)
        assert issubclass(ReadTimeout, Timeout)

        assert issubclass(WriteTimeout, DriverException)
        assert issubclass(WriteTimeout, RequestExecutionException)
        assert issubclass(WriteTimeout, Timeout)

        assert issubclass(CoordinationFailure, DriverException)
        assert issubclass(CoordinationFailure, RequestExecutionException)

        assert issubclass(ReadFailure, DriverException)
        assert issubclass(ReadFailure, RequestExecutionException)
        assert issubclass(ReadFailure, CoordinationFailure)

        assert issubclass(WriteFailure, DriverException)
        assert issubclass(WriteFailure, RequestExecutionException)
        assert issubclass(WriteFailure, CoordinationFailure)

        assert issubclass(FunctionFailure, DriverException)
        assert issubclass(FunctionFailure, RequestExecutionException)

        assert issubclass(RequestValidationException, DriverException)

        assert issubclass(ConfigurationException, DriverException)
        assert issubclass(ConfigurationException, RequestValidationException)

        assert issubclass(AlreadyExists, DriverException)
        assert issubclass(AlreadyExists, RequestValidationException)
        assert issubclass(AlreadyExists, ConfigurationException)

        assert issubclass(InvalidRequest, DriverException)
        assert issubclass(InvalidRequest, RequestValidationException)

        assert issubclass(Unauthorized, DriverException)
        assert issubclass(Unauthorized, RequestValidationException)

        assert issubclass(AuthenticationFailed, DriverException)

        assert issubclass(OperationTimedOut, DriverException)

        assert issubclass(UnsupportedOperation, DriverException)


class OperationTimedOutTest(unittest.TestCase):

    def test_message_without_timeout(self):
        """Default message format when no timeout info is provided."""
        exc = OperationTimedOut(errors={'host1': 'some error'}, last_host='host1')
        msg = str(exc)
        assert "errors={'host1': 'some error'}" in msg
        assert "last_host=host1" in msg
        assert "timeout=" not in msg
        assert "in_flight=" not in msg

    def test_message_with_timeout_and_in_flight(self):
        """Message includes timeout and in_flight when both are provided."""
        exc = OperationTimedOut(errors={'host1': 'err'}, last_host='host1',
                                timeout=10.0, in_flight=42)
        msg = str(exc)
        assert "(timeout=10.0s, in_flight=42)" in msg

    def test_message_with_timeout_no_in_flight(self):
        """Message includes timeout but not in_flight when only timeout is set."""
        exc = OperationTimedOut(timeout=5.0)
        msg = str(exc)
        assert "(timeout=5.0s)" in msg
        assert "in_flight=" not in msg

    def test_message_no_args(self):
        """No-argument form should not crash and should have clean message."""
        exc = OperationTimedOut()
        msg = str(exc)
        assert "errors=None, last_host=None" in msg
        assert "timeout=" not in msg

    def test_attributes_accessible(self):
        """New and existing attributes should be readable."""
        exc = OperationTimedOut(errors={'h': 'e'}, last_host='h',
                                timeout=10.0, in_flight=42)
        assert exc.errors == {'h': 'e'}
        assert exc.last_host == 'h'
        assert exc.timeout == 10.0
        assert exc.in_flight == 42

    def test_attributes_default_none(self):
        """New attributes should default to None when not provided."""
        exc = OperationTimedOut()
        assert exc.timeout is None
        assert exc.in_flight is None
        assert exc.errors is None
        assert exc.last_host is None

    def test_backward_compat_positional(self):
        """Existing two-positional-arg form should still work."""
        exc = OperationTimedOut({'h': 'err'}, 'host1')
        assert exc.errors == {'h': 'err'}
        assert exc.last_host == 'host1'
        assert exc.timeout is None
        assert exc.in_flight is None


class ClusterTest(unittest.TestCase):

    def test_tuple_for_contact_points(self):
        cluster = Cluster(contact_points=[('localhost', 9045), ('127.0.0.2', 9046), '127.0.0.3'], port=9999)
        self.addCleanup(cluster.shutdown)
        # Refactored for clarity
        addr_info = socket.getaddrinfo("localhost", 80)
        sockaddr_tuples = [info[4] for info in addr_info]  # info[4] is sockaddr
        localhost_addr = set([sockaddr[0] for sockaddr in sockaddr_tuples])
        for cp in cluster.endpoints_resolved:
            if cp.address in localhost_addr:
                assert cp.port == 9045
            elif cp.address == '127.0.0.2':
                assert cp.port == 9046
            else:
                assert cp.address == '127.0.0.3'
                assert cp.port == 9999

    def test_invalid_contact_point_types(self):
        with pytest.raises(ValueError):
            Cluster(contact_points=[None], protocol_version=4, connect_timeout=1)
        with pytest.raises(TypeError):
            Cluster(contact_points="not a sequence", protocol_version=4, connect_timeout=1)

    def test_port_str(self):
        """Check port passed as string is converted and checked properly"""
        cluster = Cluster(contact_points=['127.0.0.1'], port='1111')
        self.addCleanup(cluster.shutdown)
        for cp in cluster.endpoints_resolved:
            if cp.address in ('::1', '127.0.0.1'):
                assert cp.port == 1111

        with pytest.raises(ValueError):
            cluster = Cluster(contact_points=['127.0.0.1'], port='string')


    def test_port_range(self):
        for invalid_port in [0, 65536, -1]:
            with pytest.raises(ValueError):
                cluster = Cluster(contact_points=['127.0.0.1'], port=invalid_port)

    def test_control_connection_query_fallback_modes(self):
        default_cluster = Cluster()
        self.addCleanup(default_cluster.shutdown)
        assert default_cluster.allow_control_connection_query_fallback is ControlConnectionQueryFallback.Disabled
        with pytest.raises(TypeError):
            Cluster(allow_control_connection_query_fallback=False)
        with pytest.raises(TypeError):
            Cluster(allow_control_connection_query_fallback=True)
        fallback_cluster = Cluster(
            allow_control_connection_query_fallback=ControlConnectionQueryFallback.Fallback)
        self.addCleanup(fallback_cluster.shutdown)
        assert fallback_cluster.allow_control_connection_query_fallback \
            is ControlConnectionQueryFallback.Fallback
        skip_pool_cluster = Cluster(
            allow_control_connection_query_fallback=ControlConnectionQueryFallback.SkipPoolCreation)
        self.addCleanup(skip_pool_cluster.shutdown)
        assert skip_pool_cluster.allow_control_connection_query_fallback \
            is ControlConnectionQueryFallback.SkipPoolCreation

    def test_control_connection_query_fallback_no_node_pool_mode_skips_pool_creation(self):
        cluster = Cluster(
            allow_control_connection_query_fallback=ControlConnectionQueryFallback.SkipPoolCreation,
        )
        self.addCleanup(cluster.shutdown)
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())

        with patch.object(Session, "add_or_renew_pool") as mocked_add_or_renew_pool:
            session = Session(cluster, [host])

        mocked_add_or_renew_pool.assert_not_called()
        assert session._initial_connect_futures == set()
        assert session._pools == {}
        assert session.update_created_pools() == set()

        same_keyspace_session = Session(cluster, [host])
        assert same_keyspace_session.keyspace is None
        with pytest.raises(InvalidRequest, match='already attached'):
            Session(cluster, [host], keyspace='different')

    def test_control_connection_query_fallback_no_node_pool_empty_keyspace_is_unset(self):
        cluster = Cluster(
            allow_control_connection_query_fallback=ControlConnectionQueryFallback.SkipPoolCreation,
        )
        self.addCleanup(cluster.shutdown)
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())

        empty_session = Session(cluster, [host], keyspace='')
        assert cluster.control_connection._get_application_keyspace() is None

        none_session = Session(cluster, [host], keyspace=None)
        assert empty_session.keyspace == ''
        assert none_session.keyspace is None
        with pytest.raises(InvalidRequest, match='already attached'):
            Session(cluster, [host], keyspace='different')

    def test_control_connection_query_fallback_fallback_tolerates_empty_initial_pools(self):
        cluster = Cluster(
            allow_control_connection_query_fallback=ControlConnectionQueryFallback.Fallback,
        )
        self.addCleanup(cluster.shutdown)
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        future = Future()
        future.set_result(False)

        with patch.object(Session, "add_or_renew_pool", return_value=future) as mocked_add_or_renew_pool:
            session = Session(cluster, [host])

        mocked_add_or_renew_pool.assert_called_once_with(host, is_host_addition=False)
        assert session._initial_connect_futures == {future}
        assert session._pools == {}
        assert set(cluster.control_connection._application_sessions) == set()
        assert cluster.control_connection._get_application_keyspace() is _NOT_SET

    def test_on_add_waits_until_every_session_pool_is_scheduled(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        def make_session():
            session = new_session_with_pool_state()
            session.cluster = cluster
            session._profile_manager = cluster.profile_manager
            session.shutdown = Mock()
            session.update_created_pools = Mock(
                wraps=session.update_created_pools)
            return session

        first_session = make_session()
        second_session = make_session()
        first_pool = Mock(
            host=host, is_shutdown=False, host_distance=HostDistance.LOCAL)
        second_pool = Mock(
            host=host, is_shutdown=False, host_distance=HostDistance.LOCAL)

        first_future = Future()
        first_future.set_result(True)
        second_future = Future()
        reconciliation_future = Future()

        def add_first_pool(pool_host, is_host_addition, **kwargs):
            first_session._pools[pool_host] = first_pool
            return first_future

        def add_second_pool(pool_host, is_host_addition, **kwargs):
            return second_future if is_host_addition else reconciliation_future

        first_session.add_or_renew_pool = Mock(side_effect=add_first_pool)
        second_session.add_or_renew_pool = Mock(side_effect=add_second_pool)
        cluster.sessions = (first_session, second_session)

        listener = Mock()
        cluster.register_listener(listener)

        cluster.on_add(host, refresh_nodes=False)

        first_session.add_or_renew_pool.assert_called_once_with(
            host, is_host_addition=True, _on_pool_recovered=ANY)
        second_session.add_or_renew_pool.assert_called_once_with(
            host, is_host_addition=True, _on_pool_recovered=ANY)
        listener.on_add.assert_not_called()
        assert host.is_up is None

        # Model the pending task publishing its pool before completing.
        second_session._pools[host] = second_pool
        second_future.set_result(True)

        listener.on_add.assert_called_once_with(host)
        assert host.is_up is True
        first_session.update_created_pools.assert_called_once_with()
        second_session.update_created_pools.assert_called_once_with()

    def test_on_up_waits_until_every_session_pool_is_scheduled(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        cluster.scheduler.schedule = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        replacement_callback = Mock()
        with host.lock:
            host._pending_host_addition = True
            host._pending_host_addition_callback = replacement_callback

        first_future = Future()
        first_future.set_result(True)
        second_future = Future()
        first_session = Mock()
        first_session.add_or_renew_pool.return_value = first_future
        second_session = Mock()
        second_session.add_or_renew_pool.return_value = second_future
        cluster.sessions = (first_session, second_session)

        listener = Mock()
        cluster.register_listener(listener)

        cluster.on_up(host)

        first_session.add_or_renew_pool.assert_called_once_with(
            host, is_host_addition=False)
        second_session.add_or_renew_pool.assert_called_once_with(
            host, is_host_addition=False)
        assert host.is_up is False
        assert host._currently_handling_node_up
        assert host._pending_host_addition_callback is replacement_callback
        listener.on_up.assert_not_called()

        second_future.set_result(False)

        replacement_handler = host._reconnection_handler
        assert replacement_handler is not None
        assert replacement_handler.is_host_addition
        assert replacement_handler.on_add is replacement_callback
        assert host.is_up is False
        assert not host._currently_handling_node_up
        assert host._pending_host_addition_callback is replacement_callback
        listener.on_up.assert_not_called()
        first_session.remove_pool.assert_has_calls([call(host), call(host)])
        second_session.remove_pool.assert_has_calls([call(host), call(host)])

    def test_on_up_ignores_removed_host(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        cluster.remove_host(host)

        session = Mock()
        session.add_or_renew_pool = Mock()
        session.update_created_pools = Mock()
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)

        cluster.on_up(host)

        session.remove_pool.assert_not_called()
        session.add_or_renew_pool.assert_not_called()
        cluster._prepare_all_queries.assert_not_called()
        cluster.profile_manager.on_up.assert_not_called()
        cluster.control_connection.on_up.assert_not_called()
        listener.on_up.assert_not_called()
        assert not host._currently_handling_node_up

    def test_retired_host_up_future_cannot_touch_replacement(self):
        for outcome in ('success', 'failure', 'exception'):
            with self.subTest(outcome=outcome):
                cluster = Cluster()
                self.addCleanup(cluster.shutdown)
                cluster.profile_manager = Mock()
                cluster.profile_manager.distance.return_value = HostDistance.LOCAL
                cluster.control_connection.on_up = Mock()
                cluster.control_connection.on_down = Mock()
                cluster.control_connection.on_remove = Mock()
                cluster._prepare_all_queries = Mock()
                cluster._start_reconnector = Mock()

                host = Host('127.0.0.1', SimpleConvictionPolicy,
                            host_id=uuid.uuid4())
                cluster.metadata.add_or_return_host(host)
                host.set_down()
                future = Future()
                session = new_session_with_pool_state()
                session.add_or_renew_pool = Mock(return_value=future)
                session.on_remove = Mock()
                session.update_created_pools = Mock()
                session.remove_pool = Mock(wraps=session.remove_pool)
                cluster.sessions = (session,)
                listener = Mock()
                cluster.register_listener(listener)

                cluster.on_up(host)
                cluster.remove_host(host)
                replacement = Host('127.0.0.1', SimpleConvictionPolicy,
                                   host_id=host.host_id)
                assert replacement is not host
                cluster.metadata.add_or_return_host(replacement)
                replacement_pool = Mock(host=replacement, is_shutdown=False)
                session._pools[replacement] = replacement_pool
                remove_count = session.remove_pool.call_count

                if outcome == 'exception':
                    future.set_exception(RuntimeError('pool failed'))
                else:
                    future.set_result(outcome == 'success')

                assert host.is_up is False
                assert not host._currently_handling_node_up
                assert cluster.metadata.get_host_by_host_id(host.host_id) is replacement
                assert session._pools[replacement] is replacement_pool
                assert session.remove_pool.call_count == remove_count
                session.update_created_pools.assert_not_called()
                replacement_pool.shutdown.assert_not_called()
                listener.on_up.assert_not_called()
                listener.on_down.assert_not_called()
                cluster.profile_manager.on_down.assert_not_called()
                cluster.control_connection.on_down.assert_not_called()
                cluster._start_reconnector.assert_not_called()

    def test_retired_host_up_without_future_is_discarded(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        session = Mock()
        session.add_or_renew_pool.side_effect = lambda *_args, **_kwargs: (
            cluster.remove_host(host))
        cluster.sessions = (session,)

        cluster.on_up(host)

        assert host.is_up is False
        assert not host._currently_handling_node_up

    def test_retired_host_synchronous_up_failure_skips_cleanup(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._start_reconnector = Mock()
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        session = Mock()

        def remove_then_fail(*_args, **_kwargs):
            cluster.remove_host(host)
            raise RuntimeError('pool scheduling failed')

        session.add_or_renew_pool.side_effect = remove_then_fail
        cluster.sessions = (session,)

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            cluster.on_up(host)

        assert host.is_up is False
        assert not host._currently_handling_node_up
        cluster.profile_manager.on_down.assert_not_called()
        cluster.control_connection.on_down.assert_not_called()
        cluster._start_reconnector.assert_not_called()

    def test_remove_orders_notifications_after_inflight_up_completion(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = future
        cluster.sessions = (session,)
        callback_started = Event()
        release_callback = Event()
        removal_finished = Event()
        callback_order = []

        def on_listener_up(_host):
            callback_started.set()
            assert release_callback.wait(5)
            callback_order.append('up')

        listener = Mock()
        listener.on_up.side_effect = on_listener_up
        listener.on_remove.side_effect = lambda _host: callback_order.append('remove')
        cluster.register_listener(listener)
        cluster.on_up(host)

        completion_thread = Thread(target=lambda: future.set_result(True))

        def remove_host():
            try:
                cluster.remove_host(host)
            finally:
                removal_finished.set()

        remove_thread = Thread(target=remove_host)
        completion_thread.start()
        try:
            assert callback_started.wait(5)
            remove_thread.start()
            assert removal_finished.wait(5)
            assert host._is_removed
            assert callback_order == []
        finally:
            release_callback.set()
            completion_thread.join(5)
            if remove_thread.ident is not None:
                remove_thread.join(5)

        assert not completion_thread.is_alive()
        assert not remove_thread.is_alive()
        assert callback_order.index('up') < callback_order.index('remove')
        session.update_created_pools.assert_not_called()
        assert host._is_removed

    def test_remove_releases_coordination_lock_before_notifications(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.on_remove = Mock()
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        lock_acquired = Event()
        observations = []

        def on_listener_remove(_host):
            observations.extend((
                cluster.metadata.get_host_by_host_id(host.host_id) is None,
                host._is_removed))

            def acquire_callback_lock():
                with cluster._lifecycle.transaction():
                    lock_acquired.set()

            lock_thread = Thread(target=acquire_callback_lock)
            lock_thread.start()
            observations.append(lock_acquired.wait(2))
            lock_thread.join(2)
            observations.append(not lock_thread.is_alive())

        listener = Mock()
        listener.on_remove.side_effect = on_listener_remove
        cluster.register_listener(listener)

        cluster.remove_host(host)

        assert observations == [True, True, True, True]
        listener.on_remove.assert_called_once_with(host)
        cluster.control_connection.on_remove.assert_called_once_with(
            host, trigger_reconciliation=True)

    def test_replacement_orders_notifications_after_inflight_up_completion(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        cluster.on_add = Mock()
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = future
        cluster.sessions = (session,)
        callback_started = Event()
        release_callback = Event()
        replacement_finished = Event()
        callback_order = []

        def on_listener_up(_host):
            callback_started.set()
            assert release_callback.wait(5)
            callback_order.append('up')

        listener = Mock()
        listener.on_up.side_effect = on_listener_up
        listener.on_remove.side_effect = lambda _host: callback_order.append('remove')
        cluster.register_listener(listener)
        cluster.on_up(host)

        completion_thread = Thread(target=lambda: future.set_result(True))

        def replace_host():
            try:
                cluster.add_host(host.endpoint, host_id=uuid.uuid4())
            finally:
                replacement_finished.set()

        replacement_thread = Thread(target=replace_host)
        completion_thread.start()
        try:
            assert callback_started.wait(5)
            replacement_thread.start()
            assert replacement_finished.wait(5)
            assert host._is_removed
            assert callback_order == []
        finally:
            release_callback.set()
            completion_thread.join(5)
            if replacement_thread.ident is not None:
                replacement_thread.join(5)

        assert not completion_thread.is_alive()
        assert not replacement_thread.is_alive()
        assert replacement_finished.is_set()
        assert callback_order.index('up') < callback_order.index('remove')
        assert cluster.metadata.get_host_by_host_id(host.host_id) is None
        assert cluster.metadata.get_host(host.endpoint).host_id != host.host_id

    def test_endpoint_move_orders_notifications_after_inflight_up_completion(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        cluster.on_add = Mock()
        host = Host(DefaultEndPoint('127.0.0.1'), SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = future
        cluster.sessions = (session,)
        callback_started = Event()
        release_callback = Event()
        move_finished = Event()
        callback_order = []

        def on_listener_up(_host):
            callback_started.set()
            assert release_callback.wait(5)
            callback_order.append('up')

        listener = Mock()
        listener.on_up.side_effect = on_listener_up
        listener.on_remove.side_effect = lambda _host: callback_order.append('remove')
        cluster.register_listener(listener)
        cluster.on_up(host)

        completion_thread = Thread(target=lambda: future.set_result(True))
        move_errors = []

        def move_host():
            try:
                cluster.replace_host_endpoint(
                    host, DefaultEndPoint('127.0.0.2'))
            except Exception as exc:
                move_errors.append(exc)
            finally:
                move_finished.set()

        move_thread = Thread(target=move_host)
        completion_thread.start()
        try:
            assert callback_started.wait(5)
            move_thread.start()
            assert move_finished.wait(5)
            assert host._is_removed
            assert callback_order == []
        finally:
            release_callback.set()
            completion_thread.join(5)
            if move_thread.ident is not None:
                move_thread.join(5)

        assert not completion_thread.is_alive()
        assert not move_thread.is_alive()
        assert not move_errors
        assert callback_order.index('up') < callback_order.index('remove')
        assert host._is_removed
        assert cluster.metadata.get_host_by_host_id(host.host_id) is not host

    def test_reentrant_removal_stops_up_completion(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = future
        cluster.sessions = (session,)
        removing_listener = Mock()
        removing_listener.on_up.side_effect = cluster.remove_host
        following_listener = Mock()
        cluster.register_listener(removing_listener)
        cluster.register_listener(following_listener)
        cluster._listeners = SimpleNamespace(
            copy=lambda: (removing_listener, following_listener))
        cluster.on_up(host)

        future.set_result(True)

        assert host._is_removed
        assert host.is_up is False
        assert not host._currently_handling_node_up
        session.update_created_pools.assert_not_called()
        assert (removing_listener.on_up.call_count +
                following_listener.on_up.call_count) == 1

    def test_remove_host_continues_after_policy_callback_failure(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        host, _ = cluster.add_host(
            DefaultEndPoint('127.0.0.1'), signal=False,
            host_id=uuid.uuid4())
        cluster.profile_manager.on_remove = Mock(
            side_effect=RuntimeError('policy removal failed'))
        session = Mock()
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)
        cluster.control_connection.on_remove = Mock()

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            cluster.remove_host(
                host, trigger_reconciliation=False,
                suppress_callback_errors=True)

        assert cluster.metadata.get_host_by_host_id(host.host_id) is None
        assert host._is_removed
        session.on_remove.assert_called_once_with(
            host, trigger_reconciliation=False)
        listener.on_remove.assert_called_once_with(host)
        cluster.control_connection.on_remove.assert_called_once_with(
            host, trigger_reconciliation=False)

    def test_failed_replacement_add_removes_partial_pools_and_reconnects(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._start_reconnector = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        def make_session(pool_future):
            session = new_session_with_pool_state()
            session.cluster = cluster
            session._profile_manager = cluster.profile_manager
            session.is_shutdown = False
            session.submit = lambda fn, *args, **kwargs: fn(*args, **kwargs)
            session.add_or_renew_pool = Mock(return_value=pool_future)
            session.update_created_pools = Mock(
                wraps=session.update_created_pools)
            session.shutdown = Mock()
            return session

        successful_future = Future()
        failed_future = Future()
        successful_session = make_session(successful_future)
        failed_session = make_session(failed_future)
        cluster.sessions = (successful_session, failed_session)

        listener = Mock()
        cluster.register_listener(listener)

        cluster.on_add(
            host, refresh_nodes=False, reconcile_pools_on_failure=True)

        partial_pool = Mock(host=host, is_shutdown=False)
        partial_pool.get_state.return_value = {"open_count": 1}
        successful_session._pools[host] = partial_pool
        successful_future.set_result(True)

        # The healthy pool makes the failing session's DOWN signal look like
        # an isolated connection failure, so Cluster.on_down() discounts it.
        cluster.signal_connection_failure(
            host, ConnectionException("pool creation failed"),
            is_host_addition=True, expect_host_to_be_down=True)
        assert host.is_up is None
        cluster._start_reconnector.assert_not_called()

        failed_future.set_result(False)

        assert host.is_up is False
        assert successful_session._pools == {}
        partial_pool.shutdown.assert_called_once_with()
        successful_session.update_created_pools.assert_called_once_with(
            excluded_host=host, hosts=ANY)
        failed_session.update_created_pools.assert_called_once_with(
            excluded_host=host, hosts=ANY)
        cluster._start_reconnector.assert_called_once_with(
            host, is_host_addition=True,
            on_add_reconnection=ANY, start=False, addition_token=ANY)
        listener.on_add.assert_not_called()

    def _replacement_callback_failure_setup(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()
        cluster.scheduler.schedule = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        host = Host('127.0.0.1', SimpleConvictionPolicy,
                    host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        sibling = Host('127.0.0.2', SimpleConvictionPolicy,
                       host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(sibling)
        events = Mock()
        events.attach_mock(cluster.profile_manager.on_down, 'policy')
        futures = (Future(), Future())
        sessions = []
        for index, future in enumerate(futures):
            session = new_session_with_pool_state()
            session.cluster = cluster
            session._profile_manager = cluster.profile_manager
            session.is_shutdown = False
            session.shutdown = Mock()
            session.on_remove = Mock()
            # Pool shutdown remains pending while synchronous removal clears
            # both indexes. Recovery must not wait for this future.
            session.submit = Mock(return_value=Future())
            session.add_or_renew_pool = Mock(return_value=future)
            session.remove_pool = Mock(wraps=session.remove_pool)
            session.update_created_pools = Mock(return_value=set())
            events.attach_mock(session.remove_pool, 'remove_%d' % index)
            events.attach_mock(session.update_created_pools,
                               'reconcile_%d' % index)
            sessions.append(session)
        cluster.sessions = tuple(sessions)
        listener = Mock()
        cluster.register_listener(listener)
        state = SimpleNamespace(
            cluster=cluster, host=host, sibling=sibling,
            sessions=tuple(sessions), future=futures[1], events=events,
            listener=listener, reconnector=None)
        start_reconnector = cluster._start_reconnector

        def install(*args, **kwargs):
            handler = start_reconnector(*args, **kwargs)
            if handler is None:
                return None
            handler.start = Mock(wraps=handler.start)
            handler.cancel = Mock(wraps=handler.cancel)
            events.attach_mock(handler.start, 'start')
            state.reconnector = handler
            return handler

        cluster._start_reconnector = Mock(side_effect=install)
        events.attach_mock(cluster._start_reconnector, 'install')
        cluster.on_add(
            host, refresh_nodes=False, reconcile_pools_on_failure=True)
        for session in sessions:
            session._pools[host] = Mock(host=host)
            session._pool_generations[host] = object()
        futures[0].set_result(True)
        return state

    def test_replacement_recovery_continues_after_callback_errors(self):
        for failing_stages in (('policy',), ('remove_0',),
                               ('reconcile_0',),
                               ('policy', 'remove_0', 'reconcile_0')):
            with self.subTest(failing_stages=failing_stages):
                state = self._replacement_callback_failure_setup()
                for stage in failing_stages:
                    getattr(state.events, stage).side_effect = RuntimeError(
                        stage)
                if 'policy' in failing_stages:
                    def detach_sessions_then_fail(_host):
                        state.cluster.sessions = ()
                        raise RuntimeError('policy')

                    state.events.policy.side_effect = detach_sessions_then_fail

                # Reconciliation callbacks can publish more topology. Later
                # sessions must still receive the snapshot taken beforehand.
                discovered_host = Host(
                    '127.0.0.3', SimpleConvictionPolicy, host_id=uuid.uuid4())
                if 'reconcile_0' in failing_stages:
                    def publish_then_fail(*args, **kwargs):
                        state.cluster.metadata.add_or_return_host(
                            discovered_host)
                        raise RuntimeError('reconcile_0')

                    state.events.reconcile_0.side_effect = publish_then_fail

                with self.assertLogs(
                        'cassandra.cluster', level='ERROR') as logs:
                    state.future.set_result(False)

                assert [c[0] for c in state.events.mock_calls] == [
                    'policy', 'remove_0', 'remove_1', 'install',
                    'reconcile_0', 'reconcile_1', 'start']
                assert len(logs.records) == len(failing_stages)
                for stage, record in zip(failing_stages, logs.records):
                    assert str(record.exc_info[1]) == stage
                    assert str(state.host) in record.getMessage()
                    if stage != 'policy':
                        assert str(state.sessions[0]) in record.getMessage()
                for index, session in enumerate(state.sessions):
                    if 'remove_%d' % index not in failing_stages:
                        assert state.host not in session._pools
                        assert state.host not in session._pool_generations
                        session.submit.assert_called_once()
                first, second = state.sessions
                snapshot = first.update_created_pools.call_args.kwargs['hosts']
                assert isinstance(snapshot, tuple)
                assert set(snapshot) == {state.host, state.sibling}
                for session in (first, second):
                    session.update_created_pools.assert_called_once_with(
                        excluded_host=state.host, hosts=snapshot)
                    assert (session.update_created_pools.call_args
                            .kwargs['hosts'] is snapshot)
                state.cluster._start_reconnector.assert_called_once_with(
                    state.host, is_host_addition=True,
                    on_add_reconnection=ANY, start=False,
                    addition_token=ANY)
                assert state.host._reconnection_handler is state.reconnector
                state.reconnector.start.assert_called_once_with()
                state.reconnector.cancel.assert_not_called()
                assert state.host.is_up is False
                state.listener.on_add.assert_not_called()

    def test_replacement_recovery_preserves_newer_handler(self):
        state = self._replacement_callback_failure_setup()
        newer_handler = Mock()

        def replace_handler_then_fail(*args, **kwargs):
            state.host.get_and_set_reconnection_handler(newer_handler)
            raise RuntimeError('reconciliation failed')

        state.sessions[0].update_created_pools.side_effect = (
            replace_handler_then_fail)
        with self.assertLogs('cassandra.cluster', level='ERROR'):
            state.future.set_result(False)

        state.sessions[1].update_created_pools.assert_called_once()
        state.reconnector.start.assert_not_called()
        state.reconnector.cancel.assert_called_once_with()
        newer_handler.cancel.assert_not_called()
        assert state.host._reconnection_handler is newer_handler

    def test_replacement_recovery_cannot_install_after_supersession(self):
        for stage, action in (('before_start', 'add'),
                              ('before_start', 'up'),
                              ('connection_factory', 'add'),
                              ('connection_factory', 'up')):
            with self.subTest(stage=stage, action=action):
                state = self._replacement_callback_failure_setup()
                cluster, host = state.cluster, state.host
                newer_handler = Mock()

                def supersede():
                    if action == 'add':
                        cluster._lifecycle.claim_addition(host)
                    else:
                        assert cluster._lifecycle.begin_up(host)
                    host.get_and_set_reconnection_handler(newer_handler)

                if stage == 'before_start':
                    install = cluster._start_reconnector.side_effect

                    def supersede_then_install(*args, **kwargs):
                        supersede()
                        return install(*args, **kwargs)

                    cluster._start_reconnector.side_effect = (
                        supersede_then_install)
                else:
                    def supersede_during_factory(_host):
                        supersede()
                        return Mock()

                    cluster._make_connection_factory.side_effect = (
                        supersede_during_factory)

                state.future.set_result(False)

                cluster._start_reconnector.assert_called_once()
                assert host._reconnection_handler is newer_handler
                newer_handler.cancel.assert_not_called()
                assert state.reconnector is None
                cluster.scheduler.schedule.assert_not_called()
                for session in state.sessions:
                    session.update_created_pools.assert_not_called()

    def test_replacement_recovery_stops_when_retired_during_callback(self):
        for action in ('remove', 'shutdown'):
            with self.subTest(action=action):
                state = self._replacement_callback_failure_setup()
                callback_started = Event()
                release_callback = Event()

                def block_then_fail(*args, **kwargs):
                    callback_started.set()
                    assert release_callback.wait(5)
                    raise RuntimeError('reconciliation failed')

                state.sessions[0].update_created_pools.side_effect = (
                    block_then_fail)
                completion = Thread(
                    target=lambda: state.future.set_result(False))
                with self.assertLogs('cassandra.cluster', level='ERROR'):
                    completion.start()
                    try:
                        assert callback_started.wait(5)
                        if action == 'remove':
                            state.cluster.remove_host(
                                state.host, trigger_reconciliation=False)
                        else:
                            state.cluster.shutdown()
                    finally:
                        release_callback.set()
                        completion.join(5)

                assert not completion.is_alive()
                state.sessions[1].update_created_pools.assert_not_called()
                state.reconnector.start.assert_not_called()
                assert state.reconnector.cancel.called
                assert state.host._reconnection_handler is None
                state.listener.on_add.assert_not_called()

    def test_replacement_auth_failure_survives_cleanup_errors(self):
        state = self._replacement_callback_failure_setup()
        cluster, host = state.cluster, state.host
        cluster.executor.shutdown()
        cluster.executor = Mock()
        cluster.executor.submit.return_value = Future()
        cluster._discount_down_events = False
        # Queue DOWN before the aggregate result classifies authentication.
        cluster.on_down(host, is_host_addition=True)
        restart_task, *restart_args = cluster.executor.submit.call_args.args
        existing_handler = Mock()
        host.get_and_set_reconnection_handler(existing_handler)
        state.events.reset_mock()
        for stage in ('policy', 'remove_0', 'reconcile_0'):
            getattr(state.events, stage).side_effect = RuntimeError(stage)

        with self.assertLogs('cassandra.cluster', level='ERROR') as logs:
            state.future.set_result(None)

        assert len(logs.records) == 3
        assert [c[0] for c in state.events.mock_calls] == [
            'policy', 'remove_0', 'remove_1', 'reconcile_0', 'reconcile_1']
        assert not host._lifecycle_pending
        existing_handler.cancel.assert_called_once_with()
        restart_task(*restart_args)
        cluster._start_reconnector.assert_not_called()
        cluster.scheduler.schedule.assert_not_called()
        assert not host.is_currently_reconnecting()
        assert not host._currently_handling_node_down
        state.listener.on_add.assert_not_called()

        state.events.policy.side_effect = None
        state.events.remove_0.side_effect = None
        state.events.reconcile_0.side_effect = None
        cluster.on_down(host, is_host_addition=False)
        assert cluster.executor.submit.call_count == 2
        restart_task, *restart_args = cluster.executor.submit.call_args.args
        restart_task(*restart_args)
        assert host._reconnection_handler is state.reconnector
        assert state.reconnector.is_host_addition
        assert state.reconnector.on_add is host._pending_host_addition_callback
        cluster.scheduler.schedule.assert_called_once()

    def test_replacement_callback_failure_stops_after_retirement(self):
        for stage in ('policy', 'remove_0', 'reconcile_0'):
            for action in ('remove', 'shutdown', 'supersede'):
                with self.subTest(stage=stage, action=action):
                    state = self._replacement_callback_failure_setup()
                    cluster, host = state.cluster, state.host
                    newer_handler = Mock()
                    replacement = None

                    def retire_then_fail(*args, **kwargs):
                        nonlocal replacement
                        if action == 'remove':
                            cluster.remove_host(
                                host, trigger_reconciliation=False)
                            replacement, _ = cluster.add_host(
                                host.endpoint, signal=False,
                                host_id=uuid.uuid4())
                            replacement.get_and_set_reconnection_handler(
                                newer_handler)
                        elif action == 'shutdown':
                            cluster.shutdown()
                        else:
                            cluster._lifecycle.claim_addition(host)
                            host.get_and_set_reconnection_handler(
                                newer_handler)
                        raise RuntimeError('retired during ' + stage)

                    getattr(state.events, stage).side_effect = retire_then_fail
                    with self.assertLogs('cassandra.cluster', level='ERROR'):
                        state.future.set_result(False)

                    state.sessions[1].update_created_pools.assert_not_called()
                    if stage != 'reconcile_0':
                        state.sessions[1].remove_pool.assert_not_called()
                        cluster._start_reconnector.assert_not_called()
                    else:
                        state.reconnector.start.assert_not_called()
                        assert state.reconnector.cancel.called
                    newer_handler.cancel.assert_not_called()
                    if replacement is not None:
                        assert (cluster.metadata.get_host(host.endpoint) is
                                replacement)
                        assert (replacement._reconnection_handler is
                                newer_handler)
                    elif action == 'supersede':
                        assert host._reconnection_handler is newer_handler
                    state.listener.on_add.assert_not_called()

    def test_replacement_auth_failure_invalidates_queued_restart(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        cluster.executor.submit.return_value = Future()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        session = new_session_with_pool_state()
        session.cluster = cluster
        session._profile_manager = cluster.profile_manager
        session.keyspace = None
        session.is_shutdown = False
        session.shutdown = Mock()
        session.update_created_pools = Mock(return_value=set())

        def submit(fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as exc:
                future.set_exception(exc)
            return future

        session.submit = submit
        cluster.sessions.add(session)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=AuthenticationFailed('bad credentials')):
            cluster.on_add(
                host, refresh_nodes=False,
                reconcile_pools_on_failure=True)

        replacement_callback = host._pending_host_addition_callback
        assert replacement_callback is not None
        cluster.executor.submit.assert_called_once()
        restart_task, *restart_args = cluster.executor.submit.call_args.args
        restart_task(*restart_args)

        assert not host.is_currently_reconnecting()
        assert not host._currently_handling_node_down
        cluster.scheduler.schedule.assert_not_called()

        cluster.on_down(host, is_host_addition=False)

        assert cluster.executor.submit.call_count == 2
        assert host._currently_handling_node_down

        restart_task, *restart_args = cluster.executor.submit.call_args.args
        restart_task(*restart_args)

        replacement_handler = host._reconnection_handler
        assert replacement_handler is not None
        assert replacement_handler.is_host_addition
        assert replacement_handler.on_add is replacement_callback
        assert not host._currently_handling_node_down

    def test_stale_down_worker_does_not_install_reconnector(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        host.set_down()
        host._currently_handling_node_down = True
        host._down_event_generation = 1

        session = Mock()

        def invalidate_down_generation(_host):
            with host.lock:
                host._down_event_generation += 1
                host._currently_handling_node_down = False

        session.on_down.side_effect = invalidate_down_generation
        cluster.sessions.add(session)

        Cluster.on_down_potentially_blocking.__wrapped__(
            cluster, host, is_host_addition=True,
            down_event_generation=1)

        cluster.profile_manager.on_down.assert_called_once_with(host)
        cluster.control_connection.on_down.assert_called_once_with(host)
        session.on_down.assert_called_once_with(host)
        cluster._start_reconnector.assert_not_called()
        assert not host._currently_handling_node_down

    def test_replacement_reconnector_preserves_recovery_context(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster._prepare_all_queries = Mock()
        cluster.control_connection.refresh_node_list_and_token_map = Mock()
        cluster.control_connection.on_add = Mock(
            wraps=cluster.control_connection.on_add)
        cluster.scheduler.schedule = Mock()

        probe_connections = [Mock(), Mock()]
        connection_factory = Mock(side_effect=probe_connections)
        cluster._make_connection_factory = Mock(
            return_value=connection_factory)

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        def submit(fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as exc:
                future.set_exception(exc)
            return future

        def make_session():
            session = new_session_with_pool_state()
            session.cluster = cluster
            session._profile_manager = cluster.profile_manager
            session.keyspace = None
            session.is_shutdown = False
            session.submit = submit
            session.update_created_pools = Mock(
                wraps=session.update_created_pools)
            session.shutdown = Mock()
            return session

        successful_session = make_session()
        failing_session = make_session()
        cluster.sessions = (successful_session, failing_session)

        created_pools = []

        def create_pool(pool_host, distance, session, _ownership=None):
            if session is failing_session:
                raise ConnectionException("pool creation failed")

            pool = Mock(
                host=pool_host, host_distance=distance,
                is_shutdown=False, _keyspace=None, _membership_lock=RLock())
            pool._lock_usable_connection.return_value = nullcontext(True)
            pool.get_state.return_value = {"open_count": 1}
            created_pools.append(pool)
            return pool

        listener = Mock()
        cluster.register_listener(listener)

        with patch('cassandra.cluster.HostConnection', side_effect=create_pool):
            cluster.on_add(
                host, refresh_nodes=False,
                reconcile_pools_on_failure=True)

            # Exercise two complete reconnector handoffs. On each attempt, the
            # first session's open pool makes the second session's DOWN signal
            # get discounted, so replacement-aware aggregate recovery is the
            # only owner that can install the successor.
            cluster.scheduler.schedule.call_args_list[0].args[1]()
            cluster.scheduler.schedule.call_args_list[1].args[1]()

        assert cluster.scheduler.schedule.call_count == 3
        pending_run = cluster.scheduler.schedule.call_args_list[2].args[1]
        assert host._reconnection_handler is pending_run.__self__
        assert host.is_up is False
        assert len(created_pools) == 3
        for pool in created_pools:
            pool.shutdown.assert_called_once_with()
        expected_reconciliation = [
            call(excluded_host=host, hosts=ANY)] * 3
        assert successful_session.update_created_pools.call_args_list == \
            expected_reconciliation
        assert failing_session.update_created_pools.call_args_list == \
            expected_reconciliation
        assert cluster.control_connection.on_add.call_args_list == \
            [call(host, False), call(host, True), call(host, True)]
        assert cluster.control_connection.refresh_node_list_and_token_map \
            .call_args_list == [
                call(force_token_rebuild=True),
                call(force_token_rebuild=True),
            ]
        listener.on_add.assert_not_called()

    def test_ignored_replacement_recovery_remains_pool_eligible(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster._prepare_all_queries = Mock()
        cluster.control_connection.on_add = Mock()
        cluster.scheduler.schedule = Mock()

        probe = Mock()
        cluster._make_connection_factory = Mock(
            return_value=Mock(return_value=probe))

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        pool_future = Future()
        session = new_session_with_pool_state()
        session.cluster = cluster
        session._profile_manager = cluster.profile_manager
        session.add_or_renew_pool = Mock(return_value=pool_future)
        session.update_created_pools = Mock(
            wraps=session.update_created_pools)
        session.shutdown = Mock()
        cluster.sessions = (session,)

        cluster.on_add(
            host, refresh_nodes=False, reconcile_pools_on_failure=True)
        pool_future.set_result(False)

        assert host.is_up is False
        assert host.is_currently_reconnecting()

        cluster.profile_manager.distance.return_value = HostDistance.IGNORED
        pending_run = cluster.scheduler.schedule.call_args.args[1]
        pending_run()

        assert host.is_up is True
        assert not host.is_currently_reconnecting()
        assert not host._pending_host_addition
        assert host._pending_host_addition_callback is None
        session.add_or_renew_pool.assert_called_once_with(
            host, is_host_addition=True, on_add_reconnection=ANY)
        probe.close.assert_called_once_with()

        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        session.update_created_pools()

        assert session.add_or_renew_pool.call_args_list[-1] == \
            call(host, False, _expected_state=ANY,
                 _expected_intent=ANY, _distance=HostDistance.LOCAL)

    def test_removed_ignored_replacement_retry_is_not_finalized(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.IGNORED
        cluster._prepare_all_queries = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        session = Mock()
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)

        def remove_during_refresh(added_host, refresh_nodes):
            assert added_host is host
            assert refresh_nodes
            cluster.remove_host(host, trigger_reconciliation=False)

        cluster.control_connection.on_add = Mock(
            side_effect=remove_during_refresh)

        cluster.on_add(
            host, refresh_nodes=True, reconcile_pools_on_failure=True,
            set_up_if_ignored=True)

        assert host._is_removed
        assert host.is_up is False
        listener.on_remove.assert_called_once_with(host)
        listener.on_add.assert_not_called()
        session.update_created_pools.assert_not_called()

    def test_unconvicted_replacement_retry_keeps_reconnecting(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster._prepare_all_queries = Mock()
        cluster.control_connection.on_add = Mock()
        cluster.scheduler.schedule = Mock()
        probe = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock(
            return_value=probe))

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        session = new_session_with_pool_state()
        session.cluster = cluster
        session._profile_manager = cluster.profile_manager
        session.keyspace = None
        session.is_shutdown = False
        session.shutdown = Mock()
        session.update_created_pools = Mock(return_value=set())

        def submit(fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as exc:
                future.set_exception(exc)
            return future

        session.submit = submit
        cluster.sessions.add(session)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=OperationTimedOut()):
            cluster.on_add(
                host, refresh_nodes=False,
                reconcile_pools_on_failure=True)
            first_handler = host._reconnection_handler
            first_handler.run()

        assert cluster.scheduler.schedule.call_count == 2
        assert host.is_currently_reconnecting()
        assert host._reconnection_handler is not first_handler
        probe.close.assert_called_once_with()

    def test_failed_replacement_keyspace_sync_starts_reconnector(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._start_reconnector = Mock()

        existing_reconnector = Mock()
        aggregate_reconnector = Mock()

        def install_reconnector(host, is_host_addition,
                                on_add_reconnection=None, start=True,
                                addition_token=None):
            old_reconnector = host.get_and_set_reconnection_handler(
                aggregate_reconnector)
            if old_reconnector:
                old_reconnector.cancel()
            return aggregate_reconnector

        cluster._start_reconnector.side_effect = install_reconnector

        def handle_down(host, is_host_addition, down_event_generation,
                        on_add_reconnection=None):
            host.get_and_set_reconnection_handler(existing_reconnector)

        cluster.on_down_potentially_blocking = Mock(
            side_effect=handle_down)

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        session = new_session_with_pool_state()
        session.cluster = cluster
        session._profile_manager = cluster.profile_manager
        session.keyspace = "new_keyspace"
        session.is_shutdown = False
        session.update_created_pools = Mock(return_value=set())
        session.shutdown = Mock()

        def submit(fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as exc:
                future.set_exception(exc)
            return future

        session.submit = submit
        cluster.sessions.add(session)

        new_pool = Mock(
            host=host, host_distance=HostDistance.LOCAL,
            is_shutdown=False, _keyspace="old_keyspace",
            _membership_lock=RLock())
        new_pool._lock_usable_connection.return_value = nullcontext(True)
        keyspace_error = ConnectionException("keyspace update failed")

        def fail_keyspace_update(_keyspace, callback):
            callback(new_pool, [keyspace_error])

        new_pool._set_keyspace_for_all_conns.side_effect = \
            fail_keyspace_update

        with patch('cassandra.cluster.HostConnection', return_value=new_pool):
            cluster.on_add(
                host, refresh_nodes=False,
                reconcile_pools_on_failure=True)

        assert host.is_up is False
        assert session._pools == {}
        new_pool.shutdown.assert_called_once_with()
        new_pool._set_keyspace_for_all_conns.assert_called_once_with(
            "new_keyspace", ANY)
        cluster.on_down_potentially_blocking.assert_called_once_with(
            host, True, ANY, on_add_reconnection=ANY)
        cluster._start_reconnector.assert_called_once_with(
            host, is_host_addition=True,
            on_add_reconnection=ANY, start=False, addition_token=ANY)
        existing_reconnector.cancel.assert_called_once_with()
        aggregate_reconnector.start.assert_called_once_with()
        assert host._reconnection_handler is aggregate_reconnector

    def test_unconvicted_replacement_failure_starts_reconnector(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._start_reconnector = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        session = new_session_with_pool_state()
        session.cluster = cluster
        session._profile_manager = cluster.profile_manager
        session.keyspace = None
        session.is_shutdown = False
        session.shutdown = Mock()
        session.update_created_pools = Mock(return_value=set())

        def submit(fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as exc:
                future.set_exception(exc)
            return future

        session.submit = submit
        cluster.sessions.add(session)

        # SimpleConvictionPolicy deliberately does not convict a host for an
        # OperationTimedOut. Aggregate replacement handling must still own the
        # retry after pool creation fails.
        with patch('cassandra.cluster.HostConnection',
                   side_effect=OperationTimedOut()):
            cluster.on_add(
                host, refresh_nodes=False,
                reconcile_pools_on_failure=True)

        assert host.is_up is False
        assert session._pools == {}
        session.update_created_pools.assert_called_once_with(
            excluded_host=host, hosts=ANY)
        cluster._start_reconnector.assert_called_once_with(
            host, is_host_addition=True,
            on_add_reconnection=ANY, start=False, addition_token=ANY)

    def test_pool_creation_cannot_publish_after_host_removal(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_remove = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        session = new_session_with_pool_state()
        session.cluster = cluster
        session._profile_manager = cluster.profile_manager
        session.keyspace = None
        session.is_shutdown = False
        session.shutdown = Mock()

        def submit(fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as exc:
                future.set_exception(exc)
            return future

        session.submit = submit
        cluster.sessions.add(session)

        new_pool = Mock(
            host=host, host_distance=HostDistance.LOCAL,
            is_shutdown=False, _keyspace=None, _membership_lock=RLock())
        new_pool._lock_usable_connection.return_value = nullcontext(True)

        def create_pool(*args, **kwargs):
            cluster.remove_host(host, trigger_reconciliation=False)
            return new_pool

        with patch('cassandra.cluster.HostConnection', side_effect=create_pool):
            future = session.add_or_renew_pool(
                host, is_host_addition=True)

        assert future.result() is False
        assert session._pools == {}
        new_pool.shutdown.assert_called_once_with()

    def test_removed_replacement_failure_does_not_reconcile(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._start_reconnector = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        pool_future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = pool_future
        cluster.sessions = (session,)

        cluster.on_add(
            host, refresh_nodes=False, reconcile_pools_on_failure=True)
        assert host._pending_host_addition_callback is not None
        cluster.remove_host(host, trigger_reconciliation=False)
        assert host._pending_host_addition_callback is None
        session.reset_mock()

        pool_future.set_result(False)

        session.remove_pool.assert_not_called()
        session.update_created_pools.assert_not_called()
        cluster._start_reconnector.assert_not_called()

    def test_replacement_removed_during_failure_cleanup_does_not_reconcile(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster._prepare_all_queries = Mock()

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        pool_future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = pool_future
        cluster.sessions = (session,)

        cluster.on_add(
            host, refresh_nodes=False, reconcile_pools_on_failure=True)

        replacement_id = uuid.uuid4()

        def remove_and_replace(_host):
            cluster.remove_host(host, trigger_reconciliation=False)
            cluster.add_host(
                host.endpoint, signal=False, host_id=replacement_id)

        session.remove_pool.side_effect = remove_and_replace
        pool_future.set_result(False)

        replacement = cluster.metadata.get_host_by_host_id(replacement_id)
        assert replacement is not None
        assert replacement.endpoint == host.endpoint
        session.update_created_pools.assert_not_called()
        assert not host.is_currently_reconnecting()

    def test_reconnector_cannot_be_installed_after_host_removal(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL

        host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)

        def remove_during_setup(_host):
            cluster.remove_host(host, trigger_reconciliation=False)
            return Mock()

        cluster._make_connection_factory = Mock(
            side_effect=remove_during_setup)

        result = cluster._start_reconnector(
            host, is_host_addition=True,
            on_add_reconnection=Mock())

        assert result is None
        assert host._is_removed
        assert not host.is_currently_reconnecting()

    def test_compression_autodisabled_without_libraries(self):
        with patch.dict('cassandra.cluster.locally_supported_compressions', {}, clear=True):
            with patch('cassandra.cluster.log') as patched_logger:
                cluster = Cluster(compression=True)
                self.addCleanup(cluster.shutdown)

        patched_logger.error.assert_called_once()
        assert cluster.compression is False

    def test_compression_validates_requested_algorithm(self):
        with patch.dict('cassandra.cluster.locally_supported_compressions', {}, clear=True):
            with pytest.raises(ValueError):
                Cluster(compression='lz4')

        with patch.dict('cassandra.cluster.locally_supported_compressions', {'lz4': ('c', 'd')}, clear=True):
            with patch('cassandra.cluster.log') as patched_logger:
                cluster = Cluster(compression='lz4')
                self.addCleanup(cluster.shutdown)

        patched_logger.error.assert_not_called()
        assert cluster.compression == 'lz4'

    def test_compression_type_validation(self):
        with pytest.raises(TypeError):
            Cluster(compression=123)

    def test_connection_factory_passes_compression_kwarg(self):
        endpoint = Mock(address='127.0.0.1')
        scenarios = [
            ({}, True, False),
            ({'snappy': ('c', 'd')}, True, True),
            ({'lz4': ('c', 'd')}, 'lz4', 'lz4'),
            ({'lz4': ('c', 'd'), 'snappy': ('c', 'd')}, False, False),
            ({'lz4': ('c', 'd'), 'snappy': ('c', 'd')}, None, False),
        ]

        for supported, configured, expected in scenarios:
            with patch.dict('cassandra.cluster.locally_supported_compressions', supported, clear=True):
                with patch.object(Cluster.connection_class, 'factory', autospec=True, return_value='connection') as factory:
                    cluster = Cluster(compression=configured)
                    self.addCleanup(cluster.shutdown)
                    conn = cluster.connection_factory(endpoint)

                assert conn == 'connection'
                assert factory.call_count == 1
                assert factory.call_args.kwargs['compression'] == expected
                assert cluster.compression == expected

    def test_session_id_is_stable_and_unique_per_cluster(self):
        cluster = Cluster()
        other = Cluster()
        self.addCleanup(cluster.shutdown)
        self.addCleanup(other.shutdown)

        assert isinstance(cluster.session_id, uuid.UUID)
        assert cluster.session_id == cluster.session_id
        assert cluster.session_id != other.session_id

    def test_session_id_is_read_only(self):
        """
        Every connection reports it at STARTUP, so it cannot change once any of
        them is open without breaking the correlation it exists for.
        """
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)

        with pytest.raises(AttributeError):
            cluster.session_id = uuid.uuid4()

    def test_connection_factory_reports_the_session_id_and_the_configuration(self):
        endpoint = Mock(address='127.0.0.1')
        with patch.object(Cluster.connection_class, 'factory', autospec=True, return_value='connection') as factory:
            cluster = Cluster()
            self.addCleanup(cluster.shutdown)
            cluster.connection_factory(endpoint)

        assert factory.call_args.kwargs['session_id'] == cluster.session_id
        assert isinstance(factory.call_args.kwargs['driver_config_reporter'], DriverConfigReporter)

    def test_sockopts_are_materialized(self):
        """
        They are applied to every socket the cluster opens and are read again to
        build the configuration report, so a one-shot iterable would leave
        whichever consumer ran second with nothing -- the report claiming an
        option is on while guaranteeing no connection ever sets it.
        """
        cluster = Cluster(sockopts=((6, 1, 1) for _ in range(1)))
        self.addCleanup(cluster.shutdown)

        # Twice: an iterable would be empty the second time round.
        assert cluster.sockopts == [(6, 1, 1)]
        assert cluster.sockopts == [(6, 1, 1)]

        unset = Cluster(sockopts=None)
        self.addCleanup(unset.shutdown)
        assert unset.sockopts is None

    def test_something_that_is_not_a_list_of_options_still_fails_at_connect(self):
        """
        sockopts is documented and public, and this constructor used to take
        anything: what is wrong with it showed up on the socket, at connect time.
        Materializing must not move that failure forward into a constructor that
        used to build.
        """
        cluster = Cluster(sockopts=42)
        self.addCleanup(cluster.shutdown)

        assert cluster.sockopts == 42

    def test_the_reporter_describes_the_cluster_that_owns_it(self):
        """
        The reporter reads its configuration off the cluster when a connection
        asks for the report, so it has to be pointed at the one that owns it.
        """
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)

        assert cluster._driver_config_reporter._cluster() is cluster

    def test_driver_config_reporting_can_be_toggled_after_construction(self):
        """
        The flag is a plain published attribute, so it is read when a connection
        is opened rather than captured at construction: setting it either way
        used to be silently inert, in both directions.
        """
        endpoint = Mock(address='127.0.0.1')

        def reporter_for(cluster):
            with patch.object(Cluster.connection_class, 'factory', autospec=True,
                              return_value='connection') as factory:
                cluster.connection_factory(endpoint)
            return factory.call_args.kwargs['driver_config_reporter']

        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        assert reporter_for(cluster) is not None
        cluster.driver_config_reporting_enabled = False
        assert reporter_for(cluster) is None

        # And back on again: a cluster built with reporting off must not be
        # permanently unable to report. Registered before the rebinding, since
        # afterwards the first cluster is no longer reachable to shut down.
        cluster = Cluster(driver_config_reporting_enabled=False)
        self.addCleanup(cluster.shutdown)
        assert reporter_for(cluster) is None
        cluster.driver_config_reporting_enabled = True
        assert isinstance(reporter_for(cluster), DriverConfigReporter)

    def test_connection_factory_passes_no_reporter_when_reporting_is_disabled(self):
        """
        A reporter left as None is how the setting reaches the connections. The
        session id is documented not to be affected by it.
        """
        endpoint = Mock(address='127.0.0.1')
        with patch.object(Cluster.connection_class, 'factory', autospec=True, return_value='connection') as factory:
            cluster = Cluster(driver_config_reporting_enabled=False)
            self.addCleanup(cluster.shutdown)
            cluster.connection_factory(endpoint)

        assert cluster.driver_config_reporting_enabled is False
        assert factory.call_args.kwargs['driver_config_reporter'] is None
        assert factory.call_args.kwargs['session_id'] == cluster.session_id

    def test_connection_factory_ignores_a_caller_supplied_session_id_and_reporter(self):
        """
        Both describe the Cluster to the server, so they are assigned rather than
        defaulted from the caller's kwargs: nothing may substitute the id that
        correlates this cluster's connections, nor a reporter the cluster's own
        setting turned off.
        """
        endpoint = Mock(address='127.0.0.1')
        with patch.object(Cluster.connection_class, 'factory', autospec=True, return_value='connection') as factory:
            cluster = Cluster(driver_config_reporting_enabled=False)
            self.addCleanup(cluster.shutdown)
            cluster.connection_factory(endpoint, session_id=uuid.uuid4(),
                                       driver_config_reporter=DriverConfigReporter(cluster))

        assert factory.call_args.kwargs['session_id'] == cluster.session_id
        assert factory.call_args.kwargs['driver_config_reporter'] is None


class HostReconnectionHandlerTest(unittest.TestCase):

    def setUp(self):
        self.host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())

    def make_handler(self, connection_factory=None, schedule=None, scheduler=None):
        handler = _HostReconnectionHandler(
            self.host, connection_factory or Mock(), False, Mock(), Mock(),
            scheduler or Mock(), schedule if schedule is not None else iter(()),
            self.host.get_and_set_reconnection_handler, new_handler=None)
        self.host.get_and_set_reconnection_handler(handler)
        return handler

    def test_releases_slot_when_it_gives_up(self):
        cases = (
            (AuthenticationFailed('bad credentials'), iter((0, 1.0))),
            (ConnectionException('refused'), iter((0,))),
        )
        for exc, schedule in cases:
            with self.subTest(exc=exc):
                handler = self.make_handler(
                    connection_factory=Mock(side_effect=exc),
                    schedule=schedule)

                handler.start()
                handler.run()

                assert not self.host.is_currently_reconnecting()

    def test_keeps_slot_while_retrying(self):
        cases = (
            ConnectionException('refused'),
            OverloadedErrorMessage(
                code=OverloadedErrorMessage.error_code,
                message='Too many authentication requests', info=None),
        )
        for exc in cases:
            with self.subTest(exc=exc):
                scheduler = Mock()
                handler = self.make_handler(
                    connection_factory=Mock(side_effect=exc),
                    schedule=iter((0, 1.0)), scheduler=scheduler)

                handler.start()
                handler.run()

                assert self.host._reconnection_handler is handler
                assert scheduler.schedule.call_count == 2

    def test_releases_slot_when_initial_schedule_is_empty(self):
        scheduler = Mock()
        schedule = ExponentialReconnectionPolicy(
            1.0, 60.0, max_attempts=0).new_schedule()
        handler = self.make_handler(schedule=schedule, scheduler=scheduler)

        handler.start()

        assert not self.host.is_currently_reconnecting()
        scheduler.schedule.assert_not_called()

    def test_never_releases_replacement(self):
        handler = self.make_handler()
        replacement = self.make_handler()

        handler.on_exception(AuthenticationFailed('bad credentials'), 1.0)

        assert self.host._reconnection_handler is replacement

    def test_later_down_event_restarts_after_terminal_failure(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.reconnection_policy = Mock()
        cluster.reconnection_policy.new_schedule.side_effect = (
            iter((0, 1.0)), iter((0, 1.0)))
        connection_factory = Mock(
            side_effect=AuthenticationFailed('bad credentials'))
        cluster._make_connection_factory = Mock(
            return_value=connection_factory)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.metadata.add_or_return_host(self.host)
        self.host.set_down()

        cluster._start_reconnector(self.host, is_host_addition=False)
        stopped_handler = self.host._reconnection_handler
        stopped_handler.run()
        assert not self.host.is_currently_reconnecting()

        pending_future = Future()
        cluster.executor.submit.return_value = pending_future
        cluster.on_down(self.host, is_host_addition=False)

        assert self.host._reconnection_handler is None
        assert self.host._currently_handling_node_down
        cluster.on_down(self.host, is_host_addition=False)
        cluster.executor.submit.assert_called_once()

        restart_task, *args = cluster.executor.submit.call_args.args
        restart_task(*args)

        assert self.host._reconnection_handler is not stopped_handler
        assert self.host.is_currently_reconnecting()
        assert not self.host._currently_handling_node_down

    def test_later_down_preserves_pending_host_addition(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.reconnection_policy = Mock()
        cluster.reconnection_policy.new_schedule.side_effect = (
            iter((0, 1.0)), iter((0, 1.0)))
        connection = Mock()
        connection_factory = Mock(side_effect=(
            AuthenticationFailed('bad credentials'), connection))
        cluster._make_connection_factory = Mock(
            return_value=connection_factory)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.profile_manager.on_add = Mock()
        cluster.control_connection.on_add = Mock()
        cluster._prepare_all_queries = Mock()
        cluster.on_up = Mock()
        listener = Mock()
        cluster.register_listener(listener)
        cluster.metadata.add_or_return_host(self.host)
        self.host.set_down()

        cluster._start_reconnector(self.host, is_host_addition=True)
        stopped_handler = self.host._reconnection_handler
        stopped_handler.run()
        assert not self.host.is_currently_reconnecting()

        cluster.executor.submit.return_value = Future()
        cluster.on_down(self.host, is_host_addition=False)
        restart_task, *args = cluster.executor.submit.call_args.args
        restart_task(*args)
        replacement_handler = self.host._reconnection_handler
        replacement_handler.run()

        assert replacement_handler.is_host_addition
        listener.on_add.assert_called_once_with(self.host)
        cluster.on_up.assert_not_called()
        assert self.host.is_up
        assert not self.host._pending_host_addition

    def test_later_down_preserves_exhausted_replacement_callback(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.reconnection_policy = Mock()
        cluster.reconnection_policy.new_schedule.side_effect = (
            iter((0,)), iter((0, 1.0)))
        connection_factory = Mock(
            side_effect=ConnectionException('refused'))
        cluster._make_connection_factory = Mock(
            return_value=connection_factory)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.metadata.add_or_return_host(self.host)
        self.host.set_down()

        replacement_callback = Mock()
        cluster._start_reconnector(
            self.host, is_host_addition=True,
            on_add_reconnection=replacement_callback)
        stopped_handler = self.host._reconnection_handler
        stopped_handler.run()

        assert not self.host.is_currently_reconnecting()
        assert self.host._pending_host_addition_callback is \
            replacement_callback

        cluster.executor.submit.return_value = Future()
        cluster.on_down(self.host, is_host_addition=False)
        restart_task, *args = cluster.executor.submit.call_args.args
        restart_task(*args)

        replacement_handler = self.host._reconnection_handler
        assert replacement_handler is not stopped_handler
        assert replacement_handler.is_host_addition
        assert replacement_handler.on_add is replacement_callback
        assert not self.host._currently_handling_node_down

    def test_queued_reconnector_restart_skips_recovered_host(self):
        cluster = Cluster()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster._start_reconnector = Mock()
        cluster.executor.submit.return_value = Future()
        self.host.set_down()

        cluster.on_down(self.host, is_host_addition=False)
        restart_task, *args = cluster.executor.submit.call_args.args
        self.host.set_up()
        restart_task(*args)

        cluster._start_reconnector.assert_not_called()
        assert not self.host._currently_handling_node_down

    def test_queued_reconnector_restart_skips_removed_host(self):
        cluster = Cluster()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.executor.submit.return_value = Future()
        self.host.set_down()

        assert not cluster.on_down(self.host, is_host_addition=False)
        restart_task, *args = cluster.executor.submit.call_args.args
        cluster.remove_host(self.host)

        restart_task(*args)

        assert self.host._is_removed
        assert not self.host.is_currently_reconnecting()
        assert not self.host._currently_handling_node_down

    def test_fresh_down_supersedes_queued_reconnector_restart(self):
        cluster = Cluster()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        session = Mock()
        listener = Mock()
        cluster.sessions.add(session)
        cluster.register_listener(listener)
        cluster.executor.submit.return_value = Future()
        self.host.set_down()

        cluster.on_down(self.host, is_host_addition=False)
        self.host.set_up()
        cluster.on_down(self.host, is_host_addition=False)

        assert cluster.executor.submit.call_count == 2
        restart_task, *restart_args = (
            cluster.executor.submit.call_args_list[0].args)
        down_task, *down_args = cluster.executor.submit.call_args_list[1].args

        restart_task(*restart_args)
        assert self.host._currently_handling_node_down
        cluster._start_reconnector.assert_not_called()

        down_task(*down_args)
        cluster.profile_manager.on_down.assert_called_once_with(self.host)
        cluster.control_connection.on_down.assert_called_once_with(self.host)
        session.on_down.assert_called_once_with(self.host)
        listener.on_down.assert_called_once_with(self.host)
        cluster._start_reconnector.assert_called_once_with(
            self.host, False, on_add_reconnection=None,
            down_event_generation=self.host._down_event_generation)
        assert not self.host._currently_handling_node_down

    def test_queued_reconnector_restart_skips_pending_up(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.profile_manager.on_up = Mock()
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._prepare_all_queries = Mock()
        session = Mock()
        pool_future = Future()
        session.add_or_renew_pool.return_value = pool_future
        cluster.sessions.add(session)
        cluster.executor.submit.return_value = Future()
        self.host.set_down()

        cluster.on_down(self.host, is_host_addition=False)
        restart_task, *args = cluster.executor.submit.call_args.args
        cluster.on_up(self.host)
        assert self.host._currently_handling_node_up
        restart_task(*args)

        assert not self.host.is_currently_reconnecting()
        assert not self.host._currently_handling_node_down

        pool_future.set_result(True)
        assert self.host.is_up
        assert not self.host._currently_handling_node_up

        cluster.on_down(self.host, is_host_addition=False)
        assert cluster.executor.submit.call_count == 2
        down_task, *args = cluster.executor.submit.call_args.args
        down_task(*args)

        cluster.profile_manager.on_down.assert_called_once_with(self.host)
        cluster.control_connection.on_down.assert_called_once_with(self.host)
        session.on_down.assert_called_once_with(self.host)

    def test_queued_reconnector_restart_preserves_failed_up_handler(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.profile_manager.on_up = Mock()
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        session = Mock()
        pool_future = Future()
        session.add_or_renew_pool.return_value = pool_future
        cluster.sessions.add(session)
        cluster.executor.submit.return_value = Future()
        self.host.set_down()

        cluster.on_down(self.host, is_host_addition=False)
        restart_task, *args = cluster.executor.submit.call_args.args
        cluster.on_up(self.host)

        pool_future.set_result(False)
        failed_up_handler = self.host._reconnection_handler
        assert failed_up_handler is not None
        assert not self.host._currently_handling_node_up

        restart_task(*args)

        assert self.host._reconnection_handler is failed_up_handler
        assert not failed_up_handler._cancelled
        assert cluster.scheduler.schedule.call_count == 1
        assert not self.host._currently_handling_node_down

    def test_successful_up_resolves_pending_host_addition(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.profile_manager.on_add = Mock()
        cluster.profile_manager.on_up = Mock()
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        listener = Mock()
        cluster.register_listener(listener)
        session = Mock()
        failed_add_future = Future()
        up_future = Future()
        session.add_or_renew_pool.side_effect = (
            failed_add_future, up_future)
        cluster.sessions.add(session)
        cluster.executor.submit.return_value = Future()

        cluster.on_add(
            self.host, reconcile_pools_on_failure=True)
        failed_add_future.set_result(False)
        assert self.host._pending_host_addition
        assert self.host._pending_host_addition_callback is not None
        listener.on_add.assert_not_called()

        cluster.on_up(self.host)
        up_future.set_result(True)

        assert self.host.is_up
        assert not self.host._pending_host_addition
        assert self.host._pending_host_addition_callback is None
        assert listener.method_calls == [call.on_add(self.host), call.on_up(self.host)]

        cluster.on_down(self.host, is_host_addition=False)
        down_task, *args = cluster.executor.submit.call_args.args
        down_task(*args)

        assert not self.host._reconnection_handler.is_host_addition
        listener.on_add.assert_called_once_with(self.host)

    def test_successful_add_resolves_pending_state_before_listener(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.profile_manager.on_add = Mock()
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._prepare_all_queries = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        cluster.executor.submit.return_value = Future()
        listener = Mock()
        cluster.register_listener(listener)

        def on_add(host):
            assert host.is_up
            assert not host._pending_host_addition

            cluster.on_down(host, is_host_addition=False)
            down_task, *args = cluster.executor.submit.call_args.args
            down_task(*args)

            raise RuntimeError('listener failed')

        listener.on_add.side_effect = on_add

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            cluster.on_add(self.host)

        assert not self.host._pending_host_addition
        assert not self.host._reconnection_handler.is_host_addition

    def test_repeated_down_waits_for_pending_down_processing(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        pending_future = Future()
        cluster.executor.submit.return_value = pending_future
        self.host.set_up()

        cluster.on_down(self.host, is_host_addition=False)
        cluster.on_down(self.host, is_host_addition=False)

        cluster.executor.submit.assert_called_once()
        cluster._start_reconnector.assert_not_called()

        down_task, *args = cluster.executor.submit.call_args.args
        down_task(*args)

        cluster._start_reconnector.assert_called_once_with(
            self.host, False, on_add_reconnection=None,
            down_event_generation=self.host._down_event_generation)
        assert not self.host._currently_handling_node_down

    def test_failed_down_submission_releases_pending_state(self):
        cluster = Cluster()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.executor.submit.side_effect = RuntimeError('executor stopped')
        self.host.set_up()

        cluster.on_down(self.host, is_host_addition=False)

        assert not self.host._currently_handling_node_down

    def test_queued_down_processing_survives_stale_metadata_index(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        session = Mock()
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)
        cluster.executor.submit.return_value = Future()
        self.host.set_up()

        assert cluster.on_down(self.host, is_host_addition=False)
        down_task, *args = cluster.executor.submit.call_args.args
        current_host_id = self.host.host_id
        stale_host_id = uuid.uuid4()
        # Model the transient middle of a metadata reindex without mutating
        # the Host's immutable identity.
        with cluster.metadata._hosts_lock:
            popped_host = cluster.metadata._hosts.pop(current_host_id)
            assert popped_host is self.host
            cluster.metadata._hosts[stale_host_id] = self.host
            cluster.metadata._host_id_by_endpoint[
                self.host.endpoint] = stale_host_id

        assert self.host.host_id == current_host_id
        assert cluster.metadata.get_host_by_host_id(current_host_id) is None
        assert cluster.metadata.get_host(self.host.endpoint) is self.host
        assert cluster.metadata.all_hosts_items() == [
            (stale_host_id, self.host)]
        assert not self.host._is_removed

        down_task(*args)

        cluster.profile_manager.on_down.assert_called_once_with(self.host)
        cluster.control_connection.on_down.assert_called_once_with(self.host)
        session.on_down.assert_called_once_with(self.host)
        listener.on_down.assert_called_once_with(self.host)
        cluster._make_connection_factory.assert_called_once_with(self.host)
        assert self.host.is_currently_reconnecting()
        cluster.scheduler.schedule.assert_called_once()
        assert not self.host._currently_handling_node_down

    def test_removed_host_rejects_queued_and_new_down_processing(self):
        cluster = Cluster()
        cluster.scheduler.shutdown()
        cluster.scheduler = Mock()
        cluster.executor.shutdown()
        cluster.executor = Mock()
        self.addCleanup(cluster.shutdown)
        cluster._discount_down_events = False
        cluster.metadata.add_or_return_host(self.host)
        cluster.profile_manager.on_down = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        session = Mock()
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)
        pending_future = Future()
        cluster.executor.submit.return_value = pending_future
        self.host.set_up()

        assert cluster.on_down(self.host, is_host_addition=False)
        down_task, *args = cluster.executor.submit.call_args.args
        cluster.remove_host(self.host)
        cluster.profile_manager.on_down.reset_mock()
        cluster.control_connection.on_down.reset_mock()

        down_task(*args)
        assert not cluster.on_down(self.host, is_host_addition=False)

        cluster.profile_manager.on_down.assert_not_called()
        cluster.control_connection.on_down.assert_not_called()
        session.on_down.assert_not_called()
        listener.on_down.assert_not_called()
        cluster._start_reconnector.assert_not_called()
        cluster.executor.submit.assert_called_once()
        assert self.host._is_removed
        assert not self.host._currently_handling_node_down


class SchedulerTest(unittest.TestCase):
    # TODO: this suite could be expanded; for now just adding a test covering a ticket

    @pytest.mark.skipif(
        'fork' not in multiprocessing.get_all_start_methods(),
        reason='requires the multiprocessing fork start method')
    def test_fork_child_ignores_parent_scheduler_registry(self):
        """A fork child must not run callbacks or locks inherited from its parent."""
        script = '''
import multiprocessing
import os
from threading import Event, Thread

from cassandra.cluster import (
    _clusters_for_shutdown_lock,
    _discard_cluster_shutdown,
    _register_cluster_shutdown,
)


class Scheduler:

    def __init__(self, owner):
        self.owner = owner

    def shutdown(self):
        print(self.owner + ' scheduler cleanup pid: ' + str(os.getpid()), flush=True)


class RegisteredCluster:

    def __init__(self, owner):
        self.scheduler = Scheduler(owner)

    def shutdown(self):
        pass


def child_target():
    _register_cluster_shutdown(RegisteredCluster('child'))


parent_cluster = RegisteredCluster('parent')
_register_cluster_shutdown(parent_cluster)
lock_acquired = Event()
release_lock = Event()


def hold_registry_lock():
    with _clusters_for_shutdown_lock:
        lock_acquired.set()
        release_lock.wait()


holder = Thread(target=hold_registry_lock)
holder.start()
lock_acquired.wait()
child = multiprocessing.get_context('fork').Process(target=child_target)
try:
    child.start()
    child.join(1)
    print('child exited:', not child.is_alive())
    print('child exitcode:', child.exitcode)
    if child.is_alive():
        child.terminate()
        child.join()
finally:
    release_lock.set()
    holder.join()
    _discard_cluster_shutdown(parent_cluster)
'''

        result = run_isolated_subprocess(script)

        assert 'child exited: True' in result.stdout
        assert 'child exitcode: 0' in result.stdout
        assert 'child scheduler cleanup pid:' in result.stdout
        assert 'parent scheduler cleanup pid:' not in result.stdout

    def test_scheduler_cleanup_precedes_executor_shutdown(self):
        """Scheduler cleanup must precede executor shutdown."""
        script = '''
import time

from cassandra.cluster import Cluster, _register_cluster_shutdown


cluster = Cluster()
_register_cluster_shutdown(cluster)
original_shutdown = cluster.scheduler.shutdown


def marked_shutdown():
    print('scheduler cleanup ran')
    original_shutdown()


cluster.scheduler.shutdown = marked_shutdown
cluster.executor.submit(time.sleep, 0.5)
cluster.scheduler.schedule(0.1, lambda: None)
'''

        result = run_isolated_subprocess(script)

        assert 'scheduler cleanup ran' in result.stdout
        assert 'Exception in thread Task Scheduler' not in result.stderr
        assert 'cannot schedule new futures' not in result.stderr

    def test_cluster_connect_after_scheduler_cleanup_is_rejected(self):
        """A late cluster must not survive into executor shutdown."""
        script = '''
from cassandra import DriverException
from cassandra.cluster import (
    Cluster,
    _shutdown_cluster_schedulers,
)
from threading import Event


cluster = Cluster()
ready = Event()
continue_registration = Event()


def connect_after_cleanup():
    ready.set()
    continue_registration.wait()
    try:
        cluster.connect()
    except DriverException:
        print('late connect rejected')


future = cluster.executor.submit(connect_after_cleanup)
ready.wait()
_shutdown_cluster_schedulers()
continue_registration.set()
future.result(timeout=2)

print('cluster is shutdown:', cluster.is_shutdown)
print('scheduler is shutdown:', cluster.scheduler.is_shutdown)
'''

        result = run_isolated_subprocess(script)

        assert 'late connect rejected' in result.stdout
        assert 'cluster is shutdown: True' in result.stdout
        assert 'scheduler is shutdown: True' in result.stdout
        assert 'cannot schedule new futures' not in result.stderr

    def test_initialized_cluster_connect_after_scheduler_cleanup_is_rejected(self):
        """An initialized cluster must not create a session after cleanup."""
        script = '''
from cassandra import DriverException
from cassandra.cluster import (
    Cluster,
    ControlConnectionQueryFallback,
    _shutdown_cluster_schedulers,
)
from threading import Event
from unittest.mock import patch


cluster = Cluster(
    idle_heartbeat_interval=0,
    allow_control_connection_query_fallback=
    ControlConnectionQueryFallback.SkipPoolCreation,
)
with patch.object(cluster.connection_class, 'initialize_reactor'), \
        patch.object(cluster.control_connection, 'connect'), \
        patch.object(cluster, '_populate_hosts'), \
        patch.object(cluster.profile_manager, 'check_supported'):
    sessions = [cluster.connect()]
ready = Event()
continue_connect = Event()


def connect_after_cleanup():
    ready.set()
    continue_connect.wait()
    try:
        sessions.append(cluster.connect())
    except DriverException as exc:
        print('late connect rejected:', exc)


future = cluster.executor.submit(connect_after_cleanup)
ready.wait()
_shutdown_cluster_schedulers()
continue_connect.set()
future.result(timeout=2)

print('session count:', len(sessions))
print('initial session is shutdown:', sessions[0].is_shutdown)
print('cluster is shutdown:', cluster.is_shutdown)
print('scheduler is shutdown:', cluster.scheduler.is_shutdown)
'''

        result = run_isolated_subprocess(script)

        assert ('late connect rejected: '
                'Cannot connect a Cluster during interpreter shutdown'
                in result.stdout)
        assert 'session count: 1' in result.stdout
        assert 'initial session is shutdown: False' in result.stdout
        assert 'cluster is shutdown: False' in result.stdout
        assert 'scheduler is shutdown: True' in result.stdout
        assert 'cannot schedule new futures' not in result.stderr

    def test_late_connect_does_not_join_reentrant_executor_shutdown(self):
        """Late rejection must not join a worker waiting to shut down."""
        script = '''
import cassandra.cluster as cluster_module

from cassandra import DriverException
from cassandra.cluster import (
    Cluster,
    ControlConnectionQueryFallback,
    _shutdown_cluster_schedulers,
)
from threading import Event
from unittest.mock import patch


cluster = Cluster(
    idle_heartbeat_interval=0,
    allow_control_connection_query_fallback=
    ControlConnectionQueryFallback.SkipPoolCreation,
)
with patch.object(cluster.connection_class, 'initialize_reactor'), \
        patch.object(cluster.control_connection, 'connect'), \
        patch.object(cluster, '_populate_hosts'), \
        patch.object(cluster.profile_manager, 'check_supported'):
    cluster.connect()

release_worker = Event()
worker_shutting_down = Event()


def shutdown_from_executor():
    release_worker.wait()
    worker_shutting_down.set()
    cluster.shutdown()
    print('executor shutdown completed')


future = cluster.executor.submit(shutdown_from_executor)
_shutdown_cluster_schedulers()
register_cluster = cluster_module._register_cluster_shutdown


def coordinate_reentrant_shutdown(current_cluster):
    release_worker.set()
    worker_shutting_down.wait()
    return register_cluster(current_cluster)


with patch.object(
        cluster_module,
        '_register_cluster_shutdown',
        side_effect=coordinate_reentrant_shutdown):
    try:
        cluster.connect()
    except DriverException:
        print('main connect rejected')

future.result(timeout=2)
print('reentrant shutdown completed')
'''

        result = run_isolated_subprocess(script)

        assert 'main connect rejected' in result.stdout
        assert 'executor shutdown completed' in result.stdout
        assert 'reentrant shutdown completed' in result.stdout

    def test_cluster_shutdown_follows_application_thread_shutdown(self):
        """Full cluster cleanup must wait for application threads."""
        script = '''
import time
from concurrent.futures import ThreadPoolExecutor

from cassandra.cluster import Cluster, _register_cluster_shutdown


cluster = Cluster()
_register_cluster_shutdown(cluster)


def run_query():
    time.sleep(0.1)
    print('cluster is active:', not cluster.is_shutdown)


ThreadPoolExecutor(max_workers=1).submit(run_query)
'''

        result = run_isolated_subprocess(script)

        assert 'cluster is active: True' in result.stdout

    def test_scheduler_cleanup_fails_retry_blocking_application_thread(self):
        """A pending retry must not strand a non-daemon thread at shutdown."""
        script = '''
from types import SimpleNamespace
from threading import Thread

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ResponseFuture, _register_cluster_shutdown
from cassandra.connection import ConnectionShutdown
from cassandra.protocol import QueryMessage
from cassandra.query import SimpleStatement


cluster = Cluster()
_register_cluster_shutdown(cluster)
query = SimpleStatement('SELECT * FROM system.local')
session = SimpleNamespace(
    cluster=cluster,
    keyspace=None,
    row_factory=lambda columns, rows: rows,
)
response_future = ResponseFuture(
    session,
    QueryMessage(query.query_string, ConsistencyLevel.ONE),
    query,
    timeout=None,
)
response_future._retry(False, None, None, 60)


def wait_for_retry():
    try:
        response_future.result()
    except ConnectionShutdown:
        print('pending retry failed')


Thread(target=wait_for_retry).start()
'''

        result = run_isolated_subprocess(script)

        assert 'pending retry failed' in result.stdout
        assert 'cannot schedule new futures' not in result.stderr

    def test_task_scheduled_after_shutdown_is_rejected(self):
        scheduler = _Scheduler(Mock())
        scheduler.shutdown()
        on_shutdown = Mock()

        accepted = scheduler.schedule_with_shutdown(
            0, on_shutdown, lambda: None)

        assert not accepted
        on_shutdown.assert_called_once_with()

    def test_concurrent_scheduler_shutdown_waits_for_callbacks(self):
        scheduler = _Scheduler(Mock())
        callback_started = Event()
        release_callback = Event()
        second_shutdown_complete = Event()

        def on_shutdown():
            callback_started.set()
            assert release_callback.wait(5)

        scheduler.schedule_with_shutdown(60, on_shutdown, lambda: None)
        first_shutdown = Thread(target=scheduler.shutdown)
        first_shutdown.start()
        assert callback_started.wait(5)

        def run_second_shutdown():
            scheduler.shutdown()
            second_shutdown_complete.set()

        second_shutdown = Thread(target=run_second_shutdown)
        second_shutdown.start()
        assert not second_shutdown_complete.wait(0.05)

        release_callback.set()
        first_shutdown.join(5)
        second_shutdown.join(5)
        assert not first_shutdown.is_alive()
        assert not second_shutdown.is_alive()
        assert second_shutdown_complete.is_set()

    def test_scheduler_shutdown_callback_can_reenter_shutdown(self):
        scheduler = _Scheduler(Mock())
        callback_complete = Event()

        def on_shutdown():
            scheduler.shutdown()
            callback_complete.set()

        scheduler.schedule_with_shutdown(60, on_shutdown, lambda: None)
        shutdown = Thread(target=scheduler.shutdown)
        shutdown.start()
        shutdown.join(5)

        assert not shutdown.is_alive()
        assert callback_complete.is_set()

    def test_dequeued_shutdown_callback_can_reenter_shutdown(self):
        task_dequeued = Event()
        release_task = Event()
        callback_complete = Event()

        class PausingQueue(object):

            def __init__(self):
                self._queue = PriorityQueue()

            def get(self, *args, **kwargs):
                item = self._queue.get(*args, **kwargs)
                if item[2] is not None:
                    task_dequeued.set()
                    assert release_task.wait(5)
                return item

            def get_nowait(self):
                return self._queue.get_nowait()

            def put_nowait(self, item):
                self._queue.put_nowait(item)

        task_queue = PausingQueue()
        with patch('cassandra.cluster.queue.PriorityQueue',
                   return_value=task_queue):
            scheduler = _Scheduler(Mock())

        def on_shutdown():
            scheduler.shutdown()
            callback_complete.set()

        scheduler.schedule_with_shutdown(0, on_shutdown, lambda: None)
        assert task_dequeued.wait(5)

        shutdown = Thread(target=scheduler.shutdown)
        shutdown.start()
        deadline = time.time() + 5
        while not scheduler.is_shutdown and time.time() < deadline:
            time.sleep(0.001)
        assert scheduler.is_shutdown
        release_task.set()
        shutdown.join(5)

        assert not shutdown.is_alive()
        assert callback_complete.is_set()

    @patch('cassandra.cluster.time')
    def test_shutdown_sentinel_exits_without_scheduler_sleep(self, scheduler_time):
        scheduler = object.__new__(_Scheduler)
        scheduler.is_shutdown = False
        scheduler._lock = Lock()
        scheduler._scheduled_tasks = set()
        scheduler._queue = Mock()

        def get_shutdown_sentinel(**kwargs):
            scheduler.is_shutdown = True
            return (0, 0, None, None)

        scheduler._queue.get.side_effect = get_shutdown_sentinel

        scheduler.run()

        scheduler_time.sleep.assert_not_called()

    def test_executor_submission_does_not_hold_scheduler_lock(self):
        executor = Mock()
        submit_started = Event()
        release_submit = Event()
        schedule_started = Event()
        schedule_complete = Event()
        submitted_future = Future()
        submitted_future.set_result(None)

        def submit(*args, **kwargs):
            submit_started.set()
            assert release_submit.wait(5)
            return submitted_future

        executor.submit.side_effect = submit
        scheduler = _Scheduler(executor)
        scheduler.schedule(0, lambda: None)
        assert submit_started.wait(5)

        def schedule_later_task():
            schedule_started.set()
            scheduler.schedule(60, lambda: None)
            schedule_complete.set()

        schedule_thread = Thread(target=schedule_later_task)
        schedule_thread.start()
        try:
            assert schedule_started.wait(5)
            assert schedule_complete.wait(1)
        finally:
            release_submit.set()
            schedule_thread.join(5)
            scheduler.shutdown()

        assert not schedule_thread.is_alive()

    def test_scheduler_cleanup_error_does_not_abort_threading_shutdown(self):
        """Scheduler failures must not prevent later shutdown callbacks."""
        script = '''
import logging
import threading


logging.basicConfig(level=logging.ERROR)
threading._register_atexit(lambda: print('remaining callback ran'))

from cassandra.cluster import Cluster, _register_cluster_shutdown


cluster = Cluster()
_register_cluster_shutdown(cluster)
original_shutdown = cluster.scheduler.shutdown
shutdown_calls = 0


def fail_first_shutdown():
    global shutdown_calls
    shutdown_calls += 1
    if shutdown_calls == 1:
        raise RuntimeError('scheduler cleanup failed')
    original_shutdown()


cluster.scheduler.shutdown = fail_first_shutdown
'''

        result = run_isolated_subprocess(script)

        assert 'remaining callback ran' in result.stdout
        assert 'Failed to shut down Cluster scheduler' in result.stderr

    def test_late_import_after_concurrent_futures_rejects_cluster_connect(self):
        """A warm late import must reject connects when cleanup cannot register."""
        script = '''
import logging
import threading
# Load concurrent.futures.thread before shutdown. A genuinely cold import fails
# in the standard library before cassandra.cluster can handle registration.
from concurrent.futures import ThreadPoolExecutor
from cassandra import DriverException


logging.basicConfig(level=logging.WARNING)
threading._SHUTTING_DOWN = True
try:
    from cassandra.cluster import Cluster
finally:
    threading._SHUTTING_DOWN = False

cluster = Cluster()
try:
    cluster.connect()
except DriverException as exc:
    print('late connect rejected:', exc)

print('cluster is shutdown:', cluster.is_shutdown)
'''

        result = run_isolated_subprocess(script)

        assert 'Could not register Cluster scheduler shutdown' in result.stderr
        assert ('late connect rejected: Cannot connect a Cluster during interpreter shutdown'
                in result.stdout)
        assert 'cluster is shutdown: True' in result.stdout

    @patch('time.time', return_value=3)  # always queue at same time
    @patch('cassandra.cluster._Scheduler.run')  # don't actually run the thread
    def test_event_delay_timing(self, *_):
        """
        Schedule something with a time collision to make sure the heap comparison works

        PYTHON-473
        """
        sched = _Scheduler(None)
        sched.schedule(0, lambda: None)
        sched.schedule(0, lambda: None)  # pre-473: "TypeError: unorderable types: function() < function()"


class _BlockingPoolFactory(object):

    def __init__(self, pool):
        self._pool = pool
        self.creation_started = Event()
        self.release_creation = Event()

    def __call__(self, *args, **kwargs):
        self.creation_started.set()
        assert self.release_creation.wait(5)
        return self._pool


class _BlockedFailurePoolFactory(object):

    def __init__(self, failure, second_pool=None, block_second=False):
        self._failure = failure
        self._second_pool = second_pool
        self._block_second = block_second
        self._creation_lock = Lock()
        self._creation_count = 0
        self.failure_started = Event()
        self.release_failure = Event()
        self.second_started = Event()
        self.release_second = Event()

    def __call__(self, *args, **kwargs):
        with self._creation_lock:
            self._creation_count += 1
            creation_number = self._creation_count

        if creation_number == 1:
            self.failure_started.set()
            assert self.release_failure.wait(5)
            raise self._failure

        assert creation_number == 2
        assert self._second_pool is not None
        self.second_started.set()
        if self._block_second:
            assert self.release_second.wait(5)
        return self._second_pool


class SessionPoolRaceTest(unittest.TestCase):

    def setUp(self):
        self.metadata = Metadata()

    def _host(self, address="127.0.0.1"):
        host = Host(address, SimpleConvictionPolicy, host_id=uuid.uuid4())
        self.metadata.add_or_return_host(host)
        return host

    def _pool(self, host, keyspace=None, distance=HostDistance.LOCAL):
        pool = Mock(
            host=host, host_distance=distance, is_shutdown=False,
            _keyspace=keyspace, _membership_lock=RLock())
        pool._lock_usable_connection.return_value = nullcontext(True)
        pool.shutdown.side_effect = lambda: setattr(
            pool, 'is_shutdown', True)
        return pool

    def _session(self, pools=None, keyspace=None, workers=2):
        session = new_session_with_pool_state(pools)
        session.keyspace = keyspace
        session.is_shutdown = False
        session._initial_connect_futures = set()
        session._profile_manager = Mock()
        session._profile_manager.distance.return_value = HostDistance.LOCAL

        executor = ThreadPoolExecutor(max_workers=workers)
        self.addCleanup(executor.shutdown)
        for host in pools or ():
            self.metadata.add_or_return_host(host)
        session.cluster = Mock(
            metadata=self.metadata,
            executor=executor, connect_timeout=5, is_shutdown=False,
            allow_control_connection_query_fallback=(
                ControlConnectionQueryFallback.Disabled))
        return session

    def _blocking_pool_factory(self, pool):
        factory = _BlockingPoolFactory(pool)
        self.addCleanup(factory.release_creation.set)
        return factory

    def _blocked_failure_factory(self, failure, second_pool=None,
                                 block_second=False):
        factory = _BlockedFailurePoolFactory(
            failure, second_pool=second_pool, block_second=block_second)
        self.addCleanup(factory.release_failure.set)
        self.addCleanup(factory.release_second.set)
        return factory

    def test_pool_intent_completion_fanout_is_nonrecursive(self):
        host = self._host()
        session = new_session_with_pool_state()
        completions = []

        for _ in range(2000):
            with session._lock:
                with host.lock:
                    intent = session._claim_pool_intent_locked(host)
            completions.append(intent.completion)

        intent.complete_result(True)

        assert all(completion.done() for completion in completions)
        assert all(completion.result() is True
                   for completion in completions)

    def test_reconciliation_stale_observation_cannot_replace_winner(self):
        host = self._host()
        winner = self._pool(host)
        session = self._session(workers=1)

        real_add_or_renew_pool = session.add_or_renew_pool
        observed_states = []

        def publish_before_stale_add(
                pool_host, is_host_addition, on_add_reconnection=None,
                _expected_state=None, _expected_intent=None,
                _distance=None):
            assert _expected_state is not None
            assert _expected_intent is not None
            observed_states.append(_expected_state)
            winner_future = real_add_or_renew_pool(
                pool_host, is_host_addition,
                on_add_reconnection=on_add_reconnection)
            assert winner_future.result(timeout=5) is True
            return real_add_or_renew_pool(
                pool_host, is_host_addition,
                on_add_reconnection=on_add_reconnection,
                _expected_state=_expected_state,
                _expected_intent=_expected_intent,
                _distance=_distance)

        session.add_or_renew_pool = publish_before_stale_add

        with patch('cassandra.cluster.HostConnection',
                   return_value=winner) as host_connection:
            futures = session.update_created_pools(hosts=(host,))

        assert futures == set()
        assert len(observed_states) == 1
        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        assert winner.is_shutdown is False
        winner.shutdown.assert_not_called()

    def test_later_reconciliation_joins_in_flight_generation(self):
        host = self._host()
        winner = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(winner)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            first_futures = session.update_created_pools(hosts=(host,))
            assert len(first_futures) == 1
            winner_future = next(iter(first_futures))
            assert factory.creation_started.wait(5)

            later_futures = session.update_created_pools(hosts=(host,))
            assert len(later_futures) == 1
            reconciliation_future = next(iter(later_futures))

            factory.release_creation.set()
            assert winner_future.result(timeout=5) is True
            assert reconciliation_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        winner.shutdown.assert_not_called()

    def test_reconciliation_preserves_pool_creation_owned_by_up(self):
        # #851: UP already owns the pool attempt while preparation/readiness
        # is pending. Reconciliation must neither duplicate nor supersede it.
        host = self._host()
        host.set_down()
        host._currently_handling_node_up = True
        candidate = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as create:
            ready = session.add_or_renew_pool(host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            assert session.update_created_pools(hosts=(host,)) == set()
            assert not ready.done()
            factory.release_creation.set()
            assert ready.result(timeout=5) is True

        create.assert_called_once_with(host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: candidate}
        candidate.shutdown.assert_not_called()

    def test_endpoint_replacement_fences_candidate_and_keeps_new_pool(self):
        # #860: use the replacement API so both metadata and retirement fences
        # participate, rather than assigning a new endpoint to the old Host.
        host = self._host()
        cluster = Cluster(contact_points=[])
        self.addCleanup(cluster.shutdown)
        cluster.metadata.add_or_return_host(host)
        cluster.on_add = Mock()
        cluster.control_connection.on_remove = Mock()
        candidate = self._pool(host)
        session = self._session()
        session.cluster = cluster
        cluster.sessions.add(session)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection', side_effect=factory):
            stale_ready = session.add_or_renew_pool(host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            with session._lock:
                stale_work = session._pool_creation_work[stale_ready]
            replacement = cluster.replace_host_endpoint(
                host, DefaultEndPoint('127.0.0.2'))
            winner = self._pool(replacement)
            with patch('cassandra.cluster.HostConnection', return_value=winner):
                ready = session.add_or_renew_pool(
                    replacement, is_host_addition=True)
                assert ready.result(timeout=5) is True
            factory.release_creation.set()
            assert stale_ready.result(timeout=5) is False
            # Retirement can settle the public waiter before the constructor
            # returns. Await the worker too before checking candidate cleanup.
            assert stale_work.result(timeout=5) is False

        assert host._is_removed
        assert cluster.metadata.get_host_by_host_id(host.host_id) is replacement
        assert session._pools == {replacement: winner}
        candidate.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_pool_creation_discards_result_after_endpoint_change(self):
        host = self._host()
        candidate = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection', side_effect=factory):
            future = session.add_or_renew_pool(host, is_host_addition=True)
            assert factory.creation_started.wait(5)
            move_host(host, DefaultEndPoint('127.0.0.2'))
            factory.release_creation.set()
            assert future.result(timeout=5) is False

        assert session._pools == {}
        candidate.shutdown.assert_called_once_with()

    def test_direct_add_invalidates_older_ignored_reconciliation(self):
        host = self._host()
        winner = self._pool(host)
        session = self._session(workers=1)
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
                return HostDistance.IGNORED
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner):
            with ThreadPoolExecutor(max_workers=1) as reconciler:
                old_reconciliation = reconciler.submit(
                    session.update_created_pools, hosts=(host,))
                assert old_distance_started.wait(5)

                direct_future = session.add_or_renew_pool(
                    host, is_host_addition=True)
                assert direct_future.result(timeout=5) is True

                release_old_distance.set()
                assert old_reconciliation.result(timeout=5) == set()

        assert session._pools == {host: winner}
        winner.shutdown.assert_not_called()

    def test_direct_on_up_work_invalidates_older_reconciliation(self):
        host = self._host()
        old_pool = self._pool(host)
        winner = self._pool(host)
        session = self._session({host: old_pool})
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
                return HostDistance.IGNORED
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner):
            with ThreadPoolExecutor(max_workers=1) as reconciler:
                old_reconciliation = reconciler.submit(
                    session.update_created_pools, hosts=(host,))
                assert old_distance_started.wait(5)

                removal_future = session.remove_pool(host)
                removal_future.result(timeout=5)
                direct_future = session.add_or_renew_pool(
                    host, is_host_addition=False)
                assert direct_future.result(timeout=5) is True

                release_old_distance.set()
                assert old_reconciliation.result(timeout=5) == set()

        assert session._pools == {host: winner}
        old_pool.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_direct_add_does_not_restart_after_pool_removal(self):
        host = self._host()
        session = self._session(workers=1)
        distance_started = Event()
        release_distance = Event()
        self.addCleanup(release_distance.set)

        def distance(_host):
            distance_started.set()
            assert release_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection') as host_connection:
            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                add_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert distance_started.wait(5)

                assert session.remove_pool(host) is None
                session._profile_manager.distance.side_effect = \
                    lambda _host: HostDistance.IGNORED
                assert session.update_created_pools(hosts=(host,)) == set()
                newer_intent = session._pool_intents[host]

                release_distance.set()
                add_future = add_call.result(timeout=5)
                assert add_future.result(timeout=5) is False

        host_connection.assert_not_called()
        assert session._pools == {}
        assert host not in session._pool_generations
        assert session._pool_intents[host] is newer_intent

    def test_removed_direct_add_does_not_clear_replacement_intent(self):
        host_id = uuid.uuid4()
        removed_host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=host_id)
        replacement_host = Host(
            "127.0.0.2", SimpleConvictionPolicy, host_id=host_id)
        winner = self._pool(replacement_host)
        session = self._session(workers=1)
        self.metadata.add_or_return_host(removed_host)
        old_distance_started = Event()
        release_old_distance = Event()
        replacement_distance_started = Event()
        release_replacement_distance = Event()
        self.addCleanup(release_old_distance.set)
        self.addCleanup(release_replacement_distance.set)

        def distance(host):
            if host is removed_host:
                old_distance_started.set()
                assert release_old_distance.wait(5)
            else:
                assert host is replacement_host
                replacement_distance_started.set()
                assert release_replacement_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner) as host_connection:
            with ThreadPoolExecutor(max_workers=2) as lifecycle_executor:
                old_add_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, removed_host,
                    is_host_addition=False)
                assert old_distance_started.wait(5)

                self.metadata.remove_host(removed_host)
                self.metadata.add_or_return_host(replacement_host)
                with removed_host.lock:
                    removed_host._is_removed = True
                    removed_host.set_down()
                assert session.remove_pool(removed_host) is None

                replacement_reconciliation = lifecycle_executor.submit(
                    session.update_created_pools,
                    hosts=(replacement_host,))
                assert replacement_distance_started.wait(5)

                release_old_distance.set()
                old_future = old_add_call.result(timeout=5)
                assert old_future.result(timeout=5) is False

                release_replacement_distance.set()
                replacement_futures = replacement_reconciliation.result(
                    timeout=5)
                assert len(replacement_futures) == 1
                assert next(iter(replacement_futures)).result(
                    timeout=5) is True

        host_connection.assert_called_once_with(
            replacement_host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {replacement_host: winner}
        winner.shutdown.assert_not_called()

    def test_older_direct_add_cannot_replace_newer_winner(self):
        host = self._host()
        old_pool = self._pool(host)
        winner = self._pool(host)
        session = self._session({host: old_pool}, workers=1)
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                old_add_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert old_distance_started.wait(5)

                newer_future = session.add_or_renew_pool(
                    host, is_host_addition=False)
                assert newer_future.result(timeout=5) is True

                release_old_distance.set()
                old_future = old_add_call.result(timeout=5)
                assert old_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        old_pool.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_older_direct_add_retains_newer_reconciliation_winner(self):
        host = self._host()
        winner = self._pool(host)
        session = self._session(workers=1)
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
                return HostDistance.REMOTE
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                old_add_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert old_distance_started.wait(5)

                reconciliation_futures = session.update_created_pools(
                    hosts=(host,))
                assert len(reconciliation_futures) == 1
                assert next(iter(reconciliation_futures)).result(
                    timeout=5) is True

                release_old_distance.set()
                old_future = old_add_call.result(timeout=5)
                assert old_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        assert winner.host_distance == HostDistance.LOCAL
        assert winner.is_shutdown is False
        winner.shutdown.assert_not_called()

    def test_older_direct_add_joins_newer_direct_failure(self):
        host = self._host()
        session = self._session(workers=1)
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(failure)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                old_add_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert old_distance_started.wait(5)

                newer_future = session.add_or_renew_pool(
                    host, is_host_addition=False)
                assert factory.failure_started.wait(5)

                release_old_distance.set()
                old_future = old_add_call.result(timeout=5)
                assert old_future.done() is False
                assert session._pools == {}

                factory.release_failure.set()
                assert newer_future.result(timeout=5) is False
                assert old_future.result(timeout=5) is False

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {}

    def test_direct_add_observation_cannot_replace_published_winner(self):
        host = self._host()
        old_pool = self._pool(host)
        winner = self._pool(host)
        session = self._session({host: old_pool}, workers=1)
        factory = self._blocking_pool_factory(winner)
        distance_started = Event()
        release_distance = Event()
        self.addCleanup(release_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 2:
                distance_started.set()
                assert release_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            winner_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            winner_work = session._pool_creation_work[winner_future]

            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                observed_add = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert distance_started.wait(5)

                factory.release_creation.set()
                assert winner_work.result(timeout=5) is True
                assert session._pools == {host: winner}
                assert winner_future.done() is False

                release_distance.set()
                observed_future = observed_add.result(timeout=5)
                assert observed_future.result(timeout=5) is True
                assert winner_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        old_pool.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_newer_eligible_noop_supersedes_ignored_reconciliation(self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
                return HostDistance.IGNORED
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with ThreadPoolExecutor(max_workers=1) as reconciler:
            old_reconciliation = reconciler.submit(
                session.update_created_pools, hosts=(host,))
            assert old_distance_started.wait(5)

            assert session.update_created_pools(hosts=(host,)) == set()

            release_old_distance.set()
            assert old_reconciliation.result(timeout=5) == set()

        assert session._pools == {host: pool}
        assert pool.host_distance == HostDistance.LOCAL
        pool.shutdown.assert_not_called()

    def test_newer_distance_supersedes_older_assignment(self):
        for old_distance, new_distance in (
                (HostDistance.REMOTE, HostDistance.LOCAL),
                (HostDistance.LOCAL, HostDistance.REMOTE)):
            with self.subTest(
                    old_distance=old_distance, new_distance=new_distance):
                host = self._host()
                pool = self._pool(host, distance=HostDistance.LOCAL_RACK)
                session = self._session({host: pool})
                old_distance_started = Event()
                release_old_distance = Event()
                self.addCleanup(release_old_distance.set)
                distance_calls = 0
                distance_lock = Lock()

                def distance(_host):
                    nonlocal distance_calls
                    with distance_lock:
                        distance_calls += 1
                        call_number = distance_calls
                    if call_number == 1:
                        old_distance_started.set()
                        assert release_old_distance.wait(5)
                        return old_distance
                    return new_distance

                session._profile_manager.distance.side_effect = distance
                with ThreadPoolExecutor(max_workers=1) as reconciler:
                    old_reconciliation = reconciler.submit(
                        session.update_created_pools, hosts=(host,))
                    assert old_distance_started.wait(5)

                    assert session.update_created_pools(
                        hosts=(host,)) == set()

                    release_old_distance.set()
                    assert old_reconciliation.result(timeout=5) == set()

                assert pool.host_distance == new_distance

    def test_in_flight_eligible_creation_loses_to_ignored_intent(self):
        host = self._host()
        candidate = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            creation_futures = session.update_created_pools(hosts=(host,))
            assert len(creation_futures) == 1
            creation_future = next(iter(creation_futures))
            assert factory.creation_started.wait(5)
            creation_work = \
                session._pool_creation_work[creation_future]

            session._profile_manager.distance.return_value = \
                HostDistance.IGNORED
            assert session.update_created_pools(hosts=(host,)) == set()

            factory.release_creation.set()
            assert creation_future.result(timeout=5) is True
            creation_work.result(timeout=5)

        assert session._pools == {}
        assert host not in session._pool_generations
        candidate.shutdown.assert_called_once_with()

    def test_ignored_shutdown_completes_forwarded_direct_successfully(self):
        host = self._host()
        old_pool = self._pool(host)
        candidate = self._pool(host)
        session = self._session({host: old_pool}, workers=2)
        old_distance_started = Event()
        release_old_distance = Event()
        candidate_shutdown = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
                return HostDistance.LOCAL
            if call_number == 2:
                return HostDistance.LOCAL
            return HostDistance.IGNORED

        session._profile_manager.distance.side_effect = distance
        factory = self._blocking_pool_factory(candidate)

        def shutdown_candidate():
            candidate.is_shutdown = True
            candidate_shutdown.set()

        candidate.shutdown.side_effect = shutdown_candidate

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                old_add_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert old_distance_started.wait(5)

                newer_future = session.add_or_renew_pool(
                    host, is_host_addition=False)
                assert factory.creation_started.wait(5)

                release_old_distance.set()
                old_future = old_add_call.result(timeout=5)
                assert old_future.done() is False

                ignored_futures = session.update_created_pools(hosts=(host,))
                assert len(ignored_futures) == 1
                shutdown_future = next(iter(ignored_futures))
                assert shutdown_future.result(timeout=5) is True
                assert old_future.result(timeout=5) is True

                factory.release_creation.set()
                assert candidate_shutdown.wait(5)
                assert newer_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {}
        old_pool.shutdown.assert_called_once_with()
        candidate.shutdown.assert_called_once_with()

    def test_ignored_pool_closes_when_session_shuts_down_before_submit(self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._lock = Lock()
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        real_submit = session.submit
        completions = []

        def shutdown_before_submit(fn, *args, **kwargs):
            assert session._pools == {}
            completions.append(session._pool_intents[host].completion)
            session.shutdown()
            return real_submit(fn, *args, **kwargs)

        def close_pool():
            assert session._lock.acquire(False)
            try:
                pool.is_shutdown = True
            finally:
                session._lock.release()

        session.submit = shutdown_before_submit
        pool.shutdown.side_effect = close_pool

        assert session.update_created_pools(hosts=(host,)) == set()

        assert session.is_shutdown
        assert pool.is_shutdown
        assert host not in session._pool_generations
        pool.shutdown.assert_called_once_with()
        assert completions[0].result(timeout=5) is True

    def test_ignored_pool_closes_when_shutdown_submission_fails(self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        submission_error = RuntimeError('executor stopped')
        session.submit = Mock(side_effect=submission_error)

        with self.assertLogs('cassandra.cluster', level='ERROR') as logs:
            futures = session.update_created_pools(hosts=(host,))

        assert ('Error scheduling or running ignored-pool shutdown' in
                logs.output[0])
        assert session._pools == {}
        assert host not in session._pool_generations
        assert pool.is_shutdown
        pool.shutdown.assert_called_once_with()
        completion = session._pool_intents[host].completion
        assert len(futures) == 1
        assert next(iter(futures)).exception(timeout=5) is submission_error
        assert completion.exception(timeout=5) is submission_error

    def test_ignored_pool_reports_synchronous_shutdown_failure(self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        session.submit = Mock(return_value=None)
        shutdown_error = RuntimeError('pool shutdown failed')
        pool.shutdown.side_effect = shutdown_error

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            futures = session.update_created_pools(hosts=(host,))

        pool.shutdown.assert_called_once_with()
        completion = session._pool_intents[host].completion
        assert len(futures) == 1
        assert next(iter(futures)).exception(timeout=5) is shutdown_error
        assert completion.exception(timeout=5) is shutdown_error

    def test_direct_ignored_pool_closes_after_session_shutdown(self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._lock = Lock()
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        real_submit = session.submit
        completions = []

        def shutdown_before_submit(fn, *args, **kwargs):
            assert session._pools == {}
            completions.append(session._pool_intents[host].completion)
            session.shutdown()
            return real_submit(fn, *args, **kwargs)

        def close_pool():
            assert session._lock.acquire(False)
            try:
                pool.is_shutdown = True
            finally:
                session._lock.release()

        session.submit = shutdown_before_submit
        pool.shutdown.side_effect = close_pool

        assert session.add_or_renew_pool(host, False) is None

        assert session.is_shutdown
        assert session._pools == {}
        assert host not in session._pool_generations
        assert pool.is_shutdown
        pool.shutdown.assert_called_once_with()
        assert completions[0].result(timeout=5) is True

    def test_direct_ignored_pool_closes_after_submission_failure(self):
        for close_fails in (False, True):
            with self.subTest(close_fails=close_fails):
                host = self._host()
                pool = self._pool(host)
                session = self._session({host: pool})
                session._profile_manager.distance.return_value = (
                    HostDistance.IGNORED)
                submission_error = RuntimeError('executor stopped')
                session.submit = Mock(side_effect=submission_error)
                if close_fails:
                    pool.shutdown.side_effect = RuntimeError('close failed')

                with self.assertRaises(RuntimeError) as raised:
                    if close_fails:
                        with self.assertLogs(
                                'cassandra.cluster', level='ERROR'):
                            session.add_or_renew_pool(host, False)
                    else:
                        session.add_or_renew_pool(host, False)

                assert raised.exception is submission_error
                assert session._pools == {}
                assert host not in session._pool_generations
                pool.shutdown.assert_called_once_with()
                completion = session._pool_intents[host].completion
                assert completion.exception(timeout=5) is submission_error

    def test_direct_ignored_pool_reports_declined_submission_close_failure(
            self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        session.submit = Mock(return_value=None)
        shutdown_error = RuntimeError('pool shutdown failed')
        pool.shutdown.side_effect = shutdown_error

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            future = session.add_or_renew_pool(host, False)

        pool.shutdown.assert_called_once_with()
        assert session._pools == {}
        assert host not in session._pool_generations
        completion = session._pool_intents[host].completion
        assert future.exception(timeout=5) is shutdown_error
        assert completion.exception(timeout=5) is shutdown_error

    def test_superseded_ignored_close_failure_does_not_stop_later_session_add(
            self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        real_submit = session.submit
        completions = []
        shutdown_error = RuntimeError('pool shutdown failed')
        pool.shutdown.side_effect = shutdown_error

        def shutdown_before_submit(fn, *args, **kwargs):
            completions.append(session._pool_intents[host].completion)
            # A no-op still waits for the detached pool's owning cleanup.
            assert len(session.update_created_pools(hosts=(host,))) == 1
            assert not completions[0].done()
            session.shutdown()
            return real_submit(fn, *args, **kwargs)

        session.submit = shutdown_before_submit
        live_session = Mock()
        live_future = Future()
        live_future.set_result(True)
        live_session.add_or_renew_pool.return_value = live_future
        cluster = Cluster(contact_points=[])
        self.addCleanup(cluster.shutdown)
        cluster._lifecycle = Mock()
        cluster.sessions = (session, live_session)
        cluster._finalize_add = Mock()

        def collect_futures(futures, callback):
            callback([future.exception(timeout=5) or future.result(timeout=5)
                      for future in futures])

        cluster._lifecycle.collect_futures.side_effect = collect_futures

        with self.assertLogs('cassandra.cluster', level='ERROR') as logs:
            cluster._on_add_prepared(
                host, HostDistance.LOCAL, False, True, None,
                object(), object())

        assert any('submission was declined' in entry for entry in logs.output)
        assert session.is_shutdown
        assert session._pools == {}
        pool.shutdown.assert_called_once_with()
        assert completions[0].exception(timeout=5) is shutdown_error
        live_session.add_or_renew_pool.assert_called_once_with(
            host, is_host_addition=True, _on_pool_recovered=ANY)
        cluster._lifecycle.collect_futures.assert_called_once()
        futures = cluster._lifecycle.collect_futures.call_args.args[0]
        assert len(futures) == 2
        assert live_future in futures
        failed_future, = futures - {live_future}
        assert failed_future.exception(timeout=5) is shutdown_error
        cluster._finalize_add.assert_not_called()

    def test_superseded_ignored_cleanup_reports_failure(self):
        for submission_fails in (False, True):
            with self.subTest(submission_fails=submission_fails):
                host = self._host()
                pool = self._pool(host)
                session = self._session({host: pool})
                session._profile_manager.distance.return_value = (
                    HostDistance.IGNORED)
                real_submit = session.submit
                completions = []
                shutdown_error = RuntimeError('pool shutdown failed')
                submission_error = RuntimeError('executor stopped')
                pool.shutdown.side_effect = shutdown_error

                def supersede_before_submit(fn, *args, **kwargs):
                    completions.append(session._pool_intents[host].completion)
                    ignored = session.update_created_pools(hosts=(host,))
                    assert len(ignored) == 1
                    assert not completions[0].done()
                    session.shutdown()
                    if submission_fails:
                        raise submission_error
                    return real_submit(fn, *args, **kwargs)

                session.submit = supersede_before_submit
                with self.assertLogs('cassandra.cluster', level='ERROR'):
                    futures = session.update_created_pools(hosts=(host,))

                assert len(futures) == 1
                failure, = futures
                expected_error = (submission_error if submission_fails
                                  else shutdown_error)
                assert failure.exception(timeout=5) is expected_error
                assert completions[0].exception(timeout=5) is expected_error
                assert session._pools == {}
                pool.shutdown.assert_called_once_with()

    def test_ignored_close_failure_does_not_stop_later_session_reconciliation(
            self):
        host = self._host()
        pool = self._pool(host)
        session = self._session({host: pool})
        session._profile_manager.distance.return_value = HostDistance.IGNORED
        real_submit = session.submit
        completions = []
        shutdown_error = RuntimeError('pool shutdown failed')
        pool.shutdown.side_effect = shutdown_error

        def shutdown_before_submit(fn, *args, **kwargs):
            completions.append(session._pool_intents[host].completion)
            session.shutdown()
            return real_submit(fn, *args, **kwargs)

        session.submit = shutdown_before_submit
        live_pool = self._pool(host, distance=HostDistance.REMOTE)
        live_session = self._session({host: live_pool})
        cluster = Cluster(contact_points=[])
        self.addCleanup(cluster.shutdown)
        cluster.metadata = self.metadata
        # Keep the failing session first to exercise the cluster caller's loop.
        cluster.sessions = (session, live_session)

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            cluster.add_execution_profile('new', ExecutionProfile())

        assert session.is_shutdown
        assert session._pools == {}
        pool.shutdown.assert_called_once_with()
        assert completions[0].exception(timeout=5) is shutdown_error
        assert live_pool.host_distance == HostDistance.LOCAL
        live_pool.shutdown.assert_not_called()

    def test_superseded_ignored_shutdown_waits_for_newer_creation(self):
        host = self._host()
        old_pool = self._pool(host)
        winner = self._pool(host)
        session = self._session({host: old_pool}, workers=2)
        shutdown_started = Event()
        release_shutdown = Event()
        shutdown_finished = Event()
        self.addCleanup(release_shutdown.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                return HostDistance.IGNORED
            assert call_number == 2
            return HostDistance.LOCAL

        def shutdown_pool():
            shutdown_started.set()
            assert release_shutdown.wait(5)
            old_pool.is_shutdown = True
            shutdown_finished.set()

        session._profile_manager.distance.side_effect = distance
        old_pool.shutdown.side_effect = shutdown_pool
        factory = self._blocking_pool_factory(winner)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            ignored_futures = session.update_created_pools(hosts=(host,))
            assert len(ignored_futures) == 1
            ignored_future = next(iter(ignored_futures))
            assert shutdown_started.wait(5)

            creation_futures = session.update_created_pools(hosts=(host,))
            assert len(creation_futures) == 1
            creation_future = next(iter(creation_futures))
            assert factory.creation_started.wait(5)

            release_shutdown.set()
            assert shutdown_finished.wait(5)
            assert ignored_future.done() is False

            factory.release_creation.set()
            assert creation_future.result(timeout=5) is True
            assert ignored_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        old_pool.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_intermediate_pool_does_not_complete_superseded_direct_add(self):
        host = self._host()
        intermediate_pool = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(intermediate_pool)
        direct_distance_started = Event()
        release_direct_distance = Event()
        ignored_distance_started = Event()
        release_ignored_distance = Event()
        self.addCleanup(release_direct_distance.set)
        self.addCleanup(release_ignored_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                return HostDistance.LOCAL
            if call_number == 2:
                direct_distance_started.set()
                assert release_direct_distance.wait(5)
                return HostDistance.LOCAL
            assert call_number == 3
            ignored_distance_started.set()
            assert release_ignored_distance.wait(5)
            return HostDistance.IGNORED

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            older_creation = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)

            with ThreadPoolExecutor(max_workers=2) as lifecycle_executor:
                direct_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert direct_distance_started.wait(5)

                ignored_reconciliation = lifecycle_executor.submit(
                    session.update_created_pools, hosts=(host,))
                assert ignored_distance_started.wait(5)

                executor_barrier = session.cluster.executor.submit(
                    lambda: None)
                factory.release_creation.set()
                executor_barrier.result(timeout=5)
                assert session._pools == {host: intermediate_pool}
                assert older_creation.done() is False

                release_direct_distance.set()
                direct_future = direct_call.result(timeout=5)
                assert direct_future.done() is False

                release_ignored_distance.set()
                ignored_futures = ignored_reconciliation.result(timeout=5)
                assert len(ignored_futures) == 1
                assert next(iter(ignored_futures)).result(timeout=5) is True
                assert direct_future.result(timeout=5) is True
                assert older_creation.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {}
        intermediate_pool.shutdown.assert_called_once_with()

    def test_current_direct_ignored_removes_intermediate_pool(self):
        host = self._host()
        intermediate_pool = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(intermediate_pool)
        ignored_distance_started = Event()
        release_ignored_distance = Event()
        shutdown_started = Event()
        release_shutdown = Event()
        shutdown_finished = Event()
        self.addCleanup(release_ignored_distance.set)
        self.addCleanup(release_shutdown.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                return HostDistance.LOCAL
            assert call_number == 2
            ignored_distance_started.set()
            assert release_ignored_distance.wait(5)
            return HostDistance.IGNORED

        def shutdown_pool():
            shutdown_started.set()
            assert release_shutdown.wait(5)
            intermediate_pool.is_shutdown = True
            shutdown_finished.set()

        session._profile_manager.distance.side_effect = distance
        intermediate_pool.shutdown.side_effect = shutdown_pool
        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            older_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            older_work = session._pool_creation_work[older_future]

            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                ignored_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert ignored_distance_started.wait(5)

                factory.release_creation.set()
                assert older_work.result(timeout=5) is True
                assert session._pools == {host: intermediate_pool}
                assert older_future.done() is False

                release_ignored_distance.set()
                assert ignored_call.result(timeout=5) is None
                assert session._pools == {}
                assert shutdown_started.wait(5)

                release_shutdown.set()
                assert shutdown_finished.wait(5)
                assert older_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {}
        intermediate_pool.shutdown.assert_called_once_with()

    def test_removal_invalidates_pending_ignored_completion(self):
        host = self._host()
        old_pool = self._pool(host)
        session = self._session({host: old_pool}, workers=1)
        direct_distance_started = Event()
        release_direct_distance = Event()
        shutdown_started = Event()
        release_shutdown = Event()
        self.addCleanup(release_direct_distance.set)
        self.addCleanup(release_shutdown.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                direct_distance_started.set()
                assert release_direct_distance.wait(5)
                return HostDistance.LOCAL
            assert call_number == 2
            return HostDistance.IGNORED

        def shutdown_pool():
            shutdown_started.set()
            assert release_shutdown.wait(5)
            old_pool.is_shutdown = True

        session._profile_manager.distance.side_effect = distance
        old_pool.shutdown.side_effect = shutdown_pool
        with patch('cassandra.cluster.HostConnection') as host_connection:
            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                direct_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert direct_distance_started.wait(5)

                ignored_futures = session.update_created_pools(hosts=(host,))
                assert len(ignored_futures) == 1
                shutdown_future = next(iter(ignored_futures))
                assert shutdown_started.wait(5)

                release_direct_distance.set()
                direct_future = direct_call.result(timeout=5)
                assert direct_future.done() is False

                with host.lock:
                    host._is_removed = True
                    host.set_down()
                assert session.remove_pool(host) is None
                assert host not in session._pool_intents

                release_shutdown.set()
                assert shutdown_future.result(timeout=5) is False
                assert direct_future.result(timeout=5) is False

        host_connection.assert_not_called()
        assert session._pools == {}
        old_pool.shutdown.assert_called_once_with()

    def test_down_host_reconciliation_fences_in_flight_creation(self):
        host = self._host()
        candidate = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            creation_futures = session.update_created_pools(hosts=(host,))
            creation_future = next(iter(creation_futures))
            assert factory.creation_started.wait(5)
            creation_work = \
                session._pool_creation_work[creation_future]

            with host.lock:
                host.set_down()
            assert session.update_created_pools(hosts=(host,)) == set()

            factory.release_creation.set()
            assert creation_future.result(timeout=5) is False
            creation_work.result(timeout=5)

        assert session._pools == {}
        assert host not in session._pool_generations
        candidate.shutdown.assert_called_once_with()

    def test_down_host_reconciliation_keeps_in_flight_add(self):
        # A pending on_add/on_up owns pool creation for a down host.
        for flag in ('_pending_host_addition', '_currently_handling_node_up'):
            host = self._host()
            candidate = self._pool(host)
            session = self._session(workers=1)
            factory = self._blocking_pool_factory(candidate)
            with host.lock:
                host.set_down()
                setattr(host, flag, True)

            with patch('cassandra.cluster.HostConnection',
                       side_effect=factory):
                add_future = session.add_or_renew_pool(
                    host, is_host_addition=True)
                assert factory.creation_started.wait(5)

                assert session.update_created_pools(hosts=(host,)) == set()

                factory.release_creation.set()
                assert add_future.result(timeout=5) is True

            assert session._pools == {host: candidate}
            candidate.shutdown.assert_not_called()

    def test_shutdown_does_not_hang_on_superseded_initial_connect(self):
        # A cancelled bare Future never wakes concurrent.futures.wait().
        host = self._host()
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(self._pool(host))
        release_blocker = Event()
        self.addCleanup(release_blocker.set)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            initial_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            session._initial_connect_futures = {initial_future}
            assert factory.creation_started.wait(5)
            # Keep the superseding work queued until shutdown has run.
            session.submit(release_blocker.wait, 5)
            session.update_created_pools(hosts=(host,))
            factory.release_creation.set()

            shutdown_thread = Thread(target=session.shutdown, daemon=True)
            shutdown_thread.start()
            shutdown_thread.join(2)
            assert not shutdown_thread.is_alive()

    def test_down_host_reconciliation_suppresses_in_flight_failure(self):
        host = self._host()
        session = self._session(workers=1)
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(failure)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            failure_futures = session.update_created_pools(hosts=(host,))
            failure_future = next(iter(failure_futures))
            assert factory.failure_started.wait(5)
            failure_work = session._pool_creation_work[failure_future]

            with host.lock:
                host.set_down()
            assert session.update_created_pools(hosts=(host,)) == set()

            factory.release_failure.set()
            assert failure_future.result(timeout=5) is False
            failure_work.result(timeout=5)

        assert session._pools == {}
        assert host not in session._pool_generations
        session.cluster.signal_connection_failure.assert_not_called()
        session.cluster.on_down.assert_not_called()

    def test_ignored_intent_suppresses_stale_failure_dispatch(self):
        host = self._host()
        session = self._session(workers=1)
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(failure)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            failure_futures = session.update_created_pools(hosts=(host,))
            failure_future = next(iter(failure_futures))
            assert factory.failure_started.wait(5)
            failure_work = session._pool_creation_work[failure_future]

            session._profile_manager.distance.return_value = \
                HostDistance.IGNORED
            assert session.update_created_pools(hosts=(host,)) == set()

            factory.release_failure.set()
            assert failure_future.result(timeout=5) is True
            failure_work.result(timeout=5)

        assert session._pools == {}
        assert host not in session._pool_generations
        session.cluster.signal_connection_failure.assert_not_called()
        session.cluster.on_down.assert_not_called()

    def test_keyspace_change_racing_publication_updates_candidate(self):
        host = self._host()
        candidate_created = Event()
        publication_boundary = Event()
        release_publication = Event()
        self.addCleanup(release_publication.set)

        class PublicationBoundaryLock(object):

            def __init__(self):
                self.lock = RLock()
                self.hook_lock = Lock()
                self.paused = False

            def acquire(self, *args, **kwargs):
                return self.lock.acquire(*args, **kwargs)

            def release(self):
                self.lock.release()
                pause_here = False
                if candidate_created.is_set():
                    with self.hook_lock:
                        if not self.paused:
                            # Pause at first post-construction lock boundary:
                            # atomic code published; split code has not.
                            self.paused = True
                            pause_here = True
                if pause_here:
                    publication_boundary.set()
                    assert release_publication.wait(5)

            def __enter__(self):
                self.acquire()
                return self

            def __exit__(self, *args):
                self.release()

        candidate = self._pool(host, keyspace="old_keyspace")

        def set_candidate_keyspace(keyspace, callback):
            candidate._keyspace = keyspace
            callback(candidate, [])

        candidate._set_keyspace_for_all_conns.side_effect = \
            set_candidate_keyspace
        session = self._session(keyspace="old_keyspace", workers=1)
        session._lock = PublicationBoundaryLock()

        def create_candidate(*args, **kwargs):
            candidate_created.set()
            return candidate

        with patch('cassandra.cluster.HostConnection',
                   side_effect=create_candidate):
            candidate_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert publication_boundary.wait(5)

            keyspace_callback = Mock()
            session._set_keyspace_for_all_pools(
                "new_keyspace", keyspace_callback)
            keyspace_callback.assert_called_once_with({})

            release_publication.set()
            assert candidate_future.result(timeout=5) is True

        assert session.keyspace == "new_keyspace"
        assert session._pools == {host: candidate}
        assert candidate._keyspace == "new_keyspace"
        candidate._set_keyspace_for_all_conns.assert_called_once_with(
            "new_keyspace", ANY)
        candidate.shutdown.assert_not_called()

    def test_queued_reconciliation_keeps_first_published_pools(self):
        blocker_host = self._host()
        target_host = self._host("127.0.0.2")
        session = self._session(workers=1)

        blocker_started = Event()
        release_blocker = Event()
        self.addCleanup(release_blocker.set)
        created_pools = {blocker_host: [], target_host: []}

        def create_pool(host, distance, pool_session, _ownership=None):
            pool = self._pool(host, distance=distance)
            created_pools[host].append(pool)
            if host is blocker_host and len(created_pools[host]) == 1:
                blocker_started.set()
                assert release_blocker.wait(5)
            return pool

        hosts = (blocker_host, target_host)
        with patch('cassandra.cluster.HostConnection',
                   side_effect=create_pool):
            first_futures = session.update_created_pools(hosts=hosts)
            assert blocker_started.wait(5)

            queued_futures = session.update_created_pools(hosts=hosts)
            release_blocker.set()

            for future in first_futures | queued_futures:
                assert future.result(timeout=5) is True

        for host in hosts:
            assert len(created_pools[host]) == 1
            first_pool = created_pools[host][0]
            assert session._pools[host] is first_pool
            assert first_pool.is_shutdown is False
            first_pool.shutdown.assert_not_called()

    def test_removed_equal_host_does_not_clear_replacement_intent(self):
        host_id = uuid.uuid4()
        removed_host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=host_id)
        replacement_host = Host(
            "127.0.0.2", SimpleConvictionPolicy, host_id=host_id)
        winner = self._pool(replacement_host)
        session = self._session(workers=1)
        replacement_distance_started = Event()
        release_replacement_distance = Event()
        self.addCleanup(release_replacement_distance.set)

        self.metadata.remove_host(removed_host)
        self.metadata.add_or_return_host(replacement_host)
        with removed_host.lock:
            removed_host._is_removed = True
            removed_host.set_down()

        def distance(host):
            assert host is replacement_host
            replacement_distance_started.set()
            assert release_replacement_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as reconciler:
                replacement_reconciliation = reconciler.submit(
                    session.update_created_pools,
                    hosts=(replacement_host,))
                assert replacement_distance_started.wait(5)

                assert session.update_created_pools(
                    hosts=(removed_host,)) == set()

                release_replacement_distance.set()
                replacement_futures = replacement_reconciliation.result(
                    timeout=5)
                assert len(replacement_futures) == 1
                assert next(iter(replacement_futures)).result(
                    timeout=5) is True

        host_connection.assert_called_once_with(
            replacement_host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {replacement_host: winner}
        winner.shutdown.assert_not_called()

    def test_stale_reconciliation_returns_superseding_future(self):
        host = self._host()
        winner = self._pool(host)
        session = self._session(workers=1)
        old_distance_started = Event()
        release_old_distance = Event()
        self.addCleanup(release_old_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                old_distance_started.set()
                assert release_old_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        factory = self._blocking_pool_factory(winner)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as reconciler:
                old_reconciliation = reconciler.submit(
                    session.update_created_pools, hosts=(host,))
                assert old_distance_started.wait(5)

                newer_futures = session.update_created_pools(hosts=(host,))
                assert len(newer_futures) == 1
                assert factory.creation_started.wait(5)

                release_old_distance.set()
                stale_futures = old_reconciliation.result(timeout=5)
                assert len(stale_futures) == 1
                stale_future = next(iter(stale_futures))
                assert stale_future.done() is False
                assert session._pools == {}

                factory.release_creation.set()
                assert next(iter(newer_futures)).result(timeout=5) is True
                assert stale_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {host: winner}
        winner.shutdown.assert_not_called()

    def test_stale_distance_candidate_cannot_replace_winner(self):
        host = self._host()
        remote_pool = self._pool(host, distance=HostDistance.REMOTE)
        local_pool = self._pool(host, distance=HostDistance.LOCAL)
        session = self._session(workers=2)
        current_distance = [HostDistance.REMOTE]
        session._profile_manager.distance.side_effect = \
            lambda pool_host: current_distance[0]
        remote_started = Event()
        release_remote = Event()
        self.addCleanup(release_remote.set)

        def create_pool(pool_host, distance, pool_session, _ownership=None):
            if distance == HostDistance.REMOTE:
                remote_started.set()
                assert release_remote.wait(5)
                return remote_pool
            return local_pool

        with patch('cassandra.cluster.HostConnection',
                   side_effect=create_pool) as host_connection:
            remote_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert remote_started.wait(5)
            remote_work = session._pool_creation_work[remote_future]

            current_distance[0] = HostDistance.LOCAL
            local_futures = session.update_created_pools(hosts=(host,))
            assert len(local_futures) == 1
            local_future = local_futures.pop()
            assert local_future.result(timeout=5) is True

            release_remote.set()
            assert remote_future.result(timeout=5) is True
            remote_work.result(timeout=5)

        assert host_connection.call_args_list == [
            call(host, HostDistance.REMOTE, session, _ownership=ANY),
            call(host, HostDistance.LOCAL, session, _ownership=ANY),
        ]
        assert session._pools == {host: local_pool}
        remote_pool.shutdown.assert_called_once_with()
        local_pool.shutdown.assert_not_called()

    def test_newer_reconciliation_updates_in_flight_replacement_distance(self):
        host = self._host()
        old_pool = self._pool(host, distance=HostDistance.REMOTE)
        candidate = self._pool(host, distance=HostDistance.REMOTE)
        session = self._session({host: old_pool}, workers=1)
        current_distance = [HostDistance.REMOTE]
        session._profile_manager.distance.side_effect = \
            lambda _host: current_distance[0]
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            candidate_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            candidate_work = \
                session._pool_creation_work[candidate_future]

            current_distance[0] = HostDistance.LOCAL
            assert session.update_created_pools(hosts=(host,)) == set()
            assert old_pool.host_distance == HostDistance.LOCAL

            factory.release_creation.set()
            assert candidate_future.result(timeout=5) is True
            candidate_work.result(timeout=5)

        assert session._pools == {host: candidate}
        assert candidate.host_distance == HostDistance.LOCAL
        old_pool.shutdown.assert_called_once_with()
        candidate.shutdown.assert_not_called()

    def test_competing_pool_creation_keeps_first_published_replacement(self):
        host = self._host()
        old_pool = self._pool(host)
        losing_candidate = self._pool(host)
        winning_pool = self._pool(host)
        session = self._session({host: old_pool})

        candidate_started = Event()
        release_candidate = Event()
        self.addCleanup(release_candidate.set)

        creation_count = 0
        creation_lock = Lock()

        def create_pool(*args, **kwargs):
            nonlocal creation_count
            with creation_lock:
                creation_count += 1
                creation_number = creation_count

            if creation_number == 1:
                candidate_started.set()
                assert release_candidate.wait(5)
                return losing_candidate
            return winning_pool

        with patch('cassandra.cluster.HostConnection',
                   side_effect=create_pool) as host_connection:
            losing_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert candidate_started.wait(5)
            losing_work = session._pool_creation_work[losing_future]

            winning_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert winning_future.result(timeout=5) is True

            release_candidate.set()
            assert losing_future.result(timeout=5) is True
            losing_work.result(timeout=5)

        assert host_connection.call_count == 2
        assert session._pools == {host: winning_pool}
        assert session._pools[host] is winning_pool
        assert old_pool.is_shutdown is True
        assert losing_candidate.is_shutdown is True
        assert winning_pool.is_shutdown is False
        old_pool.shutdown.assert_called_once_with()
        losing_candidate.shutdown.assert_called_once_with()
        winning_pool.shutdown.assert_not_called()

    def test_remove_pool_prevents_in_flight_candidate_publication(self):
        host = self._host()
        old_pool = self._pool(host)
        candidate = self._pool(host)
        session = self._session({host: old_pool})
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            candidate_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            candidate_work = \
                session._pool_creation_work[candidate_future]

            shutdown_future = session.remove_pool(host)
            shutdown_future.result(timeout=5)
            assert host not in session._pool_generations

            factory.release_creation.set()
            assert candidate_future.result(timeout=5) is False
            candidate_work.result(timeout=5)
            candidate_work.result(timeout=5)

        host_connection.assert_called_once_with(
            host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {}
        assert old_pool.is_shutdown is True
        assert candidate.is_shutdown is True
        old_pool.shutdown.assert_called_once_with()
        candidate.shutdown.assert_called_once_with()

    def test_remove_old_pool_preserves_equal_replacement_intent(self):
        host_id = uuid.uuid4()
        removed_host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=host_id)
        replacement_host = Host(
            "127.0.0.2", SimpleConvictionPolicy, host_id=host_id)
        old_pool = self._pool(removed_host)
        winner = self._pool(replacement_host)
        session = self._session({removed_host: old_pool}, workers=1)
        replacement_distance_started = Event()
        release_replacement_distance = Event()
        self.addCleanup(release_replacement_distance.set)

        self.metadata.remove_host(removed_host)
        self.metadata.add_or_return_host(replacement_host)
        with removed_host.lock:
            removed_host._is_removed = True
            removed_host.set_down()

        def distance(host):
            assert host is replacement_host
            replacement_distance_started.set()
            assert release_replacement_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        with patch('cassandra.cluster.HostConnection',
                   return_value=winner) as host_connection:
            with ThreadPoolExecutor(max_workers=1) as reconciler:
                replacement_reconciliation = reconciler.submit(
                    session.update_created_pools,
                    hosts=(replacement_host,))
                assert replacement_distance_started.wait(5)
                replacement_intent = \
                    session._pool_intents[replacement_host]

                shutdown_future = session.remove_pool(removed_host)
                assert shutdown_future is not None
                shutdown_future.result(timeout=5)
                assert session._pools == {}
                assert session._pool_intents[
                    replacement_host] is replacement_intent

                release_replacement_distance.set()
                replacement_futures = replacement_reconciliation.result(
                    timeout=5)
                assert len(replacement_futures) == 1
                assert next(iter(replacement_futures)).result(
                    timeout=5) is True

        host_connection.assert_called_once_with(
            replacement_host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {replacement_host: winner}
        old_pool.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_remove_old_pool_keeps_in_flight_equal_replacement(self):
        host_id = uuid.uuid4()
        removed_host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=host_id)
        replacement_host = Host(
            "127.0.0.2", SimpleConvictionPolicy, host_id=host_id)
        old_pool = self._pool(removed_host)
        winner = self._pool(replacement_host)
        session = self._session({removed_host: old_pool}, workers=1)
        factory = self._blocking_pool_factory(winner)

        self.metadata.remove_host(removed_host)
        self.metadata.add_or_return_host(replacement_host)
        with removed_host.lock:
            removed_host._is_removed = True
            removed_host.set_down()

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            replacement_future = session.add_or_renew_pool(
                replacement_host, is_host_addition=False)
            assert factory.creation_started.wait(5)

            assert session.remove_pool(removed_host) is None
            assert session._pools[replacement_host] is old_pool
            old_pool.shutdown.assert_not_called()

            factory.release_creation.set()
            assert replacement_future.result(timeout=5) is True

        host_connection.assert_called_once_with(
            replacement_host, HostDistance.LOCAL, session, _ownership=ANY)
        assert session._pools == {replacement_host: winner}
        old_pool.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()

    def test_remove_old_pool_after_equal_replacement_noop(self):
        host_id = uuid.uuid4()
        removed_host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=host_id)
        replacement_host = Host(
            "127.0.0.2", SimpleConvictionPolicy, host_id=host_id)
        old_pool = self._pool(removed_host)
        session = self._session({removed_host: old_pool}, workers=1)

        self.metadata.remove_host(removed_host)
        self.metadata.add_or_return_host(replacement_host)
        with removed_host.lock:
            removed_host._is_removed = True
            removed_host.set_down()

        with patch('cassandra.cluster.HostConnection') as host_connection:
            assert session.update_created_pools(
                hosts=(replacement_host,)) == set()
            replacement_intent = \
                session._pool_intents[replacement_host]
            assert replacement_intent.completion.done() is True
            assert replacement_intent.completion.result() is True

            shutdown_future = session.remove_pool(removed_host)
            assert shutdown_future is not None
            assert shutdown_future.result(timeout=5) is None

        host_connection.assert_not_called()
        assert session._pools == {}
        old_pool.shutdown.assert_called_once_with()

    def test_remove_missing_pool_fences_in_flight_candidate(self):
        host = self._host()
        candidate = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            candidate_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)
            candidate_work = \
                session._pool_creation_work[candidate_future]

            assert session.remove_pool(host) is None
            assert host not in session._pool_generations

            factory.release_creation.set()
            assert candidate_future.result(timeout=5) is False
            candidate_work.result(timeout=5)

        assert session._pools == {}
        assert candidate.is_shutdown is True
        candidate.shutdown.assert_called_once_with()

    def test_shutdown_prevents_in_flight_candidate_publication(self):
        host = self._host()
        candidate = self._pool(host)
        session = self._session(workers=1)
        factory = self._blocking_pool_factory(candidate)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            candidate_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.creation_started.wait(5)

            session.shutdown()
            assert session._pool_generations == {}

            factory.release_creation.set()
            assert candidate_future.result(timeout=5) is True

        assert session._pools == {}
        assert candidate.is_shutdown is True
        candidate.shutdown.assert_called_once_with()

    def test_winner_suppresses_stale_constructor_failure(self):
        for failure_type in (ConnectionException, AuthenticationFailed):
            with self.subTest(failure_type=failure_type):
                host = self._host()
                old_pool = self._pool(host)
                winner = self._pool(host)
                session = self._session({host: old_pool})
                failure = failure_type("pool creation failed")
                factory = self._blocked_failure_factory(
                    failure, second_pool=winner)
                replacement_callback = Mock()

                with patch('cassandra.cluster.HostConnection',
                           side_effect=factory):
                    losing_future = session.add_or_renew_pool(
                        host, is_host_addition=True,
                        on_add_reconnection=replacement_callback)
                    assert factory.failure_started.wait(5)

                    winning_future = session.add_or_renew_pool(
                        host, is_host_addition=True,
                        on_add_reconnection=replacement_callback)
                    assert factory.second_started.wait(5)
                    assert winning_future.result(timeout=5) is True

                    factory.release_failure.set()
                    assert losing_future.result(timeout=5) is True

                assert session._pools == {host: winner}
                assert winner.is_shutdown is False
                old_pool.shutdown.assert_called_once_with()
                winner.shutdown.assert_not_called()
                session.cluster.signal_connection_failure.assert_not_called()
                session.cluster.on_down.assert_not_called()

    def test_superseded_failure_waits_for_newer_direct_winner(self):
        host = self._host()
        winner = self._pool(host)
        session = self._session(workers=1)
        newer_distance_started = Event()
        release_newer_distance = Event()
        self.addCleanup(release_newer_distance.set)
        distance_calls = 0
        distance_lock = Lock()

        def distance(_host):
            nonlocal distance_calls
            with distance_lock:
                distance_calls += 1
                call_number = distance_calls
            if call_number == 1:
                return HostDistance.LOCAL
            assert call_number == 2
            newer_distance_started.set()
            assert release_newer_distance.wait(5)
            return HostDistance.LOCAL

        session._profile_manager.distance.side_effect = distance
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(
            failure, second_pool=winner)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory) as host_connection:
            older_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.failure_started.wait(5)

            with ThreadPoolExecutor(max_workers=1) as lifecycle_executor:
                newer_call = lifecycle_executor.submit(
                    session.add_or_renew_pool, host,
                    is_host_addition=False)
                assert newer_distance_started.wait(5)

                executor_barrier = session.cluster.executor.submit(
                    lambda: None)
                factory.release_failure.set()
                executor_barrier.result(timeout=5)
                assert older_future.done() is False
                session.cluster.signal_connection_failure.assert_not_called()
                session.cluster.on_down.assert_not_called()

                release_newer_distance.set()
                newer_future = newer_call.result(timeout=5)
                assert newer_future.result(timeout=5) is True
                assert older_future.result(timeout=5) is True

        assert host_connection.call_args_list == [
            call(host, HostDistance.LOCAL, session, _ownership=ANY),
            call(host, HostDistance.LOCAL, session, _ownership=ANY),
        ]
        assert session._pools == {host: winner}
        winner.shutdown.assert_not_called()

    def test_superseded_constructor_failure_allows_newer_winner(self):
        for failure_type in (ConnectionException, AuthenticationFailed):
            with self.subTest(failure_type=failure_type):
                host = self._host()
                old_pool = self._pool(host)
                sibling = self._pool(host)
                session = self._session({host: old_pool})
                failure = failure_type("pool creation failed")
                factory = self._blocked_failure_factory(
                    failure, second_pool=sibling, block_second=True)
                replacement_callback = Mock()

                with patch('cassandra.cluster.HostConnection',
                           side_effect=factory):
                    owning_future = session.add_or_renew_pool(
                        host, is_host_addition=True,
                        on_add_reconnection=replacement_callback)
                    assert factory.failure_started.wait(5)

                    sibling_future = session.add_or_renew_pool(
                        host, is_host_addition=True,
                        on_add_reconnection=replacement_callback)
                    assert factory.second_started.wait(5)
                    generation = session._pool_generations[host]

                    executor_barrier = session.cluster.executor.submit(
                        lambda: None)
                    factory.release_failure.set()
                    executor_barrier.result(timeout=5)
                    assert owning_future.done() is False
                    assert session._pool_generations[host] is generation
                    failure_signal = \
                        session.cluster.signal_connection_failure
                    failure_signal.assert_not_called()

                    factory.release_second.set()
                    assert sibling_future.result(timeout=5) is True
                    assert owning_future.result(timeout=5) is True

                assert session._pools == {host: sibling}
                old_pool.shutdown.assert_called_once_with()
                sibling.shutdown.assert_not_called()
                session.cluster.on_down.assert_not_called()

    def test_winner_suppresses_stale_keyspace_failure(self):
        host = self._host()
        old_pool = self._pool(host, keyspace="new_keyspace")
        failing_candidate = self._pool(host, keyspace="old_keyspace")
        winner = self._pool(host, keyspace="new_keyspace")
        session = self._session(
            {host: old_pool}, keyspace="new_keyspace")
        keyspace_started = Event()
        release_keyspace = Event()
        self.addCleanup(release_keyspace.set)
        keyspace_error = ConnectionException("keyspace update failed")

        def fail_keyspace(_keyspace, callback):
            keyspace_started.set()
            assert release_keyspace.wait(5)
            callback(failing_candidate, [keyspace_error])

        failing_candidate._set_keyspace_for_all_conns.side_effect = \
            fail_keyspace
        replacement_callback = Mock()

        with patch('cassandra.cluster.HostConnection',
                   side_effect=(failing_candidate, winner)):
            failing_future = session.add_or_renew_pool(
                host, is_host_addition=True,
                on_add_reconnection=replacement_callback)
            assert keyspace_started.wait(5)
            failing_work = session._pool_creation_work[failing_future]

            winning_future = session.add_or_renew_pool(
                host, is_host_addition=True,
                on_add_reconnection=replacement_callback)
            assert winning_future.result(timeout=5) is True

            release_keyspace.set()
            assert failing_future.result(timeout=5) is True
            failing_work.result(timeout=5)

        assert session._pools == {host: winner}
        old_pool.shutdown.assert_called_once_with()
        failing_candidate.shutdown.assert_called_once_with()
        winner.shutdown.assert_not_called()
        session.cluster.signal_connection_failure.assert_not_called()
        session.cluster.on_down.assert_not_called()

    def test_superseded_keyspace_failure_allows_newer_winner(self):
        host = self._host()
        old_pool = self._pool(host, keyspace="new_keyspace")
        failing_candidate = self._pool(host, keyspace="old_keyspace")
        sibling = self._pool(host, keyspace="new_keyspace")
        session = self._session(
            {host: old_pool}, keyspace="new_keyspace")
        keyspace_started = Event()
        release_keyspace = Event()
        sibling_started = Event()
        release_sibling = Event()
        self.addCleanup(release_keyspace.set)
        self.addCleanup(release_sibling.set)
        keyspace_error = ConnectionException("keyspace update failed")
        creation_lock = Lock()
        creation_count = 0

        def fail_keyspace(_keyspace, callback):
            keyspace_started.set()
            assert release_keyspace.wait(5)
            callback(failing_candidate, [keyspace_error])

        def create_pool(*args, **kwargs):
            nonlocal creation_count
            with creation_lock:
                creation_count += 1
                creation_number = creation_count
            if creation_number == 1:
                return failing_candidate
            assert creation_number == 2
            sibling_started.set()
            assert release_sibling.wait(5)
            return sibling

        failing_candidate._set_keyspace_for_all_conns.side_effect = \
            fail_keyspace
        replacement_callback = Mock()

        with patch('cassandra.cluster.HostConnection',
                   side_effect=create_pool):
            failing_future = session.add_or_renew_pool(
                host, is_host_addition=True,
                on_add_reconnection=replacement_callback)
            assert keyspace_started.wait(5)

            sibling_future = session.add_or_renew_pool(
                host, is_host_addition=True,
                on_add_reconnection=replacement_callback)
            assert sibling_started.wait(5)
            generation = session._pool_generations[host]

            executor_barrier = session.cluster.executor.submit(lambda: None)
            release_keyspace.set()
            executor_barrier.result(timeout=5)
            assert failing_future.done() is False
            assert session._pool_generations[host] is generation
            session.cluster.on_down.assert_not_called()

            release_sibling.set()
            assert sibling_future.result(timeout=5) is True
            assert failing_future.result(timeout=5) is True

        assert session._pools == {host: sibling}
        old_pool.shutdown.assert_called_once_with()
        failing_candidate.shutdown.assert_called_once_with()
        sibling.shutdown.assert_not_called()
        session.cluster.signal_connection_failure.assert_not_called()

    def test_shutdown_suppresses_blocked_constructor_failure(self):
        host = self._host()
        session = self._session(workers=1)
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(failure)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            failing_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.failure_started.wait(5)

            session.shutdown()
            assert session._pool_generations == {}
            assert session._pool_intents == {}

            factory.release_failure.set()
            assert failing_future.result(timeout=5) is True

        session.cluster.signal_connection_failure.assert_not_called()
        session.cluster.on_down.assert_not_called()

    def test_removal_suppresses_blocked_constructor_failure(self):
        host = self._host()
        session = self._session(workers=1)
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(failure)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            failing_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.failure_started.wait(5)

            with host.lock:
                host._is_removed = True
                host.set_down()
            session.on_remove(host, trigger_reconciliation=False)
            assert host not in session._pool_generations
            assert host not in session._pool_intents

            factory.release_failure.set()
            assert failing_future.result(timeout=5) is False

        session.cluster.signal_connection_failure.assert_not_called()
        session.cluster.on_down.assert_not_called()

    def test_shutdown_and_removal_keep_blocked_failure_unsuccessful(self):
        host = self._host()
        session = self._session(workers=1)
        failure = ConnectionException("pool creation failed")
        factory = self._blocked_failure_factory(failure)

        with patch('cassandra.cluster.HostConnection',
                   side_effect=factory):
            failing_future = session.add_or_renew_pool(
                host, is_host_addition=False)
            assert factory.failure_started.wait(5)

            session.shutdown()
            with host.lock:
                host._is_removed = True
                host.set_down()

            factory.release_failure.set()
            assert failing_future.result(timeout=5) is False

        session.cluster.signal_connection_failure.assert_not_called()
        session.cluster.on_down.assert_not_called()


class SessionTest(unittest.TestCase):
    class FakeTime(object):

        def __init__(self):
            self.clock = 0

        def time(self):
            return self.clock

        def sleep(self, amount):
            self.clock += amount

    class MockPool(object):

        def __init__(self, host, connection):
            self.host = host
            self.host_distance = HostDistance.LOCAL
            self.is_shutdown = False
            self.connection = connection

        def _get_connection_for_routing_key(self):
            return self.connection

    class MockSchemaVersionFuture(object):

        def __init__(self, outcome, auto_complete=True):
            self._outcome = outcome
            self._auto_complete = auto_complete
            self._delivered = False
            self._callback_state = None
            self._col_names = ("schema_version",)
            self._col_types = None
            self.has_more_pages = False
            self._continuous_paging_session = None

        def _deliver(self):
            if self._delivered or self._callback_state is None:
                return

            self._delivered = True
            callback, errback, callback_args, callback_kwargs, errback_args, errback_kwargs = self._callback_state
            if isinstance(self._outcome, Exception):
                errback(self._outcome, *errback_args, **errback_kwargs)
            else:
                callback([(self._outcome,)], *callback_args, **callback_kwargs)

        def send_request(self):
            pass

        def add_callbacks(self, callback, errback,
                          callback_args=(), callback_kwargs=None,
                          errback_args=(), errback_kwargs=None):
            self._callback_state = (
                callback,
                errback,
                callback_args,
                callback_kwargs or {},
                errback_args,
                errback_kwargs or {},
            )
            if self._auto_complete:
                self._deliver()
            return self

        def complete(self):
            self._deliver()

        def result(self):
            if isinstance(self._outcome, Exception):
                raise self._outcome
            return ResultSet(self, [(self._outcome,)])

    def setUp(self):
        if connection_class is None:
            raise unittest.SkipTest('libev does not appear to be installed correctly')
        connection_class.initialize_reactor()

    def _mock_schema_future(self, outcome):
        return self.MockSchemaVersionFuture(outcome)

    def _host_query_count(self, session, target_host):
        return sum(1 for call in session._create_response_future.call_args_list if call.kwargs.get('host') is target_host)

    def _new_schema_agreement_session(self, schema_versions, distances=None):
        hosts = []
        connections = {}
        distance_map = {}
        if distances is None:
            distances = [HostDistance.LOCAL] * len(schema_versions)

        for index, schema_version in enumerate(schema_versions):
            host = Host("127.0.0.%d" % (index + 1), SimpleConvictionPolicy, host_id=uuid.uuid4())
            host.set_up()
            hosts.append(host)
            distance_map[host] = distances[index]

        cluster = Cluster(protocol_version=4)
        self.addCleanup(cluster.shutdown)
        for host in hosts:
            cluster.metadata.add_or_return_host(host)

        session = Session(cluster, hosts)
        session._profile_manager.distance = Mock(side_effect=lambda host: distance_map.get(host, HostDistance.LOCAL))
        session._pools = {}
        for host, schema_version in zip(hosts, schema_versions):
            connection = Mock(endpoint=host.endpoint)
            connection.future_outcomes = [schema_version]
            session._pools[host] = self.MockPool(host, connection)
            connections[host] = connection

        def create_response_future(query, parameters, trace, custom_payload, timeout, host):
            connection = connections[host]
            outcome = connection.future_outcomes.pop(0) if len(connection.future_outcomes) > 1 else connection.future_outcomes[0]
            return self._mock_schema_future(outcome)

        session._create_response_future = Mock(side_effect=create_response_future)

        return session, hosts, connections

    # TODO: this suite could be expanded; for now just adding a test covering a PR
    @mock_session_pools
    def test_default_serial_consistency_level_ep(self, *_):
        """
        Make sure default_serial_consistency_level passes through to a query message using execution profiles.
        Also make sure Statement.serial_consistency_level overrides the default.

        PR #510
        """
        c = Cluster(protocol_version=4)
        self.addCleanup(c.shutdown)
        s = Session(c, [Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        c.connection_class.initialize_reactor()

        # default is LOCAL_SERIAL
        default_profile = c.profile_manager.default
        assert default_profile.serial_consistency_level == ConsistencyLevel.LOCAL_SERIAL

        for cl in (None, ConsistencyLevel.LOCAL_SERIAL, ConsistencyLevel.SERIAL):
            s.get_execution_profile(EXEC_PROFILE_DEFAULT).serial_consistency_level = cl

            # default is passed through
            f = s.execute_async(query='')
            assert f.message.serial_consistency_level == cl

            # any non-None statement setting takes precedence
            for cl_override in (ConsistencyLevel.LOCAL_SERIAL, ConsistencyLevel.SERIAL):
                f = s.execute_async(SimpleStatement(query_string='', serial_consistency_level=cl_override))
                assert default_profile.serial_consistency_level == cl
                assert f.message.serial_consistency_level == cl_override

    @mock_session_pools
    def test_default_serial_consistency_level_legacy(self, *_):
        """
        Make sure default_serial_consistency_level passes through to a query message using legacy settings.
        Also make sure Statement.serial_consistency_level overrides the default.

        PR #510
        """
        c = Cluster(protocol_version=4)
        self.addCleanup(c.shutdown)
        s = Session(c, [Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        c.connection_class.initialize_reactor()
        # default is LOCAL_SERIAL
        assert s.default_serial_consistency_level == ConsistencyLevel.LOCAL_SERIAL

        # Should fail
        with pytest.raises(ValueError):
            s.default_serial_consistency_level = ConsistencyLevel.ANY
        with pytest.raises(ValueError):
            s.default_serial_consistency_level = 1001

        for cl in (None, ConsistencyLevel.LOCAL_SERIAL, ConsistencyLevel.SERIAL):
            s.default_serial_consistency_level = cl

            # any non-None statement setting takes precedence
            for cl_override in (ConsistencyLevel.LOCAL_SERIAL, ConsistencyLevel.SERIAL):
                f = s.execute_async(SimpleStatement(query_string='', serial_consistency_level=cl_override))
                assert s.default_serial_consistency_level == cl
                assert f.message.serial_consistency_level == cl_override



    @mock_session_pools
    def test_set_keyspace_escapes_quotes(self, *_):
        """
        Test that Session.set_keyspace properly escapes double quotes in
        keyspace names to prevent CQL injection.
        Requested in review of PR #758.
        """
        c = Cluster(protocol_version=4)
        self.addCleanup(c.shutdown)
        s = Session(c, [Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        c.connection_class.initialize_reactor()

        s.execute = Mock()

        s.set_keyspace('my"ks')
        query = s.execute.call_args[0][0]
        assert query == 'USE "my""ks"', (
            "Double quotes in keyspace name must be escaped as double-double quotes, "
            "got: %r" % query)

        # Also verify a simple keyspace name doesn't get unnecessarily quoted
        s.execute.reset_mock()
        s.set_keyspace('simple_ks')
        query = s.execute.call_args[0][0]
        assert query == 'USE simple_ks', (
            "Simple keyspace names should not be quoted, got: %r" % query)

    @mock_session_pools
    def test_wait_for_schema_agreement_default_scope_queries_all_connected_hosts(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(
            ["a", "a"],
            distances=[HostDistance.LOCAL_RACK, HostDistance.REMOTE])

        assert session.wait_for_schema_agreement(wait_time=1)

        for host in hosts:
            assert self._host_query_count(session, host) == 1

    @mock_session_pools
    def test_wait_for_schema_agreement_retries_until_local_hosts_match(self, *_):
        session, hosts, connections = self._new_schema_agreement_session(["a", "b"])
        clock = self.FakeTime()
        connections[hosts[1]].future_outcomes = ["b", "a"]

        with patch('cassandra.cluster.time', new=clock):
            assert session.wait_for_schema_agreement(wait_time=1)
        for host in hosts:
            assert self._host_query_count(session, host) == 2
        assert clock.clock == 0.2

    @mock_session_pools
    def test_wait_for_schema_agreement_retries_when_local_connection_is_busy(self, *_):
        session, hosts, connections = self._new_schema_agreement_session(["a", "a"])
        clock = self.FakeTime()
        connections[hosts[1]].future_outcomes = [
            ConnectionBusy("connection overloaded"),
            "a"]

        with patch('cassandra.cluster.time', new=clock):
            assert session.wait_for_schema_agreement(wait_time=1)
        for host in hosts:
            assert self._host_query_count(session, host) == 2
        assert clock.clock == 0.2

    @mock_session_pools
    def test_wait_for_schema_agreement_ignores_local_hosts_without_session_pool(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(["a"])

        unconnected_host = Host("127.0.0.2", SimpleConvictionPolicy, host_id=uuid.uuid4())
        unconnected_host.set_up()
        session.cluster.metadata.add_or_return_host(unconnected_host)

        assert session.wait_for_schema_agreement(wait_time=1)
        assert self._host_query_count(session, hosts[0]) == 1

    @mock_session_pools
    def test_wait_for_schema_agreement_queries_hosts_in_order(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(["a"] * 11)

        assert session.wait_for_schema_agreement(wait_time=1)
        assert [call.kwargs['host'] for call in session._create_response_future.call_args_list] == list(hosts)

    @mock_session_pools
    def test_wait_for_schema_agreement_rack_scope_only_queries_local_rack_connections(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(
            ["a", "a", "a"],
            distances=[HostDistance.LOCAL_RACK, HostDistance.LOCAL, HostDistance.REMOTE])

        assert session.wait_for_schema_agreement(wait_time=1, scope=SchemaAgreementScope.RACK)

        assert self._host_query_count(session, hosts[0]) == 1
        assert self._host_query_count(session, hosts[1]) == 0
        assert self._host_query_count(session, hosts[2]) == 0

    @mock_session_pools
    def test_wait_for_schema_agreement_cluster_scope_skips_ignored_hosts(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(
            ["a", "a"],
            distances=[HostDistance.IGNORED, HostDistance.LOCAL])

        assert session.wait_for_schema_agreement(wait_time=1, scope=SchemaAgreementScope.CLUSTER)

        assert self._host_query_count(session, hosts[0]) == 0
        assert self._host_query_count(session, hosts[1]) == 1

    @mock_session_pools
    def test_wait_for_schema_agreement_cluster_scope_excludes_hosts_with_unknown_status(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(
            ["a", "a"],
            distances=[HostDistance.LOCAL_RACK, HostDistance.LOCAL])

        hosts[0].is_up = None

        assert session.wait_for_schema_agreement(wait_time=1, scope=SchemaAgreementScope.CLUSTER)

        assert self._host_query_count(session, hosts[0]) == 0
        assert self._host_query_count(session, hosts[1]) == 1

    @mock_session_pools
    def test_quickly_agree_on_schema(self, *_):
        # The second host gets the new schema only after the first check.
        session, hosts, connections = self._new_schema_agreement_session(["b", "a"])
        connections[hosts[1]].future_outcomes = ["a", "b"]

        assert session._quickly_agree_on_schema(hosts[0])
        for host in hosts:
            assert self._host_query_count(session, host) == 2

    @mock_session_pools
    def test_quickly_agree_on_schema_gives_up(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(["b", "a"])
        with patch('cassandra.cluster._QUICK_SCHEMA_AGREEMENT_WAIT', 0.1):
            assert not session._quickly_agree_on_schema(hosts[0])
        # The delay between the checks becomes longer.
        assert 2 <= self._host_query_count(session, hosts[0]) <= 5

    @mock_session_pools
    def test_quickly_agree_on_schema_needs_all_hosts(self, *_):
        # No host is asked if one that may be up, or the coordinator, can't be.
        session, hosts, _ = self._new_schema_agreement_session(
            ["a", "a", "a"], distances=[HostDistance.LOCAL, HostDistance.LOCAL, HostDistance.IGNORED])
        assert not session._quickly_agree_on_schema(hosts[0])
        hosts[2].set_down()
        assert not session._quickly_agree_on_schema(hosts[2])
        assert session._create_response_future.call_count == 0
        assert session._quickly_agree_on_schema(hosts[0])

    @mock_session_pools
    def test_quickly_agree_on_schema_error(self, *_):
        # It gives up immediately if a host fails or has no schema version.
        for bad in (ConnectionException("no"), None):
            with self.subTest(bad=bad):
                session, hosts, _ = self._new_schema_agreement_session(["a", bad])
                assert not session._quickly_agree_on_schema(hosts[0])
                assert self._host_query_count(session, hosts[0]) == 1

    def _refresh_after_schema_change(self, max_wait, quick, quick_duration=0.0):
        """
        Run refresh_schema_and_set_result() with a real ControlConnection, when
        _quickly_agree_on_schema() takes quick_duration seconds and returns (or
        raises) quick, and the nodes never agree according to system.peers.
        Returns the response future, whether the schema was read, and for how
        long system.peers was polled.
        """
        clock = self.FakeTime()
        cluster = Mock(is_shutdown=False, max_schema_agreement_wait=max_wait)
        control_conn = ControlConnection(cluster, 2.0, 0, 0, 0)
        control_conn._time = clock
        control_conn._get_peers_query = Mock(return_value="SELECT schema_version FROM system.peers")
        control_conn._get_schema_mismatches = Mock(return_value={"a": ["host1"], "b": ["host2"]})
        connection = Mock()
        connection.wait_for_responses.return_value = (Mock(), Mock())
        future = Mock()
        future.session.cluster = cluster
        def quickly_agree(coordinator):
            assert coordinator is future.coordinator_host
            clock.clock += quick_duration
            if isinstance(quick, Exception):
                raise quick
            return quick
        future.session._quickly_agree_on_schema.side_effect = quickly_agree
        with patch('cassandra.cluster.time', new=clock):
            refresh_schema_and_set_result(control_conn, future, connection, keyspace='ks')
        future._set_final_result.assert_called_once_with(None)
        future.session.submit.assert_not_called()
        return future, cluster.metadata.refresh.called, clock.clock - quick_duration

    def test_refresh_schema_after_schema_change(self):
        # If the quick check succeeded, system.peers isn't read.
        future, refreshed, polled = self._refresh_after_schema_change(10, True, 0.1)
        assert future.is_schema_agreed is True
        assert refreshed
        assert polled == 0

        # If it didn't, or failed in an unexpected way, system.peers is read,
        # and the two together don't take more than max_schema_agreement_wait.
        for quick in (False, ValueError("bad row")):
            with self.subTest(quick=quick):
                future, refreshed, polled = self._refresh_after_schema_change(10, quick, 1.0)
                assert future.is_schema_agreed is False
                assert not refreshed
                assert polled == pytest.approx(9.0)

    def test_refresh_schema_after_schema_change_no_time_left(self):
        # No time left isn't the same as max_schema_agreement_wait = 0, which
        # means not to wait for agreement and always read the schema.
        future, refreshed, polled = self._refresh_after_schema_change(0.5, False, 2.0)
        assert future.is_schema_agreed is False
        assert not refreshed
        assert polled == 0

        future, refreshed, polled = self._refresh_after_schema_change(0, False)
        assert future.is_schema_agreed is True
        assert refreshed
        assert polled == 0

    @mock_session_pools
    def test_quickly_agree_on_schema_single_host(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(["a"])
        assert not session._quickly_agree_on_schema(hosts[0])
        assert session._create_response_future.call_count == 0

    @mock_session_pools
    def test_quickly_agree_on_schema_busy_connections(self, *_):
        # If sending the first request took too long, the others aren't sent.
        session, hosts, _ = self._new_schema_agreement_session(["a", "a", "a"])
        clock = self.FakeTime()
        create = session._create_response_future.side_effect
        def slow_create(*args, **kwargs):
            clock.clock += 2
            return create(*args, **kwargs)
        session._create_response_future.side_effect = slow_create
        with patch('cassandra.cluster.time', new=clock):
            assert not session._quickly_agree_on_schema(hosts[0])
        assert session._create_response_future.call_count == 1

    @mock_session_pools
    def test_quickly_agree_on_schema_disabled(self, *_):
        session, hosts, _ = self._new_schema_agreement_session(["a", "a"])
        session.cluster.max_schema_agreement_wait = 0
        assert not session._quickly_agree_on_schema(hosts[0])
        assert session._create_response_future.call_count == 0

    @mock_session_pools
    def test_wait_for_schema_agreement_ignores_session_settings(self, *_):
        """
        The session's row_factory and client_protocol_handler are only for the
        application's requests, not for this one.
        """
        cluster = Cluster(protocol_version=4)
        self.addCleanup(cluster.shutdown)
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        session = Session(cluster, [host])
        session.row_factory = dict_factory
        session.client_protocol_handler = Mock()
        with patch.object(ResponseFuture, 'send_request', autospec=True) as send_request:
            session._query_local_schema_version(host, "SELECT schema_version FROM system.local", time.time() + 1)
        response_future, = send_request.call_args.args
        assert response_future.row_factory is tuple_factory
        assert response_future._protocol_handler is ProtocolHandler

    @mock_session_pools
    def test_wait_for_schema_agreement_rejects_unknown_scope(self, *_):
        session, _, _ = self._new_schema_agreement_session(["a"])

        with pytest.raises(ValueError):
            session.wait_for_schema_agreement(wait_time=1, scope='planet')

    @mock_session_pools
    def test_set_keyspace_for_all_pools_reports_all_errors(self, *_):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        session = Session(
            cluster,
            [Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())],
        )

        pool1 = Mock(host='host1')
        pool2 = Mock(host='host2')
        keyspace_error = ConnectionException("boom")

        pool1._set_keyspace_for_all_conns.side_effect = (
            lambda keyspace, callback: callback(pool1, [keyspace_error])
        )
        pool2._set_keyspace_for_all_conns.side_effect = (
            lambda keyspace, callback: callback(pool2, [])
        )
        session._pools = {'host1': pool1, 'host2': pool2}

        callback = Mock()
        session._set_keyspace_for_all_pools('ks', callback)

        callback.assert_called_once()
        assert callback.call_args.args[0] == {'host1': [keyspace_error]}

    def test_remove_pool_by_equal_host_at_another_endpoint(self):
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        pool = Mock(host=host)
        shutdown_future = Future()
        session = new_session_with_pool_state({host: pool})
        session.cluster = Mock()
        session.cluster.executor.submit.return_value = shutdown_future
        session.is_shutdown = False

        same_host_at_another_endpoint = Host(
            "127.0.0.3", SimpleConvictionPolicy, host_id=host.host_id)

        assert session._pools[host] is pool
        assert session._pools[same_host_at_another_endpoint] is pool
        assert session.remove_pool(same_host_at_another_endpoint) is shutdown_future
        assert session._pools == {}
        session.cluster.executor.submit.assert_called_once_with(pool.shutdown)

    def test_remove_pool_closes_pool_when_session_shuts_down_before_submit(self):
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        pool = Mock(host=host, is_shutdown=False)
        session = new_session_with_pool_state({host: pool})
        session._lock = Lock()
        session.cluster = Mock()
        session.is_shutdown = False
        self.addCleanup(session.shutdown)

        def close_pool():
            assert session._lock.acquire(False)
            try:
                pool.is_shutdown = True
            finally:
                session._lock.release()

        pool.shutdown.side_effect = close_pool
        real_submit = session.submit

        def shutdown_before_submit(fn, *args, **kwargs):
            assert session._pools == {}
            session.shutdown()
            return real_submit(fn, *args, **kwargs)

        session.submit = shutdown_before_submit

        assert session.remove_pool(host) is None

        assert session.is_shutdown
        assert pool.is_shutdown
        pool.shutdown.assert_called_once_with()
        session.cluster.executor.submit.assert_not_called()

    def test_remove_pool_closes_pool_when_shutdown_submission_fails(self):
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        pool = Mock(host=host)
        session = new_session_with_pool_state({host: pool})
        session.cluster = Mock()
        session.cluster.executor.submit.side_effect = RuntimeError('executor stopped')
        session.is_shutdown = False

        with pytest.raises(RuntimeError, match='executor stopped'):
            session.remove_pool(host)

        assert session._pools == {}
        pool.shutdown.assert_called_once_with()

    def test_pool_renewal_uses_pool_host_not_retained_dict_key(self):
        host_id = uuid.uuid4()
        original_host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=host_id)
        current_host = Host(
            "127.0.0.2", SimpleConvictionPolicy, host_id=host_id)
        old_pool = Mock(host=original_host)
        pool_state = {"open_count": 1}
        new_pool = Mock(
            host=current_host, is_shutdown=False, _keyspace=None,
            _membership_lock=RLock())
        new_pool._lock_usable_connection.return_value = nullcontext(True)
        new_pool.get_state.return_value = pool_state
        session = new_session_with_pool_state({original_host: old_pool})
        session.keyspace = None
        session.is_shutdown = False
        metadata = Metadata()
        metadata.add_or_return_host(current_host)
        session.cluster = Mock(
            metadata=metadata, is_shutdown=False,
            allow_control_connection_query_fallback=ControlConnectionQueryFallback.Disabled)
        session._profile_manager = Mock()
        session._profile_manager.distance.return_value = HostDistance.LOCAL
        session.submit = lambda fn, *args, **kwargs: fn(*args, **kwargs)

        with patch('cassandra.cluster.HostConnection', return_value=new_pool):
            assert session.add_or_renew_pool(
                current_host, is_host_addition=False)

        old_pool.shutdown.assert_called_once_with()
        assert len(session._pools) == 1
        assert session._pools[current_host] is new_pool
        # Assigning through the equal current Host retains the original key
        # object, so public state must take its Host from the replacement pool.
        assert next(iter(session._pools)) is original_host
        state = session.get_pool_state()
        assert next(iter(state)) is current_host
        assert state[current_host] == pool_state


class ClusterDownHandlingTest(unittest.TestCase):

    def setUp(self):
        self.cluster = Cluster(contact_points=[])
        self.addCleanup(self.cluster.shutdown)
        self.cluster.profile_manager.distance = Mock(
            return_value=HostDistance.LOCAL)
        # The real method reports whether the executor accepted the work.
        self.cluster.on_down_potentially_blocking = Mock(return_value=True)
        self.cluster._restart_reconnector = Mock(return_value=None)
        self.host = Host(
            "127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        self.host.set_up()

    def test_down_handling_reaches_control_connection_despite_a_raising_policy(self):
        # signal_connection_failure() reports DOWN handling as dispatched, and
        # the control connection relies on that to mean its own reconnection
        # will be started. A user policy raising must not be what prevents it.
        del self.cluster.on_down_potentially_blocking  # use the real method
        self.cluster.profile_manager.on_down = Mock(
            side_effect=RuntimeError('load balancing policy failed'))
        self.cluster.control_connection = Mock()
        self.cluster._start_reconnector = Mock()
        # The method runs in the executor; call the body directly so nothing
        # is swallowed by the future.
        body = Cluster.on_down_potentially_blocking.__wrapped__

        body(self.cluster, self.host, is_host_addition=False,
             down_event_generation=self.host._down_event_generation)

        self.cluster.control_connection.on_down.assert_called_once_with(
            self.host)
        self.cluster._start_reconnector.assert_called_once()

    def test_down_handling_continues_when_the_control_connection_raises(self):
        # The control connection goes first, so a failure there -- the executor
        # rejecting its reconnect submission, say -- must not skip the pool and
        # listener work or the host reconnector that follows it.
        del self.cluster.on_down_potentially_blocking  # use the real method
        self.cluster.control_connection = Mock()
        self.cluster.control_connection.on_down.side_effect = RuntimeError(
            'cannot schedule new futures after shutdown')
        self.cluster._start_reconnector = Mock()
        self.cluster.profile_manager.on_down = Mock()
        body = Cluster.on_down_potentially_blocking.__wrapped__

        body(self.cluster, self.host, is_host_addition=False,
             down_event_generation=self.host._down_event_generation)

        self.cluster.profile_manager.on_down.assert_called_once_with(self.host)
        self.cluster._start_reconnector.assert_called_once_with(
            self.host, False, on_add_reconnection=None,
            down_event_generation=self.host._down_event_generation)

    def test_down_handling_continues_when_a_session_raises(self):
        del self.cluster.on_down_potentially_blocking  # use the real method
        failing_session = Mock()
        failing_session.on_down.side_effect = RuntimeError(
            'session down handling failed')
        following_session = Mock()
        self.cluster.sessions = [failing_session, following_session]
        self.cluster._start_reconnector = Mock()
        body = Cluster.on_down_potentially_blocking.__wrapped__

        body(self.cluster, self.host, is_host_addition=False,
             down_event_generation=self.host._down_event_generation)

        following_session.on_down.assert_called_once_with(self.host)
        self.cluster._start_reconnector.assert_called_once_with(
            self.host, False, on_add_reconnection=None,
            down_event_generation=self.host._down_event_generation)

    def test_down_handling_continues_when_a_listener_raises(self):
        del self.cluster.on_down_potentially_blocking  # use the real method
        failing_listener = Mock()
        failing_listener.on_down.side_effect = RuntimeError(
            'listener down handling failed')
        following_listener = Mock()
        self.cluster._listeners = {failing_listener, following_listener}
        self.cluster._start_reconnector = Mock()
        body = Cluster.on_down_potentially_blocking.__wrapped__

        body(self.cluster, self.host, is_host_addition=False,
             down_event_generation=self.host._down_event_generation)

        following_listener.on_down.assert_called_once_with(self.host)
        self.cluster._start_reconnector.assert_called_once_with(
            self.host, False, on_add_reconnection=None,
            down_event_generation=self.host._down_event_generation)

    def test_reentrant_removal_stops_remaining_down_callbacks(self):
        del self.cluster.on_down_potentially_blocking  # use the real method
        self.cluster.metadata.add_or_return_host(self.host)
        self.cluster.control_connection = Mock()
        session = Mock()
        self.cluster.sessions = (session,)
        listener = Mock()
        self.cluster.register_listener(listener)
        self.cluster._start_reconnector = Mock()
        self.cluster.profile_manager.on_down = Mock(
            side_effect=lambda host: self.cluster.remove_host(host))
        body = Cluster.on_down_potentially_blocking.__wrapped__

        body(self.cluster, self.host, is_host_addition=False,
             down_event_generation=self.host._down_event_generation)

        assert self.host._is_removed
        self.cluster.control_connection.on_down.assert_not_called()
        session.on_down.assert_not_called()
        listener.on_down.assert_not_called()
        self.cluster._start_reconnector.assert_not_called()

    def test_reentrant_policy_removal_stops_later_policy_callbacks(self):
        del self.cluster.on_down_potentially_blocking  # use the real method
        self.cluster.metadata.add_or_return_host(self.host)
        removing_policy = Mock()
        following_policy = Mock()
        removing_policy.on_down.side_effect = \
            lambda host: self.cluster.remove_host(host)
        self.cluster.profile_manager.profiles = {
            'removing': ExecutionProfile(removing_policy),
            'following': ExecutionProfile(following_policy),
        }
        self.cluster.control_connection = Mock()
        self.cluster._start_reconnector = Mock()
        body = Cluster.on_down_potentially_blocking.__wrapped__

        body(self.cluster, self.host, is_host_addition=False,
             down_event_generation=self.host._down_event_generation)

        assert self.host._is_removed
        removing_policy.on_down.assert_called_once_with(self.host)
        following_policy.on_down.assert_not_called()
        self.cluster.control_connection.on_down.assert_not_called()
        self.cluster._start_reconnector.assert_not_called()

    def test_remove_orders_notifications_after_inflight_down_callback(self):
        del self.cluster.on_down_potentially_blocking  # use the real method
        self.cluster.metadata.add_or_return_host(self.host)
        self.cluster.profile_manager.on_down = Mock()
        self.cluster._start_reconnector = Mock()
        callback_started = Event()
        release_callback = Event()
        removal_finished = Event()
        callback_order = []

        def on_control_down(_host):
            callback_started.set()
            assert release_callback.wait(5)
            callback_order.append('down')

        self.cluster.control_connection = Mock()
        self.cluster.control_connection.on_down.side_effect = on_control_down
        listener = Mock()
        listener.on_remove.side_effect = \
            lambda _host: callback_order.append('remove')
        self.cluster.register_listener(listener)
        self.host.set_down()
        self.host._currently_handling_node_down = True

        body = Cluster.on_down_potentially_blocking.__wrapped__
        down_thread = Thread(
            target=body,
            args=(self.cluster, self.host, False,
                  self.host._down_event_generation))

        def remove_host():
            try:
                self.cluster.remove_host(self.host)
            finally:
                removal_finished.set()

        remove_thread = Thread(target=remove_host)
        down_thread.start()
        assert callback_started.wait(5)
        remove_thread.start()
        assert removal_finished.wait(5)
        assert self.host._is_removed
        assert callback_order == []
        release_callback.set()
        down_thread.join(5)
        remove_thread.join(5)

        assert not down_thread.is_alive()
        assert not remove_thread.is_alive()
        assert callback_order.index('down') < callback_order.index('remove')
        assert self.host._is_removed

    def test_signal_connection_failure_rejected_by_conviction_policy(self):
        error = ConnectionException("connection failed")
        self.host.signal_connection_failure = Mock(return_value=False)
        self.cluster.on_down = Mock(return_value=True)

        assert not self.cluster.signal_connection_failure(
            self.host, error, is_host_addition=False)

        self.host.signal_connection_failure.assert_called_once_with(error)
        self.cluster.on_down.assert_not_called()

    def test_signal_connection_failure_returns_down_handling_result(self):
        error = ConnectionException("connection failed")
        self.host.signal_connection_failure = Mock(return_value=True)
        self.cluster.on_down = Mock(return_value=False)

        assert not self.cluster.signal_connection_failure(
            self.host, error, is_host_addition=True,
            expect_host_to_be_down=True)

        self.cluster.on_down.assert_called_once_with(
            self.host, True, True)

    def test_on_down_dispatches_normal_up_to_down_transition(self):
        assert self.cluster.on_down(self.host, is_host_addition=False)

        assert self.host.is_up is False
        self.cluster.on_down_potentially_blocking.assert_called_once_with(
            self.host, False, self.host._down_event_generation)

    def test_on_down_discounted_when_any_session_has_an_open_pool(self):
        missing_pool = Mock()
        missing_pool.get_pool_state.return_value = {}
        closed_pool = Mock()
        closed_pool.get_pool_state.return_value = {
            self.host: {'open_count': 0}}
        open_pool = Mock()
        open_pool.get_pool_state.return_value = {
            self.host: {'open_count': 1}}
        self.cluster.sessions = [missing_pool, closed_pool, open_pool]

        assert not self.cluster.on_down(self.host, is_host_addition=False)

        assert self.host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()

    def test_on_down_not_discounted_when_all_pools_are_missing_or_closed(self):
        missing_pool = Mock()
        missing_pool.get_pool_state.return_value = {}
        closed_pool = Mock()
        closed_pool.get_pool_state.return_value = {
            self.host: {'open_count': 0}}
        self.cluster.sessions = [missing_pool, closed_pool]

        assert self.cluster.on_down(self.host, is_host_addition=False)

        self.cluster.on_down_potentially_blocking.assert_called_once_with(
            self.host, False, self.host._down_event_generation)

    def test_on_down_open_pool_discount_can_be_disabled(self):
        open_pool = Mock()
        open_pool.get_pool_state.return_value = {
            self.host: {'open_count': 1}}
        self.cluster.sessions = [open_pool]
        self.cluster._discount_down_events = False

        assert self.cluster.on_down(self.host, is_host_addition=False)

        self.cluster.on_down_potentially_blocking.assert_called_once_with(
            self.host, False, self.host._down_event_generation)

    def test_on_down_does_not_discount_ignored_host(self):
        open_pool = Mock()
        open_pool.get_pool_state.return_value = {
            self.host: {'open_count': 1}}
        self.cluster.sessions = [open_pool]
        self.cluster.profile_manager.distance.return_value = \
            HostDistance.IGNORED

        assert self.cluster.on_down(self.host, is_host_addition=False)

        self.cluster.on_down_potentially_blocking.assert_called_once_with(
            self.host, False, self.host._down_event_generation)

    def test_on_down_skipped_during_shutdown(self):
        self.cluster.is_shutdown = True

        try:
            assert not self.cluster.on_down(
                self.host, is_host_addition=False)
        finally:
            # Keep the real shutdown cleanup effective for this test cluster.
            self.cluster.is_shutdown = False

        assert self.host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()

    def test_on_down_skipped_when_pool_creation_is_disabled(self):
        self.cluster.allow_control_connection_query_fallback = \
            ControlConnectionQueryFallback.SkipPoolCreation

        assert not self.cluster.on_down(self.host, is_host_addition=False)

        assert self.host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()

    def test_on_down_restarts_already_down_or_uninitialized_host(self):
        for initial_state in (False, None):
            with self.subTest(initial_state=initial_state):
                self.host.is_up = initial_state
                self.host._currently_handling_node_down = False
                self.cluster.on_down_potentially_blocking.reset_mock()
                self.cluster._restart_reconnector.reset_mock()

                assert not self.cluster.on_down(
                    self.host, is_host_addition=False)

                assert self.host.is_up is False
                self.cluster.on_down_potentially_blocking.assert_not_called()
                self.cluster._restart_reconnector.assert_called_once_with(
                    self.host, False, self.host._down_event_generation)

    def test_on_down_expected_down_host_dispatches_recovery(self):
        for initial_state in (False, None):
            with self.subTest(initial_state=initial_state):
                self.host.is_up = initial_state
                self.host._currently_handling_node_down = False
                self.cluster.on_down_potentially_blocking.reset_mock()

                assert self.cluster.on_down(
                    self.host, is_host_addition=True,
                    expect_host_to_be_down=True)

                self.cluster.on_down_potentially_blocking \
                    .assert_called_once_with(
                        self.host, True, self.host._down_event_generation)

    def test_on_down_dispatches_transition_with_existing_reconnector(self):
        self.host.get_and_set_reconnection_handler(Mock())

        assert self.cluster.on_down(self.host, is_host_addition=False)

        assert self.host.is_up is False
        self.cluster.on_down_potentially_blocking.assert_called_once_with(
            self.host, False, self.host._down_event_generation)

    def test_on_down_reports_undispatched_when_the_executor_rejects_it(self):
        # Restore the real method so the executor submission is exercised.
        del self.cluster.on_down_potentially_blocking
        real_executor = self.cluster.executor
        self.addCleanup(setattr, self.cluster, 'executor', real_executor)
        self.cluster.executor = Mock()
        self.cluster.executor.submit.side_effect = RuntimeError(
            "cannot schedule new futures")

        assert not self.cluster.on_down(self.host, is_host_addition=False)

        assert self.host.is_up is False
        self.cluster.executor.submit.assert_called_once()

    def test_on_down_reports_dispatched_when_the_executor_accepts_it(self):
        del self.cluster.on_down_potentially_blocking
        real_executor = self.cluster.executor
        self.addCleanup(setattr, self.cluster, 'executor', real_executor)
        self.cluster.executor = Mock()

        assert self.cluster.on_down(self.host, is_host_addition=False)

        self.cluster.executor.submit.assert_called_once()


class ProtocolVersionTests(unittest.TestCase):

    def test_protocol_downgrade_test(self):
        lower = ProtocolVersion.get_lower_supported(ProtocolVersion.V5)
        assert ProtocolVersion.V4 == lower
        lower = ProtocolVersion.get_lower_supported(ProtocolVersion.V4)
        assert ProtocolVersion.V3 == lower
        lower = ProtocolVersion.get_lower_supported(ProtocolVersion.V3)
        assert 0 == lower

        assert not ProtocolVersion.uses_error_code_map(ProtocolVersion.V4)
        assert not ProtocolVersion.uses_int_query_flags(ProtocolVersion.V4)


@pytest.mark.parametrize('event', ['up', 'add'])
@pytest.mark.parametrize('pools_allowed', [False, True])
@pytest.mark.parametrize('removed', [False, True])
def test_profile_manager_positive_callbacks(event, pools_allowed, removed):
    manager = ProfileManager(pools_allowed=pools_allowed)
    host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
    host._is_removed = removed
    observed = Mock()
    for name in ('first', 'second', 'third'):
        policy = Mock()
        observed.attach_mock(policy, name)
        manager.profiles[name] = ExecutionProfile(load_balancing_policy=policy)

    getattr(manager, 'on_' + event)(host)

    expected = []
    if not removed and (pools_allowed or event == 'add'):
        expected = [getattr(getattr(call, name), 'on_' + event)(host)
                    for name in ('first', 'second', 'third')]
    assert observed.mock_calls == expected


def test_profile_manager_down_isolates_policy_errors():
    manager = ProfileManager()
    failed = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
    failed.set_location_info('remote', 'rack1')
    healthy = Host('127.0.0.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
    healthy.set_location_info('remote', 'rack1')

    failing = Mock()
    failing.on_down.side_effect = RuntimeError('policy failed')
    later = DCAwareRoundRobinPolicy(local_dc='local', used_hosts_per_remote_dc=1)
    later._dc_live_hosts = {'remote': (failed, healthy)}
    manager.profiles['first'] = ExecutionProfile(load_balancing_policy=failing)
    manager.profiles['later'] = ExecutionProfile(load_balancing_policy=later)

    assert list(later.make_query_plan()) == [failed]
    with patch('cassandra.cluster.log') as log:
        manager.on_down(failed)

    failing.on_down.assert_called_once_with(failed)
    assert log.exception.call_count == 1
    assert list(later.make_query_plan()) == [healthy]


def test_profile_manager_down_stops_when_removed_during_callback():
    manager = ProfileManager()
    host = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
    first, second = Mock(), Mock()

    def remove_then_fail(_):
        host._is_removed = True
        raise RuntimeError('policy failed')

    first.on_down.side_effect = remove_then_fail
    manager.profiles['first'] = ExecutionProfile(load_balancing_policy=first)
    manager.profiles['second'] = ExecutionProfile(load_balancing_policy=second)

    manager.on_down(host)

    second.on_down.assert_not_called()


def test_profile_manager_remove_isolates_policy_errors():
    manager = ProfileManager()
    removed = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
    removed.set_location_info('local', 'rack1')
    healthy = Host('127.0.0.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
    healthy.set_location_info('local', 'rack1')

    failing = Mock()
    failing.on_remove.side_effect = RuntimeError('policy failed')
    later = DCAwareRoundRobinPolicy(local_dc='local')
    later._dc_live_hosts = {'local': (removed, healthy)}
    manager.profiles['first'] = ExecutionProfile(load_balancing_policy=failing)
    manager.profiles['later'] = ExecutionProfile(load_balancing_policy=later)

    with patch('cassandra.cluster.log') as log:
        manager.on_remove(removed)

    failing.on_remove.assert_called_once_with(removed)
    assert log.exception.call_count == 1
    assert list(later.make_query_plan()) == [healthy]


class ExecutionProfileTest(unittest.TestCase):
    def setUp(self):
        if connection_class is None:
            raise unittest.SkipTest('libev does not appear to be installed correctly')
        connection_class.initialize_reactor()

    def _verify_response_future_profile(self, rf, prof):
        assert rf._load_balancer == prof.load_balancing_policy
        assert rf._retry_policy == prof.retry_policy
        assert rf.message.consistency_level == prof.consistency_level
        assert rf.message.serial_consistency_level == prof.serial_consistency_level
        assert rf.timeout == prof.request_timeout
        assert rf.row_factory == prof.row_factory

    @mock_session_pools
    def test_default_exec_parameters(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        assert cluster._config_mode == _ConfigMode.UNCOMMITTED
        assert cluster.load_balancing_policy.__class__ == default_lbp_factory().__class__
        assert cluster.profile_manager.default.load_balancing_policy.__class__ == default_lbp_factory().__class__
        assert cluster.default_retry_policy.__class__ == RetryPolicy
        assert cluster.profile_manager.default.retry_policy.__class__ == RetryPolicy
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        assert session.default_timeout == 10.0
        assert cluster.profile_manager.default.request_timeout == 10.0
        assert session.default_consistency_level == ConsistencyLevel.LOCAL_QUORUM
        assert cluster.profile_manager.default.consistency_level == ConsistencyLevel.LOCAL_QUORUM
        assert session.default_serial_consistency_level == ConsistencyLevel.LOCAL_SERIAL
        assert cluster.profile_manager.default.serial_consistency_level == ConsistencyLevel.LOCAL_SERIAL
        assert session.row_factory == named_tuple_factory
        assert cluster.profile_manager.default.row_factory == named_tuple_factory

    @mock_session_pools
    def test_default_legacy(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy(), default_retry_policy=DowngradingConsistencyRetryPolicy())
        self.addCleanup(cluster.shutdown)
        assert cluster._config_mode == _ConfigMode.LEGACY
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        session.default_timeout = 3.7
        session.default_consistency_level = ConsistencyLevel.ALL
        session.default_serial_consistency_level = ConsistencyLevel.SERIAL
        rf = session.execute_async("query")
        expected_profile = ExecutionProfile(cluster.load_balancing_policy, cluster.default_retry_policy,
                                            session.default_consistency_level, session.default_serial_consistency_level,
                                            session.default_timeout, session.row_factory)
        self._verify_response_future_profile(rf, expected_profile)

    @mock_session_pools
    def test_default_profile(self):
        non_default_profile = ExecutionProfile(RoundRobinPolicy(), *[object() for _ in range(2)])
        cluster = Cluster(execution_profiles={'non-default': non_default_profile})
        self.addCleanup(cluster.shutdown)
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])

        assert cluster._config_mode == _ConfigMode.PROFILES

        default_profile = cluster.profile_manager.profiles[EXEC_PROFILE_DEFAULT]
        rf = session.execute_async("query")
        self._verify_response_future_profile(rf, default_profile)

        rf = session.execute_async("query", execution_profile='non-default')
        self._verify_response_future_profile(rf, non_default_profile)

        for name, ep in cluster.profile_manager.profiles.items():
            assert ep == session.get_execution_profile(name)

        # invalid ep
        with pytest.raises(ValueError):
            session.get_execution_profile('non-existent')

    def test_serial_consistency_level_validation(self):
        # should pass
        ep = ExecutionProfile(RoundRobinPolicy(), serial_consistency_level=ConsistencyLevel.SERIAL)
        ep = ExecutionProfile(RoundRobinPolicy(), serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL)

        # should not pass
        with pytest.raises(ValueError):
            ep = ExecutionProfile(RoundRobinPolicy(), serial_consistency_level=ConsistencyLevel.ANY)
        with pytest.raises(ValueError):
            ep = ExecutionProfile(RoundRobinPolicy(), serial_consistency_level=42)

    @mock_session_pools
    def test_statement_params_override_legacy(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy(), default_retry_policy=DowngradingConsistencyRetryPolicy())
        self.addCleanup(cluster.shutdown)
        assert cluster._config_mode == _ConfigMode.LEGACY
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])

        ss = SimpleStatement("query", retry_policy=DowngradingConsistencyRetryPolicy(),
                             consistency_level=ConsistencyLevel.ALL, serial_consistency_level=ConsistencyLevel.SERIAL)
        my_timeout = 1.1234

        assert ss.retry_policy.__class__ != cluster.default_retry_policy
        assert ss.consistency_level != session.default_consistency_level
        assert ss._serial_consistency_level != session.default_serial_consistency_level
        assert my_timeout != session.default_timeout

        rf = session.execute_async(ss, timeout=my_timeout)
        expected_profile = ExecutionProfile(load_balancing_policy=cluster.load_balancing_policy, retry_policy=ss.retry_policy,
                                            request_timeout=my_timeout, consistency_level=ss.consistency_level,
                                            serial_consistency_level=ss._serial_consistency_level)
        self._verify_response_future_profile(rf, expected_profile)

    @mock_session_pools
    def test_statement_params_override_profile(self):
        non_default_profile = ExecutionProfile(RoundRobinPolicy(), *[object() for _ in range(2)])
        cluster = Cluster(execution_profiles={'non-default': non_default_profile})
        self.addCleanup(cluster.shutdown)
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])

        assert cluster._config_mode == _ConfigMode.PROFILES

        rf = session.execute_async("query", execution_profile='non-default')

        ss = SimpleStatement("query", retry_policy=DowngradingConsistencyRetryPolicy(),
                             consistency_level=ConsistencyLevel.ALL, serial_consistency_level=ConsistencyLevel.SERIAL)
        my_timeout = 1.1234

        assert ss.retry_policy.__class__ != rf._load_balancer.__class__
        assert ss.consistency_level != rf.message.consistency_level
        assert ss._serial_consistency_level != rf.message.serial_consistency_level
        assert my_timeout != rf.timeout

        rf = session.execute_async(ss, timeout=my_timeout, execution_profile='non-default')
        expected_profile = ExecutionProfile(non_default_profile.load_balancing_policy, ss.retry_policy,
                                            ss.consistency_level, ss._serial_consistency_level, my_timeout, non_default_profile.row_factory)
        self._verify_response_future_profile(rf, expected_profile)

    @mock_session_pools
    def test_no_profile_with_legacy(self):
        # don't construct with both
        with pytest.raises(ValueError):
            Cluster(load_balancing_policy=RoundRobinPolicy(), execution_profiles={'a': ExecutionProfile()})
        with pytest.raises(ValueError):
            Cluster(default_retry_policy=DowngradingConsistencyRetryPolicy(), execution_profiles={'a': ExecutionProfile()})
        with pytest.raises(ValueError):
            Cluster(load_balancing_policy=RoundRobinPolicy(),
                          default_retry_policy=DowngradingConsistencyRetryPolicy(), execution_profiles={'a': ExecutionProfile()})

        # can't add after
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        with pytest.raises(ValueError):
            cluster.add_execution_profile('name', ExecutionProfile())

        # session settings lock out profiles
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        for attr, value in (('default_timeout', 1),
                            ('default_consistency_level', ConsistencyLevel.ANY),
                            ('default_serial_consistency_level', ConsistencyLevel.SERIAL),
                            ('row_factory', tuple_factory)):
            cluster._config_mode = _ConfigMode.UNCOMMITTED
            setattr(session, attr, value)
            with pytest.raises(ValueError):
                cluster.add_execution_profile('name' + attr, ExecutionProfile())

        # don't accept profile
        with pytest.raises(ValueError):
            session.execute_async("query", execution_profile='some name here')

    @mock_session_pools
    def test_no_legacy_with_profile(self):
        cluster_init = Cluster(execution_profiles={'name': ExecutionProfile()})
        cluster_add = Cluster()
        self.addCleanup(cluster_init.shutdown)
        self.addCleanup(cluster_add.shutdown)
        cluster_add.add_execution_profile('name', ExecutionProfile())
        # for clusters with profiles added either way...
        for cluster in (cluster_init, cluster_init):
            # don't allow legacy parameters set
            for attr, value in (('default_retry_policy', RetryPolicy()),
                                ('load_balancing_policy', default_lbp_factory())):
                with pytest.raises(ValueError):
                    setattr(cluster, attr, value)
            session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
            for attr, value in (('default_timeout', 1),
                                ('default_consistency_level', ConsistencyLevel.ANY),
                                ('default_serial_consistency_level', ConsistencyLevel.SERIAL),
                                ('row_factory', tuple_factory)):
                with pytest.raises(ValueError):
                    setattr(session, attr, value)

    @mock_session_pools
    def test_profile_name_value(self):

        internalized_profile = ExecutionProfile(RoundRobinPolicy(), *[object() for _ in range(2)])
        cluster = Cluster(execution_profiles={'by-name': internalized_profile})
        self.addCleanup(cluster.shutdown)
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        assert cluster._config_mode == _ConfigMode.PROFILES

        rf = session.execute_async("query", execution_profile='by-name')
        self._verify_response_future_profile(rf, internalized_profile)

        by_value = ExecutionProfile(RoundRobinPolicy(), *[object() for _ in range(2)])
        rf = session.execute_async("query", execution_profile=by_value)
        self._verify_response_future_profile(rf, by_value)

    @mock_session_pools
    def test_exec_profile_clone(self):

        cluster = Cluster(execution_profiles={EXEC_PROFILE_DEFAULT: ExecutionProfile(), 'one': ExecutionProfile()})
        self.addCleanup(cluster.shutdown)
        session = Session(cluster, hosts=[Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])

        profile_attrs = {'request_timeout': 1,
                         'consistency_level': ConsistencyLevel.ANY,
                         'serial_consistency_level': ConsistencyLevel.SERIAL,
                         'row_factory': tuple_factory,
                         'retry_policy': RetryPolicy(),
                         'load_balancing_policy': default_lbp_factory()}
        reference_attributes = ('retry_policy', 'load_balancing_policy')

        # default and one named
        for profile in (EXEC_PROFILE_DEFAULT, 'one'):
            active = session.get_execution_profile(profile)
            clone = session.execution_profile_clone_update(profile)
            assert clone is not active

            all_updated = session.execution_profile_clone_update(clone, **profile_attrs)
            assert all_updated is not clone
            for attr, value in profile_attrs.items():
                assert getattr(clone, attr) == getattr(active, attr)
                if attr in reference_attributes:
                    assert getattr(clone, attr) is getattr(active, attr)
                assert getattr(all_updated, attr) != getattr(active, attr)

        # cannot clone nonexistent profile
        with pytest.raises(ValueError):
            session.execution_profile_clone_update('DOES NOT EXIST', **profile_attrs)

    def test_no_profiles_same_name(self):
        # can override default in init
        cluster = Cluster(execution_profiles={EXEC_PROFILE_DEFAULT: ExecutionProfile(), 'one': ExecutionProfile()})
        self.addCleanup(cluster.shutdown)

        # cannot update default
        with pytest.raises(ValueError):
            cluster.add_execution_profile(EXEC_PROFILE_DEFAULT, ExecutionProfile())

        # cannot update named init
        with pytest.raises(ValueError):
            cluster.add_execution_profile('one', ExecutionProfile())

        # can add new name
        cluster.add_execution_profile('two', ExecutionProfile())

        # cannot add a profile added dynamically
        with pytest.raises(ValueError):
            cluster.add_execution_profile('two', ExecutionProfile())

    def test_warning_on_no_lbp_with_contact_points_legacy_mode(self):
        """
        Test that users are warned when they instantiate a Cluster object in
        legacy mode with contact points but no load-balancing policy.

        @since 3.12.0
        @jira_ticket PYTHON-812
        @expected_result logs

        @test_category configuration
        """
        self._check_warning_on_no_lbp_with_contact_points(
            cluster_kwargs={'contact_points': ['127.0.0.1']}
        )

    def test_warning_on_no_lbp_with_contact_points_profile_mode(self):
        """
        Test that users are warned when they instantiate a Cluster object in
        execution profile mode with contact points but no load-balancing
        policy.

        @since 3.12.0
        @jira_ticket PYTHON-812
        @expected_result logs

        @test_category configuration
        """
        self._check_warning_on_no_lbp_with_contact_points(cluster_kwargs={
            'contact_points': ['127.0.0.1'],
            'execution_profiles': {EXEC_PROFILE_DEFAULT: ExecutionProfile()}
        })

    @mock_session_pools
    def _check_warning_on_no_lbp_with_contact_points(self, cluster_kwargs):
        with patch('cassandra.cluster.log') as patched_logger:
            cluster = Cluster(**cluster_kwargs)
        self.addCleanup(cluster.shutdown)
        patched_logger.warning.assert_called_once()
        warning_message = patched_logger.warning.call_args[0][0]
        assert 'please specify a load-balancing policy' in warning_message
        assert "contact_points = ['127.0.0.1']" in warning_message

    def test_no_warning_on_contact_points_with_lbp_legacy_mode(self):
        """
        Test that users aren't warned when they instantiate a Cluster object
        with contact points and a load-balancing policy in legacy mode.

        @since 3.12.0
        @jira_ticket PYTHON-812
        @expected_result no logs

        @test_category configuration
        """
        self._check_no_warning_on_contact_points_with_lbp({
            'contact_points': ['127.0.0.1'],
            'load_balancing_policy': object()
        })

    def test_no_warning_on_contact_points_with_lbp_profiles_mode(self):
        """
        Test that users aren't warned when they instantiate a Cluster object
        with contact points and a load-balancing policy in execution profile
        mode.

        @since 3.12.0
        @jira_ticket PYTHON-812
        @expected_result no logs

        @test_category configuration
        """
        ep_with_lbp = ExecutionProfile(load_balancing_policy=object())
        self._check_no_warning_on_contact_points_with_lbp(cluster_kwargs={
            'contact_points': ['127.0.0.1'],
            'execution_profiles': {
                EXEC_PROFILE_DEFAULT: ep_with_lbp
            }
        })

    @mock_session_pools
    def _check_no_warning_on_contact_points_with_lbp(self, cluster_kwargs):
        """
        Test that users aren't warned when they instantiate a Cluster object
        with contact points and a load-balancing policy.

        @since 3.12.0
        @jira_ticket PYTHON-812
        @expected_result no logs

        @test_category configuration
        """
        with patch('cassandra.cluster.log') as patched_logger:
            cluster = Cluster(**cluster_kwargs)
        self.addCleanup(cluster.shutdown)
        patched_logger.warning.assert_not_called()

    @mock_session_pools
    def test_warning_adding_no_lbp_ep_to_cluster_with_contact_points(self):
        ep_with_lbp = ExecutionProfile(load_balancing_policy=object())
        cluster = Cluster(
            contact_points=['127.0.0.1'],
            execution_profiles={EXEC_PROFILE_DEFAULT: ep_with_lbp})
        self.addCleanup(cluster.shutdown)
        with patch('cassandra.cluster.log') as patched_logger:
            cluster.add_execution_profile(
                name='no_lbp',
                profile=ExecutionProfile()
            )

        patched_logger.warning.assert_called_once()
        warning_message = patched_logger.warning.call_args[0][0]
        assert 'no_lbp' in warning_message
        assert 'trying to add' in warning_message
        assert 'please specify a load-balancing policy' in warning_message

    @mock_session_pools
    def test_no_warning_adding_lbp_ep_to_cluster_with_contact_points(self):
        ep_with_lbp = ExecutionProfile(load_balancing_policy=object())
        cluster = Cluster(
            contact_points=['127.0.0.1'],
            execution_profiles={EXEC_PROFILE_DEFAULT: ep_with_lbp})
        self.addCleanup(cluster.shutdown)
        with patch('cassandra.cluster.log') as patched_logger:
            cluster.add_execution_profile(
                name='with_lbp',
                profile=ExecutionProfile(load_balancing_policy=Mock(name='lbp'))
            )

        patched_logger.warning.assert_not_called()


class _ResumableConnection(Connection):
    supports_tls_session_resumption = True


class _NonResumableConnection(Connection):
    supports_tls_session_resumption = False


class ClusterSSLSessionCacheTest(unittest.TestCase):

    def make_cluster(self, connection_class=_ResumableConnection, **kwargs):
        cluster = Cluster(connection_class=connection_class, **kwargs)
        # Every Cluster starts a _Scheduler thread in __init__, so one that is
        # constructed and dropped leaks it for the rest of the session.
        self.addCleanup(cluster.shutdown)
        return cluster

    def test_cache_is_created_for_an_ssl_context(self):
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))

        assert isinstance(cluster.ssl_session_cache, SSLSessionCache)
        # Made once and kept: a second one would take the sessions of whatever
        # was opened against the first.
        assert cluster.ssl_session_cache is cluster.ssl_session_cache

    def test_no_cache_without_tls(self):
        assert self.make_cluster().ssl_session_cache is None

    def test_no_cache_for_ssl_options_only(self):
        # Each connection builds its own SSLContext from ssl_options, and a
        # session cannot be replayed onto a different context.
        with patch('cassandra.cluster.warn'):
            cluster = self.make_cluster(ssl_options={'ca_certs': '/dev/null'})

        assert cluster.ssl_session_cache is None

    def test_no_cache_for_a_reactor_that_cannot_resume(self):
        cluster = self.make_cluster(connection_class=_NonResumableConnection,
                                    ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))

        assert cluster.ssl_session_cache is None

    def test_no_cache_for_a_connection_class_that_reports_nothing(self):
        # connection_class is not required to derive from Connection (see
        # test_set_connection_class), so a class without the capability
        # attribute must be treated as unable to resume, not blow up.
        cluster = self.make_cluster(connection_class='not a connection class',
                                    ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))

        assert cluster.ssl_session_cache is None

    def test_a_supplied_cache_is_used(self):
        cache = SSLSessionCache(max_size=7)
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
                                    ssl_session_cache=cache)

        assert cluster.ssl_session_cache is cache

    def test_warns_when_a_supplied_cache_cannot_be_used(self):
        # Asking for resumption and silently getting none is worse than not
        # having it: the attribute reads as None and nothing is ever cached.
        with patch('cassandra.cluster.warn'):
            cluster = self.make_cluster(ssl_options={'ca_certs': '/dev/null'},
                                        ssl_session_cache=SSLSessionCache())

        with patch('cassandra.cluster.log') as logger:
            cluster._report_tls_session_resumption()

        logger.warning.assert_called_once()
        assert 'ssl_session_cache' in logger.warning.call_args[0][0]
        assert 'ssl_context' in logger.warning.call_args[0][1]

    def test_warns_when_the_reactor_cannot_resume(self):
        cluster = self.make_cluster(
            connection_class=_NonResumableConnection,
            ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
            ssl_session_cache=SSLSessionCache())

        with patch('cassandra.cluster.log') as logger:
            cluster._report_tls_session_resumption()

        logger.warning.assert_called_once()
        assert '_NonResumableConnection' in logger.warning.call_args[0][1]

    def test_warns_about_a_cache_assigned_to_a_cluster_that_cannot_use_it(self):
        # Assigning is as much asking for one as passing it in, and nothing
        # about the answer depends on which was done when.
        cluster = self.make_cluster(connection_class=_NonResumableConnection,
                                    ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        cluster.ssl_session_cache = SSLSessionCache()

        with patch('cassandra.cluster.log') as logger:
            cluster._report_tls_session_resumption()

        logger.warning.assert_called_once()
        assert '_NonResumableConnection' in logger.warning.call_args[0][1]
        assert cluster.ssl_session_cache is None

    def test_does_not_warn_about_a_cache_the_caller_never_asked_for(self):
        # The cache here was made for this cluster, so turning TLS off is not
        # something to complain about: nobody asked for resumption.
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        assert cluster.ssl_session_cache is not None

        cluster.ssl_context = None
        with patch('cassandra.cluster.log') as logger:
            cluster._report_tls_session_resumption()

        logger.warning.assert_not_called()
        assert cluster.ssl_session_cache is None

    def test_an_unusable_cache_is_not_kept_or_passed_on(self):
        # Warning and then handing the cache to every connection anyway is the
        # worst of both: a connection class that does not take the keyword
        # cannot even be constructed.
        with patch('cassandra.cluster.log'):
            cluster = self.make_cluster(
                connection_class=_NonResumableConnection,
                ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
                ssl_session_cache=SSLSessionCache())

        assert cluster.ssl_session_cache is None
        kwargs = cluster._make_connection_kwargs(DefaultEndPoint('127.0.0.1'), {})
        assert 'ssl_session_cache' not in kwargs

    def test_does_not_warn_where_resumption_works_or_was_declined(self):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        clusters = [
            self.make_cluster(ssl_context=context,
                              ssl_session_cache=SSLSessionCache()),
            self.make_cluster(ssl_context=context, ssl_session_cache=None),
            self.make_cluster(),
        ]

        with patch('cassandra.cluster.log') as logger:
            for cluster in clusters:
                cluster._report_tls_session_resumption()

        logger.warning.assert_not_called()

    def test_notes_at_debug_where_nobody_asked_for_a_cache(self):
        # Resumption is on by default wherever it works, so a cluster that
        # configured TLS and will not get it has something worth finding.
        # Nobody asked for it, though, so it is a note rather than a warning.
        cluster = self.make_cluster(connection_class=_NonResumableConnection,
                                    ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))

        with patch('cassandra.cluster.log') as logger:
            cluster._report_tls_session_resumption()

        logger.warning.assert_not_called()
        said = [call[0][0] for call in logger.debug.call_args_list]
        assert any('_NonResumableConnection' in call[0][1]
                   for call in logger.debug.call_args_list), said

    def test_says_nothing_to_a_cluster_with_no_tls(self):
        # Nothing there to resume, so nothing to report at any level.
        cluster = self.make_cluster(connection_class=_NonResumableConnection)

        with patch('cassandra.cluster.log') as logger:
            cluster._report_tls_session_resumption()

        logger.warning.assert_not_called()
        logger.debug.assert_not_called()

    def test_connect_says_why_a_cache_it_cannot_use_will_stay_empty(self):
        # connect() is the only caller, so without this nothing holds the
        # wiring: the method could be left in place and never reached.
        cluster = self.make_cluster(
            connection_class=_NonResumableConnection,
            ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
            ssl_session_cache=SSLSessionCache())
        cluster.idle_heartbeat_interval = 0

        with patch('cassandra.cluster.log') as logger:
            with patch.object(cluster.control_connection, 'connect'), \
                    patch.object(cluster, '_populate_hosts'), \
                    patch.object(cluster.profile_manager, 'check_supported'), \
                    patch.object(cluster, '_new_session'), \
                    patch.object(cluster, '_set_default_dbaas_consistency'):
                cluster.connect()

        said = [call[0][0] for call in logger.warning.call_args_list]
        assert any('ssl_session_cache' in message for message in said), said

    def test_resumption_can_be_turned_off(self):
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
                                    ssl_session_cache=None)

        assert cluster.ssl_session_cache is None

    def test_assigning_none_turns_resumption_off(self):
        # The documented opt-out, taken after construction rather than at it:
        # nothing may put a cache back afterwards, or the attribute would not
        # mean what it says.
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        assert cluster.ssl_session_cache is not None

        cluster.ssl_session_cache = None

        assert cluster.ssl_session_cache is None
        kwargs = cluster._make_connection_kwargs(DefaultEndPoint('127.0.0.1'), {})
        assert 'ssl_session_cache' not in kwargs

    def test_assigning_none_turns_off_a_cache_given_to_the_constructor(self):
        # The same, over the top of a cache the caller passed in: the last
        # thing they said about it is the one that counts.
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
                                    ssl_session_cache=SSLSessionCache())
        assert cluster.ssl_session_cache is not None

        cluster.ssl_session_cache = None

        assert cluster.ssl_session_cache is None

    def test_shutdown_leaves_a_supplied_cache_alone(self):
        # The cache belongs to whoever passed it in, and the point of passing
        # one in is that its sessions outlive a cluster: a cluster replacing
        # this one resumes rather than handshaking in full.  A cache created
        # for a cluster needs no shutdown hook either -- it is reachable only
        # through the cluster, so it goes when the cluster does.
        cache = SSLSessionCache()
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        cluster = self.make_cluster(ssl_context=context, ssl_session_cache=cache)
        session = object()
        cache.set((context, ('10.0.0.1', 9042), None), session)

        cluster.shutdown()

        assert cache.get((context, ('10.0.0.1', 9042), None)) is session

    def test_threads_reading_it_at_once_all_get_the_same_cache(self):
        # A cluster given TLS after connect() first reaches the creating branch
        # from whichever pools are opening connections, several at a time.  Two
        # of them each making one would leave the connections of the loser
        # filling a cache nothing else can reach.
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        started = threading.Barrier(8)
        seen = []

        # Widen the window the check-then-act leaves: without the lock the
        # sleep guarantees every thread finds nothing there.
        real = SSLSessionCache

        def slow_cache(*args, **kwargs):
            time.sleep(0.05)
            return real(*args, **kwargs)

        def read():
            started.wait(timeout=10)
            seen.append(cluster.ssl_session_cache)

        with patch('cassandra.cluster.SSLSessionCache', slow_cache):
            threads = [threading.Thread(target=read) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)

        assert len(seen) == 8
        assert all(cache is seen[0] for cache in seen), seen
        assert cluster.ssl_session_cache is seen[0]

    def test_a_cache_created_here_goes_when_the_cluster_does(self):
        # Built without make_cluster, whose addCleanup would hold the cluster.
        cluster = Cluster(connection_class=_ResumableConnection,
                          ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        cache = weakref.ref(cluster.ssl_session_cache)
        cluster.shutdown()

        del cluster
        gc.collect()

        assert cache() is None

    def test_the_answer_follows_a_connection_class_that_can_resume(self):
        # Both inputs are public attributes, so a decision kept from the
        # constructor would leave resumption off on a reactor that supports it.
        cluster = self.make_cluster(connection_class=_NonResumableConnection,
                                    ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        assert cluster.ssl_session_cache is None

        cluster.connection_class = _ResumableConnection

        assert isinstance(cluster.ssl_session_cache, SSLSessionCache)

    def test_the_answer_follows_a_connection_class_that_cannot(self):
        # Otherwise the keyword goes to a class that may not take it.
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        assert cluster.ssl_session_cache is not None

        cluster.connection_class = _NonResumableConnection

        assert cluster.ssl_session_cache is None
        kwargs = cluster._make_connection_kwargs(DefaultEndPoint('127.0.0.1'), {})
        assert 'ssl_session_cache' not in kwargs

    def test_the_answer_follows_a_context_set_after_construction(self):
        cluster = self.make_cluster()
        assert cluster.ssl_session_cache is None

        cluster.ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

        assert isinstance(cluster.ssl_session_cache, SSLSessionCache)

    def test_a_declined_cache_stays_declined(self):
        # Every read settles the question again, so the answer has to keep
        # being no: nothing may put a cache here behind the caller's back on
        # some later look.
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
                                    ssl_session_cache=None)

        assert [cluster.ssl_session_cache for _ in range(3)] == [None] * 3

    def test_a_supplied_cache_is_returned_every_time(self):
        # Connections are given whatever this answers, one read per connection,
        # so an answer that varied would have them filling different caches and
        # resuming from none of them.
        cache = SSLSessionCache()
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
                                    ssl_session_cache=cache)

        assert all(cluster.ssl_session_cache is cache for _ in range(3))

    def test_cache_is_passed_to_connections(self):
        cluster = self.make_cluster(ssl_context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))

        kwargs = cluster._make_connection_kwargs(DefaultEndPoint('127.0.0.1'), {})

        assert kwargs['ssl_session_cache'] is cluster.ssl_session_cache

    def test_no_cache_keyword_when_resumption_is_inactive(self):
        # A connection class that does not accept the keyword should not be
        # handed one for a cluster that will never cache a session.
        cluster = self.make_cluster()

        kwargs = cluster._make_connection_kwargs(DefaultEndPoint('127.0.0.1'), {})

        assert 'ssl_session_cache' not in kwargs

    def test_an_explicitly_passed_cache_still_reaches_the_connection(self):
        cache = SSLSessionCache()
        cluster = self.make_cluster()

        kwargs = cluster._make_connection_kwargs(DefaultEndPoint('127.0.0.1'),
                                                 {'ssl_session_cache': cache})

        assert kwargs['ssl_session_cache'] is cache


@pytest.mark.parametrize("operation", ["up", "add", "retry"])
@pytest.mark.parametrize("supersede", [None, "down", "remove", "shutdown"])
def test_preparation_does_not_block_lifecycle_delivery(operation, supersede):
    cluster = Cluster(executor_threads=4)
    entered, release, completed = Event(), Event(), Event()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster.control_connection.on_remove = Mock()
        cluster.scheduler.schedule = Mock()
        cluster._send_chunks = Mock()
        cluster._prepared_statements = {b"query": Mock(keyspace=None)}
        connection = Mock()

        def connect(endpoint):
            entered.set()
            assert release.wait(5)
            return connection

        cluster.connection_factory = Mock(side_effect=connect)
        cluster._make_connection_factory = Mock(return_value=Mock())
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        other = Host("127.0.0.2", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        cluster.metadata.add_or_return_host(other)
        host.set_down()
        other.set_up()
        pool_future = Future()
        session = Mock()
        session.get_pool_state.return_value = {}
        session.add_or_renew_pool.return_value = pool_future
        cluster.sessions = (session,)
        listener = Mock()
        down_delivered = Event()
        listener.on_down.side_effect = lambda h: down_delivered.set()
        cluster.register_listener(listener)
        preparation_futures = []
        recovery_futures = []
        submit = cluster.executor.submit

        def record_submit(fn, *args, **kwargs):
            future = submit(fn, *args, **kwargs)
            if fn == cluster._prepare_all_queries:
                preparation_futures.append(future)
            elif getattr(fn, "__name__", None) == "_restart_reconnector":
                recovery_futures.append(future)
            return future

        cluster.executor.submit = record_submit

        def start():
            if operation == "up":
                cluster.on_up(host)
            elif operation == "add":
                cluster.on_add(host, refresh_nodes=False)
            else:
                host._endpoint_add_retry_pending = True
                cluster.retry_failed_endpoint_add(host)

        start()
        assert entered.wait(5)
        start()
        # Both forms of duplicate admission must leave the first owner intact.
        cluster.on_up(host)
        cluster.on_add(host, refresh_nodes=False)
        assert len(preparation_futures) == 1
        preparation_futures[0].add_done_callback(lambda f: completed.set())
        session.add_or_renew_pool.assert_not_called()
        assert host.is_up is False

        cluster.on_down(other, False)
        assert down_delivered.wait(5)
        cluster._lifecycle.update_location(other, "new-dc", "new-rack")
        delivered = Event()
        cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        assert other.datacenter == "new-dc"
        cluster.remove_host(other)
        delivered.clear()
        cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        listener.on_remove.assert_called_once_with(other)
        assert not release.is_set()

        if supersede == "down":
            cluster.on_down(host, operation != "up")
            assert host._currently_handling_node_up is False
            assert len(recovery_futures) == 1
            recovery_futures[0].result(timeout=5)
            assert host._reconnection_handler is not None
            assert host._reconnection_handler.is_host_addition == (operation != "up")
        elif supersede == "remove":
            cluster.remove_host(host)
            replacement = Host("127.0.0.1", SimpleConvictionPolicy,
                               host_id=host.host_id)
            cluster.metadata.add_or_return_host(replacement)
        elif supersede == "shutdown":
            cluster._lifecycle.close()

        release.set()
        assert completed.wait(5)
        if supersede != "shutdown":
            delivered.clear()
            cluster._lifecycle.submit(delivered.set)
            assert delivered.wait(5)
        if supersede is not None:
            session.add_or_renew_pool.assert_not_called()
            assert host.is_up is False
            assert not host._currently_handling_node_up
            assert not host._lifecycle_pending
        else:
            session.add_or_renew_pool.assert_called_once()
            assert host.is_up is False
            pool_future.set_result(True)
            assert host.is_up is True
            notification = (listener.on_up if operation == "up"
                            else listener.on_add)
            notification.assert_called_once_with(host)
    finally:
        release.set()
        cluster.shutdown()


@pytest.mark.parametrize("operation", ["up", "add", "retry"])
@pytest.mark.parametrize("failure", ["submit", "prepare", "cancel"])
def test_preparation_failure_releases_ownership_and_keeps_recovery(operation, failure):
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._prepared_statements = {b"query": Mock()}
        cluster._make_connection_factory = Mock(return_value=Mock())
        cluster.scheduler.schedule = Mock()
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        future = Future()
        with patch.object(cluster.executor, "submit") as submit:
            if failure == "submit":
                submit.side_effect = RuntimeError("executor rejected preparation")
            else:
                submit.return_value = future
            if operation == "up":
                cluster.on_up(host)
            elif operation == "add":
                cluster.on_add(host, refresh_nodes=False)
            else:
                host._endpoint_add_retry_pending = True
                cluster.retry_failed_endpoint_add(host)
            if failure == "prepare":
                future.set_exception(RuntimeError("preparation failed"))
            elif failure == "cancel":
                future.cancel()
        assert getattr(host, "_lifecycle_preparation", None) is None
        assert not host._currently_handling_node_up
        assert host._lifecycle_pending == (operation != "up")
        assert host.is_up is False
        if operation == "up":
            assert host._reconnection_handler is not None
        else:
            assert host._endpoint_add_retry_pending
            cluster.scheduler.schedule.assert_called_once_with(
                1, cluster.retry_failed_endpoint_add, host)
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("operation", ["up", "add"])
def test_superseded_preparation_cannot_release_newer_owner(operation):
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_up = Mock()
        cluster._prepared_statements = {b"query": Mock()}
        cluster._restart_reconnector = Mock()
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        old, new = Future(), Future()
        with patch.object(cluster.executor, "submit", side_effect=[old, new]):
            start = cluster.on_up if operation == "up" else cluster.on_add
            start(host)
            cluster.on_down(host, operation == "add")
            cluster._restart_reconnector.assert_called_once()
            start(host)
            token = host._lifecycle_preparation
            old.set_result(None)
            assert host._lifecycle_preparation is token
            assert host.is_up is False
            new.set_result(None)
            assert host._lifecycle_preparation is None
            assert host.is_up is True
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("pool_result", [None, True])
def test_queued_up_is_superseded_by_newer_down(pool_result):
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        cluster._discount_down_events = False
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_up()
        listener = Mock()
        cluster.register_listener(listener)
        if pool_result is not None:
            future = Future()
            future.set_result(pool_result)
            session = Mock()
            session.add_or_renew_pool.return_value = future
            cluster.sessions = (session,)
        delivered = Event()
        with cluster._lifecycle.transaction():
            cluster.on_up(host)
            cluster.on_down(host, False)
            cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        assert host.is_up is False
        cluster.profile_manager.on_up.assert_not_called()
        listener.on_up.assert_not_called()
        assert not host._currently_handling_node_up
        # A later recovery must still be admitted. A second queue hop also
        # waits for pool completion queued by the UP notification itself.
        delivered.clear()
        cluster.on_up(host)
        cluster._lifecycle.submit(
            lambda: cluster._lifecycle.submit(delivered.set))
        assert delivered.wait(5)
        assert host.is_up is True
    finally:
        cluster.shutdown()


def test_completed_up_pool_cannot_publish_readiness_after_newer_down():
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_up = Mock()
        cluster._restart_reconnector = Mock()
        cluster._discount_down_events = False
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        host.set_down()
        future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = future
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)
        cluster.on_up(host)
        delivered = Event()
        with cluster._lifecycle.transaction():
            future.set_result(True)
            cluster.on_down(host, False)
            cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        assert host.is_up is False
        listener.on_up.assert_not_called()
        assert not host._currently_handling_node_up
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("already_complete", [False, True])
def test_add_readiness_cannot_overwrite_newer_down(already_complete):
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        cluster._discount_down_events = False
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        future = Future()
        session = Mock()
        session.add_or_renew_pool.return_value = future
        cluster.sessions = (session,)
        listener = Mock()
        cluster.register_listener(listener)
        if already_complete:
            future.set_result(True)

            def add_pool(*args, **kwargs):
                cluster.on_down(host, True, expect_host_to_be_down=True)
                return future

            session.add_or_renew_pool.side_effect = add_pool
            cluster.on_add(host, refresh_nodes=False)
        else:
            cluster.on_add(host, refresh_nodes=False)
            with cluster._lifecycle.transaction():
                future.set_result(True)
                cluster.on_down(host, True, expect_host_to_be_down=True)
        delivered = Event()
        # ADD pool completion may enqueue finalization behind this sentinel.
        cluster._lifecycle.submit(
            lambda: cluster._lifecycle.submit(delivered.set))
        assert delivered.wait(5)
        assert host.is_up is False
        listener.on_add.assert_not_called()
        listener.on_down.assert_called_once_with(host)
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("operation", ["add", "retry"])
@pytest.mark.parametrize("with_pool", [False, True])
def test_queued_add_is_superseded_by_down_but_later_recovery_succeeds(operation, with_pool):
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        cluster._discount_down_events = False
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        listener = Mock()
        cluster.register_listener(listener)
        if with_pool:
            future = Future()
            future.set_result(True)
            session = Mock()
            session.add_or_renew_pool.return_value = future
            cluster.sessions = (session,)
        if operation == "retry":
            host._endpoint_add_retry_pending = True
            start = cluster.retry_failed_endpoint_add
        else:
            start = lambda h: cluster.on_add(h, refresh_nodes=False)
        delivered = Event()
        with cluster._lifecycle.transaction():
            start(host)
            cluster.on_down(host, True, expect_host_to_be_down=True)
            cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        assert host.is_up is False
        listener.on_add.assert_not_called()
        cluster.profile_manager.on_add.assert_not_called()
        if with_pool:
            session.add_or_renew_pool.assert_not_called()
        # A retry admitted after DOWN represents fresh recovery.
        delivered.clear()
        start(host)
        cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        assert host.is_up is True
        listener.on_add.assert_called_once_with(host)
        assert not host._lifecycle_pending
        if operation == "retry":
            assert not host._endpoint_add_retry_pending
    finally:
        cluster.shutdown()


def test_superseded_initial_add_preserves_reconnection_intent():
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._make_connection_factory = Mock(return_value=Mock())
        cluster.scheduler.schedule = Mock()
        cluster._discount_down_events = False
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        listener = Mock()
        cluster.register_listener(listener)
        delivered = Event()
        with cluster._lifecycle.transaction():
            cluster.on_add(host, refresh_nodes=False,
                           reconcile_pools_on_failure=True)
            # Status DOWN carries no knowledge that discovery is still queued.
            cluster.on_down(host, False, expect_host_to_be_down=True)
            cluster._lifecycle.submit(delivered.set)
        assert delivered.wait(5)
        assert host.is_up is False
        listener.on_add.assert_not_called()
        handler = host._reconnection_handler
        assert handler is not None
        assert handler.is_host_addition
        assert handler.on_add is host._pending_host_addition_callback
        assert handler.on_add.keywords == {
            "refresh_nodes": True, "reconcile_pools_on_failure": True,
            "set_up_if_ignored": True}
        # A successful probe can complete the original ADD, including when
        # current policy no longer assigns the replacement a connection pool.
        cluster.profile_manager.distance.return_value = HostDistance.IGNORED
        handler.on_add(host)
        assert host.is_up is True
        listener.on_add.assert_called_once_with(host)
        assert not host._pending_host_addition
        assert host._pending_host_addition_callback is None
        assert not host._lifecycle_pending
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("up_already_complete", [False, True])
@pytest.mark.parametrize("replacement", [False, True])
def test_superseded_add_failure_cannot_remove_new_up_pool(up_already_complete, replacement):
    cluster = Cluster()
    try:
        cluster.profile_manager = Mock()
        cluster.profile_manager.distance.return_value = HostDistance.LOCAL
        cluster.control_connection.on_add = Mock()
        cluster.control_connection.on_up = Mock()
        cluster._start_reconnector = Mock()
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        old_future, new_future = Future(), Future()
        if up_already_complete:
            new_future.set_result(True)
        session = new_session_with_pool_state()
        session.shutdown = Mock()
        session.update_created_pools = Mock()
        session.submit = lambda fn: fn()
        old_intent = Mock(host=host)
        old_intent.complete_result = old_future.set_result
        new_pool = Mock(host=host)

        def add_pool(host, is_host_addition, **kwargs):
            if is_host_addition:
                session._pool_intents[host] = old_intent
                return old_future
            session._pools[host] = new_pool
            return new_future

        session.add_or_renew_pool = add_pool
        cluster.sessions = (session,)
        cluster.on_add(host, refresh_nodes=False,
                       reconcile_pools_on_failure=replacement)
        cluster.on_up(host)
        assert old_future.result() is False
        new_pool.shutdown.assert_not_called()
        assert session._pools[host] is new_pool
        cluster.profile_manager.on_down.assert_not_called()
        cluster._start_reconnector.assert_not_called()
        if not up_already_complete:
            assert host._currently_handling_node_up
            assert host._lifecycle_pending
            new_future.set_result(True)
        assert host.is_up is True
        assert not host._currently_handling_node_up
    finally:
        cluster.shutdown()


@pytest.fixture
def pending_discovery_cluster():
    cluster = Cluster()
    cluster.profile_manager = Mock()
    cluster.profile_manager.distance.return_value = HostDistance.LOCAL
    cluster.control_connection.on_add = Mock()
    cluster.control_connection.on_up = Mock()
    cluster._start_reconnector = Mock()
    cluster.scheduler.schedule = Mock()
    host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
    cluster.metadata.add_or_return_host(host)
    listener = Mock()
    cluster.register_listener(listener)
    try:
        yield cluster, host, listener
    finally:
        cluster.shutdown()


@pytest.mark.parametrize("add_result", [True, False])
@pytest.mark.parametrize("up_pool", ["pending", "none", "ignored"])
def test_up_completes_pending_listener_add(pending_discovery_cluster, add_result, up_pool):
    cluster, host, listener = pending_discovery_cluster
    add_future, up_future = Future(), Future()
    session = Mock()
    session.add_or_renew_pool.side_effect = [
        add_future, up_future if up_pool == "pending" else None]
    cluster.sessions = (session,)
    cluster.on_add(host, refresh_nodes=False)
    if up_pool == "ignored":
        cluster.profile_manager.distance.return_value = HostDistance.IGNORED
    cluster.on_up(host)
    if up_pool == "pending":
        up_future.set_result(True)
    add_future.set_result(add_result)
    cluster.on_up(host)
    assert listener.method_calls == [call.on_add(host), call.on_up(host)]
    cluster.profile_manager.on_add.assert_called_once_with(host)
    cluster.control_connection.on_add.assert_called_once_with(host, False)
    assert not host._lifecycle_pending
    assert not host._pending_host_addition


@pytest.mark.parametrize("failure", ["policy", "control", "distance"])
def test_ordinary_add_callback_failure_releases_recovery(pending_discovery_cluster, failure):
    cluster, host, listener = pending_discovery_cluster
    callback = {"policy": cluster.profile_manager.on_add,
                "control": cluster.control_connection.on_add,
                "distance": cluster.profile_manager.distance}[failure]
    callback.side_effect = RuntimeError("application callback failed")
    host.set_down()
    cluster.on_add(host, refresh_nodes=False)
    cluster.scheduler.schedule.assert_not_called()
    cluster._start_reconnector.assert_not_called()
    assert not host._lifecycle_pending
    assert not host._pending_host_addition
    assert host._pending_host_addition_callback is None
    listener.on_add.assert_not_called()
    callback.side_effect = None
    cluster.on_up(host)
    assert listener.method_calls == [call.on_add(host), call.on_up(host)]
    assert cluster.profile_manager.on_add.call_count == 1


@pytest.mark.parametrize("action", ["remove", "down", "raise"])
def test_up_pending_add_listener_reentry(pending_discovery_cluster, action):
    cluster, host, listener = pending_discovery_cluster
    add_future, up_future = Future(), Future()
    session = Mock()
    session.add_or_renew_pool.side_effect = [add_future, up_future]
    cluster.sessions = (session,)
    cluster._discount_down_events = False
    if action == "remove":
        listener.on_add.side_effect = cluster.remove_host
    elif action == "down":
        listener.on_add.side_effect = lambda h: cluster.on_down(h, False)
    else:
        listener.on_add.side_effect = RuntimeError("listener failed")
    cluster.on_add(host, refresh_nodes=False)
    cluster.on_up(host)
    up_future.set_result(True)
    add_future.set_result(True)
    listener.on_add.assert_called_once_with(host)
    if action == "raise":
        listener.on_up.assert_called_once_with(host)
    else:
        listener.on_up.assert_not_called()


@pytest.mark.parametrize("replacement", [False, True])
def test_add_preparation_failure_keeps_retry(pending_discovery_cluster, replacement):
    cluster, host, listener = pending_discovery_cluster
    cluster._prepare_host = Mock(side_effect=RuntimeError("preparation failed"))
    cluster.on_add(host, reconcile_pools_on_failure=replacement)
    assert host._lifecycle_pending
    assert host._pending_host_addition
    assert host._pending_host_addition_notification
    assert host._endpoint_add_retry_pending
    cluster.scheduler.schedule.assert_called_once_with(
        1, cluster.retry_failed_endpoint_add, host)
    listener.on_add.assert_not_called()


@pytest.mark.parametrize("failure", ["policy", "control", "distance"])
def test_replacement_add_callback_failure_keeps_retry(pending_discovery_cluster, failure):
    cluster, host, listener = pending_discovery_cluster
    callback = {"policy": cluster.profile_manager.on_add,
                "control": cluster.control_connection.on_add,
                "distance": cluster.profile_manager.distance}[failure]
    callback.side_effect = RuntimeError("application callback failed")
    cluster.on_add(host, reconcile_pools_on_failure=True)
    assert host._lifecycle_pending
    assert host._pending_host_addition
    assert host._endpoint_add_retry_pending
    cluster.scheduler.schedule.assert_called_once_with(
        1, cluster.retry_failed_endpoint_add, host)
    listener.on_add.assert_not_called()


def test_callback_failure_allows_explicit_add_recovery(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    cluster.on_add(host)
    assert host._pending_host_addition_notification
    cluster.profile_manager.on_add.side_effect = None
    cluster.on_add(host)
    listener.on_add.assert_called_once_with(host)
    assert not host._pending_host_addition_notification
    assert cluster.profile_manager.on_add.call_count == 2
    cluster.scheduler.schedule.assert_not_called()


@pytest.mark.parametrize("terminal", ["remove", "shutdown"])
def test_abandoned_discovery_cleared_on_terminal_state(pending_discovery_cluster, terminal):
    cluster, host, listener = pending_discovery_cluster
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    cluster.on_add(host)
    assert host._pending_host_addition_notification
    if terminal == "remove":
        cluster.remove_host(host)
    else:
        cluster.shutdown()
    assert not host._pending_host_addition_notification
    cluster.on_up(host)
    listener.on_add.assert_not_called()


def test_failed_up_keeps_abandoned_discovery(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    cluster.on_add(host)
    session = Mock()
    failed, succeeded = Future(), Future()
    session.add_or_renew_pool.side_effect = [failed, succeeded]
    cluster.sessions = (session,)
    cluster.on_up(host)
    failed.set_result(False)
    listener.on_add.assert_not_called()
    assert host._pending_host_addition_notification
    cluster.on_up(host)
    succeeded.set_result(True)
    assert listener.method_calls == [call.on_add(host), call.on_up(host)]
    assert not host._pending_host_addition_notification
    cluster.profile_manager.on_add.assert_called_once_with(host)


def test_down_after_callback_failure_recovers_without_policy_add(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    cluster.on_add(host)
    cluster._discount_down_events = False
    # Use the real reconnect admission to check that discovery notification
    # alone does not turn an ordinary DOWN into an ADD callback retry.
    del cluster._start_reconnector
    cluster._make_connection_factory = Mock(return_value=Mock())
    submitted = []
    cluster.executor.submit = lambda fn, *args, **kwargs: submitted.append(
        (fn, args, kwargs))
    cluster.on_down(host, False, expect_host_to_be_down=True)
    assert len(submitted) == 1
    task, args, kwargs = submitted.pop()
    task(*args, **kwargs)
    handler = host._reconnection_handler
    assert handler is not None
    assert not handler.is_host_addition
    assert host._pending_host_addition_notification
    handler.on_up(host)
    assert listener.method_calls[-2:] == [call.on_add(host), call.on_up(host)]
    cluster.profile_manager.on_add.assert_called_once_with(host)


def test_up_duplicate_completion_does_not_repeat_notifications(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    add_future, up_future = Future(), Future()
    session = Mock()
    session.add_or_renew_pool.side_effect = [add_future, up_future]
    cluster.sessions = (session,)
    cluster.on_add(host)
    cluster.on_up(host)
    callback = up_future._done_callbacks[0]
    up_future.set_result(True)
    callback(up_future)
    add_future.set_result(True)
    assert listener.method_calls == [call.on_add(host), call.on_up(host)]


def test_callback_failure_releases_pool_reconciliation(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    host.set_down()
    cluster.on_add(host)
    session = new_session_with_pool_state()
    session.cluster = cluster
    session.is_shutdown = False
    session._profile_manager = cluster.profile_manager
    session._profile_manager.distance.reset_mock()
    session.update_created_pools()
    # Reconciliation is admitted, but normal down-host checks still prevent
    # connecting until explicit liveness recovery; discovery is only a notice.
    session._profile_manager.distance.assert_called_once_with(host)
    assert not session._pool_intents
    assert host._pending_host_addition_notification
    listener.on_add.assert_not_called()


@pytest.mark.parametrize("distance", [HostDistance.LOCAL, HostDistance.IGNORED])
def test_up_without_pool_futures_notifies_and_reconciles(
        pending_discovery_cluster, distance):
    cluster, host, listener = pending_discovery_cluster
    cluster.profile_manager.distance.return_value = distance
    session = Mock()
    session.add_or_renew_pool.return_value = None
    cluster.sessions = (session,)
    with patch('cassandra.cluster.log') as logger:
        cluster.on_up(host)
    assert call("Connection pools established for node %s", host) not in (
        logger.info.call_args_list)
    assert host.is_up
    assert not host._currently_handling_node_up
    listener.on_add.assert_not_called()
    listener.on_up.assert_called_once_with(host)
    session.update_created_pools.assert_called_once_with()
    cluster.on_up(host)
    assert listener.on_up.call_count == 1
    assert session.update_created_pools.call_count == 1


@pytest.mark.parametrize("action", ["remove", "down"])
def test_up_without_pool_futures_stops_after_listener_reentry(
        pending_discovery_cluster, action):
    cluster, host, listener = pending_discovery_cluster
    session = Mock()
    session.add_or_renew_pool.return_value = None
    cluster.sessions = (session,)
    cluster._discount_down_events = False
    cluster.executor.submit = Mock(return_value=Future())
    if action == "remove":
        listener.on_up.side_effect = cluster.remove_host
    else:
        listener.on_up.side_effect = lambda h: cluster.on_down(h, False)

    cluster.on_up(host)

    listener.on_up.assert_called_once_with(host)
    session.update_created_pools.assert_not_called()
    assert host.is_up is False
    assert not host._currently_handling_node_up


@pytest.mark.parametrize("pool_state", [
    "no_session", "no_future", "completed_future"])
def test_up_listener_error_preserves_routing_and_reconciliation(pool_state):
    policy = RoundRobinPolicy()
    with Cluster(load_balancing_policy=policy, protocol_version=4) as cluster:
        cluster.control_connection.on_up = Mock()
        cluster.control_connection.on_down = Mock()
        cluster._start_reconnector = Mock()
        host = Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())
        cluster.metadata.add_or_return_host(host)
        if pool_state != "no_session":
            session = Mock()
            pool_future = None
            if pool_state == "completed_future":
                pool_future = Future()
                pool_future.set_result(True)
            session.add_or_renew_pool.return_value = pool_future
            cluster.sessions = (session,)
        listener = Mock()
        listener.on_up.side_effect = RuntimeError("listener failed")
        cluster.register_listener(listener)
        following_listener = Mock()
        cluster.register_listener(following_listener)
        cluster._listeners = SimpleNamespace(
            copy=lambda: (listener, following_listener))

        with patch('cassandra.cluster.log') as logger:
            cluster.on_up(host)

        listener.on_up.assert_called_once_with(host)
        following_listener.on_up.assert_called_once_with(host)
        logger.exception.assert_called_once_with(
            "Error notifying listener that host %s is up", host)
        pool_log = call("Connection pools established for node %s", host)
        assert (pool_log in logger.info.call_args_list) == (
            pool_state == "completed_future")
        if pool_state != "no_session":
            session.add_or_renew_pool.assert_called_once_with(
                host, is_host_addition=False)
            session.update_created_pools.assert_called_once_with()
        assert host.is_up is True
        assert not host._currently_handling_node_up
        assert host in list(policy.make_query_plan())
        cluster.control_connection.on_down.assert_not_called()
        cluster._start_reconnector.assert_not_called()


@pytest.mark.parametrize("action", ["remove", "down"])
def test_add_callback_error_cannot_clear_new_lifecycle_owner(pending_discovery_cluster, action):
    cluster, host, listener = pending_discovery_cluster
    cluster._discount_down_events = False
    cluster.executor.submit = Mock(return_value=Future())

    def callback(host):
        if action == "remove":
            cluster.remove_host(host)
        else:
            cluster.on_down(host, False, expect_host_to_be_down=True)
        raise RuntimeError("callback failed after reentry")

    cluster.profile_manager.on_add.side_effect = callback
    cluster.on_add(host)
    cluster.scheduler.schedule.assert_not_called()
    listener.on_add.assert_not_called()
    if action == "remove":
        assert not host._pending_host_addition_notification
        assert not host._lifecycle_pending
    else:
        assert host._pending_host_addition_notification
        assert host._pending_host_addition
        cluster._start_reconnector.assert_called_once()
        assert host.is_up is False


@pytest.mark.parametrize("replacement", [False, True])
def test_preparation_retry_preserves_callback_failure_policy(pending_discovery_cluster, replacement):
    cluster, host, listener = pending_discovery_cluster
    cluster._prepare_host = Mock(side_effect=RuntimeError("preparation failed"))
    cluster.on_add(host, reconcile_pools_on_failure=replacement)
    assert host._endpoint_add_retry_pending
    cluster.scheduler.schedule.reset_mock()
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    cluster.retry_failed_endpoint_add(host)
    listener.on_add.assert_not_called()
    assert host._pending_host_addition_notification
    if replacement:
        assert host._endpoint_add_retry_pending
        assert host._lifecycle_pending
        cluster.scheduler.schedule.assert_called_once()
    else:
        assert not host._endpoint_add_retry_pending
        assert not host._lifecycle_pending
        assert not host._pending_host_addition
        cluster.scheduler.schedule.assert_not_called()


def test_ordinary_preparation_retry_keeps_policy_through_reconnection(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    cluster._prepare_host = Mock(side_effect=RuntimeError("preparation failed"))
    cluster.on_add(host)
    cluster._prepare_host.side_effect = lambda host, ready, failed: ready()
    session = Mock()
    pool_future = Future()
    session.add_or_renew_pool.return_value = pool_future
    cluster.sessions = (session,)
    cluster.retry_failed_endpoint_add(host)
    recovery = host._pending_host_addition_callback
    assert recovery.keywords['_retry_callback_errors'] is False
    pool_future.set_result(False)
    cluster.scheduler.schedule.reset_mock()
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    recovery(host)
    cluster.scheduler.schedule.assert_not_called()
    assert not host._lifecycle_pending
    assert not host._pending_host_addition
    assert host._pending_host_addition_notification
    listener.on_add.assert_not_called()


def test_callback_failure_cancels_previous_add_recovery(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    cluster._prepare_host = Mock(side_effect=RuntimeError("preparation failed"))
    cluster.on_add(host)
    scheduled_retry = cluster.scheduler.schedule.call_args.args[1]
    reconnector = Mock()
    host._reconnection_handler = reconnector
    down_generation = host._down_event_generation
    cluster.profile_manager.on_add.side_effect = RuntimeError("callback failed")
    cluster.on_add(host)
    assert not host._endpoint_add_retry_pending
    assert host._reconnection_handler is None
    assert host._down_event_generation != down_generation
    reconnector.cancel.assert_called_once_with()
    cluster.profile_manager.on_add.reset_mock()
    scheduled_retry(host)
    cluster.profile_manager.on_add.assert_not_called()
    assert host._pending_host_addition_notification


@pytest.mark.parametrize('replacement', [False, True])
@pytest.mark.parametrize('up_state', ['pending', 'success', 'failed'])
@pytest.mark.parametrize('queued', [False, True])
def test_up_supersedes_scheduled_add_retry(pending_discovery_cluster, replacement, up_state, queued):
    cluster, host, listener = pending_discovery_cluster
    cluster._prepare_host = Mock(side_effect=RuntimeError('preparation failed'))
    cluster.on_add(host, reconcile_pools_on_failure=replacement)
    scheduled = cluster.scheduler.schedule.call_args
    cluster._prepare_host.side_effect = lambda h, ready, failed: ready()
    session = Mock()
    up_future = Future()
    session.add_or_renew_pool.return_value = up_future
    cluster.sessions = (session,)
    if queued:
        with cluster._lifecycle.transaction():
            cluster.on_up(host)
            scheduled.args[1](*scheduled.args[2:])
    else:
        cluster.on_up(host)
    assert not host._endpoint_add_retry_pending
    if up_state != 'pending':
        up_future.set_result(up_state == 'success')
    scheduled.args[1](*scheduled.args[2:])
    cluster.profile_manager.on_add.assert_called_once_with(host)
    cluster.control_connection.on_add.assert_called_once()
    if up_state == 'failed':
        cluster._start_reconnector.assert_called_once()
        assert host._pending_host_addition_notification
        recovered = Future()
        recovered.set_result(True)
        session.add_or_renew_pool.return_value = recovered
        cluster.on_up(host)
    elif up_state == 'pending':
        up_future.set_result(True)
    assert listener.method_calls == [call.on_add(host), call.on_up(host)]


def test_obsolete_add_preparation_failure_cannot_restore_retry(pending_discovery_cluster):
    cluster, host, listener = pending_discovery_cluster
    continuations = []
    cluster._prepare_host = lambda h, ready, failed: continuations.append((ready, failed))
    cluster.on_add(host)
    add_ready, add_failed = continuations.pop()
    cluster.on_up(host)
    up_ready, up_failed = continuations.pop()
    add_failed()
    cluster.scheduler.schedule.assert_not_called()
    up_ready()
    add_failed()
    cluster.scheduler.schedule.assert_not_called()
    assert listener.method_calls == [call.on_add(host), call.on_up(host)]


@pytest.mark.parametrize('replacement', [False, True])
def test_failed_up_retains_fresh_add_reconnection_after_retry_supersession(pending_discovery_cluster, replacement):
    cluster, host, listener = pending_discovery_cluster
    cluster._prepare_host = Mock(side_effect=RuntimeError('preparation failed'))
    cluster.on_add(host, reconcile_pools_on_failure=replacement)
    scheduled = cluster.scheduler.schedule.call_args
    cluster._prepare_host.side_effect = lambda h, ready, failed: ready()
    del cluster._start_reconnector
    cluster._make_connection_factory = Mock(return_value=Mock())
    session = Mock()
    up_future, recovery_future = Future(), Future()
    session.add_or_renew_pool.side_effect = [up_future, recovery_future]
    cluster.sessions = (session,)
    cluster.on_up(host)
    up_future.set_result(False)
    handler = host._reconnection_handler
    assert handler is not None
    assert handler.is_host_addition
    scheduled.args[1](*scheduled.args[2:])
    cluster.profile_manager.on_add.assert_called_once_with(host)
    handler.on_reconnection(Mock())
    recovery_future.set_result(True)
    listener.on_add.assert_called_once_with(host)
    assert cluster.profile_manager.on_add.call_count == 2
    assert host.is_up
    assert not host._endpoint_add_retry_pending
