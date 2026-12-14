# Copyright ScyllaDB, Inc.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0

import gc
import logging
import threading
import time
import weakref
from concurrent.futures import ThreadPoolExecutor

from unittest.mock import Mock

import pytest

from cassandra import (ConsistencyLevel, DriverException, InvalidRequest, OperationTimedOut,
                       ProtocolVersion, ReadTimeout, WriteTimeout)
from cassandra.cluster import ResponseFuture, Session, ControlConnectionQueryFallback, _RetryContext
from cassandra.connection import (Connection, ConnectionBusy, ConnectionException,
                                  ConnectionSendError, ConnectionShutdown, DefaultEndPoint)
from cassandra.policies import RetryPolicy, FallthroughRetryPolicy
from cassandra.protocol import (QueryMessage, ReadTimeoutErrorMessage,
                                WriteTimeoutErrorMessage, ServerError, ExecuteMessage,
                                PreparedQueryNotFound, PrepareMessage, ResultMessage,
                                RESULT_KIND_PREPARED, RESULT_KIND_SET_KEYSPACE,
                                InvalidRequestException)
from cassandra.query import SimpleStatement
from cassandra.pool import NoConnectionsAvailable
from cassandra import WriteType
from tests.unit import test_response_future as response_helpers
from tests.unit.utils import move_host


@pytest.fixture
def helpers():
    helper = response_helpers.ResponseFutureTests()
    helper.setUp()
    return helper


def make_fallback(helpers, policy, is_idempotent=False):
    session = helpers.make_session()
    session._pools = {}
    session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
    session.cluster.control_connection.reconnect = Mock()
    host = helpers.host1
    connection = Connection(DefaultEndPoint('127.0.0.1'))
    connection.close = Mock()
    connection.push = Mock()
    connection.is_control_connection = True
    connection._control_connection_host = host
    session.cluster.control_connection._connection = connection
    session.cluster.get_control_connection_host.return_value = host
    query = SimpleStatement('UPDATE ks.t SET n = n + 1 WHERE k = 0',
                            is_idempotent=is_idempotent)
    message = QueryMessage(query.query_string, ConsistencyLevel.QUORUM)
    future = ResponseFuture(session, message, query, 10, retry_policy=policy)
    return future, connection, host


def run_retry(future):
    call = future.session.cluster.scheduler.schedule_with_shutdown.call_args
    call.args[2](*call.args[3:], **call.kwargs)


@pytest.mark.parametrize('idempotent', [False, True])
@pytest.mark.parametrize('decision', [RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST,
                                     RetryPolicy.RETHROW, RetryPolicy.IGNORE])
def test_control_failed_push_policy_after_cleanup(helpers, idempotent, decision):
    policy = Mock(spec=RetryPolicy)
    future, connection, host = make_fallback(helpers, policy, idempotent)
    control = future.session.cluster.control_connection
    queued = []

    def fail(data):
        queued.append(data)
        raise OSError('partially queued')

    connection.push.side_effect = fail
    control.return_connection = Mock(wraps=control.return_connection)

    def decide(query, consistency, error, retry_num):
        assert query.is_idempotent is idempotent
        assert consistency == ConsistencyLevel.QUORUM
        assert isinstance(error, ConnectionSendError)
        assert retry_num == 0
        assert connection.is_defunct
        assert connection.in_flight == 0
        assert not connection._requests
        assert not connection.orphaned_request_ids
        assert not future._control_connection_requests
        assert not control._application_sessions
        assert not control._application_session_claims
        assert control._application_requests_in_flight == 0
        assert future._connection is None
        assert future._req_id is None
        control.return_connection.assert_called_once_with(connection)
        return decision, ConsistencyLevel.LOCAL_QUORUM, 0.5

    policy.on_request_error.side_effect = decide
    assert future.send_request()
    assert len(queued) == 1
    policy.on_request_error.assert_called_once()
    # The failed request stream is returned once, after it was removed from
    # the deque by get_request_id(). No orphan survives the failed push.
    assert connection.request_ids.count(0) == 1
    if decision == RetryPolicy.RETHROW:
        assert future._final_exception is future._errors[host]
    elif decision == RetryPolicy.IGNORE:
        assert future._is_final() and future._final_result is None
    else:
        scheduled = future.session.cluster.scheduler.schedule_with_shutdown.call_args
        assert scheduled.args[0] == 0.5
        assert future.message.consistency_level == ConsistencyLevel.LOCAL_QUORUM
        # A recovered pool can serve the exact policy-selected destination.
        destination = host if decision == RetryPolicy.RETRY else helpers.host2
        pool, replacement = helpers.make_owned_pool(destination, request_id=17)
        future.session._pools[destination] = pool
        future.query_plan = iter([host, helpers.host2])
        run_retry(future)
        replacement.send_msg.assert_called_once()
        assert future._current_host is destination
        assert future._req_id == 17
        assert connection.push.call_count == 1


@pytest.mark.parametrize('idempotent', [False, True])
def test_fallthrough_control_push_never_resends(helpers, idempotent):
    policy = Mock(wraps=FallthroughRetryPolicy())
    future, connection, _host = make_fallback(helpers, policy, idempotent)
    connection.push.side_effect = OSError('partially queued')
    assert future.send_request()
    assert isinstance(future._final_exception, ConnectionSendError)
    policy.on_request_error.assert_called_once()
    assert connection.push.call_count == 1
    future.session.cluster.scheduler.schedule_with_shutdown.assert_not_called()


@pytest.mark.parametrize('failure', ['server', 'connection'])
@pytest.mark.parametrize('another_host', [False, True])
def test_next_host_never_returns_to_original_control_host(helpers, failure, another_host):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY_NEXT_HOST, None
    future, connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    if failure == 'server':
        error = ServerError(0, 'server error', {})
    else:
        error = ConnectionException('lost after send', host.endpoint)
    if failure == 'server':
        callback = connection._requests.pop(future._req_id)[0]
        callback(error)
    else:
        connection.error_all_requests(error)
    original = future._errors[host]
    # A duplicate coordinator in an extension query plan is still the same
    # retry destination, and must be skipped.
    future.query_plan = iter([host, helpers.host2])
    if another_host:
        pool, replacement = helpers.make_owned_pool(helpers.host2)
        future.session._pools[helpers.host2] = pool
    original_pool, original_connection = helpers.make_owned_pool(host)
    future.session._pools[host] = original_pool
    future._query = Mock(wraps=future._query)
    run_retry(future)
    original_pool.borrow_connection.assert_not_called()
    original_connection.send_msg.assert_not_called()
    assert all(call.args[0] is not host for call in future._query.call_args_list)
    assert connection.push.call_count == 1
    if another_host:
        replacement.send_msg.assert_called_once()
        assert future._current_host is helpers.host2
    else:
        assert future._final_exception is original


@pytest.mark.parametrize('timeout_kind,consistency', [
    ('read', ConsistencyLevel.QUORUM),
    ('batch_log', ConsistencyLevel.QUORUM),
    ('batch_log', ConsistencyLevel.EACH_QUORUM),
])
@pytest.mark.parametrize('unusable', ['missing', 'busy', 'down'])
def test_default_same_host_retry_preserves_timeout(helpers, timeout_kind, consistency, unusable):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools[helpers.host1] = pool
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    future = ResponseFuture(session, QueryMessage(query.query_string, consistency),
                            query, 10, retry_policy=RetryPolicy())
    assert future.send_request()
    info = dict(consistency=consistency, required_responses=2,
                received_responses=2)
    if timeout_kind == 'read':
        response = ReadTimeoutErrorMessage(0, 'read timeout', dict(info, data_retrieved=False))
        expected_type = ReadTimeout
    else:
        response = WriteTimeoutErrorMessage(0, 'batch timeout', dict(info, write_type=WriteType.BATCH_LOG))
        expected_type = WriteTimeout
    future._set_result(helpers.host1, connection, pool, response)
    if unusable == 'missing':
        del session._pools[helpers.host1]
    elif unusable == 'busy':
        pool.borrow_connection.side_effect = ConnectionBusy('busy')
    else:
        helpers.host1.is_up = False
    run_retry(future)
    assert connection.send_msg.call_count == 1
    session._pools[helpers.host2].borrow_connection.assert_not_called()
    assert isinstance(future._final_exception, expected_type)
    assert future._final_exception.consistency == consistency


def test_policy_exception_after_control_cleanup(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.side_effect = ValueError('policy failed')
    future, connection, _ = make_fallback(helpers, policy)
    connection.push.side_effect = OSError('partially queued')
    assert future.send_request()
    assert future._final_exception is policy.on_request_error.side_effect
    assert connection.in_flight == 0
    assert not future._control_connection_requests


@pytest.mark.parametrize('kind,consistency', [
    ('read', ConsistencyLevel.QUORUM),
    ('batch_log', ConsistencyLevel.QUORUM),
    ('batch_log', ConsistencyLevel.EACH_QUORUM),
])
def test_default_same_host_timeout_retries_on_control_connection(helpers, kind, consistency):
    future, connection, host = make_fallback(helpers, RetryPolicy(), True)
    future.message.consistency_level = consistency
    assert future.send_request()
    info = dict(consistency=consistency, required_responses=2,
                received_responses=2)
    if kind == 'read':
        response = ReadTimeoutErrorMessage(0, 'read timeout', dict(info, data_retrieved=False))
    else:
        response = WriteTimeoutErrorMessage(0, 'batch timeout', dict(info, write_type=WriteType.BATCH_LOG))
    callback = connection._requests.pop(future._req_id)[0]
    callback(response)
    run_retry(future)
    assert connection.push.call_count == 2
    assert future._current_host is host
    assert future.message.consistency_level == consistency
    assert connection.in_flight == 1


@pytest.mark.parametrize('original,requested,expected', [
    (ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.LOCAL_QUORUM),
    (ConsistencyLevel.SERIAL, ConsistencyLevel.ONE, ConsistencyLevel.SERIAL),
])
def test_control_retry_honors_custom_consistency_and_serial_guard(helpers, original, requested, expected):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY, requested
    future, connection, host = make_fallback(helpers, policy)
    future.message.consistency_level = original
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)[0]
    callback(ServerError(0, 'server error', {}))
    run_retry(future)
    assert connection.push.call_count == 2
    assert future.message.consistency_level == expected
    assert future._current_host is host


def test_retry_next_host_can_use_replacement_control_coordinator(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY_NEXT_HOST, None
    future, connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)[0]
    callback(ServerError(0, 'server error', {}))
    replacement = Connection(helpers.host2.endpoint)
    replacement.is_control_connection = True
    replacement.close = Mock()
    replacement.push = Mock()
    future.session.cluster.control_connection._connection = replacement
    future.session.cluster.get_control_connection_host.return_value = helpers.host2
    run_retry(future)
    assert connection.push.call_count == 1
    replacement.push.assert_called_once()
    assert future._current_host is helpers.host2


def test_retry_host_identity_handles_missing_ids_and_endpoint_only_hosts(helpers):
    first = helpers.make_host('127.0.0.1')
    same = helpers.make_host('127.0.0.1')
    other = helpers.make_host('127.0.0.2')
    first = Mock(spec=type(first), host_id=None, endpoint=first.endpoint)
    same = Mock(spec=type(same), host_id=None, endpoint=same.endpoint)
    other = Mock(spec=type(other), host_id=None, endpoint=other.endpoint)
    assert ResponseFuture._same_retry_host(first, same)
    assert not ResponseFuture._same_retry_host(first, other)
    assert ResponseFuture._same_retry_host(first.endpoint, first)
    assert not ResponseFuture._same_retry_host(other.endpoint, first)


def test_immediate_control_retry_keeps_replacement_stream(helpers):
    policy = Mock(spec=RetryPolicy)
    future, connection, host = make_fallback(helpers, policy)
    connection.push.side_effect = OSError('partially queued')
    replacement = Connection(host.endpoint)
    replacement.is_control_connection = True
    replacement.close = Mock()
    replacement.push = Mock()
    replacement.request_ids.clear()
    replacement.request_ids.append(17)

    def decide(*args, **kwargs):
        assert connection.in_flight == 0
        future.session.cluster.control_connection._connection = replacement
        return RetryPolicy.RETRY, None

    def schedule(delay, abort, fn, *args, **kwargs):
        fn(*args, **kwargs)

    policy.on_request_error.side_effect = decide
    future.session.cluster.scheduler.schedule_with_shutdown.side_effect = schedule
    assert future.send_request()
    replacement.push.assert_called_once()
    assert future._connection is replacement
    assert future._req_id == 17
    assert 17 in replacement._requests
    assert replacement.in_flight == 1
    assert connection.in_flight == 0


def test_same_host_retry_internal_keyspace_failure_keeps_destination(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    future, connection, host = make_fallback(helpers, policy, True)
    future.session.keyspace = 'ks1'
    connection.keyspace = 'ks1'
    assert future.send_request()
    connection._requests.pop(future._req_id)[0](ServerError(0, 'original error', {}))
    original = future._errors[host]
    replacement = Connection(host.endpoint)
    replacement.is_control_connection = True
    replacement.close = Mock()
    replacement.push = Mock()
    future.session.cluster.control_connection._connection = replacement
    run_retry(future)
    assert replacement.push.call_count == 1
    assert replacement.keyspace is None
    replacement._requests.pop(future._req_id)[0](ConnectionException('lost internal USE', host.endpoint))
    pool, other = helpers.make_owned_pool(helpers.host2, request_id=17)
    future.session._pools[helpers.host2] = pool
    future.query_plan = iter([helpers.host2])
    submitted = future.session.submit.call_args
    submitted.args[0](*submitted.args[1:], **submitted.kwargs)
    other.send_msg.assert_not_called()
    assert policy.on_request_error.call_count == 1
    assert future._final_exception is original


def test_same_host_retry_reprepare_failure_preserves_cause(helpers):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools[helpers.host1] = pool
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY, None
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    future._set_result(helpers.host1, connection, pool, ServerError(0, 'original error', {}))
    run_retry(future)
    original = future._errors[helpers.host1]
    del session._pools[helpers.host1]
    future.query_plan = iter([helpers.host2])
    future._execute_after_prepare(helpers.host1, connection, pool,
                                  ConnectionException('lost internal PREPARE'),
                                  retry_context=_RetryContext(True, helpers.host1, original,
                                                 future._page_generation))
    session._pools[helpers.host2].borrow_connection.assert_not_called()
    assert future._final_exception is original
    policy.on_request_error.assert_called_once()


def test_same_host_retry_does_not_restrict_speculation_or_next_page(helpers):
    session = helpers.make_session()
    first_pool, first = helpers.make_owned_pool(helpers.host1)
    second_pool, second = helpers.make_owned_pool(helpers.host2)
    session._pools[helpers.host1] = first_pool
    session._pools[helpers.host2] = second_pool
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY, None
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    future._set_result(helpers.host1, first, first_pool, ServerError(0, 'original error', {}))
    run_retry(future)
    assert first.send_msg.call_count == 2
    future.query_plan = iter([helpers.host2])
    assert future.send_request(error_no_hosts=False, is_speculative=True)
    second.send_msg.assert_called_once()

    future._set_final_result([])
    future._paging_state = b'next page'
    del session._pools[helpers.host1]
    second.send_msg.reset_mock()
    future.start_fetching_next_page()
    second.send_msg.assert_called_once()


def test_same_host_retry_rejects_replacement_control_coordinator(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY, None
    future, connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    connection._requests.pop(future._req_id)[0](ServerError(0, 'original error', {}))
    original = future._errors[host]
    replacement = Connection(helpers.host2.endpoint)
    replacement.is_control_connection = True
    replacement.close = Mock()
    replacement.push = Mock()
    future.session.cluster.control_connection._connection = replacement
    future.session.cluster.get_control_connection_host.return_value = helpers.host2
    run_retry(future)
    replacement.push.assert_not_called()
    assert future._final_exception is original


def test_control_retry_validates_selected_connection_not_live_reference(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY_NEXT_HOST, None
    future, connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    connection._requests.pop(future._req_id)[0](ServerError(0, 'original error', {}))
    original = future._errors[host]
    # Outer selection appears to use another coordinator; the selected physical
    # connection still belongs to the excluded host. Model reconnect replacing
    # the live control reference before its metadata getter runs.
    future.session.cluster.get_control_connection_host.return_value = helpers.host2
    run_retry(future)
    assert connection.push.call_count == 1
    assert future._final_exception is original
    assert connection.in_flight == 0


def test_same_host_control_retry_stops_at_client_deadline(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY, None
    future, connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    connection._requests.pop(future._req_id)[0](ServerError(0, 'original error', {}))
    sends = connection.push.call_count
    future._start_time = time.time() - future.timeout - 1
    run_retry(future)
    assert connection.push.call_count == sends
    assert isinstance(future._final_exception, OperationTimedOut)


@pytest.mark.parametrize('prepare_succeeds', [False, True])
def test_speculative_reprepare_keeps_its_attempt(helpers, prepare_succeeds):
    session = helpers.make_session()
    session.cluster.protocol_version = ProtocolVersion.V4
    session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    first_pool, first = helpers.make_owned_pool(helpers.host1, request_id=1)
    second_pool, second = helpers.make_owned_pool(helpers.host2, request_id=2)
    first.keyspace = second.keyspace = None
    session._pools[helpers.host1] = first_pool
    session._pools[helpers.host2] = second_pool
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    qid = b'prepared-query-id'
    prepared = Mock(query_id=qid, query_string=query.query_string, keyspace=None,
                    result_metadata=[], result_metadata_id=None)
    session.cluster._prepared_statements = {qid: prepared}
    future = ResponseFuture(session, ExecuteMessage(qid, [], ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy, prepared_statement=prepared)
    assert future.send_request()
    first.send_msg.call_args.kwargs['cb'](ServerError(0, 'original failure', {}))
    run_retry(future)
    assert future.send_request(is_speculative=True)
    assert second.send_msg.call_count == 1
    second.send_msg.call_args.kwargs['cb'](PreparedQueryNotFound(0x2500, 'not prepared', qid))
    assert second.send_msg.call_count == 2
    assert isinstance(second.send_msg.call_args.args[0], PrepareMessage)
    if prepare_succeeds:
        response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED, query_id=qid,
                        bind_metadata=[], column_metadata=[], result_metadata_id=None)
    else:
        response = ConnectionException('lost speculative PREPARE')
    second.send_msg.call_args.kwargs['cb'](response)
    assert first.send_msg.call_count == 2
    assert future._final_exception is None
    if prepare_succeeds:
        assert second.send_msg.call_count == 3
        assert second.send_msg.call_args.args[0] is future.message
    else:
        assert second.send_msg.call_count == 2


@pytest.mark.parametrize('decision', [RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST])
def test_first_control_attempt_uses_physical_coordinator(helpers, decision):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = decision, None
    future, connection, host = make_fallback(helpers, policy)
    # Reconnect has published another live reference after physical selection.
    future.session.cluster.get_control_connection_host.return_value = helpers.host2
    assert future.send_request()
    connection._requests.pop(future._req_id)[0](ServerError(0, 'original error', {}))
    assert host in future._errors
    assert isinstance(future._errors[host], ServerError)
    assert not isinstance(future._errors.get(helpers.host2), ServerError)
    destination = host if decision == RetryPolicy.RETRY else helpers.host2
    pool, replacement = helpers.make_owned_pool(destination, request_id=17)
    future.session._pools[destination] = pool
    future.query_plan = iter([host, helpers.host2])
    run_retry(future)
    replacement.send_msg.assert_called_once()


@pytest.mark.parametrize('tuple_entry', [False, True])
@pytest.mark.parametrize('decision', [RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST])
def test_expired_retry_does_not_orphan_reused_pool_stream(helpers, decision, tuple_entry):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1, request_id=7)
    session._pools[helpers.host1] = pool
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (decision, None, 1)
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    first = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.QUORUM),
                           query, 10, retry_policy=policy)
    assert first.send_request()
    connection._requests.pop(7)(ServerError(0, 'retry original', {}))
    assert connection.in_flight == 0
    second = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.QUORUM),
                            query, 10)
    assert second.send_request()
    other_callback = connection._requests[7]
    if tuple_entry:
        connection._requests[7] = (other_callback, None, None)
    other_request = connection._requests[7]
    pool.return_connection.reset_mock()
    first._start_time -= 100
    run_retry(first)
    assert isinstance(first._final_exception, OperationTimedOut)
    assert connection._requests.get(7) is other_request
    pool.return_connection.assert_not_called()
    assert 7 not in connection.orphaned_request_ids
    assert connection.in_flight == 1
    assert not second._is_final()


def test_next_host_keeps_stale_control_coordinator_host_id(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY_NEXT_HOST, None)
    future, old_connection, old_host = make_fallback(helpers, policy, True)
    control = future.session.cluster.control_connection
    assert control._get_host_for_connection(old_connection) is old_host
    new_host = move_host(old_host, DefaultEndPoint('127.0.0.9'))
    metadata = future.session.cluster.metadata
    metadata.remove_host(old_host)
    metadata.add_or_return_host(new_host)
    control = future.session.cluster.control_connection
    assert control._get_host_for_connection(old_connection) is None
    assert future.send_request()
    old_connection._requests.pop(future._req_id)[0](ServerError(0, 'unknown outcome', {}))
    replacement = Connection(new_host.endpoint)
    replacement.is_control_connection = True
    replacement._control_connection_host = new_host
    replacement.close = Mock()
    replacement.push = Mock()
    control._connection = replacement
    future.session.cluster.get_control_connection_host.return_value = new_host
    run_retry(future)
    assert new_host.host_id == old_host.host_id
    replacement.push.assert_not_called()


@pytest.mark.parametrize('continuation', ['success', 'connection_error', 'prepare_error', 'next_page', 'other_success'])
def test_overlapping_same_host_retry_keeps_primary_prepare_destination(helpers, continuation):
    session = helpers.make_session()
    session.cluster.protocol_version = ProtocolVersion.V4
    session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    pool_a, conn_a = helpers.make_owned_pool(helpers.host1, request_id=1)
    pool_b, conn_b = helpers.make_owned_pool(helpers.host2, request_id=2)
    conn_a.keyspace = conn_b.keyspace = None
    request_ids = iter(range(1, 10))

    def borrow(**kwargs):
        conn_a.in_flight += 1
        return conn_a, next(request_ids)

    pool_a.borrow_connection.side_effect = borrow
    session._pools[helpers.host1] = pool_a
    session._pools[helpers.host2] = pool_b
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    qid = b'prepared-query-id'
    prepared = Mock(query_id=qid, query_string=query.query_string, keyspace=None,
                    result_metadata=[], result_metadata_id=None)
    session.cluster._prepared_statements = {qid: prepared}
    future = ResponseFuture(session, ExecuteMessage(qid, [], ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy, prepared_statement=prepared)
    assert future.send_request()
    primary_callback = conn_a._requests.pop(1)
    assert future.send_request(is_speculative=True)
    speculative_callback = conn_b._requests.pop(2)
    primary_callback(ServerError(0, 'primary error', {}))
    run_retry(future)
    assert conn_a.send_msg.call_count == 2
    conn_a._requests.pop(2)(PreparedQueryNotFound(0x2500, 'not prepared', qid))
    assert isinstance(conn_a.send_msg.call_args.args[0], PrepareMessage)
    prepared_id = conn_a.send_msg.call_args.args[1]
    speculative_callback(ServerError(0, 'speculative error', {}))
    run_retry(future)
    assert conn_b.send_msg.call_count == 2
    response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED, query_id=qid,
                    bind_metadata=[], column_metadata=[], result_metadata_id=None)
    if continuation in ('next_page', 'other_success'):
        rows = make_page_response(helpers, 1, b'next page')
        conn_b._requests.pop(2)(rows)
        assert future.has_more_pages
        before = conn_a.send_msg.call_count
        if continuation == 'next_page':
            future.start_fetching_next_page()
            assert conn_a.send_msg.call_count == before + 1
            before = conn_a.send_msg.call_count
        conn_a._requests.pop(prepared_id)(response)
        assert conn_a.send_msg.call_count == before
        if continuation == 'other_success':
            prepared.update_result_metadata.assert_called_once_with([], None)
        assert conn_b.send_msg.call_count == 2
    else:
        if continuation == 'connection_error':
            response = ConnectionException('lost primary PREPARE')
        elif continuation == 'prepare_error':
            response = ServerError(0, 'failed primary PREPARE', {})
        original = future._errors[helpers.host1]
        future.timeout = None
        conn_a._requests.pop(prepared_id)(response)
        if continuation in ('connection_error', 'prepare_error'):
            assert conn_a.send_msg.call_count == 3
            assert future._final_exception is original
            assert future._query_retries == 2
        else:
            assert conn_a.send_msg.call_count == 4
            resent = conn_a.send_msg.call_args.args[0]
            assert isinstance(resent, ExecuteMessage)
            assert resent.query_id == qid
            assert resent.consistency_level == ConsistencyLevel.QUORUM
        assert conn_b.send_msg.call_count == 2
    if continuation not in ('connection_error', 'prepare_error'):
        assert future._final_exception is None


@pytest.mark.parametrize('failure', ['connection', 'server'])
def test_overlapping_retry_keeps_internal_use_destination(helpers, failure):
    session = helpers.make_session()
    session.keyspace = 'ks1'
    session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
    pool_a, conn_a = helpers.make_owned_pool(helpers.host1, request_id=1)
    session._pools = {helpers.host1: pool_a}
    control_connection = Connection(helpers.host1.endpoint)
    control_connection.is_control_connection = True
    control_connection._control_connection_host = helpers.host1
    control_connection.close = Mock()
    control_connection.push = Mock()
    session.cluster.control_connection._connection = control_connection
    session.cluster.get_control_connection_host.return_value = helpers.host1
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    query = SimpleStatement('SELECT * FROM ks1.t', is_idempotent=True)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    conn_a.send_msg.call_args.kwargs['cb'](ServerError(0, 'primary error', {}))
    original = future._errors[helpers.host1]
    session._pools = {}
    run_retry(future)
    control_connection.push.assert_called_once()
    assert b'USE ks1' in control_connection.push.call_args.args[0]
    use_callback = control_connection._requests[future._req_id][0]
    pool_b, conn_b = helpers.make_owned_pool(helpers.host2, request_id=2)
    session._pools[helpers.host2] = pool_b
    assert future.send_request(is_speculative=True)
    conn_b.send_msg.call_args.kwargs['cb'](ServerError(0, 'speculative error', {}))
    run_retry(future)
    assert conn_b.send_msg.call_count == 2
    control_connection.is_defunct = True
    response = (ConnectionException('internal USE failed', helpers.host1.endpoint)
                if failure == 'connection' else ServerError(0, 'internal USE failed', {}))
    use_callback(response)
    assert conn_b.send_msg.call_count == 2
    assert future._final_exception is original


def test_retry_context_survives_same_session_application_use(helpers):
    session = helpers.make_session()
    session.cluster.protocol_version = ProtocolVersion.V4
    session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.SkipPoolCreation
    session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    pool_a, conn_a = helpers.make_owned_pool(helpers.host1)
    conn_a.keyspace = None
    session._pools = {helpers.host1: pool_a}
    control_connection = Connection(helpers.host1.endpoint)
    control_connection.is_control_connection = True
    control_connection._control_connection_host = helpers.host1
    control_connection.close = Mock()
    control_connection.push = Mock()
    session.cluster.control_connection._connection = control_connection
    session.cluster.get_control_connection_host.return_value = helpers.host1
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    qid = b'prepared-query-id'
    query = SimpleStatement('SELECT * FROM t', is_idempotent=True)
    prepared = Mock(query_id=qid, query_string=query.query_string, keyspace=None,
                    result_metadata=[], result_metadata_id=None)
    session.cluster._prepared_statements = {qid: prepared}
    future = ResponseFuture(session, ExecuteMessage(qid, [], ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy, prepared_statement=prepared)
    assert future.send_request()
    original = ServerError(0, 'original error', {})
    conn_a._requests.pop(1)(original)
    original = future._errors[helpers.host1]
    session._pools = {}
    use_query = SimpleStatement('USE otherks')
    use_future = ResponseFuture(session, QueryMessage(use_query.query_string, ConsistencyLevel.ONE),
                                use_query, 10)
    assert use_future.send_request()
    assert session.cluster.control_connection._application_keyspace_change is not None
    run_retry(future)
    callback = control_connection._requests.pop(future._req_id)[0]
    callback(PreparedQueryNotFound(0x2500, 'not prepared', qid))
    assert b'SELECT * FROM t' in control_connection.push.call_args.args[0]
    prepare_callback = control_connection._requests.pop(future._req_id)[0]
    pool_b, conn_b = helpers.make_owned_pool(helpers.host2)
    session._pools[helpers.host2] = pool_b
    control_connection.is_defunct = True
    prepare_callback(ConnectionException('PREPARE failed', helpers.host1.endpoint))
    conn_b.send_msg.assert_not_called()
    assert future._final_exception is original


@pytest.mark.parametrize('unusable', ['busy', 'capacity'])
def test_internal_use_success_app_unusable_retains_original_cause(helpers, unusable):
    session = helpers.make_session()
    session.keyspace = 'ks1'
    session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
    pool, pooled = helpers.make_owned_pool(helpers.host1)
    session._pools = {helpers.host1: pool}
    control = Connection(helpers.host1.endpoint)
    control.is_control_connection = True
    control._control_connection_host = helpers.host1
    control.close = Mock()
    control.push = Mock()
    session.cluster.control_connection._connection = control
    session.cluster.get_control_connection_host.return_value = helpers.host1
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    query = SimpleStatement('SELECT * FROM ks1.t', is_idempotent=True)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.QUORUM),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    pooled._requests.pop(1)(ServerError(0, 'original error', {}))
    original = future._errors[helpers.host1]
    session._pools = {}
    run_retry(future)
    use_callback = control._requests.pop(future._req_id)[0]
    if unusable == 'busy':
        control._socket_writable = False
    else:
        control.in_flight = control.max_request_id + 1
    use_callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
    assert future._final_exception is original


def test_initial_speculative_prepare_cannot_resend_next_page(helpers):
    session = helpers.make_session()
    session.cluster.protocol_version = ProtocolVersion.V4
    session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    pool_a, a = helpers.make_owned_pool(helpers.host1)
    pool_b, b = helpers.make_owned_pool(helpers.host2)
    a.keyspace = b.keyspace = None
    session._pools[helpers.host1] = pool_a
    session._pools[helpers.host2] = pool_b
    query = SimpleStatement('SELECT * FROM t', is_idempotent=True)
    qid = b'prepared-query-id'
    prepared = Mock(query_id=qid, query_string=query.query_string, keyspace=None,
                    result_metadata=[], result_metadata_id=None)
    session.cluster._prepared_statements = {qid: prepared}
    future = ResponseFuture(session, ExecuteMessage(qid, [], ConsistencyLevel.QUORUM),
                            query, 10, prepared_statement=prepared)
    assert future.send_request()
    primary = a._requests.pop(1)
    assert future.send_request(is_speculative=True)
    b._requests.pop(1)(PreparedQueryNotFound(0x2500, 'not prepared', qid))
    prepared_callback = b._requests.pop(1)
    rows = make_page_response(helpers, 1, b'next-page')
    primary(rows)
    future.start_fetching_next_page()
    count = b.send_msg.call_count
    response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED, query_id=qid,
                    bind_metadata=[], column_metadata=[], result_metadata_id=None)
    prepared_callback(response)
    assert b.send_msg.call_count == count


def test_second_deadline_check_keeps_reused_control_stream(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    first, connection, _host = make_fallback(helpers, policy, True)
    assert first.send_request()
    stream = first._req_id
    connection._requests.pop(stream)[0](ServerError(0, 'original error', {}))
    connection.request_ids.appendleft(stream)
    second = ResponseFuture(first.session, QueryMessage(first.query.query_string, ConsistencyLevel.QUORUM),
                            first.query, 10)
    assert second.send_request()
    assert second._req_id == stream
    other_callback = connection._requests[stream][0]
    same_host = first._retry_same_host

    def expire_after_first_check(*args, **kwargs):
        first._start_time -= 100
        return same_host(*args, **kwargs)

    first._retry_same_host = expire_after_first_check
    run_retry(first)
    assert isinstance(first._final_exception, OperationTimedOut)
    assert connection._requests.get(stream, (None,))[0] is other_callback
    assert stream not in connection.orphaned_request_ids
    assert connection.in_flight == 1
    assert not second._is_final()


@pytest.mark.parametrize('transport', ['pool', 'control', 'internal_use'])
def test_retries_release_completed_failed_send_frames(helpers, caplog, transport):
    # push() below retains the encoded payload in a Python traceback frame in
    # both builds. Source builds also exercise the driver frame-local cleanup;
    # compiled driver frames do not retain Python locals.
    # Captured exception logs intentionally retain application traceback locals.
    caplog.set_level(logging.CRITICAL)
    class EncodedFrame(bytearray):
        pass

    frames = []

    def encode(message, *args, **kwargs):
        frame = EncodedFrame(1024 * 1024)
        frame.internal_use = isinstance(message, QueryMessage) and message.query.startswith('USE ')
        frames.append(weakref.ref(frame))
        return frame

    def push(frame):
        if frame.internal_use:
            connection = session.cluster.control_connection._connection
            request_id = next(reversed(connection._requests))
            connection._requests.pop(request_id)[0](Mock(
                spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
            return
        raise OSError('push failed')

    session = helpers.make_session()
    host = helpers.host1
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None, 0.1)
    query = SimpleStatement('SELECT * FROM t')
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, None, retry_policy=policy)
    future._protocol_handler = Mock(encode_message=encode)
    if transport != 'pool':
        session._pools = {}
        session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Fallback
        session.cluster.control_connection.reconnect = Mock()
        if transport == 'internal_use':
            session.keyspace = 'ks1'

    def replace():
        pool, _ = helpers.make_owned_pool(host)
        connection = Connection(host.endpoint)
        connection.close = Mock()
        connection.push = push
        if transport != 'pool':
            connection.is_control_connection = True
            connection._control_connection_host = host
            session.cluster.control_connection._connection = connection
            session.cluster.get_control_connection_host.return_value = host
            return

        def borrow(**kwargs):
            connection.in_flight += 1
            return connection, connection.get_request_id()

        def return_connection(conn, **kwargs):
            conn.in_flight -= 1

        pool.borrow_connection.side_effect = borrow
        pool.return_connection.side_effect = return_connection
        session._pools[host] = pool

    replace()
    assert future.send_request()
    for _ in range(4):
        error = future._errors[host]
        assert isinstance(error, ConnectionSendError)
        cause, traceback = error.__cause__, error.__traceback__
        locations = []
        while traceback:
            locations.append((traceback.tb_frame.f_code.co_name, traceback.tb_lineno))
            traceback = traceback.tb_next
        original_traceback = error.__traceback__
        replace()
        scheduler = future.session.cluster.scheduler.schedule_with_shutdown
        scheduled = scheduler.call_args
        # Mocks retain errors through parent call histories too. Real policy
        # callbacks and the scheduler do not retain a log of completed calls.
        session.reset_mock()
        policy.reset_mock()
        scheduled.args[2](*scheduled.args[3:], **scheduled.kwargs)
        del scheduled
        assert error.__cause__ is cause
        assert error.__traceback__ is original_traceback
        actual_locations = []
        traceback = error.__traceback__
        while traceback:
            actual_locations.append((traceback.tb_frame.f_code.co_name, traceback.tb_lineno))
            traceback = traceback.tb_next
        assert actual_locations == locations
        gc.collect()
        # This test retains the preceding and current errors. Each push frame
        # retains its payload; reentrant USE also retains its setup payload.
        # Older attempts must be released without clearing these test frames.
        payloads_per_attempt = 2 if transport == 'internal_use' else 1
        assert sum(ref() is not None for ref in frames) <= 2 * payloads_per_attempt


def test_late_internal_use_success_records_physical_keyspace(helpers):
    future, connection, _host = make_fallback(helpers, RetryPolicy(), True)
    future.session.keyspace = 'ks1'
    assert future.send_request()
    assert connection.keyspace is None
    callback = connection._requests.pop(future._req_id)[0]
    future._set_final_exception(RuntimeError('done'))
    callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
    assert connection.keyspace == 'ks1'
    connection.push.assert_called_once()


def test_same_host_retry_uses_current_endpoint_for_same_node(helpers):
    session = helpers.make_session()
    old_host = helpers.host1
    pool, connection = helpers.make_owned_pool(old_host)
    session._pools = {old_host: pool}
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    query = SimpleStatement('SELECT * FROM t')
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    connection._requests.pop(1)(ServerError(0, 'original error', {}))
    current_host = move_host(old_host, DefaultEndPoint('127.0.0.9'))
    session.cluster.metadata.remove_host(old_host)
    session.cluster.metadata.add_or_return_host(current_host)
    current_pool, current_connection = helpers.make_owned_pool(current_host)
    session._pools = {current_host: current_pool}
    run_retry(future)
    assert current_host.host_id == old_host.host_id
    assert future._current_host is current_host
    current_connection.send_msg.assert_called_once()
    connection.send_msg.assert_called_once()


def test_shared_retry_error_preserves_application_frames(helpers):
    session = helpers.make_session()
    query = SimpleStatement('SELECT * FROM t')
    first = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                           query, None)
    second = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, None)
    class SharedShutdown(ConnectionShutdown):
        traceback_reads = 0

        @property
        def __traceback__(self):
            self.traceback_reads += 1
            return BaseException.__traceback__.__get__(self)

    shared = SharedShutdown('shared shutdown')
    first._set_final_exception(shared)

    def application():
        marker = object()
        try:
            assert first._event.is_set()
            first.result()
        except ConnectionShutdown:
            yield marker
        yield marker

    caller = application()
    marker = next(caller)
    second.query_plan = iter([])
    second._retry_task(False, helpers.host1, retry_error=shared)
    assert caller.gi_frame.f_locals['marker'] is marker
    assert next(caller) is marker
    assert second._final_exception is shared
    assert shared.traceback_reads == 0


@pytest.mark.parametrize('stale', [False, True])
def test_same_host_retry_rechecks_after_borrow(helpers, stale):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools = {helpers.host1: pool}
    query = SimpleStatement('SELECT * FROM t')
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY, None)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    connection._requests.pop(1)(ServerError(0, 'original error', {}))
    connection.send_msg.reset_mock()
    pool.return_connection.reset_mock()
    borrow = pool.borrow_connection.side_effect

    def changed_while_borrowing(**kwargs):
        if stale:
            result = borrow(**kwargs)
            future._page_generation += 1
            return result
        future._start_time -= 100
        raise ConnectionBusy('deadline elapsed while waiting')

    pool.borrow_connection.side_effect = changed_while_borrowing
    run_retry(future)
    connection.send_msg.assert_not_called()
    if stale:
        pool.return_connection.assert_called_once_with(connection)
        assert connection.in_flight == 0
        assert not future._is_final()
    else:
        assert isinstance(future._final_exception, OperationTimedOut)


def test_retry_retains_scheduled_generation_during_page_transition(helpers, monkeypatch):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools = {helpers.host1: pool}
    query = SimpleStatement('SELECT * FROM t')
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10)
    original = RuntimeError('original error')
    remaining = ResponseFuture._time_remaining

    def page_changes_during_retry(current):
        if current is future:
            current._page_generation += 1
        return remaining.__get__(current)

    monkeypatch.setattr(ResponseFuture, '_time_remaining', property(page_changes_during_retry))
    future._retry_task(True, helpers.host1, 0, retry_error=original)
    connection.send_msg.assert_not_called()
    pool.borrow_connection.assert_not_called()
    assert not future._is_final()


@pytest.mark.parametrize('borrow_succeeds', [False, True])
def test_next_host_retry_cannot_fail_new_page_after_borrow(helpers, borrow_succeeds):
    session = helpers.make_session()
    first_pool, first_connection = helpers.make_owned_pool(helpers.host1)
    pool, connection = helpers.make_owned_pool(helpers.host2)
    session._pools = {helpers.host1: first_pool, helpers.host2: pool}
    query = SimpleStatement('SELECT * FROM t')
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY_NEXT_HOST, None)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    first_connection._requests.pop(1)(ServerError(0, 'old page error', {}))
    borrow = pool.borrow_connection.side_effect

    def page_changes_during_borrow(**kwargs):
        future._page_generation += 1
        if borrow_succeeds:
            return borrow(**kwargs)
        raise ConnectionBusy('old retry cannot borrow')

    pool.borrow_connection.side_effect = page_changes_during_borrow
    run_retry(future)
    connection.send_msg.assert_not_called()
    assert not future._is_final()
    assert connection.in_flight == 0
    if borrow_succeeds:
        pool.return_connection.assert_called_once_with(connection)
    else:
        pool.return_connection.assert_not_called()


def test_same_host_prepare_borrow_cannot_fail_new_page(helpers):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools = {helpers.host1: pool}
    query = SimpleStatement('SELECT * FROM t')
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10)
    original = RuntimeError('old page error')
    retry_context = _RetryContext(True, helpers.host1, original, 0)
    borrow = pool.borrow_connection.side_effect
    def page_changes_during_prepare(**kwargs):
        result = borrow(**kwargs)
        future._page_generation += 1
        return result
    pool.borrow_connection.side_effect = page_changes_during_prepare
    future._reprepare(PrepareMessage(query.query_string), helpers.host1, connection, pool,
                      retry_context=retry_context, page_generation=0)
    connection.send_msg.assert_not_called()
    pool.return_connection.assert_called_once_with(connection)
    assert connection.in_flight == 0
    assert not future._is_final()


def test_stale_control_borrow_cannot_send_new_page(helpers):
    future, connection, host = make_fallback(helpers, RetryPolicy(), True)
    borrow = future._borrow_control_connection
    def page_changes_during_control_borrow(*args):
        request_id = borrow(*args)
        future._page_generation += 1
        return request_id
    future._borrow_control_connection = page_changes_during_control_borrow
    context = _RetryContext(True, host, RuntimeError('old page error'), 0)
    future._query_control_connection(retry_context=context)
    connection.push.assert_not_called()
    assert connection.in_flight == 0
    assert not future._is_final()


def test_next_host_control_exhaustion_after_deadline(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (RetryPolicy.RETRY_NEXT_HOST, None)
    future, initial_connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    initial_connection._requests.pop(future._req_id)[0](ServerError(0, 'original error', {}))
    replacement = Connection(helpers.host2.endpoint)
    replacement.is_control_connection = True
    replacement._control_connection_host = helpers.host2
    replacement.close = Mock()
    replacement.push = Mock()
    future.session.cluster.control_connection._connection = replacement
    future.session.cluster.get_control_connection_host.return_value = helpers.host2
    future.query_plan = iter([])

    def expires_while_borrowing(connection):
        future._start_time -= 100
        raise ConnectionBusy('control borrow outlasted deadline')
    future._borrow_control_connection = expires_while_borrowing
    run_retry(future)
    assert isinstance(future._final_exception, OperationTimedOut)
    replacement.push.assert_not_called()


@pytest.mark.parametrize('same_host', [False, True])
def test_control_shutdown_during_host_resolution_preserves_error(helpers, same_host):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future.timeout = None
    original = ConnectionException('original application failure')
    control = future.session.cluster.control_connection

    class ClosingControl:
        reads = 0

        @property
        def _connection(self):
            self.reads += 1
            connection.is_closed = True
            return connection if self.reads == 1 else None

        def __getattr__(self, name):
            return getattr(control, name)

    future.session.cluster.control_connection = ClosingControl()
    future.session.cluster.get_control_connection_host.return_value = None
    future.query_plan = iter([])
    context = _RetryContext(same_host, host, original, future._page_generation)
    if same_host:
        future._retry_same_host(context)
    else:
        future.send_request(retry_context=context)
    assert future._final_exception is original
    connection.push.assert_not_called()


@pytest.mark.parametrize('same_host', [None, False, True])
def test_control_binding_conflict_preserves_retry_error(helpers, same_host):
    future, connection, host = make_fallback(helpers, RetryPolicy(), True)
    future.session.keyspace = 'ks1'
    control = future.session.cluster.control_connection
    other_session = helpers.make_session()
    other_session.keyspace = 'ks2'
    assert control._attach_application_session('ks2', other_session) is None
    original = ConnectionException('original application failure')
    context = None if same_host is None else _RetryContext(
        same_host, host if same_host else helpers.host2, original, 0)
    future.query_plan = iter([])
    future.send_request(retry_context=context)
    if context is None:
        assert isinstance(future._final_exception, InvalidRequest)
    else:
        assert future._final_exception is original
    connection.push.assert_not_called()
    assert connection.in_flight == 0
    assert not control._application_session_claims


@pytest.mark.parametrize('expired', [False, True])
@pytest.mark.parametrize('failure', ['server', 'decoder', 'unexpected'])
def test_next_host_internal_use_error_preserves_retry_error(helpers, expired, failure):
    future, connection, host = make_fallback(helpers, RetryPolicy(), True)
    future.session.keyspace = 'ks1'
    original = ConnectionException('original application failure')
    context = _RetryContext(False, helpers.host2, original, 0)
    future.query_plan = iter([])
    assert future.send_request(retry_context=context)
    callback = connection._requests.pop(future._req_id)[0]
    if expired:
        future._start_time -= 100
    if failure == 'server':
        response = ServerError(0, 'internal USE failure', {})
    elif failure == 'decoder':
        response = ValueError('internal USE decode failure')
    else:
        response = object()
    callback(response)
    if expired:
        assert isinstance(future._final_exception, OperationTimedOut)
    else:
        assert future._final_exception is original
    assert connection.push.call_count == 1
    assert connection.in_flight == 0
    assert not future._control_connection_requests
    assert not future.session.cluster.control_connection._application_internal_keyspace_changes


@pytest.mark.parametrize('marker_kind', ['application', 'internal'])
@pytest.mark.parametrize('same_host', [False, True])
@pytest.mark.parametrize('state', ['initial', 'retry', 'expired', 'stale'])
def test_application_use_retry_blocked_by_keyspace_marker(
        helpers, marker_kind, same_host, state):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (
        RetryPolicy.RETRY if same_host else RetryPolicy.RETRY_NEXT_HOST, None)
    seed, connection, host = make_fallback(helpers, policy)
    session = seed.session
    session.keyspace = 'ks1'
    query = SimpleStatement('USE ks2')
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    connection._requests.pop(future._req_id)[0](ServerError(0, 'original application error', {}))
    original = future._errors[host]
    control = session.cluster.control_connection
    if not same_host:
        connection = Connection(helpers.host2.endpoint)
        connection.is_control_connection = True
        connection._control_connection_host = helpers.host2
        connection.close = Mock()
        connection.push = Mock()
        control._connection = connection
        session.cluster.get_control_connection_host.return_value = helpers.host2
    if marker_kind == 'application':
        other_session = session
        other_query = SimpleStatement('USE ks3')
    else:
        other_session = helpers.make_session()
        other_session.cluster = session.cluster
        other_session._pools = {}
        other_session.keyspace = 'ks1'
        other_query = SimpleStatement('SELECT * FROM ks1.t')
    other = ResponseFuture(other_session, QueryMessage(other_query.query_string, ConsistencyLevel.ONE),
                           other_query, 10)
    assert other.send_request()
    active_marker = control._application_keyspace_change
    internal_markers = dict(control._application_internal_keyspace_changes)
    other_request = connection._requests[other._req_id]
    sends = connection.push.call_count
    if state != 'initial':
        if state == 'expired':
            future._start_time -= 100
        elif state == 'stale':
            future._page_generation += 1
        run_retry(future)
        if state == 'expired':
            assert isinstance(future._final_exception, OperationTimedOut)
        elif state == 'stale':
            assert not future._is_final()
        else:
            assert future._final_exception is original
    else:
        initial = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                                 query, 10)
        assert initial.send_request()
        assert isinstance(initial._final_exception, InvalidRequest)
    assert connection.push.call_count == sends
    assert connection._requests[other._req_id] is other_request
    assert connection.in_flight == 1
    assert control._application_keyspace_change is active_marker
    assert control._application_internal_keyspace_changes == internal_markers
    assert not other._is_final()


@pytest.mark.parametrize('terminal_path', ['same_host', 'next_host', 'prepare'])
@pytest.mark.parametrize('completion', ['current', 'other_success', 'next_page'])
def test_retry_error_finalization_keeps_admitting_page(helpers, monkeypatch, terminal_path, completion):
    session = helpers.make_session()
    pool_a, conn_a = helpers.make_owned_pool(helpers.host1)
    pool_b, conn_b = helpers.make_owned_pool(helpers.host2, request_id=2)
    session._pools = {helpers.host1: pool_a, helpers.host2: pool_b}
    session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Disabled
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = (
        RetryPolicy.RETRY_NEXT_HOST if terminal_path == 'next_host' else RetryPolicy.RETRY, None)
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    future = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                            query, 10, retry_policy=policy)
    assert future.send_request()
    first_callback = conn_a._requests.pop(1)
    assert future.send_request(is_speculative=True)
    speculative_callback = conn_b._requests.pop(2)
    first_callback(ServerError(0, 'old page error', {}))
    original = future._errors[helpers.host1]
    context = _RetryContext(terminal_path != 'next_host', helpers.host1, original, 0)
    pool_a.borrow_connection.side_effect = ConnectionBusy('same host unavailable')
    errback = Mock()
    future.add_errback(errback)
    finalize = future._set_final_exception
    observed = []
    watched_timers = []

    def interleave_before_finalization(response, *args, **kwargs):
        assert response is original
        if completion != 'current':
            completed_timer = future._timer
            speculative_callback(make_page_response(helpers, 1, b'next page'))
            assert future._is_final()
            completed_timer.cancel.assert_called_once()
            if completion == 'next_page':
                session.cluster._default_load_balancing_policy.make_query_plan.return_value = [helpers.host2]
                future.start_fetching_next_page()
                assert future._page_generation == 1
                assert not future._is_final()
                observed.append(conn_b._requests[2])
            watched_timer = (future._timer if completion == 'next_page'
                             else completed_timer)
            watched_timers.append(watched_timer)
            watched_timer.cancel.reset_mock()
        finalize(response, *args, **kwargs)

    monkeypatch.setattr(future, '_set_final_exception', interleave_before_finalization)
    if terminal_path in ('same_host', 'next_host'):
        run_retry(future)
    else:
        future._retry_after_prepare_failure(False, context)
    monkeypatch.setattr(future, '_set_final_exception', finalize)
    if completion == 'current':
        assert future._final_exception is original
        errback.assert_called_once_with(original)
    else:
        assert future._final_exception is None
        errback.assert_not_called()
        watched_timers[0].cancel.assert_not_called()
        if completion == 'next_page':
            assert not future._event.is_set()
            assert conn_b._requests[2] is observed[0]
            assert conn_b.in_flight == 1
            conn_b._requests.pop(2)(make_page_response(helpers, 2))
            assert future._event.is_set()
            assert future.result().current_rows == [(['v'], [(2,)])]
            assert conn_b.in_flight == 0
        else:
            assert future._event.is_set()
            assert future.result().current_rows == [(['v'], [(1,)])]


@pytest.mark.parametrize('transport', ['pool', 'control', 'internal_use'])
@pytest.mark.parametrize('state', ['expired', 'stale', 'completed'])
def test_retry_admission_rejects_completed_borrow(helpers, transport, state):
    future, connection, host = make_fallback(helpers, RetryPolicy(), True)
    if transport == 'internal_use':
        future.session.keyspace = 'ks1'
    original = RuntimeError('original application error')
    context = _RetryContext(True, host, original, future._page_generation)
    if transport == 'pool':
        pool, connection = helpers.make_owned_pool(host)
        future.session._pools[host] = pool
        borrow = pool.borrow_connection.side_effect
    else:
        borrow = future._borrow_control_connection

    def completed_while_borrowing(*args, **kwargs):
        result = borrow(*args, **kwargs)
        if state == 'stale':
            future._page_generation += 1
        elif state == 'completed':
            future._set_final_result(None)
        else:
            # The timer has not run. Borrowing still succeeded after deadline.
            future._start_time -= 100
        return result

    if transport == 'pool':
        pool.borrow_connection.side_effect = completed_while_borrowing
        future._query(host, retry_context=context)
        connection.send_msg.assert_not_called()
        pool.return_connection.assert_called_once_with(connection)
    else:
        future._borrow_control_connection = completed_while_borrowing
        future._query_control_connection(retry_context=context)
        connection.push.assert_not_called()
        assert not connection.is_defunct
        control = future.session.cluster.control_connection
        assert not control._application_internal_keyspace_changes
        assert not control._application_session_claims
        assert control._application_requests_in_flight == 0
        assert not future._control_connection_requests
    assert connection.in_flight == 0
    assert not connection._requests
    if state == 'stale':
        assert not future._is_final()
    elif state == 'completed':
        assert future._final_exception is None
        assert future._final_result is None
    else:
        assert future._event.is_set()
        assert isinstance(future._final_exception, OperationTimedOut)


@pytest.mark.parametrize('internal', ['use', 'prepare'])
def test_next_host_internal_error_continues_permitted_plan(helpers, internal):
    future, control_socket, control_host = make_fallback(helpers, RetryPolicy(), True)
    future.session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    original = RuntimeError('original application error')
    # The first coordinator is excluded; the current internal operation belongs
    # to the second. A third usable destination appears before setup completes.
    third_host = helpers.make_host('ip3')
    future.session.cluster.metadata.add_or_return_host(third_host)
    third_pool, third_connection = helpers.make_owned_pool(third_host)
    future.session._pools[third_host] = third_pool
    context = _RetryContext(False, helpers.host2, original, future._page_generation)
    future.query_plan = iter([])
    if internal == 'use':
        future.session.keyspace = 'ks1'
        assert future._query_control_connection(retry_context=context) is not None
        callback = control_socket._requests.pop(future._req_id)[0]
    else:
        pool, connection = helpers.make_owned_pool(control_host)
        future.session._pools[control_host] = pool
        future._reprepare(PrepareMessage('SELECT * FROM ks.t'), control_host,
                          connection, pool, retry_context=context)
        callback = connection._requests.pop(1)
    future.query_plan = iter([helpers.host2, third_host])
    callback(ServerError(0, 'internal setup failed', {}))
    third_connection.send_msg.assert_called_once()
    assert future._current_host is third_host
    assert future._final_exception is None
    assert future._query_retries == 0
    # Internal failures do not become new application policy decisions.
    future._retry_policy = Mock(spec=RetryPolicy)
    third_connection._requests.pop(1)(Mock(spec=ResultMessage, kind=1,
                                         trace_id=None, warnings=None, custom_payload=None))
    assert future._is_final()
    future._retry_policy.on_request_error.assert_not_called()


@pytest.mark.parametrize('recovery', ['direct', 'prepare', 'use'])
def test_overlapping_retries_keep_effective_consistency(helpers, recovery):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.side_effect = [
        (RetryPolicy.RETRY, ConsistencyLevel.LOCAL_QUORUM, 0.5),
        (RetryPolicy.RETRY, ConsistencyLevel.ONE, 0.1),
        (RetryPolicy.RETRY, None),
    ]
    future, connection, host = make_fallback(helpers, policy, True)
    future.session.cluster.protocol_version = ProtocolVersion.V4
    future.session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    other = helpers.host2
    pool, pooled = helpers.make_owned_pool(other)
    if recovery == 'prepare':
        qid = b'consistency-query'
        future.message = ExecuteMessage(qid, [], ConsistencyLevel.QUORUM)
        prepared = Mock(query_id=qid, query_string='SELECT * FROM ks.t', keyspace=None,
                        result_metadata=[], result_metadata_id=None)
        future.prepared_statement = prepared
        future.session.cluster._prepared_statements = {qid: prepared}
    # Independent application failures select different consistencies before
    # either delayed attempt runs.
    future._handle_request_error(ConnectionException('first'), host)
    first = future.session.cluster.scheduler.schedule_with_shutdown.call_args
    future._handle_request_error(ConnectionException('second'), other)
    second = future.session.cluster.scheduler.schedule_with_shutdown.call_args
    assert first.args[0] == 0.5 and second.args[0] == 0.1
    if recovery == 'use':
        future.session.keyspace = 'ks1'
    sent = []
    send = connection.send_msg

    def capture(message, *args, **kwargs):
        sent.append(message)
        return send(message, *args, **kwargs)

    connection.send_msg = capture
    first.args[2](*first.args[3:], **first.kwargs)
    if recovery == 'use':
        callback = connection._requests.pop(future._req_id)[0]
        callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
    elif recovery == 'prepare':
        connection._requests.pop(future._req_id)[0](PreparedQueryNotFound(0x2500, 'not prepared', qid))
        connection._requests.pop(future._req_id)[0](Mock(
            spec=ResultMessage, kind=RESULT_KIND_PREPARED, query_id=qid,
            bind_metadata=[], column_metadata=[], result_metadata_id=None))
    assert sent[-1].consistency_level == ConsistencyLevel.LOCAL_QUORUM
    first_message = sent[-1]
    first_request_id = future._req_id
    future.session._pools[other] = pool
    second.args[2](*second.args[3:], **second.kwargs)
    assert pooled.send_msg.call_args.args[0].consistency_level == ConsistencyLevel.ONE
    assert first_message.consistency_level == ConsistencyLevel.LOCAL_QUORUM
    # A later application error also reaches policy with this attempt's level.
    schedules = future.session.cluster.scheduler.schedule_with_shutdown.call_count
    connection._requests.pop(first_request_id)[0](ServerError(0, 'first attempt failed', {}))
    assert policy.on_request_error.call_args.args[1] == ConsistencyLevel.LOCAL_QUORUM
    assert future.session.cluster.scheduler.schedule_with_shutdown.call_count == schedules + 1
    del future.session._pools[other]
    sends = len(sent)
    run_retry(future)
    assert len(sent) == sends + 1
    assert sent[-1] is not first_message
    assert sent[-1].consistency_level == ConsistencyLevel.LOCAL_QUORUM


@pytest.mark.parametrize('decision', [RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST,
                                     RetryPolicy.RETHROW, RetryPolicy.IGNORE])
@pytest.mark.parametrize('stage', ['policy', 'terminal'])
def test_policy_callback_cannot_apply_decision_to_new_page(helpers, monkeypatch, decision, stage):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy), True)
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)[0]
    timer = future._timer
    timer.cancel.reset_mock()

    def page_changes_during_policy(*args, **kwargs):
        future._page_generation += 1
        return decision, ConsistencyLevel.LOCAL_QUORUM

    if stage == 'policy':
        future._retry_policy.on_request_error.side_effect = page_changes_during_policy
    else:
        future._retry_policy.on_request_error.return_value = decision, ConsistencyLevel.LOCAL_QUORUM
        method = ('_retry' if decision in (RetryPolicy.RETRY, RetryPolicy.RETRY_NEXT_HOST)
                  else '_set_final_exception' if decision == RetryPolicy.RETHROW
                  else '_set_final_result')
        original = getattr(future, method)

        def page_changes_before_terminal(*args, **kwargs):
            future._page_generation += 1
            return original(*args, **kwargs)

        monkeypatch.setattr(future, method, page_changes_before_terminal)
    callback(ServerError(0, 'old page application error', {}))
    assert not future._is_final()
    assert not future._event.is_set()
    timer.cancel.assert_not_called()
    future.session.cluster.scheduler.schedule_with_shutdown.assert_not_called()
    assert connection.push.call_count == 1


@pytest.mark.parametrize('failure', ['server', 'connection'])
def test_internal_prepare_retry_needs_no_consistency_field(helpers, failure):
    future, (first, second), _ = helpers.make_failed_push_future(RetryPolicy())
    future.query = None  # Session.prepare has no application statement.
    future.message = PrepareMessage('SELECT * FROM ks.t')
    first.push.side_effect = None
    assert future.send_request()
    callback = next(iter(first._requests.values()))[0]
    response = (ServerError(0, 'PREPARE server error', {}) if failure == 'server'
                else ConnectionShutdown('PREPARE connection closed'))
    callback(response)
    assert future._final_exception is None
    run_retry(future)
    second.push.assert_called_once()
    assert future._current_host is helpers.host2
    assert not hasattr(future.message, 'consistency_level')


def test_old_send_return_cannot_replace_next_page_stream(helpers, monkeypatch):
    session = helpers.make_owned_pool_session(helpers.host1)
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools[helpers.host1] = pool
    future = helpers.make_response_future(session)
    query = future._query

    def next_page_before_return(*args, **kwargs):
        old_id = query(*args, **kwargs)
        future._page_generation += 1
        connection.in_flight += 1
        pool.borrow_connection.side_effect = None
        pool.borrow_connection.return_value = connection, 2
        assert query(helpers.host1) == 2
        return old_id

    monkeypatch.setattr(future, '_query', next_page_before_return)
    assert future.send_request()
    assert future._req_id == 2
    future._on_timeout()
    assert 2 in connection.orphaned_request_ids
    assert 1 in connection._requests


@pytest.mark.parametrize('same_host', [False, True])
def test_retry_checks_selected_socket_instead_of_stale_host(helpers, same_host):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    connection._control_connection_host = host if same_host else helpers.host2
    future.session.cluster.get_control_connection_host.return_value = (
        helpers.host2 if same_host else host)
    future.query_plan = iter([])
    error = ConnectionException('original application error')
    future._retry_task(same_host, host, 0, retry_error=error)
    connection.push.assert_called_once()
    assert future._current_host is (host if same_host else helpers.host2)
    assert future._final_exception is None


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('new_page', [False, True])
def test_raised_send_policy_exception_keeps_admitting_page(helpers, transport, new_page):
    policy = Mock(spec=RetryPolicy)
    future, connection, host = make_fallback(helpers, policy)
    if transport == 'pool':
        pool, connection = helpers.make_owned_pool(host)
        future.session._pools[host] = pool
        connection.send_msg.side_effect = ConnectionSendError('partially queued')
    else:
        connection.push.side_effect = OSError('partially queued')
    error = ValueError('custom policy failed')
    timer = future._timer
    timer.cancel.reset_mock()

    def decide(*args, **kwargs):
        if new_page:
            future._page_generation += 1
        raise error

    policy.on_request_error.side_effect = decide
    assert future.send_request()
    if new_page:
        assert future._final_exception is None
        timer.cancel.assert_not_called()
        assert not future._event.is_set()
    else:
        assert future._final_exception is error
        timer.cancel.assert_called_once()


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('recovery', ['direct', 'prepare'])
def test_initial_and_speculative_errors_keep_sent_consistency(helpers, transport, recovery):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.side_effect = [
        (RetryPolicy.RETRY, ConsistencyLevel.ONE),
        (RetryPolicy.RETRY, None),
    ]
    future, connection, host = make_fallback(helpers, policy)
    if recovery == 'prepare':
        qid = b'initial-consistency'
        future.session.cluster.protocol_version = ProtocolVersion.V4
        future.message = ExecuteMessage(qid, [], ConsistencyLevel.QUORUM)
        future.prepared_statement = Mock(
            query_id=qid, query_string='SELECT * FROM ks.t', keyspace=None,
            result_metadata=[], result_metadata_id=None)
        future.session.cluster._prepared_statements = {qid: future.prepared_statement}
        future.session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    if transport == 'pool':
        pool, connection = helpers.make_owned_pool(host)
        future.session._pools[host] = pool
    assert future.send_request()
    first_callback = connection._requests.pop(future._req_id)
    if isinstance(first_callback, tuple):
        first_callback = first_callback[0]
    other_pool, other_connection = helpers.make_owned_pool(helpers.host2)
    future.session._pools[helpers.host2] = other_pool
    assert future._query(helpers.host2, is_speculative=True) == 1
    second_callback = other_connection._requests.pop(1)
    first_callback(ServerError(0, 'first failure', {}))
    first_retry = future.session.cluster.scheduler.schedule_with_shutdown.call_args
    if recovery == 'prepare':
        second_callback(PreparedQueryNotFound(0x2500, 'not prepared', qid))
        other_connection._requests.pop(1)(Mock(
            spec=ResultMessage, kind=RESULT_KIND_PREPARED, query_id=qid,
            bind_metadata=[], column_metadata=[], result_metadata_id=None))
        assert other_connection.send_msg.call_args.args[0].consistency_level == ConsistencyLevel.QUORUM
        second_callback = other_connection._requests.pop(1)
    second_callback(ServerError(0, 'speculative failure', {}))
    second_retry = future.session.cluster.scheduler.schedule_with_shutdown.call_args
    assert [call.args[1] for call in policy.on_request_error.call_args_list] == [
        ConsistencyLevel.QUORUM, ConsistencyLevel.QUORUM]
    assert first_retry.kwargs['retry_message'].consistency_level == ConsistencyLevel.ONE
    assert second_retry.kwargs['retry_message'].consistency_level == ConsistencyLevel.QUORUM


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_prepare_resend_rejects_page_change_during_borrow(helpers, monkeypatch, transport):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    pool = None
    if transport == 'pool':
        pool, connection = helpers.make_owned_pool(host)
        future.session._pools[host] = pool
        connection.in_flight = 1  # outstanding internal PREPARE
        borrow = pool.borrow_connection.side_effect

        def advance(**kwargs):
            result = borrow(**kwargs)
            future._page_generation += 1
            future.message.paging_state = b'next page'
            return result

        pool.borrow_connection.side_effect = advance
    else:
        borrow = future._borrow_control_connection

        def advance(*args, **kwargs):
            result = borrow(*args, **kwargs)
            future._page_generation += 1
            future.message.paging_state = b'next page'
            return result

        monkeypatch.setattr(future, '_borrow_control_connection', advance)
    response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED,
                    query_id=b'q', bind_metadata=[], column_metadata=[],
                    result_metadata_id=None)
    future._execute_after_prepare(host, connection, pool, response,
                                  is_speculative=True, page_generation=0)
    if transport == 'pool':
        connection.send_msg.assert_not_called()
    else:
        connection.push.assert_not_called()
        assert not future._control_connection_requests
    assert connection.in_flight == 0
    assert not future._is_final()


@pytest.mark.parametrize('same_host', [False, True])
def test_prepare_decode_exception_preserves_policy_destination(helpers, same_host):
    policy = Mock(spec=RetryPolicy)
    future, connection, host = make_fallback(helpers, policy)
    error = ConnectionException('original application error')
    context = _RetryContext(same_host, host, error, 0)
    pool, other = helpers.make_owned_pool(helpers.host2)
    future.session._pools[helpers.host2] = pool
    future.query_plan = iter([helpers.host2])
    future._execute_after_prepare(host, connection, None, ValueError('decode failed'),
                                  retry_context=context, page_generation=0)
    if same_host:
        assert future._final_exception is error
        other.send_msg.assert_not_called()
    else:
        other.send_msg.assert_called_once()
        assert future._final_exception is None
        assert future._current_host is helpers.host2
    policy.on_request_error.assert_not_called()


@pytest.mark.parametrize('replacement_kind', ['eligible', 'same_socket', 'excluded_host'])
def test_prepare_execute_failure_can_use_replacement_control_socket(helpers, replacement_kind):
    future, old, original_host = make_fallback(helpers, Mock(spec=RetryPolicy))
    old._control_connection_host = helpers.host2
    old.is_closed = True
    third = helpers.make_host('127.0.0.3')
    future.session.cluster.metadata.add_or_return_host(third)
    replacement = Connection(third.endpoint)
    replacement.is_control_connection = True
    replacement._control_connection_host = (
        original_host if replacement_kind == 'excluded_host' else third)
    replacement.close = Mock()
    replacement.push = Mock()
    future.session.cluster.control_connection._connection = (
        old if replacement_kind == 'same_socket' else replacement)
    future.session.cluster.get_control_connection_host.return_value = third
    error = ConnectionException('original application error')
    context = _RetryContext(False, original_host, error, 0)
    future.query_plan = iter([])
    response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED,
                    query_id=b'q', bind_metadata=[], column_metadata=[],
                    result_metadata_id=None)
    future._execute_after_prepare(helpers.host2, old, None, response,
                                  retry_context=context, page_generation=0)
    old.push.assert_not_called()
    if replacement_kind == 'eligible':
        replacement.push.assert_called_once()
        assert future._current_host is third
        assert future._final_exception is None
    else:
        replacement.push.assert_not_called()
        assert future._final_exception is error


def test_next_page_preserves_admitted_message_snapshot(helpers):
    session = helpers.make_owned_pool_session(helpers.host1)
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools[helpers.host1] = pool
    future = helpers.make_response_future(session)
    assert future.send_request()
    first_message = future.message
    first_callback = connection._requests.pop(1)
    first_callback(helpers.make_mock_response(['value'], [(1,)]))
    future._paging_state = b'next page'
    pool.borrow_connection.side_effect = None
    pool.borrow_connection.return_value = connection, 2
    future.start_fetching_next_page()
    assert first_message.paging_state is None
    assert future.message is not first_message
    assert future.message.paging_state == b'next page'
    assert connection.send_msg.call_args.args[0] is future.message


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_expired_admission_cleanup_cannot_timeout_new_page(helpers, monkeypatch, transport):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future._start_time -= 100
    if transport == 'pool':
        pool, connection = helpers.make_owned_pool(host)
        future.session._pools[host] = pool
        release = pool.return_connection.side_effect

        def release_and_advance(*args, **kwargs):
            release(*args, **kwargs)
            future._page_generation += 1
            future._timeout_before_send = False

        pool.return_connection.side_effect = release_and_advance
    else:
        future.query_plan = iter([])
        release = future._release_control_connection_request

        def release_and_advance(*args, **kwargs):
            release(*args, **kwargs)
            future._page_generation += 1
            future._timeout_before_send = False

        monkeypatch.setattr(future, '_release_control_connection_request', release_and_advance)
    timeout = Mock()
    monkeypatch.setattr(future, '_on_timeout', timeout)
    assert future.send_request()
    timeout.assert_not_called()
    assert not future._is_final()
    assert connection.in_flight == 0


def test_public_prepare_next_host_cannot_return_to_control_host(helpers):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY_NEXT_HOST, None
    future, connection, host = make_fallback(helpers, policy)
    future.query = None
    future.message = PrepareMessage('SELECT * FROM ks.t')
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)[0]
    callback(ServerError(0, 'public PREPARE failed', {}))
    original = future._errors[host]
    run_retry(future)
    assert connection.push.call_count == 1
    assert future._final_exception is original
    assert policy.on_request_error.call_count == 1


@pytest.mark.parametrize('internal', [False, True])
def test_prepare_pool_admission_honors_retained_destination(helpers, internal):
    future, _control, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    selected = helpers.host2 if internal else host
    pool, connection = helpers.make_owned_pool(selected)
    future.session._pools[selected] = pool
    context = _RetryContext(False, host, RuntimeError('original failure'), 0)
    sent = future._query(selected, PrepareMessage('SELECT * FROM ks.t'),
                         cb=Mock() if internal else None, retry_context=context)
    if internal:
        assert sent == 1
        connection.send_msg.assert_called_once()
    else:
        assert sent is None
        pool.borrow_connection.assert_not_called()
        connection.send_msg.assert_not_called()


@pytest.mark.parametrize('saved_error', [False, True])
def test_prepare_id_mismatch_preserves_same_host_error(helpers, saved_error):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future.prepared_statement = Mock(query_id=b'expected')
    original = RuntimeError('original application failure')
    context = _RetryContext(True, host, original, 0) if saved_error else None
    response = Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED,
                    query_id=b'different', bind_metadata=[], column_metadata=[],
                    result_metadata_id=None)
    future._execute_after_prepare(host, connection, None, response,
                                  retry_context=context, page_generation=0)
    if saved_error:
        assert future._final_exception is original
    else:
        assert isinstance(future._final_exception, DriverException)
        assert 'ID mismatch' in str(future._final_exception)
    future.prepared_statement.update_result_metadata.assert_not_called()
    connection.push.assert_not_called()


@pytest.mark.parametrize('state', ['completed', 'stale', 'expired'])
def test_application_use_admission_refusal_keeps_control_socket(helpers, state):
    future, connection, _host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future.message = QueryMessage('USE ks2', ConsistencyLevel.ONE)
    future.query = SimpleStatement('USE ks2')
    borrow = future._borrow_control_connection

    def change_before_admission(*args, **kwargs):
        result = borrow(*args, **kwargs)
        if state == 'completed':
            future._set_final_result(None)
        elif state == 'stale':
            future._page_generation += 1
        else:
            future._start_time -= 100
        return result

    future._borrow_control_connection = change_before_admission
    future._query_control_connection()
    connection.push.assert_not_called()
    assert not connection.is_defunct
    assert connection.in_flight == 0
    control = future.session.cluster.control_connection
    assert control._application_keyspace_change is None
    assert not control._application_session_claims
    assert control._application_requests_in_flight == 0


def test_next_page_plan_is_not_published_to_completed_page(helpers, monkeypatch):
    session = helpers.make_owned_pool_session(helpers.host1)
    first_pool, first = helpers.make_owned_pool(helpers.host1)
    next_pool, next_connection = helpers.make_owned_pool(helpers.host2, request_id=2)
    session._pools = {helpers.host1: first_pool, helpers.host2: next_pool}
    session.cluster.allow_control_connection_query_fallback = ControlConnectionQueryFallback.Disabled
    future = helpers.make_response_future(session)
    assert future.send_request()
    response = make_page_response(helpers, 1, b'next page')
    response.column_names = ['value']
    first._requests.pop(1)(response)
    make_plan = future._make_query_plan

    def completed_page_send_during_plan_build():
        plan = make_plan()
        future.send_request(error_no_hosts=False, is_speculative=True,
                            page_generation=0)
        return plan

    monkeypatch.setattr(future, '_make_query_plan', completed_page_send_during_plan_build)
    session.cluster._default_load_balancing_policy.make_query_plan.return_value = [helpers.host2]
    future.start_fetching_next_page()
    next_connection.send_msg.assert_called_once()
    assert future._req_id == 2
    assert future._final_exception is None


@pytest.mark.parametrize('replacement', ['pool', 'control', 'none'])
def test_unsent_application_after_use_tries_same_host_replacement(helpers, replacement):
    future, old, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future.session.keyspace = 'ks1'
    original = RuntimeError('original application failure')
    future._retry_task(True, host, 0, retry_error=original)
    assert old.push.call_count == 1  # internal USE
    callback = old._requests.pop(future._req_id)[0]
    old.is_closed = True
    if replacement == 'pool':
        pool, current = helpers.make_owned_pool(host)
        future.session._pools[host] = pool
    elif replacement == 'control':
        current = Connection(host.endpoint)
        current.is_control_connection = True
        current._control_connection_host = host
        current.keyspace = 'ks1'
        current.close = Mock()
        current.push = Mock()
        future.session.cluster.control_connection._connection = current
    callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                  new_keyspace='ks1'))
    assert old.push.call_count == 1
    if replacement == 'none':
        assert future._final_exception is original
    else:
        assert future._final_exception is None
        assert future._current_host is host
        if replacement == 'pool':
            current.send_msg.assert_called_once()
        else:
            current.push.assert_called_once()


@pytest.mark.parametrize('mode', ['none', 'next', 'same'])
@pytest.mark.parametrize('failure', ['send', 'busy', 'capacity', 'server', 'decode', 'connection'])
def test_nested_prepare_after_use_keeps_application_continuation(helpers, mode, failure):
    future, old, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future.session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    future.session.keyspace = 'ks1'
    application = ExecuteMessage(b'query-id', [], ConsistencyLevel.LOCAL_QUORUM)
    future.message = application
    original = RuntimeError('original application failure')
    context = None if mode == 'none' else _RetryContext(
        mode == 'same', host if mode == 'same' else helpers.host2, original, 0, application)
    future._reprepare(PrepareMessage('SELECT * FROM ks1.t'), host, old, None,
                      query_id=b'query-id', retry_context=context, message=application)
    callback = old._requests.pop(future._req_id)[0]
    future.message = QueryMessage('SELECT changed_defaults', ConsistencyLevel.ONE)
    replacement = Connection(host.endpoint)
    replacement.is_control_connection = True
    replacement._control_connection_host = host
    replacement.keyspace = 'ks1'
    replacement.close = Mock()
    replacement.push = Mock()
    replacement.send_msg = Mock(wraps=replacement.send_msg)
    future.session.cluster.control_connection._connection = replacement
    future.query_plan = iter([])
    if failure in ('send', 'busy', 'capacity'):
        if failure == 'send':
            old.is_closed = True
        else:
            borrow = future._borrow_control_connection

            def refuse_old_connection(connection):
                if connection is old:
                    error_type = ConnectionBusy if failure == 'busy' else NoConnectionsAvailable
                    raise error_type('PREPARE cannot borrow the old socket')
                return borrow(connection)

            future._borrow_control_connection = refuse_old_connection
        response = Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                        new_keyspace='ks1')
    elif failure == 'server':
        response = ServerError(0, 'internal USE failed', {})
    elif failure == 'decode':
        response = ValueError('decode failed')
    else:
        response = ConnectionException('USE connection lost')
    callback(response)
    if mode == 'same':
        assert future._final_exception is original
        replacement.push.assert_not_called()
    elif mode == 'none' and failure in ('server', 'decode'):
        expected = response.to_exception() if failure == 'server' else response
        assert type(future._final_exception) is type(expected)
        assert future._final_exception.args == expected.args
        replacement.push.assert_not_called()
    else:
        replacement.push.assert_called_once()
        assert replacement.send_msg.call_args.args[0] is application
        assert not future._is_final()
        replacement._requests.pop(future._req_id)[0](Mock(
            spec=ResultMessage, kind=1, trace_id=None, warnings=None, custom_payload=None))
        assert future._is_final()
        assert future._final_exception is None
    assert old.push.call_count == 1
    if failure in ('busy', 'capacity'):
        error_type = ConnectionBusy if failure == 'busy' else NoConnectionsAvailable
        assert isinstance(future._errors[host], error_type)
    assert old.in_flight == replacement.in_flight == 0
    control = future.session.cluster.control_connection
    assert control._application_requests_in_flight == 0
    assert not control._application_internal_keyspace_changes
    assert not control._application_session_claims
    assert future._query_retries == 0
    future._retry_policy.on_request_error.assert_not_called()


@pytest.mark.parametrize('mode', ['none', 'next', 'same'])
@pytest.mark.parametrize('failure', ['send', 'server', 'connection'])
@pytest.mark.parametrize('expired', [False, True])
def test_nested_prepare_submission_after_shutdown_completes(helpers, mode, failure, expired):
    future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
    future.timeout = None
    future.session.keyspace = 'ks1'
    future.session.submit.side_effect = lambda *args, **kwargs: Session.submit(
        future.session, *args, **kwargs)
    original = RuntimeError('original application failure')
    application = ExecuteMessage(b'query-id', [], ConsistencyLevel.LOCAL_QUORUM)
    context = None if mode == 'none' else _RetryContext(
        mode == 'same', host if mode == 'same' else helpers.host2, original, 0, application)
    future._reprepare(PrepareMessage('SELECT * FROM ks1.t'), host, connection, None,
                      retry_context=context, message=application)
    callback = connection._requests.pop(future._req_id)[0]
    future.session.is_shutdown = True
    if expired:
        future.timeout = -1
    if failure == 'send':
        connection.is_closed = True
        response = Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                        new_keyspace='ks1')
    elif failure == 'server':
        response = ServerError(0, 'internal USE failed', {})
    else:
        response = ConnectionException('USE connection lost')
    callback(response)
    assert future._event.is_set(), 'shutdown dropped the PREPARE continuation'
    if mode != 'none' and expired:
        assert isinstance(future._final_exception, OperationTimedOut)
    elif mode != 'none':
        assert future._final_exception is original
    elif failure == 'server':
        assert isinstance(future._final_exception, type(response.to_exception()))
    elif expired:
        assert isinstance(future._final_exception, OperationTimedOut)
    else:
        assert isinstance(future._final_exception, ConnectionShutdown)
    assert connection.in_flight == 0
    assert connection.push.call_count == 1
    control = future.session.cluster.control_connection
    assert control._application_requests_in_flight == 0
    assert not control._application_internal_keyspace_changes
    assert not control._application_session_claims
    future.session.cluster.executor.submit.assert_not_called()
    future._retry_policy.on_request_error.assert_not_called()


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('has_retry', [False, True])
@pytest.mark.parametrize('rejection', ['shutdown', 'executor'])
@pytest.mark.parametrize('stale', [False, True])
def test_reprepare_rejected_submission_releases_captured_attempt(
        helpers, transport, has_retry, rejection, stale):
    if transport == 'control':
        future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
        pool = None
    else:
        host = helpers.host1
        session = helpers.make_owned_pool_session(host)
        pool, connection = helpers.make_owned_pool(host)
        session._pools[host] = pool
        future = helpers.make_response_future(session)
    future.timeout = None
    original = RuntimeError('original application failure')
    context = _RetryContext(True, host, original, 0, future.message) if has_retry else None
    future._reprepare(PrepareMessage('SELECT * FROM t'), host, connection, pool,
                      retry_context=context)
    callback = connection._requests.pop(future._req_id)
    callback = callback[0] if isinstance(callback, tuple) else callback
    if rejection == 'shutdown':
        future.session.is_shutdown = True
        future.session.submit.side_effect = lambda *args, **kwargs: Session.submit(
            future.session, *args, **kwargs)
    else:
        future.session.submit.side_effect = RuntimeError('executor stopped during submission')
    if stale:
        future._page_generation += 1
    response = ServerError(0, 'internal PREPARE failed', {})
    callback(response)
    assert connection.in_flight == 0
    if pool is not None:
        pool.return_connection.assert_called_once_with(connection)
        connection.send_msg.assert_called_once()
    else:
        connection.push.assert_called_once()
        assert future.session.cluster.control_connection._application_requests_in_flight == 0
    if stale:
        assert not future._event.is_set()
        assert future._final_exception is None
        assert not future._errors
    else:
        assert future._event.is_set()
        assert isinstance(future._errors[host], type(response.to_exception()))
        if has_retry:
            assert future._final_exception is original
        else:
            assert isinstance(future._final_exception, type(response.to_exception()))


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('left_queued', [False, True])
def test_reprepare_enqueue_before_submit_raises_has_one_owner(helpers, monkeypatch,
                                                            transport, left_queued):
    if transport == 'control':
        future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
        pool = None
    else:
        host = helpers.host1
        session = helpers.make_owned_pool_session(host)
        pool, connection = helpers.make_owned_pool(host)
        session._pools[host] = pool
        future = helpers.make_response_future(session)
    future.timeout = None
    original = RuntimeError('original application failure')
    context = _RetryContext(True, host, original, 0, future.message)
    future._execute_after_prepare = Mock(wraps=future._execute_after_prepare)
    executor = ThreadPoolExecutor(max_workers=2)
    entered, release = threading.Event(), threading.Event()

    def busy_worker():
        entered.set()
        assert release.wait(5), 'busy worker was not released'

    blocker = executor.submit(busy_worker)
    adjust = executor._adjust_thread_count
    try:
        assert entered.wait(5), 'executor worker did not start'
        future.session.cluster.executor = executor
        future.session.submit.side_effect = lambda *args, **kwargs: Session.submit(
            future.session, *args, **kwargs)
        future._reprepare(PrepareMessage('SELECT * FROM t'), host, connection, pool,
                          retry_context=context)
        callback = connection._requests.pop(future._req_id)
        callback = callback[0] if isinstance(callback, tuple) else callback

        def fail_after_enqueue():
            if not left_queued:
                assert future._event.wait(5), 'queued continuation did not execute'
            raise RuntimeError('cannot start another executor worker')

        monkeypatch.setattr(executor, '_adjust_thread_count', fail_after_enqueue)
        if not left_queued:
            release.set()
        callback(ServerError(0, 'internal PREPARE failed', {}))
    finally:
        monkeypatch.setattr(executor, '_adjust_thread_count', adjust)
        release.set()
        executor.shutdown(wait=True)
    blocker.result(timeout=0)
    assert future._final_exception is original
    assert connection.in_flight == 0
    assert future._execute_after_prepare.call_count == (0 if left_queued else 1)
    if pool is not None:
        pool.return_connection.assert_called_once_with(connection)
    else:
        assert future.session.cluster.control_connection._application_requests_in_flight == 0


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('rejection', ['shutdown', 'executor'])
def test_reprepare_success_cannot_continue_after_submission_rejected(helpers, transport, rejection):
    if transport == 'control':
        future, connection, host = make_fallback(helpers, Mock(spec=RetryPolicy))
        pool = None
    else:
        host = helpers.host1
        session = helpers.make_owned_pool_session(host)
        pool, connection = helpers.make_owned_pool(host)
        session._pools[host] = pool
        future = helpers.make_response_future(session)
    future.timeout = None
    future._reprepare(PrepareMessage('SELECT * FROM t'), host, connection, pool)
    callback = connection._requests.pop(future._req_id)
    callback = callback[0] if isinstance(callback, tuple) else callback
    if rejection == 'shutdown':
        future.session.is_shutdown = True
        future.session.submit.side_effect = lambda *args, **kwargs: Session.submit(
            future.session, *args, **kwargs)
    else:
        future.session.submit.side_effect = RuntimeError('executor stopped')
    callback(Mock(spec=ResultMessage, kind=RESULT_KIND_PREPARED))
    assert future._event.is_set()
    if rejection == 'shutdown':
        assert isinstance(future._final_exception, ConnectionShutdown)
    else:
        assert future._final_exception is future.session.submit.side_effect
    assert not future._errors
    assert connection.in_flight == 0
    if pool is not None:
        pool.return_connection.assert_called_once_with(connection)
        connection.send_msg.assert_called_once()
    else:
        connection.push.assert_called_once()
        assert future.session.cluster.control_connection._application_requests_in_flight == 0


@pytest.mark.parametrize('replacement', ['pool', 'connection'])
@pytest.mark.parametrize('submission', ['accepted', 'shutdown', 'executor'])
@pytest.mark.parametrize('has_retry', [False, True])
@pytest.mark.parametrize('stale', [False, True])
def test_reprepare_returns_actual_borrowed_owner_after_replacement(
        helpers, replacement, submission, has_retry, stale):
    host = helpers.host1
    session = helpers.make_owned_pool_session(host)
    session.cluster.protocol_version = ProtocolVersion.V4
    old_pool, old_connection = helpers.make_owned_pool(host)
    session._pools[host] = old_pool
    future = helpers.make_response_future(session)
    future.timeout = None
    future.message = ExecuteMessage(b'query-id', [], ConsistencyLevel.LOCAL_QUORUM)
    prepared = Mock(query_id=b'query-id', query_string='SELECT * FROM t', keyspace=None)
    future.prepared_statement = prepared
    session.cluster._prepared_statements = {b'query-id': prepared}
    original = RuntimeError('original application failure')
    context = _RetryContext(True, host, original, 0, future.message) if has_retry else None
    future._query(host, retry_context=context)
    old_connection._requests.pop(future._req_id)(
        PreparedQueryNotFound(0, 'not prepared', b'query-id'))
    assert old_connection.in_flight == 0
    old_pool.return_connection.assert_called_once_with(old_connection)
    reprepare = session.submit.call_args
    new_pool, new_connection = helpers.make_owned_pool(host, request_id=2)
    if replacement == 'pool':
        session._pools[host] = new_pool
        owner = new_pool
    else:
        old_pool.borrow_connection.side_effect = new_pool.borrow_connection.side_effect
        owner = old_pool
    reprepare.args[0](*reprepare.args[1:], **reprepare.kwargs)
    assert new_connection.in_flight == 1
    callback = new_connection._requests.pop(future._req_id)
    if submission == 'shutdown':
        session.is_shutdown = True
        session.submit.side_effect = lambda *args, **kwargs: Session.submit(
            session, *args, **kwargs)
    elif submission == 'executor':
        session.submit.side_effect = RuntimeError('executor stopped')
    else:
        session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    if stale:
        future._page_generation += 1
    response = ServerError(0, 'internal PREPARE failed', {})
    callback(response)
    assert old_connection.in_flight == new_connection.in_flight == 0
    if replacement == 'pool':
        old_pool.return_connection.assert_called_once_with(old_connection)
        new_pool.return_connection.assert_called_once_with(new_connection)
    else:
        assert owner.return_connection.call_count == 2
        assert owner.return_connection.call_args.args[0] is new_connection
        new_pool.return_connection.assert_not_called()
    if stale:
        assert not future._event.is_set()
        assert not future._errors
    else:
        assert future._event.is_set()
        if has_retry:
            assert future._final_exception is original
        else:
            assert isinstance(future._final_exception, type(response.to_exception()))


def make_page_response(helpers, value, paging_state=None):
    response = helpers.make_mock_response(['v'], [(value,)])
    response.custom_payload = response.trace_id = response.warnings = None
    response.result_metadata_id = None
    response.column_metadata = response.column_types = []
    response.paging_state = paging_state
    return response


@pytest.mark.parametrize('terminal', ['result', 'exception'])
def test_delayed_use_finalizer_preserves_reused_stream_marker(
        helpers, monkeypatch, terminal):
    future, connection, _host = make_fallback(helpers, RetryPolicy())
    session = future.session
    future.query = SimpleStatement('USE ks1')
    future.message = QueryMessage('USE ks1', ConsistencyLevel.ONE)
    pool_completions = []
    session._set_keyspace_for_all_pools.side_effect = (
        lambda keyspace, callback: pool_completions.append(callback))
    assert future.send_request()
    request_id = future._req_id
    connection._requests.pop(request_id)[0](Mock(
        spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks1'))
    control = session.cluster.control_connection
    assert control._application_keyspace_change is not None
    lock = control._application_query_lock
    waiting = threading.Event()
    resume = threading.Event()
    failures = []

    class DelayedControlLock:
        def __enter__(self):
            if threading.current_thread() is worker and not waiting.is_set():
                waiting.set()
                assert resume.wait(5), 'old finalizer was not released'
            lock.acquire()

        def __exit__(self, *args):
            lock.release()

    def finish_old_use():
        try:
            pool_completions[0]({} if terminal == 'result' else {'pool': 'failed'})
        except BaseException as exc:
            failures.append(exc)

    worker = threading.Thread(target=finish_old_use, daemon=True)
    monkeypatch.setattr(control, '_application_query_lock', DelayedControlLock())
    try:
        worker.start()
        assert waiting.wait(5), 'old finalizer did not reach the control lock'
        assert future._callback_lock.acquire(timeout=1), 'completion blocked callback registration'
        future._callback_lock.release()
        # A competing completion wins while the old finisher is delayed.
        pool_completions[0]({})
        assert future._event.is_set() and future._final_exception is None
        # The reply released this stream. Force its legal reuse by another USE.
        monkeypatch.setattr(connection, 'get_request_id', lambda: request_id)
        query = SimpleStatement('USE ks2')
        newer = ResponseFuture(session, QueryMessage(query.query_string, ConsistencyLevel.ONE),
                               query, 10)
        assert newer.send_request()
        assert newer._req_id == request_id
        connection._requests.pop(request_id)[0](Mock(
            spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE, new_keyspace='ks2'))
        marker = control._application_keyspace_change
        assert marker is not None and not newer._event.is_set()
    finally:
        resume.set()
        worker.join(5)
    assert not worker.is_alive(), 'old finalizer waited while holding the callback lock'
    assert not failures
    assert control._application_keyspace_change is marker
    assert not newer._event.is_set()
    assert not connection.is_defunct
    assert connection.in_flight == 0
    assert control._application_requests_in_flight == 0
    # Only the newer USE's own pool completion may remove its barrier.
    pool_completions[1]({})
    assert newer._event.is_set() and newer._final_exception is None
    assert control._application_keyspace_change is None
    assert newer._control_connection_keyspace_change is None


@pytest.mark.parametrize('failure', [ConnectionBusy, NoConnectionsAvailable])
def test_same_host_capacity_log_does_not_promise_another_host(helpers, caplog, failure):
    session = helpers.make_session()
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools[helpers.host1] = pool
    future = helpers.make_response_future(session)
    original = RuntimeError('original failure')
    pool.borrow_connection.side_effect = failure('at capacity')
    caplog.set_level(logging.DEBUG, logger='cassandra.cluster')
    future._retry_task(True, helpers.host1, 0, retry_error=original)
    assert future._final_exception is original
    connection.send_msg.assert_not_called()
    session._pools[helpers.host2].borrow_connection.assert_not_called()
    assert ('busy' if failure is ConnectionBusy else 'capacity') in caplog.text
    assert 'moving to the next host' not in caplog.text


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_page_publication_cannot_admit_previous_generation(helpers, monkeypatch, transport):
    host = helpers.host1
    if transport == 'pool':
        session = helpers.make_owned_pool_session(host)
        pool, connection = helpers.make_owned_pool(host)
        session._pools[host] = pool
        future = helpers.make_response_future(session)
        send = connection.send_msg
        borrow_owner, borrow_name = pool, 'borrow_connection'
        query = lambda: future._query(host, page_generation=0)
    else:
        future, connection, _host = make_fallback(helpers, RetryPolicy())
        send = connection.push
        borrow_owner, borrow_name = future, '_borrow_control_connection'
        query = lambda: future._query_control_connection(
            connection=connection, host=host, page_generation=0)
    assert future.send_request()
    first_callback = connection._requests.pop(future._req_id)
    if isinstance(first_callback, tuple):
        first_callback = first_callback[0]
    borrowed = getattr(borrow_owner, borrow_name)
    original_is_final = future._is_final
    admission = future._send_admission_lock
    boundary = threading.Event()
    armed = [False]
    failures = []
    main_thread = threading.get_ident()

    def publish_page():
        try:
            future.start_fetching_next_page()
        except BaseException as error:
            failures.append(error)

    worker = threading.Thread(target=publish_page, daemon=True)

    class AdmissionBoundary:
        def __enter__(self):
            if threading.get_ident() != main_thread:
                boundary.set()  # Page publication has reached admission.
            admission.acquire()

        def __exit__(self, *args):
            admission.release()

    def borrow_after_page_completion(*args, **kwargs):
        result = borrowed(*args, **kwargs)
        if threading.get_ident() == main_thread:
            first_callback(make_page_response(helpers, 1, b'next'))
            armed[0] = True
        return result

    def check_final_after_publication_attempt():
        if armed[0] and threading.get_ident() == main_thread:
            armed[0] = False
            worker.start()
            assert boundary.wait(2), 'page publication did not reach its boundary'
        return original_is_final()

    monkeypatch.setattr(future, '_send_admission_lock', AdmissionBoundary())
    monkeypatch.setattr(borrow_owner, borrow_name, borrow_after_page_completion)
    monkeypatch.setattr(future, '_is_final', check_final_after_publication_attempt)
    # On the old implementation this is reached after publication without
    # taking admission. The current implementation blocks before publication.
    monkeypatch.setattr(future, '_start_timer', boundary.set)
    try:
        previous_generation_result = query()
    finally:
        if worker.ident is not None:
            worker.join(2)
    assert not worker.is_alive(), 'page publication did not finish'
    assert not failures
    assert previous_generation_result is None
    assert future._page_generation == 1
    assert send.call_count == 2  # Initial page and current page; no stale send.
    assert connection.in_flight == 1


def test_none_override_keeps_future_default_and_attempt_snapshot(helpers):
    session = helpers.make_owned_pool_session(helpers.host1)
    pool, connection = helpers.make_owned_pool(helpers.host1)
    session._pools[helpers.host1] = pool
    future = helpers.make_response_future(session)
    future.message.consistency_level = ConsistencyLevel.QUORUM
    failed_message = QueryMessage(future.message.query, ConsistencyLevel.QUORUM)
    assert future.send_request()
    first_callback = connection._requests.pop(future._req_id)
    error = ConnectionException('failed attempt')
    future._retry(True, ConsistencyLevel.ONE, helpers.host1, 0,
                  retry_error=error, message=failed_message)
    assert future.message.consistency_level == ConsistencyLevel.ONE
    future._retry(False, None, helpers.host2, 0,
                  retry_error=error, message=failed_message)
    retry = session.cluster.scheduler.schedule_with_shutdown.call_args
    assert retry.kwargs['retry_message'].consistency_level == ConsistencyLevel.QUORUM
    assert future.message.consistency_level == ConsistencyLevel.ONE
    future.query_plan = iter([helpers.host1])
    assert future.send_request(is_speculative=True)
    assert connection.send_msg.call_args.args[0].consistency_level == ConsistencyLevel.ONE
    first_callback(make_page_response(helpers, 1, b'next'))
    future.start_fetching_next_page()
    assert connection.send_msg.call_args.args[0].consistency_level == ConsistencyLevel.ONE
    assert failed_message.consistency_level == ConsistencyLevel.QUORUM


def test_serial_consistency_guard_logs_names(helpers, caplog):
    future, _connection, host = make_fallback(helpers, RetryPolicy())
    future.message.consistency_level = ConsistencyLevel.SERIAL
    caplog.set_level(logging.DEBUG, logger='cassandra.cluster')
    future._retry(True, ConsistencyLevel.ONE, host, 0)
    assert future.message.consistency_level == ConsistencyLevel.SERIAL
    assert 'serial consistency SERIAL to ONE' in caplog.text


@pytest.mark.parametrize('failure', ['server', 'connection'])
def test_next_host_rejects_physical_control_after_failure(helpers, monkeypatch, failure):
    policy = Mock(spec=RetryPolicy)
    policy.on_request_error.return_value = RetryPolicy.RETRY_NEXT_HOST, None
    future, connection, host = make_fallback(helpers, policy)
    assert future.send_request()
    if failure == 'server':
        connection._requests.pop(future._req_id)[0](ServerError(0, 'server error', {}))
    else:
        connection.error_all_requests(ConnectionException('lost response', host.endpoint))
    original = future._errors[host]
    future.query_plan = iter([])
    assert not future.session._pools
    query = Mock(wraps=future._query_control_connection)
    borrow = Mock(wraps=future._borrow_control_connection)
    monkeypatch.setattr(future, '_query_control_connection', query)
    monkeypatch.setattr(future, '_borrow_control_connection', borrow)
    run_retry(future)
    query.assert_called_once()
    borrow.assert_not_called()
    assert future._final_exception is original
    assert connection.push.call_count == 1


@pytest.mark.parametrize('internal', ['use', 'prepare'])
@pytest.mark.parametrize('same_host', [False, True])
@pytest.mark.parametrize('saved_error', [False, True])
def test_internal_server_error_is_recorded_without_changing_contract(
        helpers, internal, same_host, saved_error):
    policy = Mock(spec=RetryPolicy)
    future, connection, host = make_fallback(helpers, policy)
    future.session.submit.side_effect = lambda fn, *args, **kwargs: fn(*args, **kwargs)
    original = ConnectionException('original application failure')
    context = (_RetryContext(same_host, host if same_host else helpers.host2, original, 0)
               if saved_error else None)
    future.query_plan = iter([])
    if internal == 'use':
        future.session.keyspace = 'ks1'
        assert future._query_control_connection(retry_context=context) is not None
    else:
        future._reprepare(PrepareMessage('SELECT * FROM ks.t'), host, connection,
                          None, retry_context=context)
    response = InvalidRequestException(0x2200, 'table no longer exists', {})
    connection._requests.pop(future._req_id)[0](response)
    if saved_error:
        assert future._final_exception is original
        assert isinstance(future._errors[host], InvalidRequest)
        assert 'table no longer exists' in str(future._errors[host])
    else:
        assert isinstance(future._final_exception, InvalidRequest)
        assert 'table no longer exists' in str(future._final_exception)
    policy.on_request_error.assert_not_called()


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('decision', [RetryPolicy.IGNORE, RetryPolicy.RETHROW])
@pytest.mark.parametrize('registration', ['late', 'registered'])
def test_retry_completion_publishes_before_next_page_callback(
        helpers, monkeypatch, transport, decision, registration):
    if transport == 'pool':
        session = helpers.make_owned_pool_session(helpers.host1)
        pool, connection = helpers.make_owned_pool(helpers.host1)
        session._pools[helpers.host1] = pool
    else:
        initial, connection, _host = make_fallback(helpers, RetryPolicy())
        session = initial.session
    query = SimpleStatement('SELECT * FROM ks.t')
    future = ResponseFuture(session, QueryMessage(query.query_string,
                                                ConsistencyLevel.QUORUM),
                            query, None)
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)
    (callback[0] if isinstance(callback, tuple) else callback)(
        make_page_response(helpers, 1, b'page two'))
    future.start_fetching_next_page()
    error = ServerError(0, 'page two error', {})
    future._retry_policy = Mock(spec=RetryPolicy)
    future._retry_policy.on_request_error.return_value = decision, None
    callback = connection._requests.pop(future._req_id)
    callback = callback[0] if isinstance(callback, tuple) else callback
    notifications = []
    page = []

    def fetch_after_terminal(response):
        notifications.append(response)
        if page:
            return  # A later timeout must not recursively start another page.
        future.start_fetching_next_page()
        page.append((future._req_id, connection._requests[future._req_id]))

    register = (future.add_callback if decision == RetryPolicy.IGNORE
                else future.add_errback)
    if registration == 'registered':
        register(fetch_after_terminal)
    else:
        lock = future._callback_lock
        armed = [True]

        class LateRegistrationBoundary:
            def __enter__(self):
                lock.acquire()

            def __exit__(self, *args):
                lock.release()
                if armed[0] and future._is_final():
                    # Model a different thread registering after terminal
                    # state is visible, before the old finalizer continues.
                    armed[0] = False
                    register(fetch_after_terminal)

        monkeypatch.setattr(future, '_callback_lock', LateRegistrationBoundary())
    callback(error)
    assert len(notifications) == 1
    assert len(page) == 1, 'the public callback did not admit the next page'
    request_id, request_callback = page[0]
    assert future._page_generation == 2
    assert future._final_exception is None
    assert not future._event.is_set(), 'the old finalizer completed the new page'
    assert not future._timeout_before_send
    assert future._connection is connection
    assert future._req_id == request_id
    assert connection._requests[request_id] is request_callback
    assert request_id not in connection.orphaned_request_ids
    assert connection.in_flight == 1
    if transport == 'control':
        control = future.session.cluster.control_connection
        assert control._application_requests_in_flight == 1
        assert future._control_connection_requests[(connection, request_id)] is request_callback[0]
    else:
        assert future._request_callback() is request_callback
    connection._requests.pop(request_id)
    (request_callback[0] if isinstance(request_callback, tuple)
     else request_callback)(make_page_response(helpers, 3))
    assert future._event.wait(1), 'unbounded page did not complete'
    assert future._final_exception is None
    assert connection.in_flight == 0
