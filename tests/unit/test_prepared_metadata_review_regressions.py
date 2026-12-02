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

from unittest.mock import Mock, patch

import pytest

from cassandra import (
    ConsistencyLevel, InvalidRequest, OperationTimedOut,
)
from cassandra._prepared_metadata import protocol_handler_snapshot
from cassandra.cluster import (
    ControlConnectionQueryFallback, NoHostAvailable, ResponseFuture,
)
from cassandra.connection import Connection, ConnectionException
from cassandra.protocol import (
    ErrorMessage, ExecuteMessage, PreparedQueryNotFound, ProtocolHandler,
    QueryMessage, RESULT_KIND_PREPARED, RESULT_KIND_SET_KEYSPACE,
    ResultMessage,
)
from cassandra.query import PreparedStatement, SimpleStatement
from cassandra.policies import FallthroughRetryPolicy, RetryPolicy
from tests.unit import test_response_future as fixtures
from tests.unit.utils import run_isolated_subprocess


def _case():
    case = fixtures.ResponseFutureTests()
    case.setUp()
    return case


def _future():
    case = _case()
    session = case.make_session()
    session.cluster.protocol_version = 4
    metadata = [('ks', 'tbl', 'old_col', Mock())]
    prepared = case._make_prepared_statement(metadata, b'old-id')
    connection = Mock(spec=Connection)
    connection.keyspace = 'ks'
    future = case._make_execute_response_future(
        session, connection, prepared)
    future._connection = connection
    session.cluster._prepared_statements = {prepared.query_id: prepared}
    session.submit.side_effect = lambda fn, *a, **kw: fn(*a, **kw)
    return case, session, prepared, connection, future


def _advance_page(case, future):
    rows = case._make_rows_response()
    rows.paging_state = b'next-page'
    future._set_result(case.host1, None, None, rows)
    assert future._event.is_set()
    with patch.object(future, 'send_request'):
        future.start_fetching_next_page()
    assert not future._event.is_set()


def _prepared_response(prepared):
    return Mock(
        spec=ResultMessage, kind=RESULT_KIND_PREPARED,
        query_id=prepared.query_id, bind_metadata=[],
        column_metadata=[('ks', 'tbl', 'late_col', Mock())],
        result_metadata_id=b'late-id')


def _failed_push_execute():
    case = _case()
    policy = Mock(wraps=FallthroughRetryPolicy())
    seed, connections, queued = case.make_failed_push_future(policy)
    session = seed.session
    prepared = case._make_prepared_statement(
        [('ks', 'tbl', 'col', Mock())], b'metadata-id')
    future = case._make_execute_response_future(
        session, connections[0], prepared)
    future._retry_policy = policy
    return case, future, prepared, connections, queued, policy


@pytest.mark.parametrize('advance', [False, True])
def test_reprepare_failed_push_retains_its_page(advance):
    case, future, prepared, connections, queued, policy = \
        _failed_push_execute()
    pool = future.session._pools[case.host1]
    borrow = pool.borrow_connection.side_effect
    timer = Mock()

    def borrow_after_peer_completion(**kwargs):
        if advance:
            _advance_page(case, future)
            future._timer = timer
        return borrow(**kwargs)

    pool.borrow_connection.side_effect = borrow_after_peer_completion
    future._execute_after_prepare(
        case.host1, None, None, _prepared_response(prepared),
        page_generation=0)

    assert queued
    assert connections[0].in_flight == 0
    assert not connections[0]._requests
    connections[1].push.assert_not_called()
    if advance:
        assert future._page_generation == 1
        assert future._final_exception is None
        assert not future._event.is_set()
        timer.cancel.assert_not_called()
        policy.on_request_error.assert_not_called()
    else:
        assert future._event.is_set()
        assert future._final_exception is future._errors[case.host1]
        policy.on_request_error.assert_called_once()


def test_failed_push_policy_gets_the_encoded_consistency():
    case, future, _, connections, queued, policy = _failed_push_execute()
    future.message.consistency_level = ConsistencyLevel.QUORUM
    pool = future.session._pools[case.host1]
    borrow = pool.borrow_connection.side_effect
    encoded = []
    encoder = future._protocol_handler.encode_message

    def record_encoded_message(message, *args, **kwargs):
        encoded.append(message.consistency_level)
        return encoder(message, *args, **kwargs)

    def borrow_after_retry_publication(**kwargs):
        future._retry(True, ConsistencyLevel.ONE, case.host1, 0)
        return borrow(**kwargs)

    pool.borrow_connection.side_effect = borrow_after_retry_publication
    with patch.object(future._protocol_handler, 'encode_message',
                      side_effect=record_encoded_message):
        future._query(case.host1)

    assert queued
    assert encoded == [ConsistencyLevel.QUORUM]
    assert future.message.consistency_level == ConsistencyLevel.ONE
    policy.on_request_error.assert_called_once_with(
        future.query, ConsistencyLevel.QUORUM,
        error=future._errors[case.host1], retry_num=0)
    assert future._event.is_set()
    assert connections[0].in_flight == 0
    connections[1].push.assert_not_called()


@pytest.mark.parametrize('outcome', ['rethrow', 'ignore', 'retry',
                                    'next-host', 'error'])
@pytest.mark.parametrize('advance_at', ['never', 'policy', 'decision'])
def test_failed_push_policy_cannot_finalize_or_retry_another_page(
        outcome, advance_at):
    case, future, _, connections, queued, policy = _failed_push_execute()
    scheduler = future.session.cluster.scheduler.schedule_with_shutdown
    timer = Mock()
    error = ValueError('policy failed')
    decisions = {'rethrow': RetryPolicy.RETHROW,
                 'ignore': RetryPolicy.IGNORE,
                 'retry': RetryPolicy.RETRY,
                 'next-host': RetryPolicy.RETRY_NEXT_HOST}
    endpoint_name = ('_retry' if outcome in ('retry', 'next-host') else
                     '_set_final_result' if outcome == 'ignore' else
                     '_set_final_exception')
    endpoint = getattr(future, endpoint_name)
    advanced = False

    def advance_page():
        nonlocal advanced
        advanced = True
        _advance_page(case, future)
        future._timer = timer

    def decide(*args, **kwargs):
        if advance_at == 'policy':
            advance_page()
        if outcome == 'error':
            raise error
        return decisions[outcome], ConsistencyLevel.QUORUM

    def apply_decision(*args, **kwargs):
        # Model page advancement after decision admission but before
        # its retry/result/error endpoint acquires the publication lock.
        if advance_at == 'decision' and not advanced:
            advance_page()
        return endpoint(*args, **kwargs)

    policy.on_request_error.side_effect = decide
    with patch.object(future, endpoint_name, side_effect=apply_decision):
        future._query(case.host1)

    assert queued
    assert connections[0].in_flight == 0
    assert not connections[0]._requests
    connections[1].push.assert_not_called()
    policy.on_request_error.assert_called_once()
    if advanced:
        assert future._page_generation == 1
        assert not future._event.is_set()
        assert future._final_exception is None
        assert future.message.consistency_level == ConsistencyLevel.ONE
        timer.cancel.assert_not_called()
        scheduler.assert_not_called()
    elif outcome in ('retry', 'next-host'):
        assert not future._event.is_set()
        assert future.message.consistency_level == ConsistencyLevel.QUORUM
        assert future._query_retries == 1
        scheduler.assert_called_once()
    else:
        assert future._event.is_set()
        scheduler.assert_not_called()
        if outcome == 'ignore':
            assert future._final_result is None
        else:
            expected = (error if outcome == 'error' else
                        future._errors[case.host1])
            assert future._final_exception is expected


@pytest.mark.parametrize('outcome', ['success', 'mismatch', 'error',
                                    'connection-error'])
def test_previous_page_reprepare_response_is_ignored(outcome):
    case, session, prepared, connection, future = _future()
    pool = session._pools[case.host1]
    missing = Mock(spec=PreparedQueryNotFound, info=prepared.query_id,
                   custom_payload=None, trace_id=None, warnings=None)
    future._set_result(case.host1, connection, pool, missing)
    assert connection.send_msg.call_count == 1
    callback = connection.send_msg.call_args.kwargs['cb']
    _advance_page(case, future)
    snapshot = prepared._result_metadata_snapshot
    message = future.message
    if outcome in ('success', 'mismatch'):
        response = _prepared_response(prepared)
        if outcome == 'mismatch':
            response.query_id = b'wrong-id'
    elif outcome == 'error':
        response = Mock(spec=ErrorMessage)
        response.to_exception.return_value = InvalidRequest('late prepare')
    else:
        response = ConnectionException('late prepare', case.host1)

    callback(response)

    assert prepared._result_metadata_snapshot == snapshot
    assert future.message is message
    assert future._page_generation == 1
    assert future._final_exception is None
    assert not future._event.is_set()
    assert connection.send_msg.call_count == 1


def test_previous_page_queued_reprepare_does_not_send():
    case, session, prepared, connection, future = _future()
    queued = []
    session.submit.side_effect = lambda fn, *a, **kw: queued.append(
        (fn, a, kw))
    future._set_result(
        case.host1, connection, session._pools[case.host1],
        Mock(spec=PreparedQueryNotFound, info=prepared.query_id,
                   custom_payload=None, trace_id=None, warnings=None))
    assert len(queued) == 1
    _advance_page(case, future)

    fn, args, kwargs = queued[0]
    fn(*args, **kwargs)

    connection.send_msg.assert_not_called()
    assert not future._event.is_set()


@pytest.mark.parametrize('path', ['pool', 'control'])
def test_reprepare_dispatch_cannot_capture_the_next_page(path):
    case, session, prepared, connection, future = _future()
    method = ('_query' if path == 'pool' else '_query_control_connection')
    original = getattr(future, method)
    if path == 'control':
        connection = case.make_control_connection()
    response = _prepared_response(prepared)

    def advance_before_dispatch(*args, **kwargs):
        _advance_page(case, future)
        return original(*args, **kwargs)

    with patch.object(future, method, side_effect=advance_before_dispatch):
        future._execute_after_prepare(
            case.host1, connection if path == 'control' else None,
            None, response)

    connection.send_msg.assert_not_called()
    assert future._page_generation == 1
    assert future.message.paging_state == b'next-page'
    assert not future._event.is_set()


def test_reprepare_keyspace_send_failure_cannot_fail_the_next_page():
    case, session, prepared, connection, future = _future()
    with patch.object(future, '_send_control_connection_message',
                      return_value=0) as send:
        future._set_control_connection_keyspace(
            connection, case.host1, 'ks', page_generation=0)
    callback = send.call_args.kwargs['cb']

    def fail_after_page_advance(*args, **kwargs):
        _advance_page(case, future)
        return None

    with patch.object(future, '_send_control_connection_message',
                      side_effect=fail_after_page_advance):
        callback(Mock(spec=ResultMessage, kind=RESULT_KIND_SET_KEYSPACE,
                      new_keyspace='ks'))

    assert future._final_exception is None
    assert not future._event.is_set()


def _check_fallback_binding_error_page_generation(
        error_path, advance, dispatch='replay'):
    from threading import Event, Thread, current_thread

    case, session, prepared, _, future = _future()
    control = session.cluster.control_connection
    connection = case.make_control_connection()
    control._connection = connection
    other = case.make_session()
    assert control._attach_application_session('other_ks', other) is None
    session.keyspace = 'ks'
    message = QueryMessage('USE ks', ConsistencyLevel.ONE)
    if error_path == 'keyspace-change':
        control._application_keyspace_change = (connection, 19, other)
        expected = 'already in progress'
    elif error_path == 'internal-keyspace-change':
        control._application_internal_keyspace_changes[connection, 19] = object()
        expected = 'another Session'
    else:
        expected = 'already attached'
    admitted = Event()
    errors = []
    binding_lock = control._application_query_lock

    class ObservedLock:
        def __enter__(self):
            if current_thread() is replay:
                admitted.set()
            binding_lock.acquire()

        def __exit__(self, *args):
            binding_lock.release()

    if dispatch == 'first-send':
        if error_path != 'binding':
            future.message = message
            future.prepared_statement = None
            future._request_snapshot = (message, None, None)
        rows = case._make_rows_response()
        rows.paging_state = b'next-page'
        future._set_result(case.host1, None, None, rows)
        future._make_query_plan = lambda: setattr(
            future, 'query_plan', iter(()))
        future._fallback_to_control_connection = lambda: True

    def run_replay():
        try:
            if dispatch == 'first-send':
                future.start_fetching_next_page()
            elif error_path == 'binding':
                future._execute_after_prepare(
                    case.host1, connection, None,
                    _prepared_response(prepared))
            else:
                future._query_control_connection(
                    message=message, page_generation=0)
        except BaseException as error:
            errors.append(error)

    replay = Thread(target=run_replay, daemon=True)
    errback = Mock()
    future.add_errback(errback)
    with patch.object(control, '_application_query_lock', ObservedLock()), \
            patch.object(future, '_set_final_exception',
                         wraps=future._set_final_exception) as finish, \
            patch.object(future, '_cancel_timer') as cancel:
        try:
            with binding_lock:
                replay.start()
                assert admitted.wait(2)
                if advance:
                    _advance_page(case, future)
                snapshot = future._request_snapshot
                cancel.reset_mock()
        finally:
            replay.join(3)
        assert not replay.is_alive()
        assert not errors, errors
        finish.assert_called_once()
        error = finish.call_args.args[0]
        assert isinstance(error, InvalidRequest)
        assert expected in str(error)
        if advance:
            assert future._page_generation == (
                2 if dispatch == 'first-send' else 1)
            assert future._request_snapshot is snapshot
            assert future._final_exception is None
            assert not future._event.is_set()
            cancel.assert_not_called()
            errback.assert_not_called()
        else:
            assert future._final_exception is error
            assert future._event.is_set()
            cancel.assert_called_once()
            errback.assert_called_once_with(error)
    connection.get_request_id.assert_not_called()
    connection.send_msg.assert_not_called()


@pytest.mark.parametrize('error_path', [
    'binding', 'keyspace-change', 'internal-keyspace-change',
])
@pytest.mark.parametrize('advance', [False, True])
@pytest.mark.parametrize('dispatch', ['replay', 'first-send'])
def test_fallback_binding_error_stays_with_its_page(
        error_path, advance, dispatch):
    run_isolated_subprocess(
        'from tests.unit.test_prepared_metadata_review_regressions import '
        '_check_fallback_binding_error_page_generation; '
        '_check_fallback_binding_error_page_generation({!r}, {!r}, {!r})'.format(
            error_path, advance, dispatch), timeout=10)


def _check_reprepare_metadata_validation_on_executor(outcome, advance):
    from concurrent.futures import ThreadPoolExecutor
    from cassandra.cluster import Session

    case, session, prepared, connection, future = _future()
    future._cancel_timer()
    future._timeout = None
    future._timer = None
    errback = Mock()
    future.add_errback(errback)
    pool = session._pools[case.host1]
    snapshot = prepared._result_metadata_snapshot
    bind_metadata = prepared.column_metadata
    response = _prepared_response(prepared)
    response.bind_metadata = [('ks', 'tbl', 'new_bind', Mock())]
    if outcome == 'short-column':
        response.column_metadata = [('ks', 'tbl', 'short')]
    elif outcome == 'non-iterable-column':
        response.column_metadata = [None]
    final_exception = future._set_final_exception
    next_timer = Mock()

    def finish_after_page_change(error, **options):
        if advance:
            _advance_page(case, future)
            future._timer = next_timer
        return final_exception(error, **options)

    with ThreadPoolExecutor(max_workers=1) as executor:
        session.is_shutdown = False
        session.cluster.executor = executor
        submitted = []

        def submit(fn, *args, **kwargs):
            task = Session.submit(session, fn, *args, **kwargs)
            submitted.append(task)
            return task

        session.submit.side_effect = submit
        missing = Mock(
            spec=PreparedQueryNotFound, info=prepared.query_id,
            custom_payload=None, trace_id=None, warnings=None)
        future._set_result(case.host1, connection, pool, missing)
        submitted[0].result(timeout=2)
        callback = connection.send_msg.call_args.kwargs['cb']
        pool.return_connection.reset_mock()
        with patch.object(future, '_query', return_value=0) as replay, \
                patch.object(future, '_set_final_exception',
                             side_effect=finish_after_page_change):
            callback(response).result(timeout=2)

        pool.return_connection.assert_called_once_with(connection)
        if outcome == 'valid':
            replay.assert_called_once_with(case.host1, page_generation=0)
            assert prepared.result_metadata_id == b'late-id'
            assert prepared.column_metadata is response.bind_metadata
            assert not future._event.is_set()
            errback.assert_not_called()
        else:
            replay.assert_not_called()
            assert prepared._result_metadata_snapshot == snapshot
            assert prepared.column_metadata is bind_metadata
            if advance:
                assert future._page_generation == 1
                assert future._final_exception is None
                assert not future._event.is_set()
                errback.assert_not_called()
                next_timer.cancel.assert_not_called()
            else:
                assert future._event.wait(2)
                error_type = (ValueError if outcome == 'short-column'
                              else TypeError)
                with pytest.raises(error_type):
                    future.result()
                errback.assert_called_once_with(future._final_exception)


@pytest.mark.parametrize('outcome', [
    'valid', 'short-column', 'non-iterable-column',
])
@pytest.mark.parametrize('advance', [False, True])
def test_reprepare_metadata_validation_completes_its_page(outcome, advance):
    run_isolated_subprocess(
        'from tests.unit.test_prepared_metadata_review_regressions import '
        '_check_reprepare_metadata_validation_on_executor; '
        '_check_reprepare_metadata_validation_on_executor({!r}, {!r})'.format(
            outcome, advance), timeout=10)


def test_reprepare_error_conversion_cannot_fail_the_next_page():
    case, session, prepared, connection, future = _future()
    response = Mock(spec=ErrorMessage)

    def advance_before_error():
        _advance_page(case, future)
        return InvalidRequest('old-page error')

    response.to_exception.side_effect = advance_before_error
    future._execute_after_prepare(case.host1, None, None, response)

    assert future._final_exception is None
    assert not future._event.is_set()


@pytest.mark.parametrize('transition', ['construct', 'page', 'reprepare'])
@pytest.mark.parametrize('explicit_metadata', [False, True])
def test_direct_future_preserves_explicit_full_metadata_request(
        transition, explicit_metadata):
    case = _case()
    session = case.make_session()
    metadata = [('ks', 'tbl', 'col', Mock())]
    prepared = case._make_prepared_statement(metadata, b'id')
    message = ExecuteMessage(
        prepared.query_id, [], ConsistencyLevel.ONE,
        skip_meta=False, result_metadata_id=b'id')
    options = {}
    if explicit_metadata:
        options = {
            'bound_result_metadata': metadata,
            'result_metadata_decoder_context': fixtures._decoder_context(),
        }
    future = ResponseFuture(
        session, message, SimpleStatement('SELECT * FROM foo'), 1,
        prepared_statement=prepared, **options)
    assert message.skip_meta is False

    if transition == 'page':
        _advance_page(case, future)
        assert future._page_generation == 1
    elif transition == 'reprepare':
        with patch.object(future, '_query', return_value=0) as replay:
            future._execute_after_prepare(
                case.host1, None, None, _prepared_response(prepared))
        replay.assert_called_once_with(case.host1, page_generation=0)
        assert future.message.result_metadata_id == b'late-id'

    assert future.message.skip_meta is False
    assert future.message._should_skip_metadata(
        4, Mock(use_metadata_id=True)) is False
    assert message.skip_meta is False


def test_factory_future_can_enable_skip_after_full_metadata_page():
    case = _case()
    session = case.make_session()
    prepared = case._make_prepared_statement([], None)
    future = case._create_execute_future(prepared, session=session)
    assert future.message.skip_meta is False
    metadata = [('ks', 'tbl', 'col', Mock())]
    response = case._make_rows_response(b'new-id', metadata)
    response.paging_state = b'next-page'
    future._set_result(case.host1, None, None, response)
    assert future._event.is_set()

    with patch.object(future, 'send_request'):
        future.start_fetching_next_page()

    assert future.message.skip_meta is True
    assert future.message.result_metadata_id == b'new-id'
    assert future._bound_result_metadata == tuple(metadata)


def test_direct_future_freezes_empty_explicit_metadata():
    case = _case()
    session = case.make_session()
    metadata = [('ks', 'tbl', 'col', Mock())]
    prepared = case._make_prepared_statement(metadata, b'id')
    supplied = []
    message = ExecuteMessage(
        prepared.query_id, [], ConsistencyLevel.ONE,
        skip_meta=True, result_metadata_id=b'id')
    future = ResponseFuture(
        session, message, SimpleStatement('SELECT * FROM foo'), 1,
        prepared_statement=prepared, bound_result_metadata=supplied,
        result_metadata_decoder_context=fixtures._decoder_context())

    supplied.append(metadata[0])

    assert future._bound_result_metadata == ()
    assert future._request_snapshot[1] == ()
    assert future.message.skip_meta is False


@pytest.mark.parametrize('mismatch', [False, True])
def test_direct_future_validates_and_freezes_explicit_metadata(mismatch):
    case = _case()
    session = case.make_session()
    metadata = [('ks', 'tbl', 'current_col', Mock())]
    prepared = case._make_prepared_statement(metadata, b'id')
    supplied = list(metadata)
    if mismatch:
        supplied = [('ks', 'tbl', 'old_col', Mock())]
    message = ExecuteMessage(
        prepared.query_id, [], ConsistencyLevel.ONE,
        skip_meta=True, result_metadata_id=b'id')

    future = ResponseFuture(
        session, message, SimpleStatement('SELECT * FROM foo'), 1,
        prepared_statement=prepared, bound_result_metadata=supplied,
        result_metadata_decoder_context=fixtures._decoder_context())
    supplied.clear()

    if mismatch:
        assert future.message.skip_meta is False
        assert not future._bound_result_metadata
    else:
        assert future.message.skip_meta is True
        assert future._bound_result_metadata == tuple(metadata)
    assert message.skip_meta is True


def test_application_cython_parser_does_not_gain_cache_eligibility():
    from cassandra.protocol import HAVE_CYTHON, cython_protocol_handler
    if not HAVE_CYTHON:
        pytest.skip('Cython parser unavailable')
    from cassandra.obj_parser import ListParser

    handler = cython_protocol_handler(ListParser())

    assert protocol_handler_snapshot(handler) is handler
    assert '_prepared_metadata_cache_token' not in vars(handler)
    assert protocol_handler_snapshot(ProtocolHandler) is not ProtocolHandler


def test_udt_mapping_truth_callback_can_reenter_cache():
    # Bound a cache-lock regression in its own process; terminate on
    # failure.
    run_isolated_subprocess(
        'from cassandra.cqltypes import UserType, Int32Type\n'
        'calls = []\n'
        'class Reentrant(type):\n'
        '    def __bool__(cls):\n'
        '        calls.append(True)\n'
        '        UserType.evict_udt_class("review", "truth")\n'
        '        return True\n'
        'class Mapping(metaclass=Reentrant):\n'
        '    def __init__(self, n):\n'
        '        self.n = n\n'
        'try:\n'
        '    descriptor = UserType.make_udt_class(\n'
        '        "review", "truth", ("n",), (Int32Type,), Mapping)\n'
        '    assert descriptor.mapped_class is Mapping\n'
        '    encoded = bytes.fromhex("0000000400000007")\n'
        '    value = descriptor.from_binary(encoded, 4)\n'
        '    assert value.n == 7 and calls == [True]\n'
        'finally:\n'
        '    UserType.evict_udt_class("review", "truth")\n',
        timeout=10,
    )


def test_stale_use_send_releases_application_keyspace_change():
    from cassandra.protocol import QueryMessage

    case = _case()
    session = case._make_fallback_session(keyspace='ks1')
    control = session.cluster.control_connection
    connection = case.make_control_connection()
    connection.keyspace = 'ks1'
    control._connection = connection
    assert control._attach_application_session('ks1', session) is None
    query = SimpleStatement('USE ks2')
    future = ResponseFuture(
        session, QueryMessage('USE ks2', ConsistencyLevel.ONE), query, 1)
    send = future._send_control_connection_message

    def timeout_before_send(*args, **kwargs):
        assert control._application_keyspace_change is not None
        future._on_timeout()
        backstop = (
            session.cluster.connection_class.create_timer.call_args.args[1])
        backstop()
        assert future._event.is_set()
        return send(*args, **kwargs)

    with patch.object(future, '_send_control_connection_message',
                      side_effect=timeout_before_send):
        future._query_control_connection(page_generation=0)

    assert isinstance(future._final_exception, OperationTimedOut)
    assert control._application_keyspace_change is None
    assert connection.in_flight == 0
    connection.send_msg.assert_not_called()
    connection.defunct.assert_not_called()
    following = ResponseFuture(
        session, QueryMessage('USE ks3', ConsistencyLevel.ONE),
        SimpleStatement('USE ks3'), 1)
    assert following.send_request()
    assert following._final_exception is None
    assert connection.send_msg.call_args.args[0].query == 'USE ks3'


def test_failed_page_can_be_fetched_again_after_retry_exhaustion():
    case, session, prepared, connection, future = _future()
    _advance_page(case, future)
    session.cluster.allow_control_connection_query_fallback = (
        ControlConnectionQueryFallback.Disabled)
    future.query_plan = iter(())
    assert not future.send_request(page_generation=1)
    assert isinstance(future._final_exception, NoHostAvailable)
    assert future._event.is_set()

    with patch.object(future, 'send_request') as send:
        future.start_fetching_next_page()

    send.assert_called_once_with(page_generation=2)
    assert future._page_generation == 2
    assert future._final_exception is None
    assert not future._event.is_set()


def _check_retry_consistency_during_metadata_refresh():
    from threading import Event, Thread, current_thread
    import cassandra.cluster as cluster

    case, session, prepared, connection, future = _future()
    future.message.consistency_level = ConsistencyLevel.QUORUM
    retry_ready, copied, retry_done = Event(), Event(), Event()
    errors = []
    original_copy = cluster.copy

    def on_retry():
        retry_ready.set()
        assert copied.wait(2)

    def copy_message(message):
        result = original_copy(message)
        if current_thread() is refresh:
            copied.set()
            assert retry_done.wait(2)
        return result

    def run_retry():
        try:
            future._retry(False, ConsistencyLevel.ONE, case.host1, 0)
        except BaseException as error:
            errors.append(error)
        finally:
            retry_done.set()

    def run_refresh():
        try:
            assert retry_ready.wait(2)
            with future._callback_lock:
                future._refresh_prepared_result_metadata()
        except BaseException as error:
            errors.append(error)
        finally:
            copied.set()

    future._metrics = Mock()
    future._metrics.on_retry.side_effect = on_retry
    retry = Thread(target=run_retry, daemon=True)
    refresh = Thread(target=run_refresh, daemon=True)
    with patch.object(cluster, 'copy', side_effect=copy_message):
        retry.start()
        refresh.start()
        try:
            retry.join(3)
            refresh.join(3)
            assert not retry.is_alive() and not refresh.is_alive()
        finally:
            copied.set()
            retry_done.set()
    assert not errors, errors
    assert future.message.consistency_level == ConsistencyLevel.ONE
    assert future._request_snapshot[0] is future.message


def test_retry_consistency_is_retained_during_metadata_refresh():
    run_isolated_subprocess(
        'from tests.unit.test_prepared_metadata_review_regressions import '
        '_check_retry_consistency_during_metadata_refresh; '
        '_check_retry_consistency_during_metadata_refresh()', timeout=10)


@pytest.mark.parametrize('source', [
    'constructor', 'update', 'legacy-pair', 'legacy-attributes',
    'current-state',
])
@pytest.mark.parametrize('decoder', ['python', 'default'])
def test_extended_metadata_entries_remain_compatible(source, decoder):
    from cassandra.cqltypes import Int32Type
    from tests.unit import test_prepared_metadata_cache_regressions as wire

    metadata = [('ks', 'tbl', 'value', Int32Type, 'extension')]
    case = _case()
    if source == 'constructor':
        prepared = case._make_prepared_statement(metadata, b'id')
    else:
        prepared = case._make_prepared_statement([], None)
        if source == 'update':
            prepared.update_result_metadata(metadata, b'id')
        else:
            state = prepared.__dict__.copy()
            state.pop('_result_metadata_state')
            if source == 'legacy-pair':
                state['_result_metadata_and_id'] = (metadata, b'id')
            elif source == 'legacy-attributes':
                state['result_metadata'] = metadata
                state['result_metadata_id'] = b'id'
            else:
                state['_result_metadata_state'] = (metadata, b'id', None)
            prepared = object.__new__(PreparedStatement)
            prepared.__setstate__(state)
    metadata.clear()
    frozen = prepared._result_metadata_snapshot[0]
    assert frozen == (('ks', 'tbl', 'value', Int32Type, 'extension'),)
    result_class = (ResultMessage if decoder == 'python' else
                    ProtocolHandler.message_types_by_opcode[
                        ResultMessage.opcode])
    response = wire._decode_rows(
        result_class, wire._int_rows_body(7, no_metadata=True),
        result_metadata=frozen)
    assert list(response.parsed_rows) == [(7,)]


def _check_concurrent_session_snapshot_capture(mutate):
    from threading import Event, Thread, current_thread

    from cassandra import _prepared_metadata

    case = _case()
    session = case.make_session()
    prepared = case._make_prepared_statement(
        [('ks', 'tbl', 'col', Mock())], b'id')
    capture_started = Event()
    resume_capture = Event()
    outcomes = []
    errors = []
    capture = _prepared_metadata.protocol_handler_snapshot

    def delayed_capture(handler):
        if current_thread() is worker:
            capture_started.set()
            assert resume_capture.wait(2), 'capture was not released'
        return capture(handler)

    def create_future():
        try:
            outcomes.append(case._create_execute_future(
                prepared, session=session))
        except BaseException as error:
            errors.append(error)

    worker = Thread(target=create_future, daemon=True)
    with patch.object(_prepared_metadata, 'protocol_handler_snapshot',
                      delayed_capture):
        worker.start()
        try:
            assert capture_started.wait(2), 'cold capture did not start'
            first = case._create_execute_future(prepared, session=session)
            snapshot = first._protocol_handler
            assert snapshot is not ProtocolHandler
            if mutate:
                source_result = ProtocolHandler.message_types_by_opcode[
                    ResultMessage.opcode]
                source_result.recv_results_metadata = Mock(
                    side_effect=AssertionError('live decoder selected'))
        finally:
            resume_capture.set()
            worker.join(2)
        assert not worker.is_alive(), 'cold capture did not finish'

    assert errors == []
    assert len(outcomes) == 1
    assert outcomes[0]._protocol_handler is snapshot
    assert outcomes[0].message.skip_meta is True
    following = case._create_execute_future(prepared, session=session)
    assert following._protocol_handler is snapshot
    assert following.message.skip_meta is True
    assert session._prepared_metadata_handler_cache == (
        ProtocolHandler, snapshot)


@pytest.mark.parametrize('mutate', [False, True])
def test_concurrent_session_capture_preserves_published_snapshot(mutate):
    run_isolated_subprocess(
        'from tests.unit.test_prepared_metadata_review_regressions import '
        '_check_concurrent_session_snapshot_capture\n'
        '_check_concurrent_session_snapshot_capture(%r)\n' % mutate,
        timeout=8)


def test_session_snapshot_survives_in_place_handler_update(monkeypatch):
    from cassandra.cluster import Session
    from cassandra.protocol import PrepareMessage

    case = _case()
    session = case.make_session()
    metadata = [('ks', 'tbl', 'col', Mock())]
    prepared = case._make_prepared_statement(metadata, b'id')
    first = case._create_execute_future(prepared, session=session)
    snapshot = first._protocol_handler
    source_result = ProtocolHandler.message_types_by_opcode[
        ResultMessage.opcode]
    frozen_result = snapshot.message_types_by_opcode[ResultMessage.opcode]
    original = source_result.recv_results_metadata

    def changed_metadata(*args, **kwargs):
        raise AssertionError('source handler was selected')

    monkeypatch.setattr(source_result, 'recv_results_metadata',
                        changed_metadata)
    following = case._create_execute_future(prepared, session=session)
    prepared_futures = []
    session.default_timeout = 1
    session._protocol_version = 4

    def make_prepare_future(*args, **kwargs):
        future = ResponseFuture(*args, **kwargs)
        future.send_request = Mock(side_effect=RuntimeError('stop before I/O'))
        prepared_futures.append(future)
        return future

    with patch('cassandra.cluster.ResponseFuture', make_prepare_future):
        with pytest.raises(RuntimeError, match='stop before I/O'):
            Session.prepare(session, 'SELECT * FROM foo')
    prepare = prepared_futures[0]
    assert isinstance(prepare.message, PrepareMessage)
    simple = Session._create_response_future(
        session, SimpleStatement('SELECT * FROM foo'), parameters=None,
        trace=False, custom_payload=None, timeout=1)
    fresh = case._create_execute_future(prepared, session=case.make_session())

    assert following._protocol_handler is snapshot
    assert following.message.skip_meta is True
    assert prepare._protocol_handler is snapshot
    assert frozen_result.recv_results_metadata is original
    assert source_result.recv_results_metadata is changed_metadata
    assert simple._protocol_handler is ProtocolHandler
    assert fresh._protocol_handler is ProtocolHandler
    assert fresh.message.skip_meta is False


def test_direct_non_execute_future_uses_live_session_handler():
    from cassandra.protocol import PrepareMessage

    class ApplicationHandler(ProtocolHandler):
        pass

    session = _case().make_session()
    session.client_protocol_handler = ApplicationHandler
    future = ResponseFuture(
        session, PrepareMessage('SELECT * FROM foo'), None, 1)

    assert future._protocol_handler is ApplicationHandler
