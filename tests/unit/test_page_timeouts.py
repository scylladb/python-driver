# Copyright ScyllaDB, Inc.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0

import threading
import time
from unittest.mock import Mock

import pytest

from cassandra import ConsistencyLevel, OperationTimedOut
from cassandra.cluster import ResponseFuture, _RetryContext
from cassandra.connection import ConnectionException
from cassandra.policies import RetryPolicy
from cassandra.protocol import QueryMessage, ServerError
from cassandra.query import SimpleStatement
from tests.unit.test_retry_destinations import helpers, make_fallback, make_page_response


def make_timed_page_future(helpers, monkeypatch, transport, timeout=10,
                          speculative=False):
    clock = [time.time()]
    monkeypatch.setattr('cassandra.cluster.time.time', lambda: clock[0])
    if transport == 'pool':
        session = helpers.make_owned_pool_session(helpers.host1)
        pool, connection = helpers.make_owned_pool(helpers.host1)
        session._pools[helpers.host1] = pool
    else:
        initial, connection, _host = make_fallback(helpers, RetryPolicy())
        session = initial.session
    timers = []

    def create_timer(delay, callback):
        timer = Mock(delay=delay, callback=callback)
        timers.append(timer)
        return timer

    session.cluster.connection_class.create_timer.side_effect = create_timer
    query = SimpleStatement('SELECT * FROM ks.t', is_idempotent=True)
    plan = Mock()
    plan.next_execution.return_value = 1 if speculative else -1
    future = ResponseFuture(session, QueryMessage(query.query_string,
                                                ConsistencyLevel.QUORUM),
                            query, timeout, speculative_execution_plan=plan)
    return future, connection, timers, clock


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('decision', [RetryPolicy.IGNORE, RetryPolicy.RETHROW])
@pytest.mark.parametrize('timeout', [10, None])
@pytest.mark.parametrize('registration', ['late', 'registered'])
def test_terminal_publication_preserves_callback_started_page(
        helpers, monkeypatch, transport, decision, timeout, registration):
    future, connection, timers, clock = make_timed_page_future(
        helpers, monkeypatch, transport, timeout=timeout)
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)
    (callback[0] if isinstance(callback, tuple) else callback)(
        make_page_response(helpers, 1, b'page two'))
    future.start_fetching_next_page()
    old_timer = future._timer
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
        page.append((future._req_id, connection._requests[future._req_id],
                     future._timer, future._timer_token))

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
    request_id, request_callback, timer, token = page[0]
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
    if timeout is None:
        assert not timers and timer is None and token is None
        connection._requests.pop(request_id)
        (request_callback[0] if isinstance(request_callback, tuple)
         else request_callback)(make_page_response(helpers, 3))
        assert future._event.wait(1), 'unbounded page did not complete'
        assert future._final_exception is None
        assert connection.in_flight == 0
    else:
        assert timer is not None, 'the next page has no timeout timer'
        assert timer is not old_timer and token is future._timer_token
        assert future._timer_generation == 2 and timer.delay == timeout
        assert future._time_remaining == timeout
        old_timer.cancel.assert_called_once()
        timer.cancel.assert_not_called()
        old_timer.callback()  # A canceled callback already dispatched may run.
        assert future._timer is timer and future._timer_token is token
        assert connection._requests[request_id] is request_callback
        assert not future._event.is_set()
        clock[0] += timeout
        timer.callback()
        assert future._event.wait(1), 'unanswered next page did not time out'
        assert isinstance(future._final_exception, OperationTimedOut)
        assert request_id in connection.orphaned_request_ids
        assert future._timer is None and future._timer_token is None
        if transport == 'control':
            assert (connection, request_id) not in future._control_connection_requests
            assert control._application_requests_in_flight == 0


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('completion', ['next_page', 'current'])
@pytest.mark.parametrize('dispatch', [
    'retry_task', 'same_host_entry', 'same_host_exhausted', 'prepare_failure',
    'send_query', 'send_empty', 'send_fallback', 'admission', 'speculation'])
def test_expired_page_dispatch_cannot_timeout_next_page(
        helpers, monkeypatch, transport, completion, dispatch):
    future, connection, timers, clock = make_timed_page_future(
        helpers, monkeypatch, transport)
    assert future.send_request()
    host = helpers.host1
    original = ConnectionException('old page retry failure')
    context = _RetryContext(True, host, original, future._page_generation)
    timeout = future._on_timeout
    observed = []

    # Complete the old page and admit the next one at the precise boundary
    # after an expiry decision, before its timeout handler acquires admission.
    with monkeypatch.context() as boundary:
        def dispatch_after_page_transition(*args, **kwargs):
            boundary.undo()
            if completion == 'current':
                request_id = future._req_id
                original_callback = connection._requests[request_id]
                observed.append(request_id)
                timeout(*args, **kwargs)
                assert future._event.wait(1), 'current page did not time out'
                assert isinstance(future._final_exception, OperationTimedOut)
                assert request_id in connection.orphaned_request_ids
                assert future._timer is None and future._timer_token is None
                if transport == 'control':
                    # Control orphans retain a cleanup-only callback and a
                    # keyspace barrier until their late response arrives.
                    control = future.session.cluster.control_connection
                    key = connection, request_id
                    cleanup = connection._requests[request_id][0]
                    assert cleanup is not original_callback[0]
                    assert key not in future._control_connection_requests
                    assert key in control._application_orphaned_requests
                    assert control._application_requests_in_flight == 0
                    cleanup(make_page_response(helpers, 1))
                    assert key not in control._application_orphaned_requests
                    assert isinstance(future._final_exception, OperationTimedOut)
                else:
                    assert request_id not in connection._requests
                return
            callback = connection._requests.pop(future._req_id)
            (callback[0] if isinstance(callback, tuple) else callback)(
                make_page_response(helpers, 1, b'next'))
            future.start_fetching_next_page()
            request_id = future._req_id
            callback = connection._requests[request_id]
            timer, token = future._timer, future._timer_token
            observed.append(request_id)
            timeout(*args, **kwargs)

            # A stale expiry must preserve every owner of the admitted page,
            # including flags which could refuse a later speculative send.
            assert future._page_generation == 1
            assert future._final_exception is None
            assert not future._event.is_set()
            assert not future._timeout_before_send
            assert future._time_remaining == 10
            assert future._connection is connection
            assert future._req_id == request_id
            assert connection._requests[request_id] is callback
            assert request_id not in connection.orphaned_request_ids
            assert connection.in_flight == 1
            assert future._timer is timer and future._timer_token is token
            assert future._timer_generation == 1
            timer.cancel.assert_not_called()
            if transport == 'control':
                owner = future._control_connection_requests[(connection, request_id)]
                assert owner is callback[0]
            else:
                assert future._request_callback() is callback
                assert future._request_pool is future.session._pools[host]
            connection._requests.pop(request_id)
            (callback[0] if isinstance(callback, tuple) else callback)(
                make_page_response(helpers, 2))
            assert future._event.wait(1), 'surviving next page did not complete'
            assert future.result().current_rows == [(['v'], [(2,)])]
            assert connection.in_flight == 0
            timer.cancel.assert_called_once()

        boundary.setattr(future, '_on_timeout', dispatch_after_page_transition)
        if dispatch in ('retry_task', 'same_host_entry', 'prepare_failure',
                        'speculation'):
            clock[0] += 11
        elif dispatch in ('same_host_exhausted', 'send_query'):
            def unavailable_after_deadline(*args, **kwargs):
                clock[0] += 11
                return None
            boundary.setattr(future, '_query', unavailable_after_deadline)
            boundary.setattr(future, '_fallback_to_control_connection', lambda: False)
            future.query_plan = iter([host])
        elif dispatch == 'send_empty':
            future.query_plan = iter([])
            future._timeout_before_send = True
        elif dispatch == 'send_fallback':
            future.query_plan = iter([])
            def unavailable_fallback():
                clock[0] += 11
                return False
            boundary.setattr(future, '_fallback_to_control_connection', unavailable_fallback)
        else:
            owner = (future.session._pools[host] if transport == 'pool' else future)
            name = 'borrow_connection' if transport == 'pool' else '_borrow_control_connection'
            borrow = getattr(owner, name)

            def expired_borrow(*args, **kwargs):
                borrowed = borrow(*args, **kwargs)
                clock[0] += 11
                # The pool fixture normally reuses one ID. This additional
                # borrow must not reuse the still-outstanding initial stream.
                return (borrowed[0], 2) if transport == 'pool' else borrowed

            boundary.setattr(owner, name, expired_borrow)

        if dispatch == 'retry_task':
            future._retry_task(True, host, page_generation=0, retry_error=original)
        elif dispatch in ('same_host_entry', 'same_host_exhausted'):
            future._retry_same_host(context)
        elif dispatch == 'prepare_failure':
            # Legacy callers may omit the explicit page argument while the
            # retained retry context still names its original generation.
            future._retry_after_prepare_failure(False, context)
        elif dispatch == 'admission':
            if transport == 'pool':
                future._query(host, page_generation=0)
            else:
                future._control_connection_query_attempted = False
                future._query_control_connection(page_generation=0)
        elif dispatch == 'speculation':
            future._on_speculative_execute(page_generation=0)
        else:
            future.send_request(page_generation=0)
    assert len(observed) == 1, 'the selected expiry branch was not exercised'


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_admitted_later_page_times_out_without_response(helpers, monkeypatch, transport):
    future, connection, timers, clock = make_timed_page_future(
        helpers, monkeypatch, transport)
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)
    (callback[0] if isinstance(callback, tuple) else callback)(
        make_page_response(helpers, 1, b'next'))
    timers[0].cancel.assert_called_once()
    clock[0] += 20  # Application work between completed and requested pages.
    future.start_fetching_next_page()
    request_id = future._req_id
    assert request_id in connection._requests  # This page was actually sent.
    assert len(timers) == 2, 'admitted later page has no client timeout timer'
    assert timers[1].delay == 10
    clock[0] += 10
    timers[1].callback()
    assert future._event.wait(1), 'unanswered page was not timed out'
    with pytest.raises(OperationTimedOut):
        future.result()
    assert request_id in connection.orphaned_request_ids


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('speculative', [False, True])
def test_cancelled_previous_page_timer_preserves_current_request(
        helpers, monkeypatch, transport, speculative):
    future, connection, timers, _clock = make_timed_page_future(
        helpers, monkeypatch, transport, speculative=speculative)
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)
    (callback[0] if isinstance(callback, tuple) else callback)(
        make_page_response(helpers, 1, b'next'))
    future.start_fetching_next_page()
    assert len(timers) == 2, 'later page needs its own timer'
    current_callback = connection._requests[future._req_id]
    sends = (connection.send_msg if transport == 'pool' else connection.push)
    sent_count = sends.call_count
    timers[0].callback()  # Cancellation may lose a race to callback dispatch.
    assert not future._event.is_set()
    assert future._final_exception is None
    assert connection._requests[future._req_id] is current_callback
    assert not connection.orphaned_request_ids
    assert sends.call_count == sent_count
    assert future._timer is timers[1]
    timers[1].cancel.assert_not_called()


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_dispatched_speculative_timer_cannot_consume_its_replacement(
        helpers, monkeypatch, transport):
    future, connection, timers, _clock = make_timed_page_future(
        helpers, monkeypatch, transport, speculative=True)
    assert future.send_request()
    timers[0].callback()
    assert len(timers) == 2
    current_request = connection._requests[future._req_id]
    timers[0].callback()  # A replaced callback still belongs to this page.
    assert len(timers) == 2
    assert future._timer is timers[1]
    timers[1].cancel.assert_not_called()
    assert not future._event.is_set()
    assert connection._requests[future._req_id] is current_request


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('timeout', [None, 10])
def test_later_page_completion_releases_only_its_timer(
        helpers, monkeypatch, transport, timeout):
    future, connection, timers, _clock = make_timed_page_future(
        helpers, monkeypatch, transport, timeout=timeout)
    assert future.send_request()
    for value, paging_state in [(1, b'next'), (2, None)]:
        callback = connection._requests.pop(future._req_id)
        (callback[0] if isinstance(callback, tuple) else callback)(
            make_page_response(helpers, value, paging_state))
        assert future._event.wait(1), 'page response was not delivered'
        assert future.result().current_rows == [(['v'], [(value,)])]
        assert future._timer is None
        if timeout is not None:
            assert len(timers) == value
            timers[-1].cancel.assert_called_once()
        else:
            assert not timers
        if paging_state:
            future.start_fetching_next_page()


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_timeout_already_dispatched_for_previous_page_cannot_orphan_current_page(
        helpers, monkeypatch, transport):
    future, connection, timers, _clock = make_timed_page_future(
        helpers, monkeypatch, transport)
    assert future.send_request()
    first_callback = connection._requests[future._req_id]
    entered, release = threading.Event(), threading.Event()
    failures = []

    def timeout():
        try:
            timers[0].callback()
        except BaseException as error:
            failures.append(error)

    worker = threading.Thread(target=timeout, daemon=True)
    if transport == 'pool':
        lock = connection.lock

        class TimeoutBoundary:
            def acquire(self, *args, **kwargs):
                if threading.get_ident() == worker.ident and not entered.is_set():
                    entered.set()
                    assert release.wait(2), 'timeout boundary was not released'
                return lock.acquire(*args, **kwargs)

            def release(self):
                return lock.release()

            def __enter__(self):
                self.acquire()

            def __exit__(self, *args):
                self.release()

        monkeypatch.setattr(connection, 'lock', TimeoutBoundary())
    else:
        orphan = future._orphan_control_connection_request

        def orphan_after_publication(*args, **kwargs):
            entered.set()
            assert release.wait(2), 'timeout boundary was not released'
            return orphan(*args, **kwargs)

        monkeypatch.setattr(future, '_orphan_control_connection_request',
                            orphan_after_publication)
    worker.start()
    try:
        assert entered.wait(2), 'timeout did not reach request ownership boundary'
        connection._requests.pop(future._req_id)
        (first_callback[0] if isinstance(first_callback, tuple) else first_callback)(
            make_page_response(helpers, 1, b'next'))
        future.start_fetching_next_page()
        current_request = connection._requests[future._req_id]
    finally:
        release.set()
        worker.join(2)
    assert not worker.is_alive(), 'timeout did not finish'
    assert not failures
    assert future._final_exception is None
    assert not future._event.is_set()
    assert connection._requests[future._req_id] is current_request
    assert not connection.orphaned_request_ids
    assert future._timer is timers[1]
    timers[1].cancel.assert_not_called()


@pytest.mark.parametrize('transport', ['pool', 'control'])
def test_speculation_already_dispatched_for_previous_page_cannot_send_current_page(
        helpers, monkeypatch, transport):
    future, connection, timers, _clock = make_timed_page_future(
        helpers, monkeypatch, transport, speculative=True)
    assert future.send_request()
    entered, release = threading.Event(), threading.Event()
    send = future.send_request
    failures = []

    def send_after_publication(*args, **kwargs):
        if kwargs.get('is_speculative'):
            entered.set()
            assert release.wait(2), 'speculative send boundary was not released'
        return send(*args, **kwargs)

    monkeypatch.setattr(future, 'send_request', send_after_publication)

    def speculate():
        try:
            timers[0].callback()
        except BaseException as error:
            failures.append(error)

    worker = threading.Thread(target=speculate, daemon=True)
    worker.start()
    try:
        assert entered.wait(2), 'speculation did not reach send boundary'
        callback = connection._requests.pop(future._req_id)
        (callback[0] if isinstance(callback, tuple) else callback)(
            make_page_response(helpers, 1, b'next'))
        future.start_fetching_next_page()
        current_request = connection._requests[future._req_id]
        pool, replacement = helpers.make_owned_pool(helpers.host2, request_id=3)
        future.session._pools[helpers.host2] = pool
        # Leave another eligible coordinator in this page's plan. An unbound
        # old speculative task would otherwise appear harmless on exhaustion.
        future.query_plan = iter([helpers.host2])
    finally:
        release.set()
        worker.join(2)
    assert not worker.is_alive(), 'speculation did not finish'
    assert not failures
    sends = connection.send_msg if transport == 'pool' else connection.push
    assert sends.call_count == 2  # Exactly the first and second page sends.
    replacement.send_msg.assert_not_called()
    assert not future._event.is_set()
    assert connection._requests[future._req_id] is current_request
    assert future._timer is timers[1]
    timers[1].cancel.assert_not_called()


@pytest.mark.parametrize('transport', ['pool', 'control'])
@pytest.mark.parametrize('expire_during_borrow', [False, True])
def test_next_page_has_own_admission_deadline(helpers, monkeypatch, transport,
                                             expire_during_borrow):
    clock = [time.time()]
    monkeypatch.setattr('cassandra.cluster.time.time', lambda: clock[0])
    if transport == 'pool':
        session = helpers.make_owned_pool_session(helpers.host1)
        pool, connection = helpers.make_owned_pool(helpers.host1)
        session._pools[helpers.host1] = pool
        future = helpers.make_response_future(session)
        send = connection.send_msg
        borrow_owner, borrow_name = pool, 'borrow_connection'
    else:
        future, connection, _host = make_fallback(helpers, RetryPolicy())
        send = connection.push
        borrow_owner, borrow_name = future, '_borrow_control_connection'
    future.timeout = 10
    assert future.send_request()
    callback = connection._requests.pop(future._req_id)
    (callback[0] if isinstance(callback, tuple) else callback)(
        make_page_response(helpers, 1, b'next'))
    assert future._event.is_set()
    previous_sends = send.call_count
    borrow = getattr(borrow_owner, borrow_name)

    def borrow_next_page(*args, **kwargs):
        result = borrow(*args, **kwargs)
        if expire_during_borrow:
            clock[0] += 11
        return result

    monkeypatch.setattr(borrow_owner, borrow_name, borrow_next_page)
    if not expire_during_borrow:
        clock[0] += 11  # The application consumed the completed page slowly.
    future.start_fetching_next_page()
    if expire_during_borrow:
        assert isinstance(future._final_exception, OperationTimedOut)
        assert send.call_count == previous_sends
    else:
        assert future._final_exception is None
        assert send.call_count == previous_sends + 1
        assert future._time_remaining == 10
