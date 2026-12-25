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

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from itertools import cycle, product
from unittest.mock import Mock, patch
import gc
import time
import threading
from queue import Empty, PriorityQueue, Queue
import sys
import platform
import uuid

from cassandra import OperationTimedOut
from cassandra.cluster import Cluster, EXEC_PROFILE_DEFAULT, Session
from cassandra.concurrent import (ConcurrentExecutorGenResults,
                                  execute_concurrent,
                                  execute_concurrent_async,
                                  execute_concurrent_with_args)
from cassandra.pool import Host
from cassandra.policies import SimpleConvictionPolicy
from tests.unit.utils import mock_session_pools
import pytest


class MockResponseResponseFuture():
    """
    This is a mock ResponseFuture. It is used to allow us to hook into the underlying session
    and invoke callback with various timing.
    """

    _query_trace = None
    _col_names = None
    _col_types = None

    # a list pending callbacks, these will be prioritized in reverse or normal orderd
    pending_callbacks = PriorityQueue()

    def __init__(self, reverse):

        # if this is true invoke callback in the reverse order then what they were insert
        self.reverse = reverse
        # hardcoded to avoid paging logic
        self.has_more_pages = False

        if(reverse):
            self.priority = 100
        else:
            self.priority = 0

    def add_callback(self, fn, *args, **kwargs):
        """
        This is used to add a callback our pending list of callbacks.
        If reverse is specified we will invoke the callback in the opposite order that we added it
        """
        time_added = time.time()
        self.pending_callbacks.put((self.priority, (fn, args, kwargs, time_added)))
        if not reversed:
            self.priority += 1
        else:
            self.priority -= 1

    def add_callbacks(self, callback, errback,
                      callback_args=(), callback_kwargs=None,
                      errback_args=(), errback_kwargs=None):

        self.add_callback(callback, *callback_args, **(callback_kwargs or {}))

    def get_next_callback(self):
        return self.pending_callbacks.get()

    def has_next_callback(self):
        return not self.pending_callbacks.empty()

    def has_more_pages(self):
        return False

    def clear_callbacks(self):
        return


class DeferredResponseFuture(object):
    """Minimal ResponseFuture whose outcome is controlled by a test."""

    _query_trace = None
    _col_names = None
    _col_types = None
    has_more_pages = False

    def __init__(self):
        self._callback = None
        self._errback = None
        self.attached = False

    def add_callbacks(self, callback, errback,
                      callback_args=(), callback_kwargs=None,
                      errback_args=(), errback_kwargs=None):
        self._callback = (
            callback, callback_args, callback_kwargs or {})
        self._errback = (
            errback, errback_args, errback_kwargs or {})
        self.attached = True

    def succeed(self, result):
        callback, args, kwargs = self._callback
        callback(result, *args, **kwargs)

    def fail(self, exc):
        errback, args, kwargs = self._errback
        errback(exc, *args, **kwargs)

    def clear_callbacks(self):
        self._callback = None
        self._errback = None


class ReadyDeferredResponseFuture(DeferredResponseFuture):
    """DeferredResponseFuture that other threads may complete safely."""

    def __init__(self):
        super(ReadyDeferredResponseFuture, self).__init__()
        self.callbacks_added = threading.Event()

    def add_callbacks(self, *args, **kwargs):
        super(ReadyDeferredResponseFuture, self).add_callbacks(*args, **kwargs)
        self.callbacks_added.set()

    def succeed(self, result):
        assert self.callbacks_added.wait(1.0)
        super(ReadyDeferredResponseFuture, self).succeed(result)


class ImmediateFailedResponseFuture(object):

    def __init__(self, error):
        self.error = error

    def add_callbacks(self, callback, errback,
                      callback_args=(), callback_kwargs=None,
                      errback_args=(), errback_kwargs=None):
        errback(self.error, *errback_args, **(errback_kwargs or {}))


class PumpFailure(BaseException):
    pass


class FalseyException(Exception):

    def __bool__(self):
        return False


class TimedCallableInvoker(threading.Thread):
    """
    This is a local thread which is runs and invokes all the callbacks on the pending callback queue.
    The slowdown flag can used to invoke random slowdowns in our simulate queries.
    """
    def __init__(self, handler, slowdown=False):
        super(TimedCallableInvoker, self).__init__()
        self.slowdown = slowdown
        self._stopper = threading.Event()
        self.handler = handler

    def stop(self):
        self._stopper.set()

    def stopped(self):
        return self._stopper.isSet()

    def run(self):
        while(not self.stopped()):
            if(self.handler.has_next_callback()):
                pending_callback = self.handler.get_next_callback()
                priority_num = pending_callback[0]
                if (priority_num % 10) == 0 and self.slowdown:
                    self._stopper.wait(.1)
                callback_args = pending_callback[1]
                fn, args, kwargs, time_added = callback_args
                fn([time_added], *args, **kwargs)
            self._stopper.wait(.001)
        return

class ConcurrencyTest((unittest.TestCase)):

    def enable_async_submit(self, session, max_workers=2):
        executor = ThreadPoolExecutor(max_workers=max_workers)
        self.addCleanup(executor.shutdown, wait=True)
        session.submit.side_effect = executor.submit
        return executor

    @staticmethod
    def wait_for_response_futures(response_futures, count, timeout=1.0):
        deadline = time.monotonic() + timeout
        while len(response_futures) < count and time.monotonic() < deadline:
            time.sleep(0.001)
        assert len(response_futures) == count
        # execute_async returns before the driver calls add_callbacks
        while (not all(getattr(f, 'attached', True) for f in list(response_futures))
               and time.monotonic() < deadline):
            time.sleep(0.001)
        assert all(getattr(f, 'attached', True) for f in list(response_futures))

    def deferred_session(self, max_workers=2,
                         response_future_class=DeferredResponseFuture):
        response_futures = []

        def execute_async(*args, **kwargs):
            response_future = response_future_class()
            response_futures.append(response_future)
            return response_future

        session = Mock()
        session.execute_async.side_effect = execute_async
        self.executor = self.enable_async_submit(session, max_workers)
        return session, response_futures

    def drain_executor(self):
        # Pumps scheduled by callbacks are queued before shutdown and run to
        # completion; later scheduling attempts are rejected.
        self.executor.shutdown(wait=True)

    def test_async_returns_before_requests_complete(self):
        session, response_futures = self.deferred_session()

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test WHERE key=?", (1,))])

        self.wait_for_response_futures(response_futures, 1)
        assert len(response_futures) == 1
        assert not result_future.done()

        response_futures[0].succeed(["value"])
        results = result_future.result(timeout=1.0)
        assert len(results) == 1
        assert results[0].success
        assert results[0].result_or_exc.one() == "value"

    def test_async_does_not_override_request_timeout(self):
        session, response_futures = self.deferred_session()
        statement = "SELECT value FROM test WHERE key=?"
        params = (1,)
        profile = object()

        result_future = execute_concurrent_async(
            session, [(statement, params)], execution_profile=profile)

        self.wait_for_response_futures(response_futures, 1)
        session.execute_async.assert_called_once_with(
            statement, params, execution_profile=profile)

        response_futures[0].succeed(["value"])
        assert result_future.result(timeout=1.0)[0].success

    def test_async_results_retain_input_order(self):
        session, response_futures = self.deferred_session()
        statements_and_params = [
            ("SELECT value FROM test WHERE key=?", (i,)) for i in range(3)
        ]

        result_future = execute_concurrent_async(
            session, statements_and_params, concurrency=3)
        self.wait_for_response_futures(response_futures, 3)
        assert len(response_futures) == 3

        response_futures[2].succeed(["two"])
        response_futures[0].succeed(["zero"])
        assert not result_future.done()
        response_futures[1].succeed(["one"])

        results = result_future.result(timeout=1.0)
        assert [result.success for result in results] == [True, True, True]
        assert [result.result_or_exc.one() for result in results] == [
            "zero", "one", "two"]

    def test_async_empty_input_returns_completed_future(self):
        session = Mock()
        self.enable_async_submit(session)

        result_future = execute_concurrent_async(session, iter(()))

        assert result_future.result(timeout=1.0) == []
        assert result_future.done()
        session.execute_async.assert_not_called()

    def test_async_rejects_non_positive_concurrency(self):
        session = Mock()

        for concurrency in (0, -1):
            with self.subTest(concurrency=concurrency):
                with pytest.raises(ValueError, match="greater than 0"):
                    execute_concurrent_async(
                        session, [("SELECT value FROM test", None)],
                        concurrency=concurrency)

        session.execute_async.assert_not_called()

    def test_async_rejects_non_integer_concurrency(self):
        session = Mock()

        for concurrency in (1.5, float('nan'), "1"):
            with self.subTest(concurrency=concurrency):
                with pytest.raises(TypeError):
                    execute_concurrent_async(
                        session, [("SELECT value FROM test", None)],
                        concurrency=concurrency)

        session.submit.assert_not_called()
        session.execute_async.assert_not_called()

    def test_async_rejects_shutdown_session(self):
        session = Mock()
        session.submit.return_value = None

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)])

        with pytest.raises(RuntimeError, match="shut down session"):
            result_future.result(timeout=1.0)
        session.execute_async.assert_not_called()

    def test_async_preserves_success_when_session_shuts_down_after_dispatch(self):
        session, response_futures = self.deferred_session()
        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)])
        self.wait_for_response_futures(response_futures, 1)

        completion_thread = []
        callback_done = threading.Event()

        def on_done(completed):
            completion_thread.append(threading.get_ident())
            callback_done.set()

        result_future.add_done_callback(on_done)
        session.submit.side_effect = None
        session.submit.return_value = None

        response_thread = threading.get_ident()
        response_futures[0].succeed(["value"])

        assert result_future.result(timeout=1.0)[0].success
        assert callback_done.wait(1.0)
        assert completion_thread != [response_thread]

    def test_async_reports_shutdown_off_response_thread_when_work_remains(self):
        session, response_futures = self.deferred_session()
        result_future = execute_concurrent_async(
            session,
            [("SELECT value FROM test", None)] * 2,
            concurrency=1)
        self.wait_for_response_futures(response_futures, 1)
        # Callback registration precedes the initial pump's completion.
        # Wait for it to stop before delivering the first response, so
        # it cannot dispatch the second statement.
        self.drain_executor()

        completion_thread = []
        callback_done = threading.Event()

        def on_done(completed):
            completion_thread.append(threading.get_ident())
            callback_done.set()

        result_future.add_done_callback(on_done)
        session.submit.side_effect = None
        session.submit.return_value = None

        response_thread = threading.get_ident()
        response_futures[0].succeed(["value"])

        with pytest.raises(RuntimeError, match="shut down session"):
            result_future.result(timeout=1.0)
        assert callback_done.wait(1.0)
        assert completion_thread != [response_thread]
        session.execute_async.assert_called_once()

    def test_async_done_callback_can_shut_down_cluster(self):
        for success in (True, False):
            with self.subTest(success=success):
                cluster = Cluster(idle_heartbeat_interval=0)
                response_futures = []

                def execute_async(*args, **kwargs):
                    response_future = DeferredResponseFuture()
                    response_futures.append(response_future)
                    return response_future

                session = Mock()
                session.cluster = cluster
                session.submit.side_effect = cluster.executor.submit
                session.execute_async.side_effect = execute_async

                error = RuntimeError("request failed")
                result_future = execute_concurrent_async(
                    session, [("SELECT value FROM test", None)],
                    raise_on_first_error=True)
                self.wait_for_response_futures(response_futures, 1)

                callback_errors = []
                callback_done = threading.Event()

                def shutdown_cluster(completed):
                    try:
                        session.cluster.shutdown()
                    except BaseException as exc:
                        callback_errors.append(exc)
                    finally:
                        callback_done.set()

                try:
                    result_future.add_done_callback(shutdown_cluster)
                    if success:
                        response_futures[0].succeed(["value"])
                    else:
                        response_futures[0].fail(error)

                    assert callback_done.wait(1.0)
                    assert callback_errors == []
                    assert cluster.is_shutdown
                    if success:
                        assert result_future.result(timeout=1.0)[0].success
                    else:
                        assert result_future.exception(timeout=1.0) is error
                finally:
                    cluster.shutdown()

    def test_async_fail_fast_completes_once(self):
        session, response_futures = self.deferred_session()
        statements_and_params = [
            ("SELECT value FROM test WHERE key=?", (i,)) for i in range(4)
        ]
        error = RuntimeError("first failure")
        late_error = RuntimeError("late failure")

        result_future = execute_concurrent_async(
            session, statements_and_params, concurrency=3,
            raise_on_first_error=True)
        self.wait_for_response_futures(response_futures, 3)
        completions = []
        callback_threads = []
        callback_done = threading.Event()

        def on_done(completed):
            completions.append(completed.exception())
            callback_threads.append(threading.get_ident())
            callback_done.set()

        result_future.add_done_callback(on_done)

        response_thread = threading.get_ident()
        response_futures[0].fail(error)
        assert result_future.exception(timeout=1.0) is error
        assert callback_done.wait(1.0)
        assert completions == [error]
        assert callback_threads != [response_thread]

        # In-flight callbacks are allowed to finish, but cannot complete the
        # aggregate Future again or schedule the remaining statement.
        response_futures[1].succeed(["late success"])
        response_futures[2].fail(late_error)
        self.drain_executor()
        assert completions == [error]
        assert result_future.exception() is error
        assert session.execute_async.call_count == 3

    def test_async_broken_iterator_during_initial_fill(self):
        session, response_futures = self.deferred_session()
        error = RuntimeError("broken input")

        def statements():
            yield "SELECT value FROM test", None
            raise error

        result_future = execute_concurrent_async(
            session, statements(), concurrency=2)
        completions = []
        callback_done = threading.Event()

        def on_done(completed):
            completions.append(completed.exception())
            callback_done.set()

        # exception() can return before done-callbacks run on the completion thread.
        result_future.add_done_callback(on_done)

        assert result_future.exception(timeout=1.0) is error
        assert callback_done.wait(1.0)
        assert completions == [error]

        # Request scheduled before iteration failed may still finish.
        response_futures[0].succeed(["late success"])
        assert completions == [error]
        assert result_future.exception() is error

    def test_async_broken_iterator_while_replenishing(self):
        session, response_futures = self.deferred_session()
        error = RuntimeError("broken input")

        def statements():
            yield "SELECT value FROM test WHERE key=?", (0,)
            yield "SELECT value FROM test WHERE key=?", (1,)
            raise error

        # With all capacity in use, the pump reads one item ahead and then
        # waits, so the failure surfaces only once a response frees capacity.
        result_future = execute_concurrent_async(
            session, statements(), concurrency=1)
        self.wait_for_response_futures(response_futures, 1)
        completions = []
        callback_done = threading.Event()

        def on_done(completed):
            completions.append(completed.exception())
            callback_done.set()

        # exception() can return before done-callbacks run on the completion thread.
        result_future.add_done_callback(on_done)
        assert not result_future.done()

        response_futures[0].succeed(["zero"])
        assert result_future.exception(timeout=1.0) is error
        assert callback_done.wait(1.0)
        assert completions == [error]

        # Second request was already in flight when iteration failed.
        response_futures[1].succeed(["late success"])
        assert completions == [error]
        assert result_future.exception() is error

    def test_async_forwards_base_exception_from_iterator(self):
        session = Mock()
        self.enable_async_submit(session)
        error = PumpFailure("broken input")

        def statements():
            raise error
            yield

        result_future = execute_concurrent_async(session, statements())

        assert result_future.exception(timeout=1.0) is error
        session.execute_async.assert_not_called()

    def test_async_forwards_base_exception_from_execute_async(self):
        session = Mock()
        self.enable_async_submit(session)
        error = PumpFailure("execute failed")
        session.execute_async.side_effect = error

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)])

        assert result_future.exception(timeout=1.0) is error
        session.execute_async.assert_called_once()

    def test_async_reports_exception_from_execute_async_as_result(self):
        session, response_futures = self.deferred_session()
        error = RuntimeError("cannot execute")
        execute_deferred = session.execute_async.side_effect

        def execute_async(*args, **kwargs):
            if session.execute_async.call_count == 1:
                raise error
            return execute_deferred(*args, **kwargs)

        session.execute_async.side_effect = execute_async

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)] * 2, concurrency=2)
        self.wait_for_response_futures(response_futures, 1)
        response_futures[0].succeed(["value"])

        results = result_future.result(timeout=1.0)
        assert results[0].success is False
        assert results[0].result_or_exc is error
        assert results[1].success
        assert results[1].result_or_exc.one() == "value"

    def test_async_fail_fast_on_exception_from_execute_async(self):
        session, response_futures = self.deferred_session()
        error = RuntimeError("cannot execute")
        session.execute_async.side_effect = error

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)] * 3, concurrency=1,
            raise_on_first_error=True)

        assert result_future.exception(timeout=1.0) is error
        self.drain_executor()
        assert session.execute_async.call_count == 1

    def test_async_preserves_success_on_shutdown_at_full_concurrency(self):
        for count in (1, 3):
            with self.subTest(count=count):
                session, response_futures = self.deferred_session()
                result_future = execute_concurrent_async(
                    session, [("SELECT value FROM test", None)] * count,
                    concurrency=count)
                self.wait_for_response_futures(response_futures, count)

                session.submit.side_effect = None
                session.submit.return_value = None
                for response_future in response_futures:
                    response_future.succeed(["value"])

                results = result_future.result(timeout=1.0)
                assert [result.success for result in results] == [True] * count

    def test_async_fail_fast_on_shutdown_after_input_exhausted(self):
        session, response_futures = self.deferred_session()
        error = RuntimeError("request failed")
        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)] * 3,
            concurrency=3, raise_on_first_error=True)
        self.wait_for_response_futures(response_futures, 3)
        self.drain_executor()

        session.submit.side_effect = None
        session.submit.return_value = None
        response_futures[1].fail(error)

        assert result_future.exception(timeout=1.0) is error

    def test_async_completes_inline_when_completion_thread_cannot_start(self):
        session = Mock()
        self.enable_async_submit(session)

        with patch("cassandra.concurrent.Thread") as thread_class:
            thread_class.return_value.start.side_effect = RuntimeError(
                "can't start new thread")
            result_future = execute_concurrent_async(session, [])
            assert result_future.result(timeout=1.0) == []
            thread_class.return_value.start.assert_called_once()

    def test_async_iterates_input_without_holding_lock(self):
        session, response_futures = self.deferred_session()
        delivered = threading.Event()

        def deliver():
            response_futures[0].succeed(["zero"])
            delivered.set()

        def statements():
            yield "SELECT value FROM test WHERE key=?", (0,)
            # A response delivered while user input is being read must not
            # wait for the pump to release the executor lock.
            threading.Thread(target=deliver, daemon=True).start()
            assert delivered.wait(1.0)
            yield "SELECT value FROM test WHERE key=?", (1,)

        result_future = execute_concurrent_async(
            session, statements(), concurrency=2)
        self.wait_for_response_futures(response_futures, 2)
        response_futures[1].succeed(["one"])

        results = result_future.result(timeout=1.0)
        assert [result.result_or_exc.one() for result in results] == [
            "zero", "one"]

    def test_async_replenishes_after_successes_from_other_thread(self):
        concurrency = 2
        count = 5
        # The future is visible before the pump attaches callbacks. Wait
        # for attachment before responding from another thread.
        session, response_futures = self.deferred_session(
            response_future_class=ReadyDeferredResponseFuture)
        in_flight_violations = []

        def respond():
            for i in range(count):
                deadline = time.monotonic() + 1.0
                while (len(response_futures) <= i and
                       time.monotonic() < deadline):
                    time.sleep(0.001)
                # Requests created so far never exceed completed + concurrency.
                if len(response_futures) > i + concurrency:
                    in_flight_violations.append(len(response_futures))
                response_futures[i].succeed([i])

        result_future = execute_concurrent_async(
            session,
            [("SELECT value FROM test WHERE key=?", (i,))
             for i in range(count)],
            concurrency=concurrency)
        responder = threading.Thread(target=respond, daemon=True)
        responder.start()

        results = result_future.result(timeout=2.0)
        responder.join(1.0)
        assert in_flight_violations == []
        assert [result.result_or_exc.one() for result in results] == list(
            range(count))

    def test_async_does_not_resume_iterator_after_exhaustion(self):
        class ResumingIterator(object):
            def __init__(self):
                self.calls = 0
                self.exhausted = threading.Event()

            def __iter__(self):
                return self

            def __next__(self):
                self.calls += 1
                if self.calls == 1:
                    return "SELECT value FROM test WHERE key=?", (0,)
                if self.calls == 2:
                    self.exhausted.set()
                    raise StopIteration
                if self.calls == 3:
                    return "SELECT value FROM test WHERE key=?", (1,)
                raise StopIteration

        session, response_futures = self.deferred_session(max_workers=1)
        statements = ResumingIterator()
        result_future = execute_concurrent_async(
            session, statements, concurrency=1)
        self.wait_for_response_futures(response_futures, 1)
        assert statements.exhausted.wait(1.0)
        pump_finished = threading.Event()
        self.executor.submit(pump_finished.set)
        assert pump_finished.wait(1.0)

        response_futures[0].succeed(["zero"])
        try:
            results = result_future.result(timeout=1.0)
        finally:
            # Let the buggy implementation finish if it submitted the item
            # exposed by calling next() again after StopIteration.
            if len(response_futures) > 1:
                response_futures[1].succeed(["late"])

        assert [result.result_or_exc.one() for result in results] == ["zero"]
        assert statements.calls == 2
        assert session.execute_async.call_count == 1

    def test_async_stress_concurrent_response_threads(self):
        count = 1000
        pending = Queue()
        completions = []
        stop = threading.Event()

        def execute_async(statement, params, **kwargs):
            response_future = ReadyDeferredResponseFuture()
            pending.put((response_future, params[0]))
            return response_future

        def respond():
            while not stop.is_set():
                try:
                    response_future, value = pending.get(timeout=0.01)
                except Empty:
                    continue
                response_future.succeed([value])

        session = Mock()
        session.execute_async.side_effect = execute_async
        self.enable_async_submit(session)
        responders = [threading.Thread(target=respond, daemon=True)
                      for _ in range(4)]
        for responder in responders:
            responder.start()
        try:
            result_future = execute_concurrent_async(
                session,
                [("SELECT value FROM test WHERE key=?", (i,))
                 for i in range(count)],
                concurrency=50)
            result_future.add_done_callback(completions.append)
            results = result_future.result(timeout=10.0)
        finally:
            stop.set()
            for responder in responders:
                responder.join(1.0)

        assert [result.result_or_exc.one() for result in results] == list(
            range(count))
        deadline = time.monotonic() + 1.0
        while not completions and time.monotonic() < deadline:
            time.sleep(0.001)
        assert completions == [result_future]

    def test_async_aggregate_future_cannot_be_cancelled(self):
        session, response_futures = self.deferred_session()

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)])

        assert result_future.running()
        assert not result_future.cancel()
        self.wait_for_response_futures(response_futures, 1)
        response_futures[0].succeed(["value"])
        assert result_future.result(timeout=1.0)[0].success

    def test_async_no_recursion_on_synchronous_errback(self):
        error = RuntimeError("immediate failure")

        class AlreadyFailedFuture(object):
            def add_callbacks(self, callback, errback,
                              callback_args=(), callback_kwargs=None,
                              errback_args=(), errback_kwargs=None):
                errback(error, *errback_args, **(errback_kwargs or {}))

        session = Mock()
        session.execute_async.return_value = AlreadyFailedFuture()
        self.enable_async_submit(session)
        count = sys.getrecursionlimit()

        result_future = execute_concurrent_async(
            session, [("SELECT value FROM test", None)] * count,
            concurrency=1, raise_on_first_error=False)

        results = result_future.result(timeout=2.0)
        assert len(results) == count
        assert all(not result.success for result in results)
        assert all(result.result_or_exc is error for result in results)

    def test_async_returns_before_input_iterator_unblocks(self):
        iterator_blocked = threading.Event()
        release_iterator = threading.Event()
        call_returned = threading.Event()
        error = RuntimeError("immediate failure")
        stopped = RuntimeError("input stopped")
        result_holder = {}

        def statements():
            yield "SELECT value FROM test", None
            iterator_blocked.set()
            release_iterator.wait(2.0)
            raise stopped

        session = Mock()
        session.execute_async.return_value = ImmediateFailedResponseFuture(error)
        self.enable_async_submit(session, max_workers=1)

        def invoke():
            result_holder['future'] = execute_concurrent_async(
                session, statements(), concurrency=1,
                raise_on_first_error=False)
            call_returned.set()

        caller = threading.Thread(target=invoke)
        caller.start()
        try:
            assert call_returned.wait(1.0)
            assert iterator_blocked.wait(1.0)
        finally:
            release_iterator.set()
            caller.join(1.0)

        assert not caller.is_alive()
        assert result_holder['future'].exception(timeout=1.0) is stopped

    def test_async_pump_yields_during_unbounded_synchronous_failures(self):
        stop = threading.Event()
        marker = threading.Event()
        call_returned = threading.Event()
        error = RuntimeError("immediate failure")
        stopped = RuntimeError("input stopped")
        result_holder = {}

        def statements():
            while not stop.is_set():
                yield "SELECT value FROM test", None
            raise stopped

        session = Mock()
        session.execute_async.return_value = ImmediateFailedResponseFuture(error)
        executor = self.enable_async_submit(session, max_workers=1)

        def invoke():
            result_holder['future'] = execute_concurrent_async(
                session, statements(), concurrency=1,
                raise_on_first_error=False)
            call_returned.set()

        caller = threading.Thread(target=invoke)
        caller.start()
        try:
            assert call_returned.wait(1.0)
            executor.submit(marker.set)
            # A bounded pump turn lets unrelated cluster-executor work run
            # even when every child request completes synchronously.
            assert marker.wait(1.0)
        finally:
            stop.set()
            caller.join(1.0)

        assert not caller.is_alive()
        assert result_holder['future'].exception(timeout=1.0) is stopped

    def test_session_concurrent_methods_delegate(self):
        session = Mock()
        statements_and_params = [("SELECT value FROM test", None)]
        profile = object()
        expected = object()

        with patch("cassandra.concurrent.execute_concurrent",
                   return_value=expected) as execute:
            result = Session.execute_concurrent(
                session, statements_and_params, 7, False, True, profile)
            assert result is expected
            execute.assert_called_once_with(
                session, statements_and_params, 7, False, True, profile)

        with patch("cassandra.concurrent.execute_concurrent_with_args",
                   return_value=expected) as execute_with_args:
            result = Session.execute_concurrent_with_args(
                session, "statement", [(1,)], concurrency=7)
            assert result is expected
            execute_with_args.assert_called_once_with(
                session, "statement", [(1,)], concurrency=7)

        with patch("cassandra.concurrent.execute_concurrent_async",
                   return_value=expected) as execute_async:
            result = Session.execute_concurrent_async(
                session, statements_and_params, 7, True, profile)
            assert result is expected
            execute_async.assert_called_once_with(
                session, statements_and_params, 7, True, profile)

    def test_session_concurrent_method_defaults(self):
        session = Mock()
        statements_and_params = [("SELECT value FROM test", None)]

        with patch("cassandra.concurrent.execute_concurrent") as execute:
            Session.execute_concurrent(session, statements_and_params)
            execute.assert_called_once_with(
                session, statements_and_params, 100, True, False,
                EXEC_PROFILE_DEFAULT)

        with patch("cassandra.concurrent.execute_concurrent_async") as execute_async:
            Session.execute_concurrent_async(session, statements_and_params)
            execute_async.assert_called_once_with(
                session, statements_and_params, 100, False,
                EXEC_PROFILE_DEFAULT)

    def test_sync_rejects_non_integer_concurrency(self):
        session = Mock()

        with pytest.raises(TypeError):
            execute_concurrent(
                session, [("SELECT value FROM test", None)], concurrency=2.5)
        session.execute_async.assert_not_called()

    def test_fail_fast_stops_scheduling_after_late_in_flight_success(self):
        for results_generator in (False, True):
            with self.subTest(results_generator=results_generator):
                session, response_futures = self.deferred_session()
                error = RuntimeError("first failure")
                completed = threading.Event()
                observed = []

                def invoke():
                    try:
                        results = execute_concurrent(
                            session,
                            [("INSERT INTO test (key) VALUES (?)", (i,))
                             for i in range(5)],
                            concurrency=2,
                            raise_on_first_error=True,
                            results_generator=results_generator)
                        if results_generator:
                            list(results)
                    except Exception as exc:
                        observed.append(exc)
                    finally:
                        completed.set()

                caller = threading.Thread(target=invoke)
                caller.start()
                self.wait_for_response_futures(response_futures, 2)

                response_futures[0].fail(error)
                assert completed.wait(1.0)
                assert observed == [error]

                # A request already in flight may still complete, but it must
                # not schedule another statement after fail-fast termination.
                response_futures[1].succeed(["late success"])
                assert session.execute_async.call_count == 2
                caller.join(1.0)
                assert not caller.is_alive()

    def test_list_results_fail_fast_raises_falsey_exception(self):
        session, response_futures = self.deferred_session()
        error = FalseyException("first failure")
        completed = threading.Event()
        outcome = {}

        def invoke():
            try:
                outcome['results'] = execute_concurrent(
                    session,
                    [("INSERT INTO test (key) VALUES (?)", (i,))
                     for i in range(5)],
                    concurrency=2,
                    raise_on_first_error=True)
            except Exception as exc:
                outcome['exception'] = exc
            finally:
                completed.set()

        caller = threading.Thread(target=invoke)
        caller.start()
        self.wait_for_response_futures(response_futures, 2)

        try:
            response_futures[0].fail(error)
            assert completed.wait(1.0)
            assert outcome.get('exception') is error
            assert 'results' not in outcome
        finally:
            # The other request was already in flight and may still finish.
            response_futures[1].succeed(["late success"])
            caller.join(1.0)

        assert not caller.is_alive()
        assert session.execute_async.call_count == 2

    def test_list_results_fail_fast_raises_during_initial_fill(self):
        pending = ReadyDeferredResponseFuture()
        error = RuntimeError("cannot execute")
        session = Mock()
        session.execute_async.side_effect = [pending, error]
        completed = threading.Event()
        outcome = {}

        def invoke():
            try:
                outcome['results'] = execute_concurrent(
                    session,
                    [("INSERT INTO test (key) VALUES (?)", (i,))
                     for i in range(2)],
                    concurrency=2,
                    raise_on_first_error=True)
            except Exception as exc:
                outcome['exception'] = exc
            finally:
                completed.set()

        caller = threading.Thread(target=invoke)
        caller.start()
        try:
            assert pending.callbacks_added.wait(1.0)
            assert completed.wait(1.0)
            assert outcome.get('exception') is error
            assert 'results' not in outcome
        finally:
            pending.succeed(["late success"])
            caller.join(1.0)

        assert not caller.is_alive()
        assert session.execute_async.call_count == 2

    def test_results_ordering_forward(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorListResults
        when queries complete in the order they were executed.
        """
        self.insert_and_validate_list_results(False, False)

    def test_results_ordering_reverse(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorListResults
        when queries complete in the reverse order they were executed.
        """
        self.insert_and_validate_list_results(True, False)

    def test_results_ordering_forward_slowdown(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorListResults
        when queries complete in the order they were executed, with slow queries mixed in.
        """
        self.insert_and_validate_list_results(False, True)

    def test_results_ordering_reverse_slowdown(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorListResults
        when queries complete in the reverse order they were executed, with slow queries mixed in.
        """
        self.insert_and_validate_list_results(True, True)

    def test_results_ordering_forward_generator(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorGenResults
        when queries complete in the order they were executed.
        """
        self.insert_and_validate_list_generator(False, False)

    def test_results_ordering_reverse_generator(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorGenResults
        when queries complete in the reverse order they were executed.
        """
        self.insert_and_validate_list_generator(True, False)

    def test_results_ordering_forward_generator_slowdown(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorGenResults
        when queries complete in the order they were executed, with slow queries mixed in.
        """
        self.insert_and_validate_list_generator(False, True)

    def test_results_ordering_reverse_generator_slowdown(self):
        """
        This tests the ordering of our various concurrent generator class ConcurrentExecutorGenResults
        when queries complete in the reverse order they were executed, with slow queries mixed in.
        """
        self.insert_and_validate_list_generator(True, True)

    def insert_and_validate_list_results(self, reverse, slowdown):
        """
        This utility method will execute submit various statements for execution using the ConcurrentExecutorListResults,
        then invoke a separate thread to execute the callback associated with the futures registered
        for those statements. The parameters will toggle various timing, and ordering changes.
        Finally it will validate that the results were returned in the order they were submitted
        :param reverse: Execute the callbacks in the opposite order that they were submitted
        :param slowdown: Cause intermittent queries to perform slowly
        """
        our_handler = MockResponseResponseFuture(reverse=reverse)
        mock_session = Mock()
        statements_and_params = zip(cycle(["INSERT INTO test3rf.test (k, v) VALUES (%s, 0)"]),
                                    [(i, ) for i in range(100)])
        mock_session.execute_async.return_value = our_handler

        t = TimedCallableInvoker(our_handler, slowdown=slowdown)
        t.start()
        results = execute_concurrent(mock_session, statements_and_params)

        while(not our_handler.pending_callbacks.empty()):
            time.sleep(.01)
        t.stop()
        self.validate_result_ordering(results)

    def insert_and_validate_list_generator(self, reverse, slowdown):
        """
        This utility method will execute submit various statements for execution using the ConcurrentExecutorGenResults,
        then invoke a separate thread to execute the callback associated with the futures registered
        for those statements. The parameters will toggle various timing, and ordering changes.
        Finally it will validate that the results were returned in the order they were submitted
        :param reverse: Execute the callbacks in the opposite order that they were submitted
        :param slowdown: Cause intermittent queries to perform slowly
        """
        our_handler = MockResponseResponseFuture(reverse=reverse)
        mock_session = Mock()
        statements_and_params = zip(cycle(["INSERT INTO test3rf.test (k, v) VALUES (%s, 0)"]),
                                    [(i, ) for i in range(100)])
        mock_session.execute_async.return_value = our_handler

        t = TimedCallableInvoker(our_handler, slowdown=slowdown)
        t.start()
        try:
            results = execute_concurrent(mock_session, statements_and_params, results_generator=True)
            self.validate_result_ordering(results)
        finally:
            t.stop()

    def validate_result_ordering(self, results):
        """
        This method will validate that the timestamps returned from the result are in order. This indicates that the
        results were returned in the order they were submitted for execution
        :param results:
        """
        last_time_added = 0
        for success, result in results:
            assert success
            current_time_added = list(result)[0]

            #Windows clock granularity makes this equal most of the times
            if "Windows" in platform.system():
                assert last_time_added <= current_time_added
            else:
                assert last_time_added < current_time_added
            last_time_added = current_time_added

    @mock_session_pools
    def test_recursion_limited(self):
        """
        Verify that recursion is controlled when raise_on_first_error=False and something is wrong with the query.

        PYTHON-585
        """
        max_recursion = sys.getrecursionlimit()
        s = Session(Cluster(), [Host("127.0.0.1", SimpleConvictionPolicy, host_id=uuid.uuid4())])
        with pytest.raises(TypeError):
            execute_concurrent_with_args(s, "doesn't matter", [('param',)] * max_recursion, raise_on_first_error=True)

        results = execute_concurrent_with_args(s, "doesn't matter", [('param',)] * max_recursion, raise_on_first_error=False)  # previously
        assert len(results) == max_recursion
        for r in results:
            assert not r[0]
            assert isinstance(r[1], TypeError)

    def test_no_recursion_on_synchronous_errback(self):
        """
        Verify that execute_concurrent does not blow the stack when every
        future completes with an error *before* add_callbacks is called
        (i.e. the errback fires synchronously inside add_callbacks).

        This exercises a different code path from test_recursion_limited:
        that test covers execute_async raising an exception, while this one
        covers execute_async returning a future whose errback fires inline.
        """
        count = sys.getrecursionlimit()
        error = Exception("immediate failure")

        class AlreadyFailedFuture:
            """A future that already has _final_exception set."""
            _query_trace = None
            _col_names = None
            _col_types = None
            has_more_pages = False

            def add_callback(self, fn, *args, **kwargs):
                pass

            def add_errback(self, fn, *args, **kwargs):
                # Fire errback synchronously, mimicking a future that
                # completed before add_callbacks was called.
                fn(error, *args, **kwargs)

            def add_callbacks(self, callback, errback,
                              callback_args=(), callback_kwargs=None,
                              errback_args=(), errback_kwargs=None):
                self.add_callback(callback, *callback_args, **(callback_kwargs or {}))
                self.add_errback(errback, *errback_args, **(errback_kwargs or {}))

            def clear_callbacks(self):
                pass

        mock_session = Mock()
        mock_session.execute_async.return_value = AlreadyFailedFuture()

        statements_and_params = [("SELECT 1", ())] * count
        results = execute_concurrent(mock_session, statements_and_params,
                                     raise_on_first_error=False)

        assert len(results) == count
        for success, result in results:
            assert not success
            assert result is error

    def test_late_response_does_not_complete_twice(self):
        """A timed-out future that later gets a (speculative) success must count once."""
        from cassandra import OperationTimedOut
        from tests.unit.test_response_future import ResponseFutureTests
        helper = ResponseFutureTests()
        helper.setUp()
        futures = []

        def execute_async(*args, **kwargs):
            futures.append(helper.make_response_future(helper.make_session()))
            return futures[-1]

        mock_session = Mock()
        mock_session.execute_async = execute_async
        out = []
        t = threading.Thread(target=lambda: out.append(execute_concurrent(
            mock_session, [("q", ())] * 2, raise_on_first_error=False)), daemon=True)
        t.start()
        try:
            deadline = time.time() + 5
            while len(futures) < 2:
                assert t.is_alive() and time.time() < deadline, "execute_concurrent did not submit two requests"
                time.sleep(0.01)
            futures[0]._set_final_exception(OperationTimedOut())
            futures[0]._set_final_result([])
            t.join(0.5)
            assert not out, "returned before the second request completed"
        finally:
            for f in futures[1:]:
                f._set_final_result([])  # release the worker even if an assertion failed
            t.join(5)
        assert [r.success for r in out[0]] == [False, True]

class _ManualFuture(object):
    """Future completed explicitly by the test, from any thread."""
    _query_trace = None
    _col_names = None
    _col_types = None
    has_more_pages = False

    def __init__(self, params, on_registered):
        self.params = params
        self._on_registered = on_registered

    def add_callbacks(self, callback, errback, callback_args=(), callback_kwargs=None,
                      errback_args=(), errback_kwargs=None):
        self.callback = lambda rows: callback(rows, *callback_args)
        self.errback = lambda exc: errback(exc, *errback_args)
        self._on_registered(self)

    def clear_callbacks(self):
        pass


def _session_with(on_registered):
    # on_registered(future) runs once execute_concurrent has attached its callbacks
    session = Mock()
    session.execute_async.side_effect = lambda stmt, params, **kw: _ManualFuture(params, on_registered)
    return session


class ConcurrentListExecutorTest(unittest.TestCase):

    def _run(self, fn, *args, **kwargs):
        # Fail instead of hanging the suite on a deadlock regression.
        out = {}

        def target():
            try:
                out['result'] = fn(*args, **kwargs)
            except BaseException as exc:
                out['exc'] = exc
        t = threading.Thread(target=target, daemon=True)
        t.start()
        t.join(10)
        assert not t.is_alive(), "execute_concurrent hung"
        if 'exc' in out:
            raise out['exc']
        return out['result']

    def test_callbacks_are_plain_functions_not_bound_methods(self):
        # A bound method per request is an allocation, and storing one on
        # the executor would create a self-cycle.
        from cassandra.concurrent import _ConcurrentExecutor
        seen = []

        def on_execute(future):
            seen.append(future)
            future.callback(['ok'])

        results = self._run(execute_concurrent,
            _session_with(on_execute), [("q", (i,)) for i in range(5)])
        assert [r.success for r in results] == [True] * 5
        assert len(seen) == 5

        registered = []
        orig = _ManualFuture.add_callbacks

        def spy(self_, callback, errback, callback_args=(), **kw):
            registered.append((callback, errback, callback_args))
            return orig(self_, callback, errback, callback_args, **kw)

        with patch.object(_ManualFuture, 'add_callbacks', spy):
            self._run(execute_concurrent, _session_with(on_execute),
                      [("q", (i,)) for i in range(3)])
        assert len(registered) == 3
        for cb, eb, args in registered:
            assert cb is _ConcurrentExecutor._on_success
            assert eb is _ConcurrentExecutor._on_error
            assert isinstance(args[0], _ConcurrentExecutor)

    def test_duplicate_completion_counted_once(self):
        # e.g. a speculative response arriving after a client timeout
        futures = []
        second_registered = threading.Event()

        def on_execute(future):
            futures.append(future)
            if future.params[0] == 0:
                future.errback(OperationTimedOut())
                future.callback(['late'])
            else:
                second_registered.set()

        out = []
        t = threading.Thread(target=lambda: out.append(execute_concurrent(
            _session_with(on_execute), [("q", (i,)) for i in range(2)], raise_on_first_error=False)),
            daemon=True)
        t.start()
        try:
            assert second_registered.wait(5), "second request never submitted"
            t.join(0.5)
            assert not out, "returned before the second request completed"
        finally:
            if len(futures) > 1:
                futures[1].callback(['r'])
        t.join(5)
        assert not t.is_alive(), "execute_concurrent hung"
        assert [r.success for r in out[0]] == [False, True]

    def test_result_storage_not_sized_by_len(self):
        # A sized lazy input must not preallocate per item, nor need a working __len__.
        class Lazy(object):
            def __init__(self, length):
                self.length = length

            def __bool__(self):
                return True

            def __iter__(self):
                return iter([("q", (0,)), ("q", (1,))])

            def __len__(self):
                if self.length is None:
                    raise ValueError("no length")
                return self.length

        for length in (sys.maxsize, None):
            results = self._run(execute_concurrent,
                _session_with(lambda future: future.callback(['r'])), Lazy(length), concurrency=1)
            assert [r.success for r in results] == [True, True]

    def test_generator_duplicate_completion_counted_once(self):
        # A duplicate report must not be yielded, block the generator, or submit more work.
        futures = []
        inline = []

        def on_execute(future):
            futures.append(future)
            if future.params[0] == 0:
                future.errback(OperationTimedOut())
                future.callback(['late'])
            elif inline:
                future.callback(['r'])

        session = _session_with(on_execute)
        results = execute_concurrent(session, [("q", (i,)) for i in range(4)],
                                     concurrency=1, raise_on_first_error=False, results_generator=True)
        assert session.execute_async.call_count == 2
        inline.append(True)
        futures[1].callback(['r'])
        results = self._run(list, results)
        assert [r.success for r in results] == [False, True, True, True]
        assert session.execute_async.call_count == 4

    def test_generator_survives_failed_paging_of_yielded_result(self):
        # Completing before add_callbacks() leaves the errback registered, so
        # a failed later page reports the same statement again.
        errbacks = []

        def on_execute(future):
            future.callback(['r'])
            errbacks.append(future.errback)

        results = execute_concurrent(_session_with(on_execute), [("q", (i,)) for i in range(4)],
                                     concurrency=2, raise_on_first_error=False, results_generator=True)

        def consume():
            seen = []
            for r in results:
                seen.append(r.success)
                if len(seen) == 1:
                    errbacks[0](OperationTimedOut())
            return seen
        assert self._run(consume) == [True] * 4

    def test_generator_window_bounded_by_unyielded_results(self):
        # A slow consumer must not let completed results pile up.
        def complete_inline(future):
            future.callback([future.params[0]])

        io_thread = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(io_thread.shutdown)

        def complete_on_io_thread(future):
            io_thread.submit(future.callback, [future.params[0]])

        concurrency, factor = 3, 2
        for on_execute in (complete_inline, complete_on_io_thread):
            with patch.object(ConcurrentExecutorGenResults, '_window_factor', factor):
                session = _session_with(on_execute)
                results = execute_concurrent(session, [("q", (i,)) for i in range(20)],
                                             concurrency=concurrency, results_generator=True)

                def consume():
                    seen = []
                    for r in results:
                        time.sleep(0.005)
                        seen.append(r.result_or_exc.one())
                        assert session.execute_async.call_count <= len(seen) + concurrency * factor
                    return seen
                assert self._run(consume) == list(range(20))

    def test_generator_slow_head_does_not_hold_back_submissions(self):
        # Later statements keep `concurrency` requests in flight until the window is full.
        futures = []
        inline = []

        def on_execute(future):
            futures.append(future)
            if inline:
                future.callback([future.params[0]])

        session = _session_with(on_execute)
        with patch.object(ConcurrentExecutorGenResults, '_window_factor', 4):
            results = execute_concurrent(session, [("q", (i,)) for i in range(20)],
                                         concurrency=3, results_generator=True)
            done = 1  # statement 0 stays pending
            while done < len(futures):
                assert len(futures) == min(done - 1 + 3, 12)
                futures[done].callback([done])
                done += 1
            assert len(futures) == 12

            inline.append(True)
            futures[0].callback([0])
            assert [r.result_or_exc.one() for r in self._run(list, results)] == list(range(20))

    def test_generator_window_not_applied_while_consumer_waits(self):
        # A slow request, not a slow consumer: keep submitting, as many as it takes.
        futures = []
        all_submitted = threading.Event()

        def on_execute(future):
            futures.append(future)
            if future.params[0] == 19:
                all_submitted.set()
            if future.params[0]:
                future.callback([future.params[0]])

        def release_head():
            submitted.append(all_submitted.wait(5))
            futures[0].callback([0])

        submitted = []
        with patch.object(ConcurrentExecutorGenResults, '_window_factor', 1):
            results = execute_concurrent(_session_with(on_execute), [("q", (i,)) for i in range(20)],
                                         concurrency=2, results_generator=True)
            assert len(futures) == 2
            releaser = threading.Thread(target=release_head, daemon=True)
            releaser.start()
            assert [r.result_or_exc.one() for r in self._run(list, results)] == list(range(20))
            releaser.join(5)
        assert submitted == [True]

    def test_generator_window_applies_once_awaited_result_arrives(self):
        # Statements completing inline must not drain the input before the consumer wakes.
        futures = []

        def on_execute(future):
            futures.append(future)
            if len(futures) > 2:
                future.errback(OperationTimedOut())

        with patch.object(ConcurrentExecutorGenResults, '_window_factor', 1):
            executor = ConcurrentExecutorGenResults(
                _session_with(on_execute), [("q", (i,)) for i in range(50)], EXEC_PROFILE_DEFAULT)
            results = executor.execute(2, False)

            def release_head():
                while not executor._waiting:
                    time.sleep(0.001)
                futures[0].callback([0])

            releaser = threading.Thread(target=release_head, daemon=True)
            releaser.start()
            assert self._run(next, results).success
            releaser.join(5)
        assert len(futures) == 2

    def _abandonable(self, on_execute):
        session = _session_with(on_execute)
        patcher = patch('cassandra.concurrent.start_new_thread', side_effect=lambda fn, args: fn(*args))
        self.start_thread = patcher.start()
        self.addCleanup(patcher.stop)
        with patch.object(ConcurrentExecutorGenResults, '_window_factor', 1):
            executor = ConcurrentExecutorGenResults(
                session, [("q", (i,)) for i in range(50)], EXEC_PROFILE_DEFAULT)
            return session, executor, executor.execute(2, False)

    def test_abandoned_generator_executes_remaining_statements(self):
        def complete_inline(future):
            future.callback([future.params[0]])

        for reads in (0, 1, 5):
            session, executor, results = self._abandonable(complete_inline)
            for _ in range(reads):
                next(results)
            assert session.execute_async.call_count == 2 + max(reads - 1, 0)
            del results
            gc.collect()
            assert session.execute_async.call_count == 50
            assert not executor._completed

    def test_abandoned_generator_keeps_concurrency_and_no_results(self):
        # Interrupted (e.g. Ctrl-C) while requests are in flight.
        futures = []
        session, executor, results = self._abandonable(futures.append)
        executor._condition.wait = Mock(side_effect=KeyboardInterrupt)
        futures[1].callback([1])
        with pytest.raises(KeyboardInterrupt):
            next(results)
        done = {1}
        while len(done) < 50:
            idx = min(set(range(len(futures))) - done)
            futures[idx].callback([idx])
            done.add(idx)
            assert len(futures) - len(done) <= 2
            assert not executor._completed
        assert len(futures) == 50

    def test_finished_generator_is_not_abandoned(self):
        _, _, results = self._abandonable(lambda future: future.callback([future.params[0]]))
        assert len(self._run(list, results)) == 50
        self.start_thread.assert_not_called()

        session = _session_with(lambda future: future.errback(OperationTimedOut()))
        with pytest.raises(OperationTimedOut):
            self._run(list, execute_concurrent(session, [("q", (0,)), ("q", (1,))], results_generator=True))
        self.start_thread.assert_not_called()

    def test_closing_generator_when_no_thread_can_start(self):
        _, _, results = self._abandonable(lambda future: None)
        self.start_thread.side_effect = RuntimeError("can't start new thread")
        with self.assertLogs('cassandra.concurrent', 'WARNING') as logs:
            results.close()
        assert "can't start new thread" in logs.output[0]

    def test_interrupted_submission_does_not_lose_statements(self):
        # Ctrl-C inside execute_async(): in the consumer's refill, or in the initial fill.
        for interrupted in (1, 2):
            futures = []

            def on_execute(future):
                futures.append(future)
                if len(futures) == interrupted + 1:
                    raise KeyboardInterrupt()
                if interrupted == 1 or len(futures) > 2:
                    future.callback([future.params[0]])

            concurrency = 1 if interrupted == 1 else 3
            session = _session_with(on_execute)
            with patch.object(ConcurrentExecutorGenResults, '_window_factor', 1), \
                    patch('cassandra.concurrent.start_new_thread', side_effect=lambda fn, args: fn(*args)):
                with pytest.raises(KeyboardInterrupt):
                    for _ in execute_concurrent(session, [("q", (i,)) for i in range(20)],
                                                concurrency=concurrency, results_generator=True):
                        pass
                if interrupted == 2:
                    futures[0].callback([0])
            assert len(futures) == 20

    def test_abandoned_generator_logs_iterable_error(self):
        def statements():
            yield ("q", (0,))
            yield ("q", (1,))
            raise ValueError("bad input")

        patcher = patch('cassandra.concurrent.start_new_thread', side_effect=lambda fn, args: fn(*args))
        patcher.start()
        self.addCleanup(patcher.stop)
        # Pulled only after closing (window full), or already failed when closed.
        for factor in (1, 2):
            with patch.object(ConcurrentExecutorGenResults, '_window_factor', factor):
                results = execute_concurrent(
                    _session_with(lambda future: future.callback([future.params[0]])), statements(),
                    concurrency=2, results_generator=True)
                with self.assertLogs('cassandra.concurrent', 'ERROR') as logs:
                    results.close()
                assert len(logs.output) == 1 and "bad input" in logs.output[0]

        # Not logged when the consumer gets it.
        with self.assertNoLogs('cassandra.concurrent'), pytest.raises(ValueError):
            self._run(list, execute_concurrent(
                _session_with(lambda future: future.callback([future.params[0]])), statements(),
                results_generator=True))

    def test_late_error_after_success_is_ignored(self):
        def on_execute(future):
            future.callback(['ok'])
            if future.params[0] == 0:
                future.errback(OperationTimedOut())

        results = self._run(execute_concurrent,
            _session_with(on_execute), [("q", (i,)) for i in range(3)],
            concurrency=1, raise_on_first_error=True)
        assert [r.success for r in results] == [True, True, True]

    def test_returned_list_is_not_changed_by_a_late_report(self):
        # A failed later page reports an already completed statement again.
        errbacks = []

        def on_execute(future):
            future.callback(['r'])
            errbacks.append(future.errback)

        results = execute_concurrent(_session_with(on_execute), [("q", (i,)) for i in range(3)],
                                     raise_on_first_error=False)
        results.pop()
        results[0] = None
        errbacks[2](OperationTimedOut())
        errbacks[0](OperationTimedOut())
        assert len(results) == 2
        assert results[0] is None

    def test_iterable_errors_propagate(self):
        def broken(exc):
            for i in range(5):
                yield ("q", (i,))
            raise exc

        def complete_inline(future):
            future.callback(['r'])

        def complete_on_io_thread(future):
            threading.Thread(target=future.callback, args=(['r'],), daemon=True).start()

        for on_execute in (complete_inline, complete_on_io_thread):
            for exc in (ValueError("boom"), GeneratorExit()):
                with pytest.raises(type(exc)):
                    self._run(execute_concurrent,
                        _session_with(on_execute), broken(exc), concurrency=2,
                        raise_on_first_error=False)

    def test_generator_exit_from_a_completion_reaches_the_consumer(self):
        # Even when the completion runs on the thread that created the generator.
        def statements():
            yield ("q", (0,))
            raise SystemExit()

        futures = []
        results = execute_concurrent(_session_with(futures.append), statements(),
                                     concurrency=1, results_generator=True)
        futures[0].callback(['r'])
        got = []

        def consume():
            for result in results:
                got.append(result)
        with pytest.raises(SystemExit):
            self._run(consume)
        assert len(got) == 1

    def test_generator_iterable_errors_propagate_after_earlier_results(self):
        def broken(exc):
            for i in range(5):
                yield ("q", (i,))
            raise exc

        def complete_inline(future):
            future.callback(['r'])

        def complete_on_io_thread(future):
            threading.Thread(target=future.callback, args=(['r'],), daemon=True).start()

        # concurrency=10 makes the iterable fail during the initial fill.
        for on_execute, concurrency in product((complete_inline, complete_on_io_thread), (2, 10)):
            for exc in (ValueError("boom"), GeneratorExit()):
                got = []

                def consume():
                    for result in execute_concurrent(
                            _session_with(on_execute), broken(exc), concurrency=concurrency,
                            raise_on_first_error=False, results_generator=True):
                        got.append(result)
                with pytest.raises(type(exc)):
                    self._run(consume)
                # Exit exceptions are raised at once when pulled on the consumer's thread.
                if isinstance(exc, Exception):
                    assert len(got) == 5

    def test_generator_exit_during_refill_is_not_delayed(self):
        # The refill runs on the thread consuming the generator, here not the creating one.
        def statements():
            yield ("q", (0,))
            yield ("q", (1,))
            raise SystemExit()

        futures = []
        got = []

        def consume():
            for result in results:
                got.append(result)
        # A full window leaves the pull that fails to the consumer.
        with patch.object(ConcurrentExecutorGenResults, '_window_factor', 1):
            results = execute_concurrent(_session_with(futures.append), statements(),
                                         concurrency=2, results_generator=True)
            futures[0].callback(['r'])
            with pytest.raises(SystemExit):
                self._run(consume)
        assert len(got) == 1

    def test_generator_exit_exceptions_are_not_delayed(self):
        class Interrupted(object):
            pulls = 0
            def __init__(self, exc): self.exc = exc
            def __iter__(self): return self
            def __next__(self):
                self.pulls += 1
                if self.pulls == 2:
                    raise self.exc
                return ("q", (self.pulls,))

        for exc in (KeyboardInterrupt(), SystemExit()):
            futures = []
            session = _session_with(futures.append)
            with pytest.raises(type(exc)):
                execute_concurrent(session, Interrupted(exc), concurrency=2, results_generator=True)
            # Requests already in flight must not submit more.
            futures[0].callback(['r'])
            assert session.execute_async.call_count == 1

    def test_fail_fast_stops_consuming_input(self):
        consumed = []

        def statements():
            for i in range(20000):
                consumed.append(i)
                yield ("q", (i,))

        held = []

        def complete_inline(future):
            if future.params[0] == 0:
                future.errback(ValueError("first"))
            else:
                future.callback(['r'])

        def fail_first_on_io_thread(future):
            # Successes are held so they cannot legitimately replenish before the failure.
            if future.params[0] == 0:
                threading.Thread(target=future.errback, args=(ValueError("first"),), daemon=True).start()
            else:
                held.append(future)

        for on_execute in (complete_inline, fail_first_on_io_thread):
            del consumed[:]
            try:
                with pytest.raises(ValueError, match="first"):
                    self._run(execute_concurrent,
                        _session_with(on_execute), statements(), concurrency=5,
                        raise_on_first_error=True)
            finally:
                for future in held:
                    future.callback(['r'])
            assert len(consumed) <= 5

    def test_exhausted_iterator_not_advanced_again(self):
        class Counting(object):
            calls = 0
            def __init__(self): self.it = iter([("q", (0,)), ("q", (1,))])
            def __iter__(self): return self
            def __next__(self):
                Counting.calls += 1
                return next(self.it)

        def complete_inline(future):
            future.callback(['r'])

        for gen in (False, True):
            Counting.calls = 0
            results = self._run(execute_concurrent, _session_with(complete_inline), Counting(),
                                concurrency=2, results_generator=gen)
            assert len(self._run(list, results)) == 2
            assert Counting.calls == 3  # 2 items + one StopIteration

    @pytest.mark.skipif(not sys.platform.startswith('linux'), reason="ru_nvcsw is only reliable on Linux")
    def test_list_executor_does_not_block_per_request(self):
        # Inline submission from the IO thread should not context-switch per request.
        import resource
        pending = deque()
        stop = threading.Event()

        def io_loop():
            # Spin so the fake IO thread adds no wakeups of its own; RUSAGE_SELF still
            # counts every thread, so the bound below is deliberately loose.
            while not stop.is_set():
                try:
                    future = pending.popleft()
                except IndexError:
                    continue
                future.callback(['r'])

        io_thread = threading.Thread(target=io_loop, daemon=True)
        io_thread.start()
        try:
            session = _session_with(pending.append)
            n = 2000
            self._run(execute_concurrent, session, [("q", (0,))] * 100, raise_on_first_error=False)  # warm up
            before = resource.getrusage(resource.RUSAGE_SELF).ru_nvcsw
            results = self._run(execute_concurrent, session, [("q", (i,)) for i in range(n)],
                                raise_on_first_error=False)
            switches = resource.getrusage(resource.RUSAGE_SELF).ru_nvcsw - before
        finally:
            stop.set()
            io_thread.join(5)
        assert len(results) == n
        assert switches / n < 0.2, "%d voluntary context switches for %d requests" % (switches, n)
