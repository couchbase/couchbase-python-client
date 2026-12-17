#  Copyright 2016-2026. Couchbase, Inc.
#  All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License")
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

# Hand-written and neither generated nor merged.  Classic's two asyncio executors: the streams',
# which awaits the core's callback and then reads on the loop, yielding it between rows, and range
# scan's, which reads each item in a worker thread.  Each is driven through `AsyncRowIterator`, over
# a stand-in for the binding's connection.
from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from typing import Any, cast

import pytest

from acouchbase.protocol.classic._range_scan import ClassicAsyncRangeScanExecutor
from acouchbase.protocol.classic._streaming import (_ROWS_PER_YIELD,
                                                    ClassicAsyncStreamingExecutor,
                                                    response_signal)
from acouchbase.result import AsyncScanResultIterable
from couchbase.common._observability import ObservableRequestHandler
from couchbase.common._streaming import AsyncRowIterator
from couchbase.exceptions import (AlreadyQueriedException,
                                  InternalSDKException,
                                  RequestCanceledException)
from couchbase.protocol.classic._pycbc_core import pycbc_connection, pycbc_exception
from couchbase.protocol.classic._streaming import QueryStreamSpec
from couchbase.serializer import DefaultJsonSerializer
from couchbase.transcoder import JSONTranscoder
from tests.test_features import TestProtocol

# What is checked here is classic's streaming executors.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


class _Stream:
    # The core's streamed result, fully queued, as it is by the time the core calls back.

    def __init__(self, items: list[Any]) -> None:
        self._items = list(items)
        self.cancel_calls = 0
        self.read_threads: list[int] = []

    def __iter__(self) -> _Stream:
        return self

    def __next__(self) -> Any:
        self.read_threads.append(threading.get_ident())
        if not self._items:
            raise StopIteration
        return self._items.pop(0)

    def cancel(self) -> None:
        self.cancel_calls += 1


class _Connection:
    # Holds the callback, so a test chooses when the core answers and from which thread.

    def __init__(self, stream: _Stream, *, respond: bool = False, raise_exc: BaseException | None = None) -> None:
        self._stream = stream
        self._respond = respond
        # What the binding raises before it returns a stream, as on a connection not yet open.
        self._raise_exc = raise_exc
        self.callback: Any = None

    def pycbc_query(self, **kwargs: Any) -> _Stream:
        if self._raise_exc is not None:
            raise self._raise_exc
        self.callback = kwargs['callback']
        if self._respond:
            self.callback(True)
        return self._stream

    def respond_from_a_core_thread(self) -> None:
        thread = threading.Thread(target=self.callback, args=(True,))
        thread.start()
        thread.join()


class _Handler:
    # Records how the executor ends the span.

    def __init__(self) -> None:
        self.http_spans = 0
        self.exits: list[tuple[type[BaseException] | None, BaseException | None]] = []
        self.core_spans: list[tuple[Any, bool]] = []
        self.is_legacy_tracer = False
        self.legacy_request_span = None
        self.wrapper_span_name = 'wrapper'

    def create_http_span(self, **options: Any) -> None:
        self.http_spans += 1

    def process_meter_end(self, exc_val: BaseException | None = None) -> None:
        pass

    def process_core_span(self, core_span: Any, exc_val: BaseException | None = None) -> None:
        self.core_spans.append((core_span, exc_val is not None))

    def __exit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: Any) -> None:
        self.exits.append((exc_type, exc_val))


def _async_executor(stream: _Stream,
                    *,
                    respond: bool = False,
                    binding_exc: BaseException | None = None,
                    obs_handler: _Handler | None = None) -> tuple[ClassicAsyncStreamingExecutor[Any, Any], _Connection]:
    connection = _Connection(stream, respond=respond, raise_exc=binding_exc)
    executor = ClassicAsyncStreamingExecutor(cast(pycbc_connection, connection),
                                             QueryStreamSpec({'statement': 'q'}, DefaultJsonSerializer()),
                                             asyncio.get_running_loop(),
                                             obs_handler=cast(ObservableRequestHandler | None, obs_handler))
    return executor, connection


async def _until_sent(connection: _Connection) -> None:
    while connection.callback is None:
        await asyncio.sleep(0)


class ClassicAsyncStreamingExecutorUnitTests:

    @pytest.mark.asyncio
    async def test_submit_waits_for_the_core_to_respond(self) -> None:
        executor, connection = _async_executor(_Stream([]))
        task = asyncio.ensure_future(executor.submit())
        await _until_sent(connection)
        await asyncio.sleep(0.01)
        assert task.done() is False
        connection.respond_from_a_core_thread()
        await asyncio.wait_for(task, 5)

    @pytest.mark.asyncio
    async def test_the_rows_are_read_on_the_loop(self) -> None:
        stream = _Stream([b'1', None, SimpleNamespace(raw_result={})])
        executor, connection = _async_executor(stream)
        rows = AsyncRowIterator(executor)
        task = asyncio.ensure_future(rows.execute())
        await _until_sent(connection)
        connection.respond_from_a_core_thread()
        assert await asyncio.wait_for(task, 5) == [1]
        assert set(stream.read_threads) == {threading.get_ident()}

    @pytest.mark.asyncio
    async def test_draining_streams_take_turns_on_the_loop(self) -> None:
        # Every row is queued before the core calls back, so no read waits, and only the yield in
        # each read keeps one drain from holding the loop until its last row.
        order: list[str] = []

        async def drain(name: str) -> None:
            stream = _Stream([b'1', b'2', b'3', None, SimpleNamespace(raw_result={})])
            executor, _ = _async_executor(stream, respond=True)
            async for _ in AsyncRowIterator(executor):
                order.append(name)

        await asyncio.gather(drain('a'), drain('b'))
        assert order == ['a', 'b', 'a', 'b', 'a', 'b']

    @pytest.mark.asyncio
    async def test_a_stream_stopped_without_its_end_marker_ends_as_an_error(self) -> None:
        # A cancelled core stream with no rows left stops with no `None` before it.  A StopIteration
        # cannot leave a coroutine, so the stop is taken as the end and the final read finds no item.
        stream = _Stream([])
        executor, connection = _async_executor(stream)
        task = asyncio.ensure_future(AsyncRowIterator(executor).__anext__())
        await _until_sent(connection)
        connection.respond_from_a_core_thread()
        with pytest.raises(InternalSDKException, match='without its final item'):
            await asyncio.wait_for(task, 5)
        assert stream.cancel_calls == 1

    @pytest.mark.asyncio
    async def test_cancelling_the_wait_cancels_the_stream(self) -> None:
        # Regression guard (PYCBC-1774): a query cancelled in flight cancels the core's streamed
        # result rather than leaving the server-side operation to run to its end.
        stream = _Stream([b'1', None, SimpleNamespace(raw_result={})])
        executor, connection = _async_executor(stream)
        task = asyncio.ensure_future(AsyncRowIterator(executor).__anext__())
        await _until_sent(connection)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stream.cancel_calls == 1
        assert stream.read_threads == []

    @pytest.mark.asyncio
    async def test_a_response_after_the_wait_was_cancelled_is_dropped(self) -> None:
        errors: list[dict[str, Any]] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _, context: errors.append(context))
        try:
            responded, on_response = response_signal(loop)
            responded.cancel()
            on_response(True)
            await asyncio.sleep(0.01)
        finally:
            loop.set_exception_handler(None)
        assert errors == []

    @pytest.mark.asyncio
    async def test_a_binding_that_raises_ends_the_span(self) -> None:
        # The iterator over the real executor, since the iterator suite's fake records the end itself
        # and so cannot see whether the executor ends the span.
        handler = _Handler()
        err = RuntimeError('Connection not initialized')
        stream = _Stream([])
        executor, _ = _async_executor(stream, binding_exc=err, obs_handler=handler)
        rows = AsyncRowIterator(executor)
        with pytest.raises(InternalSDKException) as exc_info:
            await rows.__anext__()
        with pytest.raises(StopAsyncIteration):
            await rows.__anext__()
        assert handler.http_spans == 1
        assert handler.exits == [(InternalSDKException, exc_info.value)]
        assert stream.cancel_calls == 0

    def test_a_response_after_the_loop_closed_is_dropped(self) -> None:
        loop = asyncio.new_event_loop()
        _, on_response = response_signal(loop)
        loop.close()
        on_response(True)


class _RowStream:
    # The binding's query row stream: each request is held until the test answers it, from a
    # thread of its own as the core's IO thread would.

    def __init__(self) -> None:
        # The rows read ahead, taken a batch a call.
        self.batches: list[list[Any]] = []
        self.waiting: Any = None
        self.requests = 0
        self.cancel_calls = 0
        # As the binding sets it: once the stream has handed out its last item or been cancelled.
        self.core_span: str | None = None
        # As the binding sets it once the stream has started; only a Conversational Query source has one.
        self.head: Any = None

    def take_rows(self, timeout: float) -> list[Any] | None:
        return self.batches.pop(0) if self.batches else None

    def request_row(self, callback: Any) -> None:
        self.requests += 1
        self.waiting = callback

    def answer_from_a_core_thread(self, item: Any) -> None:
        if not isinstance(item, bytes):
            self.core_span = 'core-span'
        callback, self.waiting = self.waiting, None
        thread = threading.Thread(target=callback, args=(item,))
        thread.start()
        thread.join()

    def cancel(self) -> None:
        self.cancel_calls += 1
        self.core_span = 'core-span'


class _ReadAheadStream(_RowStream):
    # Answers inside request_row, on the caller's thread, as a row already read ahead is.

    def request_row(self, callback: Any) -> None:
        self.requests += 1
        callback(b'{"a": 1}')


class _RowStreamConnection:

    def __init__(self, row_stream: _RowStream) -> None:
        self.row_stream = row_stream
        self.buffered_calls = 0

    def pycbc_query_stream(self, **kwargs: Any) -> _RowStream:
        return self.row_stream

    def pycbc_query(self, **kwargs: Any) -> Any:
        self.buffered_calls += 1
        raise AssertionError('an adhoc query streams row_stream')


def _row_stream_rows(handler: _Handler | None = None
                     ) -> tuple[AsyncRowIterator[Any, Any], _RowStream, _RowStreamConnection]:
    row_stream = _RowStream()
    connection = _RowStreamConnection(row_stream)
    executor = ClassicAsyncStreamingExecutor(cast(pycbc_connection, connection),
                                             QueryStreamSpec({'statement': 'q'},
                                                             DefaultJsonSerializer(),
                                                             stream_rows=True),
                                             asyncio.get_running_loop(),
                                             obs_handler=cast(ObservableRequestHandler | None, handler))
    return AsyncRowIterator(executor), row_stream, connection


async def _until_requested(row_stream: _RowStream) -> None:
    while row_stream.waiting is None:
        await asyncio.sleep(0)


class ClassicAsyncRowStreamUnitTests:

    @pytest.mark.asyncio
    async def test_each_row_is_awaited_without_blocking_the_loop(self) -> None:
        rows, row_stream, connection = _row_stream_rows()
        task = asyncio.ensure_future(rows.__anext__())
        await _until_requested(row_stream)
        # The loop keeps running while the row is outstanding.
        await asyncio.sleep(0.01)
        assert task.done() is False
        row_stream.answer_from_a_core_thread(b'{"a": 1}')
        assert await asyncio.wait_for(task, 5) == {'a': 1}
        assert row_stream.requests == 1
        assert connection.buffered_calls == 0

    @pytest.mark.asyncio
    async def test_a_read_ahead_row_yields_to_the_loop_without_a_wakeup(
            self, monkeypatch: pytest.MonkeyPatch) -> None:
        rows, row_stream, connection = _row_stream_rows()
        connection.row_stream = _ReadAheadStream()
        ticks = 0

        async def _ticker() -> None:
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0)

        def _no_wakeup(*args: Any) -> None:
            raise AssertionError('a row answered on the loop thread needs no wakeup')

        ticker = asyncio.ensure_future(_ticker())
        await asyncio.sleep(0)
        start = ticks
        monkeypatch.setattr(asyncio.get_running_loop(), 'call_soon_threadsafe', _no_wakeup)
        try:
            assert [await rows.__anext__() for _ in range(3)] == [{'a': 1}] * 3
        finally:
            ticker.cancel()
        assert ticks - start >= 3

    @pytest.mark.asyncio
    async def test_rows_read_ahead_are_taken_at_once_and_yield_every_few_rows(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        row_stream.batches = [[b'{"a": 1}'] * 2 * _ROWS_PER_YIELD, [SimpleNamespace(raw_result={'metadata': None})]]
        ticks = 0

        async def _ticker() -> None:
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0)

        ticker = asyncio.ensure_future(_ticker())
        await asyncio.sleep(0)
        start = ticks
        try:
            assert [row async for row in rows] == [{'a': 1}] * 2 * _ROWS_PER_YIELD
        finally:
            ticker.cancel()
        assert row_stream.requests == 0
        # The other task ran once for every _ROWS_PER_YIELD rows the reader returned.
        assert ticks - start == 2
        assert rows.done_streaming is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize('cancel', [False, True])
    async def test_a_stop_during_a_yield_drops_the_rows_taken(self, cancel: bool) -> None:
        rows, row_stream, _ = _row_stream_rows()
        row_stream.batches = [[b'1'] * 2 * _ROWS_PER_YIELD]
        task = rows.execute()
        await asyncio.sleep(0)
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            await rows.aclose()
            # The read in flight still returns its row, as it did when each row was requested.
            assert await asyncio.wait_for(task, 5) == [1] * _ROWS_PER_YIELD
            with pytest.raises(StopAsyncIteration):
                await rows.__anext__()
        assert not _executor_of(rows)._items
        assert row_stream.cancel_calls == 1

    @pytest.mark.asyncio
    async def test_a_read_waiting_when_the_stream_is_closed_leaves_nothing_taken(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        task = asyncio.ensure_future(rows.__anext__())
        await _until_requested(row_stream)
        await rows.aclose()
        # The binding answers a request it cancelled with None.
        row_stream.answer_from_a_core_thread(None)
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(task, 5)
        assert not _executor_of(rows)._items

    @pytest.mark.asyncio
    async def test_the_final_item_ends_the_iteration(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        task = asyncio.ensure_future(rows.__anext__())
        await _until_requested(row_stream)
        row_stream.answer_from_a_core_thread(SimpleNamespace(raw_result={'metadata': None}))
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(task, 5)
        assert rows.done_streaming is True
        assert row_stream.cancel_calls == 0

    @pytest.mark.asyncio
    async def test_a_core_error_is_raised_mapped_and_cancels(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        task = asyncio.ensure_future(rows.__anext__())
        await _until_requested(row_stream)
        row_stream.answer_from_a_core_thread(_CoreError(2, 'request_canceled'))
        with pytest.raises(RequestCanceledException):
            await asyncio.wait_for(task, 5)
        assert row_stream.cancel_calls == 1

    @pytest.mark.asyncio
    async def test_cancelling_the_waiting_task_cancels_the_stream(self) -> None:
        handler = _Handler()
        rows, row_stream, _ = _row_stream_rows(handler)
        task = asyncio.ensure_future(rows.__anext__())
        await _until_requested(row_stream)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert row_stream.cancel_calls == 1
        # The span ends with the error, from the core span the cancel produced.
        assert handler.core_spans == [('core-span', True)]
        # The core's late answer finds nothing waiting.
        row_stream.answer_from_a_core_thread(None)
        await asyncio.sleep(0)

    @pytest.mark.asyncio
    async def test_peek_returns_the_first_item_and_the_next_row_takes_it_once(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        executor = _executor_of(rows)
        await rows.start()
        task = asyncio.ensure_future(executor.peek())
        await _until_requested(row_stream)
        row_stream.answer_from_a_core_thread(b'{"a": 1}')
        assert await asyncio.wait_for(task, 5) == b'{"a": 1}'
        # A second peek asks the core for nothing.
        assert await executor.peek() == b'{"a": 1}'
        assert row_stream.requests == 1
        assert await asyncio.wait_for(rows.__anext__(), 5) == {'a': 1}
        assert row_stream.requests == 1
        task = asyncio.ensure_future(rows.__anext__())
        await _until_requested(row_stream)
        row_stream.answer_from_a_core_thread(SimpleNamespace(raw_result={'metadata': None}))
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(task, 5)
        assert row_stream.requests == 2

    @pytest.mark.asyncio
    async def test_a_peeked_error_is_still_raised_by_the_next_row(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        await rows.start()
        task = asyncio.ensure_future(_executor_of(rows).peek())
        await _until_requested(row_stream)
        row_stream.answer_from_a_core_thread(_CoreError(2, 'request_canceled'))
        assert isinstance(await asyncio.wait_for(task, 5), _CoreError)
        with pytest.raises(RequestCanceledException):
            await asyncio.wait_for(rows.__anext__(), 5)
        assert row_stream.requests == 1
        assert row_stream.cancel_calls == 1

    @pytest.mark.asyncio
    async def test_the_head_is_the_row_streams_once_it_was_sent(self) -> None:
        rows, row_stream, _ = _row_stream_rows()
        executor = _executor_of(rows)
        assert executor.head() is None
        await rows.start()
        row_stream.head = {'generated_statement': 'SELECT 1'}
        assert executor.head() == {'generated_statement': 'SELECT 1'}


def _executor_of(rows: AsyncRowIterator[Any, Any]) -> ClassicAsyncStreamingExecutor[Any, Any]:
    return cast(ClassicAsyncStreamingExecutor[Any, Any], rows._executor)


class _CoreError(pycbc_exception):

    def __init__(self, err: int, strerror: str) -> None:
        self._err = err
        self._strerror = strerror

    def err(self) -> int:
        return self._err

    def err_category(self) -> str:
        return 'couchbase.common'

    def strerror(self) -> str:
        return self._strerror

    def error_context(self) -> dict[str, Any] | None:
        return None

    def error_info(self) -> Any:
        return None


def _scan_completed() -> _CoreError:
    return _CoreError(134, 'range_scan_completed')


class _ScanIterator:
    # The core's scan iterator.  An item given as `_WAIT` blocks the read until the scan is
    # cancelled, as a read waiting on the server does.

    _WAIT = object()

    def __init__(self, items: list[Any]) -> None:
        self._items = list(items)
        self._cancelled = threading.Event()
        self.waiting = threading.Event()
        self.read_threads: list[int] = []

    def __iter__(self) -> _ScanIterator:
        return self

    def __next__(self) -> Any:
        self.read_threads.append(threading.get_ident())
        if self._items and self._items[0] is self._WAIT:
            self._items.pop(0)
            self.waiting.set()
            self._cancelled.wait(5)
        if self._cancelled.is_set() or not self._items:
            return _scan_completed()
        return self._items.pop(0)

    def cancel_scan(self) -> None:
        self._cancelled.set()

    def is_cancelled(self) -> bool:
        return self._cancelled.is_set()


class _ScanConnection:

    def __init__(self, scan: _ScanIterator) -> None:
        self._scan = scan
        self.submit_threads: list[int] = []
        self.needs_loop: asyncio.AbstractEventLoop | None = None

    def pycbc_kv_range_scan(self, **kwargs: Any) -> _ScanIterator:
        self.submit_threads.append(threading.get_ident())
        if self.needs_loop is not None:
            # A start that can only finish once the loop has run a callback, as one waiting on
            # an IO thread that needs the loop's operations to complete does.
            ran = threading.Event()
            self.needs_loop.call_soon_threadsafe(ran.set)
            if not ran.wait(5):
                raise AssertionError('the scan start blocked the loop it was waiting on')
        return self._scan


def _scan_item(key: str) -> SimpleNamespace:
    return SimpleNamespace(raw_result={'scan_item': {'key': key}})


def _scan_executor(scan: _ScanIterator) -> tuple[ClassicAsyncRangeScanExecutor, _ScanConnection]:
    connection = _ScanConnection(scan)
    scan_args = {'bucket': 'b', 'scope': 's', 'collection_name': 'c', 'transcoder': JSONTranscoder(),
                 'scan_type': {'scan_type': 'prefix_scan', 'prefix': 'p'}, 'orchestrator_options': {'ids_only': True}}
    executor = ClassicAsyncRangeScanExecutor(cast(pycbc_connection, connection), scan_args, asyncio.get_running_loop())
    return executor, connection


class ClassicAsyncRangeScanExecutorUnitTests:

    @pytest.mark.asyncio
    async def test_the_scan_is_started_and_read_in_one_worker(self) -> None:
        scan = _ScanIterator([_scan_item('k1'), _scan_item('k2')])
        executor, connection = _scan_executor(scan)
        rows = await AsyncRowIterator(executor).execute()
        assert [r.id for r in rows] == ['k1', 'k2']
        assert threading.get_ident() not in connection.submit_threads
        assert set(scan.read_threads) == set(connection.submit_threads)

    @pytest.mark.asyncio
    async def test_the_loop_runs_while_the_scan_starts(self) -> None:
        # Regression guard (PYCBC-1982): the core's scan start waits on the server, so on the loop
        # an operation already in flight could not complete until it returned.  Here the start
        # waits on a callback only the loop can run.
        executor, connection = _scan_executor(_ScanIterator([_scan_item('k1')]))
        connection.needs_loop = asyncio.get_running_loop()
        rows = await AsyncRowIterator(executor).execute()
        assert [r.id for r in rows] == ['k1']

    @pytest.mark.asyncio
    async def test_the_end_of_the_scan_releases_the_worker(self) -> None:
        executor, _ = _scan_executor(_ScanIterator([_scan_item('k1')]))
        await AsyncRowIterator(executor).execute()
        assert executor._worker._shutdown is True

    @pytest.mark.asyncio
    async def test_an_error_cancels_the_scan_and_releases_the_worker(self) -> None:
        scan = _ScanIterator([_CoreError(2, 'request_canceled')])
        executor, _ = _scan_executor(scan)
        with pytest.raises(RequestCanceledException):
            await AsyncRowIterator(executor).execute()
        assert scan.is_cancelled() is True
        assert executor._worker._shutdown is True

    @pytest.mark.asyncio
    async def test_cancelling_a_waiting_read_cancels_the_scan(self) -> None:
        scan = _ScanIterator([_scan_item('k1'), _ScanIterator._WAIT, _scan_item('k2')])
        executor, _ = _scan_executor(scan)
        rows = AsyncRowIterator(executor)
        assert (await rows.__anext__()).id == 'k1'
        task = asyncio.ensure_future(rows.__anext__())
        while not scan.waiting.is_set():
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # The cancel is what releases the worker still waiting on the core.
        assert scan.is_cancelled() is True
        assert executor._worker._shutdown is True
        with pytest.raises(StopAsyncIteration):
            await rows.__anext__()

    @pytest.mark.asyncio
    async def test_cancel_scan_ends_the_iteration_at_the_next_read(self) -> None:
        scan = _ScanIterator([_scan_item('k1'), _scan_item('k2'), _scan_item('k3')])
        executor, _ = _scan_executor(scan)
        result = AsyncScanResultIterable(AsyncRowIterator(executor), executor)
        seen: list[str | None] = []
        async for row in result.rows():
            if not seen:
                result.cancel_scan()
            seen.append(row.id)
        assert seen == ['k1']
        with pytest.raises(AlreadyQueriedException):
            result.rows()

    @pytest.mark.asyncio
    async def test_cancel_scan_before_iterating_does_nothing(self) -> None:
        scan = _ScanIterator([_scan_item('k1')])
        executor, connection = _scan_executor(scan)
        result = AsyncScanResultIterable(AsyncRowIterator(executor), executor)
        result.cancel_scan()
        assert connection.submit_threads == []
        assert [r.id async for r in result.rows()] == ['k1']
