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

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import pytest

from couchbase.common._observability import ObservableRequestHandler
from couchbase.common._observability.handler import OpAttributeOptions
from couchbase.common._observability.no_op import NoOpMeter, NoOpSpan
from couchbase.common._observability.observability_types import (ObservabilityInstruments,
                                                                 TracerProtocol,
                                                                 WrappedTracer)
from couchbase.common._operations import Op
from couchbase.common._streaming import RowIterator
from couchbase.common.analytics import AnalyticsMetaData
from couchbase.common.exceptions import _ExceptionInfo
from couchbase.common.n1ql import QueryMetaData
from couchbase.common.result import ScanResult
from couchbase.common.search import SearchMetaData, SearchRow
from couchbase.common.views import ViewMetaData, ViewRow
from couchbase.exceptions import (AlreadyQueriedException,
                                  InternalSDKException,
                                  RequestCanceledException)
from couchbase.protocol.classic import _streaming as classic_streaming
from couchbase.protocol.classic._pycbc_core import pycbc_connection, pycbc_exception
from couchbase.protocol.classic._range_scan import ClassicRangeScanExecutor
from couchbase.protocol.classic._streaming import (AnalyticsStreamSpec,
                                                   ClassicStream,
                                                   ClassicStreamingExecutor,
                                                   ClassicStreamSpec,
                                                   QueryStreamSpec,
                                                   SearchStreamSpec,
                                                   ViewStreamSpec)
from couchbase.result import ScanResultIterable
from couchbase.serializer import DefaultJsonSerializer, Serializer
from couchbase.transcoder import JSONTranscoder
from tests.observability_test_impls import RecordingTracer
from tests.test_features import TestProtocol

# What is checked here is classic's streaming executors and stream specs.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


class _CoreError(pycbc_exception):
    # A subclass of the real core type, so the isinstance checks are the ones the extension's own
    # error values meet.

    def err(self) -> int:
        return 2

    def err_category(self) -> str:
        return 'couchbase.common'

    def strerror(self) -> str:
        return 'request_canceled'

    def error_context(self) -> dict[str, Any] | None:
        return None

    def error_info(self) -> _ExceptionInfo | None:
        return None


class _Stream:
    # The core's streamed result: the rows, then `None`, then the final item.

    def __init__(self, items: list[Any]) -> None:
        self._items = list(items)
        self.cancel_calls = 0
        self.core_span = 'core-span'

    def __iter__(self) -> _Stream:
        return self

    def __next__(self) -> Any:
        if not self._items:
            raise StopIteration
        item = self._items.pop(0)
        if isinstance(item, type) and issubclass(item, StopIteration):
            raise StopIteration
        return item

    def cancel(self) -> None:
        self.cancel_calls += 1


class _Connection:

    def __init__(self, stream: _Stream, raise_exc: BaseException | None = None) -> None:
        self._stream = stream
        # What the binding raises before it returns a stream, as on a connection not yet open.
        self._raise_exc = raise_exc
        self.calls: list[dict[str, Any]] = []

    def pycbc_query(self, **kwargs: Any) -> _Stream:
        self.calls.append(kwargs)
        if self._raise_exc is not None:
            raise self._raise_exc
        return self._stream

    def pycbc_analytics_query(self, **kwargs: Any) -> _Stream:
        self.calls.append(kwargs)
        return self._stream

    def pycbc_search_query(self, **kwargs: Any) -> _Stream:
        self.calls.append(kwargs)
        return self._stream

    def pycbc_view_query(self, **kwargs: Any) -> _Stream:
        self.calls.append(kwargs)
        return self._stream


class _Handler:
    # Records what the executor asks of the observability handler.

    def __init__(self) -> None:
        self.http_spans: list[dict[str, Any]] = []
        self.meter_ends: list[BaseException | None] = []
        self.core_spans: list[tuple[Any, bool]] = []
        self.exits: list[tuple[type[BaseException] | None, BaseException | None]] = []
        self.is_legacy_tracer = False
        self.legacy_request_span = None
        self.wrapper_span_name = 'wrapper'

    def create_http_span(self, **options: Any) -> None:
        self.http_spans.append(options)

    def process_meter_end(self, exc_val: BaseException | None = None) -> None:
        self.meter_ends.append(exc_val)

    def process_core_span(self, core_span: Any, exc_val: BaseException | None = None) -> None:
        self.core_spans.append((core_span, exc_val is not None))

    def __exit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: Any) -> None:
        self.exits.append((exc_type, exc_val))


class _Spec(ClassicStreamSpec[str, dict[str, Any]]):

    def __init__(self, params: dict[str, Any]) -> None:
        self._params = params

    def binding_call(self, connection: pycbc_connection) -> Callable[..., Any]:
        return connection.pycbc_query

    def binding_kwargs(self) -> dict[str, Any]:
        return dict(self._params)

    def span_attributes(self, kwargs: dict[str, Any]) -> OpAttributeOptions:
        return {'statement': kwargs.get('statement')}

    def decode_row(self, row: Any) -> str:
        return f'decoded:{row}'

    def decode_final_metadata(self, raw_result: dict[str, Any]) -> dict[str, Any] | None:
        return raw_result


def _final(raw_result: dict[str, Any] | None = None) -> SimpleNamespace:
    return SimpleNamespace(raw_result=raw_result or {'metadata': None})


def _executor(items: list[Any],
              params: dict[str, Any] | None = None,
              *,
              binding_exc: BaseException | None = None,
              **kwargs: Any) -> tuple[ClassicStreamingExecutor[str, dict[str, Any]], _Stream, _Connection]:
    stream = _Stream(items)
    connection = _Connection(stream, binding_exc)
    executor = ClassicStreamingExecutor(cast(pycbc_connection, connection), _Spec(params or {'statement': 'q'}),
                                        **kwargs)
    return executor, stream, connection


class ClassicStreamingExecutorUnitTests:
    # No cb_env and no TEST_MANIFEST: the classic executors are one pair of classes every API
    # builds its streaming results on, so a generated copy would drive the same code.  A stand-in
    # for the connection and its stream is what the core would hand back, and is the only way to
    # place an error value or a cancelled stream at a chosen row.

    def test_submit_takes_the_spans_out_of_the_arguments(self) -> None:
        handler = _Handler()
        parent = NoOpSpan('parent')
        executor, _, connection = _executor([], {'statement': 'q', 'span': None, 'parent_span': parent},
                                            obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        assert connection.calls == [{'statement': 'q', 'wrapper_span_name': 'wrapper'}]
        assert handler.http_spans == [{'statement': 'q', 'parent_span': parent, 'use_now_as_start_time': True,
                                       'request_tracer_only': False}]

    def test_submit_without_a_handler_sends_the_arguments_alone(self) -> None:
        executor, _, connection = _executor([], {'statement': 'q', 'span': 's'})
        executor.submit()
        assert connection.calls == [{'statement': 'q'}]

    @pytest.mark.parametrize('params, default, expected', [
        ({'statement': 'q', 'timeout': 5}, 9, 5),
        ({'statement': 'q'}, 9, 9),
        ({'statement': 'q'}, None, None),
    ], ids=['the request timeout', 'the cluster timeout', 'none'])
    def test_submit_sends_the_streaming_timeout(self, params: dict[str, Any], default: Any, expected: Any) -> None:
        executor, _, connection = _executor([], params, streaming_timeout=default)
        executor.submit()
        assert connection.calls[0].get('streaming_timeout') == expected

    def test_submit_sends_the_twisted_callback(self) -> None:
        def callback(_: Any) -> None:
            pass
        executor, _, connection = _executor([], callback=callback)
        executor.submit()
        assert connection.calls[0]['callback'] is callback

    def test_submit_leaves_the_caller_arguments_alone(self) -> None:
        params = {'statement': 'q', 'parent_span': NoOpSpan('parent'), 'timeout': 5}
        expected = dict(params)
        executor, _, _ = _executor([], params, obs_handler=cast(ObservableRequestHandler, _Handler()))
        executor.submit()
        assert params == expected

    def test_rows_are_decoded_and_the_final_item_read_after_the_last(self) -> None:
        executor, _, _ = _executor(['a', 'b', None, _final({'n': 1})])
        executor.submit()
        assert executor.next_row() == 'decoded:a'
        assert executor.next_row() == 'decoded:b'
        assert executor.final_metadata() is None
        with pytest.raises(StopIteration):
            executor.next_row()
        assert executor.final_metadata() == {'n': 1}

    def test_the_first_row_ends_the_span(self) -> None:
        handler = _Handler()
        executor, _, _ = _executor(['a', 'b', None, _final()], obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        executor.next_row()
        executor.next_row()
        assert handler.meter_ends == [None]
        assert handler.core_spans == [('core-span', False)]

    def test_a_core_error_in_the_rows_is_raised_mapped(self) -> None:
        executor, _, _ = _executor([_CoreError()])
        executor.submit()
        with pytest.raises(RequestCanceledException):
            executor.next_row()

    def test_a_core_error_as_the_final_item_is_raised_mapped(self) -> None:
        executor, _, _ = _executor([None, _CoreError()])
        executor.submit()
        with pytest.raises(RequestCanceledException):
            executor.next_row()

    def test_a_final_item_that_cannot_be_read_is_internal(self) -> None:
        executor, _, _ = _executor([None, object()])
        executor.submit()
        with pytest.raises(InternalSDKException):
            executor.next_row()

    def test_fetch_raises_the_stop_it_is_given(self) -> None:
        stream = ClassicStream(cast(pycbc_connection, _Connection(_Stream([None, _final()]))), _Spec({}))
        stream.submit()
        with pytest.raises(StopAsyncIteration):
            stream.fetch(StopAsyncIteration)

    def test_a_stream_ended_without_its_final_item_says_so(self) -> None:
        executor, _, _ = _executor([None])
        executor.submit()
        with pytest.raises(InternalSDKException, match='without its final item'):
            executor.next_row()

    def test_a_stopped_stream_is_the_end(self) -> None:
        executor, _, _ = _executor([StopIteration, _final({'n': 1})])
        executor.submit()
        with pytest.raises(StopIteration):
            executor.next_row()
        assert executor.final_metadata() == {'n': 1}

    def test_fetching_before_submitting_is_internal(self) -> None:
        executor, _, _ = _executor(['a'])
        with pytest.raises(InternalSDKException):
            executor.next_row()

    def test_finalize_on_an_error_cancels_the_stream(self) -> None:
        handler = _Handler()
        executor, stream, _ = _executor(['a'], obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        err = RequestCanceledException()
        executor.finalize(err)
        assert stream.cancel_calls == 1
        assert handler.meter_ends == [err]
        assert handler.core_spans == [('core-span', True)]

    def test_finalize_on_the_end_keeps_the_stream(self) -> None:
        # A drained stream still holds its final item, which a cancel would discard.
        executor, stream, _ = _executor([None, _final()])
        executor.submit()
        executor.finalize()
        assert stream.cancel_calls == 0

    def test_close_cancels_and_ends_the_span_as_a_success(self) -> None:
        handler = _Handler()
        executor, stream, _ = _executor(['a', 'b'], obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        executor.close()
        assert stream.cancel_calls == 1
        assert handler.core_spans == [('core-span', False)]

    def test_close_before_submitting_does_nothing(self) -> None:
        executor, stream, _ = _executor(['a'])
        executor.close()
        assert stream.cancel_calls == 0

    def test_the_span_ends_once(self) -> None:
        handler = _Handler()
        executor, _, _ = _executor(['a', None, _final()], obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        executor.next_row()
        executor.finalize(RequestCanceledException())
        assert len(handler.core_spans) == 1

    def test_a_binding_that_raises_ends_the_span_as_an_error(self) -> None:
        # The span was created before the call, and no stream came back to carry a core span, so the
        # handler ends it as a request that failed before reaching the core.
        handler = _Handler()
        err = RuntimeError('Connection not initialized')
        executor, stream, _ = _executor(['a'], binding_exc=err, obs_handler=cast(ObservableRequestHandler, handler))
        with pytest.raises(RuntimeError):
            executor.submit()
        assert len(handler.http_spans) == 1
        executor.finalize(err)
        assert handler.exits == [(RuntimeError, err)]
        assert handler.meter_ends == []
        assert handler.core_spans == []
        assert stream.cancel_calls == 0

    def test_a_binding_that_raises_ends_the_span_once(self) -> None:
        handler = _Handler()
        err = RuntimeError('Connection not initialized')
        executor, _, _ = _executor(['a'], binding_exc=err, obs_handler=cast(ObservableRequestHandler, handler))
        with pytest.raises(RuntimeError):
            executor.submit()
        executor.finalize(err)
        executor.close()
        assert handler.exits == [(RuntimeError, err)]

    def test_close_before_submitting_ends_no_span(self) -> None:
        handler = _Handler()
        executor, _, _ = _executor(['a'], obs_handler=cast(ObservableRequestHandler, handler))
        executor.close()
        assert handler.exits == []
        assert handler.meter_ends == []
        assert handler.core_spans == []

    def test_a_binding_that_raises_under_the_iterator_ends_the_span(self) -> None:
        # The iterator and the executor together, since each side's fake would stand in for the other.
        handler = _Handler()
        err = RuntimeError('Connection not initialized')
        executor, _, _ = _executor(['a'], binding_exc=err, obs_handler=cast(ObservableRequestHandler, handler))
        rows = RowIterator(executor)
        with pytest.raises(InternalSDKException) as exc_info:
            iter(rows)
        assert handler.exits == [(InternalSDKException, exc_info.value)]
        with pytest.raises(StopIteration):
            next(rows)


class _RowStream:
    # The binding's query row stream: each take hands out up to `batch` items, or when held,
    # waits for the test to release one and times out as the core's wait does.

    def __init__(self, items: list[Any], *, hold: bool = False, batch: int = 1) -> None:
        self._items = list(items)
        self._hold = hold
        self._batch = batch
        self._released = threading.Event()
        self._held: Any = None
        self.takes = 0
        self.cancel_calls = 0
        # As the binding sets it: once the stream has handed out its last item or been cancelled.
        self.core_span: str | None = None
        # As the binding sets it once the stream has started; only a Conversational Query source has one.
        self.head: Any = None

    def take_rows(self, timeout: float) -> list[Any] | None:
        self.takes += 1
        if self._hold:
            if not self._released.wait(timeout):
                return None
            return self._ended_by([self._held])
        batch, self._items = self._items[:self._batch], self._items[self._batch:]
        return self._ended_by(batch or [None])

    def _ended_by(self, batch: list[Any]) -> list[Any]:
        if not all(isinstance(item, bytes) for item in batch):
            self.core_span = 'core-span'
        return batch

    def release(self, item: Any) -> None:
        self._held = item
        self._released.set()

    def cancel(self) -> None:
        self.cancel_calls += 1
        self.core_span = 'core-span'


class _RowStreamConnection(_Connection):

    def __init__(self, row_stream: _RowStream) -> None:
        super().__init__(_Stream([]))
        self.row_stream = row_stream
        self.row_stream_calls: list[dict[str, Any]] = []

    def pycbc_query_stream(self, **kwargs: Any) -> _RowStream:
        self.row_stream_calls.append(kwargs)
        return self.row_stream


class _RowStreamSpec(_Spec):

    def row_stream_binding_call(self, connection: pycbc_connection) -> Callable[..., Any] | None:
        return connection.pycbc_query_stream


_RowStreamExecutor = tuple[ClassicStreamingExecutor[str, dict[str, Any]], _RowStream, _RowStreamConnection]


def _row_stream_executor(items: list[Any],
                         *,
                         hold: bool = False,
                         batch: int = 1,
                         **kwargs: Any) -> _RowStreamExecutor:
    row_stream = _RowStream(items, hold=hold, batch=batch)
    connection = _RowStreamConnection(row_stream)
    executor = ClassicStreamingExecutor(cast(pycbc_connection, connection),
                                        _RowStreamSpec({'statement': 'q'}), **kwargs)
    return executor, row_stream, connection


class ClassicRowStreamUnitTests:
    # A row stream hands out one item per request through a callback, and the executor owns the
    # wait.  The stand-in answers from another thread, as the core's IO thread would.

    def test_submit_calls_the_row_stream_binding_without_the_buffered_arguments(self) -> None:
        executor, _, connection = _row_stream_executor([], streaming_timeout=5)
        executor.submit()
        assert connection.row_stream_calls == [{'statement': 'q'}]
        assert connection.calls == []

    def test_rows_are_taken_in_batches_and_the_final_item_read(self) -> None:
        executor, row_stream, _ = _row_stream_executor([b'a', b'b', _final({'count': 2})], batch=2)
        executor.submit()
        assert row_stream.takes == 0
        assert executor.next_row() == "decoded:b'a'"
        assert executor.next_row() == "decoded:b'b'"
        assert row_stream.takes == 1
        with pytest.raises(StopIteration):
            executor.next_row()
        assert row_stream.takes == 2
        assert executor.final_metadata() == {'count': 2}

    def test_the_first_row_does_not_end_the_span(self) -> None:
        handler = _Handler()
        executor, _, _ = _row_stream_executor([b'a', _final()], obs_handler=cast(ObservableRequestHandler, handler))
        rows = RowIterator(executor)
        next(iter(rows))
        assert handler.core_spans == []
        with pytest.raises(StopIteration):
            next(rows)
        assert handler.meter_ends == [None]
        assert handler.core_spans == [('core-span', False)]

    def test_a_core_error_is_raised_mapped_and_cancels(self) -> None:
        handler = _Handler()
        executor, row_stream, _ = _row_stream_executor(
            [b'a', _CoreError()], obs_handler=cast(ObservableRequestHandler, handler))
        rows = RowIterator(executor)
        next(iter(rows))
        with pytest.raises(RequestCanceledException):
            next(rows)
        assert row_stream.cancel_calls == 1
        assert handler.core_spans == [('core-span', True)]

    def test_a_cancelled_stream_ends_without_metadata(self) -> None:
        executor, _, _ = _row_stream_executor([None])
        executor.submit()
        with pytest.raises(StopIteration):
            executor.next_row()
        assert executor.final_metadata() is None

    def test_a_wait_returns_each_slice_until_a_row_arrives(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Each slice returns to Python, which is where a Ctrl-C is raised.
        monkeypatch.setattr(classic_streaming, '_ROW_WAIT_SLICE', 0.01)
        executor, row_stream, _ = _row_stream_executor([], hold=True)
        executor.submit()
        rows: list[str] = []
        reader = threading.Thread(target=lambda: rows.append(executor.next_row()))
        reader.start()
        while row_stream.takes < 3:
            reader.join(0.01)
        assert rows == []
        row_stream.release(b'a')
        reader.join(5)
        assert rows == ["decoded:b'a'"]

    def test_close_cancels_and_ends_the_span_as_a_success(self) -> None:
        handler = _Handler()
        executor, row_stream, _ = _row_stream_executor(
            [b'a', b'b'], obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        executor.next_row()
        executor.close()
        assert row_stream.cancel_calls == 1
        assert handler.core_spans == [('core-span', False)]

    def test_giving_up_while_waiting_ends_the_span_with_the_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Ctrl-C during a wait.  The core span exists only once the cancel has ended the stream.
        handler = _Handler()
        executor, row_stream, _ = _row_stream_executor([], obs_handler=cast(ObservableRequestHandler, handler))
        interrupt = KeyboardInterrupt()
        monkeypatch.setattr(row_stream, 'take_rows', Mock(side_effect=interrupt))
        with pytest.raises(KeyboardInterrupt):
            next(iter(RowIterator(executor)))
        assert row_stream.cancel_calls == 1
        assert handler.meter_ends == [interrupt]
        assert handler.core_spans == [('core-span', True)]

    def test_a_failing_cancel_neither_hides_the_error_nor_leaves_the_span_open(
            self, monkeypatch: pytest.MonkeyPatch) -> None:
        handler = _Handler()
        executor, row_stream, _ = _row_stream_executor([], obs_handler=cast(ObservableRequestHandler, handler))
        interrupt = KeyboardInterrupt()
        monkeypatch.setattr(row_stream, 'take_rows', Mock(side_effect=interrupt))
        monkeypatch.setattr(row_stream, 'cancel', Mock(side_effect=RuntimeError('cancel failed')))
        with pytest.raises(KeyboardInterrupt):
            next(iter(RowIterator(executor)))
        # No core span came, so the span is ended without one.
        assert handler.exits == [(KeyboardInterrupt, interrupt)]
        assert handler.core_spans == []

    def test_a_close_whose_cancel_fails_still_ends_the_span(self, monkeypatch: pytest.MonkeyPatch) -> None:
        handler = _Handler()
        executor, row_stream, _ = _row_stream_executor([b'a'], obs_handler=cast(ObservableRequestHandler, handler))
        executor.submit()
        monkeypatch.setattr(row_stream, 'cancel', Mock(side_effect=RuntimeError('cancel failed')))
        with pytest.raises(RuntimeError):
            executor.close()
        assert handler.exits == [(None, None)]

    def test_a_dispatch_the_core_has_not_ended_ends_with_the_request(self) -> None:
        # A request given up before its response: the core span's dispatch child has no end yet (0).
        tracer = RecordingTracer()
        wrapped = WrappedTracer(cast(TracerProtocol, tracer), False)
        handler = ObservableRequestHandler(Op.Query, ObservabilityInstruments(wrapped, NoOpMeter()))
        handler.create_http_span(statement='q', use_now_as_start_time=True)
        dispatched = time.time_ns()
        handler.process_core_span({'attributes': {},
                                   'children': [{'name': 'dispatch_to_server', 'start': dispatched, 'end': 0,
                                                 'attributes': {}}]},
                                  exc_val=KeyboardInterrupt())
        [dispatch] = tracer.spans[0].children
        assert dispatch.end_time is not None and dispatch.end_time >= dispatched

    def test_twisted_keeps_the_buffered_path(self) -> None:
        # Twisted hands out rows only once the whole response is queued.
        executor, _, connection = _row_stream_executor([], callback=lambda _: None)
        executor.submit()
        assert connection.row_stream_calls == []
        assert len(connection.calls) == 1

    def test_peek_returns_the_first_item_and_the_next_row_takes_it_once(self) -> None:
        executor, row_stream, _ = _row_stream_executor([b'a', b'b', _final({'count': 2})])
        executor.submit()
        assert executor.peek() == b'a'
        # A second peek waits for nothing more.
        assert executor.peek() == b'a'
        assert row_stream.takes == 1
        assert executor.next_row() == "decoded:b'a'"
        assert executor.next_row() == "decoded:b'b'"
        with pytest.raises(StopIteration):
            executor.next_row()
        assert executor.final_metadata() == {'count': 2}

    def test_a_peeked_error_is_still_raised_by_the_next_row(self) -> None:
        executor, _, _ = _row_stream_executor([_CoreError()])
        executor.submit()
        assert isinstance(executor.peek(), _CoreError)
        with pytest.raises(RequestCanceledException):
            executor.next_row()

    def test_the_head_is_the_row_streams_once_it_was_sent(self) -> None:
        executor, row_stream, _ = _row_stream_executor([b'a', _final()])
        assert executor.head() is None
        executor.submit()
        row_stream.head = {'generated_statement': 'SELECT 1'}
        assert executor.head() == {'generated_statement': 'SELECT 1'}

    def test_a_buffered_stream_has_no_head(self) -> None:
        executor, _, _ = _executor([b'a', None, _final()])
        executor.submit()
        assert executor.head() is None


class _TaggingSerializer(Serializer):

    def serialize(self, value: Any) -> bytes:
        raise NotImplementedError()

    def deserialize(self, value: bytes) -> Any:
        return ('tagged', value)


class QueryStreamSpecUnitTests:

    def test_calls_the_query_binding(self) -> None:
        connection = _Connection(_Stream([]))
        spec = QueryStreamSpec({}, DefaultJsonSerializer())
        assert spec.binding_call(cast(pycbc_connection, connection)) == connection.pycbc_query

    def test_a_query_is_buffered_by_default(self) -> None:
        connection = _RowStreamConnection(_RowStream([]))
        for params in ({}, {'adhoc': True}):
            spec = QueryStreamSpec(params, DefaultJsonSerializer())
            assert spec.row_stream_binding_call(cast(pycbc_connection, connection)) is None

    def test_an_adhoc_query_streams_rows_when_asked(self) -> None:
        connection = _RowStreamConnection(_RowStream([]))
        for params in ({}, {'adhoc': True}):
            spec = QueryStreamSpec(params, DefaultJsonSerializer(), stream_rows=True)
            assert spec.row_stream_binding_call(cast(pycbc_connection, connection)) == connection.pycbc_query_stream

    def test_a_prepared_query_is_buffered(self) -> None:
        connection = _RowStreamConnection(_RowStream([]))
        spec = QueryStreamSpec({'adhoc': False}, DefaultJsonSerializer(), stream_rows=True)
        assert spec.row_stream_binding_call(cast(pycbc_connection, connection)) is None

    def test_analytics_is_buffered(self) -> None:
        connection = _RowStreamConnection(_RowStream([]))
        spec = AnalyticsStreamSpec({}, DefaultJsonSerializer())
        assert spec.row_stream_binding_call(cast(pycbc_connection, connection)) is None

    def test_kwargs_are_a_copy(self) -> None:
        params = {'statement': 'q'}
        kwargs = QueryStreamSpec(params, DefaultJsonSerializer()).binding_kwargs()
        kwargs['added'] = True
        assert params == {'statement': 'q'}

    def test_span_attributes_carry_the_statement_and_the_query_context(self) -> None:
        kwargs = {'statement': 'q', 'query_context': 'default:`b`.`s`'}
        attrs = QueryStreamSpec(kwargs, DefaultJsonSerializer()).span_attributes(kwargs)
        assert attrs['statement'] == 'q'
        assert attrs['query_params'] is kwargs
        assert attrs.get('bucket_name') == 'b'
        assert attrs.get('scope_name') == 's'

    def test_span_attributes_without_a_query_context(self) -> None:
        kwargs = {'statement': 'q'}
        attrs = QueryStreamSpec(kwargs, DefaultJsonSerializer()).span_attributes(kwargs)
        assert 'bucket_name' not in attrs
        assert 'scope_name' not in attrs

    def test_rows_decode_with_the_serializer_the_query_set(self) -> None:
        spec = QueryStreamSpec({'serializer': _TaggingSerializer()}, DefaultJsonSerializer())
        assert spec.decode_row(b'1') == ('tagged', b'1')

    def test_rows_fall_back_to_the_cluster_serializer(self) -> None:
        spec = QueryStreamSpec({}, _TaggingSerializer())
        assert spec.decode_row(b'1') == ('tagged', b'1')

    def test_final_metadata_is_query_metadata(self) -> None:
        spec = QueryStreamSpec({}, DefaultJsonSerializer())
        metadata = spec.decode_final_metadata({'metadata': {'request_id': 'r', 'client_context_id': 'c'}})
        assert isinstance(metadata, QueryMetaData)
        assert metadata.request_id() == 'r'

    def test_no_metadata_is_none(self) -> None:
        assert QueryStreamSpec({}, DefaultJsonSerializer()).decode_final_metadata({}) is None


class QueryContextComponentsUnitTests:

    @pytest.mark.parametrize('query_context, expected', [
        ('`b`.`s`', ('b', 's')),
        ('b.s', ('b', 's')),
        ('default:`b`.`s`', ('b', 's')),
        ('default:b.s', ('b', 's')),
        ('`my.bucket`.`_default`', ('my.bucket', '_default')),
        ('default:`my.bucket`.`_default`', ('my.bucket', '_default')),
        ('`b`.s', ('b', 's')),
    ])
    def test_parses_bucket_and_scope(self, query_context: str, expected: tuple[str, str]) -> None:
        assert ObservableRequestHandler.get_query_context_components(query_context) == expected

    @pytest.mark.parametrize('query_context', [
        '',
        'b',
        '`b`',
        'b.s.c',
        'my.bucket._default',
        '`b`.`s`.`c`',
        '`b.`s`',
        '``.`s`',
        'b.',
        '.s',
        'other:`b`.`s`',
    ])
    def test_malformed_input_is_none(self, query_context: str) -> None:
        assert ObservableRequestHandler.get_query_context_components(query_context) is None

    def test_dotted_bucket_reaches_the_span_attributes(self) -> None:
        kwargs = {'statement': 'q', 'query_context': '`my.bucket`.`_default`'}
        attrs = QueryStreamSpec(kwargs, DefaultJsonSerializer()).span_attributes(kwargs)
        assert attrs.get('bucket_name') == 'my.bucket'
        assert attrs.get('scope_name') == '_default'


class AnalyticsStreamSpecUnitTests:

    def test_calls_the_analytics_binding(self) -> None:
        connection = _Connection(_Stream([]))
        spec = AnalyticsStreamSpec({}, DefaultJsonSerializer())
        assert spec.binding_call(cast(pycbc_connection, connection)) == connection.pycbc_analytics_query

    def test_kwargs_are_a_copy(self) -> None:
        params = {'statement': 'q'}
        kwargs = AnalyticsStreamSpec(params, DefaultJsonSerializer()).binding_kwargs()
        kwargs['added'] = True
        assert params == {'statement': 'q'}

    def test_span_attributes_carry_the_statement_and_the_scope_qualifier(self) -> None:
        kwargs = {'statement': 'q', 'scope_qualifier': 'default:`b`.`s`'}
        attrs = AnalyticsStreamSpec(kwargs, DefaultJsonSerializer()).span_attributes(kwargs)
        assert attrs['statement'] == 'q'
        assert attrs['query_params'] is kwargs
        assert attrs.get('bucket_name') == 'b'
        assert attrs.get('scope_name') == 's'

    def test_a_query_context_is_not_a_scope_qualifier(self) -> None:
        kwargs = {'statement': 'q', 'query_context': 'default:`b`.`s`'}
        attrs = AnalyticsStreamSpec(kwargs, DefaultJsonSerializer()).span_attributes(kwargs)
        assert 'bucket_name' not in attrs
        assert 'scope_name' not in attrs

    def test_rows_decode_with_the_serializer_the_query_set(self) -> None:
        spec = AnalyticsStreamSpec({'serializer': _TaggingSerializer()}, DefaultJsonSerializer())
        assert spec.decode_row(b'1') == ('tagged', b'1')

    def test_rows_fall_back_to_the_cluster_serializer(self) -> None:
        spec = AnalyticsStreamSpec({}, _TaggingSerializer())
        assert spec.decode_row(b'1') == ('tagged', b'1')

    def test_final_metadata_is_analytics_metadata(self) -> None:
        spec = AnalyticsStreamSpec({}, DefaultJsonSerializer())
        metadata = spec.decode_final_metadata({'metadata': {'request_id': 'r', 'client_context_id': 'c'}})
        assert isinstance(metadata, AnalyticsMetaData)
        assert metadata.request_id() == 'r'

    def test_no_metadata_is_none(self) -> None:
        assert AnalyticsStreamSpec({}, DefaultJsonSerializer()).decode_final_metadata({}) is None


_SEARCH_ROW = {'index': 'ix', 'id': 'd', 'score': 1.0, 'locations': [], 'fragments': {}, 'fields': '{"a": 1}',
               'explanation': ''}


class SearchStreamSpecUnitTests:

    def test_calls_the_search_binding(self) -> None:
        connection = _Connection(_Stream([]))
        spec = SearchStreamSpec({}, DefaultJsonSerializer())
        assert spec.binding_call(cast(pycbc_connection, connection)) == connection.pycbc_search_query

    def test_kwargs_are_a_copy(self) -> None:
        encoded = {'index_name': 'ix'}
        kwargs = SearchStreamSpec(encoded, DefaultJsonSerializer(), bucket_name='b', scope_name='s').binding_kwargs()
        kwargs['added'] = True
        assert encoded == {'index_name': 'ix'}

    def test_a_scope_search_sends_its_bucket_and_scope(self) -> None:
        kwargs = SearchStreamSpec({'index_name': 'ix'}, DefaultJsonSerializer(),
                                  bucket_name='b', scope_name='s').binding_kwargs()
        assert kwargs == {'index_name': 'ix', 'bucket_name': 'b', 'scope_name': 's'}

    @pytest.mark.parametrize('names', [{}, {'bucket_name': 'b'}, {'scope_name': 's'}])
    def test_a_bucket_or_scope_alone_is_not_sent(self, names: dict[str, str]) -> None:
        kwargs = SearchStreamSpec({'index_name': 'ix'}, DefaultJsonSerializer(), **names).binding_kwargs()
        assert kwargs == {'index_name': 'ix'}

    def test_span_attributes_carry_the_bucket_and_scope(self) -> None:
        spec = SearchStreamSpec({'index_name': 'ix'}, DefaultJsonSerializer(), bucket_name='b', scope_name='s')
        assert spec.span_attributes(spec.binding_kwargs()) == {'bucket_name': 'b', 'scope_name': 's'}

    def test_a_cluster_search_has_no_span_attributes(self) -> None:
        spec = SearchStreamSpec({'index_name': 'ix'}, DefaultJsonSerializer())
        assert spec.span_attributes(spec.binding_kwargs()) == {}

    def test_rows_decode_with_the_serializer_the_query_set(self) -> None:
        spec = SearchStreamSpec({'serializer': _TaggingSerializer()}, DefaultJsonSerializer())
        row = spec.decode_row(dict(_SEARCH_ROW))
        assert isinstance(row, SearchRow)
        assert row.id == 'd'
        assert row.fields == ('tagged', b'{"a": 1}')

    def test_rows_fall_back_to_the_cluster_serializer(self) -> None:
        spec = SearchStreamSpec({}, _TaggingSerializer())
        assert spec.decode_row(dict(_SEARCH_ROW)).fields == ('tagged', b'{"a": 1}')

    def test_final_metadata_carries_the_metadata_and_the_facets(self) -> None:
        facet = {'name': 'f', 'field': 'type', 'total': 3, 'missing': 0, 'other': 0,
                 'terms': [{'term': 't', 'count': 3}], 'numeric_ranges': [], 'date_ranges': []}
        final = SearchStreamSpec({}, DefaultJsonSerializer()).decode_final_metadata(
            {'metadata': {'client_context_id': 'c', 'errors': {}}, 'facets': [facet]})
        assert isinstance(final.metadata, SearchMetaData)
        assert final.metadata.client_context_id() == 'c'
        assert final.facets is not None
        assert list(final.facets) == ['f']
        assert final.facets['f'].total == 3

    def test_no_metadata_and_no_facets_are_none(self) -> None:
        final = SearchStreamSpec({}, DefaultJsonSerializer()).decode_final_metadata({})
        assert final.metadata is None
        assert final.facets is None


class ViewStreamSpecUnitTests:

    def test_calls_the_view_binding(self) -> None:
        connection = _Connection(_Stream([]))
        spec = ViewStreamSpec({}, DefaultJsonSerializer())
        assert spec.binding_call(cast(pycbc_connection, connection)) == connection.pycbc_view_query

    def test_kwargs_are_a_copy(self) -> None:
        encoded = {'bucket_name': 'b', 'document_name': 'dd'}
        kwargs = ViewStreamSpec(encoded, DefaultJsonSerializer()).binding_kwargs()
        kwargs['added'] = True
        assert encoded == {'bucket_name': 'b', 'document_name': 'dd'}

    def test_span_attributes_carry_the_bucket(self) -> None:
        spec = ViewStreamSpec({'bucket_name': 'b', 'document_name': 'dd'}, DefaultJsonSerializer())
        assert spec.span_attributes(spec.binding_kwargs()) == {'bucket_name': 'b'}

    def test_rows_decode_with_the_serializer_the_query_set(self) -> None:
        spec = ViewStreamSpec({'serializer': _TaggingSerializer()}, DefaultJsonSerializer())
        row = spec.decode_row({'id': 'd', 'key': '"k"', 'value': '1'})
        assert row == ViewRow(key=('tagged', b'"k"'), id='d', value=('tagged', b'1'))

    def test_rows_fall_back_to_the_cluster_serializer(self) -> None:
        spec = ViewStreamSpec({}, _TaggingSerializer())
        assert spec.decode_row({'id': 'd', 'value': '1'}).value == ('tagged', b'1')

    def test_final_metadata_reads_the_core_metadata(self) -> None:
        metadata = ViewStreamSpec({}, DefaultJsonSerializer()).decode_final_metadata(
            {'metadata': {'total_rows': 12, 'debug_info': None}})
        assert isinstance(metadata, ViewMetaData)
        assert metadata.total_rows() == 12

    def test_no_metadata_is_none(self) -> None:
        assert ViewStreamSpec({}, DefaultJsonSerializer()).decode_final_metadata({}) is None


class _ScanCompleted(_CoreError):
    # The value the core ends every scan with, a cancelled one included.

    def err(self) -> int:
        return 134

    def strerror(self) -> str:
        return 'range_scan_completed'


class _ScanIterator:
    # The core's scan iterator: an item per read, an error value at the end, and no end marker.

    def __init__(self, items: list[Any]) -> None:
        self._items = list(items)
        self.cancel_calls = 0

    def __iter__(self) -> _ScanIterator:
        return self

    def __next__(self) -> Any:
        if self.cancel_calls or not self._items:
            return _ScanCompleted()
        return self._items.pop(0)

    def cancel_scan(self) -> None:
        self.cancel_calls += 1

    def is_cancelled(self) -> bool:
        return self.cancel_calls > 0


class _ScanConnection:

    def __init__(self, scan: _ScanIterator) -> None:
        self._scan = scan
        self.calls: list[dict[str, Any]] = []

    def pycbc_kv_range_scan(self, **kwargs: Any) -> _ScanIterator:
        self.calls.append(kwargs)
        return self._scan


def _scan_item(key: str) -> SimpleNamespace:
    return SimpleNamespace(raw_result={'scan_item': {'key': key}})


def _scan_args(**orchestrator_options: Any) -> dict[str, Any]:
    return {'bucket': 'b', 'scope': 's', 'collection_name': 'c', 'transcoder': JSONTranscoder(),
            'scan_type': {'scan_type': 'prefix_scan', 'prefix': 'p'}, 'orchestrator_options': orchestrator_options}


def _scan_executor(items: list[Any],
                   scan_args: dict[str, Any] | None = None
                   ) -> tuple[ClassicRangeScanExecutor, _ScanIterator, _ScanConnection]:
    scan = _ScanIterator(items)
    connection = _ScanConnection(scan)
    executor = ClassicRangeScanExecutor(cast(pycbc_connection, connection), scan_args or _scan_args())
    return executor, scan, connection


class ClassicRangeScanExecutorUnitTests:
    # The blocking range scan executor, over a stand-in for the core's scan iterator.  The asyncio
    # executor reads through the same stream, and its own suite is under acouchbase/tests.

    def test_submit_sends_the_arguments_without_the_transcoder(self) -> None:
        scan_args = _scan_args(ids_only=True)
        executor, _, connection = _scan_executor([], scan_args)
        executor.submit()
        expected = dict(scan_args)
        del expected['transcoder']
        assert connection.calls == [expected]
        assert 'transcoder' in scan_args

    def test_items_are_scan_results(self) -> None:
        executor, _, _ = _scan_executor([_scan_item('k1')], _scan_args(ids_only=True))
        executor.submit()
        row = executor.next_row()
        assert isinstance(row, ScanResult)
        assert row.id == 'k1'
        assert row.ids_only is True

    def test_ids_only_defaults_to_false(self) -> None:
        executor, _, _ = _scan_executor([_scan_item('k1')])
        executor.submit()
        assert executor.next_row().ids_only is False

    def test_the_completed_scan_ends_the_rows(self) -> None:
        executor, scan, _ = _scan_executor([_scan_item('k1')])
        executor.submit()
        executor.next_row()
        with pytest.raises(StopIteration):
            executor.next_row()
        assert scan.cancel_calls == 0

    def test_any_other_core_error_is_raised_mapped(self) -> None:
        executor, _, _ = _scan_executor([_CoreError()])
        executor.submit()
        with pytest.raises(RequestCanceledException):
            executor.next_row()

    def test_fetching_before_submitting_is_internal(self) -> None:
        executor, _, _ = _scan_executor([_scan_item('k1')])
        with pytest.raises(InternalSDKException):
            executor.next_row()

    def test_cancel_scan_ends_the_scan_at_the_next_read(self) -> None:
        executor, scan, _ = _scan_executor([_scan_item('k1'), _scan_item('k2')])
        executor.submit()
        executor.next_row()
        executor.cancel_scan()
        executor.cancel_scan()
        with pytest.raises(StopIteration):
            executor.next_row()
        assert scan.cancel_calls == 1

    def test_cancel_scan_before_submitting_does_nothing(self) -> None:
        executor, scan, connection = _scan_executor([])
        executor.cancel_scan()
        assert connection.calls == []
        assert scan.cancel_calls == 0

    def test_finalize_on_an_error_cancels_the_scan(self) -> None:
        executor, scan, _ = _scan_executor([_scan_item('k1')])
        executor.submit()
        executor.finalize(RequestCanceledException())
        assert scan.cancel_calls == 1

    def test_finalize_on_the_end_leaves_the_scan(self) -> None:
        executor, scan, _ = _scan_executor([])
        executor.submit()
        executor.finalize(None)
        assert scan.cancel_calls == 0

    def test_cancel_scan_ends_the_iteration_at_the_next_read(self) -> None:
        executor, _, _ = _scan_executor([_scan_item('k1'), _scan_item('k2'), _scan_item('k3')])
        result = ScanResultIterable(RowIterator(executor), executor)
        seen: list[str | None] = []
        for row in result.rows():
            if not seen:
                result.cancel_scan()
            seen.append(row.id)
        assert seen == ['k1']
        with pytest.raises(AlreadyQueriedException):
            result.rows()
