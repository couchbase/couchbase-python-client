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

"""Classic's range scan over the core's scan iterator, and its blocking executor.

A scan ends with a ``range_scan_completed`` error rather than an end marker, and so does a
cancelled scan on its next read.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from couchbase.common._observability import KeyspaceDetails, ObservableRequestHandler
from couchbase.common._operations import Op
from couchbase.common._streaming import StreamingExecutor
from couchbase.common.exceptions import InternalSDKException, RangeScanCompletedException
from couchbase.common.result import ScanResult
from couchbase.protocol.classic._error_mapping import ErrorMapper
from couchbase.protocol.classic._pycbc_core import pycbc_exception as PycbcCoreException
from couchbase.protocol.classic._result import _scan_item_from_core

if TYPE_CHECKING:
    from couchbase.common._observability import ObservabilityInstruments, RequestSpanProtocol
    from couchbase.common._observability.observability_types import CoreSpan
    from couchbase.protocol.classic._pycbc_core import pycbc_connection, pycbc_scan_iterator
    from couchbase.transcoder import Transcoder

# The RFC 73 attributes the binding sets on the scan span, which the core does not pass to its children.
_SCAN_SPAN_ATTRIBUTES = ('scan_type', 'from_term', 'to_term', 'without_content', 'limit', 'seed', 'num_partitions')


class _ScanSpanEnd:
    """The binding calls this once the scan and all its partition spans have ended, possibly on an IO thread.

    It holds the handler and not the stream, so an abandoned stream is still collected and cancels the scan.
    """

    def __init__(self, obs_handler: ObservableRequestHandler) -> None:
        self._obs_handler = obs_handler
        self.exc: BaseException | None = None

    def __call__(self, core_span: CoreSpan) -> None:
        wrapped_span = self._obs_handler.wrapped_span
        if wrapped_span is not None:
            attrs = core_span.get('attributes') or {}
            for key in _SCAN_SPAN_ATTRIBUTES:
                if key in attrs:
                    wrapped_span.set_attribute(key, attrs[key])
        self._obs_handler.process_core_span(core_span, exc_val=self.exc)


class RangeScanStream:
    """One range scan: its call, its span, the reads of its items, and its cancel.

    Each side's executor holds one and decides only how to wait for the core.
    """

    def __init__(self,
                 connection: pycbc_connection,
                 scan_args: dict[str, Any],
                 observability_instruments: ObservabilityInstruments | None = None) -> None:
        self._connection = connection
        self._scan_args = dict(scan_args)
        self._transcoder: Transcoder = self._scan_args.pop('transcoder')
        self._parent_span: RequestSpanProtocol | None = self._scan_args.pop('parent_span', None)
        self._ids_only: bool = self._scan_args['orchestrator_options'].get('ids_only', False)
        self._observability_instruments = observability_instruments
        self._scan_iterator: pycbc_scan_iterator[Any] | None = None
        self._obs_handler: ObservableRequestHandler | None = None
        self._span_end: _ScanSpanEnd | None = None
        self._span_ended = False

    def submit(self) -> None:
        kwargs = dict(self._scan_args)
        if self._observability_instruments is not None:
            # The scan is lazy, so its span starts when it is sent rather than when it was built.
            self._obs_handler = ObservableRequestHandler.create_or_none(Op.RangeScan, self._observability_instruments)
        if self._obs_handler is not None:
            details: KeyspaceDetails = {'bucket_name': kwargs['bucket'],
                                        'scope_name': kwargs['scope'],
                                        'collection_name': kwargs['collection_name']}
            self._obs_handler.create_kv_span(details, parent_span=self._parent_span, request_tracer_only=True)
            wrapped_span = self._obs_handler.wrapped_span
            if wrapped_span is not None and wrapped_span.is_recording:
                self._span_end = _ScanSpanEnd(self._obs_handler)
                kwargs['span_callback'] = self._span_end
        res = self._connection.pycbc_kv_range_scan(**kwargs)
        # A scan that fails to start comes back as an exception object rather than raised.
        if isinstance(res, PycbcCoreException):
            exc = ErrorMapper.build_exception(res)
            self._end_unstarted_span(res, exc)
            raise exc
        self._scan_iterator = res

    def _end_unstarted_span(self, res: PycbcCoreException, exc: BaseException) -> None:
        # The tracker never fired, so the core span comes back on the error, already ended.
        if self._span_end is None or self._obs_handler is None or res.core_span is None:
            return
        self._span_ended = True
        self._obs_handler.process_meter_end(exc_val=exc)
        self._span_end.exc = exc
        self._span_end(res.core_span)

    def end_span(self, exc: BaseException | None) -> None:
        """End the meter now and the span once the core's partition spans have ended, once."""
        if self._span_ended or self._obs_handler is None:
            return
        self._span_ended = True
        if self._span_end is None or self._scan_iterator is None:
            # Nothing was recorded in the core: the scan is untraced, or it never started.
            self._obs_handler.__exit__(type(exc) if exc is not None else None, exc, None)
            return
        self._obs_handler.process_meter_end(exc_val=exc)
        self._span_end.exc = exc
        self._scan_iterator.end_span()

    def fetch(self, stop: type[Exception]) -> ScanResult:
        """The next item, raising ``stop`` once the scan has completed."""
        if self._scan_iterator is None:
            raise InternalSDKException('The range scan was not submitted.')
        item = next(self._scan_iterator)
        if isinstance(item, PycbcCoreException):
            exc = ErrorMapper.build_exception(item)
            if isinstance(exc, RangeScanCompletedException):
                raise stop
            raise exc
        return ScanResult(_scan_item_from_core(item.raw_result), self._ids_only, self._transcoder)

    def cancel(self) -> None:
        """Stop the scan.  A read waiting on the core is released, and every later read ends it."""
        if self._scan_iterator is not None and not self._scan_iterator.is_cancelled():
            self._scan_iterator.cancel_scan()

    def __del__(self) -> None:
        # An abandoned scan (early break, no close) is ended as close() would, so its meter records.
        try:
            if self._span_ended or self._scan_iterator is None:
                return
            self.cancel()
            self.end_span(None)
        except Exception:  # nosec
            pass


class ClassicRangeScanExecutor(StreamingExecutor[ScanResult, None]):
    """Classic's blocking range scan executor: each read waits on the core, the GIL released."""

    def __init__(self,
                 connection: pycbc_connection,
                 scan_args: dict[str, Any],
                 observability_instruments: ObservabilityInstruments | None = None) -> None:
        self._stream = RangeScanStream(connection, scan_args, observability_instruments)

    def submit(self) -> None:
        self._stream.submit()

    def next_row(self) -> ScanResult:
        return self._stream.fetch(StopIteration)

    def final_metadata(self) -> None:
        return None

    def cancel_scan(self) -> None:
        self._stream.cancel()

    def _end_span(self, exc: BaseException | None) -> None:
        self._stream.end_span(exc)

    def _cancel(self) -> None:
        self._stream.cancel()
