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

import asyncio
import json
from collections.abc import Callable
from functools import partial
from types import SimpleNamespace
from typing import Any, cast

import pytest

from acouchbase.conversational_query import ConversationalQuery as AsyncConversationalQuery
from acouchbase.protocol.classic._cluster_impl import AsyncClusterImpl
from acouchbase.protocol.classic._conversational_query import AsyncConversationalQueryImpl
from couchbase.common._observability.no_op import NoOpMeter, NoOpTracer
from couchbase.common._observability.observability_types import (ObservabilityInstruments,
                                                                 TracerProtocol,
                                                                 WrappedTracer)
from couchbase.common.exceptions import _ExceptionInfo
from couchbase.conversational_query import ConversationalModelCredential, ConversationalQuery
from couchbase.protocol.classic._cluster_impl import ClusterImpl
from couchbase.protocol.classic._conversational_query import ConversationalQueryImpl
from couchbase.protocol.classic._pycbc_core import pycbc_exception
from couchbase.serializer import DefaultJsonSerializer
from tests.observability_test_impls import (LegacyRecordingTracer,
                                            RecordingMeter,
                                            TestTracerType)
from tests.test_features import TestProtocol

# Stand-ins for classic's binding that the Conversational Query unit tests share.
# Only the classic-only tests use these, so they reach into classic as those tests do.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


class CoreError(pycbc_exception):
    """Stands in for the exception object the C++ core hands to ErrorMapper.

    Subclassing the real core type rather than writing a stub keeps the isinstance checks in
    build_exception honest and costs nothing: every input build_exception reads is a method, and a
    Python subclass may override all five.  That is what lets the whole mapping be characterized
    with no cluster and no request.
    """

    def __init__(self,
                 err_code: int = 5001,
                 category: str = 'couchbase.common',
                 strerror: str = 'request_canceled',
                 context: dict[str, Any] | None = None,
                 info: _ExceptionInfo | None = None) -> None:
        super().__init__()
        self._err_code = err_code
        self._category = category
        self._strerror = strerror
        self._error_context = context
        self._error_info = info

    def err(self) -> int:
        return self._err_code

    def err_category(self) -> str:
        return self._category

    def strerror(self) -> str:
        return self._strerror

    def error_context(self) -> dict[str, Any] | None:
        return self._error_context

    def error_info(self) -> _ExceptionInfo | None:
        return self._error_info


API_KEY = ConversationalModelCredential.api_key('k')


API_KEY_PARAMS = {'model': {'credential': {'kind': 'api_key', 'key': 'k'}}}


class RowStream:
    # The binding's row stream for a query: the rows, then the final item or an error. Its head is the fields before
    # the rows, or None if the request failed before Query answered.

    def __init__(self, items: list[Any], started: bool | None = None) -> None:
        self._items = [item for item in items if item is not None]
        final = self._items[-1] if self._items else None
        if started is None:
            started = len(self._items) > 1 or hasattr(final, 'raw_result')
        self.head = (getattr(final, 'raw_result', {}).get('response_fields', {})) if started else None
        # As the binding sets it: once the stream has handed out its last item or been cancelled.
        self.core_span: dict[str, Any] | None = None
        self.cancelled = False

    def take_rows(self, timeout: float) -> list[Any] | None:
        return [self._next()]

    def request_row(self, callback: Callable[[Any], None]) -> None:
        callback(self._next())

    def _next(self) -> Any:
        item = self._items.pop(0) if self._items else None
        if not isinstance(item, bytes):
            self.core_span = {}
        return item

    def cancel(self) -> None:
        self.core_span = {}
        self._items = []
        self.cancelled = True


class Connection:
    # Each response is the items of one request's row stream, or the stream itself.  `called` holds the name of each
    # call made, and `calls` its arguments.
    CALLS: tuple[str, ...] = ('conversational_query',)

    def __init__(self, *responses: list[Any] | RowStream) -> None:
        self._responses: list[Any] = list(responses)
        self.calls: list[dict[str, Any]] = []
        self.called: list[str] = []

    def __getattr__(self, name: str) -> Callable[..., Any]:
        call = name.removeprefix('pycbc_')
        if call not in self.CALLS:
            raise AttributeError(name)
        return partial(self._call, call)

    def _call(self, call: str, **kwargs: Any) -> Any:
        self.called.append(call)
        self.calls.append(kwargs)
        response = self._responses.pop(0)
        return response if isinstance(response, RowStream) else RowStream(response)


def _ok(rows: tuple[Any, ...] = (), **fields: Any) -> list[Any]:
    raw_result: dict[str, Any] = {'metadata': {'request_id': 'r', 'client_context_id': 'c', 'status': 'success'},
                                  'response_fields': fields}
    return [*(json.dumps(row).encode() for row in rows), None, SimpleNamespace(raw_result=raw_result)]


def _error(err: int = 5, **context: Any) -> list[Any]:
    return [CoreError(err, context={'context_type': 'QueryErrorContext', **context})]


def _cluster(connection: Connection,
             tracer: TestTracerType | None = None,
             meter: RecordingMeter | None = None) -> SimpleNamespace:
    # What the impl reads of its cluster impl.
    wrapped = WrappedTracer(cast(TracerProtocol, tracer or NoOpTracer()), isinstance(tracer, LegacyRecordingTracer))
    adapter = SimpleNamespace(_ensure_not_closed=lambda: None, _ensure_connected=lambda: None, connection=connection)
    return SimpleNamespace(client_adapter=adapter,
                           observability_instruments=ObservabilityInstruments(wrapped, meter or NoOpMeter(),
                                                                              is_noop=tracer is meter is None),
                           default_serializer=DefaultJsonSerializer(),
                           streaming_timeouts={'query_timeout': None},
                           cluster_settings=SimpleNamespace(option_validation=None))


def cq(connection: Connection,
       tracer: TestTracerType | None = None,
       meter: RecordingMeter | None = None) -> ConversationalQuery:
    return ConversationalQuery(ConversationalQueryImpl(cast(ClusterImpl, _cluster(connection, tracer, meter))))


def _raw(values: dict[str, bytes]) -> dict[str, Any]:
    return {key: json.loads(value) for key, value in values.items()}


def async_cq(connection: Connection, tracer: TestTracerType | None = None) -> AsyncConversationalQuery:
    cluster = _cluster(connection, tracer)
    cluster.loop = asyncio.get_running_loop()
    return AsyncConversationalQuery(AsyncConversationalQueryImpl(cast(AsyncClusterImpl, cluster)))
