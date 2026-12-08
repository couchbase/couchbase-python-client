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

"""Classic's asyncio executor, and the wait on the core's callback that Twisted shares."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from couchbase.common._streaming import (AsyncStreamingExecutor,
                                         FinalMetadataT,
                                         RowT)
from couchbase.protocol.classic._streaming import (_NO_ITEM,
                                                   ClassicStream,
                                                   ClassicStreamSpec)

if TYPE_CHECKING:
    from couchbase.common._observability import ObservableRequestHandler
    from couchbase.protocol.classic._pycbc_core import pycbc_connection


def response_signal(loop: asyncio.AbstractEventLoop) -> tuple[asyncio.Future[None], Callable[[Any], None]]:
    """A future on ``loop``, and the core callback that resolves it once the response is queued.

    The core queues every row, the end marker and the final item, then calls the callback from an
    IO thread, so once the future resolves no read of the stream waits on the core.
    """
    responded: asyncio.Future[None] = loop.create_future()

    def _resolve() -> None:
        # Cancelled by a caller that stopped waiting, which the core cannot know.
        if not responded.done():
            responded.set_result(None)

    def _on_response(_: Any) -> None:
        try:
            loop.call_soon_threadsafe(_resolve)
        except RuntimeError:
            # The loop closed with the request in flight, so nothing is waiting for it.
            pass

    return responded, _on_response


class ClassicAsyncStreamingExecutor(AsyncStreamingExecutor[RowT, FinalMetadataT]):
    """Classic's asyncio executor: no thread waits on the core.

    A buffered request's submit awaits the core's callback, and its reads then never wait.  A row
    stream awaits a future per row instead, resolved from the core's callback.
    """

    def __init__(self,
                 connection: pycbc_connection,
                 spec: ClassicStreamSpec[RowT, FinalMetadataT],
                 loop: asyncio.AbstractEventLoop,
                 *,
                 obs_handler: ObservableRequestHandler | None = None,
                 streaming_timeout: Any = None) -> None:
        self._stream = ClassicStream(connection,
                                     spec,
                                     obs_handler=obs_handler,
                                     streaming_timeout=streaming_timeout)
        self._loop = loop
        # The first item, waited for by peek() and not yet taken.
        self._first: Any = _NO_ITEM

    async def peek(self) -> Any:
        """Wait for the row stream's first item and return it without taking it.  If the wait is cancelled, the
        caller ends the stream, as with the blocking peek.
        """
        if self._first is _NO_ITEM:
            self._first = await self._next_item()
        return self._first

    def head(self) -> Any:
        """What the response said before its rows, once the row stream has started; else ``None``."""
        return self._stream.head()

    async def submit(self) -> None:
        if self._stream.streams_rows:
            self._stream.submit()
            return
        responded, on_response = response_signal(self._loop)
        self._stream.submit(on_response)
        await responded

    async def next_row(self) -> RowT:
        if self._stream.streams_rows:
            # A row stream ends its span at its terminal, through finalize.
            item, self._first = self._first, _NO_ITEM
            if item is _NO_ITEM:
                item = await self._next_item()
            return self._stream.accept(item, StopAsyncIteration)
        # The rows are already queued, so without this a drain would hold the loop to the last row.
        await asyncio.sleep(0)
        row = self._stream.fetch(StopAsyncIteration)
        self._stream.end_span(None)
        return row

    async def _next_item(self) -> Any:
        item_ready: asyncio.Future[Any] = self._loop.create_future()
        loop_thread = threading.get_ident()

        def _resolve(item: Any) -> None:
            # Cancelled by a caller that stopped waiting, which the core cannot know.
            if not item_ready.done():
                item_ready.set_result(item)

        def _on_item(item: Any) -> None:
            if threading.get_ident() == loop_thread:
                # Answered from the read-ahead inside request_row, so no wakeup is needed.
                _resolve(item)
                return
            try:
                self._loop.call_soon_threadsafe(_resolve, item)
            except RuntimeError:
                # The loop closed with the row requested, so nothing is waiting for it.
                pass

        self._stream.request_row(_on_item)
        if item_ready.done():
            # A done future does not yield, so a reader that keeps up would hold the loop.
            await asyncio.sleep(0)
        return await item_ready

    def final_metadata(self) -> FinalMetadataT | None:
        return self._stream.final_metadata()

    def _end_span(self, exc: BaseException | None) -> None:
        self._stream.end_span(exc)

    def _cancel(self) -> None:
        self._stream.cancel()
