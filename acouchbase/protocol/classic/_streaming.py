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
from collections import deque
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from couchbase.common._streaming import (AsyncStreamingExecutor,
                                         FinalMetadataT,
                                         RowT)
from couchbase.protocol.classic._streaming import ClassicStream, ClassicStreamSpec

if TYPE_CHECKING:
    from couchbase.common._observability import ObservableRequestHandler
    from couchbase.protocol.classic._pycbc_core import pycbc_connection

# Reading buffered rows does not suspend the coroutine. Yield periodically so a fast
# reader still gives other tasks a chance to run.
_ROWS_PER_YIELD = 32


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
    stream takes every row read ahead at once and returns them one by one; only when none are ready
    does it await a future, resolved from the core's callback.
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
        # Items taken from the read-ahead and not yet returned, and how many have been returned.
        self._items: deque[Any] = deque()
        self._taken = 0

    async def peek(self) -> Any:
        """Wait for the row stream's first item and return it without taking it.  If the wait is cancelled, the
        caller ends the stream, as with the blocking peek.
        """
        if not self._items:
            await self._take_items()
        return self._items[0]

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
            if not self._items:
                await self._take_items()
            # Popped before the yield: a close during it clears the rest, and this read still returns its row.
            item = self._items.popleft()
            self._taken += 1
            if self._taken % _ROWS_PER_YIELD == 0:
                await asyncio.sleep(0)
            return self._stream.accept(item, StopAsyncIteration)
        # The rows are already queued, so without this a drain would hold the loop to the last row.
        await asyncio.sleep(0)
        row = self._stream.fetch(StopAsyncIteration)
        self._stream.end_span(None)
        return row

    async def _take_items(self) -> None:
        self._items.extend(self._stream.take_rows(0) or [await self._next_item()])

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

    def _release(self) -> None:
        self._items.clear()
