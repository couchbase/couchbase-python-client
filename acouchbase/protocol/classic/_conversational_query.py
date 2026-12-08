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

"""Classic's asyncio Conversational Query.  What each operation sends is decided by the bases in
`couchbase.protocol.classic._conversational_query`; here the send is awaited on the loop.
"""

from __future__ import annotations

from asyncio import Future
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from acouchbase.protocol.classic._client_adapter import _set_result
from acouchbase.protocol.classic._streaming import ClassicAsyncStreamingExecutor
from couchbase.common._observability import ObservableRequestHandler
from couchbase.common._operations import Op
from couchbase.common._streaming import AsyncRowIterator
from couchbase.common.conversational_query import AsyncConversationalResult, ConversationalKeyspace
from couchbase.protocol.classic._conversational_query import (ChatBase,
                                                              ConversationalQueryBase,
                                                              Request,
                                                              _check_first_item,
                                                              _first_response,
                                                              _read)

if TYPE_CHECKING:
    from acouchbase.protocol.classic._cluster_impl import AsyncClusterImpl
    from couchbase.common.conversational_query import ConversationalMetaData, ConversationalQueryChatHandle
    from couchbase.common.options import (ConversationalAskOptions,
                                          ConversationalAttachChatOptions,
                                          ConversationalBeginChatOptions,
                                          ConversationalEndOptions,
                                          ConversationalPauseOptions,
                                          ConversationalQueryOptions,
                                          ConversationalResumeOptions)
    from couchbase.protocol.classic._conversational_query import _LifecycleResult


class AsyncConversationalQueryImpl(ConversationalQueryBase):

    def __init__(self, cluster: AsyncClusterImpl) -> None:
        super().__init__(cluster)
        self._loop = cluster.loop

    async def query(self,
                    prompt: str,
                    keyspaces: Iterable[ConversationalKeyspace],
                    options: ConversationalQueryOptions | None = None,
                    **kwargs: Any) -> AsyncConversationalResult:
        return await self.stream(self._query(prompt, keyspaces, options, kwargs))

    async def begin_chat(self,
                         keyspaces: Iterable[ConversationalKeyspace],
                         options: ConversationalBeginChatOptions | None = None,
                         **kwargs: Any) -> AsyncChatImpl:
        request, model = self._begin_chat(keyspaces, options, kwargs)
        handle = (await self.send(request, None))['next_handle']
        return AsyncChatImpl(self, handle['chat_id'], handle.get('owner'), model)

    def attach_chat(self,
                    handle: ConversationalQueryChatHandle,
                    options: ConversationalAttachChatOptions | None = None,
                    **kwargs: Any) -> AsyncChatImpl:
        return AsyncChatImpl(self, *self._attach_chat(handle, options, kwargs))

    async def send(self,
                   request: Request,
                   on_result: Callable[[Op, _LifecycleResult], None] | None) -> _LifecycleResult:
        """A lifecycle operation's result."""
        obs = ObservableRequestHandler(request.op, self._instruments)
        ret: Any = None
        exc: BaseException | None = None
        try:
            kwargs = self._lifecycle_kwargs(request, obs)
            ft: Future[Any] = self._loop.create_future()
            kwargs['callback'] = lambda ret: self._loop.call_soon_threadsafe(_set_result, ft, ret)
            getattr(self._connection(), f'pycbc_{request.op.value}')(**kwargs)
            ret = await ft
            return self._finish(request.op, ret, on_result)
        except BaseException as ex:
            exc = ex
            raise
        finally:
            self._end_span(obs, ret, exc)

    async def stream(self, request: Request) -> AsyncConversationalResult:
        """A query or an ask, returned at its first row, or at its end if it has none.  So an error before the
        rows is raised here, and the generated statement is known.
        """
        executor = self._executor(request)
        rows: AsyncRowIterator[Any, ConversationalMetaData] = AsyncRowIterator(executor)
        await rows.start()
        with _first_response(executor.finalize):
            _check_first_item(await executor.peek())
            return AsyncConversationalResult(rows, (executor.head() or {}).get('generated_statement'))

    def _executor(self, request: Request) -> ClassicAsyncStreamingExecutor[Any, Any]:
        return ClassicAsyncStreamingExecutor(self._connection(), self._spec(request), self._loop,
                                             obs_handler=ObservableRequestHandler(request.op, self._instruments),
                                             streaming_timeout=self._query_timeout)


class AsyncChatImpl(ChatBase):
    _cq: AsyncConversationalQueryImpl

    async def ask(self,
                  prompt: str,
                  options: ConversationalAskOptions | None = None,
                  **kwargs: Any) -> AsyncConversationalResult:
        return await self._cq.stream(self._ask(prompt, options, kwargs))

    async def pause(self, options: ConversationalPauseOptions | None = None, **kwargs: Any) -> ConversationalMetaData:
        raw = await self._cq.send(self._pause(options, kwargs), self._adopt)
        return _read(raw.get('meta'), raw.get('fields'))

    async def resume(self, options: ConversationalResumeOptions | None = None, **kwargs: Any) -> ConversationalMetaData:
        raw = await self._cq.send(self._resume(options, kwargs), self._adopt)
        return _read(raw.get('meta'), raw.get('fields'))

    async def end(self, options: ConversationalEndOptions | None = None, **kwargs: Any) -> ConversationalMetaData:
        raw = await self._cq.send(self._end(options, kwargs), self._adopt)
        return _read(raw.get('meta'), raw.get('fields'))
