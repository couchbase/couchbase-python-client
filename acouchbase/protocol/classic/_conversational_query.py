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

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

from acouchbase.protocol.classic._streaming import ClassicAsyncStreamingExecutor
from couchbase.common._observability import ObservableRequestHandler
from couchbase.common._streaming import AsyncRowIterator
from couchbase.common.conversational_query import AsyncConversationalResult, ConversationalKeyspace
from couchbase.protocol.classic._conversational_query import (ConversationalQueryBase,
                                                              Request,
                                                              _check_first_item,
                                                              _first_response)

if TYPE_CHECKING:
    from acouchbase.protocol.classic._cluster_impl import AsyncClusterImpl
    from couchbase.common.conversational_query import ConversationalMetaData
    from couchbase.common.options import ConversationalQueryOptions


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

    async def stream(self, request: Request) -> AsyncConversationalResult:
        """A query, returned at its first row, or at its end if it has none.  So an error before the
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
