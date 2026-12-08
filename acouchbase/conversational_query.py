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

__all__ = [
    'AsyncConversationalResult',
    'ConversationalKeyspace',
    'ConversationalMetaData',
    'ConversationalModelCredential',
    'ConversationalOutput',
    'ConversationalQuery',
    'ConversationalTokenUsage',
]

from typing import TYPE_CHECKING

from couchbase.common.conversational_query import AsyncConversationalResult  # noqa: F401
from couchbase.common.conversational_query import ConversationalKeyspace  # noqa: F401
from couchbase.common.conversational_query import ConversationalMetaData  # noqa: F401
from couchbase.common.conversational_query import ConversationalModelCredential  # noqa: F401
from couchbase.common.conversational_query import ConversationalOutput  # noqa: F401
from couchbase.common.conversational_query import ConversationalTokenUsage  # noqa: F401

if TYPE_CHECKING:
    from collections.abc import Iterable

    from typing_extensions import Unpack

    from couchbase.common._interfaces._conversational_query import AsyncConversationalQueryInterface
    from couchbase.common.options import ConversationalQueryOptions, ConversationalQueryOptionsKwargs


class ConversationalQuery:
    """Ask Query questions in natural language with :meth:`query`.

    Get one from :meth:`~acouchbase.cluster.AsyncCluster.conversational_query`.  Query generates a SQL++ statement
    from the prompt and, unless told not to, runs it as the cluster's user.  The model is reached with its own
    credential, which is not the cluster's.  The statement has only that user's permissions.

    Query may send the prompt, the rest of the request, the chat so far and the Knowledge entries it uses to the
    model's provider, so do not keep secrets in Knowledge.  Knowledge entries are managed with ordinary Query
    statements.  For how each provider handles that data, see the Couchbase Server documentation.

    Tracing supports only the :class:`~couchbase.observability.tracing.RequestTracer` APIs.  With a deprecated
    ``CouchbaseTracer``, Conversational Query operations have no spans, and a legacy span passed as ``parent_span``
    raises :class:`~couchbase.exceptions.InvalidArgumentException`.  Metrics are recorded either way.
    """

    def __init__(self, impl: AsyncConversationalQueryInterface) -> None:
        self._impl = impl

    async def query(self,
                    prompt: str,
                    keyspaces: Iterable[ConversationalKeyspace],
                    options: ConversationalQueryOptions | None = None,
                    **kwargs: Unpack[ConversationalQueryOptionsKwargs]) -> AsyncConversationalResult:
        """Ask one question, outside any chat.

        Args:
            prompt (str): The question.
            keyspaces (Iterable[:class:`~couchbase.conversational_query.ConversationalKeyspace`]): The collections
                the statement may read.  Name an open collection with
                :meth:`~couchbase.conversational_query.ConversationalKeyspace.from_collection`.
            options (:class:`~couchbase.options.ConversationalQueryOptions`, optional): Optional parameters for this
                operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalQueryOptions`

        Returns:
            :class:`~acouchbase.conversational_query.AsyncConversationalResult`: The generated statement, then
            its rows, read with ``async for`` if it ran.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If ``keyspaces`` is empty or holds something
                other than a :class:`~couchbase.conversational_query.ConversationalKeyspace`, an option has the wrong
                type or range, or the model options do not suit the credential.
        """
        return await self._impl.query(prompt, keyspaces, options, **kwargs)
