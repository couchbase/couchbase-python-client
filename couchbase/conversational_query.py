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
    'ConversationalKeyspace',
    'ConversationalMetaData',
    'ConversationalModelCredential',
    'ConversationalOutput',
    'ConversationalQuery',
    'ConversationalResult',
    'ConversationalTokenUsage',
]

from typing import TYPE_CHECKING, Any

from couchbase.common.conversational_query import ConversationalKeyspace  # noqa: F401
from couchbase.common.conversational_query import ConversationalMetaData  # noqa: F401
from couchbase.common.conversational_query import ConversationalModelCredential  # noqa: F401
from couchbase.common.conversational_query import ConversationalOutput  # noqa: F401
from couchbase.common.conversational_query import ConversationalTokenUsage  # noqa: F401
from couchbase.common.conversational_query import _ConversationalQueryResult

if TYPE_CHECKING:
    from collections.abc import Iterable

    from typing_extensions import Unpack

    from couchbase.common._interfaces._conversational_query import ConversationalQueryInterface
    from couchbase.common._streaming import RowIterator
    from couchbase.common.options import ConversationalQueryOptions, ConversationalQueryOptionsKwargs


class ConversationalResult(_ConversationalQueryResult):
    """The result of a Conversational Query request, read as a query's is.

    The request returns once Query has sent its first row, or its whole response if there are none.  By then the
    generated statement is known, the rows stream as they are iterated, and the metadata follows the last one.
    """

    _rows: RowIterator[Any, ConversationalMetaData]

    def rows(self) -> RowIterator[Any, ConversationalMetaData]:
        """The rows of the generated statement, if Query ran it.

        Returns:
            Iterable: An iterable over the rows, empty when the statement was not run.
        """
        return self.__iter__()

    def execute(self) -> list[Any]:
        """Read every row.

        Returns:
            list[Any]: The rows.
        """
        return self._rows.execute()

    def __iter__(self) -> RowIterator[Any, ConversationalMetaData]:
        return self._rows.__iter__()


class ConversationalQuery:
    """Ask Query questions in natural language with :meth:`query`.

    Get one from :meth:`~couchbase.cluster.Cluster.conversational_query`.  Query generates a SQL++ statement from
    the prompt and, unless told not to, runs it as the cluster's user.  The model is reached with its own
    credential, which is not the cluster's.  The statement has only that user's permissions.

    Query may send the prompt, the rest of the request, the chat so far and the Knowledge entries it uses to the
    model's provider, so do not keep secrets in Knowledge.  Knowledge entries are managed with ordinary Query
    statements.  For how each provider handles that data, see the Couchbase Server documentation.

    Tracing supports only the :class:`~couchbase.observability.tracing.RequestTracer` APIs.  With a deprecated
    ``CouchbaseTracer``, Conversational Query operations have no spans, and a legacy span passed as ``parent_span``
    raises :class:`~couchbase.exceptions.InvalidArgumentException`.  Metrics are recorded either way.
    """

    def __init__(self, impl: ConversationalQueryInterface) -> None:
        self._impl = impl

    def query(self,
              prompt: str,
              keyspaces: Iterable[ConversationalKeyspace],
              options: ConversationalQueryOptions | None = None,
              **kwargs: Unpack[ConversationalQueryOptionsKwargs]) -> ConversationalResult:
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
            :class:`~couchbase.conversational_query.ConversationalResult`: The generated statement, then its
            rows, read by iterating if it ran.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If ``keyspaces`` is empty or holds something
                other than a :class:`~couchbase.conversational_query.ConversationalKeyspace`, an option has the wrong
                type or range, or the model options do not suit the credential.
        """
        return self._impl.query(prompt, keyspaces, options, **kwargs)
