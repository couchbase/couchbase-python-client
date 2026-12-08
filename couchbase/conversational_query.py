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
    from couchbase.common._streaming import RowIterator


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
