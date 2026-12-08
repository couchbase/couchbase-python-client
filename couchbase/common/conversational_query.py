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
    'ConversationalQueryChatHandle',
    'ConversationalTokenUsage',
]

import json
from dataclasses import asdict, dataclass
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING, Any

from couchbase.common._utils import fields_repr, redacted
from couchbase.common.exceptions import InvalidArgumentException
from couchbase.common.n1ql import QueryMetaData, _QueryMetaDataRecord

if TYPE_CHECKING:
    import asyncio

    from acouchbase.collection import AsyncCollection
    from couchbase.collection import Collection
    from couchbase.common._streaming import AsyncRowIterator, RowIterator

    _ResultRows = RowIterator[Any, 'ConversationalMetaData'] | AsyncRowIterator[Any, 'ConversationalMetaData']


class ConversationalOutput(Enum):
    """The kind of statement Conversational Query generates.

    For ``JS_UDF``, Query generates a function but does not create it; that takes a separate, ordinary Query
    request.
    """

    SQLPP = 'SQL'
    FTS_SQLPP = 'FTSSQL'
    JS_UDF = 'JSUDF'


# The fields of each kind of credential the factories build.
_CREDENTIAL_FIELDS = {'capella': {'email', 'password', 'organization_id'},
                      'credential_store': {'credential_name'},
                      'api_key': {'key'}}


class ConversationalModelCredential:
    """How Query authenticates to the model's provider, which is separate from how the SDK authenticates to Couchbase.

    Build one with :meth:`capella`, :meth:`credential_store` or :meth:`api_key`.  The repr hides the password and
    the key.  For Capella authentication, see :using_ai:`USING AI <>` in the Couchbase Server docs.  For the
    credential store's prerequisites and configuring a provider directly, see the Couchbase Server documentation.

    The protocol logger, :func:`couchbase.enable_protocol_logger_to_save_network_traffic_to_file`, is off unless the
    application turns it on.  Once on, it writes the bytes of every request to its file and to standard error,
    unredacted.  For a query, an ask, or a pause that summarizes, those bytes include this credential and the
    model's ``raw`` values.
    """

    def __init__(self, kind: str, **fields: str) -> None:
        # Only the factories' fields, so the repr's redaction covers every secret.
        if not isinstance(kind, str) or _CREDENTIAL_FIELDS.get(kind) != set(fields):
            raise InvalidArgumentException('Build a credential with capella(), credential_store() or api_key().')
        if not all(isinstance(value, str) and value for value in fields.values()):
            raise InvalidArgumentException(f'Each field of a {kind} credential must be a non-empty string.')
        self._kind = kind
        self._fields = fields

    @classmethod
    def capella(cls, email: str, password: str, organization_id: str) -> ConversationalModelCredential:
        """Reach the model through Capella iQ, as a Capella user.

        Args:
            email (str): The Capella user's email address.
            password (str): The Capella user's password.
            organization_id (str): The Capella organization's id.

        Returns:
            :class:`.ConversationalModelCredential`: The credential.
        """
        return cls('capella', email=email, password=password, organization_id=organization_id)

    @classmethod
    def credential_store(cls, credential_name: str) -> ConversationalModelCredential:
        """Reach the provider directly, with a credential stored in Query.

        Args:
            credential_name (str): The name the credential is stored under.

        Returns:
            :class:`.ConversationalModelCredential`: The credential.
        """
        return cls('credential_store', credential_name=credential_name)

    @classmethod
    def api_key(cls, key: str) -> ConversationalModelCredential:
        """Reach the provider directly, with an API key.

        Args:
            key (str): The provider's API key.

        Returns:
            :class:`.ConversationalModelCredential`: The credential.
        """
        return cls('api_key', key=key)

    def __repr__(self) -> str:
        return fields_repr(self, kind=self._kind, **{k: redacted(v) if k in ('password', 'key') else v
                                                     for k, v in self._fields.items()})


@dataclass(frozen=True)
class ConversationalKeyspace:
    """A collection that Conversational Query may read, named by its bucket, scope and collection.

    Naming one does not open the bucket.  Give the names as they are: the SDK quotes them for Query.

    Args:
        bucket_name (str): The bucket's name.
        scope_name (str): The scope's name.
        collection_name (str): The collection's name.

    Raises:
        :class:`~couchbase.exceptions.InvalidArgumentException`: If a name is not a non-empty string.
    """

    bucket_name: str
    scope_name: str
    collection_name: str

    def __post_init__(self) -> None:
        if not all(isinstance(name, str) and name for name in (self.bucket_name, self.scope_name,
                                                               self.collection_name)):
            raise InvalidArgumentException('A keyspace needs a non-empty string bucket, scope and collection name.')

    @staticmethod
    def from_collection(collection: Collection | AsyncCollection) -> ConversationalKeyspace:
        """Name the keyspace of a collection that is already open.

        Args:
            collection (:class:`~couchbase.collection.Collection` | :class:`~acouchbase.collection.AsyncCollection`):
                The collection.

        Returns:
            :class:`.ConversationalKeyspace`: The keyspace.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If ``collection`` is not a collection.
        """
        try:
            return ConversationalKeyspace(collection._impl.bucket_name, collection._impl.scope_name, collection.name)
        except AttributeError:
            raise InvalidArgumentException('from_collection needs a Collection.') from None


@dataclass(frozen=True)
class ConversationalTokenUsage:
    """The model tokens a request or a chat used.

    Attributes:
        prompt_tokens: The tokens sent to the model, if Query reported them.
        completion_tokens: The tokens the model returned, if Query reported them.
        total_tokens: The two together, if Query reported them.
    """

    prompt_tokens: int | None
    completion_tokens: int | None
    total_tokens: int | None


@dataclass(frozen=True)
class _ConversationalQueryRecord:
    # What a Conversational Query response adds to ordinary Query metadata.
    request_tokens: ConversationalTokenUsage | None
    chat_tokens: ConversationalTokenUsage | None
    natural_language_processing_time: timedelta | None
    generated_statement_executed: bool | None


class ConversationalMetaData(QueryMetaData):
    """The metadata Query returned for a Conversational Query request, which is a query's and some more."""

    def __init__(self, record: _QueryMetaDataRecord, conversational: _ConversationalQueryRecord) -> None:
        super().__init__(record)
        self._conversational = conversational

    def request_tokens(self) -> ConversationalTokenUsage | None:
        """Get the model tokens this request used.

        Returns:
            :class:`.ConversationalTokenUsage` | None: The tokens, if Query reported them.
        """
        return self._conversational.request_tokens

    def chat_tokens(self) -> ConversationalTokenUsage | None:
        """Get the model tokens the chat has used so far.

        Returns:
            :class:`.ConversationalTokenUsage` | None: The tokens, if Query reported them.
        """
        return self._conversational.chat_tokens

    def natural_language_processing_time(self) -> timedelta | None:
        """Get how long Query spent turning the prompt into a statement.

        Returns:
            timedelta | None: The time, if Query reported it.  It is a metric, so the request needs ``metrics``.
        """
        return self._conversational.natural_language_processing_time

    def generated_statement_executed(self) -> bool | None:
        """Get whether Query ran the statement it generated.

        Returns:
            bool | None: Whether it ran, if Query reported it.  It is a metric, so the request needs ``metrics``.
        """
        return self._conversational.generated_statement_executed

    def __repr__(self) -> str:
        return f'{type(self).__name__}({asdict(self._record) | asdict(self._conversational)})'


class _ConversationalQueryResult:
    _rows: _ResultRows

    def __init__(self, rows: _ResultRows, generated_statement: str | None) -> None:
        self._rows = rows
        self._generated_statement = generated_statement

    def metadata(self) -> ConversationalMetaData | None:
        """Get the metadata Query returned after the rows.

        As for a query, it is ``None`` until every row has been read, even when there are none (for example with
        ``execute=False``): read the rows first, with :meth:`execute` or by iterating.

        Returns:
            :class:`.ConversationalMetaData` | None: The metadata, or ``None`` until every row has been read.
        """
        return self._rows.final_metadata()

    def generated_statement(self) -> str | None:
        """Get the statement Query generated from the prompt.  Reading it does not need the rows to be read.

        Returns:
            str | None: The statement, if Query generated one.
        """
        return self._generated_statement

    def __repr__(self) -> str:
        return fields_repr(self, generated_statement=self._generated_statement, rows=self._rows)


class AsyncConversationalResult(_ConversationalQueryResult):
    """The result of a Conversational Query request, read as a query's is.

    The request returns once Query has sent its first row, or its whole response if there are none.  By then the
    generated statement is known, the rows stream as they are read with ``async for``, and the metadata follows the
    last one.
    """

    _rows: AsyncRowIterator[Any, ConversationalMetaData]

    def rows(self) -> AsyncRowIterator[Any, ConversationalMetaData]:
        """The rows of the generated statement, if Query ran it.

        Returns:
            AsyncIterable: An async iterable over the rows, empty when the statement was not run.
        """
        return self.__aiter__()

    def execute(self) -> asyncio.Task[list[Any]]:
        """Read every row.

        Returns:
            asyncio.Task[list[Any]]: A task that resolves to the rows.
        """
        return self._rows.execute()

    def __aiter__(self) -> AsyncRowIterator[Any, ConversationalMetaData]:
        return self._rows.__aiter__()


class ConversationalQueryChatHandle:
    """What a Conversational Query chat needs to be continued elsewhere: its id and the Query node that holds it.

    Get one from :meth:`~couchbase.conversational_query.ConversationalQueryChat.handle`, save it with :meth:`to_json`,
    and continue the chat with :meth:`from_json` and
    :meth:`~couchbase.conversational_query.ConversationalQuery.attach_chat`. It is a snapshot, so save it again after a
    begin, pause or resume.  It holds no model or credential, so pass whatever the chat needs to ``attach_chat``, or a
    later ask or summarizing pause may fail.

    Args:
        chat_id (str): The chat's id.
        owner (str, optional): The node uuid of the Query node the chat is routed to, if one is known.

    Raises:
        :class:`~couchbase.exceptions.InvalidArgumentException`: If ``chat_id`` is not a non-empty string, or
            ``owner`` is neither a string nor None.
    """

    def __init__(self, chat_id: str, owner: str | None = None) -> None:
        if not isinstance(chat_id, str) or not chat_id or not isinstance(owner, (str, type(None))):
            raise InvalidArgumentException('A chat handle needs a non-empty string chat id and an owner that is a '
                                           'string or None.')
        self._chat_id = chat_id
        self._owner = owner

    def to_json(self) -> str:
        """Serialize the handle.

        Returns:
            str: The handle as a JSON object with ``chatId`` and ``owner``.
        """
        return json.dumps({'chatId': self._chat_id, 'owner': self._owner})

    @staticmethod
    def from_json(value: str) -> ConversationalQueryChatHandle:
        """Read a handle that :meth:`to_json` wrote.  Fields it does not know are ignored.

        Args:
            value (str): The JSON.

        Returns:
            :class:`.ConversationalQueryChatHandle`: The handle.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If the JSON is malformed, or lacks ``chatId`` or
                ``owner``, or either has the wrong type, or ``chatId`` is empty.
        """
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError, RecursionError):
            raise InvalidArgumentException('A chat handle must be a JSON object.') from None
        if not isinstance(parsed, dict) or 'chatId' not in parsed or 'owner' not in parsed:
            raise InvalidArgumentException('A chat handle needs a chatId and an owner.')
        return ConversationalQueryChatHandle(parsed['chatId'], parsed['owner'])

    def __repr__(self) -> str:
        return fields_repr(self, chat_id=self._chat_id, owner=self._owner)
