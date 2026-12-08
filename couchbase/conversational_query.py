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
    'ConversationalQueryChat',
    'ConversationalQueryChatHandle',
    'ConversationalResult',
    'ConversationalTokenUsage',
]

from typing import TYPE_CHECKING, Any

from couchbase.common.conversational_query import ConversationalKeyspace  # noqa: F401
from couchbase.common.conversational_query import ConversationalMetaData  # noqa: F401
from couchbase.common.conversational_query import ConversationalModelCredential  # noqa: F401
from couchbase.common.conversational_query import ConversationalOutput  # noqa: F401
from couchbase.common.conversational_query import ConversationalQueryChatHandle  # noqa: F401
from couchbase.common.conversational_query import ConversationalTokenUsage  # noqa: F401
from couchbase.common.conversational_query import _ConversationalQueryResult

if TYPE_CHECKING:
    from collections.abc import Iterable

    from typing_extensions import Unpack

    from couchbase.common._interfaces._conversational_query import ChatInterface, ConversationalQueryInterface
    from couchbase.common._streaming import RowIterator
    from couchbase.common.options import (ConversationalAskOptions,
                                          ConversationalAskOptionsKwargs,
                                          ConversationalAttachChatOptions,
                                          ConversationalAttachChatOptionsKwargs,
                                          ConversationalBeginChatOptions,
                                          ConversationalBeginChatOptionsKwargs,
                                          ConversationalEndOptions,
                                          ConversationalEndOptionsKwargs,
                                          ConversationalPauseOptions,
                                          ConversationalPauseOptionsKwargs,
                                          ConversationalQueryOptions,
                                          ConversationalQueryOptionsKwargs,
                                          ConversationalResumeOptions,
                                          ConversationalResumeOptionsKwargs)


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
    """Ask Query questions in natural language, once with :meth:`query` or as a chat with :meth:`begin_chat`.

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

    def begin_chat(self,
                   keyspaces: Iterable[ConversationalKeyspace],
                   options: ConversationalBeginChatOptions | None = None,
                   **kwargs: Unpack[ConversationalBeginChatOptionsKwargs]) -> ConversationalQueryChat:
        """Begin a chat on one of the cluster's Query nodes, which then holds it.

        Nothing here checks that the model is available or that the credential works with its provider, so an
        error from either shows up on a later ask or pause.

        Args:
            keyspaces (Iterable[:class:`~couchbase.conversational_query.ConversationalKeyspace`]): The collections
                the chat's statements may read.
            options (:class:`~couchbase.options.ConversationalBeginChatOptions`, optional): Optional parameters for this
                operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalBeginChatOptions`

        Returns:
            :class:`~couchbase.conversational_query.ConversationalQueryChat`: The chat.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If ``keyspaces`` is empty or holds something
                other than a :class:`~couchbase.conversational_query.ConversationalKeyspace`, an option has the wrong
                type or range, or the model options do not suit the credential.
            :class:`~couchbase.exceptions.FeatureUnavailableException`: If the cluster does not support chats, or is
                reached over Capella Private Link.
        """
        return ConversationalQueryChat(self._impl.begin_chat(keyspaces, options, **kwargs))

    def attach_chat(self,
                    handle: ConversationalQueryChatHandle,
                    options: ConversationalAttachChatOptions | None = None,
                    **kwargs: Unpack[ConversationalAttachChatOptionsKwargs]) -> ConversationalQueryChat:
        """Continue a chat from its handle, with the model and credential given here.  Nothing is sent to Query.

        The handle holds no model or credential, so pass whatever the chat needs, or a later ask or summarizing
        pause may fail.  Nothing here checks that the model is available or that the credential works with its
        provider, so an error from either shows up on a later ask or pause.

        Args:
            handle (:class:`~couchbase.conversational_query.ConversationalQueryChatHandle`): The chat's handle.
            options (:class:`~couchbase.options.ConversationalAttachChatOptions`, optional): Optional parameters for
                this operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalAttachChatOptions`

        Returns:
            :class:`~couchbase.conversational_query.ConversationalQueryChat`: The chat, routed as the handle says.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If an option has the wrong type, or the model
                options do not suit the credential.
        """
        return ConversationalQueryChat(self._impl.attach_chat(handle, options, **kwargs))


class ConversationalQueryChat:
    """A Conversational Query chat, held by one Query node.

    Get one from :meth:`ConversationalQuery.begin_chat` or :meth:`ConversationalQuery.attach_chat`.  Operations may
    run concurrently, but in no promised order, so the application must serialize pause, resume and end, here and on
    every other ``ConversationalQueryChat`` for the same chat, and any other operations whose order matters.  An
    operation whose outcome is unknown must not be repeated blindly.

    Chats are not supported over Capella Private Link, or on a cluster without chat support.  There, an operation
    that contacts Query raises :class:`~couchbase.exceptions.FeatureUnavailableException`.
    """

    def __init__(self, impl: ChatInterface) -> None:
        self._impl = impl

    def ask(self,
            prompt: str,
            options: ConversationalAskOptions | None = None,
            **kwargs: Unpack[ConversationalAskOptionsKwargs]) -> ConversationalResult:
        """Ask the next question in the chat.

        Args:
            prompt (str): The question.
            options (:class:`~couchbase.options.ConversationalAskOptions`, optional): Optional parameters for this
                operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalAskOptions`

        Returns:
            :class:`~couchbase.conversational_query.ConversationalResult`: The generated statement, then its
            rows, read by iterating if it ran.

        Raises:
            :class:`~couchbase.exceptions.ConversationalChatCurrentlyUnavailableException`: If the chat is not live
                where it is routed; :meth:`resume` may make it live.
        """
        return self._impl.ask(prompt, options, **kwargs)

    def pause(self,
              options: ConversationalPauseOptions | None = None,
              **kwargs: Unpack[ConversationalPauseOptionsKwargs]) -> ConversationalMetaData:
        """Have Query save the chat, so that it can be resumed later, on any Query node.

        Pausing and resuming need Enterprise Edition.  For their other server prerequisites, see the Couchbase Server
        documentation.

        Args:
            options (:class:`~couchbase.options.ConversationalPauseOptions`, optional): Optional parameters for this
                operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalPauseOptions`

        Returns:
            :class:`~couchbase.conversational_query.ConversationalMetaData`: The metadata Query returned.

        Raises:
            :class:`~couchbase.exceptions.ConversationalChatCurrentlyUnavailableException`: If the chat is not live
                where it is routed.
        """
        return self._impl.pause(options, **kwargs)

    def resume(self,
               options: ConversationalResumeOptions | None = None,
               **kwargs: Unpack[ConversationalResumeOptionsKwargs]) -> ConversationalMetaData:
        """Make a paused chat live again, on the node it is routed to or, failing that, any Query node.

        Pausing and resuming need Enterprise Edition.  For their other server prerequisites, see the Couchbase Server
        documentation.

        Args:
            options (:class:`~couchbase.options.ConversationalResumeOptions`, optional): Optional parameters for this
                operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalResumeOptions`

        Returns:
            :class:`~couchbase.conversational_query.ConversationalMetaData`: The metadata Query returned.
        """
        return self._impl.resume(options, **kwargs)

    def end(self,
            options: ConversationalEndOptions | None = None,
            **kwargs: Unpack[ConversationalEndOptionsKwargs]) -> ConversationalMetaData:
        """End the live chat.  This object cannot be used afterwards.  A paused chat has to be resumed first.

        Handles saved before the end can still be attached, but cannot continue the chat.

        Args:
            options (:class:`~couchbase.options.ConversationalEndOptions`, optional): Optional parameters for this
                operation.
            **kwargs: keyword arguments that can be used in place or to override provided
                :class:`~couchbase.options.ConversationalEndOptions`

        Returns:
            :class:`~couchbase.conversational_query.ConversationalMetaData`: The metadata Query returned.

        Raises:
            :class:`~couchbase.exceptions.ConversationalChatCurrentlyUnavailableException`: If the chat is not live
                where it is routed.
        """
        return self._impl.end(options, **kwargs)

    def handle(self) -> ConversationalQueryChatHandle:
        """Get a snapshot of what continuing the chat elsewhere needs.  Take a new one after each pause or resume.

        Returns:
            :class:`~couchbase.conversational_query.ConversationalQueryChatHandle`: The handle.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If the chat has ended.
        """
        return self._impl.handle()
