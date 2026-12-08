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

# Hand-written and neither generated nor merged.  What a chat sends and how it is routed and mapped is shared with
# the blocking impl and checked in couchbase/tests/conversational_query_chat_t.py; this checks that the asyncio
# facades reach it through the asyncio send, over the same stand-in for the binding's connection.
from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from couchbase.conversational_query import ConversationalQueryChatHandle
from couchbase.exceptions import (AmbiguousTimeoutException,
                                  ConversationalChatCurrentlyUnavailableException,
                                  InternalServerFailureException,
                                  InvalidArgumentException)
from couchbase.observability.tracing import SpanStatusCode
from tests.conversational_query.chat_fakes import (Connection,
                                                   _error,
                                                   _handle,
                                                   _ok,
                                                   _owner)
from tests.conversational_query.constants import HOTEL
from tests.conversational_query.fakes import (API_KEY,
                                              CoreError,
                                              RowStream)
from tests.conversational_query.fakes import async_cq as cq
from tests.observability_test_impls import RecordingSpan, RecordingTracer
from tests.test_features import TestProtocol

# What is checked here is classic's Conversational Query impl, with the connection faked.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


class ConversationalQueryChatUnitTests:

    @pytest.mark.asyncio
    async def test_an_ask_returns_at_its_first_row_then_yields_the_rows_and_the_metadata(self) -> None:
        # An ask streams its rows as a one-shot query does.
        stream = RowStream(_ok(({'n': 1}, {'n': 2}), generated_statement='SELECT 1')[0])
        chat = cq(Connection(stream)).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
        result = await chat.ask('q')
        # Returned at the first row: the second and the final item are still the core's.
        assert len(stream._items) == 2
        assert (result.generated_statement(), result.metadata()) == ('SELECT 1', None)
        assert [row async for row in result.rows()] == [{'n': 1}, {'n': 2}]
        metadata = result.metadata()
        assert metadata is not None and metadata.request_id() == 'r'

    @pytest.mark.asyncio
    async def test_an_error_after_the_rows_is_raised_by_the_rows_not_the_ask(self) -> None:
        rows = [json.dumps({'n': 1}).encode(), CoreError(205, context={'context_type': 'QueryErrorContext'})]
        chat = cq(Connection((rows, None))).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
        result = await chat.ask('q')
        read = []
        with pytest.raises(ConversationalChatCurrentlyUnavailableException):
            async for row in result.rows():
                read.append(row)
        assert (read, result.metadata()) == ([{'n': 1}], None)

    @pytest.mark.asyncio
    async def test_a_chat_begins_asks_pauses_resumes_and_ends(self) -> None:
        connection = Connection(_ok(handle=_handle('n1', 'chat-9')),
                                _ok(({'count': 1},), generated_statement='SELECT 1'),
                                _ok(handle=_handle(None, 'chat-9')), _ok(handle=_handle('n2', 'chat-9')),
                                _ok(handle=_handle('n2', 'chat-9')))
        chat = await cq(connection).begin_chat([HOTEL], credential=API_KEY)
        result = await chat.ask('why')
        assert await result.execute() == [{'count': 1}]
        await chat.pause()
        assert _owner(chat) is None
        await chat.resume()
        assert _owner(chat) == 'n2'
        await chat.end()
        assert result.generated_statement() == 'SELECT 1'
        assert connection.called == ['conversational_query_begin_chat', 'conversational_query_ask',
                                     'conversational_query_pause', 'conversational_query_resume',
                                     'conversational_query_end']
        assert [(call.get('handle') or {}).get('owner') for call in connection.calls] == [None, 'n1', 'n1', None, 'n2']
        assert [(call.get('handle') or {}).get('chat_id') for call in connection.calls] == [None] + ['chat-9'] * 4
        with pytest.raises(InvalidArgumentException):
            chat.handle()

    @pytest.mark.asyncio
    async def test_a_failed_end_leaves_the_chat_open(self) -> None:
        connection = Connection(_error(), _ok(handle=_handle()))
        chat = cq(connection).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
        with pytest.raises(InternalServerFailureException):
            await chat.end()
        assert _owner(chat) == 'n1' and await chat.resume() is not None
        assert connection.called == ['conversational_query_end', 'conversational_query_resume']

    @pytest.mark.asyncio
    async def test_an_exception_in_place_of_a_lifecycle_result_is_raised_and_leaves_the_owner(self) -> None:
        # The binding passes one to the callback when it cannot build the result.
        chat = cq(Connection(CoreError(5, context={'context_type': 'QueryErrorContext'}))).attach_chat(
            ConversationalQueryChatHandle('chat-1', 'n1'))
        with pytest.raises(InternalServerFailureException):
            # Bounded, so a callback that is never called fails the test instead of hanging it.
            await asyncio.wait_for(chat.end(), 5)
        assert _owner(chat) == 'n1'

    @pytest.mark.asyncio
    async def test_a_failed_resume_moves_the_chat_to_the_owner_its_result_names(self) -> None:
        # The core moves the owner on some failures, as for a RESUME answered 19255 (already active).
        connection = Connection(_error(handle=_handle('n2')), _ok(handle=_handle(None)))
        chat = cq(connection).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
        with pytest.raises(InternalServerFailureException):
            await asyncio.wait_for(chat.resume(), 5)
        assert _owner(chat) == 'n2'
        await asyncio.wait_for(chat.pause(), 5)
        assert connection.calls[1]['handle']['owner'] == 'n2'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('outcome', ['success', 'error', 'cancelled'])
    async def test_a_lifecycle_operation_ends_its_span_once(self,
                                                            outcome: str,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
        class Unanswered(Connection):
            # Keeps the callback, as the core does until Query answers, and the result it will be called with.
            def _call(self, call: str, **kwargs: Any) -> Any:
                self.callback = kwargs.pop('callback')
                self.result = super()._call(call, **kwargs)
                requested.set()

        # The status and events each span has when it is ended.
        ends: list[tuple[SpanStatusCode, dict[str, Any]]] = []
        monkeypatch.setattr(RecordingSpan, 'end',
                            lambda span, end_time=None: ends.append((span.status, dict(span.events))))
        loop, loop_errors = asyncio.get_running_loop(), []
        handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda _, context: loop_errors.append(context))
        requested = asyncio.Event()
        try:
            if outcome == 'cancelled':
                # A successful END that names another owner, answered after the caller gave up.
                connection = Unanswered(_ok(handle=_handle('n2')))
                chat = cq(connection, RecordingTracer()).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
                task = asyncio.ensure_future(chat.end())
                await asyncio.wait_for(requested.wait(), 5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                connection.callback(connection.result)
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                # The late result is not taken: the owner is the one before, and the chat is still open.
                assert loop_errors == [] and _owner(chat) == 'n1'
                assert len(ends) == 1
                return
            chat = cq(Connection(_ok() if outcome == 'success' else _error()),
                      RecordingTracer()).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
            if outcome == 'success':
                await asyncio.wait_for(chat.end(), 5)
                assert ends == [(SpanStatusCode.UNSET, {})]
            else:
                with pytest.raises(InternalServerFailureException):
                    await asyncio.wait_for(chat.end(), 5)
                # The type only.
                error = 'couchbase.exceptions.InternalServerFailureException'
                assert ends == [(SpanStatusCode.ERROR, {'exception': {'exception.type': error}})]
        finally:
            loop.set_exception_handler(handler)

    @pytest.mark.asyncio
    async def test_a_core_error_is_mapped_with_the_chat_in_its_context(self) -> None:
        # 13: the core's mapping of a timeout Query reports (1080) for a chat operation.
        connection = Connection(_error(205, chat_id='chat-1', owner='n1', operation='ask'),
                                _error(13, first_error_code=1080))
        chat = cq(connection).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
        with pytest.raises(ConversationalChatCurrentlyUnavailableException) as raised:
            await chat.ask('q')
        assert "'chat_id': 'chat-1'" in repr(raised.value.error_context)
        with pytest.raises(AmbiguousTimeoutException):
            await chat.ask('q')
