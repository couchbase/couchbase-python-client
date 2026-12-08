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

import json
import math
from collections.abc import Callable
from contextlib import suppress
from datetime import timedelta
from types import UnionType
from typing import (Any,
                    cast,
                    get_args,
                    get_origin,
                    get_type_hints,
                    is_typeddict)

import pytest

from couchbase.common._operations import Op
from couchbase.conversational_query import (ConversationalModelCredential,
                                            ConversationalOutput,
                                            ConversationalQueryChat,
                                            ConversationalQueryChatHandle)
from couchbase.exceptions import (AmbiguousTimeoutException,
                                  ConversationalChatCurrentlyUnavailableException,
                                  CouchbaseException,
                                  InternalServerFailureException,
                                  InvalidArgumentException,
                                  QueryErrorContext,
                                  RateLimitedException,
                                  UnAmbiguousTimeoutException)
from couchbase.mutation_state import MutationState
from couchbase.n1ql import QueryScanConsistency
from couchbase.observability.tracing import SpanStatusCode
from couchbase.options import ConversationalBeginChatOptions, ConversationalModelOptions
from couchbase.protocol.classic._conversational_query import ChatImpl
from couchbase.protocol.classic._pycbc_core.binding_cpp_types import (CppAskRequest,
                                                                      CppBeginChatRequest,
                                                                      CppEndRequest,
                                                                      CppOneShotRequest,
                                                                      CppPauseRequest,
                                                                      CppResumeRequest)
from couchbase.result import MutationToken
from couchbase.warnings import CouchbaseOptionWarning
from tests.conversational_query.chat_fakes import (Connection,
                                                   _error,
                                                   _handle,
                                                   _ok)
from tests.conversational_query.constants import (HOTEL,
                                                  HOTEL_COLLECTION,
                                                  HOTEL_KEYSPACE)
from tests.conversational_query.fakes import (API_KEY,
                                              API_KEY_PARAMS,
                                              CoreError,
                                              RowStream,
                                              _raw,
                                              cq)
from tests.observability_test_impls import (InertTracer,
                                            LegacyRecordingSpan,
                                            LegacyRecordingTracer,
                                            RecordingMeter,
                                            RecordingSpan,
                                            RecordingTracer,
                                            TestTracerType,
                                            ThresholdRecordingTracer)
from tests.test_features import TestProtocol

# What is checked here is what classic's Conversational Query chats hand the core and do with what comes back, with
# the binding's connection faked, as for a one-shot query in conversational_query_t.py.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


# The generated request each binding call is converted to, and the keys the hand-written binding reads besides.
_REQUESTS: dict[str, Any] = {
    'conversational_query': CppOneShotRequest, 'conversational_query_begin_chat': CppBeginChatRequest,
    'conversational_query_ask': CppAskRequest, 'conversational_query_pause': CppPauseRequest,
    'conversational_query_resume': CppResumeRequest, 'conversational_query_end': CppEndRequest,
}
_BINDING_KEYS = {'parent_span', 'wrapper_span_name', 'callback'}


def _undeclared(value: Any, hint: Any, path: str) -> list[str]:
    """The keys in ``value`` that ``hint``, a generated TypedDict, does not declare, which the converter drops."""
    if get_origin(hint) is list:
        return [key for i, item in enumerate(value) for key in _undeclared(item, get_args(hint)[0], f'{path}[{i}]')]
    if isinstance(hint, UnionType):
        typed = [arg for arg in get_args(hint) if is_typeddict(arg)]
        if not typed or not isinstance(value, dict):
            return []
        # A credential's TypedDict is the one whose kind it carries.
        match = next((arg for arg in typed if value.get('kind') in get_args(get_type_hints(arg).get('kind'))), typed[0])
        return _undeclared(value, match, path)
    if not is_typeddict(hint):
        return []
    fields = get_type_hints(hint)
    undeclared: list[str] = []
    for key, item in value.items():
        if key in fields:
            undeclared += _undeclared(item, fields[key], f'{path}.{key}')
        else:
            undeclared.append(f'{path}.{key}')
    return undeclared


def _chat(connection: Connection, owner: str | None = 'n1') -> ConversationalQueryChat:
    return cq(connection).attach_chat(ConversationalQueryChatHandle('chat-1', owner), credential=API_KEY)


class ConversationalQueryChatUnitTests:

    def test_an_ask_returns_at_its_first_row_then_yields_the_rows_and_the_metadata(self) -> None:
        # An ask streams its rows as a one-shot query does.
        stream = RowStream(_ok(({'n': 1}, {'n': 2}), generated_statement='SELECT 1')[0])
        result = _chat(Connection(stream)).ask('q')
        # Returned at the first row: the second and the final item are still the core's.
        assert len(stream._items) == 2
        assert (result.generated_statement(), result.metadata()) == ('SELECT 1', None)
        assert list(result.rows()) == [{'n': 1}, {'n': 2}]
        metadata = result.metadata()
        assert metadata is not None and metadata.request_id() == 'r'

    @pytest.mark.parametrize('err, expected', [
        (13, AmbiguousTimeoutException),
        (205, ConversationalChatCurrentlyUnavailableException),
    ])
    def test_an_error_after_the_rows_is_raised_by_the_rows_not_the_ask(self,
                                                                       err: int,
                                                                       expected: type[CouchbaseException]) -> None:
        rows = [json.dumps({'n': 1}).encode(), CoreError(err, context={'context_type': 'QueryErrorContext'})]
        result = _chat(Connection((rows, None))).ask('q')
        read = []
        with pytest.raises(expected) as raised:
            for row in result.rows():
                read.append(row)
        assert type(raised.value) is expected
        assert (read, result.metadata()) == ([{'n': 1}], None)

    def test_begin_sends_its_options_and_keeps_the_model_and_the_handle_it_gets_back(self) -> None:
        connection = Connection(_ok(handle=_handle('n7', 'chat-9')), _ok())
        options = ConversationalBeginChatOptions(use_knowledge=False, credential=API_KEY,
                                                 inactivity_timeout=timedelta(hours=1, microseconds=1))
        chat = cq(connection).begin_chat([HOTEL], options)
        begin = connection.calls[0]
        assert connection.called[0] == 'conversational_query_begin_chat'
        assert (begin['keyspaces'], begin['use_knowledge']) == ([HOTEL_KEYSPACE], False)
        # In milliseconds, rounded up; the core rounds up again to whole seconds.
        assert begin['inactivity_timeout'] == 3_600_001
        assert 'credential' not in begin and 'model' not in begin
        assert chat.handle().to_json() == '{"chatId": "chat-9", "owner": "n7"}'
        chat.ask('q')
        assert connection.calls[1]['model'] == API_KEY_PARAMS['model']

    @pytest.mark.parametrize('call, binding, model', [
        (lambda chat: chat.ask('why'), 'conversational_query_ask', True),
        (lambda chat: chat.pause(), 'conversational_query_pause', True),
        # The core leaves the model out of a PAUSE without a summary.
        (lambda chat: chat.pause(summarize=False), 'conversational_query_pause', True),
        (lambda chat: chat.resume(), 'conversational_query_resume', False),
        (lambda chat: chat.end(), 'conversational_query_end', False),
    ])
    def test_a_chat_operation_names_its_chat_and_owner(self,
                                                       call: Callable[[ConversationalQueryChat], object],
                                                       binding: str,
                                                       model: bool) -> None:
        connection = Connection(_ok(handle=_handle()))
        call(_chat(connection))
        sent, = connection.calls
        assert connection.called == [binding]
        assert sent['handle'] == {'chat_id': 'chat-1', 'owner': 'n1'}
        assert ('model' in sent) is model

    @pytest.mark.parametrize('call', [
        lambda connection, opts: cq(connection).begin_chat([HOTEL], **opts),
        lambda connection, opts: _chat(connection).pause(**opts),
        lambda connection, opts: _chat(connection).resume(**opts),
        lambda connection, opts: _chat(connection).end(**opts),
    ], ids=['begin', 'pause', 'resume', 'end'])
    def test_a_lifecycle_operation_sends_only_the_options_its_class_declares(
            self, call: Callable[[Connection, dict[str, Any]], object]) -> None:
        connection = Connection(_ok(handle=_handle()))
        with pytest.warns(CouchbaseOptionWarning, match='not carried'):
            call(connection, {'raw': {'x': 1}, 'scan_consistency': QueryScanConsistency.REQUEST_PLUS,
                              'client_context_id': 'mine'})
        sent, = connection.calls
        assert 'raw' not in sent and 'scan_consistency' not in sent and sent.get('client_context_id') != 'mine'

    def test_a_chat_keeps_the_model_it_was_given(self) -> None:
        model = ConversationalModelOptions(name='m', raw={'temperature': 0, 'stop': ['a']})
        connection = Connection(_ok())
        chat = cq(connection).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'), model=model)
        model['name'] = 'changed'
        raw = cast(dict[str, Any], model['raw'])
        raw['temperature'] = 1
        raw['stop'].append('b')
        chat.ask('q')
        sent = connection.calls[0]['model']['model']
        assert (sent['name'], _raw(sent['raw'])) == ('m', {'temperature': 0, 'stop': ['a']})

    @pytest.mark.parametrize('call', [
        lambda c: cq(c).begin_chat([HOTEL], model=ConversationalModelOptions(raw={'api_key': 'x'})),
        lambda c: cq(c).attach_chat(ConversationalQueryChatHandle('c'),
                                    model=ConversationalModelOptions(raw={'api_key': 'x'})),
        # The core cannot parse NaN or infinity, and sending either aborts the process.
        lambda c: _chat(c).ask('q', raw={'t': [math.inf]}),
    ], ids=['begin', 'attach', 'raw-inf'])
    def test_a_model_or_raw_value_that_cannot_be_sent_is_refused_before_sending(
            self, call: Callable[[Connection], object]) -> None:
        connection = Connection(_ok())
        with pytest.raises(InvalidArgumentException):
            call(connection)
        assert connection.calls == []

    @pytest.mark.parametrize('operation, opts', [
        ('attach', {'model': {'name': 5}}), ('pause', {'summarize': 'no'}),
        ('begin', {'model': {'output_token_limit': True}}),
        ('begin', {'model': {'output_token_limit': -1}}), ('attach', {'model': {'output_token_limit': 2**64}}),
        ('resume', {'timeout': 1.5}), ('ask', {'raw': {1: 'a'}}),
        ('ask', {'timeout': timedelta(seconds=-1)}),
        ('begin', {'inactivity_timeout': timedelta(0)}), ('begin', {'inactivity_timeout': timedelta(seconds=-3)}),
        ('ask', {'consistent_with': MutationState()}),
        ('begin', {'model': {'raw': {'': 1}}}), ('attach', {'model': {'raw': {'': 1}}}),
    ])
    def test_an_option_of_the_wrong_type_or_range_is_refused_before_sending(self,
                                                                            operation: str,
                                                                            opts: dict[str, Any]) -> None:
        connection = Connection(_ok(handle=_handle()))
        calls: dict[str, Callable[[], object]] = {
            'begin': lambda: cq(connection).begin_chat([HOTEL], **opts),
            'attach': lambda: cq(connection).attach_chat(ConversationalQueryChatHandle('c', 'n1'), **opts),
            'ask': lambda: _chat(connection).ask('q', **opts),
            'pause': lambda: _chat(connection).pause(**opts),
            'resume': lambda: _chat(connection).resume(**opts),
        }
        with pytest.raises(InvalidArgumentException):
            calls[operation]()
        assert connection.calls == []

    @pytest.mark.parametrize('call', [lambda c: _chat(c).ask(''),
                                      lambda c: cq(c).begin_chat(cast(Any, [HOTEL_COLLECTION])),
                                      lambda c: cq(c).begin_chat(iter([]))])
    def test_an_empty_prompt_or_keyspaces_that_are_not_conversational_keyspaces_are_refused(
            self, call: Callable[[Connection], object]) -> None:
        connection = Connection(_ok())
        with pytest.raises(InvalidArgumentException):
            call(connection)
        assert connection.calls == []

    # 'error': the core moves the owner on some failures.  A RESUME answered 19255 (already active), for one, moves
    # it to the node the RESUME was sent to.
    @pytest.mark.parametrize('response', [_ok(handle=_handle('n2')), _error(handle=_handle('n2'))],
                             ids=['success', 'error'])
    @pytest.mark.parametrize('operation', ['pause', 'resume', 'end'])
    def test_the_chat_takes_its_owner_from_the_handle_the_core_hands_back(self,
                                                                          operation: str,
                                                                          response: tuple[list[Any],
                                                                                          dict[str, Any]]) -> None:
        chat = _chat(Connection(response), None)
        with suppress(CouchbaseException):
            getattr(chat, operation)()
        # Read directly: an END that succeeded has closed the chat.
        assert cast(ChatImpl, chat._impl)._owner == 'n2'

    def test_end_closes_the_chat(self) -> None:
        connection = Connection(_ok(handle=_handle()))
        chat = _chat(connection)
        chat.end()
        for call in (chat.handle, lambda: chat.ask('q'), chat.resume):
            with pytest.raises(InvalidArgumentException):
                call()
        assert len(connection.calls) == 1

    def test_a_failed_end_leaves_the_chat_open(self) -> None:
        connection = Connection(_error(), _ok(handle=_handle()))
        chat = _chat(connection)
        with pytest.raises(InternalServerFailureException):
            chat.end()
        assert chat.handle().to_json() and chat.resume() is not None
        assert connection.called == ['conversational_query_end', 'conversational_query_resume']

    def test_an_exception_in_place_of_a_lifecycle_result_is_raised_and_leaves_the_owner(self) -> None:
        # The binding returns one when it cannot build the result.
        chat = _chat(Connection(CoreError(5, context={'context_type': 'QueryErrorContext'})))
        with pytest.raises(InternalServerFailureException):
            chat.pause()
        assert json.loads(chat.handle().to_json())['owner'] == 'n1'

    def test_the_chat_the_core_cannot_reach_is_named_in_the_error(self) -> None:
        connection = Connection(_error(205, chat_id='chat-1', owner='n1', operation='ask'))
        with pytest.raises(ConversationalChatCurrentlyUnavailableException) as raised:
            _chat(connection).ask('q')
        context = repr(raised.value.error_context)
        assert all(part in context for part in ("'chat_id': 'chat-1'", "'owner': 'n1'", "'operation': 'ask'"))

    # The core maps Query's codes (CXXCBC-1172): a timeout Query reports (1080) is ambiguous (13) for a chat
    # operation and unambiguous (14) for the read-only one-shot query.  These pin what reaches the caller, so rerun
    # them when the core pin moves.  The ask fails on the row stream, the resume in its single result.
    @pytest.mark.parametrize('operation, err, first_error_code, expected', [
        ('ask', 13, 1080, AmbiguousTimeoutException),
        ('resume', 13, 1080, AmbiguousTimeoutException),
        # Never written, so unambiguous whatever the operation.
        ('ask', 14, 0, UnAmbiguousTimeoutException),
        ('ask', 21, 19240, RateLimitedException),
        ('ask', 205, 19236, ConversationalChatCurrentlyUnavailableException),
    ])
    def test_a_timeout_query_reports_is_ambiguous_for_a_chat_operation(self,
                                                                       operation: str,
                                                                       err: int,
                                                                       first_error_code: int,
                                                                       expected: type[CouchbaseException]) -> None:
        connection = Connection(_error(err, first_error_code=first_error_code))
        calls: dict[str, Callable[[], object]] = {
            'ask': lambda: _chat(connection).ask('q'),
            'resume': lambda: _chat(connection).resume(),
        }
        with pytest.raises(expected) as raised:
            calls[operation]()
        assert type(raised.value) is expected
        assert isinstance(raised.value.error_context, QueryErrorContext)

    def test_a_handle_round_trips_and_ignores_unknown_fields(self) -> None:
        handle = ConversationalQueryChatHandle.from_json('{"chatId": "c", "owner": null, "future": 1}')
        assert handle.to_json() == '{"chatId": "c", "owner": null}'
        assert ConversationalQueryChatHandle.from_json(ConversationalQueryChatHandle(
            'c', 'n1').to_json()).to_json() == '{"chatId": "c", "owner": "n1"}'

    @pytest.mark.parametrize('text', ['not json', '[]', '{"owner": null}', '{"chatId": "c"}',
                                      '{"chatId": 1, "owner": null}', '{"chatId": "c", "owner": 1}',
                                      '{"chatId": "", "owner": null}',
                                      pytest.param('[' * 100000, id='deeply-nested')])
    def test_a_malformed_handle_is_refused(self, text: str) -> None:
        with pytest.raises(InvalidArgumentException):
            ConversationalQueryChatHandle.from_json(text)

    @pytest.mark.parametrize('credential', [
        ConversationalModelCredential.api_key('k'),
        ConversationalModelCredential.credential_store('stored'),
        ConversationalModelCredential.capella('a@b.c', 'p', 'o'),
    ], ids=['api_key', 'credential_store', 'capella'])
    def test_each_request_sends_only_keys_its_generated_request_declares(
            self, credential: ConversationalModelCredential) -> None:
        # A key the core renamed or dropped would otherwise be skipped by the converter without an error.
        state = MutationState()
        state.add_mutation_token(MutationToken({'partition_id': 1, 'partition_uuid': 2, 'sequence_number': 3,
                                                'bucket_name': 'default'}))
        controls: dict[str, Any] = {'consistent_with': state, 'client_context_id': 'c', 'metrics': True,
                                    'scan_wait': timedelta(1), 'raw': {'x': 1}, 'timeout': timedelta(seconds=2)}
        model = ConversationalModelOptions(name='m', provider='p')
        if credential._kind != 'capella':
            model.update(endpoint='e', output_token_limit=10, moderation=True, raw={'temperature': 0})
        connection = Connection(_ok(), _ok(handle=_handle()), _ok(), _ok(handle=_handle()), _ok(handle=_handle()),
                                _ok(handle=_handle()))
        conversational = cq(connection)
        conversational.query('q', [HOTEL], model=model, credential=credential, hint='h', execute=False,
                             output=ConversationalOutput.FTS_SQLPP, use_knowledge=True, **controls)
        chat = conversational.begin_chat([HOTEL], model=model, credential=credential, use_knowledge=True,
                                         inactivity_timeout=timedelta(hours=1), timeout=timedelta(seconds=2))
        chat.ask('q', hint='h', execute=False, output=ConversationalOutput.FTS_SQLPP, **controls)
        chat.pause(summarize=True, timeout=timedelta(seconds=2))
        chat.resume(timeout=timedelta(seconds=2))
        chat.end(timeout=timedelta(seconds=2))
        assert connection.called == list(_REQUESTS)
        assert [key for call, sent in zip(connection.called, connection.calls)
                for key in _undeclared({k: v for k, v in sent.items() if k not in _BINDING_KEYS}, _REQUESTS[call],
                                       call)] == []

    def test_each_chat_operation_has_its_own_span_without_the_statement(self) -> None:
        tracer = RecordingTracer()
        connection = Connection(_ok(handle=_handle()), _ok(), _ok(handle=_handle(None)), _ok(handle=_handle()),
                                _ok(handle=_handle()))
        chat = cq(connection, tracer).begin_chat([HOTEL])
        chat.ask('q')
        chat.pause()
        chat.resume()
        chat.end()
        assert [span.name for span in tracer.spans] == [
            'conversational_query_begin_chat', 'conversational_query_ask', 'conversational_query_pause',
            'conversational_query_resume', 'conversational_query_end']
        assert not any('db.query.text' in span.attributes or 'db.statement' in span.attributes
                       for span in tracer.spans)

    @pytest.mark.parametrize('tracer_type, traced', [
        (RecordingTracer, True), (ThresholdRecordingTracer, True), (InertTracer, False), (LegacyRecordingTracer, False),
    ], ids=['request-tracer', 'threshold-logging', 'no-op', 'legacy'])
    def test_a_lifecycle_operation_is_traced_and_metered_under_each_kind_of_tracer(
            self, tracer_type: type[TestTracerType], traced: bool) -> None:
        # As for range scan, a legacy tracer gets no span.  The metrics do not depend on the tracer.
        tracer, meter = tracer_type(), RecordingMeter()
        connection = Connection(_ok(handle=_handle()), _ok(handle=_handle()))
        cq(connection, tracer, meter).begin_chat([HOTEL]).pause()
        ops = [Op.ConversationalQueryBeginChat, Op.ConversationalQueryPause]
        assert [span.name for span in tracer.spans] == ([op.value for op in ops] if traced else [])
        assert all(meter.get_value_recorder_by_op_name(op) is not None for op in ops)
        if traced:
            assert all('wrapper_span_name' in call for call in connection.calls)

    def test_a_failed_lifecycle_operation_ends_its_span_once_with_its_error(self,
                                                                            monkeypatch: pytest.MonkeyPatch) -> None:
        # The status and events each span has when it is ended.
        ends: list[tuple[SpanStatusCode, dict[str, Any]]] = []
        monkeypatch.setattr(RecordingSpan, 'end',
                            lambda span, end_time=None: ends.append((span.status, dict(span.events))))
        chat = cq(Connection(_error()), RecordingTracer()).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
        with pytest.raises(InternalServerFailureException):
            chat.pause()
        # The type only.
        assert ends == [(SpanStatusCode.ERROR,
                         {'exception': {'exception.type': 'couchbase.exceptions.InternalServerFailureException'}})]

    @pytest.mark.parametrize('tracer_type', [RecordingTracer, ThresholdRecordingTracer, InertTracer,
                                             LegacyRecordingTracer])
    def test_a_legacy_parent_span_is_refused_by_a_lifecycle_operation(self,
                                                                      tracer_type: type[TestTracerType]) -> None:
        connection, tracer = Connection(), tracer_type()
        with pytest.raises(InvalidArgumentException, match='RequestSpanProtocol'):
            chat = cq(connection, tracer).attach_chat(ConversationalQueryChatHandle('chat-1', 'n1'))
            chat.pause(parent_span=cast(Any, LegacyRecordingSpan('parent')))
        assert connection.calls == [] and tracer.spans == []
