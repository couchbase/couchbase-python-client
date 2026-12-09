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
from collections.abc import (Callable,
                             Iterable,
                             Mapping)
from datetime import timedelta
from time import perf_counter_ns
from typing import TYPE_CHECKING, Any

from couchbase.conversational_query import (ConversationalKeyspace,
                                            ConversationalModelCredential,
                                            ConversationalOutput,
                                            ConversationalQueryChatHandle)
from couchbase.n1ql import QueryProfile, QueryScanConsistency
from couchbase.options import (ConversationalAskOptions,
                               ConversationalAttachChatOptions,
                               ConversationalBeginChatOptions,
                               ConversationalEndOptions,
                               ConversationalModelOptions,
                               ConversationalPauseOptions,
                               ConversationalQueryOptions,
                               ConversationalResumeOptions)

from run import top_level_pb2 as run_pb
from sdk import workload_pb2 as sdk_pb
from sdk.cluster import conversational_query_pb2 as cq_pb
from shared import basic_pb2 as basic_pb

from .query_commands import QueryCommandResult
from .sdk_commands import (SdkCommand,
                           SdkCommandOptions,
                           SdkCommandResult)

if TYPE_CHECKING:
    from couchbase.cluster import Cluster
    from couchbase.conversational_query import (ConversationalMetaData,
                                                ConversationalQueryChat,
                                                ConversationalResult,
                                                ConversationalTokenUsage)

    from shared import collection_pb2 as collection_pb
    from shared import content_pb2 as content_pb

    from ..telemetry.span_owner import SpanOwner

    ModelOptionsOwner = cq_pb.ConversationalQueryOptions | cq_pb.BeginChatOptions | cq_pb.AttachChatOptions
    StatementOptions = cq_pb.ConversationalQueryOptions | cq_pb.AskOptions
    LifecycleOptions = cq_pb.BeginChatOptions | cq_pb.PauseOptions | cq_pb.ResumeOptions | cq_pb.EndOptions

# Each SDK call returns one of these, which execute_command calls to build the protobuf result if the driver wants it.
Convert = Callable[[], cq_pb.Result]

OUTPUT_MAP = {
    cq_pb.SQLPP: ConversationalOutput.SQLPP,
    cq_pb.FTS_SQLPP: ConversationalOutput.FTS_SQLPP,
    cq_pb.JS_UDF: ConversationalOutput.JS_UDF,
}

SCAN_CONSISTENCY_MAP = {
    basic_pb.REQUEST_PLUS: QueryScanConsistency.REQUEST_PLUS,
    basic_pb.NOT_BOUNDED: QueryScanConsistency.NOT_BOUNDED,
}

# The chats that begin_chat and attach_chat made, by the cluster they were made on and then by the driver's chat_ref.
# An ended chat stays, so the driver can check what the SDK does with it.  Closing a connection
# (ConnectionCache.close()) drops the performer's references to its chats but does not end the chats on the server.
_CHATS: dict[Cluster, dict[str, ConversationalQueryChat]] = {}

_get = SdkCommandOptions.get_simple_option


def forget_chats(cluster: Cluster) -> None:
    _CHATS.pop(cluster, None)


def _register(cluster: Cluster, chat_ref: str, chat: ConversationalQueryChat) -> None:
    _CHATS.setdefault(cluster, {})[chat_ref] = chat


def _json_values(raw: Mapping[str, str]) -> dict[str, Any] | None:
    # The driver sends each value as JSON.
    return {k: json.loads(v) for k, v in raw.items()} or None


def _keyspaces(keyspaces: Iterable[collection_pb.Collection]) -> list[ConversationalKeyspace]:
    return [ConversationalKeyspace(k.bucket_name, k.scope_name, k.collection_name) for k in keyspaces]


def _model(options: ModelOptionsOwner) -> ConversationalModelOptions | None:
    if not options.HasField('model'):
        return None
    model = options.model
    return ConversationalModelOptions(provider=_get(model, 'provider'),
                                      name=_get(model, 'name'),
                                      endpoint=_get(model, 'endpoint'),
                                      output_token_limit=_get(model, 'output_token_limit'),
                                      moderation=_get(model, 'moderation'),
                                      raw=_json_values(model.raw))


def _credential(options: ModelOptionsOwner) -> ConversationalModelCredential | None:
    if not options.HasField('credential'):
        return None
    credential = options.credential
    kind = credential.WhichOneof('credential')
    if kind == 'capella':
        capella = credential.capella
        return ConversationalModelCredential.capella(capella.email, capella.password, capella.organization_id)
    if kind == 'credential_store':
        return ConversationalModelCredential.credential_store(credential.credential_store)
    if kind == 'api_key':
        return ConversationalModelCredential.api_key(credential.api_key)
    raise NotImplementedError(f'Model credential {kind!r} not supported')


def _statement_options(options: StatementOptions, span_owner: SpanOwner | None) -> dict[str, Any]:
    # The options that ConversationalQueryOptions and ConversationalAskOptions share.
    return {
        'hint': _get(options, 'hint'),
        'execute': _get(options, 'execute'),
        'output': OUTPUT_MAP[options.output] if options.HasField('output') else None,
        'scan_consistency': (SCAN_CONSISTENCY_MAP[options.scan_consistency]
                             if options.HasField('scan_consistency') else None),
        'consistent_with': SdkCommandOptions.get_consistent_with(options),
        'scan_wait': (timedelta(milliseconds=options.scan_wait_millis)
                      if options.HasField('scan_wait_millis') else None),
        'use_replica': _get(options, 'use_replica'),
        'client_context_id': _get(options, 'client_context_id'),
        'metrics': _get(options, 'metrics'),
        'profile': QueryProfile(options.profile) if options.HasField('profile') else None,
        'timeout': SdkCommandOptions.get_timeout(options),
        'parent_span': SdkCommandOptions.resolve_parent_span(options, span_owner),
        'raw': _json_values(options.raw_parameters),
    }


def _lifecycle_options(options: LifecycleOptions, span_owner: SpanOwner | None) -> dict[str, Any]:
    return {
        'timeout': SdkCommandOptions.get_timeout(options),
        'parent_span': SdkCommandOptions.resolve_parent_span(options, span_owner),
    }


def _tokens(usage: ConversationalTokenUsage | None) -> cq_pb.TokenUsage | None:
    if usage is None:
        return None
    return cq_pb.TokenUsage(prompt_tokens=usage.prompt_tokens,
                            completion_tokens=usage.completion_tokens,
                            total_tokens=usage.total_tokens)


def _meta_data(meta_data: ConversationalMetaData) -> cq_pb.ConversationalQueryMetaData:
    query = QueryCommandResult.to_query_meta_data(meta_data)
    result = cq_pb.ConversationalQueryMetaData(request_id=query.request_id,
                                               client_context_id=query.client_context_id,
                                               status=query.status,
                                               warnings=query.warnings,
                                               request_tokens=_tokens(meta_data.request_tokens()),
                                               chat_tokens=_tokens(meta_data.chat_tokens()),
                                               generated_statement_executed=meta_data.generated_statement_executed())
    if query.HasField('metrics'):
        result.metrics.CopyFrom(query.metrics)
    if query.HasField('profile'):
        result.profile = query.profile
    processing_time = meta_data.natural_language_processing_time()
    if processing_time is not None:
        result.natural_language_processing_time.FromTimedelta(processing_time)
    return result


def _read(result: ConversationalResult, content_as: content_pb.ContentAs) -> Convert:
    # Reads every row, as ordinary Query does, so an error in a later row is raised by the timed call.  The
    # statement is known before the rows are read, and the metadata only after.
    statement = result.generated_statement()
    rows = list(result.rows())
    meta_data = result.metadata()

    def convert() -> cq_pb.Result:
        if meta_data is None:
            raise RuntimeError('The result has no metadata once its rows have been read.')
        content = [SdkCommandResult.to_content(row, content_as) for row in rows]
        return cq_pb.Result(query_result=cq_pb.ConversationalQueryResult(generated_statement=statement,
                                                                         content=content,
                                                                         meta_data=_meta_data(meta_data)))
    return convert


def _lifecycle(meta_data: ConversationalMetaData) -> Convert:
    return lambda: cq_pb.Result(meta_data=_meta_data(meta_data))


def _handle(handle: ConversationalQueryChatHandle) -> Convert:
    return lambda: cq_pb.Result(handle_json=handle.to_json())


class ConversationalQueryCommand(SdkCommand):
    """Runs one cluster.conversational_query() command.

    set_options builds the options and picks the SDK call.  execute_command times the call, which reads the whole
    result, and builds the protobuf result only if the driver asked for it, as QueryCommand does.  An exception from
    the call or the conversion is returned as the command's result.
    """

    _call: Callable[[], Convert]

    def __init__(self, **kwargs: Any) -> None:
        self._cluster: Cluster = kwargs['cluster']
        self._command: cq_pb.Command = kwargs['command']
        self._initiated = kwargs['initiated']
        self._return_result: bool = kwargs['return_result']
        self._span_owner: SpanOwner | None = kwargs.get('span_owner')

    def set_options(self) -> None:
        command = self._command
        kind = command.WhichOneof('command')
        if kind == 'query':
            self._call = self._query(command.query)
        elif kind == 'begin_chat':
            self._call = self._begin_chat(command.begin_chat)
        elif kind == 'attach_chat':
            self._call = self._attach_chat(command.attach_chat)
        elif kind == 'chat':
            self._call = self._chat(command.chat)
        else:
            raise NotImplementedError(f'Conversational Query command {kind!r} not supported')

    def execute_command(self) -> run_pb.Result:
        try:
            start = perf_counter_ns()
            convert = self._call()
            end = perf_counter_ns()
            if self._return_result:
                sdk_result = sdk_pb.Result(conversational_query_result=convert())
            else:
                sdk_result = sdk_pb.Result(success=True)
            return run_pb.Result(sdk=sdk_result, elapsedNanos=(end - start), initiated=self._initiated)
        except Exception as e:
            sdk_result = sdk_pb.Result(exception=SdkCommandResult.to_exception(e))
            return run_pb.Result(sdk=sdk_result, initiated=self._initiated)

    @staticmethod
    def create_command(**kwargs: Any) -> ConversationalQueryCommand:
        command = ConversationalQueryCommand(**kwargs)
        command.set_options()
        return command

    def _query(self, query: cq_pb.Query) -> Callable[[], Convert]:
        options: ConversationalQueryOptions | None = None
        if query.HasField('options'):
            raw = query.options
            options = ConversationalQueryOptions(model=_model(raw),
                                                 credential=_credential(raw),
                                                 use_knowledge=_get(raw, 'use_knowledge'),
                                                 **_statement_options(raw, self._span_owner))
        keyspaces = _keyspaces(query.keyspaces)

        def call() -> Convert:
            return _read(self._cluster.conversational_query().query(query.prompt, keyspaces, options),
                         query.content_as)
        return call

    def _begin_chat(self, begin: cq_pb.BeginChat) -> Callable[[], Convert]:
        options: ConversationalBeginChatOptions | None = None
        if begin.HasField('options'):
            raw = begin.options
            inactivity_timeout = (timedelta(milliseconds=raw.inactivity_timeout_millis)
                                  if raw.HasField('inactivity_timeout_millis') else None)
            options = ConversationalBeginChatOptions(model=_model(raw),
                                                     credential=_credential(raw),
                                                     inactivity_timeout=inactivity_timeout,
                                                     use_knowledge=_get(raw, 'use_knowledge'),
                                                     **_lifecycle_options(raw, self._span_owner))
        keyspaces = _keyspaces(begin.keyspaces)

        def call() -> Convert:
            chat = self._cluster.conversational_query().begin_chat(keyspaces, options)
            _register(self._cluster, begin.chat_ref, chat)
            return _handle(chat.handle())
        return call

    def _attach_chat(self, attach: cq_pb.AttachChat) -> Callable[[], Convert]:
        options: ConversationalAttachChatOptions | None = None
        if attach.HasField('options'):
            options = ConversationalAttachChatOptions(model=_model(attach.options),
                                                      credential=_credential(attach.options))

        def call() -> Convert:
            # Reading the handle is part of the call, since the SDK rejects a malformed one.
            handle = ConversationalQueryChatHandle.from_json(attach.handle_json)
            chat = self._cluster.conversational_query().attach_chat(handle, options)
            _register(self._cluster, attach.chat_ref, chat)
            return _handle(chat.handle())
        return call

    def _chat(self, command: cq_pb.ChatCommand) -> Callable[[], Convert]:
        chat = _CHATS.get(self._cluster, {}).get(command.chat_ref)
        if chat is None:
            raise ValueError(f'No chat has chat_ref {command.chat_ref}')

        op = command.WhichOneof('command')
        if op == 'ask':
            return self._ask(chat, command.ask)
        if op == 'pause':
            pause_options: ConversationalPauseOptions | None = None
            if command.pause.HasField('options'):
                raw = command.pause.options
                pause_options = ConversationalPauseOptions(summarize=_get(raw, 'summarize'),
                                                           **_lifecycle_options(raw, self._span_owner))
            return lambda: _lifecycle(chat.pause(pause_options))
        if op == 'resume':
            resume_options: ConversationalResumeOptions | None = None
            if command.resume.HasField('options'):
                resume_options = ConversationalResumeOptions(**_lifecycle_options(command.resume.options,
                                                                                  self._span_owner))
            return lambda: _lifecycle(chat.resume(resume_options))
        if op == 'end':
            end_options: ConversationalEndOptions | None = None
            if command.end.HasField('options'):
                end_options = ConversationalEndOptions(**_lifecycle_options(command.end.options, self._span_owner))
            return lambda: _lifecycle(chat.end(end_options))
        if op == 'handle':
            return lambda: _handle(chat.handle())
        raise NotImplementedError(f'Conversational Query chat command {op!r} not supported')

    def _ask(self, chat: ConversationalQueryChat, ask: cq_pb.Ask) -> Callable[[], Convert]:
        options: ConversationalAskOptions | None = None
        if ask.HasField('options'):
            options = ConversationalAskOptions(**_statement_options(ask.options, self._span_owner))
        return lambda: _read(chat.ask(ask.prompt, options), ask.content_as)
