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

"""Classic's Conversational Query (SDK-RFC 86): what each operation hands the core, and what it raises.

The core encodes each operation as a Query request, routes a chat's requests to the node that holds it, and maps
Query's Conversational Query errors.  What is left here is what the core leaves to its caller: the checks RFC 86
wants before anything is sent, the model and credential a chat keeps, and the decoding of rows and metadata.  A
one-shot query and an ask stream their rows through the row-stream bridge that Query uses; a lifecycle operation
has no rows and completes once, as a management operation does.

The blocking impls are here, and acouchbase's are in its classic package.  Both build on the bases here and
differ only in how they send.
"""

from __future__ import annotations

import contextlib
import dataclasses
import json
import math
from collections.abc import (Callable,
                             Iterable,
                             Mapping)
from datetime import timedelta
from typing import (TYPE_CHECKING,
                    Any,
                    Literal,
                    NamedTuple,
                    cast)

from couchbase.common._observability import (LegacySpanProtocol,
                                             NoOpTracer,
                                             ObservableRequestHandler,
                                             RequestSpanProtocol,
                                             WrappedTracer)
from couchbase.common._operations import Op
from couchbase.common._option_diagnostics import OptionsBlock, check_options
from couchbase.common._option_spec import _PROMPT_QUERY_KEYS, RAW
from couchbase.common._streaming import RowIterator
from couchbase.common._transforms import to_milliseconds
from couchbase.common.conversational_query import (ConversationalKeyspace,
                                                   ConversationalMetaData,
                                                   ConversationalModelCredential,
                                                   ConversationalOutput,
                                                   ConversationalQueryChatHandle,
                                                   ConversationalTokenUsage,
                                                   _ConversationalQueryRecord)
from couchbase.common.exceptions import InternalSDKException, InvalidArgumentException
from couchbase.common.option_enums import OptionValidationMode
from couchbase.common.protocol import CouchbaseProtocol
from couchbase.conversational_query import ConversationalResult
from couchbase.protocol.classic._error_mapping import ErrorMapper
from couchbase.protocol.classic._metadata import _query_metadata_from_core
from couchbase.protocol.classic._n1ql import N1QLQuery
from couchbase.protocol.classic._pycbc_core import pycbc_exception as PycbcCoreException
from couchbase.protocol.classic._streaming import ClassicStreamingExecutor, ClassicStreamSpec
from couchbase.protocol.classic._wire import forward_args

if TYPE_CHECKING:
    from collections.abc import Iterator

    from acouchbase.protocol.classic._cluster_impl import AsyncClusterImpl
    from couchbase.common._observability.handler import OpAttributeOptions
    from couchbase.common._observability.observability_types import TracerProtocol
    from couchbase.common.options import (ConversationalAskOptions,
                                          ConversationalAttachChatOptions,
                                          ConversationalBeginChatOptions,
                                          ConversationalEndOptions,
                                          ConversationalPauseOptions,
                                          ConversationalQueryOptions,
                                          ConversationalResumeOptions)
    from couchbase.protocol.classic._cluster_impl import ClusterImpl
    from couchbase.protocol.classic._pycbc_core import (pycbc_connection,
                                                        pycbc_exception,
                                                        pycbc_query_stream)
    from couchbase.protocol.classic._pycbc_core.binding_cpp_types import (CppApiKeyCredential,
                                                                          CppCapellaCredential,
                                                                          CppChatHandle,
                                                                          CppCredentialStoreCredential,
                                                                          CppKeyspace,
                                                                          CppLifecycleControls,
                                                                          CppLifecycleResult,
                                                                          CppModelInputs,
                                                                          CppModelOptions,
                                                                          CppOneShotRequest,
                                                                          CppQueryMetaData,
                                                                          CppResponseFields,
                                                                          CppTokenUsage)
    from couchbase.serializer import Serializer

    class _LifecycleResult(CppLifecycleResult, total=False):
        # Added by the binding when the operation failed.
        error: pycbc_exception


class ConversationalQueryBlock(OptionsBlock, protocol=CouchbaseProtocol.CLASSIC):
    AttachChat = 'ConversationalAttachChatOptions'
    BeginChat = 'ConversationalBeginChatOptions'
    ChatAsk = 'ConversationalAskOptions'
    ChatEnd = 'ConversationalEndOptions'
    ChatPause = 'ConversationalPauseOptions'
    ChatResume = 'ConversationalResumeOptions'
    Model = 'ConversationalModelOptions'
    Query = 'ConversationalQueryOptions'


# The ordinary Query options a request takes from its operation's options.
_QUERY_KEYS = tuple(spec.key for spec in _PROMPT_QUERY_KEYS if spec is not RAW)
_ModelKey = Literal['provider', 'name', 'endpoint', 'output_token_limit', 'moderation']
_MODEL_KEYS: tuple[_ModelKey, ...] = ('provider', 'name', 'endpoint', 'output_token_limit', 'moderation')
# The type of each option the SDK reads itself, the model's included.  The other Query controls get Query's usual
# handling.
_TYPES: dict[str, type] = {
    'model': Mapping, 'credential': ConversationalModelCredential, 'hint': str, 'execute': bool,
    'output': ConversationalOutput, 'use_knowledge': bool, 'inactivity_timeout': timedelta, 'summarize': bool,
    'timeout': timedelta, 'raw': Mapping, 'provider': str, 'name': str, 'endpoint': str, 'output_token_limit': int,
    'moderation': bool,
}


def _checked(opts: Mapping[str, Any]) -> None:
    wrong = [key for key, value in opts.items()
             if (kind := _TYPES.get(key)) is not None and value is not None
             # A bool is an int to isinstance, but not to Query.
             and (not isinstance(value, kind) or kind is int and isinstance(value, bool))]
    if wrong:
        raise InvalidArgumentException(f'{wrong[0]} must be of type {_TYPES[wrong[0]].__name__}.')


def _encoded_raw(raw: Mapping[str, Any], what: str) -> dict[str, bytes]:
    """Each value of ``raw`` as the JSON the core takes, refusing NaN and infinity, which the core cannot parse.
    Encoding is also the copy: changing a nested value afterwards does not change what is sent.
    """
    if not all(isinstance(key, str) for key in raw):
        raise InvalidArgumentException(f'The keys of {what} must be strings.')
    try:
        return {key: json.dumps(value, allow_nan=False).encode('utf-8') for key, value in raw.items()}
    except (TypeError, ValueError) as ex:
        raise InvalidArgumentException(f'{what} cannot be sent as JSON: {ex}') from None


def model_params(model: Mapping[str, Any] | None,
                 credential: ConversationalModelCredential | None,
                 mode: OptionValidationMode | None) -> dict[str, CppModelInputs]:
    """The binding's ``model`` argument, holding the model options and the credential, checked as RFC 86 requires
    before a query or BEGIN is sent and before an attached chat is returned.  The core checks them too, but only when
    it encodes a request that carries them, and BEGIN and attach carry none.
    """
    model = model or {}
    check_options(ConversationalQueryBlock.Model, model, mode, protocol=CouchbaseProtocol.CLASSIC)
    _checked(model)
    # The core takes an unsigned 64-bit count.
    limit = model.get('output_token_limit')
    if limit is not None and not 0 <= limit < 2**64:
        raise InvalidArgumentException('output_token_limit must be between 0 and 2**64 - 1.')
    # The core refuses an empty key too, but only once a request carries the model, which for a chat is its first
    # ask.
    if any(key in (model.get('raw') or {}) for key in ('', 'cred_id', 'api_key')):
        raise InvalidArgumentException('ConversationalModelOptions.raw cannot hold an empty key, cred_id or '
                                       'api_key; pass a credential as a ConversationalModelCredential.')
    if credential is not None and credential._kind == 'capella':
        unsupported = [key for key in ('endpoint', 'output_token_limit', 'moderation') if model.get(key) is not None]
        unsupported += ['raw'] if model.get('raw') else []
        if unsupported:
            raise InvalidArgumentException('A Capella credential cannot be used with {} in '
                                           'ConversationalModelOptions.'.format(', '.join(unsupported)))
    inputs: CppModelInputs = {}
    options = _model_options(model)
    if options:
        inputs['model'] = options
    if credential is not None:
        inputs['credential'] = _credential(credential)
    return {'model': inputs} if inputs else {}


def _model_options(model: Mapping[str, Any]) -> CppModelOptions:
    options: CppModelOptions = {}
    for key in _MODEL_KEYS:
        if model.get(key) is not None:
            options[key] = model[key]
    if model.get('raw'):
        options['raw'] = _encoded_raw(model['raw'], 'ConversationalModelOptions.raw')
    return options


def _credential(credential: ConversationalModelCredential
                ) -> CppCapellaCredential | CppCredentialStoreCredential | CppApiKeyCredential:
    fields = credential._fields
    if credential._kind == 'capella':
        return {'kind': 'capella', 'email': fields['email'], 'password': fields['password'],
                'organization_id': fields['organization_id']}
    if credential._kind == 'credential_store':
        return {'kind': 'credential_store', 'name': fields['credential_name']}
    return {'kind': 'api_key', 'key': fields['key']}


def _prompt(prompt: str) -> str:
    if not isinstance(prompt, str) or not prompt:
        raise InvalidArgumentException('The prompt must be a non-empty string.')
    return prompt


def _keyspaces(keyspaces: Iterable[ConversationalKeyspace]) -> list[CppKeyspace]:
    # The names go as they are; the core quotes each one for Query (encoding.cxx, keyspace_path).
    items: list[Any] = list(keyspaces) if isinstance(keyspaces, Iterable) else []
    if not items or not all(isinstance(k, ConversationalKeyspace) for k in items):
        raise InvalidArgumentException('keyspaces must be one or more ConversationalKeyspaces; name a Collection '
                                       'with ConversationalKeyspace.from_collection.')
    return [{'bucket': k.bucket_name, 'scope': k.scope_name, 'collection': k.collection_name} for k in items]


def _prompt_options(opts: dict[str, Any]) -> CppOneShotRequest:
    params: CppOneShotRequest = {}
    if opts.get('hint') is not None:
        params['hint'] = opts['hint']
    if opts.get('execute') is not None:
        params['execute'] = opts['execute']
    if opts.get('output') is not None:
        # The core's enum names: SQLPP is sqlpp.
        params['output_kind'] = opts['output'].name.lower()
    return params


def _controls(opts: dict[str, Any]) -> dict[str, Any]:
    """The ordinary Query controls, under ``controls``.  The parent span stays at the top, where the executor takes
    it to start the operation's span.
    """
    try:
        query = N1QLQuery.create_query_object('', **{key: opts[key] for key in _QUERY_KEYS if key in opts})
    except TypeError as ex:
        # Query refuses an empty MutationState, and consistent_with with another scan_consistency, this way.
        raise InvalidArgumentException(str(ex)) from None
    controls = {key: value for key, value in query.params.items() if key not in ('statement', 'parent_span')}
    if opts.get('raw'):
        controls['raw'] = _encoded_raw(opts['raw'], 'raw')
    params: dict[str, Any] = {'controls': controls}
    if 'parent_span' in query.params:
        params['parent_span'] = query.params['parent_span']
    return params


def _lifecycle_controls(opts: dict[str, Any]) -> dict[str, Any]:
    """As ``_controls``, but with only the timeout, the one control a lifecycle operation takes."""
    controls: CppLifecycleControls = {}
    # As N1QLQuery.timeout: a zero timeout is left out.
    if opts.get('timeout'):
        controls['timeout'] = to_milliseconds(opts['timeout'])
    params: dict[str, Any] = {'controls': controls}
    if 'parent_span' in opts:
        params['parent_span'] = opts['parent_span']
    return params


def _tokens(value: CppTokenUsage | None) -> ConversationalTokenUsage | None:
    if value is None:
        return None
    return ConversationalTokenUsage(value.get('prompt_tokens'), value.get('completion_tokens'),
                                    value.get('total_tokens'))


def _read(metadata: CppQueryMetaData | None, response_fields: CppResponseFields | None) -> ConversationalMetaData:
    """A response's metadata, with the fields the core read from it that Query metadata does not carry."""
    record = _query_metadata_from_core(metadata)
    if record is None:
        raise InternalSDKException('The Query response had no metadata.')
    fields: CppResponseFields = response_fields or {}
    nanoseconds = fields.get('natural_language_processing_time')
    conversational = _ConversationalQueryRecord(
        request_tokens=_tokens(fields.get('request_tokens')),
        chat_tokens=_tokens(fields.get('chat_tokens')),
        natural_language_processing_time=None if nanoseconds is None else timedelta(microseconds=nanoseconds / 1000),
        generated_statement_executed=fields.get('generated_statement_executed'))
    return ConversationalMetaData(record, conversational)


@contextlib.contextmanager
def _first_response(finalize: Callable[[BaseException], None]) -> Iterator[None]:
    """The caller owns the submitted request until it hands back the result.  A caller giving up (Ctrl-C, a
    timeout of its own) or an early error ends the request here, so the Python side is freed and the span ends
    with the error.  The server is not told: the core cannot yet cancel a request it has not handed over.
    """
    try:
        yield
    except BaseException as ex:
        finalize(ex)
        raise


def _check_first_item(first: Any) -> None:
    if isinstance(first, PycbcCoreException):
        raise ErrorMapper.build_exception(first)
    if first is None:
        # Only a cancel without an error ends a row stream with nothing (a closing connection hands out an
        # error), and this is not an empty result.
        raise InternalSDKException('The request ended before Query answered.')


class Request(NamedTuple):
    """One operation's binding call: the operation and its arguments."""
    op: Op
    params: dict[str, Any]


class _ConversationalStreamSpec(ClassicStreamSpec[Any, Any]):
    """One Conversational Query operation, whose final item also carries the fields Query metadata does not.

    The core maps its errors, including RFC 86's (a timeout Query reports, 1080, is ambiguous for a chat operation;
    CXXCBC-1172).  The CQ exception tests depend on that, so rerun them when the core pin moves.
    """

    def __init__(self, request: Request, serializer: Serializer) -> None:
        self._request = request
        self._serializer = serializer

    def binding_call(self, connection: pycbc_connection) -> Callable[..., Any]:
        # Unused: a query and an ask always stream their rows.
        raise InternalSDKException('A Conversational Query request streams its rows.')

    def row_stream_binding_call(self, connection: pycbc_connection) -> Callable[..., pycbc_query_stream] | None:
        return getattr(connection, f'pycbc_{self._request.op.value}')

    def binding_kwargs(self) -> dict[str, Any]:
        return dict(self._request.params)

    def span_attributes(self, kwargs: dict[str, Any]) -> OpAttributeOptions:
        # The prompt is not recorded.
        return {}

    def decode_row(self, row: Any) -> Any:
        return self._serializer.deserialize(row)

    def decode_final_metadata(self, raw_result: dict[str, Any]) -> Any:
        return _read(raw_result.get('metadata'), raw_result.get('response_fields'))


class ConversationalQueryBase:
    """What the blocking and the asyncio impl share: the request each operation sends, and the connection."""

    def __init__(self, cluster: ClusterImpl | AsyncClusterImpl) -> None:
        self._adapter = cluster.client_adapter
        instruments = cluster.observability_instruments
        if instruments.tracer.is_legacy:
            # Conversational Query supports only the RequestTracer APIs, as range scan does, so a legacy tracer gets
            # no span for it.  Its metrics are unaffected.
            no_op = WrappedTracer(cast('TracerProtocol', NoOpTracer()), False)
            instruments = dataclasses.replace(instruments, tracer=no_op, _cached_noop_tracer_impl=None)
        self._instruments = instruments
        self._serializer = cluster.default_serializer
        self._query_timeout = cluster.streaming_timeouts['query_timeout']
        self.mode = cluster.cluster_settings.option_validation

    def _query(self,
               prompt: str,
               keyspaces: Iterable[ConversationalKeyspace],
               options: ConversationalQueryOptions | None,
               kwargs: dict[str, Any]) -> Request:
        opts = self._options(kwargs, options, ConversationalQueryBlock.Query)
        params = {**_controls(opts), **model_params(opts.get('model'), opts.get('credential'), self.mode),
                  **_prompt_options(opts), 'prompt': _prompt(prompt), 'keyspaces': _keyspaces(keyspaces)}
        if opts.get('use_knowledge') is not None:
            params['use_knowledge'] = opts['use_knowledge']
        return Request(Op.ConversationalQuery, params)

    def _begin_chat(self,
                    keyspaces: Iterable[ConversationalKeyspace],
                    options: ConversationalBeginChatOptions | None,
                    kwargs: dict[str, Any]) -> tuple[Request, dict[str, Any]]:
        """BEGIN, and the model parameters the chat keeps."""
        opts = self._options(kwargs, options, ConversationalQueryBlock.BeginChat)
        model = model_params(opts.get('model'), opts.get('credential'), self.mode)
        params = {**_lifecycle_controls(opts), 'keyspaces': _keyspaces(keyspaces)}
        if opts.get('use_knowledge') is not None:
            params['use_knowledge'] = opts['use_knowledge']
        inactivity = opts.get('inactivity_timeout')
        if inactivity is not None:
            # The core sends whole seconds, rounded up, but does not refuse a value that is not positive.
            if inactivity <= timedelta(0):
                raise InvalidArgumentException('inactivity_timeout must be positive.')
            params['inactivity_timeout'] = math.ceil(inactivity / timedelta(milliseconds=1))
        return Request(Op.ConversationalQueryBeginChat, params), model

    def _attach_chat(self,
                     handle: ConversationalQueryChatHandle,
                     options: ConversationalAttachChatOptions | None,
                     kwargs: dict[str, Any]) -> tuple[str, str | None, dict[str, Any]]:
        """The chat id, retained owner and model parameters of the chat ``handle`` continues."""
        opts = self._options(kwargs, options, ConversationalQueryBlock.AttachChat)
        if not isinstance(handle, ConversationalQueryChatHandle):
            raise InvalidArgumentException('handle must be a ConversationalQueryChatHandle.')
        return handle._chat_id, handle._owner, model_params(opts.get('model'), opts.get('credential'), self.mode)

    def _options(self,
                 kwargs: dict[str, Any],
                 options: dict[str, Any] | None,
                 block: ConversationalQueryBlock) -> dict[str, Any]:
        """An operation's options, as its class declares them, checked before anything is sent."""
        opts = forward_args(kwargs, options, block=block, mode=self.mode)
        _checked(opts)
        if opts.get('timeout', timedelta(0)) < timedelta(0):
            raise InvalidArgumentException('timeout cannot be negative.')
        # No legacy tracing, as for range scan.
        parent_span = opts.get('parent_span')
        if parent_span is not None and (isinstance(parent_span, LegacySpanProtocol)
                                        or not isinstance(parent_span, RequestSpanProtocol)):
            raise InvalidArgumentException('parent_span must implement RequestSpanProtocol '
                                           '(e.g. use couchbase.observability.tracing.RequestSpan)')
        return opts

    def _lifecycle_kwargs(self, request: Request, obs: ObservableRequestHandler) -> dict[str, Any]:
        """A lifecycle operation's binding arguments, with its span started, as a management operation's."""
        kwargs = dict(request.params)
        obs.create_http_span(parent_span=kwargs.pop('parent_span', None))
        kwargs['wrapper_span_name'] = obs.wrapper_span_name
        return kwargs

    @staticmethod
    def _finish(op: Op,
                ret: Any,
                on_result: Callable[[Op, _LifecycleResult], None] | None) -> _LifecycleResult:
        """The lifecycle result, after ``on_result`` has seen it; its error raised, if it has one."""
        if isinstance(ret, PycbcCoreException):
            # The binding could not build the result.
            raise ErrorMapper.build_exception(ret)
        raw: _LifecycleResult = ret.raw_result
        if on_result is not None:
            on_result(op, raw)
        if 'error' in raw:
            raise ErrorMapper.build_exception(raw['error'])
        return raw

    @staticmethod
    def _end_span(obs: ObservableRequestHandler, ret: Any, exc: BaseException | None) -> None:
        """End a lifecycle operation's span and meter once, with its error.  The span goes first, as in ``__exit__``:
        the core span gives the cluster labels the meter reads.
        """
        core_span = getattr(ret, 'core_span', None)
        if core_span is None:
            # The binding raised or could not build the result.
            obs.__exit__(type(exc) if exc is not None else None, exc, None)
        else:
            obs.process_core_span(core_span, exc_val=exc)
            obs.process_meter_end(exc)

    def _spec(self, request: Request) -> _ConversationalStreamSpec:
        return _ConversationalStreamSpec(request, self._serializer)

    def _connection(self) -> pycbc_connection:
        self._adapter._ensure_not_closed()
        self._adapter._ensure_connected()
        return self._adapter.connection


class ChatBase:
    """One chat's client state: its id, the node the core routes its requests to, and the model inputs it was
    given.  The owner is taken from each lifecycle result, errors included, because the core's next handle already
    applies RFC 86's owner rules.  A reply the caller never sees (it gave up waiting) is not taken; RFC 86 accepts
    that this leaves the owner stale.  A successful END closes the chat; a failed one leaves it open.
    """

    def __init__(self, cq: ConversationalQueryBase, chat_id: str, owner: str | None, model: dict[str, Any]) -> None:
        self._cq = cq
        self._chat_id = chat_id
        self._owner = owner
        self._model = model
        self._closed = False

    def handle(self) -> ConversationalQueryChatHandle:
        self._ensure_open()
        return ConversationalQueryChatHandle(self._chat_id, self._owner)

    def _ask(self, prompt: str, options: ConversationalAskOptions | None, kwargs: dict[str, Any]) -> Request:
        opts = self._cq._options(kwargs, options, ConversationalQueryBlock.ChatAsk)
        self._ensure_open()
        return Request(Op.ConversationalQueryAsk, {**_controls(opts), **self._model, **_prompt_options(opts),
                                                   **self._chat(), 'prompt': _prompt(prompt)})

    def _pause(self, options: ConversationalPauseOptions | None, kwargs: dict[str, Any]) -> Request:
        opts = self._cq._options(kwargs, options, ConversationalQueryBlock.ChatPause)
        self._ensure_open()
        params = {**_lifecycle_controls(opts), **self._model, **self._chat()}
        if opts.get('summarize') is not None:
            params['summarize'] = opts['summarize']
        return Request(Op.ConversationalQueryPause, params)

    def _resume(self, options: ConversationalResumeOptions | None, kwargs: dict[str, Any]) -> Request:
        opts = self._cq._options(kwargs, options, ConversationalQueryBlock.ChatResume)
        self._ensure_open()
        return Request(Op.ConversationalQueryResume, {**_lifecycle_controls(opts), **self._chat()})

    def _end(self, options: ConversationalEndOptions | None, kwargs: dict[str, Any]) -> Request:
        opts = self._cq._options(kwargs, options, ConversationalQueryBlock.ChatEnd)
        self._ensure_open()
        return Request(Op.ConversationalQueryEnd, {**_lifecycle_controls(opts), **self._chat()})

    def _chat(self) -> dict[str, CppChatHandle]:
        return {'handle': {'chat_id': self._chat_id, 'owner': self._owner}}

    def _adopt(self, op: Op, raw: _LifecycleResult) -> None:
        self._owner = raw['next_handle'].get('owner')
        if op is Op.ConversationalQueryEnd and 'error' not in raw:
            self._closed = True

    def _ensure_open(self) -> None:
        if self._closed:
            raise InvalidArgumentException('The chat has ended.')


class ConversationalQueryImpl(ConversationalQueryBase):

    def query(self,
              prompt: str,
              keyspaces: Iterable[ConversationalKeyspace],
              options: ConversationalQueryOptions | None = None,
              **kwargs: Any) -> ConversationalResult:
        return self.stream(self._query(prompt, keyspaces, options, kwargs))

    def begin_chat(self,
                   keyspaces: Iterable[ConversationalKeyspace],
                   options: ConversationalBeginChatOptions | None = None,
                   **kwargs: Any) -> ChatImpl:
        request, model = self._begin_chat(keyspaces, options, kwargs)
        handle = self.send(request, None)['next_handle']
        return ChatImpl(self, handle['chat_id'], handle.get('owner'), model)

    def attach_chat(self,
                    handle: ConversationalQueryChatHandle,
                    options: ConversationalAttachChatOptions | None = None,
                    **kwargs: Any) -> ChatImpl:
        return ChatImpl(self, *self._attach_chat(handle, options, kwargs))

    def send(self, request: Request, on_result: Callable[[Op, _LifecycleResult], None] | None) -> _LifecycleResult:
        """A lifecycle operation's result."""
        obs = ObservableRequestHandler(request.op, self._instruments)
        ret: Any = None
        exc: BaseException | None = None
        try:
            kwargs = self._lifecycle_kwargs(request, obs)
            ret = getattr(self._connection(), f'pycbc_{request.op.value}')(**kwargs)
            return self._finish(request.op, ret, on_result)
        except BaseException as ex:
            exc = ex
            raise
        finally:
            self._end_span(obs, ret, exc)

    def stream(self, request: Request) -> ConversationalResult:
        """A query or an ask, returned at its first row, or at its end if it has none.  So an error before the
        rows is raised here, and the generated statement is known.

        This adds no wait of its own with the current core, which hands a stream over only when its first row
        starts, so the head is never available earlier.  That is the core's behaviour, not a protocol guarantee;
        a core that hands it over when ``results`` opens would let this return sooner.
        """
        executor = self._executor(request)
        rows: RowIterator[Any, ConversationalMetaData] = RowIterator(executor)
        rows.start()
        with _first_response(executor.finalize):
            _check_first_item(executor.peek())
            return ConversationalResult(rows, (executor.head() or {}).get('generated_statement'))

    def _executor(self, request: Request) -> ClassicStreamingExecutor[Any, Any]:
        return ClassicStreamingExecutor(self._connection(), self._spec(request),
                                        obs_handler=ObservableRequestHandler(request.op, self._instruments),
                                        streaming_timeout=self._query_timeout)


class ChatImpl(ChatBase):
    _cq: ConversationalQueryImpl

    def ask(self, prompt: str, options: ConversationalAskOptions | None = None, **kwargs: Any) -> ConversationalResult:
        return self._cq.stream(self._ask(prompt, options, kwargs))

    def pause(self, options: ConversationalPauseOptions | None = None, **kwargs: Any) -> ConversationalMetaData:
        raw = self._cq.send(self._pause(options, kwargs), self._adopt)
        return _read(raw.get('meta'), raw.get('fields'))

    def resume(self, options: ConversationalResumeOptions | None = None, **kwargs: Any) -> ConversationalMetaData:
        raw = self._cq.send(self._resume(options, kwargs), self._adopt)
        return _read(raw.get('meta'), raw.get('fields'))

    def end(self, options: ConversationalEndOptions | None = None, **kwargs: Any) -> ConversationalMetaData:
        raw = self._cq.send(self._end(options, kwargs), self._adopt)
        return _read(raw.get('meta'), raw.get('fields'))
