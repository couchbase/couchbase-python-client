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
import logging
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator
from datetime import timedelta
from functools import wraps
from time import perf_counter_ns
from typing import (TYPE_CHECKING,
                    Any,
                    Concatenate,
                    ParamSpec,
                    TypeVar,
                    cast)

from google.protobuf import timestamp_pb2 as timestamp_pb

from couchbase.durability import DurabilityLevel
from couchbase.exceptions import (AmbiguousTimeoutException,
                                  AuthenticationException,
                                  BucketAlreadyExistsException,
                                  BucketDoesNotExistException,
                                  BucketNotFlushableException,
                                  BucketNotFoundException,
                                  CasMismatchException,
                                  CollectionAlreadyExistsException,
                                  CollectionNotFoundException,
                                  ConversationalChatCurrentlyUnavailableException,
                                  CouchbaseException,
                                  DeltaInvalidException,
                                  DocumentExistsException,
                                  DocumentLockedException,
                                  DocumentNotFoundException,
                                  DocumentNotFoundOnReplicaException,
                                  DocumentNotJsonException,
                                  DocumentNotLockedException,
                                  DocumentTooDeepException,
                                  DocumentUnretrievableException,
                                  DurabilityImpossibleException,
                                  DurabilityInvalidLevelException,
                                  DurabilitySyncWriteAmbiguousException,
                                  DurabilitySyncWriteInProgressException,
                                  ErrorContext,
                                  FeatureUnavailableException,
                                  GroupNotFoundException,
                                  InternalServerFailureException,
                                  InvalidArgumentException,
                                  InvalidValueException,
                                  NumberTooBigException,
                                  ParsingFailedException,
                                  PathExistsException,
                                  PathInvalidException,
                                  PathMismatchException,
                                  PathNotFoundException,
                                  PathTooBigException,
                                  PathTooDeepException,
                                  QueryIndexAlreadyExistsException,
                                  QueryIndexNotFoundException,
                                  QuotaLimitedException,
                                  RateLimitedException,
                                  ReplicaIndexCurrentlyUnavailableException,
                                  ReplicaIndexOutOfBoundsException,
                                  RequestCanceledException,
                                  ScopeAlreadyExistsException,
                                  ScopeNotFoundException,
                                  SearchIndexNotFoundException,
                                  ServiceUnavailableException,
                                  TemporaryFailException,
                                  TimeoutException,
                                  UnAmbiguousTimeoutException,
                                  UnsupportedOperation,
                                  UserNotFoundException,
                                  ValueTooDeepException,
                                  WatchQueryIndexTimeoutException)
from couchbase.mutation_state import MutationState
from couchbase.result import GetResult, MutationToken
from couchbase.transcoder import (JSONTranscoder,
                                  LegacyTranscoder,
                                  RawBinaryTranscoder,
                                  RawJSONTranscoder,
                                  RawStringTranscoder,
                                  Transcoder)

from run import top_level_pb2 as run_pb
from sdk import workload_pb2 as sdk_pb
from shared import basic_pb2 as basic_pb
from shared import content_pb2 as content_pb
from shared import exceptions_pb2 as exceptions_pb
from streams import top_level_pb2 as streams_pb

if TYPE_CHECKING:
    from couchbase.observability.tracing import RequestSpan

    from ..telemetry.span_owner import SpanOwner

P = ParamSpec('P')
C = TypeVar('C', bound='SdkCommand')

logger = logging.getLogger(__name__)


def _identity(value: Any) -> Any:
    return value


DURABILITY_LEVEL_MAP = {
    basic_pb.Durability.NONE: DurabilityLevel.NONE,
    basic_pb.Durability.MAJORITY: DurabilityLevel.MAJORITY,
    basic_pb.Durability.MAJORITY_AND_PERSIST_TO_ACTIVE: DurabilityLevel.MAJORITY_AND_PERSIST_TO_ACTIVE,
    basic_pb.Durability.PERSIST_TO_MAJORITY: DurabilityLevel.PERSIST_TO_MAJORITY
}

TRANSCODER_MAP: dict[str, Transcoder] = {
    'legacy': LegacyTranscoder(),
    'json': JSONTranscoder(),
    'raw_json': RawJSONTranscoder(),
    'raw_string': RawStringTranscoder(),
    'raw_binary': RawBinaryTranscoder()
}


class SdkCommand(ABC):

    _initiated: timestamp_pb.Timestamp

    @staticmethod
    @abstractmethod
    def create_command(**kwargs: Any) -> SdkCommand:
        """ Create, build and return SdkCommand instance.

        Forcing kwargs with the create command.  This format helps the factory more easily pass in options.

        Args:
            kwargs (Dict[str, Any]): Options that are necessary to build the command.

        Returns:
            SdkCommand: SdkCommand instance.

        """
        raise NotImplementedError('create_command method must be implemented by concrete class.')

    @abstractmethod
    def execute_command(self) -> run_pb.Result | Iterator[run_pb.Result | exceptions_pb.Exception]:
        """ Execute SdkCommand.

        Returns:
            Union[run_pb.Result, Iterator[Union[run_pb.Result, exceptions_pb.Exception]]]: gRPC result or a gRPC result
                iterator.
        """
        raise NotImplementedError('execute_command method must be implemented by concrete class.')

    @abstractmethod
    def set_options(self) -> None:
        """ Sets SdkCommand options.
        """
        raise NotImplementedError('set_options method must be implemented by concrete class.')

    @property
    def stream_type(self) -> streams_pb.Type.ValueType | None:
        return None

    @property
    def stream_config(self) -> streams_pb.Config | None:
        return None


class SdkCommandOptions:
    # Each helper reads a field that several unrelated option messages share, so each takes the
    # message as `Any`.

    @staticmethod
    def get_simple_option(options: Any, option_name: str) -> Any:
        if not options.HasField(option_name):
            return None

        return getattr(options, option_name)

    @staticmethod
    def resolve_parent_span(options: Any, span_owner: SpanOwner | None) -> RequestSpan | None:
        if options is None or span_owner is None:
            return None
        if not options.HasField('parent_span_id'):
            return None
        span = span_owner.get_span(options.parent_span_id)
        if span is None:
            raise ValueError(f"Parent span '{options.parent_span_id}' not found")
        return span

    @staticmethod
    def get_timeout(options: Any) -> timedelta | None:
        try:
            if not options.HasField("timeout_msecs"):
                return None

            return timedelta(milliseconds=options.timeout_msecs)
        except ValueError:  # The timeout field is sometimes called 'timeout_millis' instead of 'timeout_msecs'
            if not options.HasField("timeout_millis"):
                return None

            return timedelta(milliseconds=options.timeout_millis)

    @staticmethod
    def get_transcoder(options: Any) -> Transcoder | None:
        if not options.HasField("transcoder"):
            return None

        return TRANSCODER_MAP.get(options.transcoder.WhichOneof("transcoder"), None)

    @staticmethod
    def get_consistent_with(options: Any) -> MutationState | None:
        if not options.HasField('consistent_with'):
            return None

        state = MutationState()
        for t in options.consistent_with.tokens:
            token = MutationToken({
                'partition_id': t.partition_id,
                'partition_uuid': t.partition_uuid,
                'sequence_number': t.sequence_number,
                'bucket_name': t.bucket_name,
            })
            state.add_mutation_token(token)
        return state

    @staticmethod
    def get_preserve_expiry(options: Any) -> bool | None:
        return SdkCommandOptions.get_simple_option(options, "preserve_expiry")


class SdkErrorContextEncoder(json.JSONEncoder):
    def default(self, obj: Any) -> Any:
        if isinstance(obj, ErrorContext):
            return obj._base or dict()
        elif isinstance(obj, set):
            return list(obj)
        else:
            return json.JSONEncoder.default(self, obj)


class SdkCommandResult:
    ERROR_MAP: dict[type[Exception], exceptions_pb.CouchbaseExceptionType.ValueType] = {
        CouchbaseException: exceptions_pb.SDK_COUCHBASE_EXCEPTION,
        TimeoutException: exceptions_pb.SDK_TIMEOUT_EXCEPTION,
        RequestCanceledException: exceptions_pb.SDK_REQUEST_CANCELLED_EXCEPTION,
        InvalidArgumentException: exceptions_pb.SDK_INVALID_ARGUMENT_EXCEPTION,
        ServiceUnavailableException: exceptions_pb.SDK_SERVICE_NOT_AVAILABLE_EXCEPTION,
        InternalServerFailureException: exceptions_pb.SDK_INTERNAL_SERVER_FAILURE_EXCEPTION,
        AuthenticationException: exceptions_pb.SDK_AUTHENTICATION_FAILURE_EXCEPTION,
        TemporaryFailException: exceptions_pb.SDK_TEMPORARY_FAILURE_EXCEPTION,
        ParsingFailedException: exceptions_pb.SDK_PARSING_FAILURE_EXCEPTION,
        CasMismatchException: exceptions_pb.SDK_CAS_MISMATCH_EXCEPTION,
        BucketDoesNotExistException: exceptions_pb.SDK_BUCKET_NOT_FOUND_EXCEPTION,
        BucketNotFoundException: exceptions_pb.SDK_BUCKET_NOT_FOUND_EXCEPTION,
        CollectionNotFoundException: exceptions_pb.SDK_COLLECTION_NOT_FOUND_EXCEPTION,
        AmbiguousTimeoutException: exceptions_pb.SDK_AMBIGUOUS_TIMEOUT_EXCEPTION,
        UnAmbiguousTimeoutException: exceptions_pb.SDK_UNAMBIGUOUS_TIMEOUT_EXCEPTION,
        FeatureUnavailableException: exceptions_pb.SDK_FEATURE_NOT_AVAILABLE_EXCEPTION,
        ScopeNotFoundException: exceptions_pb.SDK_SCOPE_NOT_FOUND_EXCEPTION,
        QueryIndexNotFoundException: exceptions_pb.SDK_INDEX_NOT_FOUND_EXCEPTION,
        SearchIndexNotFoundException: exceptions_pb.SDK_INDEX_NOT_FOUND_EXCEPTION,
        QueryIndexAlreadyExistsException: exceptions_pb.SDK_INDEX_EXISTS_EXCEPTION,
        WatchQueryIndexTimeoutException: exceptions_pb.SDK_TIMEOUT_EXCEPTION,
        RateLimitedException: exceptions_pb.SDK_RATE_LIMITED_EXCEPTION,
        QuotaLimitedException: exceptions_pb.SDK_QUOTA_LIMITED_EXCEPTION,
        DocumentNotFoundException: exceptions_pb.SDK_DOCUMENT_NOT_FOUND_EXCEPTION,
        DocumentLockedException: exceptions_pb.SDK_DOCUMENT_LOCKED_EXCEPTION,
        DocumentExistsException: exceptions_pb.SDK_DOCUMENT_EXISTS_EXCEPTION,
        DurabilityInvalidLevelException: exceptions_pb.SDK_DURABILITY_LEVEL_NOT_AVAILABLE_EXCEPTION,
        DurabilityImpossibleException: exceptions_pb.SDK_DURABILITY_IMPOSSIBLE_EXCEPTION,
        DurabilitySyncWriteAmbiguousException: exceptions_pb.SDK_DURABILITY_AMBIGUOUS_EXCEPTION,
        DurabilitySyncWriteInProgressException: exceptions_pb.SDK_DURABLE_WRITE_IN_PROGRESS_EXCEPTION,
        PathNotFoundException: exceptions_pb.SDK_PATH_NOT_FOUND_EXCEPTION,
        PathMismatchException: exceptions_pb.SDK_PATH_MISMATCH_EXCEPTION,
        InvalidValueException: exceptions_pb.SDK_VALUE_INVALID_EXCEPTION,
        PathExistsException: exceptions_pb.SDK_PATH_EXISTS_EXCEPTION,
        CollectionAlreadyExistsException: exceptions_pb.SDK_COLLECTION_EXISTS_EXCEPTION,
        ScopeAlreadyExistsException: exceptions_pb.SDK_SCOPE_EXISTS_EXCEPTION,
        UserNotFoundException: exceptions_pb.SDK_USER_NOT_FOUND_EXCEPTION,
        GroupNotFoundException: exceptions_pb.SDK_GROUP_NOT_FOUND_EXCEPTION,
        BucketAlreadyExistsException: exceptions_pb.SDK_BUCKET_EXISTS_EXCEPTION,
        BucketNotFlushableException: exceptions_pb.SDK_BUCKET_NOT_FLUSHABLE_EXCEPTION,
        DeltaInvalidException: exceptions_pb.SDK_DELTA_INVALID_EXCEPTION,
        DocumentNotJsonException: exceptions_pb.SDK_DOCUMENT_NOT_JSON_EXCEPTION,
        DocumentUnretrievableException: exceptions_pb.SDK_DOCUMENT_UNRETRIEVABLE_EXCEPTION,
        DocumentNotFoundOnReplicaException: exceptions_pb.SDK_DOCUMENT_NOT_FOUND_ON_REPLICA_EXCEPTION,
        ReplicaIndexOutOfBoundsException: exceptions_pb.SDK_REPLICA_INDEX_OUT_OF_BOUNDS_EXCEPTION,
        ReplicaIndexCurrentlyUnavailableException: exceptions_pb.SDK_REPLICA_INDEX_CURRENTLY_UNAVAILABLE_EXCEPTION,
        NumberTooBigException: exceptions_pb.SDK_NUMBER_TOO_BIG_EXCEPTION,
        PathInvalidException: exceptions_pb.SDK_PATH_INVALID_EXCEPTION,
        PathTooBigException: exceptions_pb.SDK_PATH_TOO_BIG_EXCEPTION,
        PathTooDeepException: exceptions_pb.SDK_PATH_TOO_DEEP_EXCEPTION,
        DocumentTooDeepException: exceptions_pb.SDK_DOCUMENT_TOO_DEEP_EXCEPTION,
        ValueTooDeepException: exceptions_pb.SDK_VALUE_TOO_DEEP_EXCEPTION,
        UnsupportedOperation: exceptions_pb.SDK_UNSUPPORTED_OPERATION_EXCEPTION,
        DocumentNotLockedException: exceptions_pb.SDK_DOCUMENT_NOT_LOCKED_EXCEPTION,
        ConversationalChatCurrentlyUnavailableException: exceptions_pb.SDK_CHAT_CURRENTLY_UNAVAILABLE_EXCEPTION,
    }

    @classmethod
    def as_success(cls, fn: Callable[Concatenate[C, P], object]) -> Callable[Concatenate[C, P], run_pb.Result]:
        @wraps(fn)
        def wrapped_fn(self: C, *args: P.args, **kwargs: P.kwargs) -> run_pb.Result:
            try:
                start = perf_counter_ns()
                fn(self, *args, **kwargs)
                end = perf_counter_ns()
                sdk_result = sdk_pb.Result(success=True)
                return run_pb.Result(sdk=sdk_result, elapsedNanos=(end - start), initiated=self._initiated)
            except Exception as e:
                sdk_result = sdk_pb.Result(exception=cls.to_exception(e))
                return run_pb.Result(sdk=sdk_result, initiated=self._initiated)

        return wrapped_fn

    @staticmethod
    def exception_as_result(cb_exception: Exception) -> run_pb.Result:
        """ Returns a run.top_level.result w/ the sdk field set to a sdk.workload.result w/ an exception.
            Uses `SdkCommandResult.to_exception` in order to convert the exception to a PB exception.
        """
        sdk_result = sdk_pb.Result(exception=SdkCommandResult.to_exception(cb_exception))
        return run_pb.Result(sdk=sdk_result)

    @staticmethod
    def to_exception(cb_exception: Exception) -> exceptions_pb.Exception:
        """ Converts an exception to the equivalent Protobuf exception object
        """
        cb_exception_type = SdkCommandResult.ERROR_MAP.get(type(cb_exception))

        if cb_exception_type is not None:
            # Every key of the map is a Couchbase exception type.
            couchbase_exception = cast(CouchbaseException, cb_exception)
            return exceptions_pb.Exception(
                couchbase=exceptions_pb.CouchbaseExceptionEx(
                    name=type(cb_exception).__name__,
                    type=cb_exception_type,
                    serialized=SdkCommandResult._serialize_couchbase_exception(couchbase_exception)
                )
            )
        else:
            return exceptions_pb.Exception(
                other=exceptions_pb.ExceptionOther(
                    name=type(cb_exception).__name__,
                    serialized=str(cb_exception)
                )
            )

    @staticmethod
    def to_content(cb_result: Any,  # noqa: C901
                   content_as: content_pb.ContentAs,
                   index: int | None = None,
                   ) -> content_pb.ContentTypes:
        res = content_pb.ContentTypes()
        as_type = content_as.WhichOneof('as')

        if index is None and isinstance(cb_result, GetResult) and cb_result.value is None:
            # JSON null, which a projection matching none of its paths reads as over couchbase2.
            res.content_as_null.SetInParent()
            return res

        try:
            getattr(cb_result, 'content_as')
        except AttributeError:
            return SdkCommandResult._row_to_content(cb_result, content_as)

        if index is None:
            orig_content = cb_result.content_as[_identity]
        else:
            orig_content = cb_result.content_as[_identity](index)

        if as_type == 'as_string':
            if isinstance(orig_content, list):
                if index is None:
                    res.content_as_string = json.dumps(cb_result.content_as[list], separators=(',', ':'))
                else:
                    res.content_as_string = json.dumps(cb_result.content_as[list](index), separators=(',', ':'))
            elif isinstance(orig_content, dict):
                if index is None:
                    res.content_as_string = json.dumps(cb_result.content_as[dict], separators=(',', ':'))
                else:
                    res.content_as_string = json.dumps(cb_result.content_as[dict](index), separators=(',', ':'))
            else:
                if index is None:
                    res.content_as_string = cb_result.content_as[str]
                else:
                    res.content_as_string = cb_result.content_as[str](index)
        elif as_type == 'as_byte_array':
            if isinstance(orig_content, list):
                if index is None:
                    res.content_as_bytes = json.dumps(cb_result.content_as[list], separators=(',', ':')).encode('utf-8')
                else:
                    res.content_as_bytes = json.dumps(cb_result.content_as[list](
                        index), separators=(',', ':')).encode('utf-8')
            elif isinstance(orig_content, dict):
                if index is None:
                    res.content_as_bytes = json.dumps(cb_result.content_as[dict], separators=(',', ':')).encode('utf-8')
                else:
                    res.content_as_bytes = json.dumps(cb_result.content_as[dict](
                        index), separators=(',', ':')).encode('utf-8')
            elif isinstance(orig_content, bytes):
                if index is None:
                    res.content_as_bytes = cb_result.content_as[bytes]
                else:
                    res.content_as_bytes = cb_result.content_as[bytes](index)
            else:
                if index is None:
                    res.content_as_bytes = cb_result.content_as[str].encode('utf-8')
                else:
                    res.content_as_bytes = cb_result.content_as[str](index).encode('utf-8')
        elif as_type == 'as_json_object':
            if index is None:
                res.content_as_bytes = json.dumps(cb_result.content_as[dict], separators=(',', ':')).encode('utf-8')
            else:
                res.content_as_bytes = json.dumps(cb_result.content_as[dict](
                    index), separators=(',', ':')).encode('utf-8')
        elif as_type == 'as_json_array':
            if index is None:
                res.content_as_bytes = json.dumps(cb_result.content_as[list], separators=(',', ':')).encode('utf-8')
            else:
                res.content_as_bytes = json.dumps(cb_result.content_as[list](
                    index), separators=(',', ':')).encode('utf-8')
        elif as_type == 'as_boolean':
            if index is None:
                res.content_as_bool = cb_result.content_as[bool]
            else:
                res.content_as_bool = cb_result.content_as[bool](index)
        elif as_type == 'as_integer':
            if index is None:
                res.content_as_int64 = cb_result.content_as[int]
            else:
                res.content_as_int64 = cb_result.content_as[int](index)
        elif as_type == 'as_floating_point':
            if index is None:
                res.content_as_double = cb_result.content_as[float]
            else:
                res.content_as_double = cb_result.content_as[float](index)

        return res

    @staticmethod
    def _row_to_content(row: Any, content_as: content_pb.ContentAs) -> content_pb.ContentTypes:  # noqa: C901
        """
        Returns the ContentType message when the result has no content_as method - e.g. in a scan or query row
        """
        res = content_pb.ContentTypes()
        as_type = content_as.WhichOneof('as')

        if as_type == 'as_string':
            if isinstance(row, list):
                res.content_as_string = json.dumps(list(row), separators=(',', ':'))
            elif isinstance(row, dict):
                res.content_as_string = json.dumps(dict(row), separators=(',', ':'))
            else:
                res.content_as_string = str(row)
        elif as_type == 'as_byte_array':
            if isinstance(row, list):
                res.content_as_bytes = json.dumps(list(row), separators=(',', ':')).encode('utf-8')
            elif isinstance(row, dict):
                res.content_as_bytes = json.dumps(dict(row), separators=(',', ':')).encode('utf-8')
            else:
                res.content_as_bytes = str(row).encode('utf-8')
        elif as_type == 'as_json_object':
            res.content_as_bytes = json.dumps(dict(row), separators=(',', ':')).encode('utf-8')
        elif as_type == 'as_json_array':
            res.content_as_bytes = json.dumps(list(row), separators=(',', ':')).encode('utf-8')
        elif as_type == 'as_boolean':
            res.content_as_bool = bool(row)
        elif as_type == 'as_integer':
            res.content_as_int64 = int(row)
        elif as_type == 'as_floating_point':
            res.content_as_double = float(row)

        return res

    @staticmethod
    def _serialize_couchbase_exception(exc: CouchbaseException) -> str:
        return f"{exc.message} {json.dumps(exc.error_context, cls=SdkErrorContextEncoder)}"


def validate_command(validation_dict: dict[str, Callable[[Any], bool]],
                     **kwargs: Any,
                     ) -> bool:
    """Validate SDK Command options.

    Helper method to parse kwargs provided when creating and SDK Command instance.

    Args:
        validation_dict (Dict[str, Callable[[Any], bool]]): Dictionary holding the mapping from the options to the
            callables to validate their values
        kwargs (Dict[str, Any]): Other options that are necessary to build the SDK Command.

    Returns:
        bool:  True if all kwargs pass validation. Raises exception otherwise.

    Raises:
        ValueError: If an invalid key is provided.
        TypeError: If value for option is incorrect type.
    """
    for k, v in kwargs.items():
        if k not in validation_dict.keys():
            raise ValueError(f'Invalid key found.  Key: {k}')
        if not validation_dict[k](v):
            raise TypeError(f'{k} has invalid type or is empty.')
    return True
