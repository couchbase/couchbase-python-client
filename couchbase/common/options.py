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
    'AcceptableInts',
    'AnalyticsOptions',
    'AnalyticsOptionsKwargs',
    'AppendMultiOptions',
    'AppendMultiOptionsKwargs',
    'AppendOptions',
    'AppendOptionsKwargs',
    'ClusterKwargs',
    'ClusterMetricsOptions',
    'ClusterMetricsOptionsKwargs',
    'ClusterOptions',
    'ClusterOptionsKwargs',
    'ClusterOrphanReportingOptions',
    'ClusterOrphanReportingOptionsKwargs',
    'ClusterTimeoutOptions',
    'ClusterTimeoutOptionsKwargs',
    'ClusterTracingOptions',
    'ClusterTracingOptionsKwargs',
    'ConstrainedInt',
    'ConversationalAskOptions',
    'ConversationalAskOptionsKwargs',
    'ConversationalAttachChatOptions',
    'ConversationalAttachChatOptionsKwargs',
    'ConversationalBeginChatOptions',
    'ConversationalBeginChatOptionsKwargs',
    'ConversationalEndOptions',
    'ConversationalEndOptionsKwargs',
    'ConversationalModelOptions',
    'ConversationalModelOptionsKwargs',
    'ConversationalPauseOptions',
    'ConversationalPauseOptionsKwargs',
    'ConversationalQueryOptions',
    'ConversationalQueryOptionsKwargs',
    'ConversationalResumeOptions',
    'ConversationalResumeOptionsKwargs',
    'DecrementMultiOptions',
    'DecrementMultiOptionsKwargs',
    'DecrementOptions',
    'DecrementOptionsKwargs',
    'DeltaValue',
    'DiagnosticsOptions',
    'DiagnosticsOptionsKwargs',
    'ExistsMultiOptions',
    'ExistsMultiOptionsKwargs',
    'ExistsOptions',
    'ExistsOptionsKwargs',
    'GetAllReplicasMultiOptions',
    'GetAllReplicasMultiOptionsKwargs',
    'GetAllReplicasOptions',
    'GetAllReplicasOptionsKwargs',
    'GetAndLockMultiOptions',
    'GetAndLockMultiOptionsKwargs',
    'GetAndLockOptions',
    'GetAndLockOptionsKwargs',
    'GetAndTouchOptions',
    'GetAndTouchOptionsKwargs',
    'GetAnyReplicaMultiOptions',
    'GetAnyReplicaMultiOptionsKwargs',
    'GetAnyReplicaOptions',
    'GetAnyReplicaOptionsKwargs',
    'GetMultiOptions',
    'GetMultiOptionsKwargs',
    'GetOptions',
    'GetOptionsKwargs',
    'GetReplicaOptions',
    'GetReplicaOptionsKwargs',
    'IncrementMultiOptions',
    'IncrementMultiOptionsKwargs',
    'IncrementOptions',
    'IncrementOptionsKwargs',
    'InsertMultiOptions',
    'InsertMultiOptionsKwargs',
    'InsertOptions',
    'InsertOptionsKwargs',
    'LockMultiOptions',
    'LookupInAllReplicasOptions',
    'LookupInAllReplicasOptionsKwargs',
    'LookupInAnyReplicaOptions',
    'LookupInAnyReplicaOptionsKwargs',
    'LookupInOptions',
    'LookupInOptionsKwargs',
    'MutateInOptions',
    'MutateInOptionsKwargs',
    'MutationMultiOptions',
    'MutationOptions',
    'NoValueMultiOptions',
    'PingOptions',
    'PingOptionsKwargs',
    'PrependMultiOptions',
    'PrependMultiOptionsKwargs',
    'PrependOptions',
    'PrependOptionsKwargs',
    'QueryOptions',
    'QueryOptionsKwargs',
    'RemoveMultiOptions',
    'RemoveMultiOptionsKwargs',
    'RemoveOptions',
    'RemoveOptionsKwargs',
    'ReplaceMultiOptions',
    'ReplaceMultiOptionsKwargs',
    'ReplaceOptions',
    'ReplaceOptionsKwargs',
    'ScanOptions',
    'ScanOptionsKwargs',
    'SearchOptions',
    'SearchOptionsKwargs',
    'SignedInt64',
    'TouchMultiOptions',
    'TouchMultiOptionsKwargs',
    'TouchOptions',
    'TouchOptionsKwargs',
    'TransactionConfig',
    'TransactionConfigKwargs',
    'TransactionGetMultiOptions',
    'TransactionGetMultiOptionsKwargs',
    'TransactionGetMultiReplicasFromPreferredServerGroupOptions',
    'TransactionGetMultiReplicasFromPreferredServerGroupOptionsKwargs',
    'TransactionGetOptions',
    'TransactionGetOptionsKwargs',
    'TransactionGetReplicaFromPreferredServerGroupOptions',
    'TransactionGetReplicaFromPreferredServerGroupOptionsKwargs',
    'TransactionInsertOptions',
    'TransactionInsertOptionsKwargs',
    'TransactionOptions',
    'TransactionOptionsKwargs',
    'TransactionQueryOptions',
    'TransactionQueryOptionsKwargs',
    'TransactionReplaceOptions',
    'TransactionReplaceOptionsKwargs',
    'UnlockMultiOptions',
    'UnlockMultiOptionsKwargs',
    'UnlockOptions',
    'UnlockOptionsKwargs',
    'UnsignedInt32',
    'UnsignedInt64',
    'UpsertMultiOptions',
    'UpsertMultiOptionsKwargs',
    'UpsertOptions',
    'UpsertOptionsKwargs',
    'VectorSearchOptions',
    'VectorSearchOptionsKwargs',
    'ViewOptions',
    'ViewOptionsKwargs',
    'WaitUntilReadyKwargs',
    'WaitUntilReadyOptions',
    'WaitUntilReadyOptionsKwargs',
]

from collections.abc import Mapping
from ctypes import c_int64, c_uint64
from typing import (TYPE_CHECKING,
                    Any,
                    SupportsInt,
                    TypedDict)

from couchbase.common._option_args import cluster_keys, transaction_args
from couchbase.common._supportability import Supportability
from couchbase.common._utils import fields_repr, redacted
from couchbase.common.config_profiles import CONFIG_PROFILES, KnownConfigProfiles
from couchbase.common.exceptions import InvalidArgumentException

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence
    from datetime import timedelta

    from typing_extensions import Unpack

    from couchbase.common._utils import JSONType, ScopeKeyspace
    from couchbase.common.analytics import AnalyticsScanConsistency
    from couchbase.common.auth import Authenticator
    from couchbase.common.conversational_query import ConversationalModelCredential, ConversationalOutput
    from couchbase.common.diagnostics import ClusterState, ServiceType
    from couchbase.common.durability import DurabilityType, ServerDurability
    from couchbase.common.management.views import DesignDocumentNamespace
    from couchbase.common.mutation_state import MutationState
    from couchbase.common.n1ql import QueryProfile, QueryScanConsistency
    from couchbase.common.observability.metrics import Meter
    from couchbase.common.observability.tracing import RequestSpan, RequestTracer
    from couchbase.common.option_enums import (Compression,
                                               IpProtocol,
                                               LockMode,
                                               OptionValidationMode,
                                               TLSVerifyMode)
    from couchbase.common.replica_reads import ReadPreference
    from couchbase.common.search import (Facet,
                                         HighlightStyle,
                                         SearchScanConsistency,
                                         Sort)
    from couchbase.common.search_scoring import SearchScoring
    from couchbase.common.serializer import Serializer
    from couchbase.common.subdocument import StoreSemantics
    from couchbase.common.transcoder import Transcoder
    from couchbase.common.vector_search import VectorQueryCombination
    from couchbase.common.views import (ViewErrorMode,
                                        ViewOrdering,
                                        ViewScanConsistency)
    from couchbase.transactions import (TransactionGetMultiMode,
                                        TransactionGetMultiReplicasFromPreferredServerGroupMode,
                                        TransactionKeyspace)


# ==========================================================================================
# Analytics
# ==========================================================================================


class AnalyticsOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.AnalyticsOptions`."""

    client_context_id: str | None
    raw: dict[str, JSONType] | None
    metrics: bool | None
    named_parameters: dict[str, JSONType] | None
    positional_parameters: Iterable[JSONType] | None
    read_only: bool | None
    timeout: timedelta | None
    scan_consistency: AnalyticsScanConsistency | None
    priority: bool | None
    query_context: str | None
    serializer: Serializer | None
    parent_span: RequestSpan | None


class AnalyticsOptions(dict):
    """Available options for an analytics query.

    Args:
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        raw (dict[str, JSONType], optional): Specifies any additional parameters which should be passed to the query
            engine when executing the query.
        metrics (bool, optional): Specifies whether metrics should be captured as part of the execution of the query.
            Defaults to True.
        named_parameters (dict[str, JSONType], optional): Named values to be used for the placeholders within the query.
        positional_parameters (Iterable[JSONType], optional): Positional values to be used for the placeholders within
            the query.
        read_only (bool, optional): Specifies that this query should be executed in read-only mode, disabling the
            ability for the query to make any changes to the data. Defaults to False.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        scan_consistency (:class:`~couchbase.analytics.AnalyticsScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        priority (bool, optional): Indicates whether this analytics query should be executed with a specific priority
            level. Defaults to False.
        query_context (str, optional): Specifies the context within which this query should be executed. This can be
            scoped to a scope or a collection within the dataset.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[AnalyticsOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Binary
# ==========================================================================================


class AppendOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.AppendOptions`."""

    timeout: timedelta | None
    durability: DurabilityType | None
    cas: int | None
    parent_span: RequestSpan | None


class AppendOptions(dict):
    """Available options for a binary append operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[AppendOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class DecrementOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.DecrementOptions`."""

    delta: DeltaValue | None
    initial: SignedInt64 | None
    timeout: timedelta | None
    expiry: timedelta | None
    durability: DurabilityType | None
    parent_span: RequestSpan | None


class DecrementOptions(dict):
    """Available options for a key-value decrement operation.

    Args:
        delta (:class:`~couchbase.options.DeltaValue`, optional): The amount to decrement the key. Defaults to 1.
        initial (:class:`~couchbase.options.SignedInt64`, optional): The initial value to use for the document if it
            does not already exist. Setting it to a negative value means that the document will not be created if it
            does not exist. Defaults to 0.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[DecrementOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)


class IncrementOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.IncrementOptions`."""

    delta: DeltaValue | None
    initial: SignedInt64 | None
    timeout: timedelta | None
    expiry: timedelta | None
    durability: DurabilityType | None
    parent_span: RequestSpan | None


class IncrementOptions(dict):
    """Available options for a binary increment operation.

    Args:
        delta (:class:`~couchbase.options.DeltaValue`, optional): The amount to increment the key. Defaults to 1.
        initial (:class:`~couchbase.options.SignedInt64`, optional): The initial value to use for the document if it
            does not already exist. Setting it to a negative value means that the document will not be created if it
            does not exist. Defaults to 0.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[IncrementOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)


class PrependOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.PrependOptions`."""

    timeout: timedelta | None
    durability: DurabilityType | None
    cas: int | None
    parent_span: RequestSpan | None


class PrependOptions(dict):
    """Available options for a binary prepend operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[PrependOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Binary Multi
# ==========================================================================================


class AppendMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.AppendMultiOptions`."""

    per_key_options: dict[str, AppendOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    durability: DurabilityType | None
    cas: int | None
    parent_span: RequestSpan | None


class AppendMultiOptions(dict):
    """Available options for a binary multi-append operation.

    Options can be set at a global level (i.e. for all append operations handled with this multi-append operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.AppendOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.AppendOptions`], optional): Specify
            :class:`~couchbase.options.AppendOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[AppendMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "durability",
            "cas",
            "parent_span",
        ]


class DecrementMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.DecrementMultiOptions`."""

    delta: DeltaValue | None
    initial: SignedInt64 | None
    per_key_options: dict[str, DecrementOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    durability: DurabilityType | None
    parent_span: RequestSpan | None


class DecrementMultiOptions(dict):
    """Available options for a binary multi-decrement operation.

    Options can be set at a global level (i.e. for all decrement operations handled with this multi-decrement
    operation). Use *per_key_options* to set specific :class:`~couchbase.options.DecrementOptions` for specific keys.

    Args:
        delta (:class:`~couchbase.options.DeltaValue`, optional): The amount to decrement the key. Defaults to 1.
        initial (:class:`~couchbase.options.SignedInt64`, optional): The initial value to use for the document if it
            does not already exist. Setting it to a negative value means that the document will not be created if it
            does not exist. Defaults to 0.
        per_key_options (dict[str, :class:`~couchbase.options.DecrementOptions`], optional): Specify
            :class:`~couchbase.options.DecrementOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[DecrementMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "delta",
            "initial",
            "per_key_options",
            "return_exceptions",
            "timeout",
            "durability",
            "parent_span",
        ]


class IncrementMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.IncrementMultiOptions`."""

    delta: DeltaValue | None
    initial: SignedInt64 | None
    per_key_options: dict[str, IncrementOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    durability: DurabilityType | None
    parent_span: RequestSpan | None


class IncrementMultiOptions(dict):
    """Available options for a binary multi-increment operation.

    Options can be set at a global level (i.e. for all increment operations handled with this multi-increment
    operation). Use *per_key_options* to set specific :class:`~couchbase.options.IncrementOptions` for specific keys.

    Args:
        delta (:class:`~couchbase.options.DeltaValue`, optional): The amount to increment the key. Defaults to 1.
        initial (:class:`~couchbase.options.SignedInt64`, optional): The initial value to use for the document if it
            does not already exist. Setting it to a negative value means that the document will not be created if it
            does not exist. Defaults to 0.
        per_key_options (dict[str, :class:`~couchbase.options.IncrementOptions`], optional): Specify
            :class:`~couchbase.options.IncrementOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[IncrementMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "delta",
            "initial",
            "per_key_options",
            "return_exceptions",
            "timeout",
            "durability",
            "parent_span",
        ]


class PrependMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.PrependMultiOptions`."""

    per_key_options: dict[str, PrependOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    durability: DurabilityType | None
    cas: int | None
    parent_span: RequestSpan | None


class PrependMultiOptions(dict):
    """Available options for a binary multi-prepend operation.

    Options can be set at a global level (i.e. for all prepend operations handled with this multi-prepend operation).
    Use *per_key_options* to set specific :class:`~couchbase.options.PrependOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.PrependOptions`], optional): Specify
            :class:`~couchbase.options.PrependOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[PrependMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "durability",
            "cas",
            "parent_span",
        ]


# ==========================================================================================
# Cluster
# ==========================================================================================


class ClusterMetricsOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ClusterMetricsOptions`."""

    enable_metrics: bool | None
    emit_interval: timedelta | None


class ClusterMetricsOptions(dict):
    """Available metrics options to set when creating a cluster.

    Args:
        enable_metrics (bool, optional): Set to False to disable default logging meter (enables no-op meter). Defaults
            to True (enabled).
        emit_interval (timedelta, optional): Interval to flush the metrics operations queue.
    """

    def __init__(self, **kwargs: Unpack[ClusterMetricsOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        stored = {
            "emit_interval": "metrics_emit_interval",
            "enable_metrics": "metrics_enable_metrics",
        }
        provided = {stored.get(k, k): v for k, v in provided.items()}
        super().__init__(**provided)

    @staticmethod
    def get_allowed_option_keys(use_transform_keys: bool | None = False) -> list[str]:
        """**INTERNAL** The keys these options carry.

        ``use_transform_keys`` is deprecated, and the keys are the same either way.
        """
        if use_transform_keys is True:
            Supportability.method_deprecated("get_allowed_option_keys(use_transform_keys=True)",
                                             "get_allowed_option_keys()",
                                             "What a key is sent as is the protocol's, so it answers with the "
                                             "same keys.")
        return cluster_keys("ClusterMetricsOptions")


class ClusterOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ClusterOptions`."""

    option_validation: OptionValidationMode | str | None
    trust_store_path: str | None
    timeout_options: ClusterTimeoutOptions | None
    orphan_reporting_options: ClusterOrphanReportingOptions | None
    metrics_options: ClusterMetricsOptions | None
    tracing_options: ClusterTracingOptions | None
    enable_tls: bool | None
    enable_mutation_tokens: bool | None
    enable_tcp_keep_alive: bool | None
    ip_protocol: IpProtocol | str | None
    enable_dns_srv: bool | None
    show_queries: bool | None
    enable_unordered_execution: bool | None
    enable_clustermap_notification: bool | None
    enable_compression: bool | None
    enable_tracing: bool | None
    enable_metrics: bool | None
    enable_orphan_reporting: bool | None
    network: str | None
    tls_verify: TLSVerifyMode | str | None
    serializer: Serializer | None
    transcoder: Transcoder | None
    tcp_keep_alive_interval: timedelta | None
    config_poll_interval: timedelta | None
    config_poll_floor: timedelta | None
    max_http_connections: int | None
    user_agent_extra: str | None
    logging_meter_emit_interval: timedelta | None
    transaction_config: TransactionConfig | None
    log_redaction: bool | None
    compression: Compression | None
    compression_min_size: int | None
    compression_min_ratio: float | None
    lockmode: LockMode | None
    tracer: RequestTracer | None
    meter: Meter | None
    dns_nameserver: str | None
    dns_port: int | None
    disable_mozilla_ca_certificates: bool | None
    dump_configuration: bool | None
    preferred_server_group: str | None
    enable_app_telemetry: bool | None
    app_telemetry_endpoint: str | None
    app_telemetry_backoff: timedelta | None
    app_telemetry_ping_interval: timedelta | None
    app_telemetry_ping_timeout: timedelta | None
    allow_enterprise_analytics: bool | None
    enable_lazy_connections: bool | None
    bootstrap_timeout: timedelta | None
    resolve_timeout: timedelta | None
    connect_timeout: timedelta | None
    kv_timeout: timedelta | None
    kv_durable_timeout: timedelta | None
    views_timeout: timedelta | None
    query_timeout: timedelta | None
    analytics_timeout: timedelta | None
    search_timeout: timedelta | None
    management_timeout: timedelta | None
    dns_srv_timeout: timedelta | None
    idle_http_connection_timeout: timedelta | None
    config_idle_redial_timeout: timedelta | None
    config_total_timeout: timedelta | None
    tracing_threshold_kv: timedelta | None
    tracing_threshold_view: timedelta | None
    tracing_threshold_query: timedelta | None
    tracing_threshold_search: timedelta | None
    tracing_threshold_analytics: timedelta | None
    tracing_threshold_eventing: timedelta | None
    tracing_threshold_management: timedelta | None
    tracing_threshold_queue_size: int | None
    tracing_threshold_queue_flush_interval: timedelta | None
    tracing_orphaned_queue_size: int | None
    tracing_orphaned_queue_flush_interval: timedelta | None


class ClusterKwargs(ClusterOptionsKwargs, total=False):
    """The keyword arguments a method accepts in place of :class:`~couchbase.options.ClusterOptions`."""

    authenticator: Authenticator


class ClusterOptions(dict):
    """Available options to set when creating a cluster.

    Cluster options enable the configuration of various global cluster settings. Some options can be set globally for
    the cluster, but overridden for specific operations (i.e. ClusterTimeoutOptions)

    Args:
        authenticator (:class:`~couchbase.auth.Authenticator`): An authenticator instance
        option_validation (:class:`~couchbase.options.OptionValidationMode` | str, optional): Specifies what the SDK
            does with an option key a class does not carry: ``ignore``, ``warn`` or ``strict``. Overrides
            ``PYCBC_OPTION_VALIDATION`` for this cluster. A value that is none of the three raises
            :class:`~couchbase.exceptions.InvalidArgumentException`. Defaults to warn, or PYCBC_OPTION_VALIDATION where
            that is set.
        trust_store_path (str, optional): Path to the trust store. May also be given on the authenticator, which wins.
        timeout_options (:class:`~couchbase.options.ClusterTimeoutOptions`, optional): Timeout options for various SDK
            operations. See :class:`~couchbase.options.ClusterTimeoutOptions` for details.
        orphan_reporting_options (:class:`~couchbase.options.ClusterOrphanReportingOptions`, optional): Options for SDK
            orphaned response reporting. See :class:`~couchbase.options.ClusterOrphanReportingOptions` for details.
        metrics_options (:class:`~couchbase.options.ClusterMetricsOptions`, optional): Options for SDK metrics. See
            :class:`~couchbase.options.ClusterMetricsOptions` for details.
        tracing_options (:class:`~couchbase.options.ClusterTracingOptions`, optional): Tracing options for SDK tracing
            bevavior. See :class:`~couchbase.options.ClusterTracingOptions` for details. These are ignored if an
            external tracer is specified.
        enable_tls (bool, optional): Set to True to enable tls. Defaults to False (disabled).
        enable_mutation_tokens (bool, optional): Set to False to disable mutation tokens in mutation results. Defaults
            to True (enabled).
        enable_tcp_keep_alive (bool, optional): Set to False to disable tcp keep alive. Defaults to True (enabled).
        ip_protocol (:class:`~couchbase.options.IpProtocol` | str, optional): Set IP protocol. Defaults to
            IpProtocol.Any.
        enable_dns_srv (bool, optional): Set to False to disable DNS SRV. Defaults to True (enabled).
        show_queries (bool, optional): Set to True to enabled showing queries. Defaults to False (disabled).
        enable_unordered_execution (bool, optional): Set to False to disable unordered query execution. Defaults to True
            (enabled).
        enable_clustermap_notification (bool, optional): Set to False to disable cluster map notification. Defaults to
            True (enabled).
        enable_compression (bool, optional): Set to False to disable compression. Defaults to True (enabled).
        enable_tracing (bool, optional): Set to False to disable default threshold log tracing (enables no-op tracer).
            Defaults to True (enabled).
        enable_metrics (bool, optional): Set to False to disable default logging meter (enables no-op meter). Defaults
            to True (enabled).
        enable_orphan_reporting (bool, optional): Set to False to disable orphaned response reporting. Defaults to True
            (enabled).
        network (str, optional): Set network resolution method. Can be set to 'default' (if the client is running on the
            same network as the server) or 'external' (if the client is running on a different network). Defaults to
            'auto'.
        tls_verify (:class:`~couchbase.options.TLSVerifyMode` | str, optional): Set tls verify mode. Defaults to
            TLSVerifyMode.PEER.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Global serializer to translate JSON to Python
            objects. Used for any operation that does not set its own. Defaults to
            :class:`~couchbase.serializer.DefaultJsonSerializer`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Global transcoder to use for key-value
            operations. Used for any operation that does not set its own. Defaults to
            :class:`~couchbase.transcoder.JSONTranscoder`.
        tcp_keep_alive_interval (timedelta, optional): TCP keep-alive interval. Defaults to 60 seconds.
        config_poll_interval (timedelta, optional): Config polling floor interval. Defaults to 2.5 seconds.
        config_poll_floor (timedelta, optional): Config polling floor interval. Defaults to 50 milliseconds.
        max_http_connections (int, optional): Maximum number of HTTP connections. Defaults to 0 (unlimited).
        user_agent_extra (str, optional): Appended to the user agent the SDK sends, after the Python version.
        logging_meter_emit_interval (timedelta, optional): Interval to flush the metrics operations queue.

            .. deprecated:: 4.6.0
                Use :class:`~couchbase.options.ClusterMetricsOptions` instead.
        transaction_config (:class:`~couchbase.options.TransactionConfig`, optional): Global configuration for
            transactions. Defaults to a default :class:`~couchbase.options.TransactionConfig`.
        log_redaction (bool, optional): Set to True to tag user data, metadata and system data in log output so it can
            be redacted before logs are shared. Once any cluster enables it, it stays enabled for the life of the
            process. Defaults to False (disabled).
        compression (:class:`~couchbase.options.Compression`, optional): Set compression mode.
        compression_min_size (int, optional): Set compression min size.
        compression_min_ratio (float, optional): Set compression min size.
        lockmode (:class:`~couchbase.options.LockMode`, optional): Set LockMode mode.

            .. deprecated:: 4.1.7
                It has no effect.
        tracer (:class:`~couchbase.observability.tracing.RequestTracer`, optional): Set an external tracer. Defaults to
            None, enabling the `threshold_logging_tracer`. Note when this is set, all tracing_options (see
            :class:`~couchbase.options.ClusterTracingOptions`) and then `enable_tracing` option are ignored.
        meter (:class:`~couchbase.observability.metrics.Meter`, optional): Set an external meter. Defaults to None,
            enabling the `logging_meter`.   Note when this is set, the `logging_meter_emit_interval` option is ignored.
        dns_nameserver (str, optional): **VOLATILE** This API is subject to change at any time. Set to configure custom
            DNS nameserver. Defaults to the system resolver.
        dns_port (int, optional): **VOLATILE** This API is subject to change at any time. Set to configure custom DNS
            port. Defaults to 53.
        disable_mozilla_ca_certificates (bool, optional): Set to True to disable loading Mozilla's list of CA
            certificates for TLS verification. Defaults to False (the bundled Mozilla roots are trusted).
        dump_configuration (bool, optional): Set to True to dump every new configuration when TRACE level logging.
            Defaults to False (disabled).
        preferred_server_group (str, optional): Specifies the preferred server group to be used for replica reads with
            'selected server group' read preference.
        enable_app_telemetry (bool, optional): Specifies if application telemetry feature should be enabled. Defaults to
            True (enabled).
        app_telemetry_endpoint (str, optional): Specifies an endpoint to override the application metrics endpoint
            discovered during configuration. Defaults to the endpoint discovered during configuration.
        app_telemetry_backoff (timedelta, optional): Specifies the time to wait before attempting a websocket
            reconnection. Defaults to 1 hour.
        app_telemetry_ping_interval (timedelta, optional): Specifies the time to wait between sending consecutive
            websocket PING commands to the server. Defaults to 30 seconds.
        app_telemetry_ping_timeout (timedelta, optional): Specifies the time allowed for the server to respond to
            websocket PING command. Defaults to 2 seconds.
        allow_enterprise_analytics (bool, optional): Set to True to allow analytics queries against an Enterprise
            Analytics cluster, which this SDK otherwise refuses with FeatureUnavailableException. Defaults to False
            (disabled).
        enable_lazy_connections (bool, optional): Set to True to enable the C++ core to lazily establish bucket
            connections. Defaults to False (disabled).
    """

    def __init__(self, authenticator: Authenticator, **kwargs: Unpack[ClusterOptionsKwargs]) -> None:
        provided: dict[str, Any] = dict(kwargs)
        if authenticator:
            provided["authenticator"] = authenticator
        for nested in (
            "timeout_options",
            "tracing_options",
            "metrics_options",
            "orphan_reporting_options",
        ):
            for key, value in (provided.pop(nested, None) or {}).items():
                if key not in provided:
                    provided[key] = value
        provided = {k: v for k, v in provided.items() if v is not None}
        super().__init__(**provided)

    @staticmethod
    def get_valid_options() -> dict[str, Any]:
        """**DEPRECATED** Each key these options carry, mapped to ``(key, None)``."""
        Supportability.method_deprecated("ClusterOptions.get_valid_options",
                                         message="What a key is sent as is the protocol's, so each key is "
                                                 "answered under its own name and unconverted.")
        return {key: (key, None) for key in cluster_keys("ClusterOptions")}

    def apply_profile(self, profile_name: KnownConfigProfiles | str) -> None:
        """**VOLATILE** Apply a configuration profile's options to these options.

        Args:
            profile_name (:class:`~couchbase.options.KnownConfigProfiles` | str): The name of the profile to apply.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If no profile is registered under the name.
        """
        prof_name = profile_name.value if isinstance(profile_name, KnownConfigProfiles) else profile_name
        CONFIG_PROFILES.apply_profile(prof_name, self)

    @classmethod
    def create_options_with_profile(cls,
                                    authenticator: Authenticator,
                                    profile_name: KnownConfigProfiles | str
                                    ) -> ClusterOptions:
        """**VOLATILE** Create cluster options with a configuration profile's options applied.

        Args:
            authenticator (:class:`~couchbase.auth.Authenticator`): The authenticator the options hold.
            profile_name (:class:`~couchbase.options.KnownConfigProfiles` | str): The name of the profile to apply.

        Returns:
            :class:`~couchbase.options.ClusterOptions`: The new options.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If no profile is registered under the name.
        """
        opts = cls(authenticator)
        prof_name = profile_name.value if isinstance(profile_name, KnownConfigProfiles) else profile_name
        CONFIG_PROFILES.apply_profile(prof_name, opts)
        return opts


class ClusterOrphanReportingOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ClusterOrphanReportingOptions`."""

    enable_orphan_reporting: bool | None
    sample_size: int | None
    emit_interval: timedelta | None


class ClusterOrphanReportingOptions(dict):
    """Available orphan reporting options to set when creating a cluster.

    Args:
        enable_orphan_reporting (bool, optional): Set to False to disable orphaned response reporting. Defaults to True
            (enabled).
        sample_size (int, optional): Size of orphan operations queue.
        emit_interval (timedelta, optional): Interval to flush the orphaned operations queue.
    """

    def __init__(self, **kwargs: Unpack[ClusterOrphanReportingOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        stored = {
            "emit_interval": "orphan_emit_interval",
            "enable_orphan_reporting": "orphan_enable_orphan_reporting",
            "sample_size": "orphan_sample_size",
        }
        provided = {stored.get(k, k): v for k, v in provided.items()}
        super().__init__(**provided)

    @staticmethod
    def get_allowed_option_keys(use_transform_keys: bool | None = False) -> list[str]:
        """**INTERNAL** The keys these options carry.

        ``use_transform_keys`` is deprecated, and the keys are the same either way.
        """
        if use_transform_keys is True:
            Supportability.method_deprecated("get_allowed_option_keys(use_transform_keys=True)",
                                             "get_allowed_option_keys()",
                                             "What a key is sent as is the protocol's, so it answers with the "
                                             "same keys.")
        return cluster_keys("ClusterOrphanReportingOptions")


class ClusterTimeoutOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ClusterTimeoutOptions`."""

    bootstrap_timeout: timedelta | None
    resolve_timeout: timedelta | None
    connect_timeout: timedelta | None
    kv_timeout: timedelta | None
    kv_durable_timeout: timedelta | None
    views_timeout: timedelta | None
    query_timeout: timedelta | None
    analytics_timeout: timedelta | None
    search_timeout: timedelta | None
    management_timeout: timedelta | None
    dns_srv_timeout: timedelta | None
    idle_http_connection_timeout: timedelta | None
    config_idle_redial_timeout: timedelta | None
    config_total_timeout: timedelta | None


class ClusterTimeoutOptions(dict):
    """Available timeout options to set when creating a cluster.

    These will set the default timeouts for operations for the cluster. Some operations allow the timeout to be
    overridden on a per operation basis.

    Args:
        bootstrap_timeout (timedelta, optional): Overall bootstrap timeout. Defaults to 10 seconds.
        resolve_timeout (timedelta, optional): Time to resolve hostnames. Defaults to 2 seconds.
        connect_timeout (timedelta, optional): connect timeout. Defaults to 2 seconds.
        kv_timeout (timedelta, optional): KV operations timeout. Defaults to 2.5 seconds.
        kv_durable_timeout (timedelta, optional): KV durability operations timeout. Defaults to 10 seconds.
        views_timeout (timedelta, optional): views operations timeout. Defaults to 75 seconds.
        query_timeout (timedelta, optional): query operations timeout. Defaults to 75 seconds.
        analytics_timeout (timedelta, optional): analytics operations timeout. Defaults to 75 seconds.
        search_timeout (timedelta, optional): search operations timeout. Defaults to 75 seconds.
        management_timeout (timedelta, optional): management operations timeout. Defaults to 75 seconds.
        dns_srv_timeout (timedelta, optional): Time to make DNS-SRV query. Defaults to 500 milliseconds.
        idle_http_connection_timeout (timedelta, optional): Idle HTTP connection timeout. Defaults to 1 second.
        config_idle_redial_timeout (timedelta, optional): Idle redial timeout. Defaults to 5 minutes.
        config_total_timeout (timedelta, optional): Complete bootstrap timeout.

            .. deprecated:: 4.0.0
                It has no effect.
    """

    def __init__(self, **kwargs: Unpack[ClusterTimeoutOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @staticmethod
    def get_allowed_option_keys(use_transform_keys: bool | None = False) -> list[str]:
        """**INTERNAL** The keys these options carry.

        ``use_transform_keys`` is deprecated, and the keys are the same either way.
        """
        if use_transform_keys is True:
            Supportability.method_deprecated("get_allowed_option_keys(use_transform_keys=True)",
                                             "get_allowed_option_keys()",
                                             "What a key is sent as is the protocol's, so it answers with the "
                                             "same keys.")
        return cluster_keys("ClusterTimeoutOptions")


class ClusterTracingOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ClusterTracingOptions`."""

    enable_tracing: bool | None
    tracing_threshold_kv: timedelta | None
    tracing_threshold_view: timedelta | None
    tracing_threshold_query: timedelta | None
    tracing_threshold_search: timedelta | None
    tracing_threshold_analytics: timedelta | None
    tracing_threshold_eventing: timedelta | None
    tracing_threshold_management: timedelta | None
    tracing_threshold_queue_size: int | None
    tracing_threshold_queue_flush_interval: timedelta | None
    tracing_orphaned_queue_size: int | None
    tracing_orphaned_queue_flush_interval: timedelta | None


class ClusterTracingOptions(dict):
    """Available tracing options to set when creating a cluster.

    Args:
        enable_tracing (bool, optional): Set to False to disable default threshold log tracing (enables no-op tracer).
            Defaults to True (enabled).
        tracing_threshold_kv (timedelta, optional): KV operations threshold. Defaults to 500 milliseconds.
        tracing_threshold_view (timedelta, optional): Views operations threshold. Defaults to 1 second.
        tracing_threshold_query (timedelta, optional): Query operations threshold. Defaults to 1 second.
        tracing_threshold_search (timedelta, optional): Search operations threshold.. Defaults to 1 second.
        tracing_threshold_analytics (timedelta, optional): Analytics operations threshold. Defaults to 1 second.
        tracing_threshold_eventing (timedelta, optional): Eventing operations threshold. Defaults to 1 second.
        tracing_threshold_management (timedelta, optional): Management operations threshold. Defaults to 1 second.
        tracing_threshold_queue_size (int, optional): Size of tracing operations queue. Defaults to 10.
        tracing_threshold_queue_flush_interval (timedelta, optional): Interval to flush tracing operations queue.
            Defaults to 10 seconds.
        tracing_orphaned_queue_size (int, optional): Size of the orphaned response queue.

            .. deprecated:: 4.6.0
                Use :class:`~couchbase.options.ClusterOrphanReportingOptions` instead.
        tracing_orphaned_queue_flush_interval (timedelta, optional): Interval to flush the orphaned response queue.

            .. deprecated:: 4.6.0
                Use :class:`~couchbase.options.ClusterOrphanReportingOptions` instead.
    """

    def __init__(self, **kwargs: Unpack[ClusterTracingOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        stored = {
            "enable_tracing": "tracing_enable_tracing",
        }
        provided = {stored.get(k, k): v for k, v in provided.items()}
        super().__init__(**provided)

    @staticmethod
    def get_allowed_option_keys(use_transform_keys: bool | None = False) -> list[str]:
        """**INTERNAL** The keys these options carry.

        ``use_transform_keys`` is deprecated, and the keys are the same either way.
        """
        if use_transform_keys is True:
            Supportability.method_deprecated("get_allowed_option_keys(use_transform_keys=True)",
                                             "get_allowed_option_keys()",
                                             "What a key is sent as is the protocol's, so it answers with the "
                                             "same keys.")
        return cluster_keys("ClusterTracingOptions")


# ==========================================================================================
# Diagnostics
# ==========================================================================================


class DiagnosticsOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.DiagnosticsOptions`."""

    report_id: str | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class DiagnosticsOptions(dict):
    """Available options for a diagnostics operation.

    Args:
        report_id (str, optional): A unique identifier for the report generated by this operation.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[DiagnosticsOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class PingOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.PingOptions`."""

    timeout: timedelta | None
    report_id: str | None
    service_types: Iterable[ServiceType] | Iterable[str] | None
    parent_span: RequestSpan | None


class PingOptions(dict):
    """Available options for a ping operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        report_id (str, optional): A unique identifier for the report generated by this operation.
        service_types (Iterable[:class:`~couchbase.diagnostics.ServiceType`] | Iterable[str], optional): The services
            which should be pinged. Either every element is a :class:`~couchbase.diagnostics.ServiceType` or every
            element is its ``.value`` string; the two forms are equivalent and are not intended to be mixed within one
            iterable.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[PingOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class WaitUntilReadyOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.WaitUntilReadyOptions`."""

    desired_state: ClusterState | None
    service_types: Iterable[ServiceType] | Iterable[str] | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class WaitUntilReadyKwargs(TypedDict, total=False):
    """The keyword arguments a method accepts in place of :class:`~couchbase.options.WaitUntilReadyOptions`."""

    desired_state: ClusterState | None
    service_types: Iterable[ServiceType] | Iterable[str] | None
    parent_span: RequestSpan | None


class WaitUntilReadyOptions(dict):
    """Available options for a wait until ready operation.

    Args:
        desired_state (:class:`~couchbase.diagnostics.ClusterState`, optional): The desired state to wait for in order
            to determine the cluster or bucket is ready. Defaults to `Online`. `Online` also satisfies `Degraded`.
            `Offline` is refused with :class:`~couchbase.exceptions.InvalidArgumentException`.
        service_types (Iterable[:class:`~couchbase.diagnostics.ServiceType`] | Iterable[str], optional): The services
            which should be pinged. Either every element is a :class:`~couchbase.diagnostics.ServiceType` or every
            element is its ``.value`` string; the two forms are equivalent and are not intended to be mixed within one
            iterable.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[WaitUntilReadyOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Key-Value
# ==========================================================================================


class ExistsOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ExistsOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None


class ExistsOptions(dict):
    """Available options for a key-value exists operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ExistsOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class GetAllReplicasOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAllReplicasOptions`."""

    timeout: timedelta | None
    transcoder: Transcoder | None
    read_preference: ReadPreference | None
    parent_span: RequestSpan | None


class GetAllReplicasOptions(dict):
    """Available options for a key-value get-all-replicas operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        read_preference (:class:`~couchbase.replica_reads.ReadPreference`, optional): Specifies how the replica nodes
            will be selected. Defaults to no preference.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[GetAllReplicasOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class GetAndLockOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAndLockOptions`."""

    timeout: timedelta | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class GetAndLockOptions(dict):
    """Available options for a key-value get and lock operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[GetAndLockOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class GetAndTouchOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAndTouchOptions`."""

    timeout: timedelta | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class GetAndTouchOptions(dict):
    """Available options for a key-value get and touch operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[GetAndTouchOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class GetAnyReplicaOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAnyReplicaOptions`."""

    timeout: timedelta | None
    transcoder: Transcoder | None
    read_preference: ReadPreference | None
    parent_span: RequestSpan | None


class GetAnyReplicaOptions(dict):
    """Available options for a key-value get-any-replica operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        read_preference (:class:`~couchbase.replica_reads.ReadPreference`, optional): Specifies how the replica nodes
            will be selected. Defaults to no preference.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[GetAnyReplicaOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class GetOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetOptions`."""

    project: Iterable[str] | None
    with_expiry: bool | None
    timeout: timedelta | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class GetOptions(dict):
    """Available options for a key-value get operation.

    Args:
        project (Iterable[str], optional): Specifies a list of fields within the document which should be fetched. This
            allows for easy retrieval of select fields without incurring the overhead of fetching the whole document.
        with_expiry (bool, optional): Indicates that the expiry of the document should be fetched alongside the data
            itself. Defaults to False.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[GetOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def project(self) -> Iterable[str]:
        """The value of the ``project`` option, or ``[]`` if it was not set."""
        return self.get("project", [])

    @property
    def with_expiry(self) -> bool:
        """The value of the ``with_expiry`` option, or ``False`` if it was not set."""
        return self.get("with_expiry", False)


class GetReplicaOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetReplicaOptions`."""

    timeout: timedelta | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class GetReplicaOptions(dict):
    """Available options for a key-value get-replica operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[GetReplicaOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class InsertOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.InsertOptions`."""

    timeout: timedelta | None
    expiry: timedelta | None
    durability: DurabilityType | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class InsertOptions(dict):
    """Available options for a key-value insert operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[InsertOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)


class RemoveOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.RemoveOptions`."""

    timeout: timedelta | None
    cas: int | None
    durability: DurabilityType | None
    parent_span: RequestSpan | None


class RemoveOptions(dict):
    """Available options for a key-value remove operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[RemoveOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class ReplaceOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ReplaceOptions`."""

    timeout: timedelta | None
    expiry: timedelta | None
    cas: int | None
    preserve_expiry: bool | None
    durability: DurabilityType | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class ReplaceOptions(dict):
    """Available options for a key-value replace operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        preserve_expiry (bool, optional): Specifies that any existing expiry on the document should be preserved.
            Defaults to False.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ReplaceOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)


class ScanOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ScanOptions`."""

    timeout: timedelta | None
    ids_only: bool | None
    consistent_with: MutationState | None
    batch_byte_limit: int | None
    batch_item_limit: int | None
    batch_time_limit: timedelta | None
    transcoder: Transcoder | None
    concurrency: int | None
    parent_span: RequestSpan | None


class ScanOptions(dict):
    """Available options for a key-value scan operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        ids_only (bool, optional): Specifies that scan should only return document ids. Defaults to False.
        consistent_with (:class:`~couchbase.mutation_state.MutationState`, optional): Specifies a
            :class:`~couchbase.mutation_state.MutationState` which the operation should be consistent with.
        batch_byte_limit (int, optional): The limit applied to the number of bytes returned from the server for each
            partition batch. Defaults to 15000.
        batch_item_limit (int, optional): The limit applied to the number of items returned from the server for each
            partition batch. Defaults to 50.
        batch_time_limit (timedelta, optional): Not applied: the server takes no time limit for a scan batch.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        concurrency (int, optional): The upper bound on the number of vbuckets that should be scanned in parallel.
            Defaults to 1.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ScanOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class TouchOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TouchOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None


class TouchOptions(dict):
    """Available options for a key-value touch operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[TouchOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class UnlockOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.UnlockOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None


class UnlockOptions(dict):
    """Available options for a key-value unlock operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[UnlockOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class UpsertOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.UpsertOptions`."""

    timeout: timedelta | None
    expiry: timedelta | None
    preserve_expiry: bool | None
    durability: DurabilityType | None
    transcoder: Transcoder | None
    parent_span: RequestSpan | None


class UpsertOptions(dict):
    """Available options for a key-value upsert operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        preserve_expiry (bool, optional): Specifies that any existing expiry on the document should be preserved.
            Defaults to False.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[UpsertOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)


# ==========================================================================================
# Key-Value Multi
# ==========================================================================================


class ExistsMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ExistsMultiOptions`."""

    per_key_options: dict[str, ExistsOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class ExistsMultiOptions(dict):
    """Available options for a key-value multi-exists operation.

    Options can be set at a global level (i.e. for all exists operations handled with this multi-exists operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.ExistsOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.ExistsOptions`], optional): Specify
            :class:`~couchbase.options.ExistsOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ExistsMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
        ]


class GetAllReplicasMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAllReplicasMultiOptions`."""

    per_key_options: dict[str, GetAllReplicasOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    transcoder: Transcoder | None
    read_preference: ReadPreference | None


class GetAllReplicasMultiOptions(dict):
    """Available options for a key-value multi-get-all-replicas operation.

    Options can be set at a global level (i.e. for all get operations handled with this multi-get-all-replicas
    operation). Use *per_key_options* to set specific :class:`~couchbase.options.GetAllReplicasOptions` for specific
    keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.GetAllReplicasOptions`], optional): Specify
            :class:`~couchbase.options.GetAllReplicasOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        read_preference (:class:`~couchbase.replica_reads.ReadPreference`, optional): Specifies how the replica nodes
            will be selected. Defaults to no preference.
    """

    def __init__(self, **kwargs: Unpack[GetAllReplicasMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "transcoder",
            "read_preference",
        ]


class GetAndLockMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAndLockMultiOptions`."""

    per_key_options: dict[str, GetAndLockOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    transcoder: Transcoder | None


class GetAndLockMultiOptions(dict):
    """Available options for a key-value multi-lock operation.

    Options can be set at a global level (i.e. for all lock operations handled with this multi-lock operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.GetAndLockOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.GetAndLockOptions`], optional): Specify
            :class:`~couchbase.options.GetAndLockOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[GetAndLockMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "transcoder",
            "lock_time",
        ]


class GetAnyReplicaMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetAnyReplicaMultiOptions`."""

    per_key_options: dict[str, GetAnyReplicaOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    transcoder: Transcoder | None
    read_preference: ReadPreference | None


class GetAnyReplicaMultiOptions(dict):
    """Available options for a key-value multi-get-any-replica operation.

    Options can be set at a global level (i.e. for all get operations handled with this multi-get-any-replica
    operation). Use *per_key_options* to set specific :class:`~couchbase.options.GetAnyReplicaOptions` for specific
    keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.GetAnyReplicaOptions`], optional): Specify
            :class:`~couchbase.options.GetAnyReplicaOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
        read_preference (:class:`~couchbase.replica_reads.ReadPreference`, optional): Specifies how the replica nodes
            will be selected. Defaults to no preference.
    """

    def __init__(self, **kwargs: Unpack[GetAnyReplicaMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "transcoder",
            "read_preference",
        ]


class GetMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.GetMultiOptions`."""

    project: Iterable[str] | None
    with_expiry: bool | None
    per_key_options: dict[str, GetOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    transcoder: Transcoder | None


class GetMultiOptions(dict):
    """Available options for a key-value multi-get operation.

    Options can be set at a global level (i.e. for all get operations handled with this multi-get operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.GetOptions` for specific keys.

    Args:
        project (Iterable[str], optional): Not supported by a multi get, here or in *per_key_options*. Setting it raises
            :class:`~couchbase.exceptions.InvalidArgumentException`.
        with_expiry (bool, optional): Not supported by a multi get, here or in *per_key_options*.

            .. deprecated:: 4.7.0
                A multi get does not fetch the expiry, so it has no effect.
        per_key_options (dict[str, :class:`~couchbase.options.GetOptions`], optional): Specify
            :class:`~couchbase.options.GetOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[GetMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def project(self) -> Iterable[str]:
        """The value of the ``project`` option, or ``[]`` if it was not set."""
        return self.get("project", [])

    @property
    def with_expiry(self) -> bool:
        """The value of the ``with_expiry`` option, or ``False`` if it was not set."""
        return self.get("with_expiry", False)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "project",
            "with_expiry",
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "transcoder",
        ]


class InsertMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.InsertMultiOptions`."""

    per_key_options: dict[str, InsertOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    expiry: timedelta | None
    durability: DurabilityType | None
    transcoder: Transcoder | None


class InsertMultiOptions(dict):
    """Available options for a key-value multi-insert operation.

    Options can be set at a global level (i.e. for all insert operations handled with this multi-insert operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.InsertOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.InsertOptions`], optional): Specify
            :class:`~couchbase.options.InsertOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[InsertMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "expiry",
            "durability",
            "transcoder",
        ]


class RemoveMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.RemoveMultiOptions`."""

    per_key_options: dict[str, RemoveOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    cas: int | None
    durability: DurabilityType | None
    transcoder: Transcoder | None


class RemoveMultiOptions(dict):
    """Available options for a key-value multi-remove operation.

    Options can be set at a global level (i.e. for all remove operations handled with this multi-remove operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.RemoveOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.RemoveOptions`], optional): Specify
            :class:`~couchbase.options.RemoveOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): A remove carries no value to transcode.

            .. deprecated:: 4.7.0
                It has no effect.
    """

    def __init__(self, **kwargs: Unpack[RemoveMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "cas",
            "durability",
            "transcoder",
        ]


class ReplaceMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ReplaceMultiOptions`."""

    per_key_options: dict[str, ReplaceOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    expiry: timedelta | None
    cas: int | None
    preserve_expiry: bool | None
    durability: DurabilityType | None
    transcoder: Transcoder | None


class ReplaceMultiOptions(dict):
    """Available options for a key-value multi-replace operation.

    Options can be set at a global level (i.e. for all replace operations handled with this multi-replace operation).
    Use *per_key_options* to set specific :class:`~couchbase.options.ReplaceOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.ReplaceOptions`], optional): Specify
            :class:`~couchbase.options.ReplaceOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        preserve_expiry (bool, optional): Specifies that any existing expiry on the document should be preserved.
            Defaults to False.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[ReplaceMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "expiry",
            "cas",
            "preserve_expiry",
            "durability",
            "transcoder",
        ]


class TouchMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TouchMultiOptions`."""

    per_key_options: dict[str, TouchOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class TouchMultiOptions(dict):
    """Available options for a key-value multi-touch operation.

    Options can be set at a global level (i.e. for all touch operations handled with this multi-touch operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.TouchOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.TouchOptions`], optional): Specify
            :class:`~couchbase.options.TouchOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[TouchMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "expiry",
        ]


class UnlockMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.UnlockMultiOptions`."""

    per_key_options: dict[str, UnlockOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class UnlockMultiOptions(dict):
    """Available options for a key-value multi-unlock operation.

    Options can be set at a global level (i.e. for all unlock operations handled with this multi-unlock operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.UnlockOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.UnlockOptions`], optional): Specify
            :class:`~couchbase.options.UnlockOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[UnlockMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
        ]


class UpsertMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.UpsertMultiOptions`."""

    per_key_options: dict[str, UpsertOptions] | None
    return_exceptions: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    expiry: timedelta | None
    preserve_expiry: bool | None
    durability: DurabilityType | None
    transcoder: Transcoder | None


class UpsertMultiOptions(dict):
    """Available options for a key-value multi-upsert operation.

    Options can be set at a global level (i.e. for all upsert operations handled with this multi-upsert operation). Use
    *per_key_options* to set specific :class:`~couchbase.options.UpsertOptions` for specific keys.

    Args:
        per_key_options (dict[str, :class:`~couchbase.options.UpsertOptions`], optional): Specify
            :class:`~couchbase.options.UpsertOptions` per key.
        return_exceptions (bool, optional): If False, raise an Exception when encountered. If True return the Exception
            without raising. Defaults to True.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        expiry (timedelta, optional): Specifies the expiry time for this document.
        preserve_expiry (bool, optional): Specifies that any existing expiry on the document should be preserved.
            Defaults to False.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[UpsertMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)

    @classmethod
    def get_valid_keys(cls) -> list[str]:
        """**INTERNAL** The keys a multi operation reads from these options."""
        return [
            "per_key_options",
            "return_exceptions",
            "timeout",
            "parent_span",
            "expiry",
            "preserve_expiry",
            "durability",
            "transcoder",
        ]


# ==========================================================================================
# Query
# ==========================================================================================


class QueryOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.QueryOptions`."""

    client_context_id: str | None
    raw: dict[str, JSONType] | None
    adhoc: bool | None
    max_parallelism: int | None
    pipeline_batch: int | None
    pipeline_cap: int | None
    profile: QueryProfile | None
    scan_cap: int | None
    scan_wait: timedelta | None
    metrics: bool | None
    named_parameters: dict[str, JSONType] | None
    positional_parameters: Iterable[JSONType] | None
    read_only: bool | None
    timeout: timedelta | None
    scan_consistency: QueryScanConsistency | None
    query_context: str | None
    flex_index: bool | None
    preserve_expiry: bool | None
    use_replica: bool | None
    consistent_with: MutationState | None
    send_to_node: str | None
    parent_span: RequestSpan | None
    serializer: Serializer | None


class QueryOptions(dict):
    """Available options for a N1QL (SQL++) query.

    Args:
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        raw (dict[str, JSONType], optional): Specifies any additional parameters which should be passed to the query
            engine when executing the query.
        adhoc (bool, optional): Specifies whether this is an ad-hoc query, or if it should be prepared for faster
            execution in the future. Defaults to True.
        max_parallelism (int, optional): This is an advanced option, see the query service reference for more
            information on the proper use and tuning of this option.
        pipeline_batch (int, optional): This is an advanced option, see the query service reference for more information
            on the proper use and tuning of this option.
        pipeline_cap (int, optional): This is an advanced option, see the query service reference for more information
            on the proper use and tuning of this option.
        profile (:class:`~couchbase.n1ql.QueryProfile`, optional): Specifies the level of profiling that should be used
            for the query. Defaults to `Off`.
        scan_cap (int, optional): This is an advanced option, see the query service reference for more information on
            the proper use and tuning of this option.
        scan_wait (timedelta, optional): This is an advanced option, see the query service reference for more
            information on the proper use and tuning of this option.
        metrics (bool, optional): Specifies whether metrics should be captured as part of the execution of the query.
            Defaults to False.
        named_parameters (dict[str, JSONType], optional): Named values to be used for the placeholders within the query.
        positional_parameters (Iterable[JSONType], optional): Positional values to be used for the placeholders within
            the query.
        read_only (bool, optional): Specifies that this query should be executed in read-only mode, disabling the
            ability for the query to make any changes to the data. Defaults to False.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        scan_consistency (:class:`~couchbase.n1ql.QueryScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        query_context (str, optional): Specifies the context within which this query should be executed. This can be
            scoped to a scope or a collection within the dataset.
        flex_index (bool, optional): Specifies whether flex-indexes should be enabled. Allowing the use of full-text
            search from the query service. Defaults to False.
        preserve_expiry (bool, optional): Specifies that any existing expiry on the document should be preserved.
            Defaults to False.
        use_replica (bool, optional): Specifies that the query engine should use replica nodes for KV fetches if the
            active node is down.
        consistent_with (:class:`~couchbase.mutation_state.MutationState`, optional): Specifies a
            :class:`~couchbase.mutation_state.MutationState` which the operation should be consistent with.
        send_to_node (str, optional): The node to send the query to, rather than one the SDK chooses.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
    """

    def __init__(self, **kwargs: Unpack[QueryOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Conversational Query
# ==========================================================================================


class ConversationalModelOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalModelOptions`."""

    provider: str | None
    name: str | None
    endpoint: str | None
    output_token_limit: int | None
    moderation: bool | None
    raw: dict[str, JSONType] | None


class ConversationalModelOptions(dict):
    """The model Query asks to turn a prompt into a statement.

    Only ``provider`` and ``name`` can be given with a Capella credential; the SDK refuses the others with
    :class:`~couchbase.exceptions.InvalidArgumentException`.

    Args:
        provider (str, optional): The model's provider, sent as given.
        name (str, optional): The model's name, sent as given.
        endpoint (str, optional): The provider's URL for the model.  It can be used without a credential.
        output_token_limit (int, optional): The most tokens the model may return.
        moderation (bool, optional): Whether the provider moderates the model's input and output.
        raw (dict[str, JSONType], optional): Further model settings this class does not name, sent to Query as
            they are.  An option above wins over an entry of the same name.  An empty key, ``cred_id`` and
            ``api_key`` are refused: pass a credential as a
            :class:`~couchbase.conversational_query.ConversationalModelCredential`.
            The repr hides the values.
    """

    def __init__(self, **kwargs: Unpack[ConversationalModelOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    def __repr__(self) -> str:
        # The raw values can hold provider secrets, so only their keys are shown, and a raw that is not a dict is
        # hidden whole.  So is the value of a key this class does not name, since the repr cannot tell what it holds.
        def shown(key: str, value: Any) -> Any:
            if key == 'raw':
                return {k: redacted(v) for k, v in value.items()} if isinstance(value, dict) else redacted(value)
            return value if key in ConversationalModelOptionsKwargs.__annotations__ else redacted(value)

        return fields_repr(self, **{k: shown(k, v) for k, v in self.items()})


# The Query parameters that carry the model's credential and configuration (RFC 86).
_SECRET_QUERY_PARAMETERS = ('natural_cred', 'natural_config')


def _shown_raw(raw: Any) -> Any:
    """Query parameters as a repr shows them, without the values of those that carry the model's credential."""
    if not isinstance(raw, Mapping):
        return raw
    return {k: redacted(v) if k in _SECRET_QUERY_PARAMETERS else v for k, v in raw.items()}


def _repr_with_model(options: dict[str, Any]) -> str:
    # A model given as another mapping is shown the way ConversationalModelOptions shows one.
    shown = dict(options)
    model = shown.get('model')
    if isinstance(model, Mapping) and not isinstance(model, ConversationalModelOptions):
        shown['model'] = ConversationalModelOptions()
        shown['model'].update(model)
    if 'raw' in shown:
        shown['raw'] = _shown_raw(shown['raw'])
    # Imported here: conversational_query imports this module.
    from couchbase.common.conversational_query import ConversationalModelCredential
    credential = shown.get('credential')
    if credential is not None and not isinstance(credential, ConversationalModelCredential):
        # Only a credential hides its own secrets, so anything else given in its place is hidden whole.
        shown['credential'] = redacted(credential)
    return dict.__repr__(shown)


class ConversationalQueryOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalQueryOptions`."""

    model: ConversationalModelOptions | None
    credential: ConversationalModelCredential | None
    hint: str | None
    execute: bool | None
    output: ConversationalOutput | None
    use_knowledge: bool | None
    scan_consistency: QueryScanConsistency | None
    consistent_with: MutationState | None
    scan_wait: timedelta | None
    use_replica: bool | None
    client_context_id: str | None
    metrics: bool | None
    profile: QueryProfile | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    raw: dict[str, JSONType] | None


class ConversationalQueryOptions(dict):
    """Available options for a one-shot Conversational Query.

    Args:
        model (:class:`~couchbase.options.ConversationalModelOptions`, optional): The model to use.
        credential (:class:`~couchbase.conversational_query.ConversationalModelCredential`, optional): How Query
            authenticates to the model's provider.
        hint (str, optional): Guidance for the model, sent with the prompt.
        execute (bool, optional): Whether Query may run the statement it generates.  Query's default is True, and
            True does not promise the statement runs: enable ``metrics`` and read
            :meth:`~couchbase.conversational_query.ConversationalMetaData.generated_statement_executed`.
        output (:class:`~couchbase.conversational_query.ConversationalOutput`, optional): What kind of
            statement to generate.  Defaults to SQL++.
        use_knowledge (bool, optional): Whether Query may use the Knowledge entries configured in it.  Defaults to
            False.
        scan_consistency (:class:`~couchbase.n1ql.QueryScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        consistent_with (:class:`~couchbase.mutation_state.MutationState`, optional): Specifies a
            :class:`~couchbase.mutation_state.MutationState` which the operation should be consistent with.
        scan_wait (timedelta, optional): This is an advanced option, see the query service reference for more
            information on the proper use and tuning of this option.
        use_replica (bool, optional): Specifies that the query engine should use replica nodes for KV fetches if the
            active node is down.
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        metrics (bool, optional): Specifies whether metrics should be captured as part of the execution of the query.
            Defaults to False.
        profile (:class:`~couchbase.n1ql.QueryProfile`, optional): Specifies the level of profiling that should be used
            for the query. Defaults to `Off`.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        raw (dict[str, JSONType], optional): Specifies any additional parameters which should be passed to the query
            engine when executing the query.
    """

    def __init__(self, **kwargs: Unpack[ConversationalQueryOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    __repr__ = _repr_with_model


class ConversationalBeginChatOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalBeginChatOptions`."""

    model: ConversationalModelOptions | None
    credential: ConversationalModelCredential | None
    inactivity_timeout: timedelta | None
    use_knowledge: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class ConversationalBeginChatOptions(dict):
    """Available options for beginning a Conversational Query chat.

    Args:
        model (:class:`~couchbase.options.ConversationalModelOptions`, optional): The model the chat uses.  It is
            kept by the chat and sent with each ask, not with the begin.
        credential (:class:`~couchbase.conversational_query.ConversationalModelCredential`, optional): How Query
            authenticates to the model's provider.  Kept by the chat like ``model``.
        inactivity_timeout (timedelta, optional): How long Query keeps the chat while it is not used, sent in whole
            seconds, rounded up.  Query's default and minimum are currently one hour.  The SDK does not check the
            minimum: Query refuses a shorter timeout with error 19246, raised as
            :class:`~couchbase.exceptions.InvalidArgumentException`.
        use_knowledge (bool, optional): Whether the chat may use the Knowledge entries configured in Query.  Defaults
            to False.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ConversationalBeginChatOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    __repr__ = _repr_with_model


class ConversationalAttachChatOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalAttachChatOptions`."""

    model: ConversationalModelOptions | None
    credential: ConversationalModelCredential | None


class ConversationalAttachChatOptions(dict):
    """Available options for attaching to a Conversational Query chat from its handle.

    Args:
        model (:class:`~couchbase.options.ConversationalModelOptions`, optional): The model the attached chat
            uses.  Nothing is taken from the chat the handle came from.  With a Capella credential, if neither
            ``provider`` nor ``name`` is given, Query can reuse the provider and model the chat used before, for an
            ask or a summarizing pause.
        credential (:class:`~couchbase.conversational_query.ConversationalModelCredential`, optional): How Query
            authenticates to the model's provider.
    """

    def __init__(self, **kwargs: Unpack[ConversationalAttachChatOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    __repr__ = _repr_with_model


class ConversationalAskOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalAskOptions`."""

    hint: str | None
    execute: bool | None
    output: ConversationalOutput | None
    scan_consistency: QueryScanConsistency | None
    consistent_with: MutationState | None
    scan_wait: timedelta | None
    use_replica: bool | None
    client_context_id: str | None
    metrics: bool | None
    profile: QueryProfile | None
    timeout: timedelta | None
    parent_span: RequestSpan | None
    raw: dict[str, JSONType] | None


class ConversationalAskOptions(dict):
    """Available options for asking in a Conversational Query chat.

    Args:
        hint (str, optional): Guidance for the model, sent with the prompt.
        execute (bool, optional): Whether Query may run the statement it generates.  Query's default is True, and
            True does not promise the statement runs: enable ``metrics`` and read
            :meth:`~couchbase.conversational_query.ConversationalMetaData.generated_statement_executed`.
        output (:class:`~couchbase.conversational_query.ConversationalOutput`, optional): What kind of
            statement to generate.  Defaults to SQL++.
        scan_consistency (:class:`~couchbase.n1ql.QueryScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        consistent_with (:class:`~couchbase.mutation_state.MutationState`, optional): Specifies a
            :class:`~couchbase.mutation_state.MutationState` which the operation should be consistent with.
        scan_wait (timedelta, optional): This is an advanced option, see the query service reference for more
            information on the proper use and tuning of this option.
        use_replica (bool, optional): Specifies that the query engine should use replica nodes for KV fetches if the
            active node is down.
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        metrics (bool, optional): Specifies whether metrics should be captured as part of the execution of the query.
            Defaults to False.
        profile (:class:`~couchbase.n1ql.QueryProfile`, optional): Specifies the level of profiling that should be used
            for the query. Defaults to `Off`.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        raw (dict[str, JSONType], optional): Specifies any additional parameters which should be passed to the query
            engine when executing the query.
    """

    def __init__(self, **kwargs: Unpack[ConversationalAskOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    __repr__ = _repr_with_model


class ConversationalPauseOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalPauseOptions`."""

    summarize: bool | None
    timeout: timedelta | None
    parent_span: RequestSpan | None


class ConversationalPauseOptions(dict):
    """Available options for pausing a Conversational Query chat.

    Args:
        summarize (bool, optional): Whether Query may have the model summarize the chat before saving it.  Query's
            default is True.  When False, the chat's model and credential are not sent.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ConversationalPauseOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class ConversationalResumeOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalResumeOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None


class ConversationalResumeOptions(dict):
    """Available options for resuming a Conversational Query chat.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ConversationalResumeOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class ConversationalEndOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ConversationalEndOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None


class ConversationalEndOptions(dict):
    """Available options for ending a Conversational Query chat.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``query_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[ConversationalEndOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Search
# ==========================================================================================


class SearchOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.SearchOptions`."""

    client_context_id: str | None
    raw: dict[str, JSONType] | None
    limit: int | None
    skip: int | None
    timeout: timedelta | None
    explain: bool | None
    fields: list[str] | None
    highlight_style: HighlightStyle | None
    highlight_fields: list[str] | None
    scan_consistency: SearchScanConsistency | None
    consistent_with: MutationState | None
    facets: dict[str, Facet] | None
    sort: Sequence[str] | Sequence[Sort] | None
    disable_scoring: bool | None
    scoring: SearchScoring | None
    scope_name: str | None
    collections: list[str] | None
    include_locations: bool | None
    serializer: Serializer | None
    show_request: bool | None
    log_request: bool | None
    log_response: bool | None
    parent_span: RequestSpan | None


class SearchOptions(dict):
    """Available options for a search (FTS) query.

    Args:
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        raw (dict[str, JSONType], optional): Specifies any additional parameters which should be passed to the query
            engine when executing the query.
        limit (int, optional): Specifies the limit to the number of results that should be returned.
        skip (int, optional): Specifies the number of results to skip from the index before returning results.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``search_timeout``,
            from :class:`~couchbase.options.ClusterTimeoutOptions`.
        explain (bool, optional): Configures whether the result should contain the execution plan for the search query.
            Defaults to False.
        fields (list[str], optional): Specifies the list of fields which should be searched.
        highlight_style (:class:`~couchbase.search.HighlightStyle`, optional): Specifies the mode used for highlighting.
        highlight_fields (list[str], optional): Specifies the list of fields that should be highlighted.
        scan_consistency (:class:`~couchbase.search.SearchScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        consistent_with (:class:`~couchbase.mutation_state.MutationState`, optional): Specifies a
            :class:`~couchbase.mutation_state.MutationState` which the operation should be consistent with.
        facets (dict[str, :class:`~couchbase.search.Facet`], optional): Specifies any facets that should be included in
            the search query.
        sort (Sequence[str] | Sequence[:class:`~couchbase.search.Sort`], optional): Specifies a list of fields or search
            :class:`~couchbase.search.Sort`'s to use when sorting the result sets.
        disable_scoring (bool, optional): Specifies that scoring should be disabled. This improves performance but makes
            it impossible to sort based on how well a particular result scored. Defaults to False.

            .. deprecated:: 4.7.0
                Use ``scoring`` with :class:`~couchbase.search_scoring.ScoringNone` instead.
        scoring (:class:`~couchbase.search_scoring.SearchScoring`, optional): Controls result scoring and how a hybrid
            request combines FTS and vector results into one ranked list. Cannot be combined with
            ``disable_scoring=True``.
        scope_name (str, optional): Specifies the scope which should be searched as part of the search query.

            .. deprecated:: 4.7.0
                Use ``Scope.search()`` instead.
        collections (list[str], optional): Specifies the collections which should be searched as part of the search
            query.
        include_locations (bool, optional): If set to True, will include the locations in the search result. Defaults to
            False.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
        show_request (bool, optional): Specifies if the search response should contain the request for the search query.
        log_request (bool, optional): **UNCOMMITTED** Specifies if search request body should appear the log. Defaults
            to False.
        log_response (bool, optional): **UNCOMMITTED** Specifies if search response should appear in the log. Defaults
            to False.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
    """

    def __init__(self, **kwargs: Unpack[SearchOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class VectorSearchOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.VectorSearchOptions`."""

    vector_query_combination: VectorQueryCombination | None


class VectorSearchOptions(dict):
    """Available options for a FTS vector search.

    Args:
        vector_query_combination (:class:`~couchbase.vector_search.VectorQueryCombination`, optional): Specifies logical
            operation to use with multiple vector queries.
    """

    def __init__(self, **kwargs: Unpack[VectorSearchOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Subdocument
# ==========================================================================================


class LookupInAllReplicasOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.LookupInAllReplicasOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None
    serializer: Serializer | None
    read_preference: ReadPreference | None


class LookupInAllReplicasOptions(dict):
    """Available options for a subdocument lookup-in-all-replicas operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
        read_preference (:class:`~couchbase.replica_reads.ReadPreference`, optional): Specifies how the replica nodes
            will be selected. Defaults to no preference.
    """

    def __init__(self, **kwargs: Unpack[LookupInAllReplicasOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class LookupInAnyReplicaOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.LookupInAnyReplicaOptions`."""

    timeout: timedelta | None
    parent_span: RequestSpan | None
    serializer: Serializer | None
    read_preference: ReadPreference | None


class LookupInAnyReplicaOptions(dict):
    """Available options for a subdocument lookup-in-any-replica operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
        read_preference (:class:`~couchbase.replica_reads.ReadPreference`, optional): Specifies how the replica nodes
            will be selected. Defaults to no preference.
    """

    def __init__(self, **kwargs: Unpack[LookupInAnyReplicaOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class LookupInOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.LookupInOptions`."""

    timeout: timedelta | None
    access_deleted: bool | None
    parent_span: RequestSpan | None
    serializer: Serializer | None


class LookupInOptions(dict):
    """Available options for a subdocument lookup-in operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        access_deleted (bool, optional): Whether the operation may access a deleted document's extended attributes.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
    """

    def __init__(self, **kwargs: Unpack[LookupInOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class MutateInOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.MutateInOptions`."""

    timeout: timedelta | None
    expiry: timedelta | None
    cas: int | None
    durability: DurabilityType | None
    store_semantics: StoreSemantics | None
    access_deleted: bool | None
    preserve_expiry: bool | None
    parent_span: RequestSpan | None
    serializer: Serializer | None


class MutateInOptions(dict):
    """Available options for a subdocument mutate-in operation.

    Args:
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``kv_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        expiry (timedelta, optional): Specifies the expiry time for this document. Cannot be combined with
            `preserve_expiry`.
        cas (int, optional): If specified, indicates that operation should be failed if the CAS has changed from this
            value, indicating that the document has changed.
        durability (:class:`~couchbase.durability.DurabilityType`, optional): Specifies the level of durability for this
            operation.
        store_semantics (:class:`~couchbase.subdocument.StoreSemantics`, optional): Specifies the store semantics to use
            for this operation.
        access_deleted (bool, optional): Whether the operation may access a deleted document's extended attributes.
        preserve_expiry (bool, optional): Specifies that any existing expiry on the document should be preserved.
            Defaults to False.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
    """

    def __init__(self, **kwargs: Unpack[MutateInOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)

    @property
    def expiry(self) -> timedelta | None:
        """The value of the ``expiry`` option, or ``None`` if it was not set."""
        return self.get("expiry", None)


# ==========================================================================================
# Transactions
# ==========================================================================================


class TransactionConfigKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionConfig`."""

    expiration_time: timedelta | None
    metadata_collection: TransactionKeyspace | None
    durability: ServerDurability | None
    cleanup_window: timedelta | None
    kv_timeout: timedelta | None
    cleanup_lost_attempts: bool | None
    cleanup_client_attempts: bool | None
    scan_consistency: QueryScanConsistency | None
    timeout: timedelta | None


class TransactionConfig(dict):
    """The configuration of the transactions a cluster runs.

    Set it through ``transaction_config`` on :class:`~couchbase.options.ClusterOptions`.
    :class:`~couchbase.options.TransactionOptions` overrides some of it for a single transaction.

    Args:
        expiration_time (timedelta, optional): Maximum amount of time a transaction can take before rolling back.

            .. deprecated:: 4.1.10
                Use ``timeout`` instead.
        metadata_collection (:class:`~couchbase.transactions.TransactionKeyspace`, optional): The collection to store
            transaction metadata in.
        durability (:class:`~couchbase.durability.ServerDurability`, optional): Specifies the level of durability for
            this operation.
        cleanup_window (timedelta, optional): The query metadata is cleaned up over a the cleanup_window. Longer windows
            mean less background activity, shorter intervals will clean things faster.
        kv_timeout (timedelta, optional): KV operations timeout.

            .. deprecated:: 4.1.10
                It has no effect. Transactions use the cluster's ``kv_durable_timeout``.
        cleanup_lost_attempts (bool, optional): Whether to look for, in the background, transactions that were lost and
            clean them up. See ``cleanup_window``.
        cleanup_client_attempts (bool, optional): Whether to clean up, in the background, the transactions this client
            attempted.
        scan_consistency (:class:`~couchbase.n1ql.QueryScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        timeout (timedelta, optional): The maximum time a transaction may run, across all its attempts, before it
            expires. Defaults to 15 seconds.
    """

    def __init__(self, **kwargs: Unpack[TransactionConfigKwargs]) -> None:
        provided: dict[str, Any] = dict(kwargs)
        super().__init__(transaction_args("TransactionConfig", provided))


class TransactionGetMultiOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionGetMultiOptions`."""

    mode: TransactionGetMultiMode | None


class TransactionGetMultiOptions(dict):
    """Available options for transaction get_multi operation.

    Args:
        mode (:class:`~couchbase.transactions.TransactionGetMultiMode`, optional): Specifies the mode to use for this
            specific operation. Defaults to `PrioritiseLatency`.
    """

    def __init__(self, **kwargs: Unpack[TransactionGetMultiOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class TransactionGetMultiReplicasFromPreferredServerGroupOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionGetMultiReplicasFromPreferredServerGroupOptions`."""  # noqa: E501

    mode: TransactionGetMultiReplicasFromPreferredServerGroupMode | None


class TransactionGetMultiReplicasFromPreferredServerGroupOptions(dict):
    """Available options for transaction get_multi_replicas_from_preferred_server_group operation.

    Args:
        mode (:class:`~couchbase.transactions.TransactionGetMultiReplicasFromPreferredServerGroupMode`, optional):
            Specifies the mode to use for this specific operation. Defaults to `PrioritiseLatency`.
    """

    def __init__(self, **kwargs: Unpack[TransactionGetMultiReplicasFromPreferredServerGroupOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class TransactionGetOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionGetOptions`."""

    transcoder: Transcoder | None


class TransactionGetOptions(dict):
    """Available options for transaction get operation.

    Args:
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[TransactionGetOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class TransactionGetReplicaFromPreferredServerGroupOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionGetReplicaFromPreferredServerGroupOptions`."""

    transcoder: Transcoder | None


class TransactionGetReplicaFromPreferredServerGroupOptions(dict):
    """Available options for transaction get_replica_from_preferred_server_group operation.

    Args:
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[TransactionGetReplicaFromPreferredServerGroupOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class TransactionInsertOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionInsertOptions`."""

    transcoder: Transcoder | None


class TransactionInsertOptions(dict):
    """Available options for transaction insert operation.

    Args:
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[TransactionInsertOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


class TransactionOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionOptions`."""

    expiration_time: timedelta | None
    metadata_collection: TransactionKeyspace | None
    durability: ServerDurability | None
    kv_timeout: timedelta | None
    scan_consistency: QueryScanConsistency | None
    timeout: timedelta | None


class TransactionOptions(dict):
    """Available options for a single transaction.

    Each one set here overrides the cluster's :class:`~couchbase.options.TransactionConfig` for this transaction.

    Args:
        expiration_time (timedelta, optional): Maximum amount of time a transaction can take before rolling back.

            .. deprecated:: 4.1.10
                Use ``timeout`` instead.
        metadata_collection (:class:`~couchbase.transactions.TransactionKeyspace`, optional): The collection to store
            transaction metadata in.
        durability (:class:`~couchbase.durability.ServerDurability`, optional): Specifies the level of durability for
            this operation.
        kv_timeout (timedelta, optional): KV operations timeout.

            .. deprecated:: 4.1.10
                It has no effect. Transactions use the cluster's ``kv_durable_timeout``.
        scan_consistency (:class:`~couchbase.n1ql.QueryScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        timeout (timedelta, optional): The maximum time this transaction may run, across all its attempts, before it
            expires. Defaults to the ``timeout`` of the cluster's :class:`~couchbase.options.TransactionConfig`.
    """

    def __init__(self, **kwargs: Unpack[TransactionOptionsKwargs]) -> None:
        provided: dict[str, Any] = dict(kwargs)
        super().__init__(transaction_args("TransactionOptions", provided))


class TransactionQueryOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionQueryOptions`."""

    client_context_id: str | None
    raw: dict[str, JSONType] | None
    adhoc: bool | None
    max_parallelism: int | None
    pipeline_batch: int | None
    pipeline_cap: int | None
    profile: QueryProfile | None
    scan_cap: int | None
    scan_wait: timedelta | None
    metrics: bool | None
    named_parameters: dict[str, JSONType] | None
    positional_parameters: Iterable[JSONType] | None
    read_only: bool | None
    scan_consistency: QueryScanConsistency | None
    scope: ScopeKeyspace | None


class TransactionQueryOptions(dict):
    """Available options for a query run inside a transaction.

    Args:
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        raw (dict[str, JSONType], optional): Specifies any additional parameters which should be passed to the query
            engine when executing the query.
        adhoc (bool, optional): Specifies whether this is an ad-hoc query, or if it should be prepared for faster
            execution in the future. Defaults to True.
        max_parallelism (int, optional): This is an advanced option, see the query service reference for more
            information on the proper use and tuning of this option.
        pipeline_batch (int, optional): This is an advanced option, see the query service reference for more information
            on the proper use and tuning of this option.
        pipeline_cap (int, optional): This is an advanced option, see the query service reference for more information
            on the proper use and tuning of this option.
        profile (:class:`~couchbase.n1ql.QueryProfile`, optional): Specifies the level of profiling that should be used
            for the query. Defaults to `Off`.
        scan_cap (int, optional): This is an advanced option, see the query service reference for more information on
            the proper use and tuning of this option.
        scan_wait (timedelta, optional): This is an advanced option, see the query service reference for more
            information on the proper use and tuning of this option.
        metrics (bool, optional): Specifies whether metrics should be captured as part of the execution of the query.
            Defaults to True.
        named_parameters (dict[str, JSONType], optional): Named values to be used for the placeholders within the query.
        positional_parameters (Iterable[JSONType], optional): Positional values to be used for the placeholders within
            the query.
        read_only (bool, optional): Specifies that this query should be executed in read-only mode, disabling the
            ability for the query to make any changes to the data. Defaults to False.
        scan_consistency (:class:`~couchbase.n1ql.QueryScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        scope (ScopeKeyspace, optional): Specify the scope of the query.
    """

    def __init__(self, **kwargs: Unpack[TransactionQueryOptionsKwargs]) -> None:
        provided: dict[str, Any] = dict(kwargs)
        super().__init__(transaction_args("TransactionQueryOptions", provided))

    def split_scope_qualifier(self, remove_backticks: bool | None = True) -> tuple[str, str] | None:
        """The bucket and scope a `scope` was given for, or nothing if none was.

        Read from the scope's own two names rather than from a qualifier string assembled out
        of them, which is one parse and one format fewer.
        """
        scope = self.get('scope', None)
        if scope is None:
            return None
        bucket, name = scope.bucket_name, scope.name
        if remove_backticks:
            return bucket.replace('`', ''), name.replace('`', '')
        return bucket, name


class TransactionReplaceOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.TransactionReplaceOptions`."""

    transcoder: Transcoder | None


class TransactionReplaceOptions(dict):
    """Available options for transaction replace operation.

    Args:
        transcoder (:class:`~couchbase.transcoder.Transcoder`, optional): Specifies an explicit transcoder to use for
            this specific operation. Defaults to :class:`~couchbase.transcoder.JSONTranscoder`.
    """

    def __init__(self, **kwargs: Unpack[TransactionReplaceOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


# ==========================================================================================
# Value Types
# ==========================================================================================


class ConstrainedInt:
    """An integer a subclass checks against the range it states.

    Args:
        value (:class:`~couchbase.options.AcceptableInts`): The value to initialise this with.
    """

    def __init__(self, value: AcceptableInts) -> None:
        self.value = type(self).verify_value(value)

    @classmethod
    def min(cls) -> int:
        """Get the smallest value the class accepts.

        Returns:
            int: The smallest value the class accepts.
        """
        raise NotImplementedError()

    @classmethod
    def max(cls) -> int:
        """Get the largest value the class accepts.

        Returns:
            int: The largest value the class accepts.
        """
        raise NotImplementedError()

    @classmethod
    def verify_value(cls, value: AcceptableInts) -> int:
        """Check that a value is an integer in the class's range.

        Args:
            value (:class:`~couchbase.options.AcceptableInts`): The value to check.

        Returns:
            int: The value, as an ``int``.

        Raises:
            :class:`~couchbase.exceptions.InvalidArgumentException`: If the value is not an integer in range.
        """
        held = getattr(value, "value", value)
        if not isinstance(held, int) or not (cls.min() <= held <= cls.max()):
            raise InvalidArgumentException(
                "An integer between {} and {} inclusive is required.".format(cls.min(), cls.max()))
        return held

    @classmethod
    def is_valid(cls, value: AcceptableInts) -> bool:
        """Get whether a value is an instance of the class.

        Args:
            value (:class:`~couchbase.options.AcceptableInts`): The value to check.

        Returns:
            bool: ``True`` if the value is an instance of the class.
        """
        return isinstance(value, cls)

    def __int__(self) -> int:
        return self.value

    def __index__(self) -> int:
        return self.value

    def __neg__(self) -> int:
        return -self.value

    def __add__(self, other: SupportsInt) -> ConstrainedInt:
        return type(self)(self.value + int(other))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, (int, ConstrainedInt)) and self.value == int(other)

    def __gt__(self, other: SupportsInt) -> bool:
        return self.value > int(other)

    def __ge__(self, other: SupportsInt) -> bool:
        return self.value >= int(other)

    def __lt__(self, other: SupportsInt) -> bool:
        return self.value < int(other)

    def __le__(self, other: SupportsInt) -> bool:
        return self.value <= int(other)

    def __hash__(self) -> int:
        return hash(self.value)

    def __repr__(self) -> str:
        return f'{type(self).__name__}({self.value})'


class DeltaValue(ConstrainedInt):
    """An integer between 0 and 0x7FFFFFFFFFFFFFFF inclusive.

    Used as an argument for :meth:`~couchbase.binary_collection.BinaryCollection.increment` and
    :meth:`~couchbase.binary_collection.BinaryCollection.decrement`.

    Args:
        value (:class:`~couchbase.options.AcceptableInts`): The value to initialise this with.
    """

    def __init__(self, value: AcceptableInts) -> None:
        super().__init__(value)

    @classmethod
    def min(cls) -> int:
        """Get the smallest value the class accepts.

        Returns:
            int: The smallest value the class accepts.
        """
        return 0

    @classmethod
    def max(cls) -> int:
        """Get the largest value the class accepts.

        Returns:
            int: The largest value the class accepts.
        """
        return 0x7FFFFFFFFFFFFFFF


class SignedInt64(ConstrainedInt):
    """An integer between -0x8000000000000000 and 0x7FFFFFFFFFFFFFFF inclusive.

    Args:
        value (:class:`~couchbase.options.AcceptableInts`): The value to initialise this with.
    """

    def __init__(self, value: AcceptableInts) -> None:
        super().__init__(value)

    @classmethod
    def min(cls) -> int:
        """Get the smallest value the class accepts.

        Returns:
            int: The smallest value the class accepts.
        """
        return -0x8000000000000000

    @classmethod
    def max(cls) -> int:
        """Get the largest value the class accepts.

        Returns:
            int: The largest value the class accepts.
        """
        return 0x7FFFFFFFFFFFFFFF


@Supportability.class_deprecated("an int")
class UnsignedInt32(ConstrainedInt):
    """An integer between 0x00000000 and 0x80000000 inclusive.

    .. deprecated:: 4.7.0
        Use an int instead.

    Args:
        value (:class:`~couchbase.options.AcceptableInts`): The value to initialise this with.
    """

    def __init__(self, value: AcceptableInts) -> None:
        super().__init__(value)

    @classmethod
    def min(cls) -> int:
        """Get the smallest value the class accepts.

        Returns:
            int: The smallest value the class accepts.
        """
        return 0x00000000

    @classmethod
    def max(cls) -> int:
        """Get the largest value the class accepts.

        Returns:
            int: The largest value the class accepts.
        """
        return 0x80000000


class UnsignedInt64(ConstrainedInt):
    """An integer between 0x0000000000000000 and 0x8000000000000000 inclusive.

    Args:
        value (:class:`~couchbase.options.AcceptableInts`): The value to initialise this with.
    """

    def __init__(self, value: AcceptableInts) -> None:
        super().__init__(value)

    @classmethod
    def min(cls) -> int:
        """Get the smallest value the class accepts.

        Returns:
            int: The smallest value the class accepts.
        """
        return 0x0000000000000000

    @classmethod
    def max(cls) -> int:
        """Get the largest value the class accepts.

        Returns:
            int: The largest value the class accepts.
        """
        return 0x8000000000000000


# ==========================================================================================
# Views
# ==========================================================================================


class ViewOptionsKwargs(TypedDict, total=False):
    """The keyword arguments of :class:`~couchbase.options.ViewOptions`."""

    client_context_id: str | None
    raw: dict[str, str] | None
    limit: int | None
    skip: int | None
    timeout: timedelta | None
    scan_consistency: ViewScanConsistency | None
    startkey: JSONType | None
    endkey: JSONType | None
    startkey_docid: str | None
    endkey_docid: str | None
    inclusive_end: bool | None
    group: bool | None
    group_level: int | None
    key: JSONType | None
    keys: Sequence[JSONType] | None
    order: ViewOrdering | None
    reduce: bool | None
    on_error: ViewErrorMode | None
    debug: bool | None
    namespace: DesignDocumentNamespace | None
    query_string: list[str] | None
    full_set: bool | None
    parent_span: RequestSpan | None
    serializer: Serializer | None


class ViewOptions(dict):
    """Available options for a view query.

    Args:
        client_context_id (str, optional): The returned client context id for this query. Defaults to a generated UUID.
        raw (dict[str, str], optional): Specifies any additional parameters which should be passed to the query engine
            when executing the query.
        limit (int, optional): Specifies the limit to the number of results that should be returned.
        skip (int, optional): Specifies the number of results to skip from the index before returning results.
        timeout (timedelta, optional): The timeout for this operation. Defaults to the cluster's ``views_timeout``, from
            :class:`~couchbase.options.ClusterTimeoutOptions`.
        scan_consistency (:class:`~couchbase.views.ViewScanConsistency`, optional): Specifies the consistency
            requirements when executing the query. Defaults to `NotBounded`.
        startkey (JSONType, optional): Specifies the first key that should be included in the results.
        endkey (JSONType, optional): Specifies the last key that should be included in the results.
        startkey_docid (str, optional): Specifies the first document ID that should be included in the results.
        endkey_docid (str, optional): Specifies the last document ID that should be included in the results.
        inclusive_end (bool, optional): Specifies whether the end key should be considered inclusive or exclusive.
            Defaults to True.
        group (bool, optional): Specifies whether the results should be grouped together.
        group_level (int, optional): Specifies the level to which results should be group.
        key (JSONType, optional): Specifies a specific key which should be fetched from the index.
        keys (Sequence[JSONType], optional): Specifies a list of keys which should be fetched from the index.
        order (:class:`~couchbase.views.ViewOrdering`, optional): Specifies the ordering that should be used when
            returning results.
        reduce (bool, optional): Specifies whether reduction should be performed as part of the view query.
        on_error (:class:`~couchbase.views.ViewErrorMode`, optional): Specifies the error-handling behaviour that should
            be used when an error occurs.
        debug (bool, optional): Whether the view service should include debug information in the response.
        namespace (:class:`~couchbase.management.views.DesignDocumentNamespace`, optional): Specifies the namespace for
            the design document. Defaults to ``Development``.
        query_string (list[str], optional): Raw query string parameters, each written ``key=value``, added to the view
            request.
        full_set (bool, optional): Specifies whether the query should force the entire set of document in the index to
            be included in the result. Defaults to False.
        parent_span (:class:`~couchbase.observability.tracing.RequestSpan`, optional): The parent span for this
            operation.
        serializer (:class:`~couchbase.serializer.Serializer`, optional): Specifies an explicit serializer to use for
            this specific operation. Defaults to :class:`~couchbase.serializer.DefaultJsonSerializer`.
    """

    def __init__(self, **kwargs: Unpack[ViewOptionsKwargs]) -> None:
        provided = {k: v for k, v in kwargs.items() if v is not None}
        super().__init__(**provided)


AcceptableInts = c_int64 | c_uint64 | int
LockMultiOptions = GetAndLockMultiOptions
MutationMultiOptions = InsertMultiOptions | UpsertMultiOptions | ReplaceMultiOptions
MutationOptions = (InsertOptions | UpsertOptions | ReplaceOptions | RemoveOptions | MutateInOptions | AppendOptions |
                   PrependOptions | IncrementOptions | DecrementOptions)
NoValueMultiOptions = (GetMultiOptions | ExistsMultiOptions | RemoveMultiOptions | TouchMultiOptions | LockMultiOptions
                       | UnlockMultiOptions)
