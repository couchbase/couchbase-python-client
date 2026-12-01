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

"""Span-tree assertions for the tracing suites.

Two validators, one per shape the SDK traces: `KeyValueSpanValidator` over the key-value
operations, `HttpSpanValidator` over query, search, analytics, views and the managers.  A suite
reaches them through `TracingEnvironment`.

**Each takes its expectations at the assertion, not before the operation.**  `reset()` clears
the tracer and nothing else; the expectations are arguments to `validate_kv_op` /
`validate_http_op`.  A validator holding them across the operation instead would be a state
machine, and the cost is not the state itself but its un-setting: expectations that outlive one
assertion each need a way to be cleared individually, which is how a `reset` grows a
`full_reset`, a `clear_parent_span` and a flag per knob.  Holding nothing is what makes all of
them unnecessary, and it puts the expectation next to the assertion rather than ten lines above
the operation, which is where a reader looks for it.

**Three paths, chosen by the tracer.**  A recording tracer (current or deprecated) gets the
full tree walk.  A threshold-logging tracer gets its own bookkeeping checked instead: the
suite's question there is whether the SDK's roll-ups of dispatch, server and encoding time
match the child spans they were rolled up from, and whether the span landed on the right side
of the service threshold.  A no-op tracer gets the shortest assertion of the three, that the
SDK never asked it for a span at all.

The deprecated tracer is a fourth *tracer* but not a fourth path: it shares the tree walk with
the current one, minus the two things `CouchbaseSpan` cannot carry, a status and cluster
labels.  Where the tree walk says "not for the deprecated span", that is the reason.

**Over couchbase2 a dispatch is a gRPC call.**  Its span is named for the RPC rather than
`dispatch_to_server`, and carries only the gateway's address: the gateway reports no local or
operation id and no server duration, and the SDK sees no socket of its own.
"""

from __future__ import annotations

import base64
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast

from couchbase.common._observability import (DispatchAttributeName,
                                             KeyspaceDetails,
                                             OpAttributeName)
from couchbase.common._observability.threshold_logging import _IGNORED_RANGE_SCAN_SPAN_VALUES
from couchbase.common._operations import Op
from couchbase.observability.tracing import SpanStatusCode
from tests.observability_ops import (DS_OPS,
                                     DS_REMOVE_OPS,
                                     ENCODING_OPS,
                                     service_for,
                                     span_name)
from tests.observability_test_impls import (PARENT_SPAN_PREFIX,
                                            InertSpan,
                                            InertTracer,
                                            LegacyRecordingSpan,
                                            LegacyRecordingTracer,
                                            RecordingSpan,
                                            TestRequestSpanType,
                                            TestSpanProtocol,
                                            TestTracerType,
                                            ThresholdRecordingSpan,
                                            ThresholdRecordingTracer)

DISPATCH_SPAN = OpAttributeName.DispatchSpanName.value
GRPC_DISPATCH_SPAN = re.compile(r'couchbase\.[a-z.]+\.v1\.[A-Za-z]+Service/[A-Za-z]+')
ENCODING_SPAN = OpAttributeName.EncodingSpanName.value

# The spans the core makes under a range scan, and the attribute both the scan and each CREATE carry.
SCAN_PARTITION_SPAN = 'range_scan_partition'
GET_COLLECTION_ID_SPAN = 'get_collection_id'
SCAN_CREATE_SPAN = 'range_scan_create'
SCAN_CONTINUE_SPAN = 'range_scan_continue'
SCAN_CANCEL_SPAN = 'range_scan_cancel'
SCAN_TYPE = 'scan_type'
# How long a scan span may take to end after its last row: it waits on the partitions' CANCELs.
SCAN_SPAN_END_TIMEOUT = timedelta(seconds=10)

# A sub-operation of a datastructure operation, and whether it was expected to fail.  The first
# call against a datastructure that does not exist yet fails, creates the document and retries,
# so a sequence of three with the first marked failed is the normal create-then-mutate shape.
DsSubOps = Sequence[tuple[Op, bool]]

# The root spans one call opens, in order, for a call that opens more than one: each a
# datastructure operation with its sub-operations, or, paired with None, a key-value operation.
DsRoots = Sequence[tuple[Op, DsSubOps | None]]

# Operations the core answers with the first sub-operation to respond, cancelling the rest.  The
# multi form does that once per key.
FIRST_RESPONSE_OPS = frozenset({Op.GetAnyReplica, Op.GetAnyReplicaMulti, Op.LookupInAnyReplica})


def _describe(span: TestSpanProtocol | None = None,
              op_name: Op | str | None = None,
              extra: str | None = None) -> str:
    parts = []
    if op_name is not None:
        parts.append(f'op={span_name(op_name)!r}')
    if span is not None:
        parts.append(f'span={span.name!r}')
        parts.append(f'attrs={sorted(span.attributes)}')
        parts.append(f'children={[c.name for c in span.children]}')
    if extra:
        parts.append(extra)
    return ' | '.join(parts)


def _expect(attributes: Mapping[str, Any],
            attribute: OpAttributeName | DispatchAttributeName,
            expected: Any,
            ctx: str) -> None:
    actual = attributes.get(attribute.value)
    assert actual == expected, (
        f'span attribute {attribute.value!r}: expected {expected!r}, recorded {actual!r}. {ctx}'
    )


def _expect_absent(attributes: Mapping[str, Any], attribute: OpAttributeName, ctx: str) -> None:
    assert attribute.value not in attributes, (
        f'span attribute {attribute.value!r} should be absent, recorded '
        f'{attributes[attribute.value]!r}. {ctx}'
    )


def _expect_type(attributes: Mapping[str, Any],
                 attribute: OpAttributeName | DispatchAttributeName,
                 expected_type: type,
                 ctx: str) -> None:
    actual = attributes.get(attribute.value)
    assert isinstance(actual, expected_type), (
        f'span attribute {attribute.value!r}: expected a {expected_type.__name__}, recorded '
        f'{actual!r}. {ctx}'
    )


def _expect_count(spans: Sequence[TestSpanProtocol],
                  expected: int,
                  what: str,
                  ctx: str,
                  at_least: bool = False) -> None:
    if at_least:
        assert len(spans) >= expected, (
            f'{what}: expected at least {expected}, found {len(spans)} ({[s.name for s in spans]}). {ctx}'
        )
    else:
        assert len(spans) == expected, (
            f'{what}: expected {expected}, found {len(spans)} ({[s.name for s in spans]}). {ctx}'
        )


def _children_named(span: TestSpanProtocol, name: str) -> list[TestSpanProtocol]:
    return [child for child in span.children if child.name == name]


def _descendants_named(span: TestSpanProtocol, name: str) -> list[TestSpanProtocol]:
    found: list[TestSpanProtocol] = [span] if span.name == name else []
    for child in span.children:
        found.extend(_descendants_named(child, name))
    return found


def _elapsed(span: TestSpanProtocol) -> int:
    """How long a span ran, in whatever unit its clock is in.

    The threshold-logging span keeps nanoseconds where the recording ones keep a `time_ns`
    stamp, and both arrive here through the same two fields.  A span that has not ended has no
    elapsed time to give, and reading one is a mistake worth naming rather than a `None` to
    propagate.
    """
    start, end = span.start_time, span.end_time
    assert start is not None and end is not None, (
        f'span {span.name!r} has not ended: start_time={start!r} end_time={end!r}'
    )
    return end - start


def _wait_for_end(span: TestSpanProtocol, timeout: timedelta = SCAN_SPAN_END_TIMEOUT) -> None:
    """Wait for a span the SDK ends off the caller's thread, as it does a range scan's."""
    deadline = time.monotonic() + timeout.total_seconds()
    while not span.end_time:
        assert time.monotonic() < deadline, f'span {span.name!r} did not end within {timeout}'
        time.sleep(0.01)


def _socket(address: Any | None, port: Any | None) -> str | None:
    """The address:port string the threshold-logging span builds from a dispatch span.

    `None` only when neither half was recorded, which is how the SDK writes it: either half
    present produces a string, with the missing half empty.
    """
    if address is None and port is None:
        return None
    return f'{address or ""}:{port or ""}'


@dataclass
class _KvExpectations:
    """What one key-value span, at any depth in the tree, should carry."""
    span: TestSpanProtocol
    # A str for a span the core makes underneath the SDK's, which only has the name the core gave it.
    op_name: Op | str
    collection_details: KeyspaceDetails
    parent_span: TestSpanProtocol | None = None
    validate_error: bool = False
    durability: str | None = None
    server_duration_gt_zero: bool | None = None
    multi_op_key_count: int | None = None
    retry_count_gt_zero: bool = False
    error_before_dispatch: bool = False
    skip_dispatch: bool = False
    # Set only while walking underneath a datastructure operation, which is the one case where
    # how many encoding spans a `mutate_in` should have depends on what enclosed it.
    ds_op_name: Op | None = None


@dataclass
class RangeScanExpectations:
    """What a range scan's span tree should carry, given how the test ran the scan.

    `completed` says the scan read every partition to its end, so every partition opened a span
    and none was cancelled.  A sampling scan stops at its limit and a cancelled one stops early.
    """
    scan_type: str
    without_content: bool
    time_limit_ms: int
    completed: bool = True
    from_term: bytes | None = None
    to_term: bytes | None = None
    limit: int | None = None
    seed: int | None = None


@dataclass
class _HttpExpectations:
    """What one http span, at any depth in the tree, should carry."""
    span: TestSpanProtocol
    op_name: Op
    parent_span: TestSpanProtocol | None = None
    validate_error: bool = False
    error_before_dispatch: bool = False
    statement: str | None = None
    bucket_name: str | None = None
    scope_name: str | None = None
    collection_name: str | None = None
    # Set for a span the C++ core created underneath an operation, rather than one the SDK
    # created from the caller's arguments.  See `_validate_base_span` for what it turns off.
    core_created: bool = False


class _SpanTreeValidator:
    """What the key-value and http validators share: the tracer, and how to read a span tree."""

    def __init__(self, tracer: TestTracerType, supports_cluster_labels: bool, couchbase2: bool) -> None:
        self._tracer = tracer
        self._supports_cluster_labels = supports_cluster_labels
        self._couchbase2 = couchbase2
        self._is_legacy = isinstance(tracer, LegacyRecordingTracer)
        self._is_inert = isinstance(tracer, InertTracer)
        self._is_threshold = isinstance(tracer, ThresholdRecordingTracer)
        if self._is_legacy:
            self._span_type: type = LegacyRecordingSpan
        elif self._is_inert:
            self._span_type = InertSpan
        elif self._is_threshold:
            self._span_type = ThresholdRecordingSpan
        else:
            self._span_type = RecordingSpan

    @property
    def is_legacy(self) -> bool:
        return self._is_legacy

    def _is_dispatch(self, span: TestSpanProtocol) -> bool:
        if self._couchbase2:
            return GRPC_DISPATCH_SPAN.fullmatch(span.name) is not None
        return span.name == DISPATCH_SPAN

    def _dispatch_children(self, span: TestSpanProtocol) -> list[TestSpanProtocol]:
        return [child for child in span.children if self._is_dispatch(child)]

    def _dispatch_descendants(self, span: TestSpanProtocol) -> list[TestSpanProtocol]:
        found: list[TestSpanProtocol] = [span] if self._is_dispatch(span) else []
        for child in span.children:
            found.extend(self._dispatch_descendants(child))
        return found

    def reset(self) -> None:
        """Drop every span the tracer holds, so the next assertion is about one operation."""
        self._tracer.clear_spans()

    def new_parent_span(self, op_name: Op) -> TestRequestSpanType:
        """Clear the tracer and open a parent span for the next operation to hang under.

        The name is not cosmetic.  A threshold-logging span asks, as it ends, whether it should
        be judged against a service threshold, and by then the only thing distinguishing a span
        the test opened from an operation the SDK ran is the name, so every parent gets the
        prefix the test span looks for.

        A concrete union rather than `TestSpanProtocol`, because what comes back is handed
        straight to an SDK option typed `RequestSpan`, and the read-only surface a validator uses
        is not one.  Under the legacy tracer the span is a `CouchbaseSpan`, which the option
        rejects statically on purpose: passed at runtime it is accepted with a deprecation
        warning, and that path is what the legacy runs exercise.  So the cast is the one place
        the legacy span is let through, rather than one suppression at every call site.
        """
        self.reset()
        return cast(TestRequestSpanType, self._tracer.request_span(f'{PARENT_SPAN_PREFIX}{span_name(op_name)}_span'))

    def _end_parent_span(self, parent_span: TestSpanProtocol | None) -> None:
        if parent_span is None:
            return
        # `CouchbaseSpan` calls it `finish`; every span since calls it `end`.
        if isinstance(parent_span, LegacyRecordingSpan):
            parent_span.finish()
        else:
            assert isinstance(parent_span, (RecordingSpan, InertSpan, ThresholdRecordingSpan))
            parent_span.end()

    def _root_span(self, op_name: Op, parent_span: TestSpanProtocol | None) -> TestSpanProtocol:
        """The operation's own span, whether it sits on the tracer or under a parent."""
        roots = self._tracer.spans
        ctx = _describe(op_name=op_name, extra=f'tracer_roots={[s.name for s in roots]}')
        _expect_count(roots, 1, 'root spans on the tracer', ctx)
        if parent_span is None:
            span = self._tracer.get_span_by_name(span_name(op_name))
            assert span is not None, f'no span named {span_name(op_name)!r} on the tracer. {ctx}'
            return span

        assert roots[0] is parent_span, (
            f'the only root span should be the parent the test opened, found {roots[0].name!r}. {ctx}'
        )
        _expect_count(parent_span.children, 1, 'children of the parent span', ctx, at_least=True)
        span = parent_span.children[0]
        assert span.parent_span is parent_span, (
            f'span {span.name!r} does not point back at the parent it was created under. {ctx}'
        )
        return span

    def _assert_no_request_span(self, parent_span: TestSpanProtocol | None) -> None:
        """The operation failed so early that no span was ever created.

        A parent the test opened is still there, so what is asserted is that nothing was added
        to it rather than that the tracer is empty.
        """
        roots = self._tracer.spans
        ctx = _describe(extra=f'tracer_roots={[s.name for s in roots]}')
        if parent_span is None:
            _expect_count(roots, 0, 'root spans on the tracer', ctx)
        else:
            _expect_count(roots, 1, 'root spans on the tracer', ctx)
            _expect_count(parent_span.children, 0, 'children of the parent span', ctx)

    def _validate_inert(self, parent_span: TestSpanProtocol | None) -> None:
        """The SDK never asked the no-op tracer for a span.

        A parent the test opened is the only thing that can be there, because the test opened it
        directly rather than the SDK creating it.
        """
        roots = self._tracer.spans
        ctx = _describe(extra=f'tracer_roots={len(roots)}')
        _expect_count(roots, 1 if parent_span is not None else 0, 'root spans on the no-op tracer', ctx)
        if parent_span is not None:
            assert isinstance(parent_span, InertSpan), (
                f'the no-op tracer handed back a {type(parent_span).__name__}. {ctx}'
            )
            _expect_count(parent_span.children, 0, 'children of the parent span', ctx)

    def _validate_request_span(self, span: TestSpanProtocol, name: str, validate_error: bool = False) -> None:
        """The attributes every span carries, whatever it is a span of."""
        ctx = _describe(span=span, extra=f'expected_name={name!r}')
        assert isinstance(span, self._span_type), (
            f'expected a {self._span_type.__name__}, found a {type(span).__name__}. {ctx}'
        )
        assert span.name == name, f'span name: expected {name!r}, found {span.name!r}. {ctx}'
        _expect(span.attributes, OpAttributeName.SystemName, 'couchbase', ctx)
        assert span.start_time and span.start_time > 0, f'span start_time={span.start_time!r}. {ctx}'
        assert span.end_time and span.end_time > 0, f'span end_time={span.end_time!r}. {ctx}'
        assert span.end_time > span.start_time, (
            f'span end_time={span.end_time} should be after start_time={span.start_time}. {ctx}'
        )
        if self._is_legacy:
            # `CouchbaseSpan` has no `set_status`, and the deprecated path never carried the
            # cluster labels, so neither is a thing the SDK could have written here.
            return
        if self._supports_cluster_labels:
            _expect_type(span.attributes, OpAttributeName.ClusterName, str, ctx)
            _expect_type(span.attributes, OpAttributeName.ClusterUUID, str, ctx)
        expected_status = SpanStatusCode.ERROR if validate_error else SpanStatusCode.UNSET
        assert span.status == expected_status, (
            f'span status: expected {expected_status}, found {span.status}. {ctx}'
        )

    def _validate_dispatch_span(self,
                                span: TestSpanProtocol,
                                parent_span: TestSpanProtocol,
                                failed: bool | None = False) -> None:
        """The attributes a dispatch span carries whichever service dispatched it.

        `failed` says the dispatch was answered with an error, which only a gRPC call's span
        records: any status but OK fails the call, and so every retried attempt fails.  None
        is either, for an operation that may fail on an answer its call returned with OK.
        """
        ctx = _describe(span=span)
        if self._couchbase2:
            errored = span.status is SpanStatusCode.ERROR if failed is None else failed
            self._validate_request_span(span, span.name, validate_error=errored)
        else:
            self._validate_request_span(span, DISPATCH_SPAN)
        _expect_type(span.attributes, DispatchAttributeName.ServerAddress, str, ctx)
        _expect_type(span.attributes, DispatchAttributeName.ServerPort, int, ctx)
        if not self._couchbase2:
            _expect(span.attributes, DispatchAttributeName.NetworkTransport, 'tcp', ctx)
            _expect_type(span.attributes, DispatchAttributeName.PeerAddress, str, ctx)
            _expect_type(span.attributes, DispatchAttributeName.PeerPort, int, ctx)
        assert span.parent_span is parent_span, (
            f'dispatch span does not point back at the operation that dispatched it. {ctx}'
        )

    @property
    def _threshold_tracer(self) -> ThresholdRecordingTracer:
        """The tracer, for the one path that is only reachable when it is the threshold one."""
        assert isinstance(self._tracer, ThresholdRecordingTracer)
        return self._tracer

    @staticmethod
    def _threshold_span(span: TestSpanProtocol) -> ThresholdRecordingSpan:
        """The span, for the assertions that read the SDK's own roll-ups off it."""
        assert isinstance(span, ThresholdRecordingSpan), (
            f'expected a threshold-logging span, found a {type(span).__name__}'
        )
        return span

    def _threshold_dispatch_totals(self, span: ThresholdRecordingSpan, check_server_duration: bool) -> None:
        """The SDK's dispatch roll-ups against the dispatch spans they were rolled up from.

        Every field here is written by the shipped span, not by the test implementation, which is
        the whole
        point: the arithmetic under test is the arithmetic that ships.
        """
        ctx = _describe(span=span)
        dispatch_spans = self._dispatch_descendants(span)
        _expect_count(dispatch_spans, 1, 'dispatch spans under the operation', ctx, at_least=True)

        total_dispatch = sum(_elapsed(d) for d in dispatch_spans)
        assert total_dispatch == span._total_dispatch_duration_ns, (
            f'total dispatch duration: the dispatch spans measured {total_dispatch}ns, the '
            f'operation span rolled up {span._total_dispatch_duration_ns}ns. {ctx}'
        )

        # The last dispatch is the one that succeeded, so it is the one the span reports
        # singly; the retries before it only count towards the totals.
        last = dispatch_spans[-1]
        last_duration = _elapsed(last)
        assert last_duration == span._dispatch_duration_ns, (
            f'dispatch duration: the last dispatch span measured {last_duration}ns, the '
            f'operation span reported {span._dispatch_duration_ns}ns. {ctx}'
        )
        if self._couchbase2:
            remote = _socket(last.attributes.get(DispatchAttributeName.ServerAddress.value),
                             last.attributes.get(DispatchAttributeName.ServerPort.value))
            assert remote == span.remote_socket, (
                f'remote_socket: expected {remote!r}, found {span.remote_socket!r}. {ctx}'
            )
            assert span.local_socket is None, f'local_socket={span.local_socket!r}. {ctx}'
            return
        assert last.attributes.get(DispatchAttributeName.LocalId.value) == span._local_id, (
            f'local_id does not match the last dispatch span. {ctx}'
        )
        assert last.attributes.get(DispatchAttributeName.OperationId.value) == span._operation_id, (
            f'operation_id does not match the last dispatch span. {ctx}'
        )
        remote = _socket(last.attributes.get(DispatchAttributeName.PeerAddress.value),
                         last.attributes.get(DispatchAttributeName.PeerPort.value))
        assert remote == span.remote_socket, (
            f'remote_socket: expected {remote!r}, found {span.remote_socket!r}. {ctx}'
        )
        local = _socket(last.attributes.get(DispatchAttributeName.ServerAddress.value),
                        last.attributes.get(DispatchAttributeName.ServerPort.value))
        assert local == span.local_socket, (
            f'local_socket: expected {local!r}, found {span.local_socket!r}. {ctx}'
        )

        if not check_server_duration:
            return
        # The core reports server duration in microseconds; the span keeps nanoseconds.
        total_server = sum(d.attributes.get(DispatchAttributeName.ServerDuration.value, 0) for d in dispatch_spans)
        assert total_server * 1000 == span._total_server_duration_ns, (
            f'total server duration: the dispatch spans reported {total_server}us, the '
            f'operation span rolled up {span._total_server_duration_ns}ns. {ctx}'
        )
        last_server = last.attributes.get(DispatchAttributeName.ServerDuration.value, 0)
        assert last_server * 1000 == span._server_duration_ns, (
            f'server duration: the last dispatch span reported {last_server}us, the operation '
            f'span reported {span._server_duration_ns}ns. {ctx}'
        )

    def _validate_threshold_verdict(self, span: ThresholdRecordingSpan) -> None:
        """The span landed on exactly one side of its service's threshold."""
        ctx = _describe(span=span)
        total_duration = _elapsed(span)
        assert total_duration == span._total_duration_ns, (
            f'total duration: measured {total_duration}ns, the span reported '
            f'{span._total_duration_ns}ns. {ctx}'
        )
        service_type = span._service_type
        assert service_type is not None, f'the span carries no service to judge it against. {ctx}'
        tracer = self._threshold_tracer
        threshold_us = tracer.service_threshold_us(service_type)
        if total_duration / 1000 > threshold_us:
            assert span.snapshot in tracer.over_threshold_spans, (
                f'the span took {total_duration / 1000}us against a {threshold_us}us threshold '
                f'but is not in over_threshold_spans. {ctx}'
            )
        else:
            assert span.snapshot in tracer.under_threshold_spans, (
                f'the span took {total_duration / 1000}us against a {threshold_us}us threshold '
                f'but is not in under_threshold_spans. {ctx}'
            )


class KeyValueSpanValidator(_SpanTreeValidator):
    """Asserts on the span tree one key-value operation produced.

    Constructed through `TracingEnvironment.kv_span_validator(cb_env)`.
    """

    def __init__(self,
                 tracer: TestTracerType,
                 collection_details: KeyspaceDetails,
                 supports_cluster_labels: bool,
                 couchbase2: bool) -> None:
        super().__init__(tracer, supports_cluster_labels, couchbase2)
        self._collection_details = collection_details

    def validate_kv_op(self,
                       op_name: Op,
                       parent_span: TestSpanProtocol | None = None,
                       validate_error: bool = False,
                       durability: str | None = None,
                       server_duration_gt_zero: bool | None = None,
                       multi_op_key_count: int | None = None,
                       nested_ops: Sequence[Op | str] | None = None,
                       retry_count_gt_zero: bool = False,
                       error_before_dispatch: bool = False,
                       expect_request_span: bool = True) -> None:
        """One key-value operation's span, and everything underneath it.

        `nested_ops` names the operations run underneath this one, each with its own span: a
        replica read is a `get` plus a `get_replica`, spans the core makes and names, and each of
        those is a full operation span with its own dispatch.  `multi_op_key_count` says the operation covered
        that many keys, so the counts underneath scale with it.  `server_duration_gt_zero=False`
        says at least one dispatch reported a server duration but not necessarily all of them,
        which is what a replica read looks like when one replica answers instantly.
        """
        self._end_parent_span(parent_span)
        if self._is_inert:
            self._validate_inert(parent_span)
            return
        if not expect_request_span:
            self._assert_no_request_span(parent_span)
            return

        expectations = _KvExpectations(self._root_span(op_name, parent_span),
                                       op_name,
                                       self._collection_details,
                                       parent_span=parent_span,
                                       validate_error=validate_error,
                                       durability=durability,
                                       server_duration_gt_zero=server_duration_gt_zero,
                                       multi_op_key_count=multi_op_key_count,
                                       retry_count_gt_zero=retry_count_gt_zero,
                                       error_before_dispatch=error_before_dispatch)
        if self._is_threshold:
            self._validate_threshold_kv_span(expectations)
        elif nested_ops:
            self._validate_nested(expectations, nested_ops)
        else:
            self._validate_span(expectations)

    def validate_ds_op(self,
                       ds_op_name: Op,
                       sub_ops: DsSubOps,
                       parent_span: TestSpanProtocol | None = None,
                       absorbed: bool = False) -> None:
        """A datastructure operation's span, and the key-value sub-operations under it.

        `sub_ops` is the sequence of sub-operations in the order the SDK ran them, each paired
        with whether it was expected to fail.  It is asserted as a sequence: a datastructure
        operation against a document that does not exist yet fails, inserts and retries, and
        that three-step shape is the thing worth pinning.

        `absorbed` says the last sub-operation failed and the datastructure operation caught it
        and returned normally, as `CouchbaseSet.add` does for a value the set already holds.
        """
        self._end_parent_span(parent_span)
        if self._is_inert:
            self._validate_inert(parent_span)
            return

        self._validate_ds_span(self._root_span(ds_op_name, parent_span), ds_op_name, sub_ops, parent_span, absorbed)

    def validate_ds_roots(self, expected: DsRoots) -> None:
        """Every root span one call opened, in order, for a call that opens more than one.

        The deprecated collection-level methods are built from one another rather than given a
        span of their own: `queue_pop` is a `list_get` and then a `list_remove`, each its own
        root.
        """
        if self._is_inert:
            self._validate_inert(None)
            return

        roots = cast(Sequence[TestSpanProtocol], self._tracer.spans)
        recorded = [span.name for span in roots]
        names = [span_name(op_name) for op_name, _ in expected]
        assert recorded == names, f'root spans: expected {names}, found {recorded}.'
        for span, (op_name, sub_ops) in zip(roots, expected):
            if sub_ops is not None:
                self._validate_ds_span(span, op_name, sub_ops, None, absorbed=False)
                continue
            expectations = _KvExpectations(span, op_name, self._collection_details)
            if self._is_threshold:
                self._validate_threshold_kv_span(expectations)
            else:
                self._validate_span(expectations)

    def validate_range_scan(self,
                            expected: RangeScanExpectations,
                            parent_span: TestSpanProtocol | None = None) -> None:
        """A range scan's span, and the partition spans the core made underneath it.

        The scan span ends only once every partition span has, which can be after the last row
        and on a core IO thread, so this waits for it.  A legacy tracer is given no span at all:
        the scan supports only the request tracer APIs.
        """
        self._end_parent_span(parent_span)
        if self._is_inert:
            self._validate_inert(parent_span)
            return
        if self._is_legacy:
            self._assert_no_request_span(parent_span)
            return

        span = self._root_span(Op.RangeScan, parent_span)
        _wait_for_end(span)
        if self._is_threshold:
            self._assert_scan_unreported(span)
            return
        expectations = _KvExpectations(span, Op.RangeScan, self._collection_details, parent_span=parent_span)
        self._validate_base_span(expectations)
        self._validate_scan_attributes(span, expected)
        self._validate_scan_partitions(span, expected)

    def _assert_scan_unreported(self, span: TestSpanProtocol) -> None:
        # RFC 73 removed threshold logging for range scans, so the tracer judges none of its spans.
        ctx = _describe(span=span, op_name=Op.RangeScan)
        tracer = self._threshold_tracer
        judged = [s.name for s in tracer.over_threshold_spans + tracer.under_threshold_spans
                  if s.name in _IGNORED_RANGE_SCAN_SPAN_VALUES]
        assert not judged, f'the threshold tracer judged scan spans {judged}. {ctx}'
        assert _children_named(span, SCAN_PARTITION_SPAN), f'the scan made no partition spans. {ctx}'

    def validate_unstarted_range_scan(self, expected: RangeScanExpectations) -> None:
        """A scan that failed to start, e.g. on a missing collection.

        The core span never reached the tracker, so the binding returns it on the error. The scan
        span still carries its attributes and the collection id lookup, but no partition spans.
        """
        if self._is_inert:
            self._validate_inert(None)
            return
        if self._is_legacy:
            self._assert_no_request_span(None)
            return
        span = self._root_span(Op.RangeScan, None)
        ctx = _describe(span=span, op_name=Op.RangeScan)
        if self._is_threshold:
            tracer = self._threshold_tracer
            judged = [s.name for s in tracer.over_threshold_spans + tracer.under_threshold_spans
                      if s.name in _IGNORED_RANGE_SCAN_SPAN_VALUES]
            assert not judged, f'the threshold tracer judged scan spans {judged}. {ctx}'
            return
        self._validate_request_span(span, span_name(Op.RangeScan), validate_error=True)
        self._validate_scan_attributes(span, expected)
        assert _children_named(span, GET_COLLECTION_ID_SPAN), f'the scan made no collection id span. {ctx}'
        _expect_count(_children_named(span, SCAN_PARTITION_SPAN), 0, 'partition spans', ctx)

    def validate_no_spans(self) -> None:
        """The operation was refused before the SDK asked the tracer for a span."""
        self._assert_no_request_span(None)

    def _validate_scan_attributes(self, span: TestSpanProtocol, expected: RangeScanExpectations) -> None:
        ctx = _describe(span=span, op_name=Op.RangeScan)
        attrs = span.attributes
        assert attrs.get(SCAN_TYPE) == expected.scan_type, (
            f'scan_type: expected {expected.scan_type!r}, recorded {attrs.get(SCAN_TYPE)!r}. {ctx}'
        )
        assert attrs.get('without_content') is expected.without_content, (
            f'without_content: expected {expected.without_content}, recorded {attrs.get("without_content")!r}. {ctx}'
        )
        num_partitions = attrs.get('num_partitions')
        assert isinstance(num_partitions, int) and num_partitions > 0, f'num_partitions={num_partitions!r}. {ctx}'
        expected_attrs: dict[str, Any] = {}
        if expected.scan_type == 'range':
            expected_attrs['from_term'] = base64.b64encode(expected.from_term or b'').decode()
            expected_attrs['to_term'] = base64.b64encode(expected.to_term or b'').decode()
        else:
            expected_attrs['limit'] = expected.limit
            # The binding picks a seed when the caller sets none, so the span always has one.
            seed = attrs.get('seed')
            assert isinstance(seed, int), f'seed={seed!r}. {ctx}'
            if expected.seed is not None:
                expected_attrs['seed'] = expected.seed
        for key, value in expected_attrs.items():
            assert attrs.get(key) == value, f'{key}: expected {value!r}, recorded {attrs.get(key)!r}. {ctx}'

    def _validate_scan_partitions(self, span: TestSpanProtocol, expected: RangeScanExpectations) -> None:
        ctx = _describe(span=span, op_name=Op.RangeScan)
        partitions = _children_named(span, SCAN_PARTITION_SPAN)
        if expected.completed:
            # Every partition streamed to its end, so each one opened a span.
            _expect_count(partitions, span.attributes['num_partitions'], 'partition spans', ctx)
        else:
            _expect_count(partitions, 1, 'partition spans', ctx, at_least=True)

        continue_count = 0
        for partition in partitions:
            p_ctx = _describe(span=partition)
            # A span the core never ended would be replayed without an end, and fail here.
            self._validate_request_span(partition, SCAN_PARTITION_SPAN)
            assert partition.parent_span is span, f'partition span does not point back at the scan. {p_ctx}'
            assert isinstance(partition.attributes.get('partition_id'), int), f'no partition_id. {p_ctx}'
            _expect(partition.attributes, OpAttributeName.BucketName, self._collection_details['bucket_name'], p_ctx)

            creates = _children_named(partition, SCAN_CREATE_SPAN)
            _expect_count(creates, 1, 'create spans', p_ctx, at_least=True)
            for create in creates:
                self._validate_scan_child(create, SCAN_CREATE_SPAN, partition)
                assert create.attributes.get(SCAN_TYPE) == expected.scan_type, (
                    f'create scan_type={create.attributes.get(SCAN_TYPE)!r}. {_describe(span=create)}'
                )
                if expected.scan_type == 'sampling':
                    # Every partition samples with the seed the scan span reports.
                    assert create.attributes.get('seed') == span.attributes['seed'], (
                        f'create seed differs from the scan span. {_describe(span=create)}'
                    )

            for cont in _children_named(partition, SCAN_CONTINUE_SPAN):
                continue_count += 1
                self._validate_scan_child(cont, SCAN_CONTINUE_SPAN, partition)
                c_ctx = _describe(span=cont)
                scan_id = cont.attributes.get('range_scan_id')
                # The scan UUID as 0x-prefixed hex.
                assert isinstance(scan_id, str) and scan_id.startswith('0x') and len(scan_id) == 34, (
                    f'range_scan_id={scan_id!r}. {c_ctx}'
                )
                for key in ('item_limit', 'byte_limit'):
                    assert isinstance(cont.attributes.get(key), int), f'{key}={cont.attributes.get(key)!r}. {c_ctx}'
                # RFC 73: the server batch time limit is 90% of the scan timeout.
                assert cont.attributes.get('time_limit') == expected.time_limit_ms, (
                    f'time_limit: expected {expected.time_limit_ms}, recorded {cont.attributes.get("time_limit")!r}. '
                    f'{c_ctx}'
                )

            for cancel in _children_named(partition, SCAN_CANCEL_SPAN):
                assert not expected.completed, f'a completed scan sent a CANCEL. {p_ctx}'
                self._validate_scan_child(cancel, SCAN_CANCEL_SPAN, partition)

        if expected.completed:
            assert continue_count > 0, f'no partition streamed a document. {ctx}'

    def _validate_scan_child(self, span: TestSpanProtocol, name: str, partition: TestSpanProtocol) -> None:
        """A create, continue or cancel span, and the dispatches the core made for it."""
        ctx = _describe(span=span)
        self._validate_request_span(span, name)
        assert span.parent_span is partition, f'{name} span does not point back at its partition. {ctx}'
        dispatches = self._dispatch_children(span)
        _expect_count(dispatches, 1, 'dispatch spans', ctx, at_least=True)
        for dispatch in dispatches:
            self._validate_dispatch_span(dispatch, span)

    def _validate_ds_span(self,
                          span: TestSpanProtocol,
                          ds_op_name: Op,
                          sub_ops: DsSubOps,
                          parent_span: TestSpanProtocol | None,
                          absorbed: bool) -> None:
        ctx = _describe(span=span, op_name=ds_op_name)

        if self._is_threshold:
            # The datastructure span itself never reaches the wire, so it has no dispatch of its
            # own to roll up; each sub-operation underneath does.
            for child in span.children:
                self._validate_threshold_kv_span(_KvExpectations(child, ds_op_name, self._collection_details))
            return

        assert span.parent_span is parent_span, (
            f'datastructure span parent mismatch. {ctx}'
        )
        _expect_count(span.children, len(sub_ops), 'sub-operation spans', ctx)
        # The datastructure operation failed exactly when its last sub-operation did, unless it
        # caught that failure.  An earlier one failing is normal: the create-then-retry sequence
        # starts with a failure and ends having succeeded.  Derived from the sequence rather than
        # declared, so a test cannot state the sequence and the outcome inconsistently.
        assert not absorbed or sub_ops[-1][1], (
            f'absorbed says the last sub-operation failed, but the sequence says it succeeded. {ctx}'
        )
        self._validate_span(_KvExpectations(span,
                                            ds_op_name,
                                            self._collection_details,
                                            parent_span=parent_span,
                                            validate_error=sub_ops[-1][1] and not absorbed,
                                            skip_dispatch=True))

        recorded = [child.name for child in span.children]
        expected = [span_name(sub_op) for sub_op, _ in sub_ops]
        assert recorded == expected, (
            f'datastructure sub-operations: expected {expected}, found {recorded}. {ctx}'
        )
        for child, (sub_op, errored) in zip(span.children, sub_ops):
            self._validate_span(_KvExpectations(child,
                                                sub_op,
                                                self._collection_details,
                                                parent_span=span,
                                                validate_error=errored,
                                                ds_op_name=ds_op_name))

    def _validate_base_span(self, expectations: _KvExpectations) -> None:
        span, op_name = expectations.span, expectations.op_name
        self._validate_request_span(span, span_name(op_name), validate_error=expectations.validate_error)
        ctx = _describe(span=span, op_name=op_name)
        details = expectations.collection_details
        _expect(span.attributes, OpAttributeName.OperationName, span_name(op_name), ctx)
        _expect(span.attributes, OpAttributeName.Service, 'kv', ctx)
        _expect(span.attributes, OpAttributeName.BucketName, details['bucket_name'], ctx)
        _expect(span.attributes, OpAttributeName.ScopeName, details['scope_name'], ctx)
        _expect(span.attributes, OpAttributeName.CollectionName, details['collection_name'], ctx)
        if expectations.durability is not None:
            _expect(span.attributes, OpAttributeName.DurabilityLevel, expectations.durability, ctx)
        if self._is_legacy:
            # The deprecated path never carried a retry count.
            return
        _expect_type(span.attributes, OpAttributeName.RetryCount, int, ctx)
        if expectations.retry_count_gt_zero:
            retries = span.attributes[OpAttributeName.RetryCount.value]
            assert retries > 0, f'expected the operation to have been retried, RetryCount={retries}. {ctx}'

    def _validate_span(self, expectations: _KvExpectations) -> None:
        span = expectations.span
        ctx = _describe(span=span, op_name=expectations.op_name)
        if expectations.parent_span is not None:
            assert span.parent_span is expectations.parent_span, (
                f'span does not point back at its expected parent. {ctx}'
            )
        self._validate_base_span(expectations)
        if expectations.error_before_dispatch:
            # Nothing reached the wire, so there is no dispatch or encoding span to look at.
            return
        _expect_count(span.children, 1, 'children of the operation span', ctx, at_least=True)
        if not expectations.skip_dispatch:
            self._validate_dispatch_spans(expectations)
        if not self._is_legacy:
            self._validate_encoding_spans(expectations)

    def _validate_dispatch_spans(self, expectations: _KvExpectations) -> None:
        span = expectations.span
        ctx = _describe(span=span, op_name=expectations.op_name)
        dispatch_spans = self._dispatch_children(span)
        if not expectations.validate_error:
            # An operation that failed may have failed before dispatching at all; one that
            # succeeded dispatched at least once per key.
            _expect_count(dispatch_spans, expectations.multi_op_key_count or 1,
                          'dispatch spans', ctx, at_least=True)
        for idx, dispatch_span in enumerate(dispatch_spans):
            failed: bool | None
            if expectations.multi_op_key_count is not None:
                # Each key has calls of its own, and a failed multi operation may have keys that worked.
                failed = None if expectations.validate_error else False
            else:
                failed = expectations.validate_error or idx < len(dispatch_spans) - 1
            self._validate_dispatch_span(dispatch_span, span, failed=failed)
            if self._couchbase2:
                continue
            _expect_type(dispatch_span.attributes, DispatchAttributeName.LocalId, str, ctx)
            _expect_type(dispatch_span.attributes, DispatchAttributeName.OperationId, str, ctx)
            _expect_type(dispatch_span.attributes, DispatchAttributeName.ServerDuration, int, ctx)
            if expectations.server_duration_gt_zero:
                duration = dispatch_span.attributes[DispatchAttributeName.ServerDuration.value]
                assert duration > 0, f'dispatch ServerDuration={duration} should be above zero. {ctx}'

    def _expected_encoding_span_count(self, expectations: _KvExpectations) -> tuple[int, bool]:
        """How many encoding spans a mutation should have, and whether that is exact.

        Only `mutate_in` is ambiguous, and only because the answer depends on the specs it was
        given: a remove spec encodes nothing, and a `mutate_in` a test wrote by hand can carry
        any mix.  Where the count cannot be derived it is a floor rather than an equality.
        """
        count = expectations.multi_op_key_count or 1
        if expectations.op_name is not Op.MutateIn:
            return count, True
        ds_op_name = expectations.ds_op_name
        if ds_op_name in DS_REMOVE_OPS:
            return 0, True
        if ds_op_name in DS_OPS:
            # Every attempt builds its own request, so the retry after a create encodes again.
            return count, not expectations.validate_error
        # A `mutate_in` the test wrote itself: one encoding span per spec that encodes, and the
        # test is not asked to count its own specs.
        return count, False

    def _validate_encoding_spans(self, expectations: _KvExpectations) -> None:
        if expectations.op_name not in ENCODING_OPS:
            return
        span = expectations.span
        ctx = _describe(span=span, op_name=expectations.op_name)
        encoding_spans = _children_named(span, ENCODING_SPAN)
        count, exact = self._expected_encoding_span_count(expectations)
        _expect_count(encoding_spans, count, 'encoding spans', ctx, at_least=not exact)
        for idx, encoding_span in enumerate(encoding_spans[:count]):
            assert span.children[idx] is encoding_span, (
                f'encoding span {idx} is not child {idx}; encoding happens before dispatch, so '
                f'the encoding spans should come first. {ctx}'
            )
            assert encoding_span.parent_span is span, (
                f'encoding span {idx} does not point back at the operation that encoded. {ctx}'
            )
            self._validate_request_span(encoding_span, ENCODING_SPAN)

    def _validate_nested(self, expectations: _KvExpectations, nested_ops: Sequence[Op | str]) -> None:
        """An operation whose work the SDK does through other operations, each with its own span."""
        span = expectations.span
        ctx = _describe(span=span, op_name=expectations.op_name,
                        extra=f'nested_ops={[span_name(op) for op in nested_ops]}')
        self._validate_base_span(expectations)
        per_op_count = expectations.multi_op_key_count or 1
        _expect_count(span.children, len(nested_ops) * per_op_count,
                      'children of the nested operation span', ctx, at_least=True)

        # PYCBC-1971: when the first sub-operation answers, the SDK reads the span tree while the
        # others are still in flight, and replays them as spans with no retry count and no
        # dispatch.  Until that is fixed, those are let through, and what is asserted is that at
        # least one sub-operation, the one that answered, is complete.
        first_response = expectations.op_name in FIRST_RESPONSE_OPS
        dispatch_spans: list[TestSpanProtocol] = []
        for nested_op in nested_ops:
            child_spans = _children_named(span, span_name(nested_op))
            _expect_count(child_spans, per_op_count, f'spans for nested op {span_name(nested_op)!r}',
                          ctx, at_least=True)
            for child_span in child_spans:
                if first_response and not self._is_complete_sub_op(child_span):
                    continue
                dispatch_spans.extend(self._dispatch_children(child_span))
                self._validate_span(_KvExpectations(child_span,
                                                    nested_op,
                                                    expectations.collection_details,
                                                    parent_span=span,
                                                    # The failure is the outer operation's; the
                                                    # nested ones each either worked or were not
                                                    # the one that failed.
                                                    validate_error=False,
                                                    durability=expectations.durability,
                                                    server_duration_gt_zero=expectations.server_duration_gt_zero))

        _expect_count(dispatch_spans, per_op_count if first_response else len(nested_ops) * per_op_count,
                      'dispatch spans across the nested operations', ctx, at_least=True)
        if expectations.server_duration_gt_zero is False and not first_response:
            # A replica read can be answered out of a local cache with no measurable server
            # time, so the assertion is that the operation reached a server at all.  A first
            # response operation leaves one complete sub-operation per key to look at, and that
            # one answering in under a microsecond is not a failure.
            measured = [d for d in dispatch_spans
                        if d.attributes[DispatchAttributeName.ServerDuration.value] > 0]
            _expect_count(measured, 1, 'dispatch spans reporting a server duration', ctx, at_least=True)

    def _is_complete_sub_op(self, span: TestSpanProtocol) -> bool:
        if not span.end_time or not self._dispatch_children(span):
            return False
        return self._is_legacy or OpAttributeName.RetryCount.value in span.attributes

    def _validate_threshold_kv_span(self, expectations: _KvExpectations) -> None:
        span = self._threshold_span(expectations.span)
        if not expectations.error_before_dispatch:
            if expectations.multi_op_key_count is not None:
                # A multi-operation short-circuits per-key dispatch spans as a measured
                # optimisation, so what is left to check is that the roll-ups were still
                # populated rather than what they add up to.
                self._validate_threshold_multi_op(span)
            else:
                self._threshold_dispatch_totals(span, check_server_duration=not self._couchbase2)
        if expectations.op_name in ENCODING_OPS:
            ctx = _describe(span=span, op_name=expectations.op_name)
            encoding_spans = _descendants_named(span, ENCODING_SPAN)
            total_encode = sum(_elapsed(e) for e in encoding_spans)
            assert total_encode == span._total_encode_duration_ns, (
                f'total encode duration: the encoding spans measured {total_encode}ns, the '
                f'operation span rolled up {span._total_encode_duration_ns}ns. {ctx}'
            )
        if expectations.multi_op_key_count is None:
            self._validate_threshold_verdict(span)

    def _validate_threshold_multi_op(self, span: ThresholdRecordingSpan) -> None:
        ctx = _describe(span=span)
        if self._couchbase2:
            for field_name in ('_total_dispatch_duration_ns', '_dispatch_duration_ns'):
                value = getattr(span, field_name)
                assert isinstance(value, int), f'{field_name}: expected an int, found {value!r}. {ctx}'
            assert isinstance(span.remote_socket, str), f'remote_socket={span.remote_socket!r}. {ctx}'
            assert span.local_socket is None, f'local_socket={span.local_socket!r}. {ctx}'
            return
        for field_name, expected_type in (('_total_dispatch_duration_ns', int),
                                          ('_total_server_duration_ns', int),
                                          ('_dispatch_duration_ns', int),
                                          ('_server_duration_ns', int),
                                          ('_local_id', str),
                                          ('_operation_id', str)):
            value = getattr(span, field_name)
            assert isinstance(value, expected_type), (
                f'{field_name}: expected a {expected_type.__name__}, found {value!r}. {ctx}'
            )
        assert isinstance(span.remote_socket, str), f'remote_socket={span.remote_socket!r}. {ctx}'
        assert isinstance(span.local_socket, str), f'local_socket={span.local_socket!r}. {ctx}'


class HttpSpanValidator(_SpanTreeValidator):
    """Asserts on the span tree one http operation produced.

    Constructed through `TracingEnvironment.http_span_validator(cb_env)`.

    Where the key-value validator always expects the same bucket, scope and collection, an http
    operation carries only as much of that triple as applies to it, so each part is stated at
    the assertion and any part not stated is asserted absent.
    """

    def validate_http_op(self,
                         op_name: Op,
                         parent_span: TestSpanProtocol | None = None,
                         validate_error: bool = False,
                         statement: str | None = None,
                         nested_ops: Sequence[Op] | None = None,
                         error_before_dispatch: bool = False,
                         expect_request_span: bool = True,
                         bucket_name: str | None = None,
                         scope_name: str | None = None,
                         collection_name: str | None = None) -> None:
        self._end_parent_span(parent_span)
        if self._is_inert:
            self._validate_inert(parent_span)
            return
        if not expect_request_span:
            self._assert_no_request_span(parent_span)
            return

        expectations = _HttpExpectations(self._root_span(op_name, parent_span),
                                         op_name,
                                         parent_span=parent_span,
                                         validate_error=validate_error,
                                         error_before_dispatch=error_before_dispatch,
                                         statement=statement,
                                         bucket_name=bucket_name,
                                         scope_name=scope_name,
                                         collection_name=collection_name)
        if self._is_threshold:
            self._validate_threshold_http_span(expectations)
        elif nested_ops:
            self._validate_nested(expectations, nested_ops)
        else:
            self._validate_span(expectations)

    def _validate_base_span(self, expectations: _HttpExpectations) -> None:
        span, op_name = expectations.span, expectations.op_name
        self._validate_request_span(span, span_name(op_name), validate_error=expectations.validate_error)
        ctx = _describe(span=span, op_name=op_name)
        _expect(span.attributes, OpAttributeName.Service, service_for(op_name).value, ctx)
        if expectations.core_created:
            # Two assertions do not apply to a span the core opened underneath an operation.
            # Its bucket, scope and collection come from the core's own context rather than
            # from the arguments the caller passed, so the outer operation's expectations say
            # nothing about them.  And its operation name is only there under a current tracer:
            # the deprecated path does not carry it down to a core-created span (PYCBC-1919),
            # which is a gap in that path rather than something for this assertion to encode.
            return
        _expect(span.attributes, OpAttributeName.OperationName, span_name(op_name), ctx)
        for attribute, expected in ((OpAttributeName.BucketName, expectations.bucket_name),
                                    (OpAttributeName.ScopeName, expectations.scope_name),
                                    (OpAttributeName.CollectionName, expectations.collection_name),
                                    (OpAttributeName.QueryStatement, expectations.statement)):
            if expected is None:
                _expect_absent(span.attributes, attribute, ctx)
            else:
                _expect(span.attributes, attribute, expected, ctx)

    def _validate_span(self, expectations: _HttpExpectations) -> None:
        span = expectations.span
        ctx = _describe(span=span, op_name=expectations.op_name)
        if expectations.parent_span is not None:
            assert span.parent_span is expectations.parent_span, (
                f'span does not point back at its expected parent. {ctx}'
            )
        self._validate_base_span(expectations)
        if expectations.error_before_dispatch:
            return
        _expect_count(span.children, 1, 'children of the operation span', ctx, at_least=True)
        dispatch_spans = self._dispatch_children(span)
        if not expectations.validate_error:
            _expect_count(dispatch_spans, 1, 'dispatch spans', ctx, at_least=True)
        for idx, dispatch_span in enumerate(dispatch_spans):
            # A manager can fail on what a call returned, as `get_bucket` fails on a listing
            # that lacks the bucket, so the last call of a failed operation may have succeeded.
            failed: bool | None = True if idx < len(dispatch_spans) - 1 else (
                None if expectations.validate_error else False)
            self._validate_dispatch_span(dispatch_span, span, failed=failed)

    def _validate_nested(self, expectations: _HttpExpectations, nested_ops: Sequence[Op]) -> None:
        """An http operation the SDK carries out through others, each with its own span.

        Unlike the key-value case the child count is not knowable: a manager operation may poll,
        so the assertion is that each named operation happened at least once.
        """
        span = expectations.span
        ctx = _describe(span=span, op_name=expectations.op_name,
                        extra=f'nested_ops={[span_name(op) for op in nested_ops]}')
        self._validate_base_span(expectations)
        _expect_count(span.children, len(nested_ops), 'children of the nested operation span',
                      ctx, at_least=True)

        dispatch_spans: list[TestSpanProtocol] = []
        for nested_op in nested_ops:
            child_spans = _children_named(span, span_name(nested_op))
            _expect_count(child_spans, 1, f'spans for nested op {span_name(nested_op)!r}', ctx, at_least=True)
            for child_span in child_spans:
                dispatch_spans.extend(self._dispatch_children(child_span))
                self._validate_span(_HttpExpectations(child_span,
                                                      nested_op,
                                                      parent_span=span,
                                                      core_created=True))

        _expect_count(dispatch_spans, len(nested_ops),
                      'dispatch spans across the nested operations', ctx, at_least=True)

    def _validate_threshold_http_span(self, expectations: _HttpExpectations) -> None:
        span = self._threshold_span(expectations.span)
        if not expectations.error_before_dispatch:
            # An http dispatch reports no server duration, so there is nothing to roll up.
            self._threshold_dispatch_totals(span, check_server_duration=False)
        self._validate_threshold_verdict(span)


SpanValidator = KeyValueSpanValidator | HttpSpanValidator
