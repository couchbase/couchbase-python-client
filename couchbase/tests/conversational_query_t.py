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
import threading
from collections.abc import Callable, Generator
from contextlib import suppress
from datetime import timedelta
from typing import Any, cast

import pytest

from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.common._operations import Op
from couchbase.conversational_query import (ConversationalKeyspace,
                                            ConversationalModelCredential,
                                            ConversationalOutput)
from couchbase.exceptions import (AmbiguousTimeoutException,
                                  AuthenticationException,
                                  ConversationalChatCurrentlyUnavailableException,
                                  CouchbaseException,
                                  FeatureUnavailableException,
                                  InternalSDKException,
                                  InternalServerFailureException,
                                  InvalidArgumentException,
                                  KeyspaceNotFoundException,
                                  QueryErrorContext,
                                  QueryIndexNotFoundException,
                                  RateLimitedException,
                                  ScopeNotFoundException,
                                  UnAmbiguousTimeoutException)
from couchbase.mutation_state import MutationState
from couchbase.n1ql import QueryScanConsistency
from couchbase.observability.tracing import SpanStatusCode
from couchbase.options import (ClusterOptions,
                               ConversationalModelOptions,
                               ConversationalQueryOptions)
from couchbase.protocol.classic._conversational_query import model_params
from couchbase.protocol.classic._error_mapping import ErrorMapper
from couchbase.result import MutationToken
from tests.conversational_query.constants import (HOTEL,
                                                  HOTEL_COLLECTION,
                                                  HOTEL_KEYSPACE)
from tests.conversational_query.fakes import (API_KEY,
                                              API_KEY_PARAMS,
                                              Connection,
                                              CoreError,
                                              RowStream,
                                              _error,
                                              _ok,
                                              _raw,
                                              cq)
from tests.conversational_query.model_provider import GatedQuery
from tests.environments.test_environment import (SuiteRequirements,
                                                 SyncTestEnvironment,
                                                 build_environment,
                                                 teardown_environment)
from tests.manifest import validate_test_manifest
from tests.observability_test_impls import (InertTracer,
                                            LegacyRecordingSpan,
                                            LegacyRecordingTracer,
                                            RecordingMeter,
                                            RecordingTracer,
                                            TestTracerType,
                                            ThresholdRecordingTracer)
from tests.test_features import ServerFeatures, TestProtocol

# What is checked here is what classic's Conversational Query impl hands the core and does with what comes back,
# with the binding's connection faked.  How the core encodes, routes and maps errors is the core's to test.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)

_MUTATION_STATE = MutationState()
_MUTATION_STATE.add_mutation_token(MutationToken({'partition_id': 1, 'partition_uuid': 2, 'sequence_number': 3,
                                                  'bucket_name': 'default'}))


def _query_errors(*errors: tuple[int, str], err: int, **context: Any) -> CoreError:
    # A Query error item as the binding builds it: the core's code, its first error, whose message is the item's
    # own, and the whole response body.
    code, message = errors[0]
    body = json.dumps({'status': 'errors', 'errors': [{'code': c, 'msg': m} for c, m in errors]})
    return CoreError(err, strerror=message,
                     context={'context_type': 'QueryErrorContext', 'first_error_code': code,
                              'first_error_message': message, 'http_body': body, **context},
                     info={'error_message': message})


class ConversationalQueryUnitTests:

    def test_query_hands_the_core_its_prompt_keyspaces_model_and_options(self) -> None:
        connection = Connection(_ok())
        cq(connection).query('Find hotels in Paris', [HOTEL],
                             ConversationalQueryOptions(use_knowledge=True, hint='h', execute=False,
                                                        output=ConversationalOutput.FTS_SQLPP,
                                                        scan_consistency=QueryScanConsistency.REQUEST_PLUS,
                                                        credential=API_KEY, raw={'custom': 1},
                                                        timeout=timedelta(seconds=2)))
        call, = connection.calls
        assert connection.called == ['conversational_query']
        assert (call['prompt'], call['keyspaces']) == ('Find hotels in Paris', [HOTEL_KEYSPACE])
        assert (call['use_knowledge'], call['hint'], call['execute'], call['output_kind']) == (True, 'h', False,
                                                                                               'fts_sqlpp')
        controls = call['controls']
        assert (controls['scan_consistency'], controls['timeout']) == ('request_plus', 2000)
        assert call['model'] == API_KEY_PARAMS['model']
        assert _raw(controls['raw']) == {'custom': 1}
        assert 'statement' not in controls

    def test_keyspace_names_reach_the_core_unquoted(self) -> None:
        # The core quotes each name and doubles a backtick (encoding.cxx quote and keyspace_path, tested by its
        # keyspace_components_are_escaped), so the SDK must not quote them too.  A dot in a bucket name stays in it.
        connection = Connection(_ok())
        keyspaces = (ConversationalKeyspace('tenant.eu', 's-1', 'c.d'), ConversationalKeyspace('b`k', 's', 'c'))
        # Any iterable, read once.
        cq(connection).query('q', iter(keyspaces))
        assert connection.calls[0]['keyspaces'] == [{'bucket': 'tenant.eu', 'scope': 's-1', 'collection': 'c.d'},
                                                    {'bucket': 'b`k', 'scope': 's', 'collection': 'c'}]

    def test_the_result_reads_the_rows_and_the_fields_the_core_read(self) -> None:
        connection = Connection(_ok(({'count': 140},), generated_statement='SELECT 1',
                                    request_tokens={'prompt_tokens': 1441, 'completion_tokens': None,
                                                    'total_tokens': 1470},
                                    natural_language_processing_time=193_500_000,
                                    generated_statement_executed=True),
                                _ok())
        result = cq(connection).query('q', [HOTEL])
        # The statement is there before the rows are read, and the metadata after them, as for a query.
        assert (result.generated_statement(), result.metadata()) == ('SELECT 1', None)
        assert list(result.rows()) == [{'count': 140}]
        metadata = result.metadata()
        assert metadata is not None and metadata.request_id() == 'r'
        tokens = metadata.request_tokens()
        assert tokens is not None and (tokens.prompt_tokens, tokens.completion_tokens) == (1441, None)
        assert metadata.natural_language_processing_time() == timedelta(milliseconds=193.5)
        assert metadata.generated_statement_executed() is True
        # Without generation or metrics, every Conversational Query part is absent rather than an error.
        bare = cq(connection).query('q', [HOTEL])
        assert (bare.execute(), bare.generated_statement()) == ([], None)
        bare_metadata = bare.metadata()
        assert bare_metadata is not None and bare_metadata.chat_tokens() is None
        assert bare_metadata.natural_language_processing_time() is None

    def test_a_statement_without_rows_is_there_and_its_metadata_once_the_rows_are_read(self) -> None:
        result = cq(Connection(_ok(generated_statement='SELECT 1', generated_statement_executed=False))).query(
            'q', [HOTEL], execute=False)
        assert (result.generated_statement(), result.metadata()) == ('SELECT 1', None)
        assert result.execute() == []
        metadata = result.metadata()
        assert metadata is not None and metadata.generated_statement_executed() is False

    @pytest.mark.parametrize('started', [False, True], ids=['before-results', 'after-results'])
    def test_an_error_before_the_first_row_is_raised_by_the_query(self, started: bool) -> None:
        # Query may open results and then fail, as a timeout during execution does.
        error = CoreError(5, context={'context_type': 'QueryErrorContext'})
        with pytest.raises(InternalServerFailureException):
            cq(Connection(RowStream([error], started=started))).query('q', [HOTEL])

    def test_closing_the_rows_early_cancels_the_request(self) -> None:
        stream = RowStream([json.dumps({'n': 1}).encode(), json.dumps({'n': 2}).encode(), *_ok()])
        result = cq(Connection(stream)).query('q', [HOTEL])
        rows = result.rows()
        assert next(rows) == {'n': 1}
        rows.close()
        assert stream.cancelled and result.metadata() is None

    @pytest.mark.parametrize('err, expected', [
        (5, InternalServerFailureException),
        (14, UnAmbiguousTimeoutException),
    ])
    def test_an_error_after_the_rows_is_raised_by_the_rows_not_the_query(self,
                                                                         err: int,
                                                                         expected: type[CouchbaseException]) -> None:
        rows = [json.dumps({'n': 1}).encode(), CoreError(err, context={'context_type': 'QueryErrorContext'})]
        result = cq(Connection(rows)).query('q', [HOTEL])
        read = []
        with pytest.raises(expected) as raised:
            for row in result.rows():
                read.append(row)
        assert type(raised.value) is expected
        assert (read, result.metadata()) == ([{'n': 1}], None)

    def test_giving_up_before_the_first_row_ends_the_request_and_keeps_the_error(self) -> None:
        # Ctrl-C (or any exception) while query() waits for the first row.
        class Interrupted(RowStream):
            def take_rows(self, timeout: float) -> list[Any]:
                raise KeyboardInterrupt

        tracer = RecordingTracer()
        stream = Interrupted([])
        with pytest.raises(KeyboardInterrupt):
            cq(Connection(stream), tracer).query('q', [HOTEL])
        # Ended now, not when the core next answers, and the span says why.
        assert stream.cancelled
        span, = tracer.spans
        assert span.end_time is not None and 'exception' in span.events

    def test_a_request_cancelled_before_query_answered_ends_its_span_with_the_error(self) -> None:
        # The first item is a bare cancel, as when the connection is closed during the wait.
        tracer = RecordingTracer()
        with pytest.raises(InternalSDKException, match='before Query answered'):
            cq(Connection(RowStream([], started=False)), tracer).query('q', [HOTEL])
        assert 'exception' in tracer.spans[0].events

    @pytest.mark.parametrize('credential, model', [
        (ConversationalModelCredential.capella('a', 'p', 'o'), ConversationalModelOptions(endpoint='e')),
        (ConversationalModelCredential.capella('a', 'p', 'o'),
         ConversationalModelOptions(output_token_limit=1)),
        (ConversationalModelCredential.capella('a', 'p', 'o'), ConversationalModelOptions(moderation=False)),
        (ConversationalModelCredential.capella('a', 'p', 'o'), ConversationalModelOptions(raw={'x': 1})),
        (API_KEY, ConversationalModelOptions(raw={'cred_id': 'x'})),
        # The core refuses an empty key too, and would do so only on a chat's first ask.
        (API_KEY, ConversationalModelOptions(raw={'': 1})),
    ])
    def test_a_model_the_credential_cannot_take_is_refused(self,
                                                           credential: ConversationalModelCredential | None,
                                                           model: ConversationalModelOptions) -> None:
        # RFC 86 wants this before anything is sent.
        with pytest.raises(InvalidArgumentException):
            model_params(model, credential, None)

    @pytest.mark.parametrize('call', [
        lambda c: cq(c).query('q', [HOTEL], model=ConversationalModelOptions(raw={'api_key': 'x'})),
        # The core cannot parse NaN or infinity, and sending either aborts the process.
        lambda c: cq(c).query('q', [HOTEL], model=ConversationalModelOptions(raw={'t': math.nan})),
    ], ids=['query', 'model-raw-nan'])
    def test_a_model_or_raw_value_that_cannot_be_sent_is_refused_before_sending(
            self, call: Callable[[Connection], object]) -> None:
        connection = Connection(_ok())
        with pytest.raises(InvalidArgumentException):
            call(connection)
        assert connection.calls == []

    @pytest.mark.parametrize('opts', [
        {'model': [('name', 'm')]}, {'credential': 'k'}, {'model': {'output_token_limit': -1}}, {'raw': {1: 'a'}},
        {'timeout': timedelta(seconds=-1)},
    ])
    def test_an_option_of_the_wrong_type_or_range_is_refused_before_sending(self, opts: dict[str, Any]) -> None:
        connection = Connection(_ok())
        with pytest.raises(InvalidArgumentException):
            cq(connection).query('q', [HOTEL], **opts)
        assert connection.calls == []

    @pytest.mark.parametrize('call', [lambda c: cq(c).query('', [HOTEL]),
                                      lambda c: cq(c).query('q', cast(Any, ['travel-sample'])),
                                      lambda c: cq(c).query('q', cast(Any, [HOTEL_COLLECTION])),
                                      lambda c: cq(c).query('q', cast(Any, HOTEL)),
                                      lambda c: cq(c).query('q', [])])
    def test_an_empty_prompt_or_keyspaces_that_are_not_conversational_keyspaces_are_refused(
            self, call: Callable[[Connection], object]) -> None:
        connection = Connection(_ok())
        with pytest.raises(InvalidArgumentException):
            call(connection)
        assert connection.calls == []

    def test_a_timeout_query_reports_is_unambiguous_for_a_one_shot_query(self) -> None:
        # The core maps Query's codes (CXXCBC-1172): a timeout Query reports (1080) is unambiguous (14) for the
        # read-only one-shot query.  This pins what reaches the caller, so rerun it when the core pin moves.
        with pytest.raises(UnAmbiguousTimeoutException) as raised:
            cq(Connection(_error(14, first_error_code=1080))).query('q', [HOTEL])
        assert type(raised.value) is UnAmbiguousTimeoutException
        assert isinstance(raised.value.error_context, QueryErrorContext)

    @pytest.mark.parametrize('errors, err, expected', [
        # The core maps the first error (21, rate limited); a later one in the body must not change it.
        ([(19220, 'Too many requests are waiting'), (12016, 'Index not found')], 21, RateLimitedException),
        ([(12016, 'Index not found'), (19220, 'Too many requests are waiting')], 17, QueryIndexNotFoundException),
    ], ids=['rate-limited-first', 'index-not-found-first'])
    @pytest.mark.parametrize('after_rows', [False, True], ids=['before-rows', 'after-rows'])
    def test_the_first_query_error_decides_the_exception(self,
                                                         errors: list[tuple[int, str]],
                                                         err: int,
                                                         expected: type[CouchbaseException],
                                                         after_rows: bool) -> None:
        # RFC 86: the first top-level error decides the mapping, and the core has already mapped it.
        error = _query_errors(*errors, err=err, operation='query')
        rows = [json.dumps({'n': 1}).encode()] if after_rows else []
        with pytest.raises(CouchbaseException) as raised:
            cq(Connection([*rows, error])).query('q', [HOTEL]).execute()
        assert type(raised.value) is expected
        # The whole response is still in the context.
        assert '12016' in (cast(QueryErrorContext, raised.value.error_context).response_body or '')

    # RFC 86's codes, with the code the core gives each (core/conversational_query/errors.cxx), and some it leaves to
    # Query's handling.  The SDK reads only that the context names an operation, not which.  The message names a
    # missing index, as Query's text match looks for, but cannot change a code the core has mapped.  The text only
    # refines a code the SDK has no exception for, or the fallback the core gives 19255 and a plain 19243, as an
    # ordinary query's would.
    @pytest.mark.parametrize('code, err, message, expected', [
        (19220, 21, 'Index not found', RateLimitedException),
        (19221, 21, 'Index not found', RateLimitedException),
        (19222, 15, 'Index not found', FeatureUnavailableException),
        (19226, 3, 'Index not found', InvalidArgumentException),
        (19228, 3, 'Unsupported model provider: Index not found', InvalidArgumentException),
        (19236, 205, 'Index not found', ConversationalChatCurrentlyUnavailableException),
        (19240, 21, 'Index not found', RateLimitedException),
        (19241, 6, 'Index not found', AuthenticationException),
        (19243, 21, 'Index not found', RateLimitedException),
        (19246, 3, 'Index not found', InvalidArgumentException),
        (19257, 3, 'Index not found', InvalidArgumentException),
        (19243, 5, 'Index not found', QueryIndexNotFoundException),
        (19255, 3, 'Index not found', QueryIndexNotFoundException),
        (1080, 13, 'Index not found', AmbiguousTimeoutException),
        (1080, 14, 'Index not found', UnAmbiguousTimeoutException),
        (12016, 17, 'Index not found', QueryIndexNotFoundException),
        (12003, 202, 'Keyspace not found in CB datastore', KeyspaceNotFoundException),
        (12021, 202, 'Scope not found in CB datastore', ScopeNotFoundException),
        (4000, 201, 'No index available on keyspace', QueryIndexNotFoundException),
    ], ids=['19220', '19221', '19222', '19226', '19228', '19236', '19240', '19241', '19243-nested-19240', '19246',
            '19257', '19243', '19255', '1080-chat', '1080-one-shot', '12016', '12003', '12021', '4000'])
    def test_the_cores_mapping_of_a_conversational_query_error_is_kept(self,
                                                                       code: int,
                                                                       err: int,
                                                                       message: str,
                                                                       expected: type[CouchbaseException]) -> None:
        error = ErrorMapper.build_exception(_query_errors((code, message), err=err, operation='query'))
        assert type(error) is expected

    # RFC 86 leaves 19255, and 19243 without a nested 19240, to Query's handling of an error it does not map.  The core
    # gives them its fallback code, 5 (or 3 when Query answers HTTP 400), and the first error's message refines that as
    # it would for an ordinary query.  A message that matches nothing keeps the fallback's exception.
    @pytest.mark.parametrize('code, err, message, expected', [
        (19243, 5, 'Restore failed: Index not found', QueryIndexNotFoundException),
        (19255, 3, 'Chat already active: Keyspace not found', KeyspaceNotFoundException),
        (19255, 3, 'Chat already active', InvalidArgumentException),
    ], ids=['19243-index-not-found', '19255-keyspace-not-found', '19255-no-match'])
    def test_a_conversational_query_error_left_to_query_is_refined_by_its_message(self,
                                                                                  code: int,
                                                                                  err: int,
                                                                                  message: str,
                                                                                  expected: type[CouchbaseException]
                                                                                  ) -> None:
        error = ErrorMapper.build_exception(_query_errors((code, message), err=err, operation='query'))
        assert type(error) is expected

    def test_a_query_error_is_mapped_as_before(self) -> None:
        # Ordinary Query still searches the whole response body, so a later index error wins over the core's code.
        error = _query_errors((19220, 'Too many requests are waiting'), (12016, 'Index not found'), err=21)
        assert type(ErrorMapper.build_exception(error)) is QueryIndexNotFoundException

    @pytest.mark.parametrize('opts', [
        {'consistent_with': MutationState()},
        {'scan_consistency': QueryScanConsistency.REQUEST_PLUS, 'consistent_with': _MUTATION_STATE},
    ], ids=['empty-mutation-state', 'conflicting-consistency'])
    def test_consistency_controls_query_refuses_are_an_invalid_argument(self, opts: dict[str, Any]) -> None:
        # Query's own handling refuses these with a TypeError; RFC 86 wants InvalidArgumentException.
        connection = Connection(_ok())
        with pytest.raises(InvalidArgumentException):
            cq(connection).query('q', [HOTEL], **opts)
        assert connection.calls == []

    def test_a_query_has_its_own_span_without_the_statement(self) -> None:
        tracer = RecordingTracer()
        cq(Connection(_ok()), tracer).query('q', [HOTEL])
        assert [span.name for span in tracer.spans] == ['conversational_query']
        assert not any('db.query.text' in span.attributes or 'db.statement' in span.attributes
                       for span in tracer.spans)

    @pytest.mark.parametrize('tracer_type, traced', [
        (RecordingTracer, True), (ThresholdRecordingTracer, True), (InertTracer, False), (LegacyRecordingTracer, False),
    ], ids=['request-tracer', 'threshold-logging', 'no-op', 'legacy'])
    def test_a_query_is_traced_and_metered_under_each_kind_of_tracer(self,
                                                                     tracer_type: type[TestTracerType],
                                                                     traced: bool) -> None:
        # As for range scan, a legacy tracer gets no span.  The metrics do not depend on the tracer.
        tracer, meter = tracer_type(), RecordingMeter()
        cq(Connection(_ok()), tracer, meter).query('q', [HOTEL]).execute()
        assert [span.name for span in tracer.spans] == (['conversational_query'] if traced else [])
        recorder = meter.get_value_recorder_by_op_name(Op.ConversationalQuery)
        assert recorder is not None and len(recorder.values) == 1

    @pytest.mark.parametrize('tracer_type', [RecordingTracer, ThresholdRecordingTracer, InertTracer,
                                             LegacyRecordingTracer])
    def test_a_legacy_parent_span_is_refused_under_every_tracer(self, tracer_type: type[TestTracerType]) -> None:
        connection, tracer = Connection(_ok()), tracer_type()
        parent = cast(Any, LegacyRecordingSpan('parent'))
        with pytest.raises(InvalidArgumentException, match='RequestSpanProtocol'):
            cq(connection, tracer).query('q', [HOTEL], ConversationalQueryOptions(parent_span=parent))
        assert connection.calls == [] and tracer.spans == []

    def test_a_failed_operation_span_has_the_raised_error_without_its_context(self) -> None:
        tracer = RecordingTracer()
        response = [_query_errors((19220, 'rate limited for MSG-7f3a'), err=21, operation='query')]
        with pytest.raises(RateLimitedException):
            cq(Connection(response), tracer).query('list two hotels', [HOTEL])
        span, = tracer.spans
        assert span.status == SpanStatusCode.ERROR
        assert span.events == {'exception': {'exception.type': 'couchbase.exceptions.RateLimitedException'}}
        assert 'MSG-7f3a' not in repr((span.events, span.attributes))

    def test_couchbase2_does_not_offer_it(self) -> None:
        cluster = Cluster('couchbase2://localhost', ClusterOptions(PasswordAuthenticator('u', 'p')))
        try:
            with pytest.raises(FeatureUnavailableException, match='Conversational Query'):
                cluster.conversational_query()
        finally:
            cluster.close()


# Through the compiled binding, the core and a real Query service, so it catches buffering wherever it comes back.
@pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)
class ConversationalQueryStreamTestSuite(SuiteRequirements):
    NUM_DOCS = 0
    REQUIRED_FEATURES = [ServerFeatures.Query]

    TEST_MANIFEST = [
        'test_rows_reach_the_caller_before_the_response_completes',
    ]

    @pytest.fixture(scope='class')
    def gated(self, cb_env: SyncTestEnvironment) -> Generator[GatedQuery, None, None]:
        gated = GatedQuery(cb_env)
        inserted = False
        try:
            # Query refuses a keyspace with no documents (7014).
            cb_env.collection.insert(gated.doc_key, {'name': 'gated'})
            inserted = True
            yield gated
        finally:
            try:
                gated.close()
            finally:
                # Only the document this fixture inserted.
                if inserted:
                    with suppress(CouchbaseException):
                        cb_env.collection.remove(gated.doc_key)

    def test_rows_reach_the_caller_before_the_response_completes(self,
                                                                 cb_env: SyncTestEnvironment,
                                                                 gated: GatedQuery) -> None:
        gated.gate.clear()
        # Opens the gate if the first row never comes, so a buffering client fails the assertion below rather
        # than hanging the run.
        watchdog = threading.Timer(30, gated.gate.set)
        watchdog.start()
        rows = None
        try:
            keyspace = ConversationalKeyspace.from_collection(cb_env.collection)
            result = cb_env.cluster.conversational_query().query('rows before the end', [keyspace], **gated.options())
            assert 'CURL' in (result.generated_statement() or '')
            rows = result.rows()
            first = next(rows)
            assert not gated.gate.is_set(), \
                'the first row reached the caller only after the gate opened (buffered, or slower than 30 s)'
            assert first['i'] == 0 and result.metadata() is None
            gated.gate.set()
            assert [row['i'] for row in rows] == [1, 2]
            assert result.metadata() is not None
        finally:
            watchdog.cancel()
            gated.gate.set()
            if rows is not None:
                rows.close()


class ConversationalQueryStreamTests(ConversationalQueryStreamTestSuite):

    @pytest.fixture(scope='class', autouse=True)
    def manifest_validated(self) -> None:
        validate_test_manifest(ConversationalQueryStreamTestSuite, self.__class__)

    @pytest.fixture(scope='class', name='cb_env')
    def couchbase_test_environment(self,
                                   cb_base_env: SyncTestEnvironment
                                   ) -> Generator[SyncTestEnvironment, None, None]:
        env = build_environment(cb_base_env, ConversationalQueryStreamTestSuite)
        yield env
        teardown_environment(env, ConversationalQueryStreamTestSuite)
