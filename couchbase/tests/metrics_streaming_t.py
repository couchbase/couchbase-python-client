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

import gc
from collections.abc import Generator

import pytest

from couchbase.common._operations import Op
from couchbase.exceptions import (CouchbaseException,
                                  DataverseNotFoundException,
                                  DesignDocumentNotFoundException,
                                  InvalidArgumentException,
                                  ParsingFailedException,
                                  QueryIndexNotFoundException)
from couchbase.management.views import DesignDocumentNamespace
from couchbase.search import SearchRequest, TermQuery
from tests.environments.metrics_environment import MeterType, MetricsEnvironment
from tests.environments.search_environment import SearchEnvironment
from tests.environments.test_environment import (ConnectionStrategy,
                                                 SuiteRequirements,
                                                 SyncTestEnvironment,
                                                 TestProtocol,
                                                 build_environment,
                                                 teardown_environment)
from tests.environments.views_environment import ViewsEnvironment
from tests.manifest import validate_test_manifest
from tests.metrics_validators import HttpMeterValidator
from tests.test_features import EnvironmentFeatures, ServerFeatures

TRIVIAL_STATEMENT = 'SELECT 1=1;'
NAMED_PARAM_STATEMENT = 'SELECT $named_param as param '
POSITIONAL_PARAM_STATEMENT = 'SELECT $1 as param '
INVALID_STATEMENT = 'This is not SQL++;'
# Over twice the 256-row read-ahead, so a stream abandoned after a row has not reached its end.
# 6.6 fails ARRAY_RANGE(0, 100000) with 5010 "Out of range evaluating ARRAY_RANGE()".
LARGE_STATEMENT = 'SELECT RAW d FROM ARRAY_RANGE(0, 1000) AS d'
ROW_STREAM_EXCLUDE_REASON = 'txcouchbase always buffers and does not read _stream_rows'
MISSING_INDEX = 'not-an-index'
# `search()` takes a request where `search_query()` takes a bare query.  The request is the
# modern surface and the one worth measuring; wrapping here is what makes the annotation true.
MISSING_INDEX_REQUEST = SearchRequest(TermQuery('auto'))


class StreamingMetricsTestSuite(SuiteRequirements):
    # What varies across these services is how much of the bucket/scope/collection triple an
    # operation carries: a cluster-level query none of it, the same query on a scope the bucket
    # and the scope, a view query the bucket alone because a design document belongs to one.
    # Each test states which it expects and the validator asserts the others are absent, since
    # a scope name attached to a cluster-level query is a defect nothing else would notice.
    #
    # The rows have to be drained before anything is measured: a streaming operation returns
    # before the server has finished answering and the metric is recorded when the stream ends.
    # Draining goes through the environment helpers rather than a comprehension over `rows()`,
    # which is what lets the same statement work under Twisted.
    #
    # A failing case puts the call inside the `pytest.raises` block along with the drain,
    # because which of the two raises is api-dependent: sync and acouchbase build a lazy request
    # and fail from the iteration, while a Twisted call can errback on its own.
    #
    # Sixteen named tests rather than four reset-run-validate sequences over the same cases: a
    # sequence names the test on failure rather than the case.

    # A meter is a cluster option, so the suite needs a cluster of its own.
    CONNECTION_STRATEGY = ConnectionStrategy.NEW_CONNECTION
    # Nothing here reads a document: every statement is a constant expression, and the search
    # and view cases name objects that deliberately do not exist.
    NUM_DOCS = 0

    TEST_MANIFEST = [
        'test_analytics_query',
        'test_analytics_query_invalid_statement',
        'test_analytics_query_named_parameters',
        'test_analytics_query_positional_parameters',
        'test_query',
        'test_query_invalid_statement',
        'test_query_named_parameters',
        'test_query_positional_parameters',
        'test_query_row_stream',
        'test_query_row_stream_early_break',
        'test_query_row_stream_invalid_statement',
        'test_scope_analytics_query',
        'test_scope_query',
        'test_scope_query_invalid_statement',
        'test_scope_query_named_parameters',
        'test_scope_query_positional_parameters',
        'test_scope_search_query_missing_index',
        'test_search_query_missing_index',
        'test_view_query_missing_design_document',
    ]

    @pytest.fixture(scope='class')
    def check_analytics_supported(self, cb_env: SyncTestEnvironment) -> None:
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.Analytics, cb_env.server_context)

    @pytest.fixture(scope='class')
    def check_query_supported(self, cb_env: SyncTestEnvironment) -> None:
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.Query, cb_env.server_context)

    @pytest.fixture(scope='class')
    def check_search_supported(self, cb_env: SyncTestEnvironment) -> None:
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.Search, cb_env.server_context)

    @pytest.fixture(scope='class')
    def check_views_supported(self, cb_env: SyncTestEnvironment) -> None:
        # Not ServerFeatures.Views: it is unmapped in FEATURE_SERVICES because views ride the
        # data nodes, so it reads as "runs anywhere, including the mock", where a view query
        # comes back 501.  ViewIndexManagement is what views_t settled on for the same reason.
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.ViewIndexManagement,
                                                       cb_env.server_context)

    @pytest.fixture(scope='class')
    def check_collections_supported(self, cb_env: SyncTestEnvironment) -> None:
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.Collections, cb_env.server_context)

    @pytest.fixture(scope='class')
    def check_scope_search_supported(self, cb_env: SyncTestEnvironment) -> None:
        # Scope-level search needs 7.6; the client refuses it on an older cluster before
        # dispatching, so the test would assert on a span that never reached the server.
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.ScopeSearch, cb_env.server_context)

    @pytest.fixture(name='http_validator')
    def http_validator_fixture(self, cb_env: SyncTestEnvironment) -> HttpMeterValidator:
        validator = MetricsEnvironment.http_meter_validator(cb_env)
        validator.reset()
        return validator

    # ------------------------------------------------------------------
    # Query, at the cluster
    # ------------------------------------------------------------------

    @pytest.mark.usefixtures('check_query_supported')
    def test_query(self, cb_env: SyncTestEnvironment, http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.query(TRIVIAL_STATEMENT)
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query)

    @pytest.mark.usefixtures('check_query_supported')
    def test_query_named_parameters(self,
                                    cb_env: SyncTestEnvironment,
                                    http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.query(NAMED_PARAM_STATEMENT, named_parameters={'named_param': 5})
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query)

    @pytest.mark.usefixtures('check_query_supported')
    def test_query_positional_parameters(self,
                                         cb_env: SyncTestEnvironment,
                                         http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.query(POSITIONAL_PARAM_STATEMENT, positional_parameters=['hello'])
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query)

    @pytest.mark.usefixtures('check_query_supported')
    def test_query_invalid_statement(self,
                                     cb_env: SyncTestEnvironment,
                                     http_validator: HttpMeterValidator) -> None:
        # The gateway reports a parse error as a bare INVALID_ARGUMENT.
        refused = InvalidArgumentException if cb_env.protocol == TestProtocol.COUCHBASE2 else ParsingFailedException
        with pytest.raises(refused):
            result = cb_env.cluster.query(INVALID_STATEMENT)
            cb_env.drain_rows(result)
        http_validator.validate_http_op(Op.Query, validate_error=True)

    # ------------------------------------------------------------------
    # Query, on a scope
    # ------------------------------------------------------------------

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)
    @pytest.mark.testgen_exclude('txcouchbase', reason=ROW_STREAM_EXCLUDE_REASON)
    def test_query_row_stream(self, cb_env: SyncTestEnvironment, http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.query(TRIVIAL_STATEMENT, _stream_rows=True)
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query)

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)
    @pytest.mark.testgen_exclude('txcouchbase', reason=ROW_STREAM_EXCLUDE_REASON)
    def test_query_row_stream_early_break(self, cb_env: SyncTestEnvironment,
                                          http_validator: HttpMeterValidator) -> None:
        # A stream abandoned by a break, never closed, ends as a success once it is collected.
        result = cb_env.cluster.query(LARGE_STATEMENT, _stream_rows=True)
        for _ in result.rows():
            break
        del result
        gc.collect()
        http_validator.validate_http_op(Op.Query)

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)
    @pytest.mark.testgen_exclude('txcouchbase', reason=ROW_STREAM_EXCLUDE_REASON)
    def test_query_row_stream_invalid_statement(self,
                                                cb_env: SyncTestEnvironment,
                                                http_validator: HttpMeterValidator) -> None:
        with pytest.raises(ParsingFailedException):
            result = cb_env.cluster.query(INVALID_STATEMENT, _stream_rows=True)
            cb_env.drain_rows(result)
        http_validator.validate_http_op(Op.Query, validate_error=True)

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.usefixtures('check_collections_supported')
    def test_scope_query(self, cb_env: SyncTestEnvironment, http_validator: HttpMeterValidator) -> None:
        result = cb_env.scope.query(TRIVIAL_STATEMENT)
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query,
                                        bucket_name=cb_env.bucket.name,
                                        scope_name=cb_env.scope.name)

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.usefixtures('check_collections_supported')
    def test_scope_query_named_parameters(self,
                                          cb_env: SyncTestEnvironment,
                                          http_validator: HttpMeterValidator) -> None:
        result = cb_env.scope.query(NAMED_PARAM_STATEMENT, named_parameters={'named_param': 5})
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query,
                                        bucket_name=cb_env.bucket.name,
                                        scope_name=cb_env.scope.name)

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.usefixtures('check_collections_supported')
    def test_scope_query_positional_parameters(self,
                                               cb_env: SyncTestEnvironment,
                                               http_validator: HttpMeterValidator) -> None:
        result = cb_env.scope.query(POSITIONAL_PARAM_STATEMENT, positional_parameters=['hello'])
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.Query,
                                        bucket_name=cb_env.bucket.name,
                                        scope_name=cb_env.scope.name)

    @pytest.mark.usefixtures('check_query_supported')
    @pytest.mark.usefixtures('check_collections_supported')
    def test_scope_query_invalid_statement(self,
                                           cb_env: SyncTestEnvironment,
                                           http_validator: HttpMeterValidator) -> None:
        # The gateway reports a parse error as a bare INVALID_ARGUMENT.
        refused = InvalidArgumentException if cb_env.protocol == TestProtocol.COUCHBASE2 else ParsingFailedException
        with pytest.raises(refused):
            result = cb_env.scope.query(INVALID_STATEMENT)
            cb_env.drain_rows(result)
        http_validator.validate_http_op(Op.Query,
                                        validate_error=True,
                                        bucket_name=cb_env.bucket.name,
                                        scope_name=cb_env.scope.name)

    # ------------------------------------------------------------------
    # Analytics
    # ------------------------------------------------------------------

    @pytest.mark.usefixtures('check_analytics_supported')
    def test_analytics_query(self, cb_env: SyncTestEnvironment, http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.analytics_query(TRIVIAL_STATEMENT)
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.AnalyticsQuery)

    @pytest.mark.usefixtures('check_analytics_supported')
    def test_analytics_query_named_parameters(self,
                                              cb_env: SyncTestEnvironment,
                                              http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.analytics_query(NAMED_PARAM_STATEMENT, named_parameters={'named_param': 5})
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.AnalyticsQuery)

    @pytest.mark.usefixtures('check_analytics_supported')
    def test_analytics_query_positional_parameters(self,
                                                   cb_env: SyncTestEnvironment,
                                                   http_validator: HttpMeterValidator) -> None:
        result = cb_env.cluster.analytics_query(POSITIONAL_PARAM_STATEMENT, positional_parameters=['hello'])
        cb_env.assert_rows_exact(result, 1)
        http_validator.validate_http_op(Op.AnalyticsQuery)

    @pytest.mark.usefixtures('check_analytics_supported')
    def test_analytics_query_invalid_statement(self,
                                               cb_env: SyncTestEnvironment,
                                               http_validator: HttpMeterValidator) -> None:
        # The base exception, not ParsingFailedException, and that is a statement about the
        # SDK rather than about analytics.  The core reports an analytics syntax error as
        # compilation_failure, which the exception map does not carry (PYCBC-1920), so the same
        # mistake that raises ParsingFailedException from query arrives here unmapped.
        # Asserting the base class keeps this test honest about today and still passes once it
        # is mapped.
        with pytest.raises(CouchbaseException):
            result = cb_env.cluster.analytics_query(INVALID_STATEMENT)
            cb_env.drain_rows(result)
        http_validator.validate_http_op(Op.AnalyticsQuery, validate_error=True)

    @pytest.mark.usefixtures('check_analytics_supported')
    @pytest.mark.usefixtures('check_collections_supported')
    def test_scope_analytics_query(self,
                                   cb_env: SyncTestEnvironment,
                                   http_validator: HttpMeterValidator) -> None:
        # The statement is the one that succeeds at the cluster.  On a scope it resolves
        # against a dataverse mapped to that scope, which this suite never creates, so what is
        # under test is that the failure still carries the bucket and the scope.
        with pytest.raises(DataverseNotFoundException):
            result = cb_env.scope.analytics_query(TRIVIAL_STATEMENT)
            cb_env.drain_rows(result)
        http_validator.validate_http_op(Op.AnalyticsQuery,
                                        validate_error=True,
                                        bucket_name=cb_env.bucket.name,
                                        scope_name=cb_env.scope.name)

    # ------------------------------------------------------------------
    # Search and views, failures only
    # ------------------------------------------------------------------

    @pytest.mark.usefixtures('check_search_supported')
    def test_search_query_missing_index(self,
                                        cb_env: SyncTestEnvironment,
                                        http_validator: HttpMeterValidator) -> None:
        # Only the failure, because a search index is expensive to stand up.  The request
        # still reaches the server and is refused there, which is all this suite needs: what it
        # measures is the operation, not the result.
        with pytest.raises(QueryIndexNotFoundException):
            result = cb_env.cluster.search(MISSING_INDEX, MISSING_INDEX_REQUEST)
            SearchEnvironment.assert_rows_exact(result, 0)
        http_validator.validate_http_op(Op.SearchQuery, validate_error=True)

    @pytest.mark.usefixtures('check_scope_search_supported')
    def test_scope_search_query_missing_index(self,
                                              cb_env: SyncTestEnvironment,
                                              http_validator: HttpMeterValidator) -> None:
        with pytest.raises(QueryIndexNotFoundException):
            result = cb_env.scope.search(MISSING_INDEX, MISSING_INDEX_REQUEST)
            SearchEnvironment.assert_rows_exact(result, 0)
        http_validator.validate_http_op(Op.SearchQuery,
                                        validate_error=True,
                                        bucket_name=cb_env.bucket.name,
                                        scope_name=cb_env.scope.name)

    @pytest.mark.usefixtures('check_views_supported')
    def test_view_query_missing_design_document(self,
                                                cb_env: SyncTestEnvironment,
                                                http_validator: HttpMeterValidator) -> None:
        # The bucket and nothing else: a design document belongs to a bucket, not a scope.
        with pytest.raises(DesignDocumentNotFoundException):
            result = cb_env.bucket.view_query('fake-ddoc',
                                              'fake-view',
                                              limit=10,
                                              namespace=DesignDocumentNamespace.DEVELOPMENT)
            ViewsEnvironment.drain(result)
        http_validator.validate_http_op(Op.ViewQuery,
                                        validate_error=True,
                                        bucket_name=cb_env.bucket.name)


class StreamingMetricsTests(StreamingMetricsTestSuite):

    @pytest.fixture(scope='class', autouse=True)
    def manifest_validated(self) -> None:
        validate_test_manifest(StreamingMetricsTestSuite, self.__class__)

    @pytest.fixture(scope='class', name='cb_env', params=[MeterType.Basic, MeterType.NoOp])
    def couchbase_test_environment(self,
                                   cb_base_env: SyncTestEnvironment,
                                   request: pytest.FixtureRequest
                                   ) -> Generator[SyncTestEnvironment, None, None]:
        env = build_environment(cb_base_env,
                                StreamingMetricsTestSuite,
                                meter=MetricsEnvironment.make_meter(request.param))
        yield env
        teardown_environment(env, StreamingMetricsTestSuite)
