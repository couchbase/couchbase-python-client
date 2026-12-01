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
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from couchbase.common._operations import Op
from couchbase.exceptions import (CollectionNotFoundException,
                                  DocumentNotFoundException,
                                  InvalidArgumentException)
from couchbase.kv_range_scan import (PrefixScan,
                                     RangeScan,
                                     SamplingScan,
                                     ScanTerm)
from couchbase.mutation_state import MutationState
from couchbase.options import ScanOptions
from couchbase.result import ScanResult
from tests.environments.test_environment import (ConnectionStrategy,
                                                 SuiteRequirements,
                                                 SyncTestEnvironment,
                                                 TestProtocol,
                                                 build_environment,
                                                 teardown_environment)
from tests.environments.tracing_environment import TracingEnvironment, TracingType
from tests.manifest import validate_test_manifest
from tests.observability_test_impls import PARENT_SPAN_PREFIX, LegacyRecordingSpan
from tests.test_features import EnvironmentFeatures, ServerFeatures
from tests.tracing_validators import KeyValueSpanValidator, RangeScanExpectations

SCAN_TIMEOUT = timedelta(seconds=10)
# RFC 73: the server batch time limit is 90% of the scan timeout.
SCAN_TIME_LIMIT_MS = 9000
# The core's upper bound for a prefix, appended to the prefix to make the range's end.
PREFIX_SCAN_END = b'\xf4\x8f\xfb\xfb'
SAMPLING_LIMIT = 3
MISSING_COLLECTION_TIMEOUT = timedelta(seconds=2)
MISSING_COLLECTION = 'not-a-collection'


class RangeScanTracingTestSuite(SuiteRequirements):
    # The core makes a span per partition under the scan span, and a CREATE, CONTINUE or CANCEL
    # span per request under each partition.  The scan span ends only once every partition span
    # has, which can be after the last row, so the validator waits for it.
    #
    # A legacy tracer gets no scan span, and a legacy parent span is refused outright: range scan
    # tracing supports only the request tracer APIs.

    # A tracer is a cluster option, so the suite needs a cluster of its own.
    CONNECTION_STRATEGY = ConnectionStrategy.NEW_CONNECTION
    # The scan corpus is written by the scan_state fixture.
    NUM_DOCS = 0
    NUM_SCAN_DOCS = 10
    # The gateway has no range scan.
    UNSUPPORTED_PROTOCOLS = [TestProtocol.COUCHBASE2]

    TEST_MANIFEST = [
        'test_prefix_scan',
        'test_prefix_scan_with_parent',
        'test_range_scan',
        'test_range_scan_cancel',
        'test_range_scan_early_break',
        'test_range_scan_missing_collection',
        'test_sampling_scan',
        'test_sampling_scan_with_seed',
        'test_scan_refuses_legacy_parent_span',
    ]

    @pytest.fixture(scope='class')
    def check_range_scan_supported(self, cb_env: SyncTestEnvironment) -> None:
        EnvironmentFeatures.check_if_feature_supported(ServerFeatures.KeyValueRangeScan, cb_env.server_context)

    @pytest.fixture(scope='class')
    def test_id(self) -> str:
        return str(uuid4())

    @pytest.fixture(scope='class')
    def test_ids(self, test_id: str) -> list[str]:
        return [f'{test_id}-{i}' for i in range(self.NUM_SCAN_DOCS)]

    @pytest.fixture(scope='class')
    def scan_state(self, cb_env: SyncTestEnvironment, test_ids: list[str]) -> MutationState:
        # Passed as ScanOptions(consistent_with=...) so a scan never races the upserts.
        results = [cb_env.collection.upsert(doc_id, {'id': doc_id}) for doc_id in test_ids]
        return MutationState(*results)

    @pytest.fixture(name='kv_validator')
    def kv_validator_fixture(self, cb_env: SyncTestEnvironment, scan_state: MutationState) -> KeyValueSpanValidator:
        # Depends on scan_state so the upserts' spans are cleared before the scan.
        validator = TracingEnvironment.kv_span_validator(cb_env)
        validator.reset()
        return validator

    @pytest.fixture(scope='class')
    def check_request_tracer(self, cb_env: SyncTestEnvironment) -> None:
        if TracingEnvironment.kv_span_validator(cb_env).is_legacy:
            pytest.skip('A legacy parent span is refused; see test_scan_refuses_legacy_parent_span.')

    def _purge_temp_docs(self, cb_env: SyncTestEnvironment, test_ids: list[str]) -> None:
        for doc_id in test_ids:
            try:
                cb_env.collection.remove(doc_id)
            except DocumentNotFoundException:
                pass

    def _scan_options(self, scan_state: MutationState, **kwargs: Any) -> ScanOptions:
        return ScanOptions(timeout=SCAN_TIMEOUT, consistent_with=scan_state, **kwargs)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_prefix_scan(self,
                         cb_env: SyncTestEnvironment,
                         kv_validator: KeyValueSpanValidator,
                         test_id: str,
                         scan_state: MutationState) -> None:
        res = cb_env.collection.scan(PrefixScan(test_id), self._scan_options(scan_state, ids_only=True))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert len(rows) == self.NUM_SCAN_DOCS
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='range',
                                                               without_content=True,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               from_term=test_id.encode(),
                                                               to_term=test_id.encode() + PREFIX_SCAN_END))

    @pytest.mark.usefixtures('check_range_scan_supported')
    @pytest.mark.usefixtures('check_request_tracer')
    def test_prefix_scan_with_parent(self,
                                     cb_env: SyncTestEnvironment,
                                     kv_validator: KeyValueSpanValidator,
                                     test_id: str,
                                     scan_state: MutationState) -> None:
        parent = kv_validator.new_parent_span(Op.RangeScan)
        res = cb_env.collection.scan(PrefixScan(test_id),
                                     self._scan_options(scan_state, ids_only=True, parent_span=parent))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert len(rows) == self.NUM_SCAN_DOCS
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='range',
                                                               without_content=True,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               from_term=test_id.encode(),
                                                               to_term=test_id.encode() + PREFIX_SCAN_END),
                                         parent_span=parent)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan(self,
                        cb_env: SyncTestEnvironment,
                        kv_validator: KeyValueSpanValidator,
                        test_id: str,
                        scan_state: MutationState) -> None:
        # Both terms are inclusive, so the scan returns the two documents they name.
        res = cb_env.collection.scan(RangeScan(ScanTerm(f'{test_id}-1'), ScanTerm(f'{test_id}-2')),
                                     self._scan_options(scan_state))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert len(rows) == 2
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='range',
                                                               without_content=False,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               from_term=f'{test_id}-1'.encode(),
                                                               to_term=f'{test_id}-2'.encode()))

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan_cancel(self,
                               cb_env: SyncTestEnvironment,
                               kv_validator: KeyValueSpanValidator,
                               test_id: str,
                               scan_state: MutationState) -> None:
        # Cancelled after the first row, so the span ends once the open partitions have.
        res = cb_env.collection.scan(PrefixScan(test_id), self._scan_options(scan_state, ids_only=True))
        rows: list[ScanResult] = []
        for r in res.rows():
            if len(rows) == 0:
                res.cancel_scan()
            rows.append(r)
        assert 0 < len(rows) < self.NUM_SCAN_DOCS
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='range',
                                                               without_content=True,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               completed=False,
                                                               from_term=test_id.encode(),
                                                               to_term=test_id.encode() + PREFIX_SCAN_END))

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan_early_break(self,
                                    cb_env: SyncTestEnvironment,
                                    kv_validator: KeyValueSpanValidator,
                                    test_id: str,
                                    scan_state: MutationState) -> None:
        # A scan abandoned by a break, never closed, is ended as a success once it is collected.
        res = cb_env.collection.scan(PrefixScan(test_id), self._scan_options(scan_state, ids_only=True))
        for _ in res.rows():
            break
        del res
        gc.collect()
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='range',
                                                               without_content=True,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               completed=False,
                                                               from_term=test_id.encode(),
                                                               to_term=test_id.encode() + PREFIX_SCAN_END))

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan_missing_collection(self,
                                           cb_env: SyncTestEnvironment,
                                           kv_validator: KeyValueSpanValidator,
                                           test_id: str) -> None:
        # The scan fails on the collection id lookup, before any partition opens.
        collection = cb_env.scope.collection(MISSING_COLLECTION)
        with pytest.raises(CollectionNotFoundException):
            res = collection.scan(PrefixScan(test_id), ScanOptions(timeout=MISSING_COLLECTION_TIMEOUT))
            for _ in res.rows():
                pass
        kv_validator.validate_unstarted_range_scan(RangeScanExpectations(scan_type='range',
                                                                         without_content=False,
                                                                         time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                                         from_term=test_id.encode(),
                                                                         to_term=test_id.encode() + PREFIX_SCAN_END))

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_sampling_scan(self,
                           cb_env: SyncTestEnvironment,
                           kv_validator: KeyValueSpanValidator,
                           scan_state: MutationState) -> None:
        res = cb_env.collection.scan(SamplingScan(SAMPLING_LIMIT), self._scan_options(scan_state, ids_only=True))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert 0 < len(rows) <= SAMPLING_LIMIT
        # The scan stops at its limit with partitions still open.
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='sampling',
                                                               without_content=True,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               completed=False,
                                                               limit=SAMPLING_LIMIT))

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_sampling_scan_with_seed(self,
                                     cb_env: SyncTestEnvironment,
                                     kv_validator: KeyValueSpanValidator,
                                     scan_state: MutationState) -> None:
        res = cb_env.collection.scan(SamplingScan(SAMPLING_LIMIT, seed=42), self._scan_options(scan_state))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert 0 < len(rows) <= SAMPLING_LIMIT
        kv_validator.validate_range_scan(RangeScanExpectations(scan_type='sampling',
                                                               without_content=False,
                                                               time_limit_ms=SCAN_TIME_LIMIT_MS,
                                                               completed=False,
                                                               limit=SAMPLING_LIMIT,
                                                               seed=42))

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_scan_refuses_legacy_parent_span(self,
                                             cb_env: SyncTestEnvironment,
                                             kv_validator: KeyValueSpanValidator,
                                             test_id: str,
                                             scan_state: MutationState) -> None:
        # Refused under every tracer, before anything is sent.
        parent = LegacyRecordingSpan(f'{PARENT_SPAN_PREFIX}range_scan_span')
        with pytest.raises(InvalidArgumentException):
            cb_env.collection.scan(PrefixScan(test_id),
                                   self._scan_options(scan_state, parent_span=parent))
        kv_validator.validate_no_spans()


class RangeScanTracingTests(RangeScanTracingTestSuite):

    @pytest.fixture(scope='class', autouse=True)
    def manifest_validated(self) -> None:
        validate_test_manifest(RangeScanTracingTestSuite, self.__class__)

    @pytest.fixture(scope='class', name='cb_env', params=[TracingType.Basic,
                                                          TracingType.Legacy,
                                                          TracingType.NoOp,
                                                          TracingType.ThresholdLogging])
    def couchbase_test_environment(self,
                                   cb_base_env: SyncTestEnvironment,
                                   request: pytest.FixtureRequest,
                                   test_ids: list[str]) -> Generator[SyncTestEnvironment, None, None]:
        env = build_environment(cb_base_env,
                                RangeScanTracingTestSuite,
                                tracer=TracingEnvironment.make_tracer(request.param))
        yield env
        # The corpus went into the shared `_default` collection, so it is removed by hand.
        self._purge_temp_docs(env, test_ids)
        teardown_environment(env, RangeScanTracingTestSuite)
