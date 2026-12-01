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
from couchbase.exceptions import CollectionNotFoundException, DocumentNotFoundException
from couchbase.kv_range_scan import (PrefixScan,
                                     RangeScan,
                                     SamplingScan,
                                     ScanTerm)
from couchbase.mutation_state import MutationState
from couchbase.options import ScanOptions
from couchbase.result import ScanResult
from tests.environments.metrics_environment import MeterType, MetricsEnvironment
from tests.environments.test_environment import (ConnectionStrategy,
                                                 SuiteRequirements,
                                                 SyncTestEnvironment,
                                                 TestProtocol,
                                                 build_environment,
                                                 teardown_environment)
from tests.manifest import validate_test_manifest
from tests.metrics_validators import KeyValueMeterValidator
from tests.test_features import EnvironmentFeatures, ServerFeatures

SCAN_TIMEOUT = timedelta(seconds=10)
# Bounds the wait in case the core retries the unknown collection instead of failing it.
MISSING_COLLECTION_TIMEOUT = timedelta(seconds=2)
MISSING_COLLECTION = 'not-a-collection'
SAMPLING_LIMIT = 3


class RangeScanMetricsTestSuite(SuiteRequirements):
    # A scan records one operation-duration value, when iteration stops.  The CREATE, CONTINUE
    # and CANCEL requests it makes underneath are not metered, by the SDK or the core.

    # A meter is a cluster option, so the suite needs a cluster of its own.
    CONNECTION_STRATEGY = ConnectionStrategy.NEW_CONNECTION
    # The scan corpus is written by the scan_state fixture.
    NUM_DOCS = 0
    NUM_SCAN_DOCS = 10
    # The gateway has no range scan.
    UNSUPPORTED_PROTOCOLS = [TestProtocol.COUCHBASE2]

    TEST_MANIFEST = [
        'test_prefix_scan',
        'test_range_scan',
        'test_range_scan_cancel',
        'test_range_scan_early_break',
        'test_range_scan_missing_collection',
        'test_sampling_scan',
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
    def kv_validator_fixture(self, cb_env: SyncTestEnvironment, scan_state: MutationState) -> KeyValueMeterValidator:
        # Depends on scan_state so the upserts' values are cleared before the scan.
        validator = MetricsEnvironment.kv_meter_validator(cb_env)
        validator.reset()
        return validator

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
                         kv_validator: KeyValueMeterValidator,
                         test_id: str,
                         scan_state: MutationState) -> None:
        res = cb_env.collection.scan(PrefixScan(test_id), self._scan_options(scan_state, ids_only=True))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert len(rows) == self.NUM_SCAN_DOCS
        kv_validator.validate_kv_op(Op.RangeScan)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan(self,
                        cb_env: SyncTestEnvironment,
                        kv_validator: KeyValueMeterValidator,
                        test_id: str,
                        scan_state: MutationState) -> None:
        res = cb_env.collection.scan(RangeScan(ScanTerm(f'{test_id}-1'), ScanTerm(f'{test_id}-2')),
                                     self._scan_options(scan_state))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert len(rows) == 2
        kv_validator.validate_kv_op(Op.RangeScan)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan_cancel(self,
                               cb_env: SyncTestEnvironment,
                               kv_validator: KeyValueMeterValidator,
                               test_id: str,
                               scan_state: MutationState) -> None:
        # A scan the caller cancels is measured as a success.
        res = cb_env.collection.scan(PrefixScan(test_id), self._scan_options(scan_state, ids_only=True))
        rows: list[ScanResult] = []
        for r in res.rows():
            if len(rows) == 0:
                res.cancel_scan()
            rows.append(r)
        assert 0 < len(rows) < self.NUM_SCAN_DOCS
        kv_validator.validate_kv_op(Op.RangeScan)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan_early_break(self,
                                    cb_env: SyncTestEnvironment,
                                    kv_validator: KeyValueMeterValidator,
                                    test_id: str,
                                    scan_state: MutationState) -> None:
        # A scan abandoned by a break, never closed, is measured as a success once it is collected.
        res = cb_env.collection.scan(PrefixScan(test_id), self._scan_options(scan_state, ids_only=True))
        for _ in res.rows():
            break
        del res
        gc.collect()
        kv_validator.validate_kv_op(Op.RangeScan)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_range_scan_missing_collection(self, cb_env: SyncTestEnvironment, test_id: str) -> None:
        validator = MetricsEnvironment.kv_meter_validator(cb_env, collection_name=MISSING_COLLECTION)
        validator.reset()
        collection = cb_env.scope.collection(MISSING_COLLECTION)
        with pytest.raises(CollectionNotFoundException):
            res = collection.scan(PrefixScan(test_id), ScanOptions(timeout=MISSING_COLLECTION_TIMEOUT))
            for _ in res.rows():
                pass
        validator.validate_kv_op(Op.RangeScan, validate_error=True)

    @pytest.mark.usefixtures('check_range_scan_supported')
    def test_sampling_scan(self,
                           cb_env: SyncTestEnvironment,
                           kv_validator: KeyValueMeterValidator,
                           scan_state: MutationState) -> None:
        res = cb_env.collection.scan(SamplingScan(SAMPLING_LIMIT), self._scan_options(scan_state, ids_only=True))
        rows = []
        for r in res.rows():
            rows.append(r)
        assert 0 < len(rows) <= SAMPLING_LIMIT
        kv_validator.validate_kv_op(Op.RangeScan)


class RangeScanMetricsTests(RangeScanMetricsTestSuite):

    @pytest.fixture(scope='class', autouse=True)
    def manifest_validated(self) -> None:
        validate_test_manifest(RangeScanMetricsTestSuite, self.__class__)

    @pytest.fixture(scope='class', name='cb_env', params=[MeterType.Basic, MeterType.NoOp])
    def couchbase_test_environment(self,
                                   cb_base_env: SyncTestEnvironment,
                                   request: pytest.FixtureRequest,
                                   test_ids: list[str]) -> Generator[SyncTestEnvironment, None, None]:
        env = build_environment(cb_base_env,
                                RangeScanMetricsTestSuite,
                                meter=MetricsEnvironment.make_meter(request.param))
        yield env
        # The corpus went into the shared `_default` collection, so it is removed by hand.
        self._purge_temp_docs(env, test_ids)
        teardown_environment(env, RangeScanMetricsTestSuite)
