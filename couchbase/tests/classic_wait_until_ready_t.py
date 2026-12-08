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

# Classic's wait_until_ready loop, on the blocking and acouchbase impls, over a stubbed
# diagnostics report.
from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest

from acouchbase.protocol.classic._cluster_impl import AsyncClusterImpl
from couchbase.diagnostics import ClusterState, ServiceType
from couchbase.exceptions import InvalidArgumentException, UnAmbiguousTimeoutException
from couchbase.options import WaitUntilReadyOptions
from couchbase.protocol.classic._cluster_impl import ClusterImpl
from couchbase.protocol.classic._cluster_req_builder import ClusterRequestBuilder
from couchbase.protocol.classic._cluster_types import DiagnosticsRequest, PingRequest
from couchbase.result import DiagnosticsResult, PingResult
from tests.event_loop import run_on_own_loop
from tests.test_features import TestProtocol

pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)

TIMEOUT = timedelta(milliseconds=300)


def _report(state: ClusterState) -> DiagnosticsResult:
    # Every endpoint the request awaits is present, so the loop never pings.
    return cast(DiagnosticsResult, SimpleNamespace(state=state, endpoints={ServiceType.KeyValue: []}))


class _StubClusterImpl(ClusterImpl):
    # Skips connecting: the loop reads only the request builder, diagnostics and ping.

    def __init__(self, state: ClusterState) -> None:
        self._request_builder = ClusterRequestBuilder()
        self._state = state

    def _diagnostics(self, req: DiagnosticsRequest) -> DiagnosticsResult:
        return _report(self._state)

    def _ping(self, req: PingRequest) -> PingResult:
        raise AssertionError('every awaited service is in the report, so there is nothing to ping')


class _StubAsyncClusterImpl(AsyncClusterImpl):

    def __init__(self, state: ClusterState) -> None:
        self._request_builder = ClusterRequestBuilder()
        self._state = state

    async def _diagnostics(self, req: DiagnosticsRequest) -> DiagnosticsResult:
        return _report(self._state)

    async def _ping(self, req: PingRequest) -> PingResult:
        raise AssertionError('every awaited service is in the report, so there is nothing to ping')


def _wait_sync(state: ClusterState, desired: ClusterState) -> None:
    opts = WaitUntilReadyOptions(desired_state=desired, service_types=[ServiceType.KeyValue])
    _StubClusterImpl(state).wait_until_ready(TIMEOUT, opts)


def _wait_async(state: ClusterState, desired: ClusterState) -> None:
    opts = WaitUntilReadyOptions(desired_state=desired, service_types=[ServiceType.KeyValue])
    run_on_own_loop(_StubAsyncClusterImpl(state).wait_until_ready(TIMEOUT, opts))


@pytest.mark.parametrize('wait', [_wait_sync, _wait_async], ids=['couchbase', 'acouchbase'])
class ClassicWaitUntilReadyUnitTests:

    @pytest.mark.parametrize('state, desired', [
        (ClusterState.Online, ClusterState.Online),
        (ClusterState.Degraded, ClusterState.Degraded),
        (ClusterState.Online, ClusterState.Degraded),
    ])
    def test_it_returns_when_the_state_satisfies_the_request(self, wait: Any, state: ClusterState,
                                                             desired: ClusterState) -> None:
        wait(state, desired)

    @pytest.mark.parametrize('state, desired', [
        (ClusterState.Degraded, ClusterState.Online),
        (ClusterState.Offline, ClusterState.Degraded),
    ])
    def test_it_times_out_when_the_state_falls_short(self, wait: Any, state: ClusterState,
                                                     desired: ClusterState) -> None:
        with pytest.raises(UnAmbiguousTimeoutException):
            wait(state, desired)

    def test_offline_is_refused_before_any_diagnostics(self, wait: Any) -> None:
        # The state passed would satisfy Offline, so only the refusal can make this raise.
        with pytest.raises(InvalidArgumentException):
            wait(ClusterState.Offline, ClusterState.Offline)
