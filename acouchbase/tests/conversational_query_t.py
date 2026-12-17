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

# Hand-written and neither generated nor merged.  What a request sends and how it is routed and mapped is shared
# with the blocking impl and checked in couchbase/tests/conversational_query_t.py; this checks that the asyncio
# facade reaches it through the asyncio send, over the same stand-in for the binding's connection.
from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncGenerator
from contextlib import suppress
from typing import Any
from unittest.mock import Mock

import pytest
import pytest_asyncio

from acouchbase.cluster import AsyncCluster
from acouchbase.conversational_query import ConversationalKeyspace
from couchbase.auth import PasswordAuthenticator
from couchbase.exceptions import (CouchbaseException,
                                  FeatureUnavailableException,
                                  RequestCanceledException)
from couchbase.options import ClusterOptions
from tests.conversational_query.constants import HOTEL, HOTEL_KEYSPACE
from tests.conversational_query.fakes import (API_KEY,
                                              API_KEY_PARAMS,
                                              Connection,
                                              CoreError,
                                              RowStream,
                                              _ok)
from tests.conversational_query.fakes import async_cq as cq
from tests.conversational_query.model_provider import GatedQuery
from tests.environments.async_environment import (AsyncTestEnvironment,
                                                  SuiteRequirements,
                                                  build_async_environment,
                                                  teardown_async_environment)
from tests.manifest import validate_test_manifest
from tests.test_features import ServerFeatures, TestProtocol

# What is checked here is classic's Conversational Query impl, with the connection faked.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


class ConversationalQueryUnitTests:

    @pytest.mark.asyncio
    async def test_query_hands_the_core_its_request_and_returns_its_result(self) -> None:
        connection = Connection(_ok(({'count': 140},), generated_statement='SELECT 1',
                                    generated_statement_executed=True))
        result = await cq(connection).query('Find hotels in Paris', [HOTEL], credential=API_KEY)
        call, = connection.calls
        assert connection.called == ['conversational_query']
        assert (call['prompt'], call['keyspaces']) == ('Find hotels in Paris', [HOTEL_KEYSPACE])
        assert call['model'] == API_KEY_PARAMS['model']
        assert (result.generated_statement(), result.metadata()) == ('SELECT 1', None)
        assert [row async for row in result.rows()] == [{'count': 140}]
        metadata = result.metadata()
        assert metadata is not None and metadata.generated_statement_executed() is True

    @pytest.mark.asyncio
    async def test_a_statement_without_rows_is_there_and_its_metadata_once_the_rows_are_read(self) -> None:
        connection = Connection(_ok(generated_statement='SELECT 1', generated_statement_executed=False))
        result = await asyncio.wait_for(cq(connection).query('q', [HOTEL], execute=False), 5)
        assert (result.generated_statement(), result.metadata()) == ('SELECT 1', None)
        rows = result.rows()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(rows.__anext__(), 5)
        metadata = result.metadata()
        assert metadata is not None and metadata.generated_statement_executed() is False

    @pytest.mark.asyncio
    async def test_a_binding_cancellation_before_the_first_row_is_raised_by_query(self) -> None:
        stream = RowStream([CoreError(2, 'request_canceled')])
        with pytest.raises(RequestCanceledException):
            await cq(Connection(stream)).query('q', [HOTEL])

    @pytest.mark.asyncio
    @pytest.mark.parametrize('give_up', ['timeout', 'cancel'])
    async def test_giving_up_before_the_first_row_ends_the_request_and_a_late_answer_is_harmless(
            self, give_up: str, monkeypatch: pytest.MonkeyPatch) -> None:
        class Unanswered(RowStream):
            # Holds the request for its first item, as the core does until Query answers.
            def take_rows(self, timeout: float) -> None:
                return None

            def request_row(self, callback: Any) -> None:
                self.pending = callback
                requested.set()

        requested = asyncio.Event()
        stream = Unanswered([])
        cancel = Mock(wraps=stream.cancel)
        monkeypatch.setattr(stream, 'cancel', cancel)
        task = asyncio.ensure_future(cq(Connection(stream)).query('q', [HOTEL]))
        await asyncio.wait_for(requested.wait(), 5)
        if give_up == 'timeout':
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(task, 0.05)
        else:
            task.cancel('caller deadline')
            with pytest.raises(asyncio.CancelledError) as raised:
                await task
            assert raised.value.args == ('caller deadline',)
        # Ended when the caller gave up, not when the core next answers.
        assert stream.cancelled
        # The core's answer arriving afterwards finds nothing waiting, and is dropped.
        stream.pending(b'1')
        await asyncio.sleep(0)
        cancel.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_couchbase2_does_not_offer_it(self) -> None:
        cluster = AsyncCluster('couchbase2://localhost', ClusterOptions(PasswordAuthenticator('u', 'p')))
        try:
            with pytest.raises(FeatureUnavailableException, match='Conversational Query'):
                cluster.conversational_query()
        finally:
            await cluster.close()


@pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)
class ConversationalQueryStreamTestSuite(SuiteRequirements):
    NUM_DOCS = 0
    REQUIRED_FEATURES = [ServerFeatures.Query]

    TEST_MANIFEST = [
        'test_rows_reach_the_caller_before_the_response_completes',
    ]

    @pytest_asyncio.fixture(scope='class')
    async def gated(self, cb_env: AsyncTestEnvironment) -> AsyncGenerator[GatedQuery, None]:
        # The setup and teardown block on REST calls and waits, so they run off the loop.
        gated = await asyncio.to_thread(GatedQuery, cb_env)
        inserted = False
        try:
            # Query refuses a keyspace with no documents (7014).
            await cb_env.collection.insert(gated.doc_key, {'name': 'gated'})
            inserted = True
            yield gated
        finally:
            try:
                await asyncio.to_thread(gated.close)
            finally:
                # Only the document this fixture inserted.
                if inserted:
                    with suppress(CouchbaseException):
                        await cb_env.collection.remove(gated.doc_key)

    @pytest.mark.asyncio
    async def test_rows_reach_the_caller_before_the_response_completes(self,
                                                                       cb_env: AsyncTestEnvironment,
                                                                       gated: GatedQuery) -> None:
        gated.gate.clear()
        # Opens the gate if the first row never comes, so a buffering client fails the assertion below rather
        # than hanging the run.
        watchdog = threading.Timer(30, gated.gate.set)
        watchdog.start()
        rows = None
        try:
            keyspace = ConversationalKeyspace.from_collection(cb_env.collection)
            result = await cb_env.cluster.conversational_query().query('rows before the end', [keyspace],
                                                                       **gated.options())
            assert 'CURL' in (result.generated_statement() or '')
            rows = result.rows()
            first = await rows.__anext__()
            assert not gated.gate.is_set(), \
                'the first row reached the caller only after the gate opened (buffered, or slower than 30 s)'
            assert first['i'] == 0 and result.metadata() is None
            gated.gate.set()
            assert [row['i'] async for row in rows] == [1, 2]
            assert result.metadata() is not None
        finally:
            watchdog.cancel()
            gated.gate.set()
            if rows is not None:
                await rows.aclose()


class ConversationalQueryStreamTests(ConversationalQueryStreamTestSuite):

    @pytest.fixture(scope='class', autouse=True)
    def manifest_validated(self) -> None:
        validate_test_manifest(ConversationalQueryStreamTestSuite, self.__class__)

    @pytest_asyncio.fixture(scope='class', name='cb_env')
    async def couchbase_test_environment(self,
                                         acb_base_env: AsyncTestEnvironment
                                         ) -> AsyncGenerator[AsyncTestEnvironment, None]:
        env = await build_async_environment(acb_base_env, ConversationalQueryStreamTestSuite)
        yield env
        await teardown_async_environment(env, ConversationalQueryStreamTestSuite)
