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
from types import SimpleNamespace
from typing import Any, cast

import pytest

from acouchbase.conversational_query import ConversationalQueryChat as AsyncChat
from couchbase.conversational_query import ConversationalQueryChat
from tests.conversational_query import fakes
from tests.conversational_query.fakes import CoreError, RowStream
from tests.test_features import TestProtocol

# Stand-ins the Conversational Query chat unit tests share.
# Only the classic-only tests use these, so they reach into classic as those tests do.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)


# The binding's calls a chat adds; an ask streams its rows, as a query does.
ROW_CALLS = ('conversational_query', 'conversational_query_ask')


class Connection(fakes.Connection):
    # Each response is the stream's items and the next handle the core hands a lifecycle operation, if any, or a row
    # stream.  `called` holds the name of each call made, and `calls` its arguments.
    CALLS = (*ROW_CALLS, 'conversational_query_begin_chat', 'conversational_query_pause',
             'conversational_query_resume', 'conversational_query_end')

    def __init__(self, *responses: tuple[list[Any], dict[str, Any] | None] | RowStream | CoreError) -> None:
        super().__init__()
        self._responses = list(responses)

    def _call(self, call: str, **kwargs: Any) -> Any:
        self.called.append(call)
        self.calls.append(kwargs)
        response = self._responses.pop(0)
        # A row stream, or the exception the binding returns, or passes to the callback, when it cannot build a
        # result.
        if isinstance(response, CoreError) and 'callback' in kwargs:
            kwargs['callback'](response)
            return None
        if isinstance(response, (RowStream, CoreError)):
            return response
        items, handle = response
        if call in ROW_CALLS:
            return RowStream(items)
        # As the binding does: one result, errors included, with the next handle. Absent one, the core hands back
        # the handle the request was sent with.
        next_handle = handle or kwargs.get('handle') or {'chat_id': 'chat-1', 'owner': None}
        error = next((item for item in items if isinstance(item, CoreError)), None)
        final = items[-1] if error is None and items else None
        raw: dict[str, Any] = {'next_handle': next_handle,
                               'meta': final.raw_result['metadata'] if final is not None else None,
                               'fields': final.raw_result['response_fields'] if final is not None else {}}
        if error is not None:
            raw['error'] = error
        result = SimpleNamespace(raw_result=raw, core_span={})
        if 'callback' in kwargs:
            kwargs['callback'](result)
            return None
        return result


def _handle(owner: str | None = 'n1', chat_id: str = 'chat-1') -> dict[str, Any]:
    return {'chat_id': chat_id, 'owner': owner}


def _ok(rows: tuple[Any, ...] = (), handle: dict[str, Any] | None = None,
        **fields: Any) -> tuple[list[Any], dict[str, Any] | None]:
    return fakes._ok(rows, **fields), handle


def _error(err: int = 5, handle: dict[str, Any] | None = None,
           **context: Any) -> tuple[list[Any], dict[str, Any] | None]:
    return fakes._error(err, **context), handle


def _owner(chat: ConversationalQueryChat | AsyncChat) -> str | None:
    return cast(str | None, json.loads(chat.handle().to_json())['owner'])
