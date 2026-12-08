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

"""What a protocol's Conversational Query impls must provide to the `ConversationalQuery` and `ConversationalQueryChat`
facades, blocking and asyncio.

The impl is built by its cluster impl.  The SDK imports this module only under `TYPE_CHECKING`.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import (TYPE_CHECKING,
                    Any,
                    Protocol)

if TYPE_CHECKING:
    from couchbase.common.conversational_query import (AsyncConversationalResult,
                                                       ConversationalKeyspace,
                                                       ConversationalMetaData,
                                                       ConversationalQueryChatHandle)
    from couchbase.common.options import (ConversationalAskOptions,
                                          ConversationalAttachChatOptions,
                                          ConversationalBeginChatOptions,
                                          ConversationalEndOptions,
                                          ConversationalPauseOptions,
                                          ConversationalQueryOptions,
                                          ConversationalResumeOptions)
    from couchbase.conversational_query import ConversationalResult


class ChatInterface(Protocol):
    def ask(self, prompt: str, options: ConversationalAskOptions | None = None,
            **kwargs: Any) -> ConversationalResult: ...

    def pause(self, options: ConversationalPauseOptions | None = None, **kwargs: Any) -> ConversationalMetaData: ...

    def resume(self, options: ConversationalResumeOptions | None = None, **kwargs: Any) -> ConversationalMetaData: ...

    def end(self, options: ConversationalEndOptions | None = None, **kwargs: Any) -> ConversationalMetaData: ...

    def handle(self) -> ConversationalQueryChatHandle: ...


class ConversationalQueryInterface(Protocol):
    def query(self,
              prompt: str,
              keyspaces: Iterable[ConversationalKeyspace],
              options: ConversationalQueryOptions | None = None,
              **kwargs: Any) -> ConversationalResult: ...

    def begin_chat(self,
                   keyspaces: Iterable[ConversationalKeyspace],
                   options: ConversationalBeginChatOptions | None = None,
                   **kwargs: Any) -> ChatInterface: ...

    def attach_chat(self,
                    handle: ConversationalQueryChatHandle,
                    options: ConversationalAttachChatOptions | None = None,
                    **kwargs: Any) -> ChatInterface: ...


class AsyncChatInterface(Protocol):
    async def ask(self,
                  prompt: str,
                  options: ConversationalAskOptions | None = None,
                  **kwargs: Any) -> AsyncConversationalResult: ...

    async def pause(self, options: ConversationalPauseOptions | None = None,
                    **kwargs: Any) -> ConversationalMetaData: ...

    async def resume(self, options: ConversationalResumeOptions | None = None,
                     **kwargs: Any) -> ConversationalMetaData: ...

    async def end(self, options: ConversationalEndOptions | None = None, **kwargs: Any) -> ConversationalMetaData: ...

    def handle(self) -> ConversationalQueryChatHandle: ...


class AsyncConversationalQueryInterface(Protocol):
    async def query(self,
                    prompt: str,
                    keyspaces: Iterable[ConversationalKeyspace],
                    options: ConversationalQueryOptions | None = None,
                    **kwargs: Any) -> AsyncConversationalResult: ...

    async def begin_chat(self,
                         keyspaces: Iterable[ConversationalKeyspace],
                         options: ConversationalBeginChatOptions | None = None,
                         **kwargs: Any) -> AsyncChatInterface: ...

    def attach_chat(self,
                    handle: ConversationalQueryChatHandle,
                    options: ConversationalAttachChatOptions | None = None,
                    **kwargs: Any) -> AsyncChatInterface: ...
