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

from typing import Any, cast

import pytest

from couchbase.conversational_query import ConversationalKeyspace, ConversationalModelCredential
from couchbase.exceptions import InvalidArgumentException
from tests.conversational_query.constants import (HOTEL,
                                                  HOTEL_COLLECTION,
                                                  HOTEL_KEYSPACE,
                                                  SECRET)


class ConversationalQueryTypesUnitTests:
    # The keyspace and the credential are checked when they are built, before any request uses them.

    def test_a_keyspace_is_made_from_names_or_from_a_collection(self) -> None:
        assert ConversationalKeyspace.from_collection(HOTEL_COLLECTION) == HOTEL
        assert (HOTEL.bucket_name, HOTEL.scope_name, HOTEL.collection_name) == tuple(HOTEL_KEYSPACE.values())

    @pytest.mark.parametrize('names', [('', 's', 'c'), ('b', '', 'c'), ('b', 's', ''), (cast(Any, None), 's', 'c'),
                                       ('b', cast(Any, 1), 'c')])
    def test_a_keyspace_needs_three_non_empty_string_names(self, names: tuple[str, str, str]) -> None:
        with pytest.raises(InvalidArgumentException):
            ConversationalKeyspace(*names)

    def test_a_keyspace_is_not_made_from_something_that_is_not_a_collection(self) -> None:
        with pytest.raises(InvalidArgumentException):
            ConversationalKeyspace.from_collection(cast(Any, 'travel-sample'))

    @pytest.mark.parametrize('kind, fields', [
        ('apikey', {'key': SECRET}), ('api_key', {'api_key': SECRET}), ('api_key', {}),
        ('api_key', {'key': SECRET, 'org': 'o'}), ('capella', {'email': 'a', 'password': SECRET}),
        (None, {'key': SECRET}), ('api_key', {'key': ''}),
    ])
    def test_a_credential_the_factories_cannot_build_is_refused(self, kind: Any, fields: dict[str, Any]) -> None:
        with pytest.raises(InvalidArgumentException) as excinfo:
            ConversationalModelCredential(kind, **fields)
        assert SECRET not in str(excinfo.value)
