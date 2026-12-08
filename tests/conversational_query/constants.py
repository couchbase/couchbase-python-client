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

from types import SimpleNamespace
from typing import cast

from couchbase.collection import Collection
from couchbase.conversational_query import ConversationalKeyspace

# Values the Conversational Query tests share.


SECRET = 's3cr3t'
HOTEL = ConversationalKeyspace('travel-sample', 'inventory', 'hotel')
# A Collection as from_collection reads one.
HOTEL_COLLECTION = cast(Collection, SimpleNamespace(_impl=SimpleNamespace(bucket_name='travel-sample',
                                                                          scope_name='inventory'),
                                                    name='hotel'))
HOTEL_KEYSPACE = {'bucket': 'travel-sample', 'scope': 'inventory', 'collection': 'hotel'}
