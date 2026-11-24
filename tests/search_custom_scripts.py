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

"""The Search service setting custom script queries need, turned on for a suite and back off after.

Api-independent and synchronous: the setting is read and written over the Search service's own
REST API with `requests`, so all three generated suite trees call the same functions.

The Search service refuses custom score and custom filter queries with a 400 until
`customScriptQueriesEnabled` is true (RFC-52 rev 15).  It is off by default and stored cluster-wide,
so a suite that turns it on turns it off again, and leaves it alone if it was already on.
"""

from __future__ import annotations

import time
from typing import Any

import requests

from tests.couchbase_config import CouchbaseConfig
from tests.skips import CouchbaseTestEnvironmentException, env_reason

SETTING = 'customScriptQueriesEnabled'

# `requests` has no default timeout; matches ConsistencyChecker.HTTP_TIMEOUT_SECS.
HTTP_TIMEOUT_SECS = 5

# How long every search node gets to report a changed setting.
PROPAGATION_TIMEOUT_SECS = 30
PROPAGATION_DELAY_SECS = 0.5


def _search_urls(config: CouchbaseConfig) -> list[str]:
    """The base URL of each node running the Search service, from the cluster's node services."""
    url = f'http://{config.host}:{config.port}/pools/default/nodeServices'
    nodes = _request(config, 'GET', url, stage='search-nodes').json()['nodesExt']
    return [f'http://{node.get("hostname", config.host)}:{node["services"]["fts"]}'
            for node in nodes if 'fts' in node['services']]


def _request(config: CouchbaseConfig, method: str, url: str, *, stage: str, **kwargs: Any) -> requests.Response:
    try:
        resp = requests.request(method, url, auth=config.get_username_and_pw(), timeout=HTTP_TIMEOUT_SECS, **kwargs)
    except requests.RequestException as ex:
        raise CouchbaseTestEnvironmentException(
            env_reason(stage=stage, url=url, error=type(ex).__name__, note=f'search endpoint unreachable: {ex}'))
    if resp.status_code != 200:
        raise CouchbaseTestEnvironmentException(
            env_reason(stage=stage, url=url, status=resp.status_code, body=resp.text[:200],
                       note='search endpoint did not accept the request'))
    return resp


def _read(config: CouchbaseConfig, base_url: str) -> bool:
    # GET /api/managerOptions is not allowed; the options are read back through /api/manager.
    options = _request(config, 'GET', f'{base_url}/api/manager', stage='read-search-options').json()
    return str(options['mgr']['options'].get(SETTING, 'false')).lower() == 'true'


def _write(config: CouchbaseConfig, enabled: bool) -> None:
    urls = _search_urls(config)
    if not urls:
        raise CouchbaseTestEnvironmentException(env_reason(stage='write-search-options', note='no search node'))
    _request(config, 'PUT', f'{urls[0]}/api/managerOptions', stage='write-search-options',
             json={SETTING: 'true' if enabled else 'false'})
    deadline = time.monotonic() + PROPAGATION_TIMEOUT_SECS
    while not all(_read(config, url) == enabled for url in urls):
        if time.monotonic() > deadline:
            raise CouchbaseTestEnvironmentException(
                env_reason(stage='write-search-options', note=f'{SETTING}={enabled} did not reach every search node'))
        time.sleep(PROPAGATION_DELAY_SECS)


def enable_custom_script_queries(config: CouchbaseConfig) -> bool:
    """Turn custom script queries on, returning whether this call changed the setting."""
    urls = _search_urls(config)
    if urls and all(_read(config, url) for url in urls):
        return False
    _write(config, True)
    return True


def disable_custom_script_queries(config: CouchbaseConfig) -> None:
    """Turn custom script queries off."""
    _write(config, False)
