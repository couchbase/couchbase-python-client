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

import http.server
import json
import socket
import threading
import time
import uuid
from datetime import timedelta
from typing import Any

import requests

from couchbase.conversational_query import ConversationalModelCredential
from couchbase.options import ConversationalModelOptions
from tests.skips import (env_degraded,
                         skip_feature_unsupported,
                         skip_topology)

# A model provider the cluster can reach, for the tests that need Query to call one.


class GatedQuery:
    """A model endpoint and a gate on this machine, for testing that rows reach the caller as Query sends them.

    The model answers every prompt with a statement whose rows call CURL() on the gate.  Row 0 is answered at once
    and is large (256 KiB), so Query flushes it rather than holding it in its write buffer; rows 1 and 2 wait until
    the test opens the gate.  A client that buffered the whole response could not see row 0 before the gate opens.

    What it assumes of the environment, as FIT's fake model provider does:
    - The cluster has the conversationalQuery capability; checked before anything is written, else a skip.
    - The cluster can open connections to this machine at the address this machine uses to reach it.  Each Query
      node is asked to CURL the gate, with no SDK code involved; a cluster that cannot connect (in Docker on this
      host, behind NAT, remote) is a topology skip, and any other answer is an environment failure.
    - This machine can reach each Query node at the hostname and port the cluster advertises, as
      tests/search_custom_scripts.py also assumes.  Where only alternate addresses or mapped ports work, the probe
      fails as an environment failure, not a skip.
    - Query's CURL allow-list, which is cluster-wide, holds this endpoint's URL while the suite runs.  Only that URL
      is added and removed, but the read-modify-write can race another run doing the same, and a killed run
      leaves its URL behind.
    - Query flushes a 256 KiB row as soon as it is produced, and keeps ARRAY_RANGE's order.
    """

    HTTP_TIMEOUT_SECS = 5
    # How long every Query node gets to pick up the allow-list.
    PROPAGATION_TIMEOUT_SECS = 30

    def __init__(self, cb_env: Any) -> None:
        self._config = cb_env.config
        self._mgmt = 'http://{}:{}'.format(self._config.host, self._config.port)
        # The document the fixture inserts, so Query has one to infer from.  The key is this run's own: the suite's
        # collection is shared, and no other document may be overwritten or removed.
        self.doc_key = 'conversational-query-gated-stream-{}'.format(uuid.uuid4().hex)
        self.gate = threading.Event()
        self.probes = 0
        gated = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802  the model
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                statement = 'SELECT RAW CURL("{}gate?i=" || TOSTRING(x)) FROM ARRAY_RANGE(0, 3) AS x'.format(gated.base)
                content = '```sql\n' + statement + '\n```'
                self._reply({'model': 'fit_model', 'usage': {},
                             'choices': [{'message': {'role': 'assistant', 'content': content}}]})

            def do_GET(self) -> None:  # noqa: N802  the gate, and the reachability probe (i < 0)
                i = int(self.path.rsplit('=', 1)[1])
                if i < 0:
                    gated.probes += 1
                elif i > 0:
                    gated.gate.wait(60)
                self._reply({'i': i, 'pad': 'x' * (256 * 1024 if i == 0 else 0)})

            def _reply(self, body: dict[str, Any]) -> None:
                data = json.dumps(body).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args: Any) -> None:
                pass

        capabilities = self._rest('GET', '{}/pools/default/b/{}'.format(self._mgmt, self._config.bucket_name),
                                  stage='cq-capability').json().get('clusterCapabilities') or {}
        if 'conversationalQuery' not in capabilities.get('n1ql', []):
            skip_feature_unsupported(feature='ConversationalQuery', note='the cluster lacks conversationalQuery')
        # The address the cluster can reach this machine on, if it can reach it at all.
        with socket.create_connection((self._config.host, self._config.port), timeout=self.HTTP_TIMEOUT_SECS) as s:
            local = s.getsockname()[0]
        self._server = http.server.ThreadingHTTPServer(('0.0.0.0', 0), Handler)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        self.base = 'http://{}:{}/'.format(local, self._server.server_address[1])
        try:
            self._allow(True)
            self._await_reachable()
        except BaseException:
            self.close()
            raise

    def options(self) -> dict[str, Any]:
        return {'model': ConversationalModelOptions(provider='openai', name='fit_model',
                                                    endpoint=self.base + 'v1/chat/completions', moderation=False),
                'credential': ConversationalModelCredential.api_key('fit_key'),
                'timeout': timedelta(seconds=90)}

    def close(self) -> None:
        self.gate.set()
        try:
            self._allow(False)
        finally:
            self._server.shutdown()
            self._server.server_close()

    def _await_reachable(self) -> None:
        """Until every Query node has fetched the gate.  Only a failed connection is a skip."""
        nodes = self._rest('GET', self._mgmt + '/pools/default/nodeServices', stage='query-nodes').json()['nodesExt']
        pending = ['http://{}:{}/query/service'.format(node.get('hostname', self._config.host),
                                                       node['services']['n1ql'])
                   for node in nodes if 'n1ql' in node['services']]
        # Shorter than HTTP_TIMEOUT_SECS, so Query answers before this request gives up on it.
        statement = 'SELECT RAW CURL("{}gate?i=-1", {{"connect-timeout": 2}})'.format(self.base)
        deadline = time.monotonic() + self.PROPAGATION_TIMEOUT_SECS
        while True:
            for url in list(pending):
                body = self._rest('POST', url, stage='gate-probe', json={'statement': statement}).json()
                errors = json.dumps(body.get('errors'))
                # Query's CURL causes: a refused connection, and a dropped one.
                unreachable = 'Error during request' in errors or 'Timeout was reached' in errors
                if body.get('status') == 'success':
                    pending.remove(url)
                elif unreachable and self.probes == 0:
                    skip_topology(note='the cluster cannot connect to this machine', address=self.base,
                                  errors=errors[:300])
                elif 'not in the allowed list' not in errors:
                    env_degraded(stage='gate-probe', url=url, errors=errors[:300])
            if not pending:
                return
            if time.monotonic() > deadline:
                env_degraded(stage='gate-probe', note='the CURL allow-list did not reach every Query node',
                             pending=pending)
            time.sleep(0.5)

    def _allow(self, allowed: bool) -> None:
        # Only this endpoint's URL is added or removed: other runs may share the cluster.
        url = self._mgmt + '/settings/querySettings/curlWhitelist'
        settings = self._rest('GET', url, stage='read-curl-allow-list').json()
        urls = [u for u in settings.get('allowed_urls') or [] if u != self.base] + ([self.base] if allowed else [])
        self._rest('POST', url, stage='write-curl-allow-list', json={**settings, 'allowed_urls': urls})

    def _rest(self, method: str, url: str, *, stage: str, **kwargs: Any) -> requests.Response:
        # As tests/search_custom_scripts.py: a failure is the environment's, never a skip.
        try:
            resp = requests.request(method, url, auth=self._config.get_username_and_pw(),
                                    timeout=self.HTTP_TIMEOUT_SECS, **kwargs)
        except requests.RequestException as ex:
            env_degraded(stage=stage, url=url, error=type(ex).__name__, note=str(ex))
        if resp.status_code != 200:
            env_degraded(stage=stage, url=url, status=resp.status_code, body=resp.text[:200])
        return resp
