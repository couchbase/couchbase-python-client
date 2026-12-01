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

import pytest

pytest.importorskip('opentelemetry.sdk')

from opentelemetry.sdk.trace import ReadableSpan, TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter  # noqa: E402

from couchbase.observability.otel_tracing import get_otel_tracer  # noqa: E402

# A random sampling-scan seed is a uint64, so about half of them do not fit an int64.
LARGE_SEED = 2**64 - 1


def _end_one_span(set_attrs: str) -> ReadableSpan:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    span = get_otel_tracer(provider).request_span('range_scan')
    if set_attrs == 'set_attribute':
        span.set_attribute('seed', LARGE_SEED)
        span.set_attribute('limit', 10)
        span.set_attribute('without_content', True)
    elif set_attrs == 'set_attributes':
        span.set_attributes({'seed': LARGE_SEED, 'limit': 10, 'without_content': True})
    else:
        span.add_event('scan', {'seed': LARGE_SEED, 'limit': 10, 'without_content': True})
    span.end(None)
    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    return finished[0]


class OtelTracerUnitTests:
    # No cb_env and no TEST_MANIFEST: the OTel adapter is called directly against an in-memory exporter.

    @pytest.mark.parametrize('set_attrs', ['set_attribute', 'set_attributes'])
    def test_uint64_attribute_fits_int64(self, set_attrs: str) -> None:
        span = _end_one_span(set_attrs)
        assert span.attributes is not None
        # Same bits as signed, as a Java long would carry it.
        assert span.attributes['seed'] == -1
        assert span.attributes['limit'] == 10
        assert span.attributes['without_content'] is True

    def test_uint64_event_attribute_fits_int64(self) -> None:
        span = _end_one_span('add_event')
        assert len(span.events) == 1
        attrs = span.events[0].attributes
        assert attrs is not None
        assert attrs['seed'] == -1
        assert attrs['limit'] == 10
        assert attrs['without_content'] is True
