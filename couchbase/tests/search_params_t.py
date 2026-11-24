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
import re
import warnings
from collections.abc import Callable
from datetime import timedelta
from typing import (Any,
                    Literal,
                    get_args,
                    get_origin,
                    get_type_hints)

import pytest

import couchbase.common.search as common_search
import couchbase.common.search_queries as common_queries
import couchbase.search as search
from couchbase.exceptions import (FeatureUnavailableException,
                                  InvalidArgumentException,
                                  NoChildrenException)
from couchbase.mutation_state import MutationState
from couchbase.options import SearchOptions, VectorSearchOptions
from couchbase.protocol.classic._search import SearchQueryBuilder
from couchbase.protocol.couchbase2 import _search as couchbase2_search
from couchbase.result import MutationToken
from couchbase.search import (HighlightStyle,
                              MatchOperator,
                              SearchRequest)
from couchbase.search_scoring import (ReciprocalRankFusion,
                                      RelativeScoreFusion,
                                      ScoringNone,
                                      SearchScoring)
from couchbase.serializer import DefaultJsonSerializer
from couchbase.vector_search import (VectorQuery,
                                     VectorQueryCombination,
                                     VectorSearch)
from tests.test_features import TestProtocol

# Each request here is built by classic's request builder.
pytestmark = pytest.mark.unsupported_protocol(TestProtocol.COUCHBASE2)

# A label rather than a claim about a cluster: nothing here connects.
INDEX_NAME = 'test-search-index'


def _encode(builder: SearchQueryBuilder) -> dict[str, Any]:
    # `as_encodable()` serializes the query, the facets and the sort specs to JSON text, so
    # comparing the raw result would depend on key order and float formatting.  `facets` is
    # a dict of name to JSON string and `sort_specs` a list of them, so neither is the
    # single string `json.loads` accepts and neither parses the way `query` does.
    encoded = dict(builder.as_encodable())
    encoded['query'] = json.loads(encoded['query'])
    if 'facets' in encoded:
        encoded['facets'] = {name: json.loads(facet) for name, facet in encoded['facets'].items()}
    if 'sort_specs' in encoded:
        encoded['sort_specs'] = [json.loads(spec) for spec in encoded['sort_specs']]
    if 'vector_search' in encoded:
        encoded['vector_search'] = json.loads(encoded['vector_search'])
    return encoded


def _encoded(query: search.SearchQuery,
             options: SearchOptions | None = None) -> dict[str, Any]:
    if options is None:
        builder = SearchQueryBuilder.create_search_query_object(INDEX_NAME, query)
    else:
        builder = SearchQueryBuilder.create_search_query_object(INDEX_NAME, query, options)
    return _encode(builder)


def _params(query: search.SearchQuery,
            options: SearchOptions) -> SearchQueryBuilder:
    return SearchQueryBuilder.create_search_query_object(INDEX_NAME, query, options)


def _expected_request(query_body: Any, **overrides: Any) -> dict[str, Any]:
    # `metrics` is in the base because create_search_query_object writes it unconditionally,
    # defaulting to True.  Query and analytics both default the same field the other way.
    return {'query': query_body, 'index_name': INDEX_NAME, 'metrics': True, **overrides}


def _expected_params(**overrides: Any) -> dict[str, Any]:
    # Deliberately not the shape of _expected_request(): `params` is the options half only.
    # It never carries `index_name` or `query`, and never `facets` or `sort` either, which
    # is the easy mistake, since both are set through SearchOptions like everything else.
    return {'metrics': True, **overrides}


def _rejects(build: Callable[..., Any], *args: Any, **kwargs: Any) -> None:
    # Called through a `Callable[..., Any]` so the argument types are erased at the call
    # site.  These tests have to pass values the annotations forbid, and the alternative is
    # fourteen arg-type suppressions no fix would ever retire.  Written without the literal
    # suppression syntax: tools/audit_type_ignores.py matches raw file text, so quoting the
    # syntax in prose registers as an unaccountable suppression and fails the hook.
    with pytest.raises(InvalidArgumentException):
        build(*args, **kwargs)


def _assert_query_repr(query: search.SearchQuery, encoded: dict[str, Any]) -> None:
    # Reads the body back off the encoded request on purpose: that holds `__repr__` to the
    # encoding rather than to a hand-copied literal.
    assert str(query) == f'{type(query).__name__}(query={encoded["query"]})'


class SearchParamsUnitTests:
    # No cb_env and no TEST_MANIFEST: nothing here connects, and the manifest is a parity
    # contract between api trees.  Not generated either, since `couchbase.search` is the
    # only module defining these types and the async trees re-export the same objects.

    def test_boolean_query(self) -> None:
        prefix_q = search.PrefixQuery('someterm', boost=2)
        bool_q = search.BooleanQuery(must=prefix_q, must_not=prefix_q, should=prefix_q)
        encoded = _encoded(bool_q)

        exp = {'prefix': 'someterm', 'boost': 2.0}
        assert encoded['query']['must'] == {'conjuncts': [exp]}
        assert encoded['query']['must_not'] == {'disjuncts': [exp], 'min': 1}
        assert encoded['query']['should'] == {'disjuncts': [exp], 'min': 1}
        _assert_query_repr(bool_q, encoded)

        # Multiple criteria in a single clause stay in the order they were given.
        bool_q = search.BooleanQuery(must=[search.PrefixQuery('someterm', boost=2),
                                           search.PrefixQuery('otherterm')])
        encoded = _encoded(bool_q)
        assert encoded['query']['must'] == {'conjuncts': [{'prefix': 'someterm', 'boost': 2.0},
                                                          {'prefix': 'otherterm'}]}
        _assert_query_repr(bool_q, encoded)

    def test_booleanfield_query(self) -> None:
        expected = _expected_request({'bool': True})

        q = search.BooleanFieldQuery(True)
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.BooleanFieldQuery(bool=True)
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_conjunction_query(self) -> None:
        # A conjunction with no children cannot encode, and says so at encode time rather than
        # at construction: the children can still be added after the object exists.
        with pytest.raises(NoChildrenException):
            _encoded(search.ConjunctionQuery())

        conjuncts = {'conjuncts': [{'prefix': 'somePrefix'}, {'term': 'sand'}]}

        q = search.ConjunctionQuery(search.PrefixQuery('somePrefix'), search.TermQuery('sand'))
        encoded = _encoded(q)
        assert encoded['query'] == conjuncts
        _assert_query_repr(q, encoded)

        q = search.ConjunctionQuery([search.PrefixQuery('somePrefix'), search.TermQuery('sand')])
        encoded = _encoded(q)
        assert encoded['query'] == conjuncts
        _assert_query_repr(q, encoded)

    @pytest.mark.parametrize('cls, key', [(search.ConjunctionQuery, 'conjuncts'),
                                          (search.DisjunctionQuery, 'disjuncts')])
    def test_compound_query_takes_queries_and_lists_together(self, cls: Any, key: str) -> None:
        q = cls(search.PrefixQuery('p'), [search.TermQuery('a'), search.TermQuery('b')], [search.TermQuery('c')])

        assert _object(q.encodable)[key] == [{'prefix': 'p'}, {'term': 'a'}, {'term': 'b'}, {'term': 'c'}]

    def test_consistent_with(self) -> None:
        mt = MutationToken(token={'partition_id': 42,
                                  'partition_uuid': 3004,
                                  'sequence_number': 3,
                                  'bucket_name': 'default'})
        ms = MutationState()
        ms._add_scanvec(mt)
        builder = _params(search.TermQuery('someterm'), SearchOptions(consistent_with=ms))

        # The core infers AT_PLUS from the presence of a mutation state, so the encoded param
        # is absent while the property still reports it.  They disagree by design.
        assert builder.params.get('scan_consistency', None) is None
        assert builder.consistency == search.SearchScanConsistency.AT_PLUS

        q_mt = builder.params.get('mutation_state', None)
        assert isinstance(q_mt, list)
        assert len(q_mt) == 1
        assert q_mt[0] == mt.as_dict()

    def test_daterange_query(self) -> None:
        # At least one bound is required, and neither bound alone is.
        with pytest.raises(ValueError):
            search.DateRangeQuery()

        cases: list[tuple[dict[str, Any], dict[str, Any]]]
        cases = [({'end': '2024-12-01'}, {'end': '2024-12-01'}),
                 ({'start': '2024-01-01'}, {'start': '2024-01-01'}),
                 ({'start': '2024-01-01', 'end': '2024-12-01'},
                  {'start': '2024-01-01', 'end': '2024-12-01'})]
        for kwargs, body in cases:
            q = search.DateRangeQuery(**kwargs)
            encoded = _encoded(q)
            assert encoded['query'] == body
            _assert_query_repr(q, encoded)

        # Empty strings are bounds, not absent bounds, so they survive to the request.
        q = search.DateRangeQuery('', '')
        encoded = _encoded(q)
        assert encoded['query'] == {'start': '', 'end': ''}
        _assert_query_repr(q, encoded)

        # start_inclusive/end_inclusive are the deprecated spelling of inclusive_start/
        # inclusive_end, and both must reach the request under the current names.
        inclusive = {'start': '2024-01-01',
                     'end': '2024-12-01',
                     'inclusive_start': True,
                     'inclusive_end': True}
        spellings: list[dict[str, Any]] = [{'start_inclusive': True, 'end_inclusive': True},
                                           {'inclusive_start': True, 'inclusive_end': True}]
        for kwargs in spellings:
            q = search.DateRangeQuery('2024-01-01', '2024-12-01', **kwargs)
            encoded = _encoded(q)
            assert encoded['query'] == inclusive
            _assert_query_repr(q, encoded)

    def test_disjunction_query(self) -> None:
        q = search.DisjunctionQuery()
        assert q.min == 1
        with pytest.raises(NoChildrenException):
            _encoded(q)

        disjuncts = {'disjuncts': [{'prefix': 'somePrefix'}, {'term': 'sand'}], 'min': 1}

        q = search.DisjunctionQuery(search.PrefixQuery('somePrefix'), search.TermQuery('sand'))
        encoded = _encoded(q)
        assert encoded['query'] == disjuncts
        _assert_query_repr(q, encoded)

        with pytest.raises(InvalidArgumentException):
            q.min = -1

        # min above the number of children is rejected at encode time, not when set.
        q.min = 3
        with pytest.raises(InvalidArgumentException):
            _encoded(q)

        q = search.DisjunctionQuery([search.PrefixQuery('somePrefix'), search.TermQuery('sand')])
        encoded = _encoded(q)
        assert encoded['query'] == disjuncts
        _assert_query_repr(q, encoded)

    def test_docid_query(self) -> None:
        with pytest.raises(NoChildrenException):
            _encoded(search.DocIdQuery([]))

        expected = _expected_request({'ids': ['foo', 'bar', 'baz']})

        q = search.DocIdQuery(['foo', 'bar', 'baz'])
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.DocIdQuery(ids=['foo', 'bar', 'baz'])
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_facets(self) -> None:
        q = search.TermQuery('someterm')

        # A range needs bounds; naming one without them is rejected where it is added.
        f = search.NumericFacet('numfield')
        with pytest.raises(InvalidArgumentException):
            f.add_range('range1')

        builder = _params(q, SearchOptions())
        # The facets mapping validates on assignment, so a facet with no ranges cannot be
        # smuggled in after the builder exists.
        with pytest.raises(InvalidArgumentException):
            builder.facets['facetName'] = f

        builder.facets['facetName'] = f.add_range('range1', min=123, max=321)
        assert 'facetName' in builder.facets

        date_facet = search.DateFacet('datefield')
        date_facet.add_range('r1', start='2012', end='2013')
        date_facet.add_range('r2', start='2014')
        date_facet.add_range('r3', end='2015')
        builder = _params(q, SearchOptions(facets={'facetName': date_facet}))
        assert builder.facets['facetName'].encodable == {
            'field': 'datefield',
            'date_ranges': [{'name': 'r1', 'start': '2012', 'end': '2013'},
                            {'name': 'r2', 'start': '2014'},
                            {'name': 'r3', 'end': '2015'}]
        }

        term_facet = search.TermFacet('termfield')
        term_facet.limit = 10
        builder = _params(q, SearchOptions(facets={'facetName': term_facet}))
        assert builder.facets['facetName'].encodable == {'field': 'termfield', 'size': 10}

    def test_geo_bounding_box_query(self) -> None:
        expected = _expected_request({'top_left': [-0.489, 51.686],
                                      'bottom_right': [0.236, 51.28],
                                      'field': 'geo_location'})

        # A corner is accepted as a tuple, a list, a dict or a keyword, and all four reach the
        # request as the same two-element [lon, lat] array.
        corners: list[tuple[Any, Any]] = [((-0.489, 51.686), (0.236, 51.28)),
                                          ([-0.489, 51.686], [0.236, 51.28]),
                                          ({'lon': -0.489, 'lat': 51.686}, {'lon': 0.236, 'lat': 51.28})]
        for top_left, bottom_right in corners:
            q = search.GeoBoundingBoxQuery(top_left, bottom_right, field='geo_location')
            encoded = _encoded(q)
            assert encoded == expected
            _assert_query_repr(q, encoded)

        q = search.GeoBoundingBoxQuery(top_left=(-0.489, 51.686),
                                       bottom_right=(0.236, 51.28),
                                       field='geo_location')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_geo_distance_query(self) -> None:
        expected = _expected_request({'distance': '130mi',
                                      'location': [-115.1391, 36.1716],
                                      'field': 'geo_location'})

        locations: list[Any] = [(-115.1391, 36.1716),
                                [-115.1391, 36.1716],
                                {'lon': -115.1391, 'lat': 36.1716}]
        for location in locations:
            q = search.GeoDistanceQuery('130mi', location, field='geo_location')
            encoded = _encoded(q)
            assert encoded == expected
            _assert_query_repr(q, encoded)

        q = search.GeoDistanceQuery(distance='130mi',
                                    location=(-115.1391, 36.1716),
                                    field='geo_location')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_geo_polygon_query(self) -> None:
        points = [(37.79393211306212, -122.44234633404847),
                  (37.77995881733997, -122.43977141339417),
                  (37.788031092020155, -122.42925715405579),
                  (37.79026946582319, -122.41149020154114),
                  (37.79571192027403, -122.40735054016113),
                  (37.79393211306212, -122.44234633404847)]
        expected = _expected_request({'polygon_points': [list(p) for p in points],
                                      'field': 'geo_location'})

        q = search.GeoPolygonQuery(points, field='geo_location')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.GeoPolygonQuery(polygon_points=points, field='geo_location')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_match_all_query(self) -> None:
        q = search.MatchAllQuery()
        encoded = _encoded(q)
        assert encoded == _expected_request({'match_all': None})
        _assert_query_repr(q, encoded)

    def test_match_none_query(self) -> None:
        q = search.MatchNoneQuery()
        encoded = _encoded(q)
        assert encoded == _expected_request({'match_none': None})
        _assert_query_repr(q, encoded)

    def test_match_phrase_query(self) -> None:
        expected = _expected_request({'match_phrase': 'salty beers',
                                      'analyzer': 'analyzer',
                                      'boost': 1.5,
                                      'field': 'field'},
                                     limit=10)
        opts = SearchOptions(limit=10)

        q = search.MatchPhraseQuery('salty beers', boost=1.5, analyzer='analyzer', field='field')
        encoded = _encoded(q, opts)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.MatchPhraseQuery(match_phrase='salty beers', boost=1.5, analyzer='analyzer',
                                    field='field')
        encoded = _encoded(q, opts)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_match_query(self) -> None:
        opts = SearchOptions(limit=10)

        def expected(operator: str) -> dict[str, Any]:
            return _expected_request({'match': 'salty beers',
                                      'analyzer': 'analyzer',
                                      'boost': 1.5,
                                      'field': 'field',
                                      'fuzziness': 1234,
                                      'prefix_length': 4,
                                      'operator': operator},
                                     limit=10)

        q = search.MatchQuery('salty beers', boost=1.5, analyzer='analyzer', field='field',
                              fuzziness=1234, prefix_length=4, match_operator=MatchOperator.OR)
        encoded = _encoded(q, opts)
        assert encoded == expected('or')
        _assert_query_repr(q, encoded)

        q = search.MatchQuery('salty beers', boost=1.5, analyzer='analyzer', field='field',
                              fuzziness=1234, prefix_length=4, match_operator=MatchOperator.AND)
        encoded = _encoded(q, opts)
        assert encoded == expected('and')
        _assert_query_repr(q, encoded)

        q = search.MatchQuery(match='salty beers', boost=1.5, analyzer='analyzer', field='field',
                              fuzziness=1234, prefix_length=4, match_operator=MatchOperator.AND)
        encoded = _encoded(q, opts)
        assert encoded == expected('and')
        _assert_query_repr(q, encoded)

    def test_numrange_query(self) -> None:
        # At least one bound is required.
        with pytest.raises(ValueError):
            search.NumericRangeQuery()

        # Zero is a bound, not an absent bound.
        bounds: list[tuple[dict[str, Any], dict[str, Any]]]
        bounds = [({'min': 0, 'max': 0}, {'min': 0, 'max': 0}),
                  ({'min': 0.1, 'max': 0.9}, {'min': 0.1, 'max': 0.9}),
                  ({'max': 0.9}, {'max': 0.9}),
                  ({'min': 0.1}, {'min': 0.1})]
        for kwargs, body in bounds:
            q = search.NumericRangeQuery(**kwargs)
            encoded = _encoded(q)
            assert encoded['query'] == body
            _assert_query_repr(q, encoded)

        # min_inclusive/max_inclusive are the deprecated spelling of inclusive_min/inclusive_max.
        inclusive = {'min': 0.1, 'max': 0.9, 'inclusive_min': True, 'inclusive_max': True}
        spellings: list[dict[str, Any]] = [{'min_inclusive': True, 'max_inclusive': True},
                                           {'inclusive_min': True, 'inclusive_max': True}]
        for kwargs in spellings:
            q = search.NumericRangeQuery(0.1, 0.9, **kwargs)
            encoded = _encoded(q)
            assert encoded['query'] == inclusive
            _assert_query_repr(q, encoded)

    def test_params_base(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions())
        assert builder.params == _expected_params()

    def test_params_client_context_id(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(client_context_id='test-id'))
        assert builder.params == _expected_params(client_context_id='test-id')

    def test_params_disable_scoring(self) -> None:
        warnings.resetwarnings()
        with warnings.catch_warnings(record=True) as caught:
            builder = _params(search.TermQuery('someterm'), SearchOptions(disable_scoring=True))
        assert builder.params == _expected_params(disable_scoring=True)
        assert len(caught) == 1
        assert 'Option disable_scoring is deprecated' in str(caught[0].message)

        # False keeps the default behavior, so it is not a use of the deprecated option.
        warnings.resetwarnings()
        with warnings.catch_warnings(record=True) as caught:
            builder = _params(search.TermQuery('someterm'), SearchOptions(disable_scoring=False))
        assert builder.params == _expected_params(disable_scoring=False)
        assert caught == []

    def test_params_explain(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(explain=True))
        assert builder.params == _expected_params(explain=True)

    def test_params_facets(self) -> None:
        # The typed property and the encoded request are checked separately, and the request
        # is where the JSON serialization happens; `params` carries no 'facets' key at all.
        opts = SearchOptions(facets={
            'term': search.TermFacet('somefield', limit=10),
            'dr': search.DateFacet('datefield').add_range('name', 'start', 'end'),
            'nr': search.NumericFacet('numfield').add_range('name2', 0.0, 99.99)
        })
        exp_facets = {
            'term': {'field': 'somefield', 'size': 10},
            'dr': {'field': 'datefield',
                   'date_ranges': [{'name': 'name', 'start': 'start', 'end': 'end'}]},
            'nr': {'field': 'numfield',
                   'numeric_ranges': [{'name': 'name2', 'min': 0.0, 'max': 99.99}]},
        }

        builder = _params(search.TermQuery('someterm'), opts)
        assert builder.params == _expected_params()
        assert {name: facet.encodable for name, facet in builder.facets.items()} == exp_facets
        assert _encode(builder)['facets'] == exp_facets

    def test_params_fields(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(fields=['foo', 'bar', 'baz']))
        assert builder.params == _expected_params(fields=['foo', 'bar', 'baz'])

    def test_params_highlight_style(self) -> None:
        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(highlight_style=HighlightStyle.Html))
        assert builder.params == _expected_params(highlight_style=HighlightStyle.Html.value)
        assert builder.highlight_style == HighlightStyle.Html

    def test_params_highlight_style_fields(self) -> None:
        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(highlight_style=HighlightStyle.Ansi,
                                        highlight_fields=['foo', 'bar', 'baz']))
        assert builder.params == _expected_params(highlight_style=HighlightStyle.Ansi.value,
                                                  highlight_fields=['foo', 'bar', 'baz'])
        assert builder.highlight_style == HighlightStyle.Ansi

    def test_params_include_locations(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(include_locations=True))
        assert builder.params == _expected_params(include_locations=True)

    def test_params_limit(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(limit=10))
        assert builder.params == _expected_params(limit=10)

    def test_params_logging(self) -> None:
        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(log_request=True, log_response=True))
        assert builder.params == _expected_params(log_request=True, log_response=True)

    def test_params_scan_consistency(self) -> None:
        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(scan_consistency=search.SearchScanConsistency.REQUEST_PLUS))
        assert builder.params == _expected_params(
            scan_consistency=search.SearchScanConsistency.REQUEST_PLUS.value)
        assert builder.consistency == search.SearchScanConsistency.REQUEST_PLUS

    def test_params_scope_collections(self) -> None:
        # scope_name is deprecated and never reaches the core, but it does stay in params until
        # the request is handed over, so both the surviving key and the warning are asserted.
        warnings.resetwarnings()
        with warnings.catch_warnings(record=True) as caught:
            builder = _params(search.TermQuery('someterm'),
                              SearchOptions(scope_name='test-scope',
                                            collections=['test-collection-1', 'test-collection-2']))

        assert builder.params == _expected_params(
            scope_name='test-scope',
            collections=['test-collection-1', 'test-collection-2'])
        assert len(caught) == 1
        assert 'Use Scope.search() instead.' in str(caught[0].message)

    def test_params_scoring_disable_scoring_conflict(self) -> None:
        # Both options write the same request field, so only disable_scoring=True conflicts.
        for opts in (SearchOptions(scoring=ReciprocalRankFusion(), disable_scoring=True),
                     SearchOptions(scoring=ScoringNone(), disable_scoring=True)):
            _rejects(_params, search.TermQuery('someterm'), opts)

        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(scoring=ReciprocalRankFusion(), disable_scoring=False))
        assert builder.params == _expected_params(
            scoring={'scoring_type': 'reciprocal_rank_fusion'}, disable_scoring=False)

    def test_params_scoring_invalid(self) -> None:
        # The option takes a SearchScoring, not the encoded dict or a bare strategy name.
        for bad in ('reciprocal_rank_fusion', {'scoring_type': 'none'}, 60):
            _rejects(lambda s: _params(search.TermQuery('someterm'), SearchOptions(scoring=s)), bad)

        # bool is an int subclass, so it has to be rejected explicitly.
        for not_int in (True, 1.5, '60'):
            _rejects(ReciprocalRankFusion, rank_constant=not_int)

        # Both parameters are uint32_t in the core request.
        for out_of_range in (-1, 0xFFFFFFFF + 1):
            _rejects(ReciprocalRankFusion, rank_constant=out_of_range)
            _rejects(RelativeScoreFusion, window_size=out_of_range)
        assert ReciprocalRankFusion(rank_constant=0, window_size=0xFFFFFFFF).as_encodable() == {
            'scoring_type': 'reciprocal_rank_fusion', 'rank_constant': 0, 'window_size': 0xFFFFFFFF}

    def test_params_scoring_none(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(scoring=ScoringNone()))
        assert builder.params == _expected_params(scoring={'scoring_type': 'none'})

        # The base class is abstract, so a strategy name alone does not make a scoring mode.
        abstract: Callable[..., Any] = SearchScoring
        with pytest.raises(TypeError):
            abstract('none')

    def test_params_scoring_reciprocal_rank_fusion(self) -> None:
        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(scoring=ReciprocalRankFusion(rank_constant=60,
                                                                     window_size=200)))
        assert builder.params == _expected_params(scoring={'scoring_type': 'reciprocal_rank_fusion',
                                                           'rank_constant': 60,
                                                           'window_size': 200})

        # Unset parameters are omitted rather than sent as null.
        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(scoring=ReciprocalRankFusion()))
        assert builder.params == _expected_params(scoring={'scoring_type': 'reciprocal_rank_fusion'})

    def test_params_scoring_relative_score_fusion(self) -> None:
        # Relative score fusion has no rank constant, and omits an unset window size.
        builder = _params(search.TermQuery('someterm'), SearchOptions(scoring=RelativeScoreFusion()))
        assert builder.params == _expected_params(scoring={'scoring_type': 'relative_score_fusion'})

        builder = _params(search.TermQuery('someterm'),
                          SearchOptions(scoring=RelativeScoreFusion(window_size=200)))
        assert builder.params == _expected_params(scoring={'scoring_type': 'relative_score_fusion',
                                                           'window_size': 200})

    def test_params_serializer(self) -> None:
        serializer = DefaultJsonSerializer()
        builder = _params(search.TermQuery('someterm'), SearchOptions(serializer=serializer))
        assert builder.params == _expected_params(serializer=serializer)

    def test_params_show_request(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(show_request=True))
        assert builder.params == _expected_params(show_request=True)

    def test_params_skip(self) -> None:
        builder = _params(search.TermQuery('someterm'), SearchOptions(skip=10))
        assert builder.params == _expected_params(skip=10)

    def test_params_sort(self) -> None:
        # `builder.params` carries no 'sort' key either, and each spec is serialized
        # individually rather than the list as a whole.
        specs = ['f1', 'f2', '-_score']
        builder = _params(search.TermQuery('someterm'), SearchOptions(sort=specs))

        assert builder.params == _expected_params()
        assert builder.sort == specs
        assert _encode(builder)['sort_specs'] == specs

    def test_params_sort_invalid(self) -> None:
        # A sort spec is a field name or a Sort; an int is neither, and the builder has to
        # reject the list rather than encode a spec the server will not understand.
        specs: Any = [1, 2]
        with pytest.raises(InvalidArgumentException):
            _params(search.TermQuery('someterm'), SearchOptions(sort=specs))

    def test_params_sort_mixed(self) -> None:
        # The string stays a string and the SortField becomes an object, in one list.
        # Encoding the list as a whole would make both take the form the first element implied.
        # The `sort` type comment is Union[Sequence[str], Sequence[Sort]], which cannot express
        # a mixed list, so the local is Any until sdk_reorg annotates it Sequence[Union[...]].
        specs: Any = ['f1', search.SortScore()]
        builder = _params(search.TermQuery('someterm'), SearchOptions(sort=specs))

        assert _encode(builder)['sort_specs'] == ['f1', {'by': 'score'}]

    def test_params_timeout(self) -> None:
        # A timedelta, a whole number of seconds, and a fractional one: the three input forms,
        # all converging on the same millisecond count, which is the unit the binding reads.
        timeouts: list[tuple[Any, int]] = [(timedelta(seconds=20), 20000),
                                           (20, 20000),
                                           (25.5, 25500)]
        for timeout, expected_ms in timeouts:
            builder = _params(search.TermQuery('someterm'), SearchOptions(timeout=timeout))
            assert builder.params == _expected_params(timeout=expected_ms)

    def test_params_timeout_getter(self) -> None:
        # Regression guard (PYCBC-1894): the request carries milliseconds and the property
        # reports seconds, so the getter converts rather than handing back what is stored.  The
        # absent case has to stay None rather than becoming zero.
        builder = _params(search.TermQuery('someterm'), SearchOptions(timeout=timedelta(seconds=20)))
        assert builder.timeout == 20

        builder = _params(search.TermQuery('someterm'), SearchOptions())
        assert builder.timeout is None

    def test_params_uninterpretable_enum_option(self) -> None:
        # set_option writes into params without verification, so a value the getter cannot
        # turn into an enum member survives until it is read back.
        builder = _params(search.TermQuery('someterm'), SearchOptions())
        builder.set_option('scan_consistency', 5)
        with pytest.raises(InvalidArgumentException):
            builder.consistency

    def test_phrase_query(self) -> None:
        # Terms are required.
        with pytest.raises(ValueError):
            search.PhraseQuery()

        q = search.PhraseQuery('salty')
        encoded = _encoded(q)
        assert encoded == _expected_request({'terms': ['salty']})
        _assert_query_repr(q, encoded)

        expected = _expected_request({'terms': ['salty', 'beers']})

        q = search.PhraseQuery('salty', 'beers')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.PhraseQuery(terms=['salty', 'beers'])
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_prefix_query(self) -> None:
        expected = _expected_request({'prefix': 'someterm', 'boost': 1.5})

        q = search.PrefixQuery('someterm', boost=1.5)
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.PrefixQuery(prefix='someterm', boost=1.5)
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_query_string_query(self) -> None:
        expected = _expected_request({'query': 'q*ry', 'boost': 2.0}, explain=True, limit=10)
        opts = SearchOptions(limit=10, explain=True)

        q = search.QueryStringQuery('q*ry', boost=2.0)
        encoded = _encoded(q, opts)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.QueryStringQuery(query='q*ry', boost=2.0)
        encoded = _encoded(q, opts)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_raw_query(self) -> None:
        q = search.RawQuery({'foo': 'bar'})
        encoded = _encoded(q)
        assert encoded == _expected_request({'foo': 'bar'})
        _assert_query_repr(q, encoded)

    def test_regexp_query(self) -> None:
        expected = _expected_request({'regexp': 'some?regex'})

        q = search.RegexQuery('some?regex')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.RegexQuery(regexp='some?regex')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_term_query(self) -> None:
        expected = _expected_request({'term': 'someterm',
                                      'boost': 1.5,
                                      'fuzziness': 12,
                                      'prefix_length': 23,
                                      'field': 'field'},
                                     explain=True)
        opts = SearchOptions(explain=True)

        q = search.TermQuery('someterm', field='field', boost=1.5, prefix_length=23, fuzziness=12)
        encoded = _encoded(q, opts)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.TermQuery(term='someterm', field='field', boost=1.5, prefix_length=23,
                             fuzziness=12)
        encoded = _encoded(q, opts)
        assert encoded == expected
        _assert_query_repr(q, encoded)

    def test_termrange_query(self) -> None:
        # At least one bound is required.
        with pytest.raises(ValueError):
            search.TermRangeQuery()

        # `start`/`end` are the deprecated spelling of `min`/`max`, and both reach the request
        # under the current names.  Empty strings are bounds, not absent bounds.
        bounds: list[tuple[dict[str, Any], dict[str, Any]]]
        bounds = [({'start': '', 'end': ''}, {'min': '', 'max': ''}),
                  ({'start': 'startTerm', 'end': 'endTerm'},
                   {'min': 'startTerm', 'max': 'endTerm'}),
                  ({'end': 'endTerm'}, {'max': 'endTerm'}),
                  ({'max': 'endTerm'}, {'max': 'endTerm'}),
                  ({'start': 'startTerm'}, {'min': 'startTerm'}),
                  ({'min': 'startTerm'}, {'min': 'startTerm'})]
        for kwargs, body in bounds:
            q = search.TermRangeQuery(**kwargs)
            encoded = _encoded(q)
            assert encoded['query'] == body
            _assert_query_repr(q, encoded)

        inclusive = {'min': 'startTerm',
                     'max': 'endTerm',
                     'inclusive_min': True,
                     'inclusive_max': True}
        spellings: list[dict[str, Any]] = [{'start_inclusive': True, 'end_inclusive': True},
                                           {'inclusive_min': True, 'inclusive_max': True}]
        for kwargs in spellings:
            q = search.TermRangeQuery('startTerm', 'endTerm', **kwargs)
            encoded = _encoded(q)
            assert encoded['query'] == inclusive
            _assert_query_repr(q, encoded)

    def test_wildcard_query(self) -> None:
        expected = _expected_request({'wildcard': 'f*o', 'field': 'wc'})

        q = search.WildcardQuery('f*o', field='wc')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)

        q = search.WildcardQuery(wildcard='f*o', field='wc')
        encoded = _encoded(q)
        assert encoded == expected
        _assert_query_repr(q, encoded)


def _boosted(query: search.SearchQuery) -> search.SearchQuery:
    query.boost = 2.0
    return query


# One query, sort and facet of every class a request can carry, with every field it declares set.
# The walk below requires that of this list, so a class or a field added without a shape here fails
# the walk.
_SHAPES: list[Any] = [
    _boosted(search.TermQuery('park', field='f', fuzziness=2, prefix_length=1)),
    _boosted(search.QueryStringQuery('+description:sea -color_hex:fff5ee')),
    _boosted(search.WildcardQuery('f0f???', field='f')),
    _boosted(search.DocIdQuery(['a', 'b'])),
    _boosted(search.MatchQuery('m', match_operator=MatchOperator.AND, field='f', analyzer='standard',
                               fuzziness=1, prefix_length=2)),
    _boosted(search.MatchPhraseQuery('white sands', field='f', analyzer='en')),
    _boosted(search.PhraseQuery('white', 'sand', field='f')),
    _boosted(search.PrefixQuery('yel', field='f')),
    _boosted(search.RegexQuery('f[58]f.*', field='f')),
    _boosted(search.BooleanFieldQuery(True, field='f')),
    _boosted(search.GeoDistanceQuery('10mi', (1.0, 2.0), field='g')),
    _boosted(search.GeoBoundingBoxQuery((0.0, 1.0), (2.0, 3.0), field='g')),
    _boosted(search.GeoPolygonQuery([(0.0, 0.0), (1.0, 1.0), (1.0, 0.0)], field='g')),
    _boosted(search.NumericRangeQuery(1, 2, inclusive_min=True, inclusive_max=False, field='f')),
    _boosted(search.DateRangeQuery('2024-01-01', '2024-02-01', inclusive_start=True, inclusive_end=False,
                                   datetime_parser='dateTimeOptional', field='f')),
    _boosted(search.TermRangeQuery(min='a', max='b', inclusive_min=True, inclusive_max=False, field='f')),
    _boosted(search.ConjunctionQuery(search.TermQuery('a'))),
    _boosted(search.DisjunctionQuery(search.TermQuery('a'), search.TermQuery('b'), min=2)),
    _boosted(search.BooleanQuery(must=search.TermQuery('a'), should=search.TermQuery('b'),
                                 must_not=search.TermQuery('c'))),
    _boosted(search.MatchAllQuery()),
    _boosted(search.MatchNoneQuery()),
    _boosted(search.RawQuery({'term': 'x'})),
    # Neither custom script query takes a boost.
    search.CustomScoreQuery(search.TermQuery('a'), 'function f(d, p) { return d.score; }', fields='f',
                            parameters={'w': [1, {'x': 2.5}]}),
    search.CustomFilterQuery(search.TermQuery('a'), 'function f(d, p) { return true; }', fields=['*'],
                             parameters={'n': None}),
    search.SortScore(desc=True),
    search.SortID(desc=True),
    search.SortField('f', type='number', mode='min', missing='last', desc=True),
    search.SortGeoDistance((1.0, 2.0), 'g', unit='km', desc=True),
    search.TermFacet('f', 5),
    search.DateFacet('f', 5).add_range('r', '2024-01-01', '2024-02-01'),
    search.NumericFacet('f', 5).add_range('r', 1, 2),
]


def _object(encoded: object) -> dict[str, Any]:
    assert isinstance(encoded, dict)
    return encoded


def _json(obj: Any) -> Any:
    return obj.as_encodable() if isinstance(obj, search.Sort) else obj.encodable


def _couchbase2(obj: Any) -> Any:
    if isinstance(obj, search.Sort):
        return couchbase2_search.encode_sort(obj)
    if isinstance(obj, search.Facet):
        return couchbase2_search.encode_facet(obj)
    return couchbase2_search.encode_query(obj)


# Each encoder the SDK has, with what says why it cannot send a shape, or None when it can.  The
# JSON encoding sends everything.  A protocol that encodes some other way adds its row, reading its
# own table of what it cannot send, and its encoder raises FeatureUnavailableException for exactly
# what that table lists.
_ENCODERS: list[tuple[str, Callable[[Any], Any], Callable[[Any], str | None]]] = [
    ('json', _json, lambda obj: None),
    ('couchbase2', _couchbase2, couchbase2_search.unsendable),
]


def _dsl_classes() -> set[type]:
    bases = (search.SearchQuery, search.Sort, search.Facet)
    return {v for v in vars(search).values()
            if isinstance(v, type) and issubclass(v, bases) and v not in bases}


def _declared_fields(cls: type) -> set[str]:
    return {name for klass in cls.__mro__ for name, attr in vars(klass).items()
            if name != 'encodable' and hasattr(attr, '__set__') and not name.startswith('_')}


_UNBOOSTABLE = {('boost', search.CustomScoreQuery), ('boost', search.CustomFilterQuery)}


class SearchQueryShapeUnitTests:
    # The query, sort and facet classes read as fields and encoded by each encoder, and the
    # defects the classes held while they stored the JSON itself.

    def test_every_class_has_a_shape(self) -> None:
        assert {type(q) for q in _SHAPES} == _dsl_classes()

    def test_every_field_is_set_in_a_shape(self) -> None:
        unset = {(type(q).__name__, name) for q in _SHAPES for name in _declared_fields(type(q))
                 if getattr(q, name) is None and (name, type(q)) not in _UNBOOSTABLE}
        assert unset == set()

    @pytest.mark.parametrize('name, encode, unsendable', _ENCODERS, ids=[e[0] for e in _ENCODERS])
    def test_every_shape_encodes_or_is_listed(self,
                                              name: str,
                                              encode: Callable[[Any], Any],
                                              unsendable: Callable[[Any], str | None]) -> None:
        for q in _SHAPES:
            reason = unsendable(q)
            if reason is not None:
                with pytest.raises(FeatureUnavailableException, match=re.escape(reason)):
                    encode(q)
            else:
                encode(q)

    def test_json_encoding_is_json(self) -> None:
        for q in _SHAPES:
            assert json.loads(json.dumps(_json(q))) == _json(q)

    def test_set_prop_is_sent_over_the_fields(self) -> None:
        q = search.TermQuery('a', field='f')
        q.set_prop('field', 'g')
        q.set_prop('custom', [1])
        assert q.encodable == {'term': 'a', 'field': 'g', 'custom': [1]}
        assert q.field == 'f'

    def test_none_leaves_an_optional_field_unset(self) -> None:
        q = search.MatchQuery('m', field=None, prefix_length=None, match_operator=None)
        assert q.encodable == {'match': 'm'}
        q.field = 'f'
        q.field = None
        assert q.field is None
        assert q.encodable == {'match': 'm'}

    def test_required_value_is_required(self) -> None:
        with pytest.raises(ValueError):
            search.DocIdQuery(None)
        with pytest.raises(ValueError):
            search.TermQuery(term=None)

    def test_unknown_keyword_is_a_type_error(self) -> None:
        build: Callable[..., Any] = search.TermQuery
        with pytest.raises(TypeError):
            build('a', nope=1)

    @pytest.mark.parametrize('value, expected', [(MatchOperator.OR, MatchOperator.OR), ('or', MatchOperator.OR),
                                                 ('OR', MatchOperator.OR), ('And', MatchOperator.AND)])
    def test_match_operator_reads_back_and_is_sent_lower_case(self, value: Any, expected: MatchOperator) -> None:
        q = search.MatchQuery('m', match_operator=value)
        assert q.match_operator is expected
        assert _object(q.encodable)['operator'] == expected.value

    @pytest.mark.parametrize('value', [3, '', 'xor'])
    def test_match_operator_rejects_what_it_cannot_name(self, value: Any) -> None:
        with pytest.raises(ValueError):
            search.MatchQuery('m', match_operator=value)

    def test_phrase_query_splits_a_single_string(self) -> None:
        assert search.PhraseQuery('white sand').terms == ['white', 'sand']
        assert search.PhraseQuery(terms='white sand').terms == ['white', 'sand']
        # A list is taken as given, so a term with a space in it stays one term.
        assert search.PhraseQuery(terms=['white sand']).terms == ['white sand']
        assert search.PhraseQuery('white sand', 'x').terms == ['white sand', 'x']

    def test_termrange_inclusive_reads_back(self) -> None:
        q = search.TermRangeQuery(min='a', max='b', inclusive_min=True, inclusive_max=False)
        assert q.inclusive_min is True
        assert q.inclusive_max is False

    def test_deprecated_getters_read_the_current_field_and_warn(self) -> None:
        numeric = search.NumericRangeQuery(1, 2, inclusive_min=True, inclusive_max=False)
        date = search.DateRangeQuery('a', 'b', inclusive_start=True, inclusive_end=False)
        term = search.TermRangeQuery(min='a', max='b', inclusive_min=True, inclusive_max=False)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            assert (numeric.min_inclusive, numeric.max_inclusive) == (True, False)
            assert (date.start_inclusive, date.end_inclusive) == (True, False)
            assert (term.start, term.end, term.start_inclusive, term.end_inclusive) == ('a', 'b', True, False)
        read = [str(w.message).split()[2] for w in caught]
        assert read == ['min_inclusive', 'max_inclusive', 'start_inclusive', 'end_inclusive',
                        'start', 'end', 'start_inclusive', 'end_inclusive']

    def test_boolean_query_clause_cleared_after_encode(self) -> None:
        q = search.BooleanQuery(must=search.TermQuery('a'), should=search.TermQuery('b'))
        assert 'must' in _object(q.encodable)
        q.must = None
        assert 'must' not in _object(q.encodable)

    def test_raw_query_leaves_the_caller_dict_alone(self) -> None:
        body = {'term': 'x'}
        q = search.RawQuery(body)
        q.boost = 2.0
        q.set_prop('field', 'f')
        assert q.encodable == {'term': 'x', 'boost': 2.0, 'field': 'f'}
        assert body == {'term': 'x'}

    def test_repr_of_an_invalid_compound_does_not_raise(self) -> None:
        q = search.ConjunctionQuery()
        assert repr(q) == 'ConjunctionQuery(query={\'conjuncts\': []})'
        with pytest.raises(NoChildrenException):
            q.encodable

    def test_sort_and_facet_set_prop_is_sent_over_the_fields(self) -> None:
        sort = search.SortField('f')
        sort.set_prop('field', 'g')
        assert sort.as_encodable() == {'by': 'field', 'field': 'g'}
        assert sort.field == 'f'
        facet = search.TermFacet('f')
        facet.set_prop('size', 3)
        assert facet.encodable == {'field': 'f', 'size': 3}
        assert facet.limit is None

    def test_sort_and_facet_none_leaves_an_optional_field_unset(self) -> None:
        sort = search.SortGeoDistance((1.0, 2.0), 'g', unit=None, desc=None)
        assert sort.as_encodable() == {'by': 'geo_distance', 'location': [1.0, 2.0], 'field': 'g'}
        facet = search.TermFacet('f', 3)
        facet.limit = None
        assert facet.encodable == {'field': 'f'}

    def test_sort_and_facet_required_value_is_required(self) -> None:
        build: Callable[..., Any]
        for build, args in ((search.SortField, (None,)), (search.SortGeoDistance, (None, 'g')),
                            (search.SortGeoDistance, ((1.0, 2.0), None)), (search.TermFacet, (None,))):
            with pytest.raises(ValueError):
                build(*args)
        sort = search.SortField('f')
        missing: Any = None
        with pytest.raises(ValueError):
            sort.field = missing

    def test_sort_unknown_keyword_is_a_type_error(self) -> None:
        build: Callable[..., Any] = search.SortField
        with pytest.raises(TypeError):
            build('f', nope=1)

    def test_facet_limit_zero_is_sent(self) -> None:
        assert search.TermFacet('f', 0).encodable == {'field': 'f', 'size': 0}

    def test_sort_encodes_a_new_object_each_time(self) -> None:
        sort = search.SortID()
        _object(sort.as_encodable())['by'] = 'score'
        assert sort.as_encodable() == {'by': 'id'}

    def test_sort_option_takes_a_single_field_name(self) -> None:
        builder = _params(search.TermQuery('a'), SearchOptions(sort='ab'))
        assert _encode(builder)['sort_specs'] == ['ab']

    def test_the_classes_are_defined_in_common(self) -> None:
        for cls in _dsl_classes() | {MatchOperator, HighlightStyle, search.SearchScanConsistency}:
            is_query = issubclass(cls, search.SearchQuery)
            assert cls.__module__ == (common_queries if is_query else common_search).__name__


_SCORE_FN = 'function f(doc, params) { return doc.score * params.w; }'
_FILTER_FN = 'function f(doc, params) { return doc.fields.price <= params.budget; }'
_CustomCls = type[search.CustomScoreQuery] | type[search.CustomFilterQuery]
_CUSTOM: list[tuple[_CustomCls, str]] = [(search.CustomScoreQuery, 'custom_score'),
                                         (search.CustomFilterQuery, 'custom_filter')]


class _Opaque:
    pass


@pytest.mark.parametrize('cls, key', _CUSTOM, ids=['score', 'filter'])
class CustomScriptQueryUnitTests:
    # RFC-52 rev 15: the custom_score and custom_filter JSON, the field setters, and the check
    # that parameters are JSON, made when the query is encoded.

    def test_encodes_required_fields_only(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.MatchQuery('pool', field='d'), _SCORE_FN)
        encoded = _encoded(q)
        assert encoded == _expected_request({key: {'query': {'match': 'pool', 'field': 'd'}, 'source': _SCORE_FN}})
        _assert_query_repr(q, encoded)

    def test_encodes_every_field(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.TermQuery('a'), _FILTER_FN, fields=['price', 'city'],
                parameters={'budget': 600, 'tiers': [1, 2.5, {'name': 'x', 'on': True, 'none': None}]})
        encoded = _encoded(q)
        assert encoded['query'] == {key: {'query': {'term': 'a'},
                                          'source': _FILTER_FN,
                                          'fields': ['price', 'city'],
                                          'params': {'budget': 600,
                                                     'tiers': [1, 2.5, {'name': 'x', 'on': True, 'none': None}]}}}
        _assert_query_repr(q, encoded)

    def test_keywords_and_properties_encode_the_same(self, cls: _CustomCls, key: str) -> None:
        by_keyword = cls(search.TermQuery('a'), _SCORE_FN, fields=['f', 'g'], parameters={'w': 2})
        by_property = cls(search.TermQuery('a'), _SCORE_FN)
        by_property.fields = ['f', 'g']
        by_property.parameters = {'w': 2}
        assert by_keyword.encodable == by_property.encodable

    @pytest.mark.parametrize('fields, expected', [
        ('*', ['*']),
        ('price', ['price']),
        (['a', 'b'], ['a', 'b']),
        (('a', 'b'), ['a', 'b']),
        ([], None),
        (None, None),
    ])
    def test_fields_forms(self, cls: _CustomCls, key: str, fields: Any, expected: list[str] | None) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN, fields=fields)
        assert q.fields == expected
        assert _object(q.encodable)[key].get('fields') == expected

    def test_fields_setter_replaces_and_clears(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN, fields=['old'])
        q.fields = ['a', 'b']
        assert q.fields == ['a', 'b']
        q.fields = '*'
        assert q.fields == ['*']
        q.fields = None
        assert q.fields is None
        assert 'fields' not in _object(q.encodable)[key]

    @pytest.mark.parametrize('fields', [1, [1], ['a', None], {'a': 1}.items()])
    def test_fields_rejects_what_is_not_str(self, cls: _CustomCls, key: str, fields: Any) -> None:
        _rejects(cls, search.TermQuery('a'), _SCORE_FN, fields=fields)
        _rejects(setattr, cls(search.TermQuery('a'), _SCORE_FN), 'fields', fields)

    def test_empty_or_cleared_parameters_are_omitted(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN, parameters={})
        assert q.parameters is None
        assert 'params' not in _object(q.encodable)[key]
        q.parameters = {'w': 1}
        q.parameters = None
        assert 'params' not in _object(q.encodable)[key]

    def test_parameters_are_copied_when_set_and_when_encoded(self, cls: _CustomCls, key: str) -> None:
        given: dict[str, Any] = {'w': 1, 'nested': {'x': [1]}}
        q = cls(search.TermQuery('a'), _SCORE_FN, parameters=given)
        given['w'] = 2
        assert q.parameters == {'w': 1, 'nested': {'x': [1]}}
        encoded = _object(q.encodable)
        given['nested']['x'].append(2)
        assert encoded[key]['params'] == {'w': 1, 'nested': {'x': [1]}}

    def test_parameters_tuples_become_lists(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN, parameters={'t': (1, (2, 3))})
        assert _object(q.encodable)[key]['params'] == {'t': [1, [2, 3]]}

    @pytest.mark.parametrize('parameters', [[('w', 1)], 'w', 1])
    def test_parameters_must_be_a_mapping(self, cls: _CustomCls, key: str, parameters: Any) -> None:
        _rejects(cls, search.TermQuery('a'), _SCORE_FN, parameters=parameters)

    @pytest.mark.parametrize('parameters', [{1: 'x'}, {None: 'x'}, {('a',): 'x'}])
    def test_parameters_keys_must_be_str_when_set(self, cls: _CustomCls, key: str, parameters: Any) -> None:
        _rejects(cls, search.TermQuery('a'), _SCORE_FN, parameters=parameters)
        _rejects(setattr, cls(search.TermQuery('a'), _SCORE_FN), 'parameters', parameters)

    @pytest.mark.parametrize('parameters, message', [
        ({'a': {1: 'x'}}, "parameters['a']: key 1 is not a str"),
        ({'a': [0, {None: 'x'}]}, "parameters['a'][1]: key None is not a str"),
        ({'a': float('nan')}, "parameters['a']: nan is not a valid JSON value"),
        ({'a': [float('inf')]}, "parameters['a'][0]: inf is not a valid JSON value"),
        ({'a': {'b': -float('inf')}}, "parameters['a']['b']: -inf is not a valid JSON value"),
        ({'a': {1, 2}}, "parameters['a']: set is not a JSON type"),
        ({'a': b'x'}, "parameters['a']: bytes is not a JSON type"),
        ({'a': timedelta(1)}, "parameters['a']: timedelta is not a JSON type"),
        ({'a': [_Opaque()]}, "parameters['a'][0]: _Opaque is not a JSON type"),
    ])
    def test_parameters_values_are_checked_when_encoded(self,
                                                        cls: _CustomCls,
                                                        key: str,
                                                        parameters: dict[str, Any],
                                                        message: str) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN, parameters=parameters)
        with pytest.raises(InvalidArgumentException, match=re.escape(message)):
            q.encodable
        with pytest.raises(InvalidArgumentException, match=re.escape(message)):
            _encoded(q)
        # A repr does not validate, so it does not raise either.
        repr(q)

    def test_parameters_circular_reference_is_rejected(self, cls: _CustomCls, key: str) -> None:
        loop: dict[str, Any] = {}
        loop['self'] = loop
        q = cls(search.TermQuery('a'), _SCORE_FN, parameters={'loop': loop})
        with pytest.raises(InvalidArgumentException, match='circular reference'):
            q.encodable

    def test_parameters_repeated_but_not_circular_is_accepted(self, cls: _CustomCls, key: str) -> None:
        shared = [1, 2]
        q = cls(search.TermQuery('a'), _SCORE_FN, parameters={'a': shared, 'b': {'c': shared}})
        assert _object(q.encodable)[key]['params'] == {'a': [1, 2], 'b': {'c': [1, 2]}}

    @pytest.mark.parametrize('query, source', [
        ('not a query', _SCORE_FN),
        ({'term': 'a'}, _SCORE_FN),
        (None, _SCORE_FN),
        (search.TermQuery('a'), ''),
        (search.TermQuery('a'), None),
        (search.TermQuery('a'), 42),
    ])
    def test_query_and_source_are_required(self, cls: _CustomCls, key: str, query: Any, source: Any) -> None:
        q = cls(query, source)
        with pytest.raises(InvalidArgumentException):
            q.encodable

    def test_boost_is_rejected(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN)
        q.boost = 1.5
        with pytest.raises(InvalidArgumentException, match='boost'):
            q.encodable
        build: Callable[..., Any] = cls
        with pytest.raises(TypeError):
            build(search.TermQuery('a'), _SCORE_FN, boost=1.5)

    def test_inner_query_is_validated(self, cls: _CustomCls, key: str) -> None:
        with pytest.raises(NoChildrenException):
            cls(search.ConjunctionQuery(), _SCORE_FN).encodable

    def test_inner_query_may_be_boosted_or_custom(self, cls: _CustomCls, key: str) -> None:
        inner = search.CustomFilterQuery(search.TermQuery('a', boost=2.0), _FILTER_FN)
        assert _object(cls(inner, _SCORE_FN).encodable)[key]['query'] == {
            'custom_filter': {'query': {'term': 'a', 'boost': 2.0}, 'source': _FILTER_FN}}

    def test_inside_compound_queries(self, cls: _CustomCls, key: str) -> None:
        custom = cls(search.TermQuery('a'), _SCORE_FN)
        body = {key: {'query': {'term': 'a'}, 'source': _SCORE_FN}}
        assert search.ConjunctionQuery(custom).encodable == {'conjuncts': [body]}
        assert search.DisjunctionQuery(custom).encodable == {'disjuncts': [body], 'min': 1}
        assert search.BooleanQuery(must=custom, should=custom, must_not=custom).encodable == {
            'must': {'conjuncts': [body]},
            'should': {'disjuncts': [body], 'min': 1},
            'must_not': {'disjuncts': [body], 'min': 1}}

    def test_inside_compound_queries_parameters_are_checked(self, cls: _CustomCls, key: str) -> None:
        custom = cls(search.TermQuery('a'), _SCORE_FN, parameters={'a': float('nan')})
        with pytest.raises(InvalidArgumentException, match='nan'):
            search.BooleanQuery(must=search.ConjunctionQuery(custom)).encodable

    def test_as_vector_prefilter(self, cls: _CustomCls, key: str) -> None:
        custom = cls(search.TermQuery('a'), _FILTER_FN, fields='price', parameters={'budget': 600})
        request = SearchRequest.create(
            VectorSearch.from_vector_query(VectorQuery('v', [1.0, 2.0], prefilter=custom)))
        builder = SearchQueryBuilder.create_search_query_from_request(INDEX_NAME, request)
        assert _encode(builder)['vector_search'][0]['filter'] == {key: {'query': {'term': 'a'},
                                                                        'source': _FILTER_FN,
                                                                        'fields': ['price'],
                                                                        'params': {'budget': 600}}}

    def test_cannot_be_sent_over_couchbase2(self, cls: _CustomCls, key: str) -> None:
        q = cls(search.TermQuery('a'), _SCORE_FN)
        assert couchbase2_search.unsendable(q) is not None
        with pytest.raises(FeatureUnavailableException, match=cls.__name__):
            couchbase2_search.encode_query(q)
        with pytest.raises(FeatureUnavailableException, match=cls.__name__):
            couchbase2_search.encode_query(search.ConjunctionQuery(search.TermQuery('b'), q))


class VectorSearchParamsUnitTests:
    # Separate from SearchParamsUnitTests because a vector search is built through
    # SearchRequest rather than by handing a query to the builder.

    TEST_VECTOR = [-0.014653487130999565,
                   -0.008658270351588726,
                   0.017129190266132355,
                   -0.015563474968075752,
                   -0.02059517428278923,
                   0.019551364704966545]

    TEST_VECTOR_BASE64 = 'SSdtIGp1c3QgYSB0ZXN0IHN0cmluZw=='

    def _encoded_request(self, request: SearchRequest) -> dict[str, Any]:
        builder = SearchQueryBuilder.create_search_query_from_request(INDEX_NAME, request)
        return _encode(builder)

    def _expected(self, *vector_queries: dict[str, Any], **overrides: Any) -> dict[str, Any]:
        # match_none rather than no query at all: a search request always carries one, so a
        # vector-only search gets one matching nothing and the vector half decides the result.
        return {'query': {'match_none': None},
                'index_name': INDEX_NAME,
                'metrics': True,
                'show_request': False,
                'vector_search': list(vector_queries),
                **overrides}

    def test_search_request_invalid(self) -> None:
        _rejects(SearchRequest, None)
        _rejects(SearchRequest.create, None)

        vector_search = VectorSearch.from_vector_query(VectorQuery('vector_field', self.TEST_VECTOR))
        search_query = search.MatchAllQuery()

        # `with_search_query` takes a SearchQuery, and only while the request carries none;
        # `with_vector_search` takes a VectorSearch on the same terms.  So each rejects the
        # other's kind outright, and rejects its own kind once the request already holds one.
        for half in (vector_search, search_query):
            _rejects(lambda h, o: SearchRequest(h).with_search_query(o), half, vector_search)
            _rejects(lambda h, o: SearchRequest(h).with_vector_search(o), half, search_query)
        _rejects(lambda h, o: SearchRequest(h).with_vector_search(o), vector_search, vector_search)
        _rejects(lambda h, o: SearchRequest(h).with_search_query(o), search_query, search_query)

        # That leaves exactly two legal orderings, and a request may hold both halves at once.
        # Asserting only the rejections cannot tell the rule from a blanket refusal.
        assert isinstance(SearchRequest(vector_search).with_search_query(search_query),
                          SearchRequest)
        assert isinstance(SearchRequest(search_query).with_vector_search(vector_search),
                          SearchRequest)

    def test_vector_query_invalid_boost(self) -> None:
        # boost is a float option; an int is not silently promoted.
        _rejects(VectorQuery, 'vector_field', self.TEST_VECTOR, boost=1)

    def test_vector_query_invalid_num_candidates(self) -> None:
        # cannot be < 1, and must be an int; both are rejected positionally and by keyword
        _rejects(VectorQuery, 'vector_field', self.TEST_VECTOR, 0)
        _rejects(VectorQuery, 'vector_field', self.TEST_VECTOR, num_candidates=0)
        _rejects(VectorQuery, 'vector_field', self.TEST_VECTOR, 3.14159)
        _rejects(VectorQuery, 'vector_field', self.TEST_VECTOR, num_candidates=3.14159)

    def test_vector_query_invalid_vector(self) -> None:
        # cannot be None or empty
        _rejects(VectorQuery, 'vector_field', [])
        _rejects(VectorQuery, 'vector_field', None)
        # a list vector must be all floats, so a bare int is rejected even among floats
        _rejects(VectorQuery, 'vector_field', [1])
        _rejects(VectorQuery, 'vector_field', [1.111, 2, 3.14159])
        # anything that is not a list must be the base64 str form
        _rejects(VectorQuery, 'vector_field', {})
        # the field name is required and must be non-empty
        _rejects(VectorQuery, None, self.TEST_VECTOR)
        _rejects(VectorQuery, '', self.TEST_VECTOR)

    def test_vector_search(self) -> None:
        request = SearchRequest.create(
            VectorSearch.from_vector_query(VectorQuery('vector_field', self.TEST_VECTOR)))
        assert self._encoded_request(request) == self._expected(
            {'field': 'vector_field', 'vector': self.TEST_VECTOR, 'k': 3})

    def test_vector_search_with_prefilter(self) -> None:
        prefilter = search.MatchQuery('salty beers', boost=1.5, analyzer='analyzer', field='field',
                                      fuzziness=1234, prefix_length=4,
                                      match_operator=MatchOperator.OR)
        request = SearchRequest.create(
            VectorSearch.from_vector_query(VectorQuery('vector_field',
                                                       self.TEST_VECTOR,
                                                       prefilter=prefilter)))
        assert self._encoded_request(request) == self._expected(
            {'field': 'vector_field',
             'vector': self.TEST_VECTOR,
             'k': 3,
             'filter': {'match': 'salty beers',
                        'analyzer': 'analyzer',
                        'boost': 1.5,
                        'field': 'field',
                        'fuzziness': 1234,
                        'prefix_length': 4,
                        'operator': 'or'}})

    def test_vector_search_with_scoring(self) -> None:
        request = SearchRequest.create(search.MatchQuery('salty beers')).with_vector_search(
            VectorSearch.from_vector_query(VectorQuery('vector_field', self.TEST_VECTOR)))
        builder = SearchQueryBuilder.create_search_query_from_request(
            INDEX_NAME, request, SearchOptions(scoring=ReciprocalRankFusion(rank_constant=60)))
        assert _encode(builder) == self._expected(
            {'field': 'vector_field', 'vector': self.TEST_VECTOR, 'k': 3},
            query={'match': 'salty beers'},
            scoring={'scoring_type': 'reciprocal_rank_fusion', 'rank_constant': 60})

        # The conflict is checked on the request path as well as the query path.
        _rejects(SearchQueryBuilder.create_search_query_from_request,
                 INDEX_NAME, request, SearchOptions(scoring=ScoringNone(), disable_scoring=True))

    def test_request_show_request_default(self) -> None:
        # Regression guard (PYCBC-2087): the request path sends showrequest false unless asked.
        request = SearchRequest.create(search.MatchQuery('salty beers'))
        assert SearchQueryBuilder.create_search_query_from_request(INDEX_NAME, request).show_request is False
        builder = SearchQueryBuilder.create_search_query_from_request(
            INDEX_NAME, request, SearchOptions(show_request=True))
        assert builder.show_request is True
        assert _encode(builder)['show_request'] is True

    def test_vector_query_combination_reads_back(self) -> None:
        # PYCBC-1929: the getter read another option's key.  The encoded request always
        # carried the right combination, and the property only answered wrongly once
        # something else had been set, because until then the key it read was absent.
        for combination in (VectorQueryCombination.AND, VectorQueryCombination.OR):
            request = SearchRequest.create(
                VectorSearch([VectorQuery('vector_field', self.TEST_VECTOR)],
                             VectorSearchOptions(vector_query_combination=combination)))
            builder = SearchQueryBuilder.create_search_query_from_request(INDEX_NAME,
                                                                          request)
            assert builder.vector_query_combination == combination

            builder.highlight_style = HighlightStyle.Ansi
            assert builder.vector_query_combination == combination

        absent = SearchQueryBuilder.create_search_query_from_request(
            INDEX_NAME,
            SearchRequest.create(VectorSearch.from_vector_query(
                VectorQuery('vector_field', self.TEST_VECTOR))))
        absent.highlight_style = HighlightStyle.Ansi
        assert absent.vector_query_combination is None

    def test_vector_search_base64(self) -> None:
        # A str vector is passed through as base64 under a different key, not decoded here.
        request = SearchRequest.create(
            VectorSearch.from_vector_query(VectorQuery('vector_field', self.TEST_VECTOR_BASE64)))
        assert self._encoded_request(request) == self._expected(
            {'field': 'vector_field', 'vector_base64': self.TEST_VECTOR_BASE64, 'k': 3})

    def test_vector_search_invalid(self) -> None:
        _rejects(VectorSearch, [])
        _rejects(VectorSearch, None)
        # every element must be a VectorQuery, so one stray value rejects the whole list
        _rejects(VectorSearch, [1, VectorQuery('vector_field', self.TEST_VECTOR)])
        _rejects(VectorSearch.from_vector_query, None)
        _rejects(VectorSearch.from_vector_query, 1)

    def test_vector_search_multiple_queries(self) -> None:
        vector_queries = [VectorQuery('vector_field', self.TEST_VECTOR),
                          VectorQuery('vector_field', self.TEST_VECTOR)]
        encoded_query = {'field': 'vector_field', 'vector': self.TEST_VECTOR, 'k': 3}

        # The combination is only written once there is more than one query to combine, and it
        # is the one place a vector search carries a top-level key beyond the query list.
        # Regression guard (PYCBC-1985): it is sent by the core's enumerator name, which is the
        # only spelling the binding reads; `or` alone was read as `combination_and`.
        for combination, expected in [(VectorQueryCombination.AND, 'combination_and'),
                                      (VectorQueryCombination.OR, 'combination_or')]:
            request = SearchRequest.create(
                VectorSearch(vector_queries,
                             VectorSearchOptions(vector_query_combination=combination)))
            assert self._encoded_request(request) == self._expected(
                encoded_query, encoded_query, vector_query_combination=expected)


class ClassicSearchParamsUnitTests:

    def test_params_scoring_matches_generated_bindings(self) -> None:
        # Holds the public scoring types to the generated core binding: each must encode as
        # exactly one alternative of the request's scoring union, using only keys it declares,
        # and every alternative must have a public type.
        from couchbase.protocol.classic._pycbc_core.binding_cpp_types import CppSearchRequest

        alternatives: dict[Any, tuple[str, set[str]]] = {}
        for alt in get_args(get_type_hints(CppSearchRequest)['scoring']):
            # NoneType has no hints, so it contributes nothing here.
            fields = get_type_hints(alt)
            for name, annotation in fields.items():
                if get_origin(annotation) is Literal:
                    for tag in get_args(annotation):
                        alternatives[tag] = (name, set(fields))

        scorings: list[SearchScoring] = [ReciprocalRankFusion(rank_constant=60, window_size=200),
                                         RelativeScoreFusion(window_size=200),
                                         ScoringNone()]
        for scoring in scorings:
            encoded = _params(search.TermQuery('someterm'),
                              SearchOptions(scoring=scoring)).as_encodable()['scoring']
            claimed = [fields for tag, (key, fields) in alternatives.items()
                       if encoded.get(key) == tag]
            assert len(claimed) == 1, (f'{type(scoring).__name__} encodes as {encoded}, which no '
                                       f'generated scoring alternative claims: {alternatives}')
            assert set(encoded) <= claimed[0], (f'{type(scoring).__name__} encodes keys the '
                                                f'generated alternative does not declare: '
                                                f'{set(encoded) - claimed[0]}')

        assert len(alternatives) == len(scorings)
