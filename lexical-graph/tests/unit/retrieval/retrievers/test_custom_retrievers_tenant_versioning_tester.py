# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Gap tests for tenant and versioning reaching custom retrievers: explicit as_of timestamps,
unusual tenant ids, a built-in retriever beside a custom one, user filters, shared objects.
Unit only, no AWS."""

from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import FilterCondition, FilterOperator, MetadataFilter, MetadataFilters

from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.lexical_graph_query_engine import LexicalGraphQueryEngine
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import SearchResult, Source, Statement, Topic, Versioning
from graphrag_toolkit.lexical_graph.retrieval.retrievers.chunk_based_search import ChunkBasedSearch
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
    WeightedTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore
from graphrag_toolkit.lexical_graph.storage.graph.multi_tenant_graph_store import MultiTenantGraphStore
from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import MultiTenantVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.read_only_vector_store import ReadOnlyVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore
from graphrag_toolkit.lexical_graph.versioning import (
    TIMESTAMP_UPPER_BOUND,
    VALID_FROM,
    VALID_TO,
    VersioningConfig,
    VersioningMode,
)

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_ENGINE_MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_query_engine'
_COMPOSITE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever'


def _result(source_id, valid_from=1, valid_to=TIMESTAMP_UPPER_BOUND, metadata=None):
    return SearchResult(
        source=Source(
            sourceId=source_id,
            metadata=metadata or {},
            versioning=Versioning(valid_from=valid_from, valid_to=valid_to),
        ),
        topics=[Topic(topic='t', topicId=f't-{source_id}', statements=[Statement(statement='s', statementId=f's-{source_id}')])],
    )


def _nodes(results):
    return [NodeWithScore(node=TextNode(text=r.model_dump_json()), score=1.0) for r in results]


class _Custom(TraversalBasedBaseRetriever):
    instances = []
    results = []

    def __init__(self, graph_store, vector_store, filter_config=None, entity_contexts=None, tag=None, **kwargs):
        super().__init__(
            graph_store=graph_store, vector_store=vector_store,
            filter_config=filter_config, entity_contexts=entity_contexts, **kwargs
        )
        self.tag = tag
        type(self).instances.append(self)

    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError

    def _retrieve(self, query_bundle):
        return _nodes(type(self).results)


class _CustomB(_Custom):
    instances = []


class _Spy(CompositeTraversalBasedRetriever):
    instances = []

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        type(self).instances.append(self)


@pytest.fixture(autouse=True)
def _offline():
    _Custom.instances, _Custom.results = [], [_result('only')]
    _CustomB.instances, _Spy.instances = [], []
    with patch(f'{_ENGINE_MODULE}.LLMCache', autospec=True), \
         patch(f'{_ENGINE_MODULE}.to_embedded_query', side_effect=lambda q, _model: q), \
         patch(f'{_ENGINE_MODULE}.CompositeTraversalBasedRetriever', _Spy), \
         patch(f'{_BASE_MODULE}.ChunkStoreFactory'), \
         patch.object(TraversalBasedBaseRetriever, '_init'), \
         patch(f'{_COMPOSITE_MODULE}.QueryDecomposition'):
        yield


def _engine(tenant_id=None, versioning=False, filter_config=None, retrievers=None, graph_store=None, vector_store=None):
    prompt_provider = MagicMock()
    prompt_provider.get_system_prompt.return_value = 'system'
    prompt_provider.get_user_prompt.return_value = 'user'
    return LexicalGraphQueryEngine.for_traversal_based_search(
        graph_store or DummyGraphStore(),
        vector_store or VectorStore(),
        tenant_id=tenant_id,
        retrievers=retrievers or [WeightedTraversalBasedRetriever(retriever=_Custom)],
        versioning=versioning,
        filter_config=filter_config,
        prompt_provider=prompt_provider,
    )


def _run(engine):
    return engine.retrieve(QueryBundle('q'))


def _ids(nodes):
    return sorted(n.metadata['result']['source']['sourceId'] for n in nodes)


def _as_of(mode, ts):
    return VersioningConfig(versioning_mode=mode, at_timestamp=ts)


# Versions: old 1..5, mid 6..20, current 1..UPPER (a source that was never replaced)
_VERSIONS = [
    _result('old', valid_from=1, valid_to=5),
    _result('mid', valid_from=6, valid_to=20),
    _result('current', valid_from=21, valid_to=TIMESTAMP_UPPER_BOUND),
]


class TestExplicitTimestamp:
    @pytest.mark.parametrize('ts, expected', [
        (3, ['old']),
        (6, ['mid']),        # valid_from <= ts: start is inclusive
        (19, ['mid']),
        (21, ['current']),
        (99, ['current']),
        (5, []),             # valid_to > ts: end is exclusive, and the next version starts at 6
        (20, []),
    ])
    def test_at_timestamp_end_to_end(self, ts, expected):
        _Custom.results = list(_VERSIONS)
        assert _ids(_run(_engine(versioning=_as_of(VersioningMode.AT_TIMESTAMP, ts)))) == expected

    def test_at_timestamp_filter_reaches_custom_retriever(self):
        _run(_engine(versioning=_as_of(VersioningMode.AT_TIMESTAMP, 10)))
        source_filters = _Custom.instances[0].filter_config.source_filters
        assert isinstance(source_filters, MetadataFilters)
        assert source_filters.condition == FilterCondition.AND
        assert [(f.key, f.value, f.operator) for f in source_filters.filters] == [
            (VALID_FROM, 10, FilterOperator.LTE),
            (VALID_TO, 10, FilterOperator.GT),
        ]

    def test_bare_timestamp_means_at_timestamp(self):
        # VersioningConfig(at_timestamp=n) with no mode is an as_of query
        _Custom.results = list(_VERSIONS)
        got = _ids(_run(_engine(versioning=VersioningConfig(at_timestamp=10))))
        assert got == ['mid']

    def test_before_timestamp(self):
        _Custom.results = list(_VERSIONS)
        got = _ids(_run(_engine(versioning=_as_of(VersioningMode.BEFORE_TIMESTAMP, 10))))
        assert got == ['old']  # valid_to < 10

    def test_on_or_after_timestamp(self):
        _Custom.results = list(_VERSIONS)
        got = _ids(_run(_engine(versioning=_as_of(VersioningMode.ON_OR_AFTER_TIMESTAMP, 6))))
        assert got == ['current', 'mid']  # valid_from >= 6

    def test_previous_keeps_only_replaced_versions(self):
        _Custom.results = list(_VERSIONS)
        got = _ids(_run(_engine(versioning=VersioningConfig(versioning_mode=VersioningMode.PREVIOUS))))
        assert got == ['mid', 'old']

    def test_current_mode_end_to_end(self):
        _Custom.results = list(_VERSIONS)
        assert _ids(_run(_engine(versioning=True))) == ['current']

    def test_at_timestamp_with_user_filter_needs_both(self):
        _Custom.results = [
            _result('hit', valid_from=1, valid_to=50, metadata={'colour': 'blue'}),
            _result('wrong_colour', valid_from=1, valid_to=50, metadata={'colour': 'red'}),
            _result('wrong_time', valid_from=60, valid_to=70, metadata={'colour': 'blue'}),
        ]
        user_filter = FilterConfig(MetadataFilter(key='colour', value='blue'))
        got = _ids(_run(_engine(versioning=_as_of(VersioningMode.AT_TIMESTAMP, 10), filter_config=user_filter)))
        assert got == ['hit']

    def test_user_filter_object_is_not_mutated(self):
        user_filter = FilterConfig(MetadataFilter(key='colour', value='blue'))
        before = user_filter.source_filters
        _run(_engine(versioning=True, filter_config=user_filter))
        assert user_filter.source_filters is before
        assert [f.key for f in before.filters] == ['colour']

    def test_default_versioning_comes_from_global_config(self):
        # versioning=None falls back to GraphRAGConfig.enable_versioning
        _Custom.results = list(_VERSIONS)
        with patch.object(GraphRAGConfig, '_enable_versioning', True):
            nodes = _run(_engine(versioning=None))
        assert _ids(nodes) == ['current']


class TestTenantIds:
    @pytest.mark.parametrize('tenant', ['a.b', '123', 'a' * 25, 'x', 'tenant.one.two'])
    def test_valid_unusual_tenant_ids_reach_custom_retriever(self, tenant):
        _run(_engine(tenant_id=tenant))
        built = _Custom.instances[0]
        assert built.graph_store.tenant_id.value == tenant
        assert built.vector_store.inner.tenant_id.value == tenant

    def test_default_tenant_name_is_the_default_tenant(self):
        _run(_engine(tenant_id='default_'))
        built = _Custom.instances[0]
        assert built.graph_store.tenant_id.is_default_tenant()
        assert built.vector_store.inner.tenant_id.is_default_tenant()

    @pytest.mark.parametrize('tenant', ['T1', 'a_b', '.a', 'a.', 'a' * 26, 'a b', 'a-b', "a'b", 'a;b'])
    def test_invalid_tenant_ids_fail_when_engine_is_built(self, tenant):
        # Fails loudly before any retriever is built: no custom retriever ever sees a bad tenant
        with pytest.raises(ValueError, match='Invalid TenantId'):
            _engine(tenant_id=tenant)
        assert _Custom.instances == []

    def test_many_tenants_never_share_stores(self):
        tenants = ['t1', 't2', 'a.b', '123']
        for t in tenants:
            _run(_engine(tenant_id=t))
        seen = [i.graph_store.tenant_id.value for i in _Custom.instances]
        assert seen == tenants
        assert len({id(i.graph_store) for i in _Custom.instances}) == len(tenants)

    def test_one_engine_keeps_its_tenant_across_queries(self):
        engine = _engine(tenant_id='t1')
        _run(engine)
        _run(engine)
        assert [i.graph_store.tenant_id.value for i in _Custom.instances] == ['t1'] * len(_Custom.instances)
        assert len(_Custom.instances) == 2  # one composite, so one custom retriever, per query


class TestBuiltInBesideCustom:
    @pytest.fixture
    def built_in_seen(self):
        seen = []

        def fake_retrieve(self, query_bundle):
            seen.append(self)
            return _nodes([_result('builtin', valid_from=1, valid_to=5), _result('builtin_current')])

        with patch.object(ChunkBasedSearch, '_retrieve', fake_retrieve):
            yield seen

    def _both(self):
        return [
            WeightedTraversalBasedRetriever(retriever=ChunkBasedSearch),
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'tag': 'mine'}),
        ]

    def test_both_get_the_same_tenant_stores_and_filter(self, built_in_seen):
        _Custom.results = [_result('custom_current')]
        _run(_engine(tenant_id='t1', versioning=True, retrievers=self._both()))
        built_in, custom = built_in_seen[0], _Custom.instances[0]
        assert isinstance(built_in.graph_store, MultiTenantGraphStore)
        assert built_in.graph_store.tenant_id.value == 't1'
        assert custom.graph_store.tenant_id.value == 't1'
        assert built_in.graph_store is custom.graph_store
        assert built_in.vector_store is custom.vector_store
        assert isinstance(custom.vector_store, ReadOnlyVectorStore)
        assert isinstance(custom.vector_store.inner, MultiTenantVectorStore)
        assert built_in.filter_config is custom.filter_config
        assert built_in.entity_contexts is custom.entity_contexts
        assert custom.tag == 'mine'

    def test_version_filter_applies_to_both_results(self, built_in_seen):
        _Custom.results = [_result('custom_current'), _result('custom_old', valid_from=1, valid_to=5)]
        nodes = _run(_engine(versioning=True, retrievers=self._both()))
        assert _ids(nodes) == ['builtin_current', 'custom_current']

    def test_without_versioning_all_four_come_back(self, built_in_seen):
        _Custom.results = [_result('custom_current'), _result('custom_old', valid_from=1, valid_to=5)]
        nodes = _run(_engine(versioning=False, retrievers=self._both()))
        assert _ids(nodes) == ['builtin', 'builtin_current', 'custom_current', 'custom_old']

    def test_custom_kwargs_do_not_leak_to_built_in(self, built_in_seen):
        _run(_engine(retrievers=self._both()))
        assert not hasattr(built_in_seen[0], 'tag')

    def test_two_custom_classes_share_objects_but_not_kwargs(self):
        retrievers = [
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'tag': 'a'}),
            WeightedTraversalBasedRetriever(retriever=_CustomB, retriever_kwargs={'tag': 'b'}),
        ]
        _Custom.results = []
        _run(_engine(tenant_id='t1', versioning=True, retrievers=retrievers))
        first, second = _Custom.instances[0], _CustomB.instances[0]
        assert (first.tag, second.tag) == ('a', 'b')
        assert first.graph_store is second.graph_store
        assert first.filter_config is second.filter_config
        assert first.entity_contexts is second.entity_contexts
        assert first.graph_store.tenant_id.value == 't1'

    def test_reserved_kwarg_is_refused_before_any_retriever_is_built(self):
        retrievers = [
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'tag': 'ok'}),
            WeightedTraversalBasedRetriever(retriever=_CustomB, retriever_kwargs={'graph_store': object()}),
        ]
        with pytest.raises(ValueError, match='graph_store'):
            _run(_engine(retrievers=retrievers))
        assert _Custom.instances == [] and _CustomB.instances == []
