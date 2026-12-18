# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tenant and versioning reach a class-form custom retriever, built through
LexicalGraphQueryEngine.for_traversal_based_search: tenant stores and ids, filter_config
propagation, version filtering of a custom retriever's results, and built-in and custom
retrievers side by side (unit only, no AWS)."""

import gc
from typing import List
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.bridge.pydantic import Field, PrivateAttr
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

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
from graphrag_toolkit.lexical_graph.storage.vector.dummy_vector_index import DummyVectorIndex
from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import MultiTenantVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.read_only_vector_store import ReadOnlyVectorStore
from graphrag_toolkit.lexical_graph.storage.vector import vector_store as vector_store_module
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore
from graphrag_toolkit.lexical_graph.versioning import (
    TIMESTAMP_UPPER_BOUND,
    VALID_TO,
    VersioningConfig,
    VersioningMode,
)

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_ENGINE_MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_query_engine'
_VERSION_FILTER = (VALID_TO, TIMESTAMP_UPPER_BOUND, FilterOperator.EQ)
_USER_FILTER = ('colour', 'blue', FilterOperator.EQ)


def _result(source_id, valid_from=1, valid_to=TIMESTAMP_UPPER_BOUND, metadata=None):
    # A real SearchResult payload, as a built-in retriever would return it
    return SearchResult(
        source=Source(
            sourceId=source_id,
            metadata=metadata or {},
            versioning=Versioning(valid_from=valid_from, valid_to=valid_to),
        ),
        topics=[Topic(topic='t', topicId=f't-{source_id}', statements=[Statement(statement='s', statementId=f's-{source_id}')])],
    )


class _RecordingGraphStore(DummyGraphStore):
    """Real graph store that records the queries reaching it (after any tenant rewrite)."""

    queries: List[str] = Field(default_factory=list)

    def execute_query_with_retry(self, query, parameters, **kwargs):
        self.queries.append(query)
        return []


class _Custom(TraversalBasedBaseRetriever):
    """Real TraversalBasedBaseRetriever subclass that records its constructor arguments."""

    instances = []
    results = []  # SearchResults every instance returns

    def __init__(self, graph_store, vector_store, filter_config=None, entity_contexts=None, my_opt=None, **kwargs):
        super().__init__(
            graph_store=graph_store,
            vector_store=vector_store,
            filter_config=filter_config,
            entity_contexts=entity_contexts,
            **kwargs
        )
        self.my_opt = my_opt
        type(self).instances.append(self)

    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError

    def _retrieve(self, query_bundle):
        return [NodeWithScore(node=TextNode(text=r.model_dump_json()), score=1.0) for r in type(self).results]


class _CustomB(_Custom):
    """A second custom class, with its own list of instances."""

    instances = []


class _Spy(CompositeTraversalBasedRetriever):
    """Records the composites the engine builds, so tests can compare their objects."""

    instances = []

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        type(self).instances.append(self)


@pytest.fixture(autouse=True)
def _offline():
    # Patch only the AWS-backed parts around the engine: LLM, embeddings, chunk store, keyword/entity lookup
    _Custom.instances, _Custom.results, _Spy.instances = [], [_result('only')], []
    _CustomB.instances = []
    # The LLM and embedding model are set so the engine never builds a Bedrock client,
    # which needs an AWS region (CI has none)
    with patch(f'{_ENGINE_MODULE}.LLMCache', autospec=True), \
         patch.object(GraphRAGConfig, '_response_llm', MagicMock()), \
         patch.object(GraphRAGConfig, '_embed_model', MagicMock()), \
         patch(f'{_ENGINE_MODULE}.to_embedded_query', side_effect=lambda q, _model: q), \
         patch(f'{_ENGINE_MODULE}.CompositeTraversalBasedRetriever', _Spy), \
         patch(f'{_BASE_MODULE}.ChunkStoreFactory'), \
         patch.object(TraversalBasedBaseRetriever, '_init'), \
         patch('graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'):
        yield


def _engine(tenant_id=None, versioning=False, filter_config=None, graph_store=None, vector_store=None, retrievers=None):
    prompt_provider = MagicMock()
    prompt_provider.get_system_prompt.return_value = 'system'
    prompt_provider.get_user_prompt.return_value = 'user'
    return LexicalGraphQueryEngine.for_traversal_based_search(
        graph_store or DummyGraphStore(),
        vector_store or VectorStore(),
        tenant_id=tenant_id,
        retrievers=retrievers or [WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 3})],
        versioning=versioning,
        filter_config=filter_config,
        prompt_provider=prompt_provider,
    )


def _run(engine):
    return engine.retrieve(QueryBundle('q'))


def _ids(nodes):
    return sorted(n.metadata['result']['source']['sourceId'] for n in nodes)


def _leaves(filters):
    """Flatten (nested) MetadataFilters into (key, value, operator) tuples."""
    if filters is None:
        return []
    out = []
    for f in filters.filters:
        out.extend(_leaves(f) if isinstance(f, MetadataFilters) else [(f.key, f.value, f.operator)])
    return out


class _CountingIndex(DummyVectorIndex):
    """Index that counts how many clients and create calls it makes."""
    _client: object = PrivateAttr(default=None)
    initialized: bool = False
    created: list = []

    @property
    def client(self):
        if self._client is None:
            self._client = object()
            if not self.initialized:
                self.created.append(self.underlying_index_name())
                self.initialized = True
        return self._client


class TestTenantStores:
    def test_tenant_stores_are_wrapped_around_factory_stores(self):
        graph_store, vector_store = DummyGraphStore(), VectorStore()
        _run(_engine(tenant_id='t1', graph_store=graph_store, vector_store=vector_store))

        built = _Custom.instances[0]
        assert isinstance(built.graph_store, MultiTenantGraphStore)
        assert built.graph_store.tenant_id.value == 't1'
        assert built.graph_store.inner is graph_store

        assert isinstance(built.vector_store, ReadOnlyVectorStore)
        assert isinstance(built.vector_store.inner, MultiTenantVectorStore)
        assert built.vector_store.inner.tenant_id.value == 't1'
        assert built.vector_store.inner.inner is vector_store

    def test_default_tenant_is_still_wrapped_with_default_tenant_id(self):
        # wrap() always wraps; there is no unwrapped store for the default tenant
        graph_store, vector_store = DummyGraphStore(), VectorStore()
        _run(_engine(graph_store=graph_store, vector_store=vector_store))

        built = _Custom.instances[0]
        assert isinstance(built.graph_store, MultiTenantGraphStore)
        assert built.graph_store.tenant_id.is_default_tenant()
        assert built.graph_store.inner is graph_store
        assert isinstance(built.vector_store.inner, MultiTenantVectorStore)
        assert built.vector_store.inner.tenant_id.is_default_tenant()
        assert built.vector_store.inner.inner is vector_store

    def test_two_tenants_each_get_their_own_stores(self):
        engine_1, engine_2 = _engine(tenant_id='t1'), _engine(tenant_id='t2')
        _run(engine_1)
        _run(engine_2)

        first, second = _Custom.instances
        assert first.graph_store.tenant_id.value == 't1'
        assert second.graph_store.tenant_id.value == 't2'
        assert first.vector_store.inner.tenant_id.value == 't1'
        assert second.vector_store.inner.tenant_id.value == 't2'
        assert first.graph_store is not second.graph_store
        assert first.vector_store is not second.vector_store

    def test_two_tenants_over_one_vector_store_each_see_their_own_tenant(self):
        shared = VectorStore(indexes={'chunk': DummyVectorIndex(index_name='chunk')})
        _run(_engine(tenant_id='t1', vector_store=shared))
        _run(_engine(tenant_id='t2', vector_store=shared))

        first, second = _Custom.instances
        index_1 = first.vector_store.get_index('chunk')
        index_2 = second.vector_store.get_index('chunk')
        assert index_1.tenant_id.value == 't1'
        assert index_2.tenant_id.value == 't2'
        assert index_1.writeable is False and index_2.writeable is False
        assert shared.get_index('chunk').tenant_id.is_default_tenant()
        assert shared.get_index('chunk').writeable is True

    @pytest.mark.parametrize('tenant', [None, 't1'])
    def test_engines_over_one_store_share_one_client_and_one_create(self, tenant):
        index = _CountingIndex(index_name='chunk', created=[])
        shared = VectorStore(indexes={'chunk': index})
        for _ in range(5):
            _run(_engine(tenant_id=tenant, vector_store=shared))
        clients = [b.vector_store.get_index('chunk').client for b in _Custom.instances]
        assert len(clients) == 5
        assert all(c is clients[0] for c in clients)
        assert len(index.created) == 1

    def test_tenant_copies_are_released_when_their_engines_are(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 0)  # weak sharing only
        index = _CountingIndex(index_name='chunk', created=[])
        shared = VectorStore(indexes={'chunk': index})
        engines = [_engine(tenant_id=t, vector_store=shared) for t in ('t1', 't2')]
        for engine in engines:
            _run(engine)
        for built in _Custom.instances:
            built.vector_store.get_index('chunk').client
        assert len(shared._derived_indexes) == 4  # tenant copy and read-only copy, for two tenants
        del engines, engine, built
        _Custom.instances.clear()
        _Spy.instances.clear()
        gc.collect()
        assert len(shared._derived_indexes) == 0

    @pytest.mark.parametrize('tenant', [None, 't1'])
    def test_engines_built_one_after_another_share_one_client_and_one_create(self, tenant):
        index = _CountingIndex(index_name='chunk', created=[])
        shared = VectorStore(indexes={'chunk': index})
        clients = []
        for _ in range(5):
            _run(_engine(tenant_id=tenant, vector_store=shared))
            clients.append(_Custom.instances[-1].vector_store.get_index('chunk').client)
            _Custom.instances.clear()
            _Spy.instances.clear()
            gc.collect()
        assert all(c is clients[0] for c in clients)
        assert len(index.created) == 1

    def test_engines_of_two_tenants_over_one_store_do_not_share_clients(self):
        index = _CountingIndex(index_name='chunk', created=[])
        shared = VectorStore(indexes={'chunk': index})
        for tenant in ('t1', 't2', 't1', 't2'):
            _run(_engine(tenant_id=tenant, vector_store=shared))
        indexes = [b.vector_store.get_index('chunk') for b in _Custom.instances]
        assert len({id(i.client) for i in indexes}) == 2
        assert len(set(index.created)) == 2 and len(index.created) == 2
        assert [i.tenant_id.value for i in indexes] == ['t1', 't2', 't1', 't2']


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
        # Fails before any retriever is built: a custom retriever never sees a bad tenant
        with pytest.raises(ValueError, match='Invalid TenantId'):
            _engine(tenant_id=tenant)
        assert _Custom.instances == []

    def test_one_engine_keeps_its_tenant_across_queries(self):
        engine = _engine(tenant_id='t1')
        _run(engine)
        _run(engine)
        # one composite, so one custom retriever, per query
        assert [i.graph_store.tenant_id.value for i in _Custom.instances] == ['t1', 't1']


class TestTenantQueryRewrite:
    _QUERY = 'MATCH (n:`__Entity__`) RETURN n'

    @pytest.mark.parametrize('tenant_id, expected', [
        ('t1', 'MATCH (n:`__Entity__t1__`) RETURN n'),
        ('t2', 'MATCH (n:`__Entity__t2__`) RETURN n'),
        (None, _QUERY),
    ])
    def test_query_from_custom_retriever_is_scoped_to_its_tenant(self, tenant_id, expected):
        inner = _RecordingGraphStore()
        _run(_engine(tenant_id=tenant_id, graph_store=inner))

        _Custom.instances[0].graph_store.execute_query_with_retry(self._QUERY, {})
        assert inner.queries == [expected]


class TestFilterConfig:
    def test_versioning_on_adds_current_version_filter(self):
        _run(_engine(versioning=True))
        assert _leaves(_Custom.instances[0].filter_config.source_filters) == [_VERSION_FILTER]

    def test_versioning_off_adds_no_version_filter(self):
        _run(_engine(versioning=False))
        assert _Custom.instances[0].filter_config.source_filters is None

    def test_user_filter_kept_next_to_version_filter(self):
        user_filter = FilterConfig(MetadataFilter(key='colour', value='blue'))
        _run(_engine(versioning=True, filter_config=user_filter))

        leaves = _leaves(_Custom.instances[0].filter_config.source_filters)
        assert _VERSION_FILTER in leaves
        assert _USER_FILTER in leaves

    def test_user_filter_kept_when_versioning_off(self):
        user_filter = FilterConfig(MetadataFilter(key='colour', value='blue'))
        _run(_engine(versioning=False, filter_config=user_filter))
        assert _leaves(_Custom.instances[0].filter_config.source_filters) == [_USER_FILTER]

    def test_versioning_config_object_is_applied(self):
        _run(_engine(versioning=VersioningConfig(versioning_mode=VersioningMode.PREVIOUS)))
        assert _leaves(_Custom.instances[0].filter_config.source_filters) == [
            (VALID_TO, TIMESTAMP_UPPER_BOUND, FilterOperator.LT)
        ]


    def test_user_filter_object_is_not_mutated(self):
        user_filter = FilterConfig(MetadataFilter(key='colour', value='blue'))
        before = user_filter.source_filters
        _run(_engine(versioning=True, filter_config=user_filter))
        assert user_filter.source_filters is before
        assert [f.key for f in before.filters] == ['colour']

    def test_default_versioning_comes_from_global_config(self):
        # versioning=None falls back to GraphRAGConfig.enable_versioning
        with patch.object(GraphRAGConfig, '_enable_versioning', True):
            _run(_engine(versioning=None))
        assert _leaves(_Custom.instances[0].filter_config.source_filters) == [_VERSION_FILTER]


class TestSharedObjectsAndKwargs:
    def test_entity_contexts_is_the_composites_object(self):
        _run(_engine())
        composite, built = _Spy.instances[0], _Custom.instances[0]
        assert built.entity_contexts is composite.entity_contexts

    def test_custom_gets_composite_stores_and_filter_config(self):
        _run(_engine(tenant_id='t1', versioning=True))
        composite, built = _Spy.instances[0], _Custom.instances[0]
        assert built.graph_store is composite.graph_store
        assert built.vector_store is composite.vector_store
        assert built.filter_config is composite.filter_config

    def test_retriever_kwargs_arrive_with_everything_else(self):
        _run(_engine(tenant_id='t1', versioning=True))
        built = _Custom.instances[0]
        assert built.my_opt == 3
        assert built.graph_store.tenant_id.value == 't1'
        assert _leaves(built.filter_config.source_filters) == [_VERSION_FILTER]
        assert built.entity_contexts is _Spy.instances[0].entity_contexts


# Source versions as the version writer produces them: each older version's valid_to is the next
# version's valid_from, and the newest has no end (TIMESTAMP_UPPER_BOUND).
_VERSIONS = [
    _result('old', valid_from=1, valid_to=6),
    _result('mid', valid_from=6, valid_to=21),
    _result('current', valid_from=21, valid_to=TIMESTAMP_UPPER_BOUND),
]


def _version_config(mode, timestamp=None):
    return VersioningConfig(versioning_mode=mode, at_timestamp=timestamp)


class TestEngineFiltersCustomResultsByVersion:
    """The custom retriever here returns every version whatever filter_config it was given
    (_Custom ignores it). These tests show the engine still filters the results by version
    (FilterByMetadata runs in the composite), so a custom retriever needs no filtering code
    of its own. That filter_config reaches the custom retriever is covered by TestFilterConfig,
    and how each mode builds its filter by tests/unit/test_versioning.py."""

    @pytest.mark.parametrize('versioning, expected', [
        (False, ['current', 'mid', 'old']),
        (True, ['current']),
        (VersioningConfig(versioning_mode=VersioningMode.PREVIOUS), ['mid', 'old']),
        (_version_config(VersioningMode.AT_TIMESTAMP, 3), ['old']),
        (_version_config(VersioningMode.AT_TIMESTAMP, 6), ['mid']),    # valid_from <= ts: start is inclusive
        (_version_config(VersioningMode.AT_TIMESTAMP, 20), ['mid']),
        (_version_config(VersioningMode.AT_TIMESTAMP, 21), ['current']),  # valid_to > ts: end is exclusive
        (_version_config(VersioningMode.AT_TIMESTAMP, 99), ['current']),
        (_version_config(VersioningMode.BEFORE_TIMESTAMP, 10), ['old']),  # valid_to < ts
        (_version_config(VersioningMode.ON_OR_AFTER_TIMESTAMP, 6), ['current', 'mid']),  # valid_from >= ts
    ])
    def test_engine_keeps_only_results_in_the_requested_version(self, versioning, expected):
        _Custom.results = list(_VERSIONS)
        assert _ids(_run(_engine(versioning=versioning))) == expected

    def test_default_versioning_from_global_config_filters_results(self):
        _Custom.results = list(_VERSIONS)
        with patch.object(GraphRAGConfig, '_enable_versioning', True):
            nodes = _run(_engine(versioning=None))
        assert _ids(nodes) == ['current']

    def test_version_filter_and_user_filter_must_both_match(self):
        _Custom.results = [
            _result('hit', valid_from=1, valid_to=50, metadata={'colour': 'blue'}),
            _result('wrong_colour', valid_from=1, valid_to=50, metadata={'colour': 'red'}),
            _result('wrong_time', valid_from=60, valid_to=70, metadata={'colour': 'blue'}),
        ]
        user_filter = FilterConfig(MetadataFilter(key='colour', value='blue'))
        engine = _engine(versioning=_version_config(VersioningMode.AT_TIMESTAMP, 10), filter_config=user_filter)
        assert _ids(_run(engine)) == ['hit']


class TestBuiltInBesideCustom:
    @pytest.fixture
    def built_in_seen(self):
        seen = []

        def fake_retrieve(self, query_bundle):
            seen.append(self)
            return [
                NodeWithScore(node=TextNode(text=r.model_dump_json()), score=1.0)
                for r in (_result('builtin', valid_from=1, valid_to=5), _result('builtin_current'))
            ]

        with patch.object(ChunkBasedSearch, '_retrieve', fake_retrieve):
            yield seen

    @staticmethod
    def _both():
        return [
            WeightedTraversalBasedRetriever(retriever=ChunkBasedSearch),
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 'mine'}),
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
        assert built_in.filter_config is custom.filter_config
        assert built_in.entity_contexts is custom.entity_contexts
        assert custom.my_opt == 'mine'

    def test_version_filter_applies_to_both_retrievers_results(self, built_in_seen):
        _Custom.results = [_result('custom_current'), _result('custom_old', valid_from=1, valid_to=5)]
        nodes = _run(_engine(versioning=True, retrievers=self._both()))
        assert _ids(nodes) == ['builtin_current', 'custom_current']

    def test_without_versioning_all_results_come_back(self, built_in_seen):
        _Custom.results = [_result('custom_current'), _result('custom_old', valid_from=1, valid_to=5)]
        nodes = _run(_engine(versioning=False, retrievers=self._both()))
        assert _ids(nodes) == ['builtin', 'builtin_current', 'custom_current', 'custom_old']

    def test_custom_kwargs_do_not_reach_the_built_in(self, built_in_seen):
        # The built-in drops unknown kwargs, so record what its constructor receives
        built_with = []
        original_init = ChunkBasedSearch.__init__

        def spy_init(self, *args, **kwargs):
            built_with.append(kwargs)
            original_init(self, *args, **kwargs)

        with patch.object(ChunkBasedSearch, '__init__', spy_init):
            _run(_engine(retrievers=self._both()))
        assert len(built_with) == 1
        assert 'my_opt' not in built_with[0]

    def test_two_custom_classes_share_objects_but_not_kwargs(self):
        retrievers = [
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 'a'}),
            WeightedTraversalBasedRetriever(retriever=_CustomB, retriever_kwargs={'my_opt': 'b'}),
        ]
        _Custom.results = []  # both classes read this list; empty avoids merging duplicate results
        _run(_engine(tenant_id='t1', versioning=True, retrievers=retrievers))
        first, second = _Custom.instances[0], _CustomB.instances[0]
        assert (first.my_opt, second.my_opt) == ('a', 'b')
        assert first.graph_store is second.graph_store
        assert first.filter_config is second.filter_config
        assert first.entity_contexts is second.entity_contexts
        assert first.graph_store.tenant_id.value == 't1'

    def test_reserved_kwarg_in_a_later_entry_raises_when_the_entry_is_built(self):
        # The clash is found at construction, so no engine and no retriever exist yet
        with pytest.raises(ValueError, match='graph_store'):
            WeightedTraversalBasedRetriever(retriever=_CustomB, retriever_kwargs={'graph_store': object()})
        assert _Custom.instances == [] and _CustomB.instances == []
