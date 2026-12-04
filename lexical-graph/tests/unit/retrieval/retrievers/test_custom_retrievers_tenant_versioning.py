# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tenant and versioning reach a class-form custom retriever, built through
LexicalGraphQueryEngine.for_traversal_based_search (unit only, no AWS)."""

from typing import List
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.bridge.pydantic import Field
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

from graphrag_toolkit.lexical_graph.lexical_graph_query_engine import LexicalGraphQueryEngine
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import SearchResult, Source, Statement, Topic, Versioning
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
    VALID_TO,
    VersioningConfig,
    VersioningMode,
)

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_ENGINE_MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_query_engine'
_VERSION_FILTER = (VALID_TO, TIMESTAMP_UPPER_BOUND, FilterOperator.EQ)
_USER_FILTER = ('colour', 'blue', FilterOperator.EQ)


def _result(source_id, versioning=None):
    # A real SearchResult payload, as a built-in retriever would return it
    return SearchResult(
        source=Source(sourceId=source_id, metadata={}, versioning=versioning or Versioning()),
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
    with patch(f'{_ENGINE_MODULE}.LLMCache', autospec=True), \
         patch(f'{_ENGINE_MODULE}.to_embedded_query', side_effect=lambda q, _model: q), \
         patch(f'{_ENGINE_MODULE}.CompositeTraversalBasedRetriever', _Spy), \
         patch(f'{_BASE_MODULE}.ChunkStoreFactory'), \
         patch.object(TraversalBasedBaseRetriever, '_init'), \
         patch('graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'):
        yield


def _engine(tenant_id=None, versioning=False, filter_config=None, graph_store=None, vector_store=None):
    prompt_provider = MagicMock()
    prompt_provider.get_system_prompt.return_value = 'system'
    prompt_provider.get_user_prompt.return_value = 'user'
    return LexicalGraphQueryEngine.for_traversal_based_search(
        graph_store or DummyGraphStore(),
        vector_store or VectorStore(),
        tenant_id=tenant_id,
        retrievers=[WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 3})],
        versioning=versioning,
        filter_config=filter_config,
        prompt_provider=prompt_provider,
    )


def _run(engine):
    return engine.retrieve(QueryBundle('q'))


def _leaves(filters):
    """Flatten (nested) MetadataFilters into (key, value, operator) tuples."""
    if filters is None:
        return []
    out = []
    for f in filters.filters:
        out.extend(_leaves(f) if isinstance(f, MetadataFilters) else [(f.key, f.value, f.operator)])
    return out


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


class TestVersionFilteringEndToEnd:
    @staticmethod
    def _source_ids(nodes):
        return [n.metadata['result']['source']['sourceId'] for n in nodes]

    @pytest.fixture
    def two_versions(self):
        _Custom.results = [
            _result('current', Versioning(valid_from=1, valid_to=TIMESTAMP_UPPER_BOUND)),
            _result('old', Versioning(valid_from=1, valid_to=5)),
        ]

    def test_versioning_on_keeps_only_current_result(self, two_versions):
        nodes = _run(_engine(versioning=True))
        assert self._source_ids(nodes) == ['current']

    def test_versioning_off_keeps_both_results(self, two_versions):
        nodes = _run(_engine(versioning=False))
        assert sorted(self._source_ids(nodes)) == ['current', 'old']
