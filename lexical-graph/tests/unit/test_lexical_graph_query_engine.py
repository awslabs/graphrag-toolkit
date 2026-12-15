# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for lexical_graph_query_engine.py module.

This module tests query execution and retrieval operations, and the warnings for retriever
instances given to for_traversal_based_search.
"""

import warnings
from unittest.mock import MagicMock, Mock, patch

import pytest
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import SearchResult, Source, Statement, Topic, Versioning
from graphrag_toolkit.lexical_graph.retrieval.retrievers import ExternalRetrieverAdapter
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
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
from graphrag_toolkit.lexical_graph.tenant_id import TenantId
from graphrag_toolkit.lexical_graph.lexical_graph_query_engine import LexicalGraphQueryEngine


class TestLexicalGraphQueryEngineErrorHandling:
    """Tests for error handling."""

    def test_query_engine_initialization_error(self):
        """Verify error handling during initialization."""
        with patch('graphrag_toolkit.lexical_graph.lexical_graph_query_engine.GraphStoreFactory') as mock_factory, \
             patch('graphrag_toolkit.lexical_graph.lexical_graph_query_engine.VectorStoreFactory'):

            # Simulate factory error before MultiTenantGraphStore.wrap is reached
            mock_factory.for_graph_store.side_effect = ValueError("Invalid graph store")

            with pytest.raises(ValueError, match="Invalid graph store"):
                LexicalGraphQueryEngine(
                    graph_store="invalid",
                    vector_store=Mock()
                )


class TestLexicalGraphQueryEngine:

    def test_init_invokes_graph_store_init_hook(self):
        graph_store = Mock()
        vector_store = Mock()
        prompt_provider = Mock()
        prompt_provider.get_system_prompt.return_value = "system"
        prompt_provider.get_user_prompt.return_value = "user"

        with (
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.GraphStoreFactory.for_graph_store",
                return_value=graph_store,
            ),
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.MultiTenantGraphStore.wrap",
                return_value=graph_store,
            ),
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.VectorStoreFactory.for_vector_store",
                return_value=vector_store,
            ),
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.MultiTenantVectorStore.wrap",
                return_value=vector_store,
            ),
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.ReadOnlyVectorStore.wrap",
                return_value=vector_store,
            ),
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.LLMCache",
                autospec=True,
            ),
            patch(
                "graphrag_toolkit.lexical_graph.lexical_graph_query_engine.ChatPromptTemplate",
                autospec=True,
            ),
        ):
            LexicalGraphQueryEngine(
                graph_store="dummy://",
                vector_store="dummy://",
                retriever=Mock(),
                prompt_provider=prompt_provider,
            )

        graph_store.init.assert_called_once_with()


_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_ENGINE_MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_query_engine'
_PREFIX = 'Retriever instance'
_T1 = TenantId('t1')
_FILTER = MetadataFilters(filters=[MetadataFilter(key='colour', value='blue', operator=FilterOperator.EQ)])


class _Graph(TraversalBasedBaseRetriever):
    """Real traversal retriever that returns one built-in-shaped SearchResult."""

    def __init__(self, graph_store, vector_store, filter_config=None, entity_contexts=None, **kwargs):
        super().__init__(graph_store=graph_store, vector_store=vector_store, filter_config=filter_config,
                         entity_contexts=entity_contexts, **kwargs)

    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError

    def _retrieve(self, query_bundle):
        result = SearchResult(
            source=Source(sourceId='doc', metadata={}, versioning=Versioning()),
            topics=[Topic(topic='t', topicId='t1', statements=[Statement(statement='s', score=1.0)])],
        )
        return [NodeWithScore(node=TextNode(text=result.model_dump_json()), score=1.0)]


class _Plain(BaseRetriever):
    def _retrieve(self, query_bundle):
        return []


@pytest.fixture
def _offline():
    # Used by the retriever instance tests below. The LLM and embedding model are set so the engine never builds a Bedrock client,
    # which needs an AWS region (CI has none)
    with patch(f'{_ENGINE_MODULE}.LLMCache', autospec=True), \
         patch.object(GraphRAGConfig, '_response_llm', MagicMock()), \
         patch.object(GraphRAGConfig, '_embed_model', MagicMock()), \
         patch(f'{_ENGINE_MODULE}.to_embedded_query', side_effect=lambda q, _model: q), \
         patch(f'{_BASE_MODULE}.ChunkStoreFactory'), \
         patch.object(TraversalBasedBaseRetriever, '_init'), \
         patch('graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'):
        yield


def _instance(filter_config=None, tenant=None, graph_tenant=None, vector_tenant=None, **kwargs):
    """A _Graph built by hand. graph_tenant / vector_tenant wrap that store for a tenant."""
    graph_store, vector_store = DummyGraphStore(), VectorStore()
    if graph_tenant:
        graph_store = MultiTenantGraphStore.wrap(graph_store, graph_tenant)
    if vector_tenant:
        vector_store = ReadOnlyVectorStore.wrap(MultiTenantVectorStore.wrap(vector_store, vector_tenant))
    return _Graph(graph_store, vector_store, filter_config=filter_config or FilterConfig(), **kwargs)


def _build(retrievers, tenant_id=None, versioning=False, filter_config=None):
    """Build the engine; return (engine, instance warnings, filename of the first warning)."""
    prompt_provider = MagicMock()
    prompt_provider.get_system_prompt.return_value = 'system'
    prompt_provider.get_user_prompt.return_value = 'user'
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        engine = LexicalGraphQueryEngine.for_traversal_based_search(
            DummyGraphStore(), VectorStore(), tenant_id=tenant_id, retrievers=retrievers,
            versioning=versioning, filter_config=filter_config, prompt_provider=prompt_provider)
    ours = [w for w in caught if issubclass(w.category, UserWarning) and str(w.message).startswith(_PREFIX)]
    return engine, ours


def _warned(retrievers, **kwargs):
    return [str(w.message) for w in _build(retrievers, **kwargs)[1]]


@pytest.mark.parametrize('entry', [
    _Graph,
    WeightedTraversalBasedRetriever(retriever=_Graph, weight=2.0),
    WeightedTraversalBasedRetriever(retriever=_Graph, retriever_kwargs={'x': 1}),
])
@pytest.mark.usefixtures('_offline')
def test_class_form_never_warns(entry):
    assert _warned([entry], tenant_id='t1', versioning=True) == []


@pytest.mark.usefixtures('_offline')
def test_default_tenant_raw_stores_same_filter_does_not_warn():
    assert _warned([_instance()]) == []


@pytest.mark.usefixtures('_offline')
def test_other_tenant_raw_stores_warns_once_at_the_callers_line():
    _, caught = _build([_instance()], tenant_id='t1')
    assert len(caught) == 1
    message = str(caught[0].message)
    assert message.startswith('Retriever instance _Graph is used as is: ')
    assert "not tenant-scoped for tenant 't1'" in message
    assert 'Pass the class instead: WeightedTraversalBasedRetriever(retriever=_Graph' in message
    assert caught[0].filename == __file__


@pytest.mark.usefixtures('_offline')
class TestHandWrapped:
    def test_wrapped_for_the_same_tenant_does_not_warn(self):
        assert _warned([_instance(graph_tenant=_T1, vector_tenant=_T1)], tenant_id='t1') == []

    def test_wrapped_for_another_tenant_warns(self):
        other = TenantId('t2')
        assert len(_warned([_instance(graph_tenant=other, vector_tenant=other)], tenant_id='t1')) == 1

    def test_graph_for_another_tenant_vector_for_the_right_one_warns(self):
        assert len(_warned([_instance(graph_tenant=TenantId('t2'), vector_tenant=_T1)], tenant_id='t1')) == 1

    def test_vector_for_another_tenant_graph_for_the_right_one_warns(self):
        assert len(_warned([_instance(graph_tenant=_T1, vector_tenant=TenantId('t2'))], tenant_id='t1')) == 1

    def test_only_the_vector_store_wrapped_warns(self):
        assert len(_warned([_instance(vector_tenant=_T1)], tenant_id='t1')) == 1

    def test_only_the_graph_store_wrapped_warns(self):
        assert len(_warned([_instance(graph_tenant=_T1)], tenant_id='t1')) == 1


_T2 = TenantId('t2')


@pytest.mark.parametrize('engine_tenant, instance_tenant, warns', [
    (None, None, False),
    (None, _T2, True),
    ('t1', None, True),
    ('t1', _T1, False),
    ('t1', _T2, True),
])
@pytest.mark.usefixtures('_offline')
def test_wrapper_tenant_is_compared_with_the_engine_tenant(engine_tenant, instance_tenant, warns):
    instance = _instance(graph_tenant=instance_tenant, vector_tenant=instance_tenant)
    messages = _warned([instance], tenant_id=engine_tenant)
    assert len(messages) == (1 if warns else 0)


@pytest.mark.usefixtures('_offline')
def test_default_engine_with_an_instance_for_another_tenant_says_so():
    messages = _warned([_instance(graph_tenant=_T2, vector_tenant=_T2)])
    assert 'scoped to another tenant, not the default tenant' in messages[0]


@pytest.mark.usefixtures('_offline')
def test_default_tenant_wrapped_instance_in_a_default_engine_does_not_warn():
    default = TenantId()
    assert _warned([_instance(graph_tenant=default, vector_tenant=default)]) == []


@pytest.mark.usefixtures('_offline')
def test_versioning_on_warns_about_the_filter_even_for_the_default_tenant():
    messages = _warned([_instance()], versioning=True)
    assert len(messages) == 1
    assert 'filter_config is not the engine' in messages[0]
    assert 'tenant-scoped' not in messages[0]


@pytest.mark.usefixtures('_offline')
class TestFilter:
    def test_different_filter_warns(self):
        assert len(_warned([_instance()], filter_config=FilterConfig(source_filters=_FILTER))) == 1

    def test_equal_filter_in_a_separate_object_does_not_warn(self):
        engine_fc = FilterConfig(source_filters=_FILTER)
        instance_fc = FilterConfig(source_filters=_FILTER.model_copy(deep=True))
        assert instance_fc.source_filters is not engine_fc.source_filters
        assert _warned([_instance(filter_config=instance_fc)], filter_config=engine_fc) == []

    def test_same_object_does_not_warn(self):
        fc = FilterConfig(source_filters=_FILTER)
        assert _warned([_instance(filter_config=fc)], filter_config=fc) == []


@pytest.mark.usefixtures('_offline')
class TestNonTraversalInstances:
    @pytest.mark.parametrize('make', [lambda: _Plain(), lambda: ExternalRetrieverAdapter(_Plain())])
    def test_default_tenant_does_not_warn_even_with_versioning(self, make):
        assert _warned([make()], versioning=True) == []

    @pytest.mark.parametrize('make, name', [(lambda: _Plain(), '_Plain'),
                                            (lambda: ExternalRetrieverAdapter(_Plain()), 'ExternalRetrieverAdapter')])
    def test_other_tenant_warns_once_that_the_instance_must_scope_itself(self, make, name):
        messages = _warned([make()], tenant_id='acme', versioning=True)
        assert len(messages) == 1
        assert messages[0].startswith(f'Retriever instance {name}')
        assert "not tenant-scoped by the toolkit; it must scope itself to tenant 'acme'" in messages[0]
        assert 'filter_config' not in messages[0]

    def test_other_tenant_warning_shares_one_message_with_weight(self):
        messages = _warned([WeightedTraversalBasedRetriever(retriever=_Plain(), weight=2.0)], tenant_id='acme')
        assert len(messages) == 1
        assert 'must scope itself' in messages[0] and 'weight 2.0 is ignored' in messages[0]

    def test_other_tenant_warning_still_builds_the_engine_with_the_instance(self):
        adapter = ExternalRetrieverAdapter(_Plain())
        engine, caught = _build([adapter], tenant_id='acme')
        assert len(caught) == 1 and engine is not None

    def test_weight_warns_with_the_non_traversal_ending(self):
        messages = _warned([WeightedTraversalBasedRetriever(retriever=_Plain(), weight=2.0)])
        assert len(messages) == 1
        assert 'weight 2.0 is ignored' in messages[0]
        assert messages[0].endswith('Weight and retriever_kwargs apply only to retriever classes.')

    def test_weight_below_one_warns(self):
        messages = _warned([WeightedTraversalBasedRetriever(retriever=_Plain(), weight=0.5)])
        assert len(messages) == 1 and 'weight 0.5 is ignored' in messages[0]

    def test_kwargs_warn(self):
        messages = _warned([WeightedTraversalBasedRetriever(retriever=_Plain(), retriever_kwargs={'a': 1})])
        assert len(messages) == 1 and 'retriever_kwargs are ignored' in messages[0]


@pytest.mark.usefixtures('_offline')
def test_one_warning_per_instance_with_reasons_in_order():
    wr = WeightedTraversalBasedRetriever(retriever=_instance(), weight=3.0, retriever_kwargs={'a': 1})
    messages = _warned([wr], tenant_id='t1', versioning=True)
    assert len(messages) == 1
    m = messages[0]
    positions = [m.index(x) for x in ('tenant-scoped', 'filter_config', 'weight 3.0', 'retriever_kwargs')]
    assert positions == sorted(positions)


@pytest.mark.usefixtures('_offline')
def test_two_bad_instances_give_two_warnings_each_with_its_own_class():
    wr = WeightedTraversalBasedRetriever(retriever=_Plain(), weight=2.0)
    messages = _warned([wr, WeightedTraversalBasedRetriever(retriever=_instance(), weight=2.0)])
    assert len(messages) == 2
    assert messages[0].startswith('Retriever instance _Plain') and messages[1].startswith('Retriever instance _Graph')


@pytest.mark.usefixtures('_offline')
def test_warns_once_per_build_not_per_query():
    engine, caught = _build([_instance()], tenant_id='t1')
    assert len(caught) == 1
    with warnings.catch_warnings(record=True) as later:
        warnings.simplefilter('always')
        engine.retrieve(QueryBundle('q'))
        engine.retrieve(QueryBundle('q'))
    assert [w for w in later if str(w.message).startswith(_PREFIX)] == []


@pytest.mark.usefixtures('_offline')
def test_no_retrievers_or_bare_classes_do_not_warn():
    assert _warned(None) == []
    assert _warned([_Graph, _Graph], tenant_id='t1') == []


@pytest.mark.usefixtures('_offline')
def test_plain_constructor_does_not_warn():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        LexicalGraphQueryEngine(DummyGraphStore(), VectorStore(), retriever=_instance(), tenant_id='t1')
    assert [w for w in caught if str(w.message).startswith(_PREFIX)] == []


@pytest.mark.usefixtures('_offline')
def test_message_holds_no_filter_value_or_store_attribute():
    secret = MetadataFilters(filters=[MetadataFilter(key='k', value='SECRET-MARKER', operator=FilterOperator.EQ)])
    instance = _instance()
    instance.secret_attr = 'SECRET-MARKER'
    messages = _warned([instance], tenant_id='t1', filter_config=FilterConfig(source_filters=secret))
    assert len(messages) == 1 and 'SECRET-MARKER' not in messages[0]
    # the instance's own filter differs from the engine's here: its value must not show either
    messages = _warned([_instance(filter_config=FilterConfig(source_filters=secret))], tenant_id='t1')
    assert len(messages) == 1 and 'SECRET-MARKER' not in messages[0]


@pytest.mark.usefixtures('_offline')
def test_warning_does_not_change_results():
    def run(action):
        with warnings.catch_warnings(record=True):
            warnings.simplefilter(action)
            engine = LexicalGraphQueryEngine.for_traversal_based_search(
                DummyGraphStore(), VectorStore(), tenant_id='t1', retrievers=[_instance()],
                prompt_provider=MagicMock())
        return [n.node.text for n in engine.retrieve(QueryBundle('q'))]
    assert run('always') == run('ignore')
