# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for custom retrievers in CompositeTraversalBasedRetriever (class form, retriever_kwargs)."""

import math
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import MetadataFilter

from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import (
    EntityContexts,
    SearchResult,
    Source,
    Topic,
    Versioning,
)
from graphrag_toolkit.lexical_graph.retrieval.processors import FilterByMetadata
from graphrag_toolkit.lexical_graph.retrieval.retrievers.chunk_based_search import ChunkBasedSearch
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
    WeightedTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_MAX_RESULTS = 10


def _node(source_id, metadata=None):
    # A real SearchResult payload, as a built-in retriever would return it
    result = SearchResult(source=Source(sourceId=source_id, metadata=metadata or {}, versioning=Versioning()),
        topics=[Topic(topic='t', topicId='t1')]  # a result with no topics is dropped by processors
    )
    return NodeWithScore(node=TextNode(text=result.model_dump_json()), score=1.0)


class _Recorder(TraversalBasedBaseRetriever):
    """Real TraversalBasedBaseRetriever subclass that records how it was built."""

    instances = []

    def __init__(self, graph_store, vector_store, filter_config=None, entity_contexts=None, my_opt=None, **kwargs):
        super().__init__(
            graph_store=graph_store,
            vector_store=vector_store,
            filter_config=filter_config,
            entity_contexts=entity_contexts,
            **kwargs
        )
        self.my_opt = my_opt
        self.ctor_kwargs = kwargs
        type(self).instances.append(self)

    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError

    def _retrieve(self, query_bundle):
        return [_node(type(self).__name__)]


class _Custom(_Recorder):
    instances = []


class _BuiltInLike(_Recorder):
    instances = []


class _TwoSources(_Recorder):
    """Returns one result that matches the filter below and one that does not."""
    instances = []

    def _retrieve(self, query_bundle):
        return [_node('keep', {'k': 'keep'}), _node('drop', {'k': 'drop'})]


@pytest.fixture(autouse=True)
def _offline():
    # Default QueryDecomposition and ChunkStoreFactory read GraphRAGConfig (needs AWS); stub both
    with patch(
        'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'
    ), patch(f'{_BASE_MODULE}.ChunkStoreFactory'):
        _Custom.instances.clear()
        _BuiltInLike.instances.clear()
        _TwoSources.instances.clear()
        yield


def _composite(retrievers, filter_config=None, **kwargs):
    graph_store, vector_store = MagicMock(spec=DummyGraphStore), MagicMock()
    filter_config = filter_config or FilterConfig()
    entity_contexts = EntityContexts()
    composite = CompositeTraversalBasedRetriever(
        graph_store,
        vector_store,
        retrievers=retrievers,
        filter_config=filter_config,
        entity_contexts=entity_contexts,
        max_search_results=_MAX_RESULTS,
        num_workers=2,
        **kwargs
    )
    return composite, graph_store, vector_store, filter_config, entity_contexts


class TestWeights:
    def test_weight_shapes_max_search_results_for_custom_and_builtin_like(self):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, weight=2.0),
            WeightedTraversalBasedRetriever(retriever=_BuiltInLike, weight=0.5),
        ])
        result = composite._get_search_results_for_query(QueryBundle('q'))

        assert _Custom.instances[0].args.max_search_results == math.ceil(_MAX_RESULTS * 2.0)
        assert _BuiltInLike.instances[0].args.max_search_results == math.ceil(_MAX_RESULTS * 0.5)
        assert len(result.results) == 2  # both sub-retrievers' results merged


class TestRetrieverKwargs:
    def test_kwargs_delivered_to_class_form(self):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 3})
        ])
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].my_opt == 3

    def test_custom_class_receives_same_objects(self):
        composite, graph_store, vector_store, filter_config, entity_contexts = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 3})
        ])
        composite._get_search_results_for_query(QueryBundle('q'))
        built = _Custom.instances[0]
        assert built.graph_store is graph_store
        assert built.vector_store is vector_store
        assert built.filter_config is filter_config
        assert built.entity_contexts is entity_contexts

    def test_kwargs_override_composite_defaults_and_keep_weight(self):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, weight=2.0, retriever_kwargs={'reranker': 'model'})
        ])
        composite._get_search_results_for_query(QueryBundle('q'))
        built = _Custom.instances[0]
        assert built.args.reranker == 'model'
        assert built.args.max_search_results == math.ceil(_MAX_RESULTS * 2.0)

    @pytest.mark.parametrize('key', ['graph_store', 'vector_store', 'filter_config', 'entity_contexts', 'processor_args'])
    def test_reserved_key_raises(self, key):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={key: object()})
        ])
        with pytest.raises(ValueError, match=key) as excinfo:
            composite._get_search_results_for_query(QueryBundle('q'))
        assert '_Custom' in str(excinfo.value)
        assert _Custom.instances == []

    def test_reserved_key_hidden_from_keys_still_raises(self):
        class Sneaky(dict):
            def keys(self):
                return []

        kwargs = Sneaky(graph_store=object())
        assert not kwargs.keys()
        composite, *_ = _composite([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=kwargs)])
        with pytest.raises(ValueError, match='graph_store'):
            composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances == []

    def test_default_processors_include_filter_by_metadata(self):
        composite, *_ = _composite([_Custom])
        assert FilterByMetadata in composite.processors

    def test_all_clashing_keys_are_named(self):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(
                retriever=_Custom, retriever_kwargs={'graph_store': 1, 'filter_config': 2, 'my_opt': 3}
            )
        ])
        with pytest.raises(ValueError) as excinfo:
            composite._get_search_results_for_query(QueryBundle('q'))
        assert "['filter_config', 'graph_store']" in str(excinfo.value)


    def test_processors_kwarg_is_allowed_and_composite_still_filters(self):
        # `processors` is not reserved: the composite runs its own FilterByMetadata after the sub-retrievers
        filter_config = FilterConfig(MetadataFilter(key='k', value='keep'))
        composite, *_ = _composite(
            [WeightedTraversalBasedRetriever(retriever=_TwoSources, retriever_kwargs={'processors': []})],
            filter_config=filter_config,
            processors=[FilterByMetadata],
            formatting_processors=[]
        )
        composite.entity_contexts.keywords.append('k')  # skip entity-context lookup (needs AWS)

        nodes = composite.retrieve(QueryBundle('q'))

        built = _TwoSources.instances[0]
        assert built.processors == []
        assert len(built.retrieve(QueryBundle('q'))) == 2  # sub-retriever alone does not filter
        assert [n.node.metadata['result']['source']['sourceId'] for n in nodes] == ['keep']

    def test_formatting_processors_override_reaches_class(self):
        marker = object()
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'formatting_processors': [marker]})
        ])
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].formatting_processors == [marker]

    def test_formatting_processors_default_is_empty(self):
        composite, *_ = _composite([_Custom])
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].formatting_processors == []

    @pytest.mark.parametrize('bad', [None, ['reranker'], 'x'])
    def test_non_dict_kwargs_raise_type_error_at_construction(self, bad):
        with pytest.raises(TypeError, match='_Custom') as excinfo:
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=bad)
        assert 'retriever_kwargs' in str(excinfo.value)

    def test_bad_second_entry_builds_nothing(self):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom),
            WeightedTraversalBasedRetriever(retriever=_BuiltInLike, retriever_kwargs={'graph_store': 1}),
        ])
        with pytest.raises(ValueError, match='_BuiltInLike'):
            composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances == [] and _BuiltInLike.instances == []

    def test_real_builtin_class_receives_kwargs(self):
        built = []

        def fake_retrieve(self, query_bundle):
            built.append(self)
            return [_node('s')]

        composite, graph_store, *_ = _composite([
            WeightedTraversalBasedRetriever(
                retriever=ChunkBasedSearch, weight=2.0, retriever_kwargs={'reranker': 'model', 'vss_top_k': 7}
            )
        ])
        with patch.object(ChunkBasedSearch, 'retrieve', fake_retrieve):
            result = composite._get_search_results_for_query(QueryBundle('q'))

        assert len(result.results) == 1
        assert built[0].graph_store is graph_store
        assert built[0].args.reranker == 'model'
        assert built[0].args.vss_top_k == 7
        assert built[0].args.max_search_results == math.ceil(_MAX_RESULTS * 2.0)


class TestDefaultBehaviorUnchanged:
    def test_default_field_is_empty_and_not_shared(self):
        a = WeightedTraversalBasedRetriever(retriever=_Custom)
        b = WeightedTraversalBasedRetriever(retriever=_Custom, weight=0.5)
        assert a.retriever_kwargs == {} and a.retriever_kwargs is not b.retriever_kwargs

    def test_positional_retriever_and_weight_still_work(self):
        wr = WeightedTraversalBasedRetriever(_Custom, 0.5)
        assert (wr.retriever, wr.weight) == (_Custom, 0.5)

    def test_empty_kwargs_call_matches_old_call(self):
        # Pin: with no retriever_kwargs the class is called exactly as before this change
        sub_cls = MagicMock()
        sub_cls.return_value.retrieve.return_value = [_node('s')]
        composite, graph_store, vector_store, filter_config, entity_contexts = _composite([sub_cls])

        composite._get_search_results_for_query(QueryBundle('q'))

        sub_args = composite.args.to_dict()
        sub_args['max_search_results'] = math.ceil(composite.args.max_search_results * 1.0)
        sub_args['reranker'] = 'tfidf'
        sub_args['enrich_query'] = False
        sub_cls.assert_called_once_with(
            graph_store,
            vector_store,
            formatting_processors=[],
            entity_contexts=entity_contexts,
            filter_config=filter_config,
            **sub_args
        )

    def test_instance_form_ignores_kwargs(self):
        instance = MagicMock(spec=TraversalBasedBaseRetriever)
        instance.retrieve.return_value = [_node('s')]
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=instance, retriever_kwargs={'graph_store': 1})
        ])
        result = composite._get_search_results_for_query(QueryBundle('q'))
        assert len(result.results) == 1
