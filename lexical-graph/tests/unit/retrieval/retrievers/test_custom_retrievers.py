# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for custom retrievers in CompositeTraversalBasedRetriever (class form, retriever_kwargs)."""

import logging
import math
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from llama_index.core.vector_stores.types import MetadataFilter

from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import (
    EntityContexts,
    SearchResult,
    SearchResultCollection,
    Source,
    Statement,
    Topic,
    Versioning,
)
from graphrag_toolkit.lexical_graph.retrieval.processors import FilterByMetadata
from graphrag_toolkit.lexical_graph.retrieval.retrievers.chunk_based_search import ChunkBasedSearch
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    RESERVED_RETRIEVER_KWARGS,
    CompositeTraversalBasedRetriever,
    WeightedTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.external_retriever_adapter import ExternalRetrieverAdapter
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_COMPOSITE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever'
_RESERVED_KEYS = [
    'graph_store', 'vector_store', 'filter_config', 'entity_contexts', 'processor_args', 'formatting_processors',
    'max_search_results'
]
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


def _statement_result(source_id):
    return SearchResult(
        source=Source(sourceId=source_id, metadata={}, versioning=Versioning()),
        topics=[Topic(topic='t', topicId='t1',
                      statements=[Statement(statementId='s', statement='x', chunkId='c', score=1.0)])],
        score=1.0)


class _SixResults(_Recorder):
    """Runs the real retrieve (processors included) over six results."""
    instances = []

    def _init(self, query_bundle):
        pass

    def do_graph_search(self, query_bundle, start_node_ids):
        name = type(self).__name__
        return SearchResultCollection(results=[_statement_result(f'{name}{i}') for i in range(6)],
                                      entity_contexts=self.entity_contexts)

    _retrieve = TraversalBasedBaseRetriever._retrieve


class _ZeroWeighted(_SixResults):
    instances = []


@pytest.fixture(autouse=True)
def _offline():
    # Default QueryDecomposition and ChunkStoreFactory read GraphRAGConfig (needs AWS); stub both
    with patch(
        'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'
    ), patch(f'{_BASE_MODULE}.ChunkStoreFactory'):
        _Custom.instances.clear()
        _BuiltInLike.instances.clear()
        _TwoSources.instances.clear()
        _SixResults.instances.clear()
        _ZeroWeighted.instances.clear()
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
        num_workers=2,
        **{'max_search_results': _MAX_RESULTS, **kwargs}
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


class _PlainRetriever(BaseRetriever):
    def _retrieve(self, query_bundle):
        return []


class TestWeightValidation:
    @pytest.mark.parametrize('bad', [-1, -0.5, float('nan'), float('inf'), float('-inf'), '1', True, False, None])
    def test_bad_weight_raises_at_construction(self, bad):
        with pytest.raises(ValueError):
            WeightedTraversalBasedRetriever(retriever=_Custom, weight=bad)

    @pytest.mark.parametrize('ok', [0, 0.5, 1, 2.0])
    def test_valid_weight_is_accepted(self, ok):
        assert WeightedTraversalBasedRetriever(retriever=_Custom, weight=ok).weight == ok

    def test_error_names_the_retriever_and_value(self):
        with pytest.raises(ValueError, match=r'_Custom.*str.*abc'):
            WeightedTraversalBasedRetriever(retriever=_Custom, weight='abc')

    def test_bad_weight_raises_for_an_instance_too(self):
        with pytest.raises(ValueError, match='_PlainRetriever'):
            WeightedTraversalBasedRetriever(retriever=_PlainRetriever(), weight=-1)

    def test_zero_weight_returns_no_results_from_that_class(self):
        # Real retrieve path: each class returns 6 results, the other class has weight 1
        composite, *_ = _composite([WeightedTraversalBasedRetriever(retriever=_SixResults, weight=1.0),
                                    WeightedTraversalBasedRetriever(retriever=_ZeroWeighted, weight=0)])
        result = composite._get_search_results_for_query(QueryBundle('q'))
        ids = [r.source.sourceId for r in result.results]
        assert [i for i in ids if i.startswith('_ZeroWeighted')] == []
        assert len([i for i in ids if i.startswith('_SixResults')]) == 6
        assert _ZeroWeighted.instances == []  # not even built

    def test_zero_weight_without_a_limit_still_returns_results(self):
        composite, *_ = _composite([WeightedTraversalBasedRetriever(retriever=_ZeroWeighted, weight=0)],
                                   max_search_results=None)
        result = composite._get_search_results_for_query(QueryBundle('q'))
        assert len(result.results) == 6


class TestUnlimitedResults:
    def test_none_max_search_results_is_passed_on_unchanged(self):
        composite, *_ = _composite([WeightedTraversalBasedRetriever(retriever=_Custom, weight=0.5)],
                                   max_search_results=None)
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].args.max_search_results is None


class TestNonTraversalClass:
    def test_plain_retriever_class_raises_with_adapter_hint(self):
        with pytest.raises(TypeError) as exc:
            WeightedTraversalBasedRetriever(retriever=_PlainRetriever)
        assert 'ExternalRetrieverAdapter' in str(exc.value)
        assert '_PlainRetriever' in str(exc.value)

    def test_traversal_subclass_is_fine(self):
        assert WeightedTraversalBasedRetriever(retriever=_Custom).retriever is _Custom

    def test_plain_retriever_instance_is_fine(self):
        instance = _PlainRetriever()
        assert WeightedTraversalBasedRetriever(retriever=instance).retriever is instance

    def test_adapter_instance_is_fine(self):
        adapter = ExternalRetrieverAdapter(_PlainRetriever())
        assert WeightedTraversalBasedRetriever(retriever=adapter).retriever is adapter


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

    @pytest.mark.parametrize('key', _RESERVED_KEYS)
    def test_reserved_key_raises_at_construction(self, key):
        # Build the composite and query it: the clash must stop before any retriever is created
        with pytest.raises(ValueError, match=key) as excinfo:
            composite, *_ = _composite([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={key: object()})])
            composite._get_search_results_for_query(QueryBundle('q'))
        assert '_Custom' in str(excinfo.value)
        assert _Custom.instances == []

    def test_reserved_set_is_exactly_the_documented_keys(self):
        assert RESERVED_RETRIEVER_KWARGS == frozenset(_RESERVED_KEYS)

    def test_reserved_key_hidden_from_keys_still_raises(self):
        class Sneaky(dict):
            def keys(self):
                return []

        kwargs = Sneaky(graph_store=object())
        assert not kwargs.keys()
        with pytest.raises(ValueError, match='graph_store'):
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=kwargs)

    def test_kwargs_are_copied_to_a_plain_dict(self):
        original = {'my_opt': 3}
        wr = WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=original)
        assert type(wr.retriever_kwargs) is dict
        assert wr.retriever_kwargs == original and wr.retriever_kwargs is not original

    def test_default_processors_include_filter_by_metadata(self):
        composite, *_ = _composite([_Custom])
        assert FilterByMetadata in composite.processors

    def test_all_clashing_keys_are_named(self):
        with pytest.raises(ValueError) as excinfo:
            WeightedTraversalBasedRetriever(
                retriever=_Custom, retriever_kwargs={'graph_store': 1, 'filter_config': 2, 'my_opt': 3}
            )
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

    def test_formatting_processors_cannot_be_overridden(self):
        # The composite switches sub-retriever formatting off on purpose, so a caller may not turn it back on
        with pytest.raises(ValueError, match='formatting_processors'):
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'formatting_processors': [object()]})

    def test_formatting_processors_default_is_empty(self):
        composite, *_ = _composite([_Custom])
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].formatting_processors == []

    @pytest.mark.parametrize('bad', [None, ['reranker'], 'x'])
    def test_non_dict_kwargs_raise_type_error_at_construction(self, bad):
        with pytest.raises(TypeError, match='_Custom') as excinfo:
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=bad)
        assert 'retriever_kwargs' in str(excinfo.value)

    def test_bad_entry_after_good_one_builds_nothing(self):
        entries = [WeightedTraversalBasedRetriever(retriever=_Custom)]
        with pytest.raises(ValueError, match='_BuiltInLike'):
            entries.append(WeightedTraversalBasedRetriever(retriever=_BuiltInLike, retriever_kwargs={'graph_store': 1}))
        assert len(entries) == 1 and _Custom.instances == []
        # Only the good entry is built once the composite runs; the bad one never is
        composite, *_ = _composite(entries)
        composite._get_search_results_for_query(QueryBundle('q'))
        assert len(_Custom.instances) == 1 and _BuiltInLike.instances == []

    def test_max_search_results_kwarg_cannot_replace_the_weighted_limit(self):
        with pytest.raises(ValueError, match='max_search_results'):
            WeightedTraversalBasedRetriever(
                retriever=_Custom, weight=0.5, retriever_kwargs={'max_search_results': 50}
            )

    def test_kwargs_reach_only_the_class_that_has_them(self):
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 'x'}),
            WeightedTraversalBasedRetriever(retriever=_BuiltInLike),
        ])
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].my_opt == 'x'
        assert _BuiltInLike.instances[0].my_opt is None

    def test_kwargs_dict_is_not_changed_by_queries(self):
        kwargs = {'my_opt': 1}
        composite, *_ = _composite([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=kwargs)])
        composite._get_search_results_for_query(QueryBundle('q'))
        composite._get_search_results_for_query(QueryBundle('q'))
        assert kwargs == {'my_opt': 1}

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

    def test_bare_class_and_bare_instance_still_work(self):
        instance = MagicMock(spec=TraversalBasedBaseRetriever)
        instance.retrieve.return_value = [_node('s')]
        composite, *_ = _composite([_Custom, instance])
        result = composite._get_search_results_for_query(QueryBundle('q'))
        assert len(result.results) == 2
        instance.retrieve.assert_called_once()

    def test_instance_form_ignores_kwargs(self):
        instance = MagicMock(spec=TraversalBasedBaseRetriever)
        instance.retrieve.return_value = [_node('s')]
        composite, *_ = _composite([
            WeightedTraversalBasedRetriever(retriever=instance, retriever_kwargs={'graph_store': 1})
        ])
        result = composite._get_search_results_for_query(QueryBundle('q'))
        assert len(result.results) == 1

    def test_instance_form_warns_naming_ignored_keys_not_values(self, caplog):
        instance = MagicMock(spec=TraversalBasedBaseRetriever)
        with caplog.at_level(logging.WARNING, logger=_COMPOSITE_MODULE):
            WeightedTraversalBasedRetriever(
                retriever=instance, retriever_kwargs={'reranker': 'secret-value', 'my_opt': 'other-secret'}
            )
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING and r.name == _COMPOSITE_MODULE]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert 'my_opt' in message and 'reranker' in message
        assert 'secret-value' not in message and 'other-secret' not in message

    def test_reserved_key_added_after_construction_raises_when_built(self):
        wr = WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 1})
        composite, *_ = _composite([wr])
        wr.retriever_kwargs['max_search_results'] = 99
        with pytest.raises(ValueError, match='max_search_results'):
            composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances == []

        del wr.retriever_kwargs['max_search_results']
        wr.retriever_kwargs['processor_args'] = object()
        with pytest.raises(ValueError, match='processor_args'):
            composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances == []

    def test_instance_replaced_by_class_after_construction_is_checked(self):
        wr = WeightedTraversalBasedRetriever(
            retriever=MagicMock(spec=TraversalBasedBaseRetriever), retriever_kwargs={'graph_store': 1}
        )
        wr.retriever = _Custom
        composite, *_ = _composite([wr])
        with pytest.raises(ValueError, match='graph_store'):
            composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances == []

    def test_valid_kwargs_still_apply_at_build_time(self):
        wr = WeightedTraversalBasedRetriever(retriever=_Custom)
        wr.retriever_kwargs['my_opt'] = 'late'
        composite, *_ = _composite([wr])
        composite._get_search_results_for_query(QueryBundle('q'))
        assert _Custom.instances[0].my_opt == 'late'

    def test_error_names_keys_without_repeating_reasons(self):
        with pytest.raises(ValueError) as excinfo:
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'processor_args': 1})
        message = str(excinfo.value)
        assert "['processor_args']" in message and 'composite sets' in message
        assert 'tenant' not in message and 'weighted limit' not in message

    def _unknown_warnings(self, caplog):
        return [r for r in caplog.records if r.levelno == logging.WARNING and r.name == _COMPOSITE_MODULE]

    def test_unknown_key_warns_once_naming_key_not_value(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_COMPOSITE_MODULE):
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'rerankr': 'secret-model'})
        warnings = self._unknown_warnings(caplog)
        assert len(warnings) == 1
        assert 'rerankr' in warnings[0].getMessage() and 'secret-model' not in warnings[0].getMessage()

    def test_known_keys_do_not_warn(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_COMPOSITE_MODULE):
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'reranker': 'model', 'my_opt': 1})
        assert self._unknown_warnings(caplog) == []

    def test_class_with_var_kwargs_still_warns_for_unknown_key(self, caplog):
        class Loose(TraversalBasedBaseRetriever):
            def __init__(self, graph_store, vector_store, **kwargs):
                super().__init__(graph_store, vector_store, **kwargs)

        with caplog.at_level(logging.WARNING, logger=_COMPOSITE_MODULE):
            WeightedTraversalBasedRetriever(retriever=Loose, retriever_kwargs={'nope': 1, 'vss_top_k': 3})
        warnings = self._unknown_warnings(caplog)
        assert len(warnings) == 1 and 'nope' in warnings[0].getMessage() and 'vss_top_k' not in warnings[0].getMessage()

    def test_uninspectable_target_does_not_crash_or_warn(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_COMPOSITE_MODULE):
            with patch(f'{_COMPOSITE_MODULE}.inspect.signature', side_effect=ValueError):
                wr = WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'rerankr': 1})
        assert wr.retriever_kwargs == {'rerankr': 1}
        assert self._unknown_warnings(caplog) == []

    def test_instance_form_without_kwargs_does_not_warn(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_COMPOSITE_MODULE):
            WeightedTraversalBasedRetriever(retriever=MagicMock(spec=TraversalBasedBaseRetriever))
            WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'my_opt': 1})
        assert caplog.records == []
