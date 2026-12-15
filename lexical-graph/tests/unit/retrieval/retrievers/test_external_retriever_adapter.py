# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for ExternalRetrieverAdapter (unit only, no AWS)."""

import json
import logging
import math
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core import VectorStoreIndex
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.embeddings import MockEmbedding
from llama_index.core.schema import NodeRelationship, NodeWithScore, QueryBundle, RelatedNodeInfo, TextNode
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.lexical_graph_query_engine import LexicalGraphQueryEngine
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import (
    EntityContexts, SearchResult, Source, Statement, Topic, Versioning,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers import ExternalRetrieverAdapter
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
    WeightedTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes import (
    MalformedSearchResultNodeError, validate_search_result_node,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore
from graphrag_toolkit.lexical_graph.versioning import TIMESTAMP_UPPER_BOUND, VALID_TO

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_ENGINE_MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_query_engine'
_ADAPTER_LOGGER = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.external_retriever_adapter'


def _text_node(text, score=0.5, node_id=None, ref_doc_id=None, metadata=None):
    node = TextNode(text=text, metadata=metadata or {})
    if node_id:
        node.id_ = node_id
    if ref_doc_id:
        node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=ref_doc_id)
    return NodeWithScore(node=node, score=score)


class _Fake(BaseRetriever):
    """A real non-graph retriever returning the nodes it is given."""

    def __init__(self, nodes=None):
        super().__init__()
        self.nodes = nodes if nodes is not None else []
        self.calls = 0

    def _retrieve(self, query_bundle):
        self.calls += 1
        return list(self.nodes)


class _Raising(BaseRetriever):
    def _retrieve(self, query_bundle):
        raise RuntimeError('boom from wrapped retriever')


class _Graph(TraversalBasedBaseRetriever):
    """Real traversal retriever returning a built-in-shaped SearchResult."""

    instances = []

    def __init__(self, graph_store, vector_store, filter_config=None, entity_contexts=None, **kwargs):
        super().__init__(graph_store=graph_store, vector_store=vector_store, filter_config=filter_config,
                         entity_contexts=entity_contexts, **kwargs)
        type(self).instances.append(self)

    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError

    def _retrieve(self, query_bundle):
        result = SearchResult(
            source=Source(sourceId='graph-doc', metadata={}, versioning=Versioning()),
            topics=[Topic(topic='graph topic', topicId='gt1', statements=[Statement(statement='graph statement', score=1.0)])],
        )
        return [NodeWithScore(node=TextNode(text=result.model_dump_json()), score=1.0)]


@pytest.fixture(autouse=True)
def _offline():
    _Graph.instances.clear()
    with patch(
        'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'
    ), patch(f'{_BASE_MODULE}.ChunkStoreFactory'), patch.object(TraversalBasedBaseRetriever, '_init'):
        yield


def _composite(retrievers, filter_config=None, max_search_results=10):
    return CompositeTraversalBasedRetriever(
        MagicMock(spec=DummyGraphStore), MagicMock(),
        retrievers=retrievers,
        filter_config=filter_config or FilterConfig(),
        entity_contexts=EntityContexts(),
        max_search_results=max_search_results,
        num_workers=2,
    )


def _search(retrievers, **kwargs):
    return _composite(retrievers, **kwargs)._get_search_results_for_query(QueryBundle('q'))


def _processed(retrievers, **kwargs):
    # composite.retrieve runs the processors (dedup, filters); returns the SearchResults of its output nodes
    nodes = _composite(retrievers, **kwargs).retrieve(QueryBundle('q'))
    return [SearchResult.model_validate_json(n.node.text) for n in nodes]


def _adapt(nodes, **kwargs):
    return ExternalRetrieverAdapter(_Fake(nodes), **kwargs).retrieve(QueryBundle('q'))


def _parse(node):
    return validate_search_result_node(node.node, 'Adapter', 0, require_source_object=True)


def test_node_equals_built_in_shaped_result_and_both_survive_the_composite():
    node = _text_node('some text', score=0.25, node_id='n1', ref_doc_id='doc1', metadata={'k': 'v'})
    out = _adapt([node])[0]
    parsed = _parse(out)
    topic_id = parsed.topics[0].topicId
    expected = SearchResult(
        source=Source(sourceId='doc1', metadata={'k': 'v'}, versioning=Versioning()),
        topics=[Topic(topic='some text', topicId=topic_id,
                      statements=[Statement(statement='some text', score=0.25, retrievers=['_Fake'])])],
        score=0.25,
    )
    assert out.node.text == expected.model_dump_json(exclude_none=True, exclude_defaults=True, indent=2)
    assert out.score == 0.25

    result = _search([_Graph, ExternalRetrieverAdapter(_Fake([node]))])
    assert sorted(r.source.sourceId for r in result.results) == ['doc1', 'graph-doc']


@pytest.mark.parametrize('text', ['ascii text', 'héllo 世界 🙂', 'x' * 100_000, 'line one\nline two\r\nline three'])
def test_output_validates_with_source_object_required(text):
    parsed = _parse(_adapt([_text_node(text)])[0])
    assert not isinstance(parsed.source, str)
    assert parsed.topics[0].statements[0].statement == text


def test_plain_text_retriever_inside_composite():
    result = _search([ExternalRetrieverAdapter(_Fake([_text_node('plain words', ref_doc_id='d1')]))])
    assert len(result.results) == 1
    assert isinstance(result.results[0].source, Source)
    assert result.results[0].source.sourceId == 'd1'
    assert result.results[0].topics[0].statements[0].statement == 'plain words'


class TestSourceId:
    def test_falls_back_to_node_id(self):
        assert _parse(_adapt([_text_node('t', node_id='only-node-id')])[0]).source.sourceId == 'only-node-id'

    def test_source_id_fn_is_used(self):
        out = _adapt([_text_node('t', ref_doc_id='doc')], source_id_fn=lambda n: 'custom-' + n.node.ref_doc_id)
        assert _parse(out[0]).source.sourceId == 'custom-doc'

    @pytest.mark.parametrize('bad', ['', 7, None])
    def test_bad_return_raises(self, bad):
        with pytest.raises(ValueError) as exc:
            _adapt([_text_node('a'), _text_node('b')], source_id_fn=lambda n: 'ok' if n.node.text == 'a' else bad)
        assert 'ExternalRetrieverAdapter(_Fake)' in str(exc.value)
        assert 'index 1' in str(exc.value)
        assert f'got {type(bad).__name__}' in str(exc.value)
        assert 'non-empty str' in str(exc.value)

    def test_raising_fn_keeps_cause_and_hides_message(self):
        def fn(n):
            raise KeyError('PRIVATE-VALUE')
        with pytest.raises(ValueError) as exc:
            _adapt([_text_node('a')], source_id_fn=fn)
        assert isinstance(exc.value.__cause__, KeyError)
        assert 'KeyError' in str(exc.value) and 'index 0' in str(exc.value)
        assert 'PRIVATE-VALUE' not in str(exc.value)

    def test_wrapped_retriever_error_passes_through(self):
        with pytest.raises(RuntimeError, match='boom from wrapped retriever'):
            ExternalRetrieverAdapter(_Raising()).retrieve(QueryBundle('q'))


def test_wrapped_retriever_is_called_through_public_retrieve():
    class CountingRetriever(BaseRetriever):
        calls = 0

        def retrieve(self, query_bundle):
            type(self).calls += 1
            return [_text_node('via retrieve')]

        def _retrieve(self, query_bundle):
            raise AssertionError('the adapter must call retrieve(), not _retrieve()')

    out = ExternalRetrieverAdapter(CountingRetriever()).retrieve(QueryBundle('q'))
    assert CountingRetriever.calls == 1
    assert _parse(out[0]).topics[0].statements[0].statement == 'via retrieve'


class TestScore:
    def test_none_score_becomes_zero_float(self):
        parsed = _parse(_adapt([_text_node('t', score=None)])[0])
        assert parsed.score == 0.0
        assert parsed.topics[0].statements[0].score == 0.0

    def test_same_document_same_text_none_scores_do_not_crash_the_composite(self):
        nodes = [_text_node('same', score=None, node_id='a', ref_doc_id='d'),
                 _text_node('same', score=None, node_id='b', ref_doc_id='d')]
        results = _processed([ExternalRetrieverAdapter(_Fake(nodes))])
        assert len(results) == 1

    @pytest.mark.parametrize('bad', [float('nan'), float('inf'), float('-inf')])
    def test_non_finite_score_becomes_zero(self, bad):
        parsed = _parse(_adapt([_text_node('t', score=bad)])[0])
        assert parsed.score == 0.0
        assert parsed.topics[0].statements[0].score == 0.0

    def test_same_document_same_text_nan_scores_do_not_crash_the_composite(self):
        class Direct(BaseRetriever):
            # overrides retrieve(): some llama-index-core versions drop same-text nodes there
            def retrieve(self, query_bundle):
                return [_text_node('same', score=float('nan'), node_id='a', ref_doc_id='d'),
                        _text_node('same', score=float('nan'), node_id='b', ref_doc_id='d')]

            def _retrieve(self, query_bundle):
                raise AssertionError('not used')

        assert len(_processed([ExternalRetrieverAdapter(Direct())])) == 1

    def test_float_score_is_kept(self):
        assert _parse(_adapt([_text_node('t', score=0.75)])[0]).score == 0.75

    def test_numpy_like_score_becomes_python_float(self):
        class NumpyLike:  # like numpy.float32: not a float subclass, has __float__
            def __float__(self):
                return 0.5
        node = _text_node('t')
        object.__setattr__(node, 'score', NumpyLike())
        out = _adapt([node])[0]
        assert type(out.score) is float
        assert _parse(out).score == 0.5


def _vector_retriever(texts):
    embed_model = MockEmbedding(embed_dim=8)
    index = VectorStoreIndex([TextNode(text=t) for t in texts], embed_model=embed_model)
    return index.as_retriever(similarity_top_k=3, embed_model=embed_model)


def test_real_vector_index_retriever_inside_composite():
    texts = ['alpha one', 'beta two', 'gamma three']
    result = _search([ExternalRetrieverAdapter(_vector_retriever(texts))])
    assert sorted(r.topics[0].statements[0].statement for r in result.results) == sorted(texts)
    assert all(isinstance(r.source, Source) for r in result.results)
    assert all(r.topics[0].statements[0].retrievers == ['VectorIndexRetriever'] for r in result.results)


def test_real_vector_index_retriever_nodes_use_node_id_as_source_id():
    retriever = _vector_retriever(['x'])
    raw = retriever.retrieve(QueryBundle('q'))
    assert raw[0].node.ref_doc_id is None
    out = ExternalRetrieverAdapter(retriever).retrieve(QueryBundle('q'))
    assert _parse(out[0]).source.sourceId == raw[0].node.node_id


def test_empty_list():
    assert _adapt([]) == []
    assert _search([ExternalRetrieverAdapter(_Fake([]))]).results == []


def test_blank_text_is_skipped_with_a_warning_and_no_text_in_the_log(caplog):
    nodes = [_text_node(''), _text_node('  \n', node_id='blank-id-b'), _text_node('keep me', node_id='c')]
    with caplog.at_level(logging.WARNING, logger=_ADAPTER_LOGGER):
        out = _adapt(nodes)
    assert [_parse(n).topics[0].statements[0].statement for n in out] == ['keep me']
    warnings_ = [r.getMessage() for r in caplog.records if r.name == _ADAPTER_LOGGER]
    assert len(warnings_) == 2
    assert 'index 0' in warnings_[0] and 'index 1' in warnings_[1]
    assert 'ExternalRetrieverAdapter(_Fake)' in warnings_[0]
    assert 'blank-id-b' not in caplog.text and 'keep me' not in caplog.text


class TestMetadata:
    def test_non_json_values_are_converted(self):
        meta = {'when': datetime(2024, 1, 2, 3, 4, 5), 'tags': {'a'}, 'price': Decimal('1.5'),
                'nested': {'x': [1, {'y': 'z'}]}}
        source = _parse(_adapt([_text_node('t', metadata=meta)])[0]).source
        assert source.metadata == {'when': '2024-01-02T03:04:05', 'tags': ['a'], 'price': '1.5',
                                   'nested': {'x': [1, {'y': 'z'}]}}

    def test_arbitrary_object_raises_naming_key_not_value(self):
        class Secret:
            def __repr__(self):
                return 'SECRET-OBJECT-REPR'
        nodes = [_text_node('ok'), _text_node('t', node_id='b', metadata={'fine': 1, 'bad_key': Secret()})]
        with pytest.raises(ValueError) as exc:
            _adapt(nodes)
        message = str(exc.value)
        assert 'ExternalRetrieverAdapter(_Fake)' in message and 'index 1' in message
        assert "['bad_key']" in message
        assert 'SECRET-OBJECT-REPR' not in message and 'fine' not in message

    def test_wrapped_node_metadata_is_not_changed(self):
        meta = {'when': datetime(2024, 1, 2), 'k': 'v'}
        node = _text_node('t', metadata=meta)
        _adapt([node])
        assert node.node.metadata == {'when': datetime(2024, 1, 2), 'k': 'v'}
        assert node.node.metadata is not _parse(_adapt([node])[0]).source.metadata


def test_title_is_80_chars_with_whitespace_collapsed_and_topic_id_is_stable():
    text = 'word  ' * 40 + '\n' + 'tail'
    # different texts: some llama-index-core versions drop nodes with the same text
    adapter = ExternalRetrieverAdapter(_Fake([_text_node(text, node_id='a'), _text_node(text + ' more', node_id='b')]))
    first = [_parse(n).topics[0] for n in adapter.retrieve(QueryBundle('q'))]
    again = [_parse(n).topics[0] for n in adapter.retrieve(QueryBundle('q'))]
    assert first[0].topic == ' '.join(text.split())[:80]
    assert len(first[0].topic) == 80 and '\n' not in first[0].topic
    assert first[0].topicId == again[0].topicId
    fresh = ExternalRetrieverAdapter(_Fake([_text_node(text, node_id='a')]))  # new objects, same ids
    assert _parse(fresh.retrieve(QueryBundle('q'))[0]).topics[0].topicId == first[0].topicId
    assert first[0].topicId != first[1].topicId


def test_topic_id_differs_for_two_nodes_of_the_same_document():
    nodes = [_text_node('first', node_id='a', ref_doc_id='doc'), _text_node('second', node_id='b', ref_doc_id='doc')]
    first, second = (_parse(n).topics[0].topicId for n in _adapt(nodes))
    assert first != second


def test_statement_retrievers_is_the_wrapped_class_name():
    assert _parse(_adapt([_text_node('t')])[0]).topics[0].statements[0].retrievers == ['_Fake']


class TestConstructor:
    def test_max_results_keeps_the_first_nodes(self):
        out = _adapt([_text_node(f't{i}', node_id=f'n{i}') for i in range(5)], max_results=2)
        assert [_parse(n).topics[0].statements[0].statement for n in out] == ['t0', 't1']

    def test_max_results_with_many_nodes_keeps_the_front(self):
        out = _adapt([_text_node(f's{i}', node_id=f'n{i}') for i in range(1000)], max_results=7)
        assert [_parse(n).topics[0].statements[0].statement for n in out] == [f's{i}' for i in range(7)]

    @pytest.mark.parametrize('bad', [0, -1, 'a', True, 1.5])
    def test_bad_max_results(self, bad):
        with pytest.raises(ValueError, match='max_results'):
            ExternalRetrieverAdapter(_Fake(), max_results=bad)

    @pytest.mark.parametrize('bad', [_Fake, 'text', None, object()])
    def test_retriever_must_be_an_instance(self, bad):
        with pytest.raises(TypeError, match='BaseRetriever instance'):
            ExternalRetrieverAdapter(bad)


def test_next_to_a_class_retriever_with_weights():
    nodes = [_text_node('ext', ref_doc_id='ext-doc')]
    adapter = ExternalRetrieverAdapter(_Fake(nodes))
    weighted = [WeightedTraversalBasedRetriever(retriever=_Graph, weight=0.5),
                WeightedTraversalBasedRetriever(retriever=adapter, weight=0.1)]
    composite = _composite(weighted, max_search_results=10)
    result = composite._get_search_results_for_query(QueryBundle('q'))
    assert _Graph.instances[0].args.max_search_results == math.ceil(10 * 0.5)
    assert sorted(r.source.sourceId for r in result.results) == ['ext-doc', 'graph-doc']


class TestVersioning:
    def test_current_version_filter_keeps_adapter_output(self):
        fc = FilterConfig(source_filters=MetadataFilters(filters=[
            MetadataFilter(key=VALID_TO, value=TIMESTAMP_UPPER_BOUND, operator=FilterOperator.EQ)]))
        results = _processed([ExternalRetrieverAdapter(_Fake([_text_node('a', node_id='a'), _text_node('b', node_id='b')]))],
                             filter_config=fc)
        assert len(results) == 2

    def test_source_metadata_filter_drops_non_matching(self):
        fc = FilterConfig(source_filters=MetadataFilters(filters=[
            MetadataFilter(key='k', value='v', operator=FilterOperator.EQ)]))
        nodes = [_text_node('a', node_id='a', metadata={'k': 'v'}), _text_node('b', node_id='b', metadata={'k': 'x'})]
        results = _processed([ExternalRetrieverAdapter(_Fake(nodes))], filter_config=fc)
        # the composite's formatting step turns the source into its metadata values
        assert [r.source for r in results] == ['v']


class TestEngineFormats:
    @pytest.fixture
    def engine_factory(self):
        def make(**kwargs):
            prompt_provider = MagicMock()
            prompt_provider.get_system_prompt.return_value = 'system'
            prompt_provider.get_user_prompt.return_value = 'user'
            adapter = ExternalRetrieverAdapter(_Fake([_text_node('adapter statement words', ref_doc_id='doc')]))
            return LexicalGraphQueryEngine.for_traversal_based_search(
                DummyGraphStore(), VectorStore(), retrievers=[adapter],
                prompt_provider=prompt_provider, **kwargs)
        return make

    @pytest.fixture(autouse=True)
    def _engine_offline(self):
        # The LLM and embedding model are set so the engine never builds a Bedrock client,
        # which needs an AWS region (CI has none)
        with patch(f'{_ENGINE_MODULE}.LLMCache', autospec=True), \
             patch.object(GraphRAGConfig, '_response_llm', MagicMock()), \
             patch.object(GraphRAGConfig, '_embed_model', MagicMock()), \
             patch(f'{_ENGINE_MODULE}.to_embedded_query', side_effect=lambda q, _model: q):
            yield

    @pytest.mark.parametrize('fmt', ['json', 'text'])
    def test_json_and_text(self, engine_factory, fmt):
        engine = engine_factory(context_format=fmt)
        nodes = engine.retrieve(QueryBundle('q'))
        assert 'adapter statement words' in engine._format_context(nodes, fmt)

    @pytest.mark.parametrize('fmt', ['json', 'text', 'bedrock_xml'])
    def test_unicode_statement_in_every_format(self, fmt):
        prompt_provider = MagicMock()
        prompt_provider.get_system_prompt.return_value = 'system'
        prompt_provider.get_user_prompt.return_value = 'user'
        nodes = [_text_node('héllo 世界 statement', node_id='a', ref_doc_id='doc'), _text_node('second', node_id='b', ref_doc_id='doc2')]
        engine = LexicalGraphQueryEngine.for_traversal_based_search(
            DummyGraphStore(), VectorStore(), retrievers=[ExternalRetrieverAdapter(_Fake(nodes))],
            context_format=fmt, prompt_provider=prompt_provider)
        context = engine._format_context(engine.retrieve(QueryBundle('q')), fmt)
        assert 'héllo 世界 statement' in context or 'h\\u00e9llo' in context
        assert 'second' in context

    def test_bedrock_xml(self, engine_factory):
        engine = engine_factory(context_format='bedrock_xml')
        nodes = engine.retrieve(QueryBundle('q'))
        assert 'adapter statement words' in engine._format_context(nodes, 'bedrock_xml')


def test_parallel_queries_on_one_shared_composite_give_equal_results():
    nodes = [_text_node(f'text {i}', node_id=f'n{i}', ref_doc_id=f'd{i % 3}') for i in range(20)]
    composite = _composite([ExternalRetrieverAdapter(_Fake(nodes))], max_search_results=50)

    def run(i):
        return sorted(n.node.text for n in composite.retrieve(QueryBundle(f'q{i}')))
    with ThreadPoolExecutor(max_workers=10) as pool:
        outputs = list(pool.map(run, range(10)))
    assert outputs[0] and all(o == outputs[0] for o in outputs)


def test_threads_give_equal_results():
    adapter = ExternalRetrieverAdapter(_Fake([_text_node('t', node_id='n', ref_doc_id='d', metadata={'a': 1})]))
    with ThreadPoolExecutor(max_workers=10) as pool:
        outputs = list(pool.map(lambda _: adapter.retrieve(QueryBundle('q'))[0].node.text, range(50)))
    assert len(set(outputs)) == 1


def test_export_is_clean_and_not_a_traversal_retriever():
    with warnings.catch_warnings():
        warnings.simplefilter('error', DeprecationWarning)
        from graphrag_toolkit.lexical_graph.retrieval import retrievers
        assert retrievers.ExternalRetrieverAdapter is ExternalRetrieverAdapter
    adapter = ExternalRetrieverAdapter(_Fake())
    assert isinstance(adapter, BaseRetriever) and not isinstance(adapter, TraversalBasedBaseRetriever)


def test_plain_text_error_points_to_the_adapter_and_not_planned():
    composite = _composite([_Fake([_text_node('plain')])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        composite._get_search_results_for_query(QueryBundle('q'))
    message = str(exc.value)
    assert 'ExternalRetrieverAdapter(your_retriever)' in message
    assert 'planned' not in message
