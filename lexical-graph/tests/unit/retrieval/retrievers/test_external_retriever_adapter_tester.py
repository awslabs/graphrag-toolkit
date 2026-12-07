# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tester's own tests for ExternalRetrieverAdapter (unit only, no AWS)."""

import logging
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core import VectorStoreIndex
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.embeddings import MockEmbedding
from llama_index.core.schema import NodeRelationship, NodeWithScore, QueryBundle, RelatedNodeInfo, TextNode

from graphrag_toolkit.lexical_graph.lexical_graph_query_engine import LexicalGraphQueryEngine
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import EntityContexts, Source
from graphrag_toolkit.lexical_graph.retrieval.retrievers import ExternalRetrieverAdapter
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes import validate_search_result_node
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore

_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_ENGINE_MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_query_engine'
_COMPOSITE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever'
_ADAPTER_LOGGER = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.external_retriever_adapter'


def _node(text, node_id, ref_doc_id=None):
    n = TextNode(text=text, id_=node_id)
    if ref_doc_id:
        n.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=ref_doc_id)
    return NodeWithScore(node=n, score=0.5)


class _Fake(BaseRetriever):
    def __init__(self, nodes):
        super().__init__()
        self.nodes = nodes

    def _retrieve(self, query_bundle):
        return list(self.nodes)


@pytest.fixture(autouse=True)
def _offline():
    with patch(f'{_COMPOSITE_MODULE}.QueryDecomposition'), patch(f'{_BASE_MODULE}.ChunkStoreFactory'), \
            patch.object(TraversalBasedBaseRetriever, '_init'), \
            patch(f'{_ENGINE_MODULE}.LLMCache', autospec=True), \
            patch(f'{_ENGINE_MODULE}.to_embedded_query', side_effect=lambda q, _m: q):
        yield


def _composite(retrievers, max_search_results=10):
    return CompositeTraversalBasedRetriever(
        MagicMock(spec=DummyGraphStore), MagicMock(), retrievers=retrievers, filter_config=FilterConfig(),
        entity_contexts=EntityContexts(), max_search_results=max_search_results, num_workers=4)


def _statements(nodes):
    return [validate_search_result_node(n.node, 'A', 0, require_source_object=True).topics[0].statements[0].statement
            for n in nodes]


def _vector_retriever(texts):
    emb = MockEmbedding(embed_dim=8)
    index = VectorStoreIndex([TextNode(text=t) for t in texts], embed_model=emb)
    return index.as_retriever(similarity_top_k=3, embed_model=emb)


def test_real_vector_index_retriever_through_the_composite():
    texts = ['alpha one', 'beta two', 'gamma three']
    result = _composite([ExternalRetrieverAdapter(_vector_retriever(texts))])._get_search_results_for_query(QueryBundle('q'))
    assert sorted(r.topics[0].statements[0].statement for r in result.results) == sorted(texts)
    assert all(isinstance(r.source, Source) for r in result.results)
    assert all(r.topics[0].statements[0].retrievers == ['VectorIndexRetriever'] for r in result.results)


def test_real_vector_index_retriever_nodes_fall_back_to_node_id_as_source_id():
    retriever = _vector_retriever(['x'])
    raw = retriever.retrieve(QueryBundle('q'))
    assert raw[0].node.ref_doc_id is None
    out = ExternalRetrieverAdapter(retriever).retrieve(QueryBundle('q'))
    source_id = validate_search_result_node(out[0].node, 'A', 0, require_source_object=True).source.sourceId
    assert source_id == raw[0].node.node_id


def test_blank_nodes_are_skipped_and_log_has_no_text_or_id(caplog):
    nodes = [_node('real one', 'a'), _node('   \n', 'blank-id-b'), _node('', 'c'), _node('real two', 'd')]
    with caplog.at_level(logging.WARNING, logger=_ADAPTER_LOGGER):
        out = ExternalRetrieverAdapter(_Fake(nodes)).retrieve(QueryBundle('q'))
    assert _statements(out) == ['real one', 'real two']
    assert len([r for r in caplog.records if 'skipped' in r.getMessage()]) == 2
    assert 'real' not in caplog.text and 'blank-id-b' not in caplog.text


def test_ten_parallel_queries_on_one_shared_composite():
    nodes = [_node(f'text {i}', f'n{i}', f'd{i % 3}') for i in range(20)]
    composite = _composite([ExternalRetrieverAdapter(_Fake(nodes))], max_search_results=50)

    def run(i):
        return sorted(n.node.text for n in composite.retrieve(QueryBundle(f'q{i}')))
    with ThreadPoolExecutor(max_workers=10) as pool:
        outputs = list(pool.map(run, range(10)))
    assert outputs[0] and all(o == outputs[0] for o in outputs)


def test_thousand_nodes_with_max_results_keeps_the_front():
    nodes = [_node(f's{i}', f'n{i}') for i in range(1000)]
    out = ExternalRetrieverAdapter(_Fake(nodes), max_results=7).retrieve(QueryBundle('q'))
    assert _statements(out) == [f's{i}' for i in range(7)]


@pytest.mark.parametrize('fmt', ['json', 'text', 'bedrock_xml'])
def test_engine_with_each_format_and_unicode(fmt):
    prompt_provider = MagicMock()
    prompt_provider.get_system_prompt.return_value = 's'
    prompt_provider.get_user_prompt.return_value = 'u'
    nodes = [_node('héllo 世界 statement', 'a', 'doc'), _node('second', 'b', 'doc2')]
    engine = LexicalGraphQueryEngine.for_traversal_based_search(
        DummyGraphStore(), VectorStore(), retrievers=[ExternalRetrieverAdapter(_Fake(nodes))],
        context_format=fmt, prompt_provider=prompt_provider)
    context = engine._format_context(engine.retrieve(QueryBundle('q')), fmt)
    assert 'héllo 世界 statement' in context or 'h\\u00e9llo' in context
    assert 'second' in context
