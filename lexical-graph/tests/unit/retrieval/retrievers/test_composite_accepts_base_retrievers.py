# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests that the weighted composite accepts any BaseRetriever instance."""

import logging
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import (
    EntityContexts, SearchResult, Source, Statement, Topic, Versioning,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.chunk_based_search import ChunkBasedSearch
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
    WeightedTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes import MalformedSearchResultNodeError
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore

_COMPOSITE_LOGGER = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever'
_BASE_MODULE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'


class _PlainTextRetriever(BaseRetriever):
    """A non-graph retriever: returns plain text, as a vector retriever would."""

    def _retrieve(self, query_bundle):
        return [NodeWithScore(node=TextNode(text='just some text'), score=0.5)]


class _SearchResultRetriever(BaseRetriever):
    """A non-graph retriever that already returns SearchResult JSON."""

    def __init__(self):
        super().__init__()
        self.calls = 0

    def _retrieve(self, query_bundle):
        self.calls += 1
        result = SearchResult(
            source=Source(sourceId='ext-1', metadata={}, versioning=Versioning()),
            topics=[Topic(topic='t', topicId='t1', statements=[Statement(statementId='s1', statement='hello', score=1.0)])],
        )
        return [NodeWithScore(node=TextNode(text=result.model_dump_json()), score=1.0)]


@pytest.fixture(autouse=True)
def _offline():
    with patch(
        'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever.QueryDecomposition'
    ), patch(f'{_BASE_MODULE}.ChunkStoreFactory'):
        yield


def _composite(retrievers):
    return CompositeTraversalBasedRetriever(
        MagicMock(spec=DummyGraphStore),
        MagicMock(),
        retrievers=retrievers,
        filter_config=FilterConfig(),
        entity_contexts=EntityContexts(),
        max_search_results=10,
        num_workers=2,
    )


def test_plain_text_base_retriever_gives_clear_error_not_type_error():
    composite = _composite([_PlainTextRetriever()])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        composite._get_search_results_for_query(QueryBundle('q'))
    assert exc.value.retriever_name == '_PlainTextRetriever'
    assert exc.value.index == 0


def test_base_retriever_instance_is_used_as_is():
    instance = _SearchResultRetriever()
    composite = _composite([instance])
    result = composite._get_search_results_for_query(QueryBundle('q'))
    assert instance.calls == 1
    assert [r.source.sourceId for r in result.results] == ['ext-1']


def test_weighted_base_retriever_instance_ignores_reserved_kwargs():
    instance = _SearchResultRetriever()
    weighted = WeightedTraversalBasedRetriever(retriever=instance, retriever_kwargs={'graph_store': 1})
    composite = _composite([weighted])
    result = composite._get_search_results_for_query(QueryBundle('q'))
    assert len(result.results) == 1


def test_instance_form_logs_the_ignored_kwargs_keys_only(caplog):
    with caplog.at_level(logging.WARNING, logger=_COMPOSITE_LOGGER):
        WeightedTraversalBasedRetriever(retriever=_SearchResultRetriever(), retriever_kwargs={'graph_store': 'SECRET-VALUE'})
    assert "['graph_store']" in caplog.text
    assert 'SECRET-VALUE' not in caplog.text


def test_retriever_kwargs_is_a_copy_of_the_callers_dict():
    kwargs = {}
    weighted = WeightedTraversalBasedRetriever(retriever=ChunkBasedSearch, retriever_kwargs=kwargs)
    kwargs['graph_store'] = 1
    assert weighted.retriever_kwargs == {}


def test_class_form_with_reserved_kwargs_raises_when_constructed():
    with pytest.raises(ValueError, match='must not set'):
        WeightedTraversalBasedRetriever(retriever=ChunkBasedSearch, retriever_kwargs={'graph_store': 1})


@pytest.mark.parametrize('bad', ['ChunkBasedSearch', 5])
def test_entry_that_is_not_a_retriever_raises_when_built(bad):
    with pytest.raises(TypeError, match='retriever class or a BaseRetriever instance') as err:
        WeightedTraversalBasedRetriever(retriever=bad)
    assert type(bad).__name__ in str(err.value)
    with pytest.raises(TypeError, match='ExternalRetrieverAdapter'):
        _composite([bad])
