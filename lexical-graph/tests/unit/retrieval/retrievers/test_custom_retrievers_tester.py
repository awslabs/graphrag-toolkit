# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Independent tests (by the Tester) for custom retrievers: PR 1 exports and PR 2 retriever_kwargs."""

import math
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import EntityContexts, SearchResult, Source, Versioning
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
    WeightedTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore

_BASE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_COMPOSITE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever'
_MAX = 10


def _node(name):
    result = SearchResult(source=Source(sourceId=name, metadata={}, versioning=Versioning()), topics=[])
    return NodeWithScore(node=TextNode(text=result.model_dump_json()), score=1.0)


class _Base(TraversalBasedBaseRetriever):
    built = []

    def __init__(self, graph_store, vector_store, extra=None, **kwargs):
        super().__init__(graph_store=graph_store, vector_store=vector_store, **kwargs)
        self.extra = extra
        type(self).built.append(self)

    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError

    def _retrieve(self, query_bundle):
        return [_node(type(self).__name__)]


class _Custom(_Base):
    built = []


class _Builtin(_Base):
    built = []


@pytest.fixture(autouse=True)
def _offline():
    with patch(f'{_COMPOSITE}.QueryDecomposition'), patch(f'{_BASE}.ChunkStoreFactory'):
        _Custom.built.clear()
        _Builtin.built.clear()
        yield


def _make(retrievers):
    gs, vs = MagicMock(spec=DummyGraphStore), MagicMock()
    fc, ec = FilterConfig(), EntityContexts()
    c = CompositeTraversalBasedRetriever(
        gs, vs, retrievers=retrievers, filter_config=fc, entity_contexts=ec, max_search_results=_MAX, num_workers=2
    )
    return c, gs, vs, fc, ec


def _run(c):
    return c._get_search_results_for_query(QueryBundle('q'))


def test_public_imports():
    from graphrag_toolkit.lexical_graph.retrieval import retrievers as r
    assert r.TraversalBasedBaseRetriever is TraversalBasedBaseRetriever
    assert r.WeightedTraversalBasedRetriever is WeightedTraversalBasedRetriever
    from graphrag_toolkit.lexical_graph.retrieval.retrievers import TraversalBasedRetrieverType  # noqa: F401
    assert r.CompositeTraversalBasedRetriever is CompositeTraversalBasedRetriever


def test_custom_next_to_builtin_with_different_weights():
    c, *_ = _make([
        WeightedTraversalBasedRetriever(retriever=_Custom, weight=2.0),
        WeightedTraversalBasedRetriever(retriever=_Builtin, weight=0.5),
    ])
    out = _run(c)
    assert _Custom.built[0].args.max_search_results == 20
    assert _Builtin.built[0].args.max_search_results == math.ceil(_MAX * 0.5)
    assert sorted(r.source.sourceId for r in out.results) == ['_Builtin', '_Custom']


def test_kwargs_reach_custom_class_only():
    c, *_ = _make([
        WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'extra': 'x'}),
        WeightedTraversalBasedRetriever(retriever=_Builtin),
    ])
    _run(c)
    assert _Custom.built[0].extra == 'x'
    assert _Builtin.built[0].extra is None


def test_same_objects_reach_class():
    c, gs, vs, fc, ec = _make([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'extra': 1})])
    _run(c)
    b = _Custom.built[0]
    assert b.graph_store is gs and b.vector_store is vs
    assert b.filter_config is fc and b.entity_contexts is ec


@pytest.mark.parametrize('key', ['graph_store', 'vector_store', 'filter_config', 'entity_contexts'])
def test_each_reserved_key_raises(key):
    c, *_ = _make([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={key: 'evil'})])
    with pytest.raises(ValueError, match=key):
        _run(c)
    assert _Custom.built == []  # nothing built before the error


def test_reserved_key_raises_even_with_good_first_retriever():
    c, *_ = _make([
        WeightedTraversalBasedRetriever(retriever=_Builtin),
        WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'graph_store': 1}),
    ])
    with pytest.raises(ValueError):
        _run(c)


def test_no_kwargs_call_matches_old_call():
    cls = MagicMock()
    cls.return_value.retrieve.return_value = [_node('m')]
    c, gs, vs, fc, ec = _make([cls])
    _run(c)
    expected = c.args.to_dict()
    expected.update(max_search_results=math.ceil(_MAX * 1.0), reranker='tfidf', enrich_query=False)
    cls.assert_called_once_with(
        gs, vs, formatting_processors=[], entity_contexts=ec, filter_config=fc, **expected
    )
    # stores are positional, as before
    assert cls.call_args.args == (gs, vs)


def test_bare_class_and_bare_instance_still_work():
    inst = MagicMock(spec=TraversalBasedBaseRetriever)
    inst.retrieve.return_value = [_node('inst')]
    c, *_ = _make([_Custom, inst])
    out = _run(c)
    assert len(out.results) == 2
    inst.retrieve.assert_called_once()


def test_instance_wrapped_with_kwargs_still_works():
    inst = MagicMock(spec=TraversalBasedBaseRetriever)
    inst.retrieve.return_value = [_node('inst')]
    c, *_ = _make([WeightedTraversalBasedRetriever(retriever=inst, weight=3.0, retriever_kwargs={'extra': 1})])
    assert len(_run(c).results) == 1


def test_kwargs_dict_not_mutated_and_not_shared_between_defaults():
    kw = {'extra': 1}
    c, *_ = _make([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs=kw)])
    _run(c)
    _run(c)
    assert kw == {'extra': 1}
    assert WeightedTraversalBasedRetriever(_Custom).retriever_kwargs is not WeightedTraversalBasedRetriever(_Custom).retriever_kwargs


def test_instance_with_reserved_key_kwargs_does_not_raise():
    inst = MagicMock(spec=TraversalBasedBaseRetriever)
    inst.retrieve.return_value = [_node('inst')]
    c, *_ = _make([WeightedTraversalBasedRetriever(retriever=inst, retriever_kwargs={'graph_store': 1})])
    assert len(_run(c).results) == 1


def test_user_kwargs_override_composite_defaults():
    c, *_ = _make([WeightedTraversalBasedRetriever(retriever=_Custom, retriever_kwargs={'reranker': 'model'})])
    _run(c)
    assert _Custom.built[0].args.reranker == 'model'
