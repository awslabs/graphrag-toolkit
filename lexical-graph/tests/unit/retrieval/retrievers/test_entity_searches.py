# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for entity_based_search, entity_network_search, entity_context_search."""

import re
from unittest.mock import MagicMock, patch

from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

from graphrag_toolkit.lexical_graph import TenantId
from graphrag_toolkit.lexical_graph.storage.graph.multi_tenant_graph_store import MultiTenantGraphStore
from graphrag_toolkit.lexical_graph.errors import GraphQueryError
from graphrag_toolkit.lexical_graph.retrieval.model import (
    Entity,
    EntityContext,
    EntityContexts,
    ScoredEntity,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers import (
    entity_network_search as ens_mod,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.entity_based_search import (
    EntityBasedSearch,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.entity_context_search import (
    EntityContextSearch,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.entity_network_search import (
    EntityNetworkSearch,
)
from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore
from graphrag_toolkit.lexical_graph.storage.graph.graph_store import NodeId
from graphrag_toolkit.lexical_graph.storage.vector.dummy_vector_index import (
    DummyVectorIndex,
)


def _stores(use_chunk_index=False):
    graph_store = MagicMock(spec=DummyGraphStore)
    graph_store.node_id.side_effect = lambda s: NodeId('id', s, is_property_based=False)
    vector_store = MagicMock()
    topic_index = MagicMock() if not use_chunk_index else DummyVectorIndex(index_name='topic')
    vector_store.get_index.side_effect = lambda index_name: {
        'topic': topic_index,
        'chunk': MagicMock(),
    }[index_name]
    return graph_store, vector_store


def _ec(*scored_entities):
    return EntityContexts(contexts=[EntityContext(entities=list(scored_entities))])


def _se(entity_id, value='v', classification='c'):
    return ScoredEntity(
        entity=Entity(entityId=entity_id, value=value, classification=classification),
        score=1.0,
    )


def _assert_tenant_labels(cypher, *labels):
    """Each node label must be backticked so the tenant wrapper rewrites it."""
    rewritten = MultiTenantGraphStore.wrap(DummyGraphStore(), TenantId('abc'))._rewrite_query(cypher)
    for label in labels:
        assert f'`{label}`' not in rewritten
        assert f'`{label}abc__`' in rewritten


def _unlabeled_nodes(cypher):
    """Node patterns written without a label, such as (l) or (), in the MATCH lines."""
    lines = [line for line in cypher.splitlines() if line.strip().startswith('MATCH')]
    return re.findall(r'\((?:[a-z]\w*)?\)', ' '.join(lines))


class TestEntityBasedSearch:
    def test_get_start_node_ids_returns_unique_entity_ids(self):
        graph_store, vector_store = _stores()
        ec = _ec(_se('e1'), _se('e2'), _se('e1'))
        retriever = EntityBasedSearch(graph_store, vector_store, entity_contexts=ec)
        ids = retriever.get_start_node_ids(QueryBundle('q'))
        assert sorted(ids) == ['e1', 'e2']

    def test_for_each_disjoint_yields_value_plus_others(self):
        graph_store, vector_store = _stores()
        retriever = EntityBasedSearch(graph_store, vector_store)
        pairs = list(retriever._for_each_disjoint(['a', 'b', 'c']))
        assert len(pairs) == 3
        for value, others in pairs:
            assert value not in others

    def test_for_each_disjoint_unique_yields_upper_triangle_pairs(self):
        graph_store, vector_store = _stores()
        retriever = EntityBasedSearch(graph_store, vector_store)
        pairs = list(retriever._for_each_disjoint_unique(['a', 'b', 'c']))
        assert pairs == [('a', ['b', 'c']), ('b', ['c'])]

    def test_single_entity_based_graph_search_returns_statement_ids(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = [{'l': 's1'}]
        retriever = EntityBasedSearch(graph_store, vector_store)
        assert retriever._single_entity_based_graph_search('e1', QueryBundle('q')) == ['s1']

    def test_single_entity_based_graph_search_labels_every_node(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        EntityBasedSearch(graph_store, vector_store)._single_entity_based_graph_search('e1', QueryBundle('q'))
        cypher, parameters = graph_store.execute_query.call_args.args
        expected = (
            'MATCH (:`__Entity__`{entityId:$startId})\n'
            '            -[:`__SUBJECT__`]->(:`__Fact__`)\n'
            '            -[:`__SUPPORTS__`]->(:`__Statement__`)\n'
            '            -[:`__PREVIOUS__`*0..1]-(l:`__Statement__`)'
        )
        assert expected in cypher
        assert parameters['startId'] == 'e1'
        _assert_tenant_labels(cypher, '__Entity__', '__Fact__', '__Statement__')

    def test_multiple_entity_based_graph_search_returns_statement_ids(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = [{'l': 's2'}, {'l': 's3'}]
        retriever = EntityBasedSearch(graph_store, vector_store)
        result = retriever._multiple_entity_based_graph_search('e1', ['e2'], QueryBundle('q'))
        assert result == ['s2', 's3']

    def test_multiple_entity_based_graph_search_anchors_on_collected_entities(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        EntityBasedSearch(graph_store, vector_store)._multiple_entity_based_graph_search('e1', ['e2'], QueryBundle('q'))
        cypher, _ = graph_store.execute_query.call_args.args
        assert 'WITH COLLECT(DISTINCT n) AS entities\n        UNWIND entities AS s\n' in cypher
        assert 'MATCH (s:`__Entity__`)-[:`__SUBJECT__`]->(f:`__Fact__`)<-[:`__OBJECT__`]-(o:`__Entity__`)' in cypher
        assert 'WHERE o in entities' in cypher
        assert 's in entities' not in cypher
        assert '(f)-[:`__SUPPORTS__`]->(:`__Statement__`)-[:`__PREVIOUS__`*0..1]-(l:`__Statement__`)' in cypher
        assert 'RETURN DISTINCT' in cypher and 'LIMIT $statementLimit' in cypher
        assert ' ()' not in cypher and '(s)' not in cypher and '(o)' not in cypher
        _assert_tenant_labels(cypher, '__Entity__', '__Fact__', '__Statement__')

    def test_multiple_entity_based_graph_search_binds_ids_as_parameters(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        retriever = EntityBasedSearch(graph_store, vector_store)
        retriever._multiple_entity_based_graph_search('start-1', ['end-1', 'end-2'], QueryBundle('q'))
        cypher, parameters = graph_store.execute_query.call_args.args
        assert parameters['startId'] == 'start-1'
        assert parameters['endIds'] == ['end-1', 'end-2']
        assert '$startId' in cypher and '$endIds' in cypher
        assert 'start-1' not in cypher and 'end-1' not in cypher

    def test_do_graph_search_runs_both_single_and_multi(self):
        graph_store, vector_store = _stores()
        retriever = EntityBasedSearch(graph_store, vector_store, num_workers=2)
        with patch.object(retriever, '_single_entity_based_graph_search', return_value=['s1']) as single, \
             patch.object(retriever, '_multiple_entity_based_graph_search', return_value=['s2']) as multi, \
             patch.object(retriever, 'get_statements_by_topic_and_source', return_value=[]):
            retriever.do_graph_search(QueryBundle('q'), ['e1', 'e2'])
        # Single for each start id; multi for each pairing.
        assert single.call_count == 2
        assert multi.call_count == 2

    def test_single_entity_based_graph_search_handles_empty_results(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        retriever = EntityBasedSearch(graph_store, vector_store)
        assert retriever._single_entity_based_graph_search('e1', QueryBundle('q')) == []

    def test_single_entity_based_graph_search_propagates_store_exception(self):
        import pytest
        graph_store, vector_store = _stores()
        graph_store.execute_query.side_effect = RuntimeError('graph store down')
        retriever = EntityBasedSearch(graph_store, vector_store)
        with pytest.raises(RuntimeError, match='graph store down'):
            retriever._single_entity_based_graph_search('e1', QueryBundle('q'))

    def test_get_start_node_ids_returns_empty_when_no_entity_contexts(self):
        graph_store, vector_store = _stores()
        retriever = EntityBasedSearch(graph_store, vector_store)
        assert retriever.get_start_node_ids(QueryBundle('q')) == []


class TestEntityNetworkSearch:
    def test_index_name_falls_back_to_chunk(self):
        graph_store, vector_store = _stores(use_chunk_index=True)
        retriever = EntityNetworkSearch(graph_store, vector_store)
        assert retriever.index_name == 'chunk'

    def test_graph_search_topic_sends_all_topic_ids_in_one_query(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = [{'l': 's1'}]
        retriever = EntityNetworkSearch(graph_store, vector_store, intermediate_limit=7)
        assert retriever._graph_search(['t1', 't2']) == ['s1']
        assert graph_store.execute_query.call_count == 1
        cypher, parameters = graph_store.execute_query.call_args.args
        assert parameters == {'nodeIds': ['t1', 't2'], 'statementLimit': 7}
        assert graph_store.execute_query.call_args.kwargs['operation'] == GraphQueryOperation.SEARCH_BY_TOPICS
        assert '(t:`__Topic__`)' in cypher
        assert 'WITH t, collect(DISTINCT l.statementId)[..$statementLimit]' in cypher
        assert 'RETURN t.topicId AS nodeId, l' in cypher

    def test_graph_search_chunk_sends_all_chunk_ids_in_one_query(self):
        graph_store, vector_store = _stores(use_chunk_index=True)
        graph_store.execute_query.return_value = [{'l': 's1'}]
        retriever = EntityNetworkSearch(graph_store, vector_store, intermediate_limit=7)
        assert retriever._graph_search(['c1', 'c2']) == ['s1']
        assert graph_store.execute_query.call_count == 1
        cypher, parameters = graph_store.execute_query.call_args.args
        assert parameters == {'nodeIds': ['c1', 'c2'], 'statementLimit': 7}
        assert graph_store.execute_query.call_args.kwargs['operation'] == GraphQueryOperation.SEARCH_BY_CHUNKS
        assert '(c:`__Chunk__`)' in cypher
        assert 'WITH c, collect(DISTINCT l.statementId)[..$statementLimit]' in cypher
        assert 'RETURN c.chunkId AS nodeId, l' in cypher

    def test_graph_search_topic_labels_every_node_and_starts_at_the_topic(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        EntityNetworkSearch(graph_store, vector_store)._graph_search(['t1'])
        cypher, _ = graph_store.execute_query.call_args.args
        assert 'MATCH (t:`__Topic__`)<-[:`__BELONGS_TO__`]-(l:`__Statement__`)' in cypher
        assert _unlabeled_nodes(cypher) == []
        assert 'WHERE t.topicId IN $nodeIds' in cypher
        _assert_tenant_labels(cypher, '__Topic__', '__Statement__')

    def test_graph_search_chunk_labels_every_node_and_starts_at_the_chunk(self):
        graph_store, vector_store = _stores(use_chunk_index=True)
        graph_store.execute_query.return_value = []
        EntityNetworkSearch(graph_store, vector_store)._graph_search(['c1'])
        cypher, _ = graph_store.execute_query.call_args.args
        assert 'MATCH (c:`__Chunk__`)<-[:`__MENTIONED_IN__`]-(:`__Topic__`)<-[:`__BELONGS_TO__`]-(l:`__Statement__`)' in cypher
        assert _unlabeled_nodes(cypher) == []
        assert 'WHERE c.chunkId IN $nodeIds' in cypher
        _assert_tenant_labels(cypher, '__Chunk__', '__Topic__', '__Statement__')

    def test_graph_search_per_node_fallback_text(self):
        graph_store, vector_store = _stores()
        not_implemented = GraphQueryError('not implemented')
        not_implemented.__cause__ = NotImplementedError()

        def execute_query(query, parameters, operation):
            if operation == GraphQueryOperation.SEARCH_BY_TOPICS:
                raise not_implemented
            return [{'l': 's1'}]

        graph_store.execute_query.side_effect = execute_query
        retriever = EntityNetworkSearch(graph_store, vector_store)
        assert retriever._graph_search(['t1']) == ['s1']
        single = graph_store.execute_query.call_args_list[1].args[0]
        assert 'MATCH (t:`__Topic__`)<-[:`__BELONGS_TO__`]-(l:`__Statement__`)' in single
        assert 'WHERE t.topicId = $nodeId' in single
        assert graph_store.execute_query.call_args_list[1].kwargs['operation'] == GraphQueryOperation.SEARCH_BY_TOPIC

    def test_graph_search_skips_query_without_node_ids(self):
        graph_store, vector_store = _stores()
        retriever = EntityNetworkSearch(graph_store, vector_store)
        assert retriever._graph_search([]) == []
        graph_store.execute_query.assert_not_called()

    def test_get_node_ids_extracts_from_diverse(self):
        graph_store, vector_store = _stores()
        retriever = EntityNetworkSearch(graph_store, vector_store)
        with patch.object(ens_mod, 'get_diverse_vss_elements') as gd:
            gd.return_value = [{'topic': {'topicId': 't1'}}]
            assert retriever._get_node_ids(QueryBundle('q')) == ['t1']

    def test_get_start_node_ids_iterates_entity_contexts(self):
        graph_store, vector_store = _stores()
        retriever = EntityNetworkSearch(
            graph_store, vector_store,
            entity_contexts=_ec(_se('e1'), _se('e2')),
            num_workers=1,
        )
        with patch.object(retriever, '_get_node_ids', return_value=['t1']):
            result = retriever.get_start_node_ids(QueryBundle('q'))
        assert result == ['t1']

    def test_do_graph_search_dedups_statement_ids(self):
        graph_store, vector_store = _stores()
        retriever = EntityNetworkSearch(graph_store, vector_store, num_workers=2)
        with patch.object(retriever, '_graph_search') as gs, \
             patch.object(retriever, 'get_statements_by_topic_and_source', return_value=[]) as gsts:
            gs.return_value = ['s1', 's2', 's2', 's3']
            retriever.do_graph_search(QueryBundle('q'), ['t1', 't2'])
        gs.assert_called_once_with(['t1', 't2'])
        passed = gsts.call_args.args[0]
        assert sorted(passed) == ['s1', 's2', 's3']


class TestEntityContextSearch:
    def test_get_start_node_ids_returns_empty(self):
        graph_store, vector_store = _stores()
        retriever = EntityContextSearch(graph_store, vector_store)
        assert retriever.get_start_node_ids(QueryBundle('q')) == []

    def test_do_graph_search_returns_empty_when_no_contexts(self):
        graph_store, vector_store = _stores()
        retriever = EntityContextSearch(graph_store, vector_store)
        result = retriever.do_graph_search(QueryBundle('q'), [])
        assert result.results == []

    def test_do_graph_search_uses_sub_retriever_with_each_context(self):
        from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
            TraversalBasedBaseRetriever,
        )
        graph_store, vector_store = _stores()
        sub = MagicMock(spec=TraversalBasedBaseRetriever)
        node = NodeWithScore(node=TextNode(text='x', metadata={'result': {
            'source': {'sourceId': 's1', 'metadata': {}, 'versioning': {'valid_from': 0, 'valid_to': 9}},
            'topics': [],
        }}))
        sub.retrieve.return_value = [node]

        ec = EntityContexts(contexts=[
            EntityContext(entities=[_se('e1', 'alpha'), _se('e2', 'beta')]),
        ])
        retriever = EntityContextSearch(
            graph_store, vector_store,
            sub_retriever=sub,
            entity_contexts=ec,
            ec_max_contexts=5,
        )
        retriever.do_graph_search(QueryBundle('q'), [])
        sub.retrieve.assert_called()
