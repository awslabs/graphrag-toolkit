# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for ChunkBasedSearch and TopicBasedSearch."""

from unittest.mock import MagicMock, patch

import pytest

from llama_index.core.schema import QueryBundle

from graphrag_toolkit.lexical_graph.retrieval.retrievers import chunk_based_search as cb_mod
from graphrag_toolkit.lexical_graph.retrieval.retrievers import topic_based_search as tb_mod
from graphrag_toolkit.lexical_graph.retrieval.retrievers.chunk_based_search import (
    ChunkBasedSearch,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.topic_based_search import (
    TopicBasedSearch,
)
from graphrag_toolkit.lexical_graph.errors import GraphQueryError
from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore
from graphrag_toolkit.lexical_graph.storage.graph.graph_store import NodeId


def _stores():
    graph_store = MagicMock(spec=DummyGraphStore)
    graph_store.node_id.side_effect = lambda s: NodeId('id', s, is_property_based=False)
    vector_store = MagicMock()
    return graph_store, vector_store


class TestChunkBasedSearch:
    def test_get_start_node_ids_extracts_chunk_ids(self):
        graph_store, vector_store = _stores()
        with patch.object(cb_mod, 'get_diverse_vss_elements') as gd:
            gd.return_value = [{'chunk': {'chunkId': 'c1'}}, {'chunk': {'chunkId': 'c2'}}]
            retriever = ChunkBasedSearch(graph_store, vector_store, vss_top_k=2)
            ids = retriever.get_start_node_ids(QueryBundle('q'))
        assert ids == ['c1', 'c2']

    def test_chunk_based_graph_search_returns_statement_ids(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = [
            {'l': 'stmt-1'}, {'l': 'stmt-2'},
        ]
        retriever = ChunkBasedSearch(graph_store, vector_store)
        assert retriever.chunk_based_graph_search(['c1', 'c2']) == ['stmt-1', 'stmt-2']

    def test_chunk_based_graph_search_sends_all_chunk_ids_in_one_query(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        retriever = ChunkBasedSearch(graph_store, vector_store, intermediate_limit=7)
        retriever.chunk_based_graph_search(['c1', 'c2', 'c3'])
        assert graph_store.execute_query.call_count == 1
        cypher, parameters = graph_store.execute_query.call_args.args
        assert parameters == {'nodeIds': ['c1', 'c2', 'c3'], 'statementLimit': 7}
        assert graph_store.execute_query.call_args.kwargs['operation'] == GraphQueryOperation.SEARCH_BY_CHUNKS
        assert 'IN $nodeIds' in cypher
        assert 'RETURN c.chunkId AS nodeId, l' in cypher

    def test_chunk_based_graph_search_limits_statements_per_chunk(self):
        """The statement limit must apply to each chunk, not to the whole result."""
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        retriever = ChunkBasedSearch(graph_store, vector_store)
        retriever.chunk_based_graph_search(['c1', 'c2'])
        cypher, _ = graph_store.execute_query.call_args.args
        assert 'WITH c, collect(DISTINCT l.statementId)[..$statementLimit]' in cypher
        assert 'LIMIT' not in cypher

    def test_chunk_based_graph_search_dedups_statement_ids_across_chunks(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = [
            {'nodeId': 'c1', 'l': 's1'}, {'nodeId': 'c2', 'l': 's1'}, {'nodeId': 'c2', 'l': 's2'},
        ]
        retriever = ChunkBasedSearch(graph_store, vector_store)
        assert retriever.chunk_based_graph_search(['c1', 'c2']) == ['s1', 's2']

    def test_chunk_based_graph_search_treats_a_string_as_one_chunk_id(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = []
        retriever = ChunkBasedSearch(graph_store, vector_store)
        retriever.chunk_based_graph_search('c1')
        _, parameters = graph_store.execute_query.call_args.args
        assert parameters['nodeIds'] == ['c1']

    def test_chunk_based_graph_search_falls_back_to_one_query_per_chunk(self):
        """A graph store without the batched operation must get one per-chunk query for each chunk."""
        graph_store, vector_store = _stores()
        not_implemented = GraphQueryError('not implemented')
        not_implemented.__cause__ = NotImplementedError()
        per_chunk = {'c1': [{'l': 's1'}], 'c2': [{'l': 's1'}, {'l': 's2'}]}

        def execute_query(query, parameters, operation):
            if operation == GraphQueryOperation.SEARCH_BY_CHUNKS:
                raise not_implemented
            return per_chunk[parameters['nodeId']]

        graph_store.execute_query.side_effect = execute_query
        retriever = ChunkBasedSearch(graph_store, vector_store, intermediate_limit=7)
        assert retriever.chunk_based_graph_search(['c1', 'c2']) == ['s1', 's2']
        calls = graph_store.execute_query.call_args_list[1:]
        assert sorted(call.args[1]['nodeId'] for call in calls) == ['c1', 'c2']
        assert all(call.args[1]['statementLimit'] == 7 for call in calls)
        assert all(call.kwargs['operation'] == GraphQueryOperation.SEARCH_BY_CHUNK for call in calls)
        assert 'WHERE c.chunkId = $nodeId' in calls[0].args[0]

    def test_chunk_based_graph_search_raises_other_query_errors(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.side_effect = GraphQueryError('timeout')
        retriever = ChunkBasedSearch(graph_store, vector_store)
        with pytest.raises(GraphQueryError):
            retriever.chunk_based_graph_search(['c1'])
        assert graph_store.execute_query.call_count == 1

    def test_chunk_based_graph_search_skips_query_without_chunk_ids(self):
        graph_store, vector_store = _stores()
        retriever = ChunkBasedSearch(graph_store, vector_store)
        assert retriever.chunk_based_graph_search([]) == []
        graph_store.execute_query.assert_not_called()

    def test_do_graph_search_dedups_statement_ids(self):
        graph_store, vector_store = _stores()
        retriever = ChunkBasedSearch(graph_store, vector_store, num_workers=2)
        with patch.object(retriever, 'chunk_based_graph_search') as cbs, \
             patch.object(retriever, 'get_statements_by_topic_and_source') as gsts:
            cbs.return_value = ['s1', 's2', 's2', 's3']
            gsts.return_value = []
            retriever.do_graph_search(QueryBundle('q'), ['c1', 'c2'])
        cbs.assert_called_once_with(['c1', 'c2'])
        passed = gsts.call_args.args[0]
        assert sorted(passed) == ['s1', 's2', 's3']


class TestTopicBasedSearch:
    def test_get_start_node_ids_extracts_topic_ids(self):
        graph_store, vector_store = _stores()
        with patch.object(tb_mod, 'get_diverse_vss_elements') as gd:
            gd.return_value = [{'topic': {'topicId': 't1'}}]
            retriever = TopicBasedSearch(graph_store, vector_store)
            assert retriever.get_start_node_ids(QueryBundle('q')) == ['t1']

    def test_topic_based_graph_search_returns_statement_ids(self):
        graph_store, vector_store = _stores()
        graph_store.execute_query.return_value = [{'l': 'stmt-1'}]
        retriever = TopicBasedSearch(graph_store, vector_store)
        assert retriever.topic_based_graph_search('t1') == ['stmt-1']

    def test_do_graph_search_aggregates(self):
        graph_store, vector_store = _stores()
        retriever = TopicBasedSearch(graph_store, vector_store, num_workers=2)
        with patch.object(retriever, 'topic_based_graph_search') as tbs, \
             patch.object(retriever, 'get_statements_by_topic_and_source') as gsts:
            tbs.side_effect = [['s1'], ['s2', 's1']]
            gsts.return_value = []
            retriever.do_graph_search(QueryBundle('q'), ['t1', 't2'])
        passed = gsts.call_args.args[0]
        assert sorted(passed) == ['s1', 's2']
