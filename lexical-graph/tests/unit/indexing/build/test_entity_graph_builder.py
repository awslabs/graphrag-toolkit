# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from unittest.mock import Mock
from graphrag_toolkit.lexical_graph.indexing.build.entity_graph_builder import EntityGraphBuilder


class TestEntityGraphBuilderInitialization:
    """Tests for EntityGraphBuilder initialization."""

    def test_initialization(self):
        """Verify EntityGraphBuilder initializes correctly."""
        builder = EntityGraphBuilder()
        assert builder is not None

    def test_index_key(self):
        """Verify index_key returns 'fact'."""
        assert EntityGraphBuilder.index_key() == 'fact'


class TestEntityGraphBuilding:
    """Tests for entity graph building functionality."""

    def _make_fact_node(self, fact_id='f1', subject_id='e1', subject_val='GraphRAG',
                        object_id='e2', object_val='framework', predicate='is',
                        subject_class=None, object_class=None):
        """Create a mock node with valid fact metadata."""
        node = Mock()
        node.node_id = fact_id
        node.metadata = {
            'fact': {
                'factId': fact_id,
                'subject': {
                    'entityId': subject_id,
                    'value': subject_val,
                    'classification': subject_class,
                },
                'predicate': {'value': predicate},
                'object': {
                    'entityId': object_id,
                    'value': object_val,
                    'classification': object_class,
                },
            }
        }
        return node

    def _make_graph_client(self):
        client = Mock()
        client.node_id = Mock(side_effect=lambda field: f'params.{field}')
        client.execute_query_with_retry = Mock()
        return client

    def test_build_inserts_entities(self):
        """Verify build calls execute_query_with_retry for entity insertion."""
        builder = EntityGraphBuilder()
        node = self._make_fact_node()
        client = self._make_graph_client()

        builder.build(node, client, include_domain_labels=False, include_local_entities=False)

        assert client.execute_query_with_retry.called

    def test_build_inserts_both_subject_and_object(self):
        """Verify build inserts both subject and object entities."""
        builder = EntityGraphBuilder()
        node = self._make_fact_node(subject_id='s1', object_id='o1')
        client = self._make_graph_client()

        builder.build(node, client, include_domain_labels=False, include_local_entities=False)

        # Should have at least 2 calls: one for subject, one for object
        assert client.execute_query_with_retry.call_count >= 2

    def test_build_skips_duplicate_object(self):
        """Verify build skips object when it has same entityId as subject."""
        builder = EntityGraphBuilder()
        node = self._make_fact_node(subject_id='same', object_id='same')
        client = self._make_graph_client()

        builder.build(node, client, include_domain_labels=False, include_local_entities=False)

        # Only subject should be inserted
        assert client.execute_query_with_retry.call_count == 1


class TestEntityGraphBuilderErrorHandling:
    """Tests for entity graph builder error handling."""

    def test_build_with_empty_fact_metadata(self):
        """Verify build logs warning for missing fact metadata."""
        builder = EntityGraphBuilder()
        node = Mock()
        node.node_id = 'node_123'
        node.metadata = {}

        client = Mock()
        client.execute_query_with_retry = Mock()

        builder.build(node, client, include_domain_labels=False, include_local_entities=False)

        assert not client.execute_query_with_retry.called


class TestDomainLabelBatching:
    """Domain-label inserts share one query per label so they batch."""

    @staticmethod
    def _fact_node(fact_id, subject_id, subject_class, object_id=None, object_class=None):
        from llama_index.core.schema import TextNode
        obj = None
        if object_id:
            obj = {'entityId': object_id, 'value': object_id, 'classification': object_class}
        return TextNode(text='x', metadata={'fact': {
            'factId': fact_id,
            'subject': {'entityId': subject_id, 'value': subject_id, 'classification': subject_class},
            'predicate': {'value': 'is'},
            'object': obj,
        }})

    @staticmethod
    def _client():
        from graphrag_toolkit.lexical_graph.indexing.build.graph_batch_client import GraphBatchClient

        class _Store:
            def node_id(self, name):
                return name

        return GraphBatchClient(graph_client=_Store(), batch_writes_enabled=True, batch_write_size=100)

    def _build(self, client, nodes):
        for node in nodes:
            EntityGraphBuilder().build(
                node, client, include_domain_labels=True, include_local_entities=False
            )

    @staticmethod
    def _domain(client):
        return {q: p for q, p in client.batches.items() if ' SET e :`' in q}

    def test_same_label_gives_one_batch_with_all_rows(self):
        client = self._client()
        self._build(client, [
            self._fact_node('f1', 'ent-1', 'Company'),
            self._fact_node('f2', 'ent-2', 'Company'),
            self._fact_node('f3', 'ent-3', 'Company'),
        ])
        batches = self._domain(client)
        assert len(batches) == 1
        rows = next(iter(batches.values()))
        assert rows == [
            {'entityId': 'ent-1', '_classification': 'Company'},
            {'entityId': 'ent-2', '_classification': 'Company'},
            {'entityId': 'ent-3', '_classification': 'Company'},
        ]

    def test_query_text_is_stable_across_calls(self):
        first, second = self._client(), self._client()
        self._build(first, [self._fact_node('f1', 'ent-1', 'Company')])
        self._build(second, [self._fact_node('f9', 'ent-9', 'Company')])
        assert list(self._domain(first))
        assert list(self._domain(first)) == list(self._domain(second))

    def test_different_labels_give_different_queries(self):
        client = self._client()
        self._build(client, [
            self._fact_node('f1', 'ent-1', 'Company', 'ent-2', 'Person'),
            self._fact_node('f2', 'ent-3', 'Person'),
        ])
        batches = self._domain(client)
        assert len(batches) == 2
        by_label = {('Company' if '`Company`' in q else 'Person'): p for q, p in batches.items()}
        assert [r['entityId'] for r in by_label['Company']] == ['ent-1']
        assert [r['entityId'] for r in by_label['Person']] == ['ent-2', 'ent-3']
