# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Integration tests against a real HydraDB.

Skipped unless HYDRADB_URL is set, for example:

    HYDRADB_URL=hydradb://neo4j:local-development-token-32-bytes@127.0.0.1:7687/default
"""

import os
import uuid

import pytest

from graphrag_toolkit.lexical_graph.retrieval.model import ScoredEntity
from graphrag_toolkit.lexical_graph.storage import GraphStoreFactory
from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation
from graphrag_toolkit.lexical_graph.storage.graph.graph_utils import search_string_from
from graphrag_toolkit.lexical_graph.tenant_id import TenantId

from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb import HydraDBGraphStoreFactory

HYDRADB_URL = os.environ.get('HYDRADB_URL')
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not HYDRADB_URL, reason='HYDRADB_URL is not set'),
]


@pytest.fixture(scope='module')
def store():
    GraphStoreFactory.register(HydraDBGraphStoreFactory)
    graph = GraphStoreFactory.for_graph_store(HYDRADB_URL)
    graph.init()
    yield graph
    graph.close()


def _params(row):
    return {'params': [row]}


def test_connect_and_reject_a_bad_token(store):
    rows = store._run('MATCH (n:`__Source__`) RETURN count(*) AS c', {})
    assert rows and 'c' in rows[0]
    bad = GraphStoreFactory.for_graph_store(
        'hydradb://127.0.0.1:7687/default', password='not-the-token'
    )
    with pytest.raises(Exception):
        bad._run('MATCH (n:`__Source__`) RETURN count(*) AS c', {})
    bad.close()


def test_id_round_trip_and_collision(store):
    from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_ids import hash_key
    store._hash_fn = lambda text: 880000
    try:
        suffix = uuid.uuid4().hex[:8]
        alpha, beta = f'{suffix}-alpha', f'{suffix}-beta'
        store.execute_query_with_retry(
            '', _params({'sourceId': alpha, 'title': 'Alpha'}),
            operation=GraphQueryOperation.UPSERT_SOURCE,
        )
        store.execute_query_with_retry(
            '', _params({'sourceId': beta, 'title': 'Beta'}),
            operation=GraphQueryOperation.UPSERT_SOURCE,
        )
        rows = store._run(
            'MATCH (n:`__Source__`) WHERE n.lgId STARTS WITH $prefix '
            'RETURN n.lgId AS lgId, n.id AS id, n.title AS title',
            {'prefix': suffix},
        )
        by_id = {row['lgId']: row for row in rows}
        assert set(by_id) == {alpha, beta}
        assert by_id[alpha]['id'] != by_id[beta]['id']
        assert {by_id[alpha]['title'], by_id[beta]['title']} == {'Alpha', 'Beta'}
    finally:
        store._hash_fn = hash_key


def test_upsert_links_are_idempotent_and_retrieval_round_trips(store):
    store._hash_fn = None
    suffix = uuid.uuid4().hex[:8]
    source_id = f'{suffix}-source'
    chunk_id = f'{suffix}-chunk'
    topic_id = f'{suffix}-topic'
    statement_id = f'{suffix}-statement'
    fact_id = f'{suffix}-fact'
    subject_id = f'{suffix}-subject'
    object_id = f'{suffix}-object'
    keyword = search_string_from(f'River{suffix}')

    store.execute_query_with_retry('', _params({
        'sourceId': source_id, 'title': 'Notes',
    }), operation=GraphQueryOperation.UPSERT_SOURCE)
    store.execute_query_with_retry('', _params({
        'chunk_id': chunk_id, 'text': 'The river is long.',
    }), operation=GraphQueryOperation.UPSERT_CHUNK)
    store.execute_query_with_retry('', _params({
        'chunk_id': chunk_id, 'source_id': source_id,
    }), operation=GraphQueryOperation.LINK_CHUNK_SOURCE)
    store.execute_query_with_retry('', _params({
        'chunk_id': chunk_id, 'source_id': source_id,
    }), operation=GraphQueryOperation.LINK_CHUNK_SOURCE)
    store.execute_query_with_retry('', _params({
        'topic_id': topic_id, 'title': 'Rivers', 'chunk_ids': [{'chunk_id': chunk_id}],
    }), operation=GraphQueryOperation.UPSERT_TOPIC)
    store.execute_query_with_retry('', _params({
        'statement_id': statement_id, 'value': 'The river is long.', 'details': 'measured',
    }), operation=GraphQueryOperation.UPSERT_STATEMENT)
    store.execute_query_with_retry('', _params({
        'statement_id': statement_id, 'chunk_id': chunk_id,
    }), operation=GraphQueryOperation.LINK_STATEMENT_CHUNK)
    store.execute_query_with_retry('', _params({
        'statement_id': statement_id, 'topic_id': topic_id,
    }), operation=GraphQueryOperation.LINK_STATEMENT_TOPIC)
    store.execute_query_with_retry('', _params({
        'e_id': subject_id, 'v': f'River{suffix}', 'e_search_str': keyword, 'ec': 'Thing',
    }), operation=GraphQueryOperation.UPSERT_ENTITY)
    store.execute_query_with_retry('', _params({
        'e_id': object_id, 'v': 'a valley', 'e_search_str': 'a valley', 'ec': 'Place',
    }), operation=GraphQueryOperation.UPSERT_ENTITY)
    store.execute_query_with_retry('', _params({
        'fact_id': fact_id, 'statement_id': statement_id,
        'fact': f'River{suffix} reaches a valley', '_predicate': 'reaches',
    }), operation=GraphQueryOperation.UPSERT_FACT)
    store.execute_query_with_retry('', _params({
        'fact_id': fact_id, 'entity_id': subject_id, '_relationship_type': 'subject',
    }), operation=GraphQueryOperation.LINK_FACT_ENTITY)
    store.execute_query_with_retry('', _params({
        'fact_id': fact_id, 'entity_id': object_id, '_relationship_type': 'object',
    }), operation=GraphQueryOperation.LINK_FACT_ENTITY)
    store.execute_query_with_retry('', _params({
        's_id': subject_id, 'o_id': object_id, 'p': 'reaches',
    }), operation=GraphQueryOperation.LINK_ENTITIES)
    store.execute_query_with_retry('', _params({
        's_id': subject_id, 'o_id': object_id, 'p': 'reaches',
    }), operation=GraphQueryOperation.LINK_ENTITIES)

    edge_count = store._run(
        'MATCH (c:`__Chunk__`)-[:`__EXTRACTED_FROM__`]->(s:`__Source__`) '
        'WHERE c.lgId = $chunk RETURN count(*) AS c',
        {'chunk': chunk_id},
    )
    assert edge_count[0]['c'] == 1

    relation_count = store._run(
        'MATCH (a:`__Entity__`)-[r:`__RELATION__`]->(b:`__Entity__`) '
        'WHERE a.lgId = $src AND r.value = $predicate RETURN count(*) AS c',
        {'src': subject_id, 'predicate': 'reaches'},
    )
    assert relation_count[0]['c'] == 1

    chunks = store.execute_query(
        '', {'chunk_ids': [chunk_id]}, operation=GraphQueryOperation.GET_CHUNKS,
    )
    assert chunks[0]['result']['chunk']['value'] == 'The river is long.'

    found = store.execute_query(
        '', {'keyword': keyword}, operation=GraphQueryOperation.FIND_ENTITIES_BY_KEYWORD,
    )
    scored = [ScoredEntity.model_validate(row['result']) for row in found]
    assert [item.entity.entityId for item in scored] == [subject_id]

    neighbours = store.execute_query('', {
        'entityIds': [subject_id],
        'excludeEntityIds': [subject_id],
        'numNeighbours': 5,
    }, operation=GraphQueryOperation.FIND_ENTITY_NEIGHBORS)
    assert neighbours[0]['result']['others'] == [object_id]

    statements = store.execute_query('', {
        'startId': subject_id, 'statementLimit': 10,
    }, operation=GraphQueryOperation.SEARCH_BY_ENTITY)
    assert statement_id in [row['l'] for row in statements]


def test_tenant_isolation(store):
    source_id = f'tenant-{uuid.uuid4().hex[:8]}'
    for tenant, title in (('acme', 'Acme'), ('beta', 'Beta')):
        store.execute_query_with_retry(
            '', _params({'sourceId': source_id, 'title': title, '__source_hash__': title}),
            operation=GraphQueryOperation.UPSERT_SOURCE,
            tenant_id=TenantId(tenant),
        )
    for tenant, title in (('acme', 'Acme'), ('beta', 'Beta')):
        rows = store.execute_query_with_retry(
            '', {'sourceIds': [source_id]},
            operation=GraphQueryOperation.GET_SOURCE_HASHES,
            tenant_id=TenantId(tenant),
        )
        # title is one of the name keys a collision error would quote.
        assert rows == [{'sourceId': source_id, 'sourceHash': title, 'name': title}]
        leaked = store._run(
            'MATCH (n:`__Source__`) WHERE n.lgId = $id AND n.title = $title RETURN n.lgId AS lgId',
            {'id': source_id, 'title': title},
        )
        # The default-tenant label does not see either tenant's node.
        assert leaked == []


def test_source_id_width_is_kept_after_the_first_record(store):
    tenant = TenantId('width')
    config_id = 'sys_config::source_id_width'
    first = store.execute_query_with_retry(
        '', {'configId': config_id, 'width': 8},
        operation=GraphQueryOperation.RECORD_SOURCE_ID_WIDTH,
        tenant_id=tenant,
    )
    second = store.execute_query_with_retry(
        '', {'configId': config_id, 'width': 32},
        operation=GraphQueryOperation.RECORD_SOURCE_ID_WIDTH,
        tenant_id=tenant,
    )
    recorded = store.execute_query_with_retry(
        '', {},
        operation=GraphQueryOperation.GET_SOURCE_ID_WIDTH,
        tenant_id=tenant,
    )
    assert first == [{'width': 8}]
    assert second == [{'width': 8}]
    assert recorded == [{'width': 8}]


def test_batch_above_1024_rows(store):
    store._hash_fn = None
    prefix = f'batch-{uuid.uuid4().hex[:8]}-'
    items = [{'sourceId': f'{prefix}{i}', 'title': 'row'} for i in range(1025)]
    store.execute_query_with_retry(
        '', {'params': items}, operation=GraphQueryOperation.UPSERT_SOURCE,
    )
    rows = store._run(
        'MATCH (n:`__Source__`) WHERE n.lgId STARTS WITH $prefix RETURN n.lgId AS lgId',
        {'prefix': prefix},
    )
    assert len(rows) == 1025


def test_builders_write_a_small_graph(store):
    """Index path through the real builders, without an embedding model or an LLM."""
    from llama_index.core.schema import RelatedNodeInfo, TextNode
    from llama_index.core.schema import NodeRelationship

    from graphrag_toolkit.lexical_graph.indexing.build.chunk_graph_builder import ChunkGraphBuilder
    from graphrag_toolkit.lexical_graph.indexing.build.entity_graph_builder import EntityGraphBuilder
    from graphrag_toolkit.lexical_graph.indexing.build.entity_relation_graph_builder import EntityRelationGraphBuilder
    from graphrag_toolkit.lexical_graph.indexing.build.fact_graph_builder import FactGraphBuilder
    from graphrag_toolkit.lexical_graph.indexing.build.source_graph_builder import SourceGraphBuilder
    from graphrag_toolkit.lexical_graph.indexing.build.statement_graph_builder import StatementGraphBuilder
    from graphrag_toolkit.lexical_graph.indexing.build.topic_graph_builder import TopicGraphBuilder

    suffix = uuid.uuid4().hex[:8]
    source_id, chunk_id = f'b-{suffix}-s', f'b-{suffix}-c'
    topic_id, statement_id = f'b-{suffix}-t', f'b-{suffix}-st'
    subject_id, object_id, fact_id = f'b-{suffix}-e', f'b-{suffix}-o', f'b-{suffix}-f'
    subject_value = f'Cedar{suffix}'

    SourceGraphBuilder().build(TextNode(
        text='source',
        metadata={'source': {'sourceId': source_id, 'metadata': {'title': 'Cedar'}}},
    ), store)
    ChunkGraphBuilder().build(TextNode(
        text='Cedar grows slowly.',
        metadata={'chunk': {'chunkId': chunk_id, 'metadata': {}}},
        relationships={NodeRelationship.SOURCE: RelatedNodeInfo(node_id=source_id)},
    ), store)
    TopicGraphBuilder().build(TextNode(
        text='trees',
        metadata={'topic': {'topicId': topic_id, 'value': 'Trees', 'chunkIds': [chunk_id]}},
    ), store)
    StatementGraphBuilder().build(TextNode(
        text='Cedar grows slowly.',
        metadata={'statement': {
            'statementId': statement_id, 'topicId': topic_id, 'chunkId': chunk_id,
            'value': 'Cedar grows slowly.', 'details': ['annual rings'],
        }},
    ), store)
    fact = {
        'factId': fact_id,
        'statementId': statement_id,
        'subject': {'entityId': subject_id, 'value': subject_value, 'classification': 'Plant'},
        'predicate': {'value': 'grows'},
        'object': {'entityId': object_id, 'value': 'slowly', 'classification': 'Manner'},
    }
    fact_node = TextNode(text=f'{subject_value} grows slowly', metadata={'fact': fact})
    build_kwargs = {'include_domain_labels': True, 'include_local_entities': False}
    EntityGraphBuilder().build(fact_node, store, **build_kwargs)
    FactGraphBuilder().build(fact_node, store, **build_kwargs)
    EntityRelationGraphBuilder().build(fact_node, store, **build_kwargs)

    found = store.execute_query(
        '', {'keyword': search_string_from(subject_value)},
        operation=GraphQueryOperation.FIND_ENTITIES_BY_KEYWORD,
    )
    assert any(row['result']['entity']['entityId'] == subject_id for row in found)
