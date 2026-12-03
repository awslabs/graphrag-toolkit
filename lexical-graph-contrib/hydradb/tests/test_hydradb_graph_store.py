# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json

import pytest

from graphrag_toolkit.lexical_graph.retrieval.model import ScoredEntity
from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation
from graphrag_toolkit.lexical_graph.storage.graph.neo4j_graph_store_factory import NEO4J_SCHEMES
from graphrag_toolkit.lexical_graph.tenant_id import TenantId

from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_graph_store import (
    SCHEME_TO_BOLT,
    HydraDBGraphStore,
    connection_from_url,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_graph_store_factory import (
    HydraDBGraphStoreFactory,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_ids import BATCH_LIMIT
from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_operations import (
    HANDLERS,
    execute,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_session import HydraSession


class MemoryGraph:
    """Just enough of HydraDB to exercise id mapping and writes offline."""

    def __init__(self):
        self.nodes = {}
        self.edges = {}
        self.calls = []

    def run(self, cypher, parameters=None):
        parameters = parameters or {}
        self.calls.append((cypher, parameters))
        if cypher.startswith('UNWIND') and 'MERGE (n {id: row.nodeId})' in cypher:
            label = cypher.split('SET n:', 1)[1].split(',', 1)[0].strip().strip('`')
            for row in parameters['rows']:
                node = self.nodes.setdefault(row['nodeId'], {'labels': set(), 'props': {}})
                node['labels'].add(label)
                for key, value in row.items():
                    if key != 'nodeId':
                        node['props'][key] = value
            return []
        if cypher.startswith('UNWIND') and 'MERGE (s)-' in cypher:
            for row in parameters['rows']:
                self.edges[(row['src'], row['relId'], row['dst'])] = dict(row)
            return []
        if 'n.lgProps AS lgProps' in cypher:
            return [_loaded(node_id, node) for node_id, node in self.nodes.items() if node_id in set(parameters.values())]
        if 'RETURN n.id AS nodeId, n.lgKey AS lgKey' in cypher and 'n.lgKey =' in cypher:
            wanted = set(parameters.values())
            return [
                {'nodeId': node_id, 'lgKey': node['props'].get('lgKey')}
                for node_id, node in self.nodes.items()
                if node['props'].get('lgKey') in wanted
            ]
        if 'RETURN n.id AS nodeId, n.lgKey AS lgKey' in cypher:
            wanted = set(parameters.values())
            return [
                {'nodeId': node_id, 'lgKey': node['props'].get('lgKey') or ''}
                for node_id, node in self.nodes.items()
                if node_id in wanted
            ]
        if 'count(*) AS score' in cypher:
            score = 2 if '__SUBJECT__' in cypher else 1
            return [{'entityId': 'e1', 'value': 'Ada', 'class': 'Person', 'score': score}]
        return []


def _loaded(node_id, node):
    props = node['props']
    return {
        'nodeId': node_id,
        'lgKey': props.get('lgKey'),
        'lgId': props.get('lgId'),
        'lgProps': props.get('lgProps'),
        'sourceHash': props.get('sourceHash'),
        'count': props.get('count'),
        'sourceIdWidth': props.get('sourceIdWidth'),
    }


def _session(memory, tenant=None, hash_fn=None):
    return HydraSession(memory.run, tenant or TenantId(), {}, hash_fn or (lambda text: abs(hash(text)) % 100000))


def test_schemes_do_not_collide_with_neo4j():
    assert set(SCHEME_TO_BOLT).isdisjoint(NEO4J_SCHEMES)


def test_connection_url_maps_to_bolt_and_graph_id():
    parsed = connection_from_url('hydradb://neo4j:tok%3Den@localhost:7687/widgets')
    assert parsed['endpoint_url'] == 'bolt://localhost:7687'
    assert parsed['database'] == 'widgets'
    assert parsed['username'] == 'neo4j'
    assert parsed['password'] == 'tok=en'
    secure = connection_from_url('hydradb+s://db.example:7687')
    assert secure['endpoint_url'] == 'bolt+s://db.example:7687'
    assert secure['database'] == 'default'
    assert connection_from_url('bolt://localhost:7687') is None
    assert connection_from_url('falkordb://localhost:6379') is None


def test_factory_ignores_other_urls_and_records_its_type():
    assert HydraDBGraphStoreFactory.graph_store_type == 'hydradb'
    assert HydraDBGraphStoreFactory().try_create('bolt://localhost:7687') is None
    store = HydraDBGraphStoreFactory().try_create(
        'hydradb://localhost:7687/default', password='token'
    )
    assert isinstance(store, HydraDBGraphStore)
    assert store.endpoint_url == 'bolt://localhost:7687'
    assert store.database == 'default'


def test_password_is_required_and_init_sends_nothing():
    with pytest.raises(ValueError):
        HydraDBGraphStore(endpoint_url='bolt://localhost:7687', password='')
    store = HydraDBGraphStore(endpoint_url='bolt://localhost:7687', password='token')
    calls = []
    store._run = lambda *args, **kwargs: calls.append(args)
    store.init()
    assert calls == []


def test_every_operation_is_implemented():
    assert set(HANDLERS) == set(GraphQueryOperation)


def test_upsert_chunks_batches_at_the_server_limit():
    memory = MemoryGraph()
    session = _session(memory)
    items = [{'string_id': f's{i}', 'props': {'title': 't'}} for i in range(BATCH_LIMIT + 1)]
    session.upsert('__Source__', items)
    writes = [params['rows'] for cypher, params in memory.calls if 'MERGE (n {id: row.nodeId})' in cypher]
    assert [len(rows) for rows in writes] == [BATCH_LIMIT, 1]
    assert all('CREATE INDEX' not in cypher for cypher, _ in memory.calls)


def test_string_ids_round_trip_and_collisions_probe():
    memory = MemoryGraph()
    session = _session(memory, hash_fn=lambda text: 50)
    session.upsert('__Source__', [
        {'string_id': 'alpha', 'props': {}},
        {'string_id': 'beta', 'props': {}},
    ])
    ids = sorted(node_id for node_id, node in memory.nodes.items() if '__Source__' in node['labels'])
    assert ids == [50, 51]
    stored = {json.loads(node['props']['lgProps'])['sourceId']: node['props']['lgId'] for node in memory.nodes.values()}
    assert stored == {'alpha': 'alpha', 'beta': 'beta'}


def test_tenant_label_is_applied_to_writes():
    memory = MemoryGraph()
    session = _session(memory, tenant=TenantId('acme'))
    session.upsert('__Entity__', [{'string_id': 'e1', 'props': {'value': 'Ada'}}])
    labels = next(iter(memory.nodes.values()))['labels']
    assert labels == {'__Entity__acme__'}


def test_source_hash_is_not_replaced_by_a_later_document():
    memory = MemoryGraph()
    session = _session(memory)
    execute(GraphQueryOperation.UPSERT_SOURCE, session, {'params': [{
        'sourceId': 'src', 'title': 'first', '__source_hash__': 'h1',
    }]})
    execute(GraphQueryOperation.UPSERT_SOURCE, session, {'params': [{
        'sourceId': 'src', 'title': 'second', '__source_hash__': 'h2',
    }]})
    node = next(iter(memory.nodes.values()))
    assert node['props']['sourceHash'] == 'h1'
    assert json.loads(node['props']['lgProps'])['title'] == 'first'


def test_edge_rewrite_uses_merge_on_a_stable_relationship_id():
    memory = MemoryGraph()
    session = _session(memory)
    params = {'params': [{'chunk_id': 'c1', 'source_id': 's1'}]}
    execute(GraphQueryOperation.LINK_CHUNK_SOURCE, session, params)
    execute(GraphQueryOperation.LINK_CHUNK_SOURCE, session, params)
    assert len(memory.edges) == 1
    cypher = [text for text, _ in memory.calls if 'MERGE (s)-' in text][0]
    assert 'MERGE (s)-' in cypher
    assert '{id: row.relId}' in cypher
    assert 'CREATE ' not in cypher


def test_keyword_search_returns_the_scored_entity_shape():
    memory = MemoryGraph()
    session = _session(memory)
    rows = execute(
        GraphQueryOperation.FIND_ENTITIES_BY_KEYWORD,
        session,
        {'keyword': 'ada', '_starts_with': True},
    )
    assert len(rows) == 1
    scored = ScoredEntity.model_validate(rows[0]['result'])
    assert scored.entity.entityId == 'e1'
    assert scored.score == 3
    cypher = memory.calls[0][0]
    assert 'STARTS WITH' in cypher
    assert 'CREATE INDEX' not in cypher


def test_handlers_accept_the_parameter_shapes_builders_send():
    """Every operation runs against an empty stand-in and does not raise."""
    memory = MemoryGraph()
    session = _session(memory)
    samples = {
        GraphQueryOperation.UPSERT_SOURCE: {'params': [{'sourceId': 's', 'title': 't', '__source_hash__': 'h'}]},
        GraphQueryOperation.UPSERT_CHUNK: {'params': [{'chunk_id': 'c', 'text': 'body', 'page': 1}]},
        GraphQueryOperation.LINK_CHUNK_SOURCE: {'params': [{'chunk_id': 'c', 'source_id': 's'}]},
        GraphQueryOperation.LINK_CHUNKS: {'params': [{'chunk_id': 'c', 'target_id': 'c2', '_relationship_type': 'next'}]},
        GraphQueryOperation.UPSERT_TOPIC: {'params': [{'topic_id': 't', 'title': 'Trees', 'chunk_ids': [{'chunk_id': 'c'}]}]},
        GraphQueryOperation.UPSERT_STATEMENT: {'params': [{'statement_id': 'st', 'value': 'v', 'details': 'd'}]},
        GraphQueryOperation.LINK_STATEMENT_CHUNK: {'params': [{'statement_id': 'st', 'chunk_id': 'c'}]},
        GraphQueryOperation.LINK_STATEMENT_TOPIC: {'params': [{'statement_id': 'st', 'topic_id': 't'}]},
        GraphQueryOperation.LINK_STATEMENTS: {'params': [{'statement_id': 'st', 'prev_statement_id': 'st0'}]},
        GraphQueryOperation.UPSERT_FACT: {'params': [{'fact_id': 'f', 'statement_id': 'st', 'fact': 'text', '_predicate': 'is'}]},
        GraphQueryOperation.LINK_FACT_ENTITY: {'params': [{'fact_id': 'f', 'entity_id': 'e', '_relationship_type': 'subject'}]},
        GraphQueryOperation.UPSERT_ENTITY: {'params': [{'e_id': 'e', 'v': 'Ada', 'e_search_str': 'ada', 'ec': 'Person'}]},
        GraphQueryOperation.LINK_ENTITIES: {'params': [{'s_id': 'e', 'o_id': 'e2', 'p': 'knows'}]},
        GraphQueryOperation.ADD_ENTITY_TYPE: {'params': [{'entityId': 'e', '_classification': 'Person'}]},
        GraphQueryOperation.UPDATE_GRAPH_SUMMARY: {'params': [{'sc_id': 'c1', 'oc_id': 'c2', 'sc': 'Person', 'oc': 'Place', 'p': 'KNOWS'}]},
        GraphQueryOperation.FIND_COMPLEMENTS: {'params': [{'nId': 'e'}]},
        GraphQueryOperation.FIND_SUBJECTS: {'params': [{'nId': 'e', 'cId': 'e2'}]},
        GraphQueryOperation.COPY_COMPLEMENT_RELATIONSHIPS: {'params': [{'n_id': 'e', 'c_id': 'e2'}]},
        GraphQueryOperation.DELETE_COMPLEMENT: {'params': [{'c_id': 'e2'}]},
        GraphQueryOperation.GET_SOURCE_ID_WIDTH: {},
        GraphQueryOperation.SAMPLE_SOURCE_IDS: {'limit': 5},
        GraphQueryOperation.RECORD_SOURCE_ID_WIDTH: {'configId': 'sys_config::source_id_width', 'width': 8},
        GraphQueryOperation.GET_SOURCE_HASHES: {'sourceIds': ['s']},
        GraphQueryOperation.GET_STATEMENTS: {'statementIds': ['st'], 'limit': 5, 'includeChunkMetadata': True},
        GraphQueryOperation.GET_FACTS: {'statementIds': ['st']},
        GraphQueryOperation.GET_CHUNKS: {'chunk_ids': ['c']},
        GraphQueryOperation.GET_TOPIC: {'topicId': 't', 'statementLimit': 5},
        GraphQueryOperation.SEARCH_BY_CHUNK: {'chunkId': 'c', 'statementLimit': 5},
        GraphQueryOperation.SEARCH_BY_TOPIC: {'nodeId': 't', 'statementLimit': 5},
        GraphQueryOperation.FIND_ENTITIES_BY_KEYWORD: {'keyword': 'ada'},
        GraphQueryOperation.FIND_ENTITIES_BY_CHUNKS: {'nodeIds': ['c'], 'limit': 5},
        GraphQueryOperation.FIND_ENTITIES_BY_TOPICS: {'nodeIds': ['t'], 'limit': 5},
        GraphQueryOperation.FIND_ENTITY_NEIGHBORS: {'entityIds': ['e'], 'excludeEntityIds': [], 'numNeighbours': 3},
        GraphQueryOperation.SCORE_ENTITIES: {'entityIds': ['e']},
        GraphQueryOperation.SEARCH_BY_ENTITY: {'startId': 'e', 'statementLimit': 5},
        GraphQueryOperation.SEARCH_BY_ENTITIES: {'startId': 'e', 'endIds': ['e2'], 'statementLimit': 5},
    }
    assert set(samples) == set(GraphQueryOperation)
    for operation, parameters in samples.items():
        execute(operation, session, parameters)


def test_missing_operation_names_itself():
    class Other:
        value = 'not_a_real_operation'

    with pytest.raises(NotImplementedError, match='not_a_real_operation'):
        execute(Other(), _session(MemoryGraph()), {})
