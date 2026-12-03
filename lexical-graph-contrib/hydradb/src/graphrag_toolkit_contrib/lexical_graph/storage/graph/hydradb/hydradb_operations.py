# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Lexical-graph operations expressed in HydraDB's Cypher subset.

The Cypher that the builders and retrievers assemble is not sent. Each
operation is a small set of statements HydraDB accepts, and the rows are
shaped the way the callers already read them.
"""

from typing import Any, Dict, List, Optional, Sequence, Set

from graphrag_toolkit.lexical_graph.indexing.constants import (
    LOCAL_ENTITY_CLASSIFICATION,
    SOURCE_HASH_PARAM,
)
from graphrag_toolkit.lexical_graph.indexing.source_id_collision import NAME_KEYS
from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation
from graphrag_toolkit.lexical_graph.storage.graph.graph_utils import label_from
from graphrag_toolkit.lexical_graph.versioning import (
    BUILD_TIMESTAMP,
    EXTRACT_TIMESTAMP,
    TIMESTAMP_LOWER_BOUND,
    TIMESTAMP_UPPER_BOUND,
    VALID_FROM,
    VALID_TO,
    VERSION_INDEPENDENT_ID_FIELDS,
)

from .hydradb_ids import LOOKUP_CHUNK, chunks, identity_key, loads_props, quote_ident
from .hydradb_session import HydraSession

SOURCE = '__Source__'
CHUNK = '__Chunk__'
TOPIC = '__Topic__'
STATEMENT = '__Statement__'
FACT = '__Fact__'
ENTITY = '__Entity__'
SYS_CLASS = '__SYS_Class__'
SYS_CONFIG = '__SYS_Config__'

EXTRACTED_FROM = '__EXTRACTED_FROM__'
MENTIONED_IN = '__MENTIONED_IN__'
BELONGS_TO = '__BELONGS_TO__'
PREVIOUS = '__PREVIOUS__'
SUPPORTS = '__SUPPORTS__'
SUBJECT = '__SUBJECT__'
OBJECT = '__OBJECT__'
RELATION = '__RELATION__'
SYS_RELATION = '__SYS_RELATION__'


def execute(operation: GraphQueryOperation, session: HydraSession, parameters: Optional[dict]) -> List[Any]:
    handler = HANDLERS.get(operation)
    if handler is None:
        raise NotImplementedError(
            f'Operation {operation.value!r} is not implemented by the HydraDB backend'
        )
    return handler(session, parameters or {})


def _rows(parameters: dict) -> List[dict]:
    if not parameters:
        return []
    if 'params' in parameters:
        return [row for row in (parameters.get('params') or []) if isinstance(row, dict)]
    return []


def _positive_int(value: Any, default: int, name: str) -> int:
    result = default if value is None else int(value)
    if result < 1:
        raise ValueError(f'{name} must be greater than zero')
    return result


def _text(value: Any) -> Optional[str]:
    if value is None or value == '':
        return None
    return str(value)


def _where_equals(binding: str, prop: str, values: Sequence[Any]):
    parts = []
    params: Dict[str, Any] = {}
    for index, value in enumerate(values):
        name = f'p{index}'
        parts.append(f'{binding}.{prop} = ${name}')
        params[name] = value
    return ' OR '.join(parts), params


def _scored(entity_id: str, value: Any, classification: Any, score: Any) -> dict:
    return {
        'result': {
            'entity': {
                'entityId': entity_id,
                'value': '' if value is None else value,
                'class': '' if classification is None else classification,
            },
            'score': float(score or 0),
        }
    }


def _versioning(metadata: Dict[str, Any]) -> Dict[str, Any]:
    raw_fields = metadata.get(VERSION_INDEPENDENT_ID_FIELDS, '')
    if isinstance(raw_fields, str) and raw_fields:
        id_fields = raw_fields.split(';')
    else:
        id_fields = []

    def as_int(key, default):
        value = metadata.get(key)
        if value is None or value == '':
            return default
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    return {
        'valid_from': as_int(VALID_FROM, TIMESTAMP_LOWER_BOUND),
        'valid_to': as_int(VALID_TO, TIMESTAMP_UPPER_BOUND),
        'extract_timestamp': as_int(EXTRACT_TIMESTAMP, TIMESTAMP_LOWER_BOUND),
        'build_timestamp': as_int(BUILD_TIMESTAMP, TIMESTAMP_LOWER_BOUND),
        'id_fields': id_fields,
    }


def _public_props(props: Dict[str, Any]) -> Dict[str, Any]:
    hidden = {'lgId', 'lgKey', 'lgKind', 'lgProps'}
    return {key: value for key, value in props.items() if key not in hidden}


def _rel(name: str) -> str:
    return f'__{str(name).strip().upper()}__'


# Writes -----------------------------------------------------------------------


def _upsert_source(session: HydraSession, parameters: dict) -> List[Any]:
    items = []
    for row in _rows(parameters):
        string_id = _text(row.get('sourceId'))
        if not string_id:
            continue
        props = {key: value for key, value in row.items() if key != 'sourceId'}
        if SOURCE_HASH_PARAM in props:
            props['sourceHash'] = props.pop(SOURCE_HASH_PARAM)
        items.append({'string_id': string_id, 'props': props})
    session.upsert(SOURCE, items, hash_guard=True)
    return []


def _upsert_chunk(session: HydraSession, parameters: dict) -> List[Any]:
    items = []
    for row in _rows(parameters):
        string_id = _text(row.get('chunk_id') or row.get('chunkId'))
        if not string_id:
            continue
        props = {}
        for key, value in row.items():
            if key in ('chunk_id', 'chunkId', 'text'):
                continue
            props[key] = value
        if 'text' in row and row['text'] is not None:
            props['value'] = row['text']
        items.append({'string_id': string_id, 'props': props})
    session.upsert(CHUNK, items)
    return []


def _link_chunk_source(session: HydraSession, parameters: dict) -> List[Any]:
    pairs = []
    for row in _rows(parameters):
        src, dst = _text(row.get('chunk_id')), _text(row.get('source_id'))
        if src and dst:
            pairs.append({'src': src, 'dst': dst, 'props': {}})
    session.link(CHUNK, SOURCE, EXTRACTED_FROM, pairs)
    return []


def _link_chunks(session: HydraSession, parameters: dict) -> List[Any]:
    grouped: Dict[str, List[dict]] = {}
    for row in _rows(parameters):
        src, dst = _text(row.get('chunk_id')), _text(row.get('target_id'))
        rel_name = row.get('_relationship_type')
        if not (src and dst and rel_name):
            continue
        grouped.setdefault(_rel(rel_name), []).append({'src': src, 'dst': dst, 'props': {}})
    for rel_type, pairs in grouped.items():
        session.link(CHUNK, CHUNK, rel_type, pairs)
    return []


def _upsert_topic(session: HydraSession, parameters: dict) -> List[Any]:
    items = []
    pairs = []
    for row in _rows(parameters):
        string_id = _text(row.get('topic_id'))
        if not string_id:
            continue
        items.append({'string_id': string_id, 'props': {'value': row.get('title')}})
        for chunk in row.get('chunk_ids') or []:
            chunk_id = chunk.get('chunk_id') if isinstance(chunk, dict) else chunk
            chunk_id = _text(chunk_id)
            if chunk_id:
                pairs.append({'src': string_id, 'dst': chunk_id, 'props': {}})
    session.upsert(TOPIC, items)
    session.link(TOPIC, CHUNK, MENTIONED_IN, pairs)
    return []


def _upsert_statement(session: HydraSession, parameters: dict) -> List[Any]:
    items = []
    for row in _rows(parameters):
        string_id = _text(row.get('statement_id'))
        if not string_id:
            continue
        items.append({
            'string_id': string_id,
            'props': {'value': row.get('value'), 'details': row.get('details')},
        })
    session.upsert(STATEMENT, items)
    return []


def _link_statement_chunk(session: HydraSession, parameters: dict) -> List[Any]:
    pairs = [
        {'src': _text(row.get('statement_id')), 'dst': _text(row.get('chunk_id')), 'props': {}}
        for row in _rows(parameters)
    ]
    session.link(STATEMENT, CHUNK, MENTIONED_IN, [pair for pair in pairs if pair['src'] and pair['dst']])
    return []


def _link_statement_topic(session: HydraSession, parameters: dict) -> List[Any]:
    pairs = [
        {'src': _text(row.get('statement_id')), 'dst': _text(row.get('topic_id')), 'props': {}}
        for row in _rows(parameters)
    ]
    session.link(STATEMENT, TOPIC, BELONGS_TO, [pair for pair in pairs if pair['src'] and pair['dst']])
    return []


def _link_statements(session: HydraSession, parameters: dict) -> List[Any]:
    pairs = [
        {'src': _text(row.get('statement_id')), 'dst': _text(row.get('prev_statement_id')), 'props': {}}
        for row in _rows(parameters)
    ]
    session.link(STATEMENT, STATEMENT, PREVIOUS, [pair for pair in pairs if pair['src'] and pair['dst']])
    return []


def _upsert_fact(session: HydraSession, parameters: dict) -> List[Any]:
    items = []
    pairs = []
    for row in _rows(parameters):
        fact_id, statement_id = _text(row.get('fact_id')), _text(row.get('statement_id'))
        if not fact_id:
            continue
        items.append({
            'string_id': fact_id,
            'props': {'value': row.get('fact'), 'relation': row.get('_predicate')},
        })
        if statement_id:
            pairs.append({'src': fact_id, 'dst': statement_id, 'props': {}})
    session.upsert(FACT, items)
    session.link(FACT, STATEMENT, SUPPORTS, pairs)
    return []


def _link_fact_entity(session: HydraSession, parameters: dict) -> List[Any]:
    grouped: Dict[str, List[dict]] = {}
    for row in _rows(parameters):
        fact_id, entity_id = _text(row.get('fact_id')), _text(row.get('entity_id'))
        rel_name = row.get('_relationship_type')
        if not (fact_id and entity_id and rel_name):
            continue
        grouped.setdefault(_rel(rel_name), []).append({'src': entity_id, 'dst': fact_id, 'props': {}})
    for rel_type, pairs in grouped.items():
        session.link(ENTITY, FACT, rel_type, pairs)
    return []


def _upsert_entity(session: HydraSession, parameters: dict) -> List[Any]:
    items = []
    for row in _rows(parameters):
        string_id = _text(row.get('e_id') or row.get('entityId'))
        if not string_id:
            continue
        props = {}
        if 'v' in row:
            props['value'] = row.get('v')
        if 'e_search_str' in row:
            props['search_str'] = row.get('e_search_str')
        if 'ec' in row:
            props['class'] = row.get('ec')
        for key in ('typed_value', 'datatype', 'value', 'search_str', 'class'):
            if key in row and key not in props:
                props[key] = row.get(key)
        items.append({'string_id': string_id, 'props': props})
    session.upsert(ENTITY, items)
    return []


def _link_entities(session: HydraSession, parameters: dict) -> List[Any]:
    pairs = []
    for row in _rows(parameters):
        src = _text(row.get('s_id'))
        dst = _text(row.get('o_id') or row.get('c_id'))
        if not (src and dst):
            continue
        pairs.append({'src': src, 'dst': dst, 'props': {'value': row.get('p')}})
    session.link(ENTITY, ENTITY, RELATION, pairs, discriminate_on='value')
    return []


def _add_entity_type(session: HydraSession, parameters: dict) -> List[Any]:
    grouped: Dict[str, List[str]] = {}
    for row in _rows(parameters):
        string_id = _text(row.get('entityId'))
        classification = row.get('_classification')
        if not string_id or not classification:
            continue
        grouped.setdefault(label_from(str(classification)), []).append(string_id)
    for domain_label, string_ids in grouped.items():
        if not domain_label:
            continue
        resolved = session.resolve(ENTITY, string_ids, create=False)
        rows = []
        for string_id, node_id in resolved.items():
            rows.append({
                'nodeId': node_id,
                'lgId': string_id,
                'lgKey': identity_key(session.tenant, ENTITY, string_id),
                'lgKind': ENTITY,
            })
        # The domain label is a second label on the entity node. One SET label
        # per statement, so each classification is its own batch.
        label_sql = quote_ident(domain_label)
        cypher = (
            'UNWIND $rows AS row MERGE (n {id: row.nodeId}) '
            f'SET n:{label_sql}, n.lgId = row.lgId, n.lgKey = row.lgKey, n.lgKind = row.lgKind'
        )
        for group in chunks(rows, 1024):
            session.run(cypher, {'rows': list(group)})
    return []


def _update_graph_summary(session: HydraSession, parameters: dict) -> List[Any]:
    node_delta: Dict[str, Dict[str, Any]] = {}
    edge_delta: Dict[tuple, int] = {}
    for row in _rows(parameters):
        sc_id, oc_id = _text(row.get('sc_id')), _text(row.get('oc_id'))
        if not sc_id or not oc_id:
            continue
        same = sc_id == oc_id
        amount = 2 if same else 1
        for string_id, value in ((sc_id, row.get('sc')), (oc_id, row.get('oc'))):
            slot = node_delta.setdefault(string_id, {'value': value, 'delta': 0})
            slot['delta'] += amount
            if value is not None:
                slot['value'] = value
        edge_delta[(sc_id, oc_id, str(row.get('p') or ''))] = edge_delta.get(
            (sc_id, oc_id, str(row.get('p') or '')), 0
        ) + amount

    existing = session.nodes_by_string(SYS_CLASS, list(node_delta))
    items = []
    for string_id, slot in node_delta.items():
        current = (existing.get(string_id) or {}).get('props', {}).get('count') or 0
        items.append({
            'string_id': string_id,
            'props': {'value': slot.get('value'), 'count': int(current) + int(slot['delta'])},
        })
    session.upsert(SYS_CLASS, items)

    resolved = session.resolve(SYS_CLASS, [node for edge in edge_delta for node in edge[:2]], create=False)
    pairs = []
    for (src, dst, predicate), amount in edge_delta.items():
        src_id, dst_id = resolved.get(src), resolved.get(dst)
        if src_id is None or dst_id is None:
            continue
        rel_id = session.relationship_id(SYS_RELATION, src_id, dst_id, predicate)
        current = _relationship_count(session, SYS_RELATION, rel_id)
        pairs.append({
            'src': src,
            'dst': dst,
            'props': {'value': predicate, 'count': current + int(amount)},
        })
    session.link(SYS_CLASS, SYS_CLASS, SYS_RELATION, pairs, discriminate_on='value')
    return []


def _relationship_count(session: HydraSession, rel_type: str, rel_id: int) -> int:
    rows = session.run(
        f'MATCH ()-[r:{quote_ident(rel_type)} {{id: $relId}}]->() RETURN r.count AS count',
        {'relId': rel_id},
    )
    if not rows or rows[0].get('count') is None:
        return 0
    return int(rows[0]['count'])


def _find_complements(session: HydraSession, parameters: dict) -> List[Any]:
    out = []
    for row in _rows(parameters):
        string_id = _text(row.get('nId') or row.get('n_id'))
        if not string_id:
            continue
        found = session.nodes_by_string(ENTITY, [string_id])
        record = found.get(string_id)
        if not record:
            continue
        props = record['props']
        if props.get('class') == LOCAL_ENTITY_CLASSIFICATION:
            continue
        search = props.get('search_str')
        if search is None:
            continue
        label = quote_ident(session.label(ENTITY))
        matches = session.run(
            f'MATCH (c:{label}) WHERE c.search_str = $search AND c.class = $local '
            f'RETURN c.lgId AS lgId',
            {'search': search, 'local': LOCAL_ENTITY_CLASSIFICATION},
        )
        for match in matches:
            if match.get('lgId') and match['lgId'] != string_id:
                out.append({'n_id': string_id, 'c_id': match['lgId']})
    return out


def _find_subjects(session: HydraSession, parameters: dict) -> List[Any]:
    out = []
    for row in _rows(parameters):
        n_id = _text(row.get('nId') or row.get('n_id'))
        c_id = _text(row.get('cId') or row.get('c_id'))
        if not n_id or not c_id:
            continue
        found = session.nodes_by_string(ENTITY, [n_id, c_id])
        if n_id in found and c_id in found:
            out.append({'n_id': n_id, 'c_id': c_id})
    return out


def _copy_complements(session: HydraSession, parameters: dict) -> List[Any]:
    for row in _rows(parameters):
        n_id = _text(row.get('n_id') or row.get('nId'))
        c_id = _text(row.get('c_id') or row.get('cId'))
        if not n_id or not c_id:
            continue
        resolved = session.resolve(ENTITY, [n_id, c_id], create=False)
        complement_id = resolved.get(c_id)
        if complement_id is None:
            continue
        label = quote_ident(session.label(ENTITY))
        relations = session.run(
            f'MATCH (s)-[r:{quote_ident(RELATION)}]->(c:{label} {{id: $cid}}) '
            f'RETURN s.lgId AS subjectId, r.value AS value',
            {'cid': complement_id},
        )
        facts = session.run(
            f'MATCH (c:{label} {{id: $cid}})-[:{quote_ident(OBJECT)}]->(f) '
            f'RETURN f.lgId AS factId',
            {'cid': complement_id},
        )
        session.link(ENTITY, ENTITY, RELATION, [
            {'src': rel['subjectId'], 'dst': n_id, 'props': {'value': rel.get('value') or ''}}
            for rel in relations if rel.get('subjectId')
        ], discriminate_on='value')
        session.link(ENTITY, FACT, OBJECT, [
            {'src': n_id, 'dst': fact['factId'], 'props': {}}
            for fact in facts if fact.get('factId')
        ])
        loaded = session.load([complement_id] + ([resolved[n_id]] if n_id in resolved else []))
        complement_props = (loaded.get(complement_id) or {}).get('props') or {}
        subject_props = (loaded.get(resolved.get(n_id)) or {}).get('props') or {}
        updates = {}
        for key in ('typed_value', 'datatype'):
            if subject_props.get(key) is None and complement_props.get(key) is not None:
                updates[key] = complement_props[key]
        if updates:
            session.upsert(ENTITY, [{'string_id': n_id, 'props': updates}])
    return []


def _delete_complement(session: HydraSession, parameters: dict) -> List[Any]:
    string_ids = []
    for row in _rows(parameters):
        string_id = _text(row.get('c_id') or row.get('cId'))
        if string_id:
            string_ids.append(string_id)
    session.delete_nodes(ENTITY, string_ids)
    return []


def _source_id_width(session: HydraSession, parameters: dict) -> List[Any]:
    del parameters
    label = quote_ident(session.label(SYS_CONFIG))
    rows = session.run(
        f'MATCH (c:{label}) RETURN c.lgId AS configId, c.sourceIdWidth AS width',
        {},
    )
    return [{'width': row['width']} for row in rows if row.get('width') is not None]


def _sample_source_ids(session: HydraSession, parameters: dict) -> List[Any]:
    limit = _positive_int(parameters.get('limit'), 100, 'limit')
    label = quote_ident(session.label(SOURCE))
    rows = session.run(
        f'MATCH (s:{label}) RETURN s.lgId AS sourceId ORDER BY sourceId LIMIT $limit',
        {'limit': limit},
    )
    return [{'sourceId': row['sourceId']} for row in rows if row.get('sourceId')]


def _record_source_id_width(session: HydraSession, parameters: dict) -> List[Any]:
    config_id = _text(parameters.get('configId'))
    width = parameters.get('width')
    if not config_id:
        return []
    existing = session.nodes_by_string(SYS_CONFIG, [config_id])
    if config_id in existing:
        return [{'width': existing[config_id]['props'].get('sourceIdWidth')}]
    session.upsert(SYS_CONFIG, [{'string_id': config_id, 'props': {'sourceIdWidth': width}}])
    return [{'width': width}]


def _source_hashes(session: HydraSession, parameters: dict) -> List[Any]:
    source_ids = [str(value) for value in (parameters.get('sourceIds') or []) if value]
    if not source_ids:
        return []
    found = session.nodes_by_string(SOURCE, source_ids)
    out = []
    for source_id in source_ids:
        record = found.get(source_id)
        if not record:
            continue
        props = record['props']
        name = None
        for key in NAME_KEYS:
            if props.get(key):
                name = str(props[key])
                break
        out.append({
            'sourceId': source_id,
            'sourceHash': props.get('sourceHash'),
            'name': name,
        })
    return out


# Reads -----------------------------------------------------------------------


def _entity_scores(session: HydraSession, where_sql: str, params: dict, limit: Optional[int] = None) -> List[dict]:
    label = quote_ident(session.label(ENTITY))
    totals: Dict[str, int] = {}
    info: Dict[str, dict] = {}
    for rel_type in (SUBJECT, OBJECT):
        rows = session.run(
            f'MATCH (e:{label})-[:{quote_ident(rel_type)}]->() WHERE {where_sql} '
            f'RETURN e.lgId AS entityId, e.value AS value, e.class AS class, count(*) AS score',
            params,
        )
        for row in rows:
            entity_id = row.get('entityId')
            if not entity_id:
                continue
            info[entity_id] = row
            totals[entity_id] = totals.get(entity_id, 0) + int(row.get('score') or 0)
    ranked = sorted(totals.items(), key=lambda item: item[1], reverse=True)
    if limit is not None:
        ranked = ranked[:limit]
    return [
        _scored(entity_id, info[entity_id].get('value'), info[entity_id].get('class'), score)
        for entity_id, score in ranked
    ]


def _entities_for_keyword(session: HydraSession, parameters: dict) -> List[Any]:
    keyword = parameters.get('keyword')
    if not keyword:
        return []
    params: Dict[str, Any] = {'keyword': keyword}
    search = 'e.search_str STARTS WITH $keyword' if parameters.get('_starts_with') else 'e.search_str = $keyword'
    classification = parameters.get('classification')
    if classification is not None:
        params['classification'] = classification
        if parameters.get('_classification_starts_with'):
            kind = 'e.class STARTS WITH $classification'
        else:
            kind = 'e.class = $classification'
    else:
        params['local'] = LOCAL_ENTITY_CLASSIFICATION
        kind = 'e.class <> $local'
    return _entity_scores(session, f'{search} AND {kind}', params)


def _entities_for_anchors(session: HydraSession, parameters: dict, kind: str, rel_type: str) -> List[Any]:
    node_ids = [str(value) for value in (parameters.get('nodeIds') or []) if value]
    if not node_ids:
        return []
    limit = _positive_int(parameters.get('limit'), 100, 'limit')
    found: Dict[str, dict] = {}
    anchor = quote_ident(session.label(kind))
    statement = quote_ident(session.label(STATEMENT))
    entity = quote_ident(session.label(ENTITY))
    fact_rel = quote_ident(SUPPORTS)
    anchor_rel = quote_ident(rel_type)
    for group in chunks(node_ids, LOOKUP_CHUNK):
        where, params = _where_equals('a', 'lgId', list(group))
        for direction in (SUBJECT, OBJECT):
            rows = session.run(
                f'MATCH (a:{anchor})<-[:{anchor_rel}]-(s:{statement})<-[:{fact_rel}]-(f)'
                f'<-[:{quote_ident(direction)}]-(e:{entity}) '
                f'WHERE {where} '
                f'RETURN DISTINCT e.lgId AS entityId, e.value AS value, e.class AS class',
                params,
            )
            for row in rows:
                entity_id = row.get('entityId')
                if not entity_id or row.get('class') == LOCAL_ENTITY_CLASSIFICATION:
                    continue
                found[entity_id] = row
    if not found:
        return []
    where, params = _where_equals('e', 'lgId', list(found))
    scored = _entity_scores(session, where, params, limit=limit)
    return scored


def _entities_by_chunks(session: HydraSession, parameters: dict) -> List[Any]:
    return _entities_for_anchors(session, parameters, CHUNK, MENTIONED_IN)


def _entities_by_topics(session: HydraSession, parameters: dict) -> List[Any]:
    return _entities_for_anchors(session, parameters, TOPIC, BELONGS_TO)


def _score_entities(session: HydraSession, parameters: dict) -> List[Any]:
    entity_ids = [str(value) for value in (parameters.get('entityIds') or []) if value]
    if not entity_ids:
        return []
    where, params = _where_equals('e', 'lgId', entity_ids)
    return _entity_scores(session, where, params)


def _neighbors(session: HydraSession, parameters: dict) -> List[Any]:
    entity_ids = [str(value) for value in (parameters.get('entityIds') or []) if value]
    if not entity_ids:
        return []
    excluded = {str(value) for value in (parameters.get('excludeEntityIds') or []) if value}
    limit = _positive_int(parameters.get('numNeighbours'), 5, 'numNeighbours')
    resolved = session.resolve(ENTITY, entity_ids, create=False)
    out = []
    for entity_id in entity_ids:
        node_id = resolved.get(entity_id)
        if node_id is None:
            continue
        candidates = _relation_neighbors(session, node_id)
        candidates = {
            other_id: info
            for other_id, info in candidates.items()
            if other_id not in excluded and info.get('class') != LOCAL_ENTITY_CLASSIFICATION
        }
        if not candidates:
            continue
        where, params = _where_equals('e', 'lgId', list(candidates))
        scored = _entity_scores(session, where, params)
        top = [row['result']['entity']['entityId'] for row in scored[:limit]]
        # Neighbours with no subject or object edge still exist; append them
        # after the scored ones so a relation with no facts is not dropped.
        for other_id in candidates:
            if other_id not in top and len(top) < limit:
                top.append(other_id)
        start = session.nodes_by_string(ENTITY, [entity_id]).get(entity_id, {})
        props = start.get('props') or {}
        out.append({
            'result': {
                'entity': {
                    'entityId': entity_id,
                    'value': props.get('value') or '',
                    'class': props.get('class') or '',
                },
                'others': top,
            }
        })
    return out


def _relation_neighbors(session: HydraSession, node_id: int) -> Dict[str, dict]:
    label = quote_ident(session.label(ENTITY))
    rel = quote_ident(RELATION)
    found: Dict[str, dict] = {}
    queries = (
        f'MATCH (a:{label} {{id: $id}})-[:{rel}]->(b:{label}) '
        f'RETURN b.lgId AS lgId, b.value AS value, b.class AS class',
        f'MATCH (b:{label})-[:{rel}]->(a:{label} {{id: $id}}) '
        f'RETURN b.lgId AS lgId, b.value AS value, b.class AS class',
    )
    for cypher in queries:
        for row in session.run(cypher, {'id': node_id}):
            other_id = row.get('lgId')
            if other_id:
                found[other_id] = row
    return found


def _search_by_chunk(session: HydraSession, parameters: dict) -> List[Any]:
    chunk_id = _text(parameters.get('chunkId') or parameters.get('nodeId'))
    if not chunk_id:
        return []
    limit = _positive_int(parameters.get('statementLimit'), 100, 'statementLimit')
    statement = quote_ident(session.label(STATEMENT))
    topic = quote_ident(session.label(TOPIC))
    chunk = quote_ident(session.label(CHUNK))
    rows = session.run(
        f'MATCH (l:{statement})-[:{quote_ident(BELONGS_TO)}]->(t:{topic})'
        f'-[:{quote_ident(MENTIONED_IN)}]->(c:{chunk}) '
        f'WHERE c.lgId = $chunkId RETURN DISTINCT l.lgId AS l LIMIT $limit',
        {'chunkId': chunk_id, 'limit': limit},
    )
    return [{'l': row['l']} for row in rows if row.get('l')]


def _search_by_topic(session: HydraSession, parameters: dict) -> List[Any]:
    topic_id = _text(parameters.get('nodeId') or parameters.get('topicId'))
    if not topic_id:
        return []
    limit = _positive_int(parameters.get('statementLimit'), 100, 'statementLimit')
    rows = session.run(
        f'MATCH (l:{quote_ident(session.label(STATEMENT))})-[:{quote_ident(BELONGS_TO)}]->'
        f'(t:{quote_ident(session.label(TOPIC))}) '
        f'WHERE t.lgId = $topicId RETURN DISTINCT l.lgId AS l LIMIT $limit',
        {'topicId': topic_id, 'limit': limit},
    )
    return [{'l': row['l']} for row in rows if row.get('l')]


def _search_by_entity(session: HydraSession, parameters: dict) -> List[Any]:
    start_id = _text(parameters.get('startId'))
    if not start_id:
        return []
    limit = _positive_int(parameters.get('statementLimit'), 100, 'statementLimit')
    resolved = session.resolve(ENTITY, [start_id], create=False)
    node_id = resolved.get(start_id)
    if node_id is None:
        return []
    rows = session.run(
        f'MATCH (e:{quote_ident(session.label(ENTITY))} {{id: $id}})'
        f'-[:{quote_ident(SUBJECT)}]->(f)'
        f'-[:{quote_ident(SUPPORTS)}]->(s:{quote_ident(session.label(STATEMENT))}) '
        f'RETURN DISTINCT s.lgId AS lgId',
        {'id': node_id},
    )
    statement_ids = [row['lgId'] for row in rows if row.get('lgId')]
    return _limited_statements(session, statement_ids, limit)


def _search_by_entities(session: HydraSession, parameters: dict) -> List[Any]:
    start_id = _text(parameters.get('startId'))
    end_ids = {_text(value) for value in (parameters.get('endIds') or []) if _text(value)}
    if not start_id or not end_ids:
        return []
    limit = _positive_int(parameters.get('statementLimit'), 100, 'statementLimit')
    included = _entities_on_paths(session, start_id, end_ids)
    if len(included) < 2:
        return []
    fact_ids = _facts_between(session, included)
    if not fact_ids:
        return []
    statement_ids = _statements_for_facts(session, fact_ids)
    return _limited_statements(session, statement_ids, limit)


def _entities_on_paths(session: HydraSession, start_id: str, end_ids: Set[str]) -> Set[str]:
    """Undirected __RELATION__ paths of one or two hops from start to an end id."""
    resolved = session.resolve(ENTITY, [start_id], create=False)
    if start_id not in resolved:
        return set()
    first = _adjacent(session, [start_id])
    included = {start_id}
    hit = False
    for other in first.get(start_id, ()):
        if other in end_ids:
            included.add(other)
            hit = True
    frontier = [node for node in first.get(start_id, ()) if node != start_id]
    second = _adjacent(session, frontier) if frontier else {}
    for middle, others in second.items():
        for other in others:
            if other in end_ids and other != start_id:
                included.add(middle)
                included.add(other)
                hit = True
    return included if hit else set()


def _adjacent(session: HydraSession, string_ids: Sequence[str]) -> Dict[str, Set[str]]:
    adjacency: Dict[str, Set[str]] = {string_id: set() for string_id in string_ids}
    if not string_ids:
        return adjacency
    label = quote_ident(session.label(ENTITY))
    rel = quote_ident(RELATION)
    for group in chunks(list(string_ids), LOOKUP_CHUNK):
        where, params = _where_equals('a', 'lgId', list(group))
        queries = (
            f'MATCH (a:{label})-[:{rel}]->(b:{label}) WHERE {where} '
            f'RETURN a.lgId AS src, b.lgId AS dst',
            f'MATCH (b:{label})-[:{rel}]->(a:{label}) WHERE {where} '
            f'RETURN a.lgId AS src, b.lgId AS dst',
        )
        for cypher in queries:
            for row in session.run(cypher, params):
                src, dst = row.get('src'), row.get('dst')
                if src and dst and src in adjacency:
                    adjacency[src].add(dst)
    return adjacency


def _facts_between(session: HydraSession, entity_ids: Set[str]) -> List[str]:
    label = quote_ident(session.label(ENTITY))
    fact_ids: List[str] = []
    seen = set()
    ids = list(entity_ids)
    for group in chunks(ids, LOOKUP_CHUNK):
        where, params = _where_equals('s', 'lgId', list(group))
        rows = session.run(
            f'MATCH (s:{label})-[:{quote_ident(SUBJECT)}]->(f)'
            f'<-[:{quote_ident(OBJECT)}]-(o:{label}) '
            f'WHERE {where} RETURN s.lgId AS subjectId, o.lgId AS objectId, f.lgId AS factId',
            params,
        )
        for row in rows:
            fact_id = row.get('factId')
            if fact_id and row.get('objectId') in entity_ids and fact_id not in seen:
                seen.add(fact_id)
                fact_ids.append(fact_id)
    return fact_ids


def _statements_for_facts(session: HydraSession, fact_ids: Sequence[str]) -> List[str]:
    label_f = quote_ident(session.label(FACT))
    label_s = quote_ident(session.label(STATEMENT))
    found: List[str] = []
    seen = set()
    for group in chunks(list(fact_ids), LOOKUP_CHUNK):
        where, params = _where_equals('f', 'lgId', list(group))
        rows = session.run(
            f'MATCH (f:{label_f})-[:{quote_ident(SUPPORTS)}]->(s:{label_s}) '
            f'WHERE {where} RETURN DISTINCT s.lgId AS lgId',
            params,
        )
        for row in rows:
            if row.get('lgId') and row['lgId'] not in seen:
                seen.add(row['lgId'])
                found.append(row['lgId'])
    return found


def _limited_statements(session: HydraSession, statement_ids: Sequence[str], limit: int) -> List[dict]:
    expanded = _with_previous(session, statement_ids)
    out = []
    seen = set()
    for statement_id in expanded:
        if statement_id in seen:
            continue
        seen.add(statement_id)
        out.append({'l': statement_id})
        if len(out) >= limit:
            break
    return out


def _with_previous(session: HydraSession, statement_ids: Sequence[str]) -> List[str]:
    ordered: List[str] = []
    seen = set()
    for statement_id in statement_ids:
        if statement_id not in seen:
            seen.add(statement_id)
            ordered.append(statement_id)
    if not ordered:
        return []
    label = quote_ident(session.label(STATEMENT))
    rel = quote_ident(PREVIOUS)
    extra: List[str] = []
    for group in chunks(ordered, LOOKUP_CHUNK):
        where, params = _where_equals('s', 'lgId', list(group))
        queries = (
            f'MATCH (s:{label})-[:{rel}]->(p) WHERE {where} RETURN p.lgId AS lgId',
            f'MATCH (p)-[:{rel}]->(s:{label}) WHERE {where} RETURN p.lgId AS lgId',
        )
        for cypher in queries:
            for row in session.run(cypher, params):
                if row.get('lgId'):
                    extra.append(row['lgId'])
    for statement_id in extra:
        if statement_id not in seen:
            seen.add(statement_id)
            ordered.append(statement_id)
    return ordered


def _get_topic(session: HydraSession, parameters: dict) -> List[Any]:
    topic_id = _text(parameters.get('topicId'))
    if not topic_id:
        return []
    limit = _positive_int(parameters.get('statementLimit'), 100, 'statementLimit')
    resolved = session.resolve(TOPIC, [topic_id], create=False)
    node_id = resolved.get(topic_id)
    if node_id is None:
        return []
    rows = session.run(
        f'MATCH (f)-[:{quote_ident(SUPPORTS)}]->(s:{quote_ident(session.label(STATEMENT))})'
        f'-[:{quote_ident(BELONGS_TO)}]->(t:{quote_ident(session.label(TOPIC))} {{id: $id}}) '
        f'RETURN s.lgId AS id, s.value AS statement, s.details AS details, f.lgId AS factId',
        {'id': node_id},
    )
    grouped: Dict[str, dict] = {}
    for row in rows:
        statement_id = row.get('id')
        if not statement_id:
            continue
        slot = grouped.setdefault(statement_id, {
            'statement': row.get('statement') or '',
            'details': row.get('details'),
            'score': 0,
            'facts': set(),
        })
        if row.get('factId'):
            slot['facts'].add(row['factId'])
        slot['score'] = len(slot['facts'])
    ranked = sorted(grouped.values(), key=lambda item: item['score'], reverse=True)
    return [
        {'statement': item['statement'], 'details': item['details']}
        for item in ranked[:limit]
    ]


def _get_chunks(session: HydraSession, parameters: dict) -> List[Any]:
    chunk_ids = parameters.get('chunk_ids') or parameters.get('nodeIds') or []
    chunk_ids = [str(value) for value in chunk_ids if value]
    if not chunk_ids:
        return []
    found = session.nodes_by_string(CHUNK, chunk_ids)
    out = []
    for chunk_id in chunk_ids:
        record = found.get(chunk_id)
        if not record:
            continue
        out.append({
            'result': {
                'chunk': {
                    'chunkId': chunk_id,
                    'value': record['props'].get('value'),
                }
            }
        })
    return out


def _get_facts(session: HydraSession, parameters: dict) -> List[Any]:
    statement_ids = [str(value) for value in (parameters.get('statementIds') or []) if value]
    if not statement_ids:
        return []
    label_s = quote_ident(session.label(STATEMENT))
    grouped: Dict[str, List[str]] = {}
    for group in chunks(statement_ids, LOOKUP_CHUNK):
        where, params = _where_equals('l', 'lgId', list(group))
        rows = session.run(
            f'MATCH (f:{quote_ident(session.label(FACT))})-[:{quote_ident(SUPPORTS)}]->(l:{label_s}) '
            f'WHERE {where} RETURN l.lgId AS statementId, f.value AS factValue',
            params,
        )
        for row in rows:
            statement_id = row.get('statementId')
            if not statement_id:
                continue
            values = grouped.setdefault(statement_id, [])
            fact_value = row.get('factValue')
            if fact_value is not None and fact_value not in values:
                values.append(fact_value)
    return [{'statementId': statement_id, 'facts': facts} for statement_id, facts in grouped.items()]


def _get_statements(session: HydraSession, parameters: dict) -> List[Any]:
    statement_ids = [str(value) for value in (parameters.get('statementIds') or []) if value]
    if not statement_ids:
        return []
    include_metadata = bool(parameters.get('includeChunkMetadata'))
    topics = _statement_topics(session, statement_ids)
    placement = _statement_placement(session, statement_ids)
    grouped: Dict[str, dict] = {}
    topic_index: Dict[str, Dict[str, dict]] = {}
    seen_chunks: Dict[str, Dict[str, set]] = {}
    seen_statements: Dict[str, Dict[str, set]] = {}

    for statement_id in statement_ids:
        topic = topics.get(statement_id)
        place = placement.get(statement_id)
        if not topic or not place:
            continue
        source_id = place['sourceId']
        if source_id not in grouped:
            source_props = dict(place.get('source_props') or {})
            source_props.setdefault('sourceId', source_id)
            grouped[source_id] = {
                'score': 0,
                'source': {
                    'sourceId': source_id,
                    'metadata': source_props,
                    'versioning': _versioning(source_props),
                },
                'topics': [],
            }
            topic_index[source_id] = {}
            seen_chunks[source_id] = {}
            seen_statements[source_id] = {}
        topic_id = topic['topicId']
        if topic_id not in topic_index[source_id]:
            slot = {
                'topic': topic.get('topic') or '',
                'topicId': topic_id,
                'chunks': [],
                'statements': [],
            }
            topic_index[source_id][topic_id] = slot
            grouped[source_id]['topics'].append(slot)
            seen_chunks[source_id][topic_id] = set()
            seen_statements[source_id][topic_id] = set()
        topic_slot = topic_index[source_id][topic_id]
        chunk_id = place['chunkId']
        if chunk_id not in seen_chunks[source_id][topic_id]:
            metadata = dict(place.get('chunk_props') or {}) if include_metadata else {}
            if include_metadata:
                metadata.setdefault('chunkId', chunk_id)
                if place.get('chunk_value') is not None:
                    metadata['value'] = place['chunk_value']
            topic_slot['chunks'].append({
                'chunkId': chunk_id,
                'value': None,
                'metadata': metadata,
            })
            seen_chunks[source_id][topic_id].add(chunk_id)
        if statement_id not in seen_statements[source_id][topic_id]:
            topic_slot['statements'].append({
                'statementId': statement_id,
                'statement': topic.get('statement') or '',
                'facts': [],
                'details': topic.get('details'),
                'chunkId': chunk_id,
                'score': 0,
            })
            seen_statements[source_id][topic_id].add(statement_id)

    results = []
    for result in grouped.values():
        result['score'] = sum(
            len(topic['statements']) / len(topic['chunks'])
            for topic in result['topics']
            if topic['chunks']
        )
        results.append({'result': result})
    results.sort(key=lambda row: row['result']['score'], reverse=True)
    if parameters.get('limit') is not None:
        results = results[:_positive_int(parameters.get('limit'), 1, 'limit')]
    return results


def _statement_topics(session: HydraSession, statement_ids: Sequence[str]) -> Dict[str, dict]:
    out: Dict[str, dict] = {}
    label_s = quote_ident(session.label(STATEMENT))
    label_t = quote_ident(session.label(TOPIC))
    for group in chunks(list(statement_ids), LOOKUP_CHUNK):
        where, params = _where_equals('l', 'lgId', list(group))
        rows = session.run(
            f'MATCH (l:{label_s})-[:{quote_ident(BELONGS_TO)}]->(t:{label_t}) WHERE {where} '
            f'RETURN l.lgId AS statementId, l.value AS statementValue, l.details AS details, '
            f't.lgId AS topicId, t.value AS topicValue',
            params,
        )
        for row in rows:
            statement_id = row.get('statementId')
            if statement_id and statement_id not in out:
                out[statement_id] = {
                    'statement': row.get('statementValue'),
                    'details': row.get('details'),
                    'topicId': row.get('topicId'),
                    'topic': row.get('topicValue'),
                }
    return out


def _statement_placement(session: HydraSession, statement_ids: Sequence[str]) -> Dict[str, dict]:
    out: Dict[str, dict] = {}
    label_s = quote_ident(session.label(STATEMENT))
    label_c = quote_ident(session.label(CHUNK))
    label_src = quote_ident(session.label(SOURCE))
    for group in chunks(list(statement_ids), LOOKUP_CHUNK):
        where, params = _where_equals('l', 'lgId', list(group))
        rows = session.run(
            f'MATCH (l:{label_s})-[:{quote_ident(MENTIONED_IN)}]->(c:{label_c})'
            f'-[:{quote_ident(EXTRACTED_FROM)}]->(s:{label_src}) WHERE {where} '
            f'RETURN l.lgId AS statementId, c.lgId AS chunkId, c.value AS chunkValue, '
            f'c.lgProps AS chunkProps, s.lgId AS sourceId, s.lgProps AS sourceProps',
            params,
        )
        for row in rows:
            statement_id = row.get('statementId')
            if not statement_id or statement_id in out:
                continue
            source_props = _public_props(loads_props(row.get('sourceProps')))
            if row.get('sourceId'):
                source_props.setdefault('sourceId', row['sourceId'])
            chunk_props = _public_props(loads_props(row.get('chunkProps')))
            out[statement_id] = {
                'chunkId': row.get('chunkId'),
                'chunk_value': row.get('chunkValue'),
                'chunk_props': chunk_props,
                'sourceId': row.get('sourceId'),
                'source_props': source_props,
            }
    return out


HANDLERS = {
    GraphQueryOperation.UPSERT_SOURCE: _upsert_source,
    GraphQueryOperation.UPSERT_CHUNK: _upsert_chunk,
    GraphQueryOperation.LINK_CHUNK_SOURCE: _link_chunk_source,
    GraphQueryOperation.LINK_CHUNKS: _link_chunks,
    GraphQueryOperation.UPSERT_TOPIC: _upsert_topic,
    GraphQueryOperation.UPSERT_STATEMENT: _upsert_statement,
    GraphQueryOperation.LINK_STATEMENT_CHUNK: _link_statement_chunk,
    GraphQueryOperation.LINK_STATEMENT_TOPIC: _link_statement_topic,
    GraphQueryOperation.LINK_STATEMENTS: _link_statements,
    GraphQueryOperation.UPSERT_FACT: _upsert_fact,
    GraphQueryOperation.LINK_FACT_ENTITY: _link_fact_entity,
    GraphQueryOperation.UPSERT_ENTITY: _upsert_entity,
    GraphQueryOperation.LINK_ENTITIES: _link_entities,
    GraphQueryOperation.ADD_ENTITY_TYPE: _add_entity_type,
    GraphQueryOperation.UPDATE_GRAPH_SUMMARY: _update_graph_summary,
    GraphQueryOperation.FIND_COMPLEMENTS: _find_complements,
    GraphQueryOperation.FIND_SUBJECTS: _find_subjects,
    GraphQueryOperation.COPY_COMPLEMENT_RELATIONSHIPS: _copy_complements,
    GraphQueryOperation.DELETE_COMPLEMENT: _delete_complement,
    GraphQueryOperation.GET_SOURCE_ID_WIDTH: _source_id_width,
    GraphQueryOperation.SAMPLE_SOURCE_IDS: _sample_source_ids,
    GraphQueryOperation.RECORD_SOURCE_ID_WIDTH: _record_source_id_width,
    GraphQueryOperation.GET_SOURCE_HASHES: _source_hashes,
    GraphQueryOperation.GET_STATEMENTS: _get_statements,
    GraphQueryOperation.GET_FACTS: _get_facts,
    GraphQueryOperation.GET_CHUNKS: _get_chunks,
    GraphQueryOperation.GET_TOPIC: _get_topic,
    GraphQueryOperation.SEARCH_BY_CHUNK: _search_by_chunk,
    GraphQueryOperation.SEARCH_BY_TOPIC: _search_by_topic,
    GraphQueryOperation.FIND_ENTITIES_BY_KEYWORD: _entities_for_keyword,
    GraphQueryOperation.FIND_ENTITIES_BY_CHUNKS: _entities_by_chunks,
    GraphQueryOperation.FIND_ENTITIES_BY_TOPICS: _entities_by_topics,
    GraphQueryOperation.FIND_ENTITY_NEIGHBORS: _neighbors,
    GraphQueryOperation.SCORE_ENTITIES: _score_entities,
    GraphQueryOperation.SEARCH_BY_ENTITY: _search_by_entity,
    GraphQueryOperation.SEARCH_BY_ENTITIES: _search_by_entities,
}
