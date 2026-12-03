# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Bolt writes and reads that stay inside HydraDB's Cypher subset.

Statements auto-commit. The driver call is session.run, not execute_query,
because execute_query opens a Bolt transaction and HydraDB rejects BEGIN.
Node upserts use the UNWIND MERGE form, which is the supported way to write a
node that has no edge in the same statement. Edges are MERGE'd on a stable
integer relationship id so a repeated write does not add a second edge.
"""

from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

from graphrag_toolkit.lexical_graph.tenant_id import TenantId

from .hydradb_ids import (
    BATCH_LIMIT,
    ID_MASK,
    LG_ID,
    LG_KEY,
    LG_KIND,
    LG_PROPS,
    LOOKUP_CHUNK,
    MAX_PROBES,
    chunks,
    clean_props,
    coerce_property,
    dumps_props,
    hash_key,
    identity_key,
    loads_props,
    merge_props,
    physical_label,
    quote_ident,
    select_source_rows,
)


class HydraSession:
    """One lexical-graph tenant talking to one HydraDB graph."""

    def __init__(self,
                 runner: Callable[[str, Optional[dict]], List[dict]],
                 tenant: TenantId,
                 cache: Dict[str, int],
                 hash_fn: Callable[[str], int] = hash_key):
        self.runner = runner
        self.tenant = tenant
        self.cache = cache
        self.hash_fn = hash_fn

    def label(self, kind: str) -> str:
        return physical_label(kind, self.tenant)

    def relationship_id(self, rel_type: str, src: int, dst: int, marker: str = '') -> int:
        return self.hash_fn(f'rel\x1f{rel_type}\x1f{int(src)}\x1f{int(dst)}\x1f{marker}')

    def run(self, cypher: str, parameters: Optional[dict] = None) -> List[dict]:
        return self.runner(cypher, parameters or {})

    def resolve(self, kind: str, string_ids: Iterable[str], create: bool) -> Dict[str, int]:
        """Map string ids to integer node ids. Unknown ids are omitted when create is false."""
        ordered: List[str] = []
        seen = set()
        for string_id in string_ids:
            if string_id is None or string_id == '':
                continue
            text = str(string_id)
            if text not in seen:
                seen.add(text)
                ordered.append(text)
        if not ordered:
            return {}

        resolved: Dict[str, int] = {}
        missing: List[str] = []
        for string_id in ordered:
            key = identity_key(self.tenant, kind, string_id)
            cached = self.cache.get(key)
            if cached is not None:
                resolved[string_id] = cached
            else:
                missing.append(string_id)

        if missing:
            found = self._lookup_keys(kind, missing)
            still: List[str] = []
            for string_id in missing:
                key = identity_key(self.tenant, kind, string_id)
                node_id = found.get(key)
                if node_id is None:
                    still.append(string_id)
                else:
                    self.cache[key] = node_id
                    resolved[string_id] = node_id
            if still and create:
                resolved.update(self._allocate(kind, still))
        return resolved

    def _lookup_keys(self, kind: str, string_ids: Sequence[str]) -> Dict[str, int]:
        label = quote_ident(self.label(kind))
        found: Dict[str, int] = {}
        keys = [identity_key(self.tenant, kind, string_id) for string_id in string_ids]
        for group in chunks(keys, LOOKUP_CHUNK):
            where, params = _or_equals('n', LG_KEY, list(group))
            rows = self.run(
                f'MATCH (n:{label}) WHERE {where} '
                f'RETURN n.id AS nodeId, n.{LG_KEY} AS lgKey',
                params,
            )
            for row in rows:
                if row.get('lgKey') is not None and row.get('nodeId') is not None:
                    found[str(row['lgKey'])] = int(row['nodeId'])
        return found

    def _allocate(self, kind: str, string_ids: Sequence[str]) -> Dict[str, int]:
        pending = [(identity_key(self.tenant, kind, string_id), string_id) for string_id in string_ids]
        offsets = {key: 0 for key, _ in pending}
        reserved: Dict[int, str] = {}
        assigned: Dict[str, int] = {}
        while pending:
            plan = []
            candidate_ids: List[int] = []
            for key, string_id in pending:
                offset = offsets[key]
                if offset >= MAX_PROBES:
                    raise RuntimeError(
                        f'No free integer id for HydraDB node {string_id!r} after {MAX_PROBES} probes'
                    )
                candidate = (self.hash_fn(key) + offset) & ID_MASK
                plan.append((key, string_id, candidate))
                candidate_ids.append(candidate)
            occupied = self._occupied(candidate_ids)
            nxt = []
            claimed = set()
            for key, string_id, candidate in plan:
                owner = reserved.get(candidate, occupied.get(candidate))
                if candidate in claimed or (owner is not None and owner != key):
                    offsets[key] += 1
                    nxt.append((key, string_id))
                    continue
                claimed.add(candidate)
                reserved[candidate] = key
                self.cache[key] = candidate
                assigned[string_id] = candidate
            pending = nxt
        return assigned

    def _occupied(self, node_ids: Sequence[int]) -> Dict[int, str]:
        """Integer ids that already exist, mapped to their lgKey (or '')."""
        occupied: Dict[int, str] = {}
        unique = list(dict.fromkeys(int(node_id) for node_id in node_ids))
        for group in chunks(unique, LOOKUP_CHUNK):
            where, params = _or_equals('n', 'id', list(group))
            rows = self.run(
                f'MATCH (n) WHERE {where} RETURN n.id AS nodeId, n.{LG_KEY} AS lgKey',
                params,
            )
            for row in rows:
                if row.get('nodeId') is None:
                    continue
                key = row.get('lgKey')
                occupied[int(row['nodeId'])] = '' if key is None else str(key)
        return occupied

    def load(self, node_ids: Sequence[int]) -> Dict[int, Dict[str, Any]]:
        loaded: Dict[int, Dict[str, Any]] = {}
        unique = [int(node_id) for node_id in dict.fromkeys(node_ids)]
        if not unique:
            return loaded
        for group in chunks(unique, LOOKUP_CHUNK):
            where, params = _or_equals('n', 'id', list(group))
            rows = self.run(
                'MATCH (n) WHERE ' + where + ' '
                'RETURN n.id AS nodeId, n.lgKey AS lgKey, n.lgId AS lgId, '
                'n.lgProps AS lgProps, n.sourceHash AS sourceHash, '
                'n.count AS count, n.sourceIdWidth AS sourceIdWidth',
                params,
            )
            for row in rows:
                if row.get('nodeId') is None:
                    continue
                props = loads_props(row.get('lgProps'))
                if row.get('sourceHash') is not None:
                    props['sourceHash'] = row['sourceHash']
                if row.get('count') is not None:
                    props['count'] = row['count']
                if row.get('sourceIdWidth') is not None:
                    props['sourceIdWidth'] = row['sourceIdWidth']
                loaded[int(row['nodeId'])] = {
                    'lg_key': row.get('lgKey'),
                    'lg_id': row.get('lgId'),
                    'props': props,
                }
        return loaded

    def nodes_by_string(self, kind: str, string_ids: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        resolved = self.resolve(kind, string_ids, create=False)
        if not resolved:
            return {}
        loaded = self.load(list(resolved.values()))
        out: Dict[str, Dict[str, Any]] = {}
        for string_id, node_id in resolved.items():
            record = loaded.get(node_id)
            if record is not None:
                out[string_id] = record
        return out

    def upsert(self, kind: str, items: List[Dict[str, Any]], hash_guard: bool = False) -> Dict[str, int]:
        """Create or update nodes. items are {string_id, props}."""
        prepared = []
        for item in items:
            string_id = item.get('string_id')
            if string_id is None or string_id == '':
                continue
            string_id = str(string_id)
            prepared.append({
                'string_id': string_id,
                'lg_key': identity_key(self.tenant, kind, string_id),
                'props': clean_props(kind, string_id, item.get('props')),
            })
        if not prepared:
            return {}

        resolved = self.resolve(kind, [row['string_id'] for row in prepared], create=True)
        existing = self.load(list(resolved.values()))
        owners = {}
        existing_props = {}
        for row in prepared:
            node_id = resolved[row['string_id']]
            record = existing.get(node_id) or {}
            props = record.get('props') or {}
            existing_props[row['lg_key']] = props
            owners[row['lg_key']] = props.get('sourceHash')

        chosen = select_source_rows(prepared, owners) if hash_guard else _last_by_key(prepared)
        write_rows = []
        for row in chosen:
            node_id = resolved[row['string_id']]
            merged = merge_props(existing_props.get(row['lg_key']), row['props'])
            write_rows.append(_node_row(node_id, row['lg_key'], row['string_id'], kind, merged))
        self._write_nodes(self.label(kind), write_rows)
        return resolved

    def link(self,
             src_kind: str,
             dst_kind: str,
             rel_type: str,
             pairs: List[Dict[str, Any]],
             discriminate_on: Optional[str] = None) -> None:
        """MERGE a directed edge for each pair. Endpoints are created if absent.

        pairs are {src, dst, props}. discriminate_on names a property that is
        part of the relationship identity. EXTRACTED_FROM has none, so a second
        write of the same pair hits the same relationship id.
        """
        usable = [pair for pair in pairs if pair.get('src') and pair.get('dst')]
        if not usable:
            return
        self.upsert(src_kind, [{'string_id': pair['src'], 'props': {}} for pair in usable])
        self.upsert(dst_kind, [{'string_id': pair['dst'], 'props': {}} for pair in usable])
        src_ids = self.resolve(src_kind, [pair['src'] for pair in usable], create=False)
        dst_ids = self.resolve(dst_kind, [pair['dst'] for pair in usable], create=False)
        rows = []
        for pair in usable:
            src_id = src_ids.get(str(pair['src']))
            dst_id = dst_ids.get(str(pair['dst']))
            if src_id is None or dst_id is None:
                continue
            props = {}
            for key, value in (pair.get('props') or {}).items():
                coerced = coerce_property(value)
                if coerced is not None:
                    props[str(key)] = coerced
            marker = ''
            if discriminate_on:
                marker = str(props.get(discriminate_on, ''))
            rel_id = self.relationship_id(rel_type, src_id, dst_id, marker)
            row = {'src': src_id, 'dst': dst_id, 'relId': rel_id}
            row.update(props)
            rows.append(row)
        self._write_edges(self.label(src_kind), self.label(dst_kind), rel_type, rows)

    def delete_nodes(self, kind: str, string_ids: Sequence[str]) -> None:
        resolved = self.resolve(kind, string_ids, create=False)
        if not resolved:
            return
        rows = [{'nodeId': node_id} for node_id in resolved.values()]
        for group in chunks(rows, BATCH_LIMIT):
            self.run(
                'UNWIND $rows AS row MATCH (n {id: row.nodeId}) DETACH DELETE n',
                {'rows': list(group)},
            )
        for string_id in resolved:
            self.cache.pop(identity_key(self.tenant, kind, string_id), None)

    def _write_nodes(self, label: str, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return
        groups: Dict[tuple, List[Dict[str, Any]]] = {}
        for row in rows:
            keys = tuple(sorted(key for key in row.keys() if key != 'nodeId'))
            groups.setdefault(keys, []).append(row)
        label_sql = quote_ident(label)
        for keys, group_rows in groups.items():
            assignments = ', '.join(
                f'n.{quote_ident(key)} = row.{quote_ident(key)}' for key in keys
            )
            cypher = f'UNWIND $rows AS row MERGE (n {{id: row.nodeId}}) SET n:{label_sql}'
            if assignments:
                cypher += f', {assignments}'
            for group in chunks(group_rows, BATCH_LIMIT):
                self.run(cypher, {'rows': list(group)})

    def _write_edges(self, src_label: str, dst_label: str, rel_type: str, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return
        groups: Dict[tuple, List[Dict[str, Any]]] = {}
        for row in rows:
            keys = tuple(sorted(key for key in row.keys() if key not in ('src', 'dst', 'relId')))
            groups.setdefault(keys, []).append(row)
        match = (
            f'MATCH (s:{quote_ident(src_label)} {{id: row.src}}), '
            f'(d:{quote_ident(dst_label)} {{id: row.dst}})'
        )
        merge = f'MERGE (s)-[r:{quote_ident(rel_type)} {{id: row.relId}}]->(d)'
        for keys, group_rows in groups.items():
            cypher = f'UNWIND $rows AS row {match} {merge}'
            if keys:
                assignments = ', '.join(
                    f'r.{quote_ident(key)} = row.{quote_ident(key)}' for key in keys
                )
                cypher += f' SET {assignments}'
            for group in chunks(group_rows, BATCH_LIMIT):
                self.run(cypher, {'rows': list(group)})


def _node_row(node_id: int, lg_key: str, string_id: str, kind: str, props: Dict[str, Any]) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        'nodeId': int(node_id),
        LG_KEY: lg_key,
        LG_ID: string_id,
        LG_KIND: kind,
    }
    stored = {}
    for key, value in props.items():
        coerced = coerce_property(value)
        if coerced is None or key in (LG_ID, LG_KEY, LG_KIND, LG_PROPS):
            continue
        stored[key] = coerced
        row[key] = coerced
    row[LG_PROPS] = dumps_props(stored)
    return row


def _last_by_key(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    winners: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    for row in rows:
        key = row['lg_key']
        if key not in winners:
            order.append(key)
        winners[key] = row
    return [winners[key] for key in order]


def _or_equals(binding: str, prop: str, values: Sequence[Any]):
    parts = []
    params = {}
    for index, value in enumerate(values):
        name = f'p{index}'
        parts.append(f'{binding}.{prop} = ${name}')
        params[name] = value
    return ' OR '.join(parts), params
