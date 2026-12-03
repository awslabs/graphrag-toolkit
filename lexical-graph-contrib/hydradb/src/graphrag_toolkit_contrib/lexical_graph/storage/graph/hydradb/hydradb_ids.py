# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Map lexical-graph string ids onto HydraDB node ids.

HydraDB node ids are caller-supplied non-negative integers and are the upsert
key. Lexical-graph ids are strings, so each one is stored under a stable 63-bit
hash. The original string is kept on the node. When a hash is already used by
a different string, the next integer is tried.
"""

import hashlib
import json
from typing import Any, Dict, Iterable, List, Optional, Sequence

from graphrag_toolkit.lexical_graph.tenant_id import TenantId

# HydraDB rejects a batch above this size at admission control.
BATCH_LIMIT = 1024
# Stay under signed 64-bit. Zero is a legal node id.
ID_MASK = (1 << 63) - 1
MAX_PROBES = 64
# How many id equalities to OR together in one lookup.
LOOKUP_CHUNK = 48

# Bookkeeping stored on every node. These names are not user metadata.
LG_ID = 'lgId'
LG_KEY = 'lgKey'
LG_KIND = 'lgKind'
LG_PROPS = 'lgProps'
INTERNAL_PROPS = (LG_ID, LG_KEY, LG_KIND, LG_PROPS)

ID_PROPERTY = {
    '__Source__': 'sourceId',
    '__Chunk__': 'chunkId',
    '__Topic__': 'topicId',
    '__Statement__': 'statementId',
    '__Fact__': 'factId',
    '__Entity__': 'entityId',
    '__SYS_Class__': 'sysClassId',
    '__SYS_Config__': 'sysConfigId',
}


def hash_key(text: str) -> int:
    """Stable non-negative 63-bit id for a string."""
    digest = hashlib.blake2b(text.encode('utf-8'), digest_size=8).digest()
    return int.from_bytes(digest, 'big') & ID_MASK


def identity_key(tenant: TenantId, kind: str, string_id: str) -> str:
    """Hash input. Tenant and kind keep two strings from sharing a node."""
    tenant_part = '' if tenant.is_default_tenant() else str(tenant.value)
    return f'{tenant_part}\x1f{kind}\x1f{string_id}'


def physical_label(kind: str, tenant: TenantId) -> str:
    """Same suffix Neo4j gets from TenantId.format_label, without backticks."""
    if tenant.is_default_tenant():
        return kind
    return f'{kind}{tenant.value}__'


def quote_ident(name: str) -> str:
    """Backtick-quote a label, relationship type, or property name."""
    if not isinstance(name, str):
        raise TypeError(f'Cypher identifier must be a string, got {type(name).__name__}')
    return '`' + name.replace('`', '``') + '`'


def coerce_property(value: Any) -> Any:
    """HydraDB properties are int, float, bool, or string. Anything else is JSON."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, default=str)


def dumps_props(props: Dict[str, Any]) -> str:
    return json.dumps(props, sort_keys=True, default=str)


def loads_props(raw: Any) -> Dict[str, Any]:
    if not raw or not isinstance(raw, str):
        return {}
    try:
        loaded = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return loaded if isinstance(loaded, dict) else {}


def chunks(items: Sequence[Any], size: int = BATCH_LIMIT) -> Iterable[Sequence[Any]]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


def clean_props(kind: str, string_id: str, props: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """User properties plus the string id under the kind's usual property name."""
    cleaned: Dict[str, Any] = {}
    id_property = ID_PROPERTY.get(kind)
    if id_property:
        cleaned[id_property] = string_id
    for key, value in (props or {}).items():
        if key in INTERNAL_PROPS or key == 'nodeId':
            continue
        coerced = coerce_property(value)
        if coerced is None:
            continue
        cleaned[str(key)] = coerced
    return cleaned


def merge_props(existing: Optional[Dict[str, Any]], updates: Dict[str, Any]) -> Dict[str, Any]:
    merged = dict(existing or {})
    merged.update(updates)
    return merged


def select_source_rows(rows: List[Dict[str, Any]], owners: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Apply the source-hash rule used by SourceGraphBuilder.

    A row that carries a hash is written only when the stored hash is missing
    or equal to that row's hash. Rows are judged against the hash that was
    already stored, and the last eligible row for an id wins.
    """
    winners: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    for row in rows:
        key = row['lg_key']
        new_hash = row['props'].get('sourceHash')
        owner = owners.get(key)
        if new_hash is not None and owner not in (None, new_hash):
            continue
        if key not in winners:
            order.append(key)
        winners[key] = row
    return [winners[key] for key in order]
