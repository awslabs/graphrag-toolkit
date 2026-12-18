# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Live check that two tenants over one shared vector store never see each other's data.

The unit tests use fake indexes. This runs the wrappers an engine builds
(MultiTenantVectorStore, then ReadOnlyVectorStore) over one real pgvector store,
writes as tenant A, and queries as tenant A and tenant B.

Skipped unless PG_TEST_URI is set. To run locally:

    finch run -d --name pg-isolation-test -p 5432:5432 \\
        -e POSTGRES_PASSWORD=password -e POSTGRES_DB=graphrag pgvector/pgvector:pg16
    PG_TEST_URI=postgresql://postgres:password@localhost:5432/graphrag \\
        pytest tests/integration/storage/vector/test_tenant_isolation_live.py
    finch stop pg-isolation-test && finch rm pg-isolation-test

The server has no TLS, so the test connects with sslmode=disable. Set PG_TEST_SSLMODE
to use another mode. The test makes its own schema and drops it afterwards.

Run it on its own. The unit tests replace psycopg2 with a fake for the whole
session, and this file skips itself when it finds that fake.
"""

import os
import uuid

import pytest
from llama_index.core.embeddings import MockEmbedding
from llama_index.core.schema import QueryBundle, TextNode


psycopg2 = pytest.importorskip('psycopg2')
pytest.importorskip('pgvector')

if not getattr(psycopg2, '__file__', None):
    pytest.skip('psycopg2 is replaced by a unit-test fake; run this file on its own', allow_module_level=True)

from graphrag_toolkit.lexical_graph import TenantId
from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import MultiTenantVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.pg_vector_indexes import PGIndex
from graphrag_toolkit.lexical_graph.storage.vector.read_only_vector_store import ReadOnlyVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore

PG_TEST_URI = os.environ.get('PG_TEST_URI')
PG_TEST_SSLMODE = os.environ.get('PG_TEST_SSLMODE', 'disable')

pytestmark = pytest.mark.skipif(
    not PG_TEST_URI,
    reason='set PG_TEST_URI to a running pgvector Postgres to run this live test',
)

DIMENSIONS = 3


def _admin(sql):
    conn = psycopg2.connect(PG_TEST_URI, sslmode=PG_TEST_SSLMODE)
    conn.autocommit = True
    try:
        conn.cursor().execute(sql)
    finally:
        conn.close()


@pytest.fixture
def schema_name():
    """A schema of this test's own, dropped afterwards with everything in it."""
    name = f'tenant_isolation_{uuid.uuid4().hex[:12]}'
    _admin('CREATE EXTENSION IF NOT EXISTS vector')
    _admin(f'CREATE SCHEMA {name}')
    try:
        yield name
    finally:
        _admin(f'DROP SCHEMA IF EXISTS {name} CASCADE')


def _node(tenant, marker):
    return TextNode(
        id_=f'{tenant}-{marker}',
        text=f'text of {tenant} {marker}',
        metadata={'marker': f'{tenant}-{marker}', 'text': f'text of {tenant} {marker}'},
    )


def _tags(results):
    return {r['marker'] for r in results}


def test_tenant_isolation_shared_vector_store_live(schema_name):
    run = uuid.uuid4().hex[:8]
    shared = VectorStore(indexes={'chunk': PGIndex.for_index(
        'chunk', PG_TEST_URI, schema_name=schema_name, sslmode=PG_TEST_SSLMODE,
        embed_model=MockEmbedding(embed_dim=DIMENSIONS), dimensions=DIMENSIONS,
    )})

    def writer(tenant):
        return MultiTenantVectorStore.wrap(shared, TenantId(value=tenant)).get_index('chunk')

    def reader(tenant):
        # The wrap chain an engine builds for its tenant
        return ReadOnlyVectorStore.wrap(MultiTenantVectorStore.wrap(shared, TenantId(value=tenant))).get_index('chunk')

    node_a, node_b = _node('ta', run), _node('tb', run)
    query = QueryBundle(query_str='anything')

    # Both tenants write first, so both tables exist before anything is read
    writer('ta').add_embeddings([node_a])
    writer('tb').add_embeddings([node_b])

    # Both readers are obtained before either query runs: if the two share one index object, the
    # second call changes the first, and the queries below then see the wrong tenant's rows
    reader_a, reader_b = reader('ta'), reader('tb')

    from_a = reader_a.top_k(query, top_k=10)
    from_b = reader_b.top_k(query, top_k=10)

    assert _tags(from_a) == {node_a.id_}
    assert _tags(from_b) == {node_b.id_}
    assert node_a.text not in str(from_b)
    rows_a = reader_a.get_embeddings([node_a.id_, node_b.id_])
    rows_b = reader_b.get_embeddings([node_a.id_, node_b.id_])
    assert [(r['id'], r['value']) for r in rows_a] == [(node_a.id_, node_a.text)]
    assert [(r['id'], r['value']) for r in rows_b] == [(node_b.id_, node_b.text)]
