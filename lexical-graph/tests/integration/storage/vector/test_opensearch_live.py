# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Live checks for the OpenSearch (not Amazon OpenSearch Serverless) vector store.

The unit tests mock opensearch-py. These run the toolkit's own VectorStoreFactory
path against a real OpenSearch server: routing, auth, index creation with the
default engine, ingest, refresh, k-NN ordering, metadata filters and tenancy.

Skipped unless OPENSEARCH_TEST_ENDPOINT is set. To run locally:

    # plain HTTP, no auth
    finch run -d --name os-live -p 9200:9200 -e discovery.type=single-node \\
        -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true \\
        opensearchproject/opensearch:3
    OPENSEARCH_TEST_ENDPOINT=http://localhost:9200 \\
        pytest --no-cov tests/integration/storage/vector/test_opensearch_live.py

    # HTTPS with basic auth, verifying the container's demo CA
    finch run -d --name os-live-tls -p 9200:9200 -e discovery.type=single-node \\
        -e OPENSEARCH_INITIAL_ADMIN_PASSWORD='<password>' opensearchproject/opensearch:3
    finch cp os-live-tls:/usr/share/opensearch/config/root-ca.pem /tmp/os-root-ca.pem
    OPENSEARCH_TEST_ENDPOINT=https://localhost:9200 OPENSEARCH_TEST_CA_CERTS=/tmp/os-root-ca.pem \\
        OPENSEARCH_USERNAME=admin OPENSEARCH_PASSWORD='<password>' \\
        pytest --no-cov tests/integration/storage/vector/test_opensearch_live.py

Run it on its own: the unit tests install opensearch-py fakes for the session.
"""

import os
import time
import uuid
from typing import List

import pytest

ENDPOINT = os.environ.get('OPENSEARCH_TEST_ENDPOINT')

# Skip before importing anything: importing the real opensearch-py here would
# shadow the fakes the unit tests install later in the same session.
if not ENDPOINT:
    pytest.skip('set OPENSEARCH_TEST_ENDPOINT to a running OpenSearch server to run this live test', allow_module_level=True)

opensearchpy = pytest.importorskip('opensearchpy')
pytest.importorskip('llama_index.vector_stores.opensearch')

if not getattr(opensearchpy, '__file__', None):
    pytest.skip('opensearch-py is replaced by a unit-test fake; run this file on its own', allow_module_level=True)

from llama_index.core.async_utils import asyncio_run
from llama_index.core.base.embeddings.base import BaseEmbedding
from llama_index.core.schema import QueryBundle, TextNode
from llama_index.core.vector_stores.types import FilterOperator, MetadataFilter, MetadataFilters

from graphrag_toolkit.lexical_graph import GraphRAGConfig, TenantId
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.storage import VectorStoreFactory
from graphrag_toolkit.lexical_graph.storage.constants import INDEX_KEY
from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import MultiTenantVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes import create_os_client

# Three unit vectors and the text each one embeds. A query for "north-ish" is
# closest to north, then east, then south.
VECTORS = {
    'north': [1.0, 0.0, 0.0, 0.0],
    'east': [0.0, 1.0, 0.0, 0.0],
    'south': [-1.0, 0.0, 0.0, 0.0],
    'north-ish': [0.9, 0.3, 0.0, 0.0],
}


class FixedEmbedding(BaseEmbedding):

    def _get_text_embedding(self, text: str) -> List[float]:
        return VECTORS[text]

    def _get_query_embedding(self, query: str) -> List[float]:
        return VECTORS[query]

    async def _aget_query_embedding(self, query: str) -> List[float]:
        return VECTORS[query]


def _client_kwargs():
    kwargs = {}
    ca_certs = os.environ.get('OPENSEARCH_TEST_CA_CERTS')
    if ca_certs:
        kwargs['ca_certs'] = ca_certs
    if os.environ.get('OPENSEARCH_TEST_VERIFY_CERTS', '').lower() == 'false':
        kwargs['verify_certs'] = False
    return kwargs


def _chunk(text, team):
    return TextNode(
        id_=f'chunk-{text}',
        text=text,
        metadata={
            INDEX_KEY: {'index': 'chunk', 'key': f'chunk{text}'.replace('-', '')},
            'chunk': {'chunkId': f'chunk-{text}', 'value': text},
            'source': {'sourceId': f'source-{text}', 'metadata': {'team': team}},
        },
        excluded_embed_metadata_keys=[INDEX_KEY, 'chunk', 'source'],
    )


def _tenant():
    return TenantId(f'live{uuid.uuid4().hex[:8]}')


def _chunk_index(tenant_id, **kwargs):
    store = VectorStoreFactory.for_vector_store(
        ENDPOINT,
        index_names=['chunk'],
        embed_model=FixedEmbedding(),
        dimensions=4,
        client_kwargs=_client_kwargs(),
        **kwargs,
    )
    return MultiTenantVectorStore.wrap(store, tenant_id).get_index('chunk')


@pytest.fixture
def raw_client():
    client = create_os_client(ENDPOINT, is_sigv4_auth=False, **_client_kwargs())
    yield client
    client.close()


@pytest.fixture
def chunk_index(raw_client):
    index = _chunk_index(_tenant())
    yield index
    raw_client.indices.delete(index=index.underlying_index_name(), ignore_unavailable=True)


def _count(raw_client, index):
    return raw_client.count(index=index.underlying_index_name())['count']


def test_http_endpoint_routes_to_opensearch_without_sigv4():
    store = VectorStoreFactory.for_vector_store(
        ENDPOINT, index_names=['chunk'], embed_model=FixedEmbedding(), dimensions=4
    )
    index = store.get_index('chunk')
    assert index.endpoint == ENDPOINT
    assert index.is_sigv4_auth is False


def test_default_engine_creates_the_index(raw_client, chunk_index):
    assert chunk_index.index_exists() is True
    mapping = raw_client.indices.get_mapping(index=chunk_index.underlying_index_name())
    properties = next(iter(mapping.values()))['mappings']['properties']
    assert properties['embedding']['type'] == 'knn_vector'


def test_ingested_chunks_are_searchable_without_waiting(raw_client, chunk_index):
    written = chunk_index.add_embeddings([_chunk(t, 'a') for t in ('north', 'east', 'south')])

    assert len(written) == 3
    assert _count(raw_client, chunk_index) == 3


def test_top_k_returns_nearest_first(chunk_index):
    chunk_index.add_embeddings([_chunk(t, 'a') for t in ('north', 'east', 'south')])

    results = chunk_index.top_k(QueryBundle(query_str='north-ish'), top_k=3)

    assert [r['chunk']['value'] for r in results] == ['north', 'east', 'south']
    assert results[0]['score'] > results[1]['score'] > results[2]['score']


def test_metadata_filter_limits_results(chunk_index):
    chunk_index.add_embeddings([_chunk('north', 'a'), _chunk('east', 'b'), _chunk('south', 'b')])
    filter_config = FilterConfig(MetadataFilters(filters=[
        MetadataFilter(key='team', value='b', operator=FilterOperator.EQ)
    ]))

    results = chunk_index.top_k(QueryBundle(query_str='north-ish'), top_k=3, filter_config=filter_config)

    assert [r['chunk']['value'] for r in results] == ['east', 'south']


def test_tenants_do_not_see_each_others_chunks(raw_client, chunk_index):
    chunk_index.add_embeddings([_chunk('north', 'a')])
    other = _chunk_index(_tenant())
    try:
        other.add_embeddings([_chunk('south', 'a')])

        mine = chunk_index.top_k(QueryBundle(query_str='north-ish'), top_k=5)
        theirs = other.top_k(QueryBundle(query_str='north-ish'), top_k=5)

        assert [r['chunk']['value'] for r in mine] == ['north']
        assert [r['chunk']['value'] for r in theirs] == ['south']
    finally:
        raw_client.indices.delete(index=other.underlying_index_name(), ignore_unavailable=True)


def test_async_client_reaches_the_server(chunk_index):
    async_client = chunk_index.client._os_async_client

    info = asyncio_run(async_client.info())

    assert info['version']['number']


@pytest.mark.skipif(not os.environ.get('OPENSEARCH_USERNAME'), reason='needs a basic-auth endpoint')
def test_wrong_password_is_rejected(monkeypatch):
    monkeypatch.setattr(GraphRAGConfig, 'opensearch_password', 'not-the-password')
    index = _chunk_index(_tenant())

    with pytest.raises(opensearchpy.AuthenticationException):
        index.index_exists()


def test_unreachable_endpoint_fails_fast():
    store = VectorStoreFactory.for_vector_store(
        'http://localhost:1', index_names=['chunk'], embed_model=FixedEmbedding(), dimensions=4
    )
    index = store.get_index('chunk')
    start = time.time()

    with pytest.raises(opensearchpy.ConnectionError):
        index.index_exists()

    assert time.time() - start < 30
