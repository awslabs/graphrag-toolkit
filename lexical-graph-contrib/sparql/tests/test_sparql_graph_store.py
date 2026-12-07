# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for SPARQL operation dispatch and lifecycle (no server)."""

import json
import logging

import pytest

from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation
from graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.sparql_graph_store import (
    SPARQLDatabaseClient,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.sparql_endpoint_client import (
    RDFLibHTTPStore,
    SPARQLEndpointClient,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.neptune_iam import (
    NeptuneIAMStore,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.sparql_queries import (
    QUERY_OPERATIONS,
)
from graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.sparql_updates import (
    UPDATE_OPERATIONS,
)


class _FakeClient:
    def __init__(self):
        self.updates = []
        self.queries = []
        self.default_graphs = []
        self.closed = False

    def update(self, sparql):
        self.updates.append(sparql)

    def query(self, sparql, default_graph=None):
        self.queries.append(sparql)
        self.default_graphs.append(default_graph)
        if 'SELECT DISTINCT ?endId ?middleId' in sparql:
            return [{'endId': 'e2'}]
        return [{'l': 'stmt-1'}]

    def close(self):
        self.closed = True


def _store(**kwargs):
    return SPARQLDatabaseClient(query_endpoint='http://ex.test/query', **kwargs)


def test_operation_maps_cover_the_contract_and_width_write_returns_its_value():
    assert QUERY_OPERATIONS & UPDATE_OPERATIONS == {GraphQueryOperation.RECORD_SOURCE_ID_WIDTH}
    assert QUERY_OPERATIONS | UPDATE_OPERATIONS == set(GraphQueryOperation)


def test_node_id_formats_id():
    assert _store().node_id('entityId')


def test_client_property_lazily_builds_and_caches_real_client():
    store = _store()
    client = store.client
    assert isinstance(client, SPARQLEndpointClient)
    assert isinstance(client.store, RDFLibHTTPStore)
    assert store.client is client


def test_client_property_unwraps_secret_password():
    store = _store(username='u', password='pw')
    assert store.client.store._http.auth is not None


def test_client_property_uses_neptune_iam_store():
    store = SPARQLDatabaseClient(
        query_endpoint='https://example.test:8182',
        neptune_iam=True,
        region_name='eu-central-1',
    )
    assert isinstance(store.client.store, NeptuneIAMStore)
    assert store.client.store.query_endpoint == 'https://example.test:8182/sparql'
    store.client.close()


@pytest.mark.parametrize('kwargs, message', [
    ({'update_endpoint': 'https://example.test/update'}, 'one SPARQL endpoint'),
    ({'username': 'user', 'password': 'secret'}, 'Basic authentication'),
    ({'username': 'user'}, 'Basic authentication'),
    ({'password': 'secret'}, 'Basic authentication'),
    ({'headers': {'authorization': 'Bearer token'}}, 'Authorization header'),
    ({'query_endpoint': 'http://example.test/sparql'}, 'HTTPS endpoint'),
    ({'query_endpoint': 'https://user:secret@example.test/sparql'}, 'Basic authentication'),
])
def test_direct_client_rejects_conflicting_iam_configuration(kwargs, message):
    arguments = {'query_endpoint': 'https://example.test/sparql', 'neptune_iam': True, **kwargs}
    with pytest.raises(ValueError, match=message):
        SPARQLDatabaseClient(**arguments)


def test_direct_iam_client_accepts_the_same_query_and_update_endpoint():
    endpoint = 'https://example.test:8182/sparql'
    store = SPARQLDatabaseClient(
        query_endpoint=endpoint, update_endpoint=endpoint,
        neptune_iam=True, region_name='eu-central-1',
    )
    assert store.client.store.query_endpoint == endpoint
    assert store.client.store.update_endpoint == endpoint
    store.client.close()


def test_execute_query_runs_caller_supplied_sparql_directly():
    store = _store()
    fake = _FakeClient()
    store._client = fake

    rows = store._execute_query('SELECT ?l WHERE { VALUES ?l { "stmt-1" } }')

    assert rows == [{'l': 'stmt-1'}]
    assert fake.queries == ['SELECT ?l WHERE { VALUES ?l { "stmt-1" } }']
    assert fake.updates == []


def test_execute_query_rejects_silently_ignored_parameters():
    store = _store()
    store._client = _FakeClient()

    with pytest.raises(ValueError, match='parameter binding is not supported'):
        store._execute_query('SELECT * WHERE { ?s ?p ?o }', {'value': 'ignored'})


def test_semantic_operation_uses_native_update_without_inspecting_query():
    store = _store()
    fake = _FakeClient()
    store._client = fake

    store._execute_operation(
        GraphQueryOperation.UPSERT_ENTITY,
        'intentionally not parsed',
        {'params': [{'e_id': 'e1', 'v': 'Alice'}]},
    )

    assert len(fake.updates) == 1
    assert 'INSERT DATA' in fake.updates[0]
    assert 'entity/e1' in fake.updates[0]
    assert 'tenant/default_' in fake.updates[0]


def test_semantic_read_operation_uses_native_query():
    store = _store()
    fake = _FakeClient()
    store._client = fake

    rows = store._execute_operation(
        GraphQueryOperation.SEARCH_BY_CHUNK,
        'also not parsed',
        {'chunkId': 'c1', 'statementLimit': 3},
    )

    assert rows == [{'l': 'stmt-1'}]
    assert 'SELECT DISTINCT ?l' in fake.queries[0]
    assert fake.default_graphs == [
        'https://awslabs.github.io/graphrag-toolkit/lexical/tenant/default_'
    ]


def test_empty_update_parameters_send_nothing():
    store = _store()
    fake = _FakeClient()
    store._client = fake
    store._execute_operation(
        GraphQueryOperation.UPSERT_ENTITY,
        '',
        {'params': []},
    )
    assert fake.updates == []


def test_getstate_drops_client():
    store = _store()
    store._client = _FakeClient()
    state = store.__getstate__()
    assert store._client is None
    assert state is not None


def test_exit_closes_and_clears_client():
    store = _store()
    fake = _FakeClient()
    store._client = fake
    assert store.__exit__(None, None, None) is False
    assert fake.closed is True
    assert store._client is None


def test_execute_query_emits_debug_timing(caplog):
    store = _store()
    store._client = _FakeClient()
    logger_name = 'graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.sparql_graph_store'
    with caplog.at_level(logging.DEBUG, logger=logger_name):
        store._execute_operation(
            GraphQueryOperation.SEARCH_BY_CHUNK,
            '',
            {'chunkId': 'c1'},
        )
    assert any('search_by_chunk' in record.getMessage() for record in caplog.records)


def test_namespace_kwargs_thread_into_writes_and_reads():
    store = _store(
        lexical_prefix='gt',
        lexical_schema_namespace='https://example.test/schema#',
        lexical_instance_namespace='https://example.test/data/',
        sparql_prefixes={'xsd': 'http://www.w3.org/2001/XMLSchema#'},
    )
    fake = _FakeClient()
    store._client = fake

    store._execute_operation(
        GraphQueryOperation.UPSERT_ENTITY,
        '',
        {'params': [{'e_id': 'e1', 'v': 'Alice'}]},
    )
    assert '<https://example.test/data/entity/e1>' in fake.updates[0]

    store._execute_operation(
        GraphQueryOperation.SEARCH_BY_ENTITIES,
        '',
        {'startId': 'e1', 'endIds': ['e2'], 'statementLimit': 3},
    )
    assert 'PREFIX gt: <https://example.test/schema#>' in fake.queries[0]


def _plain_http_warnings(caplog):
    return [r.getMessage() for r in caplog.records if 'plain HTTP' in r.getMessage()]


@pytest.mark.parametrize('query_endpoint,kwargs', [
    ('http://ex.test/query', {'username': 'u', 'password': 'pw-secret'}),
    ('http://ex.test/query', {'headers': {'Authorization': 'Bearer pw-secret'}}),
    ('http://ex.test/query', {'headers': {'authorization': 'Bearer pw-secret'}}),
    ('http://u:pw-secret@ex.test/query', {}),
    ('https://ex.test/query', {'update_endpoint': 'http://ex.test/update',
                               'username': 'u', 'password': 'pw-secret'}),
])
def test_credentials_over_plain_http_log_a_warning_without_the_secret(caplog, query_endpoint, kwargs):
    with caplog.at_level(logging.WARNING):
        SPARQLDatabaseClient(query_endpoint=query_endpoint, **kwargs)
    warnings = _plain_http_warnings(caplog)
    assert len(warnings) == 1
    assert 'pw-secret' not in warnings[0]


@pytest.mark.parametrize('query_endpoint,kwargs', [
    ('http://localhost:3030/ds/query', {'username': 'u', 'password': 'pw'}),
    ('http://127.0.0.1:3030/ds/query', {'username': 'u', 'password': 'pw'}),
    ('http://[::1]:3030/ds/query', {'headers': {'Authorization': 'Bearer t'}}),
    ('https://ex.test/query', {'username': 'u', 'password': 'pw'}),
    ('http://ex.test/query', {}),
])
def test_no_plain_http_warning_for_loopback_https_or_no_credentials(caplog, query_endpoint, kwargs):
    with caplog.at_level(logging.WARNING):
        SPARQLDatabaseClient(query_endpoint=query_endpoint, **kwargs)
    assert _plain_http_warnings(caplog) == []


def test_non_credential_headers_are_not_masked_or_warned_on(caplog):
    """The seven non-credential headers must stay readable in dumps and must not trigger the plain-HTTP warning."""
    headers = {name: f'value-{i}' for i, name in enumerate([
        'Accept', 'accept-charset', 'Accept-Encoding', 'ACCEPT-LANGUAGE',
        'Cache-Control', 'Content-Type', 'User-Agent',
    ])}
    with caplog.at_level(logging.WARNING):
        store = SPARQLDatabaseClient(query_endpoint='http://ex.test/query', headers=headers)

    assert _plain_http_warnings(caplog) == []
    assert store.model_dump()['headers'] == headers


def test_masking_keeps_the_real_authorization_header_on_requests():
    store = _store(headers={'Authorization': 'Bearer tok-secret'})
    repr(store)
    store.model_dump()

    assert store.headers['Authorization'] == 'Bearer tok-secret'
    assert store.client.store._headers['Authorization'] == 'Bearer tok-secret'


@pytest.mark.parametrize('field', ['query_endpoint', 'update_endpoint'])
@pytest.mark.parametrize('url,masked', [
    ('https://svc:url-secret@ex.test/sparql', 'https://svc:**********@ex.test/sparql'),
    ('https://url-secret@ex.test/sparql', 'https://**********@ex.test/sparql'),
])
def test_endpoint_url_credentials_are_masked_in_repr_and_dumps(field, url, masked):
    endpoints = {'query_endpoint': 'https://ex.test/query'}
    endpoints[field] = url
    store = SPARQLDatabaseClient(**endpoints)

    assert store.model_dump()[field] == masked
    for text in (repr(store), str(store), store.model_dump_json()):
        assert 'url-secret' not in text
    assert getattr(store, field) == url


@pytest.mark.parametrize('header_name', [
    'Authorization', 'authorization', 'Proxy-Authorization', 'X-Api-Key', 'Cookie',
    'X-Custom-Credential', 'Signature', 'X-Request-Origin',
])
def test_headers_outside_the_non_credential_list_are_masked_and_warned_on(caplog, header_name):
    """Every header except the listed non-credential ones must be masked and trigger the plain-HTTP warning."""
    with caplog.at_level(logging.WARNING):
        store = SPARQLDatabaseClient(query_endpoint='http://ex.test/query',
                                     headers={header_name: 'hdr-secret', 'Accept-Language': 'en-CA'})

    assert len(_plain_http_warnings(caplog)) == 1
    assert store.model_dump()['headers'] == {header_name: '**********', 'Accept-Language': 'en-CA'}
    for text in (repr(store), str(store), store.model_dump_json()):
        assert 'hdr-secret' not in text
        assert 'en-CA' in text
    assert store.headers[header_name] == 'hdr-secret'


@pytest.mark.parametrize('kwargs,field', [
    ({'headers': {'Authorization': 'Bearer tok-secret'}}, 'Authorization'),
    ({'query_endpoint': 'https://svc:url-secret@ex.test/query'}, 'query_endpoint'),
    ({'query_endpoint': 'https://url-secret@ex.test/query'}, 'query_endpoint'),
    ({'update_endpoint': 'https://svc:url-secret@ex.test/update'}, 'update_endpoint'),
    ({'username': 'u', 'password': 'pw-secret'}, 'password'),
])
def test_a_store_rebuilt_from_a_masked_dump_is_rejected(kwargs, field):
    """A store built from a masked dump must raise a ValueError naming the masked field."""
    store = SPARQLDatabaseClient(**{'query_endpoint': 'https://ex.test/query', **kwargs})
    dumped = json.loads(store.model_dump_json())

    with pytest.raises(ValueError, match=f'{field}.*masked dump.*supplied again'):
        SPARQLDatabaseClient(**{k: v for k, v in dumped.items() if k in kwargs or k == 'query_endpoint'})
