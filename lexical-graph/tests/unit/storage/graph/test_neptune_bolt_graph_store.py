# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for the opt-in Bolt read transport for Neptune Database (neptune-db+bolt://)."""

import datetime
import functools
import gc
import json
import pickle
import sys
import threading
import time
from unittest.mock import MagicMock, Mock, patch

import boto3
import pytest

neo4j = pytest.importorskip('neo4j')

from neo4j import graph as neo4j_graph
from neo4j import time as neo4j_time
from neo4j.exceptions import (
    BrokenRecordError,
    ClientError,
    DatabaseError,
    ResultConsumedError,
    ServiceUnavailable,
)

from graphrag_toolkit.lexical_graph.errors import GraphQueryError
from graphrag_toolkit.lexical_graph.storage.graph.neptune_bolt_graph_store import (
    UnsupportedBoltValue,
    is_write_query,
    neptune_bolt_auth,
    new_bolt_auth,
    to_https_value,
)
from graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores import (
    NEPTUNE_DATABASE_BOLT,
    NEPTUNE_DB_DNS,
    NeptuneDatabaseClient,
    NeptuneDatabaseGraphStoreFactory,
)

HOST = f'cluster.abc.us-west-2.{NEPTUNE_DB_DNS}'
BOLT_MODULE = 'graphrag_toolkit.lexical_graph.storage.graph.neptune_bolt_graph_store'
HTTPS_MODULE = 'graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores'


def _bolt_store(**kwargs):
    return NeptuneDatabaseGraphStoreFactory().try_create(f'{NEPTUNE_DATABASE_BOLT}{HOST}', **kwargs)


@pytest.fixture
def https_client():
    """Patches in a real neptunedata client, which has the real exception classes and makes no call on creation."""
    with patch(f'{HTTPS_MODULE}.GraphRAGConfig') as mock_config:
        mock_config.session.client.side_effect = lambda service, **kwargs: boto3.client(
            service, region_name='us-west-2', endpoint_url=kwargs['endpoint_url']
        )
        yield mock_config


class _Result:
    """Records that, like the driver's, can't be read once their session has closed."""

    def __init__(self, session, records):
        self._session = session
        self._records = records

    def __iter__(self):
        if self._session.closed:
            raise ResultConsumedError(self, 'session closed')
        return iter([Mock(items=Mock(return_value=list(r.items()))) for r in self._records])


def _with_driver(store, records=()):
    """Attaches a mock driver whose session returns the given rows."""
    driver = MagicMock()
    session = MagicMock(closed=False)
    session.run.side_effect = lambda *args: _Result(session, records)
    driver.session.return_value.__enter__.return_value = session
    driver.session.return_value.__exit__.side_effect = lambda *args: setattr(session, 'closed', True)
    store._driver = driver
    return driver, session


class TestIsWriteQuery:

    @pytest.mark.parametrize('cypher', [
        'MERGE (n:`__Entity__` {entityId: $id})',
        'UNWIND $params AS p MATCH (s {id: p.s}) CREATE (s)-[:R]->(t)',
        'MATCH (n) SET n.x = 1',
        'MATCH (n) DETACH DELETE n',
        'MATCH (n) REMOVE n.x',
        'CALL neptune.algo.pageRank()',
        'merge (n {id: 1})',
        'MATCH (n)\nWITH n\nSET n.y = 2',
        'MATCH (n) WITH n LIMIT 1SET n.x = 1',
        'MATCH (n) WHERE n.x = 1DELETE n',
    ])
    def test_write_clauses_are_writes(self, cypher):
        """A query with a write clause must be classed as a write."""
        assert is_write_query(cypher)

    @pytest.mark.parametrize('cypher', [
        'RETURN 1',
        'MATCH (n) RETURN n.createdAt',
        'MATCH (n) WHERE n.dataset = $d RETURN n.value',
        'MATCH (n) WHERE n.offset > 1 RETURN count(n)',
        'MATCH (n) RETURN n.reset, n.settings, n.removed, n.deleted_at, n._set, n.x1_create',
        'MATCH (c:`__Chunk__`) WHERE c.chunkId IN $ids RETURN c.value AS value SKIP 0 LIMIT 10',
    ])
    def test_reads_are_not_writes(self, cypher):
        """A query without a write clause must be classed as a read, even when names contain write words."""
        assert not is_write_query(cypher)

    def test_write_word_in_string_literal_is_treated_as_write(self):
        """A write word inside a string literal must send the query over HTTPS, the safe side."""
        assert is_write_query("MATCH (n) WHERE n.value CONTAINS 'create' RETURN n.value")


class TestRouting:

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_read_goes_over_bolt(self, mock_config):
        """A read must run over Bolt and not call the HTTPS client."""
        store = _bolt_store()
        _, session = _with_driver(store, records=[{'v': 1}])

        results = store.execute_query('MATCH (n) RETURN n.v AS v', {'k': 'x'})

        assert results == [{'v': 1}]
        session.run.assert_called_once()
        mock_config.session.client.return_value.execute_open_cypher_query.assert_not_called()

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_read_session_uses_read_access_mode(self, mock_config):
        """A Bolt read must open its session in read mode."""
        import neo4j
        store = _bolt_store()
        driver, _ = _with_driver(store)

        store.execute_query('MATCH (n) RETURN n.v AS v')

        driver.session.assert_called_once_with(default_access_mode=neo4j.READ_ACCESS)

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_write_goes_over_https(self, mock_config):
        """A write must run over HTTPS and not open a Bolt session."""
        https = mock_config.session.client.return_value
        https.execute_open_cypher_query.return_value = {'results': [{'n': 1}]}
        store = _bolt_store()
        driver, _ = _with_driver(store)

        results = store.execute_query('MERGE (n {id: $id}) RETURN n.id AS n', {'id': 1})

        assert results == [{'n': 1}]
        https.execute_open_cypher_query.assert_called_once()
        driver.session.assert_not_called()

    def test_read_sends_query_ref_and_parameters(self, https_client):
        """A Bolt read must send the query with its query_ref prefix and the parameters as given."""
        store = _bolt_store()
        _, session = _with_driver(store)

        store.execute_query('MATCH (n) RETURN n.v', {'k': 'x'})

        query, parameters = session.run.call_args.args
        assert query.startswith('//query_ref: ')
        assert query.endswith('MATCH (n) RETURN n.v')
        assert parameters == {'k': 'x'}

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_write_in_correlation_id_goes_over_https(self, mock_config):
        """Routing must check the text sent, including the query_ref prefix that carries the correlation id."""
        https = mock_config.session.client.return_value
        https.execute_open_cypher_query.return_value = {'results': []}
        store = _bolt_store()
        driver, _ = _with_driver(store)

        store.execute_query('MATCH (n) RETURN n.v AS v', {}, correlation_id='x\nCREATE (:Injected) WITH 1 AS _ //')

        https.execute_open_cypher_query.assert_called_once()
        driver.session.assert_not_called()

    def test_read_results_use_https_date_format(self, https_client):
        """Bolt read results must render dates the way the HTTPS endpoint does."""
        store = _bolt_store()
        dt = neo4j_time.DateTime(2026, 11, 27, 9, 30, 15, 123456789, tzinfo=datetime.timezone.utc)
        _with_driver(store, records=[{'created': dt}])

        assert store.execute_query('MATCH (n) RETURN n.created AS created') == [{'created': '2026-11-27T09:30:15.123Z'}]


class TestGraphObjects:

    @pytest.mark.parametrize('kind', [neo4j_graph.Node, neo4j_graph.Relationship, neo4j_graph.Path])
    def test_graph_objects_are_unsupported(self, kind):
        """A node, relationship or path must be rejected at any depth."""
        obj = Mock(spec=kind)
        with pytest.raises(UnsupportedBoltValue):
            to_https_value({'a': obj})
        with pytest.raises(UnsupportedBoltValue):
            to_https_value({'a': [1, {'b': obj}]})

    @pytest.mark.parametrize('value', [
        neo4j_time.Date(2026, 1, 2),
        neo4j_time.Duration(days=1),
        neo4j_time.Time(1, 2, 3),
        b'bytes',
    ])
    def test_other_driver_types_are_unsupported(self, value):
        """A value with no JSON form other than DateTime must be rejected."""
        with pytest.raises(UnsupportedBoltValue):
            to_https_value([value])

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_read_returning_date_is_rerun_over_https(self, mock_config):
        """A Bolt read whose result holds a Date must return the HTTPS result instead."""
        https = mock_config.session.client.return_value
        https.execute_open_cypher_query.return_value = {'results': [{'d': '2026-01-02'}]}
        store = _bolt_store()
        _with_driver(store, records=[{'d': neo4j_time.Date(2026, 1, 2)}])

        assert store.execute_query('MATCH (n) RETURN n.d AS d') == [{'d': '2026-01-02'}]
        https.execute_open_cypher_query.assert_called_once()

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_read_returning_node_is_rerun_over_https(self, mock_config):
        """A Bolt read whose result holds a node must return the HTTPS result instead."""
        https = mock_config.session.client.return_value
        https_rows = [{'n': {'~id': 'abc', '~entityType': 'node', '~labels': ['L'], '~properties': {}}}]
        https.execute_open_cypher_query.return_value = {'results': https_rows}
        store = _bolt_store()
        _, session = _with_driver(store, records=[{'n': Mock(spec=neo4j_graph.Node)}])

        results = store.execute_query('MATCH (n) RETURN n LIMIT 1')

        assert results == https_rows
        session.run.assert_called_once()
        https.execute_open_cypher_query.assert_called_once()

    @patch(f'{HTTPS_MODULE}.GraphRAGConfig')
    def test_undecodable_record_is_rerun_over_https(self, mock_config):
        """A Bolt record the driver can't decode must return the HTTPS result instead of failing."""
        https = mock_config.session.client.return_value
        https.execute_open_cypher_query.return_value = {'results': [{'d': 'x'}]}
        store = _bolt_store()
        _, session = _with_driver(store)
        broken = Mock(items=Mock(side_effect=BrokenRecordError('broken data')))
        session.run.side_effect = lambda *args: iter([broken])

        assert store.execute_query('MATCH (n) RETURN n.d AS d') == [{'d': 'x'}]
        https.execute_open_cypher_query.assert_called_once()


class TestToHttpsValue:

    def test_utc_datetime(self):
        """A UTC DateTime must render as ISO 8601 with milliseconds and Z."""
        dt = neo4j_time.DateTime(2026, 11, 27, 0, 0, 0, tzinfo=datetime.timezone.utc)
        assert to_https_value(dt) == '2026-11-27T00:00:00.000Z'

    def test_offset_datetime_is_converted_to_utc(self):
        """A DateTime with an offset must render in UTC."""
        dt = neo4j_time.DateTime(2026, 11, 27, 2, 0, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=2)))
        assert to_https_value(dt) == '2026-11-27T00:00:00.000Z'

    def test_naive_datetime_is_read_as_utc(self):
        """A DateTime without a time zone must render as UTC."""
        dt = neo4j_time.DateTime(2026, 11, 27, 9, 0, 0)
        assert to_https_value(dt) == '2026-11-27T09:00:00.000Z'

    def test_year_before_1000_is_zero_padded(self):
        """A year below 1000 must render with four digits, as HTTPS returns it."""
        dt = neo4j_time.DateTime(999, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
        assert to_https_value(dt) == '0999-01-02T03:04:05.000Z'

    @pytest.mark.parametrize('dt', [
        neo4j_time.DateTime(9999, 12, 31, 23, 59, 59, tzinfo=datetime.timezone(datetime.timedelta(hours=-5))),
        neo4j_time.DateTime(1, 1, 1, 0, 0, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=1))),
    ])
    def test_datetime_out_of_range_in_utc_is_unsupported(self, dt):
        """A DateTime that can't be expressed in UTC must be rejected so the read reruns over HTTPS."""
        with pytest.raises(UnsupportedBoltValue):
            to_https_value(dt)

    def test_nested_values_are_converted(self):
        """DateTimes nested in lists and maps must be converted."""
        dt = neo4j_time.DateTime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
        value = {'a': [{'d': dt}, 1], 'b': 'x'}
        assert to_https_value(value) == {'a': [{'d': '2026-01-02T03:04:05.000Z'}, 1], 'b': 'x'}

    @pytest.mark.parametrize('value', [None, 1, 1.5, 'x', True, [1, 'a'], {'k': 'v'}])
    def test_other_values_are_unchanged(self, value):
        """Values that are not temporals must pass through unchanged."""
        assert to_https_value(value) == value


class TestAuth:

    def test_auth_token_follows_neptune_format(self):
        """The Bolt auth token must carry the SigV4 headers as JSON in Neptune's documented format."""
        from botocore.credentials import Credentials
        auth = neptune_bolt_auth(Credentials('AKID', 'SECRET', 'TOKEN'), 'us-west-2', f'https://{HOST}:8182')

        assert auth.scheme == 'basic'
        assert auth.principal == 'username'
        assert auth.realm == 'realm'
        headers = json.loads(auth.credentials)
        assert set(headers) == {'Authorization', 'X-Amz-Date', 'X-Amz-Security-Token', 'Host', 'HttpMethod'}
        assert headers['HttpMethod'] == 'GET'
        assert headers['Host'] == f'{HOST}:8182'
        assert headers['Authorization'].startswith('AWS4-HMAC-SHA256 Credential=AKID/')

    def test_auth_signs_opencypher_path(self):
        """The signed request must target the /opencypher path of the Bolt URL."""
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials
        with patch(f'{BOLT_MODULE}.AWSRequest', wraps=AWSRequest) as request:
            neptune_bolt_auth(Credentials('AKID', 'SECRET'), 'us-west-2', f'bolt://{HOST}:8182')
        assert request.call_args.kwargs['url'] == f'bolt://{HOST}:8182/opencypher'

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_missing_credentials_raise(self, mock_config):
        """A session without credentials must raise NoCredentialsError."""
        from botocore.exceptions import NoCredentialsError
        mock_config.session.get_credentials.return_value = None
        with pytest.raises(NoCredentialsError):
            new_bolt_auth(f'bolt://{HOST}:8182')

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_auth_refreshes_before_expiry(self, mock_config):
        """Each new auth must expire within the SigV4 signature lifetime so the driver refreshes it."""
        from botocore.credentials import Credentials
        mock_config.session.get_credentials.return_value = Credentials('AKID', 'SECRET')
        mock_config.session.region_name = 'us-west-2'
        before = time.time()
        expiring = new_bolt_auth(f'bolt://{HOST}:8182')

        assert before < expiring.expires_at <= before + 300

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_auth_reads_current_credentials(self, mock_config):
        """Each new auth must sign with the session's current credentials."""
        from botocore.credentials import Credentials
        mock_config.session.get_credentials.side_effect = [Credentials('FIRST', 'S'), Credentials('SECOND', 'S')]
        mock_config.session.region_name = 'us-west-2'
        first = json.loads(new_bolt_auth(f'bolt://{HOST}:8182').auth.credentials)['Authorization']
        second = json.loads(new_bolt_auth(f'bolt://{HOST}:8182').auth.credentials)['Authorization']

        assert 'FIRST/' in first and 'SECOND/' in second


class TestDriver:

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_driver_uses_bolt_url_and_tls(self, mock_config):
        """The driver must connect to the Bolt URL with TLS."""
        store = _bolt_store()
        with patch('neo4j.GraphDatabase.driver') as make_driver:
            _ = store.driver
        args, kwargs = make_driver.call_args
        assert args[0] == f'bolt://{HOST}:8182'
        assert kwargs['encrypted'] is True

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_pool_size_defaults_to_https_pool_size(self, mock_config):
        """The Bolt pool must default to the HTTPS client's pool size."""
        store = _bolt_store()
        with patch('neo4j.GraphDatabase.driver') as make_driver:
            _ = store.driver
        assert make_driver.call_args.kwargs['max_connection_pool_size'] == 32

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_pool_size_follows_max_pool_connections(self, mock_config):
        """The Bolt pool must follow max_pool_connections when the config sets it."""
        store = _bolt_store(config={'max_pool_connections': 50})
        with patch('neo4j.GraphDatabase.driver') as make_driver:
            _ = store.driver
        assert make_driver.call_args.kwargs['max_connection_pool_size'] == 50

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_driver_renews_auth_for_bolt_url(self, mock_config):
        """The driver must get a bearer auth manager that signs a new token for the Bolt URL."""
        store = _bolt_store()
        with patch('neo4j.GraphDatabase.driver') as make_driver, \
                patch('neo4j.auth_management.AuthManagers.bearer') as bearer:
            _ = store.driver
        provider = bearer.call_args.args[0]
        assert isinstance(provider, functools.partial)
        assert provider.func is new_bolt_auth and provider.args == (store.bolt_url,)
        assert make_driver.call_args.kwargs['auth'] is bearer.return_value

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_dropped_store_closes_driver(self, mock_config):
        """A store that is dropped without __exit__ must close its driver without waiting for the cyclic collector."""
        store = _bolt_store()
        with patch('neo4j.GraphDatabase.driver') as make_driver:
            _ = store.driver
        gc.disable()
        try:
            del store
            make_driver.return_value.close.assert_called_once()
        finally:
            gc.enable()

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_driver_follows_client_settings(self, mock_config):
        """The driver must take its connect timeout and user agent from the client config and check idle connections."""
        store = _bolt_store(config={'connect_timeout': 7})
        with patch('neo4j.GraphDatabase.driver') as make_driver:
            _ = store.driver
        assert make_driver.call_args.kwargs['connection_timeout'] == 7
        assert make_driver.call_args.kwargs['liveness_check_timeout'] == 60
        assert make_driver.call_args.kwargs['user_agent'].startswith('graphrag-lexical-graph-')

    @patch(f'{BOLT_MODULE}.GraphRAGConfig')
    def test_concurrent_first_use_creates_one_driver(self, mock_config):
        """Threads that use a new store at the same time must share one driver."""
        store = _bolt_store()
        start = threading.Barrier(16)

        def slow_driver(*args, **kwargs):
            time.sleep(0.01)
            return MagicMock()

        def use():
            start.wait()
            _ = store.driver

        with patch('neo4j.GraphDatabase.driver', side_effect=slow_driver) as make_driver:
            threads = [threading.Thread(target=use) for _ in range(16)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert store.driver is store.driver
        make_driver.assert_called_once()

    def test_missing_neo4j_fails_at_creation(self):
        """A missing neo4j package must raise ImportError with the install hint when the store is created."""
        with patch.dict(sys.modules, {'neo4j': None}), pytest.raises(ImportError) as err:
            _bolt_store()
        assert str(err.value) == "neo4j package not found, install with 'pip install \"neo4j>=6.4.1,<7\"'"

    def test_pickling_leaves_live_driver_open(self):
        """Pickling must not close or drop the driver other threads may be using."""
        store = _bolt_store()
        driver, _ = _with_driver(store)
        pickle.dumps(store)
        driver.close.assert_not_called()
        assert store._driver is driver

    def test_pickle_round_trip_drops_driver(self):
        """An unpickled store must keep its settings and open its own driver."""
        store = _bolt_store(config={'max_pool_connections': 50})
        _with_driver(store)
        copy = pickle.loads(pickle.dumps(store))
        assert copy._driver is None
        assert copy.bolt_url == store.bolt_url
        assert copy.endpoint_url == store.endpoint_url
        assert copy.config == store.config

    def test_exit_closes_driver(self):
        """Leaving the context must close the driver."""
        store = _bolt_store()
        driver, _ = _with_driver(store)
        store.__exit__(None, None, None)
        driver.close.assert_called_once()


class TestRetries:

    def test_client_error_is_not_retried(self, https_client):
        """A neo4j ClientError over Bolt must not be retried."""
        store = _bolt_store()
        _, session = _with_driver(store)
        session.run.side_effect = ClientError('bad query')

        with pytest.raises(GraphQueryError) as err:
            store.execute_query_with_retry('MATCH (n) RETURN n.v', {}, max_attempts=3, max_wait=0)

        assert isinstance(err.value.__cause__, ClientError)
        assert session.run.call_count == 1
        assert set(NeptuneDatabaseClient.unretriable_exception_types(store)) < set(store.unretriable_exception_types())

    def test_service_unavailable_is_retried(self, https_client):
        """A transient Bolt connection failure must be retried like an HTTPS failure."""
        store = _bolt_store()
        _, session = _with_driver(store)
        session.run.side_effect = ServiceUnavailable('down')

        with pytest.raises(GraphQueryError) as err:
            store.execute_query_with_retry('MATCH (n) RETURN n.v', {}, max_attempts=3, max_wait=0)

        assert isinstance(err.value.__cause__, ServiceUnavailable)
        assert session.run.call_count == 3

    def test_database_error_is_retried(self, https_client):
        """A Bolt DatabaseError, which is how Neptune reports query errors over Bolt, must be retried."""
        store = _bolt_store()
        _, session = _with_driver(store)
        session.run.side_effect = DatabaseError('BoltProtocol.unexpectedException')

        with pytest.raises(GraphQueryError) as err:
            store.execute_query_with_retry('MATCH (n) RETURN n.v', {}, max_attempts=3, max_wait=0)

        assert isinstance(err.value.__cause__, DatabaseError)
        assert session.run.call_count == 3
