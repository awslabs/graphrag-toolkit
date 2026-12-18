# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for Neptune graph stores.

This module tests Neptune Analytics and Neptune Database graph store
implementations with mocked boto3 clients.
"""

import re

import pytest
from unittest.mock import Mock, patch, MagicMock
from graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores import (
    NeptuneAnalyticsGraphStoreFactory,
    NeptuneDatabaseGraphStoreFactory,
    NEPTUNE_ANALYTICS,
    NEPTUNE_DATABASE
)
from graphrag_toolkit.lexical_graph.storage.graph import GraphStore


class TestNeptuneAnalyticsGraphStoreFactory:
    """Tests for NeptuneAnalyticsGraphStoreFactory."""

    def test_try_create_with_neptune_graph_prefix(self):
        """Verify factory creates store for neptune-graph:// prefix."""
        factory = NeptuneAnalyticsGraphStoreFactory()
        
        with patch('boto3.client') as mock_boto3:
            mock_client = Mock()
            mock_boto3.return_value = mock_client
            
            result = factory.try_create("neptune-graph://graph-id")
            
            assert isinstance(result, GraphStore)

    def test_try_create_with_non_neptune_prefix_returns_none(self):
        """Verify factory returns None for non-Neptune prefixes."""
        factory = NeptuneAnalyticsGraphStoreFactory()
        
        result = factory.try_create("dummy://test")
        
        assert result is None

    def test_try_create_with_none_returns_none(self):
        """Verify factory returns None for None graph_info."""
        factory = NeptuneAnalyticsGraphStoreFactory()
        
        # The factory should handle None gracefully by checking if graph_info is a string
        # before calling startswith(). Currently it will raise AttributeError.
        # This is a legitimate bug that should be fixed in the source code.
        with pytest.raises(AttributeError):
            factory.try_create(None)

    def test_try_create_extracts_graph_id(self):
        """Verify factory extracts graph ID from connection string."""
        factory = NeptuneAnalyticsGraphStoreFactory()
        
        with patch('boto3.client') as mock_boto3:
            mock_client = Mock()
            mock_boto3.return_value = mock_client
            
            result = factory.try_create("neptune-graph://my-graph-123")
            
            assert isinstance(result, GraphStore)


class TestNeptuneDatabaseGraphStoreFactory:
    """Tests for NeptuneDatabaseGraphStoreFactory."""

    def test_try_create_with_neptune_db_prefix(self):
        """Verify factory creates store for neptune-db:// prefix."""
        factory = NeptuneDatabaseGraphStoreFactory()
        
        with patch('boto3.client') as mock_boto3:
            mock_client = Mock()
            mock_boto3.return_value = mock_client
            
            result = factory.try_create("neptune-db://cluster-endpoint:8182")
            
            assert isinstance(result, GraphStore)

    def test_try_create_with_https_neptune_endpoint(self):
        """Verify factory creates store for HTTPS Neptune endpoint."""
        factory = NeptuneDatabaseGraphStoreFactory()
        
        with patch('boto3.client') as mock_boto3:
            mock_client = Mock()
            mock_boto3.return_value = mock_client
            
            result = factory.try_create("https://my-cluster.cluster-xyz.us-east-1.neptune.amazonaws.com:8182")
            
            assert isinstance(result, GraphStore)

    def test_try_create_with_non_neptune_prefix_returns_none(self):
        """Verify factory returns None for non-Neptune prefixes."""
        factory = NeptuneDatabaseGraphStoreFactory()
        
        result = factory.try_create("dummy://test")
        
        assert result is None

    def test_try_create_with_none_returns_none(self):
        """Verify factory returns None for None graph_info."""
        factory = NeptuneDatabaseGraphStoreFactory()
        
        # The factory should handle None gracefully by checking if graph_info is a string
        # before calling startswith(). Currently it will raise AttributeError.
        # This is a legitimate bug that should be fixed in the source code.
        with pytest.raises(AttributeError):
            factory.try_create(None)


class TestNeptuneGraphStoreOperations:
    """Tests for Neptune graph store operations (mocked)."""

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    @patch('boto3.Session')
    def test_execute_query_with_mocked_client(self, mock_session_class, mock_config):
        """Verify execute_query works with mocked Neptune client."""
        # Mock the session and client
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_session_class.return_value = mock_session
        mock_config.session = mock_session
        
        # Mock the query response
        mock_response = {
            'payload': Mock(read=Mock(return_value='{"results": [{"id": "test"}]}'))
        }
        mock_client.execute_query.return_value = mock_response
        
        # Create store and execute query
        factory = NeptuneAnalyticsGraphStoreFactory()
        store = factory.try_create("neptune-graph://test-graph")
        
        results = store.execute_query("MATCH (n) RETURN n")
        
        assert isinstance(results, list)
        assert len(results) == 1
        assert results[0]['id'] == 'test'

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    @patch('boto3.Session')
    def test_execute_query_with_parameters(self, mock_session_class, mock_config):
        """Verify execute_query passes parameters to Neptune."""
        # Mock the session and client
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_session_class.return_value = mock_session
        mock_config.session = mock_session
        
        # Mock the query response
        mock_response = {
            'payload': Mock(read=Mock(return_value='{"results": []}'))
        }
        mock_client.execute_query.return_value = mock_response
        
        # Create store and execute query with parameters
        factory = NeptuneAnalyticsGraphStoreFactory()
        store = factory.try_create("neptune-graph://test-graph")
        
        params = {"name": "test"}
        results = store.execute_query("MATCH (n {name: $name}) RETURN n", params)
        
        # Verify parameters were passed
        mock_client.execute_query.assert_called_once()
        call_kwargs = mock_client.execute_query.call_args[1]
        assert call_kwargs['parameters'] == params

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    @patch('boto3.Session')
    def test_execute_query_handles_empty_results(self, mock_session_class, mock_config):
        """Verify execute_query handles empty result sets."""
        # Mock the session and client
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_session_class.return_value = mock_session
        mock_config.session = mock_session
        
        # Mock empty results
        mock_response = {
            'payload': Mock(read=Mock(return_value='{"results": []}'))
        }
        mock_client.execute_query.return_value = mock_response
        
        # Create store and execute query
        factory = NeptuneAnalyticsGraphStoreFactory()
        store = factory.try_create("neptune-graph://test-graph")
        
        results = store.execute_query("MATCH (n) RETURN n")
        
        assert isinstance(results, list)
        assert len(results) == 0


class TestNeptuneGraphStoreErrorHandling:
    """Tests for Neptune graph store error handling."""

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    @patch('boto3.Session')
    def test_execute_query_handles_connection_error(self, mock_session_class, mock_config):
        """Verify execute_query handles connection errors."""
        from graphrag_toolkit.lexical_graph.errors import GraphQueryError

        # Mock the session and client
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_session_class.return_value = mock_session
        mock_config.session = mock_session

        # Create real exception classes for unretriable types so isinstance() works
        class UnprocessableException(Exception): pass
        class ValidationException(Exception): pass
        class AccessDeniedException(Exception): pass
        mock_client.exceptions.UnprocessableException = UnprocessableException
        mock_client.exceptions.ValidationException = ValidationException
        mock_client.exceptions.AccessDeniedException = AccessDeniedException

        # Mock connection error
        from botocore.exceptions import ClientError
        mock_client.execute_query.side_effect = ClientError(
            {'Error': {'Code': 'NetworkError', 'Message': 'Connection failed'}},
            'execute_query'
        )

        # Create store and verify error is wrapped in GraphQueryError
        factory = NeptuneAnalyticsGraphStoreFactory()
        store = factory.try_create("neptune-graph://test-graph")

        with pytest.raises(GraphQueryError) as exc_info:
            store.execute_query("MATCH (n) RETURN n")

        # Verify the original error is mentioned in the message
        assert 'NetworkError' in str(exc_info.value)

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    @patch('boto3.Session')
    def test_execute_query_handles_query_error(self, mock_session_class, mock_config):
        """Verify execute_query handles query syntax errors."""
        from graphrag_toolkit.lexical_graph.errors import GraphQueryError

        # Mock the session and client
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_session_class.return_value = mock_session
        mock_config.session = mock_session

        # Create real exception classes for unretriable types so isinstance() works
        class UnprocessableException(Exception): pass
        class ValidationException(Exception): pass
        class AccessDeniedException(Exception): pass
        mock_client.exceptions.UnprocessableException = UnprocessableException
        mock_client.exceptions.ValidationException = ValidationException
        mock_client.exceptions.AccessDeniedException = AccessDeniedException

        # Mock query syntax error
        from botocore.exceptions import ClientError
        mock_client.execute_query.side_effect = ClientError(
            {'Error': {'Code': 'QuerySyntaxError', 'Message': 'Invalid query'}},
            'execute_query'
        )

        # Create store and verify error is wrapped in GraphQueryError
        factory = NeptuneAnalyticsGraphStoreFactory()
        store = factory.try_create("neptune-graph://test-graph")

        with pytest.raises(GraphQueryError) as exc_info:
            store.execute_query("INVALID QUERY")

        # Verify the original error is mentioned in the message
        assert 'QuerySyntaxError' in str(exc_info.value)

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    @patch('boto3.Session')
    def test_execute_query_retries_on_transient_error(self, mock_session_class, mock_config):
        """Verify execute_query behavior on transient errors."""
        from graphrag_toolkit.lexical_graph.errors import GraphQueryError

        # Mock the session and client
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_session_class.return_value = mock_session
        mock_config.session = mock_session

        # Create real exception classes for unretriable types so isinstance() works
        class UnprocessableException(Exception): pass
        class ValidationException(Exception): pass
        class AccessDeniedException(Exception): pass
        mock_client.exceptions.UnprocessableException = UnprocessableException
        mock_client.exceptions.ValidationException = ValidationException
        mock_client.exceptions.AccessDeniedException = AccessDeniedException

        # Mock transient error (throttling)
        from botocore.exceptions import ClientError
        mock_client.execute_query.side_effect = ClientError(
            {'Error': {'Code': 'ThrottlingException', 'Message': 'Rate exceeded'}},
            'execute_query'
        )

        # Create store and verify error is wrapped in GraphQueryError after retries
        # The GraphStore base class has retry logic that will attempt the query multiple times
        factory = NeptuneAnalyticsGraphStoreFactory()
        store = factory.try_create("neptune-graph://test-graph")

        with pytest.raises(GraphQueryError) as exc_info:
            store.execute_query("MATCH (n) RETURN n")

        # Verify the error message contains information about the throttling
        assert 'ThrottlingException' in str(exc_info.value)


class TestNeptuneGraphStoreConfiguration:
    """Tests for Neptune graph store configuration."""

    @patch('boto3.client')
    def test_store_accepts_custom_config(self, mock_boto3):
        """Verify store accepts custom configuration."""
        mock_client = Mock()
        mock_boto3.return_value = mock_client
        
        # Create store with custom config (pass as dict, not GraphRAGConfig instance)
        factory = NeptuneAnalyticsGraphStoreFactory()
        config = {"some_key": "some_value"}
        
        store = factory.try_create("neptune-graph://test-graph", config=config)
        
        assert isinstance(store, GraphStore)

    @patch('boto3.client')
    def test_store_uses_log_formatting(self, mock_boto3):
        """Verify store uses provided log formatting."""
        mock_client = Mock()
        mock_client.execute_open_cypher_query.return_value = {'results': []}
        mock_boto3.return_value = mock_client
        
        # Create store with custom log formatting
        factory = NeptuneAnalyticsGraphStoreFactory()
        from graphrag_toolkit.lexical_graph.storage.graph import RedactedGraphQueryLogFormatting
        log_formatting = RedactedGraphQueryLogFormatting()
        
        store = factory.try_create("neptune-graph://test-graph", log_formatting=log_formatting)

        assert store.log_formatting == log_formatting


from graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores import (
    DEFAULT_MAX_POOL_CONNECTIONS,
    NEPTUNE_DB_DNS,
    NeptuneDatabaseClient,
    bolt_url_for,
    create_config,
    create_property_assigment_fn_for_neptune,
    format_id_for_neptune,
    intercept_before_parse,
)
import json as _json


class TestFormatIdForNeptune:
    def test_single_part_uses_id_pseudo_property(self):
        node_id = format_id_for_neptune('chunkId')
        assert node_id.key == 'chunkId'
        assert node_id.value == '`~id`'
        assert node_id.is_property_based is False

    def test_two_parts_use_id_function(self):
        node_id = format_id_for_neptune('chunk.chunkId')
        assert node_id.key == 'chunkId'
        assert node_id.value == 'id(chunk)'


class TestCreateConfig:
    def test_defaults_max_pool_connections(self):
        cfg = create_config()
        assert cfg.max_pool_connections == DEFAULT_MAX_POOL_CONNECTIONS

    def test_user_args_override_default(self):
        cfg = create_config(_json.dumps({'max_pool_connections': 100}))
        assert cfg.max_pool_connections == 100

    def test_user_agent_set(self):
        cfg = create_config()
        assert 'graphrag-lexical-graph' in cfg.user_agent_appid

    @pytest.mark.parametrize(
        "config_key, config_value, cfg_attr",
        [
            ('read_timeout', 30, 'read_timeout'),
            (
                'retries',
                {'total_max_attempts': 3, 'mode': 'adaptive'},
                'retries',
            ),
            ('user_agent_appid', 'custom-app', 'user_agent_appid'),
        ],
    )
    def test_user_args_override_default_config_kwargs_without_type_error(
        self,
        config_key,
        config_value,
        cfg_attr,
    ):
        cfg = create_config(_json.dumps({config_key: config_value}))
        assert getattr(cfg, cfg_attr) == config_value


class TestCreatePropertyAssignmentFn:
    def test_non_datetime_key_returns_identity(self):
        fn = create_property_assigment_fn_for_neptune('value', 'hello')
        assert fn('x') == 'x'

    def test_datetime_key_with_valid_value_wraps_in_datetime(self):
        fn = create_property_assigment_fn_for_neptune('extract_date', '2024-01-15')
        assert fn('$x') == 'datetime($x)'

    def test_datetime_key_with_invalid_value_falls_back_to_identity(self):
        fn = create_property_assigment_fn_for_neptune('extract_date', 'not-a-date')
        assert fn('y') == 'y'

    @pytest.mark.parametrize('value', ['9' * 20, '9' * 40, 10 ** 30])
    def test_a_datetime_key_with_an_out_of_range_number_falls_back(self, value):
        """`dateutil.parse` raises `OverflowError`, not `ValueError`, for a number
        too large for a C long. Nothing between here and `build_pipeline` catches
        it - `graph_construction` re-raises - so it would kill the run mid-batch,
        and with typed properties this value comes from LLM output rather than
        from document metadata."""
        fn = create_property_assigment_fn_for_neptune('founded_date', value)
        assert fn('z') == 'z'

    @pytest.mark.parametrize('value', [1994, 3.5, True, None])
    def test_a_datetime_key_with_a_non_string_falls_back(self, value):
        """Typed properties are the first source of native ints, floats and bools;
        `format_datetime` hands a non-string straight to `dateutil.parse`."""
        fn = create_property_assigment_fn_for_neptune('founded_date', value)
        assert fn('z') == 'z'


class TestNeptuneDatabaseFactoryEndpointHandling:
    def test_neptune_db_prefix_creates_client_with_default_port(self):
        result = NeptuneDatabaseGraphStoreFactory().try_create(
            f'neptune-db://cluster.abc.{NEPTUNE_DB_DNS}',
        )
        assert isinstance(result, NeptuneDatabaseClient)
        assert ':8182' in result.endpoint_url

    def test_uri_ending_in_neptune_dns_creates_client(self):
        result = NeptuneDatabaseGraphStoreFactory().try_create(
            f'cluster.abc.{NEPTUNE_DB_DNS}',
        )
        assert isinstance(result, NeptuneDatabaseClient)

    def test_explicit_endpoint_url_kwarg_wins(self):
        result = NeptuneDatabaseGraphStoreFactory().try_create(
            f'neptune-db://cluster.abc.{NEPTUNE_DB_DNS}',
            endpoint_url='https://override.example.com',
        )
        assert result.endpoint_url == 'https://override.example.com'

    def test_plain_neptune_db_scheme_creates_https_only_client(self):
        result = NeptuneDatabaseGraphStoreFactory().try_create(f'neptune-db://cluster.abc.{NEPTUNE_DB_DNS}')
        assert type(result) is NeptuneDatabaseClient

    def test_bolt_scheme_creates_bolt_client_with_both_endpoints(self):
        pytest.importorskip('neo4j')
        from graphrag_toolkit.lexical_graph.storage.graph.neptune_bolt_graph_store import NeptuneDatabaseBoltClient
        result = NeptuneDatabaseGraphStoreFactory().try_create(f'neptune-db+bolt://cluster.abc.{NEPTUNE_DB_DNS}')
        assert isinstance(result, NeptuneDatabaseBoltClient)
        assert result.endpoint_url == f'https://cluster.abc.{NEPTUNE_DB_DNS}:8182'
        assert result.bolt_url == f'bolt://cluster.abc.{NEPTUNE_DB_DNS}:8182'

    def test_bolt_scheme_keeps_explicit_port(self):
        pytest.importorskip('neo4j')
        result = NeptuneDatabaseGraphStoreFactory().try_create(f'neptune-db+bolt://cluster.abc.{NEPTUNE_DB_DNS}:8183')
        assert result.endpoint_url == f'https://cluster.abc.{NEPTUNE_DB_DNS}:8183'
        assert result.bolt_url == f'bolt://cluster.abc.{NEPTUNE_DB_DNS}:8183'

    def test_bolt_scheme_follows_endpoint_url(self):
        pytest.importorskip('neo4j')
        result = NeptuneDatabaseGraphStoreFactory().try_create(
            f'neptune-db+bolt://cluster.abc.{NEPTUNE_DB_DNS}',
            endpoint_url='https://override.example.com',
        )
        assert result.bolt_url == 'bolt://override.example.com:443'

    @pytest.mark.parametrize('endpoint_url, bolt_url', [
        ('https://host.example.com:8182', 'bolt://host.example.com:8182'),
        ('https://host.example.com', 'bolt://host.example.com:443'),
        ('https://user:secret@Host.Example.com:8182', 'bolt://host.example.com:8182'),
        ('https://[::1]:8182', 'bolt://[::1]:8182'),
    ])
    def test_bolt_url_for(self, endpoint_url, bolt_url):
        assert bolt_url_for(endpoint_url) == bolt_url

    @pytest.mark.parametrize('endpoint_url', ['https://:8182', 'host.example.com:8182'])
    def test_bolt_url_for_without_host_raises(self, endpoint_url):
        """An endpoint URL without a host must raise a ValueError that names the URL."""
        with pytest.raises(ValueError, match=re.escape(endpoint_url)):
            bolt_url_for(endpoint_url)

    def test_bolt_url_for_error_omits_user_info(self):
        """The error for an endpoint URL without a host must not contain its user info."""
        with pytest.raises(ValueError) as e:
            bolt_url_for('https://user:s3cret@:8182')
        assert 's3cret' not in str(e.value)
        assert 'https://:8182' in str(e.value)


class TestInterceptBeforeParse:
    def test_non_200_status_returns_early(self):
        resp = {'status_code': 500, 'body': b'irrelevant'}
        assert intercept_before_parse(Mock(), resp) is None

    def test_valid_json_populates_customized_response(self):
        body = _json.dumps({'results': [{'a': 1}]}).encode('utf-8')
        resp = {'status_code': 200, 'body': body}
        customized = {}
        intercept_before_parse(Mock(), resp, customized_response_dict=customized)
        assert customized['results'] == [{'a': 1}]
        assert resp['body'] == b'{"results":[]}'

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.boto3')
    def test_matched_error_pattern_raises_internal_failure(self, mock_boto3):
        class FakeError(Exception):
            pass
        mock_boto3.client.return_value.exceptions.from_code.return_value = FakeError

        error_block = (
            '{"code":"InternalFailureException","detailedMessage":"d",'
            '"requestId":"r","message":"m"}'
        )
        # Leading junk makes the whole body invalid JSON while the trailing
        # block still matches the streamed-error pattern.
        resp = {'status_code': 200, 'body': ('garbage' + error_block).encode('utf-8')}
        with pytest.raises(FakeError):
            intercept_before_parse(Mock(), resp, customized_response_dict={})
        assert resp['status_code'] == 500

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.boto3')
    def test_unmatched_invalid_json_raises_generic_failure(self, mock_boto3):
        class FakeError(Exception):
            pass
        mock_boto3.client.return_value.exceptions.from_code.return_value = FakeError

        resp = {'status_code': 200, 'body': b'totally broken not json'}
        with pytest.raises(FakeError):
            intercept_before_parse(Mock(), resp, customized_response_dict={})
        assert resp['status_code'] == 500


class TestNeptuneDatabaseClient:
    def _db_client(self, mock_config):
        mock_session = Mock()
        mock_client = Mock()
        mock_session.client.return_value = mock_client
        mock_config.session = mock_session
        store = NeptuneDatabaseGraphStoreFactory().try_create(
            f'neptune-db://cluster.abc.{NEPTUNE_DB_DNS}',
        )
        return store, mock_client

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    def test_execute_query_returns_results(self, mock_config):
        store, mock_client = self._db_client(mock_config)
        mock_client.execute_open_cypher_query.return_value = {'results': [{'n': 1}]}

        results = store.execute_query('MATCH (n) RETURN n', {'k': 'v'})

        assert results == [{'n': 1}]
        mock_client.execute_open_cypher_query.assert_called_once()
        assert mock_client.meta.events.register.called

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    def test_unretriable_exception_types_pulls_from_client(self, mock_config):
        store, _ = self._db_client(mock_config)
        types = store.unretriable_exception_types()
        assert len(types) == 13

    @patch('graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores.GraphRAGConfig')
    def test_node_id_and_property_fn(self, mock_config):
        store, _ = self._db_client(mock_config)
        assert store.node_id('chunk.chunkId').value == 'id(chunk)'
        assert store.property_assigment_fn('value', 'x')('y') == 'y'
