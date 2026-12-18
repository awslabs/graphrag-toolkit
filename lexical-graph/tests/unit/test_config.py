# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for config.py module.

This module tests configuration loading, validation, and defaults.
"""

import pytest
import os
from unittest.mock import Mock, patch
from graphrag_toolkit.lexical_graph.config import (
    GraphRAGConfig,
    OpenSearchServerlessGeneration,
    ResilientClient,
    _is_json_string,
    string_to_bool,
    DEFAULT_EXTRACTION_MODEL,
    DEFAULT_RESPONSE_MODEL,
    DEFAULT_EMBEDDINGS_MODEL,
    DEFAULT_EXTRACTION_NUM_WORKERS,
    DEFAULT_EXTRACTION_BATCH_SIZE,
    DEFAULT_BUILD_NUM_WORKERS,
    DEFAULT_BUILD_BATCH_SIZE,
    BOTOCORE_DEFAULT_MAX_POOL_CONNECTIONS
)


class TestS3ConnectionPoolSizing:
    """The S3 client's connection pool has to cover listing and downloading at
    the configured thread count. botocore's default of 10 throttles well below
    the thread counts the extract stage uses."""

    def _client_for(self, service_name, num_threads):
        config = Mock()
        config.extraction_num_threads_per_worker = num_threads
        client = ResilientClient.__new__(ResilientClient)
        client.config = config
        client.service_name = service_name
        return client

    def test_s3_pool_covers_both_sides_of_the_thread_count(self):
        client = self._client_for('s3', 32)

        assert client._client_config().max_pool_connections == 64

    def test_s3_pool_never_drops_below_the_botocore_default(self):
        # 2 x the default 4 threads is 8, which would be a regression on
        # botocore's own default of 10.
        client = self._client_for('s3', 4)

        assert client._client_config().max_pool_connections == BOTOCORE_DEFAULT_MAX_POOL_CONNECTIONS

    def test_rds_keeps_the_botocore_defaults(self):
        assert self._client_for('rds', 32)._client_config() is None

    def test_client_is_created_with_the_sized_config(self):
        client = self._client_for('s3', 16)
        session = Mock()
        client.config.session = session

        client._create_client()

        passed = session.client.call_args.kwargs['config']
        assert passed.max_pool_connections == 32


class TestBedrockThrottleRetries:
    """The bedrock client must ride out a burst of throttled batch job creations."""

    @staticmethod
    def _bedrock_client_throttled(times):
        import boto3
        import json
        from botocore.awsrequest import AWSResponse

        config = Mock()
        config.session = boto3.Session(
            aws_access_key_id='test', aws_secret_access_key='test', region_name='us-west-2'
        )
        client = ResilientClient(config, 'bedrock')
        calls = []

        class Body:
            def __init__(self, payload):
                self.payload = json.dumps(payload).encode()

            def stream(self, **kwargs):
                yield self.payload

        def respond(request, **kwargs):
            calls.append(request)
            if len(calls) <= times:
                return AWSResponse(
                    request.url, 429,
                    {'x-amzn-errortype': 'ThrottlingException', 'content-type': 'application/json'},
                    Body({'message': 'You have sent too many requests. Wait before trying again.'}),
                )
            return AWSResponse(
                request.url, 200, {'content-type': 'application/json'},
                Body({'jobArn': 'arn:aws:bedrock:us-west-2:123456789012:model-invocation-job/abc'}),
            )

        client._client.meta.events.register('before-send.bedrock.CreateModelInvocationJob', respond)
        return client, calls

    @staticmethod
    def _create_job(client):
        return client.create_model_invocation_job(
            jobName='job',
            roleArn='arn:aws:iam::123456789012:role/batch',
            modelId='model',
            inputDataConfig={'s3InputDataConfig': {'s3Uri': 's3://bucket/in'}},
            outputDataConfig={'s3OutputDataConfig': {'s3Uri': 's3://bucket/out'}},
        )

    def test_job_creation_succeeds_after_six_throttles(self):
        client, calls = self._bedrock_client_throttled(times=6)

        with patch('time.sleep'):
            response = self._create_job(client)

        assert response['jobArn'].endswith('/abc')
        assert len(calls) == 7

    def test_job_creation_gives_up_after_ten_attempts(self):
        from botocore.exceptions import ClientError

        client, calls = self._bedrock_client_throttled(times=10)

        with patch('time.sleep'), pytest.raises(ClientError, match='ThrottlingException'):
            self._create_job(client)

        assert len(calls) == 10


class TestHelperFunctions:
    """Tests for helper functions in config module."""
    
    def test_is_json_string_valid(self):
        """Verify _is_json_string returns True for valid JSON."""
        assert _is_json_string('{"key": "value"}') is True
        assert _is_json_string('[]') is True
        assert _is_json_string('null') is True
        assert _is_json_string('123') is True
    
    def test_is_json_string_invalid(self):
        """Verify _is_json_string returns False for invalid JSON."""
        assert _is_json_string('not json') is False
        assert _is_json_string('{invalid}') is False
        assert _is_json_string('') is False
    
    def test_string_to_bool_true(self):
        """Verify string_to_bool converts 'true' to True."""
        assert string_to_bool('true', False) is True
        assert string_to_bool('True', False) is True
        assert string_to_bool('TRUE', False) is True
    
    def test_string_to_bool_false(self):
        """Verify string_to_bool converts non-'true' strings to False."""
        assert string_to_bool('false', True) is False
        assert string_to_bool('no', True) is False
        assert string_to_bool('0', True) is False
    
    def test_string_to_bool_default(self):
        """Verify string_to_bool returns default for empty/None strings."""
        assert string_to_bool('', True) is True
        assert string_to_bool('', False) is False
        assert string_to_bool(None, True) is True
        assert string_to_bool(None, False) is False


class TestGraphRAGConfigDefaults:
    """Tests for GraphRAGConfig default values."""
    
    def test_initialization_with_defaults(self):
        """Verify GraphRAGConfig initializes with default values."""
        # GraphRAGConfig is a singleton, so we test its default properties
        assert GraphRAGConfig.extraction_num_workers == DEFAULT_EXTRACTION_NUM_WORKERS
        assert GraphRAGConfig.extraction_batch_size == DEFAULT_EXTRACTION_BATCH_SIZE
        assert GraphRAGConfig.build_num_workers == DEFAULT_BUILD_NUM_WORKERS
        assert GraphRAGConfig.build_batch_size == DEFAULT_BUILD_BATCH_SIZE
    
    def test_aws_profile_from_environment(self):
        """Verify aws_profile reads from AWS_PROFILE environment variable."""
        original = GraphRAGConfig._aws_profile
        try:
            with patch.dict(os.environ, {'AWS_PROFILE': 'test-profile'}):
                GraphRAGConfig._aws_profile = None
                assert GraphRAGConfig.aws_profile == 'test-profile'
        finally:
            GraphRAGConfig._aws_profile = original
    
    def test_aws_region_from_environment(self):
        """Verify aws_region reads from AWS_REGION environment variable."""
        original = GraphRAGConfig._aws_region
        try:
            with patch.dict(os.environ, {'AWS_REGION': 'us-west-2'}):
                GraphRAGConfig._aws_region = None
                assert GraphRAGConfig.aws_region == 'us-west-2'
        finally:
            GraphRAGConfig._aws_region = original


class TestGraphRAGConfigSetters:
    """Tests for GraphRAGConfig property setters."""
    
    def test_set_extraction_num_workers(self):
        """Verify extraction_num_workers setter updates value."""
        original = GraphRAGConfig.extraction_num_workers
        try:
            GraphRAGConfig.extraction_num_workers = 10
            assert GraphRAGConfig.extraction_num_workers == 10
        finally:
            GraphRAGConfig.extraction_num_workers = original
    
    def test_set_extraction_batch_size(self):
        """Verify extraction_batch_size setter updates value."""
        original = GraphRAGConfig.extraction_batch_size
        try:
            GraphRAGConfig.extraction_batch_size = 8
            assert GraphRAGConfig.extraction_batch_size == 8
        finally:
            GraphRAGConfig.extraction_batch_size = original
    
    def test_set_build_num_workers(self):
        """Verify build_num_workers setter updates value."""
        original = GraphRAGConfig.build_num_workers
        try:
            GraphRAGConfig.build_num_workers = 4
            assert GraphRAGConfig.build_num_workers == 4
        finally:
            GraphRAGConfig.build_num_workers = original
    
    def test_set_build_batch_size(self):
        """Verify build_batch_size setter updates value."""
        original = GraphRAGConfig.build_batch_size
        try:
            GraphRAGConfig.build_batch_size = 6
            assert GraphRAGConfig.build_batch_size == 6
        finally:
            GraphRAGConfig.build_batch_size = original
    
    def test_set_aws_profile_clears_clients(self):
        """Verify setting aws_profile clears cached AWS clients."""
        original_profile = GraphRAGConfig._aws_profile
        original_clients = GraphRAGConfig._aws_clients.copy()
        try:
            # Add a mock client to the cache
            GraphRAGConfig._aws_clients['test_service'] = Mock()
            assert len(GraphRAGConfig._aws_clients) > 0
            
            # Setting profile should clear clients
            GraphRAGConfig.aws_profile = 'new-profile'
            assert len(GraphRAGConfig._aws_clients) == 0
        finally:
            GraphRAGConfig._aws_profile = original_profile
            GraphRAGConfig._aws_clients = original_clients
    
    def test_set_aws_region_clears_clients(self):
        """Verify setting aws_region clears cached AWS clients."""
        original_region = GraphRAGConfig._aws_region
        original_clients = GraphRAGConfig._aws_clients.copy()
        try:
            # Add a mock client to the cache
            GraphRAGConfig._aws_clients['test_service'] = Mock()
            assert len(GraphRAGConfig._aws_clients) > 0
            
            # Setting region should clear clients
            GraphRAGConfig.aws_region = 'eu-west-1'
            assert len(GraphRAGConfig._aws_clients) == 0
        finally:
            GraphRAGConfig._aws_region = original_region
            GraphRAGConfig._aws_clients = original_clients


class TestGraphRAGConfigEnvironmentVariables:
    """Tests for GraphRAGConfig reading from environment variables."""
    
    def test_extraction_num_workers_from_env(self):
        """Verify extraction_num_workers reads from EXTRACTION_NUM_WORKERS env var."""
        original = GraphRAGConfig._extraction_num_workers
        try:
            with patch.dict(os.environ, {'EXTRACTION_NUM_WORKERS': '5'}):
                GraphRAGConfig._extraction_num_workers = None
                assert GraphRAGConfig.extraction_num_workers == 5
        finally:
            GraphRAGConfig._extraction_num_workers = original
    
    def test_extraction_batch_size_from_env(self):
        """Verify extraction_batch_size reads from EXTRACTION_BATCH_SIZE env var."""
        original = GraphRAGConfig._extraction_batch_size
        try:
            with patch.dict(os.environ, {'EXTRACTION_BATCH_SIZE': '10'}):
                GraphRAGConfig._extraction_batch_size = None
                assert GraphRAGConfig.extraction_batch_size == 10
        finally:
            GraphRAGConfig._extraction_batch_size = original
    
    def test_build_num_workers_from_env(self):
        """Verify build_num_workers reads from BUILD_NUM_WORKERS env var."""
        original = GraphRAGConfig._build_num_workers
        try:
            with patch.dict(os.environ, {'BUILD_NUM_WORKERS': '3'}):
                GraphRAGConfig._build_num_workers = None
                assert GraphRAGConfig.build_num_workers == 3
        finally:
            GraphRAGConfig._build_num_workers = original
    
    def test_build_batch_size_from_env(self):
        """Verify build_batch_size reads from BUILD_BATCH_SIZE env var."""
        original = GraphRAGConfig._build_batch_size
        try:
            with patch.dict(os.environ, {'BUILD_BATCH_SIZE': '7'}):
                GraphRAGConfig._build_batch_size = None
                assert GraphRAGConfig.build_batch_size == 7
        finally:
            GraphRAGConfig._build_batch_size = original

    def test_opensearch_username_defaults_none(self):
        """Verify opensearch_username defaults to None when unset."""
        original = GraphRAGConfig._opensearch_username
        try:
            with patch.dict(os.environ, {}, clear=False):
                os.environ.pop('OPENSEARCH_USERNAME', None)
                GraphRAGConfig._opensearch_username = None
                assert GraphRAGConfig.opensearch_username is None
        finally:
            GraphRAGConfig._opensearch_username = original

    def test_opensearch_username_from_env(self):
        """Verify opensearch_username reads from OPENSEARCH_USERNAME env var."""
        original = GraphRAGConfig._opensearch_username
        try:
            with patch.dict(os.environ, {'OPENSEARCH_USERNAME': 'admin'}):
                GraphRAGConfig._opensearch_username = None
                assert GraphRAGConfig.opensearch_username == 'admin'
        finally:
            GraphRAGConfig._opensearch_username = original

    def test_opensearch_username_setter(self):
        """Verify opensearch_username can be set directly."""
        original = GraphRAGConfig._opensearch_username
        try:
            GraphRAGConfig.opensearch_username = 'custom-user'
            assert GraphRAGConfig.opensearch_username == 'custom-user'
        finally:
            GraphRAGConfig._opensearch_username = original

    def test_opensearch_password_defaults_none(self):
        """Verify opensearch_password defaults to None when unset."""
        original = GraphRAGConfig._opensearch_password
        try:
            with patch.dict(os.environ, {}, clear=False):
                os.environ.pop('OPENSEARCH_PASSWORD', None)
                GraphRAGConfig._opensearch_password = None
                assert GraphRAGConfig.opensearch_password is None
        finally:
            GraphRAGConfig._opensearch_password = original

    def test_opensearch_password_from_env(self):
        """Verify opensearch_password reads from OPENSEARCH_PASSWORD env var."""
        original = GraphRAGConfig._opensearch_password
        try:
            with patch.dict(os.environ, {'OPENSEARCH_PASSWORD': 'secret'}):
                GraphRAGConfig._opensearch_password = None
                assert GraphRAGConfig.opensearch_password == 'secret'
        finally:
            GraphRAGConfig._opensearch_password = original

    def test_opensearch_password_setter(self):
        """Verify opensearch_password can be set directly."""
        original = GraphRAGConfig._opensearch_password
        try:
            GraphRAGConfig.opensearch_password = 'custom-pass'
            assert GraphRAGConfig.opensearch_password == 'custom-pass'
        finally:
            GraphRAGConfig._opensearch_password = original
    def test_opensearch_serverless_generation_defaults_none_for_auto_detect(self):
        """opensearch_serverless_generation defaults to None (auto-detect) when unset."""
        original = GraphRAGConfig._opensearch_serverless_generation
        try:
            with patch.dict(os.environ, {}, clear=False):
                os.environ.pop('OPENSEARCH_SERVERLESS_GENERATION', None)
                GraphRAGConfig._opensearch_serverless_generation = None
                assert GraphRAGConfig.opensearch_serverless_generation is None
        finally:
            GraphRAGConfig._opensearch_serverless_generation = original

    def test_opensearch_serverless_generation_from_env_nextgen(self):
        """Reads NEXTGEN from OPENSEARCH_SERVERLESS_GENERATION (case-insensitive)."""
        original = GraphRAGConfig._opensearch_serverless_generation
        try:
            with patch.dict(os.environ, {'OPENSEARCH_SERVERLESS_GENERATION': 'nextgen'}):
                GraphRAGConfig._opensearch_serverless_generation = None
                assert GraphRAGConfig.opensearch_serverless_generation is OpenSearchServerlessGeneration.NEXTGEN
        finally:
            GraphRAGConfig._opensearch_serverless_generation = original

    def test_opensearch_serverless_generation_from_env_classic(self):
        """Reads CLASSIC from OPENSEARCH_SERVERLESS_GENERATION."""
        original = GraphRAGConfig._opensearch_serverless_generation
        try:
            with patch.dict(os.environ, {'OPENSEARCH_SERVERLESS_GENERATION': 'CLASSIC'}):
                GraphRAGConfig._opensearch_serverless_generation = None
                assert GraphRAGConfig.opensearch_serverless_generation is OpenSearchServerlessGeneration.CLASSIC
        finally:
            GraphRAGConfig._opensearch_serverless_generation = original

    def test_opensearch_serverless_generation_setter_nextgen(self):
        """Setter forces NEXTGEN (skip auto-detect)."""
        original = GraphRAGConfig._opensearch_serverless_generation
        try:
            GraphRAGConfig.opensearch_serverless_generation = OpenSearchServerlessGeneration.NEXTGEN
            assert GraphRAGConfig.opensearch_serverless_generation is OpenSearchServerlessGeneration.NEXTGEN
        finally:
            GraphRAGConfig._opensearch_serverless_generation = original

    def test_opensearch_serverless_generation_setter_accepts_string(self):
        """Setter coerces a case-insensitive string to the enum."""
        original = GraphRAGConfig._opensearch_serverless_generation
        try:
            GraphRAGConfig.opensearch_serverless_generation = 'classic'
            assert GraphRAGConfig.opensearch_serverless_generation is OpenSearchServerlessGeneration.CLASSIC
        finally:
            GraphRAGConfig._opensearch_serverless_generation = original

    def test_opensearch_serverless_generation_invalid_raises(self):
        """An unrecognized generation value raises ValueError."""
        original = GraphRAGConfig._opensearch_serverless_generation
        try:
            with pytest.raises(ValueError):
                GraphRAGConfig.opensearch_serverless_generation = 'quantum'
        finally:
            GraphRAGConfig._opensearch_serverless_generation = original

    def test_opensearch_serverless_nextgen_compression_defaults_none(self):
        """Verify opensearch_serverless_nextgen_compression defaults to None when unset."""
        original = GraphRAGConfig._opensearch_serverless_nextgen_compression
        try:
            with patch.dict(os.environ, {}, clear=False):
                os.environ.pop('OPENSEARCH_SERVERLESS_NEXTGEN_COMPRESSION', None)
                GraphRAGConfig._opensearch_serverless_nextgen_compression = None
                assert GraphRAGConfig.opensearch_serverless_nextgen_compression is None
        finally:
            GraphRAGConfig._opensearch_serverless_nextgen_compression = original

    def test_opensearch_serverless_nextgen_compression_from_env(self):
        """Verify opensearch_serverless_nextgen_compression reads from its env var."""
        original = GraphRAGConfig._opensearch_serverless_nextgen_compression
        try:
            with patch.dict(os.environ, {'OPENSEARCH_SERVERLESS_NEXTGEN_COMPRESSION': '8x'}):
                GraphRAGConfig._opensearch_serverless_nextgen_compression = None
                assert GraphRAGConfig.opensearch_serverless_nextgen_compression == '8x'
        finally:
            GraphRAGConfig._opensearch_serverless_nextgen_compression = original
