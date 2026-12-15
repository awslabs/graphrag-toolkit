# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for opensearch_vector_indexes client helpers.

Covers:
  - create_os_client (returns OpenSearch instance)
  - create_os_async_client (returns AsyncOpenSearch instance)
  - create_opensearch_vector_client (success, NotFoundError retry)
  - OpenSearchIndex.client property (index exists, index does not exist)
"""

import gc
import pickle

import pytest
from unittest.mock import MagicMock, patch

from ._opensearch_test_support import install_opensearch_mocks, FakeNotFoundError as _NotFoundError

install_opensearch_mocks()

# Now import the module under test (mocks are in place)
import graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes as ovi  # noqa: E402


# ---------------------------------------------------------------------------
# create_os_client
# ---------------------------------------------------------------------------

class TestCreateOsClient:

    def test_returns_opensearch_instance(self):
        mock_os_instance = MagicMock()
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "OpenSearch", return_value=mock_os_instance):
                with patch.object(ovi, "Urllib3AWSV4SignerAuth"):
                    result = ovi.create_os_client("https://my-endpoint.aoss.amazonaws.com")
                    assert result is mock_os_instance

    def test_caller_kwargs_override_defaults(self):
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "OpenSearch") as mock_os:
                with patch.object(ovi, "Urllib3AWSV4SignerAuth"):
                    ovi.create_os_client(
                        "https://my-endpoint.aoss.amazonaws.com",
                        pool_maxsize=64,
                        timeout=60,
                    )
                    _, kwargs = mock_os.call_args
                    assert kwargs['pool_maxsize'] == 64
                    assert kwargs['timeout'] == 60
                    assert kwargs['use_ssl'] is True
                    assert kwargs['max_retries'] == 10


# ---------------------------------------------------------------------------
# create_os_async_client
# ---------------------------------------------------------------------------

class TestCreateOsAsyncClient:

    def test_returns_async_opensearch_instance(self):
        mock_async_instance = MagicMock()
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "AsyncOpenSearch", return_value=mock_async_instance):
                with patch.object(ovi, "AWSV4SignerAsyncAuth"):
                    result = ovi.create_os_async_client("https://my-endpoint.aoss.amazonaws.com")
                    assert result is mock_async_instance

    def test_caller_kwargs_override_defaults(self):
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "AsyncOpenSearch") as mock_async:
                with patch.object(ovi, "AWSV4SignerAsyncAuth"):
                    ovi.create_os_async_client(
                        "https://my-endpoint.aoss.amazonaws.com",
                        pool_maxsize=64,
                        timeout=60,
                    )
                    _, kwargs = mock_async.call_args
                    assert kwargs['pool_maxsize'] == 64
                    assert kwargs['timeout'] == 60
                    assert kwargs['use_ssl'] is True
                    assert kwargs['max_retries'] == 10


# ---------------------------------------------------------------------------
# create_opensearch_vector_client
# ---------------------------------------------------------------------------

class TestCreateOpensearchVectorClient:

    def test_returns_client_when_index_available(self):
        mock_vector_client = MagicMock()

        with patch.object(ovi, "OpensearchVectorClient", return_value=mock_vector_client):
            with patch.object(ovi, "create_os_client", return_value=MagicMock()):
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()):
                    with patch.object(ovi, "index_is_available", return_value=True):
                        result = ovi.create_opensearch_vector_client(
                            "https://endpoint", "my-index", 1024, MagicMock()
                        )
                        assert result is mock_vector_client

    def test_retries_on_not_found_error_then_succeeds(self):
        mock_vector_client = MagicMock()
        call_count = {"n": 0}

        def side_effect(*args, **kwargs):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise _NotFoundError(404, "not found")
            return mock_vector_client

        with patch.object(ovi, "OpensearchVectorClient", side_effect=side_effect):
            with patch.object(ovi, "create_os_client", return_value=MagicMock()):
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()):
                    with patch.object(ovi, "index_is_available", return_value=True):
                        result = ovi.create_opensearch_vector_client(
                            "https://endpoint", "my-index", 1024, MagicMock()
                        )
                        assert result is mock_vector_client
                        assert call_count["n"] == 2


# ---------------------------------------------------------------------------
# OpenSearchIndex.client property
# ---------------------------------------------------------------------------

class TestOpenSearchIndexClientProperty:

    def _make_index(self):
        from graphrag_toolkit.lexical_graph.tenant_id import TenantId
        # Use model_construct to bypass pydantic validation for embed_model
        return ovi.OpenSearchIndex.model_construct(
            index_name="chunk",
            endpoint="https://my-endpoint.aoss.amazonaws.com",
            dimensions=1024,
            embed_model=MagicMock(),
            tenant_id=TenantId(),
            writeable=False,
            _client=None,
        )

    def test_client_returns_existing_client(self):
        index = self._make_index()
        mock_client = MagicMock()
        mock_client._index = index.underlying_index_name()
        index._client = mock_client

        result = index.client
        assert result is mock_client

    def test_client_creates_dummy_when_index_not_exists(self):
        index = self._make_index()
        index._client = None

        with patch.object(ovi, "index_exists", return_value=False):
            result = index.client
            assert isinstance(result, ovi.DummyOpensearchVectorClient)

    def test_client_creates_real_client_when_index_exists(self):
        index = self._make_index()
        index._client = None
        mock_vector_client = MagicMock()

        with patch.object(ovi, "index_exists", return_value=True):
            with patch.object(ovi, "create_opensearch_vector_client", return_value=mock_vector_client):
                result = index.client
                assert result is mock_vector_client


# ---------------------------------------------------------------------------
# Closing the OpenSearch connection when the last index holding the client is gone
# ---------------------------------------------------------------------------

class _FakeOsConnection:
    def __init__(self, fail=False):
        self.closed = 0
        self.fail = fail

    def close(self):
        self.closed += 1
        if self.fail:
            raise RuntimeError('close failed')


class _FakeVectorClient:
    def __init__(self, index, connection):
        self._index = index
        self._os_client = connection


class TestOpenSearchClientClose:

    def _index(self, tenant=None):
        from graphrag_toolkit.lexical_graph.tenant_id import TenantId
        return ovi.OpenSearchIndex(
            index_name='chunk',
            endpoint='http://localhost:9200',
            dimensions=3,
            embed_model='cohere.embed-english-v3',
            tenant_id=TenantId(value=tenant) if tenant else TenantId(),
            writeable=True,
        )

    def _with_client(self, index, fail=False):
        """Builds the index's client through the real `client` property, backed by a fake connection."""
        connection = _FakeOsConnection(fail)
        with patch.object(ovi, 'index_exists', return_value=True), \
             patch.object(ovi, 'create_opensearch_vector_client',
                          return_value=_FakeVectorClient(index.underlying_index_name(), connection)):
            index.client
        return connection

    def test_not_closed_while_the_index_is_alive(self):
        index = self._index()
        connection = self._with_client(index)
        gc.collect()
        assert connection.closed == 0

    def test_closed_once_when_the_last_holder_is_gone(self):
        index = self._index()
        connection = self._with_client(index)
        read_only = index.copy_with(writeable=False)
        assert read_only._client is index._client
        del index
        gc.collect()
        assert connection.closed == 0  # the read-only copy still holds the client
        assert read_only.client._os_client is connection
        del read_only
        gc.collect()
        assert connection.closed == 1

    def test_copy_keeps_a_working_client_after_the_original_is_pickled(self):
        index = self._index()
        connection = self._with_client(index)
        read_only = index.copy_with(writeable=False)
        restored = pickle.loads(pickle.dumps(index))
        assert connection.closed == 0
        assert read_only._client is not None and read_only.client._os_client is connection
        assert index._client is not None  # pickling does not change the original
        assert restored._client is None

    def test_tenant_copy_gets_its_own_client_and_closes_it_separately(self):
        from graphrag_toolkit.lexical_graph.tenant_id import TenantId
        index = self._index()
        base_connection = self._with_client(index)
        tenant_index = index.copy_with(tenant_id=TenantId(value='t1'))
        assert tenant_index._client is None
        tenant_connection = self._with_client(tenant_index)
        del tenant_index
        gc.collect()
        assert tenant_connection.closed == 1
        assert base_connection.closed == 0

    def test_failing_close_is_logged_not_raised(self):
        index = self._index()
        connection = self._with_client(index, fail=True)
        del index
        gc.collect()
        assert connection.closed == 1

    def test_dropping_a_client_for_another_index_name_does_not_close_a_shared_one(self):
        index = self._index()
        connection = self._with_client(index)
        read_only = index.copy_with(writeable=False)
        index._client._index = 'other'  # simulates a name change
        with patch.object(ovi, 'index_exists', return_value=False):
            assert isinstance(index.client, ovi.DummyOpensearchVectorClient)
        assert connection.closed == 0
        assert read_only._client._os_client is connection

    def test_evicting_a_copy_from_the_cache_closes_only_after_all_holders_are_gone(self, monkeypatch):
        from graphrag_toolkit.lexical_graph.storage.vector import vector_store as vector_store_module
        from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore
        from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import MultiTenantVectorStore
        from graphrag_toolkit.lexical_graph.storage.vector.read_only_vector_store import ReadOnlyVectorStore
        from graphrag_toolkit.lexical_graph.tenant_id import TenantId

        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 2)
        inner = VectorStore(indexes={'chunk': self._index()})
        connections = []

        def build(tenant):
            chain = ReadOnlyVectorStore.wrap(MultiTenantVectorStore.wrap(inner, TenantId(value=tenant)))
            index = chain.get_index('chunk')
            connections.append(self._with_client(index))
            return chain

        engine = build('t1')
        build('t2')  # no engine keeps this one
        build('t3')  # evicts t1 from the cache; t2 is next
        build('t4')
        gc.collect()
        assert connections[0].closed == 0  # engine still holds t1
        assert connections[1].closed == 1  # t2 evicted and unused
        assert connections[2].closed == 1
        assert connections[3].closed == 0  # still in the cache
        del engine
        gc.collect()
        assert connections[0].closed == 1
        assert connections[3].closed == 0
