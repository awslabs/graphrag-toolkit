# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for opensearch_vector_indexes client helpers.

Covers:
  - create_os_client (returns OpenSearch instance)
  - create_os_async_client (returns AsyncOpenSearch instance)
  - create_opensearch_vector_client (success, NotFoundError retry)
  - OpenSearchIndex.client property (index exists, index does not exist)
  - create_os_client/create_os_async_client is_sigv4_auth=False path (basic auth, no auth, no SigV4)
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

    def test_recreates_client_inside_a_running_event_loop(self):
        # Notebooks run cells inside an event loop. The not-yet-available branch must
        # still recreate the client there instead of raising a nested-async error.
        import asyncio

        first_client = MagicMock()
        second_client = MagicMock()

        async def notebook_cell():
            return ovi.create_opensearch_vector_client("https://endpoint", "my-index", 1024, MagicMock())

        with patch.object(ovi, "OpensearchVectorClient", side_effect=[first_client, second_client]):
            with patch.object(ovi, "create_os_client", return_value=MagicMock()):
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()):
                    with patch.object(ovi, "index_is_available", side_effect=[False, True]):
                        # (start, elapsed-init, elapsed-in-loop) per attempt; the 60 forces
                        # the first attempt's inner wait to exit as not-available.
                        with patch.object(ovi.time, "time", side_effect=[0, 0, 60, 0, 0, 0]):
                            with patch.object(ovi.time, "sleep"):
                                result = asyncio.run(notebook_cell())

        assert result is second_client
        assert first_client._os_client.close.called

    def test_client_kwargs_positional_binds_to_client_kwargs_not_sigv4(self):
        captured = {}

        def fake_create_os_client(endpoint, is_sigv4_auth=True, **kwargs):
            captured.update(kwargs)
            captured["is_sigv4_auth"] = is_sigv4_auth
            return MagicMock()

        with patch.object(ovi, "OpensearchVectorClient", return_value=MagicMock()):
            with patch.object(ovi, "create_os_client", side_effect=fake_create_os_client):
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()):
                    with patch.object(ovi, "index_is_available", return_value=True):
                        ovi.create_opensearch_vector_client(
                            "https://endpoint", "my-index", 1024, MagicMock(), {"timeout": 99}
                        )
                        assert captured.get("timeout") == 99
                        assert captured.get("is_sigv4_auth") is True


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


# ---------------------------------------------------------------------------
# create_os_client / create_os_async_client: is_sigv4_auth=False path
# ---------------------------------------------------------------------------

class TestCreateOsClientLocal:

    def test_local_with_credentials_uses_basic_auth(self):
        mock_os_instance = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = "admin"
            mock_cfg.opensearch_password = "secret"
            with patch.object(ovi, "OpenSearch", return_value=mock_os_instance) as mock_os:
                result = ovi.create_os_client("https://localhost:9200", is_sigv4_auth=False)
                assert result is mock_os_instance
                _, kwargs = mock_os.call_args
                assert kwargs["http_auth"] == ("admin", "secret")

    def test_local_without_credentials_uses_no_auth(self):
        mock_os_instance = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch", return_value=mock_os_instance) as mock_os:
                ovi.create_os_client("https://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["http_auth"] is None

    def test_local_with_only_username_warns_and_uses_no_auth(self, caplog):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = "admin"
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch") as mock_os:
                with caplog.at_level("WARNING", logger="graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes"):
                    ovi.create_os_client("https://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["http_auth"] is None
                assert any("Only one of" in r.message for r in caplog.records)

    def test_local_with_only_password_warns_and_uses_no_auth(self, caplog):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = "secret"
            with patch.object(ovi, "OpenSearch") as mock_os:
                with caplog.at_level("WARNING", logger="graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes"):
                    ovi.create_os_client("https://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["http_auth"] is None
                assert any("Only one of" in r.message for r in caplog.records)

    def test_schemeless_endpoint_defaults_to_ssl(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch") as mock_os:
                ovi.create_os_client("localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["use_ssl"] is True

    def test_http_scheme_disables_ssl(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch") as mock_os:
                ovi.create_os_client("http://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["use_ssl"] is False

    def test_uppercase_http_scheme_disables_ssl(self):
        # opensearch-py lowercases the scheme, so an uppercase http:// must also
        # be detected as plain HTTP rather than defaulting to TLS.
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch") as mock_os:
                ovi.create_os_client("HTTP://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["use_ssl"] is False

    def test_sigv4_auth_forces_ssl_even_for_http_endpoint(self):
        # A SigV4-signed request must never go over plaintext, regardless of an
        # explicit http:// scheme on the endpoint.
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "OpenSearch") as mock_os:
                with patch.object(ovi, "Urllib3AWSV4SignerAuth"):
                    ovi.create_os_client("http://my-collection.aoss.amazonaws.com", is_sigv4_auth=True)
                    _, kwargs = mock_os.call_args
                    assert kwargs["use_ssl"] is True

    def test_basic_auth_over_plain_http_warns(self, caplog):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = "admin"
            mock_cfg.opensearch_password = "secret"
            with patch.object(ovi, "OpenSearch"):
                with caplog.at_level("WARNING", logger="graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes"):
                    ovi.create_os_client("http://localhost:9200", is_sigv4_auth=False)
                assert any("unencrypted" in r.message for r in caplog.records)

    def test_basic_auth_over_https_does_not_warn(self, caplog):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = "admin"
            mock_cfg.opensearch_password = "secret"
            with patch.object(ovi, "OpenSearch"):
                with caplog.at_level("WARNING", logger="graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes"):
                    ovi.create_os_client("https://localhost:9200", is_sigv4_auth=False)
                assert not any("unencrypted" in r.message for r in caplog.records)

    def test_http_scheme_disables_ssl_async(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "AsyncOpenSearch") as mock_os:
                ovi.create_os_async_client("http://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_os.call_args
                assert kwargs["use_ssl"] is False

    def test_use_ssl_kwarg_overrides_scheme_default(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch") as mock_os:
                ovi.create_os_client("http://localhost:9200", is_sigv4_auth=False, use_ssl=True)
                _, kwargs = mock_os.call_args
                assert kwargs["use_ssl"] is True

    def test_local_never_touches_aws_session_or_sigv4(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "OpenSearch"):
                with patch.object(ovi, "Urllib3AWSV4SignerAuth") as mock_sigv4:
                    ovi.create_os_client("https://localhost:9200", is_sigv4_auth=False)
                    mock_sigv4.assert_not_called()
                    mock_cfg.session.assert_not_called()

    def test_default_is_sigv4_auth_true_preserves_sigv4(self):
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "OpenSearch"):
                with patch.object(ovi, "Urllib3AWSV4SignerAuth") as mock_sigv4:
                    ovi.create_os_client("https://my-endpoint.aoss.amazonaws.com")
                    mock_sigv4.assert_called_once()


class TestCreateOsAsyncClientLocal:

    def test_local_with_credentials_uses_basic_auth(self):
        mock_async_instance = MagicMock()

        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = "admin"
            mock_cfg.opensearch_password = "secret"
            with patch.object(ovi, "AsyncOpenSearch", return_value=mock_async_instance) as mock_async:
                result = ovi.create_os_async_client("https://localhost:9200", is_sigv4_auth=False)
                assert result is mock_async_instance
                _, kwargs = mock_async.call_args
                assert kwargs["http_auth"] == ("admin", "secret")

    def test_local_without_credentials_uses_no_auth(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "AsyncOpenSearch") as mock_async:
                ovi.create_os_async_client("https://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_async.call_args
                assert kwargs["http_auth"] is None

    def test_local_never_touches_aws_session_or_sigv4(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "AsyncOpenSearch"):
                with patch.object(ovi, "AWSV4SignerAsyncAuth") as mock_sigv4:
                    ovi.create_os_async_client("https://localhost:9200", is_sigv4_auth=False)
                    mock_sigv4.assert_not_called()
                    mock_cfg.session.assert_not_called()

    def test_uppercase_http_scheme_disables_ssl_async(self):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = None
            mock_cfg.opensearch_password = None
            with patch.object(ovi, "AsyncOpenSearch") as mock_async:
                ovi.create_os_async_client("HTTP://localhost:9200", is_sigv4_auth=False)
                _, kwargs = mock_async.call_args
                assert kwargs["use_ssl"] is False

    def test_sigv4_auth_forces_ssl_even_for_http_endpoint_async(self):
        mock_session = MagicMock()
        mock_session.get_credentials.return_value = MagicMock()
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.session = mock_session
            mock_cfg.aws_region = "us-east-1"
            with patch.object(ovi, "AsyncOpenSearch") as mock_async:
                with patch.object(ovi, "AWSV4SignerAsyncAuth"):
                    ovi.create_os_async_client("http://my-collection.aoss.amazonaws.com", is_sigv4_auth=True)
                    _, kwargs = mock_async.call_args
                    assert kwargs["use_ssl"] is True

    def test_basic_auth_over_plain_http_warns_async(self, caplog):
        with patch.object(ovi, "GraphRAGConfig") as mock_cfg:
            mock_cfg.opensearch_username = "admin"
            mock_cfg.opensearch_password = "secret"
            with patch.object(ovi, "AsyncOpenSearch"):
                with caplog.at_level("WARNING", logger="graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes"):
                    ovi.create_os_async_client("http://localhost:9200", is_sigv4_auth=False)
                assert any("unencrypted" in r.message for r in caplog.records)


class TestCreateOpensearchVectorClientLocal:

    def test_is_sigv4_auth_threaded_to_both_clients(self):
        with patch.object(ovi, "OpensearchVectorClient", return_value=MagicMock()):
            with patch.object(ovi, "create_os_client", return_value=MagicMock()) as mock_sync:
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()) as mock_async:
                    with patch.object(ovi, "index_is_available", return_value=True):
                        ovi.create_opensearch_vector_client(
                            "https://localhost:9200", "my-index", 1024, MagicMock(), is_sigv4_auth=False
                        )
                        assert mock_sync.call_args.kwargs.get("is_sigv4_auth") is False
                        assert mock_async.call_args.kwargs.get("is_sigv4_auth") is False

    def test_non_sigv4_auth_sets_non_aoss_dummy_auth_service(self):
        captured = {}

        def fake_vector_client(*args, **kwargs):
            captured["http_auth"] = kwargs.get("http_auth")
            return MagicMock()

        with patch.object(ovi, "OpensearchVectorClient", side_effect=fake_vector_client):
            with patch.object(ovi, "create_os_client", return_value=MagicMock()):
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()):
                    with patch.object(ovi, "index_is_available", return_value=True):
                        ovi.create_opensearch_vector_client(
                            "https://localhost:9200", "my-index", 1024, MagicMock(), is_sigv4_auth=False
                        )
                        assert captured["http_auth"].service != "aoss"

    def test_default_is_sigv4_auth_true_keeps_aoss_dummy_auth_service(self):
        captured = {}

        def fake_vector_client(*args, **kwargs):
            captured["http_auth"] = kwargs.get("http_auth")
            return MagicMock()

        with patch.object(ovi, "OpensearchVectorClient", side_effect=fake_vector_client):
            with patch.object(ovi, "create_os_client", return_value=MagicMock()):
                with patch.object(ovi, "create_os_async_client", return_value=MagicMock()):
                    with patch.object(ovi, "index_is_available", return_value=True):
                        ovi.create_opensearch_vector_client(
                            "https://endpoint", "my-index", 1024, MagicMock()
                        )
                        assert captured["http_auth"].service == "aoss"


class TestOpenSearchIndexClientPropertyLocal:

    def _make_local_index(self):
        from graphrag_toolkit.lexical_graph.tenant_id import TenantId
        return ovi.OpenSearchIndex.model_construct(
            index_name="chunk",
            endpoint="https://localhost:9200",
            dimensions=1024,
            embed_model=MagicMock(),
            tenant_id=TenantId(),
            writeable=False,
            is_sigv4_auth=False,
            _client=None,
        )

    def test_client_property_threads_is_sigv4_auth_to_index_exists(self):
        index = self._make_local_index()

        with patch.object(ovi, "index_exists", return_value=False) as mock_index_exists:
            index.client
            assert mock_index_exists.call_args.kwargs.get("is_sigv4_auth") is False

    def test_client_property_threads_is_sigv4_auth_to_vector_client(self):
        index = self._make_local_index()
        mock_vector_client = MagicMock()

        with patch.object(ovi, "index_exists", return_value=True):
            with patch.object(ovi, "create_opensearch_vector_client", return_value=mock_vector_client) as mock_create:
                index.client
                assert mock_create.call_args.kwargs.get("is_sigv4_auth") is False

    def test_client_property_threads_client_kwargs_to_index_exists(self):
        from graphrag_toolkit.lexical_graph.tenant_id import TenantId
        index = ovi.OpenSearchIndex.model_construct(
            index_name="chunk",
            endpoint="http://localhost:9200",
            dimensions=1024,
            embed_model=MagicMock(),
            tenant_id=TenantId(),
            writeable=False,
            is_sigv4_auth=False,
            client_kwargs={"use_ssl": False, "verify_certs": False},
            _client=None,
        )

        with patch.object(ovi, "index_exists", return_value=False) as mock_index_exists:
            index.client
            assert mock_index_exists.call_args.kwargs.get("client_kwargs") == {"use_ssl": False, "verify_certs": False}


# ---------------------------------------------------------------------------
# index_exists: client_kwargs passthrough (plain-HTTP / self-signed local endpoints)
# ---------------------------------------------------------------------------

class TestIndexExistsClientKwargs:

    def _mock_client(self):
        client = MagicMock()
        client.indices.exists.return_value = True
        return client

    def test_default_client_kwargs_none_still_sets_pool_maxsize(self):
        with patch.object(ovi, "create_os_client", return_value=self._mock_client()) as mock_create:
            ovi.index_exists("https://endpoint", "my-index", 1024, writeable=False)
            _, kwargs = mock_create.call_args
            assert kwargs["pool_maxsize"] == 1

    def test_client_kwargs_forwarded_to_create_os_client(self):
        with patch.object(ovi, "create_os_client", return_value=self._mock_client()) as mock_create:
            ovi.index_exists(
                "http://localhost:9200", "my-index", 1024, writeable=False, is_sigv4_auth=False,
                client_kwargs={"use_ssl": False, "verify_certs": False},
            )
            _, kwargs = mock_create.call_args
            assert kwargs["use_ssl"] is False
            assert kwargs["verify_certs"] is False
            assert kwargs["is_sigv4_auth"] is False

    def test_client_kwargs_can_override_default_pool_maxsize(self):
        with patch.object(ovi, "create_os_client", return_value=self._mock_client()) as mock_create:
            ovi.index_exists(
                "https://endpoint", "my-index", 1024, writeable=False,
                client_kwargs={"pool_maxsize": 10},
            )
            _, kwargs = mock_create.call_args
            assert kwargs["pool_maxsize"] == 10
