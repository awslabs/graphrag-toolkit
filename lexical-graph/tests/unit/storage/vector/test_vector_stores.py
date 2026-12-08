# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for VectorStore base + MultiTenantVectorStore + ReadOnlyVectorStore."""

import pytest
from llama_index.core.bridge.pydantic import PrivateAttr

from graphrag_toolkit.lexical_graph import TenantId
from graphrag_toolkit.lexical_graph.storage.vector.dummy_vector_index import (
    DummyVectorIndex,
)
from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import (
    MultiTenantVectorStore,
)
from graphrag_toolkit.lexical_graph.storage.vector.read_only_vector_store import (
    ReadOnlyVectorStore,
)
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore


class TestVectorStore:
    def test_unknown_index_name_raises(self):
        store = VectorStore()
        with pytest.raises(ValueError, match='Invalid index name'):
            store.get_index('bogus')

    def test_missing_known_index_returns_dummy(self):
        store = VectorStore()
        result = store.get_index('chunk')
        assert isinstance(result, DummyVectorIndex)

    def test_registered_index_is_returned(self):
        index = DummyVectorIndex(index_name='chunk')
        store = VectorStore(indexes={'chunk': index})
        assert store.get_index('chunk') is index

    def test_all_indexes_returns_registered_values(self):
        a = DummyVectorIndex(index_name='chunk')
        b = DummyVectorIndex(index_name='statement')
        store = VectorStore(indexes={'chunk': a, 'statement': b})
        result = store.all_indexes()
        assert len(result) == 2
        assert a in result and b in result

    def test_context_manager_yields_self(self):
        store = VectorStore()
        with store as ctx:
            assert ctx is store


class TestMultiTenantVectorStore:
    def test_wrap_returns_existing_wrapper_for_same_tenant(self):
        inner = VectorStore()
        existing = MultiTenantVectorStore(inner=inner, tenant_id=TenantId(value='a'))
        result = MultiTenantVectorStore.wrap(existing, TenantId(value='a'))
        assert result is existing

    def test_wrap_rejects_existing_wrapper_for_other_tenant(self):
        inner = VectorStore()
        existing = MultiTenantVectorStore(inner=inner, tenant_id=TenantId(value='a'))
        with pytest.raises(ValueError, match=r"'a'.*'b'|'b'.*'a'"):
            MultiTenantVectorStore.wrap(existing, TenantId(value='b'))

    def test_wrap_default_tenant_still_wraps(self):
        inner = VectorStore()
        wrapped = MultiTenantVectorStore.wrap(inner, TenantId())
        assert isinstance(wrapped, MultiTenantVectorStore)
        assert wrapped.inner is inner
        assert wrapped.tenant_id.is_default_tenant()

    def test_wrap_default_tenant_wrapper_is_reused_for_default_tenant(self):
        existing = MultiTenantVectorStore.wrap(VectorStore(), TenantId())
        assert MultiTenantVectorStore.wrap(existing, TenantId()) is existing

    def test_wrap_wraps_plain_store(self):
        inner = VectorStore()
        wrapped = MultiTenantVectorStore.wrap(inner, TenantId(value='acme'))
        assert isinstance(wrapped, MultiTenantVectorStore)
        assert wrapped.inner is inner

    def test_get_index_stamps_tenant_id(self):
        index = DummyVectorIndex(index_name='chunk')
        inner = VectorStore(indexes={'chunk': index})
        wrapped = MultiTenantVectorStore(inner=inner, tenant_id=TenantId(value='acme'))
        out = wrapped.get_index('chunk')
        assert out.tenant_id.value == 'acme'

    def test_all_indexes_returns_tenant_stamped_indexes(self):
        a = DummyVectorIndex(index_name='chunk')
        b = DummyVectorIndex(index_name='statement')
        inner = VectorStore(indexes={'chunk': a, 'statement': b})
        wrapped = MultiTenantVectorStore(inner=inner, tenant_id=TenantId(value='acme'))
        result = wrapped.all_indexes()
        assert len(result) == 2
        assert all(idx.tenant_id.value == 'acme' for idx in result)


class TestTenantsSharingOneVectorStore:
    def _shared(self):
        index = DummyVectorIndex(index_name='chunk')
        return VectorStore(indexes={'chunk': index}), index

    def test_each_tenant_gets_its_own_index(self):
        inner, _ = self._shared()
        t1 = MultiTenantVectorStore.wrap(inner, TenantId(value='t1'))
        t2 = MultiTenantVectorStore.wrap(inner, TenantId(value='t2'))
        a = t1.get_index('chunk')
        b = t2.get_index('chunk')
        assert a is not b
        assert a.tenant_id.value == 't1'
        assert b.tenant_id.value == 't2'

    def test_shared_index_is_not_changed(self):
        inner, index = self._shared()
        MultiTenantVectorStore.wrap(inner, TenantId(value='t1')).get_index('chunk')
        assert inner.get_index('chunk') is index
        assert index.tenant_id.is_default_tenant()

    def test_same_wrapper_reuses_its_index(self):
        inner, _ = self._shared()
        t1 = MultiTenantVectorStore.wrap(inner, TenantId(value='t1'))
        assert t1.get_index('chunk') is t1.get_index('chunk')

    def test_all_indexes_do_not_change_shared_indexes(self):
        inner, index = self._shared()
        t1 = MultiTenantVectorStore.wrap(inner, TenantId(value='t1'))
        t2 = MultiTenantVectorStore.wrap(inner, TenantId(value='t2'))
        assert [i.tenant_id.value for i in t1.all_indexes()] == ['t1']
        assert [i.tenant_id.value for i in t2.all_indexes()] == ['t2']
        assert index.tenant_id.is_default_tenant()

    def test_read_only_copy_is_not_writeable_and_shared_index_stays_writeable(self):
        inner, index = self._shared()
        read_only = ReadOnlyVectorStore.wrap(MultiTenantVectorStore.wrap(inner, TenantId(value='t1')))
        out = read_only.get_index('chunk')
        assert out.writeable is False
        assert out.tenant_id.value == 't1'
        assert index.writeable is True
        assert [i.writeable for i in ReadOnlyVectorStore.wrap(inner).all_indexes()] == [False]
        assert index.writeable is True

    def test_read_only_and_tenant_wrappers_over_one_store_do_not_interfere(self):
        inner, _ = self._shared()
        read_only = ReadOnlyVectorStore.wrap(inner)
        writer = MultiTenantVectorStore.wrap(inner, TenantId(value='t1'))
        read_only.get_index('chunk')
        assert writer.get_index('chunk').writeable is True


class TestIndexCopyKeepsSharedClients:
    def test_copy_shares_client_objects_and_resets_lazy_state(self):
        class LazyClientIndex(DummyVectorIndex):
            embed_model: object = None
            _client: object = PrivateAttr(default=None)

        embed_model = object()
        original = LazyClientIndex(index_name='chunk', embed_model=embed_model)
        client = object()
        original._client = client
        copy = original.copy_with(tenant_id=TenantId(value='t1'))
        assert copy.embed_model is embed_model
        assert copy._client is None
        assert original._client is client
        assert original.tenant_id.is_default_tenant()

    def test_copy_resets_initialized_flag(self):
        from graphrag_toolkit.lexical_graph.storage.vector.s3_vector_indexes import S3VectorIndex
        original = S3VectorIndex(index_name='chunk', bucket_name='b', embed_model=object(), dimensions=3, initialized=True)
        assert original.copy_with(tenant_id=TenantId(value='t1')).initialized is False
        assert original.initialized is True


class TestReadOnlyVectorStore:
    def test_wrap_returns_existing_wrapper_unchanged(self):
        inner = VectorStore()
        existing = ReadOnlyVectorStore(inner=inner)
        result = ReadOnlyVectorStore.wrap(existing)
        assert result is existing

    def test_wrap_wraps_plain_store(self):
        inner = VectorStore()
        wrapped = ReadOnlyVectorStore.wrap(inner)
        assert isinstance(wrapped, ReadOnlyVectorStore)

    def test_get_index_marks_index_not_writeable(self):
        index = DummyVectorIndex(index_name='chunk')
        index.writeable = True
        inner = VectorStore(indexes={'chunk': index})
        wrapped = ReadOnlyVectorStore(inner=inner)
        out = wrapped.get_index('chunk')
        assert out.writeable is False

    def test_all_indexes_marks_each_not_writeable(self):
        a = DummyVectorIndex(index_name='chunk')
        b = DummyVectorIndex(index_name='statement')
        a.writeable = True
        b.writeable = True
        inner = VectorStore(indexes={'chunk': a, 'statement': b})
        wrapped = ReadOnlyVectorStore(inner=inner)
        for idx in wrapped.all_indexes():
            assert idx.writeable is False
