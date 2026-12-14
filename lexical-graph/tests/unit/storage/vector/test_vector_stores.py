# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for VectorStore base + MultiTenantVectorStore + ReadOnlyVectorStore."""

import copy
import gc
import pickle
import threading
import time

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
from graphrag_toolkit.lexical_graph.storage.vector import vector_store as vector_store_module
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


class _CountingIndex(DummyVectorIndex):
    """Index that counts how many clients and create calls it makes."""
    _client: object = PrivateAttr(default=None)
    initialized: bool = False
    created: list = []

    @property
    def client(self):
        if self._client is None:
            self._client = object()
            if not self.initialized:
                self.created.append(self.underlying_index_name())
                self.initialized = True
        return self._client


class TestReadOnlyWrappersShareClient:
    def _store(self):
        index = _CountingIndex(index_name='chunk', created=[])
        return VectorStore(indexes={'chunk': index}), index

    def test_read_only_wrappers_over_one_store_share_one_client_and_one_create(self):
        inner, index = self._store()
        wrappers = [ReadOnlyVectorStore.wrap(inner) for _ in range(5)]
        clients = [w.get_index('chunk').client for w in wrappers]
        assert all(c is clients[0] for c in clients)
        assert index.created == ['chunk']

    def test_read_only_copy_of_a_used_index_reuses_its_client(self):
        inner, index = self._store()
        client = index.client
        assert ReadOnlyVectorStore.wrap(inner).get_index('chunk').client is client
        assert index.created == ['chunk']

    def test_tenant_copy_gets_its_own_client_and_index_name(self):
        inner, index = self._store()
        client = index.client
        tenant_index = MultiTenantVectorStore.wrap(inner, TenantId(value='t1')).get_index('chunk')
        assert tenant_index._client is None
        assert tenant_index.initialized is False
        assert tenant_index.client is not client
        assert index.created == ['chunk', tenant_index.underlying_index_name()]
        assert tenant_index.underlying_index_name() != 'chunk'

    def test_read_only_over_tenant_store_keeps_the_tenant_client(self):
        inner, _ = self._store()
        tenant_store = MultiTenantVectorStore.wrap(inner, TenantId(value='t1'))
        wrappers = [ReadOnlyVectorStore.wrap(tenant_store) for _ in range(2)]
        first, second = [w.get_index('chunk') for w in wrappers]
        assert first.client is second.client
        assert first.underlying_index_name() == tenant_store.get_index('chunk').underlying_index_name()

    def _chains(self, inner, tenant, n=5):
        return [ReadOnlyVectorStore.wrap(MultiTenantVectorStore.wrap(inner, TenantId(value=tenant))) for _ in range(n)]

    @pytest.mark.parametrize('tenant', [None, 't1'])
    def test_engine_chains_over_one_store_make_one_client_and_one_create(self, tenant):
        inner, index = self._store()
        chains = self._chains(inner, tenant)
        clients = [chain.get_index('chunk').client for chain in chains]
        assert all(c is clients[0] for c in clients)
        assert len(index.created) == 1

    def test_two_tenants_over_one_store_get_separate_clients_and_names(self):
        inner, index = self._store()
        chains_one, chains_two = self._chains(inner, 't1'), self._chains(inner, 't2')
        one = [c.get_index('chunk') for c in chains_one]
        two = [c.get_index('chunk') for c in chains_two]
        clients = {id(i.client) for i in one + two}
        assert len(clients) == 2
        assert len(index.created) == 2 and len(set(index.created)) == 2
        assert one[0].tenant_id.value == 't1' and two[0].tenant_id.value == 't2'
        assert index.tenant_id.is_default_tenant()

    def test_threads_building_chains_end_up_with_one_copy_per_tenant(self, monkeypatch):
        inner, _ = self._store()
        slow_copy = _CountingIndex.copy_with

        def copy_with(index, **update):
            time.sleep(0.005)  # widen the window in which unlocked threads would each make a copy
            return slow_copy(index, **update)

        monkeypatch.setattr(_CountingIndex, 'copy_with', copy_with)
        results, wrappers, barrier = [], [], threading.Barrier(16)

        def build(tenant):
            barrier.wait()
            wrapper = ReadOnlyVectorStore.wrap(MultiTenantVectorStore.wrap(inner, TenantId(value=tenant)))
            wrappers.append(wrapper)  # engines keep their wrappers; the cache holds copies weakly
            results.append((tenant, wrapper.get_index('chunk')))

        threads = [threading.Thread(target=build, args=('t1' if n % 2 else 't2',)) for n in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for tenant in ('t1', 't2'):
            assert len({id(i) for t, i in results if t == tenant}) == 1

    @staticmethod
    def _cache_size(inner):
        return len(inner._derived_indexes)

    def test_copies_are_dropped_once_no_wrapper_holds_them(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 0)  # weak sharing only
        inner, index = self._store()
        chains = self._chains(inner, 't1')
        for chain in chains:
            chain.get_index('chunk').client
        assert self._cache_size(inner) == 2  # the tenant copy and its read-only copy
        del chain, chains
        gc.collect()
        assert self._cache_size(inner) == 0
        fresh_chain = self._chains(inner, 't1', n=1)[0]
        fresh_chain.get_index('chunk').client
        assert len(index.created) == 2  # a fresh copy, so a fresh client and create call
        assert self._cache_size(inner) == 2

    def test_many_tenants_created_and_dropped_leave_the_cache_empty(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 0)  # weak sharing only
        inner, _ = self._store()
        for n in range(1000):
            self._chains(inner, f'tenant{n}', n=1)[0].get_index('chunk').client
        gc.collect()
        assert self._cache_size(inner) == 0

    def test_sequential_engines_share_one_client_and_one_create(self):
        # An engine per call, dropped after each call (as the MCP server does)
        inner, index = self._store()
        clients = []
        for _ in range(5):
            chain = self._chains(inner, 't1', n=1)[0]
            clients.append(chain.get_index('chunk').client)
            del chain
            gc.collect()
        assert all(c is clients[0] for c in clients)
        assert len(index.created) == 1

    def test_sequential_engines_of_two_tenants_keep_separate_clients(self):
        inner, index = self._store()
        clients = {}
        for tenant in ('t1', 't2', 't1', 't2', 't1'):
            chain = self._chains(inner, tenant, n=1)[0]
            clients.setdefault(tenant, set()).add(id(chain.get_index('chunk').client))
            del chain
            gc.collect()
        assert len(clients['t1']) == 1 and len(clients['t2']) == 1 and clients['t1'] != clients['t2']
        assert len(index.created) == 2 and len(set(index.created)) == 2

    def test_recent_copies_are_bounded_and_the_oldest_goes_first(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 4)  # two tenants: a copy and a read-only copy each
        inner, index = self._store()

        def use(tenant):
            chain = self._chains(inner, tenant, n=1)[0]
            chain.get_index('chunk').client

        for tenant in ('t1', 't2', 't1', 't3'):  # t2 is now the least recently used
            use(tenant)
        gc.collect()
        assert len(inner._recent_indexes) == 4
        names = [h.index.underlying_index_name() for h in inner._recent_indexes.values()]  # oldest first
        assert names == ['chunk_t1', 'chunk_t1', 'chunk_t3', 'chunk_t3']
        assert self._cache_size(inner) == 4  # nothing outside the LRU is kept
        use('t2')  # was dropped: a fresh copy and client
        assert index.created.count('chunk_t2') == 2
        use('t3')  # still warm
        assert index.created.count('chunk_t3') == 1

    def test_many_tenants_leave_only_the_recent_ones_held(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 8)
        inner, _ = self._store()
        for n in range(1000):
            self._chains(inner, f'tenant{n}', n=1)[0].get_index('chunk').client
        gc.collect()
        assert len(inner._recent_indexes) == 8
        assert self._cache_size(inner) == 8

    def test_an_evicted_copy_a_live_engine_holds_stays_shared(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 2)
        inner, index = self._store()
        live = self._chains(inner, 't1', n=1)[0]
        client = live.get_index('chunk').client
        for n in range(10):
            self._chains(inner, f'other{n}', n=1)[0].get_index('chunk').client
        gc.collect()
        assert all(k[0] != 'chunk_t1' for k in inner._recent_indexes)  # evicted from the LRU
        again = self._chains(inner, 't1', n=1)[0]
        assert again.get_index('chunk').client is client  # still shared with the live engine
        assert index.created.count('chunk_t1') == 1

    def test_a_copy_an_engine_still_holds_is_not_collected(self):
        inner, index = self._store()
        chain = self._chains(inner, 't1', n=1)[0]
        client = chain.get_index('chunk').client
        gc.collect()
        assert chain.get_index('chunk').client is client  # same copy, no second client
        other = self._chains(inner, 't1', n=1)[0]
        assert other.get_index('chunk').client is client
        assert len(index.created) == 1

    def test_dropped_tenant_does_not_affect_a_live_one(self, monkeypatch):
        monkeypatch.setattr(vector_store_module, '_RECENT_DERIVED_INDEXES', 0)  # weak sharing only
        inner, _ = self._store()
        live = self._chains(inner, 't1', n=1)[0]
        client = live.get_index('chunk').client
        self._chains(inner, 't2', n=1)[0].get_index('chunk').client
        gc.collect()
        assert self._cache_size(inner) == 2
        assert live.get_index('chunk').client is client

    def test_stores_with_cached_copies_can_be_pickled(self):
        inner, _ = self._store()
        chain = self._chains(inner, 't1', n=1)[0]
        chain.get_index('chunk')
        restored = pickle.loads(pickle.dumps(chain))
        assert restored.get_index('chunk').tenant_id.value == 't1'
        assert len(restored.inner.inner._recent_indexes) == 2  # rebuilt empty, then filled by the call above

    def test_deepcopy_starts_with_empty_caches(self):
        inner, _ = self._store()
        chain = self._chains(inner, 't1', n=1)[0]
        chain.get_index('chunk')
        assert inner._recent_indexes and inner._derived_indexes
        copied = copy.deepcopy(inner)
        assert not copied._recent_indexes and not copied._derived_indexes and not copied._held_indexes
        assert inner._recent_indexes and inner._derived_indexes  # the original keeps its caches

    def test_same_tenant_rewrap_returns_wrapper_and_other_tenant_raises(self):
        inner, _ = self._store()
        wrapper = MultiTenantVectorStore.wrap(inner, TenantId(value='t1'))
        assert MultiTenantVectorStore.wrap(wrapper, TenantId(value='t1')) is wrapper
        with pytest.raises(ValueError):
            MultiTenantVectorStore.wrap(wrapper, TenantId(value='t2'))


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
