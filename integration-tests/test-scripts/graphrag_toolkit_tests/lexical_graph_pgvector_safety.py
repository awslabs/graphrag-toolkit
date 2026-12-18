# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify lexical-graph binds filter values, metadata keys, and id lists at the
PGVector store SQL sinks against a live Postgres+pgvector engine.

The PGIndex sinks (top_k filters, delete_embeddings, update_versioning) build SQL
from user-supplied filter values, metadata keys, and node ids. Before the fix these
were interpolated; a crafted value or key could break out of the WHERE clause. The
test drives the real index from VectorStoreFactory with injection payloads and
confirms they stay inert, plus a red-state proof that the pre-fix interpolation
would break out on the same engine.

Requires a Postgres-backed VECTOR_STORE (postgres:// or postgresql://), i.e. a
'*-postgresql' env-type. Skips on any other vector store.
"""

import os
import json
import unittest
import uuid
from typing import Dict, Any

import numpy as np

import graphrag_toolkit.lexical_graph.storage.vector.pg_vector_indexes as pvi
from graphrag_toolkit.lexical_graph import TenantId
from graphrag_toolkit.lexical_graph.storage import VectorStoreFactory
from graphrag_toolkit.lexical_graph.storage.vector.multi_tenant_vector_store import MultiTenantVectorStore
from graphrag_toolkit.lexical_graph.storage.vector.read_only_vector_store import ReadOnlyVectorStore
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from llama_index.core.schema import QueryBundle, TextNode
from llama_index.core.vector_stores.types import (
    FilterCondition, FilterOperator, MetadataFilter, MetadataFilters,
)

from graphrag_toolkit_tests.integration_test_base import IntegrationTestBase
from graphrag_toolkit_tests.integration_test_handler import IntegrationTestHandler


VALUE_PAYLOAD = "' OR '1'='1"
KEY_PAYLOAD = "category' OR '1'='1"
ID_PAYLOAD = "x') OR '1'='1"

VERSIONING_TIMESTAMP = 999

# Two seed rows with known metadata. A working filter resolves 'keep1' only; an
# injected filter that breaks out of the WHERE clause would return both.
SEED_ROWS = [
    ('pgvec-keep1', {'source': {'metadata': {'category': 'tech', 'count': 5}, 'versioning': {}}}),
    ('pgvec-keep2', {'source': {'metadata': {'category': 'science', 'count': 1}, 'versioning': {}}}),
]
SEED_IDS = [cid for cid, _ in SEED_ROWS]


class LexicalGraphPGVectorInjectionSafety(IntegrationTestBase):
    """Drive the real PGVector sinks with SQL-injection payloads and confirm the
    bound parameters keep them inert: injected filter values and metadata keys
    match nothing, injected ids delete/update nothing, plus a red-state proof
    that the pre-fix interpolation would break out on the same engine.
    """

    @property
    def description(self):
        return 'PGVector store binds filter values, keys, and id lists at the SQL sinks'

    def _is_pgvector(self):
        vector_store = os.environ.get('VECTOR_STORE', '')
        return vector_store.startswith('postgres://') or vector_store.startswith('postgresql://')

    def _embedding(self, index, i):
        """A distinct unit vector of the index's dimensionality for seed row i."""
        vec = [0.0] * index.dimensions
        vec[i % index.dimensions] = 1.0
        return np.array(vec)

    def _reset(self, index):
        """Truncate the chunk table and reseed the two known rows."""
        dbconn = index._get_connection()
        cur = dbconn.cursor()
        try:
            cur.execute(f'TRUNCATE {index.schema_name}.{index.underlying_index_name()};')  # nosec B608 - internal identifiers, not user input
            for i, (cid, meta) in enumerate(SEED_ROWS):
                cur.execute(
                    f'INSERT INTO {index.schema_name}.{index.underlying_index_name()} '  # nosec B608 - internal identifiers, not user input
                    f'({index.index_name}Id, value, metadata, embedding) VALUES (%s, %s, %s, %s);',
                    (cid, cid, json.dumps(meta), self._embedding(index, i)),
                )
        finally:
            cur.close()
            dbconn.close()

    def _row_count(self, index, where=''):
        dbconn = index._get_connection()
        cur = dbconn.cursor()
        try:
            cur.execute(f'SELECT count(*) FROM {index.schema_name}.{index.underlying_index_name()} {where};')  # nosec B608 - internal identifiers plus a literal WHERE fragment, not user input
            return cur.fetchone()[0]
        finally:
            cur.close()
            dbconn.close()

    def _eq(self, key, value):
        return FilterConfig(source_filters=MetadataFilters(
            filters=[MetadataFilter(key=key, value=value, operator=FilterOperator.EQ)],
            condition=FilterCondition.AND))

    def _top_k_categories(self, index, filter_config):
        """Run top_k with a fixed query embedding and return the matched categories."""
        bundle = QueryBundle(query_str='q', embedding=list(self._embedding(index, 0)))
        original = pvi.to_embedded_query
        pvi.to_embedded_query = lambda qb, model: bundle
        try:
            results = index.top_k(bundle, top_k=10, filter_config=filter_config)
        finally:
            pvi.to_embedded_query = original
        return [r['source']['metadata']['category'] for r in results]

    def _redstate_bypass_count(self, index):
        """Run the pre-fix interpolated filter value directly, proving the payload
        breaks out on this engine when it is not bound."""
        dbconn = index._get_connection()
        cur = dbconn.cursor()
        try:
            old_where = "(((metadata->'source'->'metadata'->>'category')::text = '%s'))" % VALUE_PAYLOAD
            cur.execute(
                f"SELECT {index.index_name}Id FROM {index.schema_name}.{index.underlying_index_name()} WHERE {old_where};"  # nosec B608 - deliberate red-state demonstration of the pre-fix interpolation
            )
            return len(cur.fetchall())
        finally:
            cur.close()
            dbconn.close()

    def _run_test(self, handler: IntegrationTestHandler, params: Dict[str, Any]):

        if not self._is_pgvector():
            handler.skip()
            return

        with VectorStoreFactory.for_vector_store(os.environ['VECTOR_STORE']) as vector_store:

            index = vector_store.get_index('chunk')
            index.enable_for_versioning(ids=SEED_IDS)

            # --- Legitimate filter resolves the matching row ---
            self._reset(index)
            legit_categories = self._top_k_categories(index, self._eq('category', 'tech'))

            # --- Injected filter value must match nothing ---
            self._reset(index)
            injected_value_categories = self._top_k_categories(index, self._eq('category', VALUE_PAYLOAD))

            # --- Injected metadata key must resolve to a missing property, not break out ---
            self._reset(index)
            injected_key_categories = self._top_k_categories(index, self._eq(KEY_PAYLOAD, 'tech'))

            # --- Injected id must not delete other rows ---
            self._reset(index)
            index.delete_embeddings(ids=[ID_PAYLOAD])
            rows_after_delete = self._row_count(index)

            # --- Injected id must not version other rows ---
            self._reset(index)
            index.update_versioning(versioning_timestamp=VERSIONING_TIMESTAMP, ids=[ID_PAYLOAD])
            rows_versioned = self._row_count(index, f'WHERE valid_to = {VERSIONING_TIMESTAMP}')

            # --- Red-state proof: the un-bound interpolation breaks out on this engine ---
            self._reset(index)
            redstate_bypass_count = self._redstate_bypass_count(index)

            self._reset(index)

        handler.add_output('legit_categories', legit_categories)
        handler.add_output('injected_value_categories', injected_value_categories)
        handler.add_output('injected_key_categories', injected_key_categories)
        handler.add_output('rows_after_delete', rows_after_delete)
        handler.add_output('rows_versioned', rows_versioned)
        handler.add_output('redstate_bypass_count', redstate_bypass_count)

        class PGVectorInjectionAssertions(unittest.TestCase):

            @classmethod
            def setUpClass(cls):
                cls._legit_categories = legit_categories
                cls._injected_value_categories = injected_value_categories
                cls._injected_key_categories = injected_key_categories
                cls._rows_after_delete = rows_after_delete
                cls._rows_versioned = rows_versioned
                cls._redstate_bypass_count = redstate_bypass_count

            def test_legit_text_filter_resolves(self):
                """A legitimate equality filter resolves only the matching row"""
                self.assertEqual(self._legit_categories, ['tech'])

            def test_injected_filter_value_matches_nothing(self):
                """The injected filter value is bound, so it matches no rows"""
                self.assertEqual(self._injected_value_categories, [])

            def test_injected_filter_key_matches_nothing(self):
                """The injected metadata key is bound into the JSON path, so it
                resolves to a missing property rather than breaking out"""
                self.assertEqual(self._injected_key_categories, [])

            def test_injected_id_does_not_delete(self):
                """delete_embeddings binds the id list; both seed rows survive"""
                self.assertEqual(self._rows_after_delete, 2)

            def test_injected_id_does_not_update_versioning(self):
                """update_versioning binds the id list; no rows are versioned"""
                self.assertEqual(self._rows_versioned, 0)

            def test_pre_fix_interpolation_would_break_out(self):
                """Red-state: the old interpolated filter value bypasses on the
                same engine, so the inert results above are the fix working, not
                a lenient engine"""
                self.assertEqual(self._redstate_bypass_count, 2)

        handler.run_assertions(PGVectorInjectionAssertions)


class LexicalGraphPGVectorEmptyOrFilter(LexicalGraphPGVectorInjectionSafety):
    """Drive the real PGVector top_k with an empty OR filter and confirm it
    matches no rows, alone and nested inside an AND.
    """

    @property
    def description(self):
        return 'PGVector store makes an empty OR metadata filter match nothing'

    def _config(self, condition, *filters):
        return FilterConfig(source_filters=MetadataFilters(filters=list(filters), condition=condition))

    def _category_is(self, value):
        return MetadataFilter(key='category', value=value, operator=FilterOperator.EQ)

    def _run_test(self, handler: IntegrationTestHandler, params: Dict[str, Any]):

        if not self._is_pgvector():
            handler.skip()
            return

        empty_or = MetadataFilters(filters=[], condition=FilterCondition.OR)

        with VectorStoreFactory.for_vector_store(os.environ['VECTOR_STORE']) as vector_store:

            index = vector_store.get_index('chunk')
            index.enable_for_versioning(ids=SEED_IDS)

            self._reset(index)
            try:
                categories = {
                    'empty_or': self._top_k_categories(index, self._config(FilterCondition.OR)),
                    'and_with_empty_or': self._top_k_categories(
                        index, self._config(FilterCondition.AND, self._category_is('tech'), empty_or)
                    ),
                    'or_with_empty_or': self._top_k_categories(
                        index, self._config(FilterCondition.OR, self._category_is('tech'), empty_or)
                    ),
                    'empty_and': self._top_k_categories(index, self._config(FilterCondition.AND)),
                }
            finally:
                self._reset(index)

        for name, matched in categories.items():
            handler.add_output(name, matched)

        class PGVectorEmptyOrAssertions(unittest.TestCase):

            def test_an_empty_or_matches_nothing(self):
                self.assertEqual(categories['empty_or'], [])

            def test_an_and_holding_an_empty_or_matches_nothing(self):
                self.assertEqual(categories['and_with_empty_or'], [])

            def test_an_or_holding_an_empty_or_keeps_its_other_branch(self):
                self.assertEqual(categories['or_with_empty_or'], ['tech'])

            def test_an_empty_and_still_applies_no_filter(self):
                self.assertEqual(sorted(categories['empty_and']), ['science', 'tech'])

        handler.run_assertions(PGVectorEmptyOrAssertions)


class LexicalGraphPGVectorTenantIsolation(LexicalGraphPGVectorInjectionSafety):
    """Write as two tenants over one shared PGVector store and confirm each tenant
    reads back only its own rows, through the same wrapper chain an engine builds.
    """

    @property
    def description(self):
        return 'Two tenants over one shared PGVector store never see each other\'s rows'

    def _drop_tenant_table(self, index):
        dbconn = index._get_connection()
        cur = dbconn.cursor()
        try:
            cur.execute(f'DROP TABLE IF EXISTS {index.schema_name}.{index.underlying_index_name()};')  # nosec B608 - internal identifiers, not user input
        finally:
            cur.close()
            dbconn.close()

    def _run_test(self, handler: IntegrationTestHandler, params: Dict[str, Any]):

        if not self._is_pgvector():
            handler.skip()
            return

        run = uuid.uuid4().hex[:8]
        tenant_a, tenant_b = f'isoa{run}', f'isob{run}'
        node_a = TextNode(id_=f'{tenant_a}-1', text=f'text of {tenant_a}', metadata={'marker': f'{tenant_a}-1'})
        node_b = TextNode(id_=f'{tenant_b}-1', text=f'text of {tenant_b}', metadata={'marker': f'{tenant_b}-1'})
        query = QueryBundle(query_str='anything')

        with VectorStoreFactory.for_vector_store(os.environ['VECTOR_STORE']) as vector_store:

            def writer(tenant):
                return MultiTenantVectorStore.wrap(vector_store, TenantId(value=tenant)).get_index('chunk')

            def reader(tenant):
                return ReadOnlyVectorStore.wrap(
                    MultiTenantVectorStore.wrap(vector_store, TenantId(value=tenant))
                ).get_index('chunk')

            writer_a, writer_b = writer(tenant_a), writer(tenant_b)
            try:
                writer_a.add_embeddings([node_a])
                writer_b.add_embeddings([node_b])

                # Both readers are obtained before either query runs, so a shared index object that the
                # second call changes shows up as a cross-tenant read, not as a missing table
                reader_a, reader_b = reader(tenant_a), reader(tenant_b)

                seen_by_a = {r['marker'] for r in reader_a.top_k(query, top_k=10)}
                seen_by_b = {r['marker'] for r in reader_b.top_k(query, top_k=10)}
                rows_a = reader_a.get_embeddings([node_a.id_, node_b.id_])
                rows_b = reader_b.get_embeddings([node_a.id_, node_b.id_])
                ids_a = [r['id'] for r in rows_a]
                ids_b = [r['id'] for r in rows_b]
            finally:
                self._drop_tenant_table(writer_a)
                self._drop_tenant_table(writer_b)

        handler.add_output('seen_by_a', sorted(seen_by_a))
        handler.add_output('seen_by_b', sorted(seen_by_b))
        handler.add_output('ids_a', ids_a)
        handler.add_output('ids_b', ids_b)

        class PGVectorTenantIsolationAssertions(unittest.TestCase):

            def test_each_tenant_searches_only_its_own_rows(self):
                self.assertEqual(seen_by_a, {node_a.id_})
                self.assertEqual(seen_by_b, {node_b.id_})

            def test_each_tenant_fetches_only_its_own_rows_by_id(self):
                self.assertEqual(ids_a, [node_a.id_])
                self.assertEqual(ids_b, [node_b.id_])

        handler.run_assertions(PGVectorTenantIsolationAssertions)
