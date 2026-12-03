# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from graphrag_toolkit.lexical_graph.tenant_id import TenantId

from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb.hydradb_ids import (
    ID_MASK,
    coerce_property,
    hash_key,
    physical_label,
    quote_ident,
    select_source_rows,
)


def test_hash_key_is_stable_and_non_negative():
    assert hash_key('source-1') == hash_key('source-1')
    assert hash_key('source-1') != hash_key('source-2')
    assert 0 <= hash_key('source-1') <= ID_MASK


def test_physical_label_matches_tenant_suffix():
    assert physical_label('__Source__', TenantId()) == '__Source__'
    assert physical_label('__Entity__', TenantId('acme')) == '__Entity__acme__'


def test_quote_ident_doubles_backticks():
    assert quote_ident('__Source__') == '`__Source__`'
    assert quote_ident('a`b') == '`a``b`'


def test_coerce_property_json_for_lists():
    assert coerce_property(True) is True
    assert coerce_property(3) == 3
    assert coerce_property('ada') == 'ada'
    assert coerce_property(None) is None
    assert coerce_property(['a', 'b']) == '["a", "b"]'


def test_source_hash_keeps_the_owner_and_lets_the_last_eligible_row_win():
    rows = [
        {'lg_key': 'k', 'props': {'sourceHash': 'h1', 'title': 'first'}},
        {'lg_key': 'k', 'props': {'sourceHash': 'h2', 'title': 'second'}},
        {'lg_key': 'k', 'props': {'sourceHash': 'h1', 'title': 'third'}},
    ]
    chosen = select_source_rows(rows, {'k': 'h1'})
    assert chosen == [rows[2]]

    blocked = select_source_rows(
        [{'lg_key': 'k', 'props': {'sourceHash': 'other', 'title': 'nope'}}],
        {'k': 'h1'},
    )
    assert blocked == []
