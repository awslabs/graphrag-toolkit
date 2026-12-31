# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for OpenSearchIndex versioning updates and bulk update error handling (#806).

Covers:
  - update_versioning / enable_for_versioning / delete_embeddings change the
    documents that became searchable while they waited for recent writes
  - _try_bulk_update reads an item's error under its operation
    (item['update']['error']) and returns its doc id as failed
  - docs still throttled after the last bulk attempt are returned as failed
"""

import json
from unittest.mock import MagicMock, patch, PropertyMock

import pytest

from ._opensearch_test_support import install_opensearch_mocks

install_opensearch_mocks()

import graphrag_toolkit.lexical_graph.storage.vector.opensearch_vector_indexes as ovi  # noqa: E402


def _make_index():
    return ovi.OpenSearchIndex(
        index_name='chunk',
        endpoint='http://localhost:9200',
        dimensions=1024,
        embed_model='cohere.embed-english-v3',
    )


@pytest.fixture
def os_client():
    client = MagicMock()
    client._os_client = MagicMock()
    with patch.object(ovi.OpenSearchIndex, 'client', new_callable=PropertyMock, return_value=client), \
         patch.object(ovi.OpenSearchIndex, 'underlying_index_name', return_value='chunk'), \
         patch.object(ovi.time, 'sleep'):
        yield client._os_client


def _bulk_doc_ids(bulk_call):
    """Doc ids named by the action lines of one bulk request body."""
    doc_ids = []
    for line in bulk_call.kwargs['body'].split('\n'):
        action = json.loads(line)
        for op in ('update', 'delete'):
            if op in action:
                doc_ids.append(action[op]['_id'])
    return doc_ids


def _ok(operation, doc_ids):
    return {'errors': False, 'items': [{operation: {'_id': d, 'status': 200}} for d in doc_ids]}


class TestLateVisibleDocuments:
    """Docs found while waiting for recent writes are changed too."""

    @pytest.mark.parametrize('call, operation', [
        (lambda index: index.update_versioning(500, ['n1', 'n2']), 'update'),
        (lambda index: index.enable_for_versioning(['n1', 'n2']), 'update'),
        (lambda index: index.delete_embeddings(['n1', 'n2']), 'delete'),
    ])
    def test_a_document_found_during_the_wait_is_changed(self, os_client, call, operation):
        index = _make_index()
        lookups = iter([
            {'n1': ['d1']},                  # first lookup: n2 not yet searchable
            {'n1': ['d1'], 'n2': ['d2']},    # found during the wait
        ])
        os_client.bulk.side_effect = lambda body: _ok(operation, ['d1', 'd2'])

        with patch.object(ovi.OpenSearchIndex, '_get_existing_doc_ids_for_ids', side_effect=lambda ids: next(lookups)):
            failed = call(index)

        assert failed == []
        (bulk_call,) = os_client.bulk.call_args_list
        assert sorted(_bulk_doc_ids(bulk_call)) == ['d1', 'd2']


class TestBulkUpdateErrors:
    """Bulk item errors are read under the operation and reported as failed ids."""

    def test_an_item_error_under_the_operation_is_returned_as_failed(self, os_client):
        index = _make_index()
        os_client.bulk.return_value = {
            'errors': True,
            'items': [
                {'update': {'_id': 'd1', 'status': 200}},
                {'update': {'_id': 'd2', 'status': 403, 'error': {'type': 'security_exception', 'reason': 'denied'}}},
            ],
        }

        with patch.object(ovi.OpenSearchIndex, '_get_existing_doc_ids_for_ids', return_value={'n1': ['d1'], 'n2': ['d2']}):
            failed = index.update_versioning(500, ['n1', 'n2'])

        assert failed == ['n2']
        assert os_client.bulk.call_count == 1

    def test_docs_still_throttled_after_the_last_attempt_are_returned_as_failed(self, os_client):
        index = _make_index()
        os_client.bulk.return_value = {
            'errors': True,
            'items': [{'update': {'_id': 'd1', 'status': 429, 'error': {'type': 'too_many_requests'}}}],
        }

        with patch.object(ovi.OpenSearchIndex, '_get_existing_doc_ids_for_ids', return_value={'n1': ['d1']}):
            failed = index.update_versioning(500, ['n1'])

        assert failed == ['n1']
        assert os_client.bulk.call_count == 6

    def test_a_throttled_doc_that_succeeds_on_retry_is_not_failed(self, os_client):
        index = _make_index()
        os_client.bulk.side_effect = [
            {'errors': True, 'items': [{'update': {'_id': 'd1', 'status': 429, 'error': {'type': 'too_many_requests'}}}]},
            _ok('update', ['d1']),
        ]

        with patch.object(ovi.OpenSearchIndex, '_get_existing_doc_ids_for_ids', return_value={'n1': ['d1']}):
            failed = index.update_versioning(500, ['n1'])

        assert failed == []
        assert os_client.bulk.call_count == 2

    def test_a_delete_of_a_missing_doc_is_still_ignored(self, os_client):
        index = _make_index()
        os_client.bulk.return_value = {
            'errors': True,
            'items': [{'delete': {'_id': 'd1', 'status': 404, 'result': 'not_found'}}],
        }

        with patch.object(ovi.OpenSearchIndex, '_get_existing_doc_ids_for_ids', return_value={'n1': ['d1']}):
            failed = index.delete_embeddings(['n1'])

        assert failed == []
