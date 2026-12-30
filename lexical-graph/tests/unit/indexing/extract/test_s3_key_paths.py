# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import ntpath
from unittest.mock import Mock

import pytest

from graphrag_toolkit.lexical_graph.indexing.extract import (
    batch_extractor_base,
    resume,
    run_manifest,
    run_plan,
    run_store,
)
from graphrag_toolkit.lexical_graph.indexing.load import s3_based_docs


@pytest.fixture(autouse=True)
def windows_path_join(monkeypatch):
    """Make legacy unqualified joins behave as they do on Windows."""
    for module in (
        batch_extractor_base,
        resume,
        run_manifest,
        run_plan,
        run_store,
        s3_based_docs,
    ):
        monkeypatch.setattr(module, 'join', ntpath.join, raising=False)


@pytest.fixture
def coordinates():
    return {
        'bucket_name': 'bucket',
        'key_prefix': 'scope',
        'collection_id': 'collection',
    }


@pytest.fixture
def manifest_store(coordinates):
    store = run_manifest.RunManifestStore(**coordinates, run_id='run')
    store.run_path = Mock(return_value='scope/collection/_runs/run')
    return store


@pytest.fixture
def resumed_source(monkeypatch):
    chunk_key = 'scope/collection/source/node.json'
    marker_key = 'scope/collection/source/_markers/_COMPLETE-digest'
    paginator = Mock()
    paginator.paginate.return_value = [
        {'Contents': [{'Key': chunk_key}, {'Key': marker_key}]}
    ]
    s3_client = Mock()
    s3_client.get_paginator.return_value = paginator

    chunk_id_from_key = Mock(return_value='node')
    is_complete = Mock(return_value=True)
    monkeypatch.setattr(resume, 'chunk_id_from_key', chunk_id_from_key)
    monkeypatch.setattr(resume, 'is_complete', is_complete)

    staged = resume.staged_source_ids(
        'bucket', 'scope', 'collection', s3_client, num_threads=1
    )
    assert staged == {'source'}

    return s3_client, paginator, chunk_id_from_key, is_complete, chunk_key, marker_key


def test_run_artifact_path_uses_s3_slashes(coordinates):
    store = run_store.RunArtifactStore(**coordinates)

    assert store.run_path('run') == 'scope/collection/_runs/run'


def test_run_plan_key_uses_s3_slashes(coordinates):
    store = run_plan.RunPlanStore(**coordinates)
    store.run_path = Mock(return_value='scope/collection/_runs/run')

    assert store.key('run') == 'scope/collection/_runs/run/plan.json'


def test_run_manifest_partition_key_uses_s3_slashes(manifest_store):
    assert manifest_store.partition_key('partition') == (
        'scope/collection/_runs/run/partitions/partition.json'
    )


def test_run_manifest_rollup_key_uses_s3_slashes(manifest_store):
    assert manifest_store.rollup_key() == 'scope/collection/_runs/run/rollup.json'


def test_run_manifest_listing_prefix_uses_s3_slashes(manifest_store):
    paginator = Mock()
    paginator.paginate.return_value = []
    s3_client = Mock()
    s3_client.get_paginator.return_value = paginator

    assert manifest_store.list_partition_keys(s3_client) == []
    s3_client.get_paginator.assert_called_once_with('list_objects_v2')
    paginator.paginate.assert_called_once_with(
        Bucket='bucket',
        Prefix='scope/collection/_runs/run/partitions/',
    )


def test_resume_collection_listing_prefix_uses_s3_slashes(resumed_source):
    s3_client, paginator, _, _, _, _ = resumed_source

    s3_client.get_paginator.assert_called_once_with('list_objects_v2')
    paginator.paginate.assert_called_once_with(
        Bucket='bucket', Prefix='scope/collection/'
    )


def test_resume_source_prefix_uses_s3_slashes(resumed_source):
    _, _, chunk_id_from_key, is_complete, chunk_key, marker_key = resumed_source

    chunk_id_from_key.assert_called_once_with(
        chunk_key, 'scope/collection/source/'
    )
    is_complete.assert_called_once_with(
        ['node'], [marker_key], 'bucket', resumed_source[0]
    )


def test_collection_record_key_uses_s3_slashes():
    assert s3_based_docs.collection_record_key('scope', 'collection') == (
        'scope/collection/_staging.json'
    )


def test_completion_marker_key_uses_s3_slashes():
    node_ids = ['node']
    marker_name = s3_based_docs.completion_marker_name(node_ids)

    assert s3_based_docs.completion_marker_key(
        'scope/collection/source', node_ids
    ) == f'scope/collection/source/_markers/{marker_name}'


def test_source_document_prefix_uses_s3_slashes():
    doc = Mock()
    doc.source_id.return_value = 'source'
    node = Mock(node_id='node')

    assert s3_based_docs.source_document_prefix(
        'scope/collection', doc, [node]
    ) == 'scope/collection/source'


def test_collection_listing_prefix_uses_s3_slashes():
    paginator = Mock()
    paginator.paginate.return_value = [{'CommonPrefixes': [], 'Contents': []}]

    assert s3_based_docs.list_collection(
        'bucket', 'scope', 'collection', paginator
    ) == ([], False)
    paginator.paginate.assert_called_once_with(
        Bucket='bucket', Prefix='scope/collection/', Delimiter='/'
    )


@pytest.mark.parametrize(
    ('key_prefix', 'expected_root'),
    [
        (None, ''),
        ('', ''),
        ('p', 'p/'),
        ('p/', 'p/'),
    ],
)
def test_batch_s3_paths_normalize_optional_prefix(key_prefix, expected_root):
    helper = getattr(batch_extractor_base, '_s3_batch_paths', None)
    assert callable(helper), '_s3_batch_paths must be defined'

    input_key, output_prefix = helper(
        key_prefix,
        'Topic',
        '20250102-030405',
        '7-abcdef',
        'topic-extraction.jsonl',
    )

    root = f'{expected_root}batch-topics/20250102-030405/7-abcdef'
    assert input_key == f'{root}/inputs/topic-extraction.jsonl'
    assert output_prefix == f'{root}/outputs/'
    assert '\\' not in input_key
    assert '\\' not in output_prefix
    assert '//' not in input_key
    assert '//' not in output_prefix
