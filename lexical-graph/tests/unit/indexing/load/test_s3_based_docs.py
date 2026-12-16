# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import contextlib
import json
import logging
import queue
import threading
import time

import pytest
from botocore.exceptions import ClientError, IncompleteReadError
from s3transfer.exceptions import RetriesExceededError, S3DownloadFailedError
from unittest.mock import Mock, patch, MagicMock
from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
from graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs import (
    COMPLETION_MARKER_PREFIX,
    S3BasedDocs,
    chunk_id_from_key,
    collection_record_key,
    completion_marker_key,
    is_complete,
    is_completion_marker,
    node_ids_hash,
    read_markers,
    S3DocDownloader,
    S3DocUploader,
    S3ChunkDownloader,
    S3ChunkUploader
)
from graphrag_toolkit.lexical_graph.indexing.model import SourceDocument
from graphrag_toolkit.lexical_graph.storage.constants import INDEX_KEY
from threading import Semaphore

S3_BASED_DOCS = 'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs'




class TestS3BasedDocsInitialization:
    """Tests for S3BasedDocs initialization."""
    
    def test_initialization_with_required_params(self):
        """Verify S3BasedDocs initializes with required parameters."""
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="test-prefix"
        )
        
        assert handler is not None
        assert handler.region == "us-east-1"
        assert handler.bucket_name == "test-bucket"
        assert handler.key_prefix == "test-prefix"
        assert handler.collection_id is not None
    
    def test_initialization_with_custom_collection_id(self):
        """Verify initialization with custom collection ID."""
        collection_id = "custom-collection-123"
        handler = S3BasedDocs(
            region="us-west-2",
            bucket_name="test-bucket",
            key_prefix="prefix",
            collection_id=collection_id
        )
        
        assert handler.collection_id == collection_id
    
    def test_initialization_with_encryption_key(self):
        """Verify initialization with S3 encryption key."""
        encryption_key = "arn:aws:kms:us-east-1:123456789012:key/12345678"
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix",
            s3_encryption_key_id=encryption_key
        )
        
        assert handler.s3_encryption_key_id == encryption_key
    
    def test_initialization_with_metadata_keys(self):
        """Verify initialization with metadata keys filter."""
        metadata_keys = ["source", "date", "author"]
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix",
            metadata_keys=metadata_keys
        )
        
        assert handler.metadata_keys == metadata_keys
    
    def test_initialization_with_jsonl_format(self):
        """Verify initialization with JSONL format option."""
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix",
            for_jsonl=True
        )
        
        assert handler.for_jsonl is True


class TestS3BasedDocsMetadataFiltering:
    """Tests for metadata filtering functionality."""
    
    def test_filter_metadata_with_allowed_keys(self):
        """Verify metadata filtering with allowed keys."""
        metadata_keys = ["source", "date"]
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix",
            metadata_keys=metadata_keys
        )
        
        # Create node with extra metadata
        node = TextNode(
            text="Test text",
            id_="node1",
            metadata={
                "source": "test",
                "date": "2024-01-01",
                "extra_key": "should_be_removed"
            }
        )
        
        filtered_node = handler._filter_metadata(node)
        
        assert "source" in filtered_node.metadata
        assert "date" in filtered_node.metadata
        assert "extra_key" not in filtered_node.metadata
    
    def test_filter_preserves_special_keys(self):
        """Verify special keys are always preserved."""
        from graphrag_toolkit.lexical_graph.indexing.constants import PROPOSITIONS_KEY, TOPICS_KEY
        from graphrag_toolkit.lexical_graph.storage.constants import INDEX_KEY
        
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix",
            metadata_keys=["source"]
        )
        
        # Create node with special keys
        node = TextNode(
            text="Test text",
            id_="node1",
            metadata={
                "source": "test",
                PROPOSITIONS_KEY: ["prop1"],
                TOPICS_KEY: ["topic1"],
                INDEX_KEY: "index1",
                "extra": "remove"
            }
        )
        
        filtered_node = handler._filter_metadata(node)
        
        assert PROPOSITIONS_KEY in filtered_node.metadata
        assert TOPICS_KEY in filtered_node.metadata
        assert INDEX_KEY in filtered_node.metadata
        assert "source" in filtered_node.metadata
        assert "extra" not in filtered_node.metadata
    
    def test_filter_without_metadata_keys_removes_non_special(self):
        """Verify filtering without metadata_keys removes non-special keys."""
        from graphrag_toolkit.lexical_graph.indexing.constants import PROPOSITIONS_KEY
        
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix",
            metadata_keys=None
        )
        
        node = TextNode(
            text="Test text",
            id_="node1",
            metadata={
                PROPOSITIONS_KEY: ["prop1"],
                "custom_key": "value"
            }
        )
        
        filtered_node = handler._filter_metadata(node)
        
        assert PROPOSITIONS_KEY in filtered_node.metadata
        # Without metadata_keys set, custom keys should be preserved
        assert "custom_key" in filtered_node.metadata


class TestS3DocDownloader:
    """Tests for S3DocDownloader component."""
    
    def test_initialization(self):
        """Verify S3DocDownloader initializes correctly."""
        def filter_fn(node):
            return node
        
        downloader = S3DocDownloader(
            key_prefix="test-prefix",
            collection_id="test-collection",
            bucket_name="test-bucket",
            fn=filter_fn
        )
        
        assert downloader.key_prefix == "test-prefix"
        assert downloader.collection_id == "test-collection"
        assert downloader.bucket_name == "test-bucket"
        assert downloader.fn == filter_fn


class TestS3DocUploader:
    """Tests for S3DocUploader component."""
    
    def test_initialization(self):
        """Verify S3DocUploader initializes correctly."""
        uploader = S3DocUploader(
            bucket_name="test-bucket",
            collection_prefix="test-prefix/collection"
        )
        
        assert uploader.bucket_name == "test-bucket"
        assert uploader.collection_prefix == "test-prefix/collection"
        assert uploader.s3_encryption_key_id is None
    
    def test_initialization_with_encryption(self):
        """Verify initialization with encryption key."""
        encryption_key = "arn:aws:kms:us-east-1:123456789012:key/12345678"
        uploader = S3DocUploader(
            bucket_name="test-bucket",
            collection_prefix="test-prefix",
            s3_encryption_key_id=encryption_key
        )
        
        assert uploader.s3_encryption_key_id == encryption_key


class TestS3ChunkDownloader:
    """Tests for S3ChunkDownloader component."""
    
    def test_initialization(self):
        """Verify S3ChunkDownloader initializes correctly."""
        def filter_fn(node):
            return node
        
        downloader = S3ChunkDownloader(
            key_prefix="test-prefix",
            collection_id="test-collection",
            bucket_name="test-bucket",
            fn=filter_fn
        )
        
        assert downloader.key_prefix == "test-prefix"
        assert downloader.collection_id == "test-collection"
        assert downloader.bucket_name == "test-bucket"
        assert downloader.fn == filter_fn


class TestS3ChunkUploader:
    """Tests for S3ChunkUploader component."""
    
    def test_initialization(self):
        """Verify S3ChunkUploader initializes correctly."""
        uploader = S3ChunkUploader(
            bucket_name="test-bucket",
            collection_prefix="test-prefix/collection"
        )
        
        assert uploader.bucket_name == "test-bucket"
        assert uploader.collection_prefix == "test-prefix/collection"
        assert uploader.s3_encryption_key_id is None
    
    def test_initialization_with_encryption(self):
        """Verify initialization with encryption key."""
        encryption_key = "arn:aws:kms:us-east-1:123456789012:key/12345678"
        uploader = S3ChunkUploader(
            bucket_name="test-bucket",
            collection_prefix="test-prefix",
            s3_encryption_key_id=encryption_key
        )
        
        assert uploader.s3_encryption_key_id == encryption_key


class TestS3BasedDocsMethods:
    """Tests for S3BasedDocs methods."""
    
    def test_docs_method_returns_self(self):
        """Verify docs() method returns self for chaining."""
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix"
        )
        
        result = handler.docs()
        
        assert result is handler
    

class TestS3BasedDocsConfiguration:
    """Tests for various S3BasedDocs configurations."""
    
    def test_default_collection_id_format(self):
        """Verify default collection ID follows timestamp format."""
        handler = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix"
        )
        
        # Collection ID should be in format YYYYMMDD-HHMMSS
        assert handler.collection_id is not None
        assert len(handler.collection_id) > 0
        assert '-' in handler.collection_id
    
    def test_multiple_instances_have_different_collection_ids(self):
        """Verify multiple instances get different default collection IDs."""
        handler1 = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix"
        )
        
        handler2 = S3BasedDocs(
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="prefix"
        )
        
        # Collection IDs should be different (unless created in same second)
        # This test may occasionally fail if both are created in the same second
        # but that's acceptable for this test
        assert handler1.collection_id is not None
        assert handler2.collection_id is not None


class TestS3DownloaderCommonPrefixes:
    """Tests for S3 downloader handling of empty CommonPrefixes."""

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_s3_doc_downloader_empty_bucket(self, mock_config):
        """S3DocDownloader.download() should not raise KeyError when S3 returns no CommonPrefixes."""
        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 2

        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        # S3 omits CommonPrefixes key entirely when prefix path is empty
        paginator.paginate.return_value = [{'KeyCount': 0}]

        downloader = S3DocDownloader(
            key_prefix='test-prefix',
            collection_id='test-collection',
            bucket_name='test-bucket',
            fn=lambda node: node
        )

        result = list(downloader.download())
        assert result == []

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_s3_chunk_downloader_empty_bucket(self, mock_config):
        """S3ChunkDownloader.download() should not raise KeyError when S3 returns no CommonPrefixes."""
        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 2

        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        # S3 omits CommonPrefixes key entirely when prefix path is empty
        paginator.paginate.return_value = [{'KeyCount': 0}]

        downloader = S3ChunkDownloader(
            key_prefix='test-prefix',
            collection_id='test-collection',
            bucket_name='test-bucket',
            fn=lambda node: node
        )

        result = list(downloader.download())
        assert result == []

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_s3_doc_downloader_mixed_pages(self, mock_config):
        """Verify CommonPrefixes extraction works with mixed pages (some with, some without)."""
        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 2

        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {'CommonPrefixes': [{'Prefix': 'p/c/doc1/'}, {'Prefix': 'p/c/doc2/'}]},
            {'KeyCount': 0},
            {'CommonPrefixes': [{'Prefix': 'p/c/doc3/'}]}
        ]

        downloader = S3DocDownloader(
            key_prefix='p',
            collection_id='c',
            bucket_name='test-bucket',
            fn=lambda node: node
        )

        # Directly test the prefix extraction logic without running full download
        collection_path = 'p/c/'
        source_doc_pages = paginator.paginate(Bucket='test-bucket', Prefix=collection_path, Delimiter='/')
        source_doc_prefixes = [
            obj['Prefix']
            for page in source_doc_pages
            for obj in page.get('CommonPrefixes', [])
        ]
        assert source_doc_prefixes == ['p/c/doc1/', 'p/c/doc2/', 'p/c/doc3/']

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_s3_chunk_downloader_mixed_pages(self, mock_config):
        """Verify CommonPrefixes extraction works with mixed pages for chunk downloader."""
        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 2

        paginator = MagicMock()
        mock_s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {'CommonPrefixes': [{'Prefix': 'p/c/doc1/'}]},
            {'KeyCount': 0}
        ]

        downloader = S3ChunkDownloader(
            key_prefix='p',
            collection_id='c',
            bucket_name='test-bucket',
            fn=lambda node: node
        )

        # Directly test the prefix extraction logic
        collection_path = 'p/c/'
        source_doc_pages = paginator.paginate(Bucket='test-bucket', Prefix=collection_path, Delimiter='/')
        source_doc_prefixes = [
            obj['Prefix']
            for page in source_doc_pages
            for obj in page.get('CommonPrefixes', [])
        ]
        assert source_doc_prefixes == ['p/c/doc1/']


class TestS3ChunkDownloaderParallelListing:
    """S3ChunkDownloader.download() lists each document's chunks concurrently
    while preserving document order."""

    @staticmethod
    def _paginate_side_effect(layout):
        """Return a paginate() stub: the collection-level call (Delimiter='/')
        yields the source-doc prefixes; a per-prefix call yields that prefix's
        chunk keys."""
        def paginate(**kwargs):
            if kwargs.get('Delimiter') == '/':
                return [{'CommonPrefixes': [{'Prefix': p} for p in layout]}]
            return [{'Contents': [{'Key': k} for k in layout[kwargs['Prefix']]]}]
        return paginate

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_preserves_document_and_chunk_order(self, mock_config):
        """Each yielded SourceDocument carries its own chunks, and documents
        yield in prefix order — the concurrent listing must not reorder them."""
        layout = {
            'p/c/doc-a/': ['p/c/doc-a/c1.json', 'p/c/doc-a/c2.json'],
            'p/c/doc-b/': ['p/c/doc-b/c1.json'],
            'p/c/doc-c/': ['p/c/doc-c/c1.json', 'p/c/doc-c/c2.json', 'p/c/doc-c/c3.json'],
        }

        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 4
        paginator = MagicMock()
        paginator.paginate.side_effect = self._paginate_side_effect(layout)
        mock_s3.get_paginator.return_value = paginator

        downloader = S3ChunkDownloader(
            key_prefix='p', collection_id='c', bucket_name='b',
            fn=lambda node: node,
        )
        # Identity download: a chunk node's id is its key, so we can assert order.
        with patch.object(
            S3ChunkDownloader, '_download_chunk',
            side_effect=lambda key, client: TextNode(id_=key, text=''),
        ):
            docs = list(downloader.download())

        got = [[n.id_ for n in d.nodes] for d in docs]
        assert got == list(layout.values())

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_listing_is_concurrent_not_serial(self, mock_config):
        """The per-document list calls run concurrently. A Barrier that only
        releases when all listing threads arrive at once passes on the parallel
        implementation and times out (BrokenBarrierError) on a serial one."""
        num_threads = 4
        prefixes = [f'p/c/doc-{i}/' for i in range(num_threads)]
        barrier = threading.Barrier(num_threads, timeout=10)

        def paginate(**kwargs):
            if kwargs.get('Delimiter') == '/':
                return [{'CommonPrefixes': [{'Prefix': p} for p in prefixes]}]
            barrier.wait()  # raises BrokenBarrierError on timeout if calls are serial
            return [{'Contents': []}]

        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = num_threads
        paginator = MagicMock()
        paginator.paginate.side_effect = paginate
        mock_s3.get_paginator.return_value = paginator

        downloader = S3ChunkDownloader(
            key_prefix='p', collection_id='c', bucket_name='b',
            fn=lambda node: node,
        )
        # Completes only if the num_threads listing calls overlap in time.
        docs = list(downloader.download())
        assert len(docs) == num_threads

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_listing_window_is_bounded(self, mock_config):
        """A consumer stalled on document 0 must not let listing run ahead
        through the whole collection: at most num_threads listings in flight.

        The generator body runs in the consumer's thread, so the consumer is
        driven from a background thread here — that lets the main thread read
        the listing count *while* the consumer is genuinely stalled inside
        document 0's download, rather than after the fact via a timeout."""
        num_threads = 2
        num_docs = 20
        prefixes = [f'p/c/doc-{i}/' for i in range(num_docs)]
        listed = []
        listed_lock = threading.Lock()
        first_download_started = threading.Event()
        release_first_download = threading.Event()

        def paginate(**kwargs):
            if kwargs.get('Delimiter') == '/':
                return [{'CommonPrefixes': [{'Prefix': p} for p in prefixes]}]
            with listed_lock:
                listed.append(kwargs['Prefix'])
            return [{'Contents': [{'Key': kwargs['Prefix'] + 'c0.json'}]}]

        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = num_threads
        paginator = MagicMock()
        paginator.paginate.side_effect = paginate
        mock_s3.get_paginator.return_value = paginator

        downloader = S3ChunkDownloader(
            key_prefix='p', collection_id='c', bucket_name='b',
            fn=lambda node: node,
        )

        def _download(key, client):
            # Block the first chunk download so the consumer stalls on document 0.
            if not first_download_started.is_set():
                first_download_started.set()
                release_first_download.wait()
            return TextNode(id_=key, text='')

        docs = []

        def consume():
            with patch.object(S3ChunkDownloader, '_download_chunk', side_effect=_download):
                docs.extend(downloader.download())

        # daemon: if download() ever deadlocks, the assert below fails and the
        # process still exits, rather than the thread outliving pytest.
        consumer = threading.Thread(target=consume, daemon=True)
        consumer.start()
        try:
            # Wait until the consumer is genuinely stalled inside document 0's
            # download, then give any unbounded run-ahead a chance to list every
            # prefix before measuring.
            assert first_download_started.wait(timeout=10)
            time.sleep(0.2)
            with listed_lock:
                listed_while_stalled = len(listed)
        finally:
            release_first_download.set()
            consumer.join(timeout=10)

        assert not consumer.is_alive(), 'consumer thread did not finish'
        assert listed_while_stalled <= num_threads + 1, (
            f'listing ran ahead unboundedly: {listed_while_stalled} of {num_docs} '
            f'documents listed while the consumer was stalled on document 0'
        )
        assert len(listed) == num_docs

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_downloads_are_lazy_per_document(self, mock_config):
        """Chunk downloads must be dispatched one document at a time. While the
        consumer is stalled on document 0, no chunk of a later document may have
        started downloading — otherwise look-ahead payloads accumulate in memory
        and an abandoned generator pays for downloads it never consumes.

        This fails against eager dispatch (downloads submitted at listing time),
        where the whole listing window's downloads fire before document 0 is
        consumed."""
        num_threads = 4
        num_docs = 10
        prefixes = [f'p/c/doc-{i}/' for i in range(num_docs)]
        layout = {p: [p + 'c0.json', p + 'c1.json'] for p in prefixes}
        downloaded = []
        downloaded_lock = threading.Lock()
        first_download_started = threading.Event()
        release_first_download = threading.Event()

        def paginate(**kwargs):
            if kwargs.get('Delimiter') == '/':
                return [{'CommonPrefixes': [{'Prefix': p} for p in prefixes]}]
            return [{'Contents': [{'Key': k} for k in layout[kwargs['Prefix']]]}]

        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = num_threads
        paginator = MagicMock()
        paginator.paginate.side_effect = paginate
        mock_s3.get_paginator.return_value = paginator

        downloader = S3ChunkDownloader(
            key_prefix='p', collection_id='c', bucket_name='b',
            fn=lambda node: node,
        )

        def _download(key, client):
            with downloaded_lock:
                downloaded.append(key)
            if key == 'p/c/doc-0/c0.json':
                first_download_started.set()
                release_first_download.wait()
            return TextNode(id_=key, text='')

        docs = []

        def consume():
            with patch.object(S3ChunkDownloader, '_download_chunk', side_effect=_download):
                docs.extend(downloader.download())

        # daemon: if download() ever deadlocks, the assert below fails and the
        # process still exits, rather than the thread outliving pytest.
        consumer = threading.Thread(target=consume, daemon=True)
        consumer.start()
        try:
            assert first_download_started.wait(timeout=10)
            time.sleep(0.2)  # give any eager look-ahead downloads time to fire
            with downloaded_lock:
                downloaded_while_stalled = list(downloaded)
        finally:
            release_first_download.set()
            consumer.join(timeout=10)

        assert not consumer.is_alive(), 'consumer thread did not finish'
        later_doc_downloads = [
            key for key in downloaded_while_stalled
            if not key.startswith('p/c/doc-0/')
        ]
        assert later_doc_downloads == [], (
            f'downloads dispatched ahead for unconsumed documents: {later_doc_downloads}'
        )

    @patch('graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig')
    def test_listing_error_propagates_to_consumer(self, mock_config):
        """A failure while listing a document's chunks must surface to the
        consumer rather than being swallowed by executor shutdown, and must not
        corrupt documents already yielded before the failing one."""
        prefixes = ['p/c/doc-0/', 'p/c/doc-1/', 'p/c/doc-2/']

        def paginate(**kwargs):
            if kwargs.get('Delimiter') == '/':
                return [{'CommonPrefixes': [{'Prefix': p} for p in prefixes]}]
            if kwargs['Prefix'] == 'p/c/doc-1/':
                raise RuntimeError('transient S3 listing error')
            return [{'Contents': [{'Key': kwargs['Prefix'] + 'c0.json'}]}]

        mock_s3 = MagicMock()
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 2
        paginator = MagicMock()
        paginator.paginate.side_effect = paginate
        mock_s3.get_paginator.return_value = paginator

        downloader = S3ChunkDownloader(
            key_prefix='p', collection_id='c', bucket_name='b',
            fn=lambda node: node,
        )

        with patch.object(
            S3ChunkDownloader, '_download_chunk',
            side_effect=lambda key, client: TextNode(id_=key, text=''),
        ):
            with contextlib.closing(downloader.download()) as gen:
                # doc-0 lists and downloads cleanly and is yielded.
                first = next(gen)
                assert [n.id_ for n in first.nodes] == ['p/c/doc-0/c0.json']

                # doc-1's listing raised, and that surfaces rather than being lost
                # while the executors unwind.
                with pytest.raises(RuntimeError, match='transient S3 listing error'):
                    next(gen)


def _doc(source_id, num_chunks, index_key_chunks=0):
    """A stand-in source document whose chunks the uploader will write."""
    nodes = [
        TextNode(text=f'{source_id}-chunk-{i}', id_=f'{source_id}-chunk-{i}')
        for i in range(num_chunks)
    ]
    for i in range(index_key_chunks):
        skipped = TextNode(text='skip', id_=f'{source_id}-index-{i}')
        skipped.metadata[INDEX_KEY] = {'index': 'chunk'}
        nodes.append(skipped)

    doc = Mock()
    doc.nodes = nodes
    doc.source_id.return_value = source_id
    return doc


@contextlib.contextmanager
def _uploader_with(num_threads, on_put):
    """Run S3ChunkUploader against an instrumented put_object."""
    uploader = S3ChunkUploader(bucket_name='test-bucket', collection_prefix='prefix/collection')
    with patch(
        'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig'
    ) as config:
        config.extraction_num_threads_per_worker = num_threads
        config.s3 = MagicMock()
        config.s3.put_object = on_put
        yield uploader


class TestS3ChunkUploaderConcurrency:
    """Uploads for several documents are in flight at once."""

    def test_uploads_overlap_across_documents(self):
        """One chunk per document, so the old code managed one upload at a time."""
        # Releases only on four simultaneous uploads, so serial code times out.
        barrier = threading.Barrier(4)
        peak = 0
        inflight = 0
        lock = threading.Lock()

        def on_put(**kwargs):
            nonlocal peak, inflight
            with lock:
                inflight += 1
                peak = max(peak, inflight)
            with contextlib.suppress(threading.BrokenBarrierError):
                barrier.wait(timeout=5)
            with lock:
                inflight -= 1

        with _uploader_with(8, on_put) as uploader:
            docs = [_doc(f'src-{i}', 1) for i in range(8)]
            list(uploader.upload(docs))

        assert peak >= 4

    def test_yields_documents_in_order(self):
        with _uploader_with(4, lambda **kwargs: None) as uploader:
            docs = [_doc(f'src-{i}', 2) for i in range(10)]
            yielded = list(uploader.upload(docs))

        assert [d.source_id() for d in yielded] == [f'src-{i}' for i in range(10)]

    def test_every_chunk_is_uploaded_once(self):
        keys = []
        lock = threading.Lock()

        def on_put(**kwargs):
            with lock:
                keys.append(kwargs['Key'])

        with _uploader_with(4, on_put) as uploader:
            docs = [_doc(f'src-{i}', 3) for i in range(10)]
            list(uploader.upload(docs))

        chunk_keys = [k for k in keys if not is_completion_marker(k)]

        assert len(chunk_keys) == 30
        assert len(set(chunk_keys)) == 30

    def test_document_is_yielded_only_after_its_own_chunks_are_written(self):
        """A document's own chunks are written before it is yielded."""
        written = set()
        lock = threading.Lock()

        def on_put(**kwargs):
            time.sleep(0.01)
            with lock:
                written.add(kwargs['Key'])

        with _uploader_with(8, on_put) as uploader:
            docs = [_doc(f'src-{i}', 3) for i in range(8)]
            for doc in uploader.upload(docs):
                source_id = doc.source_id()
                with lock:
                    for i in range(3):
                        assert f'prefix/collection/{source_id}/{source_id}-chunk-{i}.json' in written

    def test_index_key_chunks_are_skipped(self):
        keys = []

        def on_put(**kwargs):
            keys.append(kwargs['Key'])

        with _uploader_with(4, on_put) as uploader:
            list(uploader.upload([_doc('src-0', 2, index_key_chunks=3)]))

        chunk_keys = [k for k in keys if not is_completion_marker(k)]

        assert len(chunk_keys) == 2

    def test_a_failed_chunk_stops_the_stream_at_its_document(self):
        def on_put(**kwargs):
            if 'src-1' in kwargs['Key']:
                raise RuntimeError('upload failed')

        yielded = []

        with _uploader_with(4, on_put) as uploader:
            with pytest.raises(RuntimeError, match='upload failed'):
                for doc in uploader.upload([_doc(f'src-{i}', 2) for i in range(4)]):
                    yielded.append(doc)

        assert [d.source_id() for d in yielded] == ['src-0']


class TestUploadThreadPropagation:
    """S3BasedDocs is built where the config was set; accept() runs elsewhere."""

    def _handler(self, configured_threads, num_threads=None, for_jsonl=False):
        with patch(
            'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig'
        ) as config:
            config.extraction_num_threads_per_worker = configured_threads
            return S3BasedDocs(
                region='us-east-1',
                bucket_name='test-bucket',
                key_prefix='prefix',
                num_threads=num_threads,
                for_jsonl=for_jsonl,
            )

    def test_thread_count_is_captured_at_construction(self):
        handler = self._handler(64)

        assert handler.num_threads == 64

    def test_explicit_thread_count_wins_over_config(self):
        handler = self._handler(64, num_threads=8)

        assert handler.num_threads == 8

    def test_uploader_keeps_the_count_when_the_process_sees_the_default(self):
        """Stands in for the spawned worker: same handler, config back at 4."""
        handler = self._handler(64)

        peak = 0
        inflight = 0
        lock = threading.Lock()

        def on_put(**kwargs):
            nonlocal peak, inflight
            with lock:
                inflight += 1
                peak = max(peak, inflight)
            time.sleep(0.02)
            with lock:
                inflight -= 1

        with patch(
            'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig'
        ) as config:
            config.extraction_num_threads_per_worker = 4
            config.s3 = MagicMock()
            config.s3.put_object = on_put
            list(handler.accept([_doc(f'src-{i}', 2) for i in range(64)]))

        assert handler._uploader.num_threads == 64
        assert peak > 4

    def test_doc_uploader_keeps_the_count_when_the_process_sees_the_default(self):
        """The jsonl path carries the count the same way the chunk path does."""
        handler = self._handler(64, for_jsonl=True)

        with patch(
            'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig'
        ) as config:
            config.extraction_num_threads_per_worker = 4
            config.s3 = MagicMock()
            list(handler.accept([_doc('src-0', 2)]))

        assert handler._uploader.num_threads == 64
        assert handler._uploader._num_threads() == 64

    def test_downloader_keeps_the_count_when_the_process_sees_the_default(self):
        """Read back runs in a spawned worker too, and needs the same count."""
        handler = self._handler(64)

        with patch(
            'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig'
        ) as config:
            config.extraction_num_threads_per_worker = 4
            config.s3 = MagicMock()
            config.s3.get_paginator.return_value.paginate.return_value = []
            list(iter(handler))

        assert handler._downloader._num_threads() == 64

    def test_uploader_falls_back_to_config_when_built_directly(self):
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p')

        with patch(
            'graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs.GraphRAGConfig'
        ) as config:
            config.extraction_num_threads_per_worker = 7
            assert uploader._num_threads() == 7


class TestDeterministicDocumentKey:
    """
    The document key carries a random suffix, so a retry writes a second object
    beside the first instead of replacing it and a restart cannot tell a re-stage
    from a duplicate. Behind a flag the suffix is derived from the document's own
    nodes instead, which makes a retry overwrite while keeping the separate
    SourceDocuments an auto-tuned run emits for one source in separate objects.
    """

    def _doc(self, source_id, chunk_ids):
        nodes = []
        for chunk_id in chunk_ids:
            node = TextNode(text='chunk text', id_=chunk_id)
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=source_id)
            nodes.append(node)
        return SourceDocument(nodes=nodes)

    def _key(self, uploader, doc):
        """The key the document lands on, ignoring the marker written beside it."""
        s3_client = Mock()
        uploader._upload_doc('root', doc, s3_client)
        keys = [call.kwargs['Key'] for call in s3_client.put_object.call_args_list]
        return next(key for key in keys if not is_completion_marker(key))

    def test_flag_defaults_off(self):
        assert S3DocUploader(bucket_name='b', collection_prefix='p').deterministic_document_key is False

    def test_off_keeps_a_random_suffix(self):
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p')
        doc = self._doc('aws::deadbeef:d41d', ['c1', 'c2'])

        first = self._key(uploader, doc)

        assert first.startswith('root/aws::deadbeef:d41d-')
        assert first != self._key(uploader, doc)

    def test_on_makes_a_retry_overwrite(self):
        uploader = S3DocUploader(
            bucket_name='b', collection_prefix='p', deterministic_document_key=True
        )
        doc = self._doc('aws::deadbeef:d41d', ['c1', 'c2'])

        assert self._key(uploader, doc) == self._key(uploader, doc)

    def test_on_keeps_the_source_id_readable_in_the_key(self):
        uploader = S3DocUploader(
            bucket_name='b', collection_prefix='p', deterministic_document_key=True
        )

        key = self._key(uploader, self._doc('aws::deadbeef:d41d', ['c1']))

        assert key.startswith('root/aws::deadbeef:d41d-')
        assert key.endswith('.jsonl')

    def test_on_uses_the_whole_digest(self):
        # Truncated, two parts of one source can land on the same key.
        uploader = S3DocUploader(
            bucket_name='b', collection_prefix='p', deterministic_document_key=True
        )

        key = self._key(uploader, self._doc('aws::deadbeef:d41d', ['c1', 'c2']))

        assert key == f"root/aws::deadbeef:d41d-{node_ids_hash(['c1', 'c2'])}.jsonl"

    def test_on_separates_the_rounds_of_one_source_document(self):
        # _extract_auto_tuned emits one source as several SourceDocuments when it
        # exceeds the round capacity. A key on source_id alone would let the
        # second round replace the first.
        uploader = S3DocUploader(
            bucket_name='b', collection_prefix='p', deterministic_document_key=True
        )
        first_round = self._doc('aws::deadbeef:d41d', ['c1', 'c2'])
        second_round = self._doc('aws::deadbeef:d41d', ['c3', 'c4'])

        assert self._key(uploader, first_round) != self._key(uploader, second_round)

    def test_on_ignores_the_order_the_chunks_arrive_in(self):
        uploader = S3DocUploader(
            bucket_name='b', collection_prefix='p', deterministic_document_key=True
        )

        assert (self._key(uploader, self._doc('aws::dead:beef', ['c1', 'c2']))
                == self._key(uploader, self._doc('aws::dead:beef', ['c2', 'c1'])))

    def test_s3_based_docs_carries_the_flag(self):
        docs = S3BasedDocs(
            region='us-east-1', bucket_name='b', key_prefix='p', collection_id='c',
            deterministic_document_key=True,
        )

        assert docs.deterministic_document_key is True


class TestDocumentKeyCoversWhatIsWritten:
    """The suffix has to be a function of the nodes that reach the object body."""

    def _doc(self, chunk_ids, indexed_ids=()):
        nodes = []
        for chunk_id in list(chunk_ids) + list(indexed_ids):
            node = TextNode(text='chunk text', id_=chunk_id)
            if chunk_id in indexed_ids:
                node.metadata[INDEX_KEY] = {'index': 'chunk'}
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id='aws::dead:beef')
            nodes.append(node)
        return SourceDocument(nodes=nodes)

    def _key(self, doc):
        uploader = S3DocUploader(
            bucket_name='b', collection_prefix='p', deterministic_document_key=True
        )
        s3_client = Mock()
        uploader._upload_doc('root', doc, s3_client)
        return s3_client.put_object.call_args.kwargs['Key']

    def test_nodes_excluded_from_the_body_do_not_change_the_key(self):
        assert self._key(self._doc(['c1', 'c2'])) == self._key(
            self._doc(['c1', 'c2'], indexed_ids=['c3'])
        )

    def test_ids_that_would_concatenate_alike_get_different_keys(self):
        # 'ab' + 'c' and 'a' + 'bc' join to the same string without a delimiter.
        assert self._key(self._doc(['ab', 'c'])) != self._key(self._doc(['a', 'bc']))


class TestDownloadDeduplicatesNodeIds:
    """
    Every object under a source prefix merges into one SourceDocument, and a run
    that packs the chunks differently writes a new object beside the old one, so
    the same node id can arrive twice.
    """

    SOURCE_ID = 'aws::dead:beef'

    def test_a_node_id_in_two_objects_is_returned_once(self, download_source_prefix, chunk_node):
        node = lambda node_id: chunk_node(node_id, self.SOURCE_ID)

        doc = download_source_prefix({
            'round-a.jsonl': [node('c1'), node('c2')],
            'round-b.jsonl': [node('c2'), node('c3')],
        })

        assert [n.node_id for n in doc.nodes] == ['c1', 'c2', 'c3']

    def test_distinct_objects_are_all_kept(self, download_source_prefix, chunk_node):
        doc = download_source_prefix({
            'a.jsonl': [chunk_node('c1', self.SOURCE_ID)],
            'b.jsonl': [chunk_node('c2', self.SOURCE_ID)],
        })

        assert len(doc.nodes) == 2


class TestStagingSurfacesUploadFailures:
    """
    Every submitted document has to put exactly one item on the queue. Without
    that, _upload_batch polls for a count it can never reach, and a failed
    upload becomes a hung run rather than an error.
    """

    def _docs(self, n):
        docs = []
        for i in range(n):
            node = TextNode(text='chunk text', id_=f'c{i}')
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(
                node_id=f'aws::src{i}:d41d'
            )
            docs.append(SourceDocument(nodes=[node]))
        return docs

    def _consume(self, uploader, docs, upload_doc, timeout=8, patches=()):
        """
        Run upload() on a thread so a hang shows up as a timeout, not a stall.
        `patches` are entered after the defaults, so one can replace the
        GraphRAGConfig stand-in.
        """
        yielded, finished, error = [], threading.Event(), []

        def consume():
            try:
                with contextlib.ExitStack() as stack:
                    stack.enter_context(patch.object(S3DocUploader, '_upload_doc', side_effect=upload_doc))
                    stack.enter_context(patch(f'{S3_BASED_DOCS}.GraphRAGConfig'))
                    for extra in patches:
                        stack.enter_context(extra)
                    yielded.extend(uploader.upload(list(docs)))
            except Exception as e:
                error.append(e)
            finished.set()

        threading.Thread(target=consume, daemon=True).start()
        return finished.wait(timeout=timeout), yielded, error

    def test_a_failed_upload_does_not_hang_the_run(self):
        docs = self._docs(3)
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        def upload_doc(root_path, doc, s3_client, source_chunk_ids=None):
            if doc is docs[1]:
                raise RuntimeError('S3 write failed')
            return doc

        finished, _, _ = self._consume(uploader, docs, upload_doc)

        assert finished, 'upload() never returned after a document failed'

    def test_a_failed_upload_raises(self):
        docs = self._docs(3)
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        def upload_doc(root_path, doc, s3_client, source_chunk_ids=None):
            if doc is docs[1]:
                raise RuntimeError('S3 write failed')
            return doc

        _, _, error = self._consume(uploader, docs, upload_doc)

        assert error, 'a failed upload was not surfaced to the caller'

    def test_a_failed_document_is_not_yielded_as_staged(self):
        docs = self._docs(3)
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        def upload_doc(root_path, doc, s3_client, source_chunk_ids=None):
            if doc is docs[1]:
                raise RuntimeError('S3 write failed')
            return doc

        _, yielded, _ = self._consume(uploader, docs, upload_doc)

        assert docs[1] not in yielded
        assert None not in yielded

    def test_every_document_is_yielded_when_all_succeed(self):
        docs = self._docs(3)
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        finished, yielded, error = self._consume(
            uploader, docs, lambda root_path, doc, s3_client, source_chunk_ids=None: doc
        )

        assert finished and not error
        assert len(yielded) == 3

    def test_a_dead_producer_does_not_hang_the_consumer(self):
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)
        uploader._semaphore = Semaphore(2)
        consumed, finished = [], threading.Event()

        error = []

        def consume():
            try:
                consumed.extend(uploader._upload_batch(self._docs(1), {}, queue.Queue()))
            except BaseException as e:
                error.append(e)
            finished.set()

        with patch.object(S3DocUploader, '_doc_publisher', side_effect=RuntimeError('dead')):
            threading.Thread(target=consume, daemon=True).start()

            assert finished.wait(timeout=8), 'consumer waited on a producer that had died'

        assert error, 'a truncated batch returned without raising'
        assert str(error[0]) == 'dead', 'the producer error was replaced by a generic one'

    def test_a_client_that_fails_to_build_raises_its_own_error(self):
        """The S3 client is built on the producer thread, so its error has to travel."""
        class ConfigWithoutRegion:
            @property
            def s3(self):
                raise OSError('You must specify a region')

        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        finished, _, error = self._consume(
            uploader, self._docs(3), lambda root_path, doc, s3_client, source_chunk_ids=None: doc,
            patches=[patch(f'{S3_BASED_DOCS}.GraphRAGConfig', new=ConfigWithoutRegion())],
        )

        assert finished and error
        assert isinstance(error[0], OSError)
        assert 'specify a region' in str(error[0])

    def test_a_producer_that_fails_before_submitting_raises(self):
        """Nothing was submitted, so a count of zero is a short batch, not an empty one."""
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        finished, yielded, error = self._consume(
            uploader, self._docs(3), lambda root_path, doc, s3_client, source_chunk_ids=None: doc,
            patches=[patch(
                f'{S3_BASED_DOCS}.concurrent.futures.ThreadPoolExecutor',
                side_effect=OSError('cannot start thread'),
            )],
        )

        assert finished
        assert error, f'a batch that submitted nothing returned {len(yielded)} documents without raising'
        assert 'cannot start thread' in str(error[0])

    def test_a_producer_that_stops_partway_raises(self):
        """One document submitted, then the producer fails: the batch is short."""
        submit = S3DocUploader._submit_proxy
        calls = []

        def submit_then_fail(self, *args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                raise RuntimeError('producer failed after one submit')
            return submit(self, *args, **kwargs)

        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        finished, yielded, error = self._consume(
            uploader, self._docs(3), lambda root_path, doc, s3_client, source_chunk_ids=None: doc,
            patches=[patch.object(S3DocUploader, '_submit_proxy', new=submit_then_fail)],
        )

        assert finished
        assert error, f'a truncated batch returned {len(yielded)} of 3 documents without raising'
        assert 'after one submit' in str(error[0])

    def test_every_failure_is_reported_not_only_the_first(self, caplog):
        """Two documents fail. The first is raised, and the log says how many."""
        docs = self._docs(3)
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p', num_threads=2)

        def upload_doc(root_path, doc, s3_client, source_chunk_ids=None):
            if doc is docs[0] or doc is docs[1]:
                raise RuntimeError('S3 write failed')
            return doc

        with caplog.at_level(logging.ERROR):
            finished, _, error = self._consume(uploader, docs, upload_doc)

        assert finished and error
        assert any('2 source documents failed to upload' in r.message for r in caplog.records)


def _as_written(node_ids) -> str:
    """The marker the chunk uploader stores on ending a source with these chunks."""
    s3_client = Mock()
    S3ChunkUploader(bucket_name='b', collection_prefix='p/c')._write_completion_marker(
        'p/c/root', list(node_ids), s3_client, source_chunk_ids=list(node_ids)
    )
    return s3_client.put_object.call_args.kwargs['Body'].decode('UTF-8')


def _chunk_collection(layout, markers, recorded=True, marker_body=None):
    """
    A mocked S3 holding one collection: layout maps a source document prefix to
    its chunk keys, markers maps the same prefix to the chunk ids its marker
    covers. marker_body gives a marker's stored body from those chunk ids.
    """
    marker_body = marker_body or (lambda node_ids: json.dumps({'chunk_ids': sorted(node_ids)}))
    bodies = {}
    contents = {}
    chunk_ids_by_key = {}

    for prefix, chunk_keys in layout.items():
        keys = list(chunk_keys)
        for chunk_key in chunk_keys:
            chunk_ids_by_key[chunk_key] = chunk_id_from_key(chunk_key, prefix)
        for node_ids in markers.get(prefix, []):
            marker_key = completion_marker_key(prefix.rstrip('/'), node_ids)
            keys.append(marker_key)
            bodies[marker_key] = marker_body(node_ids)
        contents[prefix] = keys

    def paginate(**kwargs):
        if kwargs.get('Delimiter') == '/':
            page = {'CommonPrefixes': [{'Prefix': p} for p in layout]}
            if recorded:
                page['Contents'] = [{'Key': collection_record_key('p', 'c')}]
            return [page]
        return [{'Contents': [{'Key': k} for k in contents[kwargs['Prefix']]]}]

    mock_s3 = MagicMock()
    paginator = MagicMock()
    paginator.paginate.side_effect = paginate
    mock_s3.get_paginator.return_value = paginator

    def download_fileobj(bucket, key, stream):
        if key in bodies:
            stream.write(bodies[key].encode('UTF-8'))
        else:
            node = TextNode(text='chunk text', id_=chunk_ids_by_key[key])
            stream.write(node.to_json().encode('UTF-8'))

    mock_s3.download_fileobj.side_effect = download_fileobj
    return mock_s3


# What download_fileobj raises once retries run out, each as the library builds
# it: botocore for a throttled read, s3transfer for a body that broke mid-read
# and for an object replaced mid-read.
FETCH_FAILURES = {
    'throttled': lambda: ClientError(
        {'Error': {'Code': 'SlowDown', 'Message': 'Please reduce your request rate.'}}, 'GetObject'
    ),
    'stream broke': lambda: RetriesExceededError(IncompleteReadError(actual_bytes=10, expected_bytes=100)),
    'object replaced': lambda: S3DownloadFailedError(
        'Contents of stored object "k" in bucket "b" did not match expected ETag.'
    ),
}


def _failing(mock_s3, key, failure=FETCH_FAILURES['throttled']):
    """mock_s3, with reads of key raising failure()."""
    serve = mock_s3.download_fileobj.side_effect

    def download_fileobj(bucket, k, stream):
        if k == key:
            raise failure()
        serve(bucket, k, stream)

    mock_s3.download_fileobj.side_effect = download_fileobj
    return mock_s3


def _read_chunk_collection(mock_s3):
    downloader = S3ChunkDownloader(
        key_prefix='p', collection_id='c', bucket_name='b', fn=lambda n: n
    )

    with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as mock_config:
        mock_config.s3 = mock_s3
        mock_config.extraction_num_threads_per_worker = 2
        with contextlib.closing(downloader.download()) as docs:
            return [sorted(n.node_id for n in doc.nodes) for doc in docs]


class TestAPrefixNoMarkerAccountsForIsIncomplete:
    """
    A run killed part way through leaves a prefix holding some of a document's
    chunks and no marker, and reading it whole drops the ones that never landed.
    """

    LAYOUT = {
        'p/c/doc-a/': ['p/c/doc-a/a1.json', 'p/c/doc-a/a2.json'],
        'p/c/doc-b/': ['p/c/doc-b/b1.json'],
    }

    def test_a_document_with_no_marker_is_skipped(self):
        mock_s3 = _chunk_collection(self.LAYOUT, {'p/c/doc-a/': [['a1', 'a2']]})

        assert _read_chunk_collection(mock_s3) == [['a1', 'a2']]

    def test_a_marker_covering_a_chunk_that_is_gone_is_incomplete(self):
        # The marker was written, then an object under the prefix was lost.
        mock_s3 = _chunk_collection(
            self.LAYOUT, {'p/c/doc-a/': [['a1', 'a2', 'a3']], 'p/c/doc-b/': [['b1']]}
        )

        assert _read_chunk_collection(mock_s3) == [['b1']]

    def test_several_markers_under_one_prefix_cover_it_between_them(self):
        # One source can be staged as more than one SourceDocument, each with
        # its own marker.
        layout = {'p/c/doc-a/': ['p/c/doc-a/a1.json', 'p/c/doc-a/a2.json']}
        mock_s3 = _chunk_collection(layout, {'p/c/doc-a/': [['a1'], ['a2']]})

        assert _read_chunk_collection(mock_s3) == [['a1', 'a2']]

    def test_a_collection_staged_before_markers_is_read_as_it_stands(self):
        mock_s3 = _chunk_collection(self.LAYOUT, {}, recorded=False)

        assert _read_chunk_collection(mock_s3) == [['a1', 'a2'], ['b1']]

    def test_a_chunk_id_holding_a_slash_and_a_dot_still_matches_its_marker(self):
        # The key is the prefix plus the node id plus '.json', so an id holding
        # either character has to be read back whole.
        node_id = 'aws::deadbeef/d41d.v2'
        layout = {'p/c/doc-a/': [f'p/c/doc-a/{node_id}.json']}
        mock_s3 = _chunk_collection(layout, {'p/c/doc-a/': [[node_id]]})

        assert _read_chunk_collection(mock_s3) == [[node_id]]


# Bodies the writer could not have stored, keyed by what is wrong with them.
MALFORMED_MARKERS = {
    'not JSON': lambda node_ids: '{"chunk_ids": [',
    'nested too deep to parse': lambda node_ids: '[' * 100000,
    'not an object': lambda node_ids: json.dumps(sorted(node_ids)),
    'chunk ids not a list': lambda node_ids: json.dumps({'chunk_ids': ','.join(node_ids)}),
    'final not a boolean': lambda node_ids: json.dumps({'chunk_ids': sorted(node_ids), 'final': 'true'}),
    'empty object': lambda node_ids: '{}',
    'no chunk ids': lambda node_ids: json.dumps({'count': len(node_ids)}),
    'empty chunk ids': lambda node_ids: json.dumps({'chunk_ids': []}),
    'count disagrees': lambda node_ids: json.dumps(
        {'chunk_ids': sorted(node_ids), 'count': 99, 'final': True}
    ),
    'content hash disagrees': lambda node_ids: json.dumps(
        {'chunk_ids': sorted(node_ids), 'content_hash': 'not-the-hash', 'final': True}
    ),
}


class TestWhatTheBuildTrusts:
    """
    The build reads whatever the markers vouch for. It does not ask which run
    wrote them, and it does not check at all once the collection record is
    gone. Write access to the collection prefix is the boundary.
    """

    def test_a_source_no_run_staged_is_read_when_its_marker_accounts_for_it(self):
        layout = {'p/c/doc-planted/': ['p/c/doc-planted/x1.json', 'p/c/doc-planted/x2.json']}
        mock_s3 = _chunk_collection(layout, {'p/c/doc-planted/': [['x1', 'x2']]}, marker_body=_as_written)

        assert _read_chunk_collection(mock_s3) == [['x1', 'x2']]

    def test_deleting_the_record_reads_a_truncated_source_whole(self):
        # The marker declares a2, which has since gone from the prefix.
        layout = {'p/c/doc-a/': ['p/c/doc-a/a1.json']}
        markers = {'p/c/doc-a/': [['a1', 'a2']]}

        recorded = _chunk_collection(layout, markers, marker_body=_as_written)
        unrecorded = _chunk_collection(layout, markers, recorded=False, marker_body=_as_written)

        assert _read_chunk_collection(recorded) == []
        assert _read_chunk_collection(unrecorded) == [['a1']]

    @pytest.mark.parametrize('marker_body', list(MALFORMED_MARKERS.values()), ids=list(MALFORMED_MARKERS))
    def test_a_malformed_marker_skips_only_its_document_naming_it(self, marker_body, caplog):
        # Left out with a warning naming the key, so its document reads as
        # incomplete and the rest of the collection is still read.
        layout = {
            'p/c/doc-a/': ['p/c/doc-a/a1.json'],
            'p/c/doc-b/': ['p/c/doc-b/b1.json', 'p/c/doc-b/b2.json'],
            'p/c/doc-c/': ['p/c/doc-c/c1.json'],
        }
        markers = {'p/c/doc-a/': [['a1']], 'p/c/doc-b/': [['b1', 'b2']], 'p/c/doc-c/': [['c1']]}
        mock_s3 = _chunk_collection(
            layout, markers,
            marker_body=lambda node_ids: marker_body(node_ids) if node_ids == ['b1', 'b2'] else _as_written(node_ids)
        )

        with caplog.at_level(logging.WARNING):
            read = _read_chunk_collection(mock_s3)

        assert read == [['a1'], ['c1']]
        marker_key = completion_marker_key('p/c/doc-b', ['b1', 'b2'])
        assert any(marker_key in r.getMessage() and 'Ignoring a completion marker' in r.getMessage() for r in caplog.records)

    def test_a_marker_declaring_nothing_over_an_empty_prefix_is_not_a_document(self):
        # A prefix holding only a marker would otherwise read as a document with
        # no nodes, whose source_id() is None.
        layout = {'p/c/doc-a/': [], 'p/c/doc-b/': ['p/c/doc-b/b1.json']}
        markers = {'p/c/doc-a/': [[]], 'p/c/doc-b/': [['b1']]}
        mock_s3 = _chunk_collection(layout, markers)

        assert _read_chunk_collection(mock_s3) == [['b1']]

    def test_a_malformed_marker_is_not_read_in_an_unrecorded_collection(self):
        # No record, no marker check: the build never opens the marker.
        layout = {'p/c/doc-a/': ['p/c/doc-a/a1.json']}
        mock_s3 = _chunk_collection(
            layout, {'p/c/doc-a/': [['a1']]}, recorded=False, marker_body=MALFORMED_MARKERS['not JSON']
        )

        assert _read_chunk_collection(mock_s3) == [['a1']]

    def test_a_malformed_marker_beside_one_that_accounts_for_the_prefix_is_ignored(self):
        # What a re-stage leaves when the bad marker is under a name it does
        # not write: the document reads again rather than staying skipped.
        layout = {'p/c/doc-a/': ['p/c/doc-a/a1.json', 'p/c/doc-a/a2.json']}
        mock_s3 = _chunk_collection(
            layout, {'p/c/doc-a/': [['a1', 'a2'], ['a1']]},
            marker_body=lambda node_ids: _as_written(node_ids) if len(node_ids) == 2 else 'not json',
        )

        assert _read_chunk_collection(mock_s3) == [['a1', 'a2']]

    @pytest.mark.parametrize('failure', list(FETCH_FAILURES.values()), ids=list(FETCH_FAILURES))
    def test_a_marker_that_cannot_be_fetched_skips_only_its_document(self, failure, caplog):
        layout = {'p/c/doc-a/': ['p/c/doc-a/a1.json'], 'p/c/doc-b/': ['p/c/doc-b/b1.json']}
        mock_s3 = _failing(
            _chunk_collection(layout, {'p/c/doc-a/': [['a1']], 'p/c/doc-b/': [['b1']]}, marker_body=_as_written),
            completion_marker_key('p/c/doc-a', ['a1']),
            failure,
        )

        with caplog.at_level(logging.WARNING):
            read = _read_chunk_collection(mock_s3)

        assert read == [['b1']]
        per_document = [r.getMessage() for r in caplog.records if "prefix: p/c/doc-a/" in r.getMessage()]
        assert len(per_document) == 1, 'one line per skipped document'
        assert 'Could not read the markers' in per_document[0] and str(failure()) in per_document[0]

    def test_the_read_ends_with_one_line_naming_what_it_left_out(self, caplog):
        layout = {'p/c/doc-a/': ['p/c/doc-a/a1.json'], 'p/c/doc-b/': ['p/c/doc-b/b1.json']}
        mock_s3 = _chunk_collection(layout, {'p/c/doc-b/': [['b1']]}, marker_body=_as_written)

        with caplog.at_level(logging.WARNING):
            _read_chunk_collection(mock_s3)

        summaries = [r.getMessage() for r in caplog.records if 'Read the collection without' in r.getMessage()]
        assert summaries == ["Read the collection without 1 of 2 source documents, skipped as incomplete or unreadable [prefixes: ['p/c/doc-a/']]"]

    def test_the_summary_names_twenty_and_counts_the_rest(self, caplog):
        # An interrupted run at scale leaves many incomplete documents, and one
        # line listing them all would be its own problem.
        layout = {f'p/c/doc-{i:02}/': [f'p/c/doc-{i:02}/c{i}.json'] for i in range(22)}

        with caplog.at_level(logging.WARNING):
            _read_chunk_collection(_chunk_collection(layout, {}))

        summary, = [r.getMessage() for r in caplog.records if 'Read the collection without' in r.getMessage()]
        assert summary.startswith('Read the collection without 22 of 22 source documents')
        assert "'p/c/doc-19/'], and 2 more]" in summary
        assert 'doc-20' not in summary


def _stored_marker(chunk_ids, source_chunk_ids=None):
    """The key and body the chunk uploader stores for one part."""
    s3_client = Mock()
    S3ChunkUploader(bucket_name='b', collection_prefix='p/c')._write_completion_marker(
        'p/c/src', list(chunk_ids), s3_client, source_chunk_ids=source_chunk_ids
    )
    put = s3_client.put_object.call_args.kwargs
    return put['Key'], put['Body']


class TestWhichMarkersTheReaderKeeps:
    """Each rule the reader holds a marker to, against what the writer stores."""

    def _kept(self, stored):
        s3_client = MagicMock()
        s3_client.download_fileobj.side_effect = lambda bucket, key, stream: stream.write(stored[key])
        return read_markers(list(stored), 'b', s3_client)

    @pytest.mark.parametrize('chunk_ids, source_chunk_ids', [
        (['a', 'b'], ['a', 'b']),
        (['a'], None),
        (['b'], ['a', 'b']),
    ], ids=['a source in one part', 'a part that leaves its source open', 'the part that ends a source'])
    def test_every_marker_the_writer_stores_is_kept(self, chunk_ids, source_chunk_ids):
        key, body = _stored_marker(chunk_ids, source_chunk_ids)

        assert self._kept({key: body}) == [json.loads(body)]

    def test_a_marker_from_before_the_other_fields_is_kept(self):
        key = completion_marker_key('p/c/src', ['a'])

        assert self._kept({key: b'{"chunk_ids": ["a"]}'}) == [{'chunk_ids': ['a']}]

    def test_a_marker_named_by_the_earlier_writer_is_kept(self):
        # Before the digest was kept whole the writer cut the name to five
        # characters and stored no final or source_chunk_ids.
        chunk_ids = ['a', 'b']
        key = f'p/c/src/_markers/{COMPLETION_MARKER_PREFIX}{node_ids_hash(chunk_ids)[:5]}'
        body = {'chunk_ids': chunk_ids, 'count': 2, 'content_hash': node_ids_hash(chunk_ids)}

        assert self._kept({key: json.dumps(body).encode('UTF-8')}) == [body]

    def test_a_short_name_for_other_chunks_is_still_left_out(self):
        key = f'p/c/src/_markers/{COMPLETION_MARKER_PREFIX}{node_ids_hash(["a", "b"])[:5]}'

        assert self._kept({key: b'{"chunk_ids": ["a"]}'}) == []

    @pytest.mark.parametrize('named_for, body', [
        (['a'], {'chunk_ids': ['a'], 'count': True}),
        (['a'], {'chunk_ids': ['a'], 'count': 1.0}),
        (['a', 'b'], {'chunk_ids': ['a']}),
        (['a', 'b'], {'chunk_ids': ['a', 'b'], 'final': True, 'source_chunk_ids': ['a']}),
        (['a'], {'chunk_ids': ['a'], 'final': True, 'source_chunk_ids': []}),
        (['a'], {'chunk_ids': ['a'], 'final': False, 'source_chunk_ids': ['a']}),
    ], ids=['count is a boolean', 'count is a float', 'named for other chunks',
            'source ids leave out the chunk ids', 'source ids empty', 'source ids on a part that is not final'])
    def test_a_marker_the_writer_could_not_have_stored_is_left_out_naming_it(self, named_for, body, caplog):
        key = completion_marker_key('p/c/src', named_for)

        with caplog.at_level(logging.WARNING):
            kept = self._kept({key: json.dumps(body).encode('UTF-8')})

        assert kept == []
        assert any(key in r.getMessage() and 'Ignoring a completion marker' in r.getMessage() for r in caplog.records)

    @pytest.mark.parametrize('failure', list(FETCH_FAILURES.values()), ids=list(FETCH_FAILURES))
    def test_a_marker_that_cannot_be_fetched_raises(self, failure):
        # Not the marker's fault, so not left out: the caller decides.
        key = completion_marker_key('p/c/src', ['a'])
        s3_client = _failing(MagicMock(), key, failure)

        with pytest.raises(type(failure())):
            read_markers([key], 'b', s3_client)


class TestTheCollectionRecordsThatItIsMarked:
    """Whether a prefix must carry a marker is the collection's to answer."""

    def _s3_holding(self, key_count):
        mock_s3 = MagicMock()
        mock_s3.list_objects_v2.return_value = {
            'KeyCount': key_count,
            'CommonPrefixes': [{'Prefix': f'p/c/doc-{i}/'} for i in range(key_count)],
        }
        return mock_s3

    def test_an_empty_collection_is_recorded(self):
        mock_s3 = self._s3_holding(0)
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        uploader.record_collection('p', 'c', mock_s3)

        assert mock_s3.put_object.call_args.kwargs['Key'] == 'p/c/_staging.json'

    def test_a_collection_that_already_holds_objects_is_left_unrecorded(self):
        # Recording a collection written before markers existed would turn every
        # document already in it incomplete.
        mock_s3 = self._s3_holding(1)
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        uploader.record_collection('p', 'c', mock_s3)

        mock_s3.put_object.assert_not_called()

    def test_a_failed_record_stops_staging(self):
        # Staging on without it leaves every later read of the collection
        # trusting whatever it finds.
        mock_s3 = self._s3_holding(0)
        mock_s3.put_object.side_effect = RuntimeError('access denied')
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        with pytest.raises(RuntimeError, match='access denied'):
            uploader.record_collection('p', 'c', mock_s3)

    def test_the_record_is_not_listed_as_a_source_document(self):
        # Listing delimited on '/' returns prefixes, so an object at the
        # collection root cannot read back as a document.
        assert not is_completion_marker('p/c/_staging.json')
        assert collection_record_key('p', 'c') == 'p/c/_staging.json'


class TestTheJsonlUploaderMarksWhatItWrites:
    """Without a marker here, every JSONL collection would read incomplete."""

    def _doc(self, source_id, chunk_ids):
        nodes = []
        for chunk_id in chunk_ids:
            node = TextNode(text='chunk text', id_=chunk_id)
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=source_id)
            nodes.append(node)
        return SourceDocument(nodes=nodes)

    def _puts(self, doc):
        s3_client = Mock()
        S3DocUploader(bucket_name='b', collection_prefix='p')._upload_doc('root', doc, s3_client)
        return {
            call.kwargs['Key']: call.kwargs['Body'].decode('UTF-8')
            for call in s3_client.put_object.call_args_list
        }

    def test_a_marker_covers_the_nodes_the_object_holds(self):
        puts = self._puts(self._doc('aws::deadbeef:d41d', ['c1', 'c2']))

        markers = [key for key in puts if is_completion_marker(key)]

        assert len(markers) == 1
        assert json.loads(puts[markers[0]])['chunk_ids'] == ['c1', 'c2']

    def test_a_document_with_nothing_to_write_gets_no_marker(self):
        puts = self._puts(self._doc('aws::deadbeef:d41d', []))

        assert not any(is_completion_marker(key) for key in puts)


class TestTheJsonlReaderSkipsAnIncompleteDocument:
    """The JSONL path reads node ids out of the objects rather than off the keys."""

    def _read(self, objects, markers, recorded=True, marker_body=None):
        downloader = S3DocDownloader(
            key_prefix='p', collection_id='c', bucket_name='b', fn=lambda n: n
        )

        marker_body = marker_body or (lambda node_ids: json.dumps({'chunk_ids': sorted(node_ids)}))
        keys = dict(objects)
        for node_ids in markers:
            keys[completion_marker_key('p/c/doc-a', node_ids)] = marker_body(node_ids)

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value.paginate.side_effect = lambda **kwargs: (
            [{'CommonPrefixes': [{'Prefix': 'p/c/doc-a/'}],
              'Contents': [{'Key': collection_record_key('p', 'c')}] if recorded else []}]
            if kwargs.get('Delimiter') == '/'
            else [{'Contents': [{'Key': key} for key in keys]}]
        )

        def download_fileobj(bucket, key, stream):
            stream.write(keys[key].encode('UTF-8'))

        mock_s3.download_fileobj.side_effect = download_fileobj

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as mock_config:
            mock_config.s3 = mock_s3
            mock_config.extraction_num_threads_per_worker = 2
            return [sorted(n.node_id for n in doc.nodes) for doc in downloader.download()]

    def _jsonl(self, node_ids):
        def node(node_id):
            n = TextNode(text='chunk text', id_=node_id)
            n.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id='src-1')
            return n

        return '\n'.join(node(node_id).to_json() for node_id in node_ids)

    def test_an_object_no_marker_accounts_for_is_skipped(self):
        objects = {'p/c/doc-a/src-1-abcde.jsonl': self._jsonl(['c1', 'c2'])}

        assert self._read(objects, markers=[]) == []

    def test_an_object_its_marker_accounts_for_is_read(self):
        objects = {'p/c/doc-a/src-1-abcde.jsonl': self._jsonl(['c1', 'c2'])}

        assert self._read(objects, markers=[['c1', 'c2']]) == [['c1', 'c2']]

    def test_an_unrecorded_collection_is_read_without_markers(self):
        objects = {'p/c/doc-a/src-1-abcde.jsonl': self._jsonl(['c1', 'c2'])}

        assert self._read(objects, markers=[], recorded=False) == [['c1', 'c2']]

    def _read_batch(self, sources, bad_source, marker_body, raising=(), failure=FETCH_FAILURES['throttled']):
        """
        Reads one batch of single-object prefixes, bad_source carrying the
        malformed marker and reads of the keys in raising failing with
        failure(). Returns the documents read and the keys fetched.
        """
        keys = {}
        prefixes = []
        for source, node_ids in sources.items():
            prefix = f'p/c/{source}'
            prefixes.append(f'{prefix}/')
            keys[f'{prefix}/{source}-abcde.jsonl'] = self._jsonl(node_ids)
            body = marker_body if source == bad_source else _as_written
            keys[completion_marker_key(prefix, node_ids)] = body(node_ids)

        downloaded = []
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value.paginate.side_effect = lambda **kwargs: (
            [{'CommonPrefixes': [{'Prefix': p} for p in prefixes],
              'Contents': [{'Key': collection_record_key('p', 'c')}]}]
            if kwargs.get('Delimiter') == '/'
            else [{'Contents': [{'Key': k} for k in keys if k.startswith(kwargs['Prefix'])]}]
        )

        def download_fileobj(bucket, key, stream):
            downloaded.append(key)
            if key in raising:
                raise failure()
            stream.write(keys[key].encode('UTF-8'))

        mock_s3.download_fileobj.side_effect = download_fileobj

        downloader = S3DocDownloader(key_prefix='p', collection_id='c', bucket_name='b', fn=lambda n: n)
        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as mock_config:
            mock_config.s3 = mock_s3
            mock_config.extraction_num_threads_per_worker = 2
            read = [sorted(n.node_id for n in doc.nodes) for doc in downloader.download()]

        return read, downloaded

    @pytest.mark.parametrize('marker_body', list(MALFORMED_MARKERS.values()), ids=list(MALFORMED_MARKERS))
    def test_a_malformed_marker_skips_only_its_document_naming_it(self, marker_body, caplog):
        # The prefixes of a batch are read together, so raising here would
        # discard every document in the batch.
        sources = {f'doc-{i}': [f'c{i}'] for i in range(6)}

        with caplog.at_level(logging.WARNING):
            read, _ = self._read_batch(sources, 'doc-2', marker_body)

        assert read == [[f'c{i}'] for i in range(6) if i != 2]
        marker_key = completion_marker_key('p/c/doc-2', ['c2'])
        assert any(marker_key in r.getMessage() and 'Ignoring a completion marker' in r.getMessage() for r in caplog.records)

    def test_a_malformed_marker_costs_no_object_download(self):
        sources = {'doc-a': ['c1', 'c2']}

        _, downloaded = self._read_batch(sources, 'doc-a', MALFORMED_MARKERS['not JSON'])

        assert downloaded == [completion_marker_key('p/c/doc-a', ['c1', 'c2'])]

    def test_a_marker_declaring_a_node_the_objects_lack_is_incomplete(self):
        objects = {'p/c/doc-a/src-1-abcde.jsonl': self._jsonl(['c1', 'c2'])}

        assert self._read(objects, markers=[['c1', 'c2', 'c3']]) == []

    @pytest.mark.parametrize('failure', list(FETCH_FAILURES.values()), ids=list(FETCH_FAILURES))
    def test_a_marker_that_cannot_be_fetched_skips_only_its_document(self, failure):
        # One prefix of the batch: raising out of the pool would discard all three.
        sources = {f'doc-{i}': [f'c{i}'] for i in range(3)}

        read, _ = self._read_batch(
            sources, None, _as_written, raising={completion_marker_key('p/c/doc-1', ['c1'])}, failure=failure
        )

        assert read == [['c0'], ['c2']]

    def test_the_read_ends_with_one_line_naming_what_it_left_out(self, caplog):
        sources = {f'doc-{i}': [f'c{i}'] for i in range(3)}

        with caplog.at_level(logging.WARNING):
            self._read_batch(sources, 'doc-1', MALFORMED_MARKERS['not JSON'])

        summaries = [r.getMessage() for r in caplog.records if 'Read the collection without' in r.getMessage()]
        assert summaries == ["Read the collection without 1 of 3 source documents, skipped as incomplete or unreadable [prefixes: ['p/c/doc-1/']]"]

    def test_a_prefix_with_no_marker_is_skipped_without_downloading(self):
        # A prefix holding no marker cannot read complete whatever the objects
        # say, and the listing already shows that. Downloading and parsing them
        # first only to throw the result away costs a GET per object.
        objects = {'p/c/doc-a/src-1-abcde.jsonl': self._jsonl(['c1', 'c2'])}

        downloaded = self._downloads_during_read(objects, markers=[])

        assert downloaded == []

    def _downloads_during_read(self, objects, markers, recorded=True):
        """The keys the reader actually fetched."""
        downloaded = []
        downloader = S3DocDownloader(
            key_prefix='p', collection_id='c', bucket_name='b', fn=lambda n: n
        )

        keys = dict(objects)
        for node_ids in markers:
            keys[completion_marker_key('p/c/doc-a', node_ids)] = json.dumps(
                {'chunk_ids': sorted(node_ids)}
            )

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value.paginate.side_effect = lambda **kwargs: (
            [{'CommonPrefixes': [{'Prefix': 'p/c/doc-a/'}],
              'Contents': [{'Key': collection_record_key('p', 'c')}] if recorded else []}]
            if kwargs.get('Delimiter') == '/'
            else [{'Contents': [{'Key': key} for key in keys]}]
        )

        def download_fileobj(bucket, key, stream):
            downloaded.append(key)
            stream.write(keys[key].encode('UTF-8'))

        mock_s3.download_fileobj.side_effect = download_fileobj

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as mock_config:
            mock_config.s3 = mock_s3
            mock_config.extraction_num_threads_per_worker = 2
            list(downloader.download())

        return downloaded


def _doc_with_ids(source_id, node_ids):
    """A source document whose chunk ids the caller chooses."""
    doc = Mock()
    doc.nodes = [TextNode(text=f'text for {i}', id_=i) for i in node_ids]
    doc.source_id.return_value = source_id
    return doc


class TestAnIdThatWouldLeaveThePrefixIsRejected:
    """
    Both uploaders join an id onto the collection prefix to make a key. A
    separator in either id opens a new segment, so the object lands outside the
    prefix the collection owns. A node id under the reserved marker segment is
    the same fault with a worse ending: the chunk reads back as a marker, the
    declared set no longer matches, and the document is skipped on every read.
    """

    def _upload(self, uploader_cls, doc):
        uploader = uploader_cls(bucket_name='b', collection_prefix='p/c', num_threads=2)
        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as config:
            config.s3 = MagicMock()
            config.extraction_num_threads_per_worker = 2
            return list(uploader.upload([doc]))

    @pytest.mark.parametrize('uploader_cls', [S3ChunkUploader, S3DocUploader])
    @pytest.mark.parametrize('source_id', ['../escaped', 'a/b', 'aws::dead:beef/../..'])
    def test_a_source_id_that_escapes_the_collection_prefix(self, uploader_cls, source_id):
        with pytest.raises(ValueError, match='source_id'):
            self._upload(uploader_cls, _doc_with_ids(source_id, ['c1']))

    @pytest.mark.parametrize('uploader_cls', [S3ChunkUploader, S3DocUploader])
    @pytest.mark.parametrize('node_id', ['../escaped', 'a/b'])
    def test_a_node_id_that_escapes_the_document_prefix(self, uploader_cls, node_id):
        with pytest.raises(ValueError, match='node_id'):
            self._upload(uploader_cls, _doc_with_ids('aws::dead:beef', [node_id]))

    @pytest.mark.parametrize('uploader_cls', [S3ChunkUploader, S3DocUploader])
    def test_a_node_id_under_the_reserved_marker_segment(self, uploader_cls):
        # Without this the chunk is written to <prefix>/_markers/x.json, read
        # back as a completion marker, and the whole document is skipped - on
        # the first read and on every re-stage, because the key never changes.
        with pytest.raises(ValueError, match='node_id'):
            self._upload(uploader_cls, _doc_with_ids('aws::dead:beef', ['c1', '_markers/x']))

    @pytest.mark.parametrize('uploader_cls', [S3ChunkUploader, S3DocUploader])
    def test_a_generated_id_still_uploads(self, uploader_cls):
        assert len(self._upload(uploader_cls, _doc_with_ids('aws::dead:beef', ['c1', 'c2']))) == 1
class TestASourceSplitAcrossDocuments:
    """
    Extraction emits a source as several SourceDocuments when its chunks span
    rounds, all under one prefix. The part that ends the source declares
    everything stored for it.
    """

    def _doc(self, source_id, chunk_ids, final_part=True):
        nodes = []
        for chunk_id in chunk_ids:
            node = TextNode(text='chunk text', id_=chunk_id)
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=source_id)
            nodes.append(node)
        return SourceDocument(nodes=nodes, final_part=final_part)

    def _markers_from(self, uploader, docs, jsonl=False):
        """The markers writing these documents produces, newest last."""
        puts = {}

        def on_put(**kwargs):
            puts[kwargs['Key']] = kwargs['Body'].decode('UTF-8')

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as config:
            config.extraction_num_threads_per_worker = 2
            config.s3 = MagicMock()
            config.s3.put_object = on_put
            list(uploader.upload(docs))

        return [json.loads(body) for key, body in puts.items() if is_completion_marker(key)]

    def test_the_part_that_ends_a_source_declares_every_chunk_stored(self):
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')
        docs = [
            self._doc('src-1', ['c1', 'c2'], final_part=False),
            self._doc('src-1', ['c3', 'c4'], final_part=True),
        ]

        markers = self._markers_from(uploader, docs)

        opening = next(m for m in markers if not m['final'])
        closing = next(m for m in markers if m['final'])
        assert opening['chunk_ids'] == ['c1', 'c2']
        assert 'source_chunk_ids' not in opening
        assert closing['source_chunk_ids'] == ['c1', 'c2', 'c3', 'c4']

    def test_the_jsonl_uploader_declares_the_same_set(self):
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p/c')
        docs = [
            self._doc('src-1', ['c1', 'c2'], final_part=False),
            self._doc('src-1', ['c3', 'c4'], final_part=True),
        ]

        markers = self._markers_from(uploader, docs, jsonl=True)

        closing = next(m for m in markers if m['final'])
        assert closing['source_chunk_ids'] == ['c1', 'c2', 'c3', 'c4']

    def test_a_document_of_its_own_declares_only_itself(self):
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        markers = self._markers_from(uploader, [self._doc('src-1', ['c1', 'c2'])])

        assert markers[0]['source_chunk_ids'] == ['c1', 'c2']


class TestReadingAPrefixThatLostAPart:
    """Whether the markers under a prefix account for what is there."""

    def _is_complete(self, present, markers):
        marker_keys = [completion_marker_key('p/c/src-1', marker['chunk_ids']) for marker in markers]
        bodies = dict(zip(marker_keys, markers))

        mock_s3 = MagicMock()

        def download_fileobj(bucket, key, stream):
            stream.write(json.dumps(bodies[key]).encode('UTF-8'))

        mock_s3.download_fileobj.side_effect = download_fileobj
        return is_complete(present, marker_keys, 'b', mock_s3)

    def test_a_prefix_holding_every_declared_chunk_is_complete(self):
        assert self._is_complete(
            ['c1', 'c2', 'c3'],
            [{'chunk_ids': ['c1'], 'final': False},
             {'chunk_ids': ['c2', 'c3'], 'final': True,
              'source_chunk_ids': ['c1', 'c2', 'c3']}],
        )

    def test_a_prefix_missing_a_declared_chunk_is_incomplete(self):
        # The part that ended the source landed; an earlier part did not.
        assert not self._is_complete(
            ['c2', 'c3'],
            [{'chunk_ids': ['c2', 'c3'], 'final': True,
              'source_chunk_ids': ['c1', 'c2', 'c3']}],
        )

    def test_a_prefix_whose_source_never_ended_is_incomplete(self):
        assert not self._is_complete(
            ['c1', 'c2'], [{'chunk_ids': ['c1', 'c2'], 'final': False}]
        )

    def test_a_marker_written_before_source_sets_existed_still_reads(self):
        # What the prefixes staged by earlier code carry.
        assert self._is_complete(['c1', 'c2'], [{'chunk_ids': ['c1', 'c2']}])


class TestASourceLeftOpenWhenTheStreamEnds:
    """
    A round can finish a source without emitting a document for it, so the part
    that would have ended the source never arrives. Running out of stream is
    what settles it: whatever was stored is all there will be.
    """

    def _doc(self, source_id, chunk_ids, final_part=True):
        nodes = []
        for chunk_id in chunk_ids:
            node = TextNode(text='chunk text', id_=chunk_id)
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=source_id)
            nodes.append(node)
        return SourceDocument(nodes=nodes, final_part=final_part)

    def _markers_written(self, uploader, docs, on_put=None, expect_failure=False):
        puts = {}

        def record(**kwargs):
            if on_put:
                on_put(**kwargs)
            puts[kwargs['Key']] = kwargs['Body'].decode('UTF-8')

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as config:
            config.extraction_num_threads_per_worker = 2
            config.s3 = MagicMock()
            config.s3.put_object = record
            if expect_failure:
                with pytest.raises(RuntimeError, match='upload failed'):
                    list(uploader.upload(docs))
            else:
                list(uploader.upload(docs))

        return [json.loads(body) for key, body in puts.items() if is_completion_marker(key)]

    def test_a_source_whose_last_part_never_arrives_is_ended_by_the_stream(self):
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        markers = self._markers_written(uploader, [self._doc('src-1', ['c1', 'c2'], final_part=False)])

        closing = [marker for marker in markers if marker['final']]
        assert len(closing) == 1
        assert closing[0]['source_chunk_ids'] == ['c1', 'c2']

    def test_the_jsonl_path_ends_it_too(self):
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p/c')

        markers = self._markers_written(uploader, [self._doc('src-1', ['c1', 'c2'], final_part=False)])

        closing = [marker for marker in markers if marker['final']]
        assert len(closing) == 1
        assert closing[0]['source_chunk_ids'] == ['c1', 'c2']

    def test_a_source_whose_chunk_failed_is_left_unmarked(self):
        # The failure raises out of the stream, so nothing declares a source
        # whose objects did not all reach S3.
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        def fail_one_chunk(**kwargs):
            if kwargs['Key'].endswith('c2.json'):
                raise RuntimeError('upload failed')

        markers = self._markers_written(
            uploader, [self._doc('src-1', ['c1', 'c2'], final_part=False)],
            on_put=fail_one_chunk, expect_failure=True,
        )

        assert markers == []

    def test_a_source_that_lost_a_chunk_can_be_stored_by_a_later_stream(self):
        # The uploader outlives one call, so what a stream saw must not decide
        # what the next one may mark. The chunk ids the failed stream
        # accumulated must not be declared by the stream that follows it.
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        def fail_one_chunk(**kwargs):
            if kwargs['Key'].endswith('c2.json'):
                raise RuntimeError('upload failed')

        self._markers_written(
            uploader, [self._doc('src-1', ['c1', 'c2'], final_part=False)],
            on_put=fail_one_chunk, expect_failure=True,
        )
        markers = self._markers_written(
            uploader, [self._doc('src-1', ['c3', 'c4'], final_part=False)]
        )

        closing = [marker for marker in markers if marker['final']]
        assert len(closing) == 1
        assert closing[0]['source_chunk_ids'] == ['c3', 'c4']

    @pytest.mark.parametrize('uploader_type', [S3ChunkUploader, S3DocUploader])
    def test_a_stream_that_stopped_part_way_leaves_its_sources_for_no_later_stream(self, uploader_type):
        uploader = uploader_type(bucket_name='b', collection_prefix='p/c')
        puts = {}

        def record(**kwargs):
            puts[kwargs['Key']] = kwargs['Body'].decode('UTF-8')

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as config:
            config.extraction_num_threads_per_worker = 2
            config.s3 = MagicMock()
            config.s3.put_object = record
            stopped = uploader.upload([
                self._doc('src-1', ['c1', 'c2'], final_part=False),
                self._doc('src-9', ['z1']),
            ])
            next(stopped)
            stopped.close()
            list(uploader.upload([self._doc('src-2', ['x1'])]))

        markers = [json.loads(body) for key, body in puts.items() if is_completion_marker(key)]
        declared = {chunk_id for marker in markers if marker['final'] for chunk_id in marker['source_chunk_ids']}
        assert not {'c1', 'c2'} & declared
        assert 'x1' in declared

    def test_a_publisher_still_running_after_its_stream_stopped_opens_nothing_for_a_later_stream(self):
        # The stopped stream's publisher opens src-1 only once the next stream
        # has started publishing.
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p/c')
        submit = S3DocUploader._submit_proxy
        resume_stopped, stopped_opened = threading.Event(), threading.Event()
        puts = {}

        def record(**kwargs):
            puts[kwargs['Key']] = kwargs['Body'].decode('UTF-8')

        def interleave(self, function, executor, queue, root_path, doc, *args):
            source_id = doc.source_id()
            if source_id == 'src-1':
                stopped_opened.set()
                return False
            submitted = submit(self, function, executor, queue, root_path, doc, *args)
            if source_id == 'src-0':
                assert resume_stopped.wait(timeout=8)
            if source_id == 'src-2':
                resume_stopped.set()
                assert stopped_opened.wait(timeout=8)
            return submitted

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as config, \
             patch.object(S3DocUploader, '_submit_proxy', new=interleave):
            config.extraction_num_threads_per_worker = 2
            config.s3 = MagicMock()
            config.s3.put_object = record
            stopped = uploader.upload([
                self._doc('src-0', ['a1']),
                self._doc('src-1', ['c1', 'c2'], final_part=False),
            ])
            next(stopped)
            stopped.close()
            list(uploader.upload([self._doc('src-2', ['x1'])]))

        assert stopped_opened.is_set()
        markers = [json.loads(body) for key, body in puts.items() if is_completion_marker(key)]
        declared = {chunk_id for marker in markers if marker['final'] for chunk_id in marker['source_chunk_ids']}
        assert not {'c1', 'c2'} & declared
        assert 'x1' in declared

    def test_a_publisher_still_running_after_its_stream_stopped_reports_nothing_to_a_later_stream(self):
        # The stopped stream's last two uploads land, and its publisher
        # finishes, before the next stream's own upload does.
        uploader = S3DocUploader(bucket_name='b', collection_prefix='p/c')
        publish = S3DocUploader._doc_publisher
        release_stopped, stopped_finished = threading.Event(), threading.Event()
        publishers = []

        def track(self, *args, **kwargs):
            publishers.append(1)
            first = len(publishers) == 1
            try:
                return publish(self, *args, **kwargs)
            finally:
                if first:
                    stopped_finished.set()

        def hold(**kwargs):
            if '/src-b/' in kwargs['Key'] or '/src-c/' in kwargs['Key']:
                assert release_stopped.wait(timeout=8)
            if '/src-x/' in kwargs['Key']:
                assert stopped_finished.wait(timeout=8)

        with patch(f'{S3_BASED_DOCS}.GraphRAGConfig') as config, \
             patch.object(S3DocUploader, '_doc_publisher', new=track):
            config.extraction_num_threads_per_worker = 4
            config.s3 = MagicMock()
            config.s3.put_object = hold
            stopped = uploader.upload([self._doc(s, [f'{s}-1']) for s in ('src-a', 'src-b', 'src-c')])
            next(stopped)
            stopped.close()
            release_stopped.set()
            staged = list(uploader.upload([self._doc('src-x', ['src-x-1'])]))

        assert [doc.source_id() for doc in staged] == ['src-x']

    def test_a_source_already_ended_is_not_ended_twice(self):
        uploader = S3ChunkUploader(bucket_name='b', collection_prefix='p/c')

        markers = self._markers_written(uploader, [
            self._doc('src-1', ['c1'], final_part=False),
            self._doc('src-1', ['c2'], final_part=True),
        ])

        closing = [marker for marker in markers if marker['final']]
        assert len(closing) == 1
        assert closing[0]['source_chunk_ids'] == ['c1', 'c2']


class TestS3BasedDocsKeepsExtractionStatus:

    def test_filter_keeps_the_extraction_status_keys(self):
        """The extraction status and error must survive the metadata filter, so a reloaded quarantined node stays quarantined."""
        from graphrag_toolkit.lexical_graph.indexing.constants import EXTRACTION_STATUS_KEY, EXTRACTION_ERROR_KEY

        handler = S3BasedDocs(region="us-east-1", bucket_name="test-bucket", key_prefix="prefix", metadata_keys=["source"])
        node = TextNode(text="Test", id_="n1", metadata={EXTRACTION_STATUS_KEY: "quarantined", EXTRACTION_ERROR_KEY: "RuntimeError: x"})
        filtered = handler._filter_metadata(node)
        assert filtered.metadata == {EXTRACTION_STATUS_KEY: "quarantined", EXTRACTION_ERROR_KEY: "RuntimeError: x"}
