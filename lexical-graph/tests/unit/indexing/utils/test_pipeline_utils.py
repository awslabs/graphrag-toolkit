# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import logging
import multiprocessing
import pickle
import sys
from concurrent.futures import ProcessPoolExecutor

import pytest
from unittest.mock import Mock, patch, MagicMock
from llama_index.core.schema import TextNode, Document, TransformComponent
from llama_index.core.ingestion import IngestionPipeline

from graphrag_toolkit.lexical_graph import GraphRAGConfig
from graphrag_toolkit.lexical_graph.utils import llm_concurrency
from graphrag_toolkit.lexical_graph import logging as graphrag_logging
from graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils import (
    sink,
    run_pipeline,
    node_batcher,
    spawn_worker_pool,
    _init_worker,
)
from graphrag_toolkit.lexical_graph.logging import (
    get_applied_logging_config,
    set_logging_config,
)
from indexing.worker_pool_helpers import StampWorkerPid


@pytest.fixture
def restore_logging():
    """`set_logging_config` replaces the root logger's handlers process-wide, and
    pytest's capturing sits on those handlers."""
    root = logging.getLogger()
    saved_handlers = root.handlers[:]
    saved_level = root.level
    saved_config = get_applied_logging_config()

    yield

    root.handlers[:] = saved_handlers
    root.setLevel(saved_level)
    graphrag_logging._applied_logging_config = saved_config


def _worker_reads_config(_):
    """Top-level so spawn can import it. Returns what the worker's fresh
    GraphRAGConfig singleton resolves for the propagated settings."""
    from graphrag_toolkit.lexical_graph import GraphRAGConfig
    return (GraphRAGConfig.aws_profile, GraphRAGConfig.s3_chunk_store)


class TestConfigPropagationToWorkers:
    """M2: spawn re-imports config.py in a clean interpreter, so programmatically
    set GraphRAGConfig values are lost unless propagated via the initializer."""

    def test_snapshot_roundtrip_and_excludes_non_picklable(self, monkeypatch):
        monkeypatch.delenv("AWS_PROFILE", raising=False)
        monkeypatch.delenv("S3_CHUNK_STORE", raising=False)
        orig = (GraphRAGConfig._aws_profile, GraphRAGConfig._s3_chunk_store)
        try:
            GraphRAGConfig._aws_profile = None
            GraphRAGConfig._s3_chunk_store = None
            GraphRAGConfig.aws_profile = "scoped-ingest"
            GraphRAGConfig.s3_chunk_store = "s3://bucket/prefix"

            snapshot = GraphRAGConfig.get_config_snapshot()
            # Picklable (it is passed as initargs across processes).
            assert pickle.loads(pickle.dumps(snapshot)) == snapshot
            # Never carries session/clients/LLM/embedding objects.
            for banned in ("_session", "_boto3_session", "_aws_clients",
                           "_extraction_llm", "_response_llm", "_embed_model"):
                assert banned not in snapshot

            # Applying onto a fresh singleton restores the values.
            from graphrag_toolkit.lexical_graph.config import _GraphRAGConfig
            fresh = _GraphRAGConfig()
            fresh.apply_config_snapshot(snapshot)
            assert fresh.aws_profile == "scoped-ingest"
            assert fresh.s3_chunk_store == "s3://bucket/prefix"
        finally:
            GraphRAGConfig._aws_profile, GraphRAGConfig._s3_chunk_store = orig

    def test_non_picklable_field_is_skipped_with_warning(self, monkeypatch, caplog):
        """A field holding a non-picklable value is dropped (with a warning),
        not silently corrupting the snapshot nor crashing worker startup."""
        import logging
        orig = GraphRAGConfig._local_output_dir
        try:
            GraphRAGConfig._local_output_dir = lambda: None  # not picklable
            with caplog.at_level(logging.WARNING):
                snapshot = GraphRAGConfig.get_config_snapshot()
            assert '_local_output_dir' not in snapshot
            assert 'not picklable' in caplog.text
        finally:
            GraphRAGConfig._local_output_dir = orig

    def test_spawn_workers_see_programmatic_config(self, monkeypatch):
        """Two-worker spawn run: the worker must see the parent's scoped
        aws_profile and s3_chunk_store, not fall back to env/None."""
        monkeypatch.delenv("AWS_PROFILE", raising=False)
        monkeypatch.delenv("S3_CHUNK_STORE", raising=False)
        orig = (GraphRAGConfig._aws_profile, GraphRAGConfig._s3_chunk_store)
        try:
            GraphRAGConfig._aws_profile = None
            GraphRAGConfig._s3_chunk_store = None
            GraphRAGConfig.aws_profile = "scoped-ingest"
            GraphRAGConfig.s3_chunk_store = "s3://bucket/prefix"
            snapshot = GraphRAGConfig.get_config_snapshot()

            with ProcessPoolExecutor(
                max_workers=2,
                mp_context=multiprocessing.get_context("spawn"),
                initializer=_init_worker,
                initargs=(snapshot,),
            ) as p:
                results = list(p.map(_worker_reads_config, [0, 1]))

            assert results, "expected results from workers"
            for profile, chunk_store in results:
                assert profile == "scoped-ingest"
                assert chunk_store == "s3://bucket/prefix"
        finally:
            GraphRAGConfig._aws_profile, GraphRAGConfig._s3_chunk_store = orig


class TestSink:
    """Tests for sink utility."""
    
    def test_sink_consumes_generator(self):
        """Verify sink consumes all items from generator."""
        items = [1, 2, 3, 4, 5]
        
        def generator():
            for item in items:
                yield item
        
        # Sink should consume all items without returning anything
        result = generator() | sink
        
        # Result should be None (sink returns nothing)
        assert result is None
    
    def test_sink_with_empty_generator(self):
        """Verify sink handles empty generator."""
        def empty_generator():
            return
            yield  # Never reached
        
        result = empty_generator() | sink
        assert result is None


class TestRunPipeline:
    """Tests for run_pipeline function."""
    
    def test_run_pipeline_processes_batches(self):
        """Verify run_pipeline processes node batches correctly."""
        # Create mock pipeline
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = None
        mock_pipeline.disable_cache = True
        
        # Create test nodes
        batch1 = [TextNode(text="Node 1", id_="1"), TextNode(text="Node 2", id_="2")]
        batch2 = [TextNode(text="Node 3", id_="3"), TextNode(text="Node 4", id_="4")]
        node_batches = [batch1, batch2]
        
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations') as mock_transform:
            # Mock transformation to return the same nodes
            mock_transform.side_effect = lambda transformations, **kwargs: kwargs.get('nodes', [])
            
            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                # Mock executor to process batches
                mock_pool = MagicMock()
                mock_pool.__enter__.return_value = mock_pool
                mock_pool.map.return_value = [batch1, batch2]
                mock_executor.return_value = mock_pool
                
                results = list(run_pipeline(mock_pipeline, node_batches, num_workers=2))
                
                assert len(results) == 4
                assert results[0].text == "Node 1"
                assert results[3].text == "Node 4"
    
    def test_run_pipeline_with_single_worker(self):
        """One worker runs in the calling process: no pool, so no spawn."""
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = None
        mock_pipeline.disable_cache = True

        batch = [TextNode(text="Node 1", id_="1")]
        node_batches = [batch]

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations') as mock_transform:
            mock_transform.return_value = batch

            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                results = list(run_pipeline(mock_pipeline, node_batches, num_workers=1))

                assert len(results) == 1
                mock_executor.assert_not_called()
                mock_transform.assert_called_once()
                assert mock_transform.call_args.args[0] == batch

    def test_single_worker_passes_cache_and_kwargs_like_the_pool(self):
        """The in-process path must hand run_transformations the same arguments
        the pooled transform gets, or one worker would behave differently from two."""
        mock_cache = Mock()
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = ['t']
        mock_pipeline.cache = mock_cache
        mock_pipeline.disable_cache = False
        batch = [TextNode(text="Node 1", id_="1")]

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations') as mock_transform:
            mock_transform.return_value = batch

            list(run_pipeline(mock_pipeline, [batch], cache_collection="c", num_workers=1, in_place=False, extra="x"))

        kwargs = mock_transform.call_args.kwargs
        assert kwargs['transformations'] == ['t']
        assert kwargs['cache'] is mock_cache
        assert kwargs['cache_collection'] == "c"
        assert kwargs['in_place'] is False
        assert kwargs['extra'] == "x"

    def test_single_worker_runs_a_real_transformation_in_process(self):
        """End to end without mocks: a real transformation, real nodes, and the
        result, with no process start behind it."""
        class Upper(TransformComponent):
            def __call__(self, nodes, **kwargs):
                for n in nodes:
                    n.set_content(n.get_content().upper())
                return nodes

        pipeline = IngestionPipeline(transformations=[Upper()])
        batches = [[TextNode(text="a", id_="1")], [TextNode(text="b", id_="2")]]

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
            results = list(run_pipeline(pipeline, batches, num_workers=1))

        assert [n.get_content() for n in results] == ["A", "B"]
        mock_executor.assert_not_called()

    def _pool_using_pipeline(self, fail=False):
        """A pipeline whose transformation makes an LLM-style call through the
        module-level pool, the way the extractors do."""
        class CallsThroughPool(TransformComponent):
            def __call__(self, nodes, **kwargs):
                asyncio.run(llm_concurrency.run_blocking(lambda: None, num_threads=2))
                if fail:
                    raise RuntimeError('transformation failed')
                return nodes

        return IngestionPipeline(transformations=[CallsThroughPool()])

    def test_single_worker_releases_the_llm_call_pool(self):
        """In a spawned worker the pool went when the process exited. In process,
        run_pipeline is the owner and has to shut it down."""
        llm_concurrency.shutdown()
        seen_during_run = []

        try:
            for _ in run_pipeline(self._pool_using_pipeline(), [[TextNode(text="a", id_="1")]], num_workers=1):
                seen_during_run.append(llm_concurrency.pool_size())

            assert seen_during_run and seen_during_run[0] > 0, 'the transformation never created the pool'
            assert llm_concurrency.pool_size() == 0, 'the LLM call pool outlived the run'
        finally:
            llm_concurrency.shutdown()

    def test_single_worker_releases_the_llm_call_pool_when_a_transformation_raises(self):
        llm_concurrency.shutdown()

        try:
            with pytest.raises(RuntimeError, match='transformation failed'):
                list(run_pipeline(self._pool_using_pipeline(fail=True), [[TextNode(text="a", id_="1")]], num_workers=1))

            assert llm_concurrency.pool_size() == 0, 'the LLM call pool outlived a failed run'
        finally:
            llm_concurrency.shutdown()

    def test_more_than_one_worker_still_uses_a_spawn_pool(self):
        """The fork deadlock fix stays in place for the parallel path."""
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = None
        mock_pipeline.disable_cache = True
        batch = [TextNode(text="Node 1", id_="1")]

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations'):
            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                mock_pool = MagicMock()
                mock_pool.__enter__.return_value = mock_pool
                mock_pool.map.return_value = [batch]
                mock_executor.return_value = mock_pool

                list(run_pipeline(mock_pipeline, [batch], num_workers=2))

        mock_executor.assert_called_once()
        _, call_kwargs = mock_executor.call_args
        assert call_kwargs['max_workers'] == 2
        assert call_kwargs['mp_context'].get_start_method() == 'spawn'
    
    def test_run_pipeline_passes_config_snapshot_to_workers(self, monkeypatch):
        """run_pipeline must wire the config snapshot into the pool initializer,
        or spawn workers silently lose programmatically-set settings."""
        monkeypatch.delenv("AWS_PROFILE", raising=False)
        orig = GraphRAGConfig._aws_profile
        try:
            GraphRAGConfig._aws_profile = None
            GraphRAGConfig.aws_profile = "scoped-ingest"

            mock_pipeline = Mock(spec=IngestionPipeline)
            mock_pipeline.transformations = []
            mock_pipeline.cache = None
            mock_pipeline.disable_cache = True
            node_batches = [[TextNode(text="Node 1", id_="1")]]

            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations'):
                with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                    mock_pool = MagicMock()
                    mock_pool.__enter__.return_value = mock_pool
                    mock_pool.map.return_value = [node_batches[0]]
                    mock_executor.return_value = mock_pool

                    list(run_pipeline(mock_pipeline, node_batches, num_workers=2))

            _, call_kwargs = mock_executor.call_args
            assert call_kwargs['initializer'] is _init_worker
            (snapshot, _logging_config) = call_kwargs['initargs']
            assert snapshot.get('_aws_profile') == "scoped-ingest"
        finally:
            GraphRAGConfig._aws_profile = orig

    def test_run_pipeline_passes_the_logging_config_to_workers(self, restore_logging):
        """The second initarg. `logging.config.dictConfig` state is not part of the
        GraphRAGConfig snapshot, so without this a worker's root logger stays at
        WARNING with no handler but `lastResort` - and extraction components, which
        run only in workers, have their INFO logging discarded entirely.

        None here is correct and meaningful: it says the parent never configured
        logging, so the worker is left at the interpreter default.
        """
        set_logging_config('INFO')

        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = None
        mock_pipeline.disable_cache = True
        node_batches = [[TextNode(text="Node 1", id_="1")]]

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations'):
            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                mock_pool = MagicMock()
                mock_pool.__enter__.return_value = mock_pool
                mock_pool.map.return_value = [node_batches[0]]
                mock_executor.return_value = mock_pool

                list(run_pipeline(mock_pipeline, node_batches, num_workers=2))

        (_snapshot, logging_config) = mock_executor.call_args[1]['initargs']

        assert logging_config is not None
        assert logging_config['loggers']['']['level'] == 'INFO'

    def test_run_pipeline_with_cache(self):
        """Verify run_pipeline uses cache when not disabled."""
        mock_cache = Mock()
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = mock_cache
        mock_pipeline.disable_cache = False
        
        batch = [TextNode(text="Node 1", id_="1")]
        node_batches = [batch]
        
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations') as mock_transform:
            mock_transform.return_value = batch
            
            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                mock_pool = MagicMock()
                mock_pool.__enter__.return_value = mock_pool
                mock_pool.map.return_value = [batch]
                mock_executor.return_value = mock_pool
                
                results = list(run_pipeline(mock_pipeline, node_batches, cache_collection="test_cache"))
                
                assert len(results) == 1
    
    def test_run_pipeline_empty_batches(self):
        """Verify run_pipeline handles empty batches."""
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = None
        mock_pipeline.disable_cache = True
        
        node_batches = []
        
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
            mock_pool = MagicMock()
            mock_pool.__enter__.return_value = mock_pool
            mock_pool.map.return_value = []
            mock_executor.return_value = mock_pool
            
            results = list(run_pipeline(mock_pipeline, node_batches))
            
            assert len(results) == 0


class TestRunPipelineWithCallerPool:
    """A caller that runs many batches passes one pool for all of them (#686)."""

    @staticmethod
    def _pipeline():
        mock_pipeline = Mock(spec=IngestionPipeline)
        mock_pipeline.transformations = []
        mock_pipeline.cache = None
        mock_pipeline.disable_cache = True
        return mock_pipeline

    def test_the_callers_pool_runs_the_batches_and_no_pool_is_created(self):
        batches = [[TextNode(text="a", id_="1")], [TextNode(text="b", id_="2")]]
        pool = MagicMock()
        pool.map.return_value = iter(batches)

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations'):
            with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
                results = list(run_pipeline(self._pipeline(), batches, num_workers=2, executor=pool))

        mock_executor.assert_not_called()
        pool.map.assert_called_once()
        pool.shutdown.assert_not_called()
        pool.__exit__.assert_not_called()
        assert [n.node_id for n in results] == ["1", "2"]

    def test_one_worker_ignores_the_pool(self):
        pool = MagicMock()
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.run_transformations') as transform:
            transform.side_effect = lambda nodes, **kwargs: nodes
            results = list(run_pipeline(self._pipeline(), [[TextNode(text="a", id_="1")]], num_workers=1, executor=pool))

        pool.map.assert_not_called()
        assert [n.node_id for n in results] == ["1"]

    def test_spawn_worker_pool_carries_the_spawn_context_and_snapshot(self):
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
            spawn_worker_pool(3)

        _, call_kwargs = mock_executor.call_args
        assert call_kwargs['max_workers'] == 3
        assert call_kwargs['mp_context'].get_start_method() == 'spawn'
        assert call_kwargs['initializer'] is _init_worker

    def test_spawn_worker_pool_passes_max_tasks_per_child_on_python_3_11(self):
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.sys.version_info', (3, 11, 0)), \
             patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
            spawn_worker_pool(3, max_tasks_per_child=5)

        assert mock_executor.call_args.kwargs['max_tasks_per_child'] == 5

    def test_spawn_worker_pool_leaves_max_tasks_per_child_out_on_python_3_10(self):
        """ProcessPoolExecutor on 3.10 has no max_tasks_per_child and would raise TypeError."""
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.sys.version_info', (3, 10, 14)), \
             patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
            spawn_worker_pool(3, max_tasks_per_child=5)

        assert 'max_tasks_per_child' not in mock_executor.call_args.kwargs

    def test_spawn_worker_pool_without_a_limit_passes_none(self):
        with patch('graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils.ProcessPoolExecutor') as mock_executor:
            spawn_worker_pool(3)

        assert 'max_tasks_per_child' not in mock_executor.call_args.kwargs

    @pytest.mark.skipif(sys.version_info < (3, 11), reason='max_tasks_per_child needs Python 3.11')
    def test_a_real_pool_replaces_a_worker_after_max_tasks_per_child_jobs(self):
        """With one job per worker, three runs of two jobs need more than the
        pool's two processes."""
        pipeline = IngestionPipeline(transformations=[StampWorkerPid()], disable_cache=True)

        pids = set()
        pool = spawn_worker_pool(2, max_tasks_per_child=1)
        try:
            for run in range(3):
                batches = [[TextNode(text=f"{run}-{i}", id_=f"{run}-{i}")] for i in range(2)]
                for node in run_pipeline(pipeline, batches, num_workers=2, executor=pool):
                    pids.add(node.metadata['pid'])
        finally:
            pool.shutdown(wait=True)

        assert len(pids) > 2

    def test_a_real_pool_is_reused_across_runs(self):
        """Three runs on one spawn pool of two workers run in at most two
        processes, none of them this one."""
        import os
        pipeline = IngestionPipeline(transformations=[StampWorkerPid()], disable_cache=True)

        pids = set()
        pool = spawn_worker_pool(2)
        try:
            for run in range(3):
                batches = [[TextNode(text=f"{run}-{i}", id_=f"{run}-{i}")] for i in range(2)]
                for node in run_pipeline(pipeline, batches, num_workers=2, executor=pool):
                    pids.add(node.metadata['pid'])
        finally:
            pool.shutdown(wait=True)

        assert pids and len(pids) <= 2
        assert os.getpid() not in pids


class TestNodeBatcher:
    """Tests for node_batcher function."""
    
    def test_node_batcher_divides_evenly(self):
        """Verify node_batcher divides nodes evenly into batches."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(10)]
        num_batches = 2
        
        batches = list(node_batcher(num_batches, nodes))
        
        assert len(batches) == 2
        assert len(batches[0]) == 5
        assert len(batches[1]) == 5
    
    def test_node_batcher_handles_uneven_division(self):
        """Verify node_batcher handles uneven division."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(10)]
        num_batches = 3
        
        batches = list(node_batcher(num_batches, nodes))
        
        # 10 nodes / 3 batches = batch_size 4 (rounded up)
        # Should create batches of size 4, 4, 2
        assert len(batches) == 3
        assert len(batches[0]) == 4
        assert len(batches[1]) == 4
        assert len(batches[2]) == 2
    
    def test_node_batcher_single_batch(self):
        """Verify node_batcher with single batch returns all nodes."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(5)]
        num_batches = 1
        
        batches = list(node_batcher(num_batches, nodes))
        
        assert len(batches) == 1
        assert len(batches[0]) == 5
    
    def test_node_batcher_more_batches_than_nodes(self):
        """Verify node_batcher when num_batches > num_nodes."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(3)]
        num_batches = 5
        
        batches = list(node_batcher(num_batches, nodes))
        
        # batch_size = max(1, 3/5) = 1
        # Should create 3 batches of size 1
        assert len(batches) == 3
        for batch in batches:
            assert len(batch) == 1
    
    def test_node_batcher_with_documents(self):
        """Verify node_batcher works with Document objects."""
        docs = [Document(text=f"Doc {i}") for i in range(8)]
        num_batches = 2
        
        batches = list(node_batcher(num_batches, docs))
        
        assert len(batches) == 2
        assert len(batches[0]) == 4
        assert len(batches[1]) == 4
        assert all(isinstance(doc, Document) for batch in batches for doc in batch)
    
    def test_node_batcher_empty_nodes(self):
        """Verify node_batcher handles empty node list."""
        nodes = []
        num_batches = 2
        
        batches = list(node_batcher(num_batches, nodes))
        
        assert len(batches) == 0
    
    def test_node_batcher_preserves_order(self):
        """Verify node_batcher preserves node order."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(6)]
        num_batches = 2
        
        batches = list(node_batcher(num_batches, nodes))
        
        # Flatten batches and check order
        flattened = [node for batch in batches for node in batch]
        assert [node.id_ for node in flattened] == ['0', '1', '2', '3', '4', '5']
    
    def test_node_batcher_large_number_of_nodes(self):
        """Verify node_batcher handles large number of nodes."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(1000)]
        num_batches = 10
        
        batches = list(node_batcher(num_batches, nodes))
        
        # Should create 10 batches
        assert len(batches) == 10
        # Total nodes should be preserved
        total_nodes = sum(len(batch) for batch in batches)
        assert total_nodes == 1000
    
    def test_node_batcher_batch_size_calculation(self):
        """Verify node_batcher calculates batch size correctly."""
        nodes = [TextNode(text=f"Node {i}", id_=str(i)) for i in range(15)]
        num_batches = 4
        
        batches = list(node_batcher(num_batches, nodes))
        
        # 15 nodes / 4 batches = 3.75, rounds to 4
        # But 4 * 4 = 16 > 15, so batch_size becomes 4
        # Creates batches: 4, 4, 4, 3
        assert len(batches) == 4
        assert len(batches[0]) == 4
        assert len(batches[1]) == 4
        assert len(batches[2]) == 4
        assert len(batches[3]) == 3
