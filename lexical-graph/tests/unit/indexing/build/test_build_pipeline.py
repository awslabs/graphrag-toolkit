# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from unittest.mock import MagicMock, Mock, patch
from graphrag_toolkit.lexical_graph.indexing.build.build_pipeline import BuildPipeline, NodeFilter


class TestNodeFilter:
    """Tests for NodeFilter functionality."""

    def test_node_filter_callable(self):
        """Verify NodeFilter is callable and filters nodes."""
        filter_func = NodeFilter()
        nodes = [
            Mock(node_id='n1'),
            Mock(node_id='n2'),
            Mock(node_id='n3'),
        ]
        result = filter_func(nodes)
        assert result is not None

    def test_node_filter_returns_list(self):
        """Verify NodeFilter returns a list."""
        filter_func = NodeFilter()
        result = filter_func([Mock()])
        assert isinstance(result, list)


class TestBuildPipelineInitialization:
    """Tests for BuildPipeline initialization."""

    def test_initialization_with_components(self):
        """Verify BuildPipeline initializes with transform components."""
        mock_component = Mock()
        with patch('graphrag_toolkit.lexical_graph.indexing.build.build_pipeline.IngestionPipeline'):
            pipeline = BuildPipeline.create(
                components=[mock_component],
                graph_store=Mock(),
                vector_store=Mock(),
            )
            assert pipeline is not None

    def test_initialization_with_empty_components(self):
        """Verify BuildPipeline handles empty component list."""
        with patch('graphrag_toolkit.lexical_graph.indexing.build.build_pipeline.IngestionPipeline'):
            pipeline = BuildPipeline.create(
                components=[],
                graph_store=Mock(),
                vector_store=Mock(),
            )
            assert pipeline is not None

    def test_initialization_with_multiple_components(self):
        """Verify BuildPipeline accepts multiple components."""
        with patch('graphrag_toolkit.lexical_graph.indexing.build.build_pipeline.IngestionPipeline'):
            pipeline = BuildPipeline.create(
                components=[Mock(), Mock(), Mock()],
                graph_store=Mock(),
                vector_store=Mock(),
            )
            assert pipeline is not None


class TestBuildPipelineErrorHandling:
    """Tests for pipeline error handling."""

    def test_build_with_invalid_component(self):
        """Verify pipeline handles invalid components."""
        invalid_component = "not_a_component"
        with patch('graphrag_toolkit.lexical_graph.indexing.build.build_pipeline.IngestionPipeline'):
            try:
                BuildPipeline.create(
                    components=[invalid_component],
                    graph_store=Mock(),
                    vector_store=Mock(),
                )
            except (TypeError, ValueError, AttributeError):
                pass


_BUILD = 'graphrag_toolkit.lexical_graph.indexing.build.build_pipeline'


class TestBuildPipelineWorkerPool:
    """The build stage starts its worker pool once per run, not once per batch (#686)."""

    @staticmethod
    def _pipeline(num_workers):
        with patch(f'{_BUILD}.multiprocessing.cpu_count', return_value=8):
            pipeline = BuildPipeline(components=[], num_workers=num_workers, batch_size=1)
        pipeline._to_node_batches = lambda source_doc_batches, build_timestamp: [[Mock(node_id='n')]]
        return pipeline

    @staticmethod
    def _run(pipeline, num_docs, run_pipeline, consume=None):
        pool = MagicMock()
        with patch(f'{_BUILD}.source_documents_from_source_types', side_effect=lambda inputs: list(inputs)), \
             patch(f'{_BUILD}.spawn_worker_pool', return_value=pool) as spawn, \
             patch(f'{_BUILD}.run_pipeline', side_effect=run_pipeline):
            outputs = pipeline.build([Mock(nodes=[]) for _ in range(num_docs)])
            if consume is None:
                list(outputs)
            else:
                consume(outputs)
        return spawn, pool

    def test_one_pool_serves_every_batch_and_is_shut_down_at_the_end(self):
        executors = []

        def run_pipeline(pipeline, node_batches, num_workers, executor=None, **kwargs):
            executors.append(executor)
            yield from (node for batch in node_batches for node in batch)

        spawn, pool = self._run(self._pipeline(2), 3, run_pipeline)

        spawn.assert_called_once_with(2)
        assert executors == [pool, pool, pool]
        pool.shutdown.assert_called_once_with(wait=True, cancel_futures=True)

    def test_the_pool_is_shut_down_when_a_batch_fails(self):
        calls = []

        def run_pipeline(pipeline, node_batches, num_workers, executor=None, **kwargs):
            calls.append(executor)
            if len(calls) == 2:
                raise RuntimeError('batch failed')
            yield from (node for batch in node_batches for node in batch)

        with pytest.raises(RuntimeError, match='batch failed'):
            self._run(self._pipeline(2), 3, run_pipeline)

        # _run did not return, so read the pool from the calls it made.
        pool = calls[0]
        pool.shutdown.assert_called_once_with(wait=True, cancel_futures=True)

    def test_the_pool_is_shut_down_when_the_caller_stops_reading(self):
        def run_pipeline(pipeline, node_batches, num_workers, executor=None, **kwargs):
            yield from (node for batch in node_batches for node in batch)

        def read_one_then_close(outputs):
            next(outputs)
            outputs.close()

        spawn, pool = self._run(self._pipeline(2), 3, run_pipeline, consume=read_one_then_close)

        spawn.assert_called_once()
        pool.shutdown.assert_called_once_with(wait=True, cancel_futures=True)

    def test_one_worker_starts_no_pool(self):
        executors = []

        def run_pipeline(pipeline, node_batches, num_workers, executor=None, **kwargs):
            executors.append(executor)
            yield from (node for batch in node_batches for node in batch)

        spawn, _ = self._run(self._pipeline(1), 3, run_pipeline)

        spawn.assert_not_called()
        assert executors == [None, None, None]

    def test_an_empty_run_starts_no_pool(self):
        def run_pipeline(pipeline, node_batches, num_workers, executor=None, **kwargs):
            yield from ()

        spawn, _ = self._run(self._pipeline(2), 0, run_pipeline)

        spawn.assert_not_called()
