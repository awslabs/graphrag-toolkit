# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from pipe import Pipe
import logging
import multiprocessing
import pickle
import sys
from concurrent.futures import Executor, ProcessPoolExecutor
from functools import partial
from typing import List, Optional, Sequence, Any, cast, Callable, Generator, Union


from llama_index.core.ingestion import IngestionPipeline
from llama_index.core.ingestion.pipeline import run_transformations
from llama_index.core.schema import BaseNode, Document

from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.utils import llm_concurrency
from graphrag_toolkit.lexical_graph.logging import apply_logging_config, get_applied_logging_config

logger = logging.getLogger(__name__)


def _init_worker(config_snapshot, logging_config=None):
    """Re-apply the parent's GraphRAGConfig scalars in a spawn-started worker.

    spawn re-imports config.py in a clean interpreter, so the GraphRAGConfig
    singleton loses any programmatically-set value and would silently fall back
    to env/None - widening effective permissions (a scoped aws_profile becomes
    the ambient role) and mis-placing data (s3_chunk_store -> None falls back to
    the in-graph chunk store, dropping the intended KMS CMK). Re-applying the
    snapshot keeps workers consistent with the parent.

    The logging config needs the same treatment for the same reason, and is
    passed separately because it is `logging.config.dictConfig` state rather
    than a GraphRAGConfig field. Without it a worker's root logger sits at
    WARNING with no handler but `lastResort`, so anything an extraction
    component logs below WARNING is discarded - and extraction components run
    *only* in workers, which makes their INFO logging unreachable rather than
    merely quiet. None means the parent never configured logging, in which case
    the worker is left at the interpreter default.
    """
    GraphRAGConfig.apply_config_snapshot(config_snapshot)
    apply_logging_config(logging_config)


def _picklable_logging_config(logging_config):
    """Return `logging_config` if a spawn worker can receive it, else None.

    Both initargs cross the spawn boundary, but only `config_snapshot` was
    checked: `GraphRAGConfig.get_config_snapshot` pickle-tests each field and
    warns rather than propagating a value that would fail. This gives the logging
    config the same treatment. A `dictConfig` is usually plain data, but nothing
    stops one holding a filter or formatter *instance*, and an unpicklable initarg
    fails at worker startup - before any transform runs, with a traceback pointing
    at multiprocessing rather than at logging.

    Degrading to None is the right failure: the worker is left at the interpreter
    default rather than the run being lost over a log line.
    """
    if logging_config is None:
        return None

    try:
        pickle.dumps(logging_config)
    except Exception:
        logger.warning(
            'The applied logging config is not picklable, so it cannot be '
            'propagated to spawn-started extraction workers. Those workers will '
            'use the interpreter default, and anything an extraction component '
            'logs below WARNING will be discarded.'
        )
        return None

    return logging_config

def _sink():
    def _sink_from(generator):
        for item in generator:
            continue
    return Pipe(_sink_from)

sink = _sink()

def run_pipeline(
    pipeline:IngestionPipeline,
    node_batches:List[List[BaseNode]],
    cache_collection: Optional[str] = None,
    in_place: bool = True,
    num_workers: int = 1,
    executor: Optional[Executor] = None,
    **kwargs: Any,
) -> Sequence[BaseNode]:
    transform: Callable[[List[BaseNode]], List[BaseNode]] = partial(
        run_transformations,
        transformations=pipeline.transformations,
        in_place=in_place,
        cache=pipeline.cache if not pipeline.disable_cache else None,
        cache_collection=cache_collection,
        **kwargs
    )

    # One worker has nothing to run in parallel, and a spawned worker costs a
    # full interpreter start and package import on every call. The build stage
    # behind extract() calls this once per batch of four documents, so on a
    # 500-document run that was 125 spawns and about 1.4 s per document.
    if num_workers == 1:
        try:
            for node_batch in node_batches:
                for processed_node in transform(node_batch):
                    yield processed_node
        finally:
            llm_concurrency.shutdown()
        return

    # A caller that runs many batches (the build stage) passes its own pool so
    # that the workers are started once per run rather than once per batch.
    if executor is not None:
        for processed_node_batch in executor.map(transform, node_batches):
            for processed_node in processed_node_batch:
                yield processed_node
        return

    with spawn_worker_pool(num_workers) as p:
        processed_node_batches = p.map(transform, node_batches)
        
    for processed_node_batch in processed_node_batches:
        for processed_node in processed_node_batch:
            yield processed_node

def spawn_worker_pool(
        num_workers: int,
        max_tasks_per_child: Optional[int] = None,
    ) -> ProcessPoolExecutor:
    """Create the spawn-context process pool that `run_pipeline` runs batches on.

    Use "spawn": a forked worker can inherit a held lock (e.g. a logging
    thread's) and deadlock. Spawn starts workers from a clean interpreter,
    which also drops the GraphRAGConfig singleton's programmatically-set
    values - so propagate a picklable snapshot via the worker initializer.

    The config snapshot and logging config are captured when the pool is
    created and applied once per worker at start-up. A caller that reuses the
    pool keeps that configuration for every batch; later `GraphRAGConfig`
    changes need a new pool.

    `max_tasks_per_child` replaces a worker after that many jobs, which bounds
    how far memory held by a worker can grow over a long run. It needs Python
    3.11 or later; on 3.10 it is ignored and a worker lives as long as the pool.
    """
    config_snapshot = GraphRAGConfig.get_config_snapshot()
    logging_config = _picklable_logging_config(get_applied_logging_config())
    kwargs = {}
    if max_tasks_per_child is not None and sys.version_info >= (3, 11):
        kwargs['max_tasks_per_child'] = max_tasks_per_child
    return ProcessPoolExecutor(
        max_workers=num_workers,
        mp_context=multiprocessing.get_context('spawn'),
        initializer=_init_worker,
        initargs=(config_snapshot, logging_config),
        **kwargs,
    )

def node_batcher(
        num_batches: int, nodes: Union[Sequence[BaseNode], List[Document]]
    ) -> Generator[Union[Sequence[BaseNode], List[Document]], Any, Any]:
        num_nodes = len(nodes)
        batch_size = max(1, int(num_nodes / num_batches))
        if batch_size * num_batches < num_nodes:
             batch_size += 1
        for i in range(0, num_nodes, batch_size):
            yield nodes[i : i + batch_size]
