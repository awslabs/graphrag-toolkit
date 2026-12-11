# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import pickle
from typing import Any, List, Sequence

from llama_index.core.schema import BaseNode, TransformComponent
from llama_index.core.bridge.pydantic import Field
from pydantic import ConfigDict

from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.constants import (
    EXTRACTION_STATUS_KEY,
    EXTRACTION_ERROR_KEY,
    EXTRACTION_STATUS_FAILED,
    EXTRACTION_STATUS_QUARANTINED,
)
from graphrag_toolkit.lexical_graph.indexing.extract.stages.extraction_status import error_text

logger = logging.getLogger(__name__)


class FallbackExtractionTransform(TransformComponent):
    """TransformComponent that runs a chain of transforms as a fallback chain.

    Only the nodes left failed after one stage are passed to the next. A
    node failing every stage is tagged quarantined rather than raised or
    dropped, so succeeded nodes are never held up by, or corrupted by, nodes
    that end up quarantined.

    Per-node isolation is enforced here, not assumed from the wrapped
    transform: most toolkit stages (LLMTopicExtractionStage,
    SchemaFilterStage, ...) raise outright on failure and have no
    opinion about EXTRACTION_STATUS_KEY. A transform is first tried as one
    batch call, which is the efficient path when nothing fails; if that call
    raises, the same nodes are retried one at a time so the exception is
    attributed to the actual offending node(s) rather than the whole batch.
    Every node in that batch is retried, including nodes the batch call had
    already processed, so a wrapped LLM stage is called about twice per node
    when one node in its batch fails. The failed batch call is logged at
    warning level, because it is retried rather than final.

    Failures are logged the way the retrieval post-processors log theirs
    (e.g. StatementEnhancementPostProcessor): at error level, naming the
    operation and the exception, not warning/info. A node that exhausts the
    chain carries that same degrade-on-failure outcome one step further -
    it is tagged quarantined rather than silently returned unchanged,
    because unlike a post-processor a later pipeline stage needs to be able
    to tell a quarantined node from one that simply had nothing to extract.
    """

    # Not List[TransformComponent]: a fallback target may be any plain
    # TransformComponent-shaped callable (e.g. a toolkit stage that predates
    # this contract), not necessarily a TransformComponent subclass.
    transforms: List[Any] = Field(description='Ordered fallback chain')

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def __getstate__(self):
        # llama-index silently drops an unpicklable field when sending this to a worker.
        try:
            pickle.dumps(self.transforms)
        except Exception as e:
            raise TypeError(
                f'FallbackExtractionStage: a stage in the chain cannot be sent to extraction worker processes ({e})'
            ) from e
        return super().__getstate__()

    def _run_isolated(self, transform, nodes: List[BaseNode]) -> List[BaseNode]:
        """Run transform over nodes, attributing a raised exception to the
        specific node(s) that caused it instead of the whole batch."""
        try:
            return list(transform(nodes))
        except Exception as e:
            logger.warning(f'{type(transform).__name__} failed on a batch of {len(nodes)} nodes, retrying each node: {error_text(e)}')

        processed = []
        for node in nodes:
            try:
                processed.extend(transform([node]))
            except Exception as e:
                logger.error(f'Error running {type(transform).__name__} for node {node.node_id}: {error_text(e)}')
                node.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
                node.metadata[EXTRACTION_ERROR_KEY] = error_text(e)
                processed.append(node)
        return processed

    def __call__(self, nodes: Sequence[BaseNode], **kwargs) -> Sequence[BaseNode]:
        position = {n.node_id: i for i, n in enumerate(nodes)}
        exhausted = [n for n in nodes if n.metadata.get(EXTRACTION_STATUS_KEY) == EXTRACTION_STATUS_FAILED]
        pending = [n for n in nodes if n.metadata.get(EXTRACTION_STATUS_KEY) != EXTRACTION_STATUS_FAILED]
        resolved = []

        for i, transform in enumerate(self.transforms):
            if not pending:
                break
            if i:
                for node in pending:
                    node.metadata.pop(EXTRACTION_STATUS_KEY, None)
                    node.metadata.pop(EXTRACTION_ERROR_KEY, None)
            processed = self._run_isolated(transform, pending)
            still_failed = []
            for node in processed:
                if node.metadata.get(EXTRACTION_STATUS_KEY) == EXTRACTION_STATUS_FAILED:
                    still_failed.append(node)
                else:
                    resolved.append(node)
            pending = still_failed

        exhausted.extend(pending)
        for node in exhausted:
            logger.error(f'Node {node.node_id} exhausted the fallback chain; extraction will not succeed for this document')
            node.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_QUARANTINED
            resolved.append(node)
        if exhausted:
            first_error = exhausted[0].metadata.get(EXTRACTION_ERROR_KEY) or 'unknown'
            logger.warning(
                f'FallbackExtractionStage quarantined {len(exhausted)} of {len(nodes)} nodes '
                f'(first error: {first_error.split(":", 1)[0]}). A re-run with build checkpoints skips these nodes.'
            )

        # Input order keeps a source document's chunks contiguous downstream.
        return sorted(resolved, key=lambda n: position.get(n.node_id, len(position)))


class FallbackExtractionStage(ExtractionStage):
    """Composes an ordered chain of ExtractionStages as a fallback chain.

    Stage 0 runs against every node; a node left failed after one stage is
    retried by the next, so only the failed subset moves on at each step.
    A node that fails every stage in the chain, or arrives already failed, is
    quarantined rather than blocking or corrupting the documents that
    succeeded. Nothing downstream reads the quarantined status: a quarantined
    node adds no topics unless an earlier stage already wrote them. A caller
    that needs to act on it reads EXTRACTION_STATUS_KEY. The run still
    completes, and build checkpoints mark quarantined nodes done, so a re-run
    with checkpoints does not retry them.
    """

    def __init__(self, chain: List[ExtractionStage]):
        if not chain:
            raise ValueError('FallbackExtractionStage requires at least one stage')
        self._chain = list(chain)

    def inner_stages(self) -> List[ExtractionStage]:
        return list(self._chain)

    def with_schema(self, schema) -> None:
        for stage in self._chain:
            stage.with_schema(schema)

    def input_keys(self) -> List[str]:
        return self._chain[0].input_keys()

    def output_keys(self) -> List[str]:
        keys: List[str] = []
        for stage in self._chain:
            for key in stage.output_keys():
                if key not in keys:
                    keys.append(key)
        return keys

    def as_transform(self) -> TransformComponent:
        return FallbackExtractionTransform(transforms=[stage.as_transform() for stage in self._chain])

    @property
    def stage_type(self) -> str:
        return 'fallback'
