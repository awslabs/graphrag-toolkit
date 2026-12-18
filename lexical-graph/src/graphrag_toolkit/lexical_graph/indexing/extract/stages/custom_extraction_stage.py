# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import pickle
from typing import Any, Callable, Dict, List, Optional, Sequence

from llama_index.core.schema import BaseNode, TransformComponent
from llama_index.core.bridge.pydantic import Field
from pydantic import ConfigDict

from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.constants import (
    EXTRACTION_STATUS_KEY,
    EXTRACTION_ERROR_KEY,
    EXTRACTION_STATUS_FAILED,
    TOPICS_KEY,
)
from graphrag_toolkit.lexical_graph.indexing.extract.stages.extraction_status import ExtractorResultError, error_text
from graphrag_toolkit.lexical_graph.indexing.model import TopicCollection

logger = logging.getLogger(__name__)

ExtractorFn = Callable[[BaseNode], Dict[str, Any]]


class CustomExtractionTransform(TransformComponent):
    """TransformComponent that delegates per-node extraction to a user callable.

    A node is the atomic unit of success/failure: an exception from
    extractor_fn is caught and recorded on that node's metadata rather than
    raised, so one bad document never aborts the rest of the batch - the
    same per-item degradation the retrieval post-processors use (e.g.
    StatementEnhancementPostProcessor.enhance_statement), logged the same
    way: at error level, naming the operation and the exception.
    """

    extractor_fn: ExtractorFn = Field(description='User-supplied per-node extraction callable')
    name: str = Field(default='CustomExtractionStage', description='Stage name, used in log messages')
    output_keys: List[str] = Field(default_factory=list, description='Metadata keys the extractor may write')

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def __getstate__(self):
        # llama-index silently drops an unpicklable field when sending this to a worker.
        try:
            pickle.dumps(self.extractor_fn)
        except Exception as e:
            raise TypeError(
                f'{self.name}: extractor_fn cannot be sent to extraction worker processes ({e}). '
                'Define it in an importable module (not a notebook cell or lambda), or set GraphRAGConfig.extraction_num_workers = 1.'
            ) from e
        return super().__getstate__()

    def _checked(self, result) -> Dict[str, Any]:
        """The extractor's result, which must be a dict whose keys are all in output_keys and whose topics value is a valid TopicCollection."""
        if result is None:
            return {}
        if not isinstance(result, dict):
            raise ExtractorResultError(f'{self.name}: extractor_fn must return a dict, got {type(result).__name__}')
        undeclared = set(result) - set(self.output_keys)
        if undeclared:
            raise ExtractorResultError(f'{self.name}: extractor_fn returned {len(undeclared)} key(s) not in output_keys {self.output_keys}')
        if TOPICS_KEY in result:
            result = {**result, TOPICS_KEY: TopicCollection.model_validate(result[TOPICS_KEY]).model_dump()}
        return result

    def __call__(self, nodes: Sequence[BaseNode], **kwargs) -> Sequence[BaseNode]:
        for node in nodes:
            try:
                node.metadata.update(self._checked(self.extractor_fn(node)))
            except Exception as e:
                logger.error(f'Error running {self.name} for node {node.node_id}: {error_text(e)}')
                node.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
                node.metadata[EXTRACTION_ERROR_KEY] = error_text(e)
        return nodes


class CustomExtractionStage(ExtractionStage):
    """Stage that wraps a user-provided extraction callable.

    Enables customer-provided extraction logic (an in-house NER service, a
    deterministic rule-based extractor, a remote endpoint wrapped by the
    caller) to participate in the composable pipeline without forking the
    toolkit. The same stage serves both a single-node "real-time" call and a
    many-node "batch" call, since TransformComponent.__call__ already takes
    a sequence of nodes and per-node failure isolation holds either way.
    """

    def __init__(
        self,
        extractor_fn: ExtractorFn,
        input_keys: Optional[List[str]] = None,
        output_keys: Optional[List[str]] = None,
        name: str = 'CustomExtractionStage',
    ):
        self._extractor_fn = extractor_fn
        self._input_keys = list(input_keys or [])
        self._output_keys = list(output_keys or [])
        self._name = name

    def input_keys(self) -> List[str]:
        return list(self._input_keys)

    def output_keys(self) -> List[str]:
        return list(self._output_keys)

    def as_transform(self) -> TransformComponent:
        return CustomExtractionTransform(extractor_fn=self._extractor_fn, name=self._name, output_keys=self._output_keys)

    @property
    def stage_type(self) -> str:
        return 'custom'
