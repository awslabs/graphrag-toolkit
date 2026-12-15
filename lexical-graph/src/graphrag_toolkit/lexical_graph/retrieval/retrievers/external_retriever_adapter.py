# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import hashlib
import logging
import math
from typing import Callable, List, Optional

from pydantic_core import PydanticSerializationError, to_json

from graphrag_toolkit.lexical_graph.retrieval.model import SearchResult, Source, Statement, Topic, Versioning

from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

logger = logging.getLogger(__name__)

TITLE_LENGTH = 80


class ExternalRetrieverAdapter(BaseRetriever):
    """
    Wraps a non-graph retriever (for example a LlamaIndex vector retriever) so that its nodes become
    SearchResult nodes, the shape CompositeTraversalBasedRetriever expects.

    Use it in the composite only, for example
    `LexicalGraphQueryEngine.for_traversal_based_search(..., retrievers=[ExternalRetrieverAdapter(r)])`.
    Each node becomes one source with one topic and one statement. A bare
    `LexicalGraphQueryEngine(retriever=adapter)` is not supported: the nodes are raw, not formatted.

    The wrapped retriever and `source_id_fn` are called from several threads, so they must be thread safe.

    Limits:
    - The toolkit does not scope the wrapped retriever by tenant or version. The caller must do it: an
      engine with a tenant id does not change what the wrapped retriever reads (the engine warns about this when
      the tenant is not the default one).
    - All node metadata is copied to the source, with no size cap, and can reach the LLM prompt. With the
      default source formatter every value is printed into the prompt and the longest becomes the source
      label. To control it, pass `source_formatter` (a ProcessorArgs setting) built with `source_info_keys([...])`
      or `source_info_template(...)` from `graphrag_toolkit.lexical_graph.retrieval.processors.format_sources`.
      `excluded_llm_metadata_keys` is not honored, because metadata filtering reads the same metadata.
    - An error from `source_id_fn` keeps the user's own exception as `__cause__`, so a traceback can show
      its text. The ValueError message itself holds only the exception type. The ValueError for non-JSON
      metadata is also raised `from` its cause; its message names the keys only.
    - Versioning: every adapter result carries default versioning (valid from -1, valid to the upper bound
      10000000000000, so it counts as current). The versioning filter keeps it for no versioning and
      `VersioningMode.CURRENT`. It drops it for `VersioningMode.PREVIOUS`, `BEFORE_TIMESTAMP` and
      `ON_OR_AFTER_TIMESTAMP`. For `VersioningMode.AT_TIMESTAMP` it keeps it only when `at_timestamp` is
      set: without `at_timestamp` the timestamp defaults to the upper bound, and the check
      `valid_to > timestamp` fails, so every adapter result is dropped.

    Args:
        retriever (BaseRetriever): The retriever to wrap (an instance, not a class).
        source_id_fn (Callable[[NodeWithScore], str]): Optional. Returns the source id of a node.
            Default: the node's ref_doc_id, else its node_id.
        max_results (int): Optional. Keep only the first max_results nodes. Instances get no
            composite weight, so this is how to cap them. Default: no cap.
    """

    def __init__(self,
                 retriever: BaseRetriever,
                 source_id_fn: Optional[Callable[[NodeWithScore], str]] = None,
                 max_results: Optional[int] = None):
        super().__init__()
        if not isinstance(retriever, BaseRetriever):
            raise TypeError(
                f'retriever must be a BaseRetriever instance, got {_describe(retriever)}'
            )
        if max_results is not None and (isinstance(max_results, bool) or not isinstance(max_results, int) or max_results < 1):
            raise ValueError(f'max_results must be None or an int greater than 0, got {max_results!r}')
        self._retriever = retriever
        self._source_id_fn = source_id_fn
        self._max_results = max_results
        self._wrapped_name = type(retriever).__name__
        self._name = f'ExternalRetrieverAdapter({self._wrapped_name})'

    def _retrieve(self, query_bundle: QueryBundle) -> List[NodeWithScore]:
        # public retrieve(): keeps the wrapped retriever's callbacks and its de-duplication
        nodes = self._retriever.retrieve(query_bundle)
        if self._max_results is not None:
            nodes = nodes[:self._max_results]

        results = []
        for index, n in enumerate(nodes):
            text = n.node.get_content()
            if not text.strip():
                logger.warning(f'{self._name}: skipped node at index {index}: empty text')
                continue
            results.append(self._to_node(n, text, index))
        return results

    def _source_id(self, n: NodeWithScore, index: int) -> str:
        if self._source_id_fn is None:
            return n.node.ref_doc_id or n.node.node_id
        try:
            source_id = self._source_id_fn(n)
        except Exception as e:
            # message holds the exception type only: str(e) may hold node data
            raise ValueError(
                f'{self._name}: source_id_fn failed on node at index {index}: {type(e).__name__}'
            ) from e
        if not isinstance(source_id, str) or not source_id:
            raise ValueError(
                f'{self._name}: source_id_fn failed on node at index {index}: '
                f'source_id_fn must return a non-empty str, got {type(source_id).__name__}'
            )
        return source_id

    def _to_node(self, n: NodeWithScore, text: str, index: int) -> NodeWithScore:
        source_id = self._source_id(n, index)
        # Always a finite float: None would crash DedupResults (it adds scores), and NaN is written as null,
        # which parses back as None and crashes it the same way
        score = float(n.score) if n.score is not None and math.isfinite(float(n.score)) else 0.0
        topic_id = hashlib.sha256(f'{source_id}:{n.node.node_id}'.encode('utf-8')).hexdigest()[:32]

        result = SearchResult(
            source=Source(sourceId=source_id, metadata=dict(n.node.metadata), versioning=Versioning()),
            topics=[Topic(
                topic=' '.join(text.split())[:TITLE_LENGTH],
                topicId=topic_id,
                statements=[Statement(statement=text, score=score, retrievers=[self._wrapped_name])]
            )],
            score=score
        )
        try:
            # same dump arguments as the built-in retrievers
            dumped = result.model_dump_json(exclude_none=True, exclude_defaults=True, indent=2)
        except PydanticSerializationError as e:
            raise ValueError(
                f'{self._name}: metadata of node at index {index} is not JSON-serializable '
                f'(keys: {_bad_keys(result.source.metadata)})'
            ) from e
        return NodeWithScore(node=TextNode(text=dumped), score=score)


def _describe(value) -> str:
    return f'class {value.__name__}' if isinstance(value, type) else f'an instance of {type(value).__name__}'


def _bad_keys(metadata: dict) -> List[str]:
    # key names only: values may be private
    bad = []
    for key, value in metadata.items():
        try:
            to_json(value)
        except PydanticSerializationError:
            bad.append(str(key))
    return bad
