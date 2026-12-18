# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
from typing import List

from pydantic import ValidationError

from graphrag_toolkit.lexical_graph.retrieval.model import SearchResult

MAX_ERRORS_SHOWN = 3
MAX_ERRORS_KEPT = 50
MAX_TEXT_LOGGED = 200
WHOLE_NODE = '(whole node)'

logger = logging.getLogger(__name__)

_EXPECTED = (
    'Expected node.text to be JSON for a lexical-graph SearchResult, for example '
    '{"source": {"sourceId": "...", "metadata": {}, "versioning": {}}, '
    '"topics": [{"topic": "...", "topicId": "...", "statements": [{"statement": "..."}]}]}.'
)
_SOURCE_HINT = (
    "A node's source must be an object ({\"sourceId\": ..., \"metadata\": {}, \"versioning\": {}}), not a string: "
    'a string source is rejected in every composite. '
    'Change the retriever to return a source object. '
    'If this is a built-in retriever passed as an instance, build it with `formatting_processors=[]`, '
    'or pass the class instead.'
)
# The adapter does not exist yet: reword this line when it is added
_FIX_HINT = 'A retriever that returns plain text needs the ExternalRetrieverAdapter wrapper (planned; not available yet).'


class MalformedSearchResultNodeError(ValueError):
    """A retriever returned a node whose text is not a valid SearchResult JSON string."""

    def __init__(self, message: str, retriever_name: str, index: int, errors: List[str]):
        super().__init__(message)
        self.retriever_name = retriever_name
        self.index = index
        self.errors = errors


def _error_lines(e: ValidationError) -> List[str]:
    # Read only loc and msg: the 'input' field of an error holds node data
    lines = []
    for err in e.errors():
        path = '.'.join(str(p) for p in err['loc']) or WHOLE_NODE
        reason = 'node.text is not valid JSON' if err['type'] == 'json_invalid' else err['msg']
        lines.append(f'{path}: {reason}')
    return lines


def _raise(retriever_name: str, index: int, lines: List[str], text, hint: bool = False, source_hint: bool = False):
    # Never chained (from None): the pydantic error text holds node values, with no size limit
    shown = '; '.join(lines[:MAX_ERRORS_SHOWN])
    more = f' (+{len(lines) - MAX_ERRORS_SHOWN} more)' if len(lines) > MAX_ERRORS_SHOWN else ''
    kept = lines[:MAX_ERRORS_KEPT]
    if len(lines) > MAX_ERRORS_KEPT:
        kept.append(f'(+{len(lines) - MAX_ERRORS_KEPT} more)')
    message = [
        f"Retriever {retriever_name!r} returned a malformed node at index {index} (0-based): {shown}{more}.",
        _EXPECTED,
    ]
    if hint:
        message.append(_FIX_HINT)
    if source_hint:
        message.append(_SOURCE_HINT)
    # The message holds only shape information (field paths, type names, counts), never node data:
    # exceptions are logged, printed and sent on by callers whatever the log level is.
    if text and logger.isEnabledFor(logging.DEBUG):
        cut = '...' if len(text) > MAX_TEXT_LOGGED else ''
        logger.debug('Malformed node from retriever %r at index %d: node.text starts with %r%s',
                     retriever_name, index, text[:MAX_TEXT_LOGGED], cut)
    raise MalformedSearchResultNodeError('\n'.join(message), retriever_name, index, kept) from None


def validate_search_result_node(node, retriever_name: str, index: int,
                                require_source_object: bool = False) -> SearchResult:
    """Parse node.text as a SearchResult, or raise MalformedSearchResultNodeError.

    index is the 0-based position in the list returned by that one retriever.
    require_source_object rejects a plain string source (valid for the model, but
    FilterByMetadata needs a Source object).
    """
    text = getattr(node, 'text', None)
    if not isinstance(text, str):
        _raise(retriever_name, index, [f'{WHOLE_NODE}: node has no text (got {type(node).__name__})'], None, hint=True)
    try:
        result = SearchResult.model_validate_json(text)
    except ValidationError as e:
        lines = _error_lines(e)
        not_json = any(err['type'] == 'json_invalid' for err in e.errors())
    else:
        lines = None
    if lines is not None:
        # raised outside the except block so no __context__ holds the pydantic error either
        _raise(retriever_name, index, lines, text, hint=not_json)
    if require_source_object and isinstance(result.source, str):
        _raise(retriever_name, index,
               ['source: expected an object with sourceId, metadata and versioning, got a string'], text, source_hint=True)
    return result
