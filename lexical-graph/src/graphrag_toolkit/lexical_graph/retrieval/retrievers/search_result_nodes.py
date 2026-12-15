# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from typing import List, Optional

from pydantic import ValidationError

from graphrag_toolkit.lexical_graph.retrieval.model import SearchResult

MAX_ERRORS_SHOWN = 3
MAX_ERRORS_KEPT = 50
MAX_TEXT_SHOWN = 200
WHOLE_NODE = '(whole node)'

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
_FIX_HINT = 'A retriever that returns plain text must be wrapped: use ExternalRetrieverAdapter(your_retriever) from graphrag_toolkit.lexical_graph.retrieval.retrievers.'


class MalformedSearchResultNodeError(ValueError):
    """A retriever returned a node whose text is not a valid SearchResult JSON string."""

    def __init__(self, message: str, retriever_name: str, index: int, errors: List[str]):
        super().__init__(message)
        self.retriever_name = retriever_name
        self.index = index
        self.errors = errors


def _error_lines(e: ValidationError):
    """Return (first MAX_ERRORS_KEPT lines, total error count, whether the text was not JSON)."""
    # One errors() call without input: the input of an error holds node data
    lines = []
    not_json = False
    for err in e.errors(include_url=False, include_context=False, include_input=False):
        if len(lines) == MAX_ERRORS_KEPT:
            break
        path = '.'.join(str(p) for p in err['loc']) or WHOLE_NODE
        if err['type'] == 'json_invalid':
            not_json = True
            reason = 'node.text is not valid JSON'
        else:
            reason = err['msg']
        lines.append(f'{path}: {reason}')
    return lines, e.error_count(), not_json


def _raise(retriever_name: str, index: int, lines: List[str], total: int,
           snippet: Optional[str], truncated: bool, hint: bool = False, source_hint: bool = False):
    # Never chained (from None): the pydantic error text holds node values, with no size limit
    shown = '; '.join(lines[:MAX_ERRORS_SHOWN])
    more = f' (+{total - MAX_ERRORS_SHOWN} more)' if total > MAX_ERRORS_SHOWN else ''
    kept = list(lines)
    if total > len(lines):
        kept.append(f'(+{total - len(lines)} more)')
    message = [
        f"Retriever {retriever_name!r} returned a malformed node at index {index} (0-based): {shown}{more}.",
        _EXPECTED,
    ]
    if hint:
        message.append(_FIX_HINT)
    if source_hint:
        message.append(_SOURCE_HINT)
    if snippet:
        cut = '...' if truncated else ''
        message.append(f'node.text starts with: {snippet!r}{cut}')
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
        _raise(retriever_name, index, [f'{WHOLE_NODE}: node has no text (got {type(node).__name__})'], 1, None, False, hint=True)
    try:
        result = SearchResult.model_validate_json(text)
    except ValidationError as e:
        lines, total, not_json = _error_lines(e)
    else:
        lines = None
    # Only the short snippet goes to _raise, never the full node text
    snippet, truncated = text[:MAX_TEXT_SHOWN], len(text) > MAX_TEXT_SHOWN
    if lines is not None:
        # raised outside the except block so no __context__ holds the pydantic error either
        _raise(retriever_name, index, lines, total, snippet, truncated, hint=not_json)
    if require_source_object and isinstance(result.source, str):
        _raise(retriever_name, index,
               ['source: expected an object with sourceId, metadata and versioning, got a string'], 1,
               snippet, truncated, source_hint=True)
    return result
