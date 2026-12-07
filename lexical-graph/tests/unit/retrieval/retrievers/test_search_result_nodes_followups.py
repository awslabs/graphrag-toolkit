# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for search_result_nodes: errors read once and capped, only a short snippet is passed on."""

import json

import pytest
from llama_index.core.schema import TextNode

from graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes import (
    MAX_ERRORS_KEPT, MAX_TEXT_SHOWN, MalformedSearchResultNodeError, validate_search_result_node,
)

SECRET = 'SECRET-VALUE-0xDEADBEEF'
BAD_TOPICS = 100_000


def _validate(text):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(TextNode(text=text), 'R', 0)
    return exc.value


def test_many_errors_are_counted_but_only_a_few_are_kept():
    # Padding keeps the bad values past the 200-character snippet; each topic lacks 'topic'
    payload = {
        'source': {'sourceId': 'p' * MAX_TEXT_SHOWN, 'metadata': {}, 'versioning': {}},
        'topics': [{'topicId': SECRET} for _ in range(BAD_TOPICS)],
    }
    err = _validate(json.dumps(payload))
    message = str(err)
    assert f'(+{BAD_TOPICS - 3} more)' in message
    assert len(err.errors) == MAX_ERRORS_KEPT + 1
    assert err.errors[-1] == f'(+{BAD_TOPICS - MAX_ERRORS_KEPT} more)'
    assert SECRET not in message
    assert all(SECRET not in line for line in err.errors)


def test_not_json_still_gives_the_json_message_and_the_hint():
    err = _validate('plain text, not json')
    assert err.errors == ['(whole node): node.text is not valid JSON']
    assert 'ExternalRetrieverAdapter' in str(err)


def test_long_text_shows_only_the_snippet():
    err = _validate('x' * (MAX_TEXT_SHOWN * 10))
    assert ('x' * MAX_TEXT_SHOWN + "'...") in str(err)
    assert 'x' * (MAX_TEXT_SHOWN + 1) not in str(err)
