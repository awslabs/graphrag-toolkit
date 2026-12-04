# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for retrieval/retrievers/search_result_nodes (clear error for malformed nodes)."""

import json
import traceback
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from pydantic import ValidationError

from graphrag_toolkit.lexical_graph.retrieval.model import (
    EntityContexts, SearchResult, Source, Statement, Topic, Versioning,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    CompositeTraversalBasedRetriever,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes import (
    MalformedSearchResultNodeError, validate_search_result_node,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import (
    TraversalBasedBaseRetriever,
)
from graphrag_toolkit.lexical_graph.storage.graph.dummy_graph_store import DummyGraphStore

VALID = (
    '{"source": {"sourceId": "s1", "metadata": {}, "versioning": {}}, '
    '"topics": [{"topic": "t", "topicId": "t1", "statements": [{"statement": "hello"}]}]}'
)


def _node(text):
    return TextNode(text=text)


def _check(text, **kw):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(_node(text), 'MyRetriever', 0, **kw)
    return exc.value


def _lines(err):
    return str(err).split('\n')


def test_valid_minimal_example_returns_search_result():
    result = validate_search_result_node(_node(VALID), 'MyRetriever', 0)
    assert isinstance(result, SearchResult)
    assert result.source.sourceId == 's1'
    # same text as the real models give
    built = SearchResult(
        source=Source(sourceId='s1', versioning=Versioning()),
        topics=[Topic(topic='t', topicId='t1', statements=[Statement(statement='hello')])],
    )
    assert result == built


def test_plain_text_names_retriever_index_fix_and_text():
    err = _check('hello')
    lines = _lines(err)
    assert "Retriever 'MyRetriever' returned a malformed node at index 0 (0-based)" in lines[0]
    assert '(whole node): node.text is not valid JSON' in lines[0]
    assert 'ExternalRetrieverAdapter' in lines[2]
    assert lines[3] == "node.text starts with: 'hello'"
    assert (err.retriever_name, err.index) == ('MyRetriever', 0)


def test_invalid_json():
    err = _check('{"source": ')
    assert 'node.text is not valid JSON' in str(err)


def test_empty_text_has_no_snippet_line():
    err = _check('')
    assert 'node.text is not valid JSON' in str(err)
    assert 'node.text starts with' not in str(err)


@pytest.mark.parametrize('text', ['[1, 2]', 'null'])
def test_json_that_is_not_an_object(text):
    assert '(whole node): Input should be an object' in str(_check(text))


def test_empty_object_reports_missing_source():
    assert 'source: Field required' in str(_check('{}'))


def test_missing_versioning_names_the_path():
    text = '{"source": {"sourceId": "s1", "metadata": {}}, "topics": []}'
    msg = str(_check(text))
    assert 'source.Source.versioning: Field required' in msg


@pytest.mark.parametrize('text, path', [
    ('{"source": {"sourceId": "s", "versioning": {}}, "topics": "x"}', 'topics: Input should be a valid array'),
    ('{"source": {"sourceId": "s", "versioning": {}}, "score": "0.5"}', 'score: Input should be a valid number'),
    ('{"source": {"sourceId": "s", "versioning": {}}, "topics": [{"topic": "t", "topicId": "i", '
     '"statements": [{"statement": 5}]}]}', 'topics.0.statements.0'),
])
def test_wrong_types_name_the_field_path(text, path):
    assert path in _lines(_check(text))[0]


def test_string_source_accepted_by_default_rejected_when_required():
    text = '{"source": "doc1", "topics": []}'
    assert validate_search_result_node(_node(text), 'R', 0).source == 'doc1'
    err = _check(text, require_source_object=True)
    assert 'source: expected an object with sourceId, metadata and versioning, got a string' in str(err)


def test_extra_fields_still_accepted():
    text = ('{"extra": 1, "source": {"sourceId": "s", "versioning": {}}, '
            '"topics": [{"topic": "t", "topicId": "i", "bogus": 1}]}')
    assert isinstance(validate_search_result_node(_node(text), 'R', 0), SearchResult)


def test_many_errors_show_three_and_a_count():
    text = ('{"source": {"sourceId": 1, "metadata": 2, "versioning": {"valid_from": "a", "valid_to": "b", '
            '"extract_timestamp": "c", "build_timestamp": "d"}}}')
    with pytest.raises(ValidationError) as raw:
        SearchResult.model_validate_json(text)
    total = len(raw.value.errors())
    assert total > 3
    err = _check(text)
    assert len(err.errors) == total
    assert f'(+{total - 3} more)' in _lines(err)[0]
    assert _lines(err)[0].count(': ') >= 3


def test_error_is_value_error_and_does_not_chain_the_pydantic_error():
    err = _check('hello')
    assert isinstance(err, ValueError)
    assert err.__cause__ is None
    assert err.__suppress_context__ is True
    assert err.__context__ is None


def test_secret_after_char_200_is_nowhere_in_the_error():
    secret = 'SECRET-AFTER-200'
    text = ('{"source": {"sourceId": "s", "versioning": {}}, "topics": [], "pad": "' + 'x' * 300
            + '", "score": "' + secret + '"}')
    assert text.index(secret) > 200
    err = _check(text)
    shown = [str(err), repr(err.args), repr(err.errors), ''.join(traceback.format_exception(err))]
    assert 'score: Input should be a valid number' in str(err)
    for blob in shown:
        assert secret not in blob


def test_long_text_is_cut_at_200_characters():
    msg = str(_check('A' * 5000))
    assert 'A' * 200 in msg
    assert 'A' * 201 not in msg
    assert msg.endswith("'...")


def test_bad_values_are_not_copied_into_the_message():
    text = '{"source": {"sourceId": "SECRET-123", "metadata": {}, "versioning": {"valid_to": "SECRET-456"}}}'
    err = _check(text)
    first = _lines(err)[0]
    assert 'valid_to' in first
    assert 'SECRET' not in first and 'input_value' not in first
    assert 'SECRET' not in repr(err.errors)


def test_unicode_text_is_cut_by_characters():
    msg = str(_check('é' * 300))
    assert 'é' * 200 in msg
    assert 'é' * 201 not in msg


@pytest.mark.parametrize('node', [SimpleNamespace(text=None), SimpleNamespace(), SimpleNamespace(text=5)])
def test_node_without_text(node):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(node, 'R', 3)
    assert 'node has no text' in str(exc.value)
    assert 'index 3' in str(exc.value)
    assert 'node.text starts with' not in str(exc.value)


def test_errors_list_is_capped_at_50_plus_a_count_line():
    topics = ','.join(['5'] * 20000)
    err = _check('{"source": {"sourceId": "s", "versioning": {}}, "topics": [' + topics + ']}')
    assert len(err.errors) <= 51
    assert err.errors[-1].startswith('(+') and err.errors[-1].endswith(' more)')
    assert len(str(err)) < 1500


def test_adapter_hint_only_for_not_json_or_no_text():
    assert 'ExternalRetrieverAdapter' in str(_check('hello'))
    assert 'ExternalRetrieverAdapter' in str(_check(''))
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(SimpleNamespace(text=None), 'R', 0)
    assert 'ExternalRetrieverAdapter' in str(exc.value)
    wrong_field = '{"source": {"sourceId": "s", "versioning": {}}, "score": "0.5"}'
    assert 'ExternalRetrieverAdapter' not in str(_check(wrong_field))
    assert 'ExternalRetrieverAdapter' not in str(_check('[1, 2]'))


def test_retriever_name_is_quoted_so_a_newline_cannot_split_line_1():
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(_node('hello'), 'Evil\nInjected line', 0)
    first = str(exc.value).split('\n')[0]
    assert "'Evil\\nInjected line'" in first


# ---- through the composite ----

class _Named(TraversalBasedBaseRetriever):
    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError


class GoodRetriever(_Named):
    pass


class BadRetriever(_Named):
    pass


def _sub(cls, texts):
    # real named subclass, retrieve() is mocked on the instance
    sub = cls.__new__(cls)
    sub.retrieve = MagicMock(return_value=[NodeWithScore(node=_node(t), score=1.0) for t in texts])
    return sub


def _composite(subs, **kw):
    with patch('graphrag_toolkit.lexical_graph.retrieval.retrievers.'
               'composite_traversal_based_retriever.QueryDecomposition'):
        return CompositeTraversalBasedRetriever(
            MagicMock(spec=DummyGraphStore), MagicMock(), retrievers=subs, **kw)


def test_composite_plain_text_names_the_sub_retriever():
    comp = _composite([_sub(BadRetriever, ['hello'])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        comp._get_search_results_for_query(QueryBundle('q'))
    assert "Retriever 'BadRetriever'" in str(exc.value)
    assert 'index 0' in str(exc.value)


def test_composite_index_is_position_inside_that_retriever():
    comp = _composite([_sub(GoodRetriever, [VALID, 'bad', VALID])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        comp._get_search_results_for_query(QueryBundle('q'))
    assert exc.value.index == 1
    comp = _composite([_sub(GoodRetriever, [VALID, VALID, VALID]), _sub(BadRetriever, [VALID, 'bad'])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        comp._get_search_results_for_query(QueryBundle('q'))
    assert (exc.value.retriever_name, exc.value.index) == ('BadRetriever', 1)


def test_composite_parallel_error_names_the_bad_retriever_every_time():
    for _ in range(20):
        comp = _composite([_sub(GoodRetriever, [VALID]), _sub(BadRetriever, ['bad'])], num_workers=2)
        with pytest.raises(MalformedSearchResultNodeError) as exc:
            comp._get_search_results_for_query(QueryBundle('q'))
        assert exc.value.retriever_name == 'BadRetriever'


def test_composite_keeps_result_order():
    a = VALID.replace('"s1"', '"a"')
    b = VALID.replace('"s1"', '"b"')
    comp = _composite([_sub(GoodRetriever, [a]), _sub(BadRetriever, [b])], num_workers=2)
    ids = [r.source.sourceId for r in comp._get_search_results_for_query(QueryBundle('q')).results]
    assert ids == ['a', 'b']


def test_composite_string_source_raises_new_error_not_attribute_error():
    comp = _composite([_sub(BadRetriever, ['{"source": "doc1", "topics": []}'])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        comp._get_search_results_for_query(QueryBundle('q'))
    assert 'got a string' in str(exc.value)


# ---- real built-in output (_retrieve of a TraversalBasedBaseRetriever) ----

class RealOutputRetriever(_Named):
    def do_graph_search(self, query_bundle, start_node_ids):
        from graphrag_toolkit.lexical_graph.retrieval.model import SearchResultCollection, Chunk
        result = SearchResult(
            source=Source(sourceId='s1', metadata={'k': 'v'}, versioning=Versioning()),
            topics=[Topic(topic='t', topicId='t1', chunks=[Chunk(chunkId='c1')],
                          statements=[Statement(statementId='st1', statement='hello', chunkId='c1', score=0.5)])],
            score=0.5,
        )
        return SearchResultCollection(results=[result], entity_contexts=self.entity_contexts)


def _real_output(**kw):
    # keywords already set: skips the keyword/entity lookup in _init (needs the graph and an LLM)
    r = RealOutputRetriever(MagicMock(spec=DummyGraphStore), MagicMock(),
                            entity_contexts=EntityContexts(keywords=['k']), **kw)
    return r.retrieve(QueryBundle('q'))


def test_real_raw_output_passes_through_the_composite():
    nodes = _real_output(processors=[], formatting_processors=[])
    sub = _sub(RealOutputRetriever, [])
    sub.retrieve = MagicMock(return_value=nodes)
    result = _composite([sub])._get_search_results_for_query(QueryBundle('q')).results
    assert result == [SearchResult.model_validate_json(nodes[0].node.text)]
    assert isinstance(result[0].source, Source)


def test_real_default_formatted_output_has_string_source():
    nodes = _real_output(processors=[])
    text = nodes[0].node.text
    assert isinstance(json.loads(text)['source'], str)
    assert isinstance(validate_search_result_node(nodes[0].node, 'R', 0), SearchResult)
    with pytest.raises(MalformedSearchResultNodeError):
        validate_search_result_node(nodes[0].node, 'R', 0, require_source_object=True)
