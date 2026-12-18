# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for retrieval/retrievers/search_result_nodes: the clear error for malformed retriever nodes.

Covers the message, odd inputs, size limits, no node data in the error, the debug log, no chaining,
position and retriever name through the composite, parallel retrievers and the real output of the built-ins.
"""

import json
import logging
import traceback
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode
from pydantic import ValidationError

from graphrag_toolkit.lexical_graph.retrieval.model import (
    Chunk, EntityContexts, SearchResult, SearchResultCollection, Source, Statement, Topic, Versioning,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers import (
    ChunkBasedSearch, ChunkBasedSemanticSearch, EntityBasedSearch, EntityContextSearch,
    EntityNetworkSearch, TopicBasedSearch, TopicBeamSearch,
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
HEAD = '{"source": {"sourceId": "s", "metadata": {}, "versioning": {}}, "topics": ['


def _node(text):
    return TextNode(text=text)


def _check(text, **kw):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(_node(text), 'MyRetriever', 0, **kw)
    return exc.value


def _lines(err):
    return str(err).split('\n')


def _leaks(err, secret):
    shown = [str(err), repr(err.args), repr(err.errors), ''.join(traceback.format_exception(err))]
    return any(secret in blob for blob in shown)


# ---- the message ----

def test_valid_minimal_example_returns_search_result():
    result = validate_search_result_node(_node(VALID), 'MyRetriever', 0)
    assert isinstance(result, SearchResult)
    built = SearchResult(
        source=Source(sourceId='s1', versioning=Versioning()),
        topics=[Topic(topic='t', topicId='t1', statements=[Statement(statement='hello')])],
    )
    assert result == built


def test_plain_text_names_retriever_index_and_fix():
    err = _check('hello')
    lines = _lines(err)
    assert "Retriever 'MyRetriever' returned a malformed node at index 0 (0-based)" in lines[0]
    assert '(whole node): node.text is not valid JSON' in lines[0]
    assert 'Expected node.text to be JSON for a lexical-graph SearchResult' in lines[1]
    assert 'ExternalRetrieverAdapter' in lines[2]
    assert len(lines) == 3
    assert 'hello' not in str(err)
    assert isinstance(err, ValueError)
    assert (err.retriever_name, err.index) == ('MyRetriever', 0)


def test_invalid_json():
    assert 'node.text is not valid JSON' in str(_check('{"source": '))


@pytest.mark.parametrize('text', ['[1, 2]', 'null'])
def test_json_that_is_not_an_object(text):
    assert '(whole node): Input should be an object' in str(_check(text))


def test_empty_object_reports_missing_source():
    assert 'source: Field required' in str(_check('{}'))


def test_missing_versioning_names_the_path():
    text = '{"source": {"sourceId": "s1", "metadata": {}}, "topics": []}'
    assert 'source.Source.versioning: Field required' in str(_check(text))


@pytest.mark.parametrize('text, path', [
    ('{"source": {"sourceId": "s", "versioning": {}}, "topics": "x"}', 'topics: Input should be a valid array'),
    ('{"source": {"sourceId": "s", "versioning": {}}, "score": "0.5"}', 'score: Input should be a valid number'),
    ('{"source": {"sourceId": "s", "versioning": {}}, "topics": [{"topic": "t", "topicId": "i", '
     '"statements": [{"statement": 5}]}]}', 'topics.0.statements.0'),
    (HEAD + '{"topic": "t", "topicId": "i", "statements": []}, {"topic": 5, "topicId": "i", "statements": []}]}',
     'topics.1.topic'),
    (HEAD + '{"topicId": "i", "statements": []}]}', 'topics.0.topic: Field required'),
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


def test_errors_list_is_capped_at_50_plus_a_count_line():
    topics = ','.join(['5'] * 20000)
    err = _check('{"source": {"sourceId": "s", "versioning": {}}, "topics": [' + topics + ']}')
    assert len(err.errors) == 51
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
    assert "'Evil\\nInjected line'" in str(exc.value).split('\n')[0]


# ---- odd inputs ----

@pytest.mark.parametrize('text', [
    'héllo wörld', '日本語のテキスト', '😀' * 10, 'مرحبا', 'a\u0000b', 'tab\tnew\nline',
])
def test_unicode_and_control_text_gives_the_clear_error(text):
    err = _check(text)
    assert 'node.text is not valid JSON' in str(err)
    assert text not in str(err)


def test_lone_surrogate_gives_the_clear_error_not_a_crash():
    assert "Retriever 'MyRetriever'" in str(_check('\ud800'))


def test_valid_unicode_json_passes():
    text = VALID.replace('hello', '日本語 😀 é')
    assert validate_search_result_node(_node(text), 'R', 0).topics[0].statements[0].statement == '日本語 😀 é'


def test_deeply_nested_json_does_not_crash():
    err = _check('[' * 200000)
    assert 'node.text is not valid JSON' in str(err)
    assert len(str(err)) < 2000


@pytest.mark.parametrize('node', [
    SimpleNamespace(text=None), SimpleNamespace(), SimpleNamespace(text=5),
    SimpleNamespace(text=b'{}'), SimpleNamespace(text=['a']), None,
])
def test_node_without_text(node):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(node, 'R', 3)
    assert 'node has no text' in str(exc.value)
    assert 'index 3' in str(exc.value)


def test_only_validation_errors_are_wrapped():
    with patch.object(SearchResult, 'model_validate_json', side_effect=RuntimeError('boom')):
        with pytest.raises(RuntimeError, match='boom'):
            validate_search_result_node(_node(VALID), 'R', 0)
    with patch.object(SearchResult, 'model_validate_json', side_effect=ValueError('plain')):
        with pytest.raises(ValueError) as exc:
            validate_search_result_node(_node(VALID), 'R', 0)
    assert not isinstance(exc.value, MalformedSearchResultNodeError)


def test_error_raised_while_reading_text_is_not_hidden():
    class Boom:
        @property
        def text(self):
            raise RuntimeError('cannot read text')

    with pytest.raises(RuntimeError, match='cannot read text'):
        validate_search_result_node(Boom(), 'R', 0)


# ---- no node data in the error, node text in the debug log ----

LOGGER = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes'
SENTINELS = ('SENTINEL-TEXT', 'SENTINEL-SRC', 'SENTINEL-META', 'SENTINEL-TOPIC', 'SENTINEL-STMT', 'SENTINEL-EXTRA')
LEAKY_TEXTS = [
    'SENTINEL-TEXT SENTINEL-SRC SENTINEL-META SENTINEL-TOPIC SENTINEL-STMT SENTINEL-EXTRA',
    '{"source": {"sourceId": "SENTINEL-SRC", "metadata": {"SENTINEL-META": "SENTINEL-META"}, "versioning": {"valid_to": "SENTINEL-EXTRA"}}}',
    '{"source": {"sourceId": "SENTINEL-SRC", "metadata": {"k": "SENTINEL-META"}, "versioning": {}}, '
    '"topics": [{"topic": "SENTINEL-TOPIC", "topicId": "i", "statements": [{"statement": "SENTINEL-STMT", "score": "x"}]}], '
    '"SENTINEL-EXTRA": "SENTINEL-EXTRA"}',
    '{"source": {"sourceId": "SENTINEL-SRC", "metadata": {}, "versioning": {}}, "topics": [{"topic": "SENTINEL-TOPIC", '
    '"statements": [{"statement": 5, "details": "SENTINEL-STMT"}]}]}',
]


@pytest.mark.parametrize('level', [logging.INFO, logging.DEBUG])
@pytest.mark.parametrize('text', LEAKY_TEXTS)
def test_error_holds_no_node_data_at_any_log_level(text, level, caplog):
    with caplog.at_level(level, logger=LOGGER):
        err = _check(text)
    for sentinel in SENTINELS:
        assert not _leaks(err, sentinel)


def test_string_source_error_holds_no_source_id():
    node = _node('{"source": "SENTINEL-SRC", "topics": [{"topic": "SENTINEL-TOPIC", "topicId": "i", "statements": []}]}')
    validate_search_result_node(node, 'R', 0)
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(node, 'R', 0, require_source_object=True)
    assert not _leaks(exc.value, 'SENTINEL')


def test_text_is_logged_at_debug_only(caplog):
    with caplog.at_level(logging.INFO, logger=LOGGER):
        _check('SENTINEL-TEXT')
    assert caplog.records == []
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        err = _check('SENTINEL-TEXT')
    assert [r.levelno for r in caplog.records] == [logging.DEBUG]
    message = caplog.records[0].getMessage()
    assert "'MyRetriever'" in message and 'index 0' in message and "'SENTINEL-TEXT'" in message
    assert 'SENTINEL-TEXT' not in str(err)


@pytest.mark.parametrize('text, cut', [
    *[(char * 5000, True) for char in ['A', 'é', '😀', '\n', '"', '\\']],
    ('{' + 'x' * 199, False),
    ('{' + 'x' * 200, True),
])
def test_debug_log_shows_at_most_200_characters_and_marks_a_cut(text, cut, caplog):
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        _check(text)
    message = caplog.records[0].getMessage()
    assert repr(text[:200]) in message
    assert message.endswith('...') is cut


def test_nothing_is_logged_for_empty_text_or_a_node_without_text(caplog):
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        _check('')
        with pytest.raises(MalformedSearchResultNodeError):
            validate_search_result_node(SimpleNamespace(text=None), 'R', 0)
    assert caplog.records == []


# ---- no chaining ----

def test_error_does_not_chain_the_pydantic_error():
    err = _check('hello')
    assert err.__cause__ is None
    assert err.__suppress_context__ is True
    assert err.__context__ is None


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


class ThirdRetriever(_Named):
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


def _run(comp):
    return comp._get_search_results_for_query(QueryBundle('q'))


@pytest.mark.parametrize('specs, name, index', [
    ([(BadRetriever, ['hello'])], 'BadRetriever', 0),
    ([(GoodRetriever, [VALID, 'bad', VALID])], 'GoodRetriever', 1),
    ([(GoodRetriever, [VALID] * 3), (BadRetriever, [VALID, 'bad'])], 'BadRetriever', 1),
    *[([(BadRetriever, ['not json' if i == pos else VALID for i in range(100)])], 'BadRetriever', pos)
      for pos in (0, 1, 99)],
])
def test_composite_names_the_sub_retriever_and_the_position_inside_it(specs, name, index):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([_sub(cls, texts) for cls, texts in specs]))
    assert (exc.value.retriever_name, exc.value.index) == (name, index)
    assert f'Retriever {name!r}' in str(exc.value)
    assert f'index {index} ' in str(exc.value)


@pytest.mark.parametrize('bad_slot', [0, 1, 2])
def test_composite_parallel_retrievers_name_the_bad_one_in_every_slot(bad_slot):
    classes = [GoodRetriever, BadRetriever, ThirdRetriever]
    for _ in range(10):
        subs = [_sub(c, ['plain text'] if i == bad_slot else [VALID] * 3) for i, c in enumerate(classes)]
        with pytest.raises(MalformedSearchResultNodeError) as exc:
            _run(_composite(subs, num_workers=3))
        assert exc.value.retriever_name == classes[bad_slot].__name__


def test_composite_two_bad_retrievers_report_the_first_in_retriever_order():
    subs = [_sub(GoodRetriever, [VALID]), _sub(BadRetriever, ['bad']), _sub(ThirdRetriever, [VALID, 'bad'])]
    for _ in range(10):
        with pytest.raises(MalformedSearchResultNodeError) as exc:
            _run(_composite(subs, num_workers=3))
        assert (exc.value.retriever_name, exc.value.index) == ('BadRetriever', 0)


def test_composite_keeps_result_order():
    a = VALID.replace('"s1"', '"a"')
    b = VALID.replace('"s1"', '"b"')
    comp = _composite([_sub(GoodRetriever, [a]), _sub(BadRetriever, [b])], num_workers=2)
    assert [r.source.sourceId for r in _run(comp).results] == ['a', 'b']


def test_composite_empty_retriever_among_good_ones_is_fine():
    comp = _composite([_sub(GoodRetriever, []), _sub(BadRetriever, [VALID])])
    assert len(_run(comp).results) == 1


def test_composite_does_not_turn_a_retriever_failure_into_the_node_error():
    sub = _sub(GoodRetriever, [])
    sub.retrieve = MagicMock(side_effect=RuntimeError('graph is down'))
    with pytest.raises(RuntimeError, match='graph is down'):
        _run(_composite([sub]))


@pytest.mark.parametrize('kw', [{}, {'processors': []}])
def test_composite_string_source_raises_the_node_error_with_both_hints(kw):
    comp = _composite([_sub(BadRetriever, ['{"source": "doc1", "topics": []}'])], **kw)
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(comp)
    msg = str(exc.value)
    assert "Retriever 'BadRetriever'" in msg
    assert 'got a string' in msg
    assert 'must be an object' in msg and 'not a string' in msg
    assert 'rejected in every composite' in msg
    assert 'Change the retriever to return a source object' in msg
    assert 'built-in retriever passed as an instance' in msg
    assert 'formatting_processors=[]' in msg and 'pass the class instead' in msg


@pytest.mark.parametrize('item, got', [
    ('plain string', 'str'), ({'text': 'x'}, 'dict'), (None, 'NoneType'), (SimpleNamespace(node=None), 'NoneType'),
])
def test_composite_item_that_is_not_a_node_with_score_raises_the_node_error(item, got):
    sub = _sub(BadRetriever, [VALID])
    sub.retrieve = MagicMock(return_value=[NodeWithScore(node=_node(VALID), score=1.0), item])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([sub]))
    assert (exc.value.retriever_name, exc.value.index) == ('BadRetriever', 1)
    assert "Retriever 'BadRetriever'" in str(exc.value)
    assert f'node has no text (got {got})' in str(exc.value)


# ---- real built-in output (retrieve() of each built-in retriever) ----

BUILT_INS = [ChunkBasedSearch, ChunkBasedSemanticSearch, EntityBasedSearch, EntityContextSearch,
             EntityNetworkSearch, TopicBasedSearch, TopicBeamSearch]


def _builtin(cls, **kw):
    """A real built-in whose graph search returns real result objects; returns (retriever, nodes)."""
    collection = SearchResultCollection(results=[
        SearchResult(
            source=Source(sourceId=f'src-{cls.__name__}', metadata={'author': 'a', 'year': 2024},
                          versioning=Versioning(valid_from=1700000000000, valid_to=1800000000000)),
            topics=[Topic(topic='Topic é', topicId='tp1', chunks=[Chunk(chunkId='c1', value='chunk text')],
                          statements=[Statement(statementId='st1', statement='A statement.',
                                                chunkId='c1', score=0.75)])],
            score=0.9),
        SearchResult(source=Source(sourceId='src2', metadata={}, versioning=Versioning()), topics=[], score=0.1),
    ], entity_contexts=EntityContexts(keywords=['k']))
    with patch('graphrag_toolkit.lexical_graph.retrieval.retrievers.'
               'traversal_based_base_retriever.ChunkStoreFactory'):
        retriever = cls(MagicMock(spec=DummyGraphStore), MagicMock(),
                        entity_contexts=EntityContexts(keywords=['k']), **kw)
    with patch.object(cls, '_init'), patch.object(cls, 'get_start_node_ids', return_value=['n1']), \
            patch.object(cls, 'do_graph_search', return_value=collection):
        return retriever, retriever.retrieve(QueryBundle('q'))


@pytest.mark.parametrize('cls', BUILT_INS, ids=lambda c: c.__name__)
def test_builtin_raw_output_equals_the_plain_parse_alone_and_through_the_composite(cls):
    retriever, nodes = _builtin(cls, processors=[], formatting_processors=[])
    assert len(nodes) == 2
    for i, n in enumerate(nodes):
        checked = validate_search_result_node(n.node, cls.__name__, i, require_source_object=True)
        assert checked == SearchResult.model_validate_json(n.node.text)
        assert isinstance(checked.source, Source)
    retriever.retrieve = MagicMock(return_value=nodes)
    results = _run(_composite([retriever])).results
    assert [r.source.sourceId for r in results] == [f'src-{cls.__name__}', 'src2']


def test_corrupted_builtin_node_names_the_builtin_and_position():
    retriever, nodes = _builtin(TopicBasedSearch, processors=[], formatting_processors=[])
    nodes[1] = NodeWithScore(node=_node('{"source": {"sourceId": "s"}, "topics": []}'), score=0.1)
    retriever.retrieve = MagicMock(return_value=nodes)
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([_sub(GoodRetriever, [VALID]), retriever]))
    assert (exc.value.retriever_name, exc.value.index) == ('TopicBasedSearch', 1)
    assert 'source.Source.versioning: Field required' in str(exc.value)


def test_builtin_default_formatted_output_has_string_source():
    _, nodes = _builtin(ChunkBasedSearch, processors=[])
    assert isinstance(json.loads(nodes[0].node.text)['source'], str)
    assert isinstance(validate_search_result_node(nodes[0].node, 'R', 0), SearchResult)
    with pytest.raises(MalformedSearchResultNodeError):
        validate_search_result_node(nodes[0].node, 'R', 0, require_source_object=True)


def test_composite_builtin_instance_with_default_formatting_gets_the_instance_hint():
    # an instance keeps the default formatting processors, so its source is already a string
    instance, nodes = _builtin(ChunkBasedSearch, processors=[])
    instance.retrieve = MagicMock(return_value=nodes)
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([instance]))
    msg = str(exc.value)
    assert (exc.value.retriever_name, exc.value.index) == ('ChunkBasedSearch', 0)
    assert 'got a string' in msg
    assert 'built-in retriever passed as an instance' in msg
    assert 'formatting_processors=[]' in msg and 'pass the class instead' in msg
