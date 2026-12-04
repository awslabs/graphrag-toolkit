# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Independent tests (by the Tester) for the malformed-node error (PR 4): odd inputs, real built-in output, position and retriever names."""

import ast
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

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

_BASE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever'
_COMPOSITE = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever'
_HELPER = 'graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes'

VALID = (
    '{"source": {"sourceId": "s1", "metadata": {}, "versioning": {}}, '
    '"topics": [{"topic": "t", "topicId": "t1", "statements": [{"statement": "hello"}]}]}'
)


def _node(text):
    return TextNode(text=text)


def _bad(text, name='R', index=0, **kw):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(_node(text), name, index, **kw)
    return exc.value


def _snippet(err):
    """The text the message shows after 'node.text starts with:', as the original string."""
    line = str(err).split('\n')[-1]
    prefix = 'node.text starts with: '
    assert line.startswith(prefix)
    body = line[len(prefix):]
    if body.endswith('...'):
        body = body[:-3]
    return ast.literal_eval(body)


# ---- odd inputs ----

@pytest.mark.parametrize('text', ['héllo wörld', '日本語のテキスト', '😀' * 10, 'مرحبا', 'a\u0000b', 'tab\tnew\nline'])
def test_unicode_and_control_text_gives_the_clear_error(text):
    err = _bad(text)
    assert 'node.text is not valid JSON' in str(err)
    assert _snippet(err) == text


def test_lone_surrogate_gives_the_clear_error_not_a_crash():
    err = _bad('\ud800')
    assert isinstance(err, MalformedSearchResultNodeError)


def test_valid_unicode_json_passes():
    text = VALID.replace('hello', '日本語 😀 é')
    assert validate_search_result_node(_node(text), 'R', 0).topics[0].statements[0].statement == '日本語 😀 é'


@pytest.mark.parametrize('char', ['A', 'é', '😀', '\n', '"', '\\'])
def test_message_shows_at_most_200_characters_of_node_text(char):
    text = char * 5000
    err = _bad(text)
    shown = _snippet(err)
    assert len(shown) == 200
    assert shown == text[:200]
    assert str(err).endswith('...')


def test_text_just_at_the_limit_is_not_marked_cut():
    text = '{' + 'x' * 199  # exactly 200 chars, not JSON
    err = _bad(text)
    assert _snippet(err) == text
    assert not str(err).endswith('...')


def test_nothing_past_200_chars_leaks_anywhere_in_message_or_attributes():
    text = 'x' * 200 + 'TOPSECRET' + 'y' * 100
    err = _bad(text)
    assert 'TOPSECRET' not in str(err)
    assert 'TOPSECRET' not in ' '.join(err.errors)
    assert 'TOPSECRET' not in repr(err.args)


def test_secret_value_in_a_bad_field_never_reaches_the_message_lines_about_the_error():
    # the bad value is late in a long, otherwise valid text
    text = ('{"source": {"sourceId": "s", "metadata": {}, "versioning": {}}, "topics": [{"topic": "' + 'p' * 400 +
            '", "topicId": "i", "statements": [{"statement": "SECRETVALUE", "score": "not-a-number"}]}]}')
    err = _bad(text)
    assert 'SECRETVALUE' not in str(err)
    assert 'SECRETVALUE' not in ' '.join(err.errors)
    assert 'score' in str(err)


def test_nested_wrong_types_name_the_full_path():
    text = ('{"source": {"sourceId": "s", "metadata": {}, "versioning": {}}, "topics": [{"topic": "t", "topicId": "i", '
            '"statements": [{"statement": {"a": [1, 2]}}]}]}')
    first = str(_bad(text)).split('\n')[0]
    assert 'topics.0.statements.0' in first
    assert 'Input should be a valid string' in first


def test_second_topic_bad_names_topic_index_one():
    good = '{"topic": "t", "topicId": "i", "statements": []}'
    bad = '{"topic": 5, "topicId": "i", "statements": []}'
    text = '{"source": {"sourceId": "s", "metadata": {}, "versioning": {}}, "topics": [' + good + ', ' + bad + ']}'
    assert 'topics.1.topic' in str(_bad(text))


def test_deeply_nested_json_does_not_crash():
    err = _bad('[' * 200000)
    assert 'node.text is not valid JSON' in str(err)
    assert len(str(err)) < 2000


@pytest.mark.parametrize('node', [
    SimpleNamespace(text=None), SimpleNamespace(), SimpleNamespace(text=b'{}'), SimpleNamespace(text=123),
    SimpleNamespace(text=['a']),
])
def test_text_none_missing_or_not_a_string(node):
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(node, 'R', 7)
    assert 'node has no text' in str(exc.value)
    assert 'index 7' in str(exc.value)
    assert exc.value.__cause__ is None


def test_text_none_on_a_real_text_node_object():
    node = TextNode.model_construct(text=None)  # skips validation, so text really is None
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        validate_search_result_node(node, 'R', 0)
    assert 'node has no text' in str(exc.value)


def test_node_none_itself():
    with pytest.raises(MalformedSearchResultNodeError):
        validate_search_result_node(None, 'R', 0)


# ---- the error object ----

def test_error_has_every_part_the_acceptance_asks_for():
    err = _bad('hello', name='MyCustomRetriever', index=4)
    msg = str(err)
    assert isinstance(err, ValueError)
    assert "Retriever 'MyCustomRetriever'" in msg           # retriever class
    assert 'index 4' in msg                                 # position
    assert '(whole node): node.text is not valid JSON' in msg   # field path
    assert 'Expected node.text to be JSON for a lexical-graph SearchResult' in msg  # expected line
    assert 'ExternalRetrieverAdapter' in msg                # the fix, by name
    assert err.retriever_name == 'MyCustomRetriever' and err.index == 4


def test_error_does_not_chain_the_pydantic_error():
    err = _bad('{}')
    assert err.__cause__ is None
    assert err.__suppress_context__ is True


def test_can_be_caught_as_value_error():
    with pytest.raises(ValueError):
        validate_search_result_node(_node('x'), 'R', 0)


def test_field_path_for_missing_source_and_missing_nested_field():
    assert 'source: Field required' in str(_bad('{"topics": []}'))
    text = '{"source": {"sourceId": "s", "metadata": {}, "versioning": {}}, "topics": [{"topicId": "i", "statements": []}]}'
    assert 'topics.0.topic: Field required' in str(_bad(text))


# ---- the catch must not hide real bugs ----

def test_non_validation_error_from_parsing_is_not_wrapped():
    with patch.object(SearchResult, 'model_validate_json', side_effect=RuntimeError('boom')):
        with pytest.raises(RuntimeError, match='boom'):
            validate_search_result_node(_node(VALID), 'R', 0)


def test_value_error_from_parsing_is_not_wrapped():
    with patch.object(SearchResult, 'model_validate_json', side_effect=ValueError('plain value error')):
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


# ---- many nodes, parallel retrievers, through the composite ----

class _Named(TraversalBasedBaseRetriever):
    def get_start_node_ids(self, query_bundle):
        return []

    def do_graph_search(self, query_bundle, start_node_ids):
        raise NotImplementedError


class AlphaRetriever(_Named):
    pass


class BetaRetriever(_Named):
    pass


class GammaRetriever(_Named):
    pass


def _sub(cls, texts):
    sub = cls.__new__(cls)
    sub.retrieve = MagicMock(return_value=[NodeWithScore(node=_node(t), score=1.0) for t in texts])
    return sub


def _composite(subs, **kw):
    with patch(f'{_COMPOSITE}.QueryDecomposition'):
        return CompositeTraversalBasedRetriever(MagicMock(spec=DummyGraphStore), MagicMock(), retrievers=subs, **kw)


def _run(comp):
    return comp._get_search_results_for_query(QueryBundle('q'))


def _valid(i):
    return VALID.replace('"s1"', f'"src{i}"')


@pytest.mark.parametrize('position', [0, 1, 499, 999])
def test_one_bad_node_among_a_thousand_names_its_position(position):
    texts = [_valid(i) for i in range(1000)]
    texts[position] = 'not json'
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([_sub(AlphaRetriever, texts)]))
    assert exc.value.index == position
    assert f'index {position} ' in str(exc.value)


def test_all_good_nodes_in_a_thousand_pass_in_order():
    ids = [r.source.sourceId for r in _run(_composite([_sub(AlphaRetriever, [_valid(i) for i in range(1000)])])).results]
    assert ids == [f'src{i}' for i in range(1000)]


def test_position_restarts_for_each_retriever_and_is_not_global():
    comp = _composite([_sub(AlphaRetriever, [_valid(0)] * 5), _sub(BetaRetriever, [_valid(0), 'bad'])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(comp)
    assert (exc.value.retriever_name, exc.value.index) == ('BetaRetriever', 1)


@pytest.mark.parametrize('bad_slot, bad_cls', [(0, AlphaRetriever), (1, BetaRetriever), (2, GammaRetriever)])
def test_parallel_retrievers_one_bad_names_the_right_class(bad_slot, bad_cls):
    classes = [AlphaRetriever, BetaRetriever, GammaRetriever]
    for _ in range(10):
        subs = [_sub(c, ['plain text'] if i == bad_slot else [_valid(i)] * 3) for i, c in enumerate(classes)]
        with pytest.raises(MalformedSearchResultNodeError) as exc:
            _run(_composite(subs, num_workers=3))
        assert exc.value.retriever_name == bad_cls.__name__
        assert f"Retriever '{bad_cls.__name__}'" in str(exc.value)


def test_two_bad_retrievers_report_the_first_in_retriever_order():
    subs = [_sub(AlphaRetriever, [_valid(0)]), _sub(BetaRetriever, ['bad']), _sub(GammaRetriever, [_valid(0), _valid(1), 'bad'])]
    for _ in range(10):
        with pytest.raises(MalformedSearchResultNodeError) as exc:
            _run(_composite(subs, num_workers=3))
        assert (exc.value.retriever_name, exc.value.index) == ('BetaRetriever', 0)


def test_an_empty_retriever_among_good_ones_is_fine():
    comp = _composite([_sub(AlphaRetriever, []), _sub(BetaRetriever, [_valid(1)])])
    assert [r.source.sourceId for r in _run(comp).results] == ['src1']


def test_a_sub_retriever_that_raises_its_own_error_is_not_turned_into_the_node_error():
    sub = _sub(AlphaRetriever, [])
    sub.retrieve = MagicMock(side_effect=RuntimeError('graph is down'))
    with pytest.raises(RuntimeError, match='graph is down'):
        _run(_composite([sub]))


def test_composite_error_does_not_chain_the_pydantic_error():
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([_sub(AlphaRetriever, ['{}'])]))
    assert exc.value.__cause__ is None
    assert exc.value.__suppress_context__ is True


# ---- real output of each built-in retriever ----

BUILT_INS = [ChunkBasedSearch, ChunkBasedSemanticSearch, EntityBasedSearch, EntityContextSearch,
             EntityNetworkSearch, TopicBasedSearch, TopicBeamSearch]


def _real_result(name):
    # shaped like what do_graph_search returns for a graph hit (ids, chunks, statements with scores, source metadata)
    return SearchResultCollection(results=[
        SearchResult(
            source=Source(sourceId=f'src-{name}', metadata={'author': 'a', 'year': 2024, 'tags': ['x', 'y']},
                          versioning=Versioning(valid_from=1700000000000, valid_to=1800000000000)),
            topics=[Topic(topic='Topic é 日本', topicId='tp1', chunks=[Chunk(chunkId='c1', value='chunk text')],
                          statements=[Statement(statementId='st1', statement='A statement.', chunkId='c1', score=0.75),
                                      Statement(statementId='st2', statement='Another.', chunkId='c1', score=0.25)])],
            score=0.9,
        ),
        SearchResult(source=Source(sourceId=f'src2-{name}', metadata={}, versioning=Versioning()), topics=[], score=0.1),
    ], entity_contexts=EntityContexts(keywords=['k']))


def _built(cls, **kw):
    with patch(f'{_BASE}.ChunkStoreFactory'):
        r = cls(MagicMock(spec=DummyGraphStore), MagicMock(), entity_contexts=EntityContexts(keywords=['k']), **kw)
    return r


def _real_nodes(cls):
    r = _built(cls, processors=[], formatting_processors=[])
    with patch.object(cls, '_init'), patch.object(cls, 'get_start_node_ids', return_value=['n1']), \
            patch.object(cls, 'do_graph_search', return_value=_real_result(cls.__name__)):
        return r.retrieve(QueryBundle('q'))


@pytest.mark.parametrize('cls', BUILT_INS, ids=lambda c: c.__name__)
def test_each_builtin_real_output_passes_and_equals_the_old_parse(cls):
    nodes = _real_nodes(cls)
    assert len(nodes) == 2
    for i, n in enumerate(nodes):
        new = validate_search_result_node(n.node, cls.__name__, i, require_source_object=True)
        old = SearchResult.model_validate_json(n.node.text)  # the line the helper replaced
        assert new == old
        assert isinstance(new.source, Source)


@pytest.mark.parametrize('cls', BUILT_INS, ids=lambda c: c.__name__)
def test_each_builtin_real_output_passes_through_the_composite_unchanged(cls):
    nodes = _real_nodes(cls)
    sub = _built(cls, processors=[], formatting_processors=[])
    sub.retrieve = MagicMock(return_value=nodes)
    results = _run(_composite([sub])).results
    assert results == [SearchResult.model_validate_json(n.node.text) for n in nodes]
    assert [r.source.sourceId for r in results] == [f'src-{cls.__name__}', f'src2-{cls.__name__}']
    assert results[0].topics[0].statements[0].statement == 'A statement.'


def test_all_builtins_together_in_parallel_all_pass():
    subs = []
    for cls in BUILT_INS:
        sub = _built(cls, processors=[], formatting_processors=[])
        sub.retrieve = MagicMock(return_value=_real_nodes(cls))
        subs.append(sub)
    results = _run(_composite(subs, num_workers=4)).results
    assert len(results) == 2 * len(BUILT_INS)


def test_a_builtin_with_one_corrupted_node_names_the_builtin_and_position():
    nodes = _real_nodes(TopicBasedSearch)
    nodes[1] = NodeWithScore(node=_node(json.dumps({'source': {'sourceId': 's'}, 'topics': []})), score=0.1)
    sub = _built(TopicBasedSearch, processors=[], formatting_processors=[])
    sub.retrieve = MagicMock(return_value=nodes)
    other = _sub(AlphaRetriever, [_valid(0)])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(_composite([other, sub]))
    assert (exc.value.retriever_name, exc.value.index) == ('TopicBasedSearch', 1)
    assert 'source.Source.versioning: Field required' in str(exc.value)


def test_default_formatted_builtin_output_is_still_readable_by_the_helper_without_the_strict_flag():
    # default formatting turns source into a string: the model accepts it, the composite flag rejects it
    r = _built(ChunkBasedSearch, processors=[])
    with patch.object(ChunkBasedSearch, '_init'), patch.object(ChunkBasedSearch, 'get_start_node_ids', return_value=['n']), \
            patch.object(ChunkBasedSearch, 'do_graph_search', return_value=_real_result('x')):
        nodes = r.retrieve(QueryBundle('q'))
    assert isinstance(json.loads(nodes[0].node.text)['source'], str)
    assert isinstance(validate_search_result_node(nodes[0].node, 'ChunkBasedSearch', 0), SearchResult)
    with pytest.raises(MalformedSearchResultNodeError, match='got a string'):
        validate_search_result_node(nodes[0].node, 'ChunkBasedSearch', 0, require_source_object=True)


def test_composite_rejects_a_string_source_with_the_clear_error():
    comp = _composite([_sub(AlphaRetriever, ['{"source": "doc1", "topics": []}'])])
    with pytest.raises(MalformedSearchResultNodeError) as exc:
        _run(comp)
    assert "Retriever 'AlphaRetriever'" in str(exc.value)
    assert 'got a string' in str(exc.value)


def test_many_errors_are_capped_at_three_in_the_message_but_all_kept_on_the_error():
    text = '{"source": {"sourceId": 1, "metadata": 2, "versioning": {"valid_from": "a", "valid_to": "b"}}, "topics": "x", "score": "y"}'
    err = _bad(text)
    assert len(err.errors) > 3
    assert str(err).split('\n')[0].count(': ') <= 4  # intro 'index 0 (0-based): ' plus three entries
    assert f'(+{len(err.errors) - 3} more)' in str(err)


def test_unknown_extra_fields_are_still_accepted_like_before():
    text = ('{"extra": 1, "source": {"sourceId": "s", "metadata": {}, "versioning": {}, "more": [1]}, '
            '"topics": [{"topic": "t", "topicId": "i", "bogus": {"a": 1}, "statements": []}]}')
    assert validate_search_result_node(_node(text), 'R', 0) == SearchResult.model_validate_json(text)
