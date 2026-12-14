# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for retrieval/utils/query_decomposition."""

import logging
from unittest.mock import MagicMock

import pytest
from llama_index.core.schema import QueryBundle

from graphrag_toolkit.lexical_graph.retrieval.processors import ProcessorArgs
from graphrag_toolkit.lexical_graph.retrieval.utils.query_decomposition import (
    SINGLE_QUESTION_THRESHOLD,
    QueryDecomposition,
)


def _decomposer(llm_response, max_subqueries=2):
    args = ProcessorArgs(no_cache=True)
    llm = MagicMock()
    llm.predict.return_value = llm_response
    # Bypass LLMCache wrapping by injecting a pre-built MagicMock that already
    # quacks like LLMCache from the decomposer's perspective.
    from graphrag_toolkit.lexical_graph.utils.llm_cache import LLMCache
    llm_cache = MagicMock(spec=LLMCache)
    llm_cache.predict = llm.predict
    return QueryDecomposition(args=args, llm=llm_cache, max_subqueries=max_subqueries), llm


class TestDecomposeQuery:
    def test_short_query_returns_single_bundle(self):
        decomposer, llm = _decomposer('whatever')
        result = decomposer.decompose_query(QueryBundle('short question'))
        assert len(result) == 1
        assert result[0].query_str == 'short question'
        llm.predict.assert_not_called()

    def test_long_non_multipart_query_returns_original(self):
        long_q = ' '.join(['word'] * (SINGLE_QUESTION_THRESHOLD + 1))
        decomposer, _ = _decomposer('yes, this is one question')
        result = decomposer.decompose_query(QueryBundle(long_q))
        assert len(result) == 1
        assert result[0].query_str == long_q

    def test_long_multipart_query_is_decomposed(self):
        long_q = ' '.join(['word'] * (SINGLE_QUESTION_THRESHOLD + 1))
        decomposer, llm = _decomposer('no, multipart')
        llm.predict.side_effect = [
            'no, multipart',
            'subquery one\nsubquery two\n',
        ]
        result = decomposer.decompose_query(QueryBundle(long_q))
        assert [r.query_str for r in result] == ['subquery one', 'subquery two']

    def test_extract_subqueries_drops_blank_lines(self):
        decomposer, llm = _decomposer('')
        llm.predict.return_value = 'a\n\nb\n'
        result = decomposer._extract_subqueries('q')
        assert [r.query_str for r in result] == ['a', 'b']

    def test_is_multipart_question_true_when_response_starts_with_no(self):
        decomposer, llm = _decomposer('No, this asks several things')
        assert decomposer._is_multipart_question('q') is True

    def test_is_multipart_question_false_when_response_starts_with_yes(self):
        decomposer, llm = _decomposer('Yes, single question')
        assert decomposer._is_multipart_question('q') is False

    def test_over_limit_reply_returns_max_subqueries_bundles(self):
        """A multipart question whose reply exceeds the limit must yield exactly max_subqueries bundles."""
        long_q = ' '.join(['word'] * (SINGLE_QUESTION_THRESHOLD + 1))
        decomposer, llm = _decomposer('no, multipart', max_subqueries=2)
        llm.predict.side_effect = [
            'no, multipart',
            'one\ntwo\nthree\nfour\nfive',
        ]
        result = decomposer.decompose_query(QueryBundle(long_q))
        assert [r.query_str for r in result] == ['one', 'two']

    def test_empty_reply_falls_back_to_original_query(self):
        """An extraction reply with no non-blank lines must fall back to the original query bundle."""
        long_q = ' '.join(['word'] * (SINGLE_QUESTION_THRESHOLD + 1))
        query_bundle = QueryBundle(long_q)
        decomposer, llm = _decomposer('no, multipart')
        llm.predict.side_effect = ['no, multipart', '  \n\n']
        result = decomposer.decompose_query(query_bundle)
        assert result == [query_bundle]


class TestExtractSubqueries:
    def test_extra_subqueries_are_dropped_with_one_warning(self, caplog):
        """Extra subqueries must be dropped with one warning naming how many were dropped."""
        decomposer, _ = _decomposer('a\nb\nc\nd', max_subqueries=2)
        with caplog.at_level(logging.WARNING):
            result = decomposer._extract_subqueries('q')
        assert [r.query_str for r in result] == ['a', 'b']
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1
        assert 'Dropping 2 of 4' in warnings[0].getMessage()

    def test_subqueries_at_limit_are_kept_without_warning(self, caplog):
        """A reply within the limit must be returned in full with no warning."""
        decomposer, _ = _decomposer('a\nb', max_subqueries=2)
        with caplog.at_level(logging.WARNING):
            result = decomposer._extract_subqueries('q')
        assert [r.query_str for r in result] == ['a', 'b']
        assert [r for r in caplog.records if r.levelno == logging.WARNING] == []

    def test_whitespace_only_lines_do_not_count(self):
        """Whitespace-only lines must not become subqueries, and surrounding whitespace must be stripped."""
        decomposer, _ = _decomposer('  \n  first  \n\t\n second\n', max_subqueries=2)
        result = decomposer._extract_subqueries('q')
        assert [r.query_str for r in result] == ['first', 'second']

    def test_all_blank_reply_returns_no_subqueries(self):
        """A reply of only blank lines must produce no subqueries."""
        decomposer, _ = _decomposer(' \n\t\n')
        assert decomposer._extract_subqueries('q') == []

    def test_a_preamble_line_does_not_take_a_subquery_slot(self):
        """A line ending in a colon must not count as a subquery, so the questions after it are kept."""
        decomposer, _ = _decomposer('Here are the questions:\nWhat is A?\nWhat is B?', max_subqueries=2)
        result = decomposer._extract_subqueries('q')
        assert [r.query_str for r in result] == ['What is A?', 'What is B?']

    @pytest.mark.parametrize('reply', [
        '- What is A?\n- What is B?',
        '* What is A?\n* What is B?',
        '1. What is A?\n2. What is B?',
        '1) What is A?\n2) What is B?',
    ])
    def test_list_markers_are_stripped(self, reply):
        """Bullet and number markers must be removed from each subquery."""
        decomposer, _ = _decomposer(reply, max_subqueries=2)
        result = decomposer._extract_subqueries('q')
        assert [r.query_str for r in result] == ['What is A?', 'What is B?']


class TestMaxSubqueriesValidation:
    def _build(self, max_subqueries):
        from graphrag_toolkit.lexical_graph.utils.llm_cache import LLMCache
        return QueryDecomposition(
            args=ProcessorArgs(no_cache=True),
            llm=MagicMock(spec=LLMCache),
            max_subqueries=max_subqueries,
        )

    @pytest.mark.parametrize('value', [0, -1, 1.5, float('nan'), None, True, '', 'two', '0', '-1', '1.5'])
    def test_invalid_max_subqueries_raises(self, value):
        """max_subqueries must be a whole number of at least 1, and the error must name the value."""
        with pytest.raises(ValueError) as exc_info:
            self._build(value)
        assert repr(value) in str(exc_info.value)

    def test_valid_max_subqueries_is_accepted(self):
        """An int of at least 1 must be accepted."""
        assert self._build(1).max_subqueries == 1

    def test_a_numpy_int_is_accepted_as_an_int(self):
        """Any integral type other than bool must be accepted and stored as an int."""
        numpy = pytest.importorskip('numpy')
        decomposer = self._build(numpy.int64(3))
        assert decomposer.max_subqueries == 3
        assert type(decomposer.max_subqueries) is int

    @pytest.mark.parametrize('value', ['3', ' 3 ', 3.0])
    def test_a_whole_number_string_or_float_is_accepted_as_an_int(self, value):
        """A string or float holding a whole number must be accepted and stored as an int."""
        decomposer = self._build(value)
        assert decomposer.max_subqueries == 3
        assert type(decomposer.max_subqueries) is int
