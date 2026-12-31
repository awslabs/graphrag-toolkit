# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import math
import random

import pytest

from graphrag_toolkit.byokg_rag.indexing import BM25Index, tokenize


def _reference(docs, query, k1=1.5, b=0.75):
    """Okapi BM25 written out per document, to check the index against."""
    n, avgdl = len(docs), sum(len(d) for d in docs) / len(docs)
    scores = []
    for doc in docs:
        score = 0.0
        for term in set(query):
            df = sum(term in d for d in docs)
            tf = doc.count(term)
            if tf:
                idf = math.log(1 + (n - df + 0.5) / (df + 0.5))
                score += idf * tf * (k1 + 1) / (tf + k1 * (1 - b + b * len(doc) / avgdl))
        scores.append(score)
    return scores


class TestTokenize:
    def test_letter_and_digit_runs(self):
        assert tokenize('award received (1990)') == ['award', 'received', '1990']
        assert tokenize('people.person.place_of_birth') == ['people', 'person', 'place', 'of', 'birth']
        assert tokenize('Jaromír JÁGR') == ['jaromír', 'jágr']

    def test_a_combining_mark_stays_inside_its_word(self):
        """NFC composes a Latin accent but not a Devanagari vowel sign, which is a code
        point of its own, so a mark is not a word break"""
        assert tokenize('का दाम') == ['का', 'दाम']
        assert tokenize('कि दाम') == ['कि', 'दाम']
        assert tokenize('हिन्दी') == ['हिन्दी']
        # a mark with no composed form belongs to its letter too
        assert tokenize('q\u0323') == ['q\u0323']

    def test_a_zero_width_joiner_stays_inside_its_word(self):
        assert tokenize('क्\u200dष') == ['क्\u200dष']

    def test_zero_width_non_joiner_preserves_partial_and_spaced_recall(self):
        index = BM25Index([tokenize('کتاب\u200cها')])
        assert tokenize('کتاب\u200cها') == ['کتاب', 'ها']
        assert index.top(tokenize('کتاب'), 1) == [0]
        assert index.top(tokenize('کتاب ها'), 1) == [0]

    def test_marks_and_joiners_cannot_start_a_token(self):
        assert tokenize('👩\u200d👩\u200d👧') == []
        assert tokenize('\u0323') == []
        assert tokenize('\u200dq') == ['q']

    def test_underscore_splits_non_ascii_words(self):
        assert tokenize('café_noir') == ['café', 'noir']
        assert tokenize('का_दाम') == ['का', 'दाम']

    def test_words_that_differ_only_by_a_mark_are_different_terms(self):
        """Read as a word break, both of these are the single term 'क'"""
        index = BM25Index([tokenize('का दाम'), tokenize('कि दाम')])
        assert index.top(tokenize('का'), 2) == [0]
        assert index.top(tokenize('कि'), 2) == [1]

    def test_composed_and_decomposed_accents_match(self):
        composed, decomposed = 'Caf\u00e9 J\u00c1GR', 'Cafe\u0301 JA\u0301GR'
        assert composed != decomposed
        assert tokenize(decomposed) == tokenize(composed) == ['café', 'jágr']
        assert BM25Index([tokenize(composed)]).top(tokenize(decomposed), 1) == [0]


class TestScoring:
    DOCS = [tokenize('Pat LaFontaine award received 1995 Lester Patrick Trophy'),
            tokenize('Pat LaFontaine award received 1990 Bill Masterton Memorial Trophy'),
            tokenize('New York Islanders league National Hockey League'),
            []]

    def test_best_first_and_only_matching_documents(self):
        index = BM25Index(self.DOCS)
        assert index.top(tokenize('award 1990'), 10) == [1, 0]
        assert index.top(['islanders'], 10) == [2]

    def test_matches_the_formula(self):
        rng = random.Random(7)
        vocab = [f'w{i}' for i in range(30)]
        docs = [[rng.choice(vocab) for _ in range(rng.randint(0, 12))] for _ in range(200)]
        index = BM25Index(docs)
        for _ in range(20):
            query = [rng.choice(vocab) for _ in range(rng.randint(1, 4))]
            expected = _reference(docs, query)
            order = sorted((i for i, s in enumerate(expected) if s > 0), key=lambda i: (-expected[i], i))
            got = index.top(query, 15)
            assert [round(expected[i], 4) for i in got] == [round(expected[i], 4) for i in order[:15]]

    def test_ties_go_to_the_lower_index(self):
        index = BM25Index([['x'], ['y'], ['x']])
        assert index.top(['x'], 2) == [0, 2]

    def test_unknown_repeated_and_empty_queries(self):
        index = BM25Index(self.DOCS)
        assert index.top(['nothing'], 3) == [] and index.top([], 3) == []
        assert index.top(['award', 'award'], 3) == index.top(['award'], 3)
        assert index.top(['award'], 0) == []

    def test_empty_corpus(self):
        assert BM25Index([]).top(['x'], 3) == []

    @pytest.mark.parametrize('k1, b', [(-0.1, 0.75), (1.5, 1.2), (1.5, -0.1)])
    def test_parameters_are_validated(self, k1, b):
        with pytest.raises(ValueError, match='k1'):
            BM25Index([['x']], k1=k1, b=b)
