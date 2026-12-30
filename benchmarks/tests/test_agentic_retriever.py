# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Tests for the agentic_retriever module.
"""

import json
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, assume
from hypothesis.strategies import integers
from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.llms.mock import MockLLM
from llama_index.core.schema import NodeWithScore, TextNode

from benchmarks.utils import agentic_retriever
from benchmarks.utils.agentic_retriever import AgenticRetriever, _validate_max_iterations
from graphrag_toolkit.lexical_graph import lexical_graph_query_engine
from graphrag_toolkit.lexical_graph.lexical_graph_query_engine import LexicalGraphQueryEngine
from graphrag_toolkit.lexical_graph.retrieval.model import Entity, EntityContext, EntityContexts, ScoredEntity


class TestAgenticIterationBoundProperty:
    """
    Agentic iteration bound invariant

    For any agentic retrieval execution with a configured max_iterations value (1-10),
    the recorded retrieval_iterations SHALL be a positive integer less than or equal to
    max_iterations, and AGENTIC_MAX_ITERATIONS values outside the range [1, 10] SHALL
    cause a ValueError.
    """

    @settings(max_examples=100)
    @given(max_iterations=integers(min_value=1, max_value=10))
    def test_valid_max_iterations_does_not_raise(self, max_iterations):
        """
        Generate random integers in [1, 10], verify _validate_max_iterations()
        does NOT raise ValueError.
        """
        # Should not raise for valid values in [1, 10]
        _validate_max_iterations(max_iterations)

    @settings(max_examples=100)
    @given(max_iterations=integers())
    def test_invalid_max_iterations_raises_value_error(self, max_iterations):
        """
        Generate random integers outside [1, 10], verify _validate_max_iterations()
        raises ValueError.
        """
        assume(max_iterations < 1 or max_iterations > 10)

        with pytest.raises(ValueError) as exc_info:
            _validate_max_iterations(max_iterations)

        error_message = str(exc_info.value)

        # Verify the error message mentions the invalid value
        assert str(max_iterations) in error_message, (
            f"Error message should contain the invalid value '{max_iterations}', "
            f"but got: {error_message}"
        )

        # Verify the error message mentions the valid range
        assert "[1, 10]" in error_message, (
            f"Error message should mention the valid range [1, 10], "
            f"but got: {error_message}"
        )


QUESTION = 'Who runs the company that bought Beta?'
FOLLOW_UP = 'Who is the CEO of Acme?'
ACQUISITION = 'Acme bought Beta in 2021.'
CEO = 'Dana Kim is the CEO of Acme.'


def search_result(statement, entities=()):
    text = json.dumps({'source': 'news', 'topics': [{'topic': 'Acme', 'statements': [statement]}]})
    contexts = [
        EntityContext(entities=[ScoredEntity(entity=Entity(entityId=e, value=e, classification='Name'), score=1.0)])
        for e in entities
    ]
    metadata = {'entity_contexts': EntityContexts(contexts=contexts, keywords=list(entities)).model_dump()}
    return NodeWithScore(node=TextNode(text=text, metadata=metadata), score=1.0)


class FixedRetriever(BaseRetriever):
    """Finds fixed statements for each query. Every result of a query carries the entities of that query."""

    def __init__(self, statements, entities=None):
        super().__init__()
        self.statements = statements
        self.entities = entities or {}

    def _retrieve(self, query_bundle):
        query = query_bundle.query_str
        return [search_result(s, self.entities.get(query, ())) for s in self.statements.get(query, [])]


@pytest.fixture
def run(monkeypatch):
    """Run the retriever on a real query engine with fixed search results and analysis replies.

    Returns the AgenticQueryResult and the arguments of the final LLM prompt.
    """
    config = SimpleNamespace(response_llm=None, embed_model=None, enable_cache=False)
    monkeypatch.setattr(agentic_retriever, 'GraphRAGConfig', config)
    monkeypatch.setattr(lexical_graph_query_engine, 'GraphRAGConfig', config)
    monkeypatch.setattr(lexical_graph_query_engine, 'to_embedded_query', lambda query, _: query)

    def _run(statements, follow_ups=(), max_iterations=3, entities=None):
        engine = LexicalGraphQueryEngine(
            'dummy://', 'dummy://', llm=MockLLM(), retriever=FixedRetriever(statements, entities),
            context_format='text',
        )
        prompts = []
        engine.llm = SimpleNamespace(predict=lambda **kwargs: prompts.append(kwargs) or 'answer')
        replies = [json.dumps({'needs_followup': True, 'follow_up_queries': list(q)}) for q in follow_ups]
        replies.append(json.dumps({'needs_followup': False}))
        analysis = iter(replies)

        monkeypatch.setattr(LexicalGraphQueryEngine, 'for_traversal_based_search', lambda *_, **__: engine)
        monkeypatch.setattr(agentic_retriever, 'LLMCache', lambda **_: SimpleNamespace(
            llm=None, predict=lambda *_, **__: next(analysis)))

        result = AgenticRetriever(None, None, max_iterations=max_iterations).query(QUESTION)
        assert len(prompts) == 1
        return result, prompts[0]

    return _run


class TestFinalResponseContext:

    def test_uses_what_the_follow_up_queries_found(self, run):
        result, prompt = run({QUESTION: [ACQUISITION], FOLLOW_UP: [CEO]}, follow_ups=[[FOLLOW_UP]])

        assert result.response == 'answer'
        assert result.retrieval_iterations == 2
        assert prompt['query'] == QUESTION
        assert ACQUISITION in prompt['search_results']
        assert CEO in prompt['search_results']

    def test_uses_every_iteration_and_query(self, run):
        statements = {QUESTION: ['zero'], 'a': ['one'], 'b': ['two'], 'c': ['three']}

        result, prompt = run(statements, follow_ups=[['a', 'b'], ['c']])

        assert result.retrieval_iterations == 3
        found = [w for w in prompt['search_results'].split() if w in ('zero', 'one', 'two', 'three')]
        assert found == ['zero', 'one', 'two', 'three']

    def test_repeated_results_are_used_once(self, run):
        _, prompt = run({QUESTION: [ACQUISITION], FOLLOW_UP: [ACQUISITION, CEO]}, follow_ups=[[FOLLOW_UP]])

        assert prompt['search_results'].count(ACQUISITION) == 1
        assert prompt['search_results'].count(CEO) == 1

    def test_follow_up_results_are_enough(self, run):
        _, prompt = run({FOLLOW_UP: [CEO]}, follow_ups=[[FOLLOW_UP]])

        assert CEO in prompt['search_results']

    @pytest.mark.parametrize('follow_up_finds', [[CEO], [ACQUISITION]], ids=['new results', 'known results'])
    def test_uses_the_entity_contexts_of_every_search_once(self, run, follow_up_finds):
        _, prompt = run(
            {QUESTION: [ACQUISITION], FOLLOW_UP: follow_up_finds},
            follow_ups=[[FOLLOW_UP]],
            entities={QUESTION: ['beta', 'acme'], FOLLOW_UP: ['acme', 'dana kim']},
        )

        # for each search: its keywords on one line, then its entities
        assert prompt['additionalContext'].split('\n') == ['beta, acme', 'beta', 'acme', 'acme, dana kim', 'dana kim']

    @pytest.mark.parametrize('max_iterations', [1, 3])
    def test_without_follow_ups_the_prompt_is_the_query_engines_own(self, run, max_iterations):
        statements, entities = {QUESTION: [ACQUISITION, CEO]}, {QUESTION: ['beta', 'acme']}
        result, prompt = run(statements, max_iterations=max_iterations, entities=entities)

        engine = LexicalGraphQueryEngine(
            'dummy://', 'dummy://', llm=MockLLM(), retriever=FixedRetriever(statements, entities),
            context_format='text',
        )
        own = []
        engine.llm = SimpleNamespace(predict=lambda **kwargs: own.append(kwargs) or 'answer')
        engine.query(QUESTION)

        assert result.retrieval_iterations == 1
        assert prompt['additionalContext'] == 'beta, acme\nbeta\nacme'
        assert {k: v for k, v in prompt.items() if k != 'prompt'} == {k: v for k, v in own[0].items() if k != 'prompt'}
