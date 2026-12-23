# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""BYOKG benchmark on the WebQSP, CWQ, CronQuestions and MedQA KGQA datasets.

Measures the toolkit's *current defaults* (Hit / H@2 scoring, 2 retrieval
iterations), so later optimizations are measured against it. Requires
byokg-rag installed and Bedrock access. Two entry points:

  stack:  integration-tests/build-tests.sh --test-file benchmark.byokg-kgqa ...
          (the *ByokgKgqa classes below; config via BYOKG_* env vars)
  local:  pip install -e lexical-graph -e byokg-rag
          python -m benchmarks.scripts.benchmark_byokg_kgqa --dataset webqsp --limit 50

Per run it writes predictions.jsonl, summary.json and showcase_candidates.jsonl;
aggregate.json summarizes across runs.
"""

import argparse
import hashlib
import json
import logging
import os
import re
import subprocess
import sys
import time
import unittest
from dataclasses import asdict, dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence

from benchmarks.scripts.integration_test_base import IntegrationTestBase
from benchmarks.scripts.integration_test_handler import IntegrationTestHandler
from benchmarks.utils.bedrock_usage import UsageRecordingClient
from benchmarks.utils.benchmark_env import env_bool, env_int, env_string
from benchmarks.utils.s3_utils import upload_benchmark_results_to_s3
from benchmarks.utils.byokg_kgqa import (
    DATASETS, Question, answer_in_context, build_schema, f1, filter_answer_in_kg,
    hit, hit_at_2, hop_distance, load_questions, sample, seed_recall, showcase_reasons,
    summarize, validate_graph,
)

logger = logging.getLogger(__name__)

# Relative to the working directory, matching the stack's BYOKG_DATA_DIR default.
# Never default inside benchmarks/: build-tests.sh packages that tree with cp -r,
# which ignores .gitignore, so data placed there would ship with every stack.
DEFAULT_DATA_DIR = 'byokg-data'
# A run whose first N questions all fail is misconfigured (credentials, model id),
# not unlucky — stop before burning the rest of the budget.
ABORT_IF_FIRST_N_FAIL = 5


class CountingGenerator:
    """Delegates to a BYOKG generator and counts generate() calls per question.

    With usage (the UsageRecordingClient the generator calls), a generate() that
    returns without one successful Converse call raises: once its retries run out,
    BedrockGenerator returns failure text rather than an error, and that text would
    otherwise be scored as an answer.
    """

    def __init__(self, inner, usage: Optional[UsageRecordingClient] = None):
        self._inner = inner
        self.usage = usage
        self.calls = 0

    def generate(self, *args, **kwargs):
        self.calls += 1
        before = self.usage.calls if self.usage is not None else None
        response = self._inner.generate(*args, **kwargs)
        if self.usage is not None and self.usage.calls == before:
            raise RuntimeError(f'no successful Bedrock call; the generator returned: {str(response)[:200]!r}')
        return response

    def __getattr__(self, name):
        return getattr(self._inner, name)


_NEXT_ENTITIES = re.compile(r'<next-entities>(.*?)</next-entities>', re.DOTALL)


class _RoundGenerator:
    """The retriever's generator for one retrieve() call, counting its steps."""

    def __init__(self, inner, relation_prefix: str, entity_prefix: str, round_: Dict[str, Any], traversal):
        self._inner, self._relation, self._entity, self._round = inner, relation_prefix, entity_prefix, round_
        self._traversal = traversal

    def generate(self, prompt, *args, **kwargs):
        response = self._inner.generate(prompt, *args, **kwargs)
        if prompt.startswith(self._relation):
            self._round['steps'] += 1
            self._round['pending'] = False  # until this step's entity selection names more
        elif prompt.startswith(self._entity):
            # Read as AgenticRetriever reads it: FINISH stops the round, other names go next,
            # and its next step skips names with no outgoing facts (leaves, non-nodes).
            match = _NEXT_ENTITIES.search(response)
            names = [line for line in match.group(1).strip().split('\n') if line != ''] if match else []
            finished = any('FINISH' in name for name in names)
            self._round['finished'] = self._round['finished'] or finished
            self._round['pending'] = (bool(names) and not finished
                                      and bool(self._traversal.one_hop_triplets([n.strip() for n in names])))
        return response

    def __getattr__(self, name):
        return getattr(self._inner, name)


class ExplorationRecorder:
    """Records each AgenticRetriever.retrieve() call, one per round: its exploration
    steps (relation-selection prompts), whether it ended on FINISH, and whether entities
    were left to explore when it ended ('pending'), i.e. the step budget stopped it.

    Prompts are told apart by the retriever's own templates, so a prompt edit cannot
    silently zero the counts. A retriever without them, or without a graph_traversal to
    tell explorable names apart, records nothing.
    """

    def __init__(self, retriever):
        self.retriever = retriever
        self.rounds: List[Dict[str, Any]] = []
        prompts = getattr(retriever, 'prompt', None)
        self.budget = getattr(retriever, 'max_num_iterations', None)
        self._traversal = getattr(retriever, 'graph_traversal', None)
        self.enabled = (isinstance(prompts, dict) and self.budget is not None
                        and callable(getattr(self._traversal, 'one_hop_triplets', None))
                        and {'relation_selection_prompt', 'entity_selection_prompt'} <= set(prompts))
        if self.enabled:
            self._relation = prompts['relation_selection_prompt'].split('{')[0]
            self._entity = prompts['entity_selection_prompt'].split('{')[0]

    def __enter__(self) -> 'ExplorationRecorder':
        if self.enabled:
            self._shadowed = 'retrieve' in vars(self.retriever)
            self._retrieve = self.retriever.retrieve
            self.retriever.retrieve = self._recording_retrieve
        return self

    def __exit__(self, *exc) -> None:
        if self.enabled:
            if self._shadowed:
                self.retriever.retrieve = self._retrieve
            else:
                del self.retriever.retrieve  # back to the class lookup

    def _recording_retrieve(self, *args, **kwargs):
        round_ = {'steps': 0, 'finished': False, 'pending': False}
        self.rounds.append(round_)
        generator = self.retriever.llm_generator
        self.retriever.llm_generator = _RoundGenerator(generator, self._relation, self._entity, round_, self._traversal)
        try:
            return self._retrieve(*args, **kwargs)
        finally:
            self.retriever.llm_generator = generator


@dataclass(frozen=True)
class RetrievalConfig:
    """Optional retrieval changes under test; all off reproduces the library defaults."""
    text_retrieval: bool = False       # TextTripletRetriever merged with agentic retrieval
    embedding_linking: bool = False    # HybridEntityMatcher: fuzzy + embedding linking
    keep_verbatim_names: bool = False  # FuzzyStringIndex links names written in an unlinked mention
    split_entity_lines: bool = False   # KGLinker also links each part of a multi-entity line
    text_lexical: bool = False         # text retrieval fuses BM25 with its embedding ranking
    text_topk: int = 10
    embed_model: Optional[str] = None  # None: ByoKGConfig.embed_model

    def __post_init__(self):
        if not isinstance(self.text_topk, int) or self.text_topk < 1:
            raise ValueError(f'text_topk must be a positive integer, got {self.text_topk!r}')
        if self.text_lexical and not self.text_retrieval:
            raise ValueError('text_lexical changes text retrieval, so it needs text_retrieval on')

    @property
    def needs_embeddings(self) -> bool:
        return self.text_retrieval or self.embedding_linking

    def resolved_model(self) -> str:
        if self.embed_model:
            return self.embed_model
        from graphrag_toolkit.byokg_rag.config import ByoKGConfig
        return ByoKGConfig.embed_model


@dataclass(frozen=True)
class GraphQueryAgentConfig:
    """The LLM + graph-query baseline in place of BYOKG; off by default. graph is the
    Neptune Analytics graph it queries (neptune-graph://<graph id>)."""
    enabled: bool = False
    graph: Optional[str] = None
    # BYOKG's ceiling at its defaults: 2 KG-Linker + 12 exploration + 1 answer calls.
    max_calls: int = 15
    max_result_chars: int = 8000

    def __post_init__(self):
        for name in ('max_calls', 'max_result_chars'):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 2:
                raise ValueError(f'{name} must be an integer >= 2, got {value!r}')
        if self.enabled and not (self.graph or '').startswith('neptune-graph://'):
            raise ValueError(f'the graph-query baseline needs graph=neptune-graph://<graph id>, got {self.graph!r}')

    @property
    def graph_id(self) -> str:
        return self.graph[len('neptune-graph://'):]


@dataclass(frozen=True)
class AnswerSelectionConfig:
    """Rerank and prune the context, then answer with the grounded prompt; off
    reproduces the library defaults."""
    enabled: bool = False
    max_lines: int = 20

    def __post_init__(self):
        # Checked only when used, so a leftover setting cannot abort a baseline run.
        if self.enabled and (not isinstance(self.max_lines, int) or self.max_lines < 1):
            raise ValueError(f'context max_lines must be a positive integer, got {self.max_lines!r}')


GROUNDED_ANSWER_PROMPT = 'generate-response-qa-grounded'


@dataclass
class AnswerParts:
    """Built once per dataset and shared by every engine: loading the reranker is costly."""
    context_selector: Any = None
    prompt: Optional[str] = None
    reranker_model: Optional[str] = None


def build_answer_parts(answer: AnswerSelectionConfig) -> AnswerParts:
    if not answer.enabled:
        return AnswerParts()
    import torch
    from graphrag_toolkit.byokg_rag.graph_retrievers import ContextSelector, LocalGReranker
    from graphrag_toolkit.byokg_rag.utils import load_yaml

    reranker = LocalGReranker(device='cuda' if torch.cuda.is_available() else 'cpu')
    return AnswerParts(context_selector=ContextSelector(reranker, max_lines=answer.max_lines),
                       prompt=load_yaml('prompts/generation_prompts.yaml')[GROUNDED_ANSWER_PROMPT],
                       reranker_model=reranker.model_name)


def answer_selection_provenance(answer: AnswerSelectionConfig,
                                reranker_model: Optional[str]) -> Dict[str, Any]:
    # Settings only count when they are used, so the baseline's record stays stable.
    return {'enabled': answer.enabled,
            'max_lines': answer.max_lines if answer.enabled else None,
            'reranker': reranker_model if answer.enabled else None,
            'prompt': GROUNDED_ANSWER_PROMPT if answer.enabled else None}


EMBED_MAX_ATTEMPTS = 10


def embedding_cache_key(graph_sha256: str, model: str) -> str:
    """Directory name for a graph's embeddings: changes with the graph or the model."""
    return f"{graph_sha256[:16]}-{re.sub(r'[^A-Za-z0-9._-]', '_', model)}"


@dataclass
class RetrievalParts:
    """Built once per dataset and shared by every engine: embedding a graph is costly."""
    text_triplet_retriever: Any = None
    entity_matcher: Any = None  # None: the engine's default fuzzy matcher
    embedding_dim: Optional[int] = None


def build_retrieval_parts(graph: Dict[str, Any], retrieval: RetrievalConfig, region: Optional[str],
                          cache_dir: Optional[str]) -> RetrievalParts:
    if not (retrieval.needs_embeddings or retrieval.keep_verbatim_names):
        return RetrievalParts()
    from graphrag_toolkit.byokg_rag.config import ByoKGConfig
    from graphrag_toolkit.byokg_rag.graph_retrievers import TextTripletRetriever
    from graphrag_toolkit.byokg_rag.graphstore.graphstore import LocalKGStore
    from graphrag_toolkit.byokg_rag.indexing import FuzzyStringIndex, GraphEmbeddings, HybridEntityMatcher

    from botocore.config import Config

    store = LocalKGStore(graph)
    fuzzy = None
    if retrieval.keep_verbatim_names or retrieval.embedding_linking:
        # The index the engine builds by default, with the option under test.
        fuzzy = FuzzyStringIndex(keep_verbatim_names=retrieval.keep_verbatim_names)
        fuzzy.add(store.nodes())
    if not retrieval.needs_embeddings:
        return RetrievalParts(entity_matcher=fuzzy.as_entity_matcher())

    model_id = retrieval.resolved_model()
    # A graph is thousands of embedding calls: adaptive retries ride out throttling
    # that the default 5 attempts would turn into a failed build.
    kwargs = {'model_id': model_id,
              'config': Config(retries={'max_attempts': EMBED_MAX_ATTEMPTS, 'mode': 'adaptive'})}
    if region:
        kwargs['region_name'] = region
    embedding = ByoKGConfig.to_embedding(**kwargs)
    triplets = store.get_triplets()
    # Every named node, not only those in triplets, so one cached node table serves
    # any consumer of the graph's embeddings.
    embeddings = GraphEmbeddings.build(triplets, embedding, cache_dir, extra_nodes=store.nodes(),
                                       model_id=model_id)
    if retrieval.embedding_linking:
        entity_matcher = HybridEntityMatcher(fuzzy, embeddings.nodes, embedding)
    else:
        entity_matcher = fuzzy.as_entity_matcher() if fuzzy else None
    return RetrievalParts(
        text_triplet_retriever=(TextTripletRetriever(triplets, embeddings, embedding,
                                                     topk=retrieval.text_topk, lexical=retrieval.text_lexical)
                                if retrieval.text_retrieval else None),
        entity_matcher=entity_matcher,
        embedding_dim=embeddings.dim,
    )


def build_engine(graph: Dict[str, Any], model: Optional[str], region: Optional[str],
                 single_best_match: bool, parts: Optional[RetrievalParts] = None,
                 context_selector=None, split_entity_lines: bool = False,
                 traversal_steps: Optional[int] = None):
    """Engine with library defaults; only the graph store, LLM and any parts under
    test are supplied. traversal_steps, when set, replaces the agentic retriever's
    exploration steps per round (AgenticRetriever.max_num_iterations)."""
    from graphrag_toolkit.byokg_rag.byokg_query_engine import ByoKGQueryEngine
    from graphrag_toolkit.byokg_rag.config import ByoKGConfig
    from graphrag_toolkit.byokg_rag.graph_connectors import KGLinker
    from graphrag_toolkit.byokg_rag.graph_retrievers import EntityLinker
    from graphrag_toolkit.byokg_rag.graphstore.graphstore import LocalKGStore
    from graphrag_toolkit.byokg_rag.llm.bedrock_llms import BedrockGenerator

    import boto3

    validate_traversal_steps(traversal_steps)
    parts = parts or RetrievalParts()
    store = LocalKGStore(graph)
    # The client BedrockGenerator would build for itself (same region resolution),
    # wrapped so every Converse call's token usage is kept.
    client_region = region if region is not None else ByoKGConfig.region_name
    usage = UsageRecordingClient(lambda: boto3.client(
        'bedrock-runtime', **({'region_name': client_region} if client_region else {})))
    counter = CountingGenerator(BedrockGenerator(model_name=model, region_name=region, client=usage),
                                usage=usage)
    engine = ByoKGQueryEngine(
        graph_store=store, llm_generator=counter, single_best_match=single_best_match,
        entity_linker=EntityLinker(parts.entity_matcher) if parts.entity_matcher else None,
        # The linker the engine builds by default, with the option under test.
        kg_linker=(KGLinker(llm_generator=counter, graph_store=store, split_entity_lines=True)
                   if split_entity_lines else None),
        text_triplet_retriever=parts.text_triplet_retriever, context_selector=context_selector)
    if traversal_steps is not None:
        if not hasattr(engine.triplet_retriever, 'max_num_iterations'):
            raise TypeError(f'traversal_steps needs the agentic triplet retriever, got '
                            f'{type(engine.triplet_retriever).__name__}')
        engine.triplet_retriever.max_num_iterations = traversal_steps
    return engine, counter


def validate_traversal_steps(steps: Optional[int]) -> None:
    if steps is not None and (not isinstance(steps, int) or isinstance(steps, bool) or steps < 1):
        raise ValueError(f'traversal_steps must be a positive integer, got {steps!r}')


def _tree_sha256(root: str, suffixes: Sequence[str]) -> str:
    h = hashlib.sha256()
    # Pruning and sorting dirnames in place makes os.walk skip __pycache__ and visit
    # directories in a fixed order (sorting the walk itself would consume it first).
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d != '__pycache__')
        for name in sorted(filenames):
            if name.endswith(tuple(suffixes)):
                path = os.path.join(dirpath, name)
                h.update(os.path.relpath(path, root).encode())
                with open(path, 'rb') as f:
                    h.update(f.read())
    return h.hexdigest()


def _file_sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


# The benchmark's own code: scoring, preprocessing and orchestration. It lives in this
# repo, not in byokg_rag, so the package hash cannot see a scorer change.
BENCHMARK_CODE = (os.path.abspath(__file__),) + tuple(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'utils', name)
    for name in ('byokg_kgqa.py', 'bedrock_usage.py', 'graph_query_agent.py', 'kgqa_neptune.py', 'mcp_stdio.py'))


def provenance(counter, data_files: Optional[Dict[str, str]] = None,
               retrieval: Optional[RetrievalConfig] = None,
               data_sha256: Optional[Dict[str, str]] = None,
               embedding_dim: Optional[int] = None,
               answer_selection: Optional[Dict[str, Any]] = None,
               traversal: Optional[Dict[str, Any]] = None,
               graph_query_agent: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """What produced a result, so two runs can be shown to differ only in the code
    under test.

    Content hashes are the fingerprint: of the byokg-rag package and its prompts
    (the stack copies it in as source, with no version or .git), of this benchmark's
    own code, and of the data files actually loaded (data_files: {label: path}), so
    a scorer change or a wrong graph file at the expected path is visible. The git
    SHA (GRAPHRAG_TOOLKIT_GIT_SHA from build-tests.sh, else a local checkout) is
    recorded for humans but not trusted: '-dirty' stays the same across edits.

    'retrieval' records the optional retrieval changes, and the embedding model only
    when one is in use, so baseline and optimized runs fingerprint differently.
    'traversal' records the exploration steps per round the engine actually uses.
    data_sha256 skips re-hashing files the caller already hashed.
    """
    git_sha = os.environ.get('GRAPHRAG_TOOLKIT_GIT_SHA')
    if not git_sha:
        try:
            git_sha = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=os.path.dirname(__file__),
                                     check=True, capture_output=True, text=True).stdout.strip()
        except (OSError, subprocess.CalledProcessError):
            git_sha = None
    try:
        import graphrag_toolkit.byokg_rag as byokg_rag
        root = os.path.dirname(byokg_rag.__file__)
        source, prompts = _tree_sha256(root, ('.py', '.yaml')), _tree_sha256(root, ('.yaml',))
    except ImportError:
        source = prompts = None
    code = hashlib.sha256()
    for path in BENCHMARK_CODE:
        code.update(_file_sha256(path).encode())
    return {
        'git_sha': git_sha,
        'byokg_rag_source_sha256': source,
        'byokg_rag_prompts_sha256': prompts,
        'benchmark_code_sha256': code.hexdigest(),
        'data_sha256': data_sha256 if data_sha256 is not None else {
            label: _file_sha256(path) for label, path in (data_files or {}).items()},
        'inference': {name: getattr(counter, name, None) for name in (
            'model_name', 'max_new_tokens', 'inference_config', 'reasoning_config', 'max_retries')},
        'retrieval': retrieval_provenance(retrieval or RetrievalConfig(), embedding_dim),
        'answer_selection': answer_selection or answer_selection_provenance(AnswerSelectionConfig(), None),
        'traversal': traversal or {'steps': None},
        'graph_query_agent': graph_query_agent,
    }


def retrieval_provenance(retrieval: RetrievalConfig, embedding_dim: Optional[int]) -> Dict[str, Any]:
    record = asdict(retrieval)
    # Settings only count when they are used, so unused ones never split the fingerprint.
    record['embed_model'] = retrieval.resolved_model() if retrieval.needs_embeddings else None
    record['text_topk'] = retrieval.text_topk if retrieval.text_retrieval else None
    record['embedding_dim'] = embedding_dim
    return record


def linked_nodes(result) -> List[str]:
    """The nodes ByoKGQueryEngine seeds from one EntityLinker.link() result.

    Grouped results (List[List[str]], the single_best_match path) seed the first
    candidate per mention; flat results (List[str]) seed every node; a return_dict
    result seeds its hits.
    """
    if isinstance(result, dict):
        return [hit['document_id'] for hit in result['hits']]
    if isinstance(result, list) and result and all(isinstance(c, list) for c in result):
        return [candidates[0] for candidates in result if candidates]
    if isinstance(result, list) and all(isinstance(n, str) for n in result):
        return list(result)
    raise TypeError(f'unexpected EntityLinker.link() result: {result!r}')


def run_question(engine, counter: CountingGenerator, question: Question,
                 schema: Dict[str, Any], hops: Optional[int], iterations: int,
                 answer_prompt: Optional[str] = None) -> Dict[str, Any]:
    """Score one question. Exceptions are recorded, not raised, and count as misses.

    schema and hops are precomputed by run_benchmark, so nothing here can raise
    outside the try.
    """
    artifacts: List[Dict[str, List[str]]] = []
    linker = engine.kg_linker
    shadowed = 'parse_response' in vars(linker)  # normally a class attribute
    parse = linker.parse_response
    seeds: List[str] = []
    entity_linker = engine.entity_linker
    link_shadowed = 'link' in vars(entity_linker)
    link = entity_linker.link
    # The context before answer selection, so a miss can be told apart: retrieval
    # never found the answer, or selection dropped it.
    selector = getattr(engine, 'context_selector', None)
    retrieved: List[List[str]] = []
    if selector is not None:
        select_shadowed = 'select' in vars(selector)
        select = selector.select

    def recording_parse(response):
        parsed = parse(response)
        artifacts.append(parsed)
        return parsed

    def recording_link(*args, **kwargs):
        result = link(*args, **kwargs)
        seeds.extend(linked_nodes(result))
        return result

    def recording_select(query, context):
        retrieved.append(list(dict.fromkeys(context)))
        return select(query, context)

    record: Dict[str, Any] = {
        'id': question.id, 'question': question.question, 'answers': question.answers,
        'q_entities': question.q_entities, 'qtype': question.qtype, 'hops': hops,
    }
    linker.parse_response = recording_parse
    entity_linker.link = recording_link
    if selector is not None:
        selector.select = recording_select
    exploration = ExplorationRecorder(getattr(engine, 'triplet_retriever', None))
    usage = getattr(counter, 'usage', None)
    try:
        engine.schema = schema
        counter.calls = 0
        if usage is not None:
            usage.reset()
        start = time.monotonic()
        with exploration:
            context = engine.query(question.question, iterations=iterations)
        # answer_prompt is for the KG answer only; the LLM-only answer keeps the default.
        predictions, _ = engine.generate_response(question.question, '\n'.join(context),
                                                  task_prompt=answer_prompt)
        record.update(latency_s=round(time.monotonic() - start, 2), llm_calls=counter.calls,
                      predictions=predictions, context=context,
                      context_chars=sum(len(c) for c in context), error=None)
    except Exception as e:  # recorded per question; the run continues
        logger.exception('question %s failed', question.id)
        record.update(predictions=[], context=[], context_chars=0, latency_s=None,
                      llm_calls=None, error=f'{type(e).__name__}: {e}')
    finally:
        if shadowed:
            linker.parse_response = parse
        else:
            del linker.parse_response  # back to the class lookup, exactly as before
        if link_shadowed:
            entity_linker.link = link
        else:
            del entity_linker.link
        if selector is not None:
            if select_shadowed:
                selector.select = select
            else:
                del selector.select
    record['kg_linker_artifacts'] = artifacts
    # Tokens of every Converse call the KG path made, errored or not: it was billed.
    record['llm_tokens'] = usage.snapshot() if usage is not None else None
    record['exploration'] = exploration.rounds if exploration.enabled else None
    record['exploration_budget'] = exploration.budget if exploration.enabled else None
    # Mentions and draft answers both seed retrieval, so both count.
    record['linked_seeds'] = list(dict.fromkeys(seeds))
    record['seed_recall'] = seed_recall(question.q_entities, record['linked_seeds'])
    # The context before answer selection. A question that failed before selection
    # counts as not found, as in answer_in_context.
    if selector is not None:
        before = retrieved[-1] if retrieved else []
        record['retrieved_context_lines'] = len(before)
        record['answer_in_retrieved_context'] = answer_in_context(before, question.answers)
    return _finish_record(engine, usage, question, record)


def _finish_record(engine, usage: Optional[UsageRecordingClient], question: Question,
                   record: Dict[str, Any]) -> Dict[str, Any]:
    """Add the no-KG answer and every score to a record whose KG path has run."""
    # No-KG answer: the BYOKG answer prompt with an empty graph context. Feeds the
    # LLM-only baseline, MedQA's H@2 second guess and the showcase gate. Its own try,
    # so a throttle here cannot turn a BYOKG success into a miss; outside the timer
    # and the call count.
    if usage is not None:
        usage.reset()
    try:
        record['vanilla_predictions'], _ = engine.generate_response(question.question, '')
        record['vanilla_error'] = None
    except Exception as e:
        logger.exception('question %s: no-KG answer failed', question.id)
        record.update(vanilla_predictions=[], vanilla_error=f'{type(e).__name__}: {e}')
    record['vanilla_llm_tokens'] = usage.snapshot() if usage is not None else None

    record['hit'] = hit(record['predictions'], question.answers)
    record['vanilla_hit'] = hit(record['vanilla_predictions'], question.answers)
    # An errored KG path is a miss here too: H@2 must not fall back to the no-KG guess alone.
    record['hit@2'] = 0 if record['error'] else hit_at_2(
        record['predictions'], record['vanilla_predictions'], question.answers)
    record['f1'] = f1(record['predictions'], question.answers)
    record['answer_in_context'] = answer_in_context(record['context'], question.answers)
    # Set by run_question with answer selection; None on the other paths.
    record.setdefault('retrieved_context_lines', None)
    record.setdefault('answer_in_retrieved_context', None)
    record['showcase'] = showcase_reasons(record)
    return record


def run_agent_question(agent, engine, counter: CountingGenerator, question: Question,
                       schema: Dict[str, Any], hops: Optional[int]) -> Dict[str, Any]:
    """Score one question with the LLM + graph-query baseline in place of BYOKG's KG
    path; the record has BYOKG's fields, so both arms are scored identically."""
    usage = counter.usage
    record: Dict[str, Any] = {
        'id': question.id, 'question': question.question, 'answers': question.answers,
        'q_entities': question.q_entities, 'qtype': question.qtype, 'hops': hops,
    }
    usage.reset()
    start = time.monotonic()
    try:
        result = agent.answer(question.question, schema)
        record.update(latency_s=round(time.monotonic() - start, 2), llm_calls=result.calls,
                      predictions=result.predictions, context=result.context,
                      context_chars=sum(len(c) for c in result.context), error=None,
                      agent_trace=result.trace, agent_stop=result.stop)
    except Exception as e:  # recorded per question; the run continues
        logger.exception('question %s failed', question.id)
        record.update(predictions=[], context=[], context_chars=0, latency_s=None, llm_calls=None,
                      error=f'{type(e).__name__}: {e}', agent_trace=[], agent_stop=None)
    record.update(kg_linker_artifacts=[], llm_tokens=usage.snapshot(), exploration=None,
                  exploration_budget=None, linked_seeds=[], seed_recall=None)
    return _finish_record(engine, usage, question, record)


def run_once(engine, counter, questions: Sequence[Question], schemas: Dict[str, Any],
             hops: Dict[str, Optional[int]], metric: str, iterations: int,
             out_dir: str, run_key: Optional[str] = None,
             answer_prompt: Optional[str] = None,
             question_runner: Optional[Callable[..., Dict[str, Any]]] = None) -> Dict[str, Any]:
    os.makedirs(out_dir, exist_ok=True)
    records = []
    with open(os.path.join(out_dir, 'predictions.jsonl'), 'w', encoding='utf-8') as preds, \
            open(os.path.join(out_dir, 'showcase_candidates.jsonl'), 'w', encoding='utf-8') as show:
        for i, q in enumerate(questions, 1):
            record = (question_runner(q, schemas[q.id], hops[q.id]) if question_runner else
                      run_question(engine, counter, q, schemas[q.id], hops[q.id], iterations,
                                   answer_prompt=answer_prompt))
            records.append(record)
            preds.write(json.dumps(record) + '\n')
            if record['showcase']:
                show.write(json.dumps(record) + '\n')
            if i == ABORT_IF_FIRST_N_FAIL:
                # Either path failing throughout makes the run unusable (the error gate
                # would reject it at the end), so stop before paying for the rest.
                for field_ in ('error', 'vanilla_error'):
                    if all(r[field_] for r in records):
                        raise RuntimeError(f'first {i} questions all failed ({field_}); '
                                           f'last: {record[field_]}')
            if i % 25 == 0:
                logger.info('%s: %d/%d, running Hit %.1f', out_dir, i, len(questions),
                            100 * sum(r['hit'] for r in records) / i)
    summary = summarize(records, metric)
    summary['run_key'] = run_key
    with open(os.path.join(out_dir, 'summary.json'), 'w', encoding='utf-8') as f:
        json.dump(summary, f, indent=2)
    for count, field_ in (('n_errors', 'error'), ('n_vanilla_errors', 'vanilla_error')):
        if summary[count]:
            logger.warning('%s: %d/%d questions errored — see "%s" in predictions.jsonl',
                           out_dir, summary[count], summary['n'], field_)
    return summary


def aggregate(summaries: Sequence[Dict[str, Any]], metric: str) -> Dict[str, Any]:
    key = 'hit@2' if metric == 'hit@2' else 'hit'
    scores = [s[key] for s in summaries]
    # The repeats share one question list, so showcase counts are per run (mean) or
    # distinct questions across runs — never summed, which multiplies by the run count.
    distinct = set().union(*(s['showcase_ids'] for s in summaries))
    recalls = [s['seed_recall'] for s in summaries if s.get('seed_recall') is not None]
    return {'metric': key, 'runs': len(scores), 'mean': round(sum(scores) / len(scores), 1),
            'seed_recall_mean': round(sum(recalls) / len(recalls), 1) if recalls else None,
            'min': min(scores), 'max': max(scores), 'spread': round(max(scores) - min(scores), 1),
            'showcase_per_run_mean': round(sum(s['n_showcase'] for s in summaries) / len(summaries), 1),
            'showcase_distinct': len(distinct),
            'per_run': list(summaries)}


SINGLE_BEST_MATCH_SETTINGS = {'off': [False], 'on': [True], 'both': [False, True]}


def validate_config(single_best_match: str, runs: int, iterations: int) -> None:
    """Checked before any download or graph load, so a typo costs seconds, not ~7 GB."""
    if single_best_match not in SINGLE_BEST_MATCH_SETTINGS:
        raise ValueError(f'single_best_match must be one of {sorted(SINGLE_BEST_MATCH_SETTINGS)}, '
                         f'got {single_best_match!r}')
    for name, value in (('runs', runs), ('iterations', iterations)):
        if value < 1:
            raise ValueError(f'{name} must be >= 1, got {value}')


# More than this share of errored questions in any run — on the KG path or the no-KG
# baseline — fails the test, and keeps resume from reusing the run: the result would
# be measuring throttling or misconfiguration, not BYOKG.
MAX_ERROR_RATE = 0.05


def error_rates(summary: Dict[str, Any]) -> Dict[str, float]:
    return {'KG path': summary['n_errors'] / summary['n'],
            'no-KG baseline': summary['n_vanilla_errors'] / summary['n']}


def run_key(question_ids: Sequence[str], single_best_match: bool, iterations: int,
            prov: Dict[str, Any]) -> str:
    """Fingerprint of every input that determines a run's result.

    Inputs only: two runs with the same key can still differ by sampling or
    throttling; that is what the repeats and the error-rate gate are for. Content
    hashes, not git_sha, cover the code and data — a '-dirty' SHA does not change
    with further edits.
    """
    payload = {'question_ids': list(question_ids), 'single_best_match': single_best_match,
               'iterations': iterations, 'inference': prov['inference'],
               'byokg_rag_source': prov['byokg_rag_source_sha256'],
               'benchmark_code': prov['benchmark_code_sha256'], 'data': prov['data_sha256'],
               'retrieval': prov['retrieval'], 'answer_selection': prov['answer_selection'],
               'traversal': prov.get('traversal'), 'graph_query_agent': prov.get('graph_query_agent')}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def completed_run(run_dir: str, key: str) -> Optional[Dict[str, Any]]:
    """The summary of a finished, healthy run with this exact fingerprint, or None
    to run it.

    A summary.json left by a different configuration fails loudly rather than being
    reused or silently overwritten. One whose error rates exceed MAX_ERROR_RATE is
    rerun, so a throttled run is never carried forward.
    """
    path = os.path.join(run_dir, 'summary.json')
    if not os.path.exists(path):
        return None
    with open(path, encoding='utf-8') as f:
        summary = json.load(f)
    if summary.get('run_key') != key:
        raise RuntimeError(f'{path} was produced by a different configuration '
                           f'(run_key {summary.get("run_key")!r} != {key!r}); '
                           f'use a fresh output directory or --no-resume')
    unhealthy = {k: v for k, v in error_rates(summary).items() if v > MAX_ERROR_RATE}
    if unhealthy:
        logger.warning('%s: rerunning, error rates over %.0f%%: %s', run_dir,
                       100 * MAX_ERROR_RATE, unhealthy)
        return None
    return summary


def embedding_cache_dir(data_dir: str, graph_sha256: str, retrieval: RetrievalConfig) -> str:
    return os.path.join(data_dir, 'embeddings',
                        embedding_cache_key(graph_sha256, retrieval.resolved_model()))


def embedding_cache_complete(cache_dir: str) -> bool:
    # GraphEmbeddings writes vectors.npy last in each table.
    return all(os.path.exists(os.path.join(cache_dir, table, 'vectors.npy'))
               for table in ('nodes', 'relations'))


def _aws(*args: str) -> None:
    try:
        subprocess.run(['aws', 's3', *args], check=True, capture_output=True, text=True)
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f'aws s3 {" ".join(args)} failed: {e.stderr}') from e


def fetch_dataset(s3_uri: str, dataset: str, data_dir: str) -> None:
    """Download only this dataset's question and graph files.

    The prefix also holds ~5.5 GB of N-Triples and embedding pickles the runner
    never reads; a full sync would overflow the stack notebook's default 5 GB volume.
    """
    spec = DATASETS[dataset]
    for rel in (spec.questions_file, spec.graph_file):
        local = os.path.join(data_dir, rel)
        if os.path.exists(local):
            logger.info('already present: %s', local)
            continue
        os.makedirs(os.path.dirname(local), exist_ok=True)
        _aws('cp', f"{s3_uri.rstrip('/')}/{rel}", local)


def run_benchmark(dataset: str, data_dir: str, out: str, limit: Optional[int] = None,
                  seed: int = 0, runs: int = 3, single_best_match: str = 'both',
                  iterations: int = 2, model: Optional[str] = None, region: Optional[str] = None,
                  medqa_kg_filter: bool = True,
                  after_run: Optional[Callable[[str, str], None]] = None,
                  resume: bool = True,
                  retrieval: Optional[RetrievalConfig] = None,
                  answer_selection: Optional[AnswerSelectionConfig] = None,
                  before_embeddings: Optional[Callable[[str], None]] = None,
                  after_embeddings: Optional[Callable[[str], None]] = None,
                  traversal_steps: Optional[int] = None,
                  graph_query_agent: Optional[GraphQueryAgentConfig] = None,
                  neptune_s3_uri: Optional[str] = None) -> Dict[str, Any]:
    """Run every (single_best_match setting × repeat) and write aggregate.json.

    after_run(run_dir, relative_path) is called as each run finishes, so callers can
    persist completed runs before a later one crashes. With resume, a run whose
    summary.json already exists for the same fingerprint is reused, not rerun.
    answer_selection reranks and prunes the context and answers with the grounded
    prompt; the reranker is loaded once. retrieval switches on the optional retrieval
    changes; the embeddings text retrieval and embedding linking need are
    cached under data_dir/embeddings/<embedding_cache_key>. before_embeddings(cache_dir)
    runs before they are loaded or built (to fetch a shared cache) and
    after_embeddings(cache_dir) once they exist, before any question runs.
    traversal_steps sets the exploration steps per round (None: the library default);
    rounds are iterations. graph_query_agent runs the LLM + graph-query baseline
    instead of BYOKG, with its graph export published under neptune_s3_uri.
    """
    validate_config(single_best_match, runs, iterations)
    validate_traversal_steps(traversal_steps)
    agent_config = graph_query_agent or GraphQueryAgentConfig()
    if agent_config.enabled:
        if (retrieval or RetrievalConfig()) != RetrievalConfig() or traversal_steps is not None or (
                answer_selection is not None and answer_selection.enabled):
            raise ValueError('the graph-query baseline replaces BYOKG: run it with the BYOKG options off')
        if not neptune_s3_uri:
            raise ValueError('the graph-query baseline needs an S3 prefix for the graph export neptune.load reads')
    retrieval = retrieval or RetrievalConfig()
    spec = DATASETS[dataset]
    data_sha256 = {'questions': _file_sha256(os.path.join(data_dir, spec.questions_file)),
                   'graph': _file_sha256(os.path.join(data_dir, spec.graph_file))}
    with open(os.path.join(data_dir, spec.graph_file), encoding='utf-8') as f:
        graph = json.load(f)
    validate_graph(graph, spec.graph_file)
    questions = load_questions(dataset, data_dir)
    if dataset == 'medqa' and medqa_kg_filter:
        before = len(questions)
        questions = filter_answer_in_kg(questions, graph)
        logger.info('medqa: kept %d/%d questions whose answer is a KG node', len(questions), before)
    n_available = len(questions)
    questions = sample(questions, limit, seed)
    if not questions:
        raise ValueError(f'{dataset}: no questions to run (limit={limit})')
    logger.info('%s: %d questions, graph %s, schema %s, reference: %s', dataset,
                len(questions), spec.graph_file, spec.schema_mode, spec.paper_reference)

    # Both depend only on fixed inputs: compute once, not once per setting × run. Only
    # per_question schemas differ by question.
    shared = None if spec.schema_mode == 'per_question' else build_schema(
        spec.schema_mode, graph, questions[0])
    schemas = {q.id: shared or build_schema(spec.schema_mode, graph, q) for q in questions}
    hops = {q.id: hop_distance(graph, q.q_entities, q.a_entities) for q in questions}
    if agent_config.enabled:
        return run_graph_query_baseline(
            dataset, graph, data_sha256, questions, n_available, schemas, hops, data_dir, out, runs,
            model, region, resume, after_run, agent_config, neptune_s3_uri,
            {'limit': limit, 'seed': seed, 'runs': runs, 'region': region, 'medqa_kg_filter': medqa_kg_filter})
    cache_dir = (embedding_cache_dir(data_dir, data_sha256['graph'], retrieval)
                 if retrieval.needs_embeddings else None)
    if cache_dir and before_embeddings:
        before_embeddings(cache_dir)
    parts = build_retrieval_parts(graph, retrieval, region, cache_dir)
    if cache_dir and after_embeddings:
        after_embeddings(cache_dir)
    answer_selection = answer_selection or AnswerSelectionConfig()
    answer = build_answer_parts(answer_selection)

    settings = SINGLE_BEST_MATCH_SETTINGS[single_best_match]
    report = {'dataset': dataset, 'n_questions': len(questions),
              # n_questions < n_available means a seeded sample of the set.
              'n_available': n_available,
              'question_ids': [q.id for q in questions], 'paper_reference': spec.paper_reference,
              'config': {'limit': limit, 'seed': seed, 'runs': runs, 'iterations': iterations,
                         'single_best_match': single_best_match, 'region': region,
                         'medqa_kg_filter': medqa_kg_filter, 'traversal_steps': traversal_steps},
              'settings': {}}
    for sbm in settings:
        # Drop the previous engine (and its node index) before building the next.
        engine = counter = None
        engine, counter = build_engine(graph, model, region, sbm, parts, answer.context_selector,
                                       split_entity_lines=retrieval.split_entity_lines,
                                       traversal_steps=traversal_steps)
        tag = f"single_best_match-{'on' if sbm else 'off'}"
        report['config']['model'] = counter.model_name
        if 'provenance' not in report:  # once: it hashes the byokg-rag package
            report['provenance'] = provenance(
                counter, retrieval=retrieval, data_sha256=data_sha256, embedding_dim=parts.embedding_dim,
                answer_selection=answer_selection_provenance(answer_selection, answer.reranker_model),
                traversal={'steps': getattr(getattr(engine, 'triplet_retriever', None),
                                            'max_num_iterations', None)})
        prov = report['provenance']
        key = run_key(report['question_ids'], sbm, iterations, prov)
        summaries = []
        for r in range(1, runs + 1):
            rel = os.path.join(dataset, tag, f'run{r}')
            done = completed_run(os.path.join(out, rel), key) if resume else None
            if done:
                logger.info('%s: already complete with this configuration, reusing', rel)
                summaries.append(done)
                continue
            summaries.append(run_once(engine, counter, questions, schemas, hops, spec.metric,
                                      iterations, os.path.join(out, rel), run_key=key,
                                      answer_prompt=answer.prompt))
            if after_run:
                after_run(os.path.join(out, rel), rel)
        report['settings'][tag] = aggregate(summaries, spec.metric)

    agg_path = os.path.join(out, dataset, 'aggregate.json')
    with open(agg_path, 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2)
    for tag, agg in report['settings'].items():
        logger.info('%s %s: %s %.1f (min %.1f, max %.1f over %d runs) | %s', dataset, tag,
                    agg['metric'], agg['mean'], agg['min'], agg['max'], agg['runs'],
                    spec.paper_reference)
    return report


GRAPH_QUERY_TAG = 'graph-query-agent'


def _neptune_clients(region: Optional[str]):
    import boto3
    from botocore.config import Config
    region = region or boto3.session.Session().region_name
    # Queries get the usual retries; a load runs for minutes and must never be resent.
    query = boto3.client('neptune-graph', region_name=region,
                         config=Config(read_timeout=300, retries={'total_max_attempts': 3, 'mode': 'standard'}))
    load = boto3.client('neptune-graph', region_name=region,
                        config=Config(read_timeout=3600, retries={'total_max_attempts': 1, 'mode': 'standard'}))
    return region, query, load


def prepare_neptune_graph(graph: Dict[str, Any], dataset: str, graph_sha256: str, data_dir: str,
                          s3_uri: str, config: GraphQueryAgentConfig, region: Optional[str]):
    """Export the graph (once per graph file), publish it under s3_uri/neptune/ and load
    it into config's graph unless it already holds it. Returns the NeptuneGraph, the
    export manifest and the loaded counts."""
    from benchmarks.utils import kgqa_neptune
    key = kgqa_neptune.export_key(graph_sha256)
    local = os.path.join(data_dir, 'neptune', key)
    manifest_path = os.path.join(local, 'manifest.json')
    if os.path.exists(manifest_path):
        with open(manifest_path, encoding='utf-8') as f:
            manifest = json.load(f)
    else:
        manifest = kgqa_neptune.export_csv(graph, local, dataset, graph_sha256,
                                           temporal_qualifiers=DATASETS[dataset].schema_mode == 'base_relations')
    s3_prefix = f"{s3_uri.rstrip('/')}/neptune/{key}"
    s3 = _s3_client()
    if kgqa_neptune.published_manifest(s3, s3_prefix) is None:
        kgqa_neptune.upload_export(s3, local, s3_prefix)
    region, query_client, load_client = _neptune_clients(region)
    neptune = kgqa_neptune.NeptuneGraph(query_client, config.graph_id, load_client=load_client)
    counts = kgqa_neptune.ensure_loaded(neptune, manifest, s3_prefix, region)
    return neptune, manifest, counts, region


def run_graph_query_baseline(dataset: str, graph: Dict[str, Any], data_sha256: Dict[str, str],
                             questions: Sequence[Question], n_available: int, schemas: Dict[str, Any],
                             hops: Dict[str, Optional[int]], data_dir: str, out: str, runs: int,
                             model: Optional[str], region: Optional[str], resume: bool,
                             after_run: Optional[Callable[[str, str], None]],
                             config: GraphQueryAgentConfig, s3_uri: str,
                             base_config: Dict[str, Any]) -> Dict[str, Any]:
    """run_benchmark's path for the LLM + graph-query baseline: one setting, scored and
    written like BYOKG's, and a check after the runs that the graph is unchanged."""
    from benchmarks.utils.graph_query_agent import (
        NEPTUNE_MCP_COMMAND, SYSTEM_PROMPT, GraphQueryAgent, neptune_server_env)
    from benchmarks.utils.mcp_stdio import McpStdioClient

    spec = DATASETS[dataset]
    neptune, manifest, counts, region_name = prepare_neptune_graph(
        graph, dataset, data_sha256['graph'], data_dir, s3_uri, config, region)
    # The no-KG answer comes from BYOKG's own engine, so both arms share that baseline.
    engine, counter = build_engine(graph, model, region, False)
    report = {'dataset': dataset, 'n_questions': len(questions), 'n_available': n_available,
              'question_ids': [q.id for q in questions], 'paper_reference': spec.paper_reference,
              'config': {**base_config, 'model': counter.model_name, 'graph_query_agent': True},
              'settings': {}}
    tag_dir = os.path.join(out, dataset, GRAPH_QUERY_TAG)
    os.makedirs(tag_dir, exist_ok=True)
    # One attempt per query: the server's boto3 client would otherwise resend a query
    # that outruns its 60 s read timeout while the first copy keeps a graph worker busy.
    env = neptune_server_env(os.environ, NEPTUNE_ENDPOINT=config.graph, AWS_REGION=region_name,
                             AWS_DEFAULT_REGION=region_name, AWS_MAX_ATTEMPTS='1', FASTMCP_LOG_LEVEL='ERROR')
    with McpStdioClient(NEPTUNE_MCP_COMMAND, env=env, stderr_path=os.path.join(tag_dir, 'mcp-server.log')) as tools:
        # BYOKG's output cap and retries, so throttling or long answers don't favor one arm.
        max_tokens, max_retries = counter.max_new_tokens, counter.max_retries  # BedrockGenerator's
        agent = GraphQueryAgent(counter.usage, counter.model_name, tools,
                                temporal_qualifiers=manifest['temporal_qualifiers'],
                                max_calls=config.max_calls, max_result_chars=config.max_result_chars,
                                max_tokens=max_tokens, max_retries=max_retries, on_slow_query=neptune.cancel)
        report['provenance'] = provenance(counter, data_sha256=data_sha256, graph_query_agent={
            'max_calls': config.max_calls, 'max_result_chars': config.max_result_chars,
            'max_tokens': max_tokens, 'max_retries': max_retries,
            'mcp_server': ' '.join(NEPTUNE_MCP_COMMAND), 'server_info': tools.server_info,
            'system_prompt_sha256': hashlib.sha256(SYSTEM_PROMPT.encode()).hexdigest(),
            'export': {k: manifest[k] for k in ('graph_sha256', 'export_version', 'nodes', 'edges')}})
        key = run_key(report['question_ids'], None, None, report['provenance'])
        summaries = []
        for r in range(1, runs + 1):
            rel = os.path.join(dataset, GRAPH_QUERY_TAG, f'run{r}')
            done = completed_run(os.path.join(out, rel), key) if resume else None
            if done:
                logger.info('%s: already complete with this configuration, reusing', rel)
                summaries.append(done)
                continue
            summaries.append(run_once(
                engine, counter, questions, schemas, hops, spec.metric, 0, os.path.join(out, rel), run_key=key,
                question_runner=lambda q, schema, hop: run_agent_question(agent, engine, counter, q, schema, hop)))
            if after_run:
                after_run(os.path.join(out, rel), rel)
    if neptune.counts() != counts:
        raise RuntimeError(f'graph {config.graph_id} changed during the run ({neptune.counts()} != {counts})')
    report['settings'][GRAPH_QUERY_TAG] = aggregate(summaries, spec.metric)
    with open(os.path.join(out, dataset, 'aggregate.json'), 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2)
    return report


# --- integration-tests stack entry point -------------------------------------

RESULTS_DIR = os.path.join('benchmark-results', 'byokg-kgqa')


def dataset_limit(dataset: str) -> Optional[int]:
    """BYOKG_<DATASET>_LIMIT, else the harness-wide BENCHMARK_QA_LIMIT.

    One suite run covers all four datasets, and the global limit samples every one of
    them — including CronQuestions, whose references are on its full 600. The
    per-dataset variable samples WebQSP and CWQ while the others run in full.
    """
    specific = env_int(f'BYOKG_{dataset.upper()}_LIMIT', None)
    return specific if specific is not None else env_int('BENCHMARK_QA_LIMIT', None)


def answer_selection_from_env() -> AnswerSelectionConfig:
    if not env_bool('BYOKG_ANSWER_SELECTION', False):
        return AnswerSelectionConfig()  # BYOKG_CONTEXT_MAX_LINES is not read
    return AnswerSelectionConfig(enabled=True, max_lines=env_int('BYOKG_CONTEXT_MAX_LINES', 20))


def retrieval_from_env() -> RetrievalConfig:
    return RetrievalConfig(
        text_retrieval=env_bool('BYOKG_TEXT_RETRIEVAL', False),
        embedding_linking=env_bool('BYOKG_EMBEDDING_LINKING', False),
        keep_verbatim_names=env_bool('BYOKG_KEEP_VERBATIM_NAMES', False),
        split_entity_lines=env_bool('BYOKG_SPLIT_ENTITY_LINES', False),
        text_lexical=env_bool('BYOKG_TEXT_LEXICAL', False),
        text_topk=env_int('BYOKG_TEXT_TOPK', 10),
        embed_model=env_string('BYOKG_EMBED_MODEL', None),
    )


def _s3_client():
    import boto3
    return boto3.client('s3')


def _split_s3_uri(uri: str):
    if not uri.startswith('s3://'):
        raise ValueError(f'expected an s3:// URI, got {uri!r}')
    bucket, _, key = uri[len('s3://'):].partition('/')
    return bucket, key


def _vectors_last(path: str):
    # vectors.npy marks a cache complete, so it moves last in both directions.
    return (path.endswith('vectors.npy'), path)


def sync_embedding_cache(s3_uri: str, local_dir: str, upload: bool) -> None:
    """Fetch (or publish) one graph's embedding cache under <s3_uri>/embeddings/<key>/.

    Embedding a graph is thousands of model calls, so later stacks reuse the first
    stack's vectors instead of recomputing them. A prefix with no objects yet fetches
    nothing, and the cache is built locally. In-progress checkpoints are not published.
    """
    bucket, prefix = _split_s3_uri(f"{s3_uri.rstrip('/')}/embeddings/{os.path.basename(local_dir)}/")
    client = _s3_client()
    if upload:
        files = [os.path.join(root, name) for root, _, names in os.walk(local_dir) for name in names]
        rels = [os.path.relpath(f, local_dir).replace(os.sep, '/') for f in files]
        for rel in sorted((r for r in rels if 'partial' not in r.split('/')), key=_vectors_last):
            client.upload_file(os.path.join(local_dir, *rel.split('/')), bucket, prefix + rel)
        return
    keys = [obj['Key'] for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix)
            for obj in page.get('Contents', []) if not obj['Key'].endswith('/')]  # skip folder markers
    root = os.path.abspath(local_dir)
    downloads = []
    for key in sorted(keys, key=_vectors_last):
        dest = os.path.abspath(os.path.join(root, *key[len(prefix):].split('/')))
        if os.path.commonpath([root, dest]) != root:  # e.g. a '..' segment in the key
            raise ValueError(f'S3 key {key!r} resolves outside {root}')
        downloads.append((key, dest))
    for key, dest in downloads:
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        client.download_file(bucket, key, dest)
    logger.info('fetched %d embedding cache files from s3://%s/%s', len(keys), bucket, prefix)


def fetch_embedding_cache(s3_uri: str, cache_dir: str) -> bool:
    """Fetch the shared cache unless a complete one is already local; return whether
    a complete cache is now local."""
    if not embedding_cache_complete(cache_dir):
        sync_embedding_cache(s3_uri, cache_dir, upload=False)
    return embedding_cache_complete(cache_dir)


def run_byokg_kgqa_test(handler: IntegrationTestHandler, params: Dict[str, Any], dataset: str):
    s3_uri = env_string('BYOKG_DATA_S3_URI')  # required: no silent local fallback on the stack
    data_dir = env_string('BYOKG_DATA_DIR', 'byokg-data')
    config = dict(
        limit=dataset_limit(dataset),
        runs=env_int('BYOKG_KGQA_RUNS', 3),
        single_best_match=env_string('BYOKG_SINGLE_BEST_MATCH', 'both'),
        iterations=env_int('BYOKG_MAX_ITERATIONS', 2),
        traversal_steps=env_int('BYOKG_TRAVERSAL_STEPS', None),
    )
    validate_config(config['single_best_match'], config['runs'], config['iterations'])
    validate_traversal_steps(config['traversal_steps'])
    retrieval = retrieval_from_env()
    answer_selection = answer_selection_from_env()
    # The stack's own Neptune Analytics graph unless another one is named.
    graph_query_agent = GraphQueryAgentConfig(
        enabled=env_bool('BYOKG_GRAPH_QUERY_AGENT', False),
        graph=env_string('BYOKG_NEPTUNE_GRAPH', None) or env_string('GRAPH_STORE', None),
        max_calls=env_int('BYOKG_AGENT_MAX_CALLS', 15))
    fetch_dataset(s3_uri, dataset, data_dir)
    shared = {}

    def fetch_embeddings(cache_dir: str) -> None:
        shared['complete'] = fetch_embedding_cache(s3_uri, cache_dir)

    def publish_embeddings(cache_dir: str) -> None:
        # Published as soon as it exists: a later crash must not cost the embedding calls.
        if not shared.get('complete'):
            sync_embedding_cache(s3_uri, cache_dir, upload=True)

    def upload_run(run_dir: str, rel: str) -> None:
        # Each finished run is persisted now: the notebook volume is ephemeral, and a
        # crash in a later run must not take the completed ones with it.
        upload_benchmark_results_to_s3(run_dir, f'byokg-kgqa/{rel}')

    report = run_benchmark(
        dataset, data_dir, RESULTS_DIR, **config,
        model=env_string('TEST_RESPONSE_LLM', None),
        region=env_string('AWS_REGION_NAME', None),
        after_run=upload_run,
        retrieval=retrieval,
        answer_selection=answer_selection,
        before_embeddings=fetch_embeddings,
        after_embeddings=publish_embeddings,
        graph_query_agent=graph_query_agent,
        neptune_s3_uri=s3_uri,
    )
    for tag, agg in report['settings'].items():
        handler.add_output(f"{tag}.{agg['metric']}", agg['mean'])
        handler.add_output(f'{tag}.spread', agg['spread'])
        handler.add_output(f'{tag}.showcase_distinct', agg['showcase_distinct'])
        handler.add_output(f'{tag}.seed_recall', agg['seed_recall_mean'])
        # Published scores were measured with other models (and, where the reference
        # key is suffixed, other question sets): context for a reader, not a
        # like-for-like comparison, hence the paper_ prefix.
        for model, scores in DATASETS[dataset].references.items():
            for kind, value in scores.items():
                handler.add_output(f'{tag}.paper_delta_vs_{model}_{kind}',
                                   round(agg['mean'] - value, 1))
    handler.add_output('provenance', report['provenance'])

    # Adds aggregate.json; re-uploading the already-persisted runs is idempotent.
    upload_benchmark_results_to_s3(os.path.join(RESULTS_DIR, dataset), f'byokg-kgqa/{dataset}')

    runs = [(tag, i, s) for tag, agg in report['settings'].items()
            for i, s in enumerate(agg['per_run'], 1)]

    class ByokgKgqaAssertions(unittest.TestCase):
        def test_error_rate_is_low(self):
            """Every run's errored share is within MAX_ERROR_RATE, on the KG path and on
            the no-KG baseline the KG-vs-no-KG comparison rests on"""
            for tag, i, s in runs:
                for path, rate in error_rates(s).items():
                    self.assertLessEqual(rate, MAX_ERROR_RATE,
                                         f'{tag} run{i}: {path} errored on {rate:.1%} of questions')

        def test_scores_are_plausible(self):
            """Aggregate scores are percentages"""
            for tag, agg in report['settings'].items():
                self.assertTrue(0.0 <= agg['mean'] <= 100.0, f"{tag}: mean {agg['mean']}")

    handler.run_assertions(ByokgKgqaAssertions)


class _ByokgKgqaBaseline(IntegrationTestBase):
    dataset: str = ''

    @property
    def description(self):
        return (f'BYOKG KGQA baseline on {self.dataset}; '
                f'reference: {DATASETS[self.dataset].paper_reference}')

    def _run_test(self, handler: IntegrationTestHandler, params: Dict[str, Any]):
        run_byokg_kgqa_test(handler, params, self.dataset)


class WebqspByokgKgqa(_ByokgKgqaBaseline):
    dataset = 'webqsp'


class CwqByokgKgqa(_ByokgKgqaBaseline):
    dataset = 'cwq'


class CronquestionsByokgKgqa(_ByokgKgqaBaseline):
    dataset = 'cronquestions'


class MedqaByokgKgqa(_ByokgKgqaBaseline):
    dataset = 'medqa'


# --- local CLI ---------------------------------------------------------------

def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--dataset', required=True, choices=sorted(DATASETS))
    p.add_argument('--data-dir', default=DEFAULT_DATA_DIR)
    p.add_argument('--s3-data', help="fetch this dataset's files from this S3 prefix into --data-dir")
    p.add_argument('--out', default=RESULTS_DIR)
    p.add_argument('--s3-out', help='sync --out to this S3 prefix when done')
    p.add_argument('--limit', type=int, help='seeded random subset size (default: all)')
    p.add_argument('--seed', type=int, default=0)
    p.add_argument('--runs', type=int, default=3, help='repeats per setting, for the noise floor')
    p.add_argument('--single-best-match', choices=['off', 'on', 'both'], default='both')
    p.add_argument('--iterations', type=int, default=2, help='retrieval iterations (library default 2)')
    p.add_argument('--traversal-steps', type=int,
                   help='exploration steps per retrieval iteration (default: the library default, 3)')
    p.add_argument('--model', help='Bedrock model id (default: ByoKGConfig.llm_model)')
    p.add_argument('--region')
    p.add_argument('--no-medqa-kg-filter', action='store_true',
                   help='keep MedQA questions whose answer is not a KG node')
    p.add_argument('--no-resume', action='store_true',
                   help='rerun runs that already have a summary.json for this configuration')
    p.add_argument('--text-retrieval', action='store_true',
                   help='merge text-based triplet retrieval with agentic retrieval')
    p.add_argument('--text-topk', type=int, default=10, help='triplets from text retrieval')
    p.add_argument('--text-lexical', action='store_true',
                   help='fuse BM25 with the embedding ranking in text retrieval (needs --text-retrieval)')
    p.add_argument('--embedding-linking', action='store_true',
                   help='link entities by embedding as well as fuzzy matching')
    p.add_argument('--keep-verbatim-names', action='store_true',
                   help='when fuzzy matching leaves a mention unlinked, link the names written in it')
    p.add_argument('--split-entity-lines', action='store_true',
                   help='also link each part of an extracted line that lists several entities')
    p.add_argument('--embed-model', help='embedding model id (default: ByoKGConfig.embed_model)')
    p.add_argument('--answer-selection', action='store_true',
                   help='rerank and prune the context, then answer with the grounded prompt')
    p.add_argument('--context-max-lines', type=int, default=20,
                   help='context lines kept by answer selection, plus up to as many lines chained to them')
    p.add_argument('--graph-query-agent', action='store_true',
                   help='run the LLM + graph-query baseline (Neptune MCP server) instead of BYOKG; '
                        'needs --neptune-graph and --s3-data')
    p.add_argument('--neptune-graph', help='neptune-graph://<graph id> the baseline loads and queries')
    p.add_argument('--agent-max-calls', type=int, default=15, help="the baseline's LLM calls per question")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    args = parse_args(argv)
    validate_config(args.single_best_match, args.runs, args.iterations)
    validate_traversal_steps(args.traversal_steps)
    retrieval = RetrievalConfig(text_retrieval=args.text_retrieval,
                                embedding_linking=args.embedding_linking,
                                keep_verbatim_names=args.keep_verbatim_names,
                                split_entity_lines=args.split_entity_lines,
                                text_lexical=args.text_lexical,
                                text_topk=args.text_topk, embed_model=args.embed_model)
    if args.s3_data:
        fetch_dataset(args.s3_data, args.dataset, args.data_dir)
    # Reuse vectors a stack already paid for instead of re-embedding the graph.
    fetch = ((lambda cache_dir: fetch_embedding_cache(args.s3_data, cache_dir))
             if args.s3_data and retrieval.needs_embeddings else None)
    run_benchmark(args.dataset, args.data_dir, args.out, limit=args.limit, seed=args.seed,
                  runs=args.runs, single_best_match=args.single_best_match,
                  iterations=args.iterations, model=args.model, region=args.region,
                  medqa_kg_filter=not args.no_medqa_kg_filter, resume=not args.no_resume,
                  retrieval=retrieval, before_embeddings=fetch,
                  answer_selection=AnswerSelectionConfig(enabled=args.answer_selection,
                                                         max_lines=args.context_max_lines),
                  traversal_steps=args.traversal_steps,
                  graph_query_agent=GraphQueryAgentConfig(enabled=args.graph_query_agent,
                                                          graph=args.neptune_graph,
                                                          max_calls=args.agent_max_calls),
                  neptune_s3_uri=args.s3_data)
    if args.s3_out:
        _aws('sync', args.out, args.s3_out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
