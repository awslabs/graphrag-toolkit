# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for auto-tuning batch extraction in ExtractionPipeline.

These tests avoid launching the real ProcessPoolExecutor by stubbing
``_run_extractor_round`` (which is the boundary where worker processes would be
spawned). The focus is on the auto-tuning orchestration: detection/dispatch,
incremental chunking, bucket filling, round submission, and consolidation.
"""

import pytest
from unittest.mock import Mock, patch
from llama_index.core.llms import MockLLM
from llama_index.core.schema import Document, TextNode, NodeRelationship, RelatedNodeInfo

from graphrag_toolkit.lexical_graph.utils import LLMCache
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig
from graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base import BatchExtractorBase
from graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline import ExtractionPipeline


class _StubBatchExtractor(BatchExtractorBase):
    """Minimal concrete batch extractor for detection/dispatch tests."""

    @classmethod
    def class_name(cls) -> str:
        return "_StubBatchExtractor"

    def _get_json(self, node, llm, inference_parameters):
        return {}

    def _run_non_batch_extractor(self, nodes):
        return list(nodes)

    def _update_node(self, node, node_metadata_map):
        return node


def make_batch_extractor(auto_tune=False, max_batch_size=100):
    config = BatchConfig(
        role_arn="arn:aws:iam::123456789012:role/test-role",
        region="us-east-1",
        bucket_name="test-bucket",
        max_batch_size=max_batch_size,
        auto_tune=auto_tune,
        scheduling="waves",
    )
    llm = LLMCache(llm=MockLLM(), enable_cache=False)
    return _StubBatchExtractor(
        batch_config=config,
        llm=llm,
        prompt_template="prompt",
        description="Test",
    )


def make_source_documents(num_docs):
    """Build source documents, each already carrying one chunk TextNode with a
    SOURCE relationship (so no node parser is required)."""
    docs = []
    for d in range(num_docs):
        source = Document(text=f"source-{d}", id_=f"src-{d}")
        node = TextNode(text=f"chunk-{d}", id_=f"chunk-{d}")
        node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(
            node_id=f"src-{d}", metadata={}
        )
        docs.append(node)
    return docs


def make_multichunk_documents(chunk_counts):
    """Build pre-chunked inputs where document i already has ``chunk_counts[i]``
    chunk TextNodes sharing one SOURCE id. No node parser runs, so the chunk
    count per document is exactly as specified."""
    nodes = []
    for d, count in enumerate(chunk_counts):
        for c in range(count):
            node = TextNode(text=f"doc{d}-chunk{c}", id_=f"doc{d}-chunk{c}")
            node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(
                node_id=f"src-{d}", metadata={}
            )
            nodes.append(node)
    return nodes


class TestAutoTuneDetection:
    def test_auto_tune_disabled_by_default(self):
        pipeline = ExtractionPipeline(components=[make_batch_extractor(auto_tune=False)])
        assert pipeline._auto_tune is False

    def test_auto_tune_enabled_from_batch_config(self):
        pipeline = ExtractionPipeline(components=[make_batch_extractor(auto_tune=True)])
        assert pipeline._auto_tune is True

    def test_no_batch_extractor_means_no_auto_tune(self):
        pipeline = ExtractionPipeline(components=[])
        assert pipeline._auto_tune is False
        assert pipeline._batch_config is None


class TestDispatch:
    def test_disabled_uses_fixed_batch_path(self):
        pipeline = ExtractionPipeline(components=[make_batch_extractor(auto_tune=False)])
        with patch.object(pipeline, "_extract_fixed_batch", return_value=iter([])) as fixed, \
             patch.object(pipeline, "_extract_auto_tuned", return_value=iter([])) as auto:
            list(pipeline.extract([Document(text="d")]))
            fixed.assert_called_once()
            auto.assert_not_called()

    def test_enabled_uses_auto_tuned_path(self):
        pipeline = ExtractionPipeline(components=[make_batch_extractor(auto_tune=True)])
        with patch.object(pipeline, "_extract_fixed_batch", return_value=iter([])) as fixed, \
             patch.object(pipeline, "_extract_auto_tuned", return_value=iter([])) as auto:
            list(pipeline.extract([Document(text="d")]))
            auto.assert_called_once()
            fixed.assert_not_called()


class TestAutoTunedRounds:
    """Exercise the streaming/bucket/round orchestration with the extractor tail
    stubbed so no worker processes are spawned. The stub returns its input nodes
    unchanged, so output chunk identity can be compared to input.

    The pipeline caps num_workers at cpu_count(), so cpu_count is pinned above
    every worker count used here to keep round shapes independent of the host."""

    @pytest.fixture(autouse=True)
    def _enough_cores(self):
        with patch(
            'graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline.multiprocessing.cpu_count',
            return_value=8,
        ):
            yield

    def _run(self, pipeline, docs):
        captured_rounds = []

        def fake_round(round_buckets, extractor_transforms):
            captured_rounds.append([[n.node_id for n in b] for b in round_buckets])
            for bucket in round_buckets:
                for node in bucket:
                    yield node

        with patch.object(pipeline, "_run_extractor_round", side_effect=fake_round):
            output = list(pipeline.extract(docs))
        return output, captured_rounds

    def test_small_input_consolidates_to_single_round(self):
        # max_batch_size large, few docs -> one consolidated job at exhaustion.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=25000)],
            num_workers=4,
        )
        docs = make_source_documents(5)
        output, rounds = self._run(pipeline, docs)

        assert len(rounds) == 1          # single submission round
        assert len(rounds[0]) == 1       # consolidated into one job
        assert len(rounds[0][0]) == 5    # all 5 chunks
        assert len(output) == 5

    def test_full_buckets_trigger_round(self):
        # max_batch_size=100, num_workers=2, capacity 200. 250 chunks => one full
        # round of 200, then a 50-chunk tail. 50 < BEDROCK_MIN(100), so the tail
        # is re-split with the round ([125,125]) rather than a sub-min round.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        docs = make_source_documents(250)
        output, rounds = self._run(pipeline, docs)

        assert len(rounds) == 1
        assert sorted(len(b) for b in rounds[0]) == [125, 125]
        assert sum(len(b) for r in rounds for b in r) == 250
        assert len(output) == 250

    def test_chunk_equivalence_all_nodes_processed(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        docs = make_source_documents(300)
        output, rounds = self._run(pipeline, docs)

        # Every input chunk is submitted exactly once (ids are rewritten by the
        # IdRewriter, so compare counts and uniqueness rather than raw ids).
        submitted = [nid for r in rounds for bucket in r for nid in bucket]
        assert len(submitted) == 300
        assert len(set(submitted)) == 300
        assert len(output) == 300

    def test_full_rounds_stay_within_max_batch_size(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=3,
        )
        docs = make_source_documents(600)
        _, rounds = self._run(pipeline, docs)

        assert len(rounds) == 2
        for r in rounds:
            for bucket in r:
                assert len(bucket) <= 100

    def test_never_more_jobs_than_num_workers(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        docs = make_source_documents(500)
        _, rounds = self._run(pipeline, docs)

        for r in rounds:
            assert len(r) <= 2

    def test_empty_input_yields_nothing(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        output, rounds = self._run(pipeline, [])
        assert output == []
        assert rounds == []

    def test_batch_size_acts_as_document_cap(self):
        # Explicit batch_size=2 caps documents per round. 5 single-chunk docs
        # would flush after docs 2 and 4; the final 1-chunk tail (< BEDROCK_MIN)
        # merges into the previous round, yielding 2 emitted rounds.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=25000)],
            num_workers=2,
            batch_size=2,
        )
        assert pipeline._explicit_batch_size == 2
        docs = make_source_documents(5)
        _, rounds = self._run(pipeline, docs)
        # Rounds: [2] then [2 + merged 1 = 3]. All 5 chunks submitted.
        assert len(rounds) == 2
        assert sum(len(b) for r in rounds for b in r) == 5

    def test_sub_min_tail_merges_into_previous_round(self):
        # num_workers=1, max_batch_size=100. Doc A (60) is below the Bedrock
        # minimum, so doc B (60) overshooting does NOT flush it as a sub-min
        # round; both accumulate, the round drains 100, and the 20-chunk tail
        # merges back into it -> a single 120-chunk job, batched rather than two
        # sub-min rounds that would both fall back to synchronous extraction.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=1,
        )
        docs = make_multichunk_documents([60, 60])
        output, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == [[120]]
        assert sum(len(b) for r in rounds for b in r) == 120

    def test_sub_min_tail_is_spread_across_the_held_round(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=125)],
            num_workers=4,
        )
        docs = make_multichunk_documents([450, 60])
        _, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == [[128, 128, 127, 127]]

    def test_sub_min_tail_can_add_a_job_to_a_short_held_round(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=1000)],
            num_workers=2,
            batch_size=1,
        )
        docs = make_multichunk_documents([150, 60])
        _, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == [[105, 105]]

    def test_tail_not_merged_when_it_would_exceed_bedrock_max(self):
        # The tail-merge must never grow a job past Bedrock's hard per-job limit.
        # BEDROCK_MAX_BATCH_SIZE is patched low so the guard fires with small data:
        # re-splitting the held round (250) with the tail (60) gives one job of
        # 310 > patched max (260), so the tail is left as its own round.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=250)],
            num_workers=1,
        )
        docs = make_multichunk_documents([250, 60])
        with patch(
            "graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline.BEDROCK_MAX_BATCH_SIZE",
            260,
        ):
            output, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == [[250], [60]]  # not merged
        assert sum(len(b) for r in rounds for b in r) == 310

    @pytest.mark.parametrize("bedrock_max, expected", [
        (270, [[265, 265, 265, 265]]),
        (260, [[250, 250, 250, 250], [60]]),
    ])
    def test_bedrock_max_guard_checks_the_largest_re_split_job(self, bedrock_max, expected):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=250)],
            num_workers=4,
        )
        docs = make_multichunk_documents([1000, 60])
        with patch(
            "graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline.BEDROCK_MAX_BATCH_SIZE",
            bedrock_max,
        ):
            _, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == expected

    def test_tail_above_the_minimum_merges_when_jobs_stay_under_split_nodes_limit(self):
        # The full round drains at doc 4 ([750]*4) and leaves a 1001-chunk
        # tail. Re-split together the largest job is 1001 < 1000 + 100, which
        # split_nodes still submits as one job, so one round replaces two.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=1000)],
            num_workers=4,
        )
        docs = make_multichunk_documents([1000, 1000, 1000, 1001])
        _, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == [[1001, 1000, 1000, 1000]]

    @pytest.mark.parametrize("tail, expected", [
        (150, [[1038, 1038, 1037, 1037]]),
        (396, [[1099, 1099, 1099, 1099]]),
        (397, [[1000, 1000, 1000, 1000], [133, 132, 132]]),
    ])
    def test_tail_merges_only_while_the_largest_job_is_under_max_plus_minimum(self, tail, expected):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=1000)],
            num_workers=4,
        )
        docs = make_multichunk_documents([4000, tail])
        _, rounds = self._run(pipeline, docs)

        assert [[len(j) for j in r] for r in rounds] == expected

    def test_oversized_document_split_across_rounds(self):
        # A single document with more chunks than a whole round's capacity
        # (num_workers=2 x max_batch_size=100 = 200) must still be fully
        # processed, split across successive full rounds.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        docs = make_multichunk_documents([250])
        output, rounds = self._run(pipeline, docs)

        total_submitted = sum(len(b) for r in rounds for b in r)
        assert total_submitted == 250
        # A single 250-chunk doc drains a full round of 200 ([100,100]); the
        # 50-chunk tail (< BEDROCK_MIN) is re-split with it -> [125,125].
        # A merged tail may push jobs past max_batch_size, but never by more than BEDROCK_MIN.
        for r in rounds:
            for bucket in r:
                assert len(bucket) <= 100 + 100  # max_batch_size + BEDROCK_MIN bound

    def test_sub_min_tail_not_merged_when_no_prior_round(self):
        # A tiny corpus that never fills a round has no prior round to merge
        # into, so its single sub-min round is emitted as-is (the extractor
        # routes it to the synchronous fallback downstream).
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=25000)],
            num_workers=2,
        )
        docs = make_source_documents(30)  # 30 chunks, well below BEDROCK_MIN
        output, rounds = self._run(pipeline, docs)
        assert [[len(j) for j in r] for r in rounds] == [[30]]
        assert len(output) == 30

    def test_tail_is_its_own_round_when_merging_reaches_split_nodes_limit(self):
        # Re-splitting the full round (400) with the 200-chunk tail gives jobs
        # of 300 = max_batch_size + BEDROCK_MIN, which split_nodes would cut in
        # two, so the tail is submitted as its own round.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=200)],
            num_workers=2,
        )
        docs = make_source_documents(600)
        output, rounds = self._run(pipeline, docs)
        assert [[len(b) for b in r] for r in rounds] == [[200, 200], [100, 100]]
        assert len(output) == 600

    def test_consolidation_round_never_emits_sub_min_job(self):
        # num_workers=3, max_batch_size=100 -> capacity 300. 210 chunks fill no
        # round, so they all drain in one round. Three even jobs of 70 would all
        # fall back to sync extraction, so the round uses two jobs of 105.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=3,
        )
        docs = make_source_documents(210)
        _, rounds = self._run(pipeline, docs)

        submitted = [len(b) for r in rounds for b in r]
        assert sum(submitted) == 210
        assert all(size >= 100 for size in submitted), rounds
        assert [len(b) for b in rounds[0]] == [105, 105]

    def test_overshoot_flush_never_emits_sub_min_job(self):
        # num_workers=3, max_batch_size=100 -> capacity 300. A 80-chunk doc then
        # a 250-chunk doc. The 80-chunk buffer is below the minimum, so the
        # 250-chunk doc overshooting does not strand it as an [80] round; the
        # docs are packed together into full rounds with the tail merged.
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=3,
        )
        docs = make_multichunk_documents([80, 250])
        _, rounds = self._run(pipeline, docs)

        submitted = [len(b) for r in rounds for b in r]
        assert sum(submitted) == 330
        assert all(size >= 100 for size in submitted), rounds

    def test_multichunk_documents_all_chunks_processed(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        docs = make_multichunk_documents([30, 45, 55, 40, 60])  # 230 chunks total
        output, rounds = self._run(pipeline, docs)

        total_submitted = sum(len(b) for r in rounds for b in r)
        assert total_submitted == 230

    def test_jobs_in_a_round_are_even_and_within_limits(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=200)],
            num_workers=3,
        )
        docs = make_multichunk_documents([70] * 20)  # 1400 chunks
        _, rounds = self._run(pipeline, docs)

        assert [[len(job) for job in r] for r in rounds] == [[187, 187, 186], [280, 280, 280]]
        for r in rounds:
            sizes = [len(job) for job in r]
            assert max(sizes) - min(sizes) <= 1, rounds
            assert 100 <= min(sizes) and max(sizes) < 200 + 100, rounds

    def test_final_round_uses_every_worker(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=1000)],
            num_workers=4,
        )
        docs = make_source_documents(1040)
        _, rounds = self._run(pipeline, docs)

        assert [[len(job) for job in r] for r in rounds] == [[260, 260, 260, 260]]


class TestDocumentContiguity:
    """Verify a document's chunks reconstruct into a single output SourceDocument,
    even when the extractor reorders nodes by id. Uses the real _emit_extracted /
    _source_documents_from_base_nodes reconstruction and an extractor stub that
    reproduces BatchExtractorBase's sort-by-node-id."""

    def _run_with_realistic_extractor(self, pipeline, docs):
        captured_rounds = []

        def realistic_round(round_buckets, extractor_transforms):
            captured_rounds.append([len(b) for b in round_buckets])
            # BatchExtractorBase sorts nodes by id within a worker and recombines
            # results across workers; emulate that ordering hazard here.
            all_nodes = [n for bucket in round_buckets for n in bucket]
            all_nodes.sort(key=lambda n: n.node_id)
            for node in all_nodes:
                yield node

        with patch.object(pipeline, "_run_extractor_round", side_effect=realistic_round):
            output = list(pipeline.extract(docs))
        return output, captured_rounds

    def test_one_source_document_per_input_document(self):
        # Multi-chunk docs + a small max_batch_size so several rounds occur. Even
        # with the extractor reordering nodes by id, each input document must
        # reconstruct into exactly one output SourceDocument (no fragmentation).
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
            num_workers=2,
        )
        docs = make_multichunk_documents([40] * 8)  # 8 sources, 320 chunks, >1 round

        output, rounds = self._run_with_realistic_extractor(pipeline, docs)

        from graphrag_toolkit.lexical_graph.indexing.model import SourceDocument
        assert all(isinstance(sd, SourceDocument) for sd in output)
        # Exactly one output SourceDocument per input document.
        source_ids = set()
        for sd in output:
            ids_in_doc = {
                n.relationships[NodeRelationship.SOURCE].node_id for n in sd.nodes
            }
            assert len(ids_in_doc) == 1  # every chunk in the SourceDocument shares one source
            source_ids |= ids_in_doc
        assert len(output) == len(source_ids)  # no source split across two SourceDocuments
        assert len(output) == 8


class TestFixedBatchPathUnaffected:
    """auto_tune=False must retain the fixed-batch_size document-pull behavior."""

    def test_disabled_pipeline_reports_explicit_batch_size(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=False, max_batch_size=100)],
            num_workers=2,
            batch_size=8,
        )
        assert pipeline._auto_tune is False
        assert pipeline.batch_size == 8

    def test_disabled_dispatches_to_fixed_batch(self):
        pipeline = ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=False, max_batch_size=100)],
            num_workers=2,
            batch_size=4,
        )
        with patch.object(pipeline, "_extract_fixed_batch", return_value=iter([])) as fixed:
            list(pipeline.extract([Document(text="d")]))
            fixed.assert_called_once()


class TestOnlyTheLastDocumentEndsASource:
    """
    A source whose chunks span rounds is emitted as several SourceDocuments.
    Staging records a source as stored when its final part lands, so exactly one
    of those documents may carry final_part.
    """

    def _extract(self, pipeline, docs, round_output=None):
        def fake_round(round_buckets, extractor_transforms):
            nodes = [node for bucket in round_buckets for node in bucket]
            yield from (round_output(nodes) if round_output else nodes)

        with patch.object(pipeline, '_run_extractor_round', side_effect=fake_round):
            return list(pipeline.extract(docs))

    def _pipeline(self, num_workers, max_batch_size):
        return ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=True, max_batch_size=max_batch_size)],
            num_workers=num_workers,
        )

    def _parts(self, docs, source_id):
        return [doc.final_part for doc in docs if doc.source_id() == source_id]

    def test_a_source_split_across_rounds_ends_once(self):
        # 450 chunks against a round capacity of 200, so the source spans rounds
        # rather than tail-merging back into one.
        pipeline = self._pipeline(num_workers=2, max_batch_size=100)

        docs = self._extract(pipeline, make_multichunk_documents([450]))

        assert len(docs) > 1
        assert self._parts(docs, 'src-0') == [False] * (len(docs) - 1) + [True]

    def test_a_source_that_fits_one_round_ends_on_its_only_document(self):
        pipeline = self._pipeline(num_workers=2, max_batch_size=100)

        docs = self._extract(pipeline, make_multichunk_documents([5]))

        assert self._parts(docs, 'src-0') == [True]

    def test_each_source_ends_on_its_own_last_document(self):
        pipeline = self._pipeline(num_workers=2, max_batch_size=100)

        docs = self._extract(pipeline, make_multichunk_documents([450, 5]))

        assert self._parts(docs, 'src-0') == [False] * (len(self._parts(docs, 'src-0')) - 1) + [True]
        assert self._parts(docs, 'src-1') == [True]

    def test_a_source_split_within_one_round_ends_once(self):
        # The batch extractor sorts its output by node id, so one round can emit
        # two documents for a source whose chunks bracket another source's.
        pipeline = self._pipeline(num_workers=1, max_batch_size=25000)

        def sorted_by_node_id(nodes):
            return sorted(nodes, key=lambda n: n.node_id)

        docs = self._extract(
            pipeline,
            make_multichunk_documents([2, 2]),
            round_output=lambda nodes: sorted_by_node_id(
                [nodes[0], nodes[2], nodes[1], nodes[3]]
            ),
        )

        for source_id in ('src-0', 'src-1'):
            assert self._parts(docs, source_id).count(True) == 1

    def test_a_round_that_drops_chunks_still_ends_the_source(self):
        # A checkpointed run extracts fewer nodes than it was given. Counting
        # what came back rather than what went in would leave the source open.
        pipeline = self._pipeline(num_workers=2, max_batch_size=100)

        docs = self._extract(
            pipeline, make_multichunk_documents([5]), round_output=lambda nodes: nodes[:2]
        )

        assert self._parts(docs, 'src-0') == [True]


class TestASourceSplitAcrossOutputDocuments:
    """
    One source can leave the pipeline as several SourceDocuments: node_batcher
    slices a flat node list by index, so a source's chunks land in different
    worker batches, and documents are cut on contiguous runs of source id. Only
    the last document emitted for a source ends it. A part that ends its source
    declares every chunk stored for it, so a part wrongly marked final declares
    only itself and certifies a prefix that is missing the rest.
    """

    def _chunk(self, source_id, node_id):
        node = TextNode(text=f'text for {node_id}', id_=node_id)
        node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=source_id)
        return node

    def _pipeline(self):
        return ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=False)], num_workers=1
        )

    def test_only_the_last_document_for_a_source_ends_it(self):
        # srcA is cut into two documents because srcB sits between its chunks.
        nodes = [
            self._chunk('srcA', 'a1'),
            self._chunk('srcB', 'b1'),
            self._chunk('srcA', 'a2'),
        ]

        emitted = list(self._pipeline()._emit_extracted(nodes))

        assert [sd.source_id() for sd in emitted] == ['srcA', 'srcB', 'srcA']
        assert [sd.final_part for sd in emitted] == [False, True, True]

    def test_a_source_arriving_once_still_ends(self):
        nodes = [self._chunk('srcA', 'a1'), self._chunk('srcA', 'a2')]

        emitted = list(self._pipeline()._emit_extracted(nodes))

        assert [sd.final_part for sd in emitted] == [True]


class TestARunPlanIsRefusedOnTheAutoTunedPath:
    """
    Restart does not cover auto-tuning for this release. A run that asked for
    both would look restartable and would not be, so it is refused where it is
    asked for rather than somewhere further in.
    """

    def _pipeline(self, auto_tune):
        return ExtractionPipeline(
            components=[make_batch_extractor(auto_tune=auto_tune, max_batch_size=100)],
            num_workers=2,
            batch_size=4,
            run_id='run-1',
            run_plan_store=Mock(),
        )

    def test_a_run_id_with_an_auto_tuning_extractor_is_refused(self):
        with pytest.raises(ValueError, match='auto-tuned path'):
            list(self._pipeline(auto_tune=True).extract([Document(text='d')]))

    def test_the_refusal_names_both_ways_out(self):
        with pytest.raises(ValueError) as refused:
            list(self._pipeline(auto_tune=True).extract([Document(text='d')]))

        assert 'without run_id' in str(refused.value)
        assert 'without an auto-tuning batch extractor' in str(refused.value)

    def test_nothing_is_planned_before_the_refusal(self):
        # The refusal comes before the plan is resolved, so a run that asked
        # for both leaves nothing recorded behind it.
        pipeline = self._pipeline(auto_tune=True)

        with patch.object(pipeline, '_follow_run_plan', return_value=([], None)) as followed:
            with pytest.raises(ValueError):
                list(pipeline.extract([Document(text='d')]))

        followed.assert_not_called()

    def test_the_fixed_batch_path_still_takes_a_run_plan(self):
        pipeline = self._pipeline(auto_tune=False)

        with patch.object(pipeline, '_follow_run_plan', return_value=([], None)) as followed:
            with patch.object(pipeline, '_extract_fixed_batch', return_value=iter([])):
                list(pipeline.extract([Document(text='d')]))

        followed.assert_called_once()


class TestAutoTunedRoundsKeepThePinnedPartitionCount:
    """
    On the auto-tuned path the worker count sets how many jobs a round holds.
    A restart on a smaller host keeps the original count and runs the jobs on
    fewer processes.
    """

    PIPELINE = 'graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline'

    def _pipeline(self, cores, **kwargs):
        with patch(f'{self.PIPELINE}.multiprocessing.cpu_count', return_value=cores):
            return ExtractionPipeline(
                components=[make_batch_extractor(auto_tune=True, max_batch_size=100)],
                **kwargs,
            )

    def _jobs_per_round(self, pipeline, docs):
        rounds = []

        def fake_round(round_buckets, extractor_transforms):
            rounds.append(len(round_buckets))
            for bucket in round_buckets:
                yield from bucket

        with patch.object(pipeline, '_run_extractor_round', side_effect=fake_round):
            list(pipeline.extract(docs))
        return rounds

    def test_a_smaller_host_fills_rounds_as_the_original_run_did(self):
        docs = make_multichunk_documents([1600])

        original = self._jobs_per_round(self._pipeline(cores=8, num_workers=8), docs)
        restarted = self._jobs_per_round(
            self._pipeline(cores=2, num_workers=2, partition_workers=8), docs
        )

        assert restarted == original
        assert max(original) == 8

    def test_a_round_runs_on_the_process_count_not_the_partition_count(self):
        pipeline = self._pipeline(cores=2, num_workers=2, partition_workers=8)
        buckets = [[TextNode(text=f'chunk {i}', id_=f'c{i}')] for i in range(8)]
        seen = {}

        def capture(pipeline_, node_batches, num_workers=1, **kwargs):
            seen['processes'] = num_workers
            return []

        with patch(f'{self.PIPELINE}.run_pipeline', side_effect=capture):
            list(pipeline._run_extractor_round(buckets, [make_batch_extractor(auto_tune=True)]))

        assert seen['processes'] == 2
