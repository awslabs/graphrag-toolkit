# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import itertools
import json
import os
import random
import threading
import time

import pytest
from botocore.exceptions import ClientError
from unittest.mock import MagicMock, Mock, PropertyMock, patch
from llama_index.core.extractors.interface import BaseExtractor
from llama_index.core.schema import Document, NodeRelationship, RelatedNodeInfo, TextNode
from graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline import (
    PassThroughDecorator,
    ExtractionPipeline,
    _document_id,
    MAX_PLAN_BATCH_SIZE,
    _in_plan_order,
    _json_carriable,
)
from graphrag_toolkit.lexical_graph import BatchJobError, TenantId
from graphrag_toolkit.lexical_graph.indexing.build.checkpoint import CheckpointFilter
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig
from graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base import BatchExtractorBase
from graphrag_toolkit.lexical_graph.indexing.extract.batch_job_scheduler import BatchJobScheduler
from graphrag_toolkit.lexical_graph.indexing.extract.run_manifest import COMPLETE, SUBMITTED
from graphrag_toolkit.lexical_graph.indexing.extract.run_plan import RunPlan, RunPlanMismatch, RunPlanStore
from graphrag_toolkit.lexical_graph.indexing.extract.run_store import RunRecordError
from graphrag_toolkit.lexical_graph.indexing.utils import batch_inference_utils
from graphrag_toolkit.lexical_graph.indexing.extract.source_doc_parser import SourceDocParser
from graphrag_toolkit.lexical_graph.indexing.model import SourceDocument
from graphrag_toolkit.lexical_graph.versioning import EXTRACT_TIMESTAMP
from graphrag_toolkit.lexical_graph.utils import LLMCache


class TestPassThroughDecoratorInitialization:
    """Tests for PassThroughDecorator initialization."""
    
    def test_initialization(self):
        """Verify PassThroughDecorator initializes correctly."""
        decorator = PassThroughDecorator()
        assert decorator is not None


class TestPassThroughDecoratorHandleInputDocs:
    """Tests for handle_input_docs method."""
    
    def test_handle_input_docs_returns_iterable(self):
        """Verify handle_input_docs returns iterable."""
        decorator = PassThroughDecorator()
        docs = [SourceDocument(refNode=Document(text="test"))]
        
        result = decorator.handle_input_docs(docs)
        
        assert hasattr(result, '__iter__')
    
    def test_handle_input_docs_preserves_documents(self):
        """Verify handle_input_docs preserves documents."""
        decorator = PassThroughDecorator()
        docs = [
            SourceDocument(refNode=Document(text="doc1")),
            SourceDocument(refNode=Document(text="doc2"))
        ]
        
        result = list(decorator.handle_input_docs(docs))
        
        assert len(result) == 2
        assert result[0].refNode.text == "doc1"
        assert result[1].refNode.text == "doc2"
    
    def test_handle_input_docs_with_empty_list(self):
        """Verify handle_input_docs handles empty list."""
        decorator = PassThroughDecorator()
        
        result = list(decorator.handle_input_docs([]))
        
        assert result == []


class TestPassThroughDecoratorHandleOutputDoc:
    """Tests for handle_output_doc method."""
    
    def test_handle_output_doc_returns_document(self):
        """Verify handle_output_doc returns document."""
        decorator = PassThroughDecorator()
        doc = SourceDocument(refNode=Document(text="test"))
        
        result = decorator.handle_output_doc(doc)
        
        assert isinstance(result, SourceDocument)
    
    def test_handle_output_doc_preserves_document(self):
        """Verify handle_output_doc preserves document."""
        decorator = PassThroughDecorator()
        doc = SourceDocument(
            refNode=Document(text="original"),
            nodes=[TextNode(text="chunk")]
        )
        
        result = decorator.handle_output_doc(doc)
        
        assert result.refNode.text == "original"
        assert len(result.nodes) == 1
        assert result.nodes[0].text == "chunk"


class TestExtractionPipelineInitialization:
    """Tests for ExtractionPipeline initialization."""
    
    def test_initialization_with_empty_components(self):
        """Verify ExtractionPipeline initializes with empty components."""
        pipeline = ExtractionPipeline(
            components=[],
            decorator=PassThroughDecorator()
        )
        
        assert pipeline is not None
    
    def test_initialization_with_decorator(self):
        """Verify ExtractionPipeline initializes with decorator."""
        decorator = PassThroughDecorator()
        pipeline = ExtractionPipeline(
            components=[],
            decorator=decorator
        )
        
        assert pipeline is not None


class TestExtractionPipelineCreate:
    """Tests for ExtractionPipeline.create factory method."""
    
    def test_create_with_empty_components(self):
        """Verify create works with empty components."""
        pipeline = ExtractionPipeline.create(
            components=[],
            decorator=PassThroughDecorator()
        )
        
        assert pipeline is not None
    

class TestExtractionPipelineExtract:
    """Tests for extract method."""
    
    def test_extract_with_documents(self):
        """Verify extract processes documents."""
        pipeline = ExtractionPipeline(
            components=[],
            decorator=PassThroughDecorator()
        )
        
        docs = [Document(text="test document")]
        result = list(pipeline.extract(docs))
        
        assert isinstance(result, list)
        assert len(result) > 0
    
    def test_extract_with_empty_input(self):
        """Verify extract handles empty input."""
        pipeline = ExtractionPipeline(
            components=[],
            decorator=PassThroughDecorator()
        )
        
        result = list(pipeline.extract([]))
        
        assert isinstance(result, list)
        assert len(result) == 0
    

class TestExtractionPipelineSourceDocumentsConversion:
    """Tests for _source_documents_from_base_nodes method."""
    


class TestExtractionPipelineIntegration:
    """Integration tests for ExtractionPipeline."""
    
    def test_full_pipeline_flow(self):
        """Verify complete pipeline flow."""
        decorator = PassThroughDecorator()
        pipeline = ExtractionPipeline(
            components=[],
            decorator=decorator
        )
        
        docs = [Document(text="Test document for pipeline")]
        result = list(pipeline.extract(docs))
        
        assert len(result) > 0
        assert all(isinstance(sd, SourceDocument) for sd in result)
    
    def test_pipeline_with_multiple_documents(self):
        """Verify pipeline handles multiple documents."""
        pipeline = ExtractionPipeline(
            components=[],
            decorator=PassThroughDecorator()
        )
        
        docs = [
            Document(text=f"Document {i}")
            for i in range(5)
        ]
        
        result = list(pipeline.extract(docs))
        
        assert len(result) >= 5


PIPELINE = 'graphrag_toolkit.lexical_graph.indexing.extract.extraction_pipeline'


class TestPartitionsAndProcessesAreCountedApart:
    """
    The worker count decides how the input is divided and how many processes
    run the pieces. A restart on a smaller host has to divide as the original
    run did while running fewer processes.
    """

    def _pipeline(self, cores, **kwargs):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=cores):
            return ExtractionPipeline(components=[], batch_size=8, **kwargs)

    def _divide(self, pipeline, docs):
        """The pieces the fixed-batch path hands to run_pipeline, and its process count."""
        seen = {}

        def capture(pipeline_, node_batches, num_workers=1, **kwargs):
            seen['pieces'] = [[n.node_id for n in batch] for batch in node_batches]
            seen['processes'] = num_workers
            return []

        with patch(f'{PIPELINE}.run_pipeline', side_effect=capture):
            list(pipeline.extract(docs))
        return seen

    def test_a_fresh_run_caps_both_at_the_core_count(self):
        pipeline = self._pipeline(cores=2, num_workers=8)

        assert (pipeline.num_workers, pipeline.num_processes) == (2, 2)

    def test_a_fresh_run_below_the_core_count_is_unchanged(self):
        pipeline = self._pipeline(cores=8, num_workers=4)

        assert (pipeline.num_workers, pipeline.num_processes) == (4, 4)

    def test_a_pinned_partition_count_outlives_a_smaller_host(self):
        pipeline = self._pipeline(cores=2, num_workers=2, partition_workers=8)

        assert (pipeline.num_workers, pipeline.num_processes) == (8, 2)

    def test_a_smaller_host_divides_the_input_as_the_original_run_did(self):
        docs = [Document(text=f'document {i}', id_=f'doc-{i}') for i in range(8)]

        original = self._divide(self._pipeline(cores=8, num_workers=8), docs)
        restarted = self._divide(self._pipeline(cores=2, num_workers=2, partition_workers=8), docs)

        assert restarted['pieces'] == original['pieces']


class TestARunFollowsThePlanItWroteDown:
    """
    A run records how it divided its input so a restart divides it the same
    way, instead of submitting different jobs and paying for the work twice.
    """

    def _store(self, returns=None):
        """A plan store that hands back what it was given, or a recorded plan."""
        store = MagicMock()
        store.resolve.side_effect = lambda plan: returns if returns is not None else plan
        return store

    def _pipeline(self, cores, **kwargs):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=cores):
            return ExtractionPipeline(components=[], batch_size=8, **kwargs)

    def _divide(self, pipeline, docs):
        seen = {}

        def capture(pipeline_, node_batches, num_workers=1, **kwargs):
            seen.setdefault('pieces', []).extend([n.node_id for n in batch] for batch in node_batches)
            seen['processes'] = num_workers
            return []

        with patch(f'{PIPELINE}.run_pipeline', side_effect=capture):
            list(pipeline.extract(docs))
        return seen

    def _docs(self, count=8):
        return [Document(text=f'document {i}', id_=f'doc-{i}') for i in range(count)]

    def test_a_run_without_a_run_id_asks_for_no_plan(self):
        store = self._store()
        pipeline = self._pipeline(cores=4, num_workers=4, run_plan_store=store)

        self._divide(pipeline, self._docs())

        assert store.resolve.call_count == 0

    def test_the_plan_names_documents_by_their_source_not_their_first_chunk(self):
        # A collection read back from staging arrives already chunked, where the
        # first chunk's id is not the document's.
        chunk = TextNode(text='a chunk', id_='aws::doc-a:chunk-0')
        chunk.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id='aws::doc-a')

        assert _document_id(SourceDocument(nodes=[chunk])) == 'aws::doc-a'

    def test_a_document_that_is_its_own_node_is_named_by_that_node(self):
        assert _document_id(SourceDocument(nodes=[TextNode(text='a doc', id_='aws::doc-a')])) == 'aws::doc-a'

    def test_the_recorded_batch_size_divides_a_restart(self):
        recorded = RunPlan(run_id='run-1', document_ids=[], num_workers=4, batch_size=2)
        pipeline = self._pipeline(cores=4, num_workers=4, run_id='run-1', run_plan_store=self._store(recorded))
        rounds = []

        def capture(pipeline_, node_batches, num_workers=1, **kwargs):
            rounds.append(len(list(node_batches)))
            return []

        with patch(f'{PIPELINE}.run_pipeline', side_effect=capture):
            list(pipeline.extract(self._docs(8)))

        # batch_size 2 over 8 documents is four rounds, not the pipeline's one.
        assert len(rounds) == 4

    def test_a_run_id_with_nowhere_to_keep_its_plan_is_refused(self):
        pipeline = self._pipeline(cores=4, num_workers=4, run_id='run-1')

        with pytest.raises(ValueError, match='run_plan_store'):
            self._divide(pipeline, self._docs())

    def test_the_plan_is_resolved_before_any_work_is_submitted(self):
        store = self._store()
        pipeline = self._pipeline(cores=4, num_workers=4, run_id='run-1', run_plan_store=store)
        order = []

        store.resolve.side_effect = lambda plan: order.append('plan') or plan

        def capture(pipeline_, node_batches, num_workers=1, **kwargs):
            order.append('work')
            return []

        with patch(f'{PIPELINE}.run_pipeline', side_effect=capture):
            list(pipeline.extract(self._docs()))

        assert order[0] == 'plan'

    def test_the_plan_records_the_documents_in_the_order_they_are_extracted(self):
        store = self._store()
        pipeline = self._pipeline(cores=4, num_workers=4, run_id='run-1', run_plan_store=store)

        divided = self._divide(pipeline, self._docs())

        planned = store.resolve.call_args.args[0].document_ids
        extracted = [node_id for piece in divided['pieces'] for node_id in piece]
        assert planned == extracted

    def test_the_plan_records_the_settings_the_run_started_with(self):
        store = self._store()
        pipeline = self._pipeline(cores=4, num_workers=4, run_id='run-1', run_plan_store=store)

        self._divide(pipeline, self._docs())

        plan = store.resolve.call_args.args[0]
        assert (plan.run_id, plan.num_workers, plan.batch_size) == ('run-1', 4, 8)

    def test_the_recorded_worker_count_divides_a_restart_on_a_smaller_host(self):
        docs = self._docs()

        original = self._divide(self._pipeline(cores=8, num_workers=8), docs)

        recorded = RunPlan(
            run_id='run-1',
            document_ids=[],
            num_workers=8,
            batch_size=8,
        )
        restarted = self._divide(
            self._pipeline(cores=2, num_workers=2, run_id='run-1', run_plan_store=self._store(recorded)),
            docs,
        )

        assert restarted['pieces'] == original['pieces']
        assert restarted['processes'] == 2
        assert (original['processes'], restarted['processes']) == (8, 2)

    def test_documents_sharing_an_id_are_each_extracted_once(self):
        # The id comes from the content, so two copies of one text share it.
        first = SourceDocument(refNode=Document(text='same', id_='doc-a'))
        second = SourceDocument(refNode=Document(text='same', id_='doc-a'))
        other = SourceDocument(refNode=Document(text='other', id_='doc-b'))

        ordered = _in_plan_order([first, other, second], ['doc-a', 'doc-b', 'doc-a'])

        assert [id(d) for d in ordered] == [id(first), id(other), id(second)]


class _BatchExtractor(BatchExtractorBase):
    """The smallest batch extractor a pipeline will accept as one."""

    @classmethod
    def class_name(cls) -> str:
        return '_BatchExtractor'

    def _get_json(self, node, llm, inference_parameters):
        return {}

    def _run_non_batch_extractor(self, nodes):
        return []

    def _update_node(self, node, node_metadata_map):
        return node


class TestTheRecordsReachTheExtractorThatWritesThem:
    """
    A batch extractor records its partitions through a store it is handed at
    construction. A worker process receives the extractor and nothing else, so
    an extractor that was never handed one keeps no record, and every restart
    pays for its jobs again.
    """

    def _extractor(self, tmp_path):
        llm = Mock(spec=LLMCache)
        llm.llm = Mock(_get_all_kwargs=lambda: {})
        llm.model = 'anthropic.claude-x'

        return _BatchExtractor(
            batch_config=BatchConfig(role_arn='arn:role', region='us-east-1', bucket_name='b'),
            llm=llm,
            prompt_template='{text}',
            batch_inference_dir=str(tmp_path),
            description='topic',
        )

    def _store(self):
        store = MagicMock()
        store.manifest_store.return_value = MagicMock(name='manifest_store')
        return store

    def _pipeline(self, components, **kwargs):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=4):
            return ExtractionPipeline(components=components, batch_size=8, num_workers=4, **kwargs)

    def test_the_extractor_is_handed_the_store_this_run_records_to(self, tmp_path):
        extractor = self._extractor(tmp_path)
        store = self._store()

        self._pipeline([extractor], run_id='run-1', run_plan_store=store)

        assert extractor.manifest_store is store.manifest_store.return_value

    def test_an_extractor_behind_a_checkpoint_is_reached_too(self, tmp_path):
        extractor = self._extractor(tmp_path)
        wrapped = CheckpointFilter(
            checkpoint_name='cp', checkpoint_dir=str(tmp_path),
            inner=extractor, tenant_id=TenantId()
        )
        store = self._store()

        self._pipeline([wrapped], run_id='run-1', run_plan_store=store)

        assert extractor.manifest_store is store.manifest_store.return_value

    def test_a_run_that_keeps_no_record_hands_over_nothing(self, tmp_path):
        extractor = self._extractor(tmp_path)

        self._pipeline([extractor])

        assert extractor.manifest_store is None


class TestARestartSubmitsJobsOfTheRecordedSize:
    """
    A batch extractor cuts its nodes into jobs of max_batch_size, and a job's
    partition id comes from the nodes in it. A restart must cut the same jobs
    as the run it continues, or it matches none of them and pays for all again.
    """

    def _extractor(self, tmp_path, max_batch_size=3000):
        llm = Mock(spec=LLMCache)
        llm.llm = Mock(_get_all_kwargs=lambda: {})
        llm.model = 'anthropic.claude-x'

        return _BatchExtractor(
            batch_config=BatchConfig(role_arn='arn:role', region='us-east-1', bucket_name='b', max_batch_size=max_batch_size),
            llm=llm,
            prompt_template='{text}',
            batch_inference_dir=str(tmp_path),
            description='topic',
        )

    def _store(self, recorded=None):
        store = MagicMock()
        store.manifest_store.return_value = MagicMock(name='manifest_store')
        store.resolve.side_effect = lambda plan: recorded if recorded is not None else plan
        return store

    def _extract(self, components, store):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=4):
            pipeline = ExtractionPipeline(
                components=components, batch_size=8, num_workers=4, run_id='run-1', run_plan_store=store
            )
        with patch(f'{PIPELINE}.run_pipeline', return_value=[]):
            list(pipeline.extract([Document(text='a document', id_='doc-a')]))

    def _recorded(self, max_batch_size):
        return RunPlan(run_id='run-1', document_ids=[], num_workers=4, batch_size=8, max_batch_size=max_batch_size)

    def test_the_plan_records_the_job_size(self, tmp_path):
        store = self._store()

        self._extract([self._extractor(tmp_path, 3000)], store)

        assert store.resolve.call_args.args[0].max_batch_size == 3000

    def test_a_run_without_a_batch_extractor_records_no_job_size(self):
        store = self._store()

        self._extract([], store)

        assert store.resolve.call_args.args[0].max_batch_size is None

    def test_extractors_with_different_job_sizes_record_none(self, tmp_path):
        store = self._store()

        self._extract([self._extractor(tmp_path, 3000), self._extractor(tmp_path, 5000)], store)

        assert store.resolve.call_args.args[0].max_batch_size is None

    def test_a_restart_uses_the_recorded_job_size(self, tmp_path):
        extractor = self._extractor(tmp_path, 3000)

        self._extract([extractor], self._store(self._recorded(25000)))

        assert extractor.batch_config.max_batch_size == 25000

    def test_every_extractor_takes_the_recorded_job_size(self, tmp_path):
        first, second = self._extractor(tmp_path, 3000), self._extractor(tmp_path, 3000)

        self._extract([first, second], self._store(self._recorded(25000)))

        assert (first.batch_config.max_batch_size, second.batch_config.max_batch_size) == (25000, 25000)

    def test_an_extractor_behind_a_checkpoint_takes_the_recorded_job_size(self, tmp_path):
        extractor = self._extractor(tmp_path, 3000)
        wrapped = CheckpointFilter(
            checkpoint_name='cp', checkpoint_dir=str(tmp_path),
            inner=extractor, tenant_id=TenantId()
        )

        self._extract([wrapped], self._store(self._recorded(25000)))

        assert extractor.batch_config.max_batch_size == 25000

    def test_the_callers_batch_config_is_left_as_it_was(self, tmp_path):
        extractor = self._extractor(tmp_path, 3000)
        callers_config = extractor.batch_config

        self._extract([extractor], self._store(self._recorded(25000)))

        assert callers_config.max_batch_size == 3000

    def test_a_plan_with_no_recorded_job_size_keeps_the_configured_one(self, tmp_path):
        extractor = self._extractor(tmp_path, 3000)

        self._extract([extractor], self._store(self._recorded(None)))

        assert extractor.batch_config.max_batch_size == 3000


class TestTheRecordsAreRolledUpWhenTheRunEnds:
    """
    A finished run folds its partition records into one object so a restart
    reads one key rather than one per partition. Only a run that reaches its
    end does this: a run that dies leaves its records where a restart finds
    them.
    """

    def _store(self):
        store = MagicMock()
        store.resolve.side_effect = lambda plan: plan
        return store

    def _pipeline(self, store):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=4):
            return ExtractionPipeline(components=[], batch_size=2, num_workers=2, run_id='run-1', run_plan_store=store)

    def _docs(self):
        return [Document(text=f'document {i}', id_=f'doc-{i}') for i in range(4)]

    def test_a_run_that_reaches_its_end_rolls_up_once(self):
        store = self._store()

        with patch(f'{PIPELINE}.run_pipeline', return_value=[]):
            list(self._pipeline(store).extract(self._docs()))

        assert store.manifest_store.return_value.merge_rollup.call_count == 1

    def test_a_run_abandoned_before_its_end_leaves_its_records_alone(self):
        store = self._store()
        # Each batch yields one document, so the second batch is never reached.
        node = TextNode(text='n', id_='n0')
        node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id='doc-0')

        with patch(f'{PIPELINE}.run_pipeline', side_effect=lambda pipeline, batches, **kw: [node]):
            extracting = self._pipeline(store).extract(self._docs())
            next(extracting)
            extracting.close()

        assert store.manifest_store.return_value.merge_rollup.call_count == 0

    def test_a_run_without_a_run_id_has_nothing_to_roll_up(self):
        store = self._store()

        with patch(f'{PIPELINE}.run_pipeline', return_value=[]):
            with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=4):
                list(ExtractionPipeline(components=[], batch_size=2, num_workers=2, run_plan_store=store).extract(self._docs()))

        assert store.manifest_store.return_value.merge_rollup.call_count == 0


class TestWhatAPlanRefusesToRecord:
    """
    A plan that named a document badly would refuse the restart it exists to
    allow, so the naming fails now rather than the restart later.
    """

    def test_a_document_with_no_nodes_is_refused(self):
        with pytest.raises(ValueError, match='no nodes'):
            _document_id(SourceDocument(nodes=[]))

    def test_a_document_the_plan_names_but_the_collection_lacks_is_refused(self):
        present = SourceDocument(refNode=Document(text='a', id_='doc-a'))

        with pytest.raises(RunPlanMismatch, match='doc-b'):
            _in_plan_order([present], ['doc-a', 'doc-b'])

    def test_a_setting_json_cannot_carry_is_left_out_of_the_plan(self):
        from datetime import datetime

        carried = _json_carriable({'model': 'm', 'tags': {'a', 'b'}, 'since': datetime(2026, 1, 1), 'workers': 2})

        assert carried == {'model': 'm', 'workers': 2}


class _GroupSpy(SourceDocParser):
    """A pre-processor that notes how many documents each call is given."""

    sizes: list = []

    def _parse_source_docs(self, source_documents):
        source_documents = list(source_documents)
        self.sizes.append(len(source_documents))
        return source_documents


class _PlainExtractor(BaseExtractor):
    """An extractor that is not a batch extractor."""

    async def aextract(self, nodes):
        return [{} for _ in nodes]


class TestQueueScheduling:
    """
    With scheduling='queue' jobs are cut from the chunk stream and each runs
    through every batch extractor on a slot of its own, so nothing waits for
    a group or a round.
    """

    @pytest.fixture(autouse=True)
    def _no_aws_clients(self):
        with patch(f'{PIPELINE}.GraphRAGConfig'):
            yield

    @staticmethod
    def _stage(tmp_path, name, log, before=None, drop=None, fail=None, scheduling='queue',
               auto_tune=False, max_batch_size=100, max_concurrent=2):
        llm = Mock(spec=LLMCache)
        llm.llm = Mock(_get_all_kwargs=lambda: {})
        llm.model = 'anthropic.claude-x'

        class Stage(_BatchExtractor):
            def __call__(self, nodes, **kwargs):
                log.append((name, [n.text for n in nodes]))
                if before:
                    before(name, nodes)
                if fail and fail(name, nodes):
                    raise RuntimeError('stage failed')
                for node in nodes:
                    node.metadata.setdefault('stages', []).append(name)
                return [n for n in nodes if not (drop and drop(name, n))]

        return Stage(
            batch_config=BatchConfig(
                role_arn='arn:role', region='us-east-1', bucket_name='b',
                max_batch_size=max_batch_size, max_num_concurrent_batches=max_concurrent,
                scheduling=scheduling, auto_tune=auto_tune,
            ),
            llm=llm,
            prompt_template='{text}',
            batch_inference_dir=str(tmp_path),
            description=name,
        )

    @staticmethod
    def _pipeline(components, **kwargs):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=8):
            return ExtractionPipeline(components=components, num_workers=2, batch_size=3, **kwargs)

    @staticmethod
    def _chunks(chunk_counts):
        nodes = []
        for d, count in enumerate(chunk_counts):
            for c in range(count):
                node = TextNode(text=f'doc{d}-chunk{c}', id_=f'doc{d}-chunk{c}')
                node.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=f'src-{d}', metadata={})
                nodes.append(node)
        return nodes

    def _run(self, tmp_path, chunk_counts, **stage_kwargs):
        log = []
        stages = [self._stage(tmp_path, name, log, **stage_kwargs) for name in ('first', 'second')]
        pipeline = self._pipeline(stages)
        return list(pipeline.extract(self._chunks(chunk_counts))), log

    @pytest.mark.parametrize('auto_tune', [False, True])
    def test_queue_is_the_default(self, tmp_path, auto_tune):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [], scheduling=None, auto_tune=auto_tune)])

        with patch.object(pipeline, '_extract_fixed_batch', return_value=iter([])) as fixed, \
                patch.object(pipeline, '_extract_auto_tuned', return_value=iter([])) as tuned, \
                patch.object(pipeline, '_extract_queued', return_value=iter([])) as queued:
            list(pipeline.extract([Document(text='d')]))

        queued.assert_called_once()
        fixed.assert_not_called()
        tuned.assert_not_called()

    def test_waves_are_used_when_asked_for(self, tmp_path):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [], scheduling='waves')])

        with patch.object(pipeline, '_extract_fixed_batch', return_value=iter([])) as fixed, \
                patch.object(pipeline, '_extract_queued', return_value=iter([])) as queued:
            list(pipeline.extract([Document(text='d')]))

        fixed.assert_called_once()
        queued.assert_not_called()

    @pytest.mark.parametrize('auto_tune', [False, True])
    def test_queue_is_used_when_asked_for(self, tmp_path, auto_tune):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [], auto_tune=auto_tune)])

        with patch.object(pipeline, '_extract_fixed_batch', return_value=iter([])) as fixed, \
                patch.object(pipeline, '_extract_auto_tuned', return_value=iter([])) as tuned, \
                patch.object(pipeline, '_extract_queued', return_value=iter([])) as queued:
            list(pipeline.extract([Document(text='d')]))

        queued.assert_called_once()
        fixed.assert_not_called()
        tuned.assert_not_called()

    def test_an_extractor_that_is_not_a_batch_extractor_leaves_the_run_on_waves(self, tmp_path, caplog):
        components = [self._stage(tmp_path, 'first', []), _PlainExtractor()]

        with caplog.at_level('WARNING'):
            pipeline = self._pipeline(components)

        assert pipeline._scheduling == 'waves'
        assert 'Using wave scheduling instead' in caplog.text

    def test_an_extractor_that_is_not_a_batch_extractor_leaves_the_default_on_waves_quietly(self, tmp_path, caplog):
        components = [self._stage(tmp_path, 'first', [], scheduling=None), _PlainExtractor()]

        with caplog.at_level('WARNING'):
            pipeline = self._pipeline(components)

        assert pipeline._scheduling == 'waves'
        assert 'wave scheduling' not in caplog.text

    def test_a_pipeline_with_no_extractor_stays_on_waves(self):
        assert self._pipeline([])._scheduling == 'waves'

    def test_an_extractor_behind_a_checkpoint_is_a_stage(self, tmp_path):
        wrapped = CheckpointFilter(
            checkpoint_name='cp', checkpoint_dir=str(tmp_path),
            inner=self._stage(tmp_path, 'first', []), tenant_id=TenantId()
        )

        assert self._pipeline([wrapped])._scheduling == 'queue'

    def test_a_run_plan_is_followed_on_the_queue_path(self, tmp_path):
        pipeline = self._pipeline(
            [self._stage(tmp_path, 'first', [])], run_id='run-1', run_plan_store=MagicMock()
        )
        plan = RunPlan(run_id='run-1', document_ids=[], num_workers=2, batch_size=3)

        with patch.object(pipeline, '_follow_run_plan', return_value=([], plan)), \
                patch.object(pipeline, '_extract_queued', return_value=iter([])) as queued, \
                patch.object(pipeline, '_extract_fixed_batch') as fixed:
            list(pipeline.extract([]))

        queued.assert_called_once_with([], plan=plan)
        fixed.assert_not_called()
        pipeline.manifest_store.merge_rollup.assert_called_once()

    @pytest.mark.parametrize('scheduling, expected', [('queue', 'queue'), ('waves', 'waves')])
    def test_the_plan_records_how_the_run_is_scheduled(self, tmp_path, scheduling, expected):
        store = MagicMock()
        store.resolve.side_effect = lambda plan: plan
        pipeline = self._pipeline(
            [self._stage(tmp_path, 'first', [], scheduling=scheduling)], run_id='run-1', run_plan_store=store
        )

        pipeline._follow_run_plan([Document(text='d', id_='doc-1')])

        assert store.resolve.call_args.args[0].scheduling == expected

    def test_the_plan_records_the_resolved_default(self, tmp_path):
        for components, expected in [
            ([self._stage(tmp_path, 'first', [], scheduling=None)], 'queue'),
            ([self._stage(tmp_path, 'first', [], scheduling=None), _PlainExtractor()], 'waves'),
        ]:
            store = MagicMock()
            store.resolve.side_effect = lambda plan: plan
            store.read.return_value = None
            pipeline = self._pipeline(components, run_id='run-1', run_plan_store=store)

            pipeline._follow_run_plan([Document(text='d', id_='doc-1')])

            assert store.resolve.call_args.args[0].scheduling == expected

    @pytest.mark.parametrize('scheduling, refused', [('queue', True), ('waves', False)])
    def test_a_queue_plan_with_unusable_sizes_is_refused_before_it_is_written(self, tmp_path, scheduling, refused):
        store = MagicMock()
        store.resolve.side_effect = lambda plan: plan
        pipeline = self._pipeline(
            [self._stage(tmp_path, 'first', [], scheduling=scheduling)], run_id='run-1', run_plan_store=store
        )
        pipeline.num_workers = 600

        if refused:
            with pytest.raises(RunRecordError, match='num_workers'):
                pipeline._follow_run_plan([Document(text='d', id_='doc-1')])
            store.resolve.assert_not_called()
        else:
            pipeline._follow_run_plan([Document(text='d', id_='doc-1')])
            store.resolve.assert_called_once()

    def test_a_queue_plan_with_a_huge_batch_size_is_refused_before_it_is_written(self, tmp_path):
        store = MagicMock()
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])], run_id='run-1', run_plan_store=store)
        pipeline.batch_size = MAX_PLAN_BATCH_SIZE + 1

        with pytest.raises(RunRecordError, match='batch_size'):
            pipeline._follow_run_plan([Document(text='d', id_='doc-1')])

        store.resolve.assert_not_called()

    @staticmethod
    def _bucket():
        """An S3 client that keeps what is put in it, as the plan store reads and writes it."""
        kept = {}
        s3 = MagicMock()

        def get_object(Bucket, Key):
            if Key not in kept:
                raise ClientError({'Error': {'Code': 'NoSuchKey'}}, 'GetObject')
            return {'Body': MagicMock(read=lambda: kept[Key])}

        s3.get_object.side_effect = get_object
        s3.put_object.side_effect = lambda **kw: kept.__setitem__(kw['Key'], kw['Body'])
        s3.kept = kept
        return s3

    @pytest.mark.parametrize('field, value, refusal', [
        ('num_workers', 10 ** 6, RunRecordError),
        ('batch_size', 10 ** 9, RunPlanMismatch),
    ])
    def test_a_plan_altered_in_storage_is_refused_before_any_slot_starts(self, tmp_path, field, value, refusal):
        s3 = self._bucket()
        store = RunPlanStore(bucket_name='b', key_prefix='p', collection_id='c')
        documents = [Document(text='d', id_='doc-1')]
        first = self._pipeline([self._stage(tmp_path, 'first', [])], run_id='run-1', run_plan_store=store)
        restart = self._pipeline([self._stage(tmp_path, 'first', [])], run_id='run-1', run_plan_store=store)

        with patch(f'{PIPELINE}.BatchJobScheduler') as scheduler, \
                patch(f'{PIPELINE}.GraphRAGConfig', Mock(s3=s3, get_config_snapshot=lambda: {})), \
                patch('graphrag_toolkit.lexical_graph.indexing.extract.run_plan.GraphRAGConfig', Mock(s3=s3)):
            scheduler.return_value.run.return_value = (job for job in [])
            list(first.extract(documents))
            assert scheduler.call_count == 1, 'the run that wrote the plan ran'

            key = 'p/c/_runs/run-1/plan.json'
            plan = json.loads(s3.kept[key])
            plan[field] = value
            s3.kept[key] = json.dumps(plan).encode('UTF-8')

            with pytest.raises(refusal, match=field):
                list(restart.extract(documents))

        assert scheduler.call_count == 1, 'the restart started no slot'

    def _follow_an_old_plan(self, tmp_path, restart_scheduling, **plan_edits):
        """Start a run in waves, drop the scheduling field from its stored plan, and follow it on a restart."""
        s3 = self._bucket()
        store = RunPlanStore(bucket_name='b', key_prefix='p', collection_id='c')
        documents = [Document(text='d', id_='doc-1')]
        first = self._pipeline(
            [self._stage(tmp_path, 'first', [], scheduling='waves')], run_id='run-1', run_plan_store=store
        )
        restart = self._pipeline(
            [self._stage(tmp_path, 'first', [], scheduling=restart_scheduling)], run_id='run-1', run_plan_store=store
        )

        with patch(f'{PIPELINE}.GraphRAGConfig', Mock(s3=s3, get_config_snapshot=lambda: {})), \
                patch('graphrag_toolkit.lexical_graph.indexing.extract.run_plan.GraphRAGConfig', Mock(s3=s3)):
            first._follow_run_plan(documents)
            key = 'p/c/_runs/run-1/plan.json'
            plan = json.loads(s3.kept[key])
            del plan['scheduling']
            s3.kept[key] = json.dumps(plan).encode('UTF-8')

            restart._follow_run_plan(documents)

        return restart

    def test_a_run_that_started_before_scheduling_was_recorded_continues_in_waves_under_the_default(self, tmp_path):
        restart = self._follow_an_old_plan(tmp_path, restart_scheduling=None)

        assert restart._scheduling == 'waves'

    def test_a_run_that_started_before_scheduling_was_recorded_refuses_queue_when_it_is_asked_for(self, tmp_path):
        with pytest.raises(RunPlanMismatch, match='scheduling'):
            self._follow_an_old_plan(tmp_path, restart_scheduling='queue')

    def test_every_chunk_goes_through_every_stage_once(self, tmp_path):
        documents, log = self._run(tmp_path, [150, 120, 90, 60])

        output = [n for d in documents for n in d.nodes]
        assert sorted(n.text for n in output) == sorted(
            f'doc{d}-chunk{c}' for d, count in enumerate([150, 120, 90, 60]) for c in range(count)
        )
        assert all(n.metadata['stages'] == ['first', 'second'] for n in output)

    def test_the_second_stage_gets_the_jobs_the_first_stage_made(self, tmp_path):
        _, log = self._run(tmp_path, [150, 120, 90, 60])

        first = sorted(sorted(texts) for name, texts in log if name == 'first')
        second = sorted(sorted(texts) for name, texts in log if name == 'second')

        assert first == second
        assert all(100 <= len(texts) <= 199 for texts in first)

    def test_a_short_run_is_one_job_per_stage(self, tmp_path):
        documents, log = self._run(tmp_path, [30])

        assert [(name, len(texts)) for name, texts in log] == [('first', 30), ('second', 30)]
        assert len(documents) == 1

    def test_the_same_input_is_cut_into_the_same_jobs(self, tmp_path):
        def cut():
            _, log = self._run(tmp_path, [150, 120, 90, 60])
            return sorted(sorted(texts) for name, texts in log if name == 'first')

        assert cut() == cut()

    def test_each_source_ends_once_even_when_its_jobs_finish_out_of_order(self, tmp_path):
        later_job_emitted = threading.Event()
        emit = ExtractionPipeline._emit_extracted

        def before(name, nodes):
            if name == 'first' and any(n.text == 'doc0-chunk0' for n in nodes):
                assert later_job_emitted.wait(5), 'no other job was emitted while the first was held'

        def emit_and_note(pipeline, output_nodes, *args, **kwargs):
            # The other job that holds chunks of doc0, not just any other job.
            if any(n.text == 'doc0-chunk100' for n in output_nodes):
                later_job_emitted.set()
            return emit(pipeline, output_nodes, *args, **kwargs)

        with patch.object(ExtractionPipeline, '_emit_extracted', emit_and_note):
            documents, _ = self._run(tmp_path, [150, 150, 100], before=before)

        for source_id in {d.source_id() for d in documents}:
            pieces = [d for d in documents if d.source_id() == source_id]
            assert [d.final_part for d in pieces].count(True) == 1
            assert pieces[-1].final_part is True

        # doc0 starts in the held job, so its piece there is the last to arrive.
        doc0_pieces = [d for d in documents if d.nodes[0].text.startswith('doc0')]
        assert len(doc0_pieces) == 2
        assert any(n.text == 'doc0-chunk0' for n in doc0_pieces[-1].nodes)

    def test_a_source_ends_when_chunks_a_stage_dropped_are_all_that_is_missing(self, tmp_path):
        documents, _ = self._run(
            tmp_path, [150, 150, 100],
            drop=lambda name, node: name == 'second' and node.text.endswith('chunk1')
        )

        output = [n for d in documents for n in d.nodes]
        assert not any(n.text.endswith('chunk1') for n in output)
        for source_id in {d.source_id() for d in documents}:
            pieces = [d for d in documents if d.source_id() == source_id]
            assert [d.final_part for d in pieces].count(True) == 1

    def test_one_extract_timestamp_serves_the_whole_run(self, tmp_path):
        clock = Mock(time=Mock(side_effect=iter(range(1000, 2000))))

        with patch(f'{PIPELINE}.time', clock):
            documents, _ = self._run(tmp_path, [150, 150, 100])

        assert len({n.metadata[EXTRACT_TIMESTAMP] for d in documents for n in d.nodes}) == 1

    def test_a_timestamp_given_to_the_pipeline_is_used(self, tmp_path):
        log = []
        pipeline = self._pipeline([self._stage(tmp_path, 'first', log)], extract_timestamp=1234)

        documents = list(pipeline.extract(self._chunks([120])))

        assert {n.metadata[EXTRACT_TIMESTAMP] for d in documents for n in d.nodes} == {1234}

    def test_a_stage_that_fails_fails_the_run(self, tmp_path):
        with pytest.raises(RuntimeError, match='stage failed'):
            self._run(tmp_path, [150, 150, 100], fail=lambda name, nodes: name == 'first')

    @pytest.mark.parametrize('auto_tune, expected', [(False, 4), (True, 2)])
    def test_slots_are_workers_times_concurrent_jobs_and_workers_under_auto_tuning(self, tmp_path, auto_tune, expected):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [], auto_tune=auto_tune)])

        with patch(f'{PIPELINE}.BatchJobScheduler') as scheduler:
            scheduler.return_value.run.return_value = (job for job in [])
            list(pipeline.extract(self._chunks([10])))

        assert scheduler.call_args.kwargs['num_slots'] == expected

    def test_slots_follow_the_stage_that_allows_the_fewest_concurrent_jobs(self, tmp_path):
        stages = [
            self._stage(tmp_path, 'first', [], max_concurrent=4),
            self._stage(tmp_path, 'second', [], max_concurrent=1),
        ]
        pipeline = self._pipeline(stages)

        with patch(f'{PIPELINE}.BatchJobScheduler') as scheduler:
            scheduler.return_value.run.return_value = (job for job in [])
            list(pipeline.extract(self._chunks([10])))

        assert scheduler.call_args.kwargs['num_slots'] == 2

    def test_documents_are_prepared_in_groups_of_batch_size(self, tmp_path):
        spy = _GroupSpy()
        spy.sizes = []
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])], pre_processors=[spy])
        docs = [Document(text=f'document {i}', id_=f'doc-{i}') for i in range(7)]

        list(pipeline.extract(docs))

        assert spy.sizes == [3, 3, 1]

    def test_documents_are_prepared_one_at_a_time_under_auto_tuning(self, tmp_path):
        spy = _GroupSpy()
        spy.sizes = []
        pipeline = self._pipeline(
            [self._stage(tmp_path, 'first', [], auto_tune=True)], pre_processors=[spy]
        )
        docs = [Document(text=f'document {i}', id_=f'doc-{i}') for i in range(4)]

        list(pipeline.extract(docs))

        assert spy.sizes == [1, 1, 1, 1]

    def test_clients_are_made_on_the_calling_thread_before_a_slot_starts(self, tmp_path):
        events = []
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [], before=lambda n, nodes: events.append('stage'))])
        config = Mock()
        type(config).s3 = PropertyMock(side_effect=lambda: events.append('s3'))
        type(config).bedrock = PropertyMock(side_effect=lambda: events.append('bedrock'))

        with patch(f'{PIPELINE}.GraphRAGConfig', config):
            list(pipeline.extract(self._chunks([120])))

        assert events == ['s3', 'bedrock', 'stage']

    def test_a_client_that_cannot_be_made_is_left_for_the_extractor_to_raise(self, tmp_path, caplog):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])])
        config = Mock()
        type(config).s3 = PropertyMock(side_effect=RuntimeError('no region'))

        with patch(f'{PIPELINE}.GraphRAGConfig', config), caplog.at_level('DEBUG', logger=PIPELINE):
            documents = list(pipeline.extract(self._chunks([30])))

        assert len(documents) == 1
        assert 'Could not create the AWS clients' in caplog.text

    @pytest.mark.parametrize('field, value', [
        ('num_workers', 0), ('num_workers', -2), ('num_workers', '8'), ('num_workers', True),
        ('num_workers', 10 ** 6), ('batch_size', 0), ('batch_size', None),
        ('batch_size', MAX_PLAN_BATCH_SIZE + 1), ('batch_size', 10 ** 9),
        ('num_workers', 0), ('num_workers', -1), ('num_workers', 513), ('num_workers', '4'),
        ('num_workers', None), ('num_workers', 2.0), ('batch_size', -1), ('batch_size', '4'),
        ('batch_size', True), ('batch_size', 1.5),
    ])
    def test_a_plan_with_unusable_sizes_is_refused_before_any_slot_starts(self, tmp_path, field, value):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])])
        plan = RunPlan(run_id='run-1', document_ids=[], num_workers=2, batch_size=3)
        setattr(plan, field, value)

        with patch(f'{PIPELINE}.BatchJobScheduler') as scheduler:
            with pytest.raises(RunRecordError, match=field):
                list(pipeline._extract_queued(self._chunks([30]), plan=plan))

        scheduler.assert_not_called()

    @pytest.mark.parametrize('num_workers, batch_size', [(1, 1), (512, 1), (2, MAX_PLAN_BATCH_SIZE)])
    def test_a_plan_at_the_edge_of_the_usable_sizes_is_followed(self, tmp_path, num_workers, batch_size):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])])
        plan = RunPlan(run_id='run-1', document_ids=[], num_workers=num_workers, batch_size=batch_size)

        with patch(f'{PIPELINE}.BatchJobScheduler') as scheduler:
            scheduler.return_value.run.return_value = (job for job in [])
            list(pipeline._extract_queued(self._chunks([30]), plan=plan))

        assert scheduler.call_args.kwargs['num_slots'] == num_workers * 2

    def test_a_plan_with_usable_sizes_sets_the_slots(self, tmp_path):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])])
        plan = RunPlan(run_id='run-1', document_ids=[], num_workers=5, batch_size=3)

        with patch(f'{PIPELINE}.BatchJobScheduler') as scheduler:
            scheduler.return_value.run.return_value = (job for job in [])
            list(pipeline._extract_queued(self._chunks([30]), plan=plan))

        assert scheduler.call_args.kwargs['num_slots'] == 10

    def test_jobs_are_cut_to_the_smallest_job_size_among_the_stages(self, tmp_path):
        log = []
        stages = [
            self._stage(tmp_path, 'first', log, max_batch_size=300),
            self._stage(tmp_path, 'second', log, max_batch_size=100),
        ]
        pipeline = self._pipeline(stages)

        list(pipeline.extract(self._chunks([450, 450])))

        sizes = [len(texts) for name, texts in log if name == 'first']
        assert sum(sizes) == 900
        assert max(sizes) <= 199

    @pytest.mark.parametrize('sizes', [(300, 100), (100, 300), (250, 120)])
    def test_the_cut_is_the_one_the_smallest_job_size_alone_would_make(self, tmp_path, sizes):
        def first_stage_sizes(max_sizes):
            log = []
            stages = [
                self._stage(tmp_path / f'{max_sizes}-{i}', f'stage{i}', log, max_batch_size=size)
                for i, size in enumerate(max_sizes)
            ]
            list(self._pipeline(stages).extract(self._chunks([450, 450, 300])))
            return sorted(len(texts) for name, texts in log if name == 'stage0')

        assert first_stage_sizes(sizes) == first_stage_sizes((min(sizes), min(sizes)))

    def test_quota_seconds_waited_in_one_run_are_counted_there_and_not_in_the_next(self, tmp_path, caplog, monkeypatch):
        monkeypatch.setattr(batch_inference_utils, '_quota_wait_seconds', 0.0)
        scheduler_log = 'graphrag_toolkit.lexical_graph.indexing.extract.batch_job_scheduler'

        def waits(name, nodes):
            with batch_inference_utils._quota_wait_lock:
                batch_inference_utils._quota_wait_seconds += 5.0

        def last_line(before):
            pipeline = self._pipeline([self._stage(tmp_path / str(before is None), 'first', [], before=before)])
            caplog.clear()
            with caplog.at_level('INFO', logger=scheduler_log):
                list(pipeline.extract(self._chunks([120])))
            return [r.getMessage() for r in caplog.records if 'quota_wait_seconds' in r.getMessage()][-1]

        assert 'quota_wait_seconds: 5.0' in last_line(waits)
        assert 'quota_wait_seconds: 0.0' in last_line(None)

    def test_quota_seconds_an_earlier_run_left_are_not_counted_again(self, tmp_path, caplog, monkeypatch):
        monkeypatch.setattr(batch_inference_utils, '_quota_wait_seconds', 50.0)
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])])

        with caplog.at_level('INFO', logger='graphrag_toolkit.lexical_graph.indexing.extract.batch_job_scheduler'):
            list(pipeline.extract(self._chunks([120])))

        assert 'quota_wait_seconds: 0.0' in caplog.text
        assert batch_inference_utils.take_quota_wait_seconds() == 0

    def test_an_error_while_emitting_stops_the_slots_before_it_leaves_the_pipeline(self, tmp_path):
        class Decorator(PassThroughDecorator):
            def handle_output_doc(self, node):
                raise RuntimeError('cannot hand the document on')

        schedulers = []

        class RecordingScheduler(BatchJobScheduler):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                schedulers.append(self)

        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])], extraction_decorator=Decorator())

        with patch(f'{PIPELINE}.BatchJobScheduler', RecordingScheduler):
            with pytest.raises(RuntimeError, match='cannot hand the document on') as raised:
                list(pipeline.extract(self._chunks([150] * 4)))

            # The traceback keeps the frames alive, so only an explicit close has
            # stopped the scheduler by now.
            assert raised.traceback
            assert schedulers[0]._stopped

    def test_a_reader_that_stops_early_leaves_no_slot_running(self, tmp_path):
        def slot_threads():
            return [t for t in threading.enumerate() if t.name.startswith('batch-slot-') and t.is_alive()]

        pipeline = self._pipeline([
            self._stage(tmp_path, 'first', [], before=lambda name, nodes: time.sleep(0.002)),
            self._stage(tmp_path, 'second', []),
        ])
        documents = pipeline.extract(self._chunks([150] * 20))

        next(documents)
        documents.close()

        deadline = time.monotonic() + 5
        while slot_threads() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not slot_threads()

    def test_jobs_held_in_memory_stay_within_the_bound_while_the_consumer_is_slow(self, tmp_path):
        run = BatchJobScheduler.run
        live = {'fed': 0, 'taken': 0, 'peak': 0}
        schedulers = []

        def counted_run(scheduler, jobs):
            schedulers.append(scheduler)

            def fed():
                for job in jobs:
                    live['fed'] += 1
                    live['peak'] = max(live['peak'], live['fed'] - live['taken'])
                    yield job

            for finished in run(scheduler, fed()):
                live['taken'] += 1
                yield finished

        stages = [
            self._stage(tmp_path, 'first', []),
            self._stage(tmp_path, 'second', []),
        ]
        pipeline = self._pipeline(stages)

        with patch.object(BatchJobScheduler, 'run', counted_run):
            for _ in pipeline.extract(self._chunks([800] * 12)):
                time.sleep(0.003)

        slots = schedulers[0].num_slots
        bound = schedulers[0].queue_bound
        assert live['fed'] == live['taken'] > 4 * bound
        # Waiting for a slot: at most the bound. Held by a slot: at most the slots.
        # Between stages: at most one per slot. Finished and not yet taken: the bound
        # plus what the slots were running when it was reached.
        assert live['peak'] <= bound + slots + slots + bound + slots

    def test_the_llm_pool_is_ended_with_the_run(self, tmp_path):
        pipeline = self._pipeline([self._stage(tmp_path, 'first', [])])

        with patch(f'{PIPELINE}.llm_concurrency') as pool:
            list(pipeline.extract(self._chunks([120])))

        pool.shutdown.assert_called_once()


BATCH_EXTRACTOR_MODULE = 'graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base'


class _RecordingStage(_BatchExtractor):
    """A batch extractor that runs the real batch path: input files, manifest records, recovery."""

    def _get_json(self, node, llm, inference_parameters):
        return {'recordId': node.node_id, 'modelInput': {}}


class TestAQueueRunThatFailsPartwayIsRestarted:
    """
    A run fails after one of its two jobs has completed. The same run id then
    finds that job's output through the manifest and submits only the other.
    """

    class _Manifest:
        run_id = 'run-1'

        def __init__(self):
            self.records = {}

        def read(self, partition, s3_client):
            return self.records.get(partition)

        def write(self, record, s3_client):
            self.records[record.partition_id] = record

        def merge_rollup(self, s3_client):
            pass

    def _run(self, tmp_path, cloud, plan_store, fail_after):
        """
        One run of two 100-chunk jobs. Returns the extracted chunk texts and the jobs submitted.
        cloud holds what Bedrock and S3 keep between runs: each job's output and status.
        """
        MODULE = 'graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base'
        lock = threading.Lock()
        submitted = []
        outputs, statuses = cloud['outputs'], cloud['statuses']

        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, batch_config, input_key, *args,
                   on_submitted=None, job_name=None, **kwargs):
            input_filename = os.path.basename(input_key)
            [input_path] = [
                os.path.join(root, input_filename)
                for root, _, names in os.walk(tmp_path) if input_filename in names
            ]
            with open(input_path) as f:
                outputs[input_filename] = [(json.loads(line)['recordId'], 'extracted') for line in f]
            arn = f'arn:aws:bedrock:us-east-1:123456789012:model-invocation-job/{batch_suffix[:8]}'
            on_submitted(arn, job_name)
            with lock:
                submitted.append(input_filename)
                failed = fail_after is not None and len(submitted) > fail_after
            statuses[arn] = 'Failed' if failed else 'Completed'
            if failed:
                raise RuntimeError('job failed')

        bedrock = Mock()
        bedrock.get_model_invocation_job.side_effect = lambda jobIdentifier: {'status': statuses[jobIdentifier]}
        stage = _RecordingStage(
            batch_config=BatchConfig(
                role_arn='arn:role', region='us-east-1', bucket_name='b',
                max_batch_size=100, max_num_concurrent_batches=2, scheduling='queue',
            ),
            llm=Mock(spec=LLMCache, llm=Mock(_get_all_kwargs=lambda: {}), model='anthropic.claude-x'),
            prompt_template='{text}',
            batch_inference_dir=str(tmp_path),
            description='topic',
        )
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=8):
            pipeline = ExtractionPipeline(
                components=[stage], num_workers=2, batch_size=3, run_id='run-1', run_plan_store=plan_store
            )
        documents = TestQueueScheduling._chunks([100, 100])

        with (
            patch(f'{PIPELINE}.GraphRAGConfig'),
            patch(f'{MODULE}.GraphRAGConfig', Mock(bedrock=bedrock)),
            patch(f'{MODULE}.create_and_run_batch_job', side_effect=submit),
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', side_effect=lambda d, name, llm, **kw: outputs[name]),
        ):
            extracted = [n.text for d in pipeline.extract(documents) for n in d.nodes]

        return extracted, submitted

    def test_the_completed_job_comes_from_the_manifest_and_is_not_submitted_again(self, tmp_path):
        manifest = self._Manifest()
        cloud = {'outputs': {}, 'statuses': {}}
        recorded = {}
        plan_store = MagicMock()
        plan_store.manifest_store.return_value = manifest
        plan_store.resolve.side_effect = lambda plan: recorded.setdefault('plan', plan)

        with pytest.raises(BatchJobError, match='job failed'):
            self._run(tmp_path, cloud, plan_store, fail_after=1)

        assert sorted(r.state for r in manifest.records.values()) == [COMPLETE, SUBMITTED]
        completed = [r for r in manifest.records.values() if r.state == COMPLETE]
        [first_input] = [r.input_filename for r in completed]

        extracted, submitted = self._run(tmp_path, cloud, plan_store, fail_after=None)

        assert len(submitted) == 1 and submitted != [first_input], 'only the job that did not complete is submitted'
        assert sorted(extracted) == sorted(n.text for n in TestQueueScheduling._chunks([100, 100]))
        assert {r.state for r in manifest.records.values()} == {COMPLETE}
        assert completed[0].attempt == 1 and manifest.records[completed[0].partition_id].attempt == 1


class TestQueueSchedulingEndsEverySource:
    """
    Whatever the order jobs finish in, every extracted chunk comes out once,
    each source that comes out ends exactly once, and its last piece is the one
    that ends it.
    """

    @pytest.fixture(autouse=True)
    def _no_aws_clients(self):
        with patch(f'{PIPELINE}.GraphRAGConfig'):
            yield

    @staticmethod
    def _pipeline(components, num_workers=8, **kwargs):
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=8):
            return ExtractionPipeline(components=components, num_workers=num_workers, batch_size=50, **kwargs)

    @staticmethod
    def _stage(tmp_path, log=None, before=None, drop=None, fail=None):
        return TestQueueScheduling._stage(
            tmp_path, 'only', log if log is not None else [], before=before, drop=drop, fail=fail
        )

    @staticmethod
    def _slot_threads():
        return [t for t in threading.enumerate() if t.name.startswith('batch-slot-') and t.is_alive()]

    @staticmethod
    def _run_within(seconds, fn):
        outcome = {}

        def target():
            try:
                outcome['value'] = fn()
            except BaseException as e:
                outcome['error'] = e

        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        thread.join(seconds)
        assert not thread.is_alive(), 'the run did not end'
        return outcome

    @staticmethod
    def _check_ends(documents, expected_texts):
        texts = [n.text for d in documents for n in d.nodes]
        assert sorted(texts) == sorted(expected_texts)

        for source_id in {d.source_id() for d in documents}:
            pieces = [d for d in documents if d.source_id() == source_id]
            assert [d.final_part for d in pieces].count(True) == 1
            assert pieces[-1].final_part is True

    def _jobs_of(self, tmp_path, chunk_counts):
        """The first chunk of each job the cut makes, in cut order."""
        log = []
        pipeline = self._pipeline([self._stage(tmp_path, log)])
        list(pipeline.extract(TestQueueScheduling._chunks(chunk_counts)))
        return [texts[0] for _, texts in log]

    def _run_in_order(self, tmp_path, chunk_counts, order, drop=None):
        """Run with jobs finishing in the given order, each released once the one before it was taken."""
        firsts = self._jobs_of(tmp_path / 'cut', chunk_counts)
        assert len(firsts) == len(order)

        by_first = {first: rank for rank, first in enumerate(firsts)}
        turn = {rank: threading.Event() for rank in range(len(firsts))}
        turn[order[0]].set()
        run = BatchJobScheduler.run

        def before(name, nodes):
            rank = by_first[nodes[0].text]
            assert turn[rank].wait(10), 'a job was never released'

        def run_and_release(scheduler, jobs):
            taken = 0
            for finished in run(scheduler, jobs):
                taken += 1
                if taken < len(order):
                    turn[order[taken]].set()
                yield finished

        pipeline = self._pipeline([self._stage(tmp_path / 'run', before=before, drop=drop)])
        with patch.object(BatchJobScheduler, 'run', run_and_release):
            outcome = self._run_within(
                20, lambda: list(pipeline.extract(TestQueueScheduling._chunks(chunk_counts)))
            )

        assert 'error' not in outcome, outcome.get('error')
        return outcome['value']

    @staticmethod
    def _all_texts(chunk_counts):
        return [f'doc{d}-chunk{c}' for d, count in enumerate(chunk_counts) for c in range(count)]

    @pytest.mark.parametrize('chunk_counts', [[300], [150, 150], [350], [120, 120, 110]])
    @pytest.mark.parametrize('order', list(itertools.permutations(range(3))))
    def test_a_source_over_three_jobs_ends_once_whatever_order_the_jobs_finish_in(self, tmp_path, chunk_counts, order):
        documents = self._run_in_order(tmp_path, chunk_counts, list(order))

        self._check_ends(documents, self._all_texts(chunk_counts))

    @pytest.mark.parametrize('order', list(itertools.permutations(range(4))))
    def test_one_source_over_four_jobs_ends_once_whatever_order_the_jobs_finish_in(self, tmp_path, order):
        documents = self._run_in_order(tmp_path, [400], list(order))

        self._check_ends(documents, self._all_texts([400]))
        assert len(documents) <= 4

    @pytest.mark.parametrize('order', list(itertools.permutations(range(3))))
    def test_a_source_ends_when_every_chunk_left_in_its_last_jobs_is_dropped(self, tmp_path, order):
        drop = lambda name, node: node.text.startswith('doc0-') and int(node.text.rsplit('chunk', 1)[1]) >= 100

        documents = self._run_in_order(tmp_path, [300], list(order), drop=drop)

        self._check_ends(documents, self._all_texts([100]))

    def test_nothing_is_emitted_for_a_source_whose_chunks_are_all_dropped(self, tmp_path):
        log = []
        pipeline = self._pipeline([self._stage(tmp_path, log, drop=lambda name, node: node.text.startswith('doc1-'))])

        documents = list(pipeline.extract(TestQueueScheduling._chunks([150, 150, 150])))

        assert {d.source_id() for d in documents} == {'src-0', 'src-2'}
        self._check_ends(documents, self._all_texts([150]) + [t.replace('doc0', 'doc2') for t in self._all_texts([150])])

    @pytest.mark.parametrize('seed', range(40))
    def test_many_interleaved_sources_with_random_delays_and_drops_end_once_each(self, tmp_path, seed):
        rng = random.Random(seed)
        chunk_counts = [rng.choice([1, 5, 40, 99, 100, 101, 150, 230]) for _ in range(rng.randint(2, 14))]
        delays = {}
        dropped = {t for t in self._all_texts(chunk_counts) if rng.random() < rng.choice([0, 0.05, 0.4])}

        def before(name, nodes):
            time.sleep(delays.setdefault(nodes[0].text, rng.random() * 0.01))

        pipeline = self._pipeline(
            [self._stage(tmp_path, before=before, drop=lambda name, node: node.text in dropped)],
            num_workers=rng.choice([1, 2, 4])
        )
        outcome = self._run_within(
            30, lambda: list(pipeline.extract(TestQueueScheduling._chunks(chunk_counts)))
        )

        assert 'error' not in outcome, outcome.get('error')
        self._check_ends(outcome['value'], [t for t in self._all_texts(chunk_counts) if t not in dropped])

    def test_a_job_that_fails_while_a_piece_is_held_fails_the_run_and_leaves_no_slot(self, tmp_path, caplog):
        firsts = self._jobs_of(tmp_path / 'cut', [300])
        later_job_emitted = threading.Event()
        emit = ExtractionPipeline._emit_extracted

        def before(name, nodes):
            if nodes[0].text == firsts[1]:
                assert later_job_emitted.wait(10)
                raise RuntimeError('stage failed')

        def emit_and_note(pipeline, output_nodes, *args, **kwargs):
            if output_nodes and output_nodes[0].text == firsts[0]:
                later_job_emitted.set()
            return emit(pipeline, output_nodes, *args, **kwargs)

        pipeline = self._pipeline([self._stage(tmp_path / 'run', before=before)])
        seen = []

        def consume():
            for document in pipeline.extract(TestQueueScheduling._chunks([300])):
                seen.append(document)

        with patch.object(ExtractionPipeline, '_emit_extracted', emit_and_note):
            outcome = self._run_within(20, consume)

        assert isinstance(outcome.get('error'), RuntimeError)
        # A piece is never handed on twice, and none is handed on as the end of a source with chunks to come.
        texts = [n.text for d in seen for n in d.nodes]
        assert len(texts) == len(set(texts))
        assert not any(d.final_part for d in seen)
        assert 'latest piece of each was not returned' in caplog.text
        assert wait_until_no_slots(self._slot_threads)

    def test_a_reader_that_stops_while_a_piece_is_held_leaves_no_slot_and_raises_nothing(self, tmp_path):
        pipeline = self._pipeline([self._stage(tmp_path, before=lambda name, nodes: time.sleep(0.002))])
        documents = pipeline.extract(TestQueueScheduling._chunks([600]))

        # The first piece of a source with more to come is held, so the next one is the first that is handed on.
        next(documents)
        documents.close()

        assert wait_until_no_slots(self._slot_threads)

    @pytest.mark.parametrize('error', [SystemExit, KeyboardInterrupt, GeneratorExit])
    def test_an_error_that_is_not_an_exception_in_a_stage_is_raised_in_the_reader(self, tmp_path, error):
        before_threads = set(threading.enumerate())

        def before(name, nodes):
            if nodes[0].text == 'doc0-chunk100':
                raise error()

        pipeline = self._pipeline([self._stage(tmp_path, before=before)])
        outcome = self._run_within(
            20, lambda: list(pipeline.extract(TestQueueScheduling._chunks([300])))
        )

        assert isinstance(outcome.get('error'), error)
        assert wait_until_no_slots(self._slot_threads)
        assert wait_until_no_slots(lambda: [t for t in threading.enumerate() if t not in before_threads and t.name.startswith('batch-slot-')])

    @pytest.mark.parametrize('error', [SystemExit, KeyboardInterrupt, GeneratorExit])
    def test_an_error_that_is_not_an_exception_in_the_quota_probe_is_raised_in_the_reader(self, tmp_path, error):
        calls = []

        def probe():
            calls.append(1)
            if len(calls) == 3:
                raise error()
            return 0.0

        pipeline = self._pipeline([self._stage(tmp_path)])

        with patch(f'{PIPELINE}.take_quota_wait_seconds', probe):
            outcome = self._run_within(
                20, lambda: list(pipeline.extract(TestQueueScheduling._chunks([300])))
            )

        assert isinstance(outcome.get('error'), error)
        assert wait_until_no_slots(self._slot_threads)


def wait_until_no_slots(slot_threads, timeout=5):
    deadline = time.monotonic() + timeout
    while slot_threads() and time.monotonic() < deadline:
        time.sleep(0.01)
    return not slot_threads()


class _EchoExtractor(_BatchExtractor):
    """A batch extractor whose model answers with a line of text per record."""

    def _get_json(self, node, llm, inference_parameters):
        return {'recordId': node.node_id, 'modelInput': {}}

    def _update_node(self, node, node_metadata_map):
        node.metadata[f'extracted_{self.description}'] = node_metadata_map[node.node_id]
        return node


def _echo_inputs(output_dir, input_filename, llm, **kwargs):
    with open(os.path.join(os.path.dirname(output_dir), 'inputs', input_filename)) as f:
        return [(json.loads(line)['recordId'], f'text of {json.loads(line)["recordId"]}') for line in f]


def _what_was_extracted(documents):
    """What a consumer ends up with, whatever the order or the cut of the documents."""
    nodes = {}
    for document in documents:
        for node in document.nodes:
            assert node.node_id not in nodes
            metadata = {k: v for k, v in node.metadata.items() if k != EXTRACT_TIMESTAMP}
            nodes[node.node_id] = (document.source_id(), node.text, metadata)

    finals = {}
    for document in documents:
        finals[document.source_id()] = finals.get(document.source_id(), 0) + (1 if document.final_part else 0)

    return nodes, finals


class TestQueueSchedulingGivesWhatWavesGive:
    """The same input through both schedulers ends in the same nodes, whatever the cut and the order."""

    SCENARIOS = {
        'several documents': [150, 120, 90, 100],
        'one document': [250],
        'one small document': [30],
        'many small and large': [120, 5, 5, 130, 1, 100],
        'exact boundaries': [99, 100, 101, 199, 200, 201],
    }

    @staticmethod
    def _documents(tmp_path, scheduling, chunk_counts, extractors=None, **stage_kwargs):
        log = []
        stages = extractors or [
            TestQueueScheduling._stage(tmp_path, name, log, scheduling=scheduling, **stage_kwargs)
            for name in ('first', 'second')
        ]
        with patch(f'{PIPELINE}.multiprocessing.cpu_count', return_value=8):
            pipeline = ExtractionPipeline(components=stages, num_workers=1, batch_size=3)

        with patch(f'{PIPELINE}.GraphRAGConfig'):
            return list(pipeline.extract(TestQueueScheduling._chunks(chunk_counts)))

    @pytest.mark.parametrize('scenario', list(SCENARIOS))
    def test_the_same_nodes_and_one_final_piece_per_source(self, tmp_path, scenario):
        counts = self.SCENARIOS[scenario]

        waves = self._documents(tmp_path, 'waves', counts)
        queue = self._documents(tmp_path, 'queue', counts)

        waves_nodes, waves_finals = _what_was_extracted(waves)
        queue_nodes, queue_finals = _what_was_extracted(queue)

        assert queue_nodes == waves_nodes
        assert queue_finals == waves_finals
        assert set(queue_finals.values()) == {1}

    @pytest.mark.parametrize('scenario', ['several documents', 'many small and large', 'exact boundaries'])
    def test_auto_tuned_waves_and_queue_give_the_same_nodes(self, tmp_path, scenario):
        counts = self.SCENARIOS[scenario]

        waves = self._documents(tmp_path / 'waves', 'waves', counts, auto_tune=True)
        queue = self._documents(tmp_path / 'queue', 'queue', counts, auto_tune=True)

        assert _what_was_extracted(queue)[0] == _what_was_extracted(waves)[0]
        assert set(_what_was_extracted(queue)[1].values()) == {1}

    def test_chunks_a_stage_drops_are_dropped_in_both(self, tmp_path):
        drop = lambda name, node: name == 'second' and node.text.endswith(('chunk1', 'chunk7'))

        waves = self._documents(tmp_path, 'waves', [150, 120, 90, 100], drop=drop)
        queue = self._documents(tmp_path, 'queue', [150, 120, 90, 100], drop=drop)

        assert _what_was_extracted(queue)[0] == _what_was_extracted(waves)[0]
        assert len(_what_was_extracted(queue)[0]) == 460 - 8

    def test_a_stage_that_fails_fails_both_alike(self, tmp_path):
        fail = lambda name, nodes: name == 'second' and any(n.text == 'doc2-chunk0' for n in nodes)

        for scheduling in ('waves', 'queue'):
            with pytest.raises(RuntimeError, match='stage failed'):
                self._documents(tmp_path, scheduling, [150, 120, 90, 100], fail=fail)

    @pytest.mark.parametrize('scheduling', ['waves', 'queue'])
    def test_no_input_gives_no_documents(self, tmp_path, scheduling):
        assert self._documents(tmp_path, scheduling, []) == []

    @pytest.mark.parametrize('auto_tune', [False, True])
    @pytest.mark.parametrize('scenario', ['several documents', 'many small and large', 'exact boundaries'])
    def test_real_batch_extractors_give_the_same_nodes_and_leave_no_temp_files(self, tmp_path, scenario, auto_tune):
        counts = self.SCENARIOS[scenario]
        results = {}

        for scheduling in ('waves', 'queue'):
            directory = tmp_path / scheduling
            llm = Mock(spec=LLMCache)
            llm.llm = Mock(_get_all_kwargs=lambda: {})
            llm.model = 'anthropic.claude-x'

            extractors = [
                _EchoExtractor(
                    batch_config=BatchConfig(
                        role_arn='arn:role', region='us-east-1', bucket_name='b',
                        max_batch_size=100, max_num_concurrent_batches=2, scheduling=scheduling,
                        auto_tune=auto_tune,
                    ),
                    llm=llm, prompt_template='{text}',
                    batch_inference_dir=str(directory), description=name,
                )
                for name in ('first', 'second')
            ]

            with (
                patch(f'{BATCH_EXTRACTOR_MODULE}.GraphRAGConfig'),
                patch(f'{BATCH_EXTRACTOR_MODULE}.create_and_run_batch_job'),
                patch(f'{BATCH_EXTRACTOR_MODULE}.download_output_files'),
                patch(f'{BATCH_EXTRACTOR_MODULE}.process_batch_output_sync', side_effect=_echo_inputs),
            ):
                results[scheduling] = _what_was_extracted(
                    self._documents(directory, scheduling, counts, extractors=extractors)
                )

            temp = directory / 'temp'
            assert not temp.exists() or list(temp.iterdir()) == []

        assert results['queue'] == results['waves']
        nodes = results['queue'][0]
        assert all(m['extracted_first'] == f'text of {i}' and m['extracted_second'] == f'text of {i}'
                   for i, (_, _, m) in nodes.items())

    def test_a_source_whose_last_job_keeps_none_of_its_chunks_still_ends(self, tmp_path):
        first_piece_emitted = threading.Event()
        emit = ExtractionPipeline._emit_extracted

        def before(name, nodes):
            if name == 'first' and any(n.text == 'doc1-chunk50' for n in nodes):
                assert first_piece_emitted.wait(5)

        def emit_and_note(pipeline, output_nodes, *args, **kwargs):
            if any(n.text == 'doc1-chunk0' for n in output_nodes):
                first_piece_emitted.set()
            return emit(pipeline, output_nodes, *args, **kwargs)

        drop = lambda name, node: (
            name == 'second' and node.text.startswith('doc1-chunk') and int(node.text.rsplit('chunk', 1)[1]) >= 50
        )

        with patch.object(ExtractionPipeline, '_emit_extracted', emit_and_note):
            documents = self._documents(
                tmp_path, 'queue', [150, 150, 100], before=before, drop=drop, max_batch_size=100
            )

        pieces = [d for d in documents if d.source_id() == 'src-1']
        assert pieces
        assert [d.final_part for d in pieces].count(True) == 1
