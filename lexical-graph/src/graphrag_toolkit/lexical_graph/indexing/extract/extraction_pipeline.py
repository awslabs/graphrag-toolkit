# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import logging
import math
import multiprocessing
import time
from contextlib import closing
from collections import defaultdict, deque
from dataclasses import replace
from pipe import Pipe
from typing import List, Optional, Sequence, Generator, Iterable, Any, Tuple

from graphrag_toolkit.lexical_graph import TenantId
from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.versioning import EXTRACT_TIMESTAMP
from graphrag_toolkit.lexical_graph.indexing import IdGenerator
from graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils import run_pipeline, node_batcher
from graphrag_toolkit.lexical_graph.indexing.model import SourceType, SourceDocument, source_documents_from_source_types
from graphrag_toolkit.lexical_graph.indexing.extract.pipeline_decorator import PipelineDecorator
from graphrag_toolkit.lexical_graph.indexing.extract.source_doc_parser import SourceDocParser
from graphrag_toolkit.lexical_graph.indexing.build.checkpoint import Checkpoint, CheckpointFilter
from graphrag_toolkit.lexical_graph.indexing.extract.docs_to_nodes import DocsToNodes
from graphrag_toolkit.lexical_graph.indexing.extract.id_rewriter import IdRewriter
from graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base import BatchExtractorBase
from graphrag_toolkit.lexical_graph.indexing.extract.bucket_filler import BucketFiller
from graphrag_toolkit.lexical_graph.indexing.extract.job_cutter import JobCutter
from graphrag_toolkit.lexical_graph.indexing.extract.batch_job_scheduler import BatchJobScheduler
from graphrag_toolkit.lexical_graph.indexing.extract.run_plan import RunPlan, RunPlanMismatch, RECORDED_AS_WHEN_ABSENT
from graphrag_toolkit.lexical_graph.indexing.extract.run_store import RunRecordError
from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import BEDROCK_MIN_BATCH_SIZE, BEDROCK_MAX_BATCH_SIZE, take_quota_wait_seconds
from graphrag_toolkit.lexical_graph.utils import llm_concurrency
from graphrag_toolkit.lexical_graph.utils.arg_utils import coalesce

from llama_index.core.node_parser import NodeParser
from llama_index.core.utils import iter_batch
from llama_index.core.ingestion import IngestionPipeline
from llama_index.core.ingestion.pipeline import run_transformations
from llama_index.core.extractors.interface import BaseExtractor
from llama_index.core.schema import TransformComponent
from llama_index.core.schema import BaseNode, Document
from llama_index.core.schema import NodeRelationship

logger = logging.getLogger(__name__)

# The most workers a run plan may name for the queue path. This is a sanity
# bound on the plan, not Bedrock's quota: each worker runs up to
# max_num_concurrent_batches slots, and each slot can hold a paid batch job, so a
# plan asking for more workers than this was not written by a run of this library.
MAX_PLAN_WORKERS = 512

# The most source documents a run plan may name for one group on the queue path.
# The group is held in memory while it is chunked, so this bounds what an altered
# plan can ask for. It is 100 times the 1,000 the batch extraction guide uses as
# its example, and a run that needs more is refused before it writes its plan.
MAX_PLAN_BATCH_SIZE = 100_000


def _document_id(source_document:SourceDocument) -> str:
    """
    What a document is known by, however it arrived.

    The id rewriter derives it from the document's content, so it is the same
    id on every run. Chunks carry it on their source relationship; a document
    that has not been chunked yet is its own single node.
    """
    if source_document.refNode is not None:
        return source_document.refNode.node_id

    if not source_document.nodes:
        raise ValueError('A source document with no nodes cannot be named in a run plan')

    # Chunks name their source; an unchunked document is its own node.
    source = source_document.nodes[0].relationships.get(NodeRelationship.SOURCE)

    return source.node_id if source is not None else source_document.nodes[0].node_id


def _checked_plan_sizes(plan:RunPlan) -> RunPlan:
    """
    The plan, once its worker count and batch size are known to be usable.

    The plan is read back from storage on a restart, and the queue path starts a
    thread per slot from what it says, so a damaged or altered plan is refused
    before any thread starts.
    """
    for name, limit in (('num_workers', MAX_PLAN_WORKERS), ('batch_size', MAX_PLAN_BATCH_SIZE)):
        value = getattr(plan, name)
        if isinstance(value, bool) or not isinstance(value, int) or value < 1 or (limit and value > limit):
            raise RunRecordError(
                f'A run plan holds a {name} this run cannot use '
                f'[{name}: {value!r}, run_id: {plan.run_id!r}'
                f'{f", most allowed: {limit}" if limit else ""}]'
            )

    return plan


def _json_carriable(config:dict) -> dict:
    """
    The settings a plan can record. The snapshot keeps whatever pickles, the
    plan is JSON, and a value JSON cannot carry would fail the plan write
    before any work was submitted.
    """
    carriable = {}
    for name, value in config.items():
        try:
            json.dumps(value)
        except (TypeError, ValueError):
            logger.debug(f'Leaving a setting JSON cannot carry out of the run plan [{name}: {type(value).__name__}]')
            continue
        carriable[name] = value
    return carriable


def _in_plan_order(source_documents:List[SourceDocument], document_ids:List[str]) -> List[SourceDocument]:
    """
    The documents in the order the plan holds.

    A plan that names no documents leaves the order it was given, which is
    what a run writing its own plan for the first time gets back. Documents
    that share an id, because their content is the same, keep their relative
    order.
    """
    if not document_ids:
        return source_documents

    by_document_id = defaultdict(deque)
    for source_document in source_documents:
        by_document_id[_document_id(source_document)].append(source_document)

    # resolve() has already refused a plan whose ids differ from the collection's,
    # so this is a guard: a document the plan names and the collection lacks is
    # never dropped quietly.
    ordered = []
    for document_id in document_ids:
        if not by_document_id[document_id]:
            raise RunPlanMismatch(
                f'The plan names a document the collection did not supply [document_id: {document_id}]'
            )
        ordered.append(by_document_id[document_id].popleft())

    return ordered


class PassThroughDecorator(PipelineDecorator):
    """
    A decorator class that passes through input and output documents unchanged.

    This class is intended to be used as a no-op (no operation) decorator within
    a pipeline. It receives documents, performs no modifications, and forwards
    them as-is to the next component in the pipeline. The purpose of this class
    is to act as a placeholder or default decorator which enables seamless
    integration and testing of pipelines without altering the data flow.

    Attributes:
        None
    """
    def __init__(self):
        pass
    
    def handle_input_docs(self, nodes:Iterable[SourceDocument]):
        """
        Handles and processes the given input documents.

        This method takes an iterable of SourceDocument instances and processes them
        as required. The processed documents are then returned.

        Args:
            nodes (Iterable[SourceDocument]): An iterable containing SourceDocument
                instances to be handled.

        Returns:
            Iterable[SourceDocument]: The processed iterable of SourceDocument
                instances.
        """
        return nodes
    
    def handle_output_doc(self, node: SourceDocument) -> SourceDocument:
        """
        Handles the processing of a SourceDocument node and returns it after output handling.

        The method takes a single SourceDocument object as input, processes it, and returns
        the same SourceDocument object. It can be utilized to apply specific output-related
        handling or modifications to the input document.

        Args:
            node (SourceDocument): The document to be handled and returned after processing.

        Returns:
            SourceDocument: The processed document after output handling.
        """
        return node


class ExtractionPipeline():
    """Represents a data extraction pipeline with customizable components.

    This class defines a pipeline for processing and extracting data using a series
    of configurable components. The pipeline allows for the use of pre-processors,
    decorators, and post-processing logic to handle the data extraction workflow
    in a modular and scalable way. Additionally, it supports multi-worker execution,
    batching, and integration with filters and checkpoints for state management.

    Attributes:
        ingestion_pipeline (IngestionPipeline): The pipeline of components to transform
            input data.
        pre_processors (List[SourceDocParser]): Pre-processors used to parse input source
            documents before starting the extraction process.
        extraction_decorator (PipelineDecorator): A decorator for handling additional
            input and output transformations in the extraction pipeline.
        num_workers (int): The number of workers used for parallel processing in the
            pipeline.
        batch_size (int): The size of data batches for processing in the pipeline.
        show_progress (bool): Determines whether progress should be logged or displayed
            during pipeline execution.
        id_rewriter (IdRewriter): A component responsible for rewriting node identifiers
            within the extraction pipeline.
        extraction_filters (FilterConfig): Filters applied to input data nodes to
            determine which nodes are processed by the pipeline.
        pipeline_kwargs (dict): Additional runtime parameters and configurations for
            the pipeline components.
    """
    @staticmethod
    def create(components: List[TransformComponent], 
               pre_processors:Optional[List[SourceDocParser]]=None,
               extraction_decorator:PipelineDecorator=None, 
               num_workers=None, 
               batch_size=None, 
               show_progress=False, 
               checkpoint:Optional[Checkpoint]=None,
               tenant_id:Optional[TenantId]=None,
               extraction_filters:Optional[FilterConfig]=None,
               include_classification_in_entity_id:Optional[bool]=None,
               **kwargs:Any):
        """
        Creates an instance of the extraction pipeline, configured with specified components,
        optional pre-processors, decorators, filters, and other settings. This method returns
        a pipeline configured to extract data from source documents using the specified
        settings and options.

        This static method streamlines the process of constructing a pipeline by enabling
        customization through its arguments, including batching, progress visibility, tenant
        filtering, checkpointing, and additional behaviors via keyword arguments.

        Args:
            components (List[TransformComponent]): A list of components for the
                transformation pipeline.
            pre_processors (Optional[List[SourceDocParser]]): Optional list of pre-processors
                to apply on the source documents.
            extraction_decorator (PipelineDecorator): An optional decorator for customizing
                the extraction process.
            num_workers (Optional[int]): The number of workers to use for parallel processing.
            batch_size (Optional[int]): The number of items to process in each batch during
                execution.
            show_progress (bool): Specifies whether to display progress during the pipeline
                execution.
            checkpoint (Optional[Checkpoint]): An optional checkpoint configuration for managing
                pipeline state and recovery.
            tenant_id (Optional[TenantId]): An optional identifier to constrain data processing
                to a specific tenant.
            extraction_filters (Optional[FilterConfig]): An optional set of filters to apply for
                extraction rules.
            **kwargs (Any): Additional settings or configurations for extending the pipeline's
                behavior.

        Returns:
            Pipe: A configured pipeline object wrapping the extraction pipeline's extraction
            logic.
        """
        return Pipe(
            ExtractionPipeline(
                components=components, 
                pre_processors=pre_processors,
                extraction_decorator=extraction_decorator,
                num_workers=num_workers,
                batch_size=batch_size,
                show_progress=show_progress,
                checkpoint=checkpoint,
                tenant_id=tenant_id,
                extraction_filters=extraction_filters,
                include_classification_in_entity_id=include_classification_in_entity_id,
                **kwargs
            ).extract
        )
    
    def __init__(self, 
                 components: List[TransformComponent], 
                 pre_processors:Optional[List[SourceDocParser]]=None,
                 extraction_decorator:PipelineDecorator=None, 
                 num_workers=None, 
                 batch_size=None, 
                 show_progress=False, 
                 checkpoint:Optional[Checkpoint]=None,
                 tenant_id:Optional[TenantId]=None,
                 extraction_filters:Optional[FilterConfig]=None,
                 include_classification_in_entity_id:Optional[bool]=None,
                 **kwargs:Any):
        """
        Initializes the extraction pipeline with provided components, configurations, and optional
        pre-processing and filtering capabilities to handle document processing tasks. This class
        configures the pipeline with a series of components, manages their interactions, and sets up
        any necessary decorators for additional functionality.

        Args:
            components (List[TransformComponent]): A list of transformation components that constitute
                the extraction pipeline, which will process and transform the data.
            pre_processors (Optional[List[SourceDocParser]]): Optional list of pre-processors to parse
                source documents before they are ingested into the pipeline. Defaults to None.
            extraction_decorator (PipelineDecorator): Optional pipeline decorator for modifying or
                enhancing the extraction process. Defaults to PassThroughDecorator if not provided.
            num_workers (Optional[int]): Number of workers to parallelize the pipeline's processing.
                Defaults to the predefined configuration value.
            batch_size (Optional[int]): Batch size to determine how many items are processed concurrently.
                Defaults to the predefined configuration value.
            show_progress (bool): Flag to enable or disable progress visualization during pipeline execution.
                Defaults to False.
            checkpoint (Optional[Checkpoint]): Optional checkpoint to integrate filtering or additional
                processing into the pipeline. Defaults to None.
            tenant_id (Optional[TenantId]): Identifies the tenant for generating unique IDs within the
                pipeline's transformations. Defaults to None.
            extraction_filters (Optional[FilterConfig]): Configuration for additional filtering criteria
                to apply during the extraction process. Defaults to an empty FilterConfig instance.
            **kwargs (Any): Additional keyword arguments to be passed to the pipeline configurations.

        Attributes:
            ingestion_pipeline (IngestionPipeline): The constructed pipeline consisting of all configured
                transformation components, responsible for processing the ingested documents.
            pre_processors (List[SourceDocParser]): A list of pre-processors, if provided, for initial
                parsing of source documents.
            extraction_decorator (PipelineDecorator): The decorator used to modify or extend the extraction
                logic as part of the pipeline execution.
            num_workers (int): The number of workers allocated for parallel processing in the pipeline.
            batch_size (int): The size of processing batches for the pipeline's operations.
            show_progress (bool): Indicates whether progress visualization is enabled during pipeline
                execution.
            id_rewriter (IdRewriter): A rewriter for generating unique IDs to ensure document traceability
                within the pipeline.
            extraction_filters (FilterConfig): Holds the configuration for additional filters to refine
                the data extraction process.
            pipeline_kwargs (dict): Captures any additional pipeline configuration settings provided
                via keyword arguments.
        """
        components = components or []
        # Capture whether the caller explicitly supplied batch_size before it is
        # coalesced to the config default. Under auto-tuning this distinguishes a
        # user-requested per-round document cap from the (irrelevant) default.
        explicit_batch_size = batch_size
        num_workers = coalesce(num_workers, GraphRAGConfig.extraction_num_workers)
        batch_size = coalesce(batch_size, GraphRAGConfig.extraction_batch_size)
        include_classification_in_entity_id = coalesce(include_classification_in_entity_id, GraphRAGConfig.include_classification_in_entity_id)
        extract_timestamp = kwargs.pop('extract_timestamp', None)
        source_id_width = kwargs.pop('source_id_width', None)
        partition_workers = kwargs.pop('partition_workers', None)
        run_id = kwargs.pop('run_id', None)
        run_plan_store = kwargs.pop('run_plan_store', None)

        # num_workers decides how the input is divided; num_processes decides
        # how many processes run the pieces. A fresh run caps both at the core
        # count, as before. A run that must divide its input as an earlier run
        # did passes that run's count as partition_workers, and keeps it even on
        # a host with fewer cores, where the pieces then queue for processes.
        if partition_workers is not None:
            num_workers = partition_workers
        elif num_workers > multiprocessing.cpu_count():
            num_workers = multiprocessing.cpu_count()
            logger.debug(f'Setting num_workers to CPU count [num_workers: {num_workers}]')

        host_cores = multiprocessing.cpu_count()
        num_processes = min(num_workers, host_cores)

        for c in components:
            if isinstance(c, BaseExtractor):
                c.show_progress = show_progress

        id_generator=IdGenerator(
            tenant_id=tenant_id, 
            include_classification_in_entity_id=include_classification_in_entity_id,
            source_id_width=source_id_width
        )
        

        def add_id_rewriter(c):
            """
            Pipeline that processes input data through multiple transformation components and optional
            pre-processing steps. It supports concurrency and batching to improve efficiency. An optional
            decorator can be applied to the extraction process, and advanced configurations such as filters
            or checkpoints can be provided.

            Args:
                components (List[TransformComponent]): A list of transformation components that process
                    the data in a sequence.
                pre_processors (Optional[List[SourceDocParser]]): A list of pre-processing components to
                    parse and prepare the input data before it enters the transformation pipeline.
                extraction_decorator (PipelineDecorator): An optional decorator applied to the extraction
                    process for extra functionality.
                num_workers (Optional[int]): The number of worker threads used for processing. If not
                    provided, processing is done synchronously.
                batch_size (Optional[int]): The size of the batches processed at a time. Determines how
                    input data is split and processed.
                show_progress (bool): If True, displays a progress indicator during processing. Defaults to
                    False.
                checkpoint (Optional[Checkpoint]): Optional checkpoint configuration to manage or resume
                    processing from a specific point.
                tenant_id (Optional[TenantId]): An optional identifier for associating the pipeline
                    components with a specific tenant context.
                extraction_filters (Optional[FilterConfig]): Optional configuration specifying filters to
                    apply during the extraction process.
                **kwargs (Any): Additional parameters for further customization of the pipeline or its
                    methods.
            """
            if isinstance(c, NodeParser):
                logger.debug(f'Wrapping {type(c).__name__} with IdRewriter')
                return IdRewriter(inner=c, id_generator=id_generator)
            else:
                return c
            
        components = [add_id_rewriter(c) for c in components]
        
        if not any([isinstance(c, IdRewriter) for c in components]):
            logger.debug(f'Adding DocToNodes to components')
            components.insert(0, IdRewriter(inner=DocsToNodes(), id_generator=id_generator))
            
        if checkpoint:
            components = [checkpoint.add_filter(c, tenant_id) for c in components]

        logger.debug(f'Extract pipeline components: {[type(c).__name__ for c in components]}')

        self.ingestion_pipeline = IngestionPipeline(transformations=components, disable_cache=True)
        self.pre_processors = pre_processors or []
        self.extraction_decorator = extraction_decorator or PassThroughDecorator()
        self.num_workers = num_workers
        self.num_processes = num_processes
        self.run_id = run_id
        self.run_plan_store = run_plan_store
        self.host_cores = host_cores
        self.batch_size = batch_size
        self.show_progress = show_progress
        self.id_rewriter = IdRewriter(id_generator=id_generator)
        self.extraction_filters = extraction_filters or FilterConfig()
        self.extract_timestamp = extract_timestamp
        self.pipeline_kwargs = kwargs
        self.manifest_store = self._manifest_store()

        # The store travels with the extractor, which is all a worker process
        # receives. A checkpoint wraps every component above, so the extractor
        # is reached through the wrapper rather than found beside it.
        if self.manifest_store is not None:
            for c in components:
                extractor = self._unwrap_component(c)
                if isinstance(extractor, BatchExtractorBase):
                    extractor.manifest_store = self.manifest_store

        # Detect auto-tuning batch extraction from the batch extractor's config.
        # Auto-tuning is only meaningful when a Bedrock batch extractor is present.
        self._batch_config = self._find_batch_config(components)
        self._auto_tune = bool(self._batch_config and getattr(self._batch_config, 'auto_tune', False))
        self._explicit_batch_size = explicit_batch_size
        self._scheduling = self._resolve_scheduling()

        if self._auto_tune:
            logger.info(
                f'Auto-tuning batch extraction enabled '
                f'[num_workers: {self.num_workers}, max_batch_size: {self._batch_config.max_batch_size}]'
            )
            if getattr(self._batch_config, 'max_num_concurrent_batches', None):
                logger.info(
                    f'Auto-tuning submits num_workers ({self.num_workers}) batch jobs per round '
                    f'as the unit of concurrency; max_num_concurrent_batches '
                    f'({self._batch_config.max_num_concurrent_batches}) is not used in this mode'
                )

    def _resolve_scheduling(self) -> str:
        """
        'queue' when every component from the first extractor on is a batch
        extractor, otherwise 'waves'. A batch config that sets scheduling to
        'waves' gets waves. With no setting, a pipeline that cannot queue falls
        back to waves quietly; with 'queue' set, it warns.

        The queue path runs each extractor as a stage of its own, so a
        component of another kind in the tail has no stage to run in.
        """
        requested = getattr(self._batch_config, 'scheduling', None)
        if self._batch_config is None or requested == 'waves':
            return 'waves'

        _, extractor_transforms = self._split_transformations()
        if extractor_transforms and all(
            isinstance(self._unwrap_component(c), BatchExtractorBase) for c in extractor_transforms
        ):
            return 'queue'

        if requested == 'queue':
            logger.warning(
                'Queue scheduling needs every component after the chunking components to be a batch '
                'extractor. Using wave scheduling instead.'
            )
        return 'waves'

    @staticmethod
    def _unwrap_component(c):
        """Return the underlying component, unwrapping a CheckpointFilter if present."""
        return c.inner if isinstance(c, CheckpointFilter) else c

    @classmethod
    def _find_batch_config(cls, components):
        """Return the BatchConfig from the first BatchExtractorBase component, if any."""
        for c in components:
            inner = cls._unwrap_component(c)
            if isinstance(inner, BatchExtractorBase):
                return inner.batch_config
        return None
    
    def _source_documents_from_base_nodes(self, nodes:Sequence[BaseNode]) -> Generator[SourceDocument, None, None]:
        """
        Converts a sequence of BaseNode objects into a list of SourceDocument objects
        organized by their source relationships.

        This method iterates through the provided nodes, groups them by their associated
        source IDs as indicated by their relationships, and returns a list of
        SourceDocument objects, each containing the grouped nodes.

        Args:
            nodes (Sequence[BaseNode]): A sequence of BaseNode objects to be processed into
                SourceDocument objects.

        Returns:
            List[SourceDocument]: A list of SourceDocument objects, each containing nodes
                grouped by their source relationship.
        """
        current_source_id = None
        current_source_document = None
        
        for node in nodes:
            source_info = node.relationships[NodeRelationship.SOURCE]
            source_id = source_info.node_id
            
            if not current_source_id:
                current_source_document = SourceDocument()
                current_source_id = source_id
 
            if source_id != current_source_id:
                if current_source_document:
                    yield current_source_document
                current_source_document = SourceDocument()
                current_source_id = source_id
                
            current_source_document.nodes.append(node)
            
        if current_source_document:
            yield current_source_document
    
    def extract(self, inputs: Iterable[SourceType]):
        """
        Extracts data from a given input source using multiple processing stages.

        Dispatches to the auto-tuning path when a batch extractor with
        ``auto_tune=True`` is present, otherwise runs the fixed-``batch_size``
        path with unchanged behavior.

        Args:
            inputs (Iterable[SourceType]): An iterable of input source types
                to be processed by the extraction pipeline.

        Yields:
            SourceDocument: Processed and extracted source documents after
                being handled by the extraction pipeline and decorators.
        """
        if self._follows_a_run_plan():
            if self._auto_tune:
                raise ValueError(
                    'A run plan does not yet cover the auto-tuned path. Run without run_id, '
                    'or without an auto-tuning batch extractor.'
                )
            source_documents, plan = self._follow_run_plan(inputs)
            if self._scheduling == 'queue':
                yield from self._extract_queued(source_documents, plan=plan)
            else:
                yield from self._extract_fixed_batch(source_documents, plan=plan)
            # A run that dies never reaches here, and leaves its records where
            # a restart still finds them.
            self.manifest_store.merge_rollup(GraphRAGConfig.s3)
        elif self._scheduling == 'queue':
            yield from self._extract_queued(inputs)
        elif self._auto_tune:
            yield from self._extract_auto_tuned(inputs)
        else:
            yield from self._extract_fixed_batch(inputs)

    def _manifest_store(self):
        """Where this run records each partition, beside its plan. None when it keeps no record."""
        if self.run_id is None or self.run_plan_store is None:
            return None

        return self.run_plan_store.manifest_store(self.run_id)

    def _follows_a_run_plan(self) -> bool:
        """
        Whether this run records how it divided its input.

        A run id with nowhere to keep the plan is a mistake rather than an
        opt-out: the run would look restartable and not be.
        """
        if self.run_id is not None and self.run_plan_store is None:
            raise ValueError(
                f'A run id needs somewhere to keep its plan. Pass run_plan_store. '
                f'[run_id: {self.run_id}]'
            )

        return self.run_id is not None

    def _follow_run_plan(self, inputs: Iterable[SourceType]) -> Tuple[List[SourceDocument], RunPlan]:
        """
        Fix how this run divides its input, or take up the division an earlier
        run of the same id recorded.

        Documents come back in the plan's order, so a restart on a host with
        fewer cores divides them as the original run did.

        Only the id rewriter runs here, because ids are all the plan needs. The
        pre-processors stay in the batch loop, where they see a batch at a time
        and a restart that is about to be refused has not paid for them.

        Ids are therefore fixed from the content as supplied. A pre-processor
        that changed a node's text or metadata would not change its id under a
        run id, and would under none; a SourceDocParser used with run plans
        must leave node content as it finds it.
        """
        source_documents = list(self.id_rewriter.handle_source_docs(
            list(source_documents_from_source_types(inputs))
        ))

        batch_extractors = [
            extractor
            for extractor in map(self._unwrap_component, self.ingestion_pipeline.transformations)
            if isinstance(extractor, BatchExtractorBase)
        ]
        job_sizes = {extractor.batch_config.max_batch_size for extractor in batch_extractors}

        self._adopt_recorded_waves()

        offered = RunPlan(
            run_id=self.run_id,
            document_ids=[_document_id(source_document) for source_document in source_documents],
            num_workers=self.num_workers,
            batch_size=self.batch_size,
            config=_json_carriable(GraphRAGConfig.get_config_snapshot()),
            max_batch_size=job_sizes.pop() if len(job_sizes) == 1 else None,
            scheduling=self._scheduling,
        )
        if self._scheduling == 'queue':
            # Refused before it is written, so a restart never meets a plan it refuses.
            _checked_plan_sizes(offered)

        plan = self.run_plan_store.resolve(offered)

        # The extractors cut their own jobs, in the worker processes, so the
        # recorded size has to be in each extractor's config before they go.
        if plan.max_batch_size is not None:
            for extractor in batch_extractors:
                if extractor.batch_config.max_batch_size != plan.max_batch_size:
                    logger.info(
                        f'Using the max_batch_size this run started with '
                        f'[recorded: {plan.max_batch_size}, configured: {extractor.batch_config.max_batch_size}]'
                    )
                    extractor.batch_config = replace(extractor.batch_config, max_batch_size=plan.max_batch_size)

        return _in_plan_order(source_documents, plan.document_ids), plan

    def _adopt_recorded_waves(self):
        """
        A run that started in waves (a plan without the field counts as waves)
        continues in waves when scheduling was left at its default. An explicit
        'queue' is not changed, so the plan check refuses it.
        """
        if self._scheduling != 'queue' or getattr(self._batch_config, 'scheduling', None) is not None:
            return

        recorded = self.run_plan_store.read(self.run_id, GraphRAGConfig.s3)
        if recorded is not None and (recorded.scheduling or RECORDED_AS_WHEN_ABSENT['scheduling']) == 'waves':
            logger.info(f'Continuing in waves, as this run started [run_id: {self.run_id}]')
            self._scheduling = 'waves'

    def _extract_fixed_batch(self, inputs: Iterable[SourceType], plan:Optional[RunPlan]=None):
        """
        Extracts data using the fixed-``batch_size`` strategy (default behavior).

        This method processes a collection of input source types to extract
        relevant data by applying a series of pre-processing stages and
        running an ingestion pipeline for extraction. The process includes
        filtering metadata, handling document batches, and decorating the
        extracted output source documents.

        Args:
            inputs (Iterable[SourceType]): An iterable of input source types
                to be processed by the extraction pipeline.

        Yields:
            SourceDocument: Processed and extracted source documents after
                being handled by the extraction pipeline and decorators.
        """
        def get_source_metadata(node):
            if isinstance(node, Document):
                return node.metadata
            else:
                return node.relationships[NodeRelationship.SOURCE].metadata

        # A plan fixes how this run divides its input, whatever the host or the
        # current configuration would otherwise choose.
        # The queue path refuses a plan whose sizes are unusable (_checked_plan_sizes).
        # This path takes the plan's values as they are, as it always has.
        batch_size = plan.batch_size if plan else self.batch_size
        num_workers = plan.num_workers if plan else self.num_workers
        num_processes = min(num_workers, self.host_cores)

        input_source_documents = source_documents_from_source_types(inputs)

        total_batches = math.ceil(len(inputs) / batch_size) if hasattr(inputs, '__len__') else None

        for batch_num, source_documents in enumerate(iter_batch(input_source_documents, batch_size), 1):

            for pre_processor in self.pre_processors:
                source_documents = pre_processor.parse_source_docs(source_documents)

            source_documents = self.id_rewriter.handle_source_docs(source_documents)
            source_documents = self.extraction_decorator.handle_input_docs(source_documents)

            input_nodes = [
                n
                for sd in source_documents
                for n in sd.nodes
            ]

            filtered_input_nodes = [
                node
                for node in input_nodes
                if self.extraction_filters.filter_source_metadata_dictionary(get_source_metadata(node))
            ]

            batch_label = f'{batch_num}/{total_batches}' if total_batches else f'{batch_num}'
            logger.info(f'Running extraction pipeline [batch: {batch_label}, batch_size: {batch_size}, num_workers: {num_workers}]')
            
            node_batches = node_batcher(
                num_batches=num_workers, 
                nodes=filtered_input_nodes
            )
                        
            output_nodes = run_pipeline(
                self.ingestion_pipeline,
                node_batches,
                num_workers=num_processes,
                **self.pipeline_kwargs
            )

            yield from self._emit_extracted(output_nodes)

    def _split_transformations(self):
        """Partition the ingestion transformations into a chunking prefix and an
        extractor tail.

        The chunking prefix is everything up to (but not including) the first
        extractor (``BaseExtractor``); the extractor tail is the extractor and
        everything after it. Components may be wrapped by ``CheckpointFilter``,
        which is unwrapped only for the isinstance test - the original (possibly
        wrapped) component is retained so checkpoint filtering is preserved.

        Returns:
            Tuple[List[TransformComponent], List[TransformComponent]]: The
            (chunking_transforms, extractor_transforms) partition.
        """
        transformations = self.ingestion_pipeline.transformations
        split_index = None
        for i, c in enumerate(transformations):
            if isinstance(self._unwrap_component(c), BaseExtractor):
                split_index = i
                break

        if split_index is None:
            # No extractor found; treat everything as chunking (extractor tail empty).
            return list(transformations), []

        return list(transformations[:split_index]), list(transformations[split_index:])

    def _chunk_source_document(self, source_document, chunking_transforms, get_source_metadata):
        """Apply pre-processing, id rewriting, decorator input hook, chunking, and
        extraction filters to a single source document, returning its filtered chunks.

        Mirrors the per-batch preparation in ``_extract_fixed_batch`` but for one
        document at a time so chunk counts are known before bucket assignment.
        """
        return self._chunk_source_documents([source_document], chunking_transforms, get_source_metadata)

    def _chunk_source_documents(self, source_documents, chunking_transforms, get_source_metadata):
        """Apply pre-processing, id rewriting, decorator input hook, chunking, and
        extraction filters to a group of source documents, returning their filtered
        chunks. The pre-processors see the group as one batch."""
        for pre_processor in self.pre_processors:
            source_documents = pre_processor.parse_source_docs(source_documents)

        source_documents = self.id_rewriter.handle_source_docs(source_documents)
        source_documents = self.extraction_decorator.handle_input_docs(source_documents)

        input_nodes = [
            n
            for sd in source_documents
            for n in sd.nodes
        ]

        # Run the chunking prefix (node parsers, checkpoint-wrapped or not) in the
        # main process so the resulting chunk count is known before assignment.
        chunked_nodes = run_transformations(
            input_nodes,
            transformations=chunking_transforms,
            in_place=True,
            cache=None,
        ) if chunking_transforms else input_nodes

        filtered_nodes = [
            node
            for node in chunked_nodes
            if self.extraction_filters.filter_source_metadata_dictionary(get_source_metadata(node))
        ]

        return filtered_nodes

    def _run_extractor_round(self, round_buckets, extractor_transforms):
        """Run the extractor tail over a round's pre-sized job buckets.

        Buckets are processed across at most ``num_processes`` worker processes,
        preserving the existing parallelism. Each bucket is at most
        max_batch_size, except when the Bedrock minimum or a merged tail pushes
        it over. The overshoot is always under 100 records, so split_nodes
        submits the bucket as one job.
        """
        num_workers = min(self.num_processes, len(round_buckets))

        if not extractor_transforms:
            # No extractor tail; nodes pass through unchanged.
            for bucket in round_buckets:
                for node in bucket:
                    yield node
            return

        extractor_pipeline = IngestionPipeline(transformations=extractor_transforms, disable_cache=True)

        output_nodes = run_pipeline(
            extractor_pipeline,
            round_buckets,
            num_workers=num_workers,
            **self.pipeline_kwargs
        )

        for node in output_nodes:
            yield node

    def _extract_auto_tuned(self, inputs: Iterable[SourceType]):
        """
        Extracts data using auto-tuning batch extraction.

        Streams source documents one at a time, chunks each in the main process,
        and accumulates the chunks in a :class:`BucketFiller`. When a round fills
        (``num_workers x max_batch_size`` chunks), it is sliced contiguously into
        jobs of ``max_batch_size`` and submitted. At input exhaustion the
        remainder is re-split with the previous round when every job stays under
        ``max_batch_size + BEDROCK_MIN_BATCH_SIZE`` and within
        ``BEDROCK_MAX_BATCH_SIZE``, or else split evenly and
        submitted as a final round. The user-supplied ``batch_size``
        (if any) acts only as an upper bound on documents consumed per round.

        Args:
            inputs (Iterable[SourceType]): An iterable of input source types.

        Yields:
            SourceDocument: Processed and extracted source documents.
        """
        def get_source_metadata(node):
            if isinstance(node, Document):
                return node.metadata
            else:
                return node.relationships[NodeRelationship.SOURCE].metadata

        max_batch_size = self._batch_config.max_batch_size

        if self._explicit_batch_size is not None:
            logger.info(
                f'Auto-tuning enabled; interpreting batch_size ({self._explicit_batch_size}) as a '
                f'cap on source documents consumed per round'
            )
        docs_per_round_cap = self._explicit_batch_size

        chunking_transforms, extractor_transforms = self._split_transformations()

        # Under auto-tuning, num_workers is the number of batch jobs per full
        # round (each up to max_batch_size) and the unit of job concurrency. It
        # supersedes max_num_concurrent_batches, which is the per-worker job
        # concurrency of the fixed-batch path.
        filler = BucketFiller(
            num_workers=self.num_workers,
            max_batch_size=max_batch_size,
            min_batch_size=BEDROCK_MIN_BATCH_SIZE,
        )

        # round_state is mutable so the nested closures see updates.
        round_state = {'num': 0, 'docs': 0}

        # Chunks fed in for each source and not yet submitted. Counted on the way
        # in rather than on the way out, because extraction can emit fewer nodes
        # than it was given: a checkpointed run drops chunks already extracted.
        outstanding = defaultdict(int)

        def source_id_of(node):
            return node.relationships[NodeRelationship.SOURCE].node_id

        def sources_finished_by(round_jobs):
            """
            The sources this round leaves with nothing left to extract.

            Consumes from `outstanding` as it counts, so it answers for each
            round once. Calling it twice on the same round reports no sources
            the second time.
            """
            submitted = defaultdict(int)
            for job in round_jobs:
                for node in job:
                    submitted[source_id_of(node)] += 1

            finished = set()
            for source_id, count in submitted.items():
                outstanding[source_id] -= count
                if outstanding[source_id] <= 0:
                    del outstanding[source_id]
                    finished.add(source_id)
            return finished

        # Submission is deferred by one round (`held`) so the final remainder can
        # be re-split with the previous round rather than waiting for a round of
        # its own, or falling back to slow synchronous extraction when it is
        # below BEDROCK_MIN_BATCH_SIZE.
        held = {'jobs': None, 'docs': 0}

        def emit_jobs(round_jobs, trigger, docs_consumed):
            round_state['num'] += 1
            job_sizes = [len(j) for j in round_jobs]
            logger.info(
                f'Submitting auto-tuned extraction round '
                f'[round: {round_state["num"]}, trigger: {trigger}, jobs: {len(round_jobs)}, '
                f'job_sizes: {job_sizes}, documents_consumed: {docs_consumed}]'
            )
            if len(round_jobs) < self.num_workers:
                logger.info(
                    f'Round holds {len(round_jobs)} job(s) '
                    f'(num_workers={self.num_workers}) - too few chunks to give every worker a job of at least the Bedrock minimum'
                )
            logger.debug(f'Auto-tuned round job sizes: {job_sizes}')
            finished_sources = sources_finished_by(round_jobs)
            yield from self._emit_extracted(
                self._run_extractor_round(round_jobs, extractor_transforms),
                finished_sources
            )

        def flush(trigger):
            # Drain the current buffer into a round, submit the previously-held
            # round, and hold the newly-drained one for possible tail-merge.
            round_jobs = filler.drain_round()
            if not round_jobs:
                return
            if held['jobs'] is not None:
                yield from emit_jobs(held['jobs'], 'full', held['docs'])
            held['jobs'] = round_jobs
            held['docs'] = round_state['docs']
            round_state['docs'] = 0

        input_source_documents = source_documents_from_source_types(inputs)

        for source_document in input_source_documents:

            chunks = self._chunk_source_document(
                source_document, chunking_transforms, get_source_metadata
            )

            if not chunks:
                continue

            # Flush before a document that would overshoot round capacity, so it
            # isn't split across rounds, or when an explicit batch_size caps the
            # documents per round. Don't flush a buffer below the Bedrock minimum:
            # that would strand a sub-minimum round on synchronous extraction, so
            # carry it forward to fill the round instead.
            over_doc_cap = docs_per_round_cap is not None and round_state['docs'] >= docs_per_round_cap
            if over_doc_cap:
                yield from flush(trigger='batch_size_cap')
            elif filler.would_overshoot(len(chunks)) and filler.pending() >= BEDROCK_MIN_BATCH_SIZE:
                yield from flush(trigger='full')

            if len(chunks) > filler.round_capacity:
                logger.warning(
                    f'Document produced {len(chunks)} chunks, exceeding a full round capacity '
                    f'({filler.round_capacity} = num_workers {self.num_workers} x max_batch_size '
                    f'{max_batch_size}). Its chunks will be split across multiple rounds and may be '
                    f'emitted as more than one SourceDocument. Increase max_batch_size or num_workers '
                    f'to keep large documents whole.'
                )

            for chunk in chunks:
                outstanding[source_id_of(chunk)] += 1

            filler.add_document_chunks(chunks)
            round_state['docs'] += 1

            # A single document larger than a whole round's capacity is drained
            # in full rounds off the front; the remainder carries forward.
            while filler.pending() >= filler.round_capacity:
                yield from flush(trigger='full')

        # Drain the final remainder and reconcile with the held round.
        final_jobs = filler.drain_round()
        final_docs = round_state['docs']

        if held['jobs'] is not None and final_jobs:
            # Re-split the held round together with the tail, so the tail needs
            # no round of its own. The jobs may then exceed max_batch_size, but
            # only while split_nodes still submits each as one job and Bedrock's
            # hard per-job record limit holds.
            merged = filler.split([node for job in held['jobs'] + final_jobs for node in job])
            largest = max(len(j) for j in merged)
            if largest < max_batch_size + BEDROCK_MIN_BATCH_SIZE and largest <= BEDROCK_MAX_BATCH_SIZE:
                held['jobs'] = merged
                held['docs'] += final_docs
                final_jobs = []

        if held['jobs'] is not None:
            yield from emit_jobs(held['jobs'], 'full', held['docs'])
        if final_jobs:
            yield from emit_jobs(final_jobs, 'exhausted', final_docs)

    def _extract_queued(self, inputs: Iterable[SourceType], plan:Optional[RunPlan]=None):
        """
        Extracts data with queue scheduling: no group or round waits for another.

        Documents are prepared in the calling thread in groups of ``batch_size``
        (one at a time under auto-tuning), their chunks are cut into jobs by a
        :class:`JobCutter`, and a :class:`BatchJobScheduler` runs each job through
        every batch extractor in turn on ``num_workers x max_num_concurrent_batches``
        threads (``num_workers`` under auto-tuning). A job moves to the next
        extractor as soon as the one before it ends, and its output is emitted as
        soon as the last extractor ends, so documents arrive in completion order.

        The extract timestamp is taken once, at the start of the run.

        The last piece emitted for a source that spans several jobs is held back
        until the source is known to be finished, so that it can carry the end
        marker even when the last job to finish holds none of the source's chunks.

        Args:
            inputs (Iterable[SourceType]): An iterable of input source types.
            plan (Optional[RunPlan]): The plan a restartable run follows. It
                fixes ``batch_size`` and ``num_workers``, which the cut depends on.

        Yields:
            SourceDocument: Processed and extracted source documents.
        """
        def get_source_metadata(node):
            if isinstance(node, Document):
                return node.metadata
            else:
                return node.relationships[NodeRelationship.SOURCE].metadata

        def source_id_of(node):
            return node.relationships[NodeRelationship.SOURCE].node_id

        chunking_transforms, extractor_transforms = self._split_transformations()
        extractors = [self._unwrap_component(c) for c in extractor_transforms]

        if plan:
            _checked_plan_sizes(plan)
        num_workers = plan.num_workers if plan else self.num_workers
        batch_size = 1 if self._auto_tune else (plan.batch_size if plan else self.batch_size)
        # The stages may be set to different job sizes and concurrency limits. The
        # smallest of each keeps a job within every stage, so no stage splits it
        # over more slots than it holds or runs more jobs at once than it allows.
        max_batch_size = min(e.batch_config.max_batch_size for e in extractors)
        max_concurrent = min(e.batch_config.max_num_concurrent_batches for e in extractors)
        num_slots = num_workers if self._auto_tune else num_workers * max(1, max_concurrent)
        run_timestamp = self.extract_timestamp or int(time.time() * 1000)

        # Chunks fed in for each source and not yet through the last stage. Counted
        # on the way in, because a stage can return fewer nodes than it was given:
        # a checkpointed run drops chunks already extracted.
        outstanding = defaultdict(int)

        def stage(component):
            return lambda nodes: component(nodes, **self.pipeline_kwargs)

        def feed():
            cutter = JobCutter(num_workers=num_workers, max_batch_size=max_batch_size)

            def tagged(jobs):
                for job in jobs:
                    submitted = defaultdict(int)
                    for node in job:
                        submitted[source_id_of(node)] += 1
                    yield job, dict(submitted)

            for batch_num, source_documents in enumerate(
                iter_batch(source_documents_from_source_types(inputs), batch_size), 1
            ):
                chunks = self._chunk_source_documents(source_documents, chunking_transforms, get_source_metadata)
                for chunk in chunks:
                    outstanding[source_id_of(chunk)] += 1
                logger.debug(f'Prepared documents for queued extraction [batch: {batch_num}, chunks: {len(chunks)}]')
                yield from tagged(cutter.add(chunks))

            yield from tagged(cutter.finish())

        def sources_finished_by(submitted):
            finished = set()
            for source_id, count in submitted.items():
                outstanding[source_id] -= count
                if outstanding[source_id] <= 0:
                    del outstanding[source_id]
                    finished.add(source_id)
            return finished

        # The cache of clients is filled without a lock, so fill it here, before
        # any slot thread asks. A run too small for a batch job needs no client,
        # so a failure to make one is left for the extractor to raise if it does.
        try:
            GraphRAGConfig.s3
            GraphRAGConfig.bedrock
        except Exception as e:
            logger.debug(f'Could not create the AWS clients before starting the slots [error: {e!s}]')

        logger.info(
            f'Running queued batch extraction [stages: {len(extractors)}, slots: {num_slots}, '
            f'max_batch_size: {max_batch_size}, batch_size: {batch_size}]'
        )

        # The count of quota seconds is one for the process, so what an earlier
        # run left in it is not this run's.
        take_quota_wait_seconds()

        scheduler = BatchJobScheduler(
            stages=[stage(c) for c in extractor_transforms],
            num_slots=num_slots,
            quota_wait_probe=take_quota_wait_seconds
        )

        # The last piece of each source that has more to come, kept back until the
        # source ends. If the job that ends it holds no chunk of the source (a stage
        # dropped them), that piece is the one that carries the end marker.
        held = {}

        def releasing(pieces, finished_sources):
            for piece in pieces:
                source_id = piece.source_id()
                if source_id in held:
                    yield held.pop(source_id)
                if piece.final_part:
                    yield piece
                else:
                    held[source_id] = piece

            for source_id in finished_sources:
                if source_id in held:
                    piece = held.pop(source_id)
                    piece.final_part = True
                    yield piece

        try:
            # closing() ends the slots at once if the code below raises or the
            # caller stops reading.
            with closing(scheduler.run(feed())) as finished_jobs:
                for finished in finished_jobs:
                    finished_sources = sources_finished_by(finished.tag)
                    yield from releasing(
                        self._emit_extracted(
                            finished.nodes,
                            finished_sources,
                            extract_timestamp=run_timestamp
                        ),
                        finished_sources
                    )
        finally:
            if held:
                logger.warning(
                    f'The run ended before these sources were finished, so the latest piece of '
                    f'each was not returned [sources: {len(held)}]'
                )
            # The extractors run in this process, so the pool their calls share
            # is ours to end.
            llm_concurrency.shutdown()

    def _emit_extracted(self, output_nodes, finished_sources=None, extract_timestamp=None):
        """Apply extract-timestamp and decorator output hook to extracted nodes,
        reconstruct source documents, and yield them - shared post-processing that
        matches the fixed-batch path.

        A source whose chunks span rounds is emitted as several source documents.
        finished_sources names the sources with no chunks left to extract, and
        only the last document emitted for one of those ends its source. None
        means every source here is finished, which is what a caller that runs
        each source to completion in one pass has.

        A caller that emits one source in several calls passes the timestamp
        it took once, so every piece agrees.
        """
        extract_timestamp = extract_timestamp or self.extract_timestamp or int(time.time() * 1000)

        def add_timestamp(node):
            if EXTRACT_TIMESTAMP in node.metadata:
                return node
            node.metadata[EXTRACT_TIMESTAMP] = extract_timestamp
            return node

        timestamped_nodes = [
            add_timestamp(node)
            for node in output_nodes
        ]

        output_source_documents = list(self._source_documents_from_base_nodes(timestamped_nodes))

        # A source can appear as more than one document in a single round: the
        # batch extractor sorts its output by node id, and documents are cut on
        # contiguous runs of source id.
        last_document = {
            source_document.source_id(): position
            for position, source_document in enumerate(output_source_documents)
        }
        for position, source_document in enumerate(output_source_documents):
            source_id = source_document.source_id()
            source_document.final_part = (
                (finished_sources is None or source_id in finished_sources)
                and last_document[source_id] == position
            )

        for source_document in output_source_documents:
            yield self.extraction_decorator.handle_output_doc(source_document)

    
   