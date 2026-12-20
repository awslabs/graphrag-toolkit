# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import os
from unittest.mock import Mock, patch
import pytest

from llama_index.core.llms import LLM
from llama_index.core.llms.mock import MockLLM
from llama_index.llms.bedrock_converse import BedrockConverse

from graphrag_toolkit.lexical_graph import ExtractionConfig
from graphrag_toolkit.lexical_graph.lexical_graph_index import LexicalGraphIndex
from graphrag_toolkit.lexical_graph.utils.llm_cache import LLMCache
from graphrag_toolkit.lexical_graph.indexing.constants import (
    PROPOSITIONS_KEY, TOPICS_KEY, EXTRACTION_STATUS_KEY, EXTRACTION_ERROR_KEY
)
from graphrag_toolkit.lexical_graph.indexing.extract import (
    ExtractionStage, ExtractionSchema, EntityTypeConfig,
    LLMPropositionStage, LLMTopicExtractionStage
)

class TestExtractionConfig:

    def test_uninitialized_extraction_llm_returns_none(self):
        extraction_config = ExtractionConfig()
        assert extraction_config.extraction_llm is None 

    def test_extraction_lmm_configured_with_llm_returns_llm(self): 
        llm = MockLLM()

        extraction_config = ExtractionConfig(
            extraction_llm = llm
        )

        assert extraction_config.extraction_llm == llm

    def test_extraction_lmm_configured_with_model_name_returns_bedrock_converse_llm(self):
        with patch.dict(os.environ, {'AWS_REGION': 'us-west-2'}):
            extraction_config = ExtractionConfig(
                extraction_llm = 'anthropic.claude-v2'
            )

        assert isinstance(extraction_config.extraction_llm, BedrockConverse)

    def test_extraction_lmm_configured_with_llm_cache_returns_llm_cache(self):
        llm = MockLLM()
        llm_cache = LLMCache(llm=llm)

        extraction_config = ExtractionConfig(
            extraction_llm = llm_cache
        )

        assert extraction_config.extraction_llm == llm_cache

    def test_default_config_has_no_stages(self):
        config = ExtractionConfig()
        assert config.stages is None
        assert config.schema is None

    def test_from_stages_creates_config_with_stages(self):
        stages = [LLMPropositionStage(), LLMTopicExtractionStage()]
        config = ExtractionConfig.from_stages(stages=stages)
        assert config.stages == stages
        assert config.schema is None
        assert config.extraction_llm is None

    def test_from_stages_with_schema(self):
        stages = [LLMPropositionStage(), LLMTopicExtractionStage()]
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig(description='A person')},
            strict=True,
        )
        config = ExtractionConfig.from_stages(stages=stages, schema=schema)
        assert config.stages == stages
        assert config.schema == schema
        assert config.schema.strict is True

class TestCustomPipelineIntegration:

    def test_from_stages_produces_chunking_plus_stage_transforms(self):
        """Verify custom stages path includes chunking and stage transforms."""
        from graphrag_toolkit.lexical_graph.indexing.extract import SchemaFilterStage
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig
        from llama_index.core.node_parser import SentenceSplitter

        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig(description='A person')},
            strict=True,
        )
        extraction_config = ExtractionConfig.from_stages(
            stages=[LLMPropositionStage(), LLMTopicExtractionStage(), SchemaFilterStage(schema=schema)],
            schema=schema,
        )
        indexing_config = IndexingConfig(extraction=extraction_config)

        graph_store = Mock()
        vector_store = Mock()

        with (
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.GraphStoreFactory.for_graph_store',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantGraphStore.wrap',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.VectorStoreFactory.for_vector_store',
                return_value=vector_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantVectorStore.wrap',
                return_value=vector_store,
            ),
            patch.object(LexicalGraphIndex, '_configure_extraction_pipeline', return_value=([], [])),
        ):
            index = LexicalGraphIndex(graph_store, vector_store)

        # Call the real method directly
        (pre_processors, components) = LexicalGraphIndex._configure_extraction_pipeline(index, indexing_config)

        # Chunking should be first (default SentenceSplitter)
        assert isinstance(components[0], SentenceSplitter)
        # The status reset and 3 stage transforms after chunking
        assert len(components) == 5
        assert len(pre_processors) == 0

    def test_from_stages_schema_injected_into_topic_stage(self):
        """Verify schema is auto-injected into LLMTopicExtractionStage."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig(description='A human being')},
        )
        topic_stage = LLMTopicExtractionStage()
        assert topic_stage._schema is None

        extraction_config = ExtractionConfig.from_stages(
            stages=[LLMPropositionStage(), topic_stage],
            schema=schema,
        )
        indexing_config = IndexingConfig(extraction=extraction_config)

        graph_store = Mock()
        vector_store = Mock()

        with (
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.GraphStoreFactory.for_graph_store',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantGraphStore.wrap',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.VectorStoreFactory.for_vector_store',
                return_value=vector_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantVectorStore.wrap',
                return_value=vector_store,
            ),
            patch.object(LexicalGraphIndex, '_configure_extraction_pipeline', return_value=([], [])),
        ):
            index = LexicalGraphIndex(graph_store, vector_store)

        # Call the real method directly
        LexicalGraphIndex._configure_extraction_pipeline(index, indexing_config)

        # Schema should be injected into the topic stage
        assert topic_stage._schema == schema

    def test_from_stages_schema_injected_into_batch_topic_stage(self):
        """The pipeline schema must reach a BatchTopicExtractionStage as well as the LLM topic stage."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.batch_stages import BatchTopicExtractionStage

        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()})
        batch_stage = BatchTopicExtractionStage(batch_config=Mock())
        extraction_config = ExtractionConfig.from_stages(
            stages=[LLMPropositionStage(), batch_stage],
            schema=schema,
        )

        with patch('graphrag_toolkit.lexical_graph.lexical_graph_index.PipelineBuilder'):
            LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config))

        assert batch_stage._schema is schema

    @pytest.mark.parametrize('setting, value', [
        ('preferred_entity_classifications', ['Company']),
        ('preferred_topics', ['Hiring']),
        ('infer_entity_classifications', True),
        ('enable_proposition_extraction', False),
        ('extract_propositions_prompt_template', 'propositions {text}'),
        ('extract_topics_prompt_template', 'topics {text}'),
        ('extraction_llm', 'anthropic.claude-test'),
    ])
    def test_from_stages_refuses_settings_the_stages_ignore(self, setting, value):
        """A config with custom stages must refuse an extraction setting the stages path would ignore."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        with patch('graphrag_toolkit.lexical_graph.lexical_graph_index.GraphRAGConfig.to_llm', return_value=Mock()):
            extraction_config = ExtractionConfig(**{setting: value})
        extraction_config.stages = [LLMPropositionStage(), LLMTopicExtractionStage()]

        with pytest.raises(ValueError, match=setting):
            LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config))

    def test_from_stages_refuses_a_batch_config(self):
        """A config with custom stages must refuse a batch_config, which only the batch stages apply."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        extraction_config = ExtractionConfig.from_stages(stages=[LLMPropositionStage(), LLMTopicExtractionStage()])
        with pytest.raises(ValueError, match='batch_config'):
            LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config, batch_config=Mock()))

    def test_from_stages_with_no_stages_is_refused(self):
        """An empty stage list must be refused rather than fall back to the default pipeline."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        extraction_config = ExtractionConfig.from_stages(stages=[])
        with pytest.raises(ValueError, match='no stages'):
            LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config))

    def test_from_stages_defaults_are_accepted(self):
        """ExtractionConfig.from_stages must not trip the ignored-settings check."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        extraction_config = ExtractionConfig.from_stages(stages=[LLMPropositionStage(), LLMTopicExtractionStage()])
        with patch('graphrag_toolkit.lexical_graph.lexical_graph_index.PipelineBuilder'):
            LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config))

    def test_from_stages_refuses_an_ontology(self, company_ontology):
        """A config with custom stages must refuse an ontology rather than drop it."""
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        extraction_config = ExtractionConfig(ontology=company_ontology)
        extraction_config.stages = [LLMPropositionStage(), LLMTopicExtractionStage()]

        with pytest.raises(ValueError, match='ontology'):
            LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config))


def _language_from_metadata(node):
    return {'language': node.metadata['doc_language']}


class TestInitialMetadataKeys:

    def configure(self, **kwargs):
        from graphrag_toolkit.lexical_graph.indexing.extract import CustomExtractionStage
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        stage = CustomExtractionStage(
            extractor_fn=_language_from_metadata, input_keys=['doc_language'], output_keys=['language']
        )
        config = ExtractionConfig.from_stages(stages=[stage], **kwargs)
        _, components = LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=config))
        return components

    @pytest.mark.parametrize('key', [EXTRACTION_STATUS_KEY, EXTRACTION_ERROR_KEY])
    def test_cleared_metadata_cannot_be_declared(self, key):
        with pytest.raises(ValueError, match='initial_keys'):
            self.configure(initial_keys=['doc_language', key])

    def test_stage_reads_declared_document_metadata(self):
        from llama_index.core.schema import TextNode

        components = self.configure(initial_keys=['doc_language'])
        nodes = [TextNode(text='hello', metadata={'doc_language': 'en'})]
        for component in components:
            nodes = component(nodes)
        assert nodes[0].metadata['language'] == 'en'

    @pytest.mark.parametrize('kwargs', [{}, {'initial_keys': ['other']}])
    def test_undeclared_input_is_still_rejected(self, kwargs):
        with pytest.raises(ValueError, match='doc_language'):
            self.configure(**kwargs)


class _KeysStage(ExtractionStage):
    """Stage that only declares the keys it writes, so the pipeline builds without an LLM."""

    def __init__(self, *output_keys):
        self._output_keys = list(output_keys)

    def input_keys(self):
        return []

    def output_keys(self):
        return self._output_keys

    def as_transform(self):
        return Mock()


class TestStrictSchemaAddsFilter:

    def configure(self, stages, strict=True):
        from graphrag_toolkit.lexical_graph.lexical_graph_index import IndexingConfig

        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()}, strict=strict)
        extraction_config = ExtractionConfig.from_stages(stages=stages, schema=schema)
        (_, components) = LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=extraction_config))
        return components

    @staticmethod
    def filters(components):
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.schema_filter_stage import SchemaFilter
        return [c for c in components if isinstance(c, SchemaFilter)]

    def test_strict_schema_adds_a_filter_after_the_stages(self):
        """A strict schema must add a SchemaFilter after the last stage."""
        components = self.configure([_KeysStage(PROPOSITIONS_KEY), _KeysStage(TOPICS_KEY)])
        assert len(self.filters(components)) == 1
        assert components[-1] is self.filters(components)[0]

    def test_strict_schema_does_not_add_a_second_filter(self):
        """A stage list that already has a SchemaFilterStage must keep that one only."""
        from graphrag_toolkit.lexical_graph.indexing.extract import SchemaFilterStage

        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()}, strict=True)
        components = self.configure([_KeysStage(PROPOSITIONS_KEY), _KeysStage(TOPICS_KEY), SchemaFilterStage(schema=schema)])
        assert len(self.filters(components)) == 1

    def test_non_strict_schema_adds_no_filter(self):
        """A schema with strict=False must not add a SchemaFilter."""
        components = self.configure([_KeysStage(PROPOSITIONS_KEY), _KeysStage(TOPICS_KEY)], strict=False)
        assert self.filters(components) == []

    def test_strict_schema_without_topics_adds_no_filter(self):
        """A strict schema over stages that write no topics must not add a SchemaFilter."""
        components = self.configure([_KeysStage(PROPOSITIONS_KEY)])
        assert self.filters(components) == []

    def test_strict_schema_leaves_the_stage_list_unchanged(self):
        """Adding the filter must not change the stage list the caller passed."""
        stages = [_KeysStage(PROPOSITIONS_KEY), _KeysStage(TOPICS_KEY)]
        self.configure(stages)
        assert len(stages) == 2


class TestLexicalGraphIndex:

    def test_init_invokes_graph_store_init_hook(self):
        graph_store = Mock()
        vector_store = Mock()

        with (
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.GraphStoreFactory.for_graph_store',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantGraphStore.wrap',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.VectorStoreFactory.for_vector_store',
                return_value=vector_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantVectorStore.wrap',
                return_value=vector_store,
            ),
            patch.object(LexicalGraphIndex, '_configure_extraction_pipeline', return_value=([], [])),
        ):
            LexicalGraphIndex(graph_store='dummy://', vector_store='dummy://')

        graph_store.init.assert_called_once_with()

    def test_init_propagates_graph_store_init_failure(self):
        graph_store = Mock()
        graph_store.init.side_effect = RuntimeError("Graph store init failed")
        vector_store = Mock()

        with (
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.GraphStoreFactory.for_graph_store',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantGraphStore.wrap',
                return_value=graph_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.VectorStoreFactory.for_vector_store',
                return_value=vector_store,
            ),
            patch(
                'graphrag_toolkit.lexical_graph.lexical_graph_index.MultiTenantVectorStore.wrap',
                return_value=vector_store,
            ),
            patch.object(LexicalGraphIndex, '_configure_extraction_pipeline', return_value=([], [])),
        ):
            with pytest.raises(RuntimeError, match="Graph store init failed"):
                LexicalGraphIndex(graph_store='dummy://', vector_store='dummy://')

        graph_store.init.assert_called_once_with()


class TestRestartParameters:
    """run_id and run_plan_store are named parameters of extract() and
    extract_and_build(), and reach the extraction pipeline only. The build
    pipeline has no use for them."""

    MODULE = 'graphrag_toolkit.lexical_graph.lexical_graph_index'

    @staticmethod
    def _index():
        with (
            patch(f'{TestRestartParameters.MODULE}.GraphStoreFactory.for_graph_store', return_value=Mock()),
            patch(f'{TestRestartParameters.MODULE}.MultiTenantGraphStore.wrap', return_value=Mock()),
            patch(f'{TestRestartParameters.MODULE}.VectorStoreFactory.for_vector_store', return_value=Mock()),
            patch(f'{TestRestartParameters.MODULE}.MultiTenantVectorStore.wrap', return_value=Mock()),
            patch.object(LexicalGraphIndex, '_configure_extraction_pipeline', return_value=([], [])),
        ):
            return LexicalGraphIndex(graph_store='dummy://', vector_store='dummy://')

    def _extract(self, **kwargs):
        index = self._index()

        with (
            patch.object(LexicalGraphIndex, '_source_id_width', return_value=None),
            patch(f'{self.MODULE}.ExtractionPipeline.create') as extraction_create,
            patch(f'{self.MODULE}.BuildPipeline.create') as build_create,
        ):
            index.extract([], **kwargs)

        return extraction_create.call_args.kwargs, build_create.call_args.kwargs

    def test_extract_passes_the_restart_parameters_to_the_extraction_pipeline(self):
        run_plan_store = Mock()

        extraction_kwargs, build_kwargs = self._extract(run_id='a-run', run_plan_store=run_plan_store)

        assert extraction_kwargs['run_id'] == 'a-run'
        assert extraction_kwargs['run_plan_store'] is run_plan_store
        assert 'run_id' not in build_kwargs
        assert 'run_plan_store' not in build_kwargs

    def test_extract_without_restart_parameters_passes_none(self):
        extraction_kwargs, _ = self._extract()

        assert extraction_kwargs['run_id'] is None
        assert extraction_kwargs['run_plan_store'] is None

    def _extract_and_build(self, **kwargs):
        index = self._index()

        with (
            patch(f'{self.MODULE}.read_stored_source_id_width', return_value=None),
            patch.object(LexicalGraphIndex, '_source_id_width', return_value=None),
            patch(f'{self.MODULE}.GraphConstruction.for_graph_store', return_value=Mock()),
            patch(f'{self.MODULE}.VectorIndexing.for_vector_store', return_value=Mock()),
            patch(f'{self.MODULE}.ExtractionPipeline.create') as extraction_create,
            patch(f'{self.MODULE}.BuildPipeline.create') as build_create,
        ):
            index.extract_and_build([], enable_versioning=False, **kwargs)

        return extraction_create.call_args.kwargs, build_create.call_args.kwargs

    def test_extract_and_build_passes_the_restart_parameters_to_the_extraction_pipeline(self):
        run_plan_store = Mock()

        extraction_kwargs, build_kwargs = self._extract_and_build(run_id='a-run', run_plan_store=run_plan_store)

        assert extraction_kwargs['run_id'] == 'a-run'
        assert extraction_kwargs['run_plan_store'] is run_plan_store
        assert 'run_id' not in build_kwargs
        assert 'run_plan_store' not in build_kwargs

    def test_extract_and_build_without_restart_parameters_passes_none(self):
        extraction_kwargs, _ = self._extract_and_build()

        assert extraction_kwargs['run_id'] is None
        assert extraction_kwargs['run_plan_store'] is None
