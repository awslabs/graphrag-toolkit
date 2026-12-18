# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from unittest.mock import MagicMock
from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.extract.stages.batch_stages import (
    BatchLLMPropositionStage,
    BatchTopicExtractionStage,
)
from graphrag_toolkit.lexical_graph.indexing.constants import PROPOSITIONS_KEY, TOPICS_KEY


class TestBatchLLMPropositionStage:
    """Tests for BatchLLMPropositionStage."""

    def test_is_extraction_stage(self):
        """Verify BatchLLMPropositionStage is an ExtractionStage."""
        stage = BatchLLMPropositionStage(batch_config=MagicMock())
        assert isinstance(stage, ExtractionStage)

    def test_input_keys_empty(self):
        """Verify input_keys is empty."""
        stage = BatchLLMPropositionStage(batch_config=MagicMock())
        assert stage.input_keys() == []

    def test_output_keys(self):
        """Verify output_keys returns PROPOSITIONS_KEY."""
        stage = BatchLLMPropositionStage(batch_config=MagicMock())
        assert stage.output_keys() == [PROPOSITIONS_KEY]

    def test_stage_type(self):
        """Verify stage_type is 'llm'."""
        stage = BatchLLMPropositionStage(batch_config=MagicMock())
        assert stage.stage_type == 'llm'


class TestBatchTopicExtractionStage:
    """Tests for BatchTopicExtractionStage."""

    def test_is_extraction_stage(self):
        """Verify BatchTopicExtractionStage is an ExtractionStage."""
        stage = BatchTopicExtractionStage(batch_config=MagicMock())
        assert isinstance(stage, ExtractionStage)

    def test_input_keys_with_propositions(self):
        """Verify input_keys includes PROPOSITIONS_KEY by default."""
        stage = BatchTopicExtractionStage(batch_config=MagicMock())
        assert stage.input_keys() == [PROPOSITIONS_KEY]

    def test_input_keys_without_propositions(self):
        """Verify input_keys is empty when use_propositions=False."""
        stage = BatchTopicExtractionStage(batch_config=MagicMock(), use_propositions=False)
        assert stage.input_keys() == []

    def test_output_keys(self):
        """Verify output_keys returns TOPICS_KEY."""
        stage = BatchTopicExtractionStage(batch_config=MagicMock())
        assert stage.output_keys() == [TOPICS_KEY]

    def test_stage_type(self):
        """Verify stage_type is 'llm'."""
        stage = BatchTopicExtractionStage(batch_config=MagicMock())
        assert stage.stage_type == 'llm'

    def test_a_schema_reaches_the_batch_extractor(self):
        """A schema given to the batch topic stage must reach the batch extractor's prompt block."""
        from unittest.mock import patch
        from graphrag_toolkit.lexical_graph.indexing.extract.extraction_schema import ExtractionSchema, EntityTypeConfig

        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()}, strict=True)
        stage = BatchTopicExtractionStage(batch_config=MagicMock(), schema=schema)
        with patch('graphrag_toolkit.lexical_graph.indexing.extract.stages.batch_stages.BatchTopicExtractorSync') as extractor:
            stage.as_transform()
        assert extractor.call_args.kwargs['schema_constraints'] == schema.format_as_prompt_constraint()

    def test_no_provider_sends_the_default_entity_classifications(self):
        """A batch topic stage built without a provider must send the default pipeline's entity classifications."""
        from unittest.mock import patch
        from graphrag_toolkit.lexical_graph.indexing.constants import DEFAULT_ENTITY_CLASSIFICATIONS

        stage = BatchTopicExtractionStage(batch_config=MagicMock())
        with patch('graphrag_toolkit.lexical_graph.indexing.extract.stages.batch_stages.BatchTopicExtractorSync') as extractor:
            stage.as_transform()
        assert extractor.call_args.kwargs['entity_classification_provider'](None) == DEFAULT_ENTITY_CLASSIFICATIONS


class TestWithSchema:
    """Tests for ExtractionStage.with_schema."""

    def schema(self):
        from graphrag_toolkit.lexical_graph.indexing.extract.extraction_schema import ExtractionSchema, EntityTypeConfig
        return ExtractionSchema(entity_types={'Person': EntityTypeConfig()})

    def test_the_batch_topic_stage_takes_a_schema(self):
        """with_schema must give a batch topic stage with no schema the pipeline's schema."""
        schema = self.schema()
        stage = BatchTopicExtractionStage(batch_config=MagicMock())
        stage.with_schema(schema)
        assert stage._schema is schema

    def test_a_stage_keeps_its_own_schema(self):
        """with_schema must not replace a schema the stage was built with."""
        own = self.schema()
        stage = BatchTopicExtractionStage(batch_config=MagicMock(), schema=own)
        stage.with_schema(self.schema())
        assert stage._schema is own

    def test_a_stage_without_a_prompt_ignores_the_schema(self):
        """with_schema must be a no-op on a stage that has no schema to apply."""
        stage = BatchLLMPropositionStage(batch_config=MagicMock())
        stage.with_schema(self.schema())
        assert not hasattr(stage, '_schema')
