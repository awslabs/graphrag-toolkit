# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
import os
import unittest
import uuid
from typing import Dict, Any

from graphrag_toolkit_tests.integration_test_base import IntegrationTestBase
from graphrag_toolkit_tests.integration_test_handler import IntegrationTestHandler

from graphrag_toolkit.lexical_graph import LexicalGraphIndex, TenantId, GraphRAGConfig
from graphrag_toolkit.lexical_graph.config import DEFAULT_EXTRACTION_MODEL
from graphrag_toolkit.lexical_graph.storage import GraphStoreFactory
from graphrag_toolkit.lexical_graph.storage import VectorStoreFactory
from graphrag_toolkit.lexical_graph.storage.graph import NonRedactedGraphQueryLogFormatting, MultiTenantGraphStore

from llama_index.readers.web import SimpleWebPageReader

SCHEMA_TYPES = ['SERVICE', 'FEATURE', 'ORGANIZATION', 'PRODUCT']
ALIEN = 'ALIEN'
TENANT_ID = TenantId(f'comp.{uuid.uuid4().hex[:9]}')


def unavailable_extractor(node):
    raise RuntimeError('primary extractor unavailable')


def add_alien_entity(node):
    from graphrag_toolkit.lexical_graph.indexing.constants import TOPICS_KEY
    from graphrag_toolkit.lexical_graph.indexing.model import TopicCollection, Entity, Relation, Fact, Statement

    topics = TopicCollection.model_validate(node.metadata.get(TOPICS_KEY) or {})
    if topics.topics:
        alien = Entity(value='Zorg', classification=ALIEN)
        topic = topics.topics[0]
        topic.entities.append(alien)
        topic.statements.append(Statement(
            value='Zorg uses Amazon OpenSearch Serverless',
            facts=[Fact(
                subject=alien,
                predicate=Relation(value='USES'),
                object=Entity(value='Amazon OpenSearch Serverless', classification='SERVICE'),
            )],
        ))
    return {TOPICS_KEY: topics}


class ComposableExtractAndBuild(IntegrationTestBase):

    @property
    def description(self):
        return 'Extract with from_stages, a fallback chain and a strict schema, and build lexical graph'

    def _run_test(self, handler: IntegrationTestHandler, params: Dict[str, Any]):

        from graphrag_toolkit.lexical_graph import ExtractionConfig
        from graphrag_toolkit.lexical_graph.indexing.constants import TOPICS_KEY, LOCAL_ENTITY_CLASSIFICATION
        from graphrag_toolkit.lexical_graph.indexing.extract import (
            LLMPropositionStage, LLMTopicExtractionStage, CustomExtractionStage,
            FallbackExtractionStage, ExtractionSchema, EntityTypeConfig
        )

        GraphRAGConfig.extraction_llm = os.environ.get('TEST_EXTRACTION_LLM', DEFAULT_EXTRACTION_MODEL)

        schema = ExtractionSchema(
            entity_types={t: EntityTypeConfig() for t in SCHEMA_TYPES},
            strict=True,
        )
        extraction_config = ExtractionConfig.from_stages(
            [
                LLMPropositionStage(),
                FallbackExtractionStage([
                    CustomExtractionStage(unavailable_extractor, output_keys=[TOPICS_KEY], name='Unavailable'),
                    LLMTopicExtractionStage(),
                ]),
                CustomExtractionStage(add_alien_entity, input_keys=[TOPICS_KEY], output_keys=[TOPICS_KEY], name='Alien'),
            ],
            schema=schema,
        )

        with (
            GraphStoreFactory.for_graph_store(
                os.environ['GRAPH_STORE'],
                log_formatting=NonRedactedGraphQueryLogFormatting()
            ) as graph_store,
            VectorStoreFactory.for_vector_store(os.environ['VECTOR_STORE']) as vector_store
        ):

            graph_index = LexicalGraphIndex(
                graph_store,
                vector_store,
                tenant_id=TENANT_ID,
                indexing_config=extraction_config
            )

            doc_urls = [
                'https://docs.aws.amazon.com/opensearch-service/latest/developerguide/serverless-overview.html',
                'https://docs.aws.amazon.com/opensearch-service/latest/developerguide/serverless-comparison.html'
            ]

            docs = SimpleWebPageReader(html_to_text=True).load_data(doc_urls)

            graph_index.extract_and_build(docs, show_progress=True)

            tenant_store = MultiTenantGraphStore.wrap(graph_store, TENANT_ID)
            classes = sorted(r['c'] for r in tenant_store.execute_query(
                'MATCH (n:`__Entity__`) WHERE n.class IS NOT NULL RETURN DISTINCT n.class AS c'
            ))
            handler.add_output('entity_classes', classes)

            class ComposableExtractAndBuildAssertions(unittest.TestCase):

                @classmethod
                def setUpClass(cls):
                    cls._graph_store = tenant_store
                    cls._expected_num_docs = len(doc_urls)

                def test_one_source_node_for_each_doc(self):
                    """Graph contains one source node per doc"""
                    results = self._graph_store.execute_query('MATCH (n:`__Source__`) RETURN count(n) AS count')
                    self.assertEqual(results[0]['count'], self._expected_num_docs)

                def test_fallback_stage_produced_entities(self):
                    """The second stage in the chain extracts entities after the first fails"""
                    results = self._graph_store.execute_query('MATCH (n:`__Entity__`) RETURN count(n) AS count')
                    self.assertGreater(results[0]['count'], 0)

                def test_entity_classes_are_in_the_strict_schema(self):
                    """Every stored entity class is a schema type"""
                    allowed = set(SCHEMA_TYPES) | {LOCAL_ENTITY_CLASSIFICATION}
                    self.assertTrue(set(classes) <= allowed, f'classes outside the schema: {set(classes) - allowed}')

                def test_schema_filter_drops_an_injected_alien_entity(self):
                    """An entity of a type outside the schema must not be stored"""
                    self.assertNotIn(ALIEN, classes)

            handler.run_assertions(ComposableExtractAndBuildAssertions)
