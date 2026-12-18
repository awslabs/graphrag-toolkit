# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from llama_index.core.schema import TextNode
from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.extract.extraction_schema import ExtractionSchema, EntityTypeConfig
from graphrag_toolkit.lexical_graph.indexing.extract.stages.schema_filter_stage import SchemaFilter, SchemaFilterStage
from graphrag_toolkit.lexical_graph.indexing.constants import TOPICS_KEY
from graphrag_toolkit.lexical_graph.indexing.model import (
    TopicCollection, Topic, Statement, Fact, Entity, Relation,
)


def make_topic_node(topics_data):
    """Create a TextNode with topics metadata."""
    node = TextNode(text='test')
    node.metadata[TOPICS_KEY] = topics_data
    return node


def make_topics_with_entities(entities, facts=None):
    """Create a TopicCollection dict with given entities and optional facts."""
    stmts = []
    if facts:
        stmts = [Statement(value='test stmt', facts=facts)]
    tc = TopicCollection(topics=[
        Topic(value='test topic', entities=entities, statements=stmts)
    ])
    return tc.model_dump()


class TestSchemaFilterStage:
    """Tests for SchemaFilterStage."""

    def test_is_extraction_stage(self):
        """Verify SchemaFilterStage is an ExtractionStage."""
        stage = SchemaFilterStage(schema=ExtractionSchema())
        assert isinstance(stage, ExtractionStage)

    def test_input_keys(self):
        """Verify input_keys returns TOPICS_KEY."""
        stage = SchemaFilterStage(schema=ExtractionSchema())
        assert stage.input_keys() == [TOPICS_KEY]

    def test_output_keys(self):
        """Verify output_keys returns TOPICS_KEY."""
        stage = SchemaFilterStage(schema=ExtractionSchema())
        assert stage.output_keys() == [TOPICS_KEY]

    def test_stage_type(self):
        """Verify stage_type is 'filter'."""
        stage = SchemaFilterStage(schema=ExtractionSchema())
        assert stage.stage_type == 'filter'

    def test_as_transform_returns_schema_filter(self):
        """Verify as_transform returns a SchemaFilter."""
        stage = SchemaFilterStage(schema=ExtractionSchema())
        result = stage.as_transform()
        assert isinstance(result, SchemaFilter)


class TestSchemaFilter:
    """Tests for SchemaFilter TransformComponent."""

    def test_non_strict_passes_through(self):
        """Verify non-strict mode passes all data through unchanged."""
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig()},
            strict=False,
        )
        entities = [
            Entity(value='John', classification='Person'),
            Entity(value='Acme', classification='Company'),
        ]
        node = make_topic_node(make_topics_with_entities(entities))
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        tc = TopicCollection(**result[0].metadata[TOPICS_KEY])
        assert len(tc.topics[0].entities) == 2

    def test_strict_filters_entities(self):
        """Verify strict mode removes entities not in schema."""
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig()},
            strict=True,
        )
        entities = [
            Entity(value='John', classification='Person'),
            Entity(value='Acme', classification='Company'),
        ]
        node = make_topic_node(make_topics_with_entities(entities))
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        tc = TopicCollection(**result[0].metadata[TOPICS_KEY])
        assert len(tc.topics[0].entities) == 1
        assert tc.topics[0].entities[0].value == 'John'

    def test_strict_filters_relationships(self):
        """Verify strict mode removes facts with disallowed relationship types."""
        schema = ExtractionSchema(
            entity_types={
                'Person': EntityTypeConfig(),
                'Company': EntityTypeConfig(),
            },
            relationship_types=['WORKS_FOR'],
            strict=True,
        )
        facts = [
            Fact(
                subject=Entity(value='John', classification='Person'),
                predicate=Relation(value='WORKS_FOR'),
                object=Entity(value='Acme', classification='Company'),
            ),
            Fact(
                subject=Entity(value='John', classification='Person'),
                predicate=Relation(value='LIVES_IN'),
                object=Entity(value='NYC', classification='Location'),
            ),
        ]
        entities = [
            Entity(value='John', classification='Person'),
            Entity(value='Acme', classification='Company'),
            Entity(value='NYC', classification='Location'),
        ]
        node = make_topic_node(make_topics_with_entities(entities, facts))
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        tc = TopicCollection(**result[0].metadata[TOPICS_KEY])
        assert len(tc.topics[0].statements[0].facts) == 1
        assert tc.topics[0].statements[0].facts[0].predicate.value == 'WORKS_FOR'

    def test_strict_entity_alias_matching(self):
        """Verify strict mode matches entity aliases."""
        schema = ExtractionSchema(
            entity_types={
                'Person': EntityTypeConfig(aliases=['Individual']),
            },
            strict=True,
        )
        entities = [
            Entity(value='John', classification='Individual'),
            Entity(value='Acme', classification='Company'),
        ]
        node = make_topic_node(make_topics_with_entities(entities))
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        tc = TopicCollection(**result[0].metadata[TOPICS_KEY])
        assert len(tc.topics[0].entities) == 1
        assert tc.topics[0].entities[0].value == 'John'

    def test_strict_case_insensitive_entity_matching(self):
        """Verify entity type matching is case-insensitive."""
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig()},
            strict=True,
        )
        entities = [
            Entity(value='John', classification='person'),
            Entity(value='Jane', classification='PERSON'),
        ]
        node = make_topic_node(make_topics_with_entities(entities))
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        tc = TopicCollection(**result[0].metadata[TOPICS_KEY])
        assert len(tc.topics[0].entities) == 2

    def test_node_without_topics_unchanged(self):
        """Verify nodes without topics metadata are unchanged."""
        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()}, strict=True)
        node = TextNode(text='test')
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        assert TOPICS_KEY not in result[0].metadata

    def test_no_relationship_types_skips_fact_filtering(self):
        """Verify no relationship_types means facts are not filtered."""
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig(), 'Company': EntityTypeConfig()},
            relationship_types=[],
            strict=True,
        )
        facts = [
            Fact(
                subject=Entity(value='John', classification='Person'),
                predicate=Relation(value='WORKS_FOR'),
                object=Entity(value='Acme', classification='Company'),
            ),
        ]
        entities = [
            Entity(value='John', classification='Person'),
            Entity(value='Acme', classification='Company'),
        ]
        node = make_topic_node(make_topics_with_entities(entities, facts))
        sf = SchemaFilter(extraction_schema=schema)
        result = sf([node])
        tc = TopicCollection(**result[0].metadata[TOPICS_KEY])
        assert len(tc.topics[0].statements[0].facts) == 1


def facts_after_filter(schema, facts):
    node = make_topic_node(make_topics_with_entities([], facts=facts))
    SchemaFilter(extraction_schema=schema)([node])
    tc = TopicCollection(**node.metadata[TOPICS_KEY])
    return tc.topics[0].statements[0].facts


def fact(subject, predicate, obj=None, complement=None):
    return Fact(
        subject=Entity(value=subject[0], classification=subject[1]),
        predicate=Relation(value=predicate),
        object=Entity(value=obj[0], classification=obj[1]) if obj else None,
        complement=complement,
    )


class TestSchemaFilterFactEntityTypes:
    """Strict mode must keep disallowed entity types out of facts, which are what reach the graph."""

    PERSON_ONLY = ExtractionSchema(entity_types={'Person': EntityTypeConfig()}, strict=True)

    def test_a_fact_between_allowed_types_is_kept(self):
        """A fact whose subject and object types are both allowed must be kept."""
        kept = facts_after_filter(self.PERSON_ONLY, [fact(('Alice', 'Person'), 'KNOWS', ('Bob', 'Person'))])
        assert [f.subject.value for f in kept] == ['Alice']

    def test_a_fact_with_a_disallowed_subject_is_dropped(self):
        """A fact whose subject type is not in the schema must be dropped."""
        kept = facts_after_filter(self.PERSON_ONLY, [fact(('Acme', 'Company'), 'EMPLOYS', ('Alice', 'Person'))])
        assert kept == []

    def test_a_fact_with_a_disallowed_object_is_dropped(self):
        """A fact whose object type is not in the schema must be dropped."""
        kept = facts_after_filter(self.PERSON_ONLY, [fact(('Alice', 'Person'), 'WORKS_FOR', ('Acme', 'Company'))])
        assert kept == []

    def test_an_attribute_fact_is_judged_by_its_subject(self):
        """A complement-only fact must be kept or dropped on its subject type alone."""
        kept = facts_after_filter(self.PERSON_ONLY, [
            fact(('Alice', 'Person'), 'AGE', complement='42'),
            fact(('Acme', 'Company'), 'FOUNDED', complement='1999'),
        ])
        assert [f.subject.value for f in kept] == ['Alice']

    def test_an_alias_is_rewritten_to_the_schema_name(self):
        """An entity classified with an alias must carry the canonical type name afterwards."""
        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig(aliases=['Human'])}, strict=True)
        node = make_topic_node(make_topics_with_entities(
            [Entity(value='Alice', classification='Human')],
            facts=[fact(('Alice', 'Human'), 'KNOWS', ('Bob', 'human'))],
        ))
        SchemaFilter(extraction_schema=schema)([node])
        topic = TopicCollection(**node.metadata[TOPICS_KEY]).topics[0]
        kept = topic.statements[0].facts[0]
        assert [e.classification for e in topic.entities] == ['Person']
        assert (kept.subject.classification, kept.object.classification) == ('Person', 'Person')

    def test_relationship_types_do_not_gate_attribute_facts(self):
        """An attribute fact must not be dropped for a predicate missing from relationship_types."""
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig()},
            relationship_types=['KNOWS'],
            strict=True,
        )
        kept = facts_after_filter(schema, [
            fact(('Alice', 'Person'), 'AGE', complement='42'),
            fact(('Alice', 'Person'), 'LIKES', ('Bob', 'Person')),
            fact(('Alice', 'Person'), 'KNOWS', ('Bob', 'Person')),
        ])
        assert [f.predicate.value for f in kept] == ['AGE', 'KNOWS']


class TestSchemaFilterAfterParsing:
    """Schema names must match what parse_extracted_topics produces from the same model output."""

    RAW = """topic: Staff
entities:
Jane Doe|Person
Acme|Company
Chief Engineer|Job_Title
proposition: Jane Doe works for Acme as Chief Engineer
entity-entity relationships:
Jane Doe|WORKS_FOR|Acme
Jane Doe|HAS_TITLE|Chief Engineer
Jane Doe|KNOWS|Acme
"""

    def filtered(self, schema):
        from graphrag_toolkit.lexical_graph.indexing.utils.topic_utils import parse_extracted_topics

        topics, _ = parse_extracted_topics(self.RAW)
        node = make_topic_node(topics.model_dump())
        SchemaFilter(extraction_schema=schema)([node])
        return TopicCollection(**node.metadata[TOPICS_KEY]).topics[0]

    def test_relationship_types_with_underscores_match_parsed_predicates(self):
        """A relationship type written with underscores must keep the facts the parser produced for it."""
        schema = ExtractionSchema(
            entity_types={'Person': EntityTypeConfig(), 'Company': EntityTypeConfig(), 'JOB_TITLE': EntityTypeConfig()},
            relationship_types=['WORKS_FOR', 'HAS_TITLE'],
            strict=True,
        )
        facts = self.filtered(schema).statements[0].facts
        assert [f.predicate.value for f in facts] == ['WORKS FOR', 'HAS TITLE']

    def test_entity_types_with_underscores_match_parsed_classifications(self):
        """An entity type written with underscores must keep the entities the parser classified as it."""
        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig(), 'JOB_TITLE': EntityTypeConfig()}, strict=True)
        entities = self.filtered(schema).entities
        assert [(e.value, e.classification) for e in entities] == [('Jane Doe', 'Person'), ('Chief Engineer', 'JOB_TITLE')]
