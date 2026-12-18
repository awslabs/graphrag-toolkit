# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
from typing import List, Sequence

from llama_index.core.schema import BaseNode, TransformComponent
from llama_index.core.bridge.pydantic import Field
from pydantic import ConfigDict

from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.extract.extraction_schema import ExtractionSchema
from graphrag_toolkit.lexical_graph.indexing.constants import TOPICS_KEY
from graphrag_toolkit.lexical_graph.indexing.model import TopicCollection
from graphrag_toolkit.lexical_graph.indexing.utils.topic_utils import format_value

logger = logging.getLogger(__name__)


def _type_key(name) -> str:
    """Lowercases a type name and maps `_` to a space, as the parser does, so schema and parsed names compare equal."""
    return format_value(name).lower()


class SchemaFilter(TransformComponent):
    """TransformComponent that filters extracted topics against a schema."""

    extraction_schema: ExtractionSchema = Field(description='Extraction schema for filtering')

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def __call__(self, nodes: Sequence[BaseNode], **kwargs) -> Sequence[BaseNode]:
        if not self.extraction_schema.strict:
            return nodes

        canonical_types = {}
        for name, config in self.extraction_schema.entity_types.items():
            canonical_types[_type_key(name)] = name
            for alias in config.aliases:
                canonical_types[_type_key(alias)] = name

        allowed_relationships = {_type_key(r) for r in self.extraction_schema.relationship_types} if self.extraction_schema.relationship_types else None

        def conforms(entity) -> bool:
            """Rewrite an alias to its schema name; False if the type is not in the schema."""
            canonical = canonical_types.get(_type_key(entity.classification))
            if canonical is None:
                return False
            entity.classification = canonical
            return True

        def keep_fact(fact) -> bool:
            if allowed_relationships and fact.object is not None and _type_key(fact.predicate.value) not in allowed_relationships:
                return False
            if canonical_types:
                if not conforms(fact.subject):
                    return False
                if fact.object is not None and not conforms(fact.object):
                    return False
            return True

        for node in nodes:
            topics_data = node.metadata.get(TOPICS_KEY)
            if not topics_data:
                continue

            tc = TopicCollection(**topics_data)
            for topic in tc.topics:
                if canonical_types:
                    topic.entities = [e for e in topic.entities if conforms(e)]
                for stmt in topic.statements:
                    stmt.facts = [f for f in stmt.facts if keep_fact(f)]

            node.metadata[TOPICS_KEY] = tc.model_dump()

        return nodes


class SchemaFilterStage(ExtractionStage):
    """Stage that filters extracted topics against an ExtractionSchema."""

    def __init__(self, schema: ExtractionSchema):
        self._schema = schema

    def input_keys(self) -> List[str]:
        return [TOPICS_KEY]

    def output_keys(self) -> List[str]:
        return [TOPICS_KEY]

    def as_transform(self) -> TransformComponent:
        return SchemaFilter(extraction_schema=self._schema)

    @property
    def stage_type(self) -> str:
        return 'filter'
