---
title: Composable Extraction Pipeline
---

The composable extraction pipeline lets you customize how the lexical graph extracts entities, relationships, and topics from your documents. Instead of the fixed default pipeline, you define a sequence of **stages** that are validated as you add them and composed into a processing pipeline.

## Quick Start

```python
from graphrag_toolkit.lexical_graph.indexing.extract import (
    LLMPropositionStage,
    LLMTopicExtractionStage,
    PipelineBuilder,
)

# Build a pipeline with the same two steps as the default
builder = PipelineBuilder()
builder.add(LLMPropositionStage())
builder.add(LLMTopicExtractionStage())
transforms = builder.build()
```

Or use `ExtractionConfig.from_stages()` for a custom composable pipeline:

```python
from graphrag_toolkit.lexical_graph.lexical_graph_index import ExtractionConfig, LexicalGraphIndex

config = ExtractionConfig.from_stages(
    stages=[
        LLMPropositionStage(),
        LLMTopicExtractionStage(),
    ]
)
```

`PipelineBuilder.add()` checks that each required input is declared in `initial_keys` or produced by an earlier stage and raises a `ValueError` if not. With `from_stages()`, that check runs when `LexicalGraphIndex` builds the pipeline, before any extraction.

## Available Stages

### Proposition Extraction

| Stage | Description | Requires |
|-------|-------------|----------|
| `LLMPropositionStage()` | Extracts propositions using an LLM | — |
| `LocalPropositionStage()` | Extracts propositions using a local transformer model | — |
| `BatchLLMPropositionStage(batch_config)` | Batch proposition extraction via Bedrock | `BatchConfig` |

### Topic & Entity Extraction

| Stage | Description | Requires |
|-------|-------------|----------|
| `LLMTopicExtractionStage()` | Extracts topics, entities, and relationships from propositions. Without an `entity_classification_provider` it uses the default pipeline's entity classifications | propositions |
| `LLMTopicExtractionStage(use_propositions=False)` | Extracts directly from source text | — |
| `BatchTopicExtractionStage(batch_config)` | Batch topic extraction via Bedrock | `BatchConfig` |

### Filtering

| Stage | Description | Requires |
|-------|-------------|----------|
| `SchemaFilterStage(schema)` | Filters entities and facts against a schema | topics |

### Custom and Fallback

| Stage | Description | Requires |
|-------|-------------|----------|
| `CustomExtractionStage(extractor_fn, input_keys=[...], output_keys=[...])` | Runs your own per-node function | whatever you declare |
| `FallbackExtractionStage(chain=[...])` | Retries nodes a stage failed with the next stage in the chain | every input any stage in the chain reads |

## Defining a Schema

Use `ExtractionSchema` to constrain what entity types and relationship types are extracted:

```python
from graphrag_toolkit.lexical_graph.indexing.extract import (
    ExtractionSchema,
    EntityTypeConfig,
    SchemaFilterStage,
)

schema = ExtractionSchema(
    entity_types={
        'Person': EntityTypeConfig(
            description='A human individual',
            attributes=['age', 'role'],
            aliases=['Individual', 'Human'],
        ),
        'Company': EntityTypeConfig(
            description='A business organization',
        ),
    },
    relationship_types=['WORKS_FOR', 'FOUNDED', 'ACQUIRED'],
    strict=True,  # When True, SchemaFilterStage removes out-of-schema entities and facts
)
```

List the filter after topic extraction to keep the pipeline explicit:

```python
config = ExtractionConfig.from_stages(
    stages=[
        LLMPropositionStage(),
        LLMTopicExtractionStage(),
        SchemaFilterStage(schema),
    ],
    schema=schema,
)
```

If you leave `SchemaFilterStage` out of the stage list, a schema with `strict=True` adds it after the last stage, provided a stage writes topics. A `SchemaFilterStage` inside a `FallbackExtractionStage` chain does not count, because a chain runs each of its stages only on the nodes the stage before it failed, so the filter may not see every node. The log line `Custom extraction pipeline: ...` lists the top-level stages, including an added filter.

With `strict=True`, the filter keeps an entity only if its type, or one of the type's aliases, is in the schema, and rewrites aliases to the type name. A fact with an object is kept when its subject and object types are in the schema and, if `relationship_types` is set, its predicate is listed. An attribute fact (subject and value, no object) is kept when its subject type is in the schema.

When `strict=False` (the default), the filter stage passes everything through unchanged — useful for soft constraints where you want the schema for prompt guidance but not hard filtering.

When `schema` is provided to `ExtractionConfig.from_stages()`, it is automatically injected into the `LLMTopicExtractionStage` and `BatchTopicExtractionStage` prompts — guiding the LLM to focus on your entity types and relationships during extraction, not just during filtering.

## Using Local Proposition Extraction

Skip the LLM for proposition extraction and use a local transformer model instead:

```python
from graphrag_toolkit.lexical_graph.indexing.extract import (
    LocalPropositionStage,
    LLMTopicExtractionStage,
)

config = ExtractionConfig.from_stages(
    stages=[
        LocalPropositionStage(),  # Runs locally, no LLM cost
        LLMTopicExtractionStage(),
    ]
)
```

## Full Example: Schema-Constrained Pipeline

```python
from graphrag_toolkit.lexical_graph.lexical_graph_index import ExtractionConfig
from graphrag_toolkit.lexical_graph.indexing.extract import (
    LLMPropositionStage,
    LLMTopicExtractionStage,
    SchemaFilterStage,
    ExtractionSchema,
    EntityTypeConfig,
)

schema = ExtractionSchema(
    entity_types={
        'Person': EntityTypeConfig(aliases=['Individual']),
        'Company': EntityTypeConfig(aliases=['Organization', 'Corp']),
        'Technology': EntityTypeConfig(),
    },
    relationship_types=['WORKS_FOR', 'USES', 'DEVELOPS', 'ACQUIRED'],
    strict=True,
)

config = ExtractionConfig.from_stages(
    stages=[
        LLMPropositionStage(),
        LLMTopicExtractionStage(),
        SchemaFilterStage(schema),
    ],
    schema=schema,
)
```

## Writing Custom Stages

For per-node logic, wrap a function in `CustomExtractionStage`. It returns a dict of metadata to add to the node, and every key in it must be listed in `output_keys`. An exception marks only that node as failed, and a re-run with build checkpoints extracts it again:

```python
from graphrag_toolkit.lexical_graph.indexing.extract import CustomExtractionStage

def tag_language(node):
    return {'language': 'en'}

stage = CustomExtractionStage(extractor_fn=tag_language, output_keys=['language'])
```

Define the function in an importable module, not in a notebook cell or as a lambda or closure. Extraction runs in worker processes when `extraction_num_workers` is above 1, and those processes can only load a function they can import. Otherwise set `GraphRAGConfig.extraction_num_workers = 1`.

Wrap stages in `FallbackExtractionStage(chain=[primary, backup])` to retry nodes that failed in `primary` with `backup`. A node that fails every stage, or arrives failed or quarantined, is tagged quarantined and adds no topics unless an earlier stage already wrote them. The run still completes, and each extraction batch that quarantines nodes logs a warning with the count. A re-run with build checkpoints extracts quarantined nodes again, because checkpoints don't record them. A chain can't hold a batch stage. Add batch stages to `from_stages` directly.

For full control, implement the `ExtractionStage` ABC:

```python
from typing import List
from llama_index.core.schema import BaseNode, TransformComponent
from graphrag_toolkit.lexical_graph.indexing.extract import ExtractionStage

class MyCustomTransform(TransformComponent):
    def __call__(self, nodes, **kwargs):
        for node in nodes:
            # Your processing logic here
            node.metadata['my_key'] = 'my_value'
        return nodes

class MyCustomStage(ExtractionStage):
    def input_keys(self) -> List[str]:
        return []  # Keys this stage requires in node metadata

    def output_keys(self) -> List[str]:
        return ['my_key']  # Keys this stage adds to node metadata

    def as_transform(self) -> TransformComponent:
        return MyCustomTransform()

    @property
    def stage_type(self) -> str:
        return 'custom'
```

If a stage reads metadata already present on each incoming node, declare those keys when building the config. For example, a stage with `input_keys=['doc_language']` can read `node.metadata['doc_language']` with this configuration:

```python
from graphrag_toolkit.lexical_graph import ExtractionConfig
from graphrag_toolkit.lexical_graph.indexing.extract import CustomExtractionStage

def read_language(node):
    return {'language': node.metadata['doc_language']}

language_stage = CustomExtractionStage(
    extractor_fn=read_language, input_keys=['doc_language'], output_keys=['language']
)
config = ExtractionConfig.from_stages(stages=[language_stage], initial_keys=['doc_language'])
```

This declaration lets the pipeline validate stage inputs before extraction. It does not populate metadata or check individual nodes. Make sure each node carries the declared keys after chunking. The pipeline clears its extraction status and error keys before running stages, so these two keys cannot be declared.

## Backward Compatibility

When `ExtractionConfig.from_stages()` is not used, the existing default pipeline (LLM propositions → topic extraction) is used unchanged. All existing code continues to work without modification.

The stages path does not apply `ExtractionConfig` settings such as `ontology`, `preferred_entity_classifications`, the prompt templates, `extraction_llm` or the indexing config's `batch_config`. A config that sets them alongside stages raises a `ValueError`; configure those on the stage instances instead.
