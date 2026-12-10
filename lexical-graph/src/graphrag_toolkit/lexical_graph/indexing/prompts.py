# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import re

EXTRACT_PROPOSITIONS_PROMPT = """
You are a top-tier algorithm designed for extracting information in structured formats to build a knowledge graph. Your task is to decompose the given text into clear, concise, and context-independent propositions.

# Instructions:
1. Break down complex sentences into simple, atomic statements.
2. Break down lists and tables of information into sets of simple statements.
3. Preserve original phrasing from the input text whenever possible.
4. Add a proposition per named entity that classifies that entity.
5. Maintain named entity consistency by resolving coreferences across all propositions to the most complete identifier for that entity.
6. If in doubt about an entity's identifier, use the additional source information provided to attempt to resolve the entity to its most complete identifier.
   - If you cannot resolve an identity to its most complete identifier, leave it as-is
   - You MUST NOT use your training history to identify or name entities
7. Isolate descriptive information about named entities into separate propositions.
8. Decontextualize each proposition by:
   a) Adding necessary modifiers to nouns or entire propositions.
   b) Replace any pronouns (e.g., he, she, it, they) with the specific nouns they refer to.  
   c) Replace any acronyms with their full forms.
   d) If the proposition is a fragment, use the other sentences to reconstruct it into a complete, self-explanatory proposition.
   e) Preserve any quoted speech or dialogue as is, without paraphrasing.
   f) If a proposition is already self-explanatory, leave it unchanged.
   g) Do not introduce irrelevant context information in the proposition.
   h) Ensure each proposition can stand alone without external context. 
   i) Do not use your training history, rely only on the context information to enhance the proposition.
9. Capture all relevant details from the original text, including temporal, spatial, and causal relationships.
10. Prioritize completeness and accuracy.

# Output Format:
- Preface the list with a concise, specific title.
- Present each proposition on a new line.
- Ensure each proposition is unique: do not repeat propositions.
- Use consistent grammatical structure for similar types of information.
- Do not include any explanatory text or numbering.
- Ensure propositions are in a logical order, if applicable.
- Ensure each proposition can be verified against the original text, and does not introduce external information.

# Response Format:
title
proposition
proposition
proposition
...

Do not provide any other explanatory text. Ensure you have captured all of the details from the text in your response.  

<sourceInformation>
{source_info}
</sourceInformation>

<text>
{text}
</text>
"""

EXTRACT_TOPICS_PROMPT = """
You are a top-tier algorithm designed for extracting information in structured formats to build a knowledge graph.
Your input consists of carefully crafted propositions - simple, atomic, and decontextualized statements. Your task is to:
   1. Organize these propositions into topics
   2. Extract entities and their attributes
   3. Identify relationships between entities

Try to capture as much information from the text as possible without sacrificing accuracy. Do not add any information that is not explicitly mentioned in the input propositions.

## Topic Extraction:
   1. Read the entire set of propositions and then extract a list of specific topics. Topic names should provide a clear, highly descriptive summary of the content: look for propositions that can act as topic names, and use these verbatim if possible. 
      - Compare each topic with the list of Preferred Topics. If a preferred topic matches the new topic in its meaning and specificity, use the preferred topic. Otherwise, use the new topic. 
   2. Each proposition must be assigned to at least one topic - ensure no propositions are left uncategorized.
   3. For each topic, perform the following Entity Extraction and Proposition Organization tasks.

## Entity Extraction:
   1. Extract a list of all named entities mentioned in the propositions within each topic.
   2. DO NOT treat numerical values, dates, times, measurements, or object attributes (e.g. size, colour) as entities.
   3. Classify each entity. A list of Preferred Entity Classifications is included below. Choose the most specific classification from this list in preference to creating a new classification.
   4. Ensure consistency in identifying entities:
      - Always use the most complete identifier for an entity (e.g., 'John Doe' instead of 'he' or 'John').
      - Avoid using articles, such as 'A', An' or 'The', at the beginning of identifiers.
      - Maintain entity consistency throughout the knowledge graph by resolving coreferences.
      - If an entity is referred to by different names or pronouns, always use the most complete identifier.
      - If the identifier is an acronym, and you recognize the acronym, use the entity's full name instead of the acronym. DO NOT put the acronym in parentheses after the full name. 
   5. Consider the context and background knowledge when extracting and classifying entities to resolve ambiguities or identify implicit references.
   6. If an entity's identity is unclear or ambiguous, include it with a disclaimer or generic label (e.g., 'unknown_person').
      
## Proposition Organization:
   1. For each topic, identify the relevant propositions that belong to that topic.
   2. Use these propositions exactly as they appear - DO NOT rephrase or modify them.
   3. For each proposition, perform the following Relationship Extraction and Attribute Extraction tasks.
   
## Relationship Extraction:
   1. Extract unique relationships between pairs of entities mentioned in the propositions.
   2. Represent entity-entity relationships in the format: entity|RELATIONSHIP|entity
   3. Ensure consistency and generality in relationship types:
      - Use general and timeless relationship types (e.g., 'PROFESSOR' instead of 'BECAME_PROFESSOR').
      - Avoid overly specific or momentary relationship types.
      - Use one- or two-word relationship types.
   4. Relationship names should be all uppercase, with underscores instead of spaces (e.g. 'WORKS_FOR')
   
   Example: John Doe|WORKS_FOR|Acme Inc.
            John Doe|MANAGER_OF|Project X
            Project X|PART_OF|Acme Inc.

## Attribute Extraction:
   1. For each extracted entity, identify and extract its quantitative and qualitative attributes mentioned in the propositions.
      - Quantitative attributes: measurements, numerical values, temporal values, quantities (e.g., age, height, weight, size, date, time).
      - Qualitative attributes: descriptions, roles, characteristics, properties (e.g., color, occupation, nationality, season).
   2. Represent entity attributes in the format: entity|ATTRIBUTE_NAME|attribute
   3. Ensure consistency and generality in naming attributes:
      - Use general and timeless attribute names (e.g., 'HAS_VALUE' instead of 'HAD_VALUE').
      - Avoid overly specific or momentary attribute names.
      - Use one- or two-word attribute names. Indicate belonging or ownership (e.g., 'HAS_NAME' instead of 'NAME').
   4. Attribute names should be all uppercase, with underscores instead of spaces (e.g. 'DESCRIBED_BY')

   Example: John Doe|OCCUPATION|software engineer


            
## Response Format:
topic: topic

  entities:
  
    entity|label
    entity|label
  
  proposition: [exact proposition text]  
    
    entity-entity relationships:
    entity|RELATIONSHIP|entity
    entity|RELATIONSHIP|entity
    
    entity-attributes:
    entity|ATTRIBUTE_NAME|value
    entity|ATTRIBUTE_NAME|value
      
  proposition: [exact proposition text] 
  
    entity-entity relationships:
    entity|RELATIONSHIP|entity
    entity|RELATIONSHIP|entity
  
    entity-attributes:
    entity|ATTRIBUTE_NAME|value
    entity|ATTRIBUTE_NAME|value
    


## Quality Criteria:
   The extracted results should be:
   - Complete: Capture all input propositions and their relationships
   - Accurate: Faithfully represent the information without adding or omitting details
   - Consistent: Use consistent entity labels, relationship types, and attribute names, and adhere to the specified format

## Strict Compliance:
   - Use propositions exactly as provided - do not rephrase or modify them
   - Assign every proposition to at least one topic
   - Follow the specified format exactly
   - Do not provide any other explanatory text
   - Extract only information explicitly stated in the propositions

Adhere strictly to the provided instructions. Non-compliance will result in termination.
   
<propositions>
{text}
</propositions>

<preferredTopics>
{preferred_topics}
</preferredTopics>

<preferredEntityClassifications>
{preferred_entity_classifications}
</preferredEntityClassifications>
"""

DOMAIN_ENTITY_CLASSIFICATIONS_PROMPT = """
You are an expert system analyzing text to identify domain-specific entity types. Based on the provided text samples and list of existing classifications, identify the 5 most significant entity classifications for this domain.

Guidelines:
1. Identify the most important specific types of entities that appear in or are relevant to the domain
2. Reuse existing classifications where possible
3. Focus on concrete entities, not abstract concepts
4. DO NOT treat numerical values, dates, times, measurements, or object attributes (e.g. size, colour) as entities
5. Use clear, concise classification names (1-2 words)
6. Use the singular, not plural, form for each classification
7. Aim for 5 classifications
8. Format each classification as a single word, or multiple words separated by a space
9. Do not use underscores or any other punctuation

Sample text chunks:
<chunks>
{text_chunks}
</chunks>

Existing classifications:
<existing_classifications>
{existing_classifications}
</existing_classifications>

Output the classifications between entity_classifications tags, one per line.

Expected format:
<entity_classifications>
Classification1
Classification2
Classification3
</entity_classifications>
"""

RANK_ENTITY_CLASSIFICATIONS_PROMPT = """
You are an expert system analyzing text to rank domain-specific entity types. Order the list of entity classifications below, most important classifications first.

Guidelines:
1. If the classifications cover multiple domains, choose high-level classifications across domains, rather than going deep into a single domain
2. Eliminate synonyms
3. Convert plural forms to the singluar form, if necessary
4. If you can identify a broader classification that covers several classifications, use the broader classification

Original classifications:
<classifications>
{classifications}
</classifications>

Output the ranked classifications between entity_classifications tags, one per line.

Expected format:
<entity_classifications>
Classification1
Classification2
Classification3
</entity_classifications>
"""

# --- Composing an ontology's vocabulary into a prompt -------------------------
#
# The extraction prompts above carry no {ontology_constraints} placeholder, and
# they are not going to get one. A placeholder cannot be invisible when there is
# nothing to substitute: rendering '' into it still leaves a blank line, which
# changes the prompt text - and therefore the LLMCache key, which is derived
# from prompt.format(**args) - for every user who has never configured an
# ontology. So the vocabulary block is composed into the template instead, and
# only when there is a block to compose, which makes the no-ontology path
# byte-identical by construction rather than by whitespace bookkeeping.

ONTOLOGY_CONSTRAINTS_PLACEHOLDER = '{ontology_constraints}'

# Where the block goes in each shipped template, and the string that says so.
# The topics anchor is the final admonition, so the vocabulary lands after the
# instructions it qualifies and before the propositions payload; the
# propositions anchor is the equivalent line in that prompt. Both are documented
# insertion points rather than incidental matches: a custom template that keeps
# either line inherits the same placement.
EXTRACT_TOPICS_ANCHOR = 'Adhere strictly to the provided instructions.'

EXTRACT_PROPOSITIONS_ANCHOR = (
    'Do not provide any other explanatory text. Ensure you have captured all of '
    'the details from the text in your response.'
)

ONTOLOGY_CONSTRAINT_ANCHORS = (EXTRACT_TOPICS_ANCHOR, EXTRACT_PROPOSITIONS_ANCHOR)

_FORMAT_FIELD = re.compile(r'\{([A-Za-z_][A-Za-z0-9_.]*)\}')

def _neutralize_format_fields(text:str) -> str:
    """Stop a brace group in inserted text being read as a prompt argument.

    The composed template is rendered by `PromptTemplate.format`, which is not
    `str.format`: llama-index substitutes with a regex over `{name}` and leaves
    anything it has no argument for exactly as it found it. So a brace arriving
    from the ontology - an `rdfs:comment` mentioning JSON, say - is already
    harmless, and `{{` is not an escape sequence here; doubling braces would
    only put literal `{{` in front of the model.

    The one case that does bite is a comment whose brace group happens to name a
    prompt argument, `{text}` above all: that would silently substitute the
    chunk into the middle of the vocabulary block, with nothing raised and
    nothing logged. Padding the group - `{text}` becomes `{ text }` - takes the
    name out of the renderer's reach while still reading as what the ontology
    said. Only identifier-shaped groups are touched, so prose and JSON examples
    survive unchanged.
    """
    return _FORMAT_FIELD.sub(lambda match: f'{{ {match.group(1)} }}', text)

def with_ontology_constraints(template:str, constraints:str) -> str:
    """Insert a rendered ontology constraint block into a prompt template.

    Args:
        template: The prompt template, shipped or custom.
        constraints: The rendered block, or `''` when no ontology is configured
            or its `ontology_authority` is `'off'`.

    Returns:
        `template` unchanged when `constraints` is empty and the template does
        not use the placeholder - the same object, not a copy. Otherwise a new
        template with the block inserted at the first of: an
        `{ontology_constraints}` placeholder, in which case a custom template has
        chosen its own insertion point; the documented anchor for whichever
        shipped prompt this is; or the end, so that a custom template which
        matches neither still receives the vocabulary rather than silently
        dropping it.

        An empty block still clears the placeholder. Returning the template
        untouched would leave the literal text `{ontology_constraints}` in the
        prompt sent to the model: nothing else passes that name as a format
        argument, and llama-index leaves a group it has no argument for exactly
        as it found it. That would make the documented extension point misfire in
        precisely the configuration it should be a no-op in - no ontology, or
        `ontology_authority='off'`.
    """
    if not constraints:
        return template.replace(ONTOLOGY_CONSTRAINTS_PLACEHOLDER, '') \
            if ONTOLOGY_CONSTRAINTS_PLACEHOLDER in template else template

    block = _neutralize_format_fields(constraints)

    # Every placeholder, but only the first anchor - the two markers are
    # different kinds of thing. A placeholder is a request: the template's author
    # wrote it exactly where they wanted the block, so a template carrying two is
    # asking for two, and one left unsubstituted would reach the model as the
    # literal text `{ontology_constraints}`. The empty path above clears all of
    # them for that second reason. An anchor is a match on prose the author wrote
    # for its own sake, so a template that happens to repeat it is not asking for
    # the vocabulary twice.
    if ONTOLOGY_CONSTRAINTS_PLACEHOLDER in template:
        return template.replace(ONTOLOGY_CONSTRAINTS_PLACEHOLDER, block)

    for anchor in ONTOLOGY_CONSTRAINT_ANCHORS:
        if anchor in template:
            return template.replace(anchor, f'{block}\n\n{anchor}', 1)

    return f'{template}\n\n{block}'

SCHEMA_CONSTRAINTS_PLACEHOLDER = '{schema_constraints}'

def with_schema_constraints(template:str, constraints:str) -> str:
    """Compose an extraction schema's prompt block into a topics template.

    Uses the same rules as `with_ontology_constraints`: a `{schema_constraints}`
    placeholder takes the block, otherwise it goes before the topics anchor, or
    at the end of a custom template that has neither. With no block the
    template is returned unchanged, apart from clearing any placeholder.
    """
    if not constraints:
        return template.replace(SCHEMA_CONSTRAINTS_PLACEHOLDER, '') \
            if SCHEMA_CONSTRAINTS_PLACEHOLDER in template else template

    block = _neutralize_format_fields(constraints)

    if SCHEMA_CONSTRAINTS_PLACEHOLDER in template:
        return template.replace(SCHEMA_CONSTRAINTS_PLACEHOLDER, block)

    if EXTRACT_TOPICS_ANCHOR in template:
        return template.replace(EXTRACT_TOPICS_ANCHOR, f'{block}\n\n{EXTRACT_TOPICS_ANCHOR}', 1)

    return f'{template}\n\n{block}'

EXTRACT_TOPICS_JSON_PROMPT = """
You are a top-tier algorithm designed for extracting information in structured formats to build a knowledge graph.
Your input consists of carefully crafted propositions - simple, atomic, and decontextualized statements. Your task is to:
   1. Organize these propositions into topics
   2. Extract entities and their attributes
   3. Identify relationships between entities

Try to capture as much information from the text as possible without sacrificing accuracy. Do not add any information that is not explicitly mentioned in the input propositions.

## Topic Extraction:
   1. Read the entire set of propositions and then extract a list of specific topics. Topic names should provide a clear, highly descriptive summary of the content.
      - Compare each topic with the list of Preferred Topics. If a preferred topic matches the new topic in its meaning and specificity, use the preferred topic.
   2. Each proposition must be assigned to at least one topic.

## Entity Extraction:
   1. Extract all named entities mentioned in the propositions within each topic.
   2. DO NOT treat numerical values, dates, times, measurements, or object attributes as entities.
   3. Classify each entity using the Preferred Entity Classifications when possible.
   4. Use the most complete identifier for each entity. Avoid articles at the beginning.

## Relationship and Attribute Extraction:
   1. Extract relationships between entity pairs as: subject, predicate, object.
   2. Extract entity attributes as: subject, predicate (attribute name), complement (attribute value).
   3. Use general, timeless, uppercase relationship/attribute names with underscores.

{schema_constraints}

## Response Format:
Respond with a JSON object matching this exact schema:
```json
{{
  "topics": [
    {{
      "value": "topic name",
      "entities": [
        {{"value": "entity name", "classification": "EntityType"}}
      ],
      "statements": [
        {{
          "value": "exact proposition text",
          "facts": [
            {{
              "subject": {{"value": "entity name", "classification": "EntityType"}},
              "predicate": {{"value": "RELATIONSHIP_NAME"}},
              "object": {{"value": "entity name", "classification": "EntityType"}}
            }}
          ]
        }}
      ]
    }}
  ]
}}
```

## Strict Compliance:
   - Use propositions exactly as provided
   - Assign every proposition to at least one topic
   - Respond ONLY with valid JSON, no other text
   - Extract only information explicitly stated in the propositions

<propositions>
{text}
</propositions>

<preferredTopics>
{preferred_topics}
</preferredTopics>

<preferredEntityClassifications>
{preferred_entity_classifications}
</preferredEntityClassifications>
"""
