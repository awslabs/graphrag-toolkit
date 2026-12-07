# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import numbers
import re
from typing import List

from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.utils import LLMCache, LLMCacheType
from graphrag_toolkit.lexical_graph.retrieval.prompts import EXTRACT_SUBQUERIES_PROMPT, IDENTIFY_MULTIPART_QUESTION_PROMPT
from graphrag_toolkit.lexical_graph.retrieval.processors import ProcessorArgs

from llama_index.core.prompts import PromptTemplate
from llama_index.core.schema import QueryBundle

logger = logging.getLogger(__name__)

SINGLE_QUESTION_THRESHOLD = 25
LIST_MARKER = re.compile(r'^(?:[-*\u2022]|\d+[.)])\s+')

def _to_subquery_limit(value) -> int:
    """Return `value` as an int, accepting an int, a whole-number float or a whole-number string."""
    limit = None
    if isinstance(value, str):
        limit = int(value) if value.strip().isdigit() else None
    elif isinstance(value, numbers.Integral) and not isinstance(value, bool):
        limit = int(value)
    elif isinstance(value, float) and value.is_integer():
        limit = int(value)
    if limit is None or limit < 1:
        raise ValueError(f'max_subqueries must be a whole number greater than or equal to 1: {value!r}')
    return limit

class QueryDecomposition():
    """
    Handles query decomposition for identifying and extracting subqueries from a primary query.

    This class is responsible for breaking down a complex query into simpler subqueries using
    a language model (LLM). It aims to identify multipart questions and decompose them when necessary.
    This process enables better handling and response generation for large or intricate queries.

    Attributes:
        llm (LLMCacheType): The language model used for identifying multipart
            questions and extracting subqueries. Defaults to the specified
            `llm` instance or creates a new one using `GraphRAGConfig`.
        identify_multipart_question_template (str): A template prompt
            used to identify whether a query is multipart.
        extract_subqueries_template (str): A template prompt used to extract
            subqueries from a multipart query.
        max_subqueries (int): Maximum number of subqueries extracted from a single
            query. Extra subqueries returned by the LLM are dropped. Must be a whole
            number of at least 1; a whole-number string or float is converted
            to an int. Defaults to 2.
    """
    def __init__(self,
                 args:ProcessorArgs,
                 llm:LLMCacheType=None, 
                 identify_multipart_question_template=IDENTIFY_MULTIPART_QUESTION_PROMPT,
                 extract_subqueries_template=EXTRACT_SUBQUERIES_PROMPT,
                 max_subqueries=2):
        max_subqueries = _to_subquery_limit(max_subqueries)

        self.llm = llm if llm and isinstance(llm, LLMCache) else LLMCache(
            llm=llm or GraphRAGConfig.response_llm,
            enable_cache=GraphRAGConfig.enable_cache if not args.no_cache else not args.no_cache
        )
        self.identify_multipart_question_template = identify_multipart_question_template
        self.extract_subqueries_template = extract_subqueries_template
        self.max_subqueries = max_subqueries

    def _extract_subqueries(self, s:str) -> List[QueryBundle]:
        """
        Extracts subqueries from a given string using a language model.

        The method takes a string input and utilizes a language model (LLM) to predict
        and generate subqueries based on a predefined template. Each line of the response
        is stripped of whitespace and any bullet or number marker. Blank lines and
        lines ending in a colon are ignored. Returns at most `max_subqueries`
        bundles, dropping any extras the LLM returns. Returns an empty list if the
        response holds no non-blank lines.

        Args:
            s (str): The input string containing the query/questions to extract
                subqueries from.

        Returns:
            List[QueryBundle]: A list of QueryBundle objects, each containing
                an extracted subquery.
        """
        response = self.llm.predict(
                PromptTemplate(template=self.extract_subqueries_template),
                question=s,
                max_subqueries=self.max_subqueries
            )

        lines = (LIST_MARKER.sub('', line.strip()) for line in response.split('\n'))
        subqueries = [line for line in lines if line and not line.endswith(':')]

        if len(subqueries) > self.max_subqueries:
            logger.warning(
                f'Dropping {len(subqueries) - self.max_subqueries} of {len(subqueries)} subqueries '
                f'returned by the LLM (max_subqueries: {self.max_subqueries})'
            )
            subqueries = subqueries[:self.max_subqueries]

        return [QueryBundle(query_str=subquery) for subquery in subqueries]

    def _is_multipart_question(self, s:str):
        """
        Identifies whether a given question is a multipart question
        or not by using a language model's prediction.

        Args:
            s: The question string to be evaluated.

        Returns:
            bool: True if the response indicates the question is
            multipart, otherwise False.
        """
        response = self.llm.predict(
                PromptTemplate(template=self.identify_multipart_question_template),
                question=s
            )

        return response.lower().startswith('no')


    def decompose_query(self, query_bundle: QueryBundle) -> List[QueryBundle]:
        """
        Decomposes a query into subqueries if it is identified as a multipart question.

        This method takes a query encapsulated in a QueryBundle object and decomposes
        it into smaller subqueries if the original query exceeds the single question
        threshold and is determined to be a multipart question. If not, the original
        query is returned as a single-element list. The returned list always holds at
        least one and at most `max_subqueries` bundles.

        Args:
            query_bundle (QueryBundle): The input query bundle containing the
                query string and any associated metadata.

        Returns:
            List[QueryBundle]: A list of QueryBundle objects representing the
                subqueries. If decomposition is not performed, the original
                query bundle is returned as a single-element list.

        Raises:
            None
        """
        subqueries = [query_bundle]
        
        original_query = query_bundle.query_str

        if len(original_query.split()) > SINGLE_QUESTION_THRESHOLD:
            if self._is_multipart_question(original_query):
                extracted = self._extract_subqueries(original_query)
                if extracted:
                    subqueries = extracted

        logger.debug(f'Subqueries: {subqueries}')
                 
        return subqueries