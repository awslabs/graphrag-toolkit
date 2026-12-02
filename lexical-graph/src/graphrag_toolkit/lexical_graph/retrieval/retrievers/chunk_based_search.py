# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
from typing import List, Optional, Type

from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.retrieval.model import SearchResultCollection
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore
from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation, GraphStore
from graphrag_toolkit.lexical_graph.retrieval.processors import ProcessorBase, ProcessorArgs
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import TraversalBasedBaseRetriever
from graphrag_toolkit.lexical_graph.retrieval.utils.vector_utils import get_diverse_vss_elements

from llama_index.core.schema import QueryBundle

logger = logging.getLogger(__name__)

class ChunkBasedSearch(TraversalBasedBaseRetriever):
    """
    Class for performing chunk-based search in a graph store using traversal methods.

    This class extends the TraversalBasedBaseRetriever to implement functionality for
    retrieving data from a graph database. The retrieval is based on chunk-oriented
    principles, employing parallelized search techniques to enable efficient data
    retrieval for complex queries. It processes queries through graph traversal,
    facilitates use of external vector stores, and supports custom filtering.

    Attributes:
        graph_store (GraphStore): The graph store instance used for retrieving data.
        vector_store (VectorStore): The vector store instance used for vector-based searches.
        processor_args (Optional[ProcessorArgs]): Configuration arguments for data processors.
        processors (Optional[List[Type[ProcessorBase]]]): List of data processors applied
            during the search process.
        filter_config (Optional[FilterConfig]): Configuration for filtering search results.
    """
    def __init__(self,
                 graph_store:GraphStore,
                 vector_store:VectorStore,
                 processor_args:Optional[ProcessorArgs]=None,
                 processors:Optional[List[Type[ProcessorBase]]]=None,
                 filter_config:Optional[FilterConfig]=None,
                 **kwargs):
        """
        Initializes an instance of a class by setting up graph and vector stores, optional
        processing configurations, and other keyword arguments. This constructor is used
        to setup necessary parameters and configurations to enable the functionality
        of the class instance. It manages dependencies, configurations, and extensions
        that enable enhanced data handling and processing.

        Args:
            graph_store: The storage mechanism for graph data.
            vector_store: The storage mechanism for vector data.
            processor_args: Optional set of arguments that configure how
                processors handle incoming operations.
            processors: Optional list of processor types to handle specific operations
                or processing tasks.
            filter_config: Optional configuration data for filtering certain types of
                content or operations.
            **kwargs: Additional keyword arguments to pass into the parent
                initialization.
        """
        super().__init__(
            graph_store=graph_store, 
            vector_store=vector_store,
            processor_args=processor_args,
            processors=processors,
            filter_config=filter_config,
            **kwargs
        )
    
    def chunk_based_graph_search(self, chunk_ids:List[str]) -> List[str]:
        """
        Returns the ids of the statements mentioned in the given chunks, using one
        graph query for all the chunks. Each chunk contributes at most
        `intermediate_limit` statements. Each row of the query result holds the
        chunk id as `nodeId` and a statement id as `l`.

        Args:
            chunk_ids: The ids of the chunks to search from.

        Returns:
            List[str]: The distinct statement ids found for the chunks.
        """

        if not chunk_ids:
            return []

        statement_id = self.graph_store.node_id("l.statementId")

        cypher = f'''// chunk-based graph search                                  
        MATCH (l)-[:`__BELONGS_TO__`]->()-[:`__MENTIONED_IN__`]->(c:`__Chunk__`)
        WHERE {self.graph_store.node_id("c.chunkId")} IN $chunkIds
        WITH c, collect(DISTINCT {statement_id})[..$statementLimit] AS statementIds
        UNWIND statementIds AS l
        RETURN {self.graph_store.node_id("c.chunkId")} AS nodeId, l
        '''

        properties = {
            'chunkIds': chunk_ids,
            'statementLimit': self.args.intermediate_limit
        }

        results = self.graph_store.execute_query(cypher, properties, operation=GraphQueryOperation.SEARCH_BY_CHUNKS)

        return list(dict.fromkeys(r['l'] for r in results))


    def get_start_node_ids(self, query_bundle: QueryBundle) -> List[str]:
        """
        Gets the starting node IDs based on the given query bundle for chunk-based search.

        This function retrieves diverse data elements classified as "chunks" that match
        the criteria specified in the query bundle, utilizing a vector store for searching
        and additional filtering configurations. It then extracts and returns the unique
        chunk IDs for further processing.

        Args:
            query_bundle (QueryBundle): The query object containing the search parameters
                and configurations.

        Returns:
            List[str]: A list of starting node IDs corresponding to the retrieved data chunks.

        """
        logger.debug('Getting start node ids for chunk-based search...')

        chunks = get_diverse_vss_elements(
            'chunk', 
            query_bundle, 
            self.vector_store, 
            self.args.vss_diversity_factor, 
            self.args.vss_top_k, 
            self.filter_config,
            graph_store=self.graph_store
        )
        
        return [chunk['chunk']['chunkId'] for chunk in chunks]
        
    def do_graph_search(self, query_bundle: QueryBundle, start_node_ids:List[str]) -> SearchResultCollection:
        """
        Performs graph search using chunk-based retrieval strategy starting from given node IDs.

        The statements for all the starting chunks are fetched with a single call to
        `chunk_based_graph_search`, and the results are aggregated into a
        `SearchResultCollection`. It also logs detailed debug information when debugging
        is enabled.

        Args:
            query_bundle (QueryBundle): An object containing the query parameters and
                metadata required for performing the search.
            start_node_ids (List[str]): A list of starting node identifiers that mark
                the initial points for the graph search.

        Returns:
            SearchResultCollection: An aggregated collection of search results obtained
            from chunk-based graph search.
        """
        chunk_ids = start_node_ids

        logger.debug('Running chunk-based search...')
        
        statement_ids = self.chunk_based_graph_search(chunk_ids)

        search_results = self.get_statements_by_topic_and_source(list(set(statement_ids)))      
        search_results_collection = self._to_search_results_collection(search_results) 
        
        retriever_name = type(self).__name__
        if retriever_name in self.args.debug_results and logger.isEnabledFor(logging.DEBUG):
            logger.debug(f'''Chunk-based results: {search_results_collection.model_dump_json(
                    indent=2, 
                    exclude_unset=True, 
                    exclude_defaults=True, 
                    exclude_none=True, 
                    warnings=False)
                }''')
                   
        
        return search_results_collection
    
