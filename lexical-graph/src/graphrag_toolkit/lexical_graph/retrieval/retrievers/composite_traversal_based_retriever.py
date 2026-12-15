# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import inspect
import logging
import math
import concurrent.futures
from dataclasses import dataclass, field
from itertools import repeat
from typing import List, Type, Optional, Union, Iterator, Dict, Any

from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.storage.graph import GraphStore
from graphrag_toolkit.lexical_graph.storage.vector.vector_store import VectorStore
from graphrag_toolkit.lexical_graph.retrieval.processors import ProcessorArgs
from graphrag_toolkit.lexical_graph.retrieval.retrievers.traversal_based_base_retriever import TraversalBasedBaseRetriever
from graphrag_toolkit.lexical_graph.retrieval.utils.query_decomposition import QueryDecomposition
from graphrag_toolkit.lexical_graph.retrieval.retrievers.entity_network_search import EntityNetworkSearch
from graphrag_toolkit.lexical_graph.retrieval.retrievers.chunk_based_search import ChunkBasedSearch
from graphrag_toolkit.lexical_graph.retrieval.model import SearchResultCollection
from graphrag_toolkit.lexical_graph.retrieval.retrievers.search_result_nodes import validate_search_result_node

from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import QueryBundle, NodeWithScore

logger = logging.getLogger(__name__)

# An instance may be any BaseRetriever; a class must be a traversal retriever (it is built with graph arguments)
TraversalBasedRetrieverType = Union[BaseRetriever, Type[TraversalBasedBaseRetriever]]

@dataclass
class WeightedTraversalBasedRetriever:
    """
    A retriever class that assigns a weight to a retriever.

    This class is used to assign a specific weight to a `TraversalBasedRetrieverType`: a class of
    traversal-based retriever, or an instance of any `BaseRetriever`. An instance must return nodes
    whose text is a `SearchResult` JSON string.
    It is helpful when combining multiple retrievers with varied importance levels.
    The `weight` attribute scales the `max_search_results` value passed to a retriever class. It does not
    change any score.

    Attributes:
        retriever (TraversalBasedRetrieverType): A traversal-based retriever class, or an
            instance of any `BaseRetriever` (used as is).
        weight (float): Scales the `max_search_results` value the sub-retriever receives (the limit is
            multiplied by the weight and rounded up). Whether the retriever uses that value depends on the
            retriever. A weight of 0 with a limit set leaves a retriever class out of the search. It
            changes no score. Not applied to instances. Defaults to 1.0.
        retriever_kwargs (Dict[str, Any]): Extra constructor keyword arguments, used only when
            `retriever` is a class (ignored for an instance). They override the composite's
            defaults (e.g. `reranker`), but may not set the names in `RESERVED_RETRIEVER_KWARGS`,
            which the composite always supplies. Keys given with an instance are ignored and logged.
            A custom class must accept `**kwargs` and pass them to
            `TraversalBasedBaseRetriever.__init__`, because the class form always receives every
            `ProcessorArgs` key. Keys that are neither `ProcessorArgs` settings nor named
            parameters of the class are logged as a warning at construction.

    Raises:
        TypeError: If `retriever_kwargs` is not a dict.
        ValueError: If `weight` is not a finite number of 0 or more. For a retriever class, a weight of 0
            with `max_search_results` set leaves that class out of the search, so it adds no results; with
            `max_search_results=None` there is no cap, so a weight of 0 has no effect.
        TypeError: If `retriever` is neither a class nor a `BaseRetriever` instance (for example a string).
        TypeError: If `retriever` is a class that is not a `TraversalBasedBaseRetriever` subclass
            (pass an instance wrapped in `ExternalRetrieverAdapter` instead).
        ValueError: If `retriever` is a class and `retriever_kwargs` sets a reserved key (checked
            at construction and again each time the retriever is built).
    """
    retriever:TraversalBasedRetrieverType
    weight:float=1.0
    retriever_kwargs:Dict[str, Any]=field(default_factory=dict)

    def __post_init__(self):
        if (isinstance(self.weight, bool) or not isinstance(self.weight, (int, float))
                or not math.isfinite(self.weight) or self.weight < 0):
            raise ValueError(
                f"weight for {_retriever_name(self.retriever)} must be a finite number of 0 or more, "
                f"got {type(self.weight).__name__} {self.weight!r}"
            )
        if not isinstance(self.retriever_kwargs, dict):
            raise TypeError(
                f"retriever_kwargs for {_retriever_name(self.retriever)} must be a dict, "
                f"got {type(self.retriever_kwargs).__name__}"
            )
        # Plain-dict copy: later changes to the caller's dict (or a dict subclass) cannot bypass the check
        self.retriever_kwargs = dict(self.retriever_kwargs)

        if isinstance(self.retriever, BaseRetriever):
            if self.retriever_kwargs:
                logger.warning(
                    f"retriever_kwargs {sorted(self.retriever_kwargs)} are ignored for the "
                    f"{_retriever_name(self.retriever)} instance: they apply only when a class is given"
                )
            return

        if not callable(self.retriever):
            raise TypeError(
                f"retriever must be a retriever class or a BaseRetriever instance (optionally wrapped in "
                f"ExternalRetrieverAdapter), got {type(self.retriever).__name__} {self.retriever!r}"
            )

        if isinstance(self.retriever, type) and not issubclass(self.retriever, TraversalBasedBaseRetriever):
            name = _retriever_name(self.retriever)
            raise TypeError(
                f"{name} cannot be built by the composite: a class must be a TraversalBasedBaseRetriever "
                f"subclass. Pass an instance wrapped in ExternalRetrieverAdapter({name}(...)) instead"
            )

        _check_reserved_kwargs(self.retriever, self.retriever_kwargs)
        _warn_unknown_kwargs(self.retriever, self.retriever_kwargs)

def _retriever_name(retriever) -> str:
    return getattr(retriever, '__name__', None) or type(retriever).__name__

def _check_reserved_kwargs(retriever, retriever_kwargs):
    clash = RESERVED_RETRIEVER_KWARGS & retriever_kwargs.keys()
    if clash:
        raise ValueError(
            f"retriever_kwargs for {_retriever_name(retriever)} must not set {sorted(clash)}: "
            'the composite sets these'
        )

def _warn_unknown_kwargs(retriever, retriever_kwargs):
    # Warning only: it never changes what is passed to the retriever
    try:
        known = set(ProcessorArgs().to_dict())
        for cls in retriever.__mro__:
            init = cls.__dict__.get('__init__')
            if init is None:
                continue
            params = inspect.signature(init).parameters.values()
            known.update(p.name for p in params if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY))
            if not any(p.kind == p.VAR_KEYWORD for p in params):
                break
        unknown = sorted(k for k in retriever_kwargs if k not in known)
    except Exception:
        return
    if unknown:
        logger.warning(
            f"retriever_kwargs {unknown} for {_retriever_name(retriever)} are not ProcessorArgs settings "
            'or named __init__ parameters, so they may have no effect'
        )

# Set by the composite, so retriever_kwargs may not set them (tenant-wrapped stores, filter_config with versioning, entity_contexts,
# processor_args: it would replace the composite's weight, reranker and enrich_query settings;
# formatting_processors: emptied on purpose, the composite formats the merged results once;
# max_search_results: the weighted limit, so the weight always scales the value passed on)
RESERVED_RETRIEVER_KWARGS = frozenset({
    'graph_store', 'vector_store', 'filter_config', 'entity_contexts', 'processor_args', 'formatting_processors',
    'max_search_results'
})

DEFAULT_TRAVERSAL_BASED_RETRIEVERS = [
    WeightedTraversalBasedRetriever(retriever=ChunkBasedSearch, weight=1.0), 
    WeightedTraversalBasedRetriever(retriever=EntityNetworkSearch, weight=1.0)
]

WeightedTraversalBasedRetrieverType = Union[WeightedTraversalBasedRetriever, BaseRetriever, Type[TraversalBasedBaseRetriever]]

class CompositeTraversalBasedRetriever(TraversalBasedBaseRetriever):
    """
    Handles composite traversal-based retrieval with decomposition of the query and a weight per sub-retriever.

    The weight scales the `max_search_results` value each sub-retriever class receives; 0 leaves the class out
    of the search when a limit is set.

    This class is a specialized retriever that integrates multiple weighted traversal-based retrievers.
    It allows for query decomposition into subqueries and combines the results from different retrieval
    strategies, providing a unified search result. It supports advanced configurations such as
    graph-based and vector-based retrieval integrations. The retrieval process leverages the
    functionality of `TraversalBasedBaseRetriever` while enabling dynamic interaction with sub-retrievers
    and query decomposition mechanisms.

    Attributes:
        query_decomposition (QueryDecomposition): Mechanism for decomposing queries into subqueries.
        weighted_retrievers (List[WeightedTraversalBasedRetrieverType]): A list of retrievers with
            associated weights. An entry may be a traversal-based class or an
            instance of any `BaseRetriever` (used as is; its nodes must hold SearchResult JSON). The
            toolkit does not tenant-scope or version an instance: wrap stores for the tenant before
            passing a traversal instance, and an `ExternalRetrieverAdapter` must scope itself.
    """
    def __init__(self, 
                 graph_store:GraphStore, 
                 vector_store:VectorStore,
                 retrievers:Optional[List[WeightedTraversalBasedRetrieverType]]=None,
                 query_decomposition:Optional[QueryDecomposition]=None,
                 filter_config:FilterConfig=None,
                 **kwargs):
        """
        Initializes an instance of a class that manages graph and vector stores, combines them
        with optional retrievers, a query decomposition mechanism, and a filter configuration.
        This class is designed to perform tasks involving traversal across a graph-like structure
        with weighted retrievers as well as facilitate query decomposition for enhanced search
        capabilities. Additional configurations can be set via keyword arguments.

        Args:
            graph_store: The storage mechanism for managing a graph-like data structure.
            vector_store: The storage mechanism for managing vectorized representations of the data.
            retrievers: A list of retrievers that work based on traversal in the graph, optionally
                given a weight (see `WeightedTraversalBasedRetriever`). Defaults to a predefined list
                of retrievers if not provided.
            query_decomposition: An optional query decomposition tool for breaking down complex
                queries into subqueries. Defaults to a new instance of `QueryDecomposition`
                initialized with `max_subqueries` value from `args` if not provided.
            filter_config: Configuration object for filtering results based on specific criteria.
            **kwargs: Additional keyword arguments to configure other settings or behavior.
        """
        super().__init__(
            graph_store=graph_store, 
            vector_store=vector_store,
            filter_config=filter_config,
            **kwargs
        )

        self.query_decomposition = query_decomposition or QueryDecomposition(self.args, max_subqueries=self.args.max_subqueries)

        retrievers = retrievers or DEFAULT_TRAVERSAL_BASED_RETRIEVERS

        self.weighted_retrievers:List[WeightedTraversalBasedRetrieverType] = [
            r if isinstance(r, WeightedTraversalBasedRetriever) else WeightedTraversalBasedRetriever(retriever=r, weight=1.0)
            for r in retrievers
        ]

    def get_start_node_ids(self, query_bundle: QueryBundle) -> List[str]:
        """
        Gets the starting node IDs for a given query.

        This function computes and returns the initial set of node
        identifiers that are relevant for the input query. The
        computation is based on the query details encapsulated
        within the `QueryBundle` object.

        Args:
            query_bundle: Contains the details of the query against
                which the starting node IDs are to be determined.

        Returns:
            List[str]: A list of node IDs representing the starting
            points for the query.
        """
        return []
    
    def _get_search_results_for_query(self, query_bundle: QueryBundle) -> SearchResultCollection:
        """
        Generates a collection of search results based on a given query bundle, utilizing
        various retrievers and employing weighted retriever configurations to process the
        query. This method coordinates multiple stages, including entity extraction,
        retriever configuration, and parallel query execution, to aggregate and return
        relevant search results and associated entities.

        Args:
            query_bundle (QueryBundle): The input query bundle containing the query to
                process, along with any additional contextual parameters required during
                retrieval.

        Returns:
            SearchResultCollection: A collection of search results along with the entities
            extracted from the query input. The results include relevant search matches
            processed by the configured retrievers.
        """
        retrievers = []

        for wr in self.weighted_retrievers:
            
            if not isinstance(wr, WeightedTraversalBasedRetriever):
                wr = WeightedTraversalBasedRetriever(retriever=wr, weight=1.0)
            
            sub_args = self.args.to_dict()

            if self.args.max_search_results is not None:  # None means no cap, so the weight has nothing to scale
                sub_args['max_search_results'] = math.ceil(self.args.max_search_results * wr.weight)
            sub_args['reranker'] = 'tfidf'
            sub_args['enrich_query'] = False

            if not isinstance(wr.retriever, BaseRetriever) and sub_args.get('max_search_results') == 0:
                # Sub-retrievers are built without formatting processors, so nothing would apply the limit of 0
                continue

            if not isinstance(wr.retriever, BaseRetriever):
                # The field is mutable, so check again just before the kwargs are merged
                _check_reserved_kwargs(wr.retriever, wr.retriever_kwargs)

            retriever = (wr.retriever if isinstance(wr.retriever, BaseRetriever) 
                         else wr.retriever(
                            self.graph_store, 
                            self.vector_store,
                            entity_contexts=self.entity_contexts,
                            filter_config=self.filter_config,
                            **{
                                # No processing - just raw results
                                'formatting_processors': [],
                                **sub_args,
                                **wr.retriever_kwargs
                            }
                        ))

            retrievers.append(retriever)

        search_results = []

        with concurrent.futures.ThreadPoolExecutor(max_workers=self.args.num_workers) as executor:
            scored_node_batches: Iterator[List[NodeWithScore]] = executor.map(
                lambda r, query: r.retrieve(query),
                retrievers,
                repeat(query_bundle)
            )
            # executor.map keeps input order, so batch i belongs to retrievers[i]
            search_results = [
                # an item that is not a NodeWithScore is validated as the node itself, so the error names its type
                validate_search_result_node(getattr(scored_node, 'node', scored_node), _retriever_name(retriever), index, require_source_object=True)
                for retriever, batch in zip(retrievers, scored_node_batches)
                for index, scored_node in enumerate(batch)
            ]
        
        return SearchResultCollection(results=search_results, entity_contexts=self.entity_contexts)
            
    
    def do_graph_search(self, query_bundle: QueryBundle, start_node_ids:List[str]) -> SearchResultCollection:
        """
        Performs a graph search based on the provided query and starting nodes. The function involves
        decomposing queries into subqueries if required and parallel processing those subqueries. The
        search results and entities are aggregated and returned as a single collection.

        Args:
            query_bundle (QueryBundle): The query to execute in the graph search.
            start_node_ids (List[str]): A list of IDs representing the starting nodes for the search.

        Returns:
            SearchResultCollection: An object containing the aggregated search results and entities.
        """
        

        subqueries = (self.query_decomposition.decompose_query(query_bundle) 
            if self.args.derive_subqueries 
            else [query_bundle]
        )

        with concurrent.futures.ThreadPoolExecutor(max_workers=len(subqueries)) as p:
            task_results = list(p.map(self._get_search_results_for_query, subqueries))

        search_results = SearchResultCollection(entity_contexts=self.entity_contexts)

        for task_result in task_results:
            for search_result in task_result.results:
                search_results.add_search_result(search_result) 
            
        
        return search_results
        