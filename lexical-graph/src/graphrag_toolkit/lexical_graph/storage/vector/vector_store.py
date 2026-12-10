# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import threading
from typing import Dict, Optional, List, Tuple

from graphrag_toolkit.lexical_graph.storage.constants import ALL_EMBEDDING_INDEXES
from graphrag_toolkit.lexical_graph.storage.vector.vector_index import VectorIndex
from graphrag_toolkit.lexical_graph.storage.vector.dummy_vector_index import DummyVectorIndex

from llama_index.core.bridge.pydantic import BaseModel, Field, PrivateAttr

logger = logging.getLogger(__name__)

# One lock for all derived-index caches; copies are cheap and built rarely, so contention is negligible.
# A module-level lock (not a store field) keeps stores picklable.
_derived_index_lock = threading.Lock()

class VectorStore(BaseModel):
    """
    Represents a storage for managing and retrieving vector indexes.

    The `VectorStore` class is responsible for maintaining a collection of vector
    indexes. It supports functionalities such as retrieving specific indexes and
    accessing all stored indexes. This class is designed to handle operations
    related to vector index management seamlessly.

    Attributes:
        indexes (Optional[Dict[str, VectorIndex]]): A dictionary where the keys are
            index names and the values are corresponding `VectorIndex` objects. It
            stores all vector indexes available in this class instance. Defaults to
            an empty dictionary.
    """
    indexes:Optional[Dict[str, VectorIndex]] = Field(description='Vector indexes', default_factory=dict)
    _derived_indexes:Dict[Tuple, Tuple[VectorIndex, VectorIndex]] = PrivateAttr(default_factory=dict)

    def __enter__(self):
        logger.debug(f'Entering {type(self).__name__}')
        return self
    
    def __exit__(self, exception_type, exception_value, traceback):
        logger.debug(f'Exiting {type(self).__name__}')
        return False

    def get_index(self, index_name):
        """
        Retrieves the vector index associated with the given index name. If the specified index
        name is not recognized or has not been registered in the indexes dictionary, it returns
        a dummy index instead. The method ensures that only valid index names are processed and
        handled appropriately.

        Args:
            index_name: The name of the index to retrieve. Must be an entry from the
                global `ALL_EMBEDDING_INDEXES` list.

        Returns:
            Union[VectorIndex, DummyVectorIndex]: The corresponding vector index if the name is
            found in the `indexes` dictionary; otherwise, a dummy vector index configured with
            the specified `index_name`.

        Raises:
            ValueError: If the provided `index_name` is not one of the allowed entries listed in
                `ALL_EMBEDDING_INDEXES`.
        """
        if index_name not in ALL_EMBEDDING_INDEXES:
            raise ValueError(f'Invalid index name ({index_name}): must be one of {ALL_EMBEDDING_INDEXES}')
        if index_name not in self.indexes:
            logger.debug(f"Returning dummy index for '{index_name}'")
            return DummyVectorIndex(index_name=index_name)
        return self.indexes[index_name]

    def all_indexes(self) -> List[VectorIndex]:
        """
        Returns a list of all vector indexes stored in the object.

        The method retrieves all vector indexes from the internal storage and
        returns them as a list.

        Returns:
            List[VectorIndex]: A list containing all vector indexes present in the
                internal storage.
        """
        return list(self.indexes.values())

    def _derived_index(self, source:VectorIndex, **update) -> VectorIndex:
        """
        Returns a copy of `source` with `update` applied, so a wrapper never changes
        an index object that other wrappers share.

        The copy is cached on the innermost store of any wrapper chain, keyed by the
        source's underlying index name and the update values. Every wrapper over the
        same store (for example the engines that each wrap one shared store for a
        tenant and make it read-only) therefore gets the same copy and shares its lazily
        created client. A new copy is made only when the inner store hands out a different
        index object.

        Limit: a copy made before the original index builds its own client does not share
        that later client, so read-only copies first and the original afterwards means two
        clients. The original object is never changed through a copy.

        shortcut: the copy's lazily built client is not locked (as on the original index);
        threads that first use the same copy at the same moment can each build one.
        """
        owner = self
        while isinstance(getattr(owner, 'inner', None), VectorStore):
            owner = owner.inner
        key = (source.underlying_index_name(), tuple(sorted((k, repr(v)) for k, v in update.items())))
        with _derived_index_lock:
            cached = owner._derived_indexes.get(key)
            if cached is None or cached[0] is not source:
                cached = (source, source.copy_with(**update))
                owner._derived_indexes[key] = cached
        return cached[1]
