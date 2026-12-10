# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
from typing import List
from graphrag_toolkit.lexical_graph import TenantId
from graphrag_toolkit.lexical_graph.storage.vector import VectorStore, VectorIndex


class MultiTenantVectorStore(VectorStore):
    """Provides a multi-tenant wrapper for VectorStore.

    This class allows creating a wrapper around a `VectorStore` object to
    support multi-tenancy by associating a specific tenant ID with operations.
    It ensures that all indexes retrieved or processed are identified and
    associated with the correct tenant context.

    Attributes:
        inner (VectorStore): The underlying vector store being wrapped.
        tenant_id (TenantId): The tenant ID associated with the operations
            performed on the vector store.
    """
    @classmethod
    def wrap(cls, vector_store:VectorStore, tenant_id:TenantId):
        """
        Wraps the given vector_store in a MultiTenantVectorStore for the given tenant_id.

        A store that is already a MultiTenantVectorStore for the same tenant is returned
        as is. The default tenant is wrapped like any other tenant.

        Args:
            vector_store: The vector_store to wrap.
            tenant_id: The tenant the wrapper serves.

        Returns:
            The wrapped vector_store, or the vector_store itself if it already wraps
            the same tenant.

        Raises:
            ValueError: If the vector_store is already wrapped for a different tenant.
        """
        
        if isinstance(vector_store, MultiTenantVectorStore):
            if vector_store.tenant_id != tenant_id:
                raise ValueError(
                    f"Vector store is already wrapped for tenant '{vector_store.tenant_id}', cannot wrap it for tenant '{tenant_id}'"
                )
            return vector_store
        return MultiTenantVectorStore(inner=vector_store, tenant_id=tenant_id)

    inner:VectorStore
    tenant_id:TenantId

    def get_index(self, index_name):
        """
        Retrieves an index from the inner object and binds it to the tenant ID.

        The index is a copy of the inner store's index, so other tenants that share
        the inner store are not affected.

        Args:
            index_name: Name of the index to retrieve.

        Returns:
            A copy of the index with the tenant_id attribute set to the tenant ID.
        """
        index = self.inner.get_index(index_name=index_name)
        # Cached on the innermost store, so every wrapper for this tenant shares one copy and one client
        return self._derived_index(index, tenant_id=self.tenant_id)
    
    def all_indexes(self) -> List[VectorIndex]:
        """
        Returns a list of all VectorIndex instances stored in the inner indexes.

        This method iterates through the keys of the `inner.indexes` dictionary and
        retrieves the corresponding VectorIndex object for each key.

        Returns:
            List[VectorIndex]: A list containing all VectorIndex objects within the
            inner indexes of the current instance.
        """
        return [self.get_index(i) for i in self.inner.indexes.keys()]
        