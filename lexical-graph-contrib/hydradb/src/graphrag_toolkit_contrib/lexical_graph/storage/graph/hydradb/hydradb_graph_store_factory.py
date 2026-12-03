# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging

from graphrag_toolkit.lexical_graph.storage.graph import GraphStore, GraphStoreFactoryMethod, get_log_formatting

from .hydradb_graph_store import HydraDBGraphStore, connection_from_url

logger = logging.getLogger(__name__)


class HydraDBGraphStoreFactory(GraphStoreFactoryMethod):
    """Open a HydraDB store for `hydradb://` URLs. Anything else returns None."""

    graph_store_type = 'hydradb'

    def try_create(self, graph_info: str, **kwargs) -> GraphStore:
        if kwargs.get('graph_store_type') not in (None, self.graph_store_type):
            return None
        connection = connection_from_url(graph_info, **kwargs)
        if connection is None:
            return None
        logger.debug(f'Opening HydraDB graph [endpoint: {connection["endpoint_url"]}]')
        log_formatting = get_log_formatting(kwargs)
        # connection_from_url already consumed username, password, and database.
        for key in ('username', 'password', 'database', 'graph_store_type'):
            kwargs.pop(key, None)
        return HydraDBGraphStore(
            log_formatting=log_formatting,
            **connection,
            **kwargs,
        )
