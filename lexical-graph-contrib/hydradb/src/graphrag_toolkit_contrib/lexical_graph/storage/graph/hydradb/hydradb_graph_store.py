# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""HydraDB graph store for the lexical graph.

HydraDB keeps the graph in object storage and answers Bolt with a subset of
openCypher. This store does not send the toolkit's own Cypher. Indexing and
retrieval pass a GraphQueryOperation, and that operation is run as statements
the subset accepts. init() does not create indexes: HydraDB has none.

The Bolt password is the HydraDB bearer token. The Bolt database name is the
graph id, `default` on a local node. Any non-empty username is accepted.
"""

import logging
import time
import uuid
from typing import Any, Dict, List, Optional
from urllib.parse import unquote, urlparse

from llama_index.core.bridge.pydantic import PrivateAttr, SecretStr

from graphrag_toolkit.lexical_graph.storage.graph import GraphQueryOperation, GraphStore, NodeId, format_id
from graphrag_toolkit.lexical_graph.tenant_id import TenantId, to_tenant_id

from .hydradb_ids import hash_key
from .hydradb_operations import execute
from .hydradb_session import HydraSession

logger = logging.getLogger(__name__)

# hydradb:// is not one of the Neo4j driver's schemes, so the factory can tell
# the two stores apart. The scheme is rewritten to Bolt before the driver sees it.
SCHEME_TO_BOLT = {
    'hydradb': 'bolt',
    'hydradb+s': 'bolt+s',
    'hydradb+ssc': 'bolt+ssc',
}


class HydraDBGraphStore(GraphStore):
    """Lexical-graph store backed by a HydraDB graph reached over Bolt."""

    endpoint_url: str
    database: str = 'default'
    username: str = 'neo4j'
    password: SecretStr

    _driver: Optional[Any] = PrivateAttr(default=None)
    _id_cache: Dict[str, int] = PrivateAttr(default_factory=dict)
    _hash_fn: Any = PrivateAttr(default=None)

    def __init__(self,
                 endpoint_url: str,
                 database: str = 'default',
                 username: str = 'neo4j',
                 password: str = None,
                 **kwargs) -> None:
        if not password:
            raise ValueError('HydraDB requires a bearer token as the password')
        if not database or not _is_graph_id(database):
            raise ValueError('HydraDB graph id must be a non-empty alphanumeric name')
        super().__init__(
            endpoint_url=endpoint_url,
            database=database,
            username=username or 'neo4j',
            password=password,
            **kwargs,
        )
        self._hash_fn = hash_key

    def __getstate__(self):
        self._driver = None
        return super().__getstate__()

    def __exit__(self, exception_type, exception_value, traceback):
        self.close()
        return super().__exit__(exception_type, exception_value, traceback)

    def close(self) -> None:
        if self._driver is not None:
            self._driver.close()
            self._driver = None

    def node_id(self, id_name: str) -> NodeId:
        return format_id(id_name)

    def init(self, graph_store=None):
        """HydraDB has no schema indexes. Nothing is sent."""
        return None

    def unretriable_exception_types(self):
        try:
            from neo4j.exceptions import CypherSyntaxError
        except ImportError:
            return (NotImplementedError, ValueError)
        return (CypherSyntaxError, NotImplementedError, ValueError)

    @property
    def driver(self):
        if self._driver is None:
            try:
                from neo4j import GraphDatabase
            except ImportError as exc:
                raise ImportError(
                    "neo4j package not found, install with 'pip install neo4j'"
                ) from exc
            self._driver = GraphDatabase.driver(
                self.endpoint_url,
                auth=(self.username, self.password.get_secret_value()),
                connection_timeout=10.0,
            )
        return self._driver

    def _run(self, cypher: str, parameters: Optional[dict] = None) -> List[dict]:
        """Run one auto-commit statement. Do not use driver.execute_query."""
        parameters = parameters or {}
        with self.driver.session(database=self.database) as session:
            result = session.run(cypher, parameters)
            rows = [record.data() for record in result]
            result.consume()
        return rows

    def _session_for(self, tenant_id) -> HydraSession:
        tenant = self.tenant_id if tenant_id is None else to_tenant_id(tenant_id)
        if not isinstance(tenant, TenantId):
            tenant = to_tenant_id(tenant)
        return HydraSession(self._run, tenant, self._id_cache, self._hash_fn or hash_key)

    def _execute_query(self, cypher: str, parameters: Optional[dict] = None, correlation_id=None) -> List[Any]:
        """Run a statement as written.

        Callers that pass a GraphQueryOperation do not get here. A statement
        outside HydraDB's subset fails at the server instead of returning an
        empty result.
        """
        parameters = parameters or {}
        query_id = uuid.uuid4().hex[:5]
        log_entry = self.log_formatting.format_log_entry(
            self._logging_prefix(query_id, correlation_id), cypher, parameters,
        )
        logger.debug(
            f'[{log_entry.query_ref}] Query: [query: {log_entry.query}, parameters: {log_entry.parameters}]'
        )
        start = time.time()
        results = self._run(cypher, parameters)
        if logger.isEnabledFor(logging.DEBUG):
            elapsed = int((time.time() - start) * 1000)
            logger.debug(f'[{log_entry.query_ref}] {elapsed}ms -> {len(results)} row(s)')
        return results

    def _execute_operation(self,
                           operation: GraphQueryOperation,
                           query: str,
                           parameters: Dict[str, Any],
                           correlation_id=None,
                           **kwargs) -> List[Any]:
        del query
        parameters = parameters or {}
        query_id = uuid.uuid4().hex[:5]
        log_entry = self.log_formatting.format_log_entry(
            self._logging_prefix(query_id, correlation_id), operation.value, parameters,
        )
        logger.debug(
            f'[{log_entry.query_ref}] Operation: [{operation.value}, parameters: {log_entry.parameters}]'
        )
        start = time.time()
        results = execute(operation, self._session_for(kwargs.get('tenant_id')), parameters)
        if logger.isEnabledFor(logging.DEBUG):
            elapsed = int((time.time() - start) * 1000)
            logger.debug(f'[{log_entry.query_ref}] {elapsed}ms -> {len(results)} row(s)')
        return results


def connection_from_url(graph_info: str, **kwargs):
    """Parse a hydradb URL into the Bolt endpoint, graph id, and token.

    `hydradb://host:7687/graph` becomes `bolt://host:7687` with database
    `graph`. `hydradb+s` and `hydradb+ssc` map to the TLS Bolt schemes. The
    userinfo password is the bearer token. Returns None when the scheme is
    not a HydraDB scheme.
    """
    if not graph_info or not isinstance(graph_info, str):
        return None
    parsed = urlparse(graph_info)
    bolt_scheme = SCHEME_TO_BOLT.get(parsed.scheme)
    if not bolt_scheme:
        return None
    host = parsed.hostname
    port = parsed.port
    if not host or not port:
        raise ValueError('HydraDB URL must include a host and port, for example hydradb://localhost:7687')
    database = parsed.path[1:] if parsed.path and parsed.path != '/' else None
    database = database or kwargs.get('database') or 'default'
    username = parsed.username or kwargs.get('username') or 'neo4j'
    if parsed.password is not None:
        password = unquote(parsed.password)
    else:
        password = kwargs.get('password')
    endpoint = f'{bolt_scheme}://{host}:{port}'
    return {
        'endpoint_url': endpoint,
        'database': database,
        'username': username,
        'password': password,
    }


def _is_graph_id(value: str) -> bool:
    return bool(value) and all(char.isalnum() or char in ('-', '_') for char in value)
