# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import datetime
import json
import logging
import re
import threading
import time
from typing import Any, Optional, Tuple
from urllib.parse import urlparse

from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import NoCredentialsError
from llama_index.core.bridge.pydantic import PrivateAttr

from graphrag_toolkit.lexical_graph import GraphRAGConfig
from graphrag_toolkit.lexical_graph.storage.graph.neptune_graph_stores import (
    NEPTUNE_DATABASE_BOLT,
    NeptuneDatabaseClient,
    create_config,
)

__all__ = ['NEPTUNE_DATABASE_BOLT', 'NeptuneDatabaseBoltClient', 'UnsupportedBoltValue', 'is_write_query', 'neptune_bolt_auth', 'to_https_value']

logger = logging.getLogger(__name__)

NEO4J_INSTALL_HINT = "neo4j package not found, install with 'pip install \"neo4j>=6.4,<7\"'"

# SigV4 signatures are valid for 5 minutes. Neptune's Bolt endpoint does not support
# re-authentication and the driver reopens its connections with a new token at expiry.
AUTH_LIFETIME_SECONDS = 240

# A write word not preceded by a letter or underscore. A digit may precede it, as in `LIMIT 1SET`.
_WRITE_CLAUSE = re.compile(r'(?<![^\W\d])(?:CREATE|MERGE|SET|DELETE|REMOVE|CALL)\b', re.IGNORECASE)

_PLAIN_TYPES = (str, int, float, bool, type(None))

# Module level because a lock on the model would break pickling.
_DRIVER_LOCK = threading.Lock()


class UnsupportedBoltValue(Exception):
    """Raised for a Bolt result value that has no equivalent in the HTTPS result."""


def _import_neo4j():
    try:
        import neo4j
        import neo4j.auth_management
        import neo4j.exceptions
        import neo4j.time
    except ImportError as e:
        raise ImportError(NEO4J_INSTALL_HINT) from e
    return neo4j


def is_write_query(cypher: str) -> bool:
    """Returns True when the query contains a write clause anywhere in its text.

    A write word in a string literal, comment, property name or map key also counts, which sends that read over HTTPS.
    """
    return _WRITE_CLAUSE.search(cypher) is not None


def to_https_value(value: Any) -> Any:
    """Converts a Bolt result value to the value the HTTPS endpoint returns.

    A neo4j DateTime becomes an ISO string in UTC; one without a time zone is read as UTC. Any value
    other than a JSON scalar, list, map or DateTime raises UnsupportedBoltValue.
    """
    if isinstance(value, _PLAIN_TYPES):
        return value
    if isinstance(value, dict):
        return {k: to_https_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_https_value(v) for v in value]
    if isinstance(value, _import_neo4j().time.DateTime):
        native = value.to_native()
        if native.tzinfo is None:
            native = native.replace(tzinfo=datetime.timezone.utc)
        native = native.astimezone(datetime.timezone.utc)
        return native.strftime('%Y-%m-%dT%H:%M:%S.') + f'{native.microsecond // 1000:03d}Z'
    raise UnsupportedBoltValue(type(value).__name__)


def neptune_bolt_auth(credentials, region: str, url: str):
    """Builds the Bolt auth token for a Neptune cluster with IAM auth, in the format the Neptune user guide gives."""
    neo4j = _import_neo4j()
    request = AWSRequest(method='GET', url=url + '/opencypher')
    request.headers.add_header('Host', urlparse(url).netloc)
    SigV4Auth(credentials, 'neptune-db', region).add_auth(request)
    auth_obj = {hdr: request.headers[hdr] for hdr in ['Authorization', 'X-Amz-Date', 'X-Amz-Security-Token', 'Host']}
    auth_obj['HttpMethod'] = request.method
    return neo4j.Auth('basic', 'username', json.dumps(auth_obj), 'realm')


class NeptuneDatabaseBoltClient(NeptuneDatabaseClient):
    """Neptune Database client that runs reads over Bolt and writes over HTTPS.

    Any query with a write clause goes through the HTTPS client. A read whose result holds a node,
    relationship, path or another value with no HTTPS equivalent is rerun over HTTPS. Neptune reports
    query errors over Bolt as DatabaseError, which is retried.
    """
    bolt_url: str
    _driver: Optional[Any] = PrivateAttr(default=None)

    def model_post_init(self, context: Any, /) -> None:
        super().model_post_init(context)
        _import_neo4j()

    def __getstate__(self):
        state = super().__getstate__()
        state['__pydantic_private__'] = {**state['__pydantic_private__'], '_driver': None}
        return state

    def __exit__(self, exception_type, exception_value, traceback):
        if self._driver is not None:
            self._driver.close()
            self._driver = None
        return super().__exit__(exception_type, exception_value, traceback)

    @property
    def driver(self):
        if self._driver is None:
            with _DRIVER_LOCK:
                if self._driver is None:
                    neo4j = _import_neo4j()
                    config = create_config(self.config)
                    self._driver = neo4j.GraphDatabase.driver(
                        self.bolt_url,
                        auth=neo4j.auth_management.AuthManagers.bearer(self._new_auth),
                        encrypted=True,
                        max_connection_pool_size=config.max_pool_connections,
                        connection_timeout=config.connect_timeout,
                        user_agent=config.user_agent_appid,
                    )
        return self._driver

    def _new_auth(self):
        neo4j = _import_neo4j()
        session = GraphRAGConfig.session
        credentials = session.get_credentials()
        if credentials is None:
            raise NoCredentialsError()
        auth = neptune_bolt_auth(credentials.get_frozen_credentials(), session.region_name, self.bolt_url)
        return neo4j.auth_management.ExpiringAuth(auth, expires_at=time.time() + AUTH_LIFETIME_SECONDS)

    def unretriable_exception_types(self) -> Tuple:
        neo4j = _import_neo4j()
        return super().unretriable_exception_types() + (neo4j.exceptions.ClientError,)

    def _run_query(self, cypher, query, parameters):
        if is_write_query(cypher):
            return super()._run_query(cypher, query, parameters)

        with self.driver.session() as session:
            rows = [dict(record.items()) for record in session.run(query, parameters)]

        try:
            return [to_https_value(row) for row in rows]
        except UnsupportedBoltValue as e:
            logger.debug(f'Bolt result holds a {e}, rerunning over HTTPS')
            return super()._run_query(cypher, query, parameters)
