# graphrag-toolkit-lexical-graph-hydradb

HydraDB graph store for the AWS GraphRAG Toolkit lexical graph.

Lexical-graph can keep its graph in Amazon Neptune, Neo4j, FalkorDB, or a SPARQL endpoint. This package adds [HydraDB](https://github.com/hydra-db/hydradb) as another graph store. HydraDB keeps the graph in S3-compatible object storage and speaks Bolt. Vectors stay in whatever vector store lexical-graph is already using. HydraDB is only the graph.

HydraDB 0.5.0 speaks Bolt and a subset of openCypher. It is not a Neptune stand-in. The package does not send lexical-graph's own Cypher. Indexing and retrieval name a `GraphQueryOperation`, and the store runs a statement that subset accepts.

## Install

Install lexical-graph, then this package:

```bash
pip install graphrag-toolkit-lexical-graph
pip install https://github.com/awslabs/graphrag-toolkit/archive/refs/heads/main.zip#subdirectory=lexical-graph-contrib/hydradb
```

The only extra dependency is the Neo4j Python driver, which talks to HydraDB over Bolt.

## Run HydraDB

The published image is `ghcr.io/hydra-db/hydradb`. This package was tested against `0.5.0`. A single plaintext node for local development, from the HydraDB README:

```bash
mkdir -p .hydradb/store
printf '%s\n' 'local-development-token-32-bytes' > .hydradb/auth-token
chmod 600 .hydradb/auth-token

docker run -d --name hydradb \
  -p 127.0.0.1:7687:7687 -p 127.0.0.1:8443:8443 -p 127.0.0.1:9090:9090 \
  -v "$PWD/.hydradb/store:/data" \
  -v "$PWD/.hydradb/auth-token:/run/secrets/auth-token:ro" \
  -e CLOUD_PROVIDER=local -e LOCAL_PATH=/data \
  -e GRAPH_NAMESPACE=default -e GRAPH_ID=default \
  -e GRAPH_CELL_ID=cell-0 -e GRAPH_CELLS=cell-0 -e GRAPH_NODE_ID=node-0 \
  -e GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:7687 \
  -e GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:7687 \
  -e GRAPH_AUTH_TOKEN_FILE=/run/secrets/auth-token -e GRAPH_ALLOW_PLAINTEXT=true \
  ghcr.io/hydra-db/hydradb:0.5.0

curl -fsS http://127.0.0.1:9090/readyz
```

On Linux the container runs as uid 10001. If it exits with `Permission denied`, `chown` the store directory and the token file to `10001:10001`. The token above is the local-development token published in the HydraDB README. Use a different token anywhere else, and do not leave Bolt in plaintext there.

Wait until `readyz` returns before connecting.

## Connection string

Register the factory once, then pass a `hydradb://` URL:

```python
from graphrag_toolkit.lexical_graph.storage import GraphStoreFactory
from graphrag_toolkit_contrib.lexical_graph.storage.graph.hydradb import HydraDBGraphStoreFactory

GraphStoreFactory.register(HydraDBGraphStoreFactory)

graph_store = GraphStoreFactory.for_graph_store(
    'hydradb://127.0.0.1:7687/default',
    username='neo4j',
    password='local-development-token-32-bytes',
)
```

`hydradb://` is not one of the Neo4j schemes (`bolt`, `neo4j`, and their TLS forms), so the factory will not hand this URL to the Neo4j store. The store rewrites it to `bolt://` before the driver connects. `hydradb+s://` and `hydradb+ssc://` map to `bolt+s://` and `bolt+ssc://`.

The path is the HydraDB graph id. It defaults to `default`, which is the graph a local node serves. The username can be any non-empty string. The password is the bearer token. You can also put both in the URL:

```text
hydradb://neo4j:local-development-token-32-bytes@127.0.0.1:7687/default
```

Percent-encode a token that contains `@`, `:`, or `/`.

`GraphStoreFactory.for_graph_store(..., graph_store_type='hydradb')` selects this factory by name. The URL still has to be a `hydradb://` URL.

`init()` does not send `CREATE INDEX`. HydraDB has no schema indexes, fulltext indexes, or vector indexes.

Tenant labels work the same way they do on Neo4j. Wrap the store with `MultiTenantGraphStore` and the label becomes `__Entity__acme__` for tenant `acme`.

## What is implemented

Every `GraphQueryOperation` used by indexing and retrieval has a handler: source, chunk, topic, statement, fact, and entity upserts and their links, entity types, the graph summary write, local-entity rewrites, source-id width and source-hash reads, and the retrieval reads (keyword entities, neighbours, chunk and topic search, statement and fact fetch). An operation without a handler raises `NotImplementedError` naming it. It does not return an empty result.

Calls that do not pass a `GraphQueryOperation` are sent as written. HydraDB rejects statements outside its subset, so those calls fail instead of looking like an empty graph. That includes the typed-property writes on entities (they are off unless `typed_properties` is set) and the graph-summary read used to render a schema prompt. The summary write itself goes through `UPDATE_GRAPH_SUMMARY` and is implemented.

## Limits in 0.5.0, and what the store does about them

These are the limits in HydraDB's openCypher subset (`cypher-compat.md` for v0.5.0), checked against `ghcr.io/hydra-db/hydradb:0.5.0`.

- Node ids are caller-supplied non-negative integers, and `id` is the upsert key. Each lexical-graph string id is stored under a stable 63-bit hash. The string is kept on the node as `lgId` (and as `sourceId`, `chunkId`, and the other id properties). If that integer is already used by a different string, the next integer is tried, up to 64 times, and then the write fails with a clear error.
- There are no indexes. `init()` is a no-op. Keyword lookup uses `=` or `STARTS WITH` on `search_str`. List filters that would have been `IN` are equality checks combined with `OR`, in chunks.
- Bolt transactions are rejected. The store uses `session.run`, which auto-commits. `driver.execute_query` is not used, because that call opens a transaction.
- A node with no edge in the same statement is written as `UNWIND $rows AS row MERGE (n {id: row.nodeId}) SET n:Label, ...`. Batches are split at 1024 rows, which is the server's admission limit.
- Edges are directed and have one relationship type. Re-running a plain `CREATE` inserts a second edge, so the store `MERGE`s on a stable relationship id. A second write of the same link does not add an edge.
- `WHERE` in the statements we send uses `=`, `<>`, and `STARTS WITH`, with `AND` and `OR`. The documented subset has no `IN`, `CONTAINS`, `ENDS WITH`, or `IS NULL`, and the store does not send those.
- `RETURN *`, arithmetic in `RETURN`, and `ON CREATE` / `ON MATCH` are not used. Properties are set with `SET`. Aggregates used here are `count(*)`.
- One statement per request.

String ids, relationship ids, and the `lgProps` JSON copy of node properties are bookkeeping. `lgProps` is how a read can return the properties that were written without a `RETURN *`.

## Tests

Unit tests do not need a server:

```bash
cd lexical-graph
PYTHONPATH=src python -m pytest -o addopts= -q \
  ../lexical-graph-contrib/hydradb/tests/test_hydradb_ids.py \
  ../lexical-graph-contrib/hydradb/tests/test_hydradb_graph_store.py
```

The integration tests need `HYDRADB_URL`. They are skipped when it is unset.

```bash
HYDRADB_URL='hydradb://neo4j:local-development-token-32-bytes@127.0.0.1:7687/default' \
  PYTHONPATH=src python -m pytest -o addopts= -q \
  ../lexical-graph-contrib/hydradb/tests/test_hydradb_live.py
```

The lexical-graph unit suite does not start HydraDB. With the contrib package installed, CI collects the offline tests above together with the lexical-graph and SPARQL tests.
