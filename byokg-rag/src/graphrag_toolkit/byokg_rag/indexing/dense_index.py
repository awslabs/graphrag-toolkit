# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from .index import Index
from .embedding import Embedding
import faiss
import numpy as np


class DenseIndex(Index):
    """
    Abstract base class for dense indexes using embeddings.

    This class extends the Index base class to support dense vector-based
    indexing and retrieval using embeddings.
    """

    def __init__(self, embedding: Embedding = None):
        """
        Initialize the DenseIndex.

        Args:
            embedding: An Embedding object for generating vector embeddings
        """
        if embedding is None:
            from ..config import ByoKGConfig
            embedding = ByoKGConfig.to_embedding()
        self.embedding = embedding


class LocalFaissDenseIndex(DenseIndex):
    """
    A local dense text embedding index using FAISS.

    This class provides efficient similarity search using FAISS library
    with support for different distance metrics.
    """

    def __init__(self, embedding: Embedding = None, distance_type="l2", embedding_dim=-1):
        """
        Initialize the LocalFaissDenseIndex.

        Args:
            embedding: An Embedding object that can embed text inputs (queries and docs) individually and in batch
            distance_type: Distance type for FAISS index, one of ["l2", "cosine", "inner_product"]
            embedding_dim: Dimension of embedding vector to save in the index
        """
        assert embedding_dim > 0, "Embedding dimension size must be passed"
        self.distance_type = distance_type
        if distance_type == "cosine" or distance_type == "inner_product":
            self.faiss_index = faiss.IndexFlatIP(embedding_dim)
        else:
            self.faiss_index = faiss.IndexFlatL2(embedding_dim)
        self.reset()

        super().__init__(embedding)

    def reset(self):
        self.faiss_index.reset()
        self.doc_store = []
        self.doc_ids = []
        # mapping from doc_id to index in doc_store
        self.id2idx = {}

    def _normalize(self, embs):
        """For cosine, scale embeddings to unit length so the inner product FAISS computes is the cosine."""
        if self.distance_type == "cosine":
            faiss.normalize_L2(embs)
        return embs

    def query(self, input, topk=1, id_selector=None):
        """
        match a query to items in the index and return the topk results

        :param input: str the query to match
        :param topk: number of items to return
        :param id_selector: a list of ids to retrieve the topk from i.e an allowlist
        :return:
        """

        query_emb = np.array(self.embedding.embed(input), dtype=np.float32).reshape(1, -1)
        query_emb = self._normalize(query_emb)

        if id_selector is None:
            D, I = self.faiss_index.search(query_emb, topk)
        else:
            # Specific IDs to include in the search
            allowed_ids = [self.id2idx[_id] for _id in id_selector]
            sel = faiss.IDSelectorBatch(allowed_ids)
            D, I = self.faiss_index.search(query_emb, topk, params=faiss.SearchParameters(sel=sel))
        # FAISS pads rows with -1 when fewer than topk vectors can be returned.
        return {'hits': [{'document_id': self.doc_ids[match_idx],
                          'document': self.doc_store[match_idx],
                          'match_score': match_distance}
                         for match_idx, match_distance in zip(I[0], D[0]) if match_idx != -1]}

    def match(self, inputs, topk=1, id_selector=None):
        """
        match entity inputs to vocab index

        :param input: list(str) of entities per query to match
        :param topk: number of items to return
        :param id_selector: a list of ids to retrieve the topk from i.e an allowlist
        :return:
        """
        if id_selector is not None:
            raise NotImplementedError(f"id_selector not implemented for {self.__class__.__name__}")

        query_emb = np.array(self.embedding.batch_embed(inputs), dtype=np.float32).reshape(len(inputs), -1)
        query_emb = self._normalize(query_emb)

        D, I = self.faiss_index.search(query_emb, topk)

        return {'hits': [{'document_id': self.doc_ids[match_idx],
                          'document': self.doc_store[match_idx],
                          'match_score': match_distance}
                         for idx in range(len(inputs)) for match_idx, match_distance in zip(I[idx], D[idx])
                         if match_idx != -1]}

    def add(self, documents, embeddings=None):
        """
        add documents to the index

        :param documents: list of documents to add

        """
        start_id = len(self.doc_ids)
        doc_ids = [f"doc{i}" for i in range(start_id, start_id + len(documents))]
        return self.add_with_ids(doc_ids, documents, embeddings)

    def add_with_ids(self, ids, documents, embeddings=None):
        """
        Add documents with their given ids to the index.

        Does not support update when the same id is used.

        NOTE: Currently does not check if id already exists.
        TODO: Check if id already exists and throw error.
        TODO: Potentially support upserts and deletes.

        Args:
            ids: List of ids for each document
            documents: List of document text to add
            embeddings: Optional pre-computed embeddings as numpy array

        Returns:
            None
        """
        if isinstance(embeddings, np.ndarray):
            doc_embs = embeddings.astype(np.float32, order="C")
        else:
            doc_embs = np.array(self.embedding.batch_embed(documents), dtype=np.float32)
        self.doc_store.extend(documents)
        self.doc_ids.extend(ids)
        for _id in ids:
            self.id2idx[_id] = len(self.id2idx)
        self.faiss_index.add(self._normalize(doc_embs))
