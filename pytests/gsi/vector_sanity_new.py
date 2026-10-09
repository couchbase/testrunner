"""vector_sanity_new.py: sparse / BQ / composite vector index sanity tests that run on both
on-prem and Capella (selected by -p capella_run=True) through the RunTarget seam.

All tests load the MSMARCOSiftEmbeddingProduct dataset with the magma DocLoader: it carries a
sparse vector (`sparse`) and a 128-dim dense SIFT vector (`embedding`) per doc, so one load
serves the sparse, BQ and composite tests.
"""
import random
import re
import time

import requests

from couchbase_helper.documentgenerator import SDKDataLoader
from lib.Cb_constants.CBServer import CbServer
from membase.api.rest_client import RestConnection
from table_view import TableView
from .base_gsi import BaseSecondaryIndexingTests

# TODO: remove the temporary DUALRUN-FLOW logging once all components have tested the dual-run flow.

JSON_TEMPLATE = "MSMARCOSiftEmbeddingProduct"
# The DocLoader parses the doc number from the text after the last "-" in the key.
KEY_PREFIX = "msmarco-"
KEY_SIZE = 20  # MSMARCOLoader default keySize: prefix + zero padding + doc number


def doc_key(doc_num):
    """Key the MSMARCO magma loader gives doc `doc_num` (e.g. msmarco-000000010000)."""
    return KEY_PREFIX + str(doc_num).zfill(KEY_SIZE - len(KEY_PREFIX))


class VectorSanityNew(BaseSecondaryIndexingTests):
    def setUp(self):
        # Capella: one cluster is shared by every test in the conf. testrunner runs suite_setUp
        # (deploys it, here via setUp) once, then each test reuses it (CbServer.capella_cluster_id
        # is set and skip_cluster_teardown=True keeps it), and suite_tearDown deletes it.
        super().setUp()
        self.rest = RestConnection(self.servers[0])
        if self.capella_run:
            # Capella: send every N1QL statement through the cluster connect string
            # (RunTarget), never a query node picked from the services map.
            # The recall ground truth fetches every doc's vector; the SDK's default 75s
            # query timeout is not enough, so give every statement a longer default.
            query_timeout = self.input.param("query_timeout", 1800)

            def run_query(*args, **kwargs):
                kwargs.setdefault("timeout", query_timeout)
                return self.target.run_query(*args, **kwargs)

            self.run_cbq_query = run_query
            self.n1ql_helper.run_cbq_query = run_query
            self.gsi_util_obj.run_query = run_query
        self.n1ql_server = self.target.query_node()
        self.create_primary_index = False
        self.json_template = JSON_TEMPLATE
        self.mutate = self.input.param("mutate", 1)
        self.scan_limit = self.input.param("scan_limit", 100)
        # Recall tuning (MB-71192): nlist = number of IVF centroids ("IVF<nlist>" in the index
        # description, default is num_docs/1000), scan_nprobes = centroids scanned per query,
        # topn_scan = topNScan passed in each bhive query (needs the rerank arg for dense; topn_rerank, default false).
        self._bhive_indexes = self.bhive_index
        self.nlist = self.input.param("nlist", None)
        # False keeps every generated index (INCLUDE / multi-scalar variants); True keeps one per type.
        self.scale_down_indexes = self.input.param("scale_down_indexes", True)
        self.topn_scan = self.input.param("topn_scan", None)
        self.topn_rerank = "true" if self.input.param("topn_rerank", False) else "false"
        self.recall_threshold = self.input.param("recall_threshold", 0.7)
        # Recall is averaged over this many query vectors per scan: one random vector is too noisy.
        self.recall_queries = self.input.param("recall_queries", 5)
        self.num_docs = self.num_of_docs_per_collection

    def tearDown(self):
        if self._testMethodName not in ['suite_tearDown', 'suite_setUp']:
            # The cluster is shared, so only the test bucket (and its indexes) is cleaned up here.
            try:
                self.cluster.bucket_delete(server=self.master, bucket=self.test_bucket)
            except Exception as err:
                self.log.warning(f"Could not delete {self.test_bucket} in tearDown: {err}")
            super().tearDown()

    def suite_setUp(self):
        pass

    def suite_tearDown(self):
        # Delete the shared Capella cluster, unless the user passed an existing cluster_id.
        if self.capella_run and not self.input.param("cluster_id", None) and hasattr(self, "cluster_id"):
            # The public /v3 and /v4 deletes return 404 for clusters created through the internal
            # (custom AMI) deploy API, so use the internal API (Capella user session) like the deploy does.
            api = self.capella_api
            resp = api.api.delete_cluster_internal(api.tenant_id, api.project_id, self.cluster_id)
            self.log.info(f"Internal delete of {self.cluster_id}: {resp.status_code} {resp.text[:200]}")
            resp.raise_for_status()
            CbServer.capella_cluster_id = None

    # ---------------------------------------------------------------- helpers
    def _load_data(self):
        """Create the bucket and load docs with the magma DocLoader (no cbbackupmgr restore)."""
        # TODO: restore-based datasets (Cars, AmazonSparse) would need the cbbackupmgr commands
        #  changed for Capella and are likely too slow; revisit after the first run.
        self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                        replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                        enable_replica_index=self.enable_replica_index,
                                                        eviction_policy=self.eviction_policy, lww=self.lww)
        self.cluster.create_standard_bucket(name=self.test_bucket, port=11222,
                                            bucket_params=self.bucket_params)
        self.buckets = self.rest.get_buckets()
        self.prepare_collection_for_indexing(num_scopes=self.num_scopes, num_collections=self.num_collections,
                                             num_of_docs_per_collection=self.num_docs,
                                             json_template=self.json_template, key_prefix=KEY_PREFIX)
        for namespace in self.namespaces:
            self._assert_doc_count(namespace)

    @staticmethod
    def _append_scan_args(query, func, extra_args):
        """Append extra_args to every `func(...)` call in query (parenthesis matched, so the nested
        query-vector brackets are safe)."""
        out, pos = [], 0
        while True:
            start = query.find(func + "(", pos)
            if start < 0:
                out.append(query[pos:])
                return "".join(out)
            depth, i = 0, start + len(func)
            while True:
                depth += query[i] == "("
                depth -= query[i] == ")"
                if depth == 0:
                    break
                i += 1
            out.append(query[pos:i] + extra_args + ")")
            pos = i + 1

    def _with_topn_scan(self, select_queries, is_sparse, bhive_index, rerank=None, topn=None):
        """Pass topNScan in the query. Dense: ANN_DISTANCE(vec, q, metric, nprobes, rerank, topNScan);
        sparse: SPARSE_VECTOR_DISTANCE(vec, q, nprobes, topNScan). topNScan only applies to bhive (Hyperscale)
        indexes."""
        if not (self.topn_scan and bhive_index):
            return select_queries
        rerank = self.topn_rerank if rerank is None else rerank
        topn = self.topn_scan if topn is None else topn
        if is_sparse:
            return [self._append_scan_args(q, "SPARSE_VECTOR_DISTANCE", f", {topn}")
                    for q in select_queries]
        return [self._append_scan_args(q, "ANN_DISTANCE", f", {rerank}, {topn}")
                for q in select_queries]

    def _create_indexes(self, namespace, is_sparse, bhive_index, similarity="L2_SQUARED", prefix="vsanity",
                        apply_topn=True, defer_build=False):
        """Create the index set for the namespace and wait for it. Returns (definitions, select, drop)."""
        self._bhive_indexes = bhive_index
        definitions = self.gsi_util_obj.get_index_definition_list(
            dataset=self.json_template, prefix=prefix, similarity=similarity,
            train_list=self.trainlist, scan_nprobes=self.scan_nprobes, limit=self.scan_limit,
            quantization_algo_description_vector=self.quantization_algo_description_vector,
            bhive_index=bhive_index, is_sparse=is_sparse, sparsejl_dim=self.sparsejl_dim,
            skip_primary=True, scale_down_indexes_count=self.scale_down_indexes)
        if self.nlist:
            for definition in definitions:
                if definition.description and definition.description.startswith("IVF"):
                    definition.description = f"IVF{self.nlist}" + definition.description[len("IVF"):]
        # Several indexes on one keyspace built concurrently hit "Build Already In Progress"; create them
        # deferred and build them with one statement instead.
        build_after = len(definitions) > 1 and not defer_build
        create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                 bhive_index=bhive_index,
                                                                 defer_build=defer_build or build_after)
        select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace,
                                                              limit=self.scan_limit)
        if apply_topn:
            select_queries = self._with_topn_scan(select_queries, is_sparse, bhive_index)
        drop_queries = self.gsi_util_obj.get_drop_index_list(definition_list=definitions, namespace=namespace)
        tasks = self.gsi_util_obj.async_create_indexes(create_queries=create_queries, database=namespace,
                                                       capella_run=self.capella_run, query_node=self.n1ql_server)
        for task in tasks:
            task.result()
        if build_after:
            self.run_cbq_query(query=self.gsi_util_obj.get_build_indexes_query(definition_list=definitions,
                                                                               namespace=namespace),
                               server=self.n1ql_server)
        if not defer_build:
            self.wait_until_indexes_online(timeout=3600)
        return definitions, select_queries, drop_queries

    def _validate_counts(self):
        """Standard GSI item-count validations (KV vs index, pending mutations, backstore/mainstore,
        replicas), plus the vector centroid check."""
        self.item_count_related_validations()
        self.validate_num_centroids_from_metadata()

    SPARSE_VEC_RE = re.compile(r"\[\[[\d,\s]+\]\s*,\s*\[[\d.,\s\-eE]+\]\]")
    DENSE_VEC_RE = re.compile(r"\[(?:-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?(?:,\s*)?)+\]")

    def _random_sift_vectors(self, count):
        """Random SIFT vectors from bigann_base.bvecs (4-byte dim + 128 bytes each), taken well past the
        records we load so a query is never an exact member of the indexed data."""
        path = "/mnt/nfsdata/bigann/bigann_base.bvecs"
        record = 4 + 128
        vectors = []
        with open(path, "rb") as f:
            for _ in range(count):
                f.seek(random.randint(1_000_000, 10_000_000) * record + 4)
                vectors.append([float(b) for b in f.read(128)])
        return vectors

    def _query_variants(self, query, is_sparse, count):
        """The query plus count-1 copies with another query vector swapped in (every occurrence)."""
        pattern = self.SPARSE_VEC_RE if is_sparse else self.DENSE_VEC_RE
        match = pattern.search(query)
        self.assertIsNotNone(match, f"no query vector found in {query[:200]}")
        if count <= 1:
            return [query]
        if is_sparse:
            vectors, _ = self.gsi_util_obj.get_random_sparse_vectors_from_jsonl(
                count=count - 1, dataset=self.json_template)
        else:
            vectors = self._random_sift_vectors(count - 1)
        return [query] + [query.replace(match.group(0), str(vec)) for vec in vectors]

    def _validate_scans(self, select_queries, is_sparse, similarity="L2_SQUARED", assert_threshold=True):
        """Run every vector scan and assert recall against brute-force / faiss ground truth.

        Composite indexes are only warned about, not failed, when recall is below the threshold."""
        metric = "SPARSE_VECTOR_DISTANCE" if is_sparse else "ANN_DISTANCE"
        stats = {}
        # The ground-truth (brute-force / faiss) queries scan the whole keyspace and need a primary
        # index. It is created only for the scans so the count validations see the vector indexes alone.
        primary_ddl = [(f"CREATE PRIMARY INDEX IF NOT EXISTS ON {ns}", f"DROP PRIMARY INDEX IF EXISTS ON {ns}")
                       for ns in self.namespaces]
        for create, _ in primary_ddl:
            self.run_cbq_query(query=create, server=self.n1ql_server)
        try:
            self.wait_until_indexes_online(timeout=600)
            for query in select_queries:
                if "DISTINCT" in query or metric not in query:
                    continue
                runs = []
                for variant in self._query_variants(query, is_sparse, self.recall_queries):
                    q, recall, accuracy = self.validate_scans_for_recall_and_accuracy(
                        select_query=variant, similarity="DOT" if is_sparse else similarity,
                        scan_consitency=True)
                    runs.append((recall, accuracy))
                recalls = [r for r, _ in runs]
                accuracies = [a for _, a in runs if a is not None]
                self.log.info(f"recall over {len(recalls)} query vectors: {[round(r, 2) for r in recalls]}")
                stats[q] = [sum(recalls) / len(recalls),
                            sum(accuracies) / len(accuracies) if accuracies else None,
                            min(recalls), max(recalls)]
        finally:
            for _, drop in primary_ddl:
                try:
                    self.run_cbq_query(query=drop, server=self.n1ql_server)
                except Exception as err:
                    self.log.warning(f"Could not drop the primary index: {err}")
        self.assertTrue(stats, f"no {metric} select queries were run")
        table = TableView(self.log.info)
        table.set_headers(['Query', 'Mean recall (%)', 'Min (%)', 'Max (%)', 'Accuracy (%)'])
        for q, (recall, accuracy, low, high) in stats.items():
            table.add_row([q[:120], f"{recall * 100:.1f}", f"{low * 100:.1f}", f"{high * 100:.1f}",
                           f"{accuracy * 100:.1f}" if accuracy is not None else 'N/A'])
        table.display(f"VECTOR SANITY recall summary ({metric}, threshold {self.recall_threshold * 100:.0f}%)")
        for q, (recall, *_) in stats.items():
            if not assert_threshold:
                break
            if not self._bhive_indexes:
                if recall < self.recall_threshold:
                    self.log.warning(f"composite recall {recall} below {self.recall_threshold} for query {q}")
                continue
            self.assertGreaterEqual(recall, self.recall_threshold,
                                    f"recall {recall} below {self.recall_threshold} for query {q}")
        return stats

    def _run_mutations(self, namespace):
        """Rotate vectors / bump the scalar `id` with the DocLoader update path.

        With mutate=N doc k takes `id = k + N` and the vectors of record (k + N) within the
        update range, so doc count is unchanged and the vector set is (almost) unchanged.
        """
        _, scope, collection = namespace.split(":")[-1].split(".")
        bucket = namespace.split(":")[-1].split(".")[0]
        gen_update = SDKDataLoader(num_ops=self.num_docs, percent_create=0, percent_update=100, percent_delete=0,
                                   workers=10, scope=scope, collection=collection,
                                   json_template=self.json_template, timeout=2000, op_type="update",
                                   mutate=self.mutate, ops_rate=10000, key_prefix=KEY_PREFIX,
                                   update_start=0, update_end=self.num_docs,
                                   username=self.username, password=self.password)
        task = self.cluster.async_load_gen_docs(self.master, bucket=bucket, generator=gen_update,
                                                timeout_secs=2000, use_magma_loader=True)
        task.result()
        self.log.info(f"Mutation (mutate={self.mutate}) completed for {namespace}")

    def _create_docs(self, namespace, start, end):
        """Create the doc range [start, end) with the magma DocLoader."""
        _, scope, collection = namespace.split(":")[-1].split(".")
        bucket = namespace.split(":")[-1].split(".")[0]
        gen = SDKDataLoader(num_ops=end - start, percent_create=100, percent_update=0, percent_delete=0,
                            workers=10, scope=scope, collection=collection, json_template=self.json_template,
                            timeout=2000, op_type="create", ops_rate=10000, key_prefix=KEY_PREFIX,
                            create_start=start, create_end=end, username=self.username, password=self.password)
        task = self.cluster.async_load_gen_docs(self.master, bucket=bucket, generator=gen,
                                                timeout_secs=2000, use_magma_loader=True)
        task.result()
        self.log.info(f"created docs [{start}, {end}) in {namespace}")

    def _delete_docs(self, namespace, start, end, batch=500):
        """Delete the doc range [start, end) with N1QL DELETE ... USE KEYS (no primary index needed).
        MSMARCOLoader has no delete path: a delete-only run does nothing."""
        keyspace = namespace.split(":")[-1]
        for first in range(start, end, batch):
            keys = [doc_key(n) for n in range(first, min(first + batch, end))]
            self.run_cbq_query(query=f"DELETE FROM {keyspace} USE KEYS {keys}", server=self.n1ql_server)
        self.log.info(f"deleted docs [{start}, {end}) in {namespace}")

    def _assert_doc_count(self, namespace, timeout=900, expected=None):
        """KV doc count of the test collection must reach num_docs.

        Counted with N1QL through a temporary primary index (the tests create none) so the count is
        per collection; bucket stats are bucket-wide and the stats/range API returned nothing on Capella.
        """
        expected = self.num_docs if expected is None else expected
        keyspace = namespace.split(":")[-1]
        self.run_cbq_query(query=f"CREATE PRIMARY INDEX IF NOT EXISTS ON {keyspace}", server=self.n1ql_server)
        try:
            self.wait_until_indexes_online(timeout=600)
            end_time = time.time() + timeout
            count = -1
            while time.time() < end_time:
                res = self.run_cbq_query(query=f"SELECT COUNT(*) AS cnt FROM {keyspace}",
                                         server=self.n1ql_server, scan_consistency="request_plus")
                count = res['results'][0]['cnt']
                if count == expected:
                    return
                self.sleep(10, f"waiting for {keyspace} items ({count}) to reach {expected}")
            self.assertEqual(count, expected, f"doc count in {keyspace} is not {expected}")
        finally:
            try:
                self.run_cbq_query(query=f"DROP PRIMARY INDEX IF EXISTS ON {keyspace}", server=self.n1ql_server)
            except Exception as err:
                self.log.warning(f"Could not drop the primary index on {keyspace}: {err}")

    def _assert_id_mutated(self, namespace, expected_offset):
        """The scalar `id` of a sampled doc must be (doc number + mutate)."""
        keyspace = namespace.split(":")[-1]
        doc_num = self.num_docs // 2
        key = doc_key(doc_num)
        res = self.run_cbq_query(query=f"SELECT id FROM {keyspace} USE KEYS '{key}'",
                                 server=self.n1ql_server, scan_consistency="request_plus")
        self.assertTrue(res['results'], f"doc {key} not found in {keyspace}")
        self.assertEqual(res['results'][0]['id'], doc_num + expected_offset,
                         f"id of {key} was not mutated by {expected_offset}")

    # ------------------------------------------------------------------ tests
    def test_sparse_vector_sanity(self):
        """Sparse (DOT) index build, count validation and brute-force recall. bhive_index selects the type."""
        self._load_data()
        for namespace in self.namespaces:
            _, select_queries, drop_queries = self._create_indexes(namespace, is_sparse=True,
                                                                   bhive_index=self.bhive_index)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=True)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_bq_vector_sanity(self):
        """Dense binary-quantized (RaBitQ) index build, count validation and recall."""
        # TODO: SIFT is 128-dim and BQ is meant for higher dimensions, so recall may come out lower
        #  than expected; revisit with a higher-dim dataset.
        self.assertIn("RaBitQ", self.quantization_algo_description_vector,
                      "test_bq_vector_sanity needs quantization_algo_description_vector=RaBitQ*")
        self._load_data()
        for namespace in self.namespaces:
            _, select_queries, drop_queries = self._create_indexes(namespace, is_sparse=False,
                                                                   bhive_index=self.bhive_index)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=False)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_composite_vector_scan_recall(self):
        """Small check: dense composite (non-bhive) vector index, scans and recall only."""
        self._load_data()
        for namespace in self.namespaces:
            _, select_queries, drop_queries = self._create_indexes(namespace, is_sparse=False, bhive_index=False)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=False)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_vector_mutations_after_build(self):
        """Build, mutate via the DocLoader update path, then re-validate counts, ids and recall.

        isSparse selects the sparse or the dense (BQ when quantization is RaBitQ*) index set.
        """
        is_sparse = self.isSparse
        self._load_data()
        for namespace in self.namespaces:
            _, select_queries, drop_queries = self._create_indexes(namespace, is_sparse=is_sparse,
                                                                   bhive_index=self.bhive_index)
            self._validate_counts()
            self._assert_doc_count(namespace)
            self._validate_scans(select_queries, is_sparse=is_sparse)

            self._run_mutations(namespace)
            self._validate_counts()
            self._assert_doc_count(namespace)
            self._assert_id_mutated(namespace, self.mutate)
            self._validate_scans(select_queries, is_sparse=is_sparse)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_bq_rerank_recall(self):
        """BQ bhive scans with rerank=false and rerank=true: reranking with the full vectors must not
        lower recall."""
        self.assertIn("RaBitQ", self.quantization_algo_description_vector,
                      "test_bq_rerank_recall needs quantization_algo_description_vector=RaBitQ*")
        self.assertTrue(self.bhive_index, "topNScan/rerank only apply to bhive indexes")
        self.topn_scan = self.topn_scan or 400
        self._load_data()
        for namespace in self.namespaces:
            _, raw_queries, drop_queries = self._create_indexes(namespace, is_sparse=False, bhive_index=True,
                                                                apply_topn=False)
            self._validate_counts()
            results = {}
            for rerank in ("false", "true"):
                queries = self._with_topn_scan(raw_queries, False, True, rerank=rerank)
                results[rerank] = list(self._validate_scans(queries, is_sparse=False,
                                                            assert_threshold=False).values())
            self.assertEqual(len(results["false"]), len(results["true"]), "different number of scans")
            for (no_rerank, *_), (with_rerank, *_) in zip(results["false"], results["true"]):
                self.log.info(f"BQ recall rerank=false {no_rerank:.2f} vs rerank=true {with_rerank:.2f}")
                self.assertGreaterEqual(with_rerank + 0.05, no_rerank,
                                        f"recall dropped with rerank: {no_rerank} -> {with_rerank}")
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_vector_inserts_deletes_after_build(self):
        """Build, delete 10% of the docs, then insert 10% new ones; counts and recall must follow."""
        is_sparse = self.isSparse
        self._load_data()
        deleted = self.num_docs // 10
        for namespace in self.namespaces:
            _, select_queries, drop_queries = self._create_indexes(namespace, is_sparse=is_sparse,
                                                                   bhive_index=self.bhive_index)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=is_sparse)

            self._delete_docs(namespace, 0, deleted)
            self._assert_doc_count(namespace, expected=self.num_docs - deleted)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=is_sparse)

            self._create_docs(namespace, self.num_docs, self.num_docs + deleted)
            self._assert_doc_count(namespace)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=is_sparse)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    @staticmethod
    def _set_sparse_nprobes(queries, nprobes):
        """Rewrite the nprobes argument that follows the sparse query vector (`[[...],[...]], <n>`)."""
        return [re.sub(r"(SPARSE_VECTOR_DISTANCE\([^()]*?\]\]\s*,\s*)\d+", rf"\g<1>{nprobes}", q)
                for q in queries]

    def _recalls(self, queries, is_sparse):
        return [recall for recall, *_ in self._validate_scans(queries, is_sparse=is_sparse,
                                                             assert_threshold=False).values()]

    def _assert_not_worse(self, low, high, what):
        self.assertEqual(len(low), len(high), "different number of scans")
        for before, after in zip(low, high):
            self.log.info(f"{what}: recall {before:.2f} -> {after:.2f}")
            self.assertGreaterEqual(after + 0.05, before, f"recall dropped when raising {what}: {before} -> {after}")

    def test_sparse_nprobes_sweep(self):
        """Raising scan_nprobes must not lower sparse recall."""
        self._load_data()
        for namespace in self.namespaces:
            _, raw_queries, drop_queries = self._create_indexes(namespace, is_sparse=True,
                                                                bhive_index=self.bhive_index, apply_topn=False)
            self._validate_counts()
            low = self._recalls(self._with_topn_scan(self._set_sparse_nprobes(raw_queries, 5), True,
                                                     self.bhive_index), True)
            high = self._recalls(self._with_topn_scan(self._set_sparse_nprobes(raw_queries, self.scan_nprobes),
                                                      True, self.bhive_index), True)
            self._assert_not_worse(low, high, "scan_nprobes (5 -> %s)" % self.scan_nprobes)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_sparse_topn_scan_sweep(self):
        """Raising topNScan in the query must not lower sparse recall (bhive only)."""
        self.assertTrue(self.bhive_index, "topNScan only applies to bhive indexes")
        self._load_data()
        for namespace in self.namespaces:
            _, raw_queries, drop_queries = self._create_indexes(namespace, is_sparse=True, bhive_index=True,
                                                                apply_topn=False)
            self._validate_counts()
            low = self._recalls(self._with_topn_scan(raw_queries, True, True, topn=100), True)
            high = self._recalls(self._with_topn_scan(raw_queries, True, True, topn=400), True)
            self._assert_not_worse(low, high, "topNScan (100 -> 400)")
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_vector_defer_build(self):
        """Create the indexes deferred, build them explicitly, then validate counts and recall."""
        is_sparse = self.isSparse
        self._load_data()
        for namespace in self.namespaces:
            definitions, select_queries, drop_queries = self._create_indexes(
                namespace, is_sparse=is_sparse, bhive_index=self.bhive_index, defer_build=True)
            self.run_cbq_query(query=self.gsi_util_obj.get_build_indexes_query(definition_list=definitions,
                                                                               namespace=namespace),
                               server=self.n1ql_server)
            self.wait_until_indexes_online(timeout=3600)
            self._validate_counts()
            self._validate_scans(select_queries, is_sparse=is_sparse)
            for query in drop_queries:
                self.run_cbq_query(query=query, server=self.n1ql_server)

    def test_vector_rebalance(self):
        """Add an index node (rebalance-in on-prem, scale-out on Capella) and re-validate."""
        is_sparse = self.isSparse
        self._load_data()
        namespace = self.namespaces[0]
        _, select_queries, drop_queries = self._create_indexes(namespace, is_sparse=is_sparse,
                                                               bhive_index=self.bhive_index)
        self._validate_counts()
        self._validate_scans(select_queries, is_sparse=is_sparse)

        node_in = self.target.node_to_add(services=["index"])
        if node_in is None:
            self.fail("No spare node in the INI for the rebalance-in")
        # Capella rejects an 'index' service that exists on more than one server group, and every node
        # here is kv:n1ql:index. So the new node takes the same service set as an existing index node
        # (count of that group goes 3 -> 4) instead of being an index-only group.
        index_groups = [group for group in str(self.input.param("services_init", "")).split("-")
                        if "index" in group.split(":")]
        node_services = index_groups[0].replace(":", ",") if index_groups else "index"
        self.log.info(f"scale-out node services: {node_services}")
        try:
            self.target.resize_cluster(add=[node_in], services=[node_services]).result()
        except requests.exceptions.HTTPError as err:
            self.log.error(f"scale-out rejected: {err.response.status_code} {err.response.text}")
            raise
        self.target.refresh_cluster_nodes()
        self.n1ql_server = self.target.query_node()

        self._validate_counts()
        self.validate_replica_indexes_item_counts()
        self._validate_scans(select_queries, is_sparse=is_sparse)
        for query in drop_queries:
            self.run_cbq_query(query=query, server=self.n1ql_server)
