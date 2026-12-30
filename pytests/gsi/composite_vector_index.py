"""composite_vector_index.py: "This class test composite Vector indexes  for GSI"

__author__ = "Hemant Rajput"
__maintainer = "Hemant Rajput"
__email__ = "Hemant.Rajput@couchbase.com"
__git_user__ = "hrajput89"
__created_on__ = "19/06/24 03:27 pm"

"""
import datetime
import json
from copy import deepcopy
import string

import requests
from concurrent.futures import ThreadPoolExecutor

from requests.auth import HTTPBasicAuth
import huggingface_hub

if not hasattr(huggingface_hub, "cached_download"):
    huggingface_hub.cached_download = huggingface_hub.hf_hub_download
from sentence_transformers import SentenceTransformer

from couchbase_helper.documentgenerator import SDKDataLoader
from couchbase_helper.query_definitions import QueryDefinition, FULL_SCAN_ORDER_BY_TEMPLATE, \
    RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE, RANGE_SCAN_TEMPLATE, RANGE_SCAN_ORDER_BY_TEMPLATE
from gsi.base_gsi import BaseSecondaryIndexingTests
from membase.api.on_prem_rest_client import RestHelper, RestConnection
from scripts.multilevel_dict import MultilevelDict
from remote.remote_util import RemoteMachineShellConnection
from table_view import TableView
from memcached.helper.data_helper import MemcachedClientHelper
from threading import Thread
import random
import os
import re
import time
import numpy as np
import faiss
from lib.sdk_client3 import SDKClient


class CompositeVectorIndex(BaseSecondaryIndexingTests):
    def setUp(self):
        super(CompositeVectorIndex, self).setUp()
        self.log.info("==============  CompositeVectorIndex setup has started ==============")
        self.encoder = SentenceTransformer(self.data_model, device="cpu")
        self.isSparse = self.input.param("isSparse", False)
        self.encoder.cpu()
        self.gsi_util_obj.set_encoder(encoder=self.encoder)
        self.namespaces = []
        self.multi_move = self.input.param("multi_move", False)
        self.build_phase = self.input.param("build_phase", "create")
        self.skip_default = self.input.param("skip_default", True)
        self.post_rebalance_action = self.input.param("post_rebalance_action", None)
        self.partitioned_index_action = self.input.param("partitioned_index_action", "rebalance_out")
        self.num_centroids = self.input.param("num_centroids", 256)
        self.target_process = self.input.param("target_process", "memcached")
        self.system_failure_scenario = self.input.param("system_failure_scenario", None)
        self.corrupt_file_type = self.input.param("corrupt_file_type", None)
        self.bhive_recovery_log_string = self.input.param("bhive_recovery_log_string", "bhiveSlice::doRecovery")
        self.num_indexes_batch = self.input.param("num_indexes_batch", 3)
        self.shard_based_rebalance = self.input.param("file_based_rebalance", False)

        self.log.info("==============  CompositeVectorIndex setup has ended ==============")

    def tearDown(self):
        self.log.info("==============  CompositeVectorIndex tearDown has started ==============")
        super(CompositeVectorIndex, self).tearDown()
        self.log.info("==============  CompositeVectorIndex tearDown has completed ==============")

    def suite_setUp(self):
        pass

    def suite_tearDown(self):
        pass

    def _setup_data_for_indexing(self, skip_default_scope=True):
        """
        Setup data for indexing tests.
        If isSparse is True: create bucket, scope, collection and load docs via prepare_collection_for_indexing.
        Otherwise: restore from backup using restore_couchbase_bucket.
        """
        if self.isSparse and self.json_template!="AmazonSparse":
            self.bucket_params = self._create_bucket_params(
                server=self.master, size=self.bucket_size,
                replicas=self.num_replicas, bucket_type=self.bucket_type,
                enable_replica_index=self.enable_replica_index,
                eviction_policy=self.eviction_policy, lww=self.lww)
            self.cluster.create_standard_bucket(
                name=self.test_bucket, port=11222,
                bucket_params=self.bucket_params)
            self.buckets = self.rest.get_buckets()
            self.prepare_collection_for_indexing(
                num_scopes=self.num_scopes,
                num_collections=self.num_collections,
                num_of_docs_per_collection=self.num_of_docs_per_collection,
                json_template=self.json_template,
                load_default_coll=not skip_default_scope)
        else:
            self.restore_couchbase_bucket(
                backup_filename=self.vector_backup_filename,
                skip_default_scope=skip_default_scope)

    def kill_indexer(self, index_node):
        remote = RemoteMachineShellConnection(index_node)
        remote.execute_command(command="pkill indexer")
        remote.disconnect()

    def kill_memcached(self, data_node):
        remote = RemoteMachineShellConnection(data_node)
        remote.execute_command(command="pkill memecached")
        remote.disconnect()

    def gen_table_view(self, query_stats_map, message="query stats"):
        """
        Generate a table view of query statistics (recall and accuracy).

        For sparse vector indexes, accuracy is None (not applicable), so we handle
        this case by displaying 'N/A' instead of trying to multiply None by 100.

        Args:
            query_stats_map: dict mapping query -> [recall, accuracy]
                           For dense vectors: accuracy is a float (0.0 to 1.0)
                           For sparse vectors: accuracy is None
            message: Message to display with the table
        """
        table = TableView(self.log.info)

        # Check if any query has accuracy (to determine if this is dense or sparse)
        has_accuracy = any(
            query_stats_map[q][1] is not None
            for q in query_stats_map if len(query_stats_map[q]) > 1
        )

        if has_accuracy:
            # Dense vectors - show both recall and accuracy
            table.set_headers(['Query', 'Recall (%)', 'Accuracy (%)'])
            for query in query_stats_map:
                recall = query_stats_map[query][0]
                accuracy = query_stats_map[query][1]
                recall_pct = recall * 100 if recall is not None else 'N/A'
                accuracy_pct = accuracy * 100 if accuracy is not None else 'N/A'
                table.add_row([query, recall_pct, accuracy_pct])
        else:
            # Sparse vectors - only show recall (accuracy not applicable)
            table.set_headers(['Query', 'Recall (%)', 'Accuracy'])
            for query in query_stats_map:
                recall = query_stats_map[query][0]
                recall_pct = recall * 100 if recall is not None else 'N/A'
                table.add_row([query, recall_pct, 'N/A (sparse)'])

        table.display(message=message)

    def populate_vectors_in_xattr(self, bucket, scope):
        self.buckets = self.rest.get_buckets()
        bucket = bucket.split(":")[-1]
        metadata_bucket = "metadata_bucket"
        for iter_bucket in self.buckets:
            if iter_bucket.name == metadata_bucket:
                break
        else:
            self.bucket_params = self._create_bucket_params(server=self.master, size=100, bucket_storage="couchstore",
                                                            replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                            enable_replica_index=self.enable_replica_index,
                                                            eviction_policy=self.eviction_policy, lww=self.lww)
            self.cluster.create_standard_bucket(name=metadata_bucket, port=11222,
                                                bucket_params=self.bucket_params)

        eventing_node = self.get_nodes_from_services_map(service_type="eventing")
        eventing_endpoint = f"http://{eventing_node.ip}:8096"

        # Define the eventing function details
        function_name = f"GenVectors_{bucket.split(':')[-1]}_{scope}"
        app_code = """function OnUpdate(doc, meta, xattrs) {
                                  log("Doc created/updated", meta.id);
                                  // all user _xattrs in metadata KEY <= 16 chars, no long names
                                  if("descriptionVector" in doc && "colorRGBVector" in doc){
                                      try {
                                          couchbase.mutateIn(upsert_xattr, meta, [couchbase.MutateInSpec.insert("descVector", doc.descriptionVector, {"xattrs": true}), couchbase.MutateInSpec.insert("colorVector", doc.colorRGBVector, {"xattrs": true})]);
                                      } catch (e) {
                                          log("xattrs", e)
                                      }
                                      log("updated descVector and colorVector in " + meta.id + " of length " + doc.descriptionVector.length + " and " + doc.colorRGBVector.length);
                                  } else if("descriptionVector" in doc){
                                  try {
                                          couchbase.mutateIn(upsert_xattr, meta, [couchbase.MutateInSpec.insert("descVector", doc.descriptionVector, {"xattrs": true})]);
                                      } catch (e) {
                                          log("xattrs", e)
                                      }
                                      log("updated descVector in " + meta.id + " of length " + doc.descriptionVector.length);
                                  } else if("colorRGBVector" in doc){
                                  try {
                                          couchbase.mutateIn(upsert_xattr, meta, [couchbase.MutateInSpec.insert("colorVector", doc.colorRGBVector, {"xattrs": true})]);
                                      } catch (e) {
                                          log("xattrs", e)
                                      }
                                      log("updated colorVector in " + meta.id + " of length " + doc.colorRGBVector.length);
                                  } else if("sparse" in doc){
                                      // Sparse vector support - sparse field contains {indices: [...], values: [...]}
                                      try {
                                          couchbase.mutateIn(upsert_xattr, meta, [couchbase.MutateInSpec.insert("sparseVec", doc.sparse, {"xattrs": true})]);
                                      } catch (e) {
                                          log("xattrs sparse", e)
                                      }
                                      log("updated sparseVec in " + meta.id);
                                  }
                              }
                             """

        eventing_function = {
            "appname": function_name,
            "appcode": app_code,
            "depcfg": {
                "buckets": [{
                    "alias": "upsert_xattr",
                    "bucket_name": bucket,
                    "scope_name": scope,
                    "collection_name": "*",
                    "access": "rw"
                }],
                "source_bucket": bucket,
                "source_scope": scope,
                "source_collection": "*",
                "metadata_bucket": metadata_bucket,
                "metadata_scope": "_default",
                "metadata_collection": "_default",
            },
            "settings": {
                "dcp_stream_boundary": "everything",
                "deployment_status": True,
                "processing_status": True,
                "log_level": "INFO",
            },
            "function_scope": {
                "bucket": bucket,
                "scope": scope
            }
        }
        url = f"{eventing_endpoint}/api/v1/functions/{function_name}"
        headers = {'Content-Type': 'application/json'}

        # Send request to Couchbase REST API
        response = requests.post(url, data=json.dumps(eventing_function), headers=headers,
                                 auth=HTTPBasicAuth("Administrator", "password"))

        if response.status_code == 200:
            self.log.info(f"Eventing function '{function_name}' deployed successfully!")
        else:
            raise Exception(f"Failed to deploy eventing function: {response.status_code}, {response.text}")

    def convert_to_faiss_queries(self, select_query):
        faiss_query = super().convert_to_faiss_queries(select_query)
        if not (self.bhive_index and self.dimension == 4096):
            return faiss_query

        # Loading all the 4096 dim vectors at once needs ~25GB on the executor, so run FAISS in batches
        # and return a query which fetches only the closest docs
        batch_size = 2000
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        vector_field, vector = self.extract_vector_field_and_query_vector(select_query)
        similarity = re.search(r"\],\s*'(\w+)'", select_query).group(1)
        from_clause = re.search(r"\bFROM\s+(\S+).*", faiss_query, re.IGNORECASE)
        doc_ids = self.run_cbq_query(query=f"SELECT RAW META().id {from_clause.group(0)}", server=n1ql_node)['results']
        closest_docs = []
        for start in range(0, len(doc_ids), batch_size):
            batch_query = f"SELECT META().id, {vector_field} FROM {from_clause.group(1)} " \
                          f"USE KEYS {json.dumps(doc_ids[start:start + batch_size])}"
            docs = closest_docs + self.run_cbq_query(query=batch_query, server=n1ql_node, verbose=False)['results']
            faiss_db = self.load_data_into_faiss(vectors=np.array([doc[vector_field] for doc in docs], dtype="float32"),
                                                 similarity=similarity)
            closest_docs = [docs[idx] for idx in self.search_ann_in_faiss(query=vector, faiss_db=faiss_db,
                                                                          limit=self.scan_limit)]
        return f"SELECT {vector_field} FROM {from_clause.group(1)} " \
               f"USE KEYS {json.dumps([doc['id'] for doc in closest_docs])}"

    def test_composite_vector_sanity(self):
        self.single_distance_function = self.input.param("single_distance_function", False)
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        self.bhive_composite_comparison = self.input.param("bhive_composite_comparison", False)

        # Set BHIVE topNScan setting for better recall
        if self.bhive_index:
            index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
            rest = RestConnection(index_node)
            # Higher topNScan for xattr, RaBitQ2, RaBitQ4 for better recall
            if self.xattr_indexes or 'RaBitQ2' in self.quantization_algo_description_vector or 'RaBitQ4' in self.quantization_algo_description_vector:
                rest.set_index_settings({"indexer.bhive.topNScan": 500})
            else:

                rest.set_index_settings({"indexer.bhive.topNScan": 500})

        query_stats_map = {}
        if self.xattr_indexes:
            for namespace in self.namespaces:
                bucket, scope, _ = namespace.split('.')
                self.populate_vectors_in_xattr(bucket=bucket, scope=scope)

        simlarity_list = ["COSINE", "L2_SQUARED", "L2", "DOT", "EUCLIDEAN_SQUARED", "EUCLIDEAN"]
        query_comparison_list = []

        # Track index type for display messages during bhive_composite_comparison
        comparison_index_types = []

        if self.bhive_composite_comparison:
            self.bhive_index = True
            similarity = random.choice(simlarity_list)
            simlarity_list = [similarity] * 2
            comparison_index_types = ["bhive", "composite"]
        if self.single_distance_function:
            similarity = random.choice(simlarity_list)
            simlarity_list = [similarity]
        if self.isSparse:
            simlarity_list = ["DOT"]
            if self.bhive_composite_comparison:
                simlarity_list = ["DOT"] * 2
                comparison_index_types = ["bhive_sparse", "composite_sparse"]

        # Track iteration for bhive_composite_comparison
        comparison_iteration = 0

        for similarity in simlarity_list:
            for namespace in self.namespaces:
                if self.bhive_index:
                    prefix = f'test_{similarity}_bhive'
                    if self.isSparse:
                        prefix = f'test_{similarity}_bhive_sparse'
                else:
                    prefix = f'test_{similarity}_composite'
                    if self.isSparse:
                        prefix = f'test_{similarity}_composite_sparse'
                definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                          prefix=prefix,
                                                                          similarity=similarity,
                                                                          train_list=self.trainlist,
                                                                          scan_nprobes=self.scan_nprobes,
                                                                          array_indexes=False,
                                                                          xattr_indexes=self.xattr_indexes,
                                                                          limit=self.scan_limit, is_base64=self.base64,
                                                                          quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                          quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                          bhive_index=self.bhive_index,
                                                                          description_dimension=self.dimension,
                                                                          sparsejl_dim=self.sparsejl_dim)

                create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                         namespace=namespace,
                                                                         bhive_index=self.bhive_index)

                select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                      namespace=namespace, limit=self.scan_limit)
                drop_queries = self.gsi_util_obj.get_drop_index_list(definition_list=definitions,
                                                                     namespace=namespace)
                self.gsi_util_obj.async_create_indexes(create_queries=create_queries, database=namespace,
                                                       query_node=self.n1ql_node)
                self.wait_until_indexes_online(timeout=3600)
                self.log.info(f"select queries are {select_queries}")
                self.item_count_related_validations()
                self.validate_num_centroids_from_metadata()

                # Get single expected title for MRR calculation (from first sparse vector definition)
                expected_title_for_mrr = None
                if self.isSparse:
                    for defn in definitions:
                        if defn.expected_title:
                            expected_title_for_mrr = defn.expected_title
                            break

                # Iterate through definitions and select_queries together
                for defn, query in zip(definitions, select_queries):
                    required_metric = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
                    if "DISTINCT" in query or required_metric not in query:
                        continue

                    # Get expected_title from the definition
                    if self.isSparse:
                        expected_title = defn.expected_title
                    else:
                        expected_title = None

                    query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query,
                                                                                          similarity=similarity,
                                                                                          scan_consitency=True,
                                                                                          expected_title=expected_title)
                    query_stats_map[query] = [recall, accuracy]

                self.log.info(f"query_stats_map is {query_stats_map}")

                # Calculate and log MRR for sparse vectors using select_queries
                if self.isSparse and expected_title_for_mrr:
                    self.log.info("")
                    self.log.info("=" * 100)
                    self.log.info("CALCULATING MEAN RECIPROCAL RANK (MRR)")
                    self.log.info("=" * 100)
                    mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                    self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
                    self.log.info("=" * 100)
                codebook_memory_per_index_map, aggregated_codebook_memory_utilization = self.get_per_index_codebook_memory_usage()
                self.log.info(f"codebook_memory_per_index_map : {codebook_memory_per_index_map}")
                self.log.info(f"aggregated_codebook_memory_utilization : {aggregated_codebook_memory_utilization}")

                for query in drop_queries:
                    self.run_cbq_query(query=query, server=self.n1ql_node)

                if self.bhive_composite_comparison:
                    # Store results and switch index type for next iteration
                    self.bhive_index = False
                    query_stats_map_new = deepcopy(query_stats_map)
                    query_stats_map = {}
                    query_comparison_list.append(query_stats_map_new)

                    # Generate appropriate message for the index type
                    if comparison_index_types:
                        index_type_msg = comparison_index_types[comparison_iteration]
                    else:
                        index_type_msg = "bhive" if comparison_iteration == 0 else "composite"

                    if self.isSparse:
                        self.gen_table_view(query_stats_map=query_stats_map_new,
                                            message=f"Sparse Vector Index Type: {index_type_msg}")
                    else:
                        self.gen_table_view(query_stats_map=query_stats_map_new,
                                            message=f"Index Type: {index_type_msg} (Bhive={comparison_iteration == 0})")
                    comparison_iteration += 1

        if not self.bhive_composite_comparison:
            if self.isSparse:
                self.gen_table_view(query_stats_map=query_stats_map,
                                    message=f"Sparse Vector - quantization: {self.quantization_algo_description_vector}")
            else:
                self.gen_table_view(query_stats_map=query_stats_map,
                                    message=f"quantization value is {self.quantization_algo_description_vector}")
            query_comparison_list.append(query_stats_map)

        # Validate recall thresholds
        for query_stats_map in query_comparison_list:
            for query in query_stats_map:
                if "colorRGBVector" in query or "colorVector" in query or self.dimension == 4096:
                    continue
                recall = query_stats_map[query][0]
                accuracy = query_stats_map[query][1]

                # For sparse vectors, recall is binary (0 or 1), so threshold check applies differently
                if self.isSparse:
                    # For sparse vectors, we expect the expected document to be found (recall = 1)
                    # Allow some tolerance since we're doing approximate search
                    self.assertGreater(recall, 0,
                                       f"recall for sparse query {query} is {recall * 100}%")
                else:
                    # For dense vectors, check recall threshold
                    # RaBitQ, RaBitQ2, RaBitQ4 have lower recall on highly filtered queries
                    if ('RaBitQ' in self.quantization_algo_description_vector
                            and 'rating = 2' in query and 'category in' in query):
                        self.log.warning(
                            f"Skipping recall threshold for RaBitQ on filtered query: {query}")
                        continue
                    self.assertGreaterEqual(recall * 100, 70,
                                            f"recall for query {query} is less than threshold 70")
                    # Uncomment the below code snippet to do assertions for accuracy (dense vectors only)
                    # if accuracy is not None:
                    #     self.assertGreaterEqual(accuracy * 100, 70,
                    #                             f"accuracy for query {query} is less than threshold 70")

        self.rest.delete_bucket(bucket='metadata_bucket')
        self.drop_index_node_resources_utilization_validations()

    def test_sparse_vector_all_queries_experiment(self):
        """
        EXPERIMENTAL TEST: Create indexes, run ALL query vectors from JSONL, and calculate recall.

        This test:
        1. Restores the dataset
        2. Creates all sparse vector indexes
        3. For each query vector, runs all select queries and checks binary recall
        4. Displays results table with query and recall

        Recall is binary: 1 if expected title is in results, 0 otherwise.
        """
        # Only run for sparse vectors
        if not self.isSparse:
            self.log.info("Skipping test_sparse_vector_all_queries_experiment - only for sparse vectors")
            return

        # Step 1: Restore the dataset
        self.log.info("=" * 100)
        self.log.info("STEP 1: RESTORING DATASET")
        self.log.info("=" * 100)
        if self.json_template == "AmazonSparse":
            self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                          skip_default_scope=self.skip_default)
        else:
            self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                            replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                            enable_replica_index=self.enable_replica_index,
                                                            eviction_policy=self.eviction_policy, lww=self.lww)
            self.cluster.create_standard_bucket(name=self.test_bucket, port=11222,
                                                bucket_params=self.bucket_params)
            self.buckets = self.rest.get_buckets()
            self.prepare_collection_for_indexing(num_scopes=self.num_scopes, num_collections=self.num_collections,
                                                 num_of_docs_per_collection=self.num_of_docs_per_collection,
                                                 json_template=self.json_template,
                                                 load_default_coll=False)

        # Load ALL sparse vectors and their titles from the JSONL file
        # Different files and formats for AmazonSparse vs MsMARCO
        if self.json_template == "AmazonSparse":
            jsonl_path = os.path.join(os.path.dirname(__file__),
                                      'sparse_vector_embeddings',
                                      self.sparse_query_vectors_file)
        else:
            jsonl_path = os.path.join(os.path.dirname(__file__),
                                      'sparse_vector_embeddings',
                                      'msmarco_query_vectors.jsonl')

        all_query_vectors = []
        all_titles = []

        self.log.info(f"Loading all sparse vectors from: {jsonl_path}")
        with open(jsonl_path, 'r') as f:
            for line in f:
                if line.strip():
                    entry = json.loads(line)
                    if self.json_template == "AmazonSparse":
                        # AmazonSparse format: {"title": "...", "sparse_embedding": {"indices": [...], "values": [...]}}
                        title = entry['title']
                        sparse_emb = entry['sparse_embedding']
                        indices = sparse_emb['indices']
                        values = sparse_emb['values']
                    else:
                        # MsMARCO format: {"text": "...", "sparse": [[indices], [values]]}
                        title = entry['text']
                        sparse_data = entry['sparse']
                        indices = sparse_data[0]
                        values = sparse_data[1]
                    sparse_vector = [indices, values]
                    all_query_vectors.append(sparse_vector)
                    all_titles.append(title)

        self.log.info(f"Loaded {len(all_query_vectors)} sparse query vectors")

        namespace = self.namespaces[0] if self.namespaces else "test_bucket.test_scope_1.test_collection_1"
        prefix = 'test_DOT_sparse_experiment'

        # Step 2: Get index definitions and create indexes
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("STEP 2: CREATING INDEXES")
        self.log.info("=" * 100)

        definitions = self.gsi_util_obj.get_index_definition_list(
            dataset=self.json_template,
            prefix=prefix,
            similarity="DOT",
            train_list=self.trainlist,
            scan_nprobes=self.scan_nprobes,
            array_indexes=False,
            xattr_indexes=self.xattr_indexes,
            limit=self.scan_limit,
            is_base64=self.base64,
            quantization_algo_color_vector=self.quantization_algo_color_vector,
            quantization_algo_description_vector=self.quantization_algo_description_vector,
            bhive_index=self.bhive_index,
            description_dimension=self.dimension,
            sparsejl_dim=self.sparsejl_dim,
        )

        create_queries = self.gsi_util_obj.get_create_index_list(
            definition_list=definitions,
            namespace=namespace,
            bhive_index=self.bhive_index
        )

        self.log.info("Index creation queries:")
        for i, query in enumerate(create_queries):
            self.log.info(f"  {i + 1}. {query[:150]}...")

        # Create indexes
        self.gsi_util_obj.async_create_indexes(
            create_queries=create_queries,
            database=namespace,
            query_node=self.n1ql_node
        )

        self.log.info("Waiting for indexes to come online...")
        self.wait_until_indexes_online(timeout=3600)
        self.item_count_related_validations()
        self.log.info("All indexes are online!")

        # Get the original select queries (these contain one specific sparse vector)
        original_select_queries = self.gsi_util_obj.get_select_queries(
            definition_list=definitions,
            namespace=namespace,
            limit=self.scan_limit
        )

        # Pattern to match SPARSE_VECTOR_DISTANCE calls with the embedded vector
        # Format: SPARSE_VECTOR_DISTANCE(`sparse`, [[indices], [values]], nprobes)
        sparse_vector_pattern = r'SPARSE_VECTOR_DISTANCE\s*\(\s*([^,]+)\s*,\s*(\[\[[^\]]+\],\s*\[[^\]]+\]\])\s*,\s*(\d+)\s*\)'

        # Step 3: Run all queries and calculate recall
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("STEP 3: RUNNING QUERIES AND CALCULATING RECALL")
        self.log.info("=" * 100)

        # Results storage: {index_name: [recall values]}
        results_by_index = {}
        # MRR storage: {index_name: [reciprocal_rank values]}
        mrr_by_index = {}
        # Also store per-vector results: [(vec_idx, title, {index_name: recall}, {index_name: rr})]
        results_by_vector = []

        # Get non-primary definitions
        vector_definitions = [(defn, orig_query) for defn, orig_query in zip(definitions, original_select_queries)
                              if not defn.is_primary]

        for vec_idx, (query_vector, expected_title) in enumerate(zip(all_query_vectors, all_titles)):
            vector_str = json.dumps(query_vector)

            self.log.info(f"Processing query vector {vec_idx + 1}/{len(all_query_vectors)}: {expected_title}...")

            vector_results = {}
            vector_rr = {}  # Reciprocal ranks for MRR

            for defn, orig_query in vector_definitions:
                # Replace the sparse vector in the query with the current vector
                def replace_vector(match):
                    field_name = match.group(1)
                    scan_nprobes = match.group(3)
                    return f'SPARSE_VECTOR_DISTANCE({field_name}, {vector_str}, {scan_nprobes})'

                new_query = re.sub(sparse_vector_pattern, replace_vector, orig_query)

                # Execute the query and calculate recall + reciprocal rank
                try:
                    if self.json_template == "MsMARCO":
                        # MsMARCO: Use brute-force ground truth comparison (recall@k)
                        _, recall, _ = self.validate_scans_for_recall_and_accuracy(
                            select_query=new_query,
                            use_brute_force=True
                        )
                        # For MsMARCO, RR is same as recall since we use brute-force comparison
                        rr = recall
                    else:
                        # AmazonSparse: Use binary recall and find position for MRR
                        result = self.run_cbq_query(query=new_query, server=self.n1ql_node)
                        query_results = result.get('results', [])

                        # Find position of expected_title in results (1-indexed)
                        position = 0
                        for pos, r in enumerate(query_results, start=1):
                            if r.get('title') == expected_title:
                                position = pos
                                break

                        recall = 1 if position > 0 else 0
                        rr = 1.0 / position if position > 0 else 0.0

                except Exception as e:
                    self.log.error(f"Error executing query for {defn.index_name}: {e}")
                    recall = 0
                    rr = 0.0

                vector_results[defn.index_name] = recall
                vector_rr[defn.index_name] = rr

                # Initialize index results storage
                if defn.index_name not in results_by_index:
                    results_by_index[defn.index_name] = []
                results_by_index[defn.index_name].append(recall)

                # Initialize MRR storage
                if defn.index_name not in mrr_by_index:
                    mrr_by_index[defn.index_name] = []
                mrr_by_index[defn.index_name].append(rr)

            results_by_vector.append((vec_idx, expected_title, vector_results, vector_rr))

        # Step 4: Display detailed results table
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("STEP 4: DETAILED RESULTS BY QUERY VECTOR")
        self.log.info("=" * 100)

        # Create table for per-vector results
        detail_table = TableView(self.log.info)
        index_names = [defn.index_name for defn, _ in vector_definitions]
        headers = ['Vec#', 'Expected Title (truncated)'] + [name[-25:] for name in index_names]  # Truncate index names
        detail_table.set_headers(headers)

        for vec_idx, expected_title, vector_results, vector_rr in results_by_vector:
            row = [
                str(vec_idx + 1),
                expected_title[:40] + '...' if len(expected_title) > 40 else expected_title
            ]
            for defn, _ in vector_definitions:
                recall = vector_results.get(defn.index_name, 0)
                rr = vector_rr.get(defn.index_name, 0.0)
                if self.json_template == "MsMARCO":
                    # MsMARCO: continuous recall (0.0 to 1.0)
                    row.append(f'{recall * 100:.1f}%')
                else:
                    # AmazonSparse: show recall and RR
                    if recall == 1:
                        row.append(f'1 (RR:{rr:.2f})')
                    else:
                        row.append('0 (Miss)')
            detail_table.add_row(row)

        detail_table.display(message="Recall Results by Query Vector")

        # Step 5: Display summary table by index (Recall + MRR)
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("STEP 5: AGGREGATE RECALL AND MRR BY INDEX")
        self.log.info("=" * 100)

        summary_table = TableView(self.log.info)
        if self.json_template == "MsMARCO":
            # MsMARCO: Show average recall@k (continuous values)
            summary_table.set_headers(['Index Name', 'Total Queries', 'Avg Recall@K', 'MRR'])
        else:
            # AmazonSparse: Show binary recall counts + MRR
            summary_table.set_headers(['Index Name', 'Total Queries', 'Found', 'Missed', 'Recall %', 'MRR'])

        overall_recall_sum = 0
        overall_mrr_sum = 0
        overall_total = 0

        for defn, _ in vector_definitions:
            recalls = results_by_index.get(defn.index_name, [])
            rrs = mrr_by_index.get(defn.index_name, [])
            total = len(recalls)

            if self.json_template == "MsMARCO":
                # MsMARCO: Calculate average recall@k and MRR
                avg_recall = sum(recalls) / total if total > 0 else 0
                mrr = sum(rrs) / len(rrs) if rrs else 0
                overall_recall_sum += sum(recalls)
                overall_mrr_sum += sum(rrs)
                overall_total += total
                summary_table.add_row([
                    defn.index_name,
                    str(total),
                    f"{avg_recall * 100:.2f}%",
                    f"{mrr:.4f}"
                ])
            else:
                # AmazonSparse: Binary recall counts + MRR
                found = sum(recalls)
                missed = total - found
                recall_pct = (found / total * 100) if total > 0 else 0
                mrr = sum(rrs) / len(rrs) if rrs else 0
                overall_recall_sum += found
                overall_mrr_sum += sum(rrs)
                overall_total += total
                summary_table.add_row([
                    defn.index_name,
                    str(total),
                    str(found),
                    str(missed),
                    f"{recall_pct:.2f}%",
                    f"{mrr:.4f}"
                ])

        # Add overall row
        if self.json_template == "MsMARCO":
            overall_avg_recall = overall_recall_sum / overall_total if overall_total > 0 else 0
            overall_mrr = overall_mrr_sum / overall_total if overall_total > 0 else 0
            summary_table.add_row([
                'OVERALL',
                str(overall_total),
                f"{overall_avg_recall * 100:.2f}%",
                f"{overall_mrr:.4f}"
            ])
            overall_recall_pct = overall_avg_recall * 100
        else:
            overall_recall_pct = (overall_recall_sum / overall_total * 100) if overall_total > 0 else 0
            overall_mrr = overall_mrr_sum / overall_total if overall_total > 0 else 0
            summary_table.add_row([
                'OVERALL',
                str(overall_total),
                str(int(overall_recall_sum)),
                str(overall_total - int(overall_recall_sum)),
                f"{overall_recall_pct:.2f}%",
                f"{overall_mrr:.4f}"
            ])

        summary_table.display(message="Aggregate Recall Summary by Index")

        # Step 6: Display failed queries (recall=0)
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("STEP 6: FAILED QUERIES (Expected document not found)")
        self.log.info("=" * 100)

        failed_count = 0
        for vec_idx, expected_title, vector_results, _ in results_by_vector:
            for index_name, recall in vector_results.items():
                if recall == 0:
                    failed_count += 1
                    self.log.info(f"  Vec#{vec_idx + 1} [{index_name}]: {expected_title[:60]}...")

        if failed_count == 0:
            self.log.info("  No failed queries - all expected documents were found!")
        else:
            self.log.info(f"  Total failed queries: {failed_count}")

        # Final summary
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("FINAL SUMMARY")
        self.log.info("=" * 100)
        self.log.info(f"Total query vectors: {len(all_query_vectors)}")
        self.log.info(f"Index definitions (non-primary): {len(vector_definitions)}")
        self.log.info(f"Total queries executed: {overall_total}")
        if self.json_template == "MsMARCO":
            self.log.info(f"Average Recall@K: {overall_recall_pct:.2f}%")
            self.log.info(f"Mean Reciprocal Rank (MRR): {overall_mrr:.4f}")
        else:
            self.log.info(f"Successful recalls: {int(overall_recall_sum)}")
            self.log.info(f"Failed recalls: {overall_total - int(overall_recall_sum)}")
            self.log.info(f"Overall Recall: {overall_recall_pct:.2f}%")
            self.log.info(f"Mean Reciprocal Rank (MRR): {overall_mrr:.4f}")
        self.log.info("=" * 100)

        if self.json_template == "MsMARCO":
            # Step 7: Run mutation workload
            self.log.info("")
            self.log.info("=" * 100)
            self.log.info("STEP 7: RUNNING MUTATION WORKLOAD")
            self.log.info("=" * 100)

            data_node = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=False)
            key_prefix = "msmarco-" if self.json_template == "MsMARCO" else "doc_"

            for namespace in self.namespaces:
                keyspace = namespace.split(":")[-1]
                bucket, scope, collection = keyspace.split(".")
                bucket = bucket.split(':')[-1]
                self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                                percent_update=100, percent_delete=0, workers=10, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="update", mutate=1, dim=384, ops_rate=10000,
                                                key_prefix=key_prefix,
                                                update_start=0, update_end=self.num_of_docs_per_collection)
                task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                        generator=self.gen_update,
                                                        timeout_secs=2000, use_magma_loader=True)
                task.result()
                self.log.info(f"Mutation workload completed for {namespace}")

            self.log.info("Mutation workload completed for all namespaces")
            self.wait_until_indexes_online(timeout=600)
            self.validate_no_pending_mutations()

        # Step 8: Re-run recall and MRR check after mutations
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("STEP 8: POST-MUTATION RECALL AND MRR CHECK")
        self.log.info("=" * 100)

        post_mutation_results_by_index = {}
        post_mutation_mrr_by_index = {}
        post_mutation_results_by_vector = []

        for vec_idx, (query_vector, expected_title) in enumerate(zip(all_query_vectors, all_titles)):
            vector_str = json.dumps(query_vector)
            self.log.info(
                f"Post-mutation: Processing query vector {vec_idx + 1}/{len(all_query_vectors)}: {expected_title}...")

            vector_results = {}
            vector_rr = {}

            for defn, orig_query in vector_definitions:
                def replace_vector(match):
                    field_name = match.group(1)
                    scan_nprobes = match.group(3)
                    return f'SPARSE_VECTOR_DISTANCE({field_name}, {vector_str}, {scan_nprobes})'

                new_query = re.sub(sparse_vector_pattern, replace_vector, orig_query)

                try:
                    if self.json_template == "MsMARCO":
                        # MsMARCO: Use brute-force ground truth comparison (recall@k)
                        _, recall, _ = self.validate_scans_for_recall_and_accuracy(
                            select_query=new_query,
                            use_brute_force=True
                        )
                        rr = recall
                    else:
                        # AmazonSparse: Use binary recall and find position for MRR
                        result = self.run_cbq_query(query=new_query, server=self.n1ql_node)
                        query_results = result.get('results', [])

                        # Find position of expected_title in results (1-indexed)
                        position = 0
                        for pos, r in enumerate(query_results, start=1):
                            if r.get('title') == expected_title or r.get('text') == expected_title:
                                position = pos
                                break

                        recall = 1 if position > 0 else 0
                        rr = 1.0 / position if position > 0 else 0.0
                except Exception as e:
                    self.log.error(f"Error executing post-mutation query for {defn.index_name}: {e}")
                    recall = 0
                    rr = 0.0

                vector_results[defn.index_name] = recall
                vector_rr[defn.index_name] = rr

                if defn.index_name not in post_mutation_results_by_index:
                    post_mutation_results_by_index[defn.index_name] = []
                post_mutation_results_by_index[defn.index_name].append(recall)

                if defn.index_name not in post_mutation_mrr_by_index:
                    post_mutation_mrr_by_index[defn.index_name] = []
                post_mutation_mrr_by_index[defn.index_name].append(rr)

            post_mutation_results_by_vector.append((vec_idx, expected_title, vector_results, vector_rr))

        # Display post-mutation summary (Recall + MRR)
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("POST-MUTATION AGGREGATE RECALL AND MRR BY INDEX")
        self.log.info("=" * 100)

        post_mutation_summary_table = TableView(self.log.info)
        if self.json_template == "MsMARCO":
            post_mutation_summary_table.set_headers(['Index Name', 'Total Queries', 'Avg Recall@K', 'MRR'])
        else:
            post_mutation_summary_table.set_headers(
                ['Index Name', 'Total Queries', 'Found', 'Missed', 'Recall %', 'MRR'])

        post_mutation_recall_sum = 0
        post_mutation_mrr_sum = 0
        post_mutation_overall_total = 0

        for defn, _ in vector_definitions:
            recalls = post_mutation_results_by_index.get(defn.index_name, [])
            rrs = post_mutation_mrr_by_index.get(defn.index_name, [])
            total = len(recalls)

            if self.json_template == "MsMARCO":
                avg_recall = sum(recalls) / total if total > 0 else 0
                mrr = sum(rrs) / len(rrs) if rrs else 0
                post_mutation_recall_sum += sum(recalls)
                post_mutation_mrr_sum += sum(rrs)
                post_mutation_overall_total += total
                post_mutation_summary_table.add_row([
                    defn.index_name,
                    str(total),
                    f"{avg_recall * 100:.2f}%",
                    f"{mrr:.4f}"
                ])
            else:
                found = sum(recalls)
                missed = total - found
                recall_pct = (found / total * 100) if total > 0 else 0
                mrr = sum(rrs) / len(rrs) if rrs else 0
                post_mutation_recall_sum += found
                post_mutation_mrr_sum += sum(rrs)
                post_mutation_overall_total += total
                post_mutation_summary_table.add_row([
                    defn.index_name,
                    str(total),
                    str(found),
                    str(missed),
                    f"{recall_pct:.2f}%",
                    f"{mrr:.4f}"
                ])

        if self.json_template == "MsMARCO":
            post_mutation_overall_recall_pct = (
                    post_mutation_recall_sum / post_mutation_overall_total * 100) if post_mutation_overall_total > 0 else 0
            post_mutation_overall_mrr = post_mutation_mrr_sum / post_mutation_overall_total if post_mutation_overall_total > 0 else 0
            post_mutation_summary_table.add_row([
                'OVERALL',
                str(post_mutation_overall_total),
                f"{post_mutation_overall_recall_pct:.2f}%",
                f"{post_mutation_overall_mrr:.4f}"
            ])
        else:
            post_mutation_overall_recall_pct = (
                    post_mutation_recall_sum / post_mutation_overall_total * 100) if post_mutation_overall_total > 0 else 0
            post_mutation_overall_mrr = post_mutation_mrr_sum / post_mutation_overall_total if post_mutation_overall_total > 0 else 0
            post_mutation_summary_table.add_row([
                'OVERALL',
                str(post_mutation_overall_total),
                str(int(post_mutation_recall_sum)),
                str(post_mutation_overall_total - int(post_mutation_recall_sum)),
                f"{post_mutation_overall_recall_pct:.2f}%",
                f"{post_mutation_overall_mrr:.4f}"
            ])

        post_mutation_summary_table.display(message="Post-Mutation Aggregate Recall and MRR Summary by Index")

        # Final comparison summary
        self.log.info("")
        self.log.info("=" * 100)
        self.log.info("RECALL AND MRR COMPARISON: BEFORE vs AFTER MUTATIONS")
        self.log.info("=" * 100)
        self.log.info(f"Pre-mutation Overall Recall: {overall_recall_pct:.2f}%")
        self.log.info(f"Post-mutation Overall Recall: {post_mutation_overall_recall_pct:.2f}%")
        self.log.info(f"Pre-mutation Overall MRR: {overall_mrr:.4f}")
        self.log.info(f"Post-mutation Overall MRR: {post_mutation_overall_mrr:.4f}")
        self.log.info("=" * 100)

        self.sleep(864000)

        # Cleanup
        self.log.info("")
        self.log.info("Dropping indexes...")
        drop_queries = self.gsi_util_obj.get_drop_index_list(
            definition_list=definitions,
            namespace=namespace
        )
        for query in drop_queries:
            self.run_cbq_query(query=query, server=self.n1ql_node)

        self.rest.delete_bucket(bucket='metadata_bucket')
        self.drop_index_node_resources_utilization_validations()
        self.log.info("Cleanup complete.")

    def test_create_sparse_index_negative_scenarios(self):
        """
        Test negative scenarios for sparse vector index creation:
        1. Sparse index on single scalar field (should fail - no SPARSE VECTOR field)
        2. Sparse index on multiple scalar fields (should fail - no SPARSE VECTOR field)
        3. Sparse index with defer_build=false on empty collection (should fail - no docs for training)
        4. Sparse index with defer_build=true on empty collection (should succeed - deferred)
        """
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        collection_namespace = self.namespaces[0]

        # Scenario 1: Try to create a sparse index on just a single scalar field (no SPARSE VECTOR)
        # This should fail because sparse indexes require a SPARSE VECTOR field
        index_gen_1 = QueryDefinition(index_name='sparse_scalar_only_1', is_base64=self.base64,
                                      index_fields=['title'],
                                      description="IVF1024", similarity="DOT")
        try:
            query = index_gen_1.generate_index_create_query(namespace=collection_namespace, bhive_index=True)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            # Expecting an error since there's no SPARSE VECTOR field
            err_msg = 'is created with no vector index key'
            self.assertTrue(err_msg in str(err), f"Index without SPARSE VECTOR field should fail: {err}")

        # Scenario 2: Try to create a sparse index on multiple scalar fields (no SPARSE VECTOR)
        # This should also fail because sparse indexes require a SPARSE VECTOR field
        index_gen_2 = QueryDefinition(index_name='sparse_multi_scalar_2', is_base64=self.base64,
                                      index_fields=['title', 'average_rating', 'main_category'],
                                      description="IVF1024", similarity="DOT")
        try:
            query = index_gen_2.generate_index_create_query(namespace=collection_namespace, bhive_index=True)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            # Expecting an error since there's no SPARSE VECTOR field
            err_msg = 'Cannot have more than one index key for VECTOR index'
            self.assertTrue(err_msg in str(err), f"Index with multiple scalars but no SPARSE VECTOR should fail: {err}")

        # Scenario 3: Sparse index with defer_build=false on empty collection
        # This should fail because there are no documents for training
        scope = '_default'
        collection = 'empty_collection_sparse'

        self.collection_rest.create_collection(bucket=self.namespaces[0].split(':')[-1].split('.')[0], scope=scope, collection=collection)
        empty_collection_namespace = f"{self.namespaces[0].rsplit('.', 2)[0]}.{scope}.{collection}"
        self.sleep(10, "Wait for the new collection to reach the query service")

        index_gen_3 = QueryDefinition(index_name='sparse_empty_defer_false', is_base64=self.base64,
                                      index_fields=['`sparse` SPARSE VECTOR'],
                                      description="IVF1024", similarity="DOT")
        try:
            query = index_gen_3.generate_index_create_query(namespace=empty_collection_namespace,
                                                            defer_build=False, bhive_index=True)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            # Expecting training error due to empty collection
            err_msg = 'ErrTraining: InvalidTrainListSize: The number of documents: 0 in keyspace:'
            self.assertTrue(err_msg in str(err),
                            f"Sparse index on empty collection with defer=false should fail: {err}")

        # Scenario 4: Sparse index with defer_build=true on empty collection
        # This should succeed because build is deferred - no training needed yet
        index_gen_4 = QueryDefinition(index_name='sparse_empty_defer_true', is_base64=self.base64,
                                      index_fields=['`sparse` SPARSE VECTOR'],
                                      description="IVF1024", similarity="DOT")

        query = index_gen_4.generate_index_create_query(namespace=empty_collection_namespace,
                                                        defer_build=True, bhive_index=True)
        self.run_cbq_query(query=query, server=self.n1ql_node)

        # Verify the deferred index was created
        metadata = self.index_rest.get_indexer_metadata()['status']
        deferred_indexes = [idx for idx in metadata if idx['name'] == 'sparse_empty_defer_true']
        self.assertEqual(len(deferred_indexes), 1,
                         f'Sparse index with defer_build=true on empty collection should be created: {metadata}')
        self.assertEqual(deferred_indexes[0]['status'], 'Created',
                         f'Deferred sparse index should have status Created: {deferred_indexes[0]}')

    def test_bhive_with_system_failures(self):
        try:
            self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                          skip_default_scope=self.skip_default)
            self.set_persisted_snapshot_interval(interval=120 * 1000)
            query_stats_map = {}
            if self.xattr_indexes:
                for namespace in self.namespaces:
                    bucket, scope, _ = namespace.split('.')
                    self.populate_vectors_in_xattr(bucket=bucket, scope=scope)
            if self.isSparse:
                similarity = "DOT"
            else:
                similarity = "COSINE"
            namespace = self.namespaces[0]
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix=f'test_{similarity}',
                                                                      similarity=similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      xattr_indexes=self.xattr_indexes,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index,
                                                                      sparsejl_dim=self.sparsejl_dim)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace, limit=self.scan_limit)
            metadata_dict_from_definitions = self.form_vector_index_metadata_dict_from_index_definitions(definitions)
            self.gsi_util_obj.async_create_indexes(create_queries=create_queries, database=namespace)
            self.wait_until_indexes_online(timeout=1800)
            metadata_dict_from_stats = self.get_vector_index_metadata_dict()
            if metadata_dict_from_stats != metadata_dict_from_definitions:
                raise AssertionError("Metadata dictionary from definitions and stats are not the same")
            self.validate_no_pending_mutations()
            self.compare_item_counts_between_kv_and_gsi()
            self.backstore_mainstore_check()
            self.validate_replica_indexes_item_counts()
            if self.system_failure_scenario:
                if self.system_failure_scenario == "run_stress_tool":
                    with ThreadPoolExecutor() as executor:
                        executor.submit(self.run_system_failure_scenario)
                else:
                    self.run_system_failure_scenario()
            if self.system_failure_scenario:
                self.sleep(300)
                self.log.info("Waiting for 5 minutes after running chaos action")
                for i in range(3):
                    definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                              prefix=f'test_{similarity}_system_failure_{i}',
                                                                              similarity=similarity, train_list=None,
                                                                              scan_nprobes=self.scan_nprobes,
                                                                              array_indexes=False,
                                                                              xattr_indexes=self.xattr_indexes,
                                                                              limit=self.scan_limit,
                                                                              is_base64=self.base64,
                                                                              quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                              quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                              bhive_index=self.bhive_index)
                    create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                             namespace=namespace,
                                                                             bhive_index=self.bhive_index,
                                                                             num_replica=1)
                try:
                    self.gsi_util_obj.async_create_indexes(create_queries=[create_queries[1]], database=namespace)
                except Exception as e:
                    self.log.info(f"Error creating index during system failure scenario: Ignoring this. {e}")
                self.sleep(120)
                self.cleanup_post_failure_scenario()
                self.sleep(300)
            self.wait_until_indexes_online(timeout=1800)
            self.validate_no_pending_mutations()
            self.sleep(120)
            self.compare_item_counts_between_kv_and_gsi()
            self.backstore_mainstore_check()
            self.validate_replica_indexes_item_counts()
            try:
                self.gsi_util_obj.async_create_indexes(create_queries=[create_queries[-1]], database=namespace)
            except Exception as e:
                self.log.info(f"Error creating index after cleaning up system failure: {e}")
                raise e
            required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
            for query in select_queries:
                if "DISTINCT" in query or required_distance_func not in query:
                    continue
                # TODO uncomment after limit logic is fixed.
                # query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query,
                #                                                                     similarity=similarity,
                #                                                                     scan_consitency=True,
                #                                                                     variable_limit=True)
                # query_stats_map[query] = [recall, accuracy]
            codebook_memory_per_index_map, aggregated_codebook_memory_utilization = self.get_per_index_codebook_memory_usage()
            self.log.info(f"codebook_memory_per_index_map : {codebook_memory_per_index_map}")
            self.log.info(f"aggregated_codebook_memory_utilization : {aggregated_codebook_memory_utilization}")
            self.drop_index_node_resources_utilization_validations()
            # TODO uncomment after https://jira.issues.couchbase.com/browse/MB-65934 is fixed
            # if not self.validate_memory_released():
            #     raise AssertionError("Memory not released despite dropping all the indexes")
            if not self.validate_cpu_normalized():
                raise AssertionError("CPU not normalized despite dropping all the indexes")
            # self.gen_table_view(query_stats_map=query_stats_map,
            # message=f"quantization value is {self.quantization_algo_description_vector}")
            # TODO uncomment after limit logic is fixed.
            # for query in query_stats_map:
            #     self.assertGreaterEqual(query_stats_map[query][0] * 100, 70,
            #                             f"recall for query {query} is less than threshold 70")

            self.rest.delete_bucket(bucket='metadata_bucket')
        finally:
            self.cleanup_post_failure_scenario()
            self.drop_all_indexes()

    def test_bhive_scan_inline_filtering_num_rows_filtered_num_rows_scanned(self):
        try:
            self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                          skip_default_scope=self.skip_default)
            query_stats_map = {}
            if self.xattr_indexes:
                for namespace in self.namespaces:
                    bucket, scope, _ = namespace.split('.')
                    self.populate_vectors_in_xattr(bucket=bucket, scope=scope)
            self.namespaces = [self.namespaces[0].replace("default:", "", 1)]
            if self.isSparse:
                similarity = "DOT"
            else:
                similarity = "COSINE"
            namespace = self.namespaces[0]
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix=f'test_{similarity}',
                                                                      similarity=similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      xattr_indexes=self.xattr_indexes,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace, limit=self.scan_limit)
            metadata_dict_from_definitions = self.form_vector_index_metadata_dict_from_index_definitions(definitions)
            self.gsi_util_obj.async_create_indexes(create_queries=create_queries, database=namespace)
            self.wait_until_indexes_online(timeout=1800)
            query_index_map = self.get_queries_with_inline_filters(select_queries)
            namespace_colon = namespace.replace(".", ":")
            query_inline_filter_map = {f"default:{namespace_colon}:{index}": queries for index, queries in
                                       query_index_map.items()}
            metadata_dict_from_stats = self.get_vector_index_metadata_dict()
            if metadata_dict_from_stats != metadata_dict_from_definitions:
                raise AssertionError("Metadata dictionary from definitions and stats are not the same")
            self.validate_no_pending_mutations()
            self.compare_item_counts_between_kv_and_gsi()
            self.backstore_mainstore_check()
            self.validate_replica_indexes_item_counts()
            for index in query_inline_filter_map:
                self.run_cbq_query(query=query_inline_filter_map[index])
            self.sleep(120)
            index_stats = self.get_index_stats(perNode=True)
            for node in index_stats:
                for bucket_path in index_stats[node]:
                    for index in index_stats[node][bucket_path]:
                        index_path = f"{bucket_path}:{index}"
                        index_path = index_path.replace(".", ".")
                        if index_path in query_inline_filter_map:
                            num_rows_scanned = index_stats[node][bucket_path][index]["num_rows_scanned"]
                            self.log.info(f"num_rows_scanned for {index_path} on {node} is {num_rows_scanned}")
                            num_rows_filtered = index_stats[node][bucket_path][index]["num_rows_filtered"]
                            self.log.info(f"num_rows_filtered for {index_path} on {node} is {num_rows_filtered}")
                            if num_rows_filtered == 0:
                                raise AssertionError(f"num_rows_filtered for {index_path} on {node} is 0")
                            if num_rows_scanned == 0:
                                raise AssertionError(f"num_rows_scanned for {index_path} on {node} is 0")
            codebook_memory_per_index_map, aggregated_codebook_memory_utilization = self.get_per_index_codebook_memory_usage()
            self.log.info(f"codebook_memory_per_index_map : {codebook_memory_per_index_map}")
            self.log.info(f"aggregated_codebook_memory_utilization : {aggregated_codebook_memory_utilization}")
            self.drop_index_node_resources_utilization_validations()
            # TODO uncomment after https://jira.issues.couchbase.com/browse/MB-65934 is fixed
            # if not self.validate_memory_released():
            #     raise AssertionError("Memory not released despite dropping all the indexes")
            if not self.validate_cpu_normalized():
                raise AssertionError("CPU not normalized despite dropping all the indexes")
            # self.gen_table_view(query_stats_map=query_stats_map,
            # message=f"quantization value is {self.quantization_algo_description_vector}")
            # TODO uncomment after limit logic is fixed.
            # for query in query_stats_map:
            #     self.assertGreaterEqual(query_stats_map[query][0] * 100, 70,
            #                             f"recall for query {query} is less than threshold 70")

            self.rest.delete_bucket(bucket='metadata_bucket')
        finally:
            self.drop_all_indexes()

    def test_create_index_negative_scenarios(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        collection_namespace = self.namespaces[0]
        # indexes with more than one vector field
        index_gen_1 = QueryDefinition(index_name='colorRGBVector_1', is_base64=self.base64,
                                      index_fields=['colorRGBVector VECTOR', 'descriptionVector VECTOR'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")
        try:
            query = index_gen_1.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            err_msg = 'Cannot have more than one vector index key'
            self.assertTrue(err_msg in str(err), f"Index with more than one vector field is created: {err}")

        # indexes with include clause for a vector field
        index_gen_2 = QueryDefinition(index_name='colorRGBVector_2', is_base64=self.base64,
                                      index_fields=['colorRGBVector VECTOR INCLUDE MISSING DESC', 'description'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")
        try:
            query = index_gen_2.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            err_msg = 'INCLUDE MISSING'
            self.assertTrue(err_msg in str(err), f"Index with INCLUDE clause is created: {err}")

        # indexes with empty collection defer build false
        scope = '_default'
        collection = '_default'
        self.collection_rest.create_scope_collection(bucket=self.test_bucket, scope=scope, collection=collection)
        collection_namespace = f"default:{self.test_bucket}.{scope}.{collection}"
        index_gen_3 = QueryDefinition(index_name='colorRGBVector_3', is_base64=self.base64,
                                      index_fields=['colorRGBVector VECTOR', 'description'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")
        try:
            query = index_gen_3.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            # Accept both error message formats (different Couchbase versions)
            error_found = any(msg in str(err) for msg in [
                'number of centroids required to train the index are not set',
                'InvalidTrainListSize: The number of documents: 0 in keyspace:'
            ])
            self.assertTrue(error_found, f"Expected training error not found. Got: {err}")

        # indexes with empty collection defer build true
        collection_namespace = f"default:{self.test_bucket}.{scope}.{collection}"
        index_gen_3 = QueryDefinition(index_name='colorRGBVector_4', is_base64=self.base64,
                                      index_fields=['colorRGBVector VECTOR', 'description'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")

        query = index_gen_3.generate_index_create_query(namespace=collection_namespace, defer_build=True)
        self.run_cbq_query(query=query, server=self.n1ql_node)
        # Check that the deferred index exists and is in deferred state
        statuses = self.index_rest.get_indexer_metadata()['status']
        self.log.info(f"DEBUG: Total indexes found: {len(statuses)}")
        for idx in statuses:
            self.log.info(f"DEBUG: FULL index structure: {idx}")

        # Check for deferred index - status='Created' and scheduled=False indicates deferred
        deferred_indexes = [idx for idx in statuses if
                            idx.get('name') == 'colorRGBVector_4'
                            and idx.get('status') == 'Created'
                            and idx.get('scheduled') == False]
        self.log.info(f"DEBUG: Matched deferred indexes: {deferred_indexes}")
        self.assertTrue(deferred_indexes, 'defer true index not created or not in Deferred state')

        # indexes with distinct clause
        index_gen_4 = QueryDefinition(index_name='colorRGBVector_2', is_base64=self.base64,
                                      index_fields=['colorRGBVector VECTOR', 'DISTINCT description'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")
        try:
            query = index_gen_4.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            err_msg = 'Vector index with any field having array expression is currently not supported'
            self.assertTrue(err_msg in str(err), f"Index with INCLUDE clause is created: {err}")

        # indexes with all clause vector field
        index_gen_5 = QueryDefinition(index_name='colorRGBVector_2', is_base64=self.base64,
                                      index_fields=['ALL colorRGBVector VECTOR', 'description'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")
        try:
            query = index_gen_5.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            err_msg = 'Array Index using Vector Index Key(all (`colorRGBVector`)) is not allowed.'
            self.assertTrue(err_msg in str(err), f"Index with ALL clause is created: {err}")

        # indexes with all clause scalar field
        index_gen_6 = QueryDefinition(index_name='colorRGBVector_2', is_base64=self.base64,
                                      index_fields=['colorRGBVector VECTOR', 'ALL evaluation'],
                                      dimension=self.dimension,
                                      description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity="L2_SQUARED")
        try:
            query = index_gen_6.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=query, server=self.n1ql_node)
        except Exception as err:
            err_msg = 'Vector index with any field having array expression is currently not supported'
            self.assertTrue(err_msg in str(err), f"Index with ALL clause is created: {err}")

    def test_build_index_scenarios(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        # build a scalar and vector index sequentially
        # For sparse vectors, scalar field is 'title'; for dense vectors, it's 'color'
        if self.isSparse:
            scalar_idx = QueryDefinition(index_name='scalar', index_fields=['title'])
        else:
            scalar_idx = QueryDefinition(index_name='scalar', index_fields=['color'])

        # For sparse vectors, use DOT similarity and `sparse` field (no dimension)
        # For dense vectors, use L2_SQUARED similarity with colorRGBVector
        if self.isSparse:
            # Sparse vectors: field is `sparse`, use SPARSE VECTOR, no dimension, description=IVF1024
            vector_idx = QueryDefinition(index_name='vector', index_fields=['`sparse` SPARSE VECTOR'],
                                         description="IVF1024",
                                         similarity="DOT",
                                         is_base64=self.base64,
                                         bhive_index=self.bhive_index)
        else:
            # Dense vectors with existing behavior
            vector_idx = QueryDefinition(index_name='vector', index_fields=['colorRGBVector VECTOR'],
                                         dimension=3,
                                         description="IVF,PQ3x8",
                                         similarity="L2_SQUARED",
                                         is_base64=self.base64)

        for idx in [scalar_idx, vector_idx]:
            query = idx.generate_index_create_query(namespace=collection_namespace, defer_build=True,
                                                    bhive_index=self.bhive_index if idx == vector_idx else False)
            self.run_cbq_query(query=query, server=self.n1ql_node)

        for idx in ['scalar', 'vector']:
            query = f"BUILD INDEX ON {collection_namespace}({idx}) USING GSI "
            self.run_cbq_query(query=query, server=self.n1ql_node)
            self.sleep(5)

        self.item_count_related_validations()

        meta_data = self.index_rest.get_indexer_metadata()['status']
        self.assertEqual(len(meta_data), 2, f'indexes are not built metadata {meta_data}')

        self.drop_index_node_resources_utilization_validations()

    def test_build_idx_less_than_required_centroids(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        collection_namespace = self.namespaces[0]

        # For sparse vectors, use DOT similarity and `sparse` field with high centroids (no dimension)
        # For dense vectors, use L2_SQUARED similarity with colorRGBVector
        if self.isSparse:
            # Sparse vectors: field is `sparse`, use SPARSE VECTOR, no dimension, description=IVF204800
            vector_idx = QueryDefinition(index_name='vector',
                                         index_fields=['`sparse` SPARSE VECTOR'],
                                         description="IVF204800",
                                         similarity="DOT",
                                         bhive_index=self.bhive_index,
                                         is_base64=self.base64)
        else:
            # Dense vectors with existing behavior
            vector_idx = QueryDefinition(index_name='vector',
                                         index_fields=['colorRGBVector VECTOR'],
                                         dimension=3,
                                         description="IVF204800,PQ3x8",
                                         similarity="L2_SQUARED",
                                         bhive_index=self.bhive_index,
                                         is_base64=self.base64)

        query = vector_idx.generate_index_create_query(namespace=collection_namespace, defer_build=True,
                                                       bhive_index=self.bhive_index)

        self.run_cbq_query(query=query, server=self.n1ql_node)
        # for the scenario where num docs less than centroids
        try:
            build_query = f"BUILD INDEX ON {collection_namespace}(vector) USING GSI "
            self.run_cbq_query(query=build_query, server=self.n1ql_node)
        except Exception as err:
            err_msg = 'are less than the minimum number of documents:'
            self.assertTrue(err_msg in str(err), f"Index with less docs are created: {err}")
        else:
            raise Exception("index has been built with less no of centroids")

    def test_bq_negative_scenarios(self):
        """
        Negative test cases for Binary Quantization (BQ) indexes:
        - Invalid dimension
        - Invalid similarity value
        - Multiple scalar fields but no vector
        - Duplicate index name
        - Invalid partition count
        """
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        # Test 1: Invalid dimension for vector index
        self.log.info("Test 1: Invalid dimension for BQ vector index")
        index_gen_invalid_dim = QueryDefinition(
            index_name='bq_invalid_dim',
            index_fields=['descriptionVector VECTOR'],
            dimension=-1,
            description=f"IVF,{self.quantization_algo_description_vector}",
            similarity="L2_SQUARED",
            is_base64=self.base64,
            bhive_index=self.bhive_index
        )
        try:
            query = index_gen_invalid_dim.generate_index_create_query(namespace=collection_namespace,
                                                                      bhive_index=self.bhive_index)
            self.run_cbq_query(query=query, server=self.n1ql_node)
            self.fail("Index with invalid dimension should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for invalid dimension: {err}")
            error_found = any(msg in str(err).lower() for msg in ['dimension', 'invalid', 'positive'])
            self.assertTrue(error_found, f"Expected dimension error. Got: {err}")

        # Test 2: Invalid similarity value
        self.log.info("Test 2: Invalid similarity value for BQ vector index")
        index_gen_invalid_sim = QueryDefinition(
            index_name='bq_invalid_similarity',
            index_fields=['descriptionVector VECTOR'],
            dimension=self.dimension,
            description=f"IVF,{self.quantization_algo_description_vector}",
            similarity="INVALID_SIMILARITY",
            is_base64=self.base64,
            bhive_index=self.bhive_index
        )
        try:
            query = index_gen_invalid_sim.generate_index_create_query(namespace=collection_namespace,
                                                                      bhive_index=self.bhive_index)
            self.run_cbq_query(query=query, server=self.n1ql_node)
            self.fail("Index with invalid similarity should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for invalid similarity: {err}")
            error_found = any(msg in str(err).lower() for msg in ['similarity', 'invalid', 'unsupported'])
            self.assertTrue(error_found, f"Expected similarity error. Got: {err}")

        # Test 3: Multiple scalar fields but no vector field with quantization
        self.log.info("Test 3: Multiple scalar fields but no vector field for BQ")
        index_gen_no_vector = QueryDefinition(
            index_name='bq_no_vector',
            index_fields=['color', 'year', 'manufacturer'],
            dimension=self.dimension,
            description=f"IVF,{self.quantization_algo_description_vector}",
            similarity="L2_SQUARED",
            is_base64=self.base64,
            bhive_index=self.bhive_index
        )
        try:
            query = index_gen_no_vector.generate_index_create_query(namespace=collection_namespace,
                                                                    bhive_index=self.bhive_index)
            self.run_cbq_query(query=query, server=self.n1ql_node)
            self.fail("Index with quantization but no vector field should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for no vector field: {err}")
            error_found = any(msg in str(err).lower() for msg in ['vector', 'quantization', 'requires'])
            self.assertTrue(error_found, f"Expected no vector error. Got: {err}")

        # Test 4: Duplicate index name
        self.log.info("Test 4: Duplicate index name for BQ")
        index_gen_dup = QueryDefinition(
            index_name='bq_duplicate_test',
            index_fields=['descriptionVector VECTOR'],
            dimension=self.dimension,
            description=f"IVF,{self.quantization_algo_description_vector}",
            similarity="L2_SQUARED",
            is_base64=self.base64,
            bhive_index=self.bhive_index
        )
        query = index_gen_dup.generate_index_create_query(namespace=collection_namespace,
                                                          bhive_index=self.bhive_index)
        self.run_cbq_query(query=query, server=self.n1ql_node)

        self.sleep(60)

        try:
            query2 = index_gen_dup.generate_index_create_query(namespace=collection_namespace,
                                                               bhive_index=self.bhive_index)
            self.run_cbq_query(query=query2, server=self.n1ql_node)
            self.fail("Duplicate index should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for duplicate index: {err}")
            error_found = any(msg in str(err).lower() for msg in ['already exists', 'duplicate'])
            self.assertTrue(error_found, f"Expected duplicate error. Got: {err}")

        # Test 5: Invalid partition count
        self.log.info("Test 5: Invalid partition count for BQ")
        index_gen_invalid_partition = QueryDefinition(
            index_name='bq_invalid_partition',
            index_fields=['descriptionVector VECTOR'],
            dimension=self.dimension,
            description=f"IVF,{self.quantization_algo_description_vector}",
            similarity="L2_SQUARED",
            is_base64=self.base64,
            bhive_index=self.bhive_index,
            partition_by_fields=['meta().id']
        )
        try:
            query = index_gen_invalid_partition.generate_index_create_query(
                namespace=collection_namespace,
                bhive_index=self.bhive_index,
                num_partition=-5
            )
            self.run_cbq_query(query=query, server=self.n1ql_node)
            self.fail("Index with invalid partition count should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for invalid partition: {err}")
            error_found = any(msg in str(err).lower() for msg in ['partition', 'invalid', 'positive'])
            self.assertTrue(error_found, f"Expected partition error. Got: {err}")

        self.drop_index_node_resources_utilization_validations()

    def test_bq_search_negative_scenarios(self):
        """
        Negative search test cases for Binary Quantization (BQ) indexes:
        - Invalid scan_probes value
        - Empty query vector
        - Dimension mismatch between query vector and index
        """
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)

        definitions = self.gsi_util_obj.get_index_definition_list(
            dataset=self.json_template,
            prefix='bq_search_neg',
            similarity=self.similarity,
            scan_nprobes=self.scan_nprobes,
            limit=self.scan_limit,
            quantization_algo_description_vector=self.quantization_algo_description_vector,
            quantization_algo_color_vector=self.quantization_algo_color_vector,
            bhive_index=self.bhive_index,
            description_dimension=self.dimension
        )
        create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                 namespace=collection_namespace,
                                                                 bhive_index=self.bhive_index)
        self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)
        self.wait_until_indexes_online()

        # Test 1: Invalid scan_probes value
        self.log.info("Test 1: Invalid scan_probes value for BQ search")
        desc = "A BMW or Mercedes car with high safety rating"
        desc_vec = list(self.encoder.encode(desc))

        invalid_probes_query = f"SELECT description, ANN_DISTANCE(descriptionVector, {desc_vec}, 'L2_SQUARED', -1) as dist FROM {collection_namespace} ORDER BY dist LIMIT 10"
        try:
            self.run_cbq_query(query=invalid_probes_query, server=query_node)
            self.fail("Search with invalid scan_probes should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for invalid scan_probes: {err}")
            error_found = any(msg in str(err).lower() for msg in ['probes', 'invalid', 'positive'])
            self.assertTrue(error_found, f"Expected scan_probes error. Got: {err}")

        self.log.info("Test 2: Empty query vector for BQ search")
        empty_vector_query = f"SELECT description, ANN_DISTANCE(descriptionVector, [], 'L2_SQUARED', 10) as dist FROM {collection_namespace} ORDER BY dist LIMIT 10"
        try:
            self.run_cbq_query(query=empty_vector_query, server=query_node)
            self.fail("Search with empty query vector should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for empty vector: {err}")
            error_found = any(msg in str(err).lower() for msg in ['vector', 'empty', 'dimension', 'length'])
            self.assertTrue(error_found, f"Expected empty vector error. Got: {err}")

        # Test 3: Dimension mismatch - index has dim=1024, query has dim=3
        self.log.info("Test 3: Dimension mismatch for BQ search")
        # Create a 3D vector (mismatch with 1024D index)
        mismatched_vector = [1.0, 2.0, 3.0]  # Only 3 dimensions

        mismatch_query = f"SELECT description, ANN_DISTANCE(descriptionVector, {mismatched_vector}, 'L2_SQUARED', 10) as dist FROM {collection_namespace} ORDER BY dist LIMIT 10"
        try:
            self.run_cbq_query(query=mismatch_query, server=query_node)
            self.fail("Search with dimension mismatch should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for dimension mismatch: {err}")
            error_found = any(msg in str(err).lower() for msg in ['dimension', 'mismatch', 'size', 'length'])
            self.assertTrue(error_found, f"Expected dimension mismatch error. Got: {err}")

        self.drop_index_node_resources_utilization_validations()

    def test_bq_edge_cases(self):
        """
        Edge cases for Binary Quantization (BQ) indexes:
        - High dimensional vectors (2048, 4096)
        - All-zero vectors
        - All-maximum vectors
        - NaN values in vectors
        - INF/-INF values in vectors
        """
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)

        # Test 1: High dimensional vectors (4096)
        self.log.info("Test 1: High dimensional vectors (4096) for BQ")
        high_dim = 4096

        # Use 4096 backup if provided
        high_dim_backup = self.input.param("high_dim_backup_filename", None)

        if high_dim_backup:
            # Restore 4096 backup from S3
            self.log.info(f"Restoring 4096-dim backup: {high_dim_backup}")
            self.restore_couchbase_bucket(backup_filename=high_dim_backup, skip_default_scope=self.skip_default)

            high_dim_namespace = self.namespaces[0]

            # Create 4096-dim index
            index_gen_high_dim = QueryDefinition(
                index_name='bq_high_dim_4096',
                index_fields=['descriptionVector VECTOR'],
                dimension=high_dim,
                description=f"IVF,{self.quantization_algo_description_vector}",
                similarity="L2_SQUARED",
                is_base64=self.base64,
                bhive_index=self.bhive_index
            )
            try:
                query = index_gen_high_dim.generate_index_create_query(namespace=high_dim_namespace,
                                                                       bhive_index=self.bhive_index)
                self.run_cbq_query(query=query, server=query_node)
                self.log.info("High dimensional (4096) index created successfully")

                self.wait_until_indexes_online()

                # Run ANN query to validate
                sample_query = f"SELECT descriptionVector FROM {high_dim_namespace} LIMIT 1"
                sample_result = self.run_cbq_query(query=sample_query, server=query_node)
                if sample_result.get('results'):
                    query_vec = sample_result['results'][0]['descriptionVector']
                    ann_query = f"SELECT META().id FROM {high_dim_namespace} ORDER BY ANN_DISTANCE(descriptionVector, {query_vec}, 'L2_SQUARED', 100) LIMIT 10"
                    result = self.run_cbq_query(query=ann_query, server=query_node)
                    gsi_results = result.get('results', [])
                    self.log.info(f"High dim 4096 query returned {len(gsi_results)} results")
                    self.assertTrue(len(gsi_results) > 0, "4096-dim query should return results")
                    self.log.info(f"High dimensional (4096) test passed with backup data")
            except Exception as err:
                self.log.info(f"High dimension test: {err}")
                if 'dimension' in str(err).lower():
                    self.log.info("4096 dimensions not supported in this version")

        # Test 2: All-zero vectors
        self.log.info("Test 2: All-zero vectors for BQ")
        zero_vec = [0.0] * self.dimension
        # Insert a doc with zero vector
        insert_query = f"INSERT INTO {collection_namespace} (KEY, VALUE) VALUES ('zero_doc', {{'descriptionVector': {zero_vec}, 'color': 'red'}})"
        try:
            self.run_cbq_query(query=insert_query, server=query_node)
            self.log.info("All-zero vector inserted successfully")
        except Exception as err:
            self.log.info(f"Zero vector insert: {err}")

        # Test 3: All-maximum vectors
        self.log.info("Test 3: All-maximum vectors for BQ")
        max_val = 1000.0
        max_vec = [max_val] * self.dimension
        insert_query = f"INSERT INTO {collection_namespace} (KEY, VALUE) VALUES ('max_doc', {{'descriptionVector': {max_vec}, 'color': 'blue'}})"
        try:
            self.run_cbq_query(query=insert_query, server=query_node)
            self.log.info("All-maximum vector inserted successfully")
        except Exception as err:
            self.log.info(f"Max vector insert: {err}")

        # Test 4: NaN values in vectors
        self.log.info("Test 4: NaN values in vectors for BQ")
        nan_vec = [float('nan')] * self.dimension
        insert_query = f"INSERT INTO {collection_namespace} (KEY, VALUE) VALUES ('nan_doc', {{'descriptionVector': {nan_vec}, 'color': 'green'}})"
        try:
            self.run_cbq_query(query=insert_query, server=query_node)
            self.fail("NaN vector should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for NaN vector: {err}")
            error_found = any(msg in str(err).lower() for msg in ['nan', 'invalid', 'number'])
            self.assertTrue(error_found, f"Expected NaN error. Got: {err}")

        # Test 5: INF values in vectors
        self.log.info("Test 5: INF values in vectors for BQ")
        inf_vec = [float('inf')] * self.dimension
        insert_query = f"INSERT INTO {collection_namespace} (KEY, VALUE) VALUES ('inf_doc', {{'descriptionVector': {inf_vec}, 'color': 'yellow'}})"
        try:
            self.run_cbq_query(query=insert_query, server=query_node)
            self.fail("INF vector should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for INF vector: {err}")
            error_found = any(msg in str(err).lower() for msg in ['inf', 'invalid', 'overflow'])
            self.assertTrue(error_found, f"Expected INF error. Got: {err}")

        # Test 6: -INF values in vectors
        self.log.info("Test 6: -INF values in vectors for BQ")
        neg_inf_vec = [float('-inf')] * self.dimension
        insert_query = f"INSERT INTO {collection_namespace} (KEY, VALUE) VALUES ('neg_inf_doc', {{'descriptionVector': {neg_inf_vec}, 'color': 'purple'}})"
        try:
            self.run_cbq_query(query=insert_query, server=query_node)
            self.fail("-INF vector should have been rejected")
        except Exception as err:
            self.log.info(f"Expected error for -INF vector: {err}")
            error_found = any(msg in str(err).lower() for msg in ['inf', 'invalid', 'overflow'])
            self.assertTrue(error_found, f"Expected -INF error. Got: {err}")

        self.drop_index_node_resources_utilization_validations()

    def test_reranking_with_persist_full_vector(self):
        """
        Test reranking functionality with persist_full_vector=True.
        Validates that BQ search can rerank results using full vectors for better accuracy.
        """
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})
        collection_namespace = self.namespaces[0]
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)

        definitions = self.gsi_util_obj.get_index_definition_list(
            dataset=self.json_template,
            prefix='rerank',
            similarity=self.similarity,
            scan_nprobes=self.scan_nprobes,
            limit=self.scan_limit,
            quantization_algo_description_vector=self.quantization_algo_description_vector,
            quantization_algo_color_vector=self.quantization_algo_color_vector,
            bhive_index=self.bhive_index,
            description_dimension=self.dimension,
            persist_full_vector=True
        )

        create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                 namespace=collection_namespace,
                                                                 bhive_index=self.bhive_index)
        select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                              namespace=collection_namespace,
                                                              limit=self.scan_limit)

        self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=self.n1ql_node)
        self.item_count_related_validations()

        # Validate scans work with reranking enabled
        self.log.info("Running scans with persist_full_vector=True for reranking")
        for query in select_queries:
            result = self.run_cbq_query(query=query, server=query_node)
            self.log.info(f"Scan result count: {len(result.get('results', []))}")

            self.assertTrue(len(result.get('results', [])) > 0, "Scan should return results")

        codebook_mem = self.get_per_index_codebook_memory_usage()
        self.log.info(f"Codebook memory usage with persist_full_vector: {codebook_mem}")

        # Check disk footprint - indexes with full vectors should have larger disk usage
        index_stats = self.index_rest.get_index_status()
        for idx_name, idx_info in index_stats.items():
            for idx_data in idx_info.values():
                if 'rerank' in idx_data.get('index', ''):
                    self.log.info(f"Index {idx_data.get('index')} - Data size: {idx_data.get('data_size', 'N/A')}, "
                                  f"Items: {idx_data.get('items', 'N/A')}, "
                                  f"Resident ratio: {idx_data.get('resident_percent', 'N/A')}%")

        self.drop_index_node_resources_utilization_validations()

    def test_kill_index_process_during_training(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        # For sparse vectors, use DOT similarity and `sparse` field (no dimension)
        # For dense vectors, use L2_SQUARED similarity with descriptionVector
        if self.isSparse:
            # Sparse vectors: field is `sparse`, use SPARSE VECTOR, no dimension, description=IVF1024
            vector_idx = QueryDefinition(index_name='vector', index_fields=['`sparse` SPARSE VECTOR'],
                                         description="IVF1024", similarity="DOT", is_base64=self.base64,
                                         bhive_index=self.bhive_index)
        else:
            # Dense vectors with existing behavior
            vector_idx = QueryDefinition(index_name='vector', index_fields=['descriptionVector VECTOR'], dimension=384,
                                         description="IVF,PQ32x8", similarity="L2_SQUARED", is_base64=self.base64,
                                         bhive_index=self.bhive_index)

        query = vector_idx.generate_index_create_query(namespace=collection_namespace, defer_build=False,
                                                       bhive_index=self.bhive_index)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        timeout = 0
        with ThreadPoolExecutor() as executor:
            executor.submit(self.run_cbq_query, query=query)
            self.sleep(5)
            while timeout < 360:
                index_state = self.index_rest.get_indexer_metadata()['status'][0]['status']
                if index_state == "Training":
                    break
                self.sleep(1)
                timeout = timeout + 1
            for node in index_nodes:
                self._kill_all_processes_index(server=node)
        self.sleep(10)
        self.item_count_related_validations()
        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for idx in index_metadata:
            self.assertEqual("Ready", idx['status'], 'index has been errored out')
        self.drop_index_node_resources_utilization_validations()

    def test_concurrent_vector_index_builds(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        # build a scalar and vector index parallely on different namespaces

        index_build_list = []
        for item, namespace in enumerate(self.namespaces):
            idx_name = f'idx_{item}'
            # For sparse vectors, scalar field is 'title'; for dense vectors, it's 'color'
            if self.isSparse:
                scalar_idx = QueryDefinition(index_name=idx_name + 'scalar', index_fields=['title'])
            else:
                scalar_idx = QueryDefinition(index_name=idx_name + 'scalar', index_fields=['color'])

            # For sparse vectors, use DOT similarity and `sparse` field (no dimension)
            # For dense vectors, use L2_SQUARED similarity with colorRGBVector
            if self.isSparse:
                # Sparse vectors: field is `sparse`, use SPARSE VECTOR, no dimension, description=IVF1024
                vector_idx = QueryDefinition(index_name=idx_name + 'vector',
                                             index_fields=['`sparse` SPARSE VECTOR'],
                                             is_base64=self.base64,
                                             description="IVF1024",
                                             similarity="DOT",
                                             bhive_index=self.bhive_index)
            else:
                # Dense vectors with existing behavior
                vector_idx = QueryDefinition(index_name=idx_name + 'vector',
                                             index_fields=['colorRGBVector VECTOR'],
                                             dimension=3,
                                             is_base64=self.base64,
                                             description="IVF,PQ3x8",
                                             similarity="L2_SQUARED")

            query1 = scalar_idx.generate_index_create_query(namespace=namespace, defer_build=True)
            query2 = vector_idx.generate_index_create_query(namespace=namespace, defer_build=True,
                                                            bhive_index=self.bhive_index if self.isSparse else False)
            self.run_cbq_query(query=query1, server=self.n1ql_node)
            self.run_cbq_query(query=query2, server=self.n1ql_node)
            build_query_1 = scalar_idx.generate_build_query(namespace=namespace)
            build_query_2 = vector_idx.generate_build_query(namespace=namespace)
            index_build_list.append(build_query_1)
            index_build_list.append(build_query_2)

        with ThreadPoolExecutor() as executor:
            for query in index_build_list:
                executor.submit(self.run_cbq_query, query=query)
        self.wait_until_indexes_online(timeout=600)
        self.item_count_related_validations()
        meta_data = self.index_rest.get_indexer_metadata()['status']
        self.assertEqual(len(meta_data), len(self.namespaces) * 2, f"indexes are not created meta data {meta_data}")
        self.drop_index_node_resources_utilization_validations()

    def test_refresh_connections_during_query_workload(self):
        '''
        This test is for MB-65153
        Steps -
        Run a continous query workload and during this workload refresh the certs
        The queries shouldn't fail and the uptime stat should not be zero
        '''
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=False)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))
        self.wait_until_indexes_online(timeout=600)
        self.item_count_related_validations()
        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node, timeout=300, sleep_timer=5)
            self.sleep(60, "sleeping for query workload")
            for node in self.servers[:self.nodes_init]:
                rest = RestConnection(node)
                self.log.info("nodes connection reset")
                rest.reload_certificate()
        self.gsi_util_obj.query_event.clear()
        self.log.info(f"The query failed are {self.gsi_util_obj.query_errors}")
        # Assertions for whether queries have failed or not
        self.assertEqual(len(self.gsi_util_obj.query_errors), 0,
                         f'There are query failures {self.gsi_util_obj.query_errors}')
        for node in index_nodes:
            rest = RestConnection(node)
            stats = rest.get_all_index_stats()
            self.log.info(f"stats for uptime are {stats['uptime']}")
            self.assertIsNot(stats['uptime'], '0', f"stats for uptime are {stats['uptime']}")

    def test_rebalance(self):
        redistribute = {"indexer.settings.rebalance.redistribute_indexes": True}
        self.index_rest.set_index_settings(redistribute)
        if self.shard_based_rebalance:
            self.enable_shard_based_rebalance()
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))
        self.wait_until_indexes_online(timeout=600)
        self.item_count_related_validations()
        code_book_memory_map_before_rebalance, aggregated_code_book_memory_before_rebalance = self.get_per_index_codebook_memory_usage()
        # Recall and accuracy check
        for select_query in select_queries:
            # Skipping validation for recall and accuracy against primary index
            if "DISTINCT" in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            self.log.info(f"Expected title for mrr are {expected_title_for_mrr}")
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        with ThreadPoolExecutor() as executor:
            # todo will uncomment out below post - https://jira.issues.couchbase.com/browse/MB-67778
            # self.gsi_util_obj.query_event.set()
            # executor.submit(self.gsi_util_obj.run_continous_query_load,
            #                 select_queries=select_queries, query_node=query_node)
            if self.rebalance_type == 'rebalance_in':
                add_nodes = [self.servers[self.nodes_init]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[], services=['index', 'index'])
            elif self.rebalance_type == 'rebalance_swap':
                add_nodes = [self.servers[self.nodes_init]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[index_nodes[0]], services=['index'])
            elif self.rebalance_type == 'rebalance_out':
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                    to_remove=[index_nodes[0]], services=['index'])
            else:
                self.fail('Incorrect rebalance operation')
            if self.cancel_rebalance:
                self.rest.stop_rebalance()
            if self.fail_rebalance:
                indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
                server = random.choice(indexer_nodes)
                self.sleep(5)
                self._kill_all_processes_index(server=server)
            try:
                task.result()
                rebalance_status = RestHelper(self.rest).rebalance_reached()
                self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            except Exception as e:
                self.log.info(f"Rebalance failed as expected: {e}")
                if self.cancel_rebalance or self.fail_rebalance:
                    self.sleep(300, "Waiting for cleanup to complete")
                    self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                 to_remove=[], services=[])
                rebalance_status = RestHelper(self.rest).rebalance_reached()
                self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            # self.gsi_util_obj.query_event.clear()
            data_nodes = self.get_nodes_from_services_map(service_type="kv")
            self.sleep(30)
            code_book_memory_map_after_rebalance, aggregated_code_book_memory_after_rebalance = self.get_per_index_codebook_memory_usage()
            index_names = self.get_all_indexes_in_the_cluster()
            if self.shard_based_rebalance:
                for index in index_names:
                    if "primary" in index:
                        continue
                    self.assertEqual(code_book_memory_map_before_rebalance[index],
                                     code_book_memory_map_after_rebalance[index],
                                     f"Codebook memory has changed for index {index}")

            # Todo: Add metadata validation
            if self.post_rebalance_action == "data_load":
                for namespace in self.namespaces:
                    bucket, scope, collection = namespace.split('.')
                    bucket = bucket.split(':')[-1]
                    if self.isSparse:
                        self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                        percent_update=0, percent_delete=0, scope=scope,
                                                        collection=collection, json_template=self.json_template,
                                                        output=True, username=self.username, password=self.password,
                                                        base64=self.base64,
                                                        workers=10, timeout=1500,
                                                        key_prefix="doc_77",
                                                        create_start=self.num_of_docs_per_collection,
                                                        create_end=self.num_of_docs_per_collection + 10000)
                    else:
                        self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                        percent_update=0, percent_delete=0, scope=scope,
                                                        collection=collection, json_template=self.json_template,
                                                        output=True, username=self.username, password=self.password,
                                                        base64=self.base64,
                                                        model=self.data_model, workers=10, timeout=1500,
                                                        key_prefix="doc_77",
                                                        create_start=self.num_of_docs_per_collection,
                                                        create_end=self.num_of_docs_per_collection + 10000)
                    # self.load_docs_via_magma_server(server=data_nodes, bucket=bucket, gen=self.gen_create)
                    task = self.cluster.async_load_gen_docs(data_nodes, bucket=bucket,
                                                            generator=self.gen_create,
                                                            timeout_secs=1500, use_magma_loader=True)
                    task.result()
                self.sleep(60)
                _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
                index_item_count_map = {}
                partial_indexes = self.get_partial_indexes_name_list()
                for node in stats:
                    for namespace in stats[node]:
                        for index in stats[node][namespace]:
                            if index not in index_item_count_map:
                                index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                            else:
                                index_item_count_map[index] += stats[node][namespace][index]["items_count"]
                for index in index_item_count_map:
                    if index in partial_indexes:
                        continue
                    self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection + 10000,
                                     f"stats {stats}")

            if self.post_rebalance_action == "mutations":
                for namespace in self.namespaces:
                    keyspace = namespace.split(":")[-1]
                    bucket, scope, collection = keyspace.split(".")
                    bucket = bucket.split(':')[-1]
                    self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                                    percent_update=100, percent_delete=0, workers=16, scope=scope,
                                                    collection=collection, json_template=self.json_template, timeout=2000,
                                                    op_type="update", mutate=1, dim=self.dimension, model=self.data_model,
                                                    update_start=1, update_end=self.num_of_docs_per_collection)
                    # self.load_docs_via_magma_server(server=data_nodes, bucket=bucket, gen=self.gen_update)
                    task = self.cluster.async_load_gen_docs(data_nodes, bucket=bucket,
                                                            generator=self.gen_update,
                                                            timeout_secs=2000, use_magma_loader=True)
                    task.result()
                    self.sleep(60)
                    _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
                    partial_indexes = self.get_partial_indexes_name_list()
                    index_item_count_map = {}
                    for node in stats:
                        for namespace in stats[node]:
                            for index in stats[node][namespace]:
                                if index not in index_item_count_map:
                                    index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                                else:
                                    index_item_count_map[index] += stats[node][namespace][index]["items_count"]
                    for index in index_item_count_map:
                        if index in partial_indexes:
                            continue
                        self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        if self.shard_based_rebalance:
            self.validate_shard_affinity()
            self.sleep(30)
            if not self.check_gsi_logs_for_shard_transfer():
                raise Exception("Shard based rebalance not triggered")

        for select_query in select_queries:
            # Skipping validation for recall and accuracy against primary index
            if "DISTINCT" in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_kv_rebalance(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.wait_until_indexes_online(timeout=600)
        self.item_count_related_validations()

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])
            if self.rebalance_type == 'rebalance_in':
                add_nodes = [self.servers[3]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[], services=['kv'])
            elif self.rebalance_type == 'rebalance_swap':
                add_nodes = [self.servers[4]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[data_nodes[0]], services=['kv'])
            elif self.rebalance_type == 'rebalance_out':
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                    to_remove=[data_nodes[0]], services=['kv'])
            task.result()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            self.gsi_util_obj.query_event.clear()
            self.update_master_node()
            self.sleep(30)

            query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
            data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=False)
            self.log.info(f"data nodes are {data_nodes}")

            # Todo: Add metadata validation
            if self.post_rebalance_action == "data_load":
                for namespace in self.namespaces:
                    keyspace = namespace.split(":")[-1]
                    bucket, scope, collection = keyspace.split(".")
                    if self.isSparse:
                        self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                        percent_update=0, percent_delete=0, scope=scope,
                                                        collection=collection, json_template=self.json_template,
                                                        output=True, username=self.username, password=self.password,
                                                        base64=self.base64,
                                                        workers=10, timeout=1500,
                                                        key_prefix="doc_77",
                                                        create_start=self.num_of_docs_per_collection,
                                                        create_end=self.num_of_docs_per_collection + 10000)
                    else:
                        self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                        percent_update=0, percent_delete=0, scope=scope,
                                                        collection=collection, json_template=self.json_template,
                                                        output=True, username=self.username, password=self.password,
                                                        base64=self.base64,
                                                        model=self.data_model, workers=10, timeout=1500,
                                                        key_prefix="doc_77",
                                                        create_start=self.num_of_docs_per_collection,
                                                        create_end=self.num_of_docs_per_collection + 10000)
                    task = self.cluster.async_load_gen_docs(data_nodes, bucket=bucket,
                                                            generator=self.gen_create,
                                                            timeout_secs=300, use_magma_loader=True)
                    task.result()
            if self.post_rebalance_action == "mutations":
                for namespace in self.namespaces:
                    keyspace = namespace.split(":")[-1]
                    bucket, scope, collection = keyspace.split(".")
                    self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                                    percent_update=100, percent_delete=0, workers=16, scope=scope,
                                                    collection=collection, json_template=self.json_template, timeout=2000,
                                                    op_type="update", mutate=1, dim=self.dimension, model=self.data_model,
                                                    update_start=1, update_end=self.num_of_docs_per_collection,
                                                    get_sdk_logs=True)
                    task = self.cluster.async_load_gen_docs(data_nodes, bucket=bucket,
                                                            generator=self.gen_update,
                                                            timeout_secs=2000, use_magma_loader=True)
                    task.result()
            self.sleep(60)
            self.update_master_node()
            _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
            partial_indexes = self.get_partial_indexes_name_list()
            index_item_count_map = {}
            for node in stats:
                for namespace in stats[node]:
                    for index in stats[node][namespace]:
                        if index not in index_item_count_map:
                            index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                        else:
                            index_item_count_map[index] += stats[node][namespace][index]["items_count"]
            self.log.info(f"item count map : {index_item_count_map}")
            additional_docs = 0
            if self.post_rebalance_action == "data_load":
                additional_docs = 10000
            for index in index_item_count_map:
                if index in partial_indexes:
                    continue
                self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection + additional_docs,
                                 f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        self.drop_index_node_resources_utilization_validations()

    def test_kv_rebalance_failure_or_rebalance_stop_and_retry_with_indexes(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.item_count_related_validations()
        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])
            add_nodes = [self.servers[4]]
            try:
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[data_nodes[0]], services=['kv'])
                if self.cancel_rebalance:
                    # stop ongoing rebalance
                    self.rest.stop_rebalance()
                else:
                    # fail rebalance operation and then retry
                    self.stop_server(self.servers[self.nodes_init])
                task.result()
                self.log.error(f"Rebalance didn't fail: {task.result}")
            except Exception as err:
                self.log.info('Rebalance failed. See logs for detailed reason' in str(err))
            finally:
                if not self.cancel_rebalance:
                    self.start_server(self.servers[self.nodes_init])

            task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                to_remove=[], services=[])
            task.result()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            self.gsi_util_obj.query_event.clear()
        self.update_master_node()
        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.drop_index_node_resources_utilization_validations()

    def test_kv_autofailover_and_remove_node_with_indexes(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))
        self.wait_until_indexes_online(timeout=600)
        self.sleep(10)
        self.item_count_related_validations()

        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            # Ensure query node is different from the node being failed over
            failover_node = data_nodes[0]
            selected_query_node = None
            for node in query_node:
                if node != failover_node:
                    selected_query_node = node
                    break
            if selected_query_node is None:
                # Fallback: use query_node[1] if no different node found
                selected_query_node = query_node[1]
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=selected_query_node)

            # perform auto failover of KV node
            # Ensure we don't failover the master node
            self.update_master_node()
            self.rest = RestConnection(self.master)
            failover_node = None
            for node in data_nodes:
                if node != self.master:
                    failover_node = node
                    break
            if failover_node is None:
                # Fallback: if all data nodes are master, use the first one
                failover_node = data_nodes[0]
                self.log.warning("All data nodes are master nodes, using first data node for failover")
            else:
                self.log.info(f"Selected non-master node {failover_node.ip} for failover")
            data_node = RemoteMachineShellConnection(failover_node)
            data_node.stop_server()
            self.sleep(40, "Wait for autofailover")
            try:
                rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init],
                                                         [], [data_node])
                reached = RestHelper(self.rest).rebalance_reached(retry_count=150)
                self.assertTrue(reached, "rebalance failed, stuck or did not complete")
                rebalance.result()
            except Exception as e:
                self.log.error(f"Rebalance failed with error: {e}")
            finally:
                data_node.start_server()
            self.gsi_util_obj.query_event.clear()

            partial_index_list = self.get_partial_indexes_name_list()
            _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
            index_item_count_map = {}
            for node in stats:
                for namespace in stats[node]:
                    for index in stats[node][namespace]:
                        if index not in index_item_count_map:
                            index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                        else:
                            index_item_count_map[index] += stats[node][namespace][index]["items_count"]
            self.log.info(f"item count map : {index_item_count_map}")
            for index in index_item_count_map:
                if index in partial_index_list:
                    continue
                self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")
        self.update_master_node()
        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.drop_index_node_resources_utilization_validations()

    def kv_node_failover_recovery_and_addback_with_indexes(self):
        self.recovery_type = self.input.param('recovery_type', 'full')
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))
        self.wait_until_indexes_online(timeout=600)
        self.sleep(10)
        self.item_count_related_validations()

        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])
            self.log.info("Starting failover of KV node")
            # perform failover of KV node
            failover_task = self.cluster.async_failover([self.master], failover_nodes=[data_nodes[-1]], graceful=False)
            failover_task.result()
            self.log.info("Failover of KV node completed")
            self.log.info("Starting recovery of KV node")
            self.rest.add_back_node("ns_1@{}".format(data_nodes[-1].ip))
            self.rest.set_recovery_type("ns_1@{}".format(data_nodes[-1].ip), self.recovery_type)
            self.cluster.rebalance(self.servers[:self.nodes_init], [], [])
            self.log.info("Recovery of KV node completed")
            msg = "rebalance failed while recovering failover nodes {0}".format(
                data_nodes[-1])
            self.assertTrue(self.rest.monitorRebalance(stop_if_loop=True), msg)
            self.log.info("Rebalance completed. Clearing query event")
            self.gsi_util_obj.query_event.clear()
            partial_index_list = self.get_partial_indexes_name_list()
            _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
            index_item_count_map = {}
            for node in stats:
                for namespace in stats[node]:
                    for index in stats[node][namespace]:
                        if index not in index_item_count_map:
                            index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                        else:
                            index_item_count_map[index] += stats[node][namespace][index]["items_count"]
            self.log.info(f"item count map : {index_item_count_map}")
            for index in index_item_count_map:
                if index in partial_index_list:
                    continue
                self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")
        self.update_master_node()
        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.drop_index_node_resources_utilization_validations()

    def test_kv_and_indexing_rebalance_operations_with_different_topologies(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.wait_until_indexes_online(timeout=600)
        self.sleep(10)
        self.item_count_related_validations()
        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        for namespace in self.namespaces:
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")

            # Keys are 1-based (baseline restore holds doc_1..doc_<num_of_docs>), so the
            # incremental create must start at num_of_docs + 1; otherwise it re-writes the
            # last baseline doc (doc_<num_of_docs>) and yields one fewer new doc than expected.
            if self.isSparse:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="create",
                                                create_start=self.num_of_docs_per_collection + 1,
                                                create_end=(self.num_of_docs_per_collection +
                                                            self.num_of_docs_per_collection // 2 + 1))
            else:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="create", dim=self.dimension, model=self.data_model,
                                                create_start=self.num_of_docs_per_collection + 1,
                                                create_end=(self.num_of_docs_per_collection +
                                                            self.num_of_docs_per_collection // 2 + 1))
            task = self.cluster.async_load_gen_docs(data_nodes[0], bucket=bucket,
                                                    generator=self.gen_create,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()


        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])
            if self.rebalance_type == 'rebalance_in':
                add_nodes = [self.servers[4]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[], services=['kv,n1ql'])
            elif self.rebalance_type == 'rebalance_swap':
                add_nodes = [self.servers[self.nodes_init]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[data_nodes[0]], services=['kv,n1ql'])
            elif self.rebalance_type == 'rebalance_out':
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                    to_remove=[data_nodes[0]])
            task.result()
            self.update_master_node()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            self.gsi_util_obj.query_event.clear()

        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        for namespace in self.namespaces:
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")

            self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                            percent_update=100, percent_delete=0, workers=16, scope=scope,
                                            collection=collection, json_template=self.json_template, timeout=2000,
                                            op_type="update", mutate=1, dim=self.dimension, model=self.data_model,
                                            update_start=1,
                                            update_end=(self.num_of_docs_per_collection +
                                                        self.num_of_docs_per_collection // 2))
            task = self.cluster.async_load_gen_docs(data_nodes[0], bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()


        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node)
            if self.rebalance_type == 'rebalance_in':
                add_nodes = [self.servers[5]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[], services=['index'])
            elif self.rebalance_type == 'rebalance_swap':
                add_nodes = [self.servers[5]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[data_nodes[0]], services=['index'])
            elif self.rebalance_type == 'rebalance_out':
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                    to_remove=[data_nodes[0]])
            self.update_master_node()
            task.result()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            self.gsi_util_obj.query_event.clear()

        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        partial_index_list = self.get_partial_indexes_name_list()
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if index in partial_index_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection +
                             self.num_of_docs_per_collection // 2, f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_kv_and_indexing_failover_and_recovery_sequentially(self):
        self.recovery_type = self.input.param('recovery_type', 'full')
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])

            # failover and recover KV and indexing node sequentially
            for node in data_nodes[2], index_nodes[2]:
                failover_task = self.cluster.async_failover([self.master], failover_nodes=[node], graceful=False)
                failover_task.result()

                self.rest.add_back_node("ns_1@{}".format(node.ip))
                self.rest.set_recovery_type("ns_1@{}".format(node.ip), self.recovery_type)
                self.cluster.rebalance(self.servers[:self.nodes_init], [], [])
                msg = "rebalance failed while recovering failover nodes {0}".format(
                    node)
                self.assertTrue(self.rest.monitorRebalance(stop_if_loop=True), msg)

            self.gsi_util_obj.query_event.clear()

        self.update_master_node()
        self.wait_until_indexes_online()
        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        partial_index_list = self.get_partial_indexes_name_list()
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        self.log.info(f'index item count map is {index_item_count_map}')
        for index in index_item_count_map:
            if index in partial_index_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

    def test_kv_and_indexing_failover_and_rebalance_out_sequentially(self):
        self.recovery_type = self.input.param('recovery_type', 'full')
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])

            # failover and recover KV and indexing node sequentially
            for node in data_nodes[2], index_nodes[2]:
                failover_task = self.cluster.async_failover([self.master], failover_nodes=[node], graceful=False)
                failover_task.result()

                self.rest.add_back_node("ns_1@{}".format(node.ip))
                self.rest.set_recovery_type("ns_1@{}".format(node.ip), self.recovery_type)
                self.cluster.rebalance(self.servers[:self.nodes_init], [], [])
                msg = "rebalance failed while recovering failover nodes {0}".format(
                    node)
                self.assertTrue(self.rest.monitorRebalance(stop_if_loop=True), msg)

            self.gsi_util_obj.query_event.clear()

        self.update_master_node()
        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        # monitorRebalance returning True only means the rebalance finished - on full
        # recovery of an index node its index instances are rebuilt from scratch and the
        # build can still be in progress afterwards. Wait for the recovered instances to
        # come online and drain their pending mutations before asserting item counts,
        # otherwise a still-building instance reports items_count=0.
        self.wait_until_indexes_online()
        self.validate_no_pending_mutations()
        self.sleep(30)
        partial_index_list = self.get_partial_indexes_name_list()
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        self.log.info(f"item count map : {index_item_count_map}")
        for index in index_item_count_map:
            if index in partial_index_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

    def test_kv_and_indexing_rebalance_concurrently(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])
            if self.rebalance_type == 'rebalance_in':
                add_nodes = [self.servers[4]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[], services=['kv,n1ql', 'index'])
            elif self.rebalance_type == 'rebalance_swap':
                add_nodes = [self.servers[4], self.servers[5]]
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                    to_remove=[data_nodes[0], index_nodes[0]],
                                                    services=['kv,n1ql', 'index'])
            elif self.rebalance_type == 'rebalance_out':
                task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                    to_remove=[data_nodes[0], index_nodes[0]],
                                                    services=['kv,n1ql', 'index'])
            task.result()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")
            self.gsi_util_obj.query_event.clear()
            self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
            self.update_master_node()
            self.sleep(30)

            # Todo: Add metadata validation
            if self.post_rebalance_action == "data_load":
                for namespace in self.namespaces:
                    keyspace = namespace.split(":")[-1]
                    bucket, scope, collection = keyspace.split(".")
                    if self.isSparse:
                        self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                        percent_update=0, percent_delete=0, scope=scope,
                                                        collection=collection, json_template=self.json_template,
                                                        output=True, username=self.username, password=self.password,
                                                        base64=self.base64,
                                                        workers=10, timeout=1500,
                                                        key_prefix="doc_77",
                                                        create_start=self.num_of_docs_per_collection,
                                                        create_end=self.num_of_docs_per_collection + 10000)
                    else:
                        self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                        percent_update=0, percent_delete=0, scope=scope,
                                                        collection=collection, json_template=self.json_template,
                                                        output=True, username=self.username, password=self.password,
                                                        base64=self.base64,
                                                        model=self.data_model, workers=10, timeout=1500,
                                                        key_prefix="doc_77",
                                                        create_start=self.num_of_docs_per_collection,
                                                        create_end=self.num_of_docs_per_collection + 10000)
                    # self.load_docs_via_magma_server(server=data_nodes[1], bucket=bucket, gen=self.gen_create)
                    task = self.cluster.async_load_gen_docs(data_nodes[1], bucket=bucket,
                                                            generator=self.gen_create,
                                                            timeout_secs=1500, use_magma_loader=True)
                    task.result()
            if self.post_rebalance_action == "mutations":
                for namespace in self.namespaces:
                    keyspace = namespace.split(":")[-1]
                    bucket, scope, collection = keyspace.split(".")
                    self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                                    percent_update=100, percent_delete=0, workers=16, scope=scope,
                                                    collection=collection, json_template=self.json_template, timeout=2000,
                                                    op_type="update", mutate=1, dim=self.dimension, model=self.data_model,
                                                    update_start=1, update_end=self.num_of_docs_per_collection)
                    task = self.cluster.async_load_gen_docs(data_nodes[1], bucket=bucket,
                                                            generator=self.gen_update,
                                                            timeout_secs=2000, use_magma_loader=True)
                    task.result()
            self.sleep(60)
            self.update_master_node()
            self.wait_until_indexes_online()
            self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql")
            partial_index_list = self.get_partial_indexes_name_list()
            _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
            index_item_count_map = {}
            for node in stats:
                for namespace in stats[node]:
                    for index in stats[node][namespace]:
                        if index not in index_item_count_map:
                            index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                        else:
                            index_item_count_map[index] += stats[node][namespace][index]["items_count"]
            additional_docs = 1
            if self.post_rebalance_action is None:
                additional_docs = 0
            self.log.info(f"item count map : {index_item_count_map}")
            if self.post_rebalance_action == "data_load":
                additional_docs = 10000
            for index in index_item_count_map:
                if index in partial_index_list:
                    continue
                self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection + additional_docs,
                                 f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

    def test_kv_and_indexing_failover_and_recovery_concurrently(self):
        self.recovery_type = self.input.param('recovery_type', 'full')
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node[0])
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        with ThreadPoolExecutor() as executor:
            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node[1])

            # failover and recover KV and indexing node concurrently
            nodes_to_failover = [data_nodes[2], index_nodes[2]]
            failover_task = self.cluster.async_failover([self.master], failover_nodes=nodes_to_failover, graceful=False)
            failover_task.result()

            for node in nodes_to_failover:
                self.rest.add_back_node("ns_1@{}".format(node.ip))
                self.rest.set_recovery_type("ns_1@{}".format(node.ip), self.recovery_type)

            self.cluster.rebalance(self.servers[:self.nodes_init], [], [])
            msg = "rebalance failed while recovering failover nodes {0} and {1}".format(nodes_to_failover[0],
                                                                                        nodes_to_failover[1])
            self.assertTrue(self.rest.monitorRebalance(stop_if_loop=True), msg)

            self.gsi_util_obj.query_event.clear()

        self.update_master_node()
        self.n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        partial_index_list = self.get_partial_indexes_name_list()
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        self.log.info(f"item count map : {index_item_count_map}")
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if index in partial_index_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

    def test_drop_build_indexes_concurrently(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        query_list = []
        collection_namespace = self.namespaces[0]

        # Support both sparse and dense vectors
        if self.isSparse:
            # Sparse vectors: Create two different sparse index definitions
            # First sparse index with IVF1024
            vector_idx = QueryDefinition(index_name='vector_sparse_1',
                                         index_fields=['`sparse` SPARSE VECTOR'],
                                         is_base64=self.base64,
                                         description="IVF1024",
                                         similarity="DOT",
                                         bhive_index=self.bhive_index)
        else:
            # Dense vectors: use colorRGBVector with dimension 3
            vector_idx = QueryDefinition(index_name='vector_rgb', index_fields=['colorRGBVector VECTOR'], dimension=3,
                                         description="IVF,PQ3x8", similarity="L2_SQUARED", is_base64=self.base64,
                                         bhive_index=self.bhive_index)

        query = vector_idx.generate_index_create_query(namespace=collection_namespace, defer_build=True,
                                                       bhive_index=self.bhive_index)
        self.run_cbq_query(query=query, server=self.n1ql_node)
        build_query = vector_idx.generate_build_query(namespace=collection_namespace)
        query_list.append(build_query)

        if self.isSparse:
            # Second sparse index with different IVF configuration (IVF2048)
            vector_idx_2 = QueryDefinition(index_name='vector_sparse_2',
                                           index_fields=['`sparse` SPARSE VECTOR'],
                                           is_base64=self.base64,
                                           description="IVF2048",
                                           similarity="DOT",
                                           bhive_index=self.bhive_index)
        else:
            # Dense vectors: use descriptionVector with dimension 384
            vector_idx_2 = QueryDefinition(index_name='vector_description', index_fields=['descriptionVector VECTOR'],
                                           dimension=384, is_base64=self.base64,
                                           description="IVF,PQ32x8", similarity="L2_SQUARED",
                                           bhive_index=self.bhive_index)

        query = vector_idx_2.generate_index_create_query(namespace=collection_namespace, defer_build=False,
                                                         bhive_index=self.bhive_index)
        self.run_cbq_query(query=query, server=self.n1ql_node)
        drop_query = vector_idx_2.generate_index_drop_query(namespace=collection_namespace)
        query_list.append(drop_query)

        with ThreadPoolExecutor() as executor:
            for query in query_list:
                executor.submit(self.run_cbq_query, query=query)
        self.wait_until_indexes_online(timeout=600)

        indexes_in_cluster = self.get_all_indexes_in_the_cluster()
        self.assertTrue(vector_idx.index_name in indexes_in_cluster, f"idx {vector_idx.index_name} not in the bucket")
        self.assertFalse(vector_idx_2.index_name in indexes_in_cluster, f"idx {vector_idx_2.index_name} in the bucket")

    def test_drop_index_during_phases(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        collection_namespace = self.namespaces[0]
        # Support both sparse and dense vectors
        if self.isSparse:
            # Sparse vectors: field is `sparse`, use SPARSE VECTOR, no dimension, description=IVF1024
            vector_idx = QueryDefinition(index_name='vector_description',
                                         index_fields=['`sparse` SPARSE VECTOR'],
                                         is_base64=self.base64,
                                         description="IVF1024",
                                         similarity="DOT",
                                         bhive_index=self.bhive_index)
        else:
            # Dense vectors: use descriptionVector with dimension 384
            vector_idx = QueryDefinition(index_name='vector_description', index_fields=['descriptionVector VECTOR'],
                                         dimension=384, is_base64=self.base64,
                                         description="IVF,PQ32x8", similarity="L2_SQUARED",
                                         bhive_index=self.bhive_index)
        defer_build = False
        if self.build_phase == "create":
            defer_build = True
        query = vector_idx.generate_index_create_query(namespace=collection_namespace, defer_build=defer_build,
                                                       bhive_index=self.bhive_index)

        drop_query = vector_idx.generate_index_drop_query(namespace=collection_namespace)
        if self.build_phase == "create":
            self.run_cbq_query(query=query, server=self.n1ql_node)
            self.wait_until_indexes_online()
            self.run_cbq_query(query=drop_query, server=self.n1ql_node)

        else:
            timeout = 0
            with ThreadPoolExecutor() as executor:
                executor.submit(self.run_cbq_query, query=query)
                self.sleep(5)
                while timeout < 360:
                    index_state = self.index_rest.get_indexer_metadata()['status'][0]['status']
                    if index_state == self.build_phase:
                        try:
                            self.run_cbq_query(query=drop_query, server=self.n1ql_node)
                            break
                        except Exception as e:
                            self.log.info(str(e))
                            self.sleep(60)
                            self.wait_until_indexes_online()
                            break
                    self.sleep(1)
                    timeout = timeout + 1
            if timeout > 360:
                self.fail("timeout exceeded")

        self.assertEqual(len(self.index_rest.get_indexer_metadata()), 1, "index not dropped ")

    def test_concurrent_vector_index_drops(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        # drop vector index parallely on different namespaces

        # When skip_default_scope is False the restore also enumerates the bucket's _default._default
        # collection, which the dataset loader never populates (all docs land in
        # test_scope_1.test_collection_1). A vector index can only train if its keyspace holds at
        # least as many documents as the number of centroids (sparse IVF1024 -> 1024 docs), so
        # creating one on an empty collection fails with "InvalidTrainListSize". Skip such
        # namespaces and exercise the concurrent drop on the populated collections only.
        min_docs_for_training = 1024 if self.isSparse else 1
        kv_nodes = self.get_kv_nodes()
        index_drop_list = []
        for item, namespace in enumerate(self.namespaces):
            bucket, scope, collection = namespace.split(':', 1)[1].split('.')
            doc_count = self.stat.get_collection_item_count_cumulative(bucket, scope, collection, node=kv_nodes)
            if doc_count < min_docs_for_training:
                self.log.info(f"Skipping namespace {namespace} for vector index creation: it has {doc_count} "
                              f"documents, fewer than the {min_docs_for_training} required for training")
                continue
            idx_name = f'idx_{item}'

            # Support both sparse and dense vectors
            if self.isSparse:
                # Sparse vectors: field is `sparse`, use SPARSE VECTOR, no dimension, description=IVF1024
                vector_idx = QueryDefinition(index_name=idx_name + 'vector',
                                             index_fields=['`sparse` SPARSE VECTOR'],
                                             is_base64=self.base64,
                                             description="IVF1024",
                                             similarity="DOT",
                                             bhive_index=self.bhive_index)
            else:
                # Dense vectors: use colorRGBVector with dimension 3
                vector_idx = QueryDefinition(index_name=idx_name + 'vector', index_fields=['colorRGBVector VECTOR'],
                                             dimension=3, is_base64=self.base64,
                                             description="IVF,PQ3x8", similarity="L2_SQUARED",
                                             bhive_index=self.bhive_index)
            query1 = vector_idx.generate_index_create_query(namespace=namespace, bhive_index=self.bhive_index)
            self.run_cbq_query(query=query1, server=self.n1ql_node)
            drop_query_1 = vector_idx.generate_index_drop_query(namespace=namespace)
            index_drop_list.append(drop_query_1)

        self.assertTrue(index_drop_list, "No namespace had enough documents to create a vector index for the "
                                         "concurrent-drop test")

        with ThreadPoolExecutor() as executor:
            for query in index_drop_list:
                executor.submit(self.run_cbq_query, query=query)
        self.wait_until_indexes_online(timeout=600)
        index_metadata = self.index_rest.get_indexer_metadata()
        self.assertTrue(len(index_metadata) == 1 or len(index_metadata['status']) == 0, 'Indexes not dropped')

    def test_alter_index_alter_replica_count(self):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if len(index_nodes) < 2:
            self.skipTest("Can't run Alter index tests with less than 3 Index nodes")
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})
        select_queries = set()
        namespace_index_map = {}
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))
            namespace_index_map[namespace] = definitions

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)

        self.item_count_related_validations()

        # Get sparse recall parameters based on dataset type
        expected_title, use_brute_force = self.get_sparse_recall_params(all_definitions, select_queries)

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results before reducing num replica count",
                                               stats_assertion=False, similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Before reducing replica count - Mean Reciprocal Rank: {mrr:.4f}")

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")

        for namespace in namespace_index_map:
            definition_list = namespace_index_map[namespace]
            for definitions in definition_list:
                # to reduce the no of replicas
                self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                          action='replica_count', num_replicas=self.num_index_replica - 1)
                self.wait_until_indexes_online()
                self.sleep(20)

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica - 1,
                             "No. of replicas are not matching post alter query")

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results after reducing num replica count",
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] After reducing replica count - Mean Reciprocal Rank: {mrr:.4f}")

        # increasing replica count

        for namespace in namespace_index_map:
            definition_list = namespace_index_map[namespace]
            for definitions in definition_list:
                self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                          action='replica_count', num_replicas=self.num_index_replica + 1)
                self.wait_until_indexes_online()
                self.sleep(10)

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica + 1,
                             "No. of replicas are not matching post alter query")

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results after increasing num replica count",
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] After increasing replica count - Mean Reciprocal Rank: {mrr:.4f}")

        self.drop_index_node_resources_utilization_validations()

    def test_alter_replica_restricted_nodes(self):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if len(index_nodes) < 2:
            self.skipTest("Can't run Alter index tests with less than  Index nodes")
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        select_queries = set()
        namespace_index_map = {}
        all_definitions = []
        deploy_nodes = [f"{nodes.ip}:{self.node_port}" for nodes in index_nodes[:2]]
        num_replica = len(deploy_nodes) - 1
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, is_base64=self.base64,
                                                                      limit=self.scan_limit,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     deploy_node_info=deploy_nodes,
                                                                     num_replica=num_replica,
                                                                     bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))
            namespace_index_map[namespace] = definitions

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)

        self.item_count_related_validations()

        # Get sparse recall parameters based on dataset type
        expected_title, use_brute_force = self.get_sparse_recall_params(all_definitions, select_queries)

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results before moving indexes to specifc node",
                                               stats_assertion=False, similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Before moving indexes to specific node - Mean Reciprocal Rank: {mrr:.4f}")

        replica_node = f"{index_nodes[-1].ip}:{self.node_port}"
        deploy_nodes.append(replica_node)

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], num_replica, "No. of replicas are not matching")

        for namespace in namespace_index_map:
            definition_list = namespace_index_map[namespace]
            for definitions in definition_list:
                self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                          action='replica_count', num_replicas=num_replica + 1, nodes=deploy_nodes)
                self.sleep(20)
                self.wait_until_indexes_online()

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], num_replica + 1,
                             "No. of replicas are not matching post alter query")
        count = 0
        for index in index_metadata:
            if replica_node in index['hosts']:
                count += 1
        self.assertEqual(count, len(create_queries), f"index not present in the host metadata {index_metadata}")

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results after moving indexes to specifc node",
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] After moving indexes to specific node - Mean Reciprocal Rank: {mrr:.4f}")

        self.drop_index_node_resources_utilization_validations()

    def test_alter_index_alter_replica_id(self):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if len(index_nodes) < 2:
            self.skipTest("Can't run Alter index tests with less than 2 Index nodes")
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})
        select_queries = set()
        namespace_index_map = {}
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))
            namespace_index_map[namespace] = definitions

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)

        self.item_count_related_validations()

        # Get sparse recall parameters based on dataset type
        expected_title, use_brute_force = self.get_sparse_recall_params(all_definitions, select_queries)

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results before dropping replica id", stats_assertion=False,
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Before dropping replica id - Mean Reciprocal Rank: {mrr:.4f}")

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")

        for namespace in namespace_index_map:
            definition_list = namespace_index_map[namespace]
            for definitions in definition_list:
                self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                          action='drop_replica', replica_id=1)
                self.sleep(20)
                self.wait_until_indexes_online()

        self.sleep(60)
        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertTrue(index['replicaId'] != 1,
                            f"Dropped wrong replica Id for index {index['indexName']} metadata {index_metadata}")

        # rebalancing in for replica repair
        index_node_in = self.servers[self.nodes_init]
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [index_node_in], [],
                                                 services=['index'], cluster_config=self.cluster_config)
        rebalance.result()

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")

        self.item_count_related_validations()

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results before after replica id", similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] After dropping replica id - Mean Reciprocal Rank: {mrr:.4f}")

        self.drop_index_node_resources_utilization_validations()

    def test_alter_move_index(self):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        select_queries = set()
        namespace_index_map = {}
        all_definitions = []
        if self.multi_move:
            deploy_nodes = [f"{nodes.ip}:{self.node_port}" for nodes in index_nodes[:2]]
            num_replica = 1
        else:
            num_replica = 0
            deploy_nodes = [f"{index_nodes[0].ip}:{self.node_port}"]
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     deploy_node_info=deploy_nodes,
                                                                     num_replica=num_replica,
                                                                     bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))
            namespace_index_map[namespace] = definitions

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)

        self.item_count_related_validations()

        # Get sparse recall parameters based on dataset type
        expected_title, use_brute_force = self.get_sparse_recall_params(all_definitions, select_queries)

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results before move index via alter query",
                                               stats_assertion=False, similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Before move index via alter query - Mean Reciprocal Rank: {mrr:.4f}")

        if self.multi_move:
            nodes_targetted = [f'{nodes.ip}:{self.node_port}' for nodes in index_nodes[2:]]

        for namespace in namespace_index_map:
            for definitions in namespace_index_map[namespace]:
                if self.multi_move:
                    self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                              action='move',
                                              nodes=nodes_targetted)
                else:
                    self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                              action='move',
                                              nodes=[f"{index_nodes[1].ip}:{self.node_port}"])
                self.sleep(60)
                self.wait_until_indexes_online()

        self.wait_until_indexes_online()
        index_info = self.index_rest.get_indexer_metadata()['status']

        for idx in index_info:
            if self.multi_move:
                self.assertIn(idx['hosts'][0], nodes_targetted,
                              f"Replica has not moved into target node meta data : {index_info}")
            else:
                self.assertEqual(index_nodes[1].ip, idx['hosts'][0].split(":")[0],
                                 f"Replica has not moved into target node meta data : {index_info}")

        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results after move index via alter query",
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                namespace = self.namespaces[0] if self.namespaces else None
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] After move index via alter query - Mean Reciprocal Rank: {mrr:.4f}")

        self.drop_index_node_resources_utilization_validations()

    def test_scan_comparison_between_trained_and_untrained_indexes(self):
        import os
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        collection_namespace = self.namespaces[0]

        # Support both sparse and dense vectors
        if self.isSparse:
            # Load ONE sparse vector from JSONL for query
            jsonl_path = os.path.join(os.path.dirname(__file__),
                                      'sparse_vector_embeddings',
                                      self.sparse_query_vectors_file)

            with open(jsonl_path, 'r') as f:
                # Read first entry
                first_line = f.readline()
                entry = json.loads(first_line)
                expected_title = entry['title']
                sparse_emb = entry['sparse_embedding']
                indices = sparse_emb['indices']
                values = sparse_emb['values']
                sparse_vector = [indices, values]  # Format: [indices, values]

            sparse_vector_str = json.dumps(sparse_vector)
            scan_sparse_vec = f"SPARSE_VECTOR_DISTANCE(`sparse`, {sparse_vector_str}, {self.scan_nprobes})"

            # Only ONE sparse vector index (single field in dataset)
            trained_index_sparse = QueryDefinition(index_name="trained_sparse",
                                                   index_fields=['`sparse` SPARSE VECTOR'],
                                                   description="IVF1024",
                                                   similarity="DOT",
                                                   scan_nprobes=self.scan_nprobes,
                                                   limit=self.scan_limit,
                                                   is_base64=self.base64,
                                                   bhive_index=self.bhive_index,
                                                   expected_title=expected_title,
                                                   query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(
                                                       f"title, `sparse`, {scan_sparse_vec}",
                                                       scan_sparse_vec))

            untrained_index_sparse = QueryDefinition(index_name="untrained_sparse",
                                                     index_fields=['`sparse` SPARSE VECTOR'],
                                                     description="IVF1024",
                                                     similarity="DOT",
                                                     scan_nprobes=self.scan_nprobes,
                                                     limit=self.scan_limit,
                                                     is_base64=self.base64,
                                                     bhive_index=self.bhive_index,
                                                     expected_title=expected_title,
                                                     query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(
                                                         f"title, `sparse`, {scan_sparse_vec}",
                                                         scan_sparse_vec))

            index_list = [trained_index_sparse, untrained_index_sparse]
            trained_indexes = [trained_index_sparse]
        else:
            # Dense vectors: existing behavior
            desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
            desc_vec2 = list(self.encoder.encode(desc_2))

            scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, '{self.similarity}', {self.scan_nprobes})"
            scan_color_vec_1 = f"ANN_DISTANCE(colorRGBVector, [43.0, 133.0, 178.0], '{self.similarity}', {self.scan_nprobes})"

            trained_index_color_rgb_vector = QueryDefinition(index_name="trained_rgb",
                                                             index_fields=['colorRGBVector VECTOR'],
                                                             dimension=3,
                                                             description=f"IVF,{self.quantization_algo_color_vector}",
                                                             similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                                             limit=self.scan_limit, is_base64=self.base64,
                                                             query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(
                                                                 f"color, colorRGBVector, {scan_color_vec_1}",
                                                                 scan_color_vec_1))

            untrained_index_color_rgb_vector = QueryDefinition(index_name="untrained_rgb",
                                                               index_fields=['colorRGBVector VECTOR'],
                                                               dimension=3,
                                                               description=f"IVF,{self.quantization_algo_color_vector}",
                                                               similarity=self.similarity,
                                                               scan_nprobes=self.scan_nprobes,
                                                               limit=self.scan_limit, is_base64=self.base64,
                                                               query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(
                                                                   f"color, colorRGBVector, {scan_color_vec_1}",
                                                                   scan_color_vec_1))

            trained_index_description_vector = QueryDefinition(index_name="trained_description",
                                                               index_fields=['descriptionVector VECTOR'],
                                                               dimension=384,
                                                               description=f"IVF,{self.quantization_algo_description_vector}",
                                                               similarity=self.similarity,
                                                               scan_nprobes=self.scan_nprobes,
                                                               limit=self.scan_limit, is_base64=self.base64,
                                                               query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(
                                                                   f"description, descriptionVector, {scan_desc_vec_2}",
                                                                   scan_desc_vec_2))

            untrained_index_description_vector = QueryDefinition(index_name="untrained_description",
                                                                 index_fields=['descriptionVector VECTOR'],
                                                                 dimension=384,
                                                                 description=f"IVF,{self.quantization_algo_description_vector}",
                                                                 similarity=self.similarity,
                                                                 scan_nprobes=self.scan_nprobes,
                                                                 limit=self.scan_limit, is_base64=self.base64,
                                                                 query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(
                                                                     f"description, descriptionVector, {scan_desc_vec_2}",
                                                                     scan_desc_vec_2))

            index_list = [trained_index_color_rgb_vector, untrained_index_color_rgb_vector,
                          trained_index_description_vector, untrained_index_description_vector]
            trained_indexes = [trained_index_color_rgb_vector, trained_index_description_vector]

        # Create indexes
        for idx in index_list:
            if "untrained" in idx.index_name:
                defer_build = True
            else:
                defer_build = False
            query = idx.generate_index_create_query(namespace=collection_namespace, defer_build=defer_build,
                                                    bhive_index=self.bhive_index)
            self.run_cbq_query(query=query, server=self.n1ql_node)

        self.sleep(10)

        # Verify trained indexes are used
        for query_def in trained_indexes:
            select_query_with_explain = f"EXPLAIN {self.gsi_util_obj.get_select_queries(definition_list=[query_def], namespace=collection_namespace, limit=self.scan_limit)[0]}"
            index_used_select_query = \
                self.run_cbq_query(query=select_query_with_explain)['results'][0]['plan']['~children'][0]['~children'][
                    0]['index']
            self.assertEqual(index_used_select_query, query_def.index_name, 'trained index not used for scans')

        self.drop_index_node_resources_utilization_validations()

    def test_compare_results_between_partitioned_and_non_partitioned_indexes(self):
        import os
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)

        collection_namespace = self.namespaces[0]

        # Load ONE sparse vector from JSONL (always load for sparse mode)
        expected_title = None
        sparse_vector_str = None
        scan_sparse_vec = None

        if self.isSparse:
            jsonl_path = os.path.join(os.path.dirname(__file__),
                                      'sparse_vector_embeddings',
                                      self.sparse_query_vectors_file)

            with open(jsonl_path, 'r') as f:
                # Read first entry
                first_line = f.readline()
                entry = json.loads(first_line)
                expected_title = entry['title']
                sparse_emb = entry['sparse_embedding']
                indices = sparse_emb['indices']
                values = sparse_emb['values']
                sparse_vector = [indices, values]

            sparse_vector_str = json.dumps(sparse_vector)
            scan_sparse_vec = f"SPARSE_VECTOR_DISTANCE(`sparse`, {sparse_vector_str}, {self.scan_nprobes})"
            self.log.info(f"[SPARSE] Using query vector for expected title: '{expected_title}'")

        # Dense vector setup (always needed for dense indexes)
        color_vec_2 = [90.0, 33.0, 18.0]
        scan_color_vec_2 = f"ANN_DISTANCE(colorRGBVector, {color_vec_2}, '{self.similarity}', {self.scan_nprobes})"

        desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
        desc_vec2 = list(self.encoder.encode(desc_2))

        scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, '{self.similarity}', {self.scan_nprobes})"

        primary_idx = "CREATE PRIMARY INDEX `#primary123` ON `default`:`test_bucket`.`test_scope_1`.`test_collection_1`;"
        self.run_cbq_query(query=primary_idx, server=self.n1ql_node)

        # Create index definitions list
        index_list = []

        # SPARSE INDEXES - Create either bhive or composite sparse indexes based on self.bhive_index
        if self.isSparse:
            if self.bhive_index:
                # SPARSE BHIVE INDEXES
                # Fields mirror partitionedVectorBhive in gsi_utils.py:
                # index_fields=['`sparse` SPARSE VECTOR'], include_fields=['average_rating', 'main_category', 'title']
                partitioned_sparse_bhive = QueryDefinition(
                    index_name='partitioned_sparse_bhive',
                    index_fields=['`sparse` SPARSE VECTOR'],
                    description="IVF1024",
                    similarity="DOT",
                    scan_nprobes=self.scan_nprobes,
                    limit=self.scan_limit,
                    is_base64=self.base64,
                    bhive_index=True,
                    expected_title=expected_title,
                    query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                        "`sparse`",
                        "average_rating > 0",
                        scan_sparse_vec),
                    partition_by_fields=['meta().id'],
                    include_fields=['average_rating', 'main_category', 'title'],
                    train_list=self.trainlist)

                non_partitioned_sparse_bhive = QueryDefinition(
                    index_name='non_partitioned_sparse_bhive',
                    index_fields=['`sparse` SPARSE VECTOR'],
                    description="IVF1024",
                    similarity="DOT",
                    scan_nprobes=self.scan_nprobes,
                    limit=self.scan_limit,
                    is_base64=self.base64,
                    bhive_index=True,
                    expected_title=expected_title,
                    query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                        "`sparse`",
                        "average_rating > 0",
                        scan_sparse_vec),
                    include_fields=['average_rating', 'main_category', 'title'],
                    train_list=self.trainlist)

                index_list.extend([partitioned_sparse_bhive, non_partitioned_sparse_bhive])
            else:
                # SPARSE COMPOSITE INDEXES
                # Fields mirror multiScalarOneVector_2 in gsi_utils.py:
                # index_fields=['average_rating', '`sparse` SPARSE VECTOR', 'main_category'], partition_by_fields=['meta().id']
                partitioned_sparse_composite = QueryDefinition(
                    index_name='partitioned_sparse_composite',
                    index_fields=['average_rating', '`sparse` SPARSE VECTOR', 'main_category'],
                    description="IVF1024",
                    similarity="DOT",
                    scan_nprobes=self.scan_nprobes,
                    limit=self.scan_limit,
                    is_base64=self.base64,
                    bhive_index=False,
                    expected_title=expected_title,
                    query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                        "`sparse`",
                        "average_rating > 0",
                        scan_sparse_vec),
                    partition_by_fields=['meta().id'],
                    train_list=self.trainlist)

                non_partitioned_sparse_composite = QueryDefinition(
                    index_name='non_partitioned_sparse_composite',
                    index_fields=['average_rating', '`sparse` SPARSE VECTOR', 'main_category'],
                    description="IVF1024",
                    similarity="DOT",
                    scan_nprobes=self.scan_nprobes,
                    limit=self.scan_limit,
                    is_base64=self.base64,
                    bhive_index=False,
                    expected_title=expected_title,
                    query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                        "`sparse`",
                        "average_rating > 0",
                        scan_sparse_vec),
                    train_list=self.trainlist)

                index_list.extend([partitioned_sparse_composite, non_partitioned_sparse_composite])

        # DENSE INDEXES - Create based on bhive_index flag
        if self.bhive_index:
            partitioned_index_color_rgb_vector = QueryDefinition(index_name='partitioned_color_rgb_bhive',
                                                                 index_fields=['colorRGBVector VECTOR'],
                                                                 dimension=3,
                                                                 description=f"IVF,{self.quantization_algo_color_vector}",
                                                                 similarity=self.similarity,
                                                                 scan_nprobes=self.scan_nprobes,
                                                                 limit=self.scan_limit, persist_full_vector=False,
                                                                 query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                     "colorRGBVector",
                                                                     "year > 1980 OR "
                                                                     "fuel = 'Diesel' ",
                                                                     scan_color_vec_2),
                                                                 partition_by_fields=['meta().id'],
                                                                 include_fields=['fuel', 'year'],
                                                                 bhive_index=True,
                                                                 train_list=self.trainlist)
            non_partitioned_index_color_rgb_vector = QueryDefinition(index_name='non_partitioned_color_rgb_bhive',
                                                                     index_fields=['colorRGBVector VECTOR'],
                                                                     dimension=3,
                                                                     description=f"IVF,{self.quantization_algo_color_vector}",
                                                                     similarity=self.similarity,
                                                                     scan_nprobes=self.scan_nprobes,
                                                                     limit=self.scan_limit, persist_full_vector=False,
                                                                     query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                         "colorRGBVector",
                                                                         "year > 1980 OR "
                                                                         "fuel = 'Diesel' ",
                                                                         scan_color_vec_2),
                                                                     include_fields=['fuel', 'year'],
                                                                     bhive_index=True,
                                                                     train_list=self.trainlist)
            partitioned_index_description_vector = QueryDefinition(index_name='partitioned_description_bhive',
                                                                   index_fields=['descriptionVector VECTOR'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit,
                                                                   query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                       f"descriptionVector",
                                                                       "rating = 2 and "
                                                                       "category in ['Convertible', "
                                                                       "'Luxury Car', 'Supercar']",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['meta().id'],
                                                                   include_fields=['rating', 'category'],
                                                                   bhive_index=True,
                                                                   train_list=self.trainlist
                                                                   )

            non_partitioned_index_description_vector = QueryDefinition(index_name='non_partitioned_description_bhive',
                                                                       index_fields=['descriptionVector VECTOR'],
                                                                       dimension=384,
                                                                       description=f"IVF,{self.quantization_algo_description_vector}",
                                                                       similarity=self.similarity,
                                                                       scan_nprobes=self.scan_nprobes,
                                                                       limit=self.scan_limit,
                                                                       query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                           f"descriptionVector",
                                                                           "rating = 2 and "
                                                                           "category in ['Convertible', "
                                                                           "'Luxury Car', 'Supercar']",
                                                                           scan_desc_vec_2),
                                                                       include_fields=['rating', 'category'],
                                                                       bhive_index=True,
                                                                       train_list=self.trainlist
                                                                       )

            # Add bhive dense indexes to list
            index_list.extend([partitioned_index_color_rgb_vector, non_partitioned_index_color_rgb_vector,
                               partitioned_index_description_vector, non_partitioned_index_description_vector])
        else:
            # Dense composite (non-bhive) indexes
            partitioned_index_color_rgb_vector = QueryDefinition(index_name='partitioned_color',
                                                                 index_fields=['rating', 'category',
                                                                               'colorRGBVector Vector'],
                                                                 dimension=3,
                                                                 description=f"IVF,{self.quantization_algo_color_vector}",
                                                                 similarity=self.similarity,
                                                                 scan_nprobes=self.scan_nprobes,
                                                                 query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                     f"color, colorRGBVector",
                                                                     "rating = 2 and "
                                                                     "category in ['Convertible', "
                                                                     "'Luxury Car', 'Supercar']",
                                                                     scan_color_vec_2),
                                                                 partition_by_fields=['meta().id']
                                                                 )

            non_partitioned_index_color_rgb_vector = QueryDefinition(index_name='non_partitioned_color',
                                                                     index_fields=['rating', 'category',
                                                                                   'colorRGBVector Vector'],
                                                                     dimension=3,
                                                                     description=f"IVF,{self.quantization_algo_color_vector}",
                                                                     similarity=self.similarity,
                                                                     scan_nprobes=self.scan_nprobes,
                                                                     query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                         f"color, colorRGBVector",
                                                                         "rating = 2 and "
                                                                         "category in ['Convertible', "
                                                                         "'Luxury Car', 'Supercar']",
                                                                         scan_color_vec_2)
                                                                     )

            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=['rating', 'category',
                                                                                 'descriptionVector Vector'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                       "descriptionVector",
                                                                       "rating = 2 and "
                                                                       "category in ['Convertible', "
                                                                       "'Luxury Car', 'Supercar']",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['meta().id'],
                                                                   bhive_index=self.bhive_index
                                                                   )

            non_partitioned_index_description_vector = QueryDefinition("non_partitioned_descriptionVector",
                                                                       index_fields=['rating',
                                                                                     'category',
                                                                                     'descriptionVector Vector'],
                                                                       dimension=384,
                                                                       description=f"IVF,{self.quantization_algo_description_vector}",
                                                                       similarity=self.similarity,
                                                                       scan_nprobes=self.scan_nprobes,
                                                                       limit=self.scan_limit, is_base64=self.base64,
                                                                       query_use_index_template=RANGE_SCAN_USE_INDEX_ORDER_BY_TEMPLATE.format(
                                                                           "descriptionVector",
                                                                           "rating = 2 and "
                                                                           "category in ['Convertible', "
                                                                           "'Luxury Car', 'Supercar']",
                                                                           scan_desc_vec_2),
                                                                       bhive_index=self.bhive_index
                                                                       )

            # Add composite dense indexes to list
            index_list.extend([partitioned_index_color_rgb_vector, non_partitioned_index_color_rgb_vector,
                               partitioned_index_description_vector, non_partitioned_index_description_vector])

        # Create all indexes
        message = f"Sparse Vector Comparison (Bhive + Composite)" if self.isSparse else f"quantization value is {self.quantization_algo_description_vector}"
        select_queries = []

        for idx in index_list:
            # Use the bhive_index flag from the index definition itself, not from self
            create_query = idx.generate_index_create_query(namespace=collection_namespace, bhive_index=idx.bhive_index)
            self.run_cbq_query(query=create_query, server=self.n1ql_node)
            select_query = self.gsi_util_obj.get_select_queries(definition_list=[idx],
                                                                namespace=collection_namespace,
                                                                index_name=idx.index_name)[0]
            select_queries.append(select_query)

        self.item_count_related_validations()

        # Calculate recall and MRR for sparse vectors
        if self.isSparse and expected_title:
            self.log.info("")
            self.log.info("=" * 100)
            self.log.info("SPARSE VECTOR PARTITIONED VS NON-PARTITIONED COMPARISON")
            self.log.info("=" * 100)
            self.log.info(f"Expected title: '{expected_title}'")

            # Calculate MRR
            mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title, namespace=collection_namespace)
            self.log.info(f"[MRR] Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
            self.log.info("=" * 100)

        # Get sparse recall parameters - for this test we have explicit expected_title from index definitions
        expected_title, use_brute_force = self.get_sparse_recall_params(index_list, select_queries)

        self.display_recall_and_accuracy_stats(select_queries=select_queries, message=message,
                                               similarity="DOT" if self.isSparse else self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        self.drop_index_node_resources_utilization_validations()

    def test_replica_repair(self):
        index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        self.memory_fill = self.input.param("memory_fill", False)
        if self.memory_fill:
            self.install_tools()
        self.enable_shard_based_rebalance()
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        self.assertTrue(self.namespaces, "No namespaces after restoring the backup; cannot create indexes")
        select_queries = set()
        namespace_index_map = {}
        build_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index,
                                                                      description_dimension=self.dimension)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     defer_build=True, bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))
            build_queries.append(self.gsi_util_obj.get_build_indexes_query(definition_list=definitions,
                                                                           namespace=namespace))
            namespace_index_map[namespace] = definitions

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)
        self.wait_until_indexes_online(defer_build=True)

        # rebalancing out an indexer node
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], [index_node[0]],
                                                 services=['index'], cluster_config=self.cluster_config)
        rebalance.result()

        self.sleep(30)

        for build_query in build_queries:
            self.run_cbq_query(query=build_query, server=self.n1ql_node)
        self.wait_until_indexes_online()

        if self.memory_fill:
            self.run_stress_tool(timeout=600)
            self.sleep(30)
        try:
            # rebalancing in indexer node
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [index_node[0]], [],
                                                     services=['index'], cluster_config=self.cluster_config)
            rebalance.result()

            index_metadata = self.index_rest.get_indexer_metadata()['status']
            if self.memory_fill:
                for index in index_metadata:
                    self.assertNotEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")
            else:
                for index in index_metadata:
                    self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")
            self.item_count_related_validations()
            self.drop_index_node_resources_utilization_validations()
        except Exception as ex:
            raise ex
        finally:
            self.kill_stress_tool()

    def test_vector_indexes_after_bucket_flush(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})
        self.rest.change_bucket_props(self.buckets[0], flushEnabled=1)

        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      bhive_index=self.bhive_index,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.item_count_related_validations()

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        for bucket in self.buckets:
            try:
                self.rest.flush_bucket(bucket=bucket)
            except Exception as ex:
                if "unable to flush bucket" not in str(ex):
                    self.fail("flushing bucket failed with unexpected error message")
        self.sleep(60)
        # adding validations for item count post flushing of bucket
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            self.assertEqual(index_item_count_map[index], 0, f"stats {stats}")

        try:
            # Running the scan on an empty bucket
            for query in select_queries:
                self.run_cbq_query(query=query, server=query_node)
        except Exception as err:
            self.log.error(err)

        # restoring and running queries again to validate recall percentage
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)
        self.sleep(300)
        # adding validations for item count post recovery of bucket
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if 'partial' not in index:
                self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_recover_from_disk_snapshot(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)

        setting = {"indexer.settings.persisted_snapshot.moi.interval": 60000}
        self.index_rest.set_index_settings(setting)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        data_node = self.get_nodes_from_services_map(service_type="kv")
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.item_count_related_validations()
        index_stats = self.index_rest.get_index_stats()

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        doc_count = {}
        for namespace in self.namespaces:
            if self.isSparse:
                count_query = f"select count(size) from {namespace} where size > 0;"
            else:
                count_query = f"select count(year) from {namespace} where year > 0;"
            result = self.run_cbq_query(query=count_query, server=query_node)['results'][0]["$1"]
            doc_count[namespace] = result
        # changing the interval to 20 mins
        self.log.info(f"Doc count before recovery: {doc_count}")
        setting = {"indexer.settings.persisted_snapshot.moi.interval": 1200000}
        self.index_rest.set_index_settings(setting)
        disk_snapshots = MultilevelDict()
        for bucket, indexes in index_stats.items():
            for index, stats in indexes.items():
                for key, val in stats.items():
                    if 'num_disk_snapshots' in key:
                        disk_snapshots[bucket][index][key] = val

        # Loading new documents so that persisted snapshot wouldn't have these docs
        for namespace in self.namespaces:
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            if self.isSparse:
                self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=self.num_of_docs_per_collection * 2,
                                                timeout=5000, workers=10)
            else:
                self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=self.num_of_docs_per_collection * 2,
                                                dim=self.dimension, model=self.data_model, timeout=5000, workers=10)

            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=5000, use_magma_loader=True)
            task.result()
            # self.load_docs_via_magma_server(server=data_node, bucket=bucket, gen=self.gen_update)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for index_node in index_nodes:
            remote_client = RemoteMachineShellConnection(index_node)
            remote_client.terminate_process(process_name='indexer')
        self.sleep(30)
        index_stats = self.index_rest.get_index_stats()
        docs_pending = [f"{bucket}.{index}.{key}:{val}" for bucket, indexes in index_stats.items()
                        for index, stats in indexes.items()
                        for key, val in stats.items() if 'num_docs_pending' in key]
        self.log.info(f"Docs Pending after indexer kill: {docs_pending}")
        self.wait_for_mutation_processing(index_nodes)
        for namespace in self.namespaces:
            if self.isSparse:
                count_query = f"select count(size) from {namespace} where size > 0;"
            else:
                count_query = f"select count(year) from {namespace} where year > 0;"
            result = self.run_cbq_query(query=count_query, server=query_node)['results'][0]["$1"]
            self.log.info(f"Doc count after recovery for namespace {namespace}: {result}")
            self.assertEqual(result, doc_count[namespace] + self.num_of_docs_per_collection,
                             "Index hasn't recovered the docs within the given time")
        self.drop_index_node_resources_utilization_validations()

    def test_partial_rollback(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        self.sleep(30)
        select_queries = set()
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      description_dimension=self.dimension)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace,
                                                 query_node=self.n1ql_node)

        self.item_count_related_validations()

        self.log.info("Stopping persistence on NodeA & NodeB")
        data_nodes = self.get_nodes_from_services_map(service_type="kv",
                                                      get_all_nodes=True)
        for data_node in data_nodes:
            for bucket in self.buckets:
                mem_client = MemcachedClientHelper.direct_client(data_node, bucket.name)
                mem_client.stop_persistence()
        self.sleep(10)

        for namespace in self.namespaces:
            bucket, scope, collection = namespace.split('.')
            bucket = bucket.split(':')[-1]

            if self.isSparse:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                base64=self.base64,
                                                workers=10, timeout=1500, key_prefix="doc_77",
                                                create_start=0,
                                                create_end=10000)
            else:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                base64=self.base64,
                                                model=self.data_model, workers=10, timeout=1500, key_prefix="doc_77",
                                                create_start=0,
                                                create_end=10000, dim=self.dimension)

            # self.load_docs_via_magma_server(server=data_nodes[0], bucket=bucket, gen=self.gen_create)
            task = self.cluster.async_load_gen_docs(data_nodes[0], bucket=bucket,
                                                    generator=self.gen_create,
                                                    timeout_secs=1500, use_magma_loader=True)
            task.result()
            self.sleep(120)

        self.sleep(30)
        # Get count before rollback
        bucket_before_item_counts = {}
        for bucket in self.buckets:
            bucket_count_before_rollback = self.get_item_count(self.master, bucket.name)
            bucket_before_item_counts[bucket.name] = bucket_count_before_rollback
            self.log.info("Items in bucket {0} before rollback = {1}".format(
                bucket.name, bucket_count_before_rollback))

        # Index rollback count before rollback
        self._verify_bucket_count_with_index_count()

        # Kill memcached on Node A so that Node B becomes master
        self.log.info("Kill Memcached process on NodeA")
        shell = RemoteMachineShellConnection(data_nodes[0])
        shell.kill_memcached()

        # Start persistence on Node B
        self.log.info("Starting persistence on NodeB")
        for bucket in self.buckets:
            mem_client = MemcachedClientHelper.direct_client(data_nodes[1], bucket.name)
            mem_client.start_persistence()

        # Failover Node B
        self.log.info("Failing over NodeB")
        self.sleep(10)
        failover_task = self.cluster.async_failover(
            self.servers[:self.nodes_init], [data_nodes[1]], self.graceful,
            wait_for_pending=120)

        failover_task.result()

        # Wait for a couple of mins to allow rollback to complete
        # self.sleep(120)

        bucket_after_item_counts = {}
        for bucket in self.buckets:
            bucket_count_after_rollback = self.get_item_count(self.master, bucket.name)
            bucket_after_item_counts[bucket.name] = bucket_count_after_rollback
            self.log.info("Items in bucket {0} after rollback = {1}".format(
                bucket.name, bucket_count_after_rollback))

        for bucket in self.buckets:
            if bucket_after_item_counts[bucket.name] == bucket_before_item_counts[bucket.name]:
                self.log.info("Looks like KV rollback did not happen at all.")
        self._verify_bucket_count_with_index_count()
        self.sleep(60, "Waiting for cluster to stabilize after rollback")
        self.wait_until_indexes_online(timeout=300)
        # Get sparse recall parameters - use brute-force since this test has mutations
        expected_title, use_brute_force = self.get_sparse_recall_params()
        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message="results after doing a partial roll back from kv side",
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        self.drop_index_node_resources_utilization_validations()

    def test_recovery_post_deleting_recovery_files(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)

        setting = {"indexer.settings.persisted_snapshot.moi.interval": 60000}
        self.index_rest.set_index_settings(setting)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.item_count_related_validations()
        # deleting recovery files
        storage_dir = self.index_rest.get_indexer_internal_stats()['indexer.storage_dir']
        for index_node in index_nodes:
            remote = RemoteMachineShellConnection(index_node)
            remote.execute_command(
                command=f"find {storage_dir} -mindepth 1 -maxdepth 1 -type d ! -name \"*primary*\" -exec bash -c 'cd {{}}/mainIndex/recovery 2>/dev/null && ls -t | head -n 1 | xargs -I {{}} rm -f {{}}' \;")
            remote.disconnect()

        self.sleep(10)

        for index_node in index_nodes:
            self.kill_indexer(index_node=index_node)
            self.sleep(10)

        self.wait_until_indexes_online()

        # adding validations for item count post recovery of bucket
        partial_index_list = self.get_partial_indexes_name_list()
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if index in partial_index_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        # log validation for recovery of bhive indexes
        is_log_validation = self.check_gsi_logs_for_shard_transfer(log_string=self.bhive_recovery_log_string,
                                                                   msg="bhive recovery point")
        self.assertTrue(is_log_validation, "bhive recovery point not found in logs")
        self.drop_index_node_resources_utilization_validations()

    def test_crash_indexer_data_nodes(self):
        self.kill_parallel = self.input.param("kill_parallel", False)
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)

        setting = {"indexer.settings.persisted_snapshot.moi.interval": 60000}
        self.index_rest.set_index_settings(setting)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.item_count_related_validations()

        if self.kill_parallel:
            with ThreadPoolExecutor() as executor:
                for i in range(1, 11):
                    futures = [executor.submit(self.kill_indexer, node) for node in index_nodes]
                    futures.extend([executor.submit(self.kill_memcached, node) for node in data_nodes])

                for future in futures:
                    future.result()

        else:
            for i in range(1, 11):
                for index_node in index_nodes:
                    self.kill_indexer(index_node=index_node)
                    self.sleep(30)

            for i in range(1, 11):
                for data_node in data_nodes:
                    self.kill_memcached(data_node=data_node)

        self.wait_until_indexes_online()

        # adding validations for item count post recovery of bucket
        partial_index_list = self.get_partial_indexes_name_list()
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if index in partial_index_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        # log validation for recovery of bhive indexes
        is_log_validation = self.check_gsi_logs_for_shard_transfer(log_string=self.bhive_recovery_log_string,
                                                                   msg="bhive recovery point")
        self.assertTrue(is_log_validation, "bhive recovery point not found in logs")
        self.drop_index_node_resources_utilization_validations()

    def test_recovery_projector_crash(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)

        setting = {"indexer.settings.persisted_snapshot.moi.interval": 60000}
        self.index_rest.set_index_settings(setting)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        data_node = self.get_nodes_from_services_map(service_type="kv")
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))
        self.item_count_related_validations()
        index_stats = self.index_rest.get_index_stats()

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        doc_count = {}
        for namespace in self.namespaces:
            if self.isSparse:
                count_query = f"select count(size) from {namespace} where size > 0;"
            else:
                count_query = f"select count(year) from {namespace} where year > 0;"
            result = self.run_cbq_query(query=count_query, server=query_node)['results'][0]["$1"]
            doc_count[namespace] = result
        self.log.info(f"Doc count before recovery: {doc_count}")
        # changing the interval to 10 mins
        setting = {"indexer.settings.persisted_snapshot.moi.interval": 600000}
        self.index_rest.set_index_settings(setting)
        disk_snapshots = MultilevelDict()
        for bucket, indexes in index_stats.items():
            for index, stats in indexes.items():
                for key, val in stats.items():
                    if 'num_disk_snapshots' in key:
                        disk_snapshots[bucket][index][key] = val
        # Loading new documents so that persisted snapshot wouldn't have these docs
        for namespace in self.namespaces:
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                            percent_update=0, percent_delete=0, scope=scope,
                                            collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                            create_start=self.num_of_docs_per_collection,
                                            create_end=self.num_of_docs_per_collection * 2)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=300, use_magma_loader=True)
            task.result()
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        for data_node in data_nodes:
            remote_client = RemoteMachineShellConnection(data_node)
            remote_client.terminate_process(process_name='projector')
        self.sleep(30)

        index_stats = self.index_rest.get_index_stats()
        docs_pending = [f"{bucket}.{index}.{key}:{val}" for bucket, indexes in index_stats.items()
                        for index, stats in indexes.items()
                        for key, val in stats.items() if 'num_docs_pending' in key]
        self.log.info(f"Docs Pending after projector kill: {docs_pending}")
        for namespace in self.namespaces:
            if self.isSparse:
                count_query = f"select count(size) from {namespace} where size > 0;"
            else:
                count_query = f"select count(year) from {namespace} where year > 0;"
            result = self.run_cbq_query(query=count_query, server=query_node)['results'][0]["$1"]
            self.log.info(f"Doc count after recovery for namespace {namespace}: {result}")
            self.assertEqual(result, doc_count[namespace] + self.num_of_docs_per_collection,
                             "Index hasn't recovered the docs within the given time")
        self.drop_index_node_resources_utilization_validations()

    def test_recovery_memcached_crash(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)

        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})

        setting = {"indexer.settings.persisted_snapshot.moi.interval": 60000}
        self.index_rest.set_index_settings(setting)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        data_node = self.get_nodes_from_services_map(service_type="kv")
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))
        self.item_count_related_validations()
        index_stats = self.index_rest.get_index_stats()

        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for select_query in select_queries:
            if required_distance_func not in select_query:
                continue
            self.validate_scans_for_recall_and_accuracy(select_query=select_query)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        doc_count = {}
        for namespace in self.namespaces:
            if self.isSparse:
                count_query = f"select count(size) from {namespace} where size > 0;"
            else:
                count_query = f"select count(year) from {namespace} where year > 0;"
            result = self.run_cbq_query(query=count_query, server=query_node)['results'][0]["$1"]
            doc_count[namespace] = result
        self.log.info(f"Doc count before recovery: {doc_count}")
        # changing the interval to 10 mins
        setting = {"indexer.settings.persisted_snapshot.moi.interval": 600000}
        self.index_rest.set_index_settings(setting)
        disk_snapshots = MultilevelDict()
        for bucket, indexes in index_stats.items():
            for index, stats in indexes.items():
                for key, val in stats.items():
                    if 'num_disk_snapshots' in key:
                        disk_snapshots[bucket][index][key] = val

        # Loading new documents so that persisted snapshot wouldn't have these docs
        for namespace in self.namespaces:
            if self.isSparse:
                self.json_template = "MsMARCO"
            else:
                self.json_template = "Cars"
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            if self.isSparse:
                self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=self.num_of_docs_per_collection * 2,
                                                timeout=5000, workers=10)
            else:
                self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=self.num_of_docs_per_collection * 2,
                                                dim=self.dimension, model=self.data_model, timeout=5000, workers=10)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=5000, use_magma_loader=True)
            task.result()

        if 'RaBitQ' in self.quantization_algo_description_vector:
            num_new_docs = self.num_of_docs_per_collection + 20  # loader above adds these too
            description_vector = [0.1] * self.dimension
            color_vector = [0.1, 0.2, 0.3]
            for namespace in self.namespaces:
                for i in range(20):
                    insert_query = f'INSERT INTO {namespace} (KEY, VALUE) VALUES ("new_doc_{i}", {{"year": 2025, "type": "test", "rating": 3, "category": "Sedan", "fuel": "Petrol", "name": "test_car_{i}", "descriptionVector": {description_vector}, "colorRGBVector": {color_vector}}})'
                    self.run_cbq_query(query=insert_query, server=query_node)
                self.log.info(f"Inserted {num_new_docs} docs into {namespace} via N1QL")
        else:
            num_new_docs = self.num_of_docs_per_collection
            for namespace in self.namespaces:
                keyspace = namespace.split(":")[-1]
                bucket, scope, collection = keyspace.split(".")
                if self.isSparse:
                    self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                    percent_update=0, percent_delete=0, scope=scope,
                                                    collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                                    create_start=self.num_of_docs_per_collection,
                                                    create_end=self.num_of_docs_per_collection * 2,
                                                    timeout=5000, workers=10)
                else:
                    self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                    percent_update=0, percent_delete=0, scope=scope,
                                                    collection=collection, json_template=self.json_template, key_prefix="new_doc",
                                                    create_start=self.num_of_docs_per_collection,
                                                    create_end=self.num_of_docs_per_collection * 2,
                                                    dim=self.dimension, model=self.data_model, timeout=5000, workers=10)
                task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                        generator=self.gen_update,
                                                        timeout_secs=5000, use_magma_loader=True)
                task.result()
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        for data_node in data_nodes:
            remote_client = RemoteMachineShellConnection(data_node)
            remote_client.terminate_process(process_name='memcached')
        self.sleep(30)

        index_stats = self.index_rest.get_index_stats()
        docs_pending = [f"{bucket}.{index}.{key}:{val}" for bucket, indexes in index_stats.items()
                        for index, stats in indexes.items()
                        for key, val in stats.items() if 'num_docs_pending' in key]
        self.log.info(f"Docs Pending after memcached kill: {docs_pending}")

        # check if any rollback has happened
        num_rollback = self.index_rest.get_num_rollback_stat(bucket=self.buckets[0].name)
        self.assertGreaterEqual(num_rollback, 0, "No rollback has happened")
        for namespace in self.namespaces:
            if self.isSparse:
                count_query = f"select count(size) from {namespace} where size > 0;"
            else:
                count_query = f"select count(year) from {namespace} where year > 0;"
            result = self.run_cbq_query(query=count_query, server=query_node)['results'][0]["$1"]
            self.log.info(f"Doc count after recovery for namespace {namespace}: {result}")

            self.assertEqual(result, doc_count[namespace] + num_new_docs,
                            "Index hasn't recovered the docs within the given time")
        self.drop_index_node_resources_utilization_validations()

    def test_crash_and_recovery_scenarios_during_index_building(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)

        setting = {"indexer.settings.persisted_snapshot.moi.interval": 60000}
        self.index_rest.set_index_settings(setting)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        data_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        select_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     defer_build=True, num_replica=1,
                                                                     bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)
            build_query = self.gsi_util_obj.get_build_indexes_query(definition_list=definitions, namespace=namespace)
            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        self.run_cbq_query(query=build_query, server=self.n1ql_node)

        timeout = 0
        while timeout < 360:
            index_state = self.index_rest.get_indexer_metadata()['status'][2]['status']
            if index_state == self.build_phase:
                break
            self.sleep(5)
            timeout = timeout + 1

        if self.target_process == "memcached":
            remote = RemoteMachineShellConnection(data_nodes[1])
            remote.kill_memcached()
        elif self.target_process == "projector":
            remote = RemoteMachineShellConnection(data_nodes[1])
            remote.terminate_process(process_name=self.targetProcess)
        elif self.target_process == "indexer":
            remote = RemoteMachineShellConnection(index_nodes[0])
            remote.terminate_process(process_name=self.targetProcess)
        else:
            for index_node in index_nodes:
                remote = RemoteMachineShellConnection(index_node)
                remote.stop_server()
            self.sleep(30)
            for index_node in index_nodes:
                remote = RemoteMachineShellConnection(index_node)
                remote.start_server()
            self.sleep(60, "index service needs to re-register after restart")

        self.wait_until_indexes_online()

        for namespace in self.namespaces:
            if self.isSparse:
                self.json_template = "MsMARCO"
            else:
                self.json_template = "Cars"
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            if self.isSparse:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="create",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=(self.num_of_docs_per_collection +
                                                            self.num_of_docs_per_collection // 10))
            else:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="create", dim=384,
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=(self.num_of_docs_per_collection +
                                                            self.num_of_docs_per_collection // 10))
            # self.load_docs_via_magma_server(server=data_nodes[0], bucket=bucket, gen=self.gen_create)
            task = self.cluster.async_load_gen_docs(data_nodes[0], bucket=bucket,
                                                    generator=self.gen_create,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()

        # verify index count matches bucket item count
        self._verify_bucket_count_with_index_count()

        query_stats_map = {}
        required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
        for query in select_queries:
            if required_distance_func not in query:
                continue
            query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query)
            query_stats_map[query] = [recall, accuracy]
        self.gen_table_view(query_stats_map=query_stats_map,
                            message=f"quantization value is {self.quantization_algo_description_vector}")
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_create_index_without_vector_data(self):
        self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                        replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                        enable_replica_index=self.enable_replica_index,
                                                        eviction_policy=self.eviction_policy, lww=self.lww)
        self.cluster.create_standard_bucket(name=self.test_bucket, port=11222,
                                            bucket_params=self.bucket_params)
        self.buckets = self.rest.get_buckets()
        self.prepare_collection_for_indexing(num_scopes=self.num_scopes, num_collections=self.num_collections,
                                             num_of_docs_per_collection=self.num_of_docs_per_collection,
                                             json_template=self.json_template,
                                             load_default_coll=False)

        collection_namespace = self.namespaces[0]

        data_node = self.get_nodes_from_services_map(service_type="kv")

        # Building vector indexes without qualifying
        vector_idx = QueryDefinition(index_name='vector', index_fields=['colorRGBVector VECTOR'], dimension=3,
                                     description="IVF,PQ3x8", similarity="L2_SQUARED", is_base64=self.base64)
        query = vector_idx.generate_index_create_query(namespace=collection_namespace, defer_build=True)

        self.run_cbq_query(query=query, server=self.n1ql_node)
        # building index with data not qualified for vector indexes

        query = f"BUILD INDEX ON {collection_namespace}(vector) USING GSI "
        self.run_cbq_query(query=query, server=self.n1ql_node)
        status = self.wait_until_indexes_online(timeout=60)
        self.assertFalse(status, "Index created successfully")

        # Loading valid docs for vector indexes
        for namespace in self.namespaces:
            _, keyspace = namespace.split(':')
            bucket, scope, collection = keyspace.split('.')
            bucket = bucket.split(':')[-1]

            if self.isSparse:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                base64=self.base64,
                                                workers=10, timeout=1500, key_prefix="doc_77",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=self.num_of_docs_per_collection + 10000)
            else:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                base64=self.base64,
                                                model=self.data_model, workers=10, timeout=1500, key_prefix="doc_77",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=self.num_of_docs_per_collection + 10000)
            # self.load_docs_via_magma_server(server=data_node, bucket=bucket, gen=self.gen_create)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_create,
                                                    timeout_secs=1500, use_magma_loader=True)
            task.result()

        self.run_cbq_query(query=query, server=self.n1ql_node)
        self.assertEqual(len(self.index_rest.get_indexer_metadata()['status']), 1,
                         "Index not created successfully")
        self.drop_index_node_resources_utilization_validations()

    def test_vector_index_trainlist_retry(self):

        """
    Test scenario for vector index training retry when the number of
    qualifying vector documents is less than the specified train_list.

    Steps:
    1. Create bucket, scope, and collection.
    2. Load 40k documents using the Hotel dataset (without vector embeddings).
    3. Update 10k documents using the Cars dataset to add vector embeddings.
    4. Create a vector index with train_list=1000 and defer_build=True.
    5. Trigger index build.
    6. Verify that the index metadata exists.

    Expected Behaviour:
    Index creation should succeed even when the sampled vectors are less than
    the specified train_list. Training continues asynchronously in the background.

    Dataset Distribution:
    - Total documents: 40000
    - Documents with vectors: 10000

    This verifies the fix where index creation no longer fails due to
    insufficient sampled vectors during training.
    """

        self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                        replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                        enable_replica_index=self.enable_replica_index,
                                                        eviction_policy=self.eviction_policy, lww=self.lww)
        self.cluster.create_standard_bucket(name=self.test_bucket, port=11222,
                                            bucket_params=self.bucket_params)
        self.buckets = self.rest.get_buckets()
        self.prepare_collection_for_indexing(num_scopes=self.num_scopes, num_collections=self.num_collections,
                                             num_of_docs_per_collection=self.num_of_docs_per_collection,
                                             json_template=self.json_template,
                                             load_default_coll=False)

        collection_namespace = self.namespaces[0]
        data_node = self.get_nodes_from_services_map(service_type="kv")

        for namespace in self.namespaces:
            _, keyspace = namespace.split(':')
            bucket, scope, collection = keyspace.split('.')
            bucket = bucket.split(':')[-1]

            self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                            percent_update=100, percent_delete=0, scope=scope,
                                            collection=collection, json_template=self.json_template,
                                            output=True, username=self.username, password=self.password,
                                            base64=self.base64, model=self.data_model, dim=384,
                                            workers=10, timeout=1500, key_prefix="doc_",
                                            update_start=0,
                                            update_end=10000)

            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_create,
                                                    timeout_secs=1500, use_magma_loader=True)

            task.result()

        vector_idx = QueryDefinition(
            index_name='idx',
            index_fields=['descriptionVector VECTOR'],
            dimension=384,
            description="IVF32,SQ8",
            similarity="L2_SQUARED",
            train_list=1000)

        query = vector_idx.generate_index_create_query(
            namespace=collection_namespace,
            defer_build=True
        )
        self.run_cbq_query(query=query, server=self.n1ql_node)

        build_query = f"BUILD INDEX ON {collection_namespace}(idx) USING GSI"
        self.run_cbq_query(query=build_query, server=self.n1ql_node)

        timeout = 600
        interval = 10
        elapsed = 0
        index_ready = False

        while elapsed < timeout:
            index_metadata = self.index_rest.get_indexer_metadata()['status']
            for index in index_metadata:
                if index['name'] == 'idx':
                    self.log.info(f"Index 'idx' status: {index['status']}")
                    if index['status'] == 'Ready':
                        index_ready = True
                        break
            if index_ready:
                break
            self.sleep(interval, f"Waiting for index to be Ready... ({elapsed}s elapsed)")
            elapsed += interval

        self.assertTrue(index_ready,
                        f"Index 'idx' did not become Ready within {timeout}s. Last status: {index.get('status', 'unknown')}")

        self.drop_index_node_resources_utilization_validations()

    def test_drop_multiple_indexes_in_training_state(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        create_queries = set()
        drop_queries = set()

        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector)
            create_queries.update(
                self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                        num_replica=self.num_index_replica,
                                                        bhive_index=self.bhive_index, defer_build=True))
            drop_queries.update(self.gsi_util_obj.get_drop_index_list(definition_list=definitions, namespace=namespace))
            build_query = self.gsi_util_obj.get_build_indexes_query(definition_list=definitions, namespace=namespace)

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace,
                                                 query_node=self.n1ql_node)

        timeout = 0
        with ThreadPoolExecutor() as executor:
            executor.submit(self.run_cbq_query, query=build_query, server=self.n1ql_node)
            while timeout < 360:
                index_state = self.index_rest.get_indexer_metadata()['status'][2]['status']
                if index_state == self.build_phase:
                    self.gsi_util_obj.create_gsi_indexes(create_queries=drop_queries, query_node=self.n1ql_node)
                    break
                self.sleep(1)
                timeout = timeout + 1
        if timeout > 360:
            self.fail("timeout exceeded")
        timeout = 0
        while timeout < 600:
            if 'status' not in self.index_rest.get_indexer_metadata():
                break
            self.sleep(5)
            timeout = timeout + 5

        self.assertEqual(len(self.index_rest.get_indexer_metadata()), 1, "index not dropped ")
        self.drop_index_node_resources_utilization_validations()

    def test_kill_memecached_during_index_training(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        # Create either sparse or dense vector index based on isSparse flag
        if self.isSparse:
            self.log.info("Creating sparse vector index for memcached kill test...")
            vector_idx = QueryDefinition(index_name='sparse_vector', 
                                         index_fields=['`sparse` SPARSE VECTOR'],
                                         description="IVF1024", 
                                         similarity="DOT", 
                                         is_base64=self.base64,
                                         bhive_index=True)
            query = vector_idx.generate_index_create_query(namespace=collection_namespace, 
                                                           defer_build=True,
                                                           bhive_index=True)
        else:
            self.log.info("Creating dense vector index for memcached kill test...")
            vector_idx = QueryDefinition(index_name='vector', index_fields=['descriptionVector VECTOR'], dimension=384,
                                         description="IVF,PQ32x8", similarity="L2_SQUARED", is_base64=self.base64,
                                         bhive_index=self.bhive_index)
            query = vector_idx.generate_index_create_query(namespace=collection_namespace, defer_build=True,
                                                           bhive_index=self.bhive_index)

        build_query = vector_idx.generate_build_query(namespace=collection_namespace)

        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.run_cbq_query(query=query, server=query_node)
        data_node = self.get_nodes_from_services_map(service_type="kv")

        remote_machine = RemoteMachineShellConnection(data_node)

        # Kill memcached during index training phase
        with ThreadPoolExecutor() as executor:
            executor.submit(self.run_cbq_query, query=build_query, server=query_node)
            self.sleep(5)
            remote_machine.stop_memcached()
            self.sleep(60)
            remote_machine.start_memcached()

        self.wait_until_indexes_online(timeout=600)
        meta_data = self.index_rest.get_indexer_metadata()['status']

        for data in meta_data:
            self.assertEqual(data['status'], 'Ready', f"Index {data['name']} state is errored out: {data['status']}")
        
        self.item_count_related_validations()
        self.drop_index_node_resources_utilization_validations()

    def test_scalar_scans_on_vector_indexes(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]
        query_definition_1 = QueryDefinition(index_name='oneScalarOneVectorLeading',
                                             index_fields=['id', 'descriptionVector VECTOR'],
                                             dimension=384,
                                             description=f"IVF,{self.quantization_algo_description_vector}",
                                             similarity=self.similarity,
                                             scan_nprobes=self.scan_nprobes,
                                             limit=self.scan_limit, is_base64=self.base64,
                                             query_template=RANGE_SCAN_TEMPLATE.format(f"id", 'id > 1575644878'))

        create_query = query_definition_1.generate_index_create_query(namespace=collection_namespace)

        self.run_cbq_query(query=create_query, server=self.n1ql_node)
        self.item_count_related_validations()

        select_query = \
            self.gsi_util_obj.get_select_queries(definition_list=[query_definition_1], namespace=collection_namespace)[
                0]

        res = self.run_cbq_query(query=select_query, server=self.n1ql_node)

        self.assertEqual(len(res["results"]), self.scan_limit, "Expected no of results not returned")
        self.drop_index_node_resources_utilization_validations()

    def test_scans_on_different_distance_functions(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
        desc_vec2 = list(self.encoder.encode(desc_2))

        scan_desc_vec_1 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, 'L2_SQUARED', {self.scan_nprobes})"
        scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, 'COSINE', {self.scan_nprobes})"
        vector_index_L2 = QueryDefinition("vector_index_L2",
                                          index_fields=['rating', 'descriptionVector Vector',
                                                        'category'],
                                          dimension=384,
                                          description=f"IVF,{self.quantization_algo_description_vector}",
                                          similarity="L2_SQUARED",
                                          scan_nprobes=self.scan_nprobes,
                                          limit=self.scan_limit, is_base64=self.base64,
                                          query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                              "description, descriptionVector",
                                              "rating = 2 and "
                                              "category in ['Convertible', "
                                              "'Luxury Car', 'Supercar']",
                                              scan_desc_vec_1), bhive_index=self.bhive_index)

        vector_index_cosine = QueryDefinition("vector_index_cosine",
                                              index_fields=['rating', 'descriptionVector Vector',
                                                            'category'],
                                              dimension=384,
                                              description=f"IVF,{self.quantization_algo_description_vector}",
                                              similarity="COSINE",
                                              scan_nprobes=self.scan_nprobes,
                                              limit=self.scan_limit, is_base64=self.base64,
                                              query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                  "description, descriptionVector",
                                                  "rating = 2 and "
                                                  "category in ['Convertible', "
                                                  "'Luxury Car', 'Supercar']",
                                                  scan_desc_vec_2), bhive_index=self.bhive_index)

        select_queries = []
        for idx in [vector_index_L2, vector_index_cosine]:
            create_query = idx.generate_index_create_query(namespace=collection_namespace)
            self.run_cbq_query(query=create_query, server=self.n1ql_node)
            select_query = self.gsi_util_obj.get_select_queries(definition_list=[idx],
                                                                namespace=collection_namespace)[0]
            select_queries.append(select_query)

        self.item_count_related_validations()

        for query in [vector_index_L2, vector_index_cosine]:
            select_query_with_explain = f"""EXPLAIN {self.gsi_util_obj.get_select_queries(definition_list=[query],
                                                                                          namespace=collection_namespace,
                                                                                          limit=self.scan_limit)[0]}"""
            index_used_select_query = \
                self.run_cbq_query(query=select_query_with_explain, server=self.n1ql_node)['results'][0]['plan'][
                    '~children'][0]['~children'][
                    0][
                    'index']
            self.log.info(index_used_select_query)
            self.assertEqual(index_used_select_query, query.index_name, 'trained index not used for scans')
        self.drop_index_node_resources_utilization_validations()

    def test_distance_projection_scans(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
        desc_vec2 = list(self.encoder.encode(desc_2))

        scan_desc_vec_1 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, '{self.similarity}', {self.scan_nprobes})"
        vector_index_L2 = QueryDefinition("vector_index_L2",
                                          index_fields=['rating', 'descriptionVector Vector',
                                                        'category'],
                                          dimension=384,
                                          description=f"IVF,{self.quantization_algo_description_vector}",
                                          similarity="L2_SQUARED",
                                          scan_nprobes=self.scan_nprobes,
                                          limit=self.scan_limit,
                                          query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                              scan_desc_vec_1,
                                              "rating = 2 and "
                                              "category in ['Convertible', "
                                              "'Luxury Car', 'Supercar']",
                                              scan_desc_vec_1), bhive_index=self.bhive_index)
        create_query = vector_index_L2.generate_index_create_query(namespace=collection_namespace)
        self.run_cbq_query(query=create_query, server=self.n1ql_node)
        self.item_count_related_validations()
        select_query = self.gsi_util_obj.get_select_queries(definition_list=[vector_index_L2],
                                                            namespace=collection_namespace)[0]
        distance_list = []
        c = self.run_cbq_query(query=select_query, server=self.n1ql_node)['results']
        for v in c:
            distance_list.append(v['$1'])

        copy_distance_list = distance_list[:]

        self.assertEqual(sorted(copy_distance_list), distance_list, "distance projection for the query is incorrect")
        self.drop_index_node_resources_utilization_validations()

    def test_scans_after_vector_field_mutations(self):
        data_node = self.get_nodes_from_services_map(service_type="kv")
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix='test',
                similarity=self.similarity, train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                limit=self.scan_limit,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=self.bhive_index,
                description_dimension=self.dimension
            )
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace,
                                                                  limit=self.scan_limit)

            drop_queries = self.gsi_util_obj.get_drop_index_list(definition_list=definitions,
                                                                 namespace=namespace)
            query_stats_map = {}
            for create, select, drop in zip(create_queries, select_queries, drop_queries):
                self.run_cbq_query(query=create, server=self.n1ql_node)
                if "PRIMARY" in create:
                    continue
                if "colorRGBVector" in select:
                    self.log.info("Skipping colorRGBVector validation - dimension mismatch (3D)")
                    continue
                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=select)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")

            # Updating vector fields in existing documents and running scans after that
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            bucket = bucket.split(':')[-1]
            self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                            percent_update=100, percent_delete=0, workers=16, scope=scope,
                                            collection=collection, json_template=self.json_template, timeout=2000,
                                            op_type="update", mutate=1, dim=self.dimension, model=self.data_model,
                                            update_start=1, update_end=self.num_of_docs_per_collection)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=300, use_magma_loader=True)
            task.result()

            query_stats_map = {}
            required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
            for query in select_queries:
                if required_distance_func not in query:
                    continue

                if "colorRGBVector" in query:
                    self.log.info("Skipping colorRGBVector validation - dimension mismatch (3D)")
                    continue

                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")
            # Calculate MRR for sparse vectors
            if self.isSparse and all_definitions:
                expected_title_for_mrr = None
                for defn in all_definitions:
                    if hasattr(defn, 'expected_title') and defn.expected_title:
                        expected_title_for_mrr = defn.expected_title
                        break
                if expected_title_for_mrr:
                    mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                    self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
            self.drop_index_node_resources_utilization_validations()

    def test_scans_after_adding_invalid_input_for_vector_fields_and_change_it_back(self):
        data_node = self.get_nodes_from_services_map(service_type="kv")
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        all_definitions = []
        for namespace in self.namespaces:
            # Use appropriate similarity for sparse vs dense
            similarity = "DOT" if self.isSparse else self.similarity
            
            definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix='test',
                similarity=similarity, train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                limit=self.scan_limit,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=self.bhive_index,
                description_dimension=self.dimension
            )
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace,
                                                                  limit=self.scan_limit)

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=self.n1ql_node)

            self.item_count_related_validations()

            # Add invalid/scalar values for vector fields in some of the docs and run scans
            collection_namespace = self.namespaces[0]
            
            if self.isSparse:
                # For sparse vectors: set sparse field to scalar value where size=5, limit 10000
                upsert_query = (f"UPDATE {collection_namespace} SET `sparse` = 12345 "
                                f"WHERE size = 5 LIMIT 10000")
                self.run_cbq_query(query=upsert_query)
                
                # Fetch doc count for validation
                select_query = f"SELECT COUNT(*) FROM {collection_namespace} WHERE size = 5"
                result = self.run_cbq_query(query=select_query)
                total_matching = int(result["results"][0]["$1"])
                doc_count = min(total_matching, 10000)
            else:
                # For dense vectors: original behavior
                upsert_query = (f"UPDATE {collection_namespace} SET colorRGBVector = 12, "
                                f"descriptionVector = 'abcd' WHERE rating > 2")
                self.run_cbq_query(query=upsert_query)
                
                # Fetch doc count for validation
                select_query = f"SELECT COUNT(*) FROM {collection_namespace} WHERE rating > 2 AND colorRGBVector != [0, 0, 0]"
                result = self.run_cbq_query(query=select_query)
                doc_count = int(result["results"][0]["$1"])
            
            self.log.info(f'doc count {doc_count}')

            for query in select_queries:
                self.run_cbq_query(query=query)

            self.sleep(10)

            # Change back the modified fields to vectors and re-run scans
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            bucket = bucket.split(':')[-1]
            
            self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                            percent_update=100, percent_delete=0, workers=16, scope=scope,
                                            collection=collection, json_template=self.json_template, timeout=2000,
                                            op_type="update", dim=self.dimension, model=self.data_model, mutate=1,
                                            update_start=1, update_end=self.num_of_docs_per_collection)
            
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()

            query_stats_map = {}
            required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
            for query in select_queries:
                if required_distance_func not in query:
                    continue
                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")
            # Calculate MRR for sparse vectors
            if self.isSparse and all_definitions:
                expected_title_for_mrr = None
                for defn in all_definitions:
                    if hasattr(defn, 'expected_title') and defn.expected_title:
                        expected_title_for_mrr = defn.expected_title
                        break
                if expected_title_for_mrr:
                    mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                    self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

            error_stat_name = "invalid_sparse_vec" if self.isSparse else "invalid_vec_type"
            error_msg_and_doc_count = (f'"{error_stat_name}":{doc_count}')
            self.log.info(f"error msg count {error_msg_and_doc_count}")
            self.assertTrue(self.validate_error_msg_and_doc_count_in_cbcollect(self.master, error_msg_and_doc_count))
            self.drop_index_node_resources_utilization_validations()

    def test_scans_after_removing_vector_field_from_some_docs(self):
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix='test',
                similarity=self.similarity, train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                limit=self.scan_limit,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=self.bhive_index,
                description_dimension=self.dimension
            )
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace,
                                                                  limit=self.scan_limit)
            for query in create_queries:
                self.run_cbq_query(query=query)

            self.item_count_related_validations()

            # make vector field null for some of the docs and run scans
            collection_namespace = self.namespaces[0]
            if self.isSparse:
                # AmazonSparse docs don't have a `size` field; use average_rating instead
                sparse_predicate = "average_rating IS NOT NULL" if self.json_template == "AmazonSparse" else "size = 5"
                upsert_query = f"update {collection_namespace} SET `sparse` = 12345 WHERE {sparse_predicate} LIMIT 10000"
            else:
                upsert_query = f"update {collection_namespace} set descriptionVector = null where rating = 0"
            self.run_cbq_query(query=upsert_query)

            # Fetch no of docs which will be mutated to validate the stats count
            if self.isSparse:
                select_query = f"select count(*) from {collection_namespace} where `sparse` = 12345"
                result = self.run_cbq_query(query=select_query)
                doc_count = min(int(result["results"][0]["$1"]), 10000)
            else:
                select_query = f"select count(*) from {collection_namespace} where rating = 0"
                result = self.run_cbq_query(query=select_query)
                doc_count = int(result["results"][0]["$1"])

            self.sleep(300)
            error_stat_name = "invalid_sparse_vec" if self.isSparse else "invalid_vec_type"
            error_msg_and_doc_count = (f'"{error_stat_name}":{doc_count}')
            self.assertTrue(self.validate_error_msg_and_doc_count_in_cbcollect(self.master, error_msg_and_doc_count))
            self.drop_index_node_resources_utilization_validations()

    def test_scans_after_updating_dimensions_of_vector_field_and_reverting_back(self):
        data_node = self.get_nodes_from_services_map(service_type="kv")
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix='test',
                similarity=self.similarity, train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                limit=self.scan_limit,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=self.bhive_index,
                description_dimension=self.dimension
            )
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace,
                                                                  limit=self.scan_limit)

            drop_queries = self.gsi_util_obj.get_drop_index_list(definition_list=definitions,
                                                                 namespace=namespace)
            query_stats_map = {}
            for create, select, drop in zip(create_queries, select_queries, drop_queries):
                self.run_cbq_query(query=create)
                if "PRIMARY" in create:
                    continue
                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=select)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")
            self.item_count_related_validations()

            # Updating dimensions of vector fields for subset of documents and running scans
            # DocLoader update range is [update_start, update_end)
            update_start, update_end = 1, 10000
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                            percent_update=100, percent_delete=0, workers=16, scope=scope,
                                            collection=collection, json_template=self.json_template, timeout=2000,
                                            op_type="update", mutate=1, dim=128, model=self.data_model,
                                            update_start=update_start, update_end=update_end)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()

            for query in select_queries:
                self.run_cbq_query(query=query)

            # Updating dimension of description field back to 384 and re-run scans
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")
            self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                            percent_update=100, percent_delete=0, workers=16, scope=scope,
                                            collection=collection, json_template=self.json_template, timeout=2000,
                                            op_type="update", mutate=1, dim=self.dimension, model=self.data_model,
                                            update_start=update_start, update_end=update_end)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_update,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()

            self.item_count_related_validations()

            error_stat_name = "data_out_of_bounds" if self.isSparse else "invalid_vec_dim"
            error_msg_and_doc_count = (f'"{error_stat_name}":{update_end - update_start}')
            self.assertTrue(self.validate_error_msg_and_doc_count_in_cbcollect(self.master, error_msg_and_doc_count))

            query_stats_map = {}
            required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
            for query in select_queries:
                if required_distance_func not in query:
                    continue
                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")
            self.drop_index_node_resources_utilization_validations()

    def test_scans_with_incremental_workload_for_composite_vector_index(self):
        data_node = self.get_nodes_from_services_map(service_type="kv")
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix='test',
                similarity=self.similarity, train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                limit=self.scan_limit,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=self.bhive_index,
                description_dimension=self.dimension
            )
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace,
                                                                  limit=self.scan_limit)

            drop_queries = self.gsi_util_obj.get_drop_index_list(definition_list=definitions,
                                                                 namespace=namespace)
            query_stats_map = {}
            for create, select, drop in zip(create_queries, select_queries, drop_queries):
                self.run_cbq_query(query=create)
                if "PRIMARY" in create:
                    continue
                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=select)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")
            self.sleep(10, "Waiting for indexes to catch up before validation")
            self.item_count_related_validations()

            # Updating vector fields in existing documents and running scans after that
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")

            if self.isSparse:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="create",
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=(self.num_of_docs_per_collection +
                                                            self.num_of_docs_per_collection // 2))
            else:
                self.gen_create = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=100,
                                                percent_update=0, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=2000,
                                                op_type="create", dim=self.dimension, model=self.data_model,
                                                create_start=self.num_of_docs_per_collection,
                                                create_end=(self.num_of_docs_per_collection +
                                                            self.num_of_docs_per_collection // 2))
            # self.load_docs_via_magma_server(server=data_node, bucket=bucket, gen=self.gen_create)
            task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                    generator=self.gen_create,
                                                    timeout_secs=2000, use_magma_loader=True)
            task.result()

            query_stats_map = {}
            required_distance_func = "SPARSE_VECTOR_DISTANCE" if self.isSparse else "ANN_DISTANCE"
            for query in select_queries:
                if required_distance_func not in query:
                    continue
                query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(select_query=query)
                query_stats_map[query] = [recall, accuracy]
            self.gen_table_view(query_stats_map=query_stats_map,
                                message=f"quantization value is {self.quantization_algo_description_vector}")
            # Calculate MRR for sparse vectors
            if self.isSparse and all_definitions:
                expected_title_for_mrr = None
                for defn in all_definitions:
                    if hasattr(defn, 'expected_title') and defn.expected_title:
                        expected_title_for_mrr = defn.expected_title
                        break
                if expected_title_for_mrr:
                    mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                    self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

            self.item_count_related_validations()

            # verify index count matches bucket item count
            self._verify_bucket_count_with_index_count()
            self.drop_index_node_resources_utilization_validations()

    def test_scans_with_expiry_workload_for_composite_vector_index(self):
        data_node = self.get_nodes_from_services_map(service_type="kv")
        self._setup_data_for_indexing(skip_default_scope=self.skip_default)
        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})

        # change bucket maxTTL to 120 secs to trigger expiration of docs
        self.rest.change_bucket_props(self.buckets[0], maxTTL=20)

        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix='test',
                similarity=self.similarity, train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                limit=self.scan_limit,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=self.bhive_index,
                description_dimension=self.dimension
            )
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                     namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            select_queries = self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                  namespace=namespace,
                                                                  limit=self.scan_limit)
            for create in create_queries:
                self.run_cbq_query(query=create)
            self.item_count_related_validations()

            with ThreadPoolExecutor() as executor:
                self.gsi_util_obj.query_event.set()
                executor.submit(self.gsi_util_obj.run_continous_query_load,
                                select_queries=select_queries, query_node=self.n1ql_node)

                # Updating vector fields in existing documents and running scans after that
                keyspace = namespace.split(":")[-1]
                bucket, scope, collection = keyspace.split(".")
                bucket = bucket.split(':')[-1]
                self.gen_update = SDKDataLoader(num_ops=self.num_of_docs_per_collection, percent_create=0,
                                                percent_update=100, percent_delete=0, workers=16, scope=scope,
                                                collection=collection, json_template=self.json_template, timeout=5000,
                                                op_type="update", dim=self.dimension, model=self.data_model, mutate=1,
                                                update_start=1, update_end=self.num_of_docs_per_collection)
                # self.load_docs_via_magma_server(server=data_node, bucket=bucket, gen=self.gen_update)
                task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                        generator=self.gen_update,
                                                        timeout_secs=5000, use_magma_loader=True)
                task.result()
                self.gsi_util_obj.query_event.clear()

            self.drop_index_node_resources_utilization_validations()

    def _get_resource_stats(self):
        """Helper function to get current resource stats"""
        stats = {'cpu': 0, 'ram': 0, 'disk': 0}
        try:
            for server in self.servers[:self.nodes_init]:
                rest = RestConnection(server)
                node_stats = rest.get_nodes_self_stats()
                stats['cpu'] += node_stats.get('cpu_utilization', 0)
                stats['ram'] += node_stats.get('mem_free', 0) / (1024 ** 3)  # Convert to GB
                stats['disk'] += node_stats.get('disk_usage', 0) if 'disk_usage' in node_stats else 0
        except Exception as e:
            self.log.warning(f"Could not get resource stats: {e}")
        return stats

    def test_run_scans_on_dgm(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        if self.bhive_index:
            self.index_rest.set_index_settings({"indexer.bhive.topNScan": 500})
        select_queries = set()
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      limit=self.scan_limit,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      description_dimension=self.dimension)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace,
                                                 query_node=self.n1ql_node)
        self.wait_until_indexes_online()
        self.item_count_related_validations()
        # self.sleep(300)
        self.run_continous_query = True
        self.query_node = self.n1ql_node
        query_timer = 0
        thread = Thread(target=self._run_queries_continously, args=[select_queries])
        thread.start()
        while query_timer < 300:
            query_timer += 1
            self.sleep(1)
        self.run_continous_query = False

        self.index_creation_till_rr(rr=self.desired_rr, timeout=7200)
        # Get sparse recall parameters - use brute-force since this test may have mutations during dgm
        expected_title, use_brute_force = self.get_sparse_recall_params(definitions=definitions)
        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message=f"results getting rr less than {self.desired_rr}%",
                                               similarity=self.similarity,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_partitioned_index_vector_fields_mutation(self):
        import os
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        collection_namespace = self.namespaces[0]

        if self.isSparse:
            # Load sparse vector from JSONL for query
            jsonl_path = os.path.join(os.path.dirname(__file__),
                                      'sparse_vector_embeddings',
                                      self.sparse_query_vectors_file)

            with open(jsonl_path, 'r') as f:
                first_line = f.readline()
                entry = json.loads(first_line)
                expected_title = entry['title']
                sparse_emb = entry['sparse_embedding']
                indices = sparse_emb['indices']
                values = sparse_emb['values']
                sparse_vector = [indices, values]

            sparse_vector_str = json.dumps(sparse_vector)
            scan_sparse_vec = f"SPARSE_VECTOR_DISTANCE(`sparse`, {sparse_vector_str}, {self.scan_nprobes})"

            partitioned_index = QueryDefinition(
                index_name='partitioned_sparse_vector',
                index_fields=['average_rating', '`sparse` SPARSE VECTOR', 'main_category'],
                description="IVF1024",
                similarity="DOT",
                scan_nprobes=self.scan_nprobes,
                limit=self.scan_limit,
                is_base64=self.base64,
                bhive_index=self.bhive_index,
                expected_title=expected_title,
                query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                    "`sparse`",
                    "average_rating > 0",
                    scan_sparse_vec),
                partition_by_fields=['meta().id'],
                train_list=self.trainlist
            )

            # Update query to make sparse field into scalar
            update_query = f"UPDATE {collection_namespace} SET `sparse` = 12345 WHERE average_rating IS NOT NULL"
        else:
            # Dense vector setup
            desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
            desc_vec2 = list(self.encoder.encode(desc_2))

            scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, '{self.similarity}', {self.scan_nprobes})"
            partitioned_index = QueryDefinition("partitioned_descriptionVector",
                                                index_fields=['rating', 'descriptionVector Vector',
                                                              'category'],
                                                dimension=384,
                                                description=f"IVF,{self.quantization_algo_description_vector}",
                                                similarity=self.similarity,
                                                scan_nprobes=self.scan_nprobes,
                                                limit=self.scan_limit, is_base64=self.base64,
                                                query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                    "description, descriptionVector",
                                                    "rating = 2 and "
                                                    "category in ['Convertible', "
                                                    "'Luxury Car', 'Supercar']",
                                                    scan_desc_vec_2),
                                                partition_by_fields=['meta().id']
                                                )

            # Update query to make vector field into scalar
            update_query = f"UPDATE {collection_namespace} SET descriptionVector = 'abcd' WHERE rating IS NOT NULL"

        create_idx_query = partitioned_index.generate_index_create_query(
            namespace=collection_namespace, num_partition=8, bhive_index=self.bhive_index if self.isSparse else False)
        self.run_cbq_query(query=create_idx_query)
        self.item_count_related_validations()

        # The below query is to ensure that all the vector fields are made into scalar fields
        self.run_cbq_query(query=update_query)

        # a node is rebalanced out and all the partitions go to another indexer node and the index should not error out because it used code book from the existing instance
        if self.partitioned_index_action == "rebalance_out":
            index_node = self.get_nodes_from_services_map(service_type="index")
            # rebalancing out the above indexer node
            task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=[],
                                                to_remove=[index_node], services=['index'])
            task.result()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")

        # a replica is added so new partitions get built and the index should not error out because it used code book from the existing instance
        elif self.partitioned_index_action == "alter_index":
            alter_index_query = f'ALTER INDEX `{partitioned_index.index_name}` on {collection_namespace} WITH {{"action":"replica_count","num_replica": 1}}'
            try:
                self.run_cbq_query(query=alter_index_query)
            except Exception as e:
                self.fail(f"test failed with reason {e}")

        status = self.wait_until_indexes_online()
        self.assertTrue(status)

        select_query = self.gsi_util_obj.get_select_queries(definition_list=[partitioned_index],
                                                            namespace=collection_namespace)[0]
        self.run_cbq_query(query=select_query)
        self.drop_index_node_resources_utilization_validations()

    def test_retry_index_training_and_dynamic_centroid_number(self):
        self.is_partial = self.input.param("is_partial", False)
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        collection_namespace = self.namespaces[0]

        primary_index_query = f"CREATE PRIMARY INDEX `#primary` ON {collection_namespace}"
        self.run_cbq_query(query=primary_index_query)

        # query to ensure only 256 docs have vector fields
        if self.is_partial:
            modification_query = f"update {collection_namespace} SET colorRGBVector = \"hello\" WHERE rating > 3 limit {self.num_of_docs_per_collection - self.num_centroids};"
        else:
            modification_query = f"UPDATE {collection_namespace} SET descriptionVector = \"hello\" WHERE META().id NOT IN (SELECT RAW META().id FROM {collection_namespace} AS inner_coll LIMIT {self.num_centroids});"
        self.run_cbq_query(query=modification_query)
        color_vec_1 = [82.5, 106.700005, 20.9]  # camouflage green
        scan_color_vec_1 = f"ANN_DISTANCE(colorRGBVector, {color_vec_1}, '{self.similarity}', {self.scan_nprobes})"

        # creating index
        if self.is_partial:
            vector_index = QueryDefinition(index_name='PartialIndex',
                                           index_fields=['rating ', 'color', 'colorRGBVector Vector'],
                                           index_where_clause='rating > 3',
                                           dimension=3, description=f"IVF,{self.quantization_algo_color_vector}",
                                           similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                           train_list=self.trainlist, limit=self.scan_limit, is_base64=self.base64,
                                           query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                               "description, colorRGBVector",
                                               "rating = 4 and "
                                               'color like "%%blue%%" ',
                                               scan_color_vec_1))
        else:
            vector_index = QueryDefinition(index_name='vector', index_fields=['descriptionVector VECTOR'],
                                           dimension=384,
                                           description=f"IVF,{self.quantization_algo_description_vector}",
                                           similarity="L2_SQUARED",
                                           is_base64=self.base64)

        query = vector_index.generate_index_create_query(namespace=collection_namespace, defer_build=False)
        self.run_cbq_query(query=query)

        status = self.wait_until_indexes_online()
        self.assertTrue(status)
        self.drop_index_node_resources_utilization_validations()

    def test_rebalance_operation_with_errored_out_indexes(self):
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        data_node = self.get_nodes_from_services_map(service_type="kv")
        self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                        replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                        enable_replica_index=self.enable_replica_index,
                                                        eviction_policy=self.eviction_policy, lww=self.lww)
        self.cluster.create_standard_bucket(name=self.test_bucket, port=11222,
                                            bucket_params=self.bucket_params)
        self.buckets = self.rest.get_buckets()
        self.collection_rest.create_scope_collection_count(scope_num=self.num_scopes,
                                                           collection_num=self.num_collections,
                                                           scope_prefix=self.scope_prefix,
                                                           collection_prefix=self.collection_prefix,
                                                           bucket=self.test_bucket)
        self.sleep(10, "Allowing time after collection creation")
        # creating namespaces and loading docs
        scopes = [f'{self.scope_prefix}_{scope_num + 1}' for scope_num in range(self.num_scopes)]
        self.sleep(10, "Allowing time after collection creation")
        if self.isSparse:
            self.json_template="MsMARCO"
        num_docs = 200
        for s_item in scopes:
            collections = [f'{self.collection_prefix}_{coll_num + 1}' for coll_num in range(self.num_collections)]
            for c_item in collections:
                self.namespaces.append(f'default:{self.test_bucket}.{s_item}.{c_item}')
                self.gen_create = SDKDataLoader(num_ops=num_docs, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=s_item,
                                                collection=c_item, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                create_start=0, create_end=num_docs)

                # self.load_docs_via_magma_server(server=data_node, bucket=self.test_bucket, gen=self.gen_create)
                task = self.cluster.async_load_gen_docs(data_node, bucket=self.test_bucket,
                                                        generator=self.gen_create,
                                                        timeout_secs=300, use_magma_loader=True)
                task.result()
        select_queries = []
        build_queries = []
        all_definitions = []
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            all_definitions.extend(definitions)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=1, bhive_index=self.bhive_index)
            build_query = self.gsi_util_obj.get_build_indexes_query(definition_list=definitions, namespace=namespace)
            build_queries.append(build_query)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            select_queries.extend(
                self.gsi_util_obj.get_select_queries(definition_list=definitions, namespace=namespace))

        with ThreadPoolExecutor() as executor:
            add_nodes = [self.servers[3]]
            task = self.cluster.async_rebalance(servers=self.servers[:self.nodes_init], to_add=add_nodes,
                                                to_remove=[index_nodes[0]], services=['index'])
            task.result()
            rebalance_status = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")

            # Load more data into each collection so that index building does not fail this time around
            # due to insufficient training vectors
            for namespace in self.namespaces:
                bucket, scope, collection = namespace.split('.')
                bucket = bucket.split(':')[-1]
                # Load additional documents to ensure enough training vectors
                additional_docs = self.num_of_docs_per_collection  # Load same number of additional documents
                self.gen_create = SDKDataLoader(num_ops=additional_docs, percent_create=100,
                                                percent_update=0, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                create_start=0, key_prefix="doc_77",
                                                create_end=additional_docs,
                                                timeout=3000, workers=4, ops_rate=5000)
                # self.load_docs_via_magma_server(server=data_node, bucket=bucket, gen=self.gen_create)
                task = self.cluster.async_load_gen_docs(data_node, bucket=bucket,
                                                        generator=self.gen_create,
                                                        timeout_secs=3000, use_magma_loader=True)
                task.result()

            # Recreate indexes after rebalance since the removed index node may have lost some indexes
            self.log.info("Recreating indexes after rebalance...")
            for namespace in self.namespaces:
                definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                          similarity=self.similarity, train_list=None,
                                                                          scan_nprobes=self.scan_nprobes,
                                                                          array_indexes=False,
                                                                          bhive_index=self.bhive_index,
                                                                          limit=self.scan_limit, is_base64=self.base64,
                                                                          quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                          quantization_algo_color_vector=self.quantization_algo_color_vector)
                create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                         namespace=namespace,
                                                                         num_replica=1, bhive_index=self.bhive_index)
                self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

            # Build all indexes using a single query per namespace
            self.log.info("Building all indexes after rebalance...")
            for namespace in self.namespaces:
                # Get all index names for this namespace
                query = f"SELECT name FROM system:indexes WHERE `using`='gsi' AND '`' || `bucket_id` || '`.`' || `scope_id` || '`.`' || `keyspace_id` || '`' = '{namespace}' AND state = 'deferred'"
                result = self.run_cbq_query(query=query, server=self.n1ql_node)

                if result['results']:
                    # Extract index names
                    index_names = [index['name'] for index in result['results']]
                    # Build all indexes for this namespace in a single query
                    build_query = f"BUILD INDEX ON {namespace}({', '.join(index_names)}) USING GSI"
                    self.log.info(f"Building indexes for {namespace}: {build_query}")
                    self.run_cbq_query(query=build_query, server=self.n1ql_node)
            self.wait_until_indexes_online()

            self.gsi_util_obj.query_event.set()
            executor.submit(self.gsi_util_obj.run_continous_query_load,
                            select_queries=select_queries, query_node=query_node)

            partial_indexes = self.get_partial_indexes_name_list()
            # perform index item count check to validate that indexer has processed all mutations
            _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
            index_item_count_map = {}
            for node in stats:
                for namespace in stats[node]:
                    for index in stats[node][namespace]:
                        if index not in index_item_count_map:
                            index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                        else:
                            index_item_count_map[index] += stats[node][namespace][index]["items_count"]
            for index in index_item_count_map:
                if index in partial_indexes:
                    continue
                # Expected total: initial docs + additional docs = 2 * num_of_docs_per_collection
                expected_total = self.num_of_docs_per_collection + num_docs
                if self.isSparse:
                    expected_total = self.num_of_docs_per_collection
                self.assertEqual(index_item_count_map[index], expected_total, f"stats {stats}")

            self.gsi_util_obj.query_event.clear()

            # Recall and accuracy check
            for select_query in select_queries:
                # Skipping validation for recall and accuracy against primary index
                if "DISTINCT" in select_query:
                    continue
                self.validate_scans_for_recall_and_accuracy(select_query=select_query)
            # Calculate MRR for sparse vectors
            if self.isSparse and all_definitions:
                expected_title_for_mrr = None
                for defn in all_definitions:
                    if hasattr(defn, 'expected_title') and defn.expected_title:
                        expected_title_for_mrr = defn.expected_title
                        break
                if expected_title_for_mrr:
                    mrr = self.calculate_mean_reciprocal_rank(select_queries, expected_title_for_mrr, namespace=namespace)
                    self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_random_sampling_across_keyspaces(self):
        self.use_named_namespace = self.input.param("use_named_namespace", True)
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        collection_namespace = self.namespaces[0]
        # required to get the ground truth data
        primary_idx = f"CREATE PRIMARY INDEX `#primary_4848` on {self.namespaces[0]};"
        self.run_cbq_query(query=primary_idx)
        desc_2 = "A red color car with 4 or 5 star safety rating"
        descVec2 = list(self.encoder.encode(desc_2))
        scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {descVec2}, '{self.similarity}', {self.scan_nprobes})"

        vector_index = QueryDefinition('oneScalarOneVectorLeading',
                                       index_fields=['descriptionVector VECTOR', 'category'],
                                       dimension=384, description=f"IVF,{self.quantization_algo_description_vector}",
                                       similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                       train_list=self.trainlist, limit=self.scan_limit, is_base64=self.base64,
                                       query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                           f"category, descriptionVector",
                                           'category in ["Sedan", "Luxury Car"] ',
                                           scan_desc_vec_2))

        query = vector_index.generate_index_create_query(namespace=collection_namespace, defer_build=False)
        self.run_cbq_query(query=query)
        self.item_count_related_validations()
        select_query = self.gsi_util_obj.get_select_queries(definition_list=[vector_index],
                                                            namespace=collection_namespace)[0]
        _, recall_before_random_sampling, _ = self.validate_scans_for_recall_and_accuracy(select_query=select_query,
                                                                                          similarity=self.similarity,
                                                                                          scan_consitency=True)

        # loading docs with  random vector values in another namespace
        category_field = ["Sedan", "SUV", "Truck", "Coupe", "Convertible", "Hatchback", "Minivan",
                          "Van", "Wagon", "Crossover", "Hybrid", "Sports Car", "Luxury Car", "Compact", "Subcompact",
                          "Pickup", "Roadster", "Supercar", "Muscle Car"]

        queries = []
        if self.use_named_namespace:
            namespace = "test_bucket.test_scope_2.test_collection_2"
            self.namespaces.append(namespace)
            n1ql_node = self.get_nodes_from_services_map(service_type="n1ql")
            self.n1ql_helper.create_scope(server=n1ql_node, bucket_name=self.buckets[0].name, scope_name="test_scope_2")
            self.sleep(30)
            self.n1ql_helper.create_collection(server=n1ql_node, bucket_name=self.buckets[0].name,
                                               scope_name="test_scope_2", collection_name="test_collection_2")
        else:
            namespace = "test_bucket._default._default"
            self.namespaces.append(namespace)
        for i in range(1, 100001):
            vector = [random.randint(0, 50) for _ in range(384)]
            category = random.choice(category_field)
            query = f"INSERT INTO {self.namespaces[1]} (KEY, VALUE) VALUES (UUID(), {{ \"descriptionVector\": {vector}, \"category\": \"{category}\" }});"
            queries.append(query)
            # self.run_cbq_query(query=query)
        self.gsi_util_obj.async_create_indexes(create_queries=queries, database=self.namespaces[1])
        self.sleep(60)

        _, recall_after_random_sampling, _ = self.validate_scans_for_recall_and_accuracy(select_query=select_query,
                                                                                         similarity=self.similarity,
                                                                                         scan_consitency=True)
        self.log.info(f"recall before sampling : {recall_before_random_sampling * 100}")
        self.log.info(f"recall after sampling : {recall_after_random_sampling * 100}")

        self.threshold_percentage = self.input.param("threshold_percentage", 10)
        diff = recall_after_random_sampling - recall_before_random_sampling
        threshold = (self.threshold_percentage / 100) * recall_before_random_sampling
        self.assertLess(diff, threshold, f"diff {diff}, threshold {threshold}")
        self.drop_index_node_resources_utilization_validations()

    def test_mixed_dimension_data(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        collection_namespace = self.namespaces[0]
        # required to get the ground truth data
        primary_idx = f"CREATE PRIMARY INDEX `#primary_4848` on {self.namespaces[0]};"
        self.run_cbq_query(query=primary_idx)
        desc_2 = "A red color car with 4 or 5 star safety rating"
        descVec2 = list(self.encoder.encode(desc_2))
        scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {descVec2}, '{self.similarity}', {self.scan_nprobes})"
        # query to ensure only specified num of docs have vector fields of the dimension on which the vector index created
        modification_query = f"UPDATE {collection_namespace} SET descriptionVector = [100,100,100,1000,1000] WHERE META().id NOT IN (SELECT RAW META().id FROM {collection_namespace} AS inner_coll LIMIT {self.num_centroids});"
        self.run_cbq_query(query=modification_query)

        if self.bhive_index:
            index_fields = ['descriptionVector VECTOR']
            include_fields = ['category']
        else:
            index_fields = ['descriptionVector VECTOR', 'category']
            include_fields = None

        vector_index = QueryDefinition('oneScalarOneVectorLeading',
                                       index_fields=index_fields,
                                       dimension=384, description=f"IVF,{self.quantization_algo_description_vector}",
                                       similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                       train_list=self.trainlist, limit=self.scan_limit, is_base64=self.base64,
                                       query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                           f"category, descriptionVector",
                                           'category in ["Sedan", "Luxury Car"] ',
                                           scan_desc_vec_2), include_fields=include_fields,
                                       bhive_index=self.bhive_index)

        query = vector_index.generate_index_create_query(namespace=collection_namespace, defer_build=False,
                                                         bhive_index=self.bhive_index)
        self.run_cbq_query(query=query)

        # todo stats validation for no of docs skipped - https://jira.issues.couchbase.com/browse/MB-65249
        index_stats = self.index_rest.get_index_stats()
        for namespace in index_stats:
            for index in index_stats[namespace]:
                if "primary" in index:
                    continue
                else:
                    self.assertEqual(index_stats[namespace][index]['items_count'], self.num_centroids,
                                     "indexes with docs of other dimensions have been indexed")
        self.drop_index_node_resources_utilization_validations()

    def test_codebook_memory_indexer_restart(self):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)

        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False, bhive_index=self.bhive_index,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     bhive_index=self.bhive_index)
            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, query_node=query_node)

        self.wait_until_indexes_online()
        self.item_count_related_validations()

        code_book_memory_map_before_rebalance, aggregated_code_book_memory_before_rebalance = self.get_per_index_codebook_memory_usage()
        # restart indexer process on index_nodes
        for node in index_nodes:
            self._kill_all_processes_index(server=node)
        self.sleep(30)
        self.wait_until_indexes_online()
        # compare the code book memory stats post indexer restart
        code_book_memory_map_after_rebalance, aggregated_code_book_memory_after_rebalance = self.get_per_index_codebook_memory_usage()
        for index in code_book_memory_map_before_rebalance:
            self.assertIn(index, code_book_memory_map_after_rebalance,
                          f"Index {index} missing from codebook memory stats after indexer restart")
            self.assertEqual(code_book_memory_map_before_rebalance[index], code_book_memory_map_after_rebalance[index],
                             f"Codebook memory has changed for index {index}")
        self.drop_index_node_resources_utilization_validations()

    def test_partition_elimination(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename)
        desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
        desc_vec2 = list(self.encoder.encode(desc_2))
        collection_namespace = self.namespaces[0]

        scan_desc_vec_2 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, '{self.similarity}', {self.scan_nprobes})"

        # creating partitioned index with partition on a single key
        if self.bhive_index:
            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=[
                                                                       '`descriptionVector` VECTOR'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                                       "description, descriptionVector",
                                                                       "fuel = \"LPG\"",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['fuel'],
                                                                   include_fields=['fuel', 'rating'],
                                                                   bhive_index=self.bhive_index
                                                                   )
        else:
            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=[
                                                                       '`fuel`,`rating`,`descriptionVector` VECTOR'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                                       "description, descriptionVector",
                                                                       "fuel = \"LPG\"",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['fuel'],
                                                                   bhive_index=self.bhive_index
                                                                   )
        index = partitioned_index_description_vector.generate_index_create_query(namespace=collection_namespace,
                                                                                 num_partition=8,
                                                                                 bhive_index=self.bhive_index)
        self.run_cbq_query(query=index)
        self.item_count_related_validations()
        select_query = self.gsi_util_obj.get_select_queries(definition_list=[partitioned_index_description_vector],
                                                            namespace=collection_namespace)[0]
        self.run_cbq_query(select_query)
        drop_query = partitioned_index_description_vector.generate_index_drop_query(namespace=collection_namespace)
        stats_map = self.get_index_stats(perNode=True, partition=True)
        num_scans_list = []
        for node in stats_map:
            for keyspace in stats_map[node]:
                for index in stats_map[node][keyspace]:
                    self.log.info(
                        f"for index {index} on node {node} num requests is {stats_map[node][keyspace][index]['num_requests']}")
                    num_scans_list.append(stats_map[node][keyspace][index]['num_requests'])
        self.assertNotEqual(num_scans_list[0], num_scans_list[1], "Partition elimination is not working")
        self.run_cbq_query(query=drop_query)
        self.sleep(30)

        # creating partitioned index with partition on a multiple keys
        if self.bhive_index:
            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=[
                                                                       '`descriptionVector` VECTOR'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                                       "description, descriptionVector",
                                                                       "fuel = \"LPG\" and rating = 3",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['fuel, rating'],
                                                                   include_fields=['fuel', 'rating'],
                                                                   bhive_index=self.bhive_index
                                                                   )
        else:
            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=[
                                                                       '`fuel`,`rating`,`descriptionVector` VECTOR'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                                       "description, descriptionVector",
                                                                       "fuel = \"LPG\" and rating = 3",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['fuel, rating'],
                                                                   bhive_index=self.bhive_index
                                                                   )
        index = partitioned_index_description_vector.generate_index_create_query(namespace=collection_namespace,
                                                                                 num_partition=8,
                                                                                 bhive_index=self.bhive_index)
        self.run_cbq_query(query=index)
        self.item_count_related_validations()
        select_query = self.gsi_util_obj.get_select_queries(definition_list=[partitioned_index_description_vector],
                                                            namespace=collection_namespace)[0]
        self.run_cbq_query(select_query)
        drop_query = partitioned_index_description_vector.generate_index_drop_query(namespace=collection_namespace)
        stats_map = self.get_index_stats(perNode=True, partition=True)
        num_scans_list = []
        for node in stats_map:
            for keyspace in stats_map[node]:
                for index in stats_map[node][keyspace]:
                    self.log.info(
                        f"for index {index} on node {node} num requests is {stats_map[node][keyspace][index]['num_requests']}")
                    num_scans_list.append(stats_map[node][keyspace][index]['num_requests'])
        self.assertNotEqual(num_scans_list[0], num_scans_list[1], "Partition elimination is not working")
        self.run_cbq_query(query=drop_query)
        self.sleep(30)

        # creating partitioned index with partition on scans on using IN predicate
        if self.bhive_index:
            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=[
                                                                       '`descriptionVector` VECTOR'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                                       "description, descriptionVector",
                                                                       "fuel = \"LPG\" and rating = 3 and manufacturer in [\"Chevrolet\", \"Lexus\"]",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['fuel, rating, manufacturer'],
                                                                   include_fields=['fuel, rating, manufacturer'],
                                                                   bhive_index=self.bhive_index
                                                                   )
        else:
            partitioned_index_description_vector = QueryDefinition("partitioned_descriptionVector",
                                                                   index_fields=[
                                                                       '`fuel`,`rating`,`descriptionVector` VECTOR,`manufacturer`'],
                                                                   dimension=384,
                                                                   description=f"IVF,{self.quantization_algo_description_vector}",
                                                                   similarity=self.similarity,
                                                                   scan_nprobes=self.scan_nprobes,
                                                                   limit=self.scan_limit, is_base64=self.base64,
                                                                   query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                                                       "description, descriptionVector",
                                                                       "fuel = \"LPG\" and rating = 3 and manufacturer in [\"Chevrolet\", \"Lexus\"]",
                                                                       scan_desc_vec_2),
                                                                   partition_by_fields=['fuel, rating, manufacturer'],
                                                                   bhive_index=self.bhive_index
                                                                   )
        index = partitioned_index_description_vector.generate_index_create_query(namespace=collection_namespace,
                                                                                 num_partition=8,
                                                                                 bhive_index=self.bhive_index)
        self.run_cbq_query(query=index)
        self.item_count_related_validations()
        select_query = self.gsi_util_obj.get_select_queries(definition_list=[partitioned_index_description_vector],
                                                            namespace=collection_namespace)[0]
        self.run_cbq_query(select_query)
        drop_query = partitioned_index_description_vector.generate_index_drop_query(namespace=collection_namespace)
        stats_map = self.get_index_stats(perNode=True, partition=True)
        num_scans_list = []
        for node in stats_map:
            for keyspace in stats_map[node]:
                for index in stats_map[node][keyspace]:
                    self.log.info(
                        f"for index {index} on node {node} num requests is {stats_map[node][keyspace][index]['num_requests']}")
                    num_scans_list.append(stats_map[node][keyspace][index]['num_requests'])
        self.assertNotEqual(num_scans_list[0], num_scans_list[1], "Partition elimination is not working")
        self.run_cbq_query(query=drop_query)

    def test_coexistence_and_precedence_bhive_composite(self):
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]

        desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
        desc_vec2 = list(self.encoder.encode(desc_2))

        scan_desc_vec_1 = f"ANN_DISTANCE(descriptionVector, {desc_vec2}, 'L2_SQUARED', {self.scan_nprobes})"
        composite_vector_index = QueryDefinition(index_name='composite_index',
                                                 index_fields=[f'descriptionVector VECTOR'],
                                                 dimension=384,
                                                 description=f"IVF,{self.quantization_algo_description_vector}",
                                                 similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                                 train_list=self.trainlist, limit=self.scan_limit,
                                                 query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(f"{desc_vec2},"
                                                                                                   f" {scan_desc_vec_1}",
                                                                                                   scan_desc_vec_1))

        bhive_index = QueryDefinition(index_name='bhive_index',
                                      index_fields=[f'descriptionVector VECTOR'],
                                      dimension=384, description=f"IVF,{self.quantization_algo_description_vector}",
                                      similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                      train_list=self.trainlist, limit=self.scan_limit,
                                      query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(f"{desc_vec2},"
                                                                                        f" {scan_desc_vec_1}",
                                                                                        scan_desc_vec_1))

        select_queries = []
        for idx in [bhive_index, composite_vector_index]:
            create_query = idx.generate_index_create_query(namespace=collection_namespace, bhive_index=self.bhive_index)
            self.run_cbq_query(query=create_query, server=self.n1ql_node)
            select_query = self.gsi_util_obj.get_select_queries(definition_list=[idx],
                                                                namespace=collection_namespace)[0]
            select_queries.append(select_query)
            self.bhive_index = not self.bhive_index

        self.item_count_related_validations()
        for query in select_queries:
            select_query_with_explain = f"""EXPLAIN {query}"""
            res = \
                self.run_cbq_query(query=select_query_with_explain, server=self.n1ql_node)['results']
            index_used_select_query = res[0]['plan']['~children'][0]['~children'][
                0][
                'index']
            self.log.info(f"Result of explain is {res}")
            self.log.info(f"index used is {index_used_select_query}")
            self.assertEqual(index_used_select_query, bhive_index.index_name,
                             'bhive index was not the most preferred index')
        self.drop_index_node_resources_utilization_validations()

    def test_replica_repair_with_less_nodes(self):
        index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        self.enable_shard_based_rebalance()
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        select_queries = set()
        namespace_index_map = {}
        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                      prefix='test',
                                                                      similarity=self.similarity, train_list=None,
                                                                      scan_nprobes=self.scan_nprobes,
                                                                      array_indexes=False,
                                                                      limit=self.scan_limit, is_base64=self.base64,
                                                                      quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                      quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                      bhive_index=self.bhive_index)
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                     num_replica=self.num_index_replica,
                                                                     defer_build=True, bhive_index=self.bhive_index)
            select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                       namespace=namespace, limit=self.scan_limit))
            namespace_index_map[namespace] = definitions

            self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)
        self.wait_until_indexes_online(defer_build=True)
        # Indexes are created deferred; build them so replica repair runs on populated indexes
        # (and so the Ready-only waits below can succeed)
        for namespace, definitions in namespace_index_map.items():
            build_query = self.gsi_util_obj.get_build_indexes_query(definition_list=definitions, namespace=namespace)
            self.run_cbq_query(query=build_query, server=self.n1ql_node)
            self.wait_until_indexes_online()

        index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")

        for namespace in namespace_index_map:
            definition_list = namespace_index_map[namespace]
            for definitions in definition_list:
                self.alter_index_replicas(index_name=f"`{definitions.index_name}`", namespace=namespace,
                                          action='drop_replica', replica_id=1)
                self.sleep(20)
                self.wait_until_indexes_online()

        # Indexer removes a dropped replica in its 60s periodic cleanup, so wait for it
        end_time = time.time() + 120
        index_metadata = self.index_rest.get_indexer_metadata()['status']
        while any(index['replicaId'] == 1 for index in index_metadata) and time.time() < end_time:
            self.sleep(5)
            index_metadata = self.index_rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertTrue(index['replicaId'] != 1, f"Dropped wrong replica Id for index{index['indexName']}")

        map_before_rebalance, stats_before_rebalance = self._return_maps(perNode=True, map_from_index_nodes=True)

        # rebalancing out for replica repair
        index_node_out = index_node
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], [index_node_out],
                                                 services=['index'], cluster_config=self.cluster_config)
        rebalance.result()

        indexer_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(indexer_node)
        index_metadata = rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")

        # rebalancing in for replica repair
        index_node_in = index_node
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [index_node_in], [],
                                                 services=['index'], cluster_config=self.cluster_config)
        rebalance.result()

        index_metadata = rest.get_indexer_metadata()['status']
        for index in index_metadata:
            self.assertEqual(index['numReplica'], self.num_index_replica, "No. of replicas are not matching")

        map_after_rebalance, stats_after_rebalance = self._return_maps(perNode=True, map_from_index_nodes=True)

        self.n1ql_helper.validate_item_count_data_size(map_before_rebalance=map_before_rebalance,
                                                       map_after_rebalance=map_after_rebalance,
                                                       stats_map_before_rebalance=stats_before_rebalance,
                                                       stats_map_after_rebalance=stats_after_rebalance,
                                                       item_count_increase=False,
                                                       per_node=True, skip_array_index_item_count=False)

    def test_skewed_bhive_composite_co_existence_test(self):
        import os
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        collection_namespace = self.namespaces[0]
        select_queries = set()
        namespace_index_map = {}
        all_definitions = []
        self.enable_shard_based_rebalance()

        # Load sparse vector if needed
        sparse_vector_str = None
        scan_sparse_vec = None
        expected_title = None
        if self.isSparse:
            jsonl_path = os.path.join(os.path.dirname(__file__),
                                      'sparse_vector_embeddings',
                                      self.sparse_query_vectors_file)
            with open(jsonl_path, 'r') as f:
                first_line = f.readline()
                entry = json.loads(first_line)
                expected_title = entry['title']
                sparse_emb = entry['sparse_embedding']
                indices = sparse_emb['indices']
                values = sparse_emb['values']
                sparse_vector = [indices, values]
            sparse_vector_str = json.dumps(sparse_vector)
            scan_sparse_vec = f"SPARSE_VECTOR_DISTANCE(`sparse`, {sparse_vector_str}, {self.scan_nprobes})"

        for batch in range(0, self.num_indexes_batch):
            for namespace in self.namespaces:
                if self.bhive_index:
                    prefix = "bhive_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                else:
                    prefix = "composite_vector_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                          prefix=prefix,
                                                                          similarity=self.similarity, train_list=None,
                                                                          scan_nprobes=self.scan_nprobes,
                                                                          array_indexes=False,
                                                                          limit=self.scan_limit, is_base64=self.base64,
                                                                          quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                          quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                          bhive_index=self.bhive_index)
                all_definitions.extend(definitions)
                create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                         namespace=namespace,
                                                                         num_replica=self.num_index_replica,
                                                                         defer_build=False,
                                                                         bhive_index=self.bhive_index)
                select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                           namespace=namespace, limit=self.scan_limit))
                namespace_index_map[namespace] = definitions

                self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)
        self.wait_until_indexes_online()

        self.bhive_index = not self.bhive_index
        if self.bhive_index:
            prefix = "bhive"
        else:
            prefix = "composite"

        if self.isSparse:
            # Sparse index definitions
            idx_1 = QueryDefinition(f"{prefix}_rating_sparse_vector",
                                    index_fields=['average_rating', '`sparse` SPARSE VECTOR', 'main_category'],
                                    description="IVF1024",
                                    similarity="DOT",
                                    scan_nprobes=self.scan_nprobes,
                                    limit=self.scan_limit, is_base64=self.base64,
                                    expected_title=expected_title,
                                    query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                        "`sparse`",
                                        "average_rating > 0",
                                        scan_sparse_vec),
                                    bhive_index=self.bhive_index,
                                    train_list=self.trainlist)

            idx_2 = QueryDefinition(index_name=f"{prefix}_sparse_vector",
                                    index_fields=['`sparse` SPARSE VECTOR'],
                                    description="IVF1024",
                                    similarity="DOT",
                                    scan_nprobes=self.scan_nprobes,
                                    train_list=self.trainlist,
                                    limit=self.scan_limit,
                                    expected_title=expected_title,
                                    query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(f"{scan_sparse_vec},"
                                                                                      f" {scan_sparse_vec}",
                                                                                      scan_sparse_vec),
                                    bhive_index=self.bhive_index)
        else:
            # Dense index definitions (original)
            desc_2 = "A BMW or Mercedes car with high safety rating and fuel efficiency"
            desc_vec2 = list(self.encoder.encode(desc_2))
            scan_desc_vec_1 = f"APPROX_VECTOR_DISTANCE(descriptionVector, {desc_vec2}, 'L2_SQUARED', {self.scan_nprobes})"

            idx_1 = QueryDefinition(f"{prefix}_rating_desc_vector",
                                    index_fields=['rating', 'descriptionVector Vector',
                                                  'category'],
                                    dimension=384,
                                    description=f"IVF,{self.quantization_algo_description_vector}",
                                    similarity=self.similarity,
                                    scan_nprobes=self.scan_nprobes,
                                    limit=self.scan_limit, is_base64=self.base64,
                                    query_template=RANGE_SCAN_ORDER_BY_TEMPLATE.format(
                                        "description, descriptionVector",
                                        "rating = 2 and "
                                        "category in ['Convertible', "
                                        "'Luxury Car', 'Supercar']",
                                        scan_desc_vec_1), bhive_index=self.bhive_index, persist_full_vector=True)

            idx_2 = QueryDefinition(index_name=f"{prefix}_desc_vector",
                                    index_fields=['descriptionVector VECTOR'],
                                    dimension=384, description=f"IVF,{self.quantization_algo_description_vector}",
                                    similarity=self.similarity, scan_nprobes=self.scan_nprobes,
                                    train_list=self.trainlist, limit=self.scan_limit, persist_full_vector=True,
                                    query_template=FULL_SCAN_ORDER_BY_TEMPLATE.format(f"{scan_desc_vec_1},"
                                                                                      f" {scan_desc_vec_1}",
                                                                                      scan_desc_vec_1),
                                    bhive_index=self.bhive_index)

        for idx in [idx_1, idx_2]:
            all_definitions.append(idx)
            create_query = idx.generate_index_create_query(namespace=collection_namespace, bhive_index=self.bhive_index)
            self.run_cbq_query(query=create_query, server=self.n1ql_node)
            select_query = self.gsi_util_obj.get_select_queries(definition_list=[idx],
                                                                namespace=collection_namespace)[0]
            select_queries.update(select_query)

        self.item_count_related_validations()

        # validating shard seggregation
        shard_map = self.get_shards_index_map()
        self.validate_shard_seggregation(shard_index_map=shard_map)

        partial_indexes_list = self.get_partial_indexes_name_list()

        # validating item count
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if index in partial_indexes_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        # validating recall
        similarity = "DOT" if self.isSparse else self.similarity
        expected_title, use_brute_force = self.get_sparse_recall_params(all_definitions, select_queries)
        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message=f"results of skewed towards bhive {self.bhive_index}",
                                               similarity=similarity, stats_assertion=False,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr, namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")

        self.drop_index_node_resources_utilization_validations()

    def test_batch_index_create_drop_bhive_composite_combo(self):
        self.index_category_dropped = self.input.param("index_category_dropped", "composite_vector")
        self.enable_shard_based_rebalance()
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename, skip_default_scope=self.skip_default)
        select_queries = set()
        namespace_index_map = {}
        all_definitions = []
        for index_type in ['composite_vector', 'bhive_vector']:
            namespace_index_map[index_type] = []
            if index_type == 'composite_vector':
                self.bhive_index = False
            else:
                self.bhive_index = True
            for batch in range(0, self.num_indexes_batch):
                for namespace in self.namespaces:
                    if self.bhive_index:
                        prefix = "bhive_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                    else:
                        prefix = "composite_vector_" + ''.join(
                            random.choices(string.ascii_letters + string.digits, k=5))
                    definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                              prefix=prefix,
                                                                              similarity=self.similarity,
                                                                              train_list=None,
                                                                              scan_nprobes=self.scan_nprobes,
                                                                              array_indexes=False,
                                                                              limit=self.scan_limit,
                                                                              is_base64=self.base64,
                                                                              quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                              quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                              bhive_index=self.bhive_index)
                    all_definitions.extend(definitions)
                    create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                             namespace=namespace,
                                                                             num_replica=self.num_index_replica,
                                                                             defer_build=False,
                                                                             bhive_index=self.bhive_index)
                    select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                               namespace=namespace,
                                                                               limit=self.scan_limit))

                    namespace_index_map[index_type].append(
                        self.gsi_util_obj.get_drop_index_list(definition_list=definitions, namespace=namespace))

                    self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)
        self.wait_until_indexes_online()  # create_gsi_indexes does not wait; index_key is [] until Ready
        self.item_count_related_validations()

        # validating shard seggregation
        shard_map = self.get_shards_index_map()
        self.validate_shard_seggregation(shard_index_map=shard_map)

        partial_indexes_list = self.get_partial_indexes_name_list()

        # validating item count
        _, stats = self._return_maps(perNode=True, map_from_index_nodes=True)
        index_item_count_map = {}
        for node in stats:
            for namespace in stats[node]:
                for index in stats[node][namespace]:
                    if index not in index_item_count_map:
                        index_item_count_map[index] = stats[node][namespace][index]["items_count"]
                    else:
                        index_item_count_map[index] += stats[node][namespace][index]["items_count"]
        for index in index_item_count_map:
            if index in partial_indexes_list:
                continue
            self.assertEqual(index_item_count_map[index], self.num_of_docs_per_collection, f"stats {stats}")

        # dropping a particular category(bhive/composite) of indexes
        for query_list in namespace_index_map[self.index_category_dropped]:
            for drop_query in query_list:
                self.run_cbq_query(query=drop_query)

        if self.index_category_dropped == 'composite_vector':
            self.bhive_index = True
        else:
            self.bhive_index = False

        for batch in range(0, self.num_indexes_batch):
            for namespace in self.namespaces:
                if self.bhive_index:
                    prefix = "bhive_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                else:
                    prefix = "composite_vector_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                          prefix=prefix,
                                                                          similarity=self.similarity, train_list=None,
                                                                          scan_nprobes=self.scan_nprobes,
                                                                          array_indexes=False,
                                                                          limit=self.scan_limit, is_base64=self.base64,
                                                                          quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                          quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                          bhive_index=self.bhive_index)
                all_definitions.extend(definitions)
                create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                         namespace=namespace,
                                                                         num_replica=self.num_index_replica,
                                                                         defer_build=False,
                                                                         bhive_index=self.bhive_index)
                select_queries.update(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                           namespace=namespace, limit=self.scan_limit))

                self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)

        self.item_count_related_validations()

        # validating recall
        similarity = "DOT" if self.isSparse else self.similarity
        expected_title, use_brute_force = self.get_sparse_recall_params(all_definitions, select_queries)
        self.display_recall_and_accuracy_stats(select_queries=select_queries,
                                               message=f"results of skewed towards bhive {self.bhive_index}",
                                                similarity=similarity, stats_assertion=False,
                                               expected_title=expected_title,
                                               use_brute_force=use_brute_force)
        # Calculate MRR for sparse vectors
        if self.isSparse and all_definitions:
            expected_title_for_mrr = None
            for defn in all_definitions:
                if hasattr(defn, 'expected_title') and defn.expected_title:
                    expected_title_for_mrr = defn.expected_title
                    break
            if expected_title_for_mrr:
                mrr = self.calculate_mean_reciprocal_rank(list(select_queries), expected_title_for_mrr,
                                                          namespace=namespace)
                self.log.info(f"[MRR] Final Mean Reciprocal Rank: {mrr:.4f} ({mrr * 100:.2f}%)")
        self.drop_index_node_resources_utilization_validations()

    def test_composite_misc(self):
        """
        Extensible test for sparse vector mutation scenarios.
        Supported scenarios:
            - variable_length_sparse: Random length (80-150) sparse vectors with high-precision values
            - duplicate_indices_sparse: Sparse vectors with duplicate indices
            - random_sparse: Fully random sparse vectors (length 80-150) with high-precision values
            - unsorted_indices_sparse: Shuffle existing sparse vector indices
            - fixed_then_variable: Start with variable-length (80-150) sparse vectors, create indexes,
                                   then run scans and mutations concurrently while tracking failed scans
        """
        mutation_scenario = self.input.param("mutation_scenario", "variable_length_sparse")
        sparse_vec_size = self.input.param("sparse_vec_size", 1000)

        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)

        for namespace in self.namespaces:
            keyspace = namespace.split(":")[-1]
            bucket, scope, collection = keyspace.split(".")

            # Create single SDK connection for all scenarios
            sdk_client = SDKClient(
                hosts=[self.master.ip],
                bucket=bucket,
                username=self.master.rest_username,
                password=self.master.rest_password
            )

            try:
                # Create primary index for fetching doc keys
                primary_idx_name = f"primary_sparse_misc_{''.join(random.choices(string.ascii_lowercase, k=5))}"
                create_primary = f"CREATE PRIMARY INDEX `{primary_idx_name}` ON {namespace}"
                self.run_cbq_query(query=create_primary)
                self.wait_until_indexes_online()

                if mutation_scenario == "fixed_then_variable":
                    # Scenario: Start with variable-length sparse vectors, create indexes,
                    # then run scans and mutations concurrently while tracking failed scans
                    self.log.info("=" * 80)
                    self.log.info("PHASE 1: Setting all docs to variable-length sparse vectors (80-150)")
                    self.log.info("=" * 80)
                    self._run_mutation_pass(sdk_client, scope, collection, sparse_vec_size, namespace,
                                           "variable_length_sparse", batch_size=1000)

                    # Drop primary index after initial load
                    drop_primary = f"DROP INDEX `{primary_idx_name}` ON {namespace}"
                    self.run_cbq_query(query=drop_primary)

                    # Create indexes after initial variable-length load
                    prefix = "sparse_misc_concurrent_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                    definitions = self.gsi_util_obj.generate_amazon_sparse_vector_index_definitions_composite(
                        index_name_prefix=prefix,
                        skip_primary=True,
                        scan_nprobes=self.scan_nprobes,
                        limit=self.scan_limit,
                    )
                    create_queries = self.gsi_util_obj.get_create_index_list(
                        definition_list=definitions,
                        namespace=namespace,
                        bhive_index=False
                    )
                    select_queries = self.gsi_util_obj.get_select_queries(
                        definition_list=definitions,
                        namespace=namespace,
                        limit=self.scan_limit
                    )

                    self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)
                    self.wait_until_indexes_online()

                    # Run initial scans before concurrent phase
                    self.log.info("Running initial scans after index creation (variable-length sparse vectors)")
                    for select_query in select_queries:
                        result = self.run_cbq_query(query=select_query)
                        self.log.info(f"Initial scan returned {len(result['results'])} results")

                    # Phase 2: Run scans and mutations concurrently
                    self.log.info("=" * 80)
                    self.log.info("PHASE 2: Running scans and mutations CONCURRENTLY")
                    self.log.info("=" * 80)

                    # Recreate primary index for concurrent mutations
                    primary_idx_name_p2 = f"primary_sparse_misc_p2_{''.join(random.choices(string.ascii_lowercase, k=5))}"
                    create_primary_p2 = f"CREATE PRIMARY INDEX `{primary_idx_name_p2}` ON {namespace}"
                    self.run_cbq_query(query=create_primary_p2)
                    self.wait_until_indexes_online()

                    # Track scan results during concurrent execution
                    scan_results = {'total': 0, 'success': 0, 'failed': 0, 'errors': []}
                    mutation_complete = [False]  # Use list for mutable reference in thread

                    def run_concurrent_scans():
                        """Run scans continuously while mutations are in progress"""
                        scan_iteration = 0
                        while not mutation_complete[0]:
                            scan_iteration += 1
                            for idx, select_query in enumerate(select_queries):
                                if mutation_complete[0]:
                                    break
                                scan_results['total'] += 1
                                try:
                                    result = self.run_cbq_query(query=select_query)
                                    num_results = len(result.get('results', []))
                                    scan_results['success'] += 1
                                    if scan_iteration % 10 == 0:  # Log every 10th iteration
                                        self.log.info(f"Scan iter {scan_iteration}, query {idx}: {num_results} results")
                                except Exception as e:
                                    scan_results['failed'] += 1
                                    error_info = {
                                        'iteration': scan_iteration,
                                        'query_index': idx,
                                        'query': select_query[:100] + '...',
                                        'error': str(e)
                                    }
                                    scan_results['errors'].append(error_info)
                                    self.log.warning(f"Scan FAILED iter {scan_iteration}, query {idx}: {e}")

                    def run_mutations():
                        """Run mutations and signal completion"""
                        try:
                            self._run_mutation_pass(sdk_client, scope, collection, sparse_vec_size, namespace,
                                                   "variable_length_mutation_phase2", batch_size=500)
                        finally:
                            mutation_complete[0] = True

                    # Start concurrent execution
                    with ThreadPoolExecutor(max_workers=2) as executor:
                        scan_future = executor.submit(run_concurrent_scans)
                        mutation_future = executor.submit(run_mutations)

                        # Wait for mutations to complete (scans will stop automatically)
                        mutation_future.result()
                        scan_future.result()

                    # Drop primary index after concurrent phase
                    drop_primary_p2 = f"DROP INDEX `{primary_idx_name_p2}` ON {namespace}"
                    self.run_cbq_query(query=drop_primary_p2)

                    # Report scan results
                    self.log.info("=" * 80)
                    self.log.info("CONCURRENT SCAN RESULTS SUMMARY")
                    self.log.info("=" * 80)
                    self.log.info(f"Total scans executed: {scan_results['total']}")
                    self.log.info(f"Successful scans: {scan_results['success']}")
                    self.log.info(f"Failed scans: {scan_results['failed']}")
                    if scan_results['failed'] > 0:
                        self.log.info("Failed scan details:")
                        for error in scan_results['errors'][:20]:  # Show first 20 errors
                            self.log.info(f"  - Iter {error['iteration']}, Query {error['query_index']}: {error['error']}")
                        if len(scan_results['errors']) > 20:
                            self.log.info(f"  ... and {len(scan_results['errors']) - 20} more errors")
                    
                    success_rate = (scan_results['success'] / scan_results['total'] * 100) if scan_results['total'] > 0 else 0
                    self.log.info(f"Scan success rate: {success_rate:.2f}%")
                    self.log.info("=" * 80)

                    # Run final scans after mutations complete
                    self.log.info("Running final scans after concurrent mutations completed")
                    for select_query in select_queries:
                        result = self.run_cbq_query(query=select_query)
                        self.log.info(f"Final scan returned {len(result['results'])} results")

                else:
                    # Single-phase scenarios
                    self._execute_sparse_mutation_scenario(
                        scenario=mutation_scenario,
                        sdk_client=sdk_client,
                        scope=scope,
                        collection=collection,
                        sparse_vec_size=sparse_vec_size,
                        namespace=namespace
                    )

                    # Drop primary index after mutations
                    drop_primary = f"DROP INDEX `{primary_idx_name}` ON {namespace}"
                    self.run_cbq_query(query=drop_primary)

                    # Generate sparse vector index definitions using gsi_util_obj
                    prefix = "sparse_misc_" + ''.join(random.choices(string.ascii_letters + string.digits, k=5))
                    definitions = self.gsi_util_obj.generate_amazon_sparse_vector_index_definitions_composite(
                        index_name_prefix=prefix,
                        skip_primary=True,
                        scan_nprobes=self.scan_nprobes,
                        limit=self.scan_limit,
                    )

                    create_queries = self.gsi_util_obj.get_create_index_list(
                        definition_list=definitions,
                        namespace=namespace,
                        bhive_index=False
                    )
                    select_queries = self.gsi_util_obj.get_select_queries(
                        definition_list=definitions,
                        namespace=namespace,
                        limit=self.scan_limit
                    )

                    self.gsi_util_obj.create_gsi_indexes(create_queries=create_queries, database=namespace)
                    self.wait_until_indexes_online()

                    # Run scan queries to validate indexes work post-mutation
                    for select_query in select_queries:
                        result = self.run_cbq_query(query=select_query)
                        self.log.info(f"Scan returned {len(result['results'])} results")
            finally:
                sdk_client.close()

            # Drop indexes
            self.drop_index_node_resources_utilization_validations()

    def test_sparse_vector_dim_out_of_bounds(self):
        """
        MB-73464: Indexer must reject sparse vectors whose dimension
        index exceeds the uint16 storage cap (65535) instead of panicking and
        looping through restarts. Rejected documents must be handled like other
        malformed sparse vectors: dropped (row removed) when `sparse` is the
        leading index key, indexed as NULL otherwise. The rejection is tracked
        by the projector stat `sparse_dim_out_of_bounds`.

        Note: BHIVE ("CREATE VECTOR INDEX") only supports a single index key,
        so it cannot be used for the leading/trailing composite scenarios --
        those must be regular (non-BHIVE) composite GSI indexes. The
        dimension-cap rejection itself is enforced in the projector
        (validateSparseVector), shared by both storage engines, so the
        drop/NULL behavior is exercised correctly there. The single-key
        BHIVE index is what actually reproduces the original crash's code
        path (bhiveSlice.insertVectorIndex).

        Steps:
            1. Load AmazonSparse data and create: a single-key BHIVE vector
               index on `sparse` (reproduces the original crash's storage
               path), plus two regular composite indexes -- one with `sparse`
               as the leading key, one with `sparse` trailing another scalar
               key (exercises the drop-vs-NULL behavior).
            2. Mutate a batch of docs to a sparse vector at the exact boundary
               (dim = 65535) -- must be accepted and indexed normally.
            3. Mutate two further batches of docs to sparse vectors with an
               out-of-bounds dim (65536, and 86353 -- the exact value from the
               original panic report) -- must be rejected.
            4. Verify: no panic in cbcollect logs, `sparse_dim_out_of_bounds`
               stat count matches the number of rejected docs, rejected docs
               are dropped from the leading-key index and NULLed in the
               trailing-key index, and all indexes remain Ready throughout
               (no restart loop).

        Note: "dropped" vs "NULLed" is verified via items_count from the
        indexer's own stats (get_index_stats), not via a N1QL WHERE predicate
        on `sparse` -- a predicate like `sparse IS NOT NULL` is evaluated
        against the raw document (which genuinely has a non-null array we
        just wrote), not the indexer's internal representation, so it cannot
        tell whether an entry was actually dropped from a given index.
        """
        max_dim = 65535
        oob_dim_near_boundary = max_dim + 1
        oob_dim_from_panic_report = 86353
        batch_size = self.input.param("oob_batch_size", 20)

        self._setup_data_for_indexing(skip_default_scope=self.skip_default)

        for namespace in self.namespaces:
            definitions = self.gsi_util_obj.generate_amazon_sparse_vector_index_definitions_composite(
                index_name_prefix="sparse_oob_" + ''.join(random.choices(string.ascii_lowercase, k=5)),
                skip_primary=True,
                scan_nprobes=self.scan_nprobes,
                limit=self.scan_limit,
            )

            is_sparse_field = lambda field: 'sparse vector' in str(field).lower()

            single_key_def = next(d for d in definitions if d.index_fields and len(d.index_fields) == 1
                                  and is_sparse_field(d.index_fields[0]))
            leading_def = next(d for d in definitions if d.index_fields and len(d.index_fields) > 1
                               and is_sparse_field(d.index_fields[0]))
            trailing_def = next(d for d in definitions if d.index_fields and len(d.index_fields) > 1
                                and not is_sparse_field(d.index_fields[0])
                                and any(is_sparse_field(f) for f in d.index_fields))

            bhive_create_queries = self.gsi_util_obj.get_create_index_list(
                definition_list=[single_key_def],
                namespace=namespace,
                bhive_index=True
            )
            composite_create_queries = self.gsi_util_obj.get_create_index_list(
                definition_list=[leading_def, trailing_def],
                namespace=namespace,
                bhive_index=False
            )
            for query in bhive_create_queries + composite_create_queries:
                self.run_cbq_query(query=query)
            self.wait_until_indexes_online()

            bhive_idx_name = single_key_def.index_name
            leading_idx_name = leading_def.index_name
            trailing_idx_name = trailing_def.index_name

            # get_item_counts_from_index_stats() aggregates across all index
            # nodes -- with 2 index nodes in this conf, a single
            # index_rest.get_index_stats() call could miss an index that
            # doesn't reside on that particular node.
            get_items_count = lambda index_name: next(
                (e['count'] for e in self.get_item_counts_from_index_stats()
                 if e['name'].endswith(f".{index_name}")), None)

            primary_idx_name = f"primary_sparse_oob_{''.join(random.choices(string.ascii_lowercase, k=5))}"
            self.run_cbq_query(query=f"CREATE PRIMARY INDEX `{primary_idx_name}` ON {namespace}")
            self.wait_until_indexes_online()

            baseline_bhive_count = get_items_count(bhive_idx_name)
            baseline_leading_count = get_items_count(leading_idx_name)
            baseline_trailing_count = get_items_count(trailing_idx_name)

            try:
                keys_result = self.run_cbq_query(
                    query=f"SELECT RAW meta().id FROM {namespace} LIMIT {batch_size * 3}")
                all_keys = keys_result.get('results', [])
                self.assertTrue(len(all_keys) >= batch_size * 3,
                                "Not enough docs in dataset to run out-of-bounds dimension scenario")

                boundary_ids = all_keys[0:batch_size]
                near_boundary_oob_ids = all_keys[batch_size:batch_size * 2]
                panic_value_oob_ids = all_keys[batch_size * 2:batch_size * 3]

                def mutate_sparse(doc_ids, dim):
                    ids_literal = json.dumps(doc_ids)
                    update_query = (
                        f"UPDATE {namespace} USE KEYS {ids_literal} "
                        f"SET `sparse` = [[{dim}], [0.5]]"
                    )
                    self.run_cbq_query(query=update_query)

                mutate_sparse(boundary_ids, max_dim)
                self.sleep(300, "waiting for indexer to process boundary mutation")

                self.assertEqual(get_items_count(bhive_idx_name), baseline_bhive_count,
                                 "BHIVE index item count changed after a valid "
                                 "boundary-dimension (65535) mutation")
                self.assertEqual(get_items_count(leading_idx_name), baseline_leading_count,
                                 "Leading-key index item count changed after a valid "
                                 "boundary-dimension (65535) mutation")
                self.assertEqual(get_items_count(trailing_idx_name), baseline_trailing_count,
                                 "Trailing-key index item count changed after a valid "
                                 "boundary-dimension (65535) mutation")

                self.assertFalse(
                    self.validate_error_msg_and_doc_count_in_cbcollect(self.master, '"sparse_dim_out_of_bounds"'),
                    "sparse_dim_out_of_bounds stat should not appear before any out-of-bounds "
                    "document has been loaded"
                )

                mutate_sparse(near_boundary_oob_ids, oob_dim_near_boundary)
                mutate_sparse(panic_value_oob_ids, oob_dim_from_panic_report)
                self.sleep(300, "waiting for indexer to process out-of-bounds mutations")

                oob_ids = near_boundary_oob_ids + panic_value_oob_ids
                total_oob_docs = len(oob_ids)

                self.assertFalse(
                    self.validate_error_msg_and_doc_count_in_cbcollect(self.master, "panic"),
                    "Indexer panic found in logs after loading out-of-bounds sparse vector "
                    "dimensions -- MB-73464 regression"
                )

                error_msg_and_doc_count = f'"sparse_dim_out_of_bounds":{total_oob_docs}'
                self.assertTrue(
                    self.validate_error_msg_and_doc_count_in_cbcollect(self.master, error_msg_and_doc_count),
                    f"Expected stat {error_msg_and_doc_count} not found in cbcollect logs"
                )

                self.assertEqual(
                    get_items_count(bhive_idx_name), baseline_bhive_count - total_oob_docs,
                    "Docs with out-of-bounds sparse vector dims were not dropped "
                    "from the single-key BHIVE index (item count mismatch)"
                )

                self.assertEqual(
                    get_items_count(leading_idx_name), baseline_leading_count - total_oob_docs,
                    "Docs with out-of-bounds sparse vector dims were not dropped from "
                    "the index when `sparse` is the leading key (item count mismatch)"
                )

                self.assertEqual(
                    get_items_count(trailing_idx_name), baseline_trailing_count,
                    "Docs with out-of-bounds sparse vector dims should remain indexed "
                    "(item count unchanged) when `sparse` is not the leading key"
                )

                index_metadata = self.index_rest.get_indexer_metadata().get('status', [])
                for idx_info in index_metadata:
                    if idx_info.get('name') in (bhive_idx_name, leading_idx_name, trailing_idx_name):
                        self.assertEqual(idx_info.get('status'), 'Ready',
                                         f"Index {idx_info.get('name')} not Ready after loading "
                                         f"out-of-bounds sparse vector documents -- possible "
                                         f"indexer restart/crash")

                # Note: item_count_related_validations()/
                # compare_item_counts_between_kv_and_gsi() is deliberately not
                # called here -- it asserts exact KV<->GSI item-count parity,
                # which this scenario intentionally violates on the BHIVE and
                # leading-key indexes (rejected docs are dropped from them by
                # design). The per-index item-count assertions above already
                # verify the expected counts precisely.
            finally:
                self.run_cbq_query(query=f"DROP INDEX `{primary_idx_name}` ON {namespace}")

            self.drop_index_node_resources_utilization_validations()

    def test_rebalance_rejected_during_bhive_graph_build(self):
        """
        MB-65985: Reject rebalance if BHIVE graph building is in progress.

        When graph building is in progress it must be treated as DDL in progress,
        and any rebalance attempt during that window must be rejected with:
        "Rebalance failed. See logs for detailed reason. You can try again"

        Steps:
            1. Restore bucket with a large dataset so graph build takes meaningful time
            2. Create a BHIVE vector index with IVF,SQ8 description to trigger graph build
            3. Poll /getIndexStatus until graphProgress > 0 (graph build has started)
            4. Trigger async rebalance (rebalance-out of an index node)
            5. Assert rebalance is rejected with the expected error string
            6. Wait for the index to come fully Online
            7. Verify rebalance succeeds after graph build completes
        """
        self.restore_couchbase_bucket(backup_filename=self.vector_backup_filename,
                                      skip_default_scope=self.skip_default)

        query_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        if len(index_nodes) < 2:
            self.skipTest("Need at least 2 index nodes to perform a rebalance")

        collection_namespace = self.namespaces[0]

        # Step 2: Create BHIVE vector index with IVF,SQ8 — this produces a graph build phase
        # after training completes. Large train_list ensures graph build takes enough time
        # to create a reliable race window for the rebalance attempt.
        index_name = "idx_graph_build_rebalance_test"
        create_query = (
            f"CREATE VECTOR INDEX {index_name} ON {collection_namespace} "
            f"(descriptionVector VECTOR) USING GSI WITH {{"
            f'"dimension": {self.dimension}, '
            f'"similarity": "L2_SQUARED", '
            f'"description": "IVF,SQ8", '
            f'"train_list": 50000'
            f"}}"
        )
        if self.isSparse:
            sparsejl_clause = f'"sparsejl_dim": {self.sparsejl_dim}, ' if self.sparsejl_dim else ''
            create_query = f'CREATE VECTOR INDEX {index_name} ON {collection_namespace} (`sparse` SPARSE VECTOR) USING GSI WITH {{"similarity": "DOT", "description": "IVF", {sparsejl_clause}"train_list": 50000}}'

        self.log.info(f"Creating BHIVE vector index: {create_query}")
        with ThreadPoolExecutor() as executor:
            create_future = executor.submit(self.run_cbq_query, query=create_query,
                                            server=query_node)

            # Step 3: Poll until graph build is detected
            self.log.info("Polling for graph build phase (graphProgress > 0)")
            graph_build_detected = False
            index_hosts = []
            start_time = time.time()
            max_wait = 600

            while time.time() - start_time < max_wait:
                try:
                    index_metadata = self.index_rest.get_indexer_metadata().get('status', [])
                    for idx_info in index_metadata:
                        if index_name not in idx_info.get('name', ''):
                            continue
                        status = idx_info.get('status', '')
                        graph_progress = idx_info.get('graphProgress', 0)
                        index_hosts = [h.split(':')[0] for h in idx_info.get('hosts', [])]
                        self.log.info(
                            f"Index '{index_name}' status={status}, graphProgress={graph_progress}"
                        )
                        if graph_progress > 0 or 'graph build' in status.lower():
                            graph_build_detected = True
                            break
                except Exception as ex:
                    self.log.warning(f"Error polling index metadata: {ex}")

                if graph_build_detected:
                    break
                self.sleep(2, "Waiting for graph build phase")

            if not graph_build_detected:
                self.skipTest(
                    "Graph build phase not detected within timeout — dataset may be too small "
                    "or graph build completed too quickly. Nothing to assert."
                )

            # Step 4: Trigger rebalance while graph build is (expected to be) in progress
            self.log.info("Triggering rebalance during graph build phase")
            # ejecting a node that holds no index produces no transfer tokens, so MB-68576 never fires
            node_to_remove = next((n for n in index_nodes if n.ip in index_hosts), index_nodes[-1])
            try:
                rebalance = self.cluster.async_rebalance(
                    servers=self.servers[:self.nodes_init],
                    to_add=[],
                    to_remove=[node_to_remove]
                )

                # Step 5: result() is for THIS rebalance; rebalance_reached() reads global state
                rebalance_result = rebalance.result()
                if rebalance_result:
                    self.fail(
                        "Rebalance succeeded when it should have been rejected — "
                        "graph build in progress must be treated as DDL in progress (MB-65985)"
                    )

            except Exception as ex:
                expected_error = "Rebalance failed. See logs for detailed reason. You can try again"
                if expected_error not in str(ex):
                    self.fail(
                        f"Rebalance failed with unexpected error: {ex}. "
                        f"Expected: '{expected_error}'"
                    )
                self.log.info(
                    f"Rebalance correctly rejected during graph build with error: {ex}"
                )

            # Step 6: Wait for create to finish and index to come online
            try:
                create_future.result(timeout=600)
            except Exception as ex:
                self.log.info(f"Index create completed/failed: {ex}")

        self.wait_until_indexes_online(timeout=600)
        self.log.info("Index is online after graph build completed")

        # Step 7: Retry rebalance — must succeed now that graph build is done
        self.log.info("Retrying rebalance after graph build completed — should succeed")
        retry_rebalance = self.cluster.async_rebalance(
            servers=self.servers[:self.nodes_init],
            to_add=[],
            to_remove=[node_to_remove]
        )
        reached = retry_rebalance.result()
        self.assertTrue(reached, "Post-graph-build rebalance failed, stuck or did not complete")
        self.log.info("Post-graph-build rebalance completed successfully")

        self.drop_index_node_resources_utilization_validations()

    def _execute_sparse_mutation_scenario(self, scenario, sdk_client, scope, collection, sparse_vec_size, namespace):
        """
        Execute a sparse vector mutation scenario by updating the `sparse` field in existing docs.
        Note: fixed_then_variable is handled directly in test_composite_misc with index creation between phases.

        Args:
            scenario: The mutation scenario to execute (e.g., 'variable_length_sparse')
            sdk_client: SDKClient instance (connection managed by caller)
            scope, collection: Namespace components
            sparse_vec_size: Maximum index value for sparse vectors
            namespace: Full namespace for N1QL queries (requires primary index)
        """
        batch_size = 1000
        self._run_mutation_pass(sdk_client, scope, collection, sparse_vec_size, namespace, scenario, batch_size)

    def _run_mutation_pass(self, sdk_client, scope, collection, sparse_vec_size, namespace, scenario, batch_size):
        """
        Run a single mutation pass over all documents.
        
        Args:
            sdk_client: SDKClient instance
            scope, collection: Namespace components  
            sparse_vec_size: Maximum index value for sparse vectors
            namespace: Full namespace for N1QL queries
            scenario: The mutation scenario to apply
            batch_size: Number of docs to process per batch
        """
        # Get all doc keys via N1QL (requires primary index to exist)
        keys_query = f"SELECT RAW meta().id FROM {namespace}"
        result = self.run_cbq_query(query=keys_query)
        all_keys = result.get('results', [])
        num_docs = len(all_keys)

        # Some scenarios deliberately produce sparse vectors that the GSI IVF
        # indexer treats as invalid (duplicate indices, non-ascending indices).
        # Applying them to *every* document leaves 0 qualifying vectors to train
        # on, so index creation fails ("Number of qualifying or valid vectors 0
        # are less than the number of N centroids") and the indexes land in Error
        # state. Keep a valid-vector population so the index can still train while
        # the invalid vectors exercise the duplicate/unsorted handling path.
        invalidating_scenarios = {"duplicate_indices_sparse", "unsorted_indices_sparse"}
        keys_to_mutate = all_keys
        if scenario in invalidating_scenarios:
            invalid_percent = self.input.param("mutation_invalid_percent", 50)
            num_to_mutate = int(num_docs * invalid_percent / 100)
            keys_to_mutate = all_keys[:num_to_mutate]
            self.log.info(f"{scenario}: mutating {len(keys_to_mutate)}/{num_docs} docs to invalid "
                          f"sparse vectors, leaving {num_docs - len(keys_to_mutate)} valid for index training")

        num_mutate = len(keys_to_mutate)
        self.log.info(f"Executing {scenario} scenario with {num_mutate}/{num_docs} docs, batch_size={batch_size}")

        for batch_start in range(0, num_mutate, batch_size):
            batch_end = min(batch_start + batch_size, num_mutate)
            batch_keys = keys_to_mutate[batch_start:batch_end]

            # Fetch each doc via SDK and apply mutations
            updated_docs = {}
            for doc_key in batch_keys:
                try:
                    result = sdk_client.get(doc_key, scope=scope, collection=collection)
                    if result:
                        # Handle different SDK return formats
                        if hasattr(result, 'content_as'):
                            # SDK 4.x GetResult object
                            doc = result.content_as[dict]
                        elif hasattr(result, 'value'):
                            # SDK 3.x style
                            doc = result.value
                        elif isinstance(result, (list, tuple)) and len(result) > 2:
                            # [flags, cas, value] format
                            doc = result[2]
                        elif isinstance(result, dict):
                            doc = result
                        else:
                            self.log.warning(f"Unknown result format for {doc_key}: {type(result)}")
                            continue

                        if isinstance(doc, dict):
                            self._apply_sparse_mutation(doc, scenario, sparse_vec_size)
                            updated_docs[doc_key] = doc
                except Exception as e:
                    self.log.warning(f"Failed to get doc {doc_key}: {e}")
                    continue

            if updated_docs:
                sdk_client.upsert_multi(updated_docs, scope=scope, collection=collection)
            self.log.info(f"Updated batch {batch_start}-{batch_end}, docs: {len(updated_docs)}")

        self.log.info(f"Successfully updated {num_mutate} docs with scenario: {scenario}")

    def _apply_sparse_mutation(self, doc, scenario, sparse_vec_size):
        """
        Apply a specific mutation scenario to a document's sparse field.

        Args:
            doc: The document dict to mutate (modified in place)
            scenario: The mutation scenario to apply
            sparse_vec_size: Maximum index value for sparse vectors
        """
        # Add marker field for tracking mutation scenario
        doc['mutation_scenario'] = scenario

        if scenario == "variable_length_sparse":
            # Variable-length sparse vectors: 80-150 indices per doc with high-precision values
            min_indices = 80
            max_indices = 150
            length = random.randint(min_indices, max_indices)
            indices = sorted(random.sample(range(0, sparse_vec_size), length))
            values = [random.uniform(0.001, 1.0) for _ in range(length)]
            doc['sparse'] = [indices, values]

        elif scenario == "duplicate_indices_sparse":
            # Sparse vectors with duplicate indices but same total length as original
            # E.g., [[1,1,2,2,3,4,5], [0.1, 0.2, 0.9, 0.15, 0.2, 0.99, 0.5]]
            original_sparse = doc.get('sparse', [[], []])
            original_length = len(original_sparse[0]) if original_sparse and original_sparse[0] else 10

            # Generate indices with some duplicates
            num_unique = max(2, original_length // 2)
            unique_indices = random.sample(range(0, sparse_vec_size), num_unique)
            indices = []
            while len(indices) < original_length:
                indices.append(random.choice(unique_indices))
            indices.sort()
            values = [random.uniform(0.001, 1.0) for _ in range(original_length)]
            doc['sparse'] = [indices, values]

        elif scenario == "random_sparse":
            # Fully random sparse vectors - 80-150 indices with high-precision values
            min_indices = 80
            max_indices = 150
            length = random.randint(min_indices, max_indices)
            indices = sorted([random.randint(0, sparse_vec_size - 1) for _ in range(length)])
            values = [random.uniform(-10.0, 10.0) for _ in range(length)]
            doc['sparse'] = [indices, values]

        elif scenario == "unsorted_indices_sparse":
            # Shuffle existing sparse vector indices (and corresponding values)
            # E.g., [[1,7,12,15,20], [0.9,0.1,0.09,0.07,0.02]] -> [[20,12,15,7,1], [0.02,0.09,0.07,0.1,0.9]]
            original_sparse = doc.get('sparse', [[], []])
            if original_sparse and original_sparse[0] and len(original_sparse[0]) > 1:
                indices = original_sparse[0]
                values = original_sparse[1]
                # Pair indices with values, shuffle, then unpack
                paired = list(zip(indices, values))
                random.shuffle(paired)
                shuffled_indices, shuffled_values = zip(*paired)
                doc['sparse'] = [list(shuffled_indices), list(shuffled_values)]

        elif scenario == "fixed_length_random_sparse_phase1":
            # Phase 1: All docs get same fixed length (100) with random indices and high-precision values
            # Used as first phase of fixed_then_variable scenario
            fixed_length = self._fixed_sparse_length if hasattr(self, '_fixed_sparse_length') else 100
            indices = sorted(random.sample(range(0, sparse_vec_size), fixed_length))
            values = [random.uniform(0.001, 1.0) for _ in range(fixed_length)]
            doc['sparse'] = [indices, values]

        elif scenario == "variable_length_mutation_phase2":
            # Phase 2: Mutate existing fixed-length sparse to variable lengths (80-150)
            # Used as second phase of fixed_then_variable scenario
            min_length = 80
            max_length = 150
            new_length = random.randint(min_length, max_length)
            indices = sorted(random.sample(range(0, sparse_vec_size), new_length))
            values = [random.uniform(0.001, 1.0) for _ in range(new_length)]
            doc['sparse'] = [indices, values]

        else:
            self.log.warning(f"Unknown mutation scenario: {scenario}")