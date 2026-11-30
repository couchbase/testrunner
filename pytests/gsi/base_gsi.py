import ast
import base64
import copy
import json
import logging
import math
import os
import random
import re
import string
import struct
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from string import ascii_letters, digits

import faiss
import uuid
import numpy as np
import requests
from deepdiff import DeepDiff
from requests.auth import HTTPBasicAuth
from Cb_constants import CbServer
from collection.collections_cli_client import CollectionsCLI
from collection.collections_rest_client import CollectionsRest
from collection.collections_stats import CollectionsStats
from couchbase_helper.cluster import Cluster
from couchbase_helper.documentgenerator import SDKDataLoader
from couchbase_helper.query_definitions import QueryDefinition
from couchbase_helper.query_definitions import SQLDefinitionGenerator
from couchbase_helper.tuq_generators import TuqGenerators
from couchbase_helper.encryption_at_rest_helper import EncryptionAtRestHelper
from .gsi_encryption_helpers import GSIEncryptionHelpers
from lib.membase.helper.cluster_helper import ClusterOperationHelper
from lib.remote.remote_util import RemoteMachineShellConnection
from lib.testconstants import WIN_COUCHBASE_LOGS_PATH, LINUX_COUCHBASE_LOGS_PATH
from membase.api.rest_client import RestConnection, RestHelper
from serverless.gsi_utils import GSIUtils
from tasks.task import ConcurrentIndexCreateTask
from tasks.task import SDKLoadDocumentsTask
from .newtuq import QueryTests

log = logging.getLogger(__name__)


class BaseSecondaryIndexingTests(QueryTests):

    # Cap on how many failing-encryption files get copied off a node into
    # self._evidence_dir per _finalize_encryption_results call. Categories
    # like metadata_repo can produce 100+ matches; copying all of them would
    # slow the test down and flood /tmp for little extra diagnostic value.
    MAX_ENCRYPTION_EVIDENCE_FILES = 10

    def setUp(self):
        super(BaseSecondaryIndexingTests, self).setUp()
        self.ansi_join = self.input.param("ansi_join", False)
        self.index_lost_during_move_out = []
        self.run_continous_query = False
        self.isSparse = self.input.param("isSparse", False)
        self.sparse_query_vectors_file = self.input.param("sparse_query_vectors_file", 'amazon_sparse_query_vectors.jsonl')
        self.desired_rr = self.input.param("desired_rr", 10)
        self.verify_using_index_status = self.input.param("verify_using_index_status", False)
        self.use_replica_when_active_down = self.input.param("use_replica_when_active_down", True)
        self.use_where_clause_in_index = self.input.param("use_where_clause_in_index", False)
        self.scan_consistency = self.input.param("scan_consistency", "request_plus")
        self.scan_vector_per_values = self.input.param("scan_vector_per_values", None)
        self.alter_index_error = self.input.param("alter_index_error", None)
        self.timeout_for_index_online = self.input.param("timeout_for_index_online", 600)
        self.verify_query_result = self.input.param("verify_query_result", True)
        self.verify_explain_result = self.input.param("verify_explain_result", True)
        self.defer_build = self.input.param("defer_build", True)
        self.build_index_after_create = self.input.param("build_index_after_create", True)
        self.run_query_with_explain = self.input.param("run_query_with_explain", True)
        self.run_query = self.input.param("run_query", True)
        self.graceful = self.input.param("graceful", False)
        self.groups = self.input.param("groups", "all").split(":")
        self.use_rest = self.input.param("use_rest", False)
        self.plasma_dgm = self.input.param("plasma_dgm", False)
        self.bucket_name = self.input.param("bucket_name", "default")
        self.num_scopes = self.input.param("num_scopes", 1)
        self.index_load_three_pass = self.input.param("index_load_three_pass", "shard_capacity")
        self.num_collections = self.input.param("num_collections", 1)
        self.item_to_delete = self.input.param('item_to_delete', None)
        self.test_bucket = self.input.param('test_bucket', 'test_bucket')
        self.wait_for_scheduled_index = self.input.param('wait_for_scheduled_index', True)
        self.scheduled_index_create_rebal = self.input.param('scheduled_index_create_rebal', False)
        self.enable_dgm = self.input.param('enable_dgm', False)
        self.rest = RestConnection(self.master)
        self.collection_rest = CollectionsRest(self.master)
        self.collection_cli = CollectionsCLI(self.master)
        self.stat = CollectionsStats(self.master)
        self.scope_prefix = self.input.param('scope_prefix', 'test_scope')
        self.collection_prefix = self.input.param('collection_prefix', 'test_collection')
        self.initial_index_num = self.input.param("initial_index_num", 20)
        self.initial_index_batches = self.input.param("initial_index_batches", 2)
        self.run_cbq_query = self.n1ql_helper.run_cbq_query
        self.num_of_docs_per_collection = self.input.param('num_of_docs_per_collection', 10000)
        self.deploy_node_info = None
        self.server_grouping = self.input.param("server_grouping", None)
        self.partition_fields = self.input.param('partition_fields', None)
        self.partitoned_index = self.input.param('partitioned_index', False)
        self.json_template = self.input.param("json_template", "Person")
        self.magma_flask_host = self.input.param("magma_flask_host", '172.23.121.85')
        self.magma_flask_port = self.input.param("magma_flask_port", 5000)
        if self.partition_fields:
            self.partition_fields = self.partition_fields.split(',')
        self.num_partition = self.input.param('num_partition', 8)
        self.transfer_batch_size = self.input.param("transfer_batch_size", 20)
        self.rebalance_timeout = self.input.param("rebalance_timeout", 600)
        self.missing_field_desc = self.input.param("missing_field_desc", False)
        self.num_of_tenants = self.input.param("num_of_tenants", 10)
        self.region = self.input.param("region", "us-west-1")
        self.s3_bucket = self.input.param("s3_bucket", "gsi-onprem-test")
        self.download_vector_dataset = self.input.param("download_vector_dataset", False)
        self.vector_backup_filename = self.input.param("vector_backup_filename", "backup_zips/100K_car.zip")
        self.storage_prefix = self.input.param("storage_prefix", None)
        self.index_batch_weight = self.input.param("index_batch_weight", 1)
        self.server_group_map = {}
        self.password = self.input.membase_settings.rest_password
        self.username = self.input.membase_settings.rest_username
        self.cancel_rebalance = self.input.param("cancel_rebalance", False)
        self.fail_rebalance = self.input.param("fail_rebalance", False)
        self.rebalance_type = self.input.param("rebalance_type", None)
        self.use_shard_based_rebalance = self.input.param("use_shard_based_rebalance", False)
        self.use_cbo = self.input.param("use_cbo", False)
        self.xattr_indexes = self.input.param("xattr_indexes", False)
        self.create_query_node_pattern = r"create .*?index (.*?) on .*?nodes':.*?\[(.*?)].*?$"
        self.bhive_sample_vector = [3.0, 9.0, 17.0, 78.0, 83.0, 15.0, 10.0, 8.0, 101.0, 109.0, 21.0, 8.0, 3.0, 2.0, 9.0, 64.0, 39.0, 31.0, 18.0, 80.0, 55.0, 10.0, 2.0, 12.0, 7.0, 7.0, 26.0, 58.0, 32.0, 6.0, 4.0, 3.0, 14.0, 2.0, 13.0, 28.0, 37.0, 19.0, 47.0, 59.0, 109.0, 22.0, 2.0, 6.0, 18.0, 15.0, 20.0, 109.0, 30.0, 8.0, 11.0, 44.0, 109.0, 54.0, 19.0, 32.0, 17.0, 21.0, 15.0, 22.0, 12.0, 28.0, 101.0, 35.0, 66.0, 11.0, 9.0, 30.0, 68.0, 35.0, 30.0, 75.0, 106.0, 103.0, 26.0, 50.0, 76.0, 20.0, 8.0, 13.0, 51.0, 41.0, 63.0, 109.0, 40.0, 2.0, 3.0, 15.0, 36.0, 49.0, 21.0, 13.0, 12.0, 9.0, 36.0, 37.0, 52.0, 37.0, 24.0, 34.0, 19.0, 3.0, 13.0, 23.0, 21.0, 8.0, 3.0, 20.0, 68.0, 56.0, 79.0, 60.0, 99.0, 36.0, 7.0, 28.0, 78.0, 41.0, 7.0, 21.0, 74.0, 26.0, 3.0, 15.0, 34.0, 15.0, 12.0, 27.0]
        # current value of n1ql_feat_ctrl disables sequential scan. To enable it set value to 0x4c
        self.n1ql_feat_ctrl = self.input.param("n1ql_feat_ctrl", "16460")
        if self.aws_access_key_id:
            from serverless.s3_utils import S3Utils
            self.s3_utils_obj = S3Utils(aws_access_key_id=self.aws_access_key_id,
                                        aws_secret_access_key=self.aws_secret_access_key,
                                        s3_bucket=self.s3_bucket, region=self.region)
        if not self.use_rest:
            query_definition_generator = SQLDefinitionGenerator()
            if self.dataset == "default" or self.dataset == "employee":
                self.query_definitions = query_definition_generator.generate_employee_data_query_definitions()
            if self.dataset == "simple":
                self.query_definitions = query_definition_generator.generate_simple_data_query_definitions()
            if self.dataset == "sabre":
                self.query_definitions = query_definition_generator.generate_sabre_data_query_definitions()
            if self.dataset == "bigdata":
                self.query_definitions = query_definition_generator.generate_big_data_query_definitions()
            if self.dataset == "array":
                self.query_definitions = query_definition_generator.generate_airlines_data_query_definitions()
            self.query_definitions = query_definition_generator.filter_by_group(self.groups, self.query_definitions)
        self.ops_map = self._create_operation_map()
        self.find_nodes_in_list()
        self.generate_map_nodes_out_dist()
        self.memory_create_list = []
        self.memory_drop_list = []
        self.skip_cleanup = self.input.param("skip_cleanup", False)
        self.index_loglevel = self.input.param("index_loglevel", None)
        self.bhive_index = self.input.param("bhive_index", False)
        # GSI metadata_repo_v2 files (WAL + kvstore-N sstables) are governed by
        # the cluster/file-level ("other") encryption key, which is provisioned
        # LATER than the per-bucket data key during file-EAR rollout. So there's
        # a window where index data files are already encrypted (bucket key
        # present) while the metadata store is still plaintext ("other" key ==
        # <unencrypted>). Validating in that window produced false
        # [metadata_repo] failures. The metadata store IS encrypted once the
        # "other" key lands (confirmed via indexer.log: "[metadata_repo_v2]
        # Encryption enabled with keyID ..."). _wait_for_other_encryption_key
        # gates validation on the "other" key being in use (see
        # other_key_wait_timeout). Note metadata_repo files do NOT carry the
        # "Couchbase Encrypted" magic header, so verify_gsi_metadata_repo_encrypted
        # validates via key-ID body grep only.
        # Max seconds to wait for the cluster/file-level ("other") encryption
        # key to be provisioned on the index nodes before running encryption
        # validation. During file-EAR rollout the per-bucket data key lands
        # before the "other" key that governs the metadata store, so checking
        # too early yields false [metadata_repo] plaintext failures. See
        # _wait_for_other_encryption_key.
        self.other_key_wait_timeout = self.input.param("other_key_wait_timeout", 300)
        self.cleanup_info = {}
        self.data_model = self.input.param("data_model", "sentence-transformers/all-MiniLM-L6-v2")
        self.vector_dim = self.input.param("vector_dim", "384")
        self.dimension = self.input.param("dimension", 384)
        self.trainlist = self.input.param("trainlist", None)
        self.train_list_wait = self.input.param("train_list_wait", None)
        self.description = self.input.param("description", None)
        self.similarity = self.input.param("similarity", "L2_SQUARED")
        self.scan_nprobes = self.input.param("scan_nprobes", 100)
        self.scan_limit = self.input.param("scan_limit", 10 if self.bhive_index else 100)
        self.quantization_algo_color_vector = self.input.param("quantization_algo_color_vector", "SQ8")
        self.quantization_algo_description_vector = self.input.param("quantization_algo_description_vector", "SQ8")
        self.quantization_sparse_vector = self.input.param("quantization_sparse_vector", "IVF1024")
        # None -> sparsejl_dim omitted from index DDL so the server default is used
        self.sparsejl_dim = self.input.param("sparsejl_dim", None)
        self.gsi_util_obj = GSIUtils(self.run_cbq_query)
        self.encryption_helper = EncryptionAtRestHelper(log)
        self.gsi_encryption_helper = GSIEncryptionHelpers(log)
        # Evidence dir for copying off files that fail encryption validation
        # (mirrors gsi_query_encryption_at_rest_upgrade.py). Bounded by
        # MAX_ENCRYPTION_EVIDENCE_FILES in _finalize_encryption_results so a
        # category with hundreds of matches (e.g. metadata_repo) doesn't flood it.
        self.copy_encryption_failure_files = self.input.param("copy_encryption_failure_files", False)
        if not getattr(self.__class__, "_run_evidence_dir", None):
            ts = time.strftime("%Y%m%d_%H%M%S")
            self.__class__._run_evidence_dir = f"/tmp/gsi_encryption_evidence_{ts}"
            if self.copy_encryption_failure_files:
                os.makedirs(self.__class__._run_evidence_dir, exist_ok=True)
                self.log.info(
                    f"Encryption-failure evidence directory for this run: "
                    f"{self.__class__._run_evidence_dir}"
                )
        self._evidence_dir = os.path.join(
            self.__class__._run_evidence_dir, self._testMethodName
        )
        if self.copy_encryption_failure_files:
            os.makedirs(self._evidence_dir, exist_ok=True)
        self.description = self.input.param("description", None)
        self.similarity = self.input.param("similarity", "L2_SQUARED")
        self.base64 = self.input.param("base64", False)
        self.use_magma_server = self.input.param("use_magma_server", False)
        self.targetProcess = self.input.param("targetProcess", 'memcached')
        self.namespaces = []
        if self.index_loglevel:
            self.set_indexer_logLevel(self.index_loglevel)
        if self.dgm_run and hasattr(self, "gens_load"):
            self._load_doc_data_all_buckets(gen_load=self.gens_load)
        self.gsi_thread = Cluster()
        self.defer_build = self.defer_build and self.use_gsi_for_secondary
        self.num_index_replica = self.input.param("num_index_replica", 0)
        self.redistribute_nodes = self.input.param("redistribute_nodes", False)
        self.indexer_meta_data_directory = self.input.param("indexer_meta_data_directory", "@2i/metadata_repo_v2")
        if self.capella_run:
            if self.num_index_replica == 0:
                self.num_index_replica = 1
        index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)[0]
        self.set_empty_shard_destroy_interval()
        if self.use_https:
            self.node_port = '18091'
        else:
            self.node_port = '8091'
        if index_node:
            self.index_rest = RestConnection(index_node)
            # New settings for schedule Indexes
            self.index_rest.set_index_settings({"queryport.client.waitForScheduledIndex": self.wait_for_scheduled_index})
            self.index_rest.set_index_settings({"indexer.allowScheduleCreateRebal": self.scheduled_index_create_rebal})
            self.index_rest.set_index_settings({"indexer.bhive.enableBreakPad": True})
            if self.use_shard_based_rebalance:
                self.enable_shard_based_rebalance()

        # Disabling CBO and Sequential Scans for GSI tests

        if not self.capella_run:
            query_node = self.get_nodes_from_services_map(service_type="n1ql")
            query_rest = RestConnection(query_node)
            cb_version = float(query_rest.get_major_version())
            # if the builds are greater than 7.6, trinity variable is set to True and sequential scans are disabled
            trinity = False
            if cb_version >= 7.6:
                trinity = True
            api = f"{query_rest.baseUrl}settings/querySettings"
            data = f'queryUseCBO={str(self.use_cbo).lower()}'
            headers = {
                'Content-Type': 'application/x-www-form-urlencoded',
            }
            auth = HTTPBasicAuth(self.rest.username, self.rest.password)
            response = requests.request("POST", api, headers=headers, data=data, auth=auth, verify=False)
            if response.status_code != 200:
                self.fail(f"Disabling sequential scan failed. {response.content}")
            self.log.info(f"{data} set")
            self.log.info(response.text)
            if not trinity:
                self.n1ql_feat_ctrl = 76
            api = f"{query_rest.query_baseUrl}admin/settings"
            headers = {
                'Content-Type': 'application/json',
            }
            data = json.dumps({"n1ql-feat-ctrl": self.n1ql_feat_ctrl})
            response = requests.request("POST", api, headers=headers, data=data, auth=auth, verify=False)
            if response.status_code != 200:
                self.fail(f"Disabling sequential scan failed. {response.content}")
            self.log.info(f"{data} set")
            self.log.info(response.text)

    # ========================================================================
    # File Encryption Validation Methods
    # ========================================================================

    def _build_bucket_key_map_safe(self, index_nodes, encrypted_bucket_names):
        """Build the per-bucket key map once for UUID filtering; fall back to empty dict on error."""
        if not index_nodes:
            raise AssertionError("index_nodes is empty — cannot build bucket key map")
        rest = RestConnection(index_nodes[0])
        try:
            bucket_key_map = self.gsi_encryption_helper.build_bucket_key_map(
                rest, encrypted_bucket_names or [],
            )
        except Exception as exc:
            self.log.error(f"build_bucket_key_map failed: {exc!r} — proceeding with empty map")
            bucket_key_map = {}
        self.log.debug(f"Per-bucket key map for encryption validation: {bucket_key_map}")
        return bucket_key_map

    def _build_per_node_bucket_key_map_safe(self, index_nodes, encrypted_bucket_names):
        """Build per-node bucket key maps, one per index node.

        Each indexer node has its own set of encryption keys. This method
        queries each node's GetInUseKeys separately so key-ID resolution uses
        the correct keys for each node's files.

        Falls back to an empty dict for any node that fails, so validation
        continues rather than aborting.

        Returns:
            dict: {node_ip: {bucket_name: {"uuid": str, "key_ids": [str]}}}
        """
        try:
            per_node = self.gsi_encryption_helper.build_per_node_bucket_key_map(
                index_nodes, encrypted_bucket_names or [],
            )
        except Exception as exc:
            self.log.error(
                f"build_per_node_bucket_key_map failed: {exc!r} — "
                "per-node key maps will be empty"
            )
            per_node = {}
        self.log.debug(f"Per-node bucket key maps: {per_node}")
        return per_node

    def _build_metadata_inst_id_set_safe(self, index_nodes):
        """Return the set of instIds for internal (metadata) indexes.

        Queries ``/getIndexStatus`` on the first index node and returns the
        set of ``instId`` strings for entries whose ``scope`` is ``_system``
        or whose ``collection`` is ``_query``.  These are indexes created
        automatically by Couchbase (e.g. system-scoped query-metadata indexes)
        and must be excluded from encryption validation.

        Falls back to an empty set on any error so callers proceed without
        filtering rather than aborting the whole validation run.

        Args:
            index_nodes: List of index server objects.

        Returns:
            set[str]: instId strings for internal indexes.
        """
        if not index_nodes:
            self.log.error("index_nodes is empty — returning empty metadata inst-ID set")
            return set()
        rest = RestConnection(index_nodes[0])
        try:
            inst_ids = self.gsi_encryption_helper._build_metadata_inst_id_set(rest)
        except Exception as exc:
            self.log.error(
                f"_build_metadata_inst_id_set failed: {exc!r} — "
                "no metadata indexes will be excluded from validation"
            )
            inst_ids = set()
        return inst_ids

    def _wait_for_other_encryption_key(self, index_nodes, expected_key_id,
                                       encrypted_bucket_names):
        """Gate encryption validation on the cluster/file-level ("other") key.

        Runs before any encryption verifier so we don't validate the metadata
        store while it is still plaintext mid-rollout. Only waits when the
        cluster/file-level ("other") encryption is actually enabled AND some
        encryption is expected (an expected key ID or encrypted buckets were
        supplied) — otherwise it returns immediately. The "other" key governs
        ONLY the metadata store, which is skipped entirely when "other"
        encryption is off (see _run_common_encryption_verifiers), so waiting for
        it in that case would just burn the timeout for nothing. Non-fatal: on
        timeout it logs a warning and lets validation proceed.
        """
        other_enabled = bool(getattr(self, "enable_other_encryption_at_rest", False)) or (
            getattr(self, "other_encryption_at_rest_id", None) not in (None, False)
        )
        if not other_enabled:
            # "other" encryption is off — the metadata store is plaintext by
            # design and its validation is skipped, so there is nothing to wait for.
            return
        if not expected_key_id and not encrypted_bucket_names:
            # No encryption expected in this call — nothing to wait for.
            return
        self.gsi_encryption_helper.wait_for_indexer_other_key_in_use(
            index_nodes,
            timeout=getattr(self, "other_key_wait_timeout", 300),
        )

    def _run_common_encryption_verifiers(self, _safe_run, helper, index_nodes,
                                         bucket_key_map, expected_key_id,
                                         encrypted_bucket_names, query_node,
                                         per_node_bkm=None, metadata_key_id=None):
        """Run engine-agnostic verifiers: error_files, storage_stats_rest,
        metadata_repo, plaintext_leakage (gated on query_node + samples),
        naming_leak.
        Called from validate_moi, validate_plasma_bhive, and validate_bhive.

        metadata_key_id: key ID (or list) that governs the GSI metadata store
        (``@2i/metadata_repo_v2``). The metadata store is encrypted with the
        cluster/file-level ("other") encryption key, NOT the per-bucket/index
        data key, so it must be validated against the "other" key rather than
        ``expected_key_id``. When None, falls back to ``expected_key_id`` to
        preserve behaviour for callers that don't distinguish the two (e.g.
        bucket-only clusters where a single key covers everything).
        """
        _safe_run("error_files",
                  helper.verify_gsi_error_files_encrypted,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  per_node_bucket_key_map=per_node_bkm)
        _safe_run("storage_stats_rest",
                  helper.verify_storage_stats_rest,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  per_node_bucket_key_map=per_node_bkm)
        # The GSI metadata store (@2i/metadata_repo_v2) is encrypted ONLY by the
        # cluster/file-level ("other") encryption key. When "other" encryption is
        # not enabled the metadata store is plaintext by design, so validating it
        # would be a false positive — skip it in that case. When it IS enabled,
        # validate against the "other" key (metadata_key_id) rather than the
        # per-bucket/index data key. A genuinely-plaintext metadata store while
        # "other" encryption is enabled still fails, so real regressions are kept.
        other_enabled, live_other_key_ids = self._other_encryption_state(index_nodes)
        # Set by a test while the metadata store is mixed by design ("other" just enabled,
        # pre-existing sstables still plaintext until the "other" DEK drop)
        mixed_reason = getattr(self, "metadata_repo_mixed_reason", None)
        if other_enabled and mixed_reason:
            self.log.info(f"[metadata_repo] Skipping validation: {mixed_reason}")
            _safe_run("metadata_repo",
                      lambda nodes: {n.ip: {"status": "skipped", "reason": mixed_reason} for n in nodes},
                      index_nodes)
        elif other_enabled:
            metadata_expected_key = metadata_key_id or live_other_key_ids or expected_key_id
            _safe_run("metadata_repo",
                      helper.verify_gsi_metadata_repo_encrypted,
                      index_nodes, expected_key_id=metadata_expected_key)
        else:
            skip_reason = ("metadata store not encrypted — cluster/file-level "
                           "('other') encryption at rest is not enabled")
            self.log.info(f"[metadata_repo] Skipping validation: {skip_reason}")
            _safe_run("metadata_repo",
                      lambda nodes: {n.ip: {"status": "skipped", "reason": skip_reason}
                                     for n in nodes},
                      index_nodes)

        # Optional plaintext-leakage scan (needs a query node + bucket names).
        if query_node and encrypted_bucket_names:
            try:
                samples = helper.collect_plaintext_samples_via_n1ql(
                    query_node, encrypted_bucket_names,
                )
            except Exception as exc:
                self.log.error(
                    f"plaintext sample collection failed: {exc!r} — leakage scan skipped"
                )
                samples = []
            if samples:
                _safe_run("plaintext_leakage",
                          helper.verify_no_plaintext_in_encrypted_files,
                          index_nodes,
                          plaintext_samples=samples,
                          encrypted_bucket_names=encrypted_bucket_names,
                          bucket_key_map=bucket_key_map)
        else:
            self.log.info(
                "plaintext_leakage check skipped (need query_node and "
                "encrypted_bucket_names to run)"
            )

        if not index_nodes:
            self.log.warning("index_nodes is empty — naming-leak check skipped")
            forbidden = []
        else:
            rest = RestConnection(index_nodes[0])
            try:
                forbidden = helper._collect_forbidden_names(rest)
            except Exception as exc:
                self.log.error(
                    f"_collect_forbidden_names failed: {exc!r} — naming-leak skipped"
                )
                forbidden = []
        _safe_run("naming_leak",
                  helper.verify_no_sensitive_names_in_paths,
                  index_nodes, forbidden)

    def _copy_failed_encryption_file(self, node, remote_filepath):
        """Copy a remote file that failed encryption validation to self._evidence_dir.

        Mirrors the helper in gsi_query_encryption_at_rest_upgrade.py. Returns
        the local destination path, or None if the copy failed.
        """
        if not self.copy_encryption_failure_files:
            return None
        try:
            remote_dir = os.path.dirname(remote_filepath)
            filename = os.path.basename(remote_filepath)
            # GSI paths repeat basenames across sibling directories (e.g.
            # sstable.9.data under both kvstore-1/keyIndex and kvstore-3/seqIndex
            # on the same node) — fold the full sanitized path into the
            # destination name so distinct files don't overwrite each other.
            safe_path = remote_filepath.strip("/").replace("/", "_")
            local_dest = os.path.join(self._evidence_dir, f"{node.ip}_{safe_path}")
            shell = RemoteMachineShellConnection(node, verbose=False)
            try:
                shell.get_file(remote_dir, filename, local_dest)
            finally:
                shell.disconnect()
            return local_dest
        except Exception as e:
            self.log.warning(f"Could not copy {remote_filepath} from {node.ip}: {e}")
            return None

    def _copy_failed_encryption_evidence(self, results, index_nodes):
        """Copy up to MAX_ENCRYPTION_EVIDENCE_FILES failing files off their
        nodes into self._evidence_dir for post-mortem inspection.

        Walks every category's failed_files (and plaintext_leakage's nested
        by_category/leaks shape), stopping as soon as the cap is reached so a
        category with hundreds of matches (e.g. metadata_repo) doesn't flood
        the evidence dir or slow the test down. Returns the list of local
        destination paths actually copied.
        """
        node_obj_map = {node.ip: node for node in index_nodes}
        copied = []
        for category, node_results in results.items():
            if category == "_overall" or not isinstance(node_results, dict):
                continue
            for node_ip, result in node_results.items():
                if len(copied) >= self.MAX_ENCRYPTION_EVIDENCE_FILES:
                    return copied
                if not isinstance(result, dict):
                    continue
                node_obj = node_obj_map.get(node_ip)
                if not node_obj:
                    continue
                entries = list(result.get("failed_files", []) or [])
                by_category = result.get("by_category")
                if isinstance(by_category, dict):
                    for sub_result in by_category.values():
                        if isinstance(sub_result, dict):
                            entries.extend(sub_result.get("leaks", []) or [])
                for entry in entries:
                    if len(copied) >= self.MAX_ENCRYPTION_EVIDENCE_FILES:
                        return copied
                    file_path = entry[0] if isinstance(entry, (list, tuple)) and entry else entry
                    if not isinstance(file_path, str) or not file_path.startswith("/"):
                        continue
                    dest = self._copy_failed_encryption_file(node_obj, file_path)
                    if dest:
                        copied.append(dest)
        return copied

    def _require_files_for_present_indexes(self, results, index_nodes, encrypted_bucket_names):
        """Turn a "skipped" (nothing found) result into "failed" only where the node
        hosts an index that must produce those files. Codebooks only exist for vector
        indexes, BHIVE files only for BHIVE indexes, and so on, so absence is fine
        everywhere else. .error files, plaintext, naming and /stats/storage checks
        are never required."""
        # get_indexer_metadata returns {} (no "status") on an HTTP error, so a missing
        # "status" is a failed read too. Try each node until one answers.
        statuses, last_error = None, None
        deadline = time.time() + 120
        while statuses is None and time.time() < deadline:
            for node in index_nodes:
                try:
                    metadata = RestConnection(node).get_indexer_metadata()
                except Exception as ex:
                    last_error = f"{node.ip}: {ex}"
                    continue
                if "status" in metadata:
                    statuses = metadata["status"]
                    break
                last_error = f"{node.ip}: no 'status' in getIndexStatus response"
            else:
                self.sleep(10, "Waiting for getIndexStatus to answer")
        if statuses is None:
            # Without the index list we can't tell a missing file from an index that
            # never produces it, so record a failure instead of letting "skipped" pass.
            reason = (f"could not confirm which indexes are hosted "
                      f"(getIndexStatus failed for 120 s: {last_error})")
            self.log.error(f"File presence check: {reason}")
            results["file_presence"] = {node.ip: {"status": "failed", "reason": reason}
                                        for node in index_nodes}
            return
        encrypted = set(encrypted_bucket_names or [])
        other_enabled, _ = self._other_encryption_state(index_nodes)
        needs = {node.ip: set() for node in index_nodes}
        for index in statuses:
            if encrypted and index.get("bucket") not in encrypted:
                continue
            index_type = str(index.get("indexType", "")).lower()
            definition = str(index.get("definition", "")).upper()
            is_bhive = index_type in ("bhive", "hyperscale vector index")
            is_moi = "memory" in index_type or index_type in ("memdb", "moi")
            is_vector = is_bhive or "VECTOR" in definition
            for host in index.get("hosts", []):
                ip = str(host).split(":")[0]
                if ip not in needs:
                    continue
                if is_moi:
                    needs[ip].add("snapshots")
                elif is_bhive:
                    needs[ip].update(("bhive_pindex_lss", "bhive_vindex_magma"))
                else:
                    needs[ip].add("data_files_key_id")
                if is_vector:
                    needs[ip].add("codebook")
                if other_enabled and not getattr(self, "metadata_repo_mixed_reason", None):
                    needs[ip].add("metadata_repo")
        for category, node_results in results.items():
            if not isinstance(node_results, dict):
                continue
            for ip, node_result in node_results.items():
                if (isinstance(node_result, dict) and node_result.get("status") == "skipped"
                        and category in needs.get(ip, ())
                        and not (category == "data_files_key_id" and  # plasma data kept under @2i/shards
                                 results.get("plasma_shard_data", {}).get(ip, {}).get("status") == "passed")):
                    node_result["status"] = "failed"
                    node_result["reason"] = (f"no files found but node hosts indexes that "
                                             f"produce them ({node_result.get('reason')})")

    def _other_encryption_state(self, index_nodes):
        """(enabled, in-use "other" key IDs or None) for the GSI metadata store.

        Live state wins over the setUp params, since tests enable/disable "other"
        encryption at runtime: GetInUseKeys lists the "other" keys the metadata store
        is encrypted with (none when it is plaintext). Falls back to the params when
        the indexers can't all answer."""
        enabled = bool(getattr(self, "enable_other_encryption_at_rest", False)) or (
            getattr(self, "other_encryption_at_rest_id", None) not in (None, False)
        )
        if not hasattr(self, "get_indexer_in_use_key_ids"):
            return enabled, None
        try:
            live_key_ids = self.get_indexer_in_use_key_ids(index_nodes, key_type="other", wait_ready_timeout=0)
        except Exception as ex:
            if "returned no" not in str(ex):
                self.log.warning(f"Could not read in-use 'other' keys: {ex}")
                return enabled, None
            live_key_ids = []
        if self.in_use_keys_skipped_nodes:
            return enabled, None
        return bool(live_key_ids), live_key_ids

    def _finalize_encryption_results(self, engine_label, results, fail_on_error,
                                      index_nodes=None):
        """Build and log the consolidated summary block; raise or return.

        Calls _log_encryption_summary, _build_encryption_summary_lines,
        _format_encryption_summary_block with title
        'GSI {engine_label} ENCRYPTION VALIDATION SUMMARY', sets
        results['_overall'], and either raises AssertionError or returns
        the results dict.

        When there are failures and index_nodes is provided, also copies up
        to MAX_ENCRYPTION_EVIDENCE_FILES of the failing files off their nodes
        into self._evidence_dir (see _copy_failed_encryption_evidence).
        """
        self._log_encryption_summary(results)
        passed_lines, skipped_lines, failed_lines = \
            self._build_encryption_summary_lines(results)
        results["_overall"] = {
            "failed": bool(failed_lines),
            "passed_summary": passed_lines,
            "skipped_summary": skipped_lines,
            "failure_summary": failed_lines,
        }
        title = f"GSI {engine_label} ENCRYPTION VALIDATION SUMMARY"
        block = self._format_encryption_summary_block(
            title, passed_lines, skipped_lines, failed_lines,
        )
        if failed_lines:
            self.log.error(block)
            # Only auto-copy when we're about to raise. Callers that pass
            # fail_on_error=False (e.g. gsi_query_encryption_at_rest_upgrade.py)
            # already do their own copying off the returned results dict —
            # copying here too would just duplicate that work.
            if fail_on_error and index_nodes and self.copy_encryption_failure_files:
                copied_files = self._copy_failed_encryption_evidence(results, index_nodes)
                if copied_files:
                    self.log.error(
                        f"Copied {len(copied_files)} failing file(s) "
                        f"(capped at {self.MAX_ENCRYPTION_EVIDENCE_FILES}) to "
                        f"{self._evidence_dir}:\n" + "\n".join(f"  {p}" for p in copied_files)
                    )
            if fail_on_error:
                self.log.info(
                    f"=== GSI {engine_label} encryption validation completed (FAILED) ==="
                )
                raise AssertionError(block)
            self.log.info(
                f"=== GSI {engine_label} encryption validation completed (FAILED, not raising) ==="
            )
        else:
            self.log.info(block)
            self.log.info(
                f"=== GSI {engine_label} encryption validation completed (PASSED) ==="
            )
        return results

    def validate_engine_encryption(self, engine_type, index_nodes,
                                   expected_key_id=None,
                                   encrypted_bucket_names=None,
                                   query_node=None, fail_on_error=True,
                                   metadata_key_id=None):
        """Dispatcher for engine-specific GSI encryption validation.

        engine_type is case-insensitive and accepts exactly:
          - 'moi'    → validate_moi
          - 'plasma' → validate_plasma_bhive  (Plasma + BHive co-exist)
          - 'bhive'  → validate_plasma_bhive  (same — BHive always has Plasma shards)

        Any other value raises ValueError listing the allowed values.
        The caller is responsible for translating their own engine string
        (e.g. self.gsi_type='memory_optimized') to one of the three canonical
        names. The dispatcher does NOT do this translation.

        Args:
            engine_type: One of 'moi', 'plasma', or 'bhive' (case-insensitive).
            index_nodes: List of index server objects.
            expected_key_id: Optional key ID (or list of IDs) the test expects.
            encrypted_bucket_names: Optional bucket-name filter for per-bucket
                categories.
            query_node: Optional query-service node; enables plaintext_leakage
                check when provided together with encrypted_bucket_names.
            fail_on_error: If True (default), raises AssertionError with a
                consolidated summary after all verifiers have run.
            metadata_key_id: Optional key ID (or list) governing the GSI
                metadata store (``@2i/metadata_repo_v2``). The metadata store is
                encrypted with the cluster/file-level ("other") key, not the
                per-bucket/index data key, so pass the "other" key here to
                validate metadata_repo against it. When None, falls back to
                ``expected_key_id``.

        Returns:
            dict: per-category result dicts plus an '_overall' key.

        Raises:
            ValueError: engine_type is not one of the three canonical values.
        """
        engine_lower = engine_type.lower()
        if engine_lower == "moi":
            return self.validate_moi(
                index_nodes,
                expected_key_id=expected_key_id,
                encrypted_bucket_names=encrypted_bucket_names,
                query_node=query_node,
                fail_on_error=fail_on_error,
                metadata_key_id=metadata_key_id,
            )
        elif engine_lower in ("plasma", "bhive"):
            return self.validate_plasma_bhive(
                index_nodes,
                expected_key_id=expected_key_id,
                encrypted_bucket_names=encrypted_bucket_names,
                query_node=query_node,
                fail_on_error=fail_on_error,
                metadata_key_id=metadata_key_id,
            )
        else:
            raise ValueError(
                f"engine_type must be one of {{'moi', 'plasma', 'bhive'}}, "
                f"got {engine_type!r}"
            )

    def validate_moi(self, index_nodes, expected_key_id=None,
                     encrypted_bucket_names=None, query_node=None,
                     fail_on_error=True, metadata_key_id=None):
        """Validate encryption for Memory-Optimized Index (MOI) storage.

        MOI is exclusive: a cluster configured as memory_optimized never has
        Plasma or BHive indexes.

        Files checked and validation method per file type:
          snapshots (@2i/<hash>.index/snapshot.<ts>/data/shard-*,
                     @2i/<hash>.index/snapshot.<ts>/delta/shard-*,
                     @2i/<hash>.index/snapshot.<ts>/manifest.json):
            Header magic check — "Couchbase Encrypted" + key ID in file header.
            checksums.json, files.json: NOT checked (plaintext by design).
          codebook: NOT checked — vector indexes cannot be created with MOI
            storage, so no codebook files are ever present on disk.
          error_files, storage_stats_rest, metadata_repo, plaintext_leakage,
          naming_leak: see _run_common_encryption_verifiers.

        Summary title: GSI MOI ENCRYPTION VALIDATION SUMMARY
        """
        self.log.info("=== Starting GSI MOI encryption validation ===")
        helper = self.gsi_encryption_helper
        # Ensure the cluster/file-level ("other") encryption key that governs
        # the metadata store is provisioned before validating anything.
        self._wait_for_other_encryption_key(
            index_nodes, expected_key_id, encrypted_bucket_names
        )
        results = {}
        bucket_key_map = self._build_bucket_key_map_safe(
            index_nodes, encrypted_bucket_names
        )
        per_node_bkm = self._build_per_node_bucket_key_map_safe(
            index_nodes, encrypted_bucket_names
        )
        # Build the set of instIds for internal (metadata) indexes so they are
        # excluded from all path-based verifiers below.
        metadata_inst_ids = self._build_metadata_inst_id_set_safe(index_nodes)

        def _safe_run(category, fn, *args, **kwargs):
            start = time.time()
            try:
                results[category] = fn(*args, **kwargs)
            except Exception as exc:
                self.log.error(
                    f"[{category}] verifier raised: {exc!r} — recorded as failure"
                )
                results[category] = {
                    "_helper_error": {
                        "status": "failed",
                        "reason": f"verifier raised: {exc!r}",
                    }
                }
            self.log.info(f"[{category}] verifier took {time.time() - start:.1f}s")

        # MOI-specific verifiers
        _safe_run("snapshots",
                  helper.verify_gsi_snapshot_files_encrypted,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  metadata_inst_ids=metadata_inst_ids,
                  per_node_bucket_key_map=per_node_bkm)
        # Note: codebook is NOT checked for MOI — vector indexes cannot be
        # created with MOI storage, so no codebook files are ever present.
        # TODO: @2i/indexstats/stats — observed on MOI clusters but currently
        #       NOT encrypted. Confirm with the indexer team whether it should
        #       be encrypted (bucket key or log key) and add a verifier then.
        # Common verifiers
        self._run_common_encryption_verifiers(
            _safe_run, helper, index_nodes, bucket_key_map,
            expected_key_id, encrypted_bucket_names, query_node,
            per_node_bkm=per_node_bkm, metadata_key_id=metadata_key_id
        )
        self._require_files_for_present_indexes(results, index_nodes, encrypted_bucket_names)
        return self._finalize_encryption_results(
            "MOI", results, fail_on_error, index_nodes=index_nodes
        )

    def validate_plasma_bhive(self, index_nodes, expected_key_id=None,
                               encrypted_bucket_names=None, query_node=None,
                               fail_on_error=True, metadata_key_id=None):
        """Validate encryption for Plasma and BHive storage (non-MOI clusters).

        Plasma and BHive indexes can co-exist on the same cluster regardless of
        which gsi_type was configured. Both sets of verifiers always run; each
        one returns a graceful skip result when no matching files are found on
        disk — the overall result does NOT fail just because one engine type has
        no indexes.

        Plasma-specific verifiers:
          data_files_key_id (@2i/<hash>.index/{docIndex,mainIndex}/{header,log.*.data}
                              + recovery/ counterparts):
            Grep key ID in file body. All *.json excluded.
            Skips gracefully when no Plasma index directories exist.
          plasma_shard_data (@2i/shards/<shard_id>/data/{header,log.*.data}
                              + data/recovery/ counterparts):
            Grep key ID in file body.
            Skips gracefully when no shard directories exist.

        BHive-specific verifiers:
          bhive_pindex_lss (@2i/@bhive/<hash>.index/mainIndex/lss.{N}/{header,log.*.data}
                             excl. lss.*/recovery/chkp.*):
            Grep key ID in file body.
            Skips gracefully when no BHive pindex directories exist.
          bhive_vindex_magma (@2i/@bhive/bhive-shards/<shard>/kvstore-{N}/rev-{ver}/
                               {keyIndex,seqIndex}/sstable.N.data):
            Grep key ID in file body.
            Skips gracefully when no BHive vindex shard directories exist.

        Shared (Plasma + BHive):
          codebook (@2i/<hash>.index/codebook/*.codebook,
                    @2i/@bhive/<hash>.index/codebook/*.codebook):
            Skips gracefully when no codebook directories exist.
            Header magic check — "Couchbase Encrypted" + key ID in header.

        Common verifiers (same as validate_moi):
          error_files, storage_stats_rest, metadata_repo, plaintext_leakage,
          naming_leak (@2i/ AND @2i/@bhive/ path components).

        Summary title: GSI PLASMA/BHIVE ENCRYPTION VALIDATION SUMMARY
        """
        self.log.info("=== Starting GSI Plasma/BHive encryption validation ===")
        helper = self.gsi_encryption_helper
        # Ensure the cluster/file-level ("other") encryption key that governs
        # the metadata store is provisioned before validating anything.
        self._wait_for_other_encryption_key(
            index_nodes, expected_key_id, encrypted_bucket_names
        )
        results = {}
        bucket_key_map = self._build_bucket_key_map_safe(
            index_nodes, encrypted_bucket_names
        )
        per_node_bkm = self._build_per_node_bucket_key_map_safe(
            index_nodes, encrypted_bucket_names
        )
        # Build the set of instIds for internal (metadata) indexes so they are
        # excluded from all path-based verifiers below.
        metadata_inst_ids = self._build_metadata_inst_id_set_safe(index_nodes)

        def _safe_run(category, fn, *args, **kwargs):
            start = time.time()
            try:
                results[category] = fn(*args, **kwargs)
            except Exception as exc:
                self.log.error(
                    f"[{category}] verifier raised: {exc!r} — recorded as failure"
                )
                results[category] = {
                    "_helper_error": {
                        "status": "failed",
                        "reason": f"verifier raised: {exc!r}",
                    }
                }
            self.log.info(f"[{category}] verifier took {time.time() - start:.1f}s")

        # Plasma-specific (each skips gracefully if no Plasma files found)
        _safe_run("data_files_key_id",
                  helper.verify_gsi_data_files_key_id,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  metadata_inst_ids=metadata_inst_ids,
                  per_node_bucket_key_map=per_node_bkm)
        _safe_run("plasma_shard_data",
                  helper.verify_gsi_plasma_shard_data_encrypted,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  per_node_bucket_key_map=per_node_bkm)
        # BHive-specific (each skips gracefully if no BHive files found)
        _safe_run("bhive_pindex_lss",
                  helper.verify_gsi_bhive_pindex_lss_encrypted,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  metadata_inst_ids=metadata_inst_ids,
                  per_node_bucket_key_map=per_node_bkm)
        _safe_run("bhive_vindex_magma",
                  helper.verify_gsi_bhive_vindex_magma_encrypted,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  per_node_bucket_key_map=per_node_bkm)
        # Codebook (Plasma + BHive — skips gracefully when no vector indexes)
        _safe_run("codebook",
                  helper.verify_gsi_codebook_encrypted,
                  index_nodes,
                  expected_key_id=expected_key_id,
                  encrypted_bucket_names=encrypted_bucket_names,
                  bucket_key_map=bucket_key_map,
                  per_node_bucket_key_map=per_node_bkm)
        # Common verifiers
        self._run_common_encryption_verifiers(
            _safe_run, helper, index_nodes, bucket_key_map,
            expected_key_id, encrypted_bucket_names, query_node,
            per_node_bkm=per_node_bkm, metadata_key_id=metadata_key_id
        )
        self._require_files_for_present_indexes(results, index_nodes, encrypted_bucket_names)
        return self._finalize_encryption_results(
            "PLASMA/BHIVE", results, fail_on_error, index_nodes=index_nodes
        )

    def validate_log_encryption_files_encrypted(self, index_nodes,
                                                expected_key_id=None,
                                                fail_on_error=True,
                                                require_files=(),
                                                kv_nodes=None):
        """
        require_files: categories (e.g. "indexer_stats_log", "request_handler_cache")
        where finding no file is a failure instead of "skipped".
        Validate disk-side categories governed by the cluster-level
        log-encryption secret (independent of per-bucket encryption):

          - indexer_stats_log       header magic + key ID on indexer_stats.log
          - projector_stats_log     header magic + key ID on projector_stats.log (KV nodes)
          - request_handler_cache   header magic + key ID under @2i/cache
          - persisted_stats         header magic + key ID on @2i/indexstats/stats

        Call this only when log-encryption is enabled on the cluster. With
        only bucket-encryption enabled these files are written in cleartext
        and validation will (correctly) fail.

        Args:
            index_nodes: List of index server objects.
            expected_key_id: Optional key ID (or list of IDs) expected in
                file headers.
            fail_on_error: If True, raises ``AssertionError`` with a
                consolidated summary on any failure. If False, returns the
                results dict unconditionally.
            kv_nodes: List of KV server objects for projector_stats_log
                validation. Projector runs on KV nodes, not index nodes.
                When None, falls back to the cluster services map.

        Returns:
            dict: per-category ``{node_ip -> result_dict}`` plus an
                ``"_overall"`` key with ``failed`` / ``passed_summary`` /
                ``failure_summary``.
        """
        self.log.info("=== Starting GSI log-encryption file validation ===")
        helper = self.gsi_encryption_helper
        results = {}

        kv_nodes_error = None
        if kv_nodes is None:
            try:
                kv_nodes = self.get_nodes_from_services_map(
                    service_type="kv", get_all_nodes=True)
            except Exception as exc:
                kv_nodes_error = exc
                self.log.error(
                    f"Could not resolve KV nodes from services map: {exc!r} "
                    "— projector_stats_log check recorded as failed")

        def _safe_run(category, fn, *args, **kwargs):
            start = time.time()
            try:
                results[category] = fn(*args, **kwargs)
            except Exception as exc:
                self.log.error(
                    f"[{category}] verifier raised: {exc!r} — recorded as failure"
                )
                results[category] = {
                    "_helper_error": {
                        "status": "failed",
                        "reason": f"verifier raised: {exc!r}",
                    }
                }
            self.log.info(f"[{category}] verifier took {time.time() - start:.1f}s")

        _safe_run("indexer_stats_log",
                  helper.verify_gsi_indexer_stats_log_encrypted,
                  index_nodes, expected_key_id=expected_key_id)
        if kv_nodes_error is not None:
            results["projector_stats_log"] = {
                "_helper_error": {
                    "status": "failed",
                    "reason": f"could not resolve KV nodes: {kv_nodes_error!r}",
                }
            }
        else:
            _safe_run("projector_stats_log",
                      helper.verify_gsi_projector_stats_log_encrypted,
                      kv_nodes, expected_key_id=expected_key_id)
        _safe_run("request_handler_cache",
                  helper.verify_gsi_request_handler_cache_encrypted,
                  index_nodes, expected_key_id=expected_key_id)
        _safe_run("persisted_stats",
                  helper.verify_gsi_persisted_stats_encrypted,
                  index_nodes, expected_key_id=expected_key_id)

        for category in require_files:
            for node_result in results.get(category, {}).values():
                if isinstance(node_result, dict) and node_result.get("status") == "skipped":
                    node_result["status"] = "failed"
                    node_result["reason"] = f"no file found ({node_result.get('reason')})"

        self._log_encryption_summary(results)
        passed_lines, skipped_lines, failed_lines = \
            self._build_encryption_summary_lines(results)
        results["_overall"] = {
            "failed": bool(failed_lines),
            "passed_summary": passed_lines,
            "skipped_summary": skipped_lines,
            "failure_summary": failed_lines,
        }

        block = self._format_encryption_summary_block(
            "GSI LOG ENCRYPTION VALIDATION SUMMARY",
            passed_lines, skipped_lines, failed_lines,
        )

        if failed_lines:
            self.log.error(block)
            if fail_on_error:
                self.log.info(
                    "=== GSI log-encryption file validation completed (FAILED) ==="
                )
                raise AssertionError(block)
            self.log.info(
                "=== GSI log-encryption file validation completed (FAILED, not raising) ==="
            )
        else:
            self.log.info(block)
            self.log.info(
                "=== GSI log-encryption file validation completed (PASSED) ==="
            )
        return results

    # File-name patterns deliberately stripped from the summary lines. The
    # actual file paths are already in the per-file warning/error logs
    # produced during the run, so the summary block stays a high-level dashboard.
    @staticmethod
    def _encryption_node_counts(result):
        """
        Reduce one node's per-category result dict to ``(passed, failed, total)``.

        Each verifier exposes slightly different counters; this helper picks
        the right one for each shape so the summary stays uniform. Returns
        ``None`` for any field that the result doesn't expose so the caller
        can render ``"-"`` instead of a misleading zero.
        """
        if not isinstance(result, dict):
            return None, None, None
        # Standard file-sweep shape (snapshot / data / error / codebook /
        # request_handler_cache).
        passed = (result.get("passed_count")
                  if "passed_count" in result else None)
        if passed is None:
            passed = result.get("encrypted_count")
        total = result.get("total_checked")
        if total is None:
            total = result.get("checked_stores")
        failed = None
        for key in ("failed_files", "failed_stores", "failed_indexes",
                    "violations"):
            if isinstance(result.get(key), list):
                failed = len(result[key])
                break
        # Stats-log single-file shape: status passed → 1/1, failed → 0/1.
        if passed is None and total is None and "file" in result:
            status = result.get("status")
            passed = 1 if status == "passed" else 0
            total = 1
            failed = 1 if status == "failed" else 0
        # Plaintext-leakage shape: total_leaks + per-category files_checked.
        if "total_leaks" in result:
            failed = result.get("total_leaks")
            files_checked = sum(
                (info.get("files_checked") or 0)
                for info in (result.get("by_category") or {}).values()
            )
            total = files_checked
            passed = max(files_checked - (failed or 0), 0)
        return passed, failed, total

    @staticmethod
    def _format_encryption_summary_block(title, passed_lines, skipped_lines,
                                         failed_lines):
        """Render the consolidated PASSED / SKIPPED / FAILED summary block.

        SKIPPED is shown as its own section so it doesn't get mistaken for a
        positive confirmation — a skipped verifier never asserted anything.
        Legend is emitted once at the top so log readers know what each
        status means without grepping the source.
        """
        parts = [f"=== {title} ==="]
        parts.append(
            "Legend: PASSED=verifier ran & confirmed encryption | "
            "SKIPPED=verifier bailed (nothing to check / TODO stub) — "
            "NOT a positive confirmation | FAILED=real regression"
        )
        if passed_lines:
            parts.append(f"PASSED ({len(passed_lines)} entries):")
            parts.extend(f"  - {line}" for line in passed_lines)
        if skipped_lines:
            parts.append(f"SKIPPED ({len(skipped_lines)} entries):")
            parts.extend(f"  - {line}" for line in skipped_lines)
        if failed_lines:
            parts.append(f"FAILED ({len(failed_lines)} entries):")
            parts.extend(f"  - {line}" for line in failed_lines)
        parts.append("=== END SUMMARY ===")
        return "\n".join(parts)

    def _build_encryption_summary_lines(self, results):
        """
        Produce three high-level lists for the consolidated summary block:
        ``(passed_lines, skipped_lines, failed_lines)``.

        - PASSED: verifier ran and confirmed encryption.
        - SKIPPED / TODO: verifier bailed (nothing to check) or is a stub.
                          Not a regression, but NOT a positive confirmation
                          either — split out so they don't masquerade as
                          passes. Includes the ``reason`` field when present.
        - FAILED: verifier ran and found a real problem.

        Each line is counts only — per-file diagnostics live in the
        verifier's own warning/error logs emitted during the run.
        """
        passed_lines = []
        skipped_lines = []
        failed_lines = []
        for category, node_results in results.items():
            if category == "_overall" or not isinstance(node_results, dict):
                continue
            for node_ip, result in node_results.items():
                if not isinstance(result, dict):
                    continue
                status = result.get("status", "unknown")
                passed, failed, total = self._encryption_node_counts(result)

                def _fmt(value):
                    return "-" if value is None else str(value)

                if status in ("skipped", "todo"):
                    reason = result.get("reason") or (
                        "verifier not implemented" if status == "todo"
                        else "nothing to check"
                    )
                    skipped_lines.append(
                        f"[{category}] node={node_ip} status={status} "
                        f"reason={reason}"
                    )
                    continue

                line = (
                    f"[{category}] node={node_ip} status={status} "
                    f"passed={_fmt(passed)}/{_fmt(total)} "
                    f"failed={_fmt(failed)}"
                )
                # Soft-fail entries (e.g. partially_encrypted stores) get a
                # tag so they stand out in the passed list without inflating
                # the failure list.
                soft = result.get("soft_failed")
                if soft:
                    line += f" soft_failed={len(soft)}"
                if status == "failed":
                    failed_lines.append(line)
                else:
                    passed_lines.append(line)
        return passed_lines, skipped_lines, failed_lines

    def _log_encryption_summary(self, results):
        """
        Log per-category pass/fail/skip/todo counts and surface failures.

        Walks the aggregated dict returned by the encryption validators,
        tallies per-node statuses for every category, and emits an ``error``
        log line with the full result payload for each failed node so a
        Jenkins log reader can find the bad path quickly. Non-dict category
        values (e.g. the legacy ``TODO`` list, if a future caller adds one)
        are skipped silently.

        Args:
            results: Output of an encryption validator: a mapping of
                ``category -> {node_ip -> result_dict}``.
        """
        for category, node_results in results.items():
            if not isinstance(node_results, dict):
                continue
            counts = {"passed": 0, "failed": 0, "skipped": 0, "todo": 0}
            for node_ip, result in node_results.items():
                status = (result or {}).get("status")
                if status in counts:
                    counts[status] += 1
                if status == "failed":
                    self.log.error(
                        f"[{category}] encryption validation FAILED on "
                        f"{node_ip}: {result}"
                    )
            self.log.info(
                f"[{category}] passed={counts['passed']}, "
                f"failed={counts['failed']}, skipped={counts['skipped']}, "
                f"todo={counts['todo']}"
            )

    def tearDown(self):
        super(BaseSecondaryIndexingTests, self).tearDown()

    def assert_all_indexers_metastore_type(self, expected="magma", timeout=120, index_nodes=None):
        """
        Validates meta_store_type reported by each index node.
        """
        if not index_nodes:
            index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for node in index_nodes:
            # Use RestConnection helper (already implemented in on_prem_rest_client.py)
            stats = RestConnection(node).get_indexer_metastore_stats(timeout=timeout)
            actual = stats.get("meta_store_type")
            self.log.info(f"meta_store_type on {node.ip}: {actual}")
            self.assertEqual(actual, expected,
                             f"Unexpected meta_store_type on {node.ip}. Expected={expected}, Actual={actual}")

    def set_indexing_metadata_store_backend(self, backend="fdb", timeout=120):
        """
        Updates indexer settings to set:
          indexer.metadata.store_backend = <backend>

        Uses indexer endpoint via set_index_settings.
        """
        self.index_rest.set_index_settings({"indexer.metadata.store_backend": backend})

    def _create_server_groups(self):
        if self.server_grouping:
            server_groups = self.server_grouping.split(":")
            self.log.info("server groups : %s", server_groups)

            zones = list(self.rest.get_zone_names().keys())

            if not self.rest.is_zone_exist("Group 1"):
                self.rest.add_zone("Group 1")

            # Delete Server groups
            for zone in zones:
                if zone != "Group 1":
                    nodes_in_zone = self.rest.get_nodes_in_zone(zone)
                    if nodes_in_zone:
                        self.rest.shuffle_nodes_in_zones(list(nodes_in_zone.keys()),
                                                         zone, "Group 1")
                    self.rest.delete_zone(zone)

            zones = list(self.rest.get_zone_names().keys())
            source_zone = zones[0]

            # Create Server groups
            for i in range(1, len(server_groups) + 1):
                server_grp_name = "ServerGroup_" + str(i)
                if not self.rest.is_zone_exist(server_grp_name):
                    self.rest.add_zone(server_grp_name)

            # Add nodes to Server groups
            i = 1
            for server_grp in server_groups:
                server_list = []
                server_grp_name = "ServerGroup_" + str(i)
                i += 1
                nodes_in_server_group = server_grp.split("-")
                for node in nodes_in_server_group:
                    self.rest.shuffle_nodes_in_zones(
                        [self.servers[int(node)].ip], source_zone,
                        server_grp_name)
                    server_list.append(self.servers[int(node)].ip + ":" + self.servers[int(node)].port)
                self.server_group_map[server_grp_name] = server_list
            self.rest.delete_zone("Group 1")

    def create_index(self, bucket, query_definition, deploy_node_info=None, desc=None):
        create_task = self.async_create_index(bucket, query_definition, deploy_node_info, desc=desc)
        create_task.result()
        if self.build_index_after_create:
            if self.defer_build:
                build_index_task = self.async_build_index(bucket, [f'`{query_definition.index_name}`'])
                self.wait_until_indexes_online(defer_build=self.defer_build)
                build_index_task.result()
            check = self.n1ql_helper.is_index_ready_and_in_list(bucket, query_definition.index_name,
                                                                server=self.n1ql_node)
            self.assertTrue(check, "index {0} failed to be created".format(query_definition.index_name))

    def run_scans_and_return_results(self, select_queries):
        query_result = {}
        n1ql_server = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        for query in select_queries:
            query_result[query] = self.run_cbq_query(query=query, scan_consistency='request_plus',
                                                     server=n1ql_server)['results']
        return query_result

    def create_scope_collections(self, num_scopes=1, num_collections=1, scope_prefix=None,
                                 collection_prefix=None, test_bucket=None):
        if not collection_prefix:
            collection_prefix = self.collection_prefix
        if not scope_prefix:
            scope_prefix = self.scope_prefix
        if not test_bucket:
            test_bucket = self.test_bucket
        self.cli_rest.create_scope_collection_count(scope_num=num_scopes, collection_num=num_collections,
                                                    scope_prefix=scope_prefix,
                                                    collection_prefix=collection_prefix,
                                                    bucket=test_bucket)
        self.update_keyspace_list(test_bucket)

    def update_keyspace_list(self, bucket, default=False, system=False):
        #initialize self.keyspace before using this method
        self.keyspace = []
        scopes = self.cli_rest.get_bucket_scopes(bucket=bucket)
        if not default:
            scopes.remove('_default')
        if not system and '_system' in scopes:
            scopes.remove('_system')
        for s_item in scopes:
            collections = self.cli_rest.get_scope_collections(bucket=bucket, scope=s_item)
            for c_item in collections:
                self.keyspace.append(f'default:{bucket}.{s_item}.{c_item}')
        self.keyspace = list(set(self.keyspace))

    def create_indexes(self, num=0, defer_build=False, itr=0, expected_failure=[], index_name_prefix="idx_",
                       query_def_group="plasma_test"):
        query_definition_generator = SQLDefinitionGenerator()
        index_create_tasks = []
        self.log.info(threading.currentThread().getName() + " Started")
        if len(self.keyspace) < num:
            num_indexes_collection = math.ceil(num / len(self.keyspace))
        else:
            num_indexes_collection = 1
        for collection_keyspace in self.keyspace:
            if self.run_tasks:
                collection_name = collection_keyspace.split('.')[-1]
                scope_name = collection_keyspace.split('.')[-2]
                query_definitions = query_definition_generator. \
                    generate_employee_data_query_definitions(index_name_prefix=index_name_prefix +
                                                                               scope_name + "_"
                                                                               + collection_name,
                                                             keyspace=collection_keyspace)
                server = random.choice(self.n1ql_nodes)
                index_create_task = ConcurrentIndexCreateTask(server, self.test_bucket, scope_name,
                                                              collection_name, query_definitions,
                                                              self.index_ops_obj, self.n1ql_helper, num_indexes_collection, defer_build,
                                                              itr, expected_failure, query_def_group)
                self.index_create_task_manager.schedule(index_create_task)
                index_create_tasks.append(index_create_task)
        self.log.info(threading.currentThread().getName() + " Completed")

        return index_create_tasks

    def load_docs(self, start_doc, key_prefix="bigkeybigkeybigkeybigkeybigkeybigkeybigkeybigkeyb_"):
        load_tasks = self.async_load_docs(start_doc, key_prefix=key_prefix)

        for task in load_tasks:
            task.result()

    def async_load_docs(self, start_doc, key_prefix="bigkeybigkeybigkeybigkeybigkeybigkeybigkeybigkeyb_", num_ops=None):
        load_tasks = []
        if not num_ops:
            num_ops = self.num_items_in_collection
        sdk_data_loader = SDKDataLoader(start_seq_num=start_doc, num_ops=self.num_items_in_collection,
                                        percent_create=self.percent_create,
                                        percent_update=self.percent_update, percent_delete=self.percent_delete,
                                        all_collections=self.all_collections, timeout=1800,
                                        json_template=self.dataset_template,
                                        key_prefix=key_prefix)
        for bucket in self.buckets:
            _task = SDKLoadDocumentsTask(self.master, bucket, sdk_data_loader)
            self.sdk_loader_manager.schedule(_task)
            load_tasks.append(_task)

        return load_tasks

    def async_create_index(self, bucket, query_definition, deploy_node_info=None, desc=None):
        index_where_clause = None
        if self.use_where_clause_in_index:
            index_where_clause = query_definition.index_where_clause
        self.query = query_definition.generate_index_create_query(namespace=bucket,
                                                                  use_gsi_for_secondary=self.use_gsi_for_secondary,
                                                                  deploy_node_info=deploy_node_info,
                                                                  defer_build=self.defer_build,
                                                                  index_where_clause=index_where_clause,
                                                                  num_replica=self.num_index_replica, desc=desc)
        create_index_task = self.gsi_thread.async_create_index(server=self.n1ql_node, bucket=bucket,
                                                               query=self.query, n1ql_helper=self.n1ql_helper,
                                                               index_name=query_definition.index_name,
                                                               defer_build=self.defer_build)
        return create_index_task

    def create_index_using_rest(self, bucket, query_definition, exprType='N1QL', deploy_node_info=None, desc=None):
        ind_content = query_definition.generate_gsi_index_create_query_using_rest(bucket=bucket,
                                                                                  deploy_node_info=deploy_node_info,
                                                                                  defer_build=None,
                                                                                  index_where_clause=None,
                                                                                  gsi_type=self.gsi_type,
                                                                                  desc=desc)

        log.info("Creating index {0}...".format(query_definition.index_name))
        return self.rest.create_index_with_rest(ind_content)

    def async_build_index(self, bucket, index_list=None):
        if not index_list:
            index_list = []
        self.query = self.n1ql_helper.gen_build_index_query(bucket=bucket, index_list=index_list)
        self.log.info(self.query)
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql")
        build_index_task = self.gsi_thread.async_build_index(server=n1ql_node, bucket=bucket,
                                                             query=self.query, n1ql_helper=self.n1ql_helper)
        return build_index_task

    def async_monitor_index(self, bucket, index_name=None):
        monitor_index_task = self.gsi_thread.async_monitor_index(server=self.n1ql_node, bucket=bucket,
                                                                 n1ql_helper=self.n1ql_helper, index_name=index_name,
                                                                 timeout=self.timeout_for_index_online)
        return monitor_index_task

    def multi_create_index(self, buckets=None, query_definitions=None, deploy_node_info=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            for query_definition in query_definitions:
                index_info = "{0}:{1}".format(bucket.name, query_definition.index_name)
                if index_info not in self.memory_create_list:
                    self.memory_create_list.append(index_info)
                    self.create_index(bucket.name, query_definition, deploy_node_info)

    def _get_query_definitions_all_indexes(self, prefixes=["test_scalar", "test_bhive", "test_composite"], similarity="COSINE"):
        bhive_def = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix=prefixes[1] + str(uuid.uuid4()).replace("-", "")[5],
                similarity=similarity,
                train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                xattr_indexes=self.xattr_indexes,
                limit=self.scan_limit,
                is_base64=self.base64,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=True,
                description_dimension=self.dimension
            )

        scalar_def = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix=prefixes[0] + str(uuid.uuid4()).replace("-", "")[5],
                scalar=True
            )

        composite_def = self.gsi_util_obj.get_index_definition_list(
                dataset=self.json_template,
                prefix=prefixes[2],
                similarity=similarity,
                train_list=None,
                scan_nprobes=self.scan_nprobes,
                array_indexes=False,
                xattr_indexes=self.xattr_indexes,
                limit=self.scan_limit,
                is_base64=self.base64,
                quantization_algo_color_vector=self.quantization_algo_color_vector,
                quantization_algo_description_vector=self.quantization_algo_description_vector,
                bhive_index=False,
                description_dimension=self.dimension
            )

        return bhive_def,scalar_def,composite_def

    def restore_couchbase_bucket(self, backup_filename, skip_default_scope=True):
        filename = backup_filename.split('/')[-1]
        self.s3_utils_obj.download_file(object_name=backup_filename,
                                        filename=filename)
        remote_client = RemoteMachineShellConnection(self.master)
        type = remote_client.extract_remote_info().distribution_type.lower()
        remote_client.copy_file_local_to_remote(src_path=filename, des_path=filename)
        repo = filename.split('.')[0]
        remote_client.execute_command("rm -rf backup")
        if type == 'windows':
            windows_backup_process_kill_cmd = "ps -ef | grep cbbackupmgr | grep -v grep | awk '{print $2}' | xargs -r kill -9"
            remote_client.execute_command(windows_backup_process_kill_cmd, timeout=600)
        if type == 'windows':
            couchbase_root_dir = '"/cygdrive/c/Program Files/Couchbase/Server/bin/cbbackupmgr"'
        else:
            couchbase_root_dir = "/opt/couchbase/bin/cbbackupmgr"
        if type != 'windows':
            backup_config_cmd = f"{couchbase_root_dir} config --archive backup/ --repo {repo}"
            out = remote_client.execute_command(backup_config_cmd, timeout=1800)
            self.log.info(out)
            if "failed" in out[0]:
                self.fail(out)
        self.log.info("unzip the backup repo before restoring it")
        if type == 'windows':
            unzip_cmd = f'powershell -NoProfile -ExecutionPolicy Bypass -command "Expand-Archive -Path \'C:\\cygwin64\\home\\Administrator\\{filename}\' -DestinationPath \'C:\\cygwin64\\home\\Administrator\\\'"'
        else:
            # Install unzip package if not already installed
            info = remote_client.extract_remote_info()
            if "debian" in info.distribution_version.lower():
                remote_client.execute_command("apt-get install -y unzip")
            elif "centos" in info.distribution_version.lower() or "rhel" in info.distribution_version.lower():
                remote_client.execute_command("yum install -y unzip")
            unzip_cmd = f"unzip -o {filename}"
        remote_client.execute_command(command=unzip_cmd)
        if self.use_https:
            restore_cmd = f"{couchbase_root_dir} restore --archive backup --repo {repo} " \
                          f"--cluster couchbases://127.0.0.1 --username {self.username} --password {self.password} " \
                          f"-auto-create-buckets --no-ssl-verify "
        else:
            restore_cmd = f"{couchbase_root_dir} restore --archive backup --repo {repo} " \
                          f"--cluster couchbase://127.0.0.1 --username {self.username} --password {self.password} " \
                          f"-auto-create-buckets "
        if type == 'windows':
            try:
                restore_out = remote_client.execute_command(restore_cmd, timeout=360)
                self.log.info(restore_out)
            except Exception as e:
                self.log.info(str(e))
                self.sleep(60)
                remote_client.execute_command(windows_backup_process_kill_cmd, timeout=360)
        else:
            restore_out = remote_client.execute_command(restore_cmd)
            self.log.info(restore_out)

        self.buckets = self.rest.get_buckets()
        self.namespaces = []
        for bucket in self.buckets:
            scopes = self.rest.get_bucket_scopes(bucket=bucket)
            for scope in scopes:
                if scope == '_default' and skip_default_scope:
                    continue
                collections = self.rest.get_scope_collections(bucket=bucket, scope=scope)
                for collection in collections:
                    self.namespaces.append(f"default:{bucket}.{scope}.{collection}")
        self.log.info("namespaces created successfully")
        self.log.info(self.namespaces)

    def validate_scans_for_recall_and_accuracy(self, select_query, similarity="L2_SQUARED", scan_consitency=False,
                                               variable_limit=False, expected_title=None, use_brute_force=False):
        # Check if this is a sparse vector query
        is_sparse = "SPARSE_VECTOR_DISTANCE" in select_query.upper()

        if is_sparse:
            if use_brute_force or self.json_template == "MsMARCO" or self.json_template == "MSMARCOSiftEmbeddingProduct":

                # Use brute-force ground truth comparison for MsMARCO dataset
                return self._validate_msmarco_sparse_recall(select_query, scan_consitency, variable_limit)
            else:
                # Use binary recall for AmazonSparse dataset (has guaranteed 1:1 match)
                return self._validate_sparse_vector_scans(select_query, scan_consitency, variable_limit, expected_title=expected_title)
        else:
            return self._validate_dense_vector_scans(select_query, similarity, scan_consitency, variable_limit)

    def _validate_sparse_vector_scans(self, select_query, scan_consitency=False, variable_limit=False, expected_title=None):
        """
        Validate sparse vector scans using binary recall.
        
        For sparse vectors:
        - Each query vector has exactly ONE matching document in the dataset, identified by title
        - Recall is BINARY: 1 if the document with expected_title is found in results, 0 otherwise
        - There is NO accuracy metric for sparse vectors
        
        Args:
            select_query: The SPARSE_VECTOR_DISTANCE query to validate
            scan_consitency: Whether to use scan consistency
            variable_limit: Whether to use variable LIMIT
            expected_title: The title of the document that should be found in results.
                           This is the title associated with the query vector from the JSONL file.
        """
        if variable_limit:
            self.scan_limit = random.choice([10, 20, 50, 100])
            select_query = re.sub(r"LIMIT \d+", f"LIMIT {self.scan_limit}", select_query)

        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.log.info(f"n1ql node for sparse vector recall validation is {n1ql_node}")

        # Run the GSI query
        if scan_consitency:
            gsi_query_res = self.run_cbq_query(query=select_query, server=n1ql_node,
                                               scan_consistency=self.scan_consistency)['results']
        else:
            gsi_query_res = self.run_cbq_query(query=select_query, server=n1ql_node)['results']

        if variable_limit:
            self.assertEqual(len(gsi_query_res), self.scan_limit,
                             f"gsi query results are not equal to scan limit {self.scan_limit} for query {select_query}")

        # Binary recall: 1 if the expected document (by title) is in results, 0 otherwise
        recall = 0
        if expected_title:
            gsi_titles = [doc.get('title') for doc in gsi_query_res]
            if expected_title in gsi_titles:
                recall = 1
                self.log.info(f"[SPARSE] Expected document '{expected_title}' FOUND in results - recall = 1")
            else:
                self.log.info(f"[SPARSE] Expected document '{expected_title}' NOT FOUND in results - recall = 0")
                self.log.info(f"[SPARSE] GSI returned titles: {gsi_titles[:5]}...")  # Log first 5 for debugging
        else:
            self.log.warning(f"[SPARSE] No exact match found for query vector in dataset")

        redacted_select_query = self.gen_query_without_entire_qvec(query=select_query)
        self.log.info(f"[SPARSE] Binary recall for query: {redacted_select_query} is {recall}")
        return redacted_select_query, recall, None

    def _validate_msmarco_sparse_recall(self, select_query, scan_consitency=False, variable_limit=False):
        """
        Validate MsMARCO sparse vector scans using brute-force ground truth comparison.
        
        Unlike AmazonSparse (binary recall with guaranteed 1:1 match), MsMARCO queries
        may match multiple documents or none at all. We compute ground truth by:
        1. Fetching all sparse vectors from the database
        2. Computing sparse dot product between query and all documents (brute-force)
        3. Sorting by score to get top-K ground truth
        4. Comparing GSI results against brute-force ground truth
        
        recall@k = |{GSI results} ∩ {brute-force top-k}| / k
        """
        if variable_limit:
            self.scan_limit = random.choice([10, 20, 50, 100])
            select_query = re.sub(r"LIMIT \d+", f"LIMIT {self.scan_limit}", select_query)

        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.log.info(f"[MSMARCO] n1ql node for sparse recall validation: {n1ql_node}")

        # Extract sparse vector field and query vector from the query
        vector_field, query_vector = self.extract_sparse_vector_field_and_query_vector(select_query)
        query_indices, query_values = query_vector[0], query_vector[1]

        # Build query to fetch sparse vectors from documents that pass scalar pre-filters
        # Remove ORDER BY and LIMIT, but keep WHERE clause scalar filters intact
        brute_force_query = self.convert_to_faiss_queries(select_query=select_query)
        # Replace SELECT clause to get meta().id and sparse field
        brute_force_query = re.sub(
            r'SELECT\s+.*?\s+FROM',
            f'SELECT meta().id AS doc_id, `sparse` FROM',
            brute_force_query,
            flags=re.IGNORECASE
        )
        # Remove only the SPARSE_DOT_PRODUCT/vector distance function from WHERE clause, keep scalar filters
        # Pattern matches SPARSE_DOT_PRODUCT(...) or similar vector functions
        brute_force_query = re.sub(
            r'\s+AND\s+SPARSE_DOT_PRODUCT\s*\([^)]*\)\s*(?:>=|<=|>|<|=)\s*[\d.]+',
            '',
            brute_force_query,
            flags=re.IGNORECASE
        )
        brute_force_query = re.sub(
            r'SPARSE_DOT_PRODUCT\s*\([^)]*\)\s*(?:>=|<=|>|<|=)\s*[\d.]+\s*AND\s+',
            '',
            brute_force_query,
            flags=re.IGNORECASE
        )
        # Also handle case where SPARSE_DOT_PRODUCT is the only WHERE condition
        brute_force_query = re.sub(
            r'WHERE\s+SPARSE_DOT_PRODUCT\s*\([^)]*\)\s*(?:>=|<=|>|<|=)\s*[\d.]+\s*$',
            '',
            brute_force_query,
            flags=re.IGNORECASE
        )

        self.log.info(f"[MSMARCO] Brute-force query (with scalar pre-filters): {brute_force_query}")

        # Fetch documents that pass scalar pre-filters with their sparse vectors
        filtered_docs_result = self.run_cbq_query(query=brute_force_query, server=n1ql_node)['results']
        self.log.info(f"[MSMARCO] Fetched {len(filtered_docs_result)} documents after scalar pre-filtering")

        # Compute sparse dot product for each document that passed scalar pre-filters
        doc_scores = []
        for doc in filtered_docs_result:
            doc_id = doc.get('doc_id')
            sparse_vec = doc.get('sparse')
            # Some docs may carry invalid/scalar sparse values (e.g. tests that upsert
            # a scalar into the sparse field); skip anything that isn't a [indices, values] pair
            if isinstance(sparse_vec, (list, tuple)) and len(sparse_vec) == 2:
                doc_indices, doc_values = sparse_vec[0], sparse_vec[1]
                # Compute sparse dot product
                score = self._compute_sparse_dot_product(query_indices, query_values, doc_indices, doc_values)
                doc_scores.append((doc_id, score))

        # Sort by score descending (higher dot product = more similar)
        doc_scores.sort(key=lambda x: x[1], reverse=True)
        
        # Get top-K ground truth doc IDs (limited by available filtered docs)
        effective_limit = min(self.scan_limit, len(doc_scores))
        brute_force_top_k = [doc_id for doc_id, _ in doc_scores[:effective_limit]]
        self.log.info(f"[MSMARCO] Brute-force top-{effective_limit} (from {len(doc_scores)} filtered docs): {brute_force_top_k}...")

        # Run the GSI query
        if scan_consitency:
            gsi_query_res = self.run_cbq_query(query=select_query, server=n1ql_node,
                                               scan_consistency=self.scan_consistency)['results']
        else:
            gsi_query_res = self.run_cbq_query(query=select_query, server=n1ql_node)['results']

        if variable_limit:
            self.assertEqual(len(gsi_query_res), self.scan_limit,
                             f"GSI query results count {len(gsi_query_res)} != scan limit {self.scan_limit}")

        # Extract doc IDs from GSI results (need to add meta().id to query if not present)
        gsi_doc_ids = []
        for r in gsi_query_res:
            # Try different possible field names for doc ID
            doc_id = r.get('doc_id') or r.get('id') or r.get('$1')
            if doc_id:
                gsi_doc_ids.append(doc_id)
        
        self.log.info(f"[MSMARCO] GSI returned {len(gsi_doc_ids)} doc IDs: {gsi_doc_ids}...")

        # Calculate recall@k based on actual filtered result set size
        recall = 0
        brute_force_top_k_set = set(brute_force_top_k)
        for doc_id in gsi_doc_ids:
            if doc_id in brute_force_top_k_set:
                recall += 1
        
        # Use effective_limit (actual ground truth size) for recall calculation
        recall = recall / effective_limit if effective_limit > 0 else 0

        redacted_select_query = self.gen_query_without_entire_qvec(query=select_query)
        self.log.info(f"[MSMARCO] Recall@{effective_limit} for query: {redacted_select_query} is {recall * 100:.2f}%")
        return redacted_select_query, recall, None

    def _compute_sparse_dot_product(self, query_indices, query_values, doc_indices, doc_values):
        """
        Compute sparse dot product between query vector and document vector.
        
        Sparse vectors are represented as [[indices], [values]].
        Dot product = sum of (query_value * doc_value) for matching indices.
        """
        # Create a dict for faster lookup
        doc_dict = dict(zip(doc_indices, doc_values))
        
        dot_product = 0.0
        for q_idx, q_val in zip(query_indices, query_values):
            if q_idx in doc_dict:
                dot_product += q_val * doc_dict[q_idx]
        
        return dot_product

    def _validate_dense_vector_scans(self, select_query, similarity="L2_SQUARED", scan_consitency=False,
                                     variable_limit=False):
        """
        Validate dense vector scans using FAISS for ground truth comparison.
        This is the original implementation for ANN_DISTANCE queries.
        """
        if variable_limit:
            self.scan_limit = random.choice([10, 20, 50, 100])
            select_query = re.sub(r"LIMIT \d+", f"LIMIT {self.scan_limit}", select_query)
        faiss_query = self.convert_to_faiss_queries(select_query=select_query)
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)
        self.log.info(f"n1ql node for recall validation is {n1ql_node}")
        vector_field, vector = self.extract_vector_field_and_query_vector(select_query)
        query_res_faiss = self.run_cbq_query(query=faiss_query, server=n1ql_node)['results']
        list_of_vectors_to_be_indexed_on_faiss = []
        if self.xattr_indexes:
            vector_field = vector_field.split('.')[-1]
        for v in query_res_faiss:
            result = v[vector_field]
            if self.base64:
                result = self.decode_base64_to_float(result)
            list_of_vectors_to_be_indexed_on_faiss.append(result)

        # Todo: Add a provision to convert base64 encoded embeddings to float32 embeddings


        faiss_db = self.load_data_into_faiss(vectors=np.array(list_of_vectors_to_be_indexed_on_faiss, dtype="float32"), similarity=similarity)



        ann = self.search_ann_in_faiss(query=vector, faiss_db=faiss_db, limit=self.scan_limit)

        faiss_closest_vectors = []
        for idx in ann:
            if self.base64:
                value = self.encode_floats_to_base64(list_of_vectors_to_be_indexed_on_faiss[idx])
            else:
                value = list_of_vectors_to_be_indexed_on_faiss[idx]
            faiss_closest_vectors.append(value)

        if scan_consitency:
            gsi_query_res = self.run_cbq_query(query=select_query, server=n1ql_node,
                                               scan_consistency=self.scan_consistency)['results']
        else:
            gsi_query_res = self.run_cbq_query(query=select_query, server=n1ql_node)['results']

        if variable_limit:
            self.assertEqual(len(gsi_query_res), self.scan_limit,
                             f"gsi query results are not equal to scan limit {self.scan_limit} for query {select_query}")

        gsi_query_vec_list = []

        for v in gsi_query_res:
            gsi_query_vec_list.append(v[vector_field])

        self.log.info(f'len of qv list is {len(gsi_query_vec_list)}')
        self.log.info(f'len of faiss list is {len(faiss_closest_vectors)}')

        recall = accuracy = 0

        for ele in gsi_query_vec_list:
            if ele in faiss_closest_vectors:
                recall += 1

        for qv, faiss in zip(gsi_query_vec_list, faiss_closest_vectors):
            if qv == faiss:
                accuracy += 1

        accuracy = accuracy / self.scan_limit
        recall = recall / self.scan_limit
        faiss_db.reset()

        redacted_select_query = self.gen_query_without_entire_qvec(query=select_query)
        self.log.info(f"accuracy for the query : {select_query} is {accuracy * 100} % ")
        self.log.info(f"recall for the query is : {select_query} is {recall * 100} %")
        return redacted_select_query, recall, accuracy

    def extract_sparse_vector_field_and_query_vector(self, query):
        """
        Extract sparse vector field and query vector from SPARSE_VECTOR_DISTANCE query.
        Format: SPARSE_VECTOR_DISTANCE(field, [[indices], [values]], nprobes)
        """
        # Pattern to match SPARSE_VECTOR_DISTANCE(field, [[...], [...]], nprobes)
        # Field can be backtick-quoted (`sparse`) or unquoted (sparse)
        pattern = r'SPARSE_VECTOR_DISTANCE\s*\(\s*(`[^`]+`|\w+)\s*,\s*(\[\[[\d,\s]+\]\s*,\s*\[[\d.,\s\-eE]+\]\])'
        matches = re.search(pattern, query, re.IGNORECASE)

        if matches:
            vector_field = matches.group(1).strip('`')
            vector_str = matches.group(2)
            self.log.info(f"[SPARSE] vector_field: {vector_field}")
            self.log.info(f"[SPARSE] vector (truncated): {vector_str[:100]}...")
            sparse_vector = ast.literal_eval(vector_str)
            return vector_field, sparse_vector
        else:
            self.log.info(f"No sparse vector field found in the query: {query}")
            raise Exception("no sparse vector fields extracted")

    def gen_query_without_entire_qvec(self, query):
        # Regex pattern to match the array of numbers
        array_pattern = r'\[[-+eE\d.,\s]+\]'

        # Replace the matched array with 'qvec'
        modified_query = re.sub(array_pattern, 'qvec', query)

        return modified_query

    def extract_vector_field_and_query_vector(self, query):
        if self.base64:
            pattern = r"ANN_DISTANCE\(.*?\s*\((.*?),\s*.*?\),\s*(\[.*?\])"
        else:
            pattern = r"ANN_DISTANCE\(\s*(.*?),\s*(\[(?:-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?(?:,\s*)?)+\])"
        matches = re.search(pattern, query)
        self.log.info(f"Matchesy: {matches}")

        if matches:
            vector_field = matches.group(1)
            vector = matches.group(2)
            self.log.info(f"vector_field: {vector_field}")
            self.log.info(f"Vector : {vector}")
            vector = ast.literal_eval(vector)
            return vector_field, vector
        else:
            self.log.info(f"No vector field found in the query: {query}")
            raise Exception("no fields extracted")

    def get_per_index_codebook_memory_usage(self):
        stats_map = self.get_index_stats(perNode=True)
        bhive_indexes = self.get_all_bhive_index_names()
        composite_indexes = self.get_all_composite_index_names()
        index_code_book_memory_map = {}
        for node in stats_map:
            for ks in stats_map[node]:
                for index in stats_map[node][ks]:
                    if index not in bhive_indexes and index not in composite_indexes:
                        continue
                    index_code_book_memory_map[index] = stats_map[node][ks][index]['codebook_mem_usage']
        return index_code_book_memory_map, sum(index_code_book_memory_map.values())

    def get_partial_indexes_name_list(self):
        index_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(index_node)
        index_metadata = rest.get_indexer_metadata()['status']
        partial_index_list = []
        for index in index_metadata:
            if "where" in index:
                partial_index_list.append(index['name'])
        return partial_index_list

    def _get_total_ncompacts(self, index_nodes=None):
        """
        Returns the total NCompacts count across all indexer nodes. NCompacts in this case signifies the no of compactions triggered by magma on
        the indexer metadata
        Uses the :9102/stats/metadata?debug=1 endpoint.
        """
        if index_nodes is None:
            index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        total_ncompacts = 0
        node_ncompacts = {}
        for node in index_nodes:
            stats = RestConnection(node).get_indexer_metastore_stats()
            ncompacts = stats.get("magma_stats", {}).get("NCompacts", 0)
            node_ncompacts[node.ip] = ncompacts
            total_ncompacts += ncompacts
        self.log.info(f"NCompacts per node: {node_ncompacts}, total: {total_ncompacts}")
        return total_ncompacts, node_ncompacts

    def validate_shard_seggregation(self, shard_index_map):
        bhive_indexes = self.get_all_bhive_index_names()
        composite_indexes = self.get_all_composite_index_names()
        
        self.log.info(f"BHIVE indexes: {bhive_indexes}")
        self.log.info(f"Composite indexes: {composite_indexes}")
        
        for shard, indices in shard_index_map.items():
            categories_found = set()

            for index in indices:
                if index in bhive_indexes:
                    categories_found.add('bhive')
                elif index in composite_indexes:
                    categories_found.add('vector')
                else:
                    categories_found.add('scalar')
                    self.log.info(f"Index '{index}' classified as scalar (not in bhive or composite lists)")

            # To check if exactly more than one category is found for this shard
            self.assertEqual(len(categories_found), 1, f"More than one category of index found for the shard. Categories: {categories_found}, Indexes: {indices}. The shard mapping to index is {shard_index_map}")

    def get_shards_index_map(self):
        index_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(index_node)
        metadata = rest.get_indexer_metadata()
        shard_index_map = {}
        for index_metadata in metadata['status']:
            if 'alternateShardIds' in index_metadata:
                for host in index_metadata['alternateShardIds']:
                    for partition in index_metadata['alternateShardIds'][host]:
                        shards = index_metadata['alternateShardIds'][host][partition][0][:-2]
                        if shards in shard_index_map:
                            shard_index_map[shards].append(index_metadata['indexName'])
                        else:
                            shard_index_map[shards] = [index_metadata['indexName']]

        for key, value in shard_index_map.items():
            shard_index_map[key] = list(set(shard_index_map[key]))
        return shard_index_map

    def kill_stress_tool(self):
        nodes = self.servers
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            shell.execute_command('pkill stress')
            shell.execute_command('pkill iotop')

    def run_stress_tool(self, stress_factor=0.25, timeout=1800):
        nodes_all = self.servers
        shell = RemoteMachineShellConnection(nodes_all[0])
        free_mem_cmd = "free -m | awk 'NR==2 {print $4}'"
        output, error = shell.execute_command(free_mem_cmd)
        free_mem_in_mb = int(output[0])
        ram = math.floor(free_mem_in_mb * stress_factor)
        num_cpu_cmd = "grep -c ^processor /proc/cpuinfo"
        output, error = shell.execute_command(num_cpu_cmd)
        num_cpu = int(output[0])
        cpu = math.floor(num_cpu * stress_factor)
        cmd = f'stress --cpu {cpu} --vm-bytes {ram}M --vm 1 --timeout {timeout} -d 1 & > /dev/null && echo 1 || echo 0'
        self.log.info(f"Will run this command to simulate CPU and memory stress {cmd}")
        with ThreadPoolExecutor() as executor_main:
            for node in nodes_all:
                shell = RemoteMachineShellConnection(node)
                executor_main.submit(shell.execute_command, cmd)

    def _return_maps(self, perNode=False, map_from_index_nodes=False):
        if map_from_index_nodes:
            index_map = self.get_index_map_from_index_endpoint()
        else:
            index_map = self.get_index_map()
        stats_map = self.get_index_stats(perNode=perNode)
        return index_map, stats_map

    def multi_create_index_using_rest(self, buckets=None, query_definitions=None, deploy_node_info=None):
        self.index_id_map = {}
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            if bucket not in list(self.index_id_map.keys()):
                self.index_id_map[bucket] = {}
            for query_definition in query_definitions:
                id_map = self.create_index_using_rest(bucket=bucket, query_definition=query_definition,
                                                      deploy_node_info=deploy_node_info)
                self.index_id_map[bucket][query_definition] = id_map["id"]

    def async_multi_create_index(self, buckets=None, query_definitions=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        create_index_tasks = []
        self.index_lost_during_move_out = []
        self.log.info(f"Indexes out {self.index_nodes_out}")
        self.log.info(f"Deploy node info {self.deploy_node_info}")
        index_node_count = 0
        for query_definition in query_definitions:
            index_info = "{0}".format(query_definition.index_name)
            if index_info not in self.memory_create_list:
                self.memory_create_list.append(index_info)
                if index_node_count < len(self.index_nodes_out):
                    node_index = index_node_count
                    self.deploy_node_info = ["{0}:{1}".format(self.index_nodes_out[index_node_count].ip,
                                                              self.node_port)]
                    if query_definition.index_name not in self.index_lost_during_move_out:
                        self.index_lost_during_move_out.append(query_definition.index_name)
                    index_node_count += 1
                for bucket in buckets:
                    create_index_tasks.append(self.async_create_index(bucket.name,
                                                                      query_definition,
                                                                      deploy_node_info=self.deploy_node_info))
                # self.sleep(3)
        if self.defer_build and self.build_index_after_create:
            index_list = []
            for task in create_index_tasks:
                task.result()
            for query_definition in query_definitions:
                if query_definition.index_name not in index_list:
                    index_list.append(query_definition.index_name)
            for bucket in self.buckets:
                build_index_task = self.async_build_index(bucket, index_list)
                build_index_task.result()
            monitor_index_tasks = []
            for index_name in index_list:
                for bucket in self.buckets:
                    monitor_index_tasks.append(self.async_monitor_index(bucket.name, index_name))
            return monitor_index_tasks
        else:
            return create_index_tasks

    def multi_drop_index_using_rest(self, buckets=None, query_definitions=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            for query_definition in query_definitions:
                self.drop_index_using_rest(bucket, query_definition)

    def multi_drop_index(self, buckets=None, query_definitions=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            for query_definition in query_definitions:
                index_info = query_definition.generate_index_drop_query(namespace=bucket.name)
                index_create_info = "{0}:{1}".format(bucket.name, query_definition.index_name)
                if index_info not in self.memory_drop_list:
                    self.memory_drop_list.append(index_info)
                    self.drop_index(bucket.name, query_definition)
                if index_create_info in self.memory_create_list:
                    self.memory_create_list.remove(index_create_info)

    def reset_data_mount_point(self, nodes):
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            shell.execute_command('umount -l /data; '
                                  'mkdir -p /usr/disk-img; dd if=/dev/zero '
                                  'of=/usr/disk-img/disk-quota.ext4 count=10485760; '
                                  '/sbin/mkfs -t ext4 -q /usr/disk-img/disk-quota.ext4 -F; '
                                  'mount -o loop,rw,usrquota,grpquota /usr/disk-img/disk-quota.ext4 /data; '
                                  'umount -l /data; fsck.ext4 /usr/disk-img/disk-quota.ext4 -y; '
                                  'chattr +i /data; mount -o loop,rw,usrquota,grpquota /usr/disk-img/disk-quota.ext4 '
                                  '/data; rm -rf /data/*; chmod -R 777 /data')

    def _run_queries_continously(self, select_queries, verbose=True):
        while self.run_continous_query:
            tasks_list = self.gsi_util_obj.aysnc_run_select_queries(select_queries=select_queries,
                                                                    query_node=self.query_node, verbose=verbose)
            for task in tasks_list:
                task.result()

    def get_size_of_metastore_file(self):
        indexer_nodes = self.get_nodes_from_services_map(
            service_type="index", get_all_nodes=True)
        metastore_size_on_nodes = []
        for node in indexer_nodes:
            data_dir = RestConnection(node).get_index_path()
            shell = RemoteMachineShellConnection(node)
            metastore_size, err = shell.execute_command(
                "find {0}/@2i -name MetadataStore.[0-9]* | xargs du -sb|awk '{{print $1}}'".
                    format(data_dir))

            metastore_size = metastore_size[0]
            metastore_size_on_nodes.append({"nodeip": node.ip, "metastore_size": metastore_size})

        return metastore_size_on_nodes

    def async_multi_drop_index(self, buckets=None, query_definitions=None, pre_cc=False):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        drop_index_tasks = []
        for bucket in buckets:
            for query_definition in query_definitions:
                index_info = query_definition.generate_index_drop_query(namespace=bucket.name, pre_cc=pre_cc)
                if index_info not in self.memory_drop_list:
                    self.memory_drop_list.append(index_info)
                    drop_index_tasks.append(self.async_drop_index(bucket.name, query_definition, pre_cc=pre_cc))
        return drop_index_tasks

    def alter_index_replicas(self, index_name, namespace="default", action='replica_count', num_replicas=1,
                             set_error=False, nodes=None, replica_id=1, expect_failure=False):
        error = []
        if action == 'move':
            alter_index_query = f'ALTER INDEX {index_name} on {namespace} ' \
                f'WITH {{"action": "move", "nodes":{nodes}}}'
        elif action == 'replica_count':
            if nodes is not None:
                alter_index_query = f'ALTER INDEX {index_name} on {namespace} ' \
                                    f' WITH {{"action":"replica_count","num_replica": {num_replicas}, "nodes":{nodes}}}'
            else:
                alter_index_query = f'ALTER INDEX {index_name} on {namespace} ' \
                    f' WITH {{"action":"replica_count","num_replica": {num_replicas}}}'
        elif action == 'drop_replica':
            alter_index_query = f'ALTER INDEX {index_name} ON {namespace} ' \
                f'WITH {{"action":"drop_replica","replicaId": {replica_id}}}'
        else:
            # Negative case consideration
            alter_index_query = f'ALTER INDEX {index_name} on {namespace} ' \
                ' WITH {{"action":"replica_count"}}'

        try:
            self.n1ql_helper.run_cbq_query(query=alter_index_query, server=self.n1ql_node)
        except Exception as ex:
            error.append(str(ex))
            self.log.error(str(ex))

        if error:
            if expect_failure:
                self.log.info("alter index replica count failed as expected")
                self.log.info("Error : %s", error)
                if set_error:
                    self.alter_index_error = error
            else:
                self.log.info("Error : %s", error)
                self.fail("alter index failed to change the number of replicas")
        else:
            self.log.info("alter index started successfully")
        return error

    def drop_index(self, bucket, query_definition, verify_drop=True):
        try:
            self.query = query_definition.generate_index_drop_query(namespace=bucket,
                                                                    use_gsi_for_secondary=self.use_gsi_for_secondary,
                                                                    use_gsi_for_primary=self.use_gsi_for_primary)
            actual_result = self.n1ql_helper.run_cbq_query(query=self.query, server=self.n1ql_node)
            if verify_drop:
                check = self.n1ql_helper._is_index_in_list(bucket, query_definition.index_name, server=self.n1ql_node)
                self.assertFalse(check, "index {0} failed to be deleted".format(query_definition.index_name))
        except Exception as ex:
            self.log.info(ex)
            query = "select * from system:indexes"
            actual_result = self.n1ql_helper.run_cbq_query(query=query, server=self.n1ql_node)
            self.log.info(actual_result)

    def drop_index_using_rest(self, bucket, query_definition, verify_drop=True):
        self.log.info("Dropping index: {0}...".format(query_definition.index_name))
        self.rest.drop_index_with_rest(self.index_id_map[bucket][query_definition])
        if verify_drop:
            check = self.n1ql_helper._is_index_in_list(bucket, query_definition.index_name, server=self.n1ql_node)
            self.assertFalse(check, "Index {0} failed to be deleted".format(query_definition.index_name))
            del (self.index_id_map[bucket][query_definition])

    def async_drop_index(self, bucket, query_definition, pre_cc=False):
        self.query = query_definition.generate_index_drop_query(namespace=bucket,
                                                                use_gsi_for_secondary=self.use_gsi_for_secondary,
                                                                use_gsi_for_primary=self.use_gsi_for_primary,
                                                                pre_cc=pre_cc)
        drop_index_task = self.gsi_thread.async_drop_index(server=self.n1ql_node, bucket=bucket, query=self.query,
                                                           n1ql_helper=self.n1ql_helper,
                                                           index_name=query_definition.index_name)
        return drop_index_task

    def query_using_index_with_explain(self, bucket, query_definition):
        self.query = query_definition.generate_query_with_explain(bucket=bucket)
        actual_result = self.n1ql_helper.run_cbq_query(query=self.query, server=self.n1ql_node)
        self.log.info(actual_result)
        if self.verify_explain_result:
            check = self.n1ql_helper.verify_index_with_explain(actual_result, query_definition.index_name)
            self.assertTrue(check, "Index %s not found" % (query_definition.index_name))

    def async_query_using_index_with_explain(self, bucket, query_definition):
        self.query = query_definition.generate_query_with_explain(bucket=bucket)
        query_with_index_task = self.gsi_thread.async_n1ql_query_verification(server=self.n1ql_node, bucket=bucket,
                                                                              query=self.query,
                                                                              n1ql_helper=self.n1ql_helper,
                                                                              is_explain_query=True,
                                                                              index_name=query_definition.index_name,
                                                                              verify_results=self.verify_explain_result)
        return query_with_index_task

    def multi_query_using_index_with_explain(self, buckets=None, query_definitions=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            for query_definition in query_definitions:
                self.query_using_index_with_explain(bucket.name,
                                                    query_definition)

    def async_multi_query_using_index_with_explain(self, buckets=None, query_definitions=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        async_query_with_explain_tasks = []
        for bucket in buckets:
            for query_definition in query_definitions:
                async_query_with_explain_tasks.append(self.async_query_using_index_with_explain(bucket.name,
                                                                                                query_definition))
        return async_query_with_explain_tasks

    def query_using_index(self, bucket, query_definition, expected_result=None, scan_consistency=None,
                          scan_vector=None, verify_results=True):
        if not scan_consistency:
            scan_consistency = self.scan_consistency
        self.gen_results.query = query_definition.generate_query(bucket=bucket)
        if not expected_result:
            expected_result = self.gen_results.generate_expected_result(print_expected_result=True)
        self.query = self.gen_results.query
        self.log.info("Query : {0}".format(self.query))
        msg, check = self.n1ql_helper.run_query_and_verify_result(query=self.query, server=self.n1ql_node, timeout=500,
                                                                  expected_result=expected_result,
                                                                  scan_consistency=scan_consistency,
                                                                  scan_vector=scan_vector,
                                                                  verify_results=verify_results)
        self.log.info(f"Message is {msg}. Check is {check}")
        self.assertTrue(check, msg)

    def async_query_using_index(self, bucket, query_definition, expected_result=None, scan_consistency=None,
                                scan_vector=None):
        self.gen_results.query = query_definition.generate_query(bucket=bucket)
        self.log.info("Query : {0}".format(self.gen_results.query))
        if expected_result == None:
            expected_result = self.gen_results.generate_expected_result(print_expected_result=False)
        self.query = self.gen_results.query
        query_with_index_task = self.gsi_thread.async_n1ql_query_verification(
            server=self.n1ql_node, bucket=bucket,
            query=self.query, n1ql_helper=self.n1ql_helper,
            expected_result=expected_result, index_name=query_definition.index_name,
            scan_consistency=scan_consistency, scan_vector=scan_vector,
            verify_results=self.verify_query_result)
        return query_with_index_task

    def query_using_index_with_emptyset(self, bucket, query_definition):
        self.gen_results.query = query_definition.generate_query(bucket=bucket)
        self.log.info("Query : {0}".format(self.gen_results.query))
        self.query = self.gen_results.query
        actual_result = self.n1ql_helper.run_cbq_query(query=self.query, server=self.n1ql_node)
        self.assertTrue(len(actual_result["results"]) == 0, "Result is not empty {0}".format(actual_result["results"]))

    def multi_query_using_index_with_emptyresult(self, buckets=None, query_definitions=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            for query_definition in query_definitions:
                self.query_using_index_with_emptyset(bucket.name, query_definition)

    def multi_query_using_index(self, buckets=None, query_definitions=None,
                                expected_results=None, scan_consistency=None,
                                scan_vectors=None, verify_results=True):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        for bucket in buckets:
            scan_vector = None
            if scan_vectors != None:
                scan_vector = scan_vectors[bucket.name]
            for query_definition in query_definitions:
                if expected_results:
                    expected_result = expected_results[query_definition.index_name]
                    expected_result = [list(values.values())[0] for values in expected_result]
                    expected_result = sorted(expected_result)
                    # self.log.info(f"expected multi_query_using_index being parsed {expected_result}")
                else:
                    expected_result = None
                self.query_using_index(bucket=bucket.name, query_definition=query_definition,
                                       expected_result=expected_result, scan_consistency=scan_consistency,
                                       scan_vector=scan_vector, verify_results=verify_results)

    def async_multi_query_using_index(self, buckets=[], query_definitions=[], expected_results={},
                                      scan_consistency=None, scan_vectors=None):
        multi_query_tasks = []
        for bucket in buckets:
            scan_vector = None
            if scan_vectors != None:
                scan_vector = scan_vectors[bucket.name]
            for query_definition in query_definitions:
                if expected_results:
                    multi_query_tasks.append(self.async_query_using_index(bucket.name, query_definition,
                                                                          expected_results[query_definition.index_name],
                                                                          scan_consistency=scan_consistency,
                                                                          scan_vector=scan_vector))
                else:
                    multi_query_tasks.append(self.async_query_using_index(bucket.name, query_definition, None,
                                                                          scan_consistency=scan_consistency,
                                                                          scan_vector=scan_vector))
        return multi_query_tasks

    def async_check_and_run_operations(self, buckets=[], initial=False, before=False, after=False,
                                       in_between=False, scan_consistency=None, scan_vectors=None):
        # self.verify_query_result = True
        # self.verify_explain_result = True
        if initial:
            self._set_query_explain_flags("initial")
            self.log.info(self.ops_map["initial"])
            return self.async_run_multi_operations(buckets=buckets,
                                                   create_index=self.ops_map["initial"]["create_index"],
                                                   drop_index=self.ops_map["initial"]["drop_index"],
                                                   query=self.ops_map["initial"]["query_ops"],
                                                   query_with_explain=self.ops_map["initial"]["query_explain_ops"],
                                                   scan_consistency=scan_consistency,
                                                   scan_vectors=scan_vectors)
        if before:
            self._set_query_explain_flags("before")
            self.log.info(self.ops_map["before"])
            return self.async_run_multi_operations(buckets=buckets,
                                                   create_index=self.ops_map["before"]["create_index"],
                                                   drop_index=self.ops_map["before"]["drop_index"],
                                                   query=self.ops_map["before"]["query_ops"],
                                                   query_with_explain=self.ops_map["before"]["query_explain_ops"],
                                                   scan_consistency=scan_consistency,
                                                   scan_vectors=scan_vectors)
        if in_between:
            self._set_query_explain_flags("in_between")
            self.log.info(self.ops_map["initial"])
            return self.async_run_multi_operations(buckets=buckets,
                                                   create_index=self.ops_map["in_between"]["create_index"],
                                                   drop_index=self.ops_map["in_between"]["drop_index"],
                                                   query=self.ops_map["in_between"]["query_ops"],
                                                   query_with_explain=self.ops_map["in_between"]["query_explain_ops"],
                                                   scan_consistency=scan_consistency,
                                                   scan_vectors=scan_vectors)
        if after:
            self._set_query_explain_flags("after")
            self.log.info(self.ops_map["initial"])
            return self.async_run_multi_operations(buckets=buckets,
                                                   create_index=self.ops_map["after"]["create_index"],
                                                   drop_index=self.ops_map["after"]["drop_index"],
                                                   query=self.ops_map["after"]["query_ops"],
                                                   query_with_explain=self.ops_map["after"]["query_explain_ops"],
                                                   scan_consistency="request_plus",
                                                   scan_vectors=scan_vectors)

    def run_multi_operations(self, buckets=[], query_definitions=[], expected_results={},
                             create_index=False, drop_index=False, query_with_explain=False, query=False,
                             scan_consistency=None, scan_vectors=None):
        try:
            if create_index:
                self.multi_create_index(buckets, query_definitions)
            if query_with_explain:
                self.multi_query_using_index_with_explain(buckets, query_definitions)
            if query:
                self.multi_query_using_index(buckets, query_definitions,
                                             expected_results, scan_consistency=scan_consistency,
                                             scan_vectors=scan_vectors)
        except Exception as ex:
            self.log.info(ex)
            raise
        finally:
            if drop_index and not self.skip_cleanup:
                self.multi_drop_index(buckets, query_definitions)

    def async_run_multi_operations(self, buckets=None, query_definitions=None, expected_results=None,
                                   create_index=False, drop_index=False, query_with_explain=False, query=False,
                                   scan_consistency=None, scan_vectors=None):
        tasks = []
        if not query_definitions:
            query_definitions = self.query_definitions
        try:
            if create_index:
                tasks += self.async_multi_create_index(buckets, query_definitions)
            if query_with_explain:
                tasks += self.async_multi_query_using_index_with_explain(buckets, query_definitions)
            if query:
                tasks += self.async_multi_query_using_index(buckets, query_definitions, expected_results,
                                                            scan_consistency=scan_consistency,
                                                            scan_vectors=scan_vectors)
            if drop_index:
                tasks += self.async_multi_drop_index(self.buckets, query_definitions)
        except Exception as ex:
            self.log.info(ex)
            raise
        return tasks

    def async_run_operations(self, phase, buckets=None, query_definitions=None, expected_results=None,
                             scan_consistency=None, scan_vectors=None):
        if not buckets:
            buckets = self.buckets
        if not query_definitions:
            query_definitions = self.query_definitions
        if not scan_consistency:
            scan_consistency = self.scan_consistency
        tasks = []
        operation_map = self.generate_operation_map(phase)
        self.log.info("=== {0}: {1} ===".format(phase.upper(), operation_map))
        nodes_out = []
        if isinstance(self.nodes_out_dist, str):
            for service in self.nodes_out_dist.split("-"):
                nodes_out.append(service.split(":")[0])
        if operation_map:
            try:
                if "create_index" in operation_map:
                    if ("index" in nodes_out or "n1ql" in nodes_out) and phase == "in_between":
                        tasks = []
                    else:
                        tasks += self.async_multi_create_index(buckets, query_definitions)
                if "query_with_explain" in operation_map:
                    if "n1ql" in nodes_out and phase == "in_between":
                        tasks = []
                    else:
                        tasks += self.async_multi_query_using_index_with_explain(buckets, query_definitions)
                if "query" in operation_map:
                    if "n1ql" in nodes_out and phase == "in_between":
                        tasks = []
                    else:
                        tasks += self.async_multi_query_using_index(buckets, query_definitions, expected_results,
                                                                    scan_consistency=scan_consistency,
                                                                    scan_vectors=scan_vectors)
                if "drop_index" in operation_map:
                    pre_cc = False
                    index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)[0]
                    cb_version = RestConnection(index_node).get_nodes_version()
                    if '7.0' not in cb_version:
                        pre_cc = True
                    if "index" in nodes_out or "n1ql" in nodes_out:
                        if phase == "in_between":
                            tasks = []
                    else:
                        tasks += self.async_multi_drop_index(self.buckets, query_definitions, pre_cc=pre_cc)
            except Exception as ex:
                log.info(ex)
                raise
        return tasks

    def run_full_table_scan_using_rest(self, bucket, query_definition, verify_result=False):
        expected_result = []
        actual_result = []
        full_scan_query = f"SELECT * FROM {bucket.name}"
        if query_definition.index_where_clause:
            full_scan_query += f" WHERE {query_definition.index_where_clause}"
        self.gen_results.query = full_scan_query
        temp = self.gen_results.generate_expected_result(print_expected_result=False)
        for item in temp:
            expected_result.append(list(item.values()))
        if self.scan_consistency == "request_plus":
            body = {"stale": "False"}
        else:
            body = {"stale": "ok"}
        content = self.rest.full_table_scan_gsi_index_with_rest(self.index_id_map[bucket][query_definition], body)
        if verify_result:
            doc_id_list = []
            for item in content:
                if item["docid"] not in doc_id_list:
                    for doc in self.full_docs_list:
                        if doc["_id"] == item["docid"]:
                            actual_result.append([doc])
                            doc_id_list.append(item["docid"])
            diffs = DeepDiff(actual_result, expected_result, ignore_order=True)
            if diffs:
                self.assertTrue(False, diffs)

            #self.assertEqual(len(sorted(actual_result)), len(sorted(expected_result)),
            #                 "Actual Items {0} are not equal to expected Items {1}".
            #                 format(len(sorted(actual_result)), len(sorted(expected_result))))
            #msg = "The number of rows match but the results mismatch, please check"
            #if sorted(actual_result) != sorted(expected_result):
            #    raise Exception(msg)

    def run_lookup_gsi_index_with_rest(self, bucket, query_definition):
        pass

    def run_range_scan_with_rest(self, bucket, query_definition):
        pass

    def gen_scan_vector(self, use_percentage=1.0, use_random=False):
        servers = self.get_kv_nodes(servers=self.servers[:self.nodes_init])
        sequence_bucket_map = self.get_vbucket_seqnos(servers, self.buckets)
        scan_vectors = {}
        if use_percentage == 1.0:
            for bucket in self.buckets:
                scan_vector = []
                self.log.info("analyzing for bucket {0}".format(bucket.name))
                map = sequence_bucket_map[bucket.name]
                self.log.info(f"Map is {map}")
                for i in range(1024):
                    key = "vb_" + str(i)
                    if key not in map:
                        continue
                    value = [int(map[key]["abs_high_seqno"]), map[key]["uuid"]]
                    scan_vector.append(value)
                scan_vectors[bucket.name] = scan_vector
        else:
            for bucket in self.buckets:
                scan_vector = {}
                total = int(self.vbuckets * use_percentage)
                vbuckets_number_list = list(range(0, total))
                if use_random:
                    vbuckets_number_list = random.sample(range(0, self.vbuckets), total)
                self.log.info("analyzing for bucket {0}".format(bucket.name))
                map = sequence_bucket_map[bucket.name]
                for key in list(map.keys()):
                    vb = int(key.split("vb_")[1])
                    if vb in vbuckets_number_list:
                        value = [int(map[key]["abs_high_seqno"]), map[key]["uuid"]]
                        scan_vector[str(vb)] = value
                scan_vectors[bucket.name] = scan_vector
        self.log.info(f"scan_vectors: {scan_vectors}")
        return scan_vectors

    def check_missing_and_extra(self, actual, expected):
        missing = []
        extra = []
        for item in actual:
            if not (item in expected):
                extra.append(item)
        for item in expected:
            if not (item in actual):
                missing.append(item)
        return missing, extra

    def _verify_results(self, actual_result, expected_result, missing_count=1, extra_count=1):
        actual_result = self._gen_dict(actual_result)
        expected_result = self._gen_dict(expected_result)
        if len(actual_result) != len(expected_result):
            missing, extra = self.check_missing_and_extra(actual_result, expected_result)
            self.log.error("Missing items: %s.\n Extra items: %s" % (missing[:missing_count], extra[:extra_count]))
            self.fail("Results are incorrect.Actual num %s. Expected num: %s.\n" % (
                len(actual_result), len(expected_result)))
        if self.max_verify is not None:
            actual_result = actual_result[:self.max_verify]
            expected_result = expected_result[:self.max_verify]

        msg = "Results are incorrect.\n Actual first and last 100:  %s.\n ... \n %s" + \
              "Expected first and last 100: %s.\n  ... \n %s"
        self.assertTrue(actual_result == expected_result,
                        msg % (actual_result[:100], actual_result[-100:],
                               expected_result[:100], expected_result[-100:]))

    def verify_index_absence(self, query_definitions, buckets):
        server = self.get_nodes_from_services_map(service_type="n1ql")
        for bucket in buckets:
            for query_definition in query_definitions:
                check = self.n1ql_helper._is_index_in_list(bucket.name, query_definition.index_name, server=server)
                self.assertFalse(check, " {0} was not absent as expected".format(query_definition.index_name))

    def _gen_dict(self, result):
        result_set = []
        if result != None and len(result) > 0:
            for val in result:
                for key in list(val.keys()):
                    result_set.append(val[key])
        return result_set

    def _verify_index_map(self):
        if not self.verify_using_index_status:
            return
        index_map = self.get_index_map()
        index_bucket_map = self.n1ql_helper.gen_index_map(self.n1ql_node)
        msg = "difference in index map found, expected {0} \n actual {1}".format(index_bucket_map, index_map)
        self.assertTrue(len(list(index_map.keys())) == len(self.buckets),
                        "numer of buckets mismatch :: " + msg)
        for bucket in self.buckets:
            self.assertTrue((bucket.name in list(index_map.keys())),
                            " bucket name not present in index map {0}".format(index_map))
        for bucket_name in list(index_bucket_map.keys()):
            self.assertTrue(len(list(index_bucket_map[bucket_name].keys())) == len(list(index_map[bucket_name].keys())),
                            "number of indexes mismatch ::" + msg)
            for index_name in list(index_bucket_map[bucket_name].keys()):
                msg1 = "index_name {0} not found in {1}".format(index_name, list(index_map[bucket_name].keys()))
                self.assertTrue(index_name in list(index_map[bucket_name].keys()), msg1 + " :: " + msg)

    def _verify_primary_index_count(self):
        bucket_map = self.get_buckets_itemCount()
        for bucket, value in bucket_map.items():
            bucket_map[bucket] = value - self.stat.get_collection_item_count_cumulative(bucket, CbServer.system_scope,
                                                                                        CbServer.query_collection,
                                                                                        self.get_kv_nodes())
        count = 0
        while not self._verify_items_count() and count < 15:
            self.log.info("All Items Yet to be Indexed...")
            self.sleep(5)
            count += 1
        self.assertTrue(self._verify_items_count(), "All Items didn't get Indexed...")
        self.log.info("All the documents are indexed...")
        # self.sleep(10)
        index_bucket_map = self.n1ql_helper.get_index_count_using_primary_index(self.buckets, self.n1ql_node)
        self.log.info(bucket_map)
        self.log.info(index_bucket_map)
        for bucket_name in list(bucket_map.keys()):
            actual_item_count = index_bucket_map[bucket_name]
            expected_item_count = bucket_map[bucket_name]
            self.assertTrue(str(actual_item_count) == str(expected_item_count),
                            "Bucket {0}, mismatch in item count for index :{1} : expected {2} != actual {3} ".format
                            (bucket_name, "primary", expected_item_count, actual_item_count))

    def _verify_items_count(self):
        """
        Compares Items indexed count is sample
        as items in the bucket.
        """

        index_map = self.get_index_stats()
        self.log.info(index_map)
        self.log.info("************************")
        self.log.info(list(index_map.keys()))
        for key, value in index_map.items():
            if 'num_docs_pending' in key or 'num_docs_queued' in key:
                self.log.info(f"{key}:{value}")
                if value:
                    return False
        return True

    def _verify_items_count_collections(self, index_node):
        """
        Compares Items indexed count is sample
        as items in the bucket.
        """
        index_rest = RestConnection(index_node)
        index_map = index_rest.get_index_stats()
        for keyspace in list(index_map.keys()):
            self.log.info("Keyspace: {0}".format(keyspace))
            for index_name, index_val in index_map[keyspace].items():
                if index_val["index_state"] != 0:
                    self.log.info("Index: {0}".format(index_name))
                    self.log.info("number of docs pending: {0}".format(index_val["num_docs_pending"]))
                    self.log.info("number of docs queued: {0}".format(index_val["num_docs_queued"]))
                    if index_val["num_docs_pending"] or index_val["num_docs_queued"]:
                        return False
        return True

    def get_persistent_snapshot_count(self, index_node, index_name):
        """
        Returns the number of persistent snapshots for a MOI index for a specific node
        """
        index_rest = RestConnection(index_node)
        index_map = index_rest.get_index_stats()
        for keyspace in list(index_map.keys()):
            self.log.info("Keyspace: {0}".format(keyspace))
            for idx_name, idx_val in index_map[keyspace].items():
                if idx_name == index_name:
                    return idx_val["num_snapshots"]


    def _get_items_count_collections(self, index_node, keyspace, index_name):
        """
        Compares Items indexed count is sample
        as items in the bucket.
        """
        try:
            index_rest = RestConnection(index_node)
            index_map = index_rest.get_index_stats()
            item_count = index_map[keyspace][index_name]["items_count"]
        except Exception as e:
            self.log.info(e)
            item_count = -1
        return item_count

    def _get_index_map(self, index_node):
        """
        Compares Items indexed count is sample
        as items in the bucket.
        """
        try:
            index_rest = RestConnection(index_node)
            index_map = index_rest.get_index_stats()
        except Exception as e:
            self.log.info(e)
            index_map = None
        return index_map

    def verify_type_fields(self, num_hotels=0, num_airports=0, num_airlines=0, expected_failure=False):
        retries = 3
        query = "select * from `{0}` where type = {1} order by meta().id"
        hotel_query = query.format(self.bucket_name, "'hotel'")
        hotels_validated = False
        airlines_validated = False
        airports_validated = False
        for i in range(0, retries):
            hotel_results = self.n1ql_helper.run_cbq_query(query=hotel_query, server=self.n1ql_node)
            if hotel_results['metrics']['resultCount'] == num_hotels:
                hotels_validated = True
                break
            else:
                time.sleep(1)
        self.log.info("Actual results: {0}".format(str(hotel_results['metrics']['resultCount'])))
        self.assertTrue(hotels_validated)

        airline_query = query.format(self.bucket_name, "'airline'")
        for i in range(0, retries):
            airline_results = self.n1ql_helper.run_cbq_query(query=airline_query, server=self.n1ql_node)
            if airline_results['metrics']['resultCount'] == num_airlines:
                airlines_validated = True
                break
            else:
                time.sleep(1)
        self.log.info("Actual results: {0}".format(str(airline_results['metrics']['resultCount'])))
        self.assertTrue(airlines_validated)

        airport_query = query.format(self.bucket_name, "'airport'")
        for i in range(0, retries):
            airport_results = self.n1ql_helper.run_cbq_query(query=airport_query, server=self.n1ql_node)
            if airport_results['metrics']['resultCount'] == num_airports:
                airports_validated = True
                break
            else:
                time.sleep(1)
        self.log.info("Actual results: {0}".format(str(airport_results['metrics']['resultCount'])))
        self.assertTrue(airports_validated)

    def _verify_bucket_count_with_index_count(self, query_definitions=None, buckets=None):
        """
        :param bucket:
        :param index:
        :return:
        """
        count = 0
        if not query_definitions:
            query_definitions = self.query_definitions
        if not buckets:
            buckets = self.buckets
        while not self._verify_items_count() and count < 15:
            self.log.info("All Items Yet to be Indexed...")
            self.sleep(10)
            count += 1
        if not self._verify_items_count():
            raise Exception("All Items didn't get Indexed...")
        bucket_map = self.get_buckets_itemCount()
        for bucket in buckets:
            bucket_count = bucket_map[bucket.name] - self.stat.get_collection_item_count_cumulative(bucket,
                                                                                                    CbServer.system_scope,
                                                                                                    CbServer.query_collection,
                                                                                                    self.get_kv_nodes())
            for query in query_definitions:
                index_count = self.n1ql_helper.get_index_count_using_index(bucket,
                                                                           query.index_name, self.n1ql_node)
                self.assertTrue(int(index_count) == int(bucket_count),
                                "Bucket {0}, mismatch in item count for index :{1} : expected {2} != actual {3} ".format
                                (bucket.name, query.index_name, bucket_count, index_count))
        self.log.info("Items Indexed Verified with bucket count...")

    def verify_compression_stat(self, query_definitions):
        all_index_comp_stat_verified = False
        is_any_stat_negative = False
        indexer_nodes = self.get_nodes_from_services_map(service_type="index",
                                                         get_all_nodes=True)
        for node in indexer_nodes:
            indexer_rest = RestConnection(node)
            content = indexer_rest.get_index_storage_stats()
            for index in list(content.values()):
                for index_name, stats in index.items():
                    comp_stat_verified = False
                    is_stat_negative = False
                    for query in query_definitions:
                        if index_name == query.index_name:
                            self.log.info(f'num_rec_compressed for index {index_name} found to be '
                                          f'{stats["MainStore"]["num_rec_compressed"]} and num_rec_swapin found to be '
                                          f'{stats["MainStore"]["num_rec_swapin"]}')
                            if stats["MainStore"]["num_rec_compressed"] > 0:
                                comp_stat_verified = True
                            if stats["MainStore"]["num_rec_compressed"] < 0:
                                is_stat_negative = True
                    all_index_comp_stat_verified = all_index_comp_stat_verified or comp_stat_verified
                    is_any_stat_negative = is_any_stat_negative and is_stat_negative

            if is_any_stat_negative:
                all_index_comp_stat_verified = False
        return all_index_comp_stat_verified

    def wait_for_mutation_processing(self, index_nodes):
        count = 0
        all_nodes_mutation_processed = True
        for index_node in index_nodes:
            while not self._verify_items_count_collections(index_node) and count < 90:
                self.log.info("All Items Yet to be Indexed...")
                self.sleep(10)
                count += 1
            if not self._verify_items_count_collections(index_node):
                self.log.error("All Items didn't get Indexed...")
                mutation_processed = False
            else:
                self.log.info("All Items are indexed")
                mutation_processed = True

            all_nodes_mutation_processed = all_nodes_mutation_processed and mutation_processed
        return all_nodes_mutation_processed

    def check_if_shard_exists(self, shard_dir, index_node):
        data_dir = RestConnection(index_node).get_index_path()
        shell = RemoteMachineShellConnection(index_node)
        shard_abs_dirpath = f'{data_dir}/@2i/shards/{shard_dir}'
        return shell.check_directory_exists(shard_abs_dirpath)

    def check_if_index_recovered(self, index_list):
        indexes_not_recovered = []
        for index in index_list:
            recovered, index_count, collection_itemcount = self._verify_collection_count_with_index_count(index["query_def"])
            if not recovered:
                error_map = {"index_name": index["name"], "index_count": index_count, "bucket_count": collection_itemcount}
                indexes_not_recovered.append(error_map)
        if not indexes_not_recovered:
            self.log.info("All indexes recovered")

    def _verify_collection_count_with_index_count(self, query_def):
        recovered = False
        index_name = query_def.index_name
        keyspace = query_def.keyspace
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql")
        collection_itemcount = self.n1ql_helper.get_collection_itemCount(keyspace, n1ql_node)
        index_count = self.n1ql_helper.get_index_count_using_index_collection(keyspace, index_name, n1ql_node)
        if int(index_count) == int(collection_itemcount):
            recovered = True
            self.log.info(f'Collection item count : {collection_itemcount}, '
                          f'item count for index {index_name}: {index_count}')
        else:
            self.log.error(f'Collection item count : {collection_itemcount}, '
                           f'item count for index {index_name}: {index_count}')
        return recovered, index_count, collection_itemcount

    def _verify_index_count_less_than_collection(self, index_node, query_def):
        recovered = False
        index_name = query_def.index_name
        keyspace = query_def.keyspace
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql")
        collection_itemcount = self.n1ql_helper.get_collection_itemCount(keyspace, n1ql_node)

        index_count = self._get_items_count_collections(index_node, keyspace, index_name)
        if int(index_count) != -1 and int(index_count) < int(collection_itemcount):
            recovered = True
        elif index_count == -1 or not int(index_count):
            recovered = -1
        self.log.info(f'Collection item count : {collection_itemcount}, '
                      f'item count for index {index_name}: {index_count}')

        return recovered, index_count, collection_itemcount

    def check_index_recovered_snapshot(self, index_list, index_node, max_time=60):
        indexes_not_recovered = []
        stat_time = time.time()
        end_time = stat_time + max_time
        list_of_index = copy.deepcopy(index_list)
        while time.time() < end_time:
            if not list_of_index:
                break

            for index in list_of_index:
                snap_recovered, index_count, collection_itemcount = \
                    self._verify_index_count_less_than_collection(index_node, index["query_def"])
                if snap_recovered == -1:
                    break
                if not snap_recovered:
                    error_map = {"index_name": index["name"], "index_count": index_count, "bucket_count": collection_itemcount}
                    indexes_not_recovered.append(error_map)
                else:
                    list_of_index.remove(index)
        if indexes_not_recovered:
            self.log.info(f'Indexes {indexes_not_recovered} not recovered')
            return False
        else:
            return True

    def check_if_index_count_zero(self, index_list, index_nodes):
        index_map = None
        index_item_count_map = {}
        for index_node in index_nodes:
            index_map = self._get_index_map(index_node)
            for index in index_list:
                index_count = index_map[index["query_def"].keyspace][index["query_def"].index_name]["items_count"]
                self.log.info("Index count on index {0} : {1}".format(index["query_def"].index_name, index_count))
                if index["query_def"].index_name not in index_item_count_map:
                    index_item_count_map[index["query_def"].index_name] = index_count
                else:
                    index_item_count_map[index["query_def"].index_name] += index_count

        for index in index_item_count_map:
            if index_item_count_map[index] != 0:
                return False
        return True

    def _kill_all_processes_index(self, server):
        shell = RemoteMachineShellConnection(server)
        if shell.extract_remote_info().type.lower() == 'windows':
            shell.terminate_process(process_name="indexer")  # pkill absent in Cygwin
        else:
            shell.execute_command("pkill indexer")

    def _kill_projector_process(self, server):
        shell = RemoteMachineShellConnection(server)
        shell.execute_command("pkill projector")

    def kill_loader_process(self):
        self.log.info("killing java doc loader process")
        os.system(f'pgrep -f .*{self.key_prefix}*')
        os.system(f'pkill -f .*{self.key_prefix}*')

    def kill_pillow_fight(self):
        self.log.info("killing java doc loader process")
        os.system(f'pkill cbc-pillowfight')

    def _kill_all_processes_index_with_sleep(self, server, sleep_time, timeout=1200):
        self.log.info(threading.currentThread().getName() + " Started")
        endtime = time.time() + timeout
        while self.kill_index and time.time() < endtime:
            shell = RemoteMachineShellConnection(server)
            shell.execute_command("pkill indexer")
            self.sleep(sleep_time)
        self.log.info(threading.currentThread().getName() + " Completed")

    def _check_all_bucket_items_indexed(self, query_definitions=None, buckets=None):
        """
        :param bucket:
        :param index:
        :return:
        """
        count = 0
        while not self._verify_items_count() and count < 15:
            self.log.info("All Items Yet to be Indexed...")
            self.sleep(10)
            count += 1
        self.assertTrue(self._verify_items_count(), "All Items didn't get Indexed...")

    def _create_operation_map(self):
        map_initial = {"create_index": False, "query_ops": False, "query_explain_ops": False, "drop_index": False}
        map_before = {"create_index": False, "query_ops": False, "query_explain_ops": False, "drop_index": False}
        map_in_between = {"create_index": False, "query_ops": False, "query_explain_ops": False, "drop_index": False}
        map_after = {"create_index": False, "query_ops": False, "query_explain_ops": False, "drop_index": False}
        initial = self.input.param("initial", "")
        for op_type in initial.split(":"):
            if op_type != '':
                map_initial[op_type] = True
        before = self.input.param("before", "")
        for op_type in before.split(":"):
            if op_type != '':
                map_before[op_type] = True
        in_between = self.input.param("in_between", "")
        for op_type in in_between.split(":"):
            if op_type != '':
                map_in_between[op_type] = True
        after = self.input.param("after", "")
        for op_type in after.split(":"):
            if op_type != '':
                map_after[op_type] = True
        return {"initial": map_initial, "before": map_before, "in_between": map_in_between, "after": map_after}

    def generate_operation_map(self, phase):
        operation_map = []
        self.verify_query_result = False
        self.verify_explain_result = False
        ops = self.input.param(phase, "")
        for type in ops.split("-"):
            for op_type in type.split(":"):
                if "verify_query_result" in op_type:
                    self.verify_query_result = True
                    continue
                if "verify_explain_result" in op_type:
                    self.verify_explain_result = True
                    continue
                if op_type != '':
                    operation_map.append(op_type)
        return operation_map

    def _query_explain_in_async(self):
        tasks = self.async_run_multi_operations(buckets=self.buckets,
                                                query_definitions=self.query_definitions,
                                                create_index=False, drop_index=False,
                                                query_with_explain=self.run_query_with_explain,
                                                query=False, scan_consistency=self.scan_consistency)
        for task in tasks:
            task.result()
        tasks = self.async_run_multi_operations(buckets=self.buckets,
                                                query_definitions=self.query_definitions,
                                                create_index=False, drop_index=False,
                                                query_with_explain=False, query=self.run_query,
                                                scan_consistency=self.scan_consistency)
        for task in tasks:
            task.result()

    def _set_query_explain_flags(self, phase):
        if ("query_ops" in list(self.ops_map[phase].keys())) and self.ops_map[phase]["query_ops"]:
            self.ops_map[phase]["query_explain_ops"] = True
        if ("do_not_verify_query_result" in list(self.ops_map[phase].keys())) and self.ops_map[phase][
            "do_not_verify_query_result"]:
            self.verify_query_result = False
            self.ops_map[phase]["query_explain_ops"] = False
        if ("do_not_verify_explain_result" in list(self.ops_map[phase].keys())) and self.ops_map[phase][
            "do_not_verify_explain_result"]:
            self.verify_explain_result = False
            self.ops_map[phase]["query_explain_ops"] = False
        self.log.info(self.ops_map)

    def fail_if_no_buckets(self):
        buckets = False
        for a_bucket in self.buckets:
            buckets = True
        if not buckets:
            self.fail('FAIL: This test requires buckets')

    def _ensure_nft_installed(self, node):
        """Check if nft is installed on the node, and install it if not."""
        shell = RemoteMachineShellConnection(node)
        # Check if nft is installed
        output, error = shell.execute_command("which nft")
        if not output or not output[0].strip():
            self.log.info(f"nft not found on {node.ip}, installing nftables...")
            shell.execute_command("apt-get update")
            shell.execute_command("apt-get install -y nftables")
            # Verify installation
            output, error = shell.execute_command("which nft")
            if output and output[0].strip():
                self.log.info(f"nft successfully installed on {node.ip}")
            else:
                self.log.error(f"Failed to install nft on {node.ip}")
        else:
            self.log.info(f"nft is already installed on {node.ip}")

    def block_incoming_network_from_node(self, node1, node2):
        self._ensure_nft_installed(node1)
        shell = RemoteMachineShellConnection(node1)
        shell.execute_command("nft add table ip filter")
        shell.execute_command("nft add chain ip filter INPUT '{ type filter hook input priority 0; }'")
        self.log.info("Adding {0} into iptables rules on {1}".format(
            node1.ip, node2.ip))
        command = f"nft 'add rule ip filter INPUT ip saddr {node2.ip} counter reject'"
        shell.execute_command(command)

    def resume_blocked_incoming_network_from_node(self, node1, node2):
        shell = RemoteMachineShellConnection(node1)
        shell.execute_command("nft add table ip filter")
        shell.execute_command("nft add chain ip filter INPUT '{ type filter hook input priority 0; }'")
        self.log.info(f"Removing iptables rules on {node1.ip} for {node2.ip}")
        command = "nft flush ruleset"
        shell.execute_command(command)

    def block_outgoing_network_from_node(self, node1, node2):
        shell = RemoteMachineShellConnection(node1)
        shell.execute_command("nft add table ip filter")
        shell.execute_command("nft add chain ip filter INPUT '{ type filter hook input priority 0; }'")
        self.log.info("Adding {0} into iptables rules on {1}".format(
            node1.ip, node2.ip))
        command = f"nft 'add rule ip filter OUTPUT ip saddr {node2.ip} counter reject'"
        shell.execute_command(command)

    def unblock_indexer_port(self, node, port=9104):
        shell = RemoteMachineShellConnection(node)
        self.log.info(f"Unblocking port 9104 on {node}")
        try:
            shell.execute_command(f"iptables -D INPUT -p tcp --destination-port {port} -j DROP")
        except:
            pass
        try:
            shell.execute_command(f"iptables -D OUTPUT -p tcp --destination-port {port} -j DROP")
        except:
            pass
        try:
            shell.execute_command(f"iptables -S")
        except:
            pass

    def block_indexer_port(self, node, port=9104):
        shell = RemoteMachineShellConnection(node)
        self.log.info(f"Unblocking port 9104 on {node}")
        shell.execute_command(f"iptables -A INPUT -p tcp --destination-port {port} -j DROP")
        shell.execute_command(f"iptables -A OUTPUT -p tcp --destination-port {port} -j DROP")
        shell.execute_command(f"iptables -S")

    def set_indexer_logLevel(self, loglevel="info"):
        """
        :param loglevel:
        Possible Values
            -- info
            -- debug
            -- warn
            -- verbose
            -- Silent
            -- Fatal
            -- Error
            -- Timing
            -- Trace
        """
        self.log.info("Setting indexer log level to {0}".format(loglevel))
        server = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(server)
        status = rest.set_indexer_params("logLevel", loglevel)

    def wait_until_cluster_is_healthy(self):
        master_node = self.master
        if self.targetMaster:
            if len(self.servers) > 1:
                master_node = self.servers[1]
        rest = RestConnection(master_node)
        is_cluster_healthy = False
        count = 0
        while not is_cluster_healthy and count < 10:
            count += 1
            cluster_nodes = rest.node_statuses()
            for node in cluster_nodes:
                if node.status != "healthy":
                    is_cluster_healthy = False
                    log.info("Node {0} is in {1} state...".format(node.ip,
                                                                  node.status))
                    self.sleep(5)
                    break
                else:
                    is_cluster_healthy = True
        return is_cluster_healthy

    def get_server_indexes_count(self, index_nodes):
        server_index_count = {}
        for server in index_nodes:
            rest = RestConnection(server)
            server_index_count.update(rest.get_indexes_count())

        return server_index_count

    def compute_cluster_avg_rr_index(self):
        index_rr_percentages = []
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for node in index_nodes:
            rest = RestConnection(node)
            all_stats = rest.get_all_index_stats()
            index_rr_percentages.append(all_stats['avg_resident_percent'])
            self.log.info(f"Index avg_resident_ratio for node {node.ip} is {all_stats['avg_resident_percent']}")
        avg_avg_rr = sum(index_rr_percentages) / len(index_rr_percentages)
        return avg_avg_rr

    def dataload_till_rr(self, namespaces, rr=100, json_template='Hotel', batch_size=10000, timeout=1800):
        """
        Run this method only when no Index scans are being served, otherwise reaching to desired rr won't be possible
        """
        start_time = time.time()
        while self.compute_cluster_avg_rr_index() > rr:
            for namespace in namespaces:
                _, keyspace = namespace.split(':')
                bucket, scope, collection = keyspace.split('.')
                key_prefix = ''.join(random.choices(ascii_letters + digits, k=10))
                gen_create = SDKDataLoader(num_ops=100000, percent_create=100, key_prefix=key_prefix,
                                           percent_update=0, percent_delete=0, scope=scope,
                                           collection=collection, json_template=json_template,
                                           output=True, username=self.username, password=self.password)
                if self.use_magma_loader:
                    task = self.cluster.async_load_gen_docs(self.master, bucket=bucket,
                                                            generator=gen_create, pause_secs=1,
                                                            timeout_secs=300, use_magma_loader=True)
                    task.result()
                else:
                    tasks = self.data_ops_javasdk_loader_in_batches(sdk_data_loader=self.gen_create,
                                                                    batch_size=batch_size, dataset=json_template)
                    for task in tasks:
                        task.result()
            if time.time() - start_time < timeout:
                self.sleep(30, "Giving some time to Resident Ratio to settle down")
            else:
                self.log.info(f"Can't reach desired Resident Ratio in {timeout} secs.")

    def index_creation_till_rr(self, rr=100, timeout=1800):
        start_time = time.time()
        characters = string.ascii_letters + string.digits
        while self.compute_cluster_avg_rr_index() > rr:
            for namespace in self.namespaces:
                random_sequence = ''.join(random.choices(characters, k=5))
                definitions = self.gsi_util_obj.get_index_definition_list(dataset=self.json_template,
                                                                          prefix='test_' + random_sequence,
                                                                          similarity=self.similarity, train_list=None,
                                                                          scan_nprobes=self.scan_nprobes,
                                                                          array_indexes=False,
                                                                          limit=self.scan_limit,
                                                                          quantization_algo_color_vector=self.quantization_algo_color_vector,
                                                                          quantization_algo_description_vector=self.quantization_algo_description_vector,
                                                                          description_dimension=self.dimension)
                create_queries = self.gsi_util_obj.get_create_index_list(definition_list=definitions,
                                                                         namespace=namespace,
                                                                         num_replica=self.num_index_replica,
                                                                         train_list_wait=self.train_list_wait)

            for query in create_queries:
                if self.compute_cluster_avg_rr_index() > rr:
                    self.run_cbq_query(query)
                else:
                    break
                self.wait_until_indexes_online()
                if time.time() - start_time < timeout:
                    self.sleep(60, "Giving some time to Resident Ratio to settle down")
                else:
                    self.log.info(f"Can't reach desired Resident Ratio in {timeout} secs.")


    def wait_until_indexes_online(self, timeout=7200, defer_build=False, check_paused_index=False, schedule_index=False,
                                  raise_on_timeout=True):
        rest = RestConnection(self.master)
        init_time = time.time()
        check = False
        timed_out = False
        while not check:
            index_status = rest.get_index_status()
            next_time = time.time()
            if index_status == {}:
                self.log.error("No indexes are present, this check does not apply!")
                break
            else:
                for index_info in index_status.values():
                    for index_state in index_info.values():
                        if defer_build:
                            if index_state["status"] == "Ready" or index_state["status"] == "Created":
                                check = True
                            else:
                                check = False
                                time.sleep(10)
                                break
                        elif check_paused_index:
                            if index_state["status"] == "Paused" or index_state["status"] == "Ready":
                                check = True
                            else:
                                check = False
                                time.sleep(10)
                                break
                        elif schedule_index:
                            if index_state["status"] == "Ready" or index_state["status"] == "Scheduled for Creation":
                                check = True
                            else:
                                check = False
                                time.sleep(10)
                                break
                        else:
                            if index_state["status"] == "Ready":
                                check = True
                            else:
                                check = False
                                time.sleep(10)
                                break
                    if next_time - init_time > timeout:
                        timed_out = True
                        check = next_time - init_time > timeout
        if timed_out:
            self.log.info(f"Indexes are not online after {timeout} seconds")
            self.log.info(f"Index status: {index_status}")
            check = False
            # Most callers ignore the return value, so a False on timeout is
            # silently swallowed and the caller moves on. When a caller invokes
            # this once per index in a loop (e.g. post_upgrade_validate_vector_index
            # alters replicas + waits for each index definition), a permanently
            # stuck build makes every iteration burn the full timeout, so the test
            # grinds on until the Jenkins wall-clock aborts the whole job. Raise so
            # the first timeout fails the test instead.
            if raise_on_timeout:
                raise Exception(f"Indexes did not come online within {timeout} seconds. "
                                f"Last index status: {index_status}")
        return check

    def check_if_indexes_in_dgm(self):
        def check_if_indexes_in_dgm_node(node, indexes_in_dgm):
            indexer_rest = RestConnection(node)
            node_in_dgm = False
            content = indexer_rest.get_index_storage_stats()
            try:
                tot_indexes = len(list(content.values())[0].values())
                index_in_dgm = 0
                for index in list(content.values()):
                    for key, stats in index.items():
                        stats = dict(stats)
                        rr = stats["MainStore"]["resident_ratio"]
                        if rr != 0 and rr < 1.00:
                            index_in_dgm += 1
                            if f'{node}_{index_in_dgm}' not in indexes_in_dgm:
                                indexes_in_dgm.append(f'{node}_{index_in_dgm}')
                                self.log.info("Index : {} , resident_ratio : {}".format(key, rr))
                if index_in_dgm > (tot_indexes/3):
                    node_in_dgm = True
            except IndexError as e:
                node_in_dgm = True
            return node_in_dgm

        indexes_in_dgm = []
        all_nodes_in_dgm = False
        endtime = time.time() + self.dgm_check_timeout
        while not all_nodes_in_dgm and time.time() < endtime:
            all_nodes_in_dgm = True
            for node in self.index_nodes:
                all_nodes_in_dgm = all_nodes_in_dgm and check_if_indexes_in_dgm_node(node, indexes_in_dgm)

        return all_nodes_in_dgm

    def check_if_index_created(self, index, defer_build=False):
        index_created = False
        status = None
        rest = RestConnection(self.master)
        index_status = rest.get_index_status()
        for index_info in index_status.values():
            for k, v in index_info.items():
                if k == index:
                    status = v["status"]
                    if status == "Ready" or status == "Building" or (defer_build and status == "Created"):
                        index_created = True

        return index_created, status

    def get_indexes_not_online(self):
        rest = RestConnection(self.master)
        index_list = []
        index_status = rest.get_index_status()
        for index_info in index_status.values():
            for k, v in index_info.items():
                if v["status"] != "Ready":
                    index_list.append(k)
        return index_list

    def wait_until_specific_index_online(self, index_name='', timeout=600, defer_build=False):
        rest = RestConnection(self.master)
        init_time = time.time()
        check = False
        timed_out = False
        while not check:
            index_status = rest.get_index_status()
            next_time = init_time
            for index_info in list(index_status.values()):
                for idx_name in list(index_info.keys()):
                    if idx_name == index_name:
                        for index_state in list(index_info.values()):
                            if defer_build:
                                if index_state["status"] == "Created":
                                    check = True
                                else:
                                    check = False
                                    time.sleep(1)
                                    next_time = time.time()
                                    break
                            else:
                                if index_state["status"] == "Ready":
                                    check = True
                                else:
                                    check = False
                                    time.sleep(1)
                                    next_time = time.time()
                                    break
            if next_time - init_time > timeout:
                timed_out = True
                check = next_time - init_time > timeout
        if timed_out:
            check = False
        return check

    def verify_index_in_index_map(self, index_name='', timeout=600):
        rest = RestConnection(self.master)
        init_time = time.time()
        check = False
        seen = False
        next_time = init_time
        timed_out = False
        while not check and not timed_out:
            index_status = rest.get_index_status()
            log.info(index_status)
            for index_info in list(index_status.values()):
                if seen:
                    break
                for idx_name in list(index_info.keys()):
                    if idx_name == index_name:
                        seen = True
                        break
                    else:
                        check = False
                        time.sleep(1)
                        next_time = time.time()
            if seen:
                check = True
            if next_time - init_time > timeout:
                timed_out = True
                check = False
        return check

    def get_dgm_for_plasma(self, indexer_nodes=None, memory_quota=256):
        """
        Internal Method to create OOM scenario
        :return:
        """

        def validate_disk_writes(indexer_nodes=None):
            if not indexer_nodes:
                indexer_nodes = self.get_nodes_from_services_map(
                    service_type="index", get_all_nodes=True)
            for node in indexer_nodes:
                indexer_rest = RestConnection(node)
                content = indexer_rest.get_index_storage_stats()
                self.log.info(f"content is {content}")
                for index in list(content.values()):
                    for stats in list(index.values()):
                        self.log.info(f"stats is {stats}")
                        if stats["MainStore"]["resident_ratio"] >= 0.80:
                            return False
            return True

        def kv_mutations(self, docs=1):
            if not docs:
                docs = self.docs_per_day
            gens_load = self.generate_docs(docs)
            self.full_docs_list = self.generate_full_docs_list(gens_load)
            self.gen_results = TuqGenerators(self.log, self.full_docs_list)
            self.load(gens_load, buckets=self.buckets, flag=self.item_flag,
                      verify_data=False, batch_size=self.batch_size)

        if self.gsi_type != "plasma":
            return
        if not self.plasma_dgm:
            return
        log.info("Trying to get all indexes in DGM...")
        log.info("Setting indexer memory quota to {0} MB...".format(memory_quota))
        node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(node)
        rest.set_service_memoryQuota(service='indexMemoryQuota', memoryQuota=memory_quota)
        cnt = 0
        docs = 50 + self.docs_per_day
        while cnt < 100:
            if validate_disk_writes(indexer_nodes):
                log.info("========== DGM is achieved ==========")
                return True
            kv_mutations(self, docs)
            self.sleep(30)
            cnt += 1
            docs += 20
        return False

    def reboot_node(self, node):
        self.log.info("Rebooting node '{0}'....".format(node.ip))
        shell = RemoteMachineShellConnection(node)
        if shell.extract_remote_info().type.lower() == 'windows':
            o, r = shell.execute_command("shutdown -r -f -t 0")
        elif shell.extract_remote_info().type.lower() == 'linux':
            o, r = shell.execute_command("reboot")
        shell.log_command_output(o, r)
        shell.disconnect()
        # wait for restart and warmup on all node
        self.sleep(self.wait_timeout * 3)
        # disable firewall on these nodes
        self.stop_firewall_on_node(node)
        # wait till node is ready after warmup
        ClusterOperationHelper.wait_for_ns_servers_or_assert([node], self,
                                                             wait_if_warmup=True)

    def prepare_tenants(self, data_load=True, index_creations=True, query_node=None, json_template=None,
                        bucket_prefix='test_bucket_', bucket_num_offset=0, num_buckets=None, defer_build_mix=False, random_bucket_name=None):
        if not json_template:
            json_template = self.json_template
        if not num_buckets:
            num_buckets = self.num_of_tenants
        for i in range(num_buckets):
            self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                            replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                            enable_replica_index=self.enable_replica_index,
                                                            eviction_policy=self.eviction_policy, lww=self.lww)
            if random_bucket_name:
                bucket_name = f"{bucket_prefix}{bucket_num_offset + i}" + "".join(
                    random.choices(string.ascii_lowercase + string.digits, k=5))
            else:
                bucket_name = f"{bucket_prefix}{bucket_num_offset + i}"
            self.cluster.create_standard_bucket(name=bucket_name, port=11222, bucket_params=self.bucket_params)
            self.sleep(10)
            self.collection_rest.create_scope_collection_count(scope_num=self.num_scopes,
                                                               collection_num=self.num_collections,
                                                               scope_prefix=self.scope_prefix,
                                                               collection_prefix=self.collection_prefix,
                                                               bucket=bucket_name)
        self.buckets = self.rest.get_buckets()
        scopes = [f'{self.scope_prefix}_{num + 1}' for num in range(self.num_scopes)]
        collections = [f'{self.collection_prefix}_{num + 1}' for num in range(self.num_collections)]
        for bucket in self.buckets:
            for scope in scopes:
                for collection in collections:
                    namespace = f'default:{bucket}.{scope}.{collection}'
                    if namespace not in self.namespaces:
                        self.namespaces.append(namespace)

        if data_load:
            self.load_data_on_all_tenants(scopes=scopes, collections=collections, json_template=json_template)

        if index_creations:
            try:
                if self.gsi_util_obj:
                    pass
            except AttributeError as err:
                from serverless.gsi_utils import GSIUtils
                self.gsi_util_obj = GSIUtils(self.run_cbq_query)
            if query_node:
                self.query_node = query_node
            self.gsi_util_obj.index_operations_during_phases(namespaces=self.namespaces, dataset=json_template,
                                                             query_node=self.query_node, capella_run=False,
                                                             num_of_batches=self.index_batch_weight,
                                                             defer_build_mix=defer_build_mix)
            self.wait_until_indexes_online(defer_build=defer_build_mix)

    def get_persisted_stats(self, index_node=None):
        persisted_stats_list = ['last_known_scan_time',
                                # 'avg_scan_rate',
                                # 'num_rows_scanned',
                                # 'num_rollbacks',
                                # 'num_rollbacks_to_zero'
                                ]
        if index_node is None:
            index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)[0]
        self.index_rest = RestConnection(index_node)
        stats = self.index_rest.get_all_index_stats()
        result = {}
        for stat, value in stats.items():
            if '_system:_query' in stat:
                continue
            for persisted_stat in persisted_stats_list:
                if f':{persisted_stat}' in stat:
                    result[stat] = value
        return result

    def get_rebalance_related_stats(self, index_node=None):
        reblance_related_stats = ['items_count',
                                  'key_size_distribution',
                                  'raw_data_size',
                                  'backstore_raw_data_size',
                                  'arrkey_size_distribution']
        if index_node is None:
            index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)[0]
        self.index_rest = RestConnection(index_node)
        stats = self.index_rest.get_all_index_stats()
        result = {}
        for stat, value in stats.items():
            if '_system:_query' in stat:
                continue
            for reb_stat in reblance_related_stats:
                if f':{reb_stat}' in stat:
                    result[stat] = value
        return result

    def create_S3_config(self):
        COUCHBASE_AWS_HOME = '/home/couchbase/.aws'
        aws_cred_file = ('[default]\n'
                         f'aws_access_key_id={self.aws_access_key_id}\n'
                         f'aws_secret_access_key={self.aws_secret_access_key}')
        aws_conf_file = ('[default]\n'
                         f'region={self.region}\n'
                         'output=json')
        for node in self.servers:
            shell = RemoteMachineShellConnection(node)
            shell.execute_command(f"rm -rf {COUCHBASE_AWS_HOME}")
            shell.execute_command(f"mkdir -p {COUCHBASE_AWS_HOME}")

            shell.create_file(remote_path=f'{COUCHBASE_AWS_HOME}/credentials', file_data=aws_cred_file)
            shell.create_file(remote_path=f'{COUCHBASE_AWS_HOME}/config', file_data=aws_conf_file)

            # adding validation that the file is created and content is available.
            self.log.info("Printing content of .aws directory")
            self.log.info(shell.execute_command(f"ls -l {COUCHBASE_AWS_HOME}"))
            self.log.info("Printing content of config file")
            self.log.info(shell.execute_command(f"cat {COUCHBASE_AWS_HOME}/config"))
            self.log.info("Printing content of credentials file")
            self.log.info(shell.execute_command(f"cat {COUCHBASE_AWS_HOME}/credentials"))

        if self.storage_prefix is None:
            self.storage_prefix = 'indexing_' + ''.join(random.choices(string.ascii_lowercase + string.digits, k=5))
            # checking if folder exist and deleting it
            result = self.s3_utils_obj.check_s3_folder_exist(folder=self.storage_prefix)
            if result:
                self.s3_utils_obj.delete_s3_folder(folder=self.storage_prefix)
        # create a folder in S3 bucket
        self.s3_utils_obj.create_s3_folder(folder=self.storage_prefix)

        fast_rebalance_config = {"indexer.settings.rebalance.blob_storage_bucket": self.s3_bucket,
                                 "indexer.settings.rebalance.blob_storage_prefix": self.storage_prefix,
                                 "indexer.settings.rebalance.blob_storage_scheme": "s3"}
        self.index_rest.set_index_settings(fast_rebalance_config)

    def load_data_on_all_tenants(self, scopes, collections, json_template=None, batch_size=10000, num_docs=None,
                                 percent_create=100, percent_update=0, percent_delete=0, key_prefix='doc_',
                                 output=False, start=0):
        if not json_template:
            json_template = self.json_template
        if not num_docs:
            num_docs = self.num_of_docs_per_collection
        tasks = []
        for bucket in self.buckets:
            for s_item in scopes:
                for c_item in collections:
                    if self.use_magma_loader:
                        gen_create = SDKDataLoader(num_ops=num_docs, percent_create=percent_create,
                                                   key_prefix=key_prefix, doc_size=1000, workers=10, ops_rate=10000,
                                                   percent_update=percent_update, percent_delete=percent_delete,
                                                   scope=s_item, collection=c_item, json_template=json_template,
                                                   output=output, start_seq_num=start)
                        tasks.append(self.cluster.async_load_gen_docs(self.master, bucket, gen_create,
                                                                      pause_secs=1, timeout_secs=300,
                                                                      dataset=json_template))

                    else:
                        if self.json_template == 'Magma':
                            self.fail("Magma dataset doesn't work with java_sdk_client. Use use_magma_loader=true")
                        tasks = []
                        for batch_start in range(0, num_docs, batch_size):
                            batch_end = batch_start + batch_size
                            if batch_end >= num_docs:
                                batch_end = num_docs
                            batch_ops = batch_end - batch_start
                            gen_create = SDKDataLoader(num_ops=batch_ops, percent_create=percent_create,
                                                       key_prefix=key_prefix, doc_size=1000,
                                                       percent_update=percent_update, percent_delete=percent_delete,
                                                       scope=s_item, collection=c_item, json_template=json_template,
                                                       output=output, start_seq_num=batch_start, password=self.password)
                            tasks.append(self.cluster.async_load_gen_docs(self.master, bucket, gen_create,
                                                                          pause_secs=1, timeout_secs=300,
                                                                          dataset=json_template))
                    namespace = f'default:{bucket}.{s_item}.{c_item}'
                    if namespace not in self.namespaces:
                        self.namespaces.append(namespace)
        for task in tasks:
            task.result()

    def load_docs_via_magma_server(self, server, bucket, gen):
        url = f'http://{self.magma_flask_host}:{self.magma_flask_port}/run'
        params = {
            'ip' : f'{server.ip}',
            'user' : f'{gen.username}',
            'password' : f'{gen.password}',
            'bucket' : f'{bucket}',
            'create_s' : f'{gen.create_start}',
            'create_e' : f'{gen.create_end}',
            'update_s' : f'{gen.update_start}',
            'update_e' : f'{gen.update_end}',
            'mutate' : f'{gen.mutate}',
            'dim' : f'{gen.dim}',
            'cr' : f'{gen.percent_create}',
            'up' : f'{gen.percent_update}',
            'rd' : f'{gen.percent_delete}',
            'docSize' : f'{gen.doc_size}',
            'keyPrefix' : f'{gen.key_prefix}',
            'scope' : f'{gen.scope}',
            'collection' : f'{gen.collection}',
            'valueType' : f'{gen.json_template}',
            'ops' : f'{gen.ops_rate}',
            'workers' : f'{gen.workers}',
            'timeout' : f'{gen.timeout}',
            'debug' : f'{gen.get_sdk_logs}'
        }

        self.log.info(f"magma server params {params}")
        response = requests.post(url, data=params)
        self.log.info(f"Response from magma server is {response.content}")
        if response.status_code != 200:
            raise Exception(f'exception is {response.content}')
        else:
            self.log.info(f'Doc loading is sucessful on bucket {bucket}, scope {gen.scope}, collection {gen.collection}')

    def prepare_collection_for_indexing(self, num_scopes=1, num_collections=1, num_of_docs_per_collection=1000,
                                        indexes_before_load=False, json_template="Person", batch_size=10**4,
                                        bucket_name=None, key_prefix='doc_', load_default_coll=False, base64=False,
                                        model="sentence-transformers/all-MiniLM-L6-v2"):
        if not bucket_name:
            bucket_name = self.test_bucket
        pre_load_idx_pri = None
        pre_load_idx_gsi = None
        self.collection_rest.create_scope_collection_count(scope_num=num_scopes, collection_num=num_collections,
                                                           scope_prefix=self.scope_prefix,
                                                           collection_prefix=self.collection_prefix,
                                                           bucket=bucket_name)
        scopes = [f'{self.scope_prefix}_{scope_num + 1}' for scope_num in range(num_scopes)]
        self.sleep(10, "Allowing time after collection creation")
        if load_default_coll:
            scopes.append("_default")
        if num_of_docs_per_collection > 0:
            for s_item in scopes:
                if load_default_coll and s_item == '_default':
                    collections = ['_default']
                else:
                    collections = [f'{self.collection_prefix}_{coll_num + 1}' for coll_num in range(num_collections)]
                for c_item in collections:
                    self.namespaces.append(f'default:{bucket_name}.{s_item}.{c_item}')
                    if indexes_before_load:
                        pre_load_idx_pri = QueryDefinition(index_name='pre_load_idx_pri')
                        pre_load_idx_gsi = QueryDefinition(index_name='pre_load_idx_gsi', index_fields=['firstName'])
                        query = pre_load_idx_pri.generate_primary_index_create_query(namespace=self.namespaces[0])
                        self.run_cbq_query(query=query)
                        query = pre_load_idx_gsi.generate_index_create_query(namespace=self.namespaces[0])
                        self.run_cbq_query(query=query)

                    self.gen_create = SDKDataLoader(num_ops=num_of_docs_per_collection, percent_create=100,
                                                    percent_update=0, percent_delete=0, scope=s_item,
                                                    collection=c_item, json_template=json_template,
                                                    output=True, username=self.username, password=self.password,
                                                    key_prefix=key_prefix, base64=base64, model=model)
                    if self.use_magma_loader:
                        task = self.cluster.async_load_gen_docs(self.master, bucket=bucket_name,
                                                                generator=self.gen_create,
                                                                use_magma_loader=True)
                        task.result()
                    else:
                        tasks = self.data_ops_javasdk_loader_in_batches(sdk_data_loader=self.gen_create,
                                                                        batch_size=batch_size, dataset=json_template)
                        for task in tasks:
                            task.result()
                    if self.dgm_run:
                        self._load_doc_data_all_buckets(gen_load=self.gen_create)
        return pre_load_idx_pri, pre_load_idx_gsi

    def delete_bucket_scope_collection(self, delete_item, server, bucket, scope='test_scope_1',
                                       collection='test_collection_1', timeout=None):
        if not server:
            server = self.servers[0]
        if not bucket:
            bucket = self.test_bucket
        if not delete_item:
            delete_item = self.item_to_delete
        if delete_item == 'bucket':
            self.log.info(f"Deleting bucket: {bucket}")
            return self.cluster.bucket_delete(server=server, bucket=bucket, timeout=timeout)
        elif delete_item == 'scope':
            self.log.info(f"Deleting Scope: {scope}")
            return self.collection_rest.delete_scope(bucket=bucket, scope=scope)
        elif delete_item == 'collection':
            self.log.info(f"Deleting Collection: {collection}")
            return self.collection_rest.delete_collection(bucket=bucket, scope=scope, collection=collection)

    def get_indexer_mem_quota(self, indexer_node=None):
        """
        Get Indexer memory Quota
        :param indexer_node:
        """
        if not indexer_node:
            indexer_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(indexer_node)
        content = rest.cluster_status()
        return int(content['indexMemoryQuota'])

    def item_count_related_validations(self):
        self.wait_until_indexes_online()
        self.sleep(10)
        self.validate_no_pending_mutations()
        self.sleep(120)
        self.compare_item_counts_between_kv_and_gsi()
        self.backstore_mainstore_check()
        self.validate_replica_indexes_item_counts()

    # making this temp change of disabling disk check due to https://jira.issues.couchbase.com/browse/MB-70239
    def drop_index_node_resources_utilization_validations(self, skip_disk_cleared_check=False, sleep_time=360):
        self.update_master_node()
        self.drop_all_indexes()

        remote_client = RemoteMachineShellConnection(self.master)
        type = remote_client.extract_remote_info().distribution_type.lower()
        if type != "windows":
            if not skip_disk_cleared_check:
                self.sleep(sleep_time, "sleeping to destroy empty shards")
                self.trigger_metadata_compaction_on_all_nodes()
                self.check_storage_directory_cleaned_up()
        if not self.validate_memory_released():
            raise AssertionError("Memory not released despite dropping all the indexes")
        if not self.validate_cpu_normalized():
            raise AssertionError("CPU not normalized despite dropping all the indexes")


    def trigger_metadata_compaction_on_all_nodes(self, num_compactions=4):
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for i in range(num_compactions):
            self.log.info(f"Triggering compactMetadataStores (iteration {i + 1}/{num_compactions}) on all indexer nodes")
            for node in index_nodes:
                try:
                    RestConnection(node).compact_metadata_stores()
                    self.log.info(f"compactMetadataStores triggered on {node.ip}")
                except Exception as e:
                    self.log.warning(f"compactMetadataStores failed on {node.ip}: {e}")
            self.sleep(30)

    def validate_num_centroids_from_metadata(self):
        self.log.info("Validating num centroids from metadata for vector indexes")
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        composite_indexes_list = self.get_all_composite_index_names()
        bhive_indexes_list = self.get_all_bhive_index_names()
        self.log.info(f"composite_indexes_list: {composite_indexes_list}")
        self.log.info(f"bhive_indexes_list: {bhive_indexes_list}")
        vector_indexes_list = composite_indexes_list + bhive_indexes_list
        rest = RestConnection(indexer_nodes[0])
        indexer_metadata = rest.get_indexer_metadata()
        for index in indexer_metadata['status']:
            if index['name'] in vector_indexes_list and index['status'] in ['Ready', 'Training']:
                if "numCentroids" not in index:
                    self.log.info(f"Index {index['name']} does not have numCentroids in metadata")
                    raise AssertionError(f"Index {index['name']} does not have numCentroids in metadata")
                else:
                    self.assertTrue(index['numCentroids'] > 0, f"Num centroids not greater than 0 for index {index['name']}")

    def set_empty_shard_destroy_interval(self, interval_min=5):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.empty_shard_destroy_interval": interval_min})
    def update_master_node(self):
        for server in self.servers:
            try:
                rest = RestConnection(server)
                master = rest.get_orchestrator()
                break
            except Exception as err:
                pass
        for server in self.servers:
            if server.ip == master:
                self.master = server
                break
        return server

    def get_nodes_uuids(self):
        if self.use_https:
            port = '18091'
            connection_protocol = 'https'
        else:
            port = '8091'
            connection_protocol = 'http'

        api = f'{connection_protocol}://{self.master.ip}:{port}/pools/default'
        status, content, header = self.rest.urllib_request(api)
        if not status:
            raise Exception(content)
        results = json.loads(content)['nodes']
        node_ip_uuid_map = {}
        for node in results:
            ip = node['hostname'].split(':')[0]
            node_ip_uuid_map[ip] = node['nodeUUID']
        return node_ip_uuid_map

    def get_mutation_vectors(self):
        self.log.info("Grepping for 'MutationResult' in java_sdk_loader.log")
        out = subprocess.check_output(['wc', '-l', 'java_sdk_loader.log'], universal_newlines=True).strip().split()[0]
        if eval(out) != 0:
            out = subprocess.check_output(['grep', 'MutationResult', 'java_sdk_loader.log'],
                                          universal_newlines=True).strip().split('\n')
            return set(out)
        else:
            return set()

    def convert_mutation_vector_to_scan_vector(self, mvectors):
        vectors = re.findall(r'.*?vbID=(.*?), vbUUID=(.*?), seqno=(.*?),', str(mvectors))
        scan_vector = {}
        for vector in vectors:
            vector = list(vector)
            scan_vector[str(vector[0])] = [int(vector[2]), str(vector[1])]
        return scan_vector


    def validate_smart_batching_during_rebalance(self, rebalance_task):
        while self.rest._rebalance_progress() == 100 and rebalance_task.state != 'CHECKING':
            progress = self.rest._rebalance_progress()
            state = rebalance_task.state
            self.log.info(f'Progress:{progress}')
            self.log.info(f'state:{state}')
            self.sleep(5)
        self.sleep(5)
        # Validating no. of parallel concurrent build
        start_time = time.time()
        while self.rest._rebalance_progress() < 100:
            indexer_metadata = self.index_rest.get_indexer_metadata()['status']
            moving_indexes_count = 0
            # self.log.info(indexer_metadata)
            for index in indexer_metadata:
                if index['status'] == 'Moving' and index['completion'] > 0 and index['completion'] < 100:
                    moving_indexes_count += 1
            self.log.info(f"No. of Indexes in Moving State: {moving_indexes_count}")
            if moving_indexes_count > self.transfer_batch_size:
                self.fail("No. of parallel index builds are more than 'transfer batch size'")

            curr_time = time.time()
            if curr_time - start_time > self.rebalance_timeout:
                self.fail("Rebalance got stuck or it's taking longer than expect. Please check the logs")
            self.sleep(5)

        result = rebalance_task.result()
        self.log.info(result)
        rebalance_status = RestHelper(self.rest).rebalance_reached()
        self.assertTrue(rebalance_status, "rebalance failed, stuck or did not complete")

    def get_all_indexes_in_the_cluster(self):
        index_name_list = []
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = RestConnection(indexer_nodes[0])
        index_status = rest.get_indexer_metadata()
        if 'status' not in index_status:
            return index_name_list
        for index_info in index_status['status']:
            index_name_list.append(index_info['name'])
        return index_name_list

    def encode_floats_to_base64(self, float_array):
        # Pack the float array into bytes
        byte_data = struct.pack(f'{len(float_array)}f', *float_array)
        # Encode the byte data to a base64 string
        base64_encoded = base64.b64encode(byte_data).decode('utf-8')
        return base64_encoded

    def decode_base64_to_float(self, value):
        byte_data = base64.b64decode(value)
        num_floats = len(byte_data) // struct.calcsize('f')
        # Unpack bytes into floats
        result = list(struct.unpack(f'{num_floats}f', byte_data))
        return result

    def convert_to_faiss_queries(self, select_query):
        # Regular expression to remove ORDER BY clause
        pattern = r'\bORDER\s+BY\b.*'

        # Remove everything after 'ORDER BY'
        query_with_no_order_by = re.sub(pattern, '', select_query, flags=re.IGNORECASE).strip()

        return query_with_no_order_by

    def get_nodes_in_cluster_after_upgrade(self, master_node=None):
        rest = None
        if master_node == None:
            rest = RestConnection(self.master)
        else:
            rest = RestConnection(master_node)
        nodes = rest.node_statuses()
        server_set = []
        for node in nodes:
            for server in self.input.servers:
                if server.ip == node.ip:
                    server_set.append(server)
        return server_set

    def validate_node_placement_with_nodes_clause(self, create_queries):
        indexer_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(indexer_node)
        indexer_metadata = rest.get_indexer_metadata()['status']

        index_map = {}
        for index_query in create_queries:
            out = re.search(self.create_query_node_pattern, index_query, re.IGNORECASE)


            index_name, nodes = out.groups()
            nodes = [node.strip("' ") for node in nodes.split(',')]
            index_map[index_name.strip('`')] = nodes

        self.log.info(f"index map is {index_map}")
        for idx in indexer_metadata:
            if idx['scope'] == '_system':
                continue
            idx_name = idx["indexName"]
            if idx_name not in index_map:
                continue
            host = idx['hosts'][0]
            self.log.info("==================================================")
            self.log.info(f"index is {idx_name}")
            self.log.info(f"host is {host} map is {index_map[idx_name]}")
            self.log.info(f"{host in index_map[idx_name]}")
            self.log.info("==================================================")
            self.assertTrue(host in index_map[idx_name], "Index is not hosted on specified Node")


    def validate_shard_affinity(self, specific_indexes=None, node_in=None, provisioned=True):
        if not self.capella_run:
            if not self.is_shard_based_rebalance_enabled(provisioned=provisioned, node_in=node_in):
                self.log.info("Skipping validating shard affinity since shard based rebalance is disabled")
                return
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = None
        for node in indexer_nodes:
            rest = RestConnection(node)
            if float(rest.get_major_version()) >= 7.6:
                break
        index_resp = rest.get_indexer_metadata(return_system_query_scope=False)
        mixed_mode = False
        node_versions_set = set()
        for node in self.get_nodes_in_cluster_after_upgrade():
            rest = RestConnection(node)
            node_versions_set.add(rest.get_complete_version())
        if len(list(node_versions_set)) > 1:
            mixed_mode = True
        if 'status' not in index_resp:
            raise Exception(f"No index metadata seen in response {index_resp}")
        indexer_metadata = index_resp['status']
        if self.gsi_type == 'memory_optimized':
            self.log.info("Validating that none of the indexes have alternate shards for MOI type indexes")
            shard_id_list = self.fetch_shard_id_list()
            # TODO uncomment after https://issues.couchbase.com/browse/MB-58480 is fixed
            if shard_id_list:
                raise Exception(f"Alternate shard ID seen for MOI type indexes. Shard ID list {shard_id_list}")
        else:
            for index_metadata in indexer_metadata:
                if not specific_indexes:
                    if not index_metadata['alternateShardIds'] and not mixed_mode:
                        self.log.error(f"Indexer metadata {indexer_metadata}")
                        raise Exception(
                            f"Alternate shard ID value None for index {index_metadata['name']} with definition {index_metadata['definition']}")
                else:
                    if not index_metadata['alternateShardIds'] and not mixed_mode and index_metadata['name'] in specific_indexes:
                        self.log.error(f"Indexer metadata {indexer_metadata}")
                        raise Exception(
                            f"Alternate shard ID value None for index {index_metadata['name']} with definition {index_metadata['definition']}")
                if not index_metadata['alternateShardIds']:
                    # mixed mode / affinity-disabled indexes carry no alternate shard IDs
                    continue
                # 2nd field of alternate shard ID should be the replica ID validation
                if not specific_indexes:
                    for host in index_metadata['alternateShardIds']:
                        for partition in index_metadata['alternateShardIds'][host]:
                            shard_list = index_metadata['alternateShardIds'][host][partition]
                            for shard in shard_list:
                                shard_replica_id = int(shard.split("-")[1])
                                replica_id = int(index_metadata['replicaId'])
                                if shard_replica_id != replica_id:
                                    self.log.error(f"Indexer metadata {indexer_metadata}")
                                    self.log.error(f"shard_replica_id  {shard_replica_id} and replica_id {replica_id}")
                                    raise Exception(f"Alternate shard ID and replica ID mismatch for index "
                                                    f"{index_metadata['name']} with definition {index_metadata['definition']} and definition ID {index_metadata['defnId']}. Alt shard ID {shard}.")
                else:
                    if index_metadata['name'] in specific_indexes:
                        for host in index_metadata['alternateShardIds']:
                            for partition in index_metadata['alternateShardIds'][host]:
                                shard_list = index_metadata['alternateShardIds'][host][partition]
                                for shard in shard_list:
                                    shard_replica_id = int(shard.split("-")[1])
                                    replica_id = int(index_metadata['replicaId'])
                                    if shard_replica_id != replica_id:
                                        self.log.error(f"Indexer metadata {indexer_metadata}")
                                        raise Exception(f"Alternate shard ID and replica ID mismatch for index "
                                                        f"{index_metadata['name']} with definition {index_metadata['definition']}. Alt shard ID {shard}.")
                if not specific_indexes:
                    # only one alternate shard ID for primary index validation
                    if 'isPrimary' in index_metadata:
                        for host in index_metadata['alternateShardIds']:
                            for partition in index_metadata['alternateShardIds'][host]:
                                if len(index_metadata['alternateShardIds'][host][partition]) != 1:
                                    self.log.error(f"Indexer metadata {indexer_metadata}")
                                    raise Exception(
                                        f"There are more than 1 instances of alternate shard ID for primary index "
                                        f"{index_metadata['name']} with definition {index_metadata['definition']}")
                    # only 2 alternate shard IDs for secondary index validation
                    else:
                        for host in index_metadata['alternateShardIds']:
                            for partition in index_metadata['alternateShardIds'][host]:
                                if len(index_metadata['alternateShardIds'][host][partition]) != 2:
                                    self.log.error(f"Indexer metadata {indexer_metadata}")
                                    raise Exception(
                                        f"There are more than 1 instances of alternate shard ID for primary index "
                                        f"{index_metadata['name']} with definition {index_metadata['definition']}")

                else:
                    # only one alternate shard ID for primary index validation
                    if 'isPrimary' in index_metadata and index_metadata['name'] in specific_indexes:
                        for host in index_metadata['alternateShardIds']:
                            for partition in index_metadata['alternateShardIds'][host]:
                                if len(index_metadata['alternateShardIds'][host][partition]) != 1:
                                    self.log.error(f"Indexer metadata {indexer_metadata}")
                                    raise Exception(
                                        f"There are more than 1 instances of alternate shard ID for primary index "
                                        f"{index_metadata['name']} with definition {index_metadata['definition']}")
                    # only 2 alternate shard IDs for secondary index validation
                    else:
                        if index_metadata['name'] in specific_indexes:
                            for host in index_metadata['alternateShardIds']:
                                for partition in index_metadata['alternateShardIds'][host]:
                                    if len(index_metadata['alternateShardIds'][host][partition]) != 2:
                                        self.log.error(f"Indexer metadata {indexer_metadata}")
                                        raise Exception(
                                            f"There are more than 1 instances of alternate shard ID for primary index "
                                            f"{index_metadata['name']} with definition {index_metadata['definition']}")
            self.log.info("All indexes have 2 alternate shard IDs and all primary indexes have 1 alt shard ID.")
            # replicas sharing slot IDs and instance IDs validation
            if not mixed_mode:
                self.validate_replica_indexes(index_map=indexer_metadata, specific_indexes=specific_indexes)
                self.log.info("All replicas share slot IDs")
            # shard IDs unique to host validation
            self.validate_shard_unique_to_host(index_map=indexer_metadata, specific_index=specific_indexes)
            self.log.info("Shards unique to host validation successful")

    def fetch_shard_id_list(self, return_system_query_scope=False):
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = None
        for node in indexer_nodes:
            rest = RestConnection(node)
            if float(rest.get_major_version()) >= 7.6:
                break
        if not rest:
            raise Exception("No 7.6 index nodes in the cluster")
        index_resp = rest.get_indexer_metadata(return_system_query_scope=return_system_query_scope)
        if 'status' not in index_resp:
            self.log.error(f"No metadata seen in response. {index_resp}")
            return []
        index_map = index_resp['status']
        shards_list_all = []
        for index_metadata in index_map:
            if 'alternateShardIds' in index_metadata:
                for host in index_metadata['alternateShardIds']:
                    for partition in index_metadata['alternateShardIds'][host]:
                        shard_list = index_metadata['alternateShardIds'][host][partition]
                        for shard in shard_list:
                            if shard not in shards_list_all:
                                shards_list_all.append(shard)
        return sorted(shards_list_all)

    def validate_alternate_shard_ids_presence(self, node_in=None):
        if not self.is_shard_based_rebalance_enabled(provisioned=True, node_in=node_in):
            self.log.info("Skipping validating alternate shard id presence since shard based rebalance is disabled")
            return
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for node in indexer_nodes:
            rest = RestConnection(node)
            if float(rest.get_major_version()) >= 7.6:
                rest = RestConnection(node)
                index_resp = rest.get_indexer_metadata(return_system_query_scope=False)
                index_map = index_resp['status']
                for index_metadata in index_map:
                    host_ip_list = [host.split(":")[0] for host in index_metadata['hosts']]
                    if node.ip in host_ip_list and index_metadata['alternateShardIds'] is None:
                        raise Exception(
                            f"Index {index_metadata['name']} present on 7.6 node {node.ip} but lacks alternate shard ID")

    def perform_continuous_kv_mutations(self, event, timeout=1800, num_docs_mutating=10000,
                                        ops_rate=5000):
        collection_namespaces = self.namespaces
        time_now = time.time()
        while not event.is_set() and time.time() - time_now < timeout:
            mutate = 1
            for namespace in collection_namespaces:
                _, keyspace = namespace.split(':')
                bucket, scope, collection = keyspace.split('.')
                self.gen_create = SDKDataLoader(num_ops=num_docs_mutating, percent_create=50,
                                                percent_update=50, percent_delete=0, scope=scope,
                                                collection=collection, json_template=self.json_template,
                                                output=True, username=self.username, password=self.password,
                                                create_end=num_docs_mutating, update_end=num_docs_mutating,
                                                mutate=mutate, ops_rate=ops_rate)
                if self.use_magma_loader:
                    task = self.cluster.async_load_gen_docs(self.master, bucket=bucket,
                                                            generator=self.gen_create, pause_secs=1,
                                                            timeout_secs=300, use_magma_loader=True)
                    task.result()
                else:
                    tasks = self.data_ops_javasdk_loader_in_batches(sdk_data_loader=self.gen_create,
                                                                    batch_size=10**4, dataset=self.json_template)
                    for task in tasks:
                        task.result()
                mutate = 2 if mutate == 1 else 1
                time.sleep(10)

    def validate_shard_unique_to_host(self, index_map, specific_index=None):
        shard_host_map = {}
        for index_metadata in index_map:
            if not index_metadata['alternateShardIds']:
                continue
            if not specific_index:
                for host in index_metadata['alternateShardIds']:
                    for partition in index_metadata['alternateShardIds'][host]:
                        shard_list = index_metadata['alternateShardIds'][host][partition]
                        host_ip = host
                        for shard in shard_list:
                            shard_entry = shard + "-partition-" + partition
                            if shard in shard_host_map and shard_host_map[shard] != host_ip:
                                raise Exception(f"Shard {shard} is shared between {shard_host_map[shard]} and {host_ip}")
                            else:
                                shard_host_map[shard_entry] = host_ip
            else:
                if index_metadata['name'] in specific_index:
                    for host in index_metadata['alternateShardIds']:
                        for partition in index_metadata['alternateShardIds'][host]:
                            shard_list = index_metadata['alternateShardIds'][host][partition]
                            host_ip = host
                            for shard in shard_list:
                                shard_entry = shard + "-partition-" + partition
                                if shard in shard_host_map and shard_host_map[shard] != host_ip:
                                    raise Exception(f"Shard {shard} is shared between {shard_host_map[shard]} and {host_ip}")
                                else:
                                    shard_host_map[shard_entry] = host_ip

    def validate_replica_indexes(self, index_map, specific_indexes=None):
        replicas_dict = {}
        for index in index_map:
            if specific_indexes and index['name'] not in specific_indexes:
                # Indexes outside the requested set can legitimately lack slot IDs (eg. created
                # while shard affinity was disabled), the indexer does not retro-assign them.
                continue
            if not index['alternateShardIds']:
                self.log.info(f"Skipping index {index['name']} for replica slot ID validation "
                              f"since it has no alternate shard IDs")
                continue
            if index['numReplica'] > 0:
                if index['defnId'] in replicas_dict:
                    replicas_dict[index['defnId']].append(index)
                else:
                    replicas_dict[index['defnId']] = [index]
        # Replicas share shard ID validation
        for replica_num, replica in enumerate(replicas_dict):
            replica_shards_dict = {}
            for index, index_metadata in enumerate(replicas_dict[replica]):
                replica_shards_dict[replicas_dict[replica][index]['replicaId']] = set()
                for item in replicas_dict[replica][index]['alternateShardIds']:
                    for shard_items_list in replicas_dict[replica][index]['alternateShardIds'][item].values():
                        for shard_id in shard_items_list:
                            if shard_id.split("-")[0] not in replica_shards_dict[replicas_dict[replica][index]['replicaId']]:
                                replica_shards_dict[replicas_dict[replica][index]['replicaId']].add(shard_id.split("-")[0])
            self.log.debug(f"Replicas shard dict is {replica_shards_dict}\n\n for defn ID {replicas_dict[replica]} \n")
            len_max = -1
            for item in replica_shards_dict:
                if len(replica_shards_dict[item]) > len_max:
                    len_max = len(replica_shards_dict[item])
                    all_possible_shards_replica_id = item
            for item in replica_shards_dict:
                if item != all_possible_shards_replica_id:
                    for shard in replica_shards_dict[item]:
                        if shard not in replica_shards_dict[all_possible_shards_replica_id]:
                            self.log.info(f"Index metadata is {index_map}")
                            raise Exception(f"Replicas don't share slot ID for replica ID {replica_shards_dict}")
        # Replicas reside on different hosts validation
        for replica in replicas_dict:
            for index, index_metadata in enumerate(replicas_dict[replica]):
                host_ip = index_metadata['hosts']
                for index_metadata_2 in replicas_dict[replica][index+1:]:
                    if index_metadata_2['numPartition'] == 1:
                        if index_metadata_2['hosts'] == host_ip:
                            self.log.error(f"Index_metadata {index_metadata} being compared against index_metadata_2 {index_metadata_2}")
                            self.log.info(f"Index metadata is {index_map}")
                            raise Exception("Replicas reside on the same host.")

                    else:
                        for host in index_metadata['partitionMap']:
                            for partition in index_metadata['partitionMap'][host]:
                                if host in index_metadata_2['partitionMap']:
                                    if partition in index_metadata_2['partitionMap'][host]:
                                        self.log.info(f"Index metadata is {index_map}")
                                        raise AssertionError(
                                            f"Partition replicas reside on the same host. Metadata 1 {index_metadata} Metadata 2 {index_metadata_2}")

    def check_gsi_logs_for_shard_transfer(self, log_string = "ShardTransferToken(v2) generated token.*BuildSource: Peer", msg="File transfer based rebalance "):
        """ Checks if file transfer based rebalance is triggered.
        """
        count = 0
        log_validated = False
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if not indexer_nodes:
            return None
        for server in indexer_nodes:
            shell = RemoteMachineShellConnection(server)
            _, dir = RestConnection(server).diag_eval(
                'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
            indexer_log = str(dir) + '/indexer.log*'
            count, err = shell.execute_command("zgrep \"{0}\" {1} | wc -l".
                                               format(log_string, indexer_log))
            if isinstance(count, list):
                count = int(count[0])
            else:
                count = int(count)
            shell.disconnect()
            if count > 0:
                self.log.info(f"=====  {msg} triggered "
                              f"as validated from the log on {server.ip}=====. The no. of occurrences - {count}")
                log_validated = True
                break
        if not log_validated:
            self.log.info(f"===== {msg} not triggered."
                          f"No log lines matching string {log_string} seen on any of the indexer nodes.")
        return log_validated

    def count_indexer_log_occurrences(self, log_pattern, indexer_nodes=None):
        """
        Count occurrences of `log_pattern` across indexer.log* on every index node.

        Generic counterpart to the pattern-specific check_gsi_logs_for_* helpers above: those
        answer "did this one thing happen"; this returns the raw cluster-wide count, which lets
        a caller diff against a baseline taken earlier in the test. indexer.log is cumulative
        for the whole suite run, so an unscoped check also matches lines written by earlier
        tests on the same cluster.

        Args:
            log_pattern: string passed to zgrep (may be a regex)
            indexer_nodes: optional list of servers; defaults to all index nodes

        Returns:
            Total match count summed over all index nodes.
        """
        if indexer_nodes is None:
            indexer_nodes = self.get_nodes_from_services_map(service_type="index",
                                                             get_all_nodes=True)
        if not indexer_nodes:
            return 0

        total = 0
        for server in indexer_nodes:
            shell = RemoteMachineShellConnection(server)
            _, dir = RestConnection(server).diag_eval(
                'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
            indexer_log = str(dir) + '/indexer.log*'

            # `zgrep -c` over a glob prints one "path:count" line per file, which cannot be
            # parsed as a single integer — pipe the matching lines through wc -l instead.
            output, _ = shell.execute_command(
                f'zgrep -h "{log_pattern}" {indexer_log} 2>/dev/null | wc -l')
            shell.disconnect()

            if isinstance(output, list):
                output = output[0] if output else "0"
            count = int(str(output).strip()) if str(output).strip().isdigit() else 0

            if count > 0:
                self.log.info(
                    f"Found {count} occurrences of '{log_pattern}' in indexer logs on {server.ip}")
            total += count

        return total

    def verify_dcp_transfer_tokens(self):
        index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        url = f"http://{index_node.ip}:9102/listRebalanceTokens"
        try:
            response = requests.get(url, auth=(self.rest.username, self.rest.password))
            tokens_data = response.json()
            self.log.info(f"tokens_data: {tokens_data}")
        except Exception as e:
            self.log.error(f"Error checking transfer tokens on node {index_node.ip}: {str(e)}")
            raise

    def get_completed_requests(self,query_node):
            node = query_node[0] if isinstance(query_node, list) else query_node
            url = f"http://{node.ip}:8093/query/service"
            headers = {'Content-Type': 'application/json'}
            payload = {"statement": "SELECT *, meta().plan FROM system:completed_requests"}
            self.log.info(f"Fetching completed requests from query node {node.ip}")
            try:
                response = requests.post(url,auth=(self.rest.username, self.rest.password),headers=headers,data=json.dumps(payload))
                if response.status_code == 200:
                    result = response.json()
                    self.log.info(f"Successfully fetched completed requests from {node.ip}")
                    self.log.info(f"Completed requests response: {json.dumps(result, indent=2)}")
                    return result.get("results", [])
                else:
                    self.log.error(f"Failed to fetch completed requests from {node.ip}: {response.status_code} - {response.text}")
                    return None
            except Exception as e:
                self.log.error(f"Error fetching completed requests: {str(e)}")
                return None
            
    def extract_scan_report(self, response):
        """
        Extract #indexStats (scan report) and actual index name from query response.
        Recursively searches through executionTimings to find #indexStats.
        
        Returns:
            Tuple of (scan_report, actual_index_name) where:
            - scan_report: The #indexStats dict or None if not found
            - actual_index_name: The actual index name used by the query or None
        """
        def find_index_stats_and_name(obj, parent_index_name=None):
            if isinstance(obj, dict):
                current_index_name = obj.get("index") or parent_index_name
                if "#indexStats" in obj:
                    actual_index_name = current_index_name
                    self.log.debug(f"Found #indexStats, index field at this level: {obj.get('index')}, "
                                  f"using index_name: {actual_index_name}")
                    return obj["#indexStats"], actual_index_name
                for value in obj.values():
                    result = find_index_stats_and_name(value, current_index_name)
                    if result[0] is not None:
                        return result
            elif isinstance(obj, list):
                for item in obj:
                    result = find_index_stats_and_name(item, parent_index_name)
                    if result[0] is not None:
                        return result
            return None, None
        if "profile" not in response:
            return None, None
        execution_timings = response.get("profile", {}).get("executionTimings", {})
        scan_report, index_name = find_index_stats_and_name(execution_timings)
        self.log.info(f"Extracted scan report present: {scan_report is not None}, actual_index_name: {index_name}")
        return scan_report, index_name 
    

    def check_gsi_logs_for_snapshot_recovery(self, log_string="Recovering from recovery point", msg="Index recovery from disk snapshot"):
        count = 0
        all_nodes_validated = True
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if not indexer_nodes:
            return None
        for server in indexer_nodes:
            shell = RemoteMachineShellConnection(server)
            _, dir = RestConnection(server).diag_eval(
                'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
            indexer_log = str(dir) + '/indexer.log*'
            count, err = shell.execute_command("zgrep \"{0}\" {1} | wc -l".
                                               format(log_string, indexer_log))
            if isinstance(count, list):
                count = int(count[0])
            else:
                count = int(count)
            shell.disconnect()
            if count > 0:
                self.log.info(f"=====  {msg} found"
                              f" in logs on node {server.ip}=====. The no. of occurrences - {count}")
            else:
                self.log.info(f"===== {msg} not found in logs"
                              f" on node {server.ip}. No log lines matching string {log_string} seen.")
                all_nodes_validated = False
        if all_nodes_validated:
            self.log.info(f"===== {msg} found in logs on all indexer nodes =====")
        else:
            self.log.info(f"===== {msg} not found in logs on all indexer nodes =====")
        return all_nodes_validated

    def enable_shard_based_rebalance(self, provisioned=False):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        cluster_profile = rest.get_cluster_config_profile()
        if provisioned:
            rest.set_shard_affinity_provisoned_mode({"indexer.default.enable_shard_affinity": True})
        else:
            rest.set_index_settings({"indexer.settings.enable_shard_affinity": True})

    def disable_shard_based_rebalance(self, provisioned=False):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        if provisioned:
            rest.set_shard_affinity_provisoned_mode({"indexer.default.enable_shard_affinity": False})
        else:
            rest.set_index_settings({"indexer.settings.enable_shard_affinity": False})

    def enable_corrupt_index_backup(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.settings.enable_corrupt_index_backup": True})

    def enable_shard_seggregation(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.planner.use_shard_dealer": True})

    def disable_shard_seggregation(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.planner.use_shard_dealer": False})

    def enable_corrupt_index_backup(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.settings.enable_corrupt_index_backup": True})

    def enable_planner(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"queryport.client.usePlanner": True})

    def disable_planner(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"queryport.client.usePlanner": False})

    def enable_honour_nodes_in_definition(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.planner.honourNodesInDefn": True})

    def disable_honour_nodes_in_definition(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.settings.enable_shard_affinity": False})

    def enable_redistribute_indexes(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.settings.rebalance.redistribute_indexes": True})

    def disable_redistribute_indexes(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.settings.rebalance.redistribute_indexes": False})

    def is_shard_based_rebalance_enabled(self, provisioned=False, node_in=None):
        shard_affinity = False
        if self.gsi_type == 'plasma':
            if node_in:
                rest = RestConnection(node_in)
            else:
                indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
                rest = RestConnection(indexer_node)
            if provisioned:
                shard_affinity = rest.get_indexer_internal_stats()["indexer.default.enable_shard_affinity"]
            else:
                shard_affinity = rest.get_index_settings()["indexer.settings.enable_shard_affinity"]
        return shard_affinity

    def get_max_num_partitions(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        max_num_partitions = rest.get_index_settings()["indexer.settings.maxNumPartitions"]
        return max_num_partitions

    def set_max_instances_per_shard(self, instance_count):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.maxInstancePerShard": instance_count})

    def set_max_shards_per_tenant(self, shard_count=2000):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.shardLimitPerTenant": shard_count})

    def set_shard_tenant_multiplier(self, multiplier=5):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.shardTenantMultiplier": multiplier})

    def set_minimum_instances_per_shard(self, instance_count):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.minNumShard": instance_count})

    def set_maximum_disk_usage_per_shard(self, disk_size=268435456000):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.maxDiskUsagePerShard": disk_size})

    def set_flush_buffer_quota(self, quota=4.0):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.flushBufferQuota": quota})

    def set_flush_buffer_size(self, size=1048576):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.flushBufferSize": size})

    def set_persisted_snapshot_interval(self, interval=600000):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.settings.persisted_snapshot.moi.interval": interval})

    def set_padded_skiplist_nodes(self, enabled=True):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        rest.set_index_settings({"indexer.plasma.skiplist.usePaddedSkiplistNodes": enabled})

    def find_unique_slot_id_per_node(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        data=rest.get_indexer_metadata()['status']

        ip_to_slot_id = {}

        # Iterate over each dictionary in the list
        for entry in data:
            # Iterate over the nested alternateShardIds dictionary
            for ip, shard_ids in entry["alternateShardIds"].items():
                # Check if the IP address already exists in the mapping
                if ip in ip_to_slot_id:
                    # Extend the list of shard IDs for the existing IP address
                    ip_to_slot_id[ip].extend(shard_ids.values())
                else:
                    # Create a new entry in the mapping for the IP address
                    ip_to_slot_id[ip] = list(shard_ids.values())
        for key, value in ip_to_slot_id.items():
            ip_to_slot_id[key] = [str(item).split("-")[0] for sublist in value for item in sublist]
            ip_to_slot_id[key] = list(set(ip_to_slot_id[key]))

        return ip_to_slot_id


    def fetch_total_shards_limit(self):
        indexer_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        rest = RestConnection(indexer_node)
        settings = rest.get_indexer_internal_stats()
        max_shard_count = settings['indexer.plasma.shardLimitPerNode']
        flush_buffer_quota = settings['indexer.plasma.flushBufferQuota']
        min_shards_per_node = settings['indexer.plasma.minShardsPerNode']
        flush_buffer_size = settings['indexer.plasma.sharedFlushBufferSize']
        flush_buffer_multiplier = settings['indexer.plasma.sharedFlushBufferMultipler']
        flush_buffer_size = flush_buffer_size * flush_buffer_multiplier

        mem_quota = settings['indexer.settings.memory_quota']
        shard_limit = int(int(mem_quota * 0.9 * flush_buffer_quota // 100) // flush_buffer_size)
        if shard_limit % 2 != 0:
            shard_limit += 1
        shard_count = min(max_shard_count, shard_limit)
        updated_shard_count = max(shard_count, min_shards_per_node)
        return updated_shard_count

    def perform_ddl_operations_during_rebalance(self):
        query_definitions = self.gsi_util_obj.generate_hotel_data_index_definition()
        query_node = self.get_nodes_from_services_map(service_type="n1ql")
        create_queries = []
        for namespace in self.namespaces:
            queries = self.gsi_util_obj.get_create_index_list(definition_list=query_definitions,
                                                              namespace=namespace, defer_build=True,
                                                              num_replica=self.num_index_replica,
                                                              train_list_wait=self.train_list_wait)
            for query in queries:
                create_queries.append(query)
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = RestConnection(indexer_nodes[0])
        index_resp = rest.get_indexer_metadata(return_system_query_scope=False)
        if 'status' not in index_resp:
            raise Exception(f"No index metadata seen in response {index_resp}")
        index_map = index_resp['status']
        replicas_dict = {}
        for index in index_map:
            if index['numReplica'] > 0:
                if index['defnId'] in replicas_dict:
                    replicas_dict[index['defnId']].append(index)
                else:
                    replicas_dict[index['defnId']] = [index]
        replicas_dict_items_list = random.choices(list(replicas_dict.keys()), k=6)
        update_queries = []
        for replicas_dict_item in replicas_dict_items_list:
            item = replicas_dict[replicas_dict_item]
            replica_index = random.choice(item)
            bucket, name, replicaID = replica_index['bucket'], replica_index['indexName'], replica_index[
                'replicaId']
            scope, collection = replica_index['scope'], replica_index['collection']
            query_type = random.choice(['alter', 'drop'])
            if query_type == 'alter':
                query = f'ALTER INDEX default:`{bucket}`.`{scope}`.`{collection}`.`{name}` WITH {{"action":"drop_replica","replicaId": {replicaID}}}'
            else:
                query = f'DROP INDEX default:`{bucket}`.`{scope}`.`{collection}`.`{name}`'
            update_queries.append(query)
        queries_all = create_queries + update_queries
        random.shuffle(queries_all)
        random.shuffle(queries_all)
        for query in queries_all:
            if self.rest._rebalance_status_and_progress()[0] != 'running':
                self.log.info("Rebalance has completed. Will exit the ddl loop")
                return
            try:
                self.run_cbq_query(query=query, server=query_node)
            except Exception as err:
                self.log.error(f"Error occurred during DDL operation as expected: {err}. Query: {query}")
            else:
                if self.rest._rebalance_status_and_progress()[0] == 'running':
                    raise Exception(f"DDL operations went through successfully "
                                    f"with no exceptions even though rebalance is running. Query is {query}")

    def perform_rebalance_during_ddl(self, nodes_in_list, nodes_out_list, services_in):
        query_node = self.get_nodes_from_services_map(service_type="n1ql")
        tasks = []
        replica_count = random.randint(0, 2)
        query_definitions = self.gsi_util_obj.generate_hotel_data_index_definition()
        all_queries = []
        for namespace in self.namespaces:
            create_queries = self.gsi_util_obj.get_create_index_list(definition_list=query_definitions,
                                                              namespace=namespace,
                                                              num_replica=replica_count,
                                                              randomise_replica_count=True,
                                                              train_list_wait=self.train_list_wait)
            all_queries.extend(create_queries)
        with ThreadPoolExecutor() as executor:
            for query in all_queries:
                tasks.append(executor.submit(self.run_cbq_query, query=query, server=query_node))
            # Wait until at least one index has actually entered the "Building" state
            # before triggering rebalance. Without this, create-index calls can still be
            # retrying in the background (e.g. transient "Build Already In Progress"
            # errors) so the indexer-busy precondition rebalance is expected to hit
            # never actually engages, and rebalance succeeds instead of failing.
            rest = RestConnection(self.master)
            building = False
            wait_timeout = 120
            start_time = time.time()
            while not building and time.time() - start_time < wait_timeout:
                index_status = rest.get_index_status()
                for index_info in index_status.values():
                    for index_state in index_info.values():
                        if index_state["status"] == "Building":
                            building = True
                            break
                    if building:
                        break
                if not building:
                    time.sleep(2)
            if not building:
                self.fail("No index reached 'Building' state within {0}s; cannot reliably "
                          "trigger rebalance_during_ddl chaos action".format(wait_timeout))
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], nodes_in_list, nodes_out_list,
                                                     services=services_in, cluster_config=self.cluster_config)
        self.log.info(f"Rebalance task triggered. Sleeping for 60 seconds until the rebalance starts")
        time.sleep(60)
        try:
            reached = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(reached, "rebalance did not fail despite DDL operations")
            rebalance.result()
        except Exception as ex:
            if "Rebalance failed. See logs for detailed reason. You can try again" not in str(ex):
                self.fail("rebalance failed with some unexpected error : {0}".format(str(ex)))
        else:
            self.fail("rebalance did not fail despite build index being in progress")
        self.log.info("Sleeping for five mins waiting for all the indexes to get built")
        time.sleep(300)

    def corrupt_plasma_metadata(self, node):
        rest = RestConnection(node)
        storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
        shard_path = os.path.join(storage_dir, 'shards')
        shell = RemoteMachineShellConnection(node)
        shards_list = shell.execute_command(f'ls {shard_path}')[0]
        self.log.info(f"The shards are {shards_list}")
        shard_chosen = random.choice(shards_list)
        shard_abs_path = os.path.join(shard_path, shard_chosen)
        self.log.info(f"The chosen shard for metadata corruption is {shard_chosen}")
        shell.execute_command(f'touch {shard_abs_path}/error')

    def fetch_plasma_shards_list(self):
        json_resp = self.index_rest.get_index_aggregate_metadata()
        shards = set()
        for each_item in json_resp['result']['metadata']:
            # Check if topologies key exists and is not empty
            if 'topologies' not in each_item or not each_item['topologies']:
                continue
            for item in each_item['topologies']:
                if item["scope"] == '_system':
                    continue
                for defn in item['definitions']:
                    for instance in defn['instances']:
                        for partition in instance['partitions']:
                            for shard in partition['shardIds']:
                                shards.add(shard)
        return list(shards)

    def find_max_plasma_shards_allowed(self):
        memory_quota = self.get_indexer_mem_quota()
        plasma_quota = .9 * memory_quota
        max_shards = 5 * plasma_quota * .04
        return min(max_shards, 2000)

    def load_data_into_faiss(self, vectors, dim=None, similarity="L2_SQUARED"):
        if dim is None:
            dim = len(vectors[0])

        if similarity == "L2_SQUARED" or similarity == "L2" or similarity == "EUCLIDEAN_SQUARED" or similarity == "EUCLIDEAN":
            index = faiss.IndexFlatL2(dim)
        elif similarity == "DOT":
            index = faiss.IndexFlatIP(dim)
        else:
            faiss.normalize_L2(vectors)
            index = faiss.IndexFlatIP(dim)

        # Might not need it.
        #faiss.normalize_L2(vectors)
        index.add(vectors)
        return index

    def search_ann_in_faiss(self, query, faiss_db, limit=100, n_probe=None):
        _vector = np.array([query], dtype="float32")
        # Might not need it.
        #faiss.normalize_L2(_vector)
        if n_probe is None:
            n_probe = faiss_db.ntotal
        dist, ann = faiss_db.search(_vector, k=n_probe)
        return ann[0][:limit]

    def gen_table_view(self, query_stats_map, message="query stats"):
        from table_view import TableView
        table = TableView(self.log.info)
        table.set_headers(['Query', 'Recall', 'Accuracy'])
        for query in query_stats_map:
            table.add_row([query, query_stats_map[query][0], query_stats_map[query][1]])
        table.display(message=message)

    def calculate_mean_reciprocal_rank(self, select_queries, expected_title, namespace=None):
        """
        Calculate Mean Reciprocal Rank (MRR) for a set of queries.

        For AmazonSparse (has title field):
        1. Executes the query to get ordered results
        2. Finds the position of the expected title in the results (1-indexed)
        3. Calculates reciprocal rank: 1/position (or 0 if not found)
        4. Returns the mean across all queries

        For MsMARCO (no title field, uses doc_id comparison with brute-force):
        1. Executes the GSI query to get ordered results (doc_ids)
        2. Computes brute-force ground truth by fetching all docs and sorting by sparse dot product
        3. For each GSI result doc_id, finds its position in brute-force results (1-indexed)
        4. Calculates reciprocal rank: 1/position (or 0 if not found in brute-force)
        5. Returns the mean across all queries

        Args:
            select_queries: List of select queries to execute
            expected_title: Single expected title to search for (AmazonSparse) or query text (MsMARCO)
            namespace: The namespace (bucket.scope.collection) - required for MsMARCO brute-force

        Returns:
            float: Mean Reciprocal Rank (0.0 to 1.0)
        """
        reciprocal_ranks = []
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False)

        # Determine if this is MsMARCO dataset (no title field, need brute-force comparison)
        is_msmarco = self.json_template in ["MsMARCO", "MSMARCOSiftEmbeddingProduct"]

        if is_msmarco:
            self.log.info(
                f"[MRR] MsMARCO mode: Using brute-force doc_id comparison across {len(select_queries)} queries")
        else:
            self.log.info(
                f"[MRR] AmazonSparse mode: Searching for expected title: '{expected_title}' across {len(select_queries)} queries")

        for idx, query in enumerate(select_queries, start=1):
            try:
                # Skip non-vector queries (primary index, DISTINCT queries)
                if "SPARSE_VECTOR_DISTANCE" not in query.upper():
                    continue

                if is_msmarco and namespace:
                    # MsMARCO: Use brute-force ground truth comparison
                    rr = self._calculate_mrr_msmarco(query, namespace, n1ql_node, idx)
                else:
                    # AmazonSparse: Use title-based lookup
                    rr = self._calculate_mrr_amazon_sparse(query, expected_title, n1ql_node, idx)

                reciprocal_ranks.append(rr)

            except Exception as e:
                self.log.error(f"[MRR] Query {idx}: Error calculating MRR: {e}")
                reciprocal_ranks.append(0.0)

        # Calculate mean
        mrr = sum(reciprocal_ranks) / len(reciprocal_ranks) if reciprocal_ranks else 0.0
        self.log.info(f"[MRR] Mean Reciprocal Rank across {len(reciprocal_ranks)} queries: {mrr:.4f}")

        return mrr

    def _calculate_mrr_amazon_sparse(self, query, expected_title, n1ql_node, query_idx):
        """
        Calculate reciprocal rank for AmazonSparse dataset using title-based lookup.
        """
        result = self.run_cbq_query(query=query, server=n1ql_node)
        query_results = result.get('results', [])

        # Find position of expected title (1-indexed)
        position = None
        for pos, doc in enumerate(query_results, start=1):
            if doc.get('title') == expected_title:
                position = pos
                break

        # Calculate reciprocal rank
        if position is not None:
            rr = 1.0 / position
            self.log.info(f"[MRR] Query {query_idx}: Expected title found at position {position}, RR = {rr:.4f}")
        else:
            rr = 0.0
            self.log.info(f"[MRR] Query {query_idx}: Expected title NOT FOUND in results, RR = 0")

        return rr

    def _calculate_mrr_msmarco(self, query, namespace, n1ql_node, query_idx):
        """
        Calculate reciprocal rank for MsMARCO dataset using brute-force ground truth comparison.

        MRR measures: At what position does the brute-force top-1 result appear in GSI results?
        - If brute-force top-1 is GSI's 1st result: RR = 1.0
        - If brute-force top-1 is GSI's 2nd result: RR = 0.5
        - If brute-force top-1 is not in GSI results: RR = 0.0
        """
        # Extract sparse vector field and query vector from the query
        vector_field, query_vector = self.extract_sparse_vector_field_and_query_vector(query)
        query_indices, query_values = query_vector[0], query_vector[1]

        # Execute GSI query and get results
        gsi_result = self.run_cbq_query(query=query, server=n1ql_node,
                                        scan_consistency=self.scan_consistency)
        gsi_results = gsi_result.get('results', [])

        # Extract doc_ids from GSI results (preserving order)
        gsi_doc_ids = []
        for doc in gsi_results:
            doc_id = doc.get('id') or doc.get('doc_id') or doc.get('$1')
            if doc_id:
                gsi_doc_ids.append(doc_id)

        if not gsi_doc_ids:
            self.log.warning(f"[MRR] Query {query_idx}: No doc_ids in GSI results, RR = 0")
            return 0.0

        # Compute brute-force ground truth
        # Fetch all docs with sparse vectors from the namespace
        brute_force_query = f"SELECT meta().id AS doc_id, `sparse` FROM {namespace}"
        bf_result = self.run_cbq_query(query=brute_force_query, server=n1ql_node)
        all_docs = bf_result.get('results', [])

        # Compute sparse dot product for each doc
        doc_scores = []
        for doc in all_docs:
            doc_id = doc.get('doc_id')
            sparse_vec = doc.get('sparse')
            # Skip docs whose sparse field isn't a valid [indices, values] pair
            # (e.g. scalar values upserted by invalid-input tests)
            if isinstance(sparse_vec, (list, tuple)) and len(sparse_vec) == 2 and doc_id:
                doc_indices, doc_values = sparse_vec[0], sparse_vec[1]
                score = self._compute_sparse_dot_product(query_indices, query_values,
                                                         doc_indices, doc_values)
                doc_scores.append((doc_id, score))

        # Sort by score descending (higher dot product = more similar)
        doc_scores.sort(key=lambda x: x[1], reverse=True)

        if not doc_scores:
            self.log.warning(f"[MRR] Query {query_idx}: No brute-force results, RR = 0")
            return 0.0

        # Get brute-force top-1 doc_id (the "correct" answer)
        bf_top1_doc_id = doc_scores[0][0]
        bf_top1_score = doc_scores[0][1]

        # Find position of brute-force top-1 in GSI results (1-indexed)
        position = None
        for pos, gsi_doc_id in enumerate(gsi_doc_ids, start=1):
            if gsi_doc_id == bf_top1_doc_id:
                position = pos
                break

        # Calculate reciprocal rank
        if position is not None:
            rr = 1.0 / position
            self.log.info(f"[MRR] Query {query_idx}: Brute-force top-1 '{bf_top1_doc_id}' (score={bf_top1_score:.4f}) "
                          f"found at GSI position {position}, RR = {rr:.4f}")
        else:
            rr = 0.0
            self.log.info(f"[MRR] Query {query_idx}: Brute-force top-1 '{bf_top1_doc_id}' (score={bf_top1_score:.4f}) "
                          f"NOT FOUND in GSI top-{len(gsi_doc_ids)} results, RR = 0")

        return rr

    def display_recall_and_accuracy_stats(self, select_queries, message="query stats", stats_assertion=True,
                                          similarity="L2_SQUARED", expected_title=None,
                                          use_brute_force=False):
        """
        Display and validate recall/accuracy stats for vector queries.

        Args:
            select_queries: Set or list of SELECT queries to validate
            message: Message to display in table header
            stats_assertion: Whether to assert on recall/accuracy thresholds
            similarity: Similarity metric for dense vectors (L2_SQUARED, COSINE, DOT)
            expected_title: Expected document title for AmazonSparse binary recall.
                           All sparse queries are checked against this single title.
            use_brute_force: If True, use brute-force ground truth comparison for MsMARCO dataset.
                            For sparse queries with mutations (MsMARCO), this computes recall by
                            comparing GSI results against brute-force dot product ranking.
        """
        query_stats_map = {}
        for query in select_queries:
            # this is to ensure that select queries run primary indexes are not tested for recall and accuracy
            # Support both dense (ANN_DISTANCE) and sparse (SPARSE_VECTOR_DISTANCE) vector queries
            is_vector_query = "ANN" in query or "SPARSE_VECTOR_DISTANCE" in query
            if not is_vector_query:
                continue
            if "embVector" in query:
                query = query.replace("embVector", str(self.bhive_sample_vector))

            # Determine recall calculation method for sparse queries
            query_expected_title = None
            query_use_brute_force = use_brute_force

            if "SPARSE_VECTOR_DISTANCE" in query:
                if use_brute_force:
                    # MsMARCO: Use brute-force ground truth comparison
                    query_use_brute_force = True
                else:
                    # AmazonSparse: Use binary recall with the expected_title from definitions
                    self.log.info(f"Expected title is {expected_title}")
                    query_expected_title = expected_title

            redacted_query, recall, accuracy = self.validate_scans_for_recall_and_accuracy(
                select_query=query,
                similarity=similarity,
                expected_title=query_expected_title,
                use_brute_force=query_use_brute_force
            )
            query_stats_map[redacted_query] = [recall, accuracy]
        self.gen_table_view(query_stats_map=query_stats_map, message=message)
        if stats_assertion:
            for query in query_stats_map:
                if self.bhive_index and "colorRGBVector" in query:
                    continue

                recall = query_stats_map[query][0]
                accuracy = query_stats_map[query][1]

                # For sparse vectors: recall threshold depends on method used
                # For dense vectors: recall is continuous (0.0 to 1.0)
                if self.isSparse or "SPARSE_VECTOR_DISTANCE" in query:
                    if use_brute_force:
                        # MsMARCO brute-force: recall is continuous (0.0 to 1.0)
                        self.assertGreaterEqual(recall * 100, 70,
                                                f"Sparse brute-force recall for query {query} is {recall * 100:.2f}% (expected >= 70%)")
                    else:
                        # AmazonSparse binary recall: 1 = good (document found), 0 = bad (document not found)
                        self.assertEqual(recall, 1,
                                         f"Sparse vector recall for query {query} is {recall} (expected 1). "
                                         f"Expected document was not found in top-{self.scan_limit} results.")
                else:
                    # RaBitQ, RaBitQ2, RaBitQ4 have lower recall on highly filtered queries
                    if ('RaBitQ' in str(self.quantization_algo_description_vector)
                            and (('rating = 2' in query and 'category in' in query)
                                 or ('year between' in query and 'manufacturer in' in query))):
                        self.log.warning(
                            f"Skipping recall threshold for RaBitQ on filtered query: {query}")
                        continue
                    # Dense vector recall threshold
                    self.assertGreaterEqual(recall * 100, 70,
                                            f"recall for query {query} is less than threshold 70")
                # uncomment the below code snippet to do assertions for accuracy (dense vectors only)
                # if accuracy is not None:
                #     self.assertGreaterEqual(accuracy * 100, 70,
                #                             f"accuracy for query {query} is less than threshold 70")

    def get_sparse_recall_params(self, definitions=None, select_queries=None):
        """
        Get the appropriate parameters for sparse recall validation based on dataset type.

        Args:
            definitions: List of QueryDefinition objects (optional, needed for AmazonSparse)
            select_queries: Unused — kept for backwards-compatible call signatures

        Returns:
            tuple: (expected_title, use_brute_force)
                - For AmazonSparse: (expected_title str from first matching definition, False)
                - For MsMARCO: (None, True)
                - For dense datasets: (None, False)
        """
        if not self.isSparse:
            return None, False

        if self.json_template == 'MsMARCO':
            return None, True
        elif self.json_template == 'AmazonSparse':
            if definitions:
                for defn in definitions:
                    if hasattr(defn, 'expected_title') and defn.expected_title:
                        self.log.info(f"Expected title: {defn.expected_title}")
                        return defn.expected_title, False
            self.log.warning("AmazonSparse dataset but no expected_title found in definitions - falling back to brute-force")
            return None, True
        else:
            # Unknown sparse dataset - default to brute-force
            return None, True

    def validate_error_msg_and_doc_count_in_cbcollect(self, node, error_message):
        shell = RemoteMachineShellConnection(node)
        if shell.extract_remote_info().type.lower() == 'windows':
            log_path = WIN_COUCHBASE_LOGS_PATH
        elif shell.extract_remote_info().type.lower() == 'linux':
            log_path = LINUX_COUCHBASE_LOGS_PATH

        cmd = f"cd {log_path}; grep -r '{error_message}' *"
        output, error = shell.execute_command(cmd)

        if len(output) == 0:
            return False
        return True

    def get_item_counts_from_kv(self):
        """
        Gets all indexes and their definitions using N1QL system:indexes
        Returns a list of dictionaries containing index name and actual count from executing query
        """
        query = "SELECT bucket_id, scope_id, keyspace_id, name, index_key, is_primary, `condition`, `with` FROM system:indexes"
        query_node = self.get_nodes_from_services_map(service_type="n1ql")
        result = self.n1ql_helper.run_cbq_query(query=query, server=query_node)
        primary_indexes = self.get_all_primary_index_names()

        simplified_results = []
        # Add select query field for each index
        for index in result['results']:
            # Build the keyspace string
            if 'bucket_id' not in index:
                bucket = index['keyspace_id']
                collection = '_default'
            else:
                bucket = index['bucket_id']
                collection = index.get('keyspace_id', '_default')
            scope = index.get('scope_id', '_default')
            keyspace = f"`{bucket}`.`{scope}`.`{collection}`"

            where_clause = ""
            if index.get('condition'):
                where_clause = f" WHERE {index['condition']}"


            # index_key is absent for primary indexes and can be [] for an index that isn't fully
            # created (e.g. creation retried in background, or its node was failed over), so don't
            # assume a leading key exists
            index_keys = index.get('index_key') or []
            is_primary = index.get('is_primary', False) or index['name'] in primary_indexes
            if (not is_primary and index_keys and (index_keys[0] == "`colorRGBVector` DENSE VECTOR" or index_keys[0] == '((meta().`xattrs`).`colorVector`) DENSE VECTOR') and "similarity" in index.get('with', {})
                and index['with']['similarity'] == "cosine"):
                condition = "colorRGBVector != [0, 0, 0]"
                if where_clause:
                    where_clause += f" AND {condition}"
                else:
                    where_clause = f" WHERE {condition}"

            count = self._get_kv_count(keyspace, where_clause, query_node, index['name'])

            # Add only name and count to results
            if 'bucket_id' not in index:
                simplified_results.append({
                    "name": f"{bucket}.{index['name']}",
                    "count": count
                })
            else:
                simplified_results.append({
                    "name": f"default:{bucket}.{scope}.{collection}.{index['name']}",
                    "count": count
                })

        return simplified_results

    def _get_kv_count(self, keyspace, where_clause, query_node, index_name, retries=3, retry_sleep=30):
        """
        KV-side document count for an index (keyspace + the index's WHERE condition).
        Errors are retried and then raised - never reported as a count of 0, which would
        show up as a misleading count mismatch.
        """
        count_query = f"SELECT COUNT(*) FROM {keyspace} {where_clause}"
        last_err = None
        for attempt in range(1, retries + 1):
            try:
                count_result = self.n1ql_helper.run_cbq_query(query=count_query, server=query_node)
                return count_result['results'][0]['$1']
            except Exception as e:
                last_err = e
                self.log.warning(f"Count query for index {index_name} failed (attempt {attempt}/{retries}): "
                                 f"{count_query} : {str(e)}")
            if attempt < retries:
                self.sleep(retry_sleep, f"retrying KV count query for index {index_name}")
        raise Exception(f"KV count query for index {index_name} failed after {retries} attempts: {last_err}")

    def get_item_counts_from_index_stats(self):
        """
        Gets item count for all indexes using the /stats endpoint
        Returns a list of dictionaries containing index name and aggregated items_count
        Handles partitioned indexes by summing counts across nodes
        """
        index_counts_map = {}  # Use map to aggregate counts
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for node in indexer_nodes:
            rest = RestConnection(node)
            stats = rest.get_index_stats()
            for index_path, index_stats in stats.items():
                for key, value in index_stats.items():
                    if '_system:' in index_path:
                        continue
                    index_name = key
                    items_count = value.get('items_count', 0)
                    if f"{index_path}.{index_name}" in index_counts_map:
                        index_counts_map[f"{index_path}.{index_name}"] += items_count
                    else:
                        index_counts_map[f"{index_path}.{index_name}"] = items_count

        # Convert map to list format
        index_counts = [
            {"name": name, "count": count}
            for name, count in index_counts_map.items()
        ]
        return index_counts

    def compare_item_counts_between_kv_and_gsi(self):
        kv_map = self.get_item_counts_from_kv()
        index_map = self.get_item_counts_from_index_stats()
        self.log.info(f"kv_map : {kv_map}")
        self.log.info(f"index_map : {index_map}")
        array_indexes = self.get_all_array_index_names()
        self.log.info(f"array_indexes : {array_indexes}")
        error_obj = []
        for kv_dict in kv_map:
            index_name_in_kv_dict, index_count_in_kv_dict = kv_dict['name'], kv_dict['count']
            index_name_only = index_name_in_kv_dict.split('.')[-1]
            if index_name_only in array_indexes:
                continue
            # kv names have no replica suffix, so an exact match hits instance-0 (the base replica).
            # If instance-0 is missing (e.g. its node dropped out mid-build), fall back to any
            # surviving replica whose name strips to the same base, using it as the representative
            # instance for the KV comparison. Cross-replica consistency is validated separately in
            # validate_replica_indexes_item_counts.
            matched_index_name = index_count_in_index_dict = None
            for index_dict in index_map:
                base_name = re.sub(r' \(replica \d+\)$', '', index_dict['name'])
                if index_name_in_kv_dict == index_dict['name']:
                    matched_index_name, index_count_in_index_dict = index_dict['name'], index_dict['count']
                    break
                if index_name_in_kv_dict == base_name and index_count_in_index_dict is None:
                    matched_index_name, index_count_in_index_dict = index_dict['name'], index_dict['count']
            if index_count_in_index_dict is None:
                self.log.error(f"Index {index_name_in_kv_dict} present in kv map but missing from index stats map "
                                f"(likely an incomplete/failed index build or unavailable index node)")
                error_obj.append({'error': f"Index {index_name_in_kv_dict} not found in index stats map"})
                continue
            if index_count_in_index_dict != index_count_in_kv_dict:
                error = {}
                self.log.error(f"Counts are index map {index_count_in_index_dict} (instance '{matched_index_name}') kv map {index_count_in_kv_dict} for index {index_name_in_kv_dict}")
                error['error'] = f"Counts for index {index_name_in_kv_dict} don't match. index map count {index_count_in_index_dict} (instance '{matched_index_name}') kv map count {index_count_in_kv_dict}"
                error_obj.append(error)
        if error_obj:
            self.log.info(f"{error_obj}")
            raise Exception(f"Counts don't match for the following indexes: {error_obj}")

    def wait_until_rebalance_cleanup(self, timeout=1800):
        nodes_list = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        time_end, all_nodes_cleaned_up = time.time() + timeout, False
        while time.time() < time_end and not all_nodes_cleaned_up:
            nodes_cleaned_up = []
            for node in nodes_list:
                node_rest = RestConnection(node)
                content = node_rest.get_index_rebalance_token_cleanup_status()
                if content:
                    self.log.info(f"Cleanup status {content}")
                    if content == 'done':
                        nodes_cleaned_up.append(node)
                self.sleep(10)
            if len(nodes_cleaned_up) == len(nodes_list):
                all_nodes_cleaned_up = True
                break
            self.sleep(30)
        return all_nodes_cleaned_up
    def get_all_array_index_names(self):
        """Returns a list of all array indexes in the cluster
        """
        array_indexes = []
        index_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(index_node)
        index_metadata = rest.get_indexer_metadata()['status']
        for index in index_metadata:
            # Check if index definition contains array indexing syntax like ALL or DISTINCT
            defn_lower = index['definition'].lower()
            if 'all' in defn_lower or 'distinct' in defn_lower:
                array_indexes.append(index['name'])
        return array_indexes

    def get_all_primary_index_names(self):
        """Returns a list of all primary indexes in the cluster
        """
        primary_index = []
        index_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(index_node)
        index_metadata = rest.get_indexer_metadata()['status']
        for index in index_metadata:
            # Check if index definition contains primary indexing syntax like PRIMARY
            if 'definition' in index and ('isPrimary' in index):
                primary_index.append(index['name'])
        return primary_index

    def get_all_bhive_index_names(self):
        """Returns a list of all bhive indexes in the cluster
        """
        bhive_index = []
        index_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(index_node)
        index_metadata = rest.get_indexer_metadata()['status']
        for index in index_metadata:
            # Check if index definition contains bhive indexing syntax like VECTOR
            # TODO to make tweak to validation once https://jira.issues.couchbase.com/browse/MB-66285 is fixed(done)
            if 'definition' in index and index['indexType'] in ["bhive", "Hyperscale Vector Index"]:
                bhive_index.append(index['name'])
        return bhive_index

    def get_all_composite_index_names(self):
        """Returns a list of all composite vector indexes in the cluster.
        
        Composite vector indexes are plasma-based indexes that contain vector fields.
        Identified by:
        - Dense composite: 'similarity' and 'dimension' in definition
        - Sparse composite: 'SPARSE VECTOR' in definition
        
        Note: BHIVE indexes have indexType 'Hyperscale Vector Index', not 'plasma',
        so they are naturally excluded by the indexType check.
        """
        composite_index = []
        index_node = self.get_nodes_from_services_map(service_type="index")
        rest = RestConnection(index_node)
        index_metadata = rest.get_indexer_metadata()['status']
        for index in index_metadata:
            if 'definition' not in index or index['indexType'] != "plasma":
                continue
            definition = index['definition']
            is_dense_composite = 'similarity' in definition and 'dimension' in definition
            is_sparse_composite = 'SPARSE VECTOR' in definition.upper()
            if is_dense_composite or is_sparse_composite:
                composite_index.append(index['name'])
        return composite_index

    def get_storage_stats_map(self, node):
        """
        Fetches index storage stats from /stats/storage endpoint
        Args:
            node: Node to fetch stats from
        Returns:
            List of dictionaries containing storage stats for each index
        """
        rest = RestConnection(node)
        api = f"/api/v1/stats/storage"
        status, content, _ = rest.http_request(api)
        if not status:
            raise Exception(f"Error getting storage stats: {content}")
        storage_stats = json.loads(content)
        index_stats = []
        # Process and format the storage stats
        for index_path, stats in storage_stats.items():
            if '_system:' in index_path:
                continue
            for index_name, index_stats in stats.items():
                stat_obj = {
                    "name": f"{index_path}:{index_name}",
                    "mainstore_count": index_stats.get("MainStore", {}).get("items_count", 0),
                    "backstore_count": index_stats.get("BackStore", {}).get("items_count", 0)
                }
                index_stats.append(stat_obj)
        return index_stats

    def backstore_mainstore_check(self):
        # Get all index nodes in the cluster
        idx_node_list = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        # Exclude all array indexes
        ignore_count_index_list = self.get_all_array_index_names()
        primary_index_list = self.get_all_primary_index_names()
        bhive_index_list = self.get_all_bhive_index_names()
        errors = []
        for node in idx_node_list:
            self.log.info(f"Checking stats for node {node}")
            indexer_rest = RestConnection(node)
            content = indexer_rest.get_index_storage_stats()
            for index in list(content.values()):
                for index_name, stats in index.items():
                    self.log.info(f"checking for index {index_name}")
                    if index_name in primary_index_list:
                        continue
                    if index_name in ignore_count_index_list or "BackStore" not in stats:
                        continue
                    if index_name in bhive_index_list:
                        key = "item_count"
                    else:
                        key = "items_count"
                    if stats["MainStore"][key] != stats["BackStore"][key]:
                        self.log.info(f"Index map as seen during backstore_mainstore_check is {stats}")
                        self.log.error(f"Item count mismatch in backstore and mainstore for {index_name}")
                        errors_obj = dict()
                        errors_obj["type"] = "mismatch in backstore and mainstore"
                        errors_obj["index_name"] = index_name
                        errors_obj["mainstore_count"] = stats["MainStore"][key]
                        errors_obj["backstore_count"] = stats["BackStore"][key]
                        errors.append(errors_obj)
        if len(errors) > 0:
            return errors
        else:
            self.log.info("backstore_mainstore_check passed. No discrepancies seen.")

    def _validate_staging_directories_cleaned(self):
        """
        Validates staging directories cleanup semantics after a cancelled rebalance.

        Rules:
        - Check both paths under the indexer storage directory on each index node:
          1) <storage_dir>/@bhive/staging2
          2) <storage_dir>/staging2
        - For each path:
          - If directory does not exist -> OK
          - If directory exists -> must be empty (no files or subdirectories)
        """
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for node in index_nodes:
            rest = RestConnection(node)
            storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
            shell = RemoteMachineShellConnection(node)
            try:
                for rel_path in ["@bhive/staging2", "staging2"]:
                    abs_path = f"{storage_dir}/{rel_path}"
                    # Check if directory exists
                    out, err = shell.execute_command(f"[ -d '{abs_path}' ] && echo EXISTS || echo MISSING")
                    exists = (len(out) > 0 and out[0].strip() == 'EXISTS')
                    if not exists:
                        self.log.info(f"Node {node.ip}: {abs_path} MISSING -> OK")
                        continue
                    # If exists, ensure no files exist (empty directories are allowed)
                    out, err = shell.execute_command(f"find '{abs_path}' -type f 2>/dev/null | wc -l")
                    try:
                        file_count = int(out[0].strip()) if out else 0
                    except Exception:
                        file_count = 0
                    if file_count == 0:
                        self.log.info(f"Node {node.ip}: {abs_path} exists but has no files -> OK")
                    else:
                        raise Exception(f"Node {node.ip}: {abs_path} not cleaned. File count={file_count}")
            finally:
                shell.disconnect()

    def check_storage_directory_cleaned_up(self, threshold_gb=0.05):
        """
        Checks if storage directory is cleaned up
        Args:
            threshold_gb (float): Maximum allowed storage space in GB (default: 0.025 GB or ~25MB)
        """
        idx_node_list = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        for node in idx_node_list:
            rest = RestConnection(node)
            storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
            used_space_indexer_metadata = self.get_storage_directory_used_space(node, f"{storage_dir}/metadata_repo_v2")
            # in case if the metadata directory no longer exists
            if used_space_indexer_metadata is None:
                used_space_indexer_metadata = 0.0
            used_space = self.get_storage_directory_used_space(node, storage_dir)
            #this is for checking in general the indexer directory size a warning is logged
            if used_space > threshold_gb:
                self.log.error(f"Storage directory {storage_dir} on {node} is not empty. Used space: {used_space} GB (threshold: {threshold_gb} GB)")
                raise Exception(f"Storage directory {storage_dir} on {node} is not empty. Used space: {used_space} GB (threshold: {threshold_gb} GB)")
            '''
            As a result of https://jira.issues.couchbase.com/browse/MB-70239 the size of the metadata folder is being excluded from the calculation of space left
            post index dropping.
            Update - now as a result of providing an api from indexing service to trigger compaction on magma stores the below check will be disabled
            '''
            # if used_space-used_space_indexer_metadata > threshold_gb:
            #     self.log.error(f"Storage directory {storage_dir} on {node} is not empty. Used space: {used_space} GB (threshold: {threshold_gb} GB)")
            #     raise Exception(f"Storage directory {storage_dir} on {node} is not empty. Used space ignoring metadata folder: {used_space-used_space_indexer_metadata} GB (threshold: {threshold_gb} GB)")

    def get_storage_directory_used_space(self, node, storage_dir):
        """
        Fetches used space for storage directory
        Returns:
            Used space in GB
        """
        shell = RemoteMachineShellConnection(node)
        try:
            # Use du command to get specific directory size in MB
            output, error = shell.execute_command(f"du -s --block-size=1M {storage_dir} | cut -f1")
            if error or not output:
                self.log.error(f"Error getting disk space for {storage_dir}: {error}")
            # Get detailed file sizes in the storage directory
            detailed_output, detailed_error = shell.execute_command(f"du -ah {storage_dir} 2>/dev/null | sort -hr")
            if detailed_error:
                self.log.info(f"Could not get detailed file sizes for {storage_dir}: {detailed_error}")
            else:
                self.log.info(f"Storage directory {storage_dir} file sizes:")
                for line in detailed_output:
                    self.log.info(f"  {line}")
            used_space_mb = int(output[0])  # Size in MB
            used_space = used_space_mb / 1024.0  # Convert MB to GB
        except Exception as e:
            self.log.error(f"Error getting storage directory used space: {str(e)}")
            used_space = None
        finally:
            shell.disconnect()
        return used_space

    def get_staging_directory_contents(self, node, storage_dir):
        """
        Lists all files recursively in the storage directory
        Returns:
            List of file paths
        """
        shell = RemoteMachineShellConnection(node)
        try:
            # List all files recursively in the storage directory
            storage_dir = f"{storage_dir}/staging2"
            if not os.path.exists(storage_dir):
                self.log.info(f"Storage directory {storage_dir} does not exist")
                return []
            output, error = shell.execute_command(f"find {storage_dir} -type f 2>/dev/null")
            if error or not output:
                self.log.error(f"Error listing files in {storage_dir}: {error}")
            # Return the list of files
            return output
        except Exception as e:
            self.log.error(f"Error listing files in storage directory: {str(e)}")
            return None
        finally:
            shell.disconnect()

    def drop_all_indexes(self):
        """
        Drops all indexes in the cluster except system indexes
        """
        self.log.info("Dropping all indexes...")
        query_node = self.get_nodes_from_services_map(service_type="n1ql")
        query = "SELECT bucket_id, scope_id, keyspace_id, name FROM system:all_indexes WHERE `using`='gsi'"
        result = self.n1ql_helper.run_cbq_query(query=query, server=query_node)
        self.log.info(f"Result for drop_all_indexes: {result}")
        for index in result['results']:
            try:
                if 'bucket_id' not in index:
                    bucket = index['keyspace_id']
                    scope = '_default'
                    collection = '_default'
                else:
                    bucket = index['bucket_id']
                    collection = index.get('keyspace_id', '_default')
                    scope = index.get('scope_id', '_default')
                index_name = index['name']
                drop_query = f"DROP INDEX `{index_name}` ON default:`{bucket}`.`{scope}`.`{collection}`"
                self.log.info(f"Executing: {drop_query}")
                self.n1ql_helper.run_cbq_query(query=drop_query, server=query_node)
            except Exception as e:
                self.log.error(f"Error dropping index {index_name}: {str(e)}")
        self.log.info("Finished dropping indexes")

    def validate_replica_indexes_item_counts(self):
        """
        Gets item counts for all replica indexes and validates counts match across replicas.
        Handles both regular and partitioned indexes.
        Returns:
            List of dictionaries containing any mismatches found between replica counts
        """
        errors = []
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = RestConnection(indexer_nodes[0])
        index_metadata = rest.get_indexer_metadata()['status']

        # Group indexes by definition ID to compare replicas
        defn_groups = {}
        for index in index_metadata:
            if '_system:' in index['bucket']:
                continue
            defn_id = index['defnId']
            if defn_id not in defn_groups:
                defn_groups[defn_id] = []
            defn_groups[defn_id].append(index)

        # Compare counts across replicas
        for defn_id, replicas in defn_groups.items():
            if len(replicas) <= 1:  # Skip non-replica indexes
                continue

            # Get counts for each replica
            replica_counts = {}
            for replica in replicas:
                index_name = replica['name']
                bucket = replica['bucket']
                scope = replica.get('scope', '_default')
                collection = replica.get('collection', '_default')
                replica_id = replica['replicaId']
                is_partitioned = 'partitionId' in replica

                # Initialize count for this replica
                if replica_id not in replica_counts:
                    replica_counts[replica_id] = {
                        'name': index_name,
                        'count': 0,
                        'nodes': set(),
                        'is_partitioned': is_partitioned
                    }

                # Get stats from all nodes for partitioned indexes, or hosting node for non-partitioned
                for node in indexer_nodes:
                    rest = RestConnection(node)
                    stats = rest.get_index_stats()
                    index_key = f"default:{bucket}.{scope}.{collection}"

                    if index_key in stats:
                        # For partitioned indexes, need to look for partition suffixes
                        matching_indexes = []
                        for stat_index in stats[index_key]:
                            if is_partitioned:
                                # Match base name for partitioned indexes
                                if stat_index.startswith(index_name + " "):
                                    matching_indexes.append(stat_index)
                            elif stat_index == index_name:
                                matching_indexes.append(stat_index)

                        # Sum up counts across all partitions/replicas on this node
                        for matching_index in matching_indexes:
                            if matching_index in stats[index_key]:
                                count = stats[index_key][matching_index].get('items_count', 0)
                                replica_counts[replica_id]['count'] += count
                                replica_counts[replica_id]['nodes'].add(node.ip)

            # Compare counts between replicas
            if len(replica_counts) > 1:
                base_count = None
                for replica_id, info in replica_counts.items():
                    if base_count is None:
                        base_count = info['count']
                    elif info['count'] != base_count:
                        error = {
                            'definition_id': defn_id,
                            'index_name': replicas[0]['name'],  # Base index name
                            'is_partitioned': info['is_partitioned'],
                            'mismatches': replica_counts,
                            'error': f"Replica counts don't match for index {replicas[0]['name']}"
                        }
                        self.log.error(f"Count mismatch found for index {replicas[0]['name']}: {replica_counts}")
                        errors.append(error)
                        break

                # Log the successful comparison
                self.log.info(f"Index {replicas[0]['name']} counts: {replica_counts}")
        return errors

    def validate_no_pending_mutations(self, timeout=1800):
        """
        Validates that there are no pending mutations by checking num_docs_pending stats.
        Retries for specified timeout period.

        Args:
            timeout (int): Maximum time in seconds to wait for pending mutations to clear

        Returns:
            bool: True if no pending mutations found, False otherwise
        """
        end_time = time.time() + timeout
        while time.time() < end_time:
            indexer_node = self.get_nodes_from_services_map(service_type="index")
            rest = RestConnection(indexer_node)
            index_stats = rest.get_index_stats()
            pending_mutations = []

            for bucket, indexes in index_stats.items():
                for index, stats in indexes.items():
                    for key, val in stats.items():
                        if 'num_docs_pending' in key and val > 0:
                            pending_mutations.append(f"{bucket}.{index}.{key}:{val}")

            if not pending_mutations:
                return True

            self.log.info(f"Docs still pending: {pending_mutations}")
            time.sleep(60)

        self.log.error(f"Mutations still pending after {timeout} seconds")
        return False

    def validate_memory_released(self, timeout=300, threshold_ratio=0.4):
        """
        Validates that memory has been properly freed up after index operations
        across all index nodes.

        Args:
            timeout (int): Maximum time in seconds to wait for memory to be released
            threshold_ratio (float): Maximum acceptable ratio of memory_rss/memory_total
                                (e.g., 0.1 means RSS should be below 10% of total)
        Returns:
            bool: True if memory has been properly released on all nodes, False otherwise
        """
        end_time = time.time() + timeout
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        while time.time() < end_time:
            high_memory_nodes = []

            for node in indexer_nodes:
                rest = RestConnection(node)
                index_stats = rest.get_all_index_stats()

                # Get memory stats for this node
                memory_rss = index_stats.get('memory_rss', 0)
                memory_total = index_stats.get('memory_total', 0)

                if memory_total > 0:  # Avoid division by zero
                    ratio = memory_rss / memory_total
                    if ratio > threshold_ratio:
                        high_memory_nodes.append((node.ip, ratio * 100))

            if not high_memory_nodes:
                return True

            self.log.info(f"Memory still high on nodes: {', '.join([f'{ip}:{ratio:.1f}%' for ip, ratio in high_memory_nodes])}")
            time.sleep(5)

        self.log.error(f"Memory not properly released on nodes {high_memory_nodes} after {timeout} seconds")
        return False

    def validate_cpu_normalized(self, timeout=300, threshold_ratio=0.1):
        """
        Validates that CPU usage has returned to normal levels after index operations
        across all index nodes.

        Args:
            timeout (int): Maximum time in seconds to wait for CPU to normalize
            threshold_percent (float): Maximum acceptable CPU utilization percentage
                                    (e.g., 10 means CPU should be below 10%)
        Returns:
            bool: True if CPU usage is below threshold on all nodes, False otherwise
        """
        end_time = time.time() + timeout
        indexer_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        while time.time() < end_time:
            high_cpu_nodes = []

            for node in indexer_nodes:
                rest = RestConnection(node)
                index_stats = rest.get_all_index_stats()

                # Get CPU stats for this node
                cpu_utilization = index_stats.get('cpu_utilization', 0)
                num_cpu_core = index_stats.get('num_cpu_core', 0)
                if num_cpu_core > 0:
                    utilization_ratio = cpu_utilization / (num_cpu_core * 100)

                if utilization_ratio > threshold_ratio:
                    high_cpu_nodes.append((node.ip, cpu_utilization))

            if not high_cpu_nodes:
                return True

            self.log.info(f"CPU still high on nodes: {', '.join([f'{ip}:{cpu:.1f}%' for ip, cpu in high_cpu_nodes])}")
            time.sleep(5)

        self.log.error(f"CPU usage remained high on nodes {high_cpu_nodes} after {timeout} seconds")
        return False

    def run_system_failure_scenario(self):
        """
        Simulates different system failure scenarios for testing.
        The specific scenario is controlled by self.system_failure_scenario parameter.
        """
        self.cleanup_info = {}  # Single variable to store all cleanup information
        if not hasattr(self, 'system_failure_scenario'):
            return

        self.log.info(f"Running system failure scenario: {self.system_failure_scenario}")

        if self.system_failure_scenario == "disk_full":
            self.cleanup_info = self.fill_up_disk(disk_fill_percent=90)

        elif self.system_failure_scenario == "lower_file_descriptor_limit":
            self.cleanup_info = self.lower_file_descriptor_limit()

        elif self.system_failure_scenario == "limit_open_files":
            self.cleanup_info = self.limit_open_files()

        elif self.system_failure_scenario == "rename_2i_data_files":
            self.cleanup_info = self.rename_2i_data_files()

        elif self.system_failure_scenario == "remove_folder_permissions":
            self.cleanup_info = self.revoke_folder_permissions()

        elif self.system_failure_scenario == "simulate_disk_corruption":
            self.cleanup_info = self.simulate_disk_corruption()

        elif self.system_failure_scenario == "clock_skew":
            self.cleanup_info = self.skew_node_clocks()
        elif self.system_failure_scenario == "run_stress_tool":
            self.run_stress_tool()
        else:
            self.log.warning(f"Unknown system failure scenario: {self.system_failure_scenario}")

    def cleanup_post_failure_scenario(self):
        """
        Cleans up the system after the failure scenario has been run.
        """
        if self.cleanup_info:
            if self.system_failure_scenario == "rename_2i_data_files":
                self.restore_2i_data_files(self.cleanup_info)
            elif self.system_failure_scenario == "remove_folder_permissions":
                self.restore_folder_permissions(self.cleanup_info)
            elif self.system_failure_scenario == "simulate_disk_corruption":
                self.restore_corrupted_files(self.cleanup_info)
            elif self.system_failure_scenario == "run_stress_tool":
                self.kill_stress_tool()
            elif self.system_failure_scenario == "clock_skew":
                for node, cleanup_commands in self.cleanup_info.items():
                    shell = RemoteMachineShellConnection(node)
                    try:
                        for cmd in cleanup_commands:
                            shell.execute_command(cmd)
                    finally:
                        shell.disconnect()
            else:
                for node, cleanup_cmd in self.cleanup_info.items():
                    shell = RemoteMachineShellConnection(node)
                    try:
                        shell.execute_command(cleanup_cmd)
                    finally:
                        shell.disconnect()

    def install_tools(self):
        nodes = self.servers
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            shell.execute_command(command='apt-get install -qq -y stress-ng > /dev/null && echo 1 || echo 0',
                                get_pty=True)
            shell.execute_command(command='apt-get install -qq -y stress > /dev/null && echo 1 || echo 0', get_pty=True)
            shell.execute_command(command='apt-get install -qq -y sysstat > /dev/null && echo 1 || echo 0',
                                get_pty=True)
            shell.execute_command(command='apt-get install -qq -y iptables > /dev/null && echo 1 || echo 0',
                                get_pty=True)

    def run_stress_tool(self, stress_factor=0.25, timeout=1800):
        nodes_all = self.servers
        shell = RemoteMachineShellConnection(nodes_all[0])
        free_mem_cmd = "free -m | awk 'NR==2 {print $4}'"
        output, error = shell.execute_command(free_mem_cmd)
        free_mem_in_mb = int(output[0])
        ram = math.floor(free_mem_in_mb * stress_factor)
        num_cpu_cmd = "grep -c ^processor /proc/cpuinfo"
        output, error = shell.execute_command(num_cpu_cmd)
        num_cpu = int(output[0])
        cpu = math.floor(num_cpu * stress_factor)
        cmd = f'stress --cpu {cpu} --vm-bytes {ram}M --vm 1 --timeout {timeout} -d 1 & > /dev/null && echo 1 || echo 0'
        self.log.info(f"Will run this command to simulate CPU and memory stress {cmd}")
        with ThreadPoolExecutor() as executor_main:
            for node in nodes_all:
                shell = RemoteMachineShellConnection(node)
                executor_main.submit(shell.execute_command, cmd)

    def kill_stress_tool(self):
        nodes = self.servers
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            shell.execute_command('pkill stress')
            shell.execute_command('pkill iotop')

    def _kill_indexer_on_all_nodes(self, step_prefix=""):
        """
        Kill indexer process on all index nodes.

        Args:
            step_prefix: Prefix for logging
        """
        try:
            index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
            self.log.info(f"{step_prefix}Killing indexer process on {len(index_nodes)} index nodes...")

            for index_node in index_nodes:
                self.log.info(f"{step_prefix}Killing indexer on node {index_node.ip}...")
                self._kill_all_processes_index(index_node)

            self.log.info(f"{step_prefix}Indexer process killed on all {len(index_nodes)} index nodes")
        except Exception as e:
            self.log.warning(f"{step_prefix}Failed to kill indexer on some nodes: {str(e)}")

    def fill_up_disk(self, disk_fill_percent=10):
        self.log.info("Will check the disk usage on all indexer nodes")
        nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = RestConnection(nodes[0])
        storage_dir = os.path.dirname((rest.get_indexer_internal_stats()['indexer.storage_dir']))
        cmd_device = f"df -P -T {storage_dir} | tail -n +2 | awk '{{print $1}}'"
        DUMMY_FILE_NAME = 'DUMMY_FILE_DELETE_IF_STILL_PRESENT'
        nodes_paths_dict = {}
        for node in nodes:
            shell = RemoteMachineShellConnection(node)
            self.log.info(f"Cmd to find the device {cmd_device}")
            output, error = shell.execute_command(cmd_device)
            device = output[0]
            self.log.info(f"Device {device}")
            empty_space_cmd = f"df -P -T -h {device} | tail -n +2 | awk '{{print $5}}'"
            output, error = shell.execute_command(empty_space_cmd)
            self.log.info(f"Cmd to find empty space {empty_space_cmd}")
            space = float(output[0].rstrip("G"))
            self.log.info(f"Empty space {space}")
            space_to_fill = math.floor(disk_fill_percent * space * 1024 / 100)
            self.log.info(f"space_to_fill is  {space_to_fill}")
            cmd_disk_fill_up = fr"dd if={device} of={storage_dir}/{DUMMY_FILE_NAME} bs=1M count={space_to_fill}"
            self.log.info(f"cmd_disk_fill_up is  {cmd_disk_fill_up}")
            shell.execute_command(cmd_disk_fill_up, timeout=3600)
            nodes_paths_dict[node] = f"rm -f {storage_dir}/{DUMMY_FILE_NAME}"
        return nodes_paths_dict

    def delete_dummy_files(self, nodes_paths_dict):
        for item in nodes_paths_dict:
            shell = RemoteMachineShellConnection(item)
            shell.execute_command(nodes_paths_dict[item])

    def run_disk_usage_tool(self, event, timeout=1800):
        self.log.info("Will check the disk usage on all indexer nodes")
        nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        rest = RestConnection(nodes[0])
        storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
        cmd_device = f"df -P -T {storage_dir} | tail -n +2 | awk '{{print $1}}'"
        time_now = time.time()
        while not event.is_set() and time.time() - time_now < timeout:
            for node in nodes:
                shell = RemoteMachineShellConnection(node)
                output, error = shell.execute_command(cmd_device)
                device = output[0]
                self.log.info(f"The physical device is {device}")
                shell.execute_command(f"iostat -dkxyN 1 1 {device} | grep -v '^$' | tail -n 2")
                output, error = shell.execute_command(f"iostat -dkxyN 1 1 {device} | grep -v '^$' | tail -n 2")
                disk_output = output[0]
                print(f"Disk output as seen on {node.ip} is {disk_output}")
                time.sleep(60)

    def lower_file_descriptor_limit(self, limit=256):
        """
        Lowers the file descriptor limit on all index nodes to simulate resource constraints.
        Returns a dict mapping nodes to their cleanup commands.

        Args:
            limit (int): The new file descriptor limit to set (default: 256)
        Returns:
            dict: Mapping of nodes to cleanup commands that restore original limits
        """
        self.log.info(f"Lowering file descriptor limit to {limit} on index nodes")
        nodes_cleanup_dict = {}
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        for node in index_nodes:
            shell = RemoteMachineShellConnection(node)
            try:
                # Get current limits to use in cleanup command
                cmd = "ulimit -n"
                output, error = shell.execute_command(cmd)
                original_limit = int(output[0])
                self.log.info(f"Current file descriptor limit on {node.ip}: {original_limit}")
                # Set new lower limit
                cmd = f"ulimit -n {limit}"
                shell.execute_command(cmd)
                # Verify new limit
                cmd = "ulimit -n"
                output, error = shell.execute_command(cmd)
                new_limit = int(output[0])
                self.log.info(f"New file descriptor limit on {node.ip}: {new_limit}")

                if new_limit != limit:
                    self.log.error(f"Failed to set file descriptor limit on {node.ip}. Expected: {limit}, Got: {new_limit}")
                # Store cleanup command to restore original limit
                nodes_cleanup_dict[node] = f"ulimit -n {original_limit}"
            except Exception as e:
                self.log.error(f"Error setting file descriptor limit on {node.ip}: {str(e)}")
            finally:
                shell.disconnect()
        return nodes_cleanup_dict

    def limit_open_files(self, limit=256):
        """
        Limits the number of open files on all index nodes by modifying /etc/security/limits.conf.
        Returns a dict mapping nodes to their cleanup commands.

        Args:
            limit (int): The new open files limit to set (default: 256)
        Returns:
            dict: Mapping of nodes to cleanup commands that restore original limits
        """
        self.log.info(f"Setting open files limit to {limit} on index nodes")
        nodes_cleanup_dict = {}
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        for node in index_nodes:
            shell = RemoteMachineShellConnection(node)
            try:
                # Backup original limits.conf
                cmd = "cp /etc/security/limits.conf /etc/security/limits.conf.bak"
                shell.execute_command(cmd)

                # Get current open files limit
                cmd = "cat /proc/sys/fs/file-max"
                output, error = shell.execute_command(cmd)
                original_limit = int(output[0])
                self.log.info(f"Current open files limit on {node.ip}: {original_limit}")

                # Add new limits to limits.conf
                limits_entry = f"""
                *         hard    nofile      {limit}
                *         soft    nofile      {limit}
                root      hard    nofile      {limit}
                root      soft    nofile      {limit}
                """
                cmd = f"echo '{limits_entry}' >> /etc/security/limits.conf"
                shell.execute_command(cmd)

                # Apply new limits
                cmd = f"sysctl -w fs.file-max={limit}"
                shell.execute_command(cmd)

                # Verify new limit
                cmd = "cat /proc/sys/fs/file-max"
                output, error = shell.execute_command(cmd)
                new_limit = int(output[0])
                self.log.info(f"New open files limit on {node.ip}: {new_limit}")

                if new_limit != limit:
                    self.log.error(f"Failed to set open files limit on {node.ip}. Expected: {limit}, Got: {new_limit}")

                # Store cleanup command to restore original config
                cleanup_cmd = "mv /etc/security/limits.conf.bak /etc/security/limits.conf; "
                cleanup_cmd += f"sysctl -w fs.file-max={original_limit}"
                nodes_cleanup_dict[node] = cleanup_cmd

            except Exception as e:
                self.log.error(f"Error setting open files limit on {node.ip}: {str(e)}")
            finally:
                shell.disconnect()

        return nodes_cleanup_dict

    def rename_2i_data_files(self, rename_pattern="corrupted_%s"):
        """
        Renames all folders/files under the 2i data directory to simulate corruption scenarios.

        Args:
            rename_pattern (str): Pattern to use when renaming files. Default: "corrupted_%s"
                                The %s will be replaced with original filename

        Returns:
            dict: Mapping of nodes to lists of original->new filename pairs for cleanup
        """
        self.log.info(f"Renaming files in 2i data directory using pattern: {rename_pattern}")
        nodes_files_map = {}
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        for node in index_nodes:
            try:
                shell = RemoteMachineShellConnection(node)
                rest = RestConnection(node)

                # Get storage directory path
                storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
                renamed_files = []

                # Find all files/directories under storage directory
                cmd = f"find {storage_dir} -mindepth 1"
                output, error = shell.execute_command(cmd)

                if error:
                    self.log.error(f"Error finding files in 2i directory on {node.ip}: {error}")
                    continue

                # Sort in reverse order to handle nested directories correctly
                items = sorted([item.strip() for item in output if item.strip()], reverse=True)

                # Select N random items to rename
                num_files = min(len(items), 5)  # Default to 5 files if not specified
                items_to_rename = random.sample(items, num_files)

                # Rename selected files/directories
                for item in items_to_rename:
                    try:
                        dirname = os.path.dirname(item)
                        basename = os.path.basename(item)
                        new_name = os.path.join(dirname, rename_pattern % basename)

                        cmd = f"mv {item} {new_name}"
                        output, error = shell.execute_command(cmd)

                        if error:
                            self.log.error(f"Error renaming {item} on {node.ip}: {error}")
                            continue

                        renamed_files.append((item, new_name))
                        self.log.info(f"Renamed on {node.ip}: {item} -> {new_name}")

                    except Exception as e:
                        self.log.error(f"Error renaming {item} on {node.ip}: {str(e)}")

                if renamed_files:
                    nodes_files_map[node] = renamed_files

            except Exception as e:
                self.log.error(f"Error processing node {node.ip}: {str(e)}")
            finally:
                shell.disconnect()

        return nodes_files_map

    def restore_2i_data_files(self, nodes_files_map):
        """
        Restores previously renamed 2i data files to their original names.

        Args:
            nodes_files_map (dict): Mapping of nodes to lists of original->new filename pairs
                                  as returned by rename_2i_data_files()
        """
        self.log.info("Restoring renamed 2i data files")

        for node, renamed_files in nodes_files_map.items():
            try:
                shell = RemoteMachineShellConnection(node)

                # Sort in reverse order to handle nested directories correctly
                for original, renamed in sorted(renamed_files, reverse=True):
                    try:
                        cmd = f"mv {renamed} {original}"
                        output, error = shell.execute_command(cmd)

                        if error:
                            self.log.error(f"Error restoring {renamed} to {original} on {node.ip}: {error}")
                            continue

                        self.log.info(f"Restored on {node.ip}: {renamed} -> {original}")

                    except Exception as e:
                        self.log.error(f"Error restoring {renamed} to {original} on {node.ip}: {str(e)}")

            except Exception as e:
                self.log.error(f"Error connecting to node {node.ip}: {str(e)}")
            finally:
                shell.disconnect()

    def revoke_folder_permissions(self, permission="000"):
        """
        Revokes permissions on all folders/files under the 2i data directory.

        Args:
            permission (str): Permission string in octal format (default: "000" for no permissions)

        Returns:
            dict: Mapping of nodes to lists of paths and their original permissions for cleanup
        """
        self.log.info(f"Revoking permissions in 2i data directory using permission: {permission}")
        nodes_perms_map = {}
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        for node in index_nodes:
            try:
                shell = RemoteMachineShellConnection(node)
                rest = RestConnection(node)
                # Get storage directory path
                storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
                modified_paths = []
                # Find all files/directories under storage directory
                cmd = f"find {storage_dir} -mindepth 1"
                output, error = shell.execute_command(cmd)
                if error:
                    self.log.error(f"Error finding files in 2i directory on {node.ip}: {error}")
                    continue
                # Sort in reverse order to handle nested directories correctly
                items = sorted([item.strip() for item in output if item.strip()], reverse=True)
                # Change permissions for each file/directory
                for item in items:
                    try:
                        # Get original permissions
                        cmd = f"stat -c %a {item}"
                        output, error = shell.execute_command(cmd)
                        if error:
                            self.log.error(f"Error getting permissions for {item} on {node.ip}: {error}")
                            continue

                        original_perm = output[0]

                        # Change permissions
                        cmd = f"chmod {permission} {item}"
                        output, error = shell.execute_command(cmd)

                        if error:
                            self.log.error(f"Error changing permissions for {item} on {node.ip}: {error}")
                            continue

                        modified_paths.append((item, original_perm))
                        self.log.info(f"Changed permissions on {node.ip}: {item} from {original_perm} to {permission}")

                    except Exception as e:
                        self.log.error(f"Error modifying permissions for {item} on {node.ip}: {str(e)}")
                if modified_paths:
                    nodes_perms_map[node] = modified_paths

            except Exception as e:
                self.log.error(f"Error processing node {node.ip}: {str(e)}")
            finally:
                shell.disconnect()
        return nodes_perms_map

    def restore_folder_permissions(self, nodes_perms_map):
        """
        Restores previously modified permissions of 2i data files to their original values.

        Args:
            nodes_perms_map (dict): Mapping of nodes to lists of paths and their original permissions
                                as returned by revoke_folder_permissions()
        """
        self.log.info("Restoring permissions of 2i data files")

        for node, modified_paths in nodes_perms_map.items():
            try:
                shell = RemoteMachineShellConnection(node)

                # Sort in reverse order to handle nested directories correctly
                for path, original_perm in sorted(modified_paths, reverse=True):
                    try:
                        cmd = f"chmod {original_perm} {path}"
                        output, error = shell.execute_command(cmd)

                        if error:
                            self.log.error(f"Error restoring permissions for {path} on {node.ip}: {error}")
                            continue

                        self.log.info(f"Restored permissions on {node.ip}: {path} to {original_perm}")

                    except Exception as e:
                        self.log.error(f"Error restoring permissions for {path} on {node.ip}: {str(e)}")

            except Exception as e:
                self.log.error(f"Error connecting to node {node.ip}: {str(e)}")
            finally:
                shell.disconnect()

    def skew_node_clocks(self, skew_minutes=30):
        """
        Introduces clock skew on index nodes by adjusting the system time.
        Note: This is a fallback method that may be less reliable with Xen virtualization.

        Args:
            skew_minutes (int): Number of minutes to skew the clock (positive = forward, negative = backward)
                            Default is 30 minutes ahead

        Returns:
            dict: Mapping of nodes to cleanup commands that restore original time
        """
        self.log.warning("Using fallback clock adjustment method which may be less reliable with Xen virtualization")
        nodes_cleanup_dict = {}
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        for node in index_nodes:
            try:
                shell = RemoteMachineShellConnection(node)

                # Get current time for cleanup
                cmd = "date '+%Y-%m-%d %H:%M:%S'"
                output, error = shell.execute_command(cmd)
                if error:
                    self.log.error(f"Error getting current time on {node.ip}: {error}")
                    continue
                original_time = output[0]
                shell.execute_command("systemctl stop systemd-timesyncd || true")
                shell.execute_command("systemctl stop ntp || true")
                shell.execute_command("systemctl stop ntpd || true")
                shell.execute_command("systemctl stop chronyd || true")
                # Randomize skew within ±skew_minutes range for each node
                node_skew = random.randint(-skew_minutes, skew_minutes)
                if node_skew >= 0:
                    cmd = f"date -s '+{node_skew} minutes'"
                else:
                    cmd = f"date -s '{node_skew} minutes'"

                output, error = shell.execute_command(cmd)
                if error:
                    self.log.error(f"Error adjusting time on {node.ip}: {error}")
                    continue

                # Verify the change
                cmd = "date '+%Y-%m-%d %H:%M:%S'"
                output, error = shell.execute_command(cmd)
                new_time = output[0]
                self.log.info(f"Adjusted clock on {node.ip} from {original_time} to {new_time}")

                # Store cleanup command
                cleanup_cmd_list = ["systemctl start systemd-timesyncd", "systemctl start ntp", "systemctl start ntpd", "systemctl start chronyd"]
                nodes_cleanup_dict[node] = cleanup_cmd_list

            except Exception as e:
                self.log.error(f"Error adjusting clock on {node.ip}: {str(e)}")
            finally:
                shell.disconnect()
        return nodes_cleanup_dict

    def simulate_disk_corruption(self, num_files=5,):
        """
        Simulates disk corruption in index storage files.

        Args:
            num_files (int): Number of files to corrupt

        Returns:
            dict: Mapping of nodes to lists of corrupted files and their backups
        """
        corrupt_file_type = getattr(self, 'corrupt_file_type', 'config')
        nodes_files_map = {}
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)

        for node in index_nodes:
            try:
                shell = RemoteMachineShellConnection(node)
                rest = RestConnection(node)
                corrupted_files = []
                # Get storage directory path
                storage_dir = rest.get_indexer_internal_stats()['indexer.storage_dir']
                # recovery point files corruption
                if corrupt_file_type == "rp":
                    cmd = f"find {storage_dir}/@bhive -path '*/recovery/*' -type f -name 'rp.[0-9]*'"
                # state file corruption
                elif corrupt_file_type == "state_file":
                    cmd = f"find {storage_dir}/@bhive -type f -name 'state.[0-9]*'"
                # config file corruption
                elif corrupt_file_type == "config":
                    cmd = f"find {storage_dir}/@bhive/bhive-shards -type f -name 'config.json'"
                # sstable files corruption
                elif corrupt_file_type == "sstable":
                    cmd = f"find {storage_dir}/@bhive -type f -name 'sstable.[0-9]*'"
                # codebook files corruption
                elif corrupt_file_type == "codebook":
                    cmd = f"find {storage_dir}/@bhive -type f -name '*.codebook'"
                # lss_data files corruption
                elif corrupt_file_type == "lss_data":
                    cmd = f"find {storage_dir}/@bhive -type f -name 'log*'"
                output, error = shell.execute_command(cmd)
                if error:
                    self.log.error(f"Error finding files on {node.ip}: {error}")
                    continue
                storage_files = [f.strip() for f in output if f.strip()]
                if not storage_files:
                    self.log.info(f"No files found in {storage_dir} on {node.ip}")
                    continue

                # Select random files to corrupt
                target_files = random.sample(storage_files, min(num_files, len(storage_files)))

                for target_file in target_files:
                    try:
                        backup_file = f"{target_file}.bak"
                        # Backup original file
                        cmd = f"cp {target_file} {backup_file}"
                        shell.execute_command(cmd)
                            # Get file size
                        cmd = f"stat -c %s {target_file}"
                        output, error = shell.execute_command(cmd)
                        file_size = int(output[0])
                        # Truncate file to random size
                        new_size = random.randint(1, file_size)
                        cmd = f"truncate -s {new_size} {target_file}"
                        shell.execute_command(cmd)
                        corrupted_files.append((target_file, backup_file))
                        self.log.info(f"Corrupted file {target_file} on {node.ip}")
                    except Exception as e:
                        self.log.error(f"Error corrupting file {target_file} on {node.ip}: {str(e)}")

                if corrupted_files:
                    nodes_files_map[node] = corrupted_files

            except Exception as e:
                self.log.error(f"Error corrupting files on {node.ip}: {str(e)}")
            finally:
                shell.disconnect()

        return nodes_files_map

    def restore_corrupted_files(self, nodes_files_map):
        """
        Restores corrupted files from their backups.

        Args:
            nodes_files_map (dict): Mapping of nodes to lists of corrupted files and their backups
                                as returned by simulate_disk_corruption()
        """
        self.log.info("Restoring corrupted files from backups")

        for node, corrupted_files in nodes_files_map.items():
            try:
                shell = RemoteMachineShellConnection(node)

                for corrupted_file, backup_file in corrupted_files:
                    try:
                        # Restore from backup
                        cmd = f"mv {backup_file} {corrupted_file}"
                        output, error = shell.execute_command(cmd)

                        if error:
                            self.log.error(f"Error restoring {corrupted_file} from {backup_file} on {node.ip}: {error}")
                            continue

                        self.log.info(f"Restored {corrupted_file} on {node.ip}")

                    except Exception as e:
                        self.log.error(f"Error restoring {corrupted_file} on {node.ip}: {str(e)}")

            except Exception as e:
                self.log.error(f"Error connecting to node {node.ip}: {str(e)}")
            finally:
                shell.disconnect()

    def get_vector_index_metadata_dict(self):
        """
        Fetches index metadata and returns a dictionary with index details
        Returns:
            dict: Dictionary with index name as key and metadata as nested dict
        """
        index_metadata = {}
        try:
            metadata = self.index_rest.get_indexer_metadata()['status']
            for index in metadata:
                index_name = index.get('indexName', '')
                definition = index.get('definition', '')

                # Extract similarity from WITH clause
                if 'WITH' in definition:
                    # Initialize metadata dict for this index
                    if self.isSparse:
                        index_metadata[index_name] = {
                            'description': None,
                            'train_list': None,
                            'nprobes': None,
                            'sparsejl_dim': None
                        }
                    else:
                        index_metadata[index_name] = {
                            'similarity': None,
                            'description': None,
                            'train_list': None,
                            'nprobes': None
                        }
                    with_clause = definition.split('WITH')[1].strip()
                    try:
                        with_dict = json.loads(with_clause)
                        if self.isSparse:
                            index_metadata[index_name]['sparsejl_dim'] = with_dict.get('sparsejl_dim')
                        else:
                            index_metadata[index_name]['similarity'] = with_dict.get('similarity')
                        index_metadata[index_name]['description'] = with_dict.get('description')
                        index_metadata[index_name]['train_list'] = with_dict.get('train_list')
                        index_metadata[index_name]['nprobes'] = with_dict.get('scan_nprobes')

                    except Exception as e:
                        self.log.error(f"Error processing index {index_name}: {str(e)}")
                        raise
        except Exception as e:
            self.log.error(f"Error getting index metadata: {str(e)}")
            raise
        # Validate that no fields are None
        if self.isSparse:
            required_fields = ['description']
        else:
            required_fields = ['similarity', 'description']
        for index_name, metadata in index_metadata.items():
            for field in required_fields:
                if metadata.get(field) is None:
                    raise Exception(f"Required field '{field}' is missing in index {index_name}")
        return index_metadata

    def form_vector_index_metadata_dict_from_index_definitions(self, index_definitions):
        metadata_dict = {}
        for definition in index_definitions:
            if "primary" in definition.index_name:
                continue
            if self.isSparse:
                metadata_dict[definition.index_name] = {
                    "description": definition.description,
                    "train_list": definition.train_list,
                    "nprobes": definition.scan_nprobes,
                    "sparsejl_dim": getattr(definition, 'sparsejl_dim', None)
                }
            else:
                metadata_dict[definition.index_name] = {
                    "similarity": definition.similarity,
                    "description": definition.description,
                    "train_list": definition.train_list,
                    "nprobes": definition.scan_nprobes
                }
        return metadata_dict

    def get_queries_with_inline_filters(self, select_queries):
        """
        Identifies queries that have inline filtering by comparing WHERE clause conditions
        with index conditions.

        Args:
            select_queries (list): List of select queries to analyze

        Returns:
            dict: Dictionary mapping index names to their corresponding queries with inline filters
                 e.g., {"idx1": "select 1", "idx2": "select 2"}
        """
        result = {}

        for query in select_queries:
            try:
                # Get query explain plan
                explain = self.n1ql_helper.run_cbq_query(
                    query=f"EXPLAIN {query}",
                    server=self.n1ql_node
                )

                plan = explain['results'][0]['plan']

                # Check for Filter operator in explain plan
                if self._has_filter_operator(plan):
                    # Extract index name from plan and map it to the query
                    index_name = self._extract_index_name(plan)
                    if index_name:
                        result[index_name] = query

            except Exception as e:
                self.log.error(f"Error analyzing query for inline filters: {query}")
                self.log.error(f"Error details: {str(e)}")

        return result

    def _extract_index_name(self, plan):
        """
        Recursively extracts the index name from an explain plan by looking for IndexScan operator.

        Args:
            plan (dict): Explain plan or sub-plan to check

        Returns:
            str: Index name if found, None otherwise
        """
        if isinstance(plan, dict):
            # Check if current node is an IndexScan
            if plan.get('#operator', '').startswith('IndexScan'):
                return plan.get('index')

            # Recursively check all values
            for value in plan.values():
                if isinstance(value, (dict, list)):
                    result = self._extract_index_name(value)
                    if result:
                        return result

        # Handle list of child operators
        elif isinstance(plan, list):
            for item in plan:
                result = self._extract_index_name(item)
                if result:
                    return result

        return None

    def _has_filter_operator(self, plan):
        """
        Recursively checks if an explain plan contains a Filter operator.

        Args:
            plan (dict): Explain plan or sub-plan to check

        Returns:
            bool: True if plan contains a Filter operator
        """
        # Check if current node is a Filter operator
        if isinstance(plan, dict):
            if plan.get('#operator') == 'Filter':
                return True

            # Recursively check children
            for key, value in plan.items():
                if isinstance(value, (dict, list)):
                    if self._has_filter_operator(value):
                        return True

        # Check list of child operators
        elif isinstance(plan, list):
            for item in plan:
                if self._has_filter_operator(item):
                    return True

        return False

class ConCurIndexOps():
    def __init__(self):
        self.all_indexes_state = {"created": [], "deleted": [], "defer_build": []}
        self.errors = []
        self.test_fail = False
        self._lock_queue = threading.Lock()
        self.errors_lock_queue = threading.Lock()
        self.create_index_lock = threading.Lock()
        self.ignore_failure = False
        self.stop_create_index = False

    def update_errors(self, error_map):
        with self.errors_lock_queue:
            if not self.ignore_failure:
                self.errors.append(error_map)

    def update_ignore_failure_flag(self, flag):
        with self.errors_lock_queue:
            self.ignore_failure = flag

    def get_ignore_failure_flag(self, flag):
        with self.errors_lock_queue:
            return self.ignore_failure

    def update_stop_create_index(self, flag):
        with self.create_index_lock:
            self.stop_create_index = flag

    def get_stop_create_index(self):
        with self.create_index_lock:
            return self.stop_create_index

    def get_errors(self):
        return self.errors

    def get_delete_index_list(self):
        return self.all_indexes_state["deleted"]

    def get_create_index_list(self):
        return self.all_indexes_state["created"]

    def get_defer_index_list(self):
        return self.all_indexes_state["defer_build"]

    def all_indexes_metadata(self, index_meta=None, operation="create", defer_build=False):
        with self._lock_queue:
            if operation == "create" and defer_build:
                self.all_indexes_state["defer_build"].append(index_meta)
            elif operation == "create":
                self.all_indexes_state["created"].append(index_meta)
            elif operation == "delete" and defer_build:
                try:
                    index = self.all_indexes_state["defer_build"]. \
                        pop(random.randrange(len(self.all_indexes_state["defer_build"])))
                    self.all_indexes_state["deleted"].append(index)
                except Exception as e:
                    index = None
                return index
            elif operation == "delete":
                try:
                    index = self.all_indexes_state["created"]. \
                        pop(random.randrange(len(self.all_indexes_state["created"])))
                    self.all_indexes_state["deleted"].append(index)
                except Exception as e:
                    index = None
                return index
            elif operation == "scan":
                try:
                    index = random.choice(self.all_indexes_state["created"])
                except Exception as e:
                    index = None
                return index
            elif operation == "build":
                try:
                    index = self.all_indexes_state["defer_build"]. \
                        pop(random.randrange(len(self.all_indexes_state["defer_build"])))
                except Exception as e:
                    index = None
                return index

    def build_complete_add_to_create(self, index):
        with self._lock_queue:
            if index is not None:
                self.all_indexes_state["created"].append(index)

    def check_if_indexes_created(self, index_node, defer_build=False):
        indexes_not_created = []
        if defer_build:
            index_list = self.all_indexes_state["defer_build"]
        else:
            index_list = self.all_indexes_state["created"]
        for index in index_list:
            index_created, status = self.check_if_index_created(index_node, index["name"], defer_build)
            if not index_created:
                indexes_not_created.append({"name": index["name"], "status": status})
        return indexes_not_created

    @staticmethod
    def check_if_index_created(index_node, index, defer_build=False):
        index_created = False
        status = None
        rest = RestConnection(index_node)
        index_status = rest.get_index_status()
        for index_info in index_status.values():
            for k, v in index_info.items():
                if k == index:
                    status = v["status"]
                    if status == "Ready" or status == "Building" or (defer_build and status == "Created"):
                        index_created = True

        return index_created, status
