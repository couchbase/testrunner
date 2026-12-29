import contextlib
import gc
import logging
import json
import random
import time
import uuid

from remote.remote_util import RemoteMachineShellConnection
from newupgradebasetest import NewUpgradeBaseTest
from .fts_callable import FTSCallable
from scripts.java_sdk_setup import JavaSdkSetup
from .fts_base import (CouchbaseCluster, FTSIndex, FTSBaseTest, _ScanPlusHashMap, UDFHelper,
                       FTSConcurrentWorkload, FTSPostChangeValidator, FTSQueryLoadMonitor, OPS,
                       restore_vector_backup, restored_vector_namespaces,
                       build_faiss_flat_index)
from lib.membase.helper.bucket_helper import BucketOperationHelper
from lib.memcached.helper.data_helper import MemcachedClientHelper, VBucketAwareMemcached
from couchbase_helper.documentgenerator import SDKDataLoader, JsonDocGenerator
from membase.api.rest_client import RestConnection
from lib.collection.collections_cli_client import CollectionsCLI
from lib.collection.collections_stats import CollectionsStats
from .fts_backup_restore import FTSIndexBackupClient
from .fts_encryption_base import EARUpgradeHelper
from security.rbac_base import RbacBase


log = logging.getLogger(__name__)


class UpgradeFTS(NewUpgradeBaseTest):

    LEGACY_VECTOR_INDEX = "vec_legacy_idx"
    FEATURE_VECTOR_INDEX = "vec_feature_idx"
    BQ_LEGACY_VECTOR_INDEX = "vec_bq_legacy_idx"
    BQ_FEATURE_VECTOR_INDEX = "vec_bq_feature_idx"

    # Doc-id prefix for the vector corpus. MUST stay off the emp key space the
    # upgrade workload writes to -- see _push_all_vector_data.
    VECTOR_DOC_PREFIX = "vec"
    # The field vec_legacy_idx maps; the vector corpus is worthless without it.
    VECTOR_FIELD = "vector_data"

    EAR_INDEX = "fts_ear_upgrade_idx"
    # FTS only encrypts segments written at this version or later. An index built
    # before the upgrade carries older segments and is left unencrypted by design
    # (Search team: "any indexes with <v17 segments will not be encrypted").
    EAR_MIN_SEGMENT_VERSION = 17
    EAR_POST_UPGRADE_INDEX = "fts_ear_post_upgrade_idx"

    # CBQE-8244
    CHAINED_INDEX = "chained_upgrade_idx"

    SEARCH_HISTORY_INDEX = "search_history_upgrade_idx"
    DEEP_PAGINATION_INDEX = "deep_pagination_upgrade_idx"
    COLLECTIONS_INDEX = "collections_scale_upgrade_idx"
    HIERARCHICAL_INDEX = "hierarchical_upgrade_idx"
    EAR_QUERY = {"query": "dept:Engineering"}

    def setUp(self):
        super(UpgradeFTS, self).setUp()

        self.initial_version = self.input.param('initial_version', '6.6.1-9213')
        self.upgrade_to = self.input.param("upgrade_to", None)
        if not self.upgrade_to and self.upgrade_versions:
            self.upgrade_to = self.upgrade_versions[-1]
            self.log.info(f"upgrade_to not set; using the last hop of "
                          f"upgrade_version: {self.upgrade_to}")
        self.cb_cluster = CouchbaseCluster("C1", self.servers, self.log)
        self._cb_cluster = self.cb_cluster

        self.vector_dimension = self.input.param("dimension", 128)
        self.vector_recall_tolerance = self.input.param("vector_recall_tolerance", 5)
        self.vector_index_build_wait = self.input.param("vector_index_build_wait", 150)
        # How long an index may take to come back after a rebalance or a rebuild
        # before kNN queries are allowed to run against it -- see
        # _wait_vector_index_ready for why a fixed sleep is not enough.
        self.vector_index_ready_timeout = self.input.param("vector_index_ready_timeout", 900)
        # A quantized index can report a steady doc count while its quantizer is
        # still training -- see _wait_vector_recall_stable.
        self.vector_recall_settle_timeout = self.input.param(
            "vector_recall_settle_timeout", 600)
        self.vector_k = self.input.param("k", 2)
        # A quantized (BQ) index legitimately recalls worse than the flat index the
        # pre-upgrade baseline was measured on, so it is not held to
        # baseline - vector_recall_tolerance. Set this for an absolute floor;
        # otherwise expected_accuracy_and_recall (enforced inside
        # run_vector_queries_stats) stays the only gate.
        self.bq_recall_threshold = self.input.param("bq_recall_threshold", None)
        # Only automatic BQ bar when no threshold is stated: how many times random
        # a quantized index must beat before it counts as returning noise.
        self.bq_chance_multiple = float(self.input.param("bq_chance_multiple", 5))
        self.bq_dataset = str(self.input.param("bq_dataset", "cars")).lower()
        self.bq_backup_filename = self.input.param(
            "vector_backup_filename", "backup_zips/100k_cars_baai_1024.zip")
        self.bq_s3_bucket = self.input.param("bq_s3_bucket", "gsi-vector-car-backups")
        self.bq_vector_field = self.input.param("bq_vector_field", "descriptionVector")
        self.bq_dimension = int(self.input.param("bq_dimension", 1024))
        self.bq_similarity = self.input.param("bq_similarity", "l2_norm")
        self._bq_target = None
        self.bq_num_queries = int(self.input.param("bq_num_queries", 50))
        self.bq_cars_recall_threshold = float(self.input.param("bq_cars_recall_threshold", 70))

        self.ear_reencryption_timeout = self.input.param("ear_reencryption_timeout", 300)
        # keysInUse convergence is a far slower, best-effort signal than the DEK
        # rotation itself; GSI allows 1200s for it and only warns. See
        # _ear_post_upgrade_checks.
        self.ear_convergence_timeout = self.input.param("ear_convergence_timeout", 1200)
        # Quiet window between the final rebalance-in and touching encryption --
        # see _ear_post_upgrade_checks.
        self.ear_post_rebalance_settle = self.input.param("ear_post_rebalance_settle", 60)
        # True  -> 8.0+ start: encrypt before upgrading, then force re-encryption.
        # False -> 7.6 start: upgrade fully, then encrypt.
        self.ear_encrypt_before_upgrade = self.input.param("ear_encrypt_before_upgrade", False)

        self.upgrade_workload_errors = []

        self.java_sdk_client = self.input.param("java_sdk_client", False)
        self.fts_port = 8094
        if self.java_sdk_client:
            self.log.info("Building docker image with java sdk client")
            JavaSdkSetup()

        self.log.info(f"[mem] {self._testMethodName}: RSS at start "
                      f"{self._rss_mb():.0f}MB")
        self.__setup_for_test()

    def setup_es(self):
        """
        Setup Elastic search - create empty index node defined under
        'elastic' section in .ini
        """
        self.create_index_es()

    def create_index_es(self, index_name=None):
        if index_name is None:
            index_name = FTSBaseTest.get_es_index_name()
        self.es.create_empty_index_with_bleve_equivalent_std_analyzer(index_name)
        self.log.info("Created empty index %s on Elastic Search node with "
                      "custom standard analyzer(default)"
                      % index_name)

    def __setup_for_test(self):
        self._set_bleve_max_result_window()
        self.__create_buckets()

    def __create_buckets(self):
        bucket_priority = None
        bucket_size = 200
        _num_replicas = 1
        bucket_type = "membase"
        maxttl = None
        _eviction_policy = 'valueOnly'
        _bucket_storage = 'couchstore'

        bucket_params = {}
        bucket_params['server'] = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=False)
        bucket_params['replicas'] = _num_replicas
        bucket_params['size'] = bucket_size
        bucket_params['port'] = 11211
        bucket_params['password'] = "password"
        bucket_params['bucket_type'] = bucket_type
        bucket_params['enable_replica_index'] = 1
        bucket_params['eviction_policy'] = _eviction_policy
        bucket_params['bucket_priority'] = bucket_priority
        bucket_params['flush_enabled'] = 1
        bucket_params['lww'] = False
        bucket_params['maxTTL'] = maxttl
        bucket_params['compressionMode'] = "passive"
        bucket_params['bucket_storage'] = _bucket_storage

        rest = RestConnection(bucket_params['server'])
        existing = [b.name for b in rest.get_buckets()]
        if 'default' in existing:
            self.log.info("Default bucket already exists (created by base setup) — skipping.")
            return
        self.cluster.create_default_bucket(bucket_params)


    def _set_bleve_max_result_window(self):
        bmrw_value = 100000000
        for node in (self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True) or []):
            self.log.info("updating bleve_max_result_window of node : {0}".format(node))
            rest = RestConnection(node)
            rest.set_bleve_max_result_window(bmrw_value)

    def __cleanup_previous(self):
        self.cluster.cleanup_cluster(self, cluster_shutdown=False)

    def _rss_mb(self):
        """Resident set size of THIS testrunner process, in MB (-1 if unavailable)."""
        try:
            with open("/proc/self/status") as handle:
                for line in handle:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1]) / 1024.0
        except Exception:
            pass
        return -1.0

    def tearDown(self):
        # Every test in a conf runs in ONE testrunner process, so anything retained
        # accumulates. The suite has been OOM-killed mid-run repeatedly (4.8GB RSS
        # when the kernel took it), and two rounds of guessing at the cause were
        # wrong, so measure it: this prints the growth curve across the run, and
        # how much a forced collection gives back.
        #
        # 30 FTSCallable objects are constructed across this file and none is ever
        # closed; each builds a CouchbaseCluster that its indexes point back at, so
        # they are reference cycles that only the cyclic collector can free.
        # Separating "true leak" from "uncollected cycles" from "allocator never
        # returns it" is exactly what the before/after pair shows.
        before = self._rss_mb()
        collected = gc.collect()
        after = self._rss_mb()
        self.log.info(
            f"[mem] {self._testMethodName}: RSS {before:.0f}MB -> {after:.0f}MB "
            f"after gc.collect() freed {collected} object(s)")

        self.upgrade_servers = self.servers
        super(UpgradeFTS, self).tearDown()

    def test_offline_upgrade(self):
        post_upgrade_errors = {}
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False)
        fts_callable.load_data(100000)
        fts_query = {"query": "dept:Engineering"}

        pre_upgrade_idx = fts_callable.create_fts_index("pre_upgrade_idx", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=False,
                                                _type=None, analyzer="standard",
                                                no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(100000)
        pre_upgrade_hits, pre_upgrade_matches, _, pre_upgrade_status = pre_upgrade_idx.execute_query(query=fts_query)
        for server in self.servers:
            remote = RemoteMachineShellConnection(server)
            remote.stop_server()
            remote.disconnect()

        upgrade_threads = self._async_update(self.upgrade_to, self.servers)
        for upgrade_thread in upgrade_threads:
            upgrade_thread.join()
        self.add_built_in_server_user()

        post_upgrade_hits, post_upgrade_matches, _, post_upgrade_status = pre_upgrade_idx.execute_query(query=fts_query)

        log.info("="*20 + " Starting post offline upgrade tests")
        if sorted(pre_upgrade_matches) != sorted(post_upgrade_matches):
            errors = ["Pre-upgrade and post-upgrade results of fts query do not match."]
            post_upgrade_errors['test_offline_upgrade'] = errors
        fts_callable.delete_fts_index("pre_upgrade_idx")
        fts_callable.flush_buckets(["default"])
        errors = self._test_create_single_collection_index()
        if len(errors) > 0:
            post_upgrade_errors['_test_create_single_collection_index'] = errors
        errors = self._test_create_multicollection_index()
        if len(errors) > 0:
            post_upgrade_errors['_test_create_multicollection_index'] = errors
        errors = self._test_create_bucket_index()
        if len(errors) > 0:
            post_upgrade_errors['_test_create_bucket_index'] = errors
        errors = self._test_backup_restore()
        if len(errors) > 0:
            post_upgrade_errors['_test_backup_restore'] = errors
        errors = self._test_rbac_admin()
        if len(errors) > 0:
            post_upgrade_errors['_test_rbac_admin'] = errors
        errors = self._test_rbac_searcher()
        if len(errors) > 0:
            post_upgrade_errors['_test_rbac_searcher'] = errors
        errors = self._test_flex_pushdown_in()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_in'] = errors
        errors = self._test_flex_pushdown_like()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_like'] = errors
        errors = self._test_flex_pushdown_sort()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_sort'] = errors
        errors = self._test_flex_doc_id()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_doc_id'] = errors
        errors = self._test_flex_pushdown_negative_numeric_ranges()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_negative_numeric_ranges'] = errors
        errors = self._test_flex_and_search_pushdown()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_and_search_pushdown'] = errors
        errors = self._test_search_before()
        if len(errors) > 0:
            post_upgrade_errors['_test_search_before'] = errors
        errors = self._test_search_after()
        if len(errors) > 0:
            post_upgrade_errors['_test_search_after'] = errors
        errors = self._test_new_metrics(endpoint='_prometheusMetrics')
        if len(errors) > 0:
            post_upgrade_errors["_test_new_metrics(endpoint='_prometheusMetrics')"] = errors
        errors = self._test_new_metrics(endpoint='_prometheusMetricsHigh')
        if len(errors) > 0:
            post_upgrade_errors["_test_new_metrics(endpoint='_prometheusMetricsHigh')"] = errors

        # CBQE-8242
        errors = self._post_upgrade_crud_all_buckets(label="post-offline-upgrade")
        if errors:
            post_upgrade_errors['post_upgrade_crud_all_buckets'] = errors

        # CBQE-8242
        errors = self._post_upgrade_new_index_check(label="post-offline-upgrade")
        if errors:
            post_upgrade_errors['post_upgrade_new_index'] = errors

        self.assertEquals(len(post_upgrade_errors.keys()), 0,
                          f"The following post upgrade tests are failed: {post_upgrade_errors}")


    # =========================================================================
    # CBQE-8242, CBQE-8243
    # =========================================================================

    def _post_upgrade_crud_all_buckets(self, label="post-upgrade"):
        """Item 3: run CRUD against every bucket in the cluster after the change."""
        log.info("=" * 20 + f" {label}: CRUD on all buckets")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        validator = FTSPostChangeValidator(self, driver=fts_callable, label=label)
        return validator.crud_all_buckets()

    def _post_upgrade_new_index_check(self, label="post-upgrade", index_name="post_change_idx"):
        """Item 4: a NEW index created after the change must index and be queryable."""
        log.info("=" * 20 + f" {label}: new index end-to-end check")
        errors = []
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        try:
            fts_callable.load_data(self.num_items)
            index = fts_callable.create_fts_index(
                index_name, source_type='couchbase', source_name="default",
                index_type='fulltext-index', index_params=None, plan_params=None,
                source_params=None, source_uuid=None, collection_index=False,
                _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
            validator = FTSPostChangeValidator(self, driver=fts_callable, label=label)
            errors = validator.validate_index_end_to_end(index, expected_count=self.num_items)
        except Exception as err:
            errors.append(f"[{label}] creating/validating the new index failed: {err}")
        finally:
            try:
                fts_callable.delete_fts_index(index_name)
            except Exception as err:
                log.warning(f"[{label}] could not clean up '{index_name}': {err}")
        return errors

    def test_online_upgrade(self):
        partial_upgrade_errors = {}
        full_fts_upgrade_errors = {}
        post_upgrade_errors = {}
        # CBQE-8242
        workload_errors = []

        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        kv_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)

        if len(fts_nodes) < 2:
            log.error("Need to have more than one FTS nodes in cluster")
            self.fail()

        # The services map does not preserve self.servers order, so
        # kv_nodes[0] is not necessarily the master. Phase 3 must take out a
        # non-master KV node and phase 4 the master; picking them by list
        # position once made phase 3 eject the master and then ask it to
        # add itself back (ServerSelfJoinException).
        kv_master = next((node for node in kv_nodes if node.ip == self.master.ip), None)
        kv_non_master = [node for node in kv_nodes if node.ip != self.master.ip]
        if kv_master is None or not kv_non_master:
            self.fail(f"test_online_upgrade needs the master ({self.master.ip}) plus at "
                      f"least one other KV node; KV nodes are "
                      f"{[node.ip for node in kv_nodes]}")

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False)
        fts_callable.load_data(100000)
        fts_query = {"query": "dept:Engineering"}

        pre_upgrade_idx = fts_callable.create_fts_index("pre_upgrade_idx", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=False,
                                                _type=None, analyzer="standard",
                                                no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(100000)
        pre_upgrade_hits, pre_upgrade_matches, _, pre_upgrade_status = pre_upgrade_idx.execute_query(query=fts_query)
        # CBQE-9162: an empty baseline would make the mixed-window comparison
        # below pass vacuously, so fail before spending time on the upgrade.
        if not pre_upgrade_matches:
            self.fail(f"Pre-upgrade baseline query {fts_query} returned no matches "
                      f"(hits={pre_upgrade_hits}, status={pre_upgrade_status})")

        # Phase 1: Rebalance out first FTS node, upgrade, rebalance back in
        nodes_out = []
        nodes_out.append(fts_nodes[0])
        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=fts_callable,
                                   label="phase 1 FTS node rebalance-out") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
            rebalance.result()
        workload_errors.extend(workload.errors)
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== Upgrade Complete ====")
        self.sleep(120)

        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                node = "{0}:{1}".format(node.ip, node.port)
                if node in self.services_map[service]:
                    services_in.append(service)
        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=fts_callable,
                                   label="phase 1 FTS node rebalance-in") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init],
                                                 nodes_out, [],
                                                 services=services_in)
            rebalance.result()
        workload_errors.extend(workload.errors)

        log.info("="*20 + " Starting partial fts upgrade tests")
        partial_upgrade_hits, partial_upgrade_matches, _, partial_upgrade_status = pre_upgrade_idx.execute_query(query=fts_query)

        # Logged here, not only in the final assertion, so a later failure in
        # the post-upgrade checks cannot hide the mixed-window result.
        log.info(f"Mixed-window comparison: pre-upgrade hits={pre_upgrade_hits}, "
                 f"partial-upgrade hits={partial_upgrade_hits}, match="
                 f"{sorted(pre_upgrade_matches) == sorted(partial_upgrade_matches)}")
        if sorted(pre_upgrade_matches) != sorted(partial_upgrade_matches):
            missing = sorted(set(pre_upgrade_matches) - set(partial_upgrade_matches))
            unexpected = sorted(set(partial_upgrade_matches) - set(pre_upgrade_matches))
            errors = [f"Pre-upgrade and partial-upgrade results of fts query do not match: "
                      f"hits {pre_upgrade_hits} -> {partial_upgrade_hits} "
                      f"(status {partial_upgrade_status}), {len(missing)} missing "
                      f"e.g. {missing[:5]}, {len(unexpected)} unexpected e.g. {unexpected[:5]}"]
            partial_upgrade_errors['test_partial_upgrade'] = errors
        errors = self._test_create_bucket_index()
        if len(errors) > 0:
            partial_upgrade_errors['_test_create_bucket_index'] = errors

        # Phase 2: Rebalance out all FTS nodes, upgrade, rebalance back in
        nodes_out.clear()
        nodes_out = fts_nodes[0:]
        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=fts_callable,
                                   label="phase 2 all FTS nodes rebalance-out") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
            rebalance.result()
        workload_errors.extend(workload.errors)
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== Upgrade Complete ====")
        self.sleep(120)
        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                node = "{0}:{1}".format(node.ip, node.port)
                if node in self.services_map[service]:
                    services_in.append(service)
        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=fts_callable,
                                   label="phase 2 all FTS nodes rebalance-in") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init],
                                                 nodes_out, [],
                                                 services=services_in)
            rebalance.result()
        workload_errors.extend(workload.errors)

        log.info("="*20 + " Starting partial upgrade tests")

        errors = self._test_create_bucket_index()
        if len(errors) > 0:
            if "No docs were indexed for index" not in str(errors[0]):
                full_fts_upgrade_errors['_test_create_bucket_index'] = errors
        errors = self._test_backup_restore()
        if len(errors) > 0:
            full_fts_upgrade_errors['_test_backup_restore'] = errors

        # Phase 3: Rebalance out a non-master KV node, upgrade, rebalance back in
        nodes_out.clear()
        nodes_out.append(kv_non_master[0])
        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=fts_callable,
                                   label="phase 3 KV node 1 rebalance-out") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
            rebalance.result()
        workload_errors.extend(workload.errors)
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== Upgrade Complete ====")
        self.sleep(120)
        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                node = "{0}:{1}".format(node.ip, node.port)
                if node in self.services_map[service]:
                    services_in.append(service)

        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=fts_callable,
                                   label="phase 3 KV node 1 rebalance-in") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init],
                                                 nodes_out, [],
                                                 services=['kv,index,n1ql'])
            rebalance.result()
        workload_errors.extend(workload.errors)

        # Phase 4: Rebalance out the KV master, upgrade, rebalance back in
        nodes_out.clear()
        nodes_out.append(kv_master)
        # CBQE-9162: the KV workload loads through its driver's first node, and
        # fts_callable's first node is the master this phase removes. Drive the
        # phase 4 workloads from the nodes that stay in the cluster.
        phase4_driver = FTSCallable([node for node in self.servers if node.ip != kv_master.ip],
                                    es_validate=False, es_reset=False)
        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=phase4_driver,
                                   label="phase 4 KV master rebalance-out") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
            rebalance.result()
        workload_errors.extend(workload.errors)

        # Drive the rebalance-in from a KV node that stayed in the cluster.
        master_pos = next(i for i, node in enumerate(self.servers)
                          if node.ip == kv_master.ip)
        del self.servers[master_pos]
        self.servers.insert(0, self.servers.pop(
            next(i for i, node in enumerate(self.servers)
                 if node.ip == kv_non_master[0].ip)))
        self.master = self.servers[0]

        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== Upgrade Complete ====")
        self.sleep(120)

        with FTSConcurrentWorkload(self, index=pre_upgrade_idx, driver=phase4_driver,
                                   label="phase 4 KV master rebalance-in") as workload:
            rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init],
                                                 nodes_out, [],
                                                 services=['kv,index,n1ql'])
            rebalance.result()
        workload_errors.extend(workload.errors)
        # CBQE-9162: the old master is back in the cluster. self.cb_cluster
        # resolves nodes from this same list, so leaving it out drops its
        # vbuckets from every collection doc count (and from tearDown).
        self.servers.insert(0, kv_master)

        errors = self._test_create_single_collection_index()
        if len(errors) > 0:
            post_upgrade_errors['_test_create_single_collection_index'] = errors
        errors = self._test_create_multicollection_index()
        if len(errors) > 0:
            post_upgrade_errors['_test_create_multicollection_index'] = errors
        errors = self._test_create_bucket_index()
        if len(errors) > 0:
            post_upgrade_errors['_test_create_bucket_index'] = errors
        # CBQE-9162: _test_scope_limit_num_fts_indexes was dropped here. It lives on
        # upgrade.newupgradebasetest, not the newupgradebasetest this class imports,
        # so the call raised AttributeError; it also exercises serverless
        # free-tier limits (enforceLimits), which do not apply on-prem.
        errors = self._test_backup_restore()
        if len(errors) > 0:
            post_upgrade_errors['_test_backup_restore'] = errors
        errors = self._test_rbac_admin()
        if len(errors) > 0:
            post_upgrade_errors['_test_rbac_admin'] = errors
        errors = self._test_rbac_searcher()
        if len(errors) > 0:
            post_upgrade_errors['_test_rbac_searcher'] = errors
        errors = self._test_flex_pushdown_in()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_in'] = errors
        errors = self._test_flex_pushdown_like()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_like'] = errors
        errors = self._test_flex_pushdown_sort()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_sort'] = errors
        errors = self._test_flex_doc_id()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_doc_id'] = errors
        errors = self._test_flex_pushdown_negative_numeric_ranges()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_pushdown_negative_numeric_ranges'] = errors
        errors = self._test_flex_and_search_pushdown()
        if len(errors) > 0:
            post_upgrade_errors['_test_flex_and_search_pushdown'] = errors
        errors = self._test_search_before()
        if len(errors) > 0:
            post_upgrade_errors['_test_search_before'] = errors
        errors = self._test_search_after()
        if len(errors) > 0:
            post_upgrade_errors['_test_search_after'] = errors
        errors = self._test_new_metrics(endpoint='_prometheusMetrics')
        if len(errors) > 0:
            post_upgrade_errors["_test_new_metrics(endpoint='_prometheusMetrics')"] = errors
        errors = self._test_new_metrics(endpoint='_prometheusMetricsHigh')
        if len(errors) > 0:
            post_upgrade_errors["_test_new_metrics(endpoint='_prometheusMetricsHigh')"] = errors

        # CBQE-8242
        errors = self._post_upgrade_crud_all_buckets(label="post-upgrade")
        if errors:
            post_upgrade_errors['post_upgrade_crud_all_buckets'] = errors

        # CBQE-8242
        errors = self._post_upgrade_new_index_check(label="post-upgrade")
        if errors:
            post_upgrade_errors['post_upgrade_new_index'] = errors

        if workload_errors:
            post_upgrade_errors['workload_during_upgrade'] = workload_errors

        self.assertEquals(len(partial_upgrade_errors.keys()), 0,
                          f"The following partial fts upgrade tests are failed: {partial_upgrade_errors}")
        self.assertEquals(len(full_fts_upgrade_errors.keys()), 0,
                          f"The following full fts upgrade tests are failed: {full_fts_upgrade_errors}")
        self.assertEquals(len(post_upgrade_errors.keys()), 0,
                          f"The following post upgrade tests are failed: {post_upgrade_errors}")


    def _create_collections(self, scope=None, collection=None):
        cli_client = CollectionsCLI(self.master)
        cli_client.create_scope(bucket="default", scope=scope)
        if type(collection) is list:
            for c in collection:
                cli_client.create_collection(bucket="default", scope=scope, collection=c)
        else:
            cli_client.create_collection(bucket="default", scope=scope, collection=collection)

    def __define_index_parameters_collection_related(self, container_type="bucket", scope=None, collection=None):
        if container_type == 'bucket':
            _type = "emp"
        else:
            index_collections = []
            if type(collection) is list:
                _type = []
                for c in collection:
                    _type.append(f"{scope}.{c}")
                    index_collections.append(c)
            else:
                _type = f"{scope}.{collection}"
                index_collections.append(collection)
        return _type

    def _wait_for_collection_index(self, fts_idx, timeout=1200, poll=10):
        """FTSCallable.wait_for_indexing_complete compares the index with the
        whole bucket, which never matches a collection-scoped index once
        _default holds docs too, so wait on the index's own collections."""
        indexed = expected = None
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                indexed = fts_idx.get_indexed_doc_count()
                expected = fts_idx.get_src_collections_doc_count()
            except Exception as e:
                log.info(f"index count for {fts_idx.name} not available yet: {e}")
            if expected and indexed == expected:
                return
            self.sleep(poll, f"{fts_idx.name}: {indexed}/{expected} docs indexed")
        log.warning(f"{fts_idx.name} still at {indexed}/{expected} docs after {timeout}s")

    def _test_create_single_collection_index(self):
        log.info("="*20 + " _test_create_single_collection_index")

        errors = []
        self._create_collections(scope="scope1", collection="collection1")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1",
                                   collections="collection1", collection_index=True)
        try:
            fts_callable.load_data(100000)
        except Exception as e:
            errors.append(f"Could not load data into collection: {e}")
            return errors

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1",
                                                                  collection="collection1")

        fts_idx = fts_callable.create_fts_index("idx", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True,
                                                _type=_type, analyzer="standard",
                                                scope="scope1", collections=["collection1"], no_check=False,
                                                cluster=self.cb_cluster)
        self._wait_for_collection_index(fts_idx)

        docs_indexed = fts_idx.get_indexed_doc_count()

        if fts_idx.collections:
            container_doc_count = fts_idx.get_src_collections_doc_count()
        else:
            container_doc_count = fts_idx.get_src_bucket_doc_count()

        log.info(f"Docs in index {fts_idx.name}={docs_indexed}, kv docs={container_doc_count}")
        if docs_indexed == 0:
            errors.append(f"No docs were indexed for index {fts_idx.name}")
        if docs_indexed != container_doc_count:
            errors.append(f"Bucket doc count = {container_doc_count}, index doc count={docs_indexed}")

        fts_callable.delete_fts_index("idx")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_create_multicollection_index(self):
        log.info("="*20 + " _test_create_multicollection_index")
        errors = []
        self._create_collections(scope="scope1", collection=["collection2", "collection3", "collection4"])
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1",
                                   collections=["collection2", "collection3", "collection4"], collection_index=True)
        try:
            fts_callable.load_data(100000)
        except Exception as e:
            errors.append(f"Could not load data into collections: {e}")
            return errors

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1",
                                                                  collection=["collection2", "collection3", "collection4"])

        fts_idx = fts_callable.create_fts_index("idx", source_type='couchbase',
                         source_name="default", index_type='fulltext-index',
                         index_params=None, plan_params=None,
                         source_params=None, source_uuid=None, collection_index=True, _type=_type, analyzer="standard",
                                                scope="scope1", collections=["collection2", "collection3", "collection4"],
                                                no_check=False, cluster=self.cb_cluster)
        self._wait_for_collection_index(fts_idx)

        docs_indexed = fts_idx.get_indexed_doc_count()

        if fts_idx.collections:
            container_doc_count = fts_idx.get_src_collections_doc_count()
        else:
            container_doc_count = fts_idx.get_src_bucket_doc_count()

        log.info(f"Docs in index {fts_idx.name}={docs_indexed}, kv docs={container_doc_count}")
        if docs_indexed == 0:
            errors.append(f"No docs were indexed for index {fts_idx.name}")
        if docs_indexed != container_doc_count:
            errors.append(f"kv doc count = {container_doc_count}, index doc count={docs_indexed}")

        fts_callable.delete_fts_index("idx")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_create_bucket_index(self):
        log.info("="*20 + " _test_create_bucket_index")
        errors = []
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False)
        fts_callable.load_data(100000)

        fts_idx = fts_callable.create_fts_index("idx", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=False,
                                                _type=None, analyzer="standard",
                                                no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(100000)

        docs_indexed = fts_idx.get_indexed_doc_count()

        if fts_idx.collections:
            container_doc_count = fts_idx.get_src_collections_doc_count()
        else:
            container_doc_count = fts_idx.get_src_bucket_doc_count()

        log.info(f"Docs in index {fts_idx.name}={docs_indexed}, kv docs={container_doc_count}")
        if docs_indexed == 0:
            errors.append(f"No docs were indexed for index {fts_idx.name}")
        if docs_indexed != container_doc_count:
            errors.append(f"kv doc count = {container_doc_count}, index doc count={docs_indexed}")

        fts_callable.delete_fts_index("idx")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_backup_restore(self):
        log.info("="*20 + " _test_backup_restore")
        test_errors = []
        index_definitions = {}

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False)
        fts_idx = fts_callable.create_fts_index("idx_backup_restore", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=False,
                                                _type=None, analyzer="standard", no_check=False,
                                                cluster=self.cb_cluster)
        index_definitions['idx_backup_restore'] = {}
        index_definitions['idx_backup_restore']['initial_def'] = {}
        index_definitions['idx_backup_restore']['backup_def'] = {}
        index_definitions['idx_backup_restore']['restored_def'] = {}

        _, index_def = fts_idx.get_index_defn()

        initial_index_def = index_def['indexDef']
        index_definitions['idx_backup_restore']['initial_def'] = initial_index_def

        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) == 0:
            test_errors.append("At least 1 fts node must be presented in cluster")
        rest = RestConnection(fts_nodes[0])

        backup_filter = {"option": "include", "containers": ["default"]}
        backup_client = FTSIndexBackupClient(fts_nodes[0])

        status, content = backup_client.backup(_filter=backup_filter)
        backup_json = json.loads(content)
        backup = backup_json['indexDefs']['indexDefs']

        # store backup index definitions
        indexes_for_backup = ["idx_backup_restore"]
        for idx in indexes_for_backup:
            backup_index_def = backup[idx]
            index_definitions[idx]['backup_def'] = backup_index_def

        # delete all indexes before restoring from backup
        self.cb_cluster.delete_all_fts_indexes()

        # restoring indexes from backup
        backup_client.restore()

        # getting restored indexes definitions and storing them in indexes definitions dict
        for ix_name in indexes_for_backup:
            _,restored_index_def = rest.get_fts_index_definition(ix_name)
            index_definitions[ix_name]['restored_def'] = restored_index_def

        #compare all 3 types of index definitions: initial, backed up, and restored from backup
        errors = self._check_indexes_definitions(index_definitions=index_definitions, indexes_for_backup=indexes_for_backup)

        #errors analysis
        if len(errors.keys()) > 0:
            err_msg = ""
            for err in errors.keys():
                index_errors = errors[err]
                for msg in index_errors:
                    err_msg = err_msg + msg + "\n"
            test_errors.append(err_msg)

        fts_callable.flush_buckets(["default"])
        return test_errors

    def _check_indexes_definitions(self, index_definitions={}, indexes_for_backup=[]):
        errors = {}

        #check backup filters
        for ix_name in indexes_for_backup:
            if index_definitions[ix_name]['backup_def'] == {} and ix_name in indexes_for_backup:
                error = f"Index {ix_name} is expected to be in backup, but it is not found there!"
                if ix_name not in errors.keys():
                    errors[ix_name] = []
                errors[ix_name].append(error)

        for ix_name in index_definitions.keys():
            if index_definitions[ix_name]['backup_def'] != {} and ix_name not in indexes_for_backup:
                error = f"Index {ix_name} is not expected to be in backup, but it is found there!"
                if ix_name not in errors.keys():
                    errors[ix_name] = []
                errors[ix_name].append(error)

        #check backup json
        for ix_name in index_definitions.keys():
            if index_definitions[ix_name]['backup_def'] != {}:
                initial_index_defn = index_definitions[ix_name]['initial_def']
                backup_index_defn = index_definitions[ix_name]['backup_def']

                backup_check = self._validate_backup(backup_index_defn, initial_index_defn)
                if not backup_check:
                    if ix_name not in errors.keys():
                        errors[ix_name] = []
                    errors[ix_name].append(f"Backup fts index signature differs from original signature for index {ix_name}.")

        #check restored json
        for ix_name in index_definitions.keys():
            if index_definitions[ix_name]['restored_def'] != {}:
                initial_index_defn = index_definitions[ix_name]['initial_def']
                restored_index_defn = index_definitions[ix_name]['restored_def']['indexDef']
                restore_check = self._validate_restored(restored_index_defn, initial_index_defn)
                if not restore_check:
                    if ix_name not in errors.keys():
                        errors[ix_name] = []
                    errors[ix_name].append(f"Restored fts index signature differs from original signature for index {ix_name}")

        return errors

    def _validate_backup(self, backup, initial):
        if 'uuid' in initial.keys():
            del initial['uuid']
        if 'sourceUUID' in initial.keys():
            del initial['sourceUUID']
        if 'uuid' in backup.keys():
            del backup['uuid']
        return backup == initial

    def _validate_restored(self, restored, initial):
        del restored['uuid']
        if 'kvStoreName' in restored['params']['store'].keys():
            del restored['params']['store']['kvStoreName']
        if restored != initial:
            self.log(f"Initial index JSON: {initial}")
            self.log(f"Restored index JSON: {restored}")
            return False
        return True


    def create_users(self, users=None):
        """
        :param user: takes a list of {'id': 'xxx', 'name': 'some_name ,
                                        'password': 'passw0rd'}
        :return: Nothing
        """
        if not users:
            users = self.users
        RbacBase().create_user_source(users, 'builtin', self.master)
        self.log.info("SUCCESS: User(s) %s created"
                      % ','.join([user['name'] for user in users]))

    def assign_role(self, rest=None, roles=None):
        if not rest:
            rest = RestConnection(self.master)
        #Assign roles to users
        if not roles:
            roles = self.roles
        RbacBase().add_user_role(roles, rest, 'builtin')
        for user_role in roles:
            self.log.info("SUCCESS: Role(s) %s assigned to %s"
                          %(user_role['roles'], user_role['id']))

    def create_index_with_credentials(self, username, password, index_name, bucket_name="default", collection_index=False, _type=None, analyzer="standard", scope=None, collections=None):
        index = FTSIndex(self.cb_cluster, name=index_name, source_name=bucket_name, scope=scope, collections=collections)
        if collection_index:
            if type(_type) is list:
                for typ in _type:
                    index.add_type_mapping_to_index_definition(type=typ, analyzer=analyzer)
            else:
                index.add_type_mapping_to_index_definition(type=_type, analyzer=analyzer)

            doc_config = {}
            doc_config['mode'] = 'scope.collection.type_field'
            doc_config['type_field'] = "type"
            index.index_definition['params']['doc_config'] = {}
            index.index_definition['params']['doc_config'] = doc_config

        rest = self.get_rest_handle_for_credentials(username, password)
        index.create(rest)
        return index

    def get_rest_handle_for_credentials(self, user, password):
        rest = RestConnection(self.cb_cluster.get_random_fts_node())
        rest.username = user
        rest.password = password
        return rest

    def get_user_list(self, inp_users=None):
        """
        :return:  a list of {'id': 'userid', 'name': 'some_name ,
        'password': 'passw0rd'}
        """
        user_list = []
        for user in inp_users:
            user_list.append({att: user[att] for att in ('id',
                                                         'name',
                                                         'password')})
        return user_list

    def get_user_role_list(self, inp_users=None):
        """
        :return:  a list of {'id': 'userid', 'name': 'some_name ,
         'roles': 'admin:fts_admin[default]'}
        """
        user_role_list = []
        for user in inp_users:
            user_role_list.append({att: user[att] for att in ('id',
                                                              'name',
                                                              'roles',
                                                              'password')})
        return user_role_list

    def create_alias_with_credentials(self, username, password, alias_name,
                                      target_indexes):
        alias_def = {"targets": {}}
        for index in target_indexes:
            # This alias is created without a scope, so the server resolves its
            # targets in the global namespace: they have to be named
            # bucket.scope.name. index.name stays short for a scoped index.
            target = index.full_name
            alias_def['targets'][target] = {}
            alias_def['targets'][target]['indexUUID'] = index.get_uuid()
        alias = FTSIndex(self.cb_cluster, name=alias_name,
                         index_type='fulltext-alias', index_params=alias_def)
        rest = self.get_rest_handle_for_credentials(username, password)
        alias.create(rest)
        return alias

    def edit_index_with_credentials(self, index, username, password):
        rest = self.get_rest_handle_for_credentials(username, password)
        _, defn = index.get_index_defn(rest)
        self.log.info(f"Old definition: {defn['indexDef']}")
        new_plan_param = {"maxPartitionsPerPIndex": 10}
        index.index_definition['planParams'] = \
            index.build_custom_plan_params(new_plan_param)
        index.index_definition['uuid'] = index.get_uuid()
        index.update(rest)
        _, defn = index.get_index_defn()
        self.log.info(f"New definition: {defn['indexDef']}" )

    def query_index_with_credentials(self, index, username, password):
        sample_query = {"match": "Safiya Morgan", "field": "name"}

        rest = self.get_rest_handle_for_credentials(username, password)
        self.log.info("Now querying with credentials %s:%s" %(username,
                                                              password))
        hits, _, _, _ = rest.run_fts_query(index.name,
                                           {"query": sample_query})
        self.log.info("Hits: %s" %hits)

    def delete_index_with_credentials(self, index, username, password):
        rest = self.get_rest_handle_for_credentials(username, password)
        index.delete(rest)

    def _test_rbac_admin(self):
        log.info("="*20 + " _test_rbac_admin")
        errors = []
        self._create_collections(scope="scope1", collection="collection1")

        users = [{"id": "johnDoe",
                  "name": "Jonathan Downing",
                  "password": "password1",
                  "roles": "fts_admin[default]:cluster_admin"
                  }]
        users_list = self.get_user_list(inp_users=users)
        roles_list = self.get_user_role_list(inp_users=users)


        self.create_users(users=users_list)
        self.assign_role(roles=roles_list)

        for user in users_list:
            try:
                collection_index=True
                _type='scope1.collection1'
                index_scope='scope1'
                index_collections='collection1'
                index = self.create_index_with_credentials(
                    username= user['id'],
                    password=user['password'],
                    index_name="%s_%s_idx" %(user['id'], "default"),
                    bucket_name="default",
                    collection_index=collection_index,
                    _type=_type,
                    scope=index_scope,
                    collections=index_collections
                )

                alias = self.create_alias_with_credentials(
                    username= user['id'],
                    password=user['password'],
                    target_indexes=[index],
                    alias_name="%s_%s_alias" %(user['id'], "default"))
                try:
                    self.edit_index_with_credentials(
                        index=index,
                        username=user['id'],
                        password=user['password'])
                    self.sleep(60, "Waiting for index rebuild after "
                                    "update...")
                    self.query_index_with_credentials(
                        index=index,
                        username=user['id'],
                        password=user['password'])
                    self.delete_index_with_credentials(
                        alias,
                        user['id'],
                        user['password'])
                    self.delete_index_with_credentials(
                        index=index,
                        username=user['id'],
                        password=user['password'])
                except Exception as e:
                    errors.append("The user failed to edit/query/delete fts "
                                "index %s : %s" % (user['id'], e))
            except Exception as e:
                    errors.append("The user failed to create fts index/alias"
                                  " %s : %s" % (user['id'], e))
            return errors

    def _test_rbac_searcher(self):
        log.info("="*20 + " _test_rbac_searcher")
        errors = []
        self._create_collections(scope="scope1", collection="collection2")

        users = [{"id": "johnDoe", "name": "Jonathan Downing", "password": "password1", "roles": "fts_searcher[default:scope1]"}]
        users_list = self.get_user_list(inp_users=users)
        roles_list = self.get_user_role_list(inp_users=users)

        self.create_users(users=users_list)
        self.assign_role(roles=roles_list)

        for user in users_list:
            try:
                collection_index=True
                _type='scope1.collection2'
                index_scope='scope1'
                index_collections='collection2'
                self.create_index_with_credentials(
                    username= user['id'],
                    password=user['password'],
                    index_name="%s_%s_idx" %(user['id'], "default"),
                    bucket_name="default",
                    collection_index=collection_index,
                    _type=_type,
                    scope=index_scope,
                    collections=index_collections
                )
            except Exception as e:
                self.log.info("Expected exception: %s" %e)
            else:
                errors.append("An fts_searcher is able to create index!")

            # creating an alias
            try:
                self.log.info("Creating index as administrator...")
                collection_index=True
                _type='scope1.collection2'
                index_scope='scope1'
                index_collections='collection2'
                index = self.create_index_with_credentials(
                    username='Administrator',
                    password='password',
                    index_name="%s_%s_idx" % ('Admin', "default"),
                    bucket_name="default",
                    collection_index=collection_index,
                    _type=_type,
                    scope=index_scope,
                    collections=index_collections
                )
                self.log.info("Creating alias as fts_searcher...")
                self.create_alias_with_credentials(
                    username=user['id'],
                    password=user['password'],
                    target_indexes=[index],
                    alias_name="%s_%s_alias" % (user['id'], "default"))
            except Exception as e:
                self.log.info(f"Expected exception: {e}")
            else:
                errors.append("An fts_searcher is able to create alias!")

            # editing an index
            try:
                self.edit_index_with_credentials(index=index,
                                                 username=user['id'],
                                                 password=user['password'])
            except Exception as e:
                self.log.info("Expected exception while updating index: %s"
                                % e)
                self.query_index_with_credentials(index=index,
                                                  username=user['id'],
                                                  password=user['password'])
            else:
                errors.append("An fts searcher is able to edit index!")

            # deleting an index
            try:
                self.delete_index_with_credentials(index=index,
                                                   username=user['id'],
                                                   password=user['password'])
            except Exception as e:
                self.log.info("Expected exception: %s" % e)
            else:
                errors.append("An fts searcher is able to delete index!")

        return errors

    def _test_flex_pushdown_in(self):
        log.info("="*20 + " _test_flex_pushdown_in")
        errors = []
        self._create_collections(scope="scope1", collection="collection10")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1",
                                   collections="collection10", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection",
                                                                  scope="scope1", collection="collection10")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True, _type=_type,
                                                analyzer="keyword", scope="scope1", collections=["collection10"],
                                                no_check=False, cluster=self.cb_cluster)
        fts_idx.index_definition['params']['mapping']['default_analyzer'] = "keyword"
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()

        self._wait_for_collection_index(fts_idx)

        _data_types = {
            "text":  {"field": "type", "vals": ["emp", "emp1"]},
            "number": {"field": "mutated", "vals": [0, 1]},
            "boolean": {"field": "is_manager", "vals": [True, False]},
            "datetime":    {"field": "join_date", "vals": ["1970-07-02T11:50:10", "1951-11-16T13:37:10"]}
        }
        index_configuration = "FTS"
        custom_mapping = False
        index_hint = "USING FTS"

        tests = []
        for _key in _data_types.keys():
            flex_query = "select count(*) from `default`.scope1.collection10 USE INDEX({0}) where {1} in {2}".\
                format(index_hint, _data_types[_key]['field'], _data_types[_key]['vals'])
            gsi_query = "select count(*) from `default`.scope1.collection10 where {1} in {2}".\
                format(index_hint, _data_types[_key]['field'], _data_types[_key]['vals'])
            test = {}
            test['flex_query'] = flex_query
            test['gsi_query'] = gsi_query
            test['flex_result'] = {}
            test['flex_explain'] = {}
            test['gsi_result'] = {}
            test['errors'] = []
            tests.append(test)

        self.cb_cluster.run_n1ql_query("create primary index on `default`.scope1.collection10")
        self.sleep(10)
        for test in tests:
            result = self.cb_cluster.run_n1ql_query(test['gsi_query'])
            test['gsi_result'] = result['results']
        self.cb_cluster.run_n1ql_query("drop primary index on `default`.scope1.collection10")
        self.sleep(10)

        errors_found = self._perform_results_checks(tests=tests,
                                                    index_configuration=index_configuration,
                                                    custom_mapping=custom_mapping, check_pushdown=False)
        if errors_found:
            errors.append("Errors are detected for IN/NOT Flex queries. Check logs for details.")
        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _perform_results_checks(self, tests=None, index_configuration="", custom_mapping=False, check_pushdown=True):
        for test in tests:
            result = self.cb_cluster.run_n1ql_query("explain " + test['flex_query'])
            if check_pushdown:
                if "index_group_aggs" not in str(result):
                    error = {}
                    error['error_message'] = "Index aggregate pushdown is not detected."
                    error['query'] = test['flex_query']
                    error['indexing_config'] = index_configuration
                    error['custom_mapping'] = str(custom_mapping)
                    error['collections'] = str(self.collection)
                    test['errors'].append(error)
            result = self.cb_cluster.run_n1ql_query(test['flex_query'])

            test['flex_result'] = result['results']
            if result['status'] != 'success':
                error = {}
                error['error_message'] = "Flex query was not executed successfully."
                error['query'] = test['flex_query']
                error['indexing_config'] = index_configuration
                error['custom_mapping'] = str(custom_mapping)
                error['collections'] = str(self.collection)
                test['errors'].append(error)
            if test['flex_result'] != test['gsi_result']:
                error = {}
                error['error_message'] = "Flex query results and GSI query results are different."
                error['query'] = test['flex_query']
                error['indexing_config'] = index_configuration
                error['custom_mapping'] = str(custom_mapping)
                error['collections'] = str(self.collection)
                test['errors'].append(error)

        errors_found = False
        for test in tests:
            if len(test['errors']) > 0:
                errors_found = True
                self.log.error("The following errors are detected:\n")
                for error in test['errors']:
                    self.log.error("="*10)
                    self.log.error(error['error_message'])
                    self.log.error("query: " + error['query'])
                    self.log.error("indexing config: " + error['indexing_config'])
                    self.log.error("custom mapping: " + str(error['custom_mapping']))
                    self.log.error("collections set: " + str(error['collections']))
        return errors_found

    def _test_flex_pushdown_like(self):
        log.info("="*20 + " _test_flex_pushdown_like")
        errors = []
        self._create_collections(scope="scope1", collection="collection11")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1", collections="collection11", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1", collection="collection11")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True,
                                                _type=_type, analyzer="keyword", scope="scope1",
                                                collections=["collection11"], no_check=False, cluster=self.cb_cluster)
        fts_idx.index_definition['params']['mapping']['default_analyzer'] = "keyword"
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()

        self._wait_for_collection_index(fts_idx)

        check_pushdown = False

        like_types = ["left", "right", "left_right"]
        like_conditions = ["LIKE"]
        _data_types = {
            "text":  {"field": "type", "vals": "emp"},
        }
        index_configuration = "FTS"
        custom_mapping = False
        index_hint = "USING FTS"

        tests = []
        for _key in _data_types.keys():
            for like_type in like_types:
                for like_condition in like_conditions:
                    if like_type == "left":
                        like_expression = "'%"+_data_types[_key]['vals']+"'"
                    elif like_type == "right":
                        like_expression = "'" + _data_types[_key]['vals'] + "%'"
                    else:
                        like_expression = "'%" + _data_types[_key]['vals'] + "%'"
                    flex_query = "select count(*) from `default`.scope1.collection11 USE INDEX({0}) where {1} {2} {3}".\
                        format(index_hint, _data_types[_key]['field'], like_condition, like_expression)
                    gsi_query = "select count(*) from `default`.scope1.collection11 where {1} {2} {3}".\
                        format(index_hint, _data_types[_key]['field'], like_condition, like_expression)
                    test = {}
                    test['flex_query'] = flex_query
                    test['gsi_query'] = gsi_query
                    test['flex_result'] = {}
                    test['flex_explain'] = {}
                    test['gsi_result'] = {}
                    test['errors'] = []
                    tests.append(test)

        self.cb_cluster.run_n1ql_query("create primary index on `default`.scope1.collection11")
        self.sleep(10)
        for test in tests:
            result = self.cb_cluster.run_n1ql_query(test['gsi_query'])
            test['gsi_result'] = result['results']
        self.cb_cluster.run_n1ql_query("drop primary index on `default`.scope1.collection11")
        self.sleep(10)

        errors_found = self._perform_results_checks(tests=tests,
                                                    index_configuration=index_configuration,
                                                    custom_mapping=custom_mapping, check_pushdown=check_pushdown)

        if errors_found:
            errors.append("Errors are detected for LIKE Flex queries. Check logs for details.")
        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_flex_pushdown_sort(self):
        errors = []
        self._create_collections(scope="scope1", collection="collection12")
        fts_callable = FTSCallable(self.servers, es_validate=False,
                                   es_reset=False, scope="scope1", collections="collection12", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1", collection="collection12")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True,
                                                _type=_type, analyzer="keyword", scope="scope1",
                                                collections=["collection12"], no_check=False, cluster=self.cb_cluster)
        fts_idx.index_definition['params']['mapping']['default_analyzer'] = "keyword"
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()

        self._wait_for_collection_index(fts_idx)

        check_pushdown = False

        sort_directions = ["ASC", "DESC", ""]
        limits = ["LIMIT 10", ""]
        offsets = ["OFFSET 5", ""]
        custom_mapping = False
        _data_types = {
            "text": {"field": "type", "flex_condition": "type='emp'"},
            "number": {"field": "mutated", "flex_condition": "mutated=0"},
            "boolean": {"field": "is_manager", "flex_condition": "is_manager=true"},
            "datetime": {"field": "join_date", "flex_condition": "join_date > '2001-10-09' AND join_date < '2020-10-09'"}
        }
        index_configuration = "FTS"
        index_hint = "USING FTS"

        tests = []
        for _key in _data_types.keys():
            for sort_direction in sort_directions:
                for limit in limits:
                    for offset in offsets:
                        flex_query = "select meta().id from `default`.scope1.collection12 USE INDEX({0}) where {1} order by {2} {3} {4} {5}".\
                            format(index_hint, _data_types[_key]['flex_condition'], "meta().id", sort_direction, limit, offset)
                        gsi_query = "select meta().id from `default`.scope1.collection12 USE INDEX({0}) where {1} order by {2} {3} {4} {5}".\
                            format(index_hint, _data_types[_key]['flex_condition'], "meta().id", sort_direction, limit, offset)
                        test = {}
                        test['flex_query'] = flex_query
                        test['gsi_query'] = gsi_query
                        test['flex_result'] = {}
                        test['flex_explain'] = {}
                        test['gsi_result'] = {}
                        test['errors'] = []
                        tests.append(test)

        self.cb_cluster.run_n1ql_query("create primary index on `default`.scope1.collection12")
        self.sleep(10)
        for test in tests:
            result = self.cb_cluster.run_n1ql_query(test['gsi_query'])
            test['gsi_result'] = result['results']
        self.cb_cluster.run_n1ql_query("drop primary index on `default`.scope1.collection12")
        self.sleep(10)

        errors_found = self._perform_results_checks(tests=tests,
                                                    index_configuration=index_configuration,
                                                    custom_mapping=custom_mapping, check_pushdown=False)
        if errors_found:
            errors.append("Errors are detected for ORDER BY Flex queries. Check logs for details.")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_flex_doc_id(self):
        errors = []
        self._create_collections(scope="scope1", collection="collection13")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1", collections="collection13", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1", collection="collection13")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                 source_name="default", index_type='fulltext-index',
                                                 index_params=None, plan_params=None,
                                                 source_params=None, source_uuid=None, collection_index=True,
                                                 _type=_type, analyzer="keyword", scope="scope1",
                                                 collections=["collection13"], no_check=False, cluster=self.cb_cluster)
        fts_idx.index_definition['params']['mapping']['default_analyzer'] = "keyword"
        fts_idx.index_definition['params']['doc_config']['docid_prefix_delim'] = "_"
        fts_idx.index_definition['params']['doc_config']['docid_regexp'] = ""
        fts_idx.index_definition['params']['doc_config']['mode'] = "scope.collection.docid_prefix"
        fts_idx.index_definition['params']['doc_config']['type_field'] = "type"
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()

        self._wait_for_collection_index(fts_idx)

        check_pushdown = False
        like_expressions = ["LIKE"]
        index_configuration = "FTS"
        custom_mapping = False
        index_hint = "USING FTS"

        tests = []
        for like_expression in like_expressions:
            flex_query = "select count(*) from `default`.scope1.collection13 USE INDEX({0}) where meta().id {1} 'emp_%' and type='emp'".\
                        format(index_hint, like_expression)
            gsi_query = "select count(*) from `default`.scope1.collection13 where meta().id {1} 'emp_%' and type='emp'".\
                        format(index_hint, like_expression)
            test = {}
            test['flex_query'] = flex_query
            test['gsi_query'] = gsi_query
            test['flex_result'] = {}
            test['flex_explain'] = {}
            test['gsi_result'] = {}
            test['errors'] = []
            tests.append(test)

        self.cb_cluster.run_n1ql_query("create primary index on `default`.scope1.collection13")
        self.sleep(10)
        for test in tests:
            result = self.cb_cluster.run_n1ql_query(test['gsi_query'])
            test['gsi_result'] = result['results']
        self.cb_cluster.run_n1ql_query("drop primary index on `default`.scope1.collection13")
        self.sleep(10)

        errors_found = self._perform_results_checks(tests=tests,
                                                    index_configuration=index_configuration,
                                                    custom_mapping=custom_mapping, check_pushdown=check_pushdown)
        if errors_found:
            errors.append("Errors are detected for DOC_ID prefix Flex queries. Check logs for details.")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_flex_pushdown_negative_numeric_ranges(self):
        errors = []
        self._create_collections(scope="scope1", collection="collection14")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1", collections="collection14", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1", collection="collection14")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True,
                                                _type=_type, analyzer="keyword", scope="scope1",
                                                collections=["collection14"], no_check=False, cluster=self.cb_cluster)
        fts_idx.index_definition['params']['mapping']['default_analyzer'] = "keyword"
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()

        self._wait_for_collection_index(fts_idx)

        check_pushdown = False
        relations = ['<', '<=', '=', '>', '>=']
        _data_types = {
            "number": {"field": "salary"}
        }
        index_configuration = "FTS"
        custom_mapping = False
        index_hint = "USING FTS"

        tests = []
        for relation in relations:
            condition = ""
            if relation == '<':
                condition = ' salary > -100 and salary < -10'
            elif relation == '<=':
                condition = ' salary >= -100 and salary <= -10'
            elif relation == '>':
                condition = ' salary > -10 and salary < -1'
            elif relation == '>=':
                condition = ' salary >= -10 and salary <= -1'
            elif relation == "=":
                condition = ' salary = -10 '

            flex_query = "select count(*) from `default`.scope1.collection14 USE INDEX({0}) where {1}" .\
                    format(index_hint, condition)
            gsi_query = "select count(*) from `default`.scope1.collection14 USE INDEX({0}) where {1}" .\
                    format(index_hint, condition)
            test = {}
            test['flex_query'] = flex_query
            test['gsi_query'] = gsi_query
            test['flex_result'] = {}
            test['flex_explain'] = {}
            test['gsi_result'] = {}
            test['errors'] = []
            tests.append(test)

        self.cb_cluster.run_n1ql_query("create primary index on `default`.scope1.collection14")
        self.sleep(10)
        for test in tests:
            result = self.cb_cluster.run_n1ql_query(test['gsi_query'])
            test['gsi_result'] = result['results']
        self.cb_cluster.run_n1ql_query("drop primary index on `default`.scope1.collection14")
        self.sleep(10)

        errors_found = self._perform_results_checks(tests=tests,
                                                    index_configuration=index_configuration,
                                                    custom_mapping=custom_mapping, check_pushdown=check_pushdown)
        if errors_found:
            errors.append("Errors are detected for negative numeric ranges Flex queries. Check logs for details.")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_flex_and_search_pushdown(self):
        errors = []
        self._create_collections(scope="scope1", collection="collection15")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1", collections="collection15", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1", collection="collection15")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True,
                                                _type=_type, analyzer="keyword", scope="scope1",
                                                collections=["collection15"], no_check=False, cluster=self.cb_cluster)
        fts_idx.index_definition['params']['mapping']['default_analyzer'] = "keyword"
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()

        self._wait_for_collection_index(fts_idx)

        check_pushdown = False
        _data_types = {
            "text":  {"field": "type",
                        "search_condition": "{'query':{'field': 'type', 'match':'emp'}}",
                        "flex_condition": "a.`type`='emp'"},
            "number": {"field": "salary",
                        "search_condition": "{'query':{'min': 1000, 'max': 100000, 'field': 'salary'}}",
                        "flex_condition": "a.salary>1000 and a.salary<100000"},
            "boolean": {"field": "is_manager",
                        "search_condition": "{'query':{'bool': true, 'field': 'is_manager'}}",
                        "flex_condition": "a.is_manager=true"},
            "datetime":    {"field": "join_date",
                        "search_condition": "{'start': '2001-10-09', 'end': '2016-10-31', 'field': 'join_date'}",
                        "flex_condition": "a.join_date > '2001-10-09' and a.join_date < '2016-10-31'"}
        }
        index_configuration = "FTS"
        custom_mapping = False
        index_hint = "USING FTS"

        tests = []
        for _key1 in _data_types.keys():
            for _key2 in _data_types.keys():
                flex_query = "select count(*) from `default`.scope1.collection15 a USE INDEX({0}) where {1} and search(a, {2})".\
                        format(index_hint, _data_types[_key1]['flex_condition'], _data_types[_key2]['search_condition'])
                gsi_query = "select count(*) from `default`.scope1.collection15 a where {0} and search(a, {1})".\
                        format(_data_types[_key1]['flex_condition'], _data_types[_key2]['search_condition'])
                test = {}
                test['flex_query'] = flex_query
                test['gsi_query'] = gsi_query
                test['flex_result'] = {}
                test['flex_explain'] = {}
                test['gsi_result'] = {}
                test['errors'] = []
                tests.append(test)

        self.cb_cluster.run_n1ql_query("create primary index on `default`.scope1.collection15")
        self.sleep(10)
        for test in tests:
            result = self.cb_cluster.run_n1ql_query(test['gsi_query'])
            test['gsi_result'] = result['results']
        self.cb_cluster.run_n1ql_query("drop primary index on `default`.scope1.collection15")
        self.sleep(10)

        errors_found = self._perform_results_checks(tests=tests,
                                                    index_configuration=index_configuration,
                                                    custom_mapping=custom_mapping, check_pushdown=check_pushdown)
        if errors_found:
            errors.append("Errors are detected for Flex + Search queries. Check logs for details.")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    test_data = {
        "doc_1": {
            "num": 1,
            "str": "str_1",
            "bool": True,
            "array": ["array1_1", "array1_2"],
            "obj": {"key": "key1", "val": "val1"},
            "filler": "filler"
        },
        "doc_2": {
            "num": 2,
            "str": "str_2",
            "bool": False,
            "array": ["array2_1", "array2_2"],
            "obj": {"key": "key2", "val": "val2"},
            "filler": "filler"
        },
        "doc_3": {
            "num": 3,
            "str": "str_3",
            "bool": True,
            "array": ["array3_1", "array3_2"],
            "obj": {"key": "key3", "val": "val3"},
            "filler": "filler"
        },
        "doc_4": {
            "num": 4,
            "str": "str_4",
            "bool": False,
            "array": ["array4_1", "array4_2"],
            "obj": {"key": "key4", "val": "val4"},
            "filler": "filler"
        },
        "doc_5": {
            "num": 5,
            "str": "str_5",
            "bool": True,
            "array": ["array5_1", "array5_2"],
            "obj": {"key": "key5", "val": "val5"},
            "filler": "filler"
        },
        "doc_10": {
            "num": 10,
            "str": "str_10",
            "bool": False,
            "array": ["array10_1", "array10_2"],
            "obj": {"key": "key10", "val": "val10"},
            "filler": "filler"
        },
    }

    def _load_search_before_search_after_test_data(self, bucket, test_data):
        for key in test_data:
            query = "insert into "+bucket+" (KEY, VALUE) VALUES " \
                                          "('"+str(key)+"', " \
                                          ""+str(test_data[key])+")"
            self.cb_cluster.run_n1ql_query(query=query)

    def _test_search_before(self):
        errors = []
        bucket = self.cb_cluster.get_bucket_by_name('default')
        self._load_search_before_search_after_test_data(bucket.name, self.test_data)
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, collection_index=False)

        _type = None

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=False,
                                                _type=_type, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(len(self.test_data))

        full_size = len(self.test_data)
        partial_size = 1
        partial_start_index = 3
        sort_mode = ['_id']

        cluster = fts_idx.get_cluster()
        self.sleep(10)
        all_fts_query = {"explain": False, "fields": ["*"], "highlight": {}, "query": {"match": "filler", "field": "filler"},"size": full_size, "sort": sort_mode}
        all_hits, all_matches, _, _ = cluster.run_fts_query(fts_idx.name, all_fts_query)
        if all_hits is None or all_matches is None:
            errors.append(f"test is failed: no results were returned by fts query: {all_fts_query}")
            return errors
        search_before_param = all_matches[partial_start_index]['sort']

        for i in range(0, len(search_before_param)):
            if search_before_param[i] == "_score":
                search_before_param[i] = str(all_matches[partial_start_index]['score'])

        search_before_fts_query = {"explain": False, "fields": ["*"], "highlight": {}, "query": {"match": "filler", "field": "filler"},"size": partial_size, "sort": sort_mode, "search_before": search_before_param}
        _, search_before_matches, _, _ = cluster.run_fts_query(fts_idx.name, search_before_fts_query)

        all_results_ids = []
        search_before_results_ids = []

        for match in all_matches:
            all_results_ids.append(match['id'])

        for match in search_before_matches:
            search_before_results_ids.append(match['id'])

        for i in range(0, partial_size-1):
            if i in range(0, len(search_before_results_ids) - 1):
                if search_before_results_ids[i] != all_results_ids[partial_start_index-partial_size+i]:
                    errors.append("test is failed")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_search_after(self):
        errors = []
        bucket = self.cb_cluster.get_bucket_by_name('default')
        self._load_search_before_search_after_test_data(bucket.name, self.test_data)

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, collection_index=False)

        _type = None

        index = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                              source_name="default", index_type='fulltext-index',
                                              index_params=None, plan_params=None,
                                              source_params=None, source_uuid=None, collection_index=False,
                                              _type=_type, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(len(self.test_data))
        self.sleep(10)

        full_size = len(self.test_data)
        partial_size = 1
        partial_start_index = 3
        sort_mode = ['_id']

        cluster = index.get_cluster()

        all_fts_query = {"explain": False, "fields": ["*"], "highlight": {}, "query": {"match": "filler", "field": "filler"},"size": full_size, "sort": sort_mode}
        all_hits, all_matches, _, _ = cluster.run_fts_query(index.name, all_fts_query)

        search_before_param = all_matches[partial_start_index]['sort']

        for i in range(0, len(search_before_param)):
            if search_before_param[i] == "_score":
                search_before_param[i] = str(all_matches[partial_start_index]['score'])

        search_before_fts_query = {"explain": False, "fields": ["*"], "highlight": {}, "query": {"match": "filler", "field": "filler"},"size": partial_size, "sort": sort_mode, "search_after": search_before_param}
        _, search_before_matches, _, _ = cluster.run_fts_query(index.name, search_before_fts_query)
        all_results_ids = []
        search_before_results_ids = []

        for match in all_matches:
            all_results_ids.append(match['id'])

        for match in search_before_matches:
            search_before_results_ids.append(match['id'])

        for i in range(0, partial_size-1):
            if i in range(0, len(search_before_results_ids)-1):
                if search_before_results_ids[i] != all_results_ids[partial_start_index+1+i]:
                    errors.append("test is failed")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    def _test_new_metrics(self, endpoint=None):
        errors = []
        fts_node = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=False)

        self._create_collections(scope="scope1", collection="collection25")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False, scope="scope1", collections="collection25", collection_index=True)
        fts_callable.load_data(100000)

        _type = self.__define_index_parameters_collection_related(container_type="collection", scope="scope1", collection="collection25")

        fts_idx = fts_callable.create_fts_index("idx1", source_type='couchbase',
                                                source_name="default", index_type='fulltext-index',
                                                index_params=None, plan_params=None,
                                                source_params=None, source_uuid=None, collection_index=True,
                                                _type=_type, analyzer="standard", scope="scope1",
                                                collections=["collection25"], no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(100000)
        rest = RestConnection(fts_node)
        fts_port = fts_node.fts_port or self.fts_port
        status, content = rest.get_rest_endpoint_data(endpoint, ip=fts_node.ip, port=fts_port)
        if not status:
            errors.append(f"Endpoint {endpoint} is not accessible.")

        fts_callable.delete_fts_index("idx1")
        fts_callable.flush_buckets(["default"])
        return errors

    # ======================================================================
    # scan_plus / request_plus upgrade tests
    # ======================================================================

    def _scan_plus_setup_sdk(self):
        """Return (cluster, default_collection) via Couchbase Python SDK v4."""
        from couchbase.cluster import Cluster
        from couchbase.auth import PasswordAuthenticator
        from couchbase.options import ClusterOptions
        auth = PasswordAuthenticator(self.master.rest_username, self.master.rest_password)
        cluster = Cluster(f'couchbase://{self.master.ip}', ClusterOptions(auth))
        collection = cluster.bucket('default').default_collection()
        return cluster, collection

    def _test_scan_plus_pre_upgrade(self, fts_idx):
        """
        Stage 0 — all nodes pre-8.1.
        scan_plus query must fail: feature does not exist on the old version.
        """
        log.info("=" * 20 + " _test_scan_plus_pre_upgrade")
        errors = []
        hits, matches, _, status = fts_idx.execute_query(
            {"match_all": {}},
            zero_results_ok=True,
            return_raw_hits=True,
            consistency_level="scan_plus",
            consistency_vectors=None,
            fields=["val"],
        )
        if hits != -1 and status != 'fail':
            errors.append(
                f"scan_plus query unexpectedly succeeded on pre-8.1 cluster "
                f"(hits={hits}, status={status})"
            )
        else:
            log.info(f"[pre-upgrade] Got expected failure — status={status}, error={matches}")
        return errors

    def _test_scan_plus_mixed_v2(self, fts_idx, upgraded_node):
        """
        V-2 — coordinating FTS node is 8.1, others may be pre-8.1.
        scan_plus routed to the upgraded coordinator must succeed.
        """
        log.info("=" * 20 + " _test_scan_plus_mixed_v2")
        errors = []
        hits, matches, _, status = fts_idx.execute_query(
            {"match_all": {}},
            zero_results_ok=True,
            return_raw_hits=True,
            consistency_level="scan_plus",
            consistency_vectors=None,
            fields=["val"],
            node=upgraded_node,
        )
        if status == 'fail' or hits == -1:
            errors.append(
                f"[V-2] scan_plus via upgraded coordinator failed unexpectedly "
                f"(hits={hits}, status={status}, error={matches})"
            )
        return errors

    def _test_scan_plus_mixed_v3(self, fts_idx, old_node):
        """
        V-3 — coordinating FTS node is pre-8.1.
        scan_plus routed to the old coordinator must fail with a version error.
        """
        log.info("=" * 20 + " _test_scan_plus_mixed_v3")
        errors = []
        expected_err_fragment = "unsupported consistencyLevel: scan_plus"
        hits, matches, _, status = fts_idx.execute_query(
            {"match_all": {}},
            zero_results_ok=True,
            return_raw_hits=True,
            consistency_level="scan_plus",
            consistency_vectors=None,
            fields=["val"],
            node=old_node,
        )
        if hits != -1 and status != 'fail':
            errors.append(
                f"[V-3] scan_plus via pre-8.1 coordinator unexpectedly succeeded "
                f"(hits={hits}, status={status})"
            )
        else:
            err_str = str(matches)
            log.info(f"[V-3] Got expected failure — error={err_str}")
            if expected_err_fragment not in err_str:
                log.warning(
                    f"[V-3] Error did not contain expected fragment "
                    f"'{expected_err_fragment}' — update placeholder. "
                    f"Actual: {err_str}"
                )
        return errors

    def _test_scan_plus_post_upgrade(self, fts_idx, hashmap):
        """
        V-1 — all nodes at 8.1.
        scan_plus must return results that exactly match the HashMap snapshot
        (count + val).
        """
        log.info("=" * 20 + " _test_scan_plus_post_upgrade")
        errors = []
        snapshot = hashmap.snapshot()

        hits, matches, _, status = fts_idx.execute_query(
            {"match_all": {}},
            zero_results_ok=True,
            return_raw_hits=True,
            consistency_level="scan_plus",
            consistency_vectors=None,
            fields=["val"],
        )

        if hits == -1 or status == 'fail':
            return [f"[V-1] scan_plus query failed: status={status}, error={matches}"]

        log.info(f"[V-1] hits={hits}, snapshot_size={len(snapshot)}")

        if hits != len(snapshot):
            errors.append(
                f"[V-1] Doc count mismatch: FTS={hits}, snapshot={len(snapshot)}"
            )

        result_map = {}
        for match in (matches or []):
            doc_id = match.get('id')
            raw_val = match.get('fields', {}).get('val')
            if doc_id is not None and raw_val is not None:
                result_map[doc_id] = int(raw_val)

        for doc_id, expected_val in snapshot.items():
            if doc_id not in result_map:
                errors.append(
                    f"[V-1] Missing in FTS: '{doc_id}' (snapshot.val={expected_val})"
                )
            elif result_map[doc_id] != expected_val:
                errors.append(
                    f"[V-1] Val mismatch: '{doc_id}' "
                    f"result={result_map[doc_id]}, snapshot={expected_val}"
                )

        for doc_id in result_map:
            if doc_id not in snapshot:
                errors.append(f"[V-1] Extra doc in FTS: '{doc_id}'")

        return errors

    def test_scan_plus_online_upgrade(self):
        """
        Online upgrade test for the scan_plus (request_plus) consistency level.

        Validates version-gated behavior at three stages:
          Stage 0 — all nodes pre-8.1 : scan_plus must fail
          Stage 2 — one FTS node at 8.1 (mixed cluster):
              V-2: query routed to upgraded coordinator → must succeed
              V-3: query routed to old coordinator    → must fail (version error)
          Stage 4 — all FTS nodes at 8.1:
              V-1: scan_plus must return exact consistent results

        Requires ≥ 2 FTS nodes in the cluster.
        """
        mixed_upgrade_errors = {}
        post_upgrade_errors = {}

        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if len(fts_nodes) < 2:
            log.error("test_scan_plus_online_upgrade requires ≥ 2 FTS nodes")
            self.fail()

        # --- Setup: load seed docs, create index with stored val field ---
        _, collection = self._scan_plus_setup_sdk()
        hashmap = _ScanPlusHashMap()
        for _ in range(10):
            doc_id = f"scan_plus_upg_{uuid.uuid4().hex}"
            collection.upsert(doc_id, {'val': 1})
            hashmap.insert(doc_id, 1)

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False)
        fts_idx = fts_callable.create_fts_index(
            "scan_plus_upgrade_idx",
            source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False,
            cluster=self.cb_cluster,
        )
        fts_idx.add_child_field_to_default_mapping("val", "number")
        fts_idx.index_definition['uuid'] = fts_idx.get_uuid()
        fts_idx.update()
        fts_callable.wait_for_indexing_complete(10)

        # --- Stage 0: Pre-upgrade ---
        log.info("=" * 20 + " Stage 0: pre-upgrade scan_plus check")
        errors = self._test_scan_plus_pre_upgrade(fts_idx)
        if errors:
            mixed_upgrade_errors['pre_upgrade'] = errors

        # --- Stage 1: Upgrade one FTS node ---
        nodes_out = [fts_nodes[0]]
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
        rebalance.result()
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== First FTS node upgraded ====")
        self.sleep(120)

        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                node_str = "{0}:{1}".format(node.ip, node.port)
                if node_str in self.services_map[service]:
                    services_in.append(service)
        rebalance = self.cluster.async_rebalance(
            self.servers[:self.nodes_init], nodes_out, [], services=services_in
        )
        rebalance.result()

        upgraded_node = fts_nodes[0]
        old_node = fts_nodes[1]

        # --- Stage 2: Mixed cluster — V-2 and V-3 ---
        log.info("=" * 20 + " Stage 2: mixed cluster checks")
        errors = self._test_scan_plus_mixed_v2(fts_idx, upgraded_node)
        if errors:
            mixed_upgrade_errors['v2_upgraded_coordinator'] = errors

        errors = self._test_scan_plus_mixed_v3(fts_idx, old_node)
        if errors:
            mixed_upgrade_errors['v3_old_coordinator'] = errors

        # --- Stage 3: Upgrade remaining FTS nodes ---
        nodes_out = fts_nodes[1:]
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
        rebalance.result()
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== Remaining FTS nodes upgraded ====")
        self.sleep(120)

        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                node_str = "{0}:{1}".format(node.ip, node.port)
                if node_str in self.services_map[service]:
                    services_in.append(service)
        rebalance = self.cluster.async_rebalance(
            self.servers[:self.nodes_init], nodes_out, [], services=services_in
        )
        rebalance.result()

        # --- Stage 4: Post-upgrade — V-1 exact validation ---
        log.info("=" * 20 + " Stage 4: post-upgrade scan_plus validation")
        errors = self._test_scan_plus_post_upgrade(fts_idx, hashmap)
        if errors:
            post_upgrade_errors['v1_post_upgrade'] = errors

        fts_callable.delete_fts_index("scan_plus_upgrade_idx")
        fts_callable.flush_buckets(["default"])

        self.assertEquals(len(mixed_upgrade_errors.keys()), 0,
                          f"Mixed cluster scan_plus tests failed: {mixed_upgrade_errors}")
        self.assertEquals(len(post_upgrade_errors.keys()), 0,
                          f"Post-upgrade scan_plus tests failed: {post_upgrade_errors}")

    def get_nodes_in_cluster_after_upgrade(self, master_node=None):
        if master_node is None:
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

    # =========================================================================
    # Script Search: Upgrade Tests — Epic MB-65018
    # =========================================================================

    def _setup_udf_data(self):
        """Load UDF docs and create the index. Toggle is handled by callers at each stage"""
        from .udf_datagen.udf_datagen import generate_docs, compute_ground_truth
        self._cb_cluster = self.cb_cluster
        self._udf = UDFHelper(self)
        docs = generate_docs()
        self._udf_gt = compute_ground_truth()
        self._udf_total = len(docs)
        self._udf._load_udf_docs(docs)
        self._udf._create_udf_index()
        self._udf._wait_udf_index(self._udf_total)

    def _udf_normal_query(self):
        """Fire a plain FTS query. Returns (status, total_hits)."""
        s, r = self._udf._fts(self._udf._fts_index_path("query"), "POST", {
            "size": 5, "query": {"match": "hotel", "field": "type"},
        })
        return s, r.get("total_hits", 0)

    def _udf_script_query(self):
        """Fire a custom_filter (script) query. Returns (status, response_body)."""
        s, r = self._udf._fts(self._udf._fts_index_path("query"), "POST", {
            "size": 5,
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "source": "function f(doc, params){ return true; }",
            }},
        })
        return s, r

    def test_udf_online_upgrade(self):
        """
        Online rolling upgrade test for UDF / custom-script queries (MB-65018).

        Stage 0 — pre-upgrade baseline (all nodes old version):
            normal query → 200, script query → error (unknown query type on old version)
        Stage 1 — upgrade one FTS node (rebalance out, install new version, rebalance in)
        Stage 2 — mixed cluster check (one new node, one old node):
            normal query → 200, script query → error
            (old node: unknown type; new node: toggle OFF by default → 400)
        Stage 3 — upgrade remaining FTS nodes
        Stage 4 — post-upgrade check, toggle OFF (design-doc default = false):
            normal query → 200, script query → 400 (udf_disabled)
        Stage 5 — operator enables toggle:
            normal query → 200, script query → 200, hits correct
        """
        errors = {}

        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_udf_online_upgrade requires >= 2 FTS nodes")

        # Setup: load data and create index on pre-upgrade cluster.
        self._setup_udf_data()

        # Stage 0: pre-upgrade baseline
        log.info("=" * 20 + " Stage 0: pre-upgrade UDF check")

        s, hits = self._udf_normal_query()
        if s != 200:
            errors['s0_normal'] = f"normal query failed pre-upgrade: status={s}"
        log.info(f"Stage 0: normal query status={s} hits={hits}")

        s, r = self._udf_script_query()
        if s == 200:
            errors['s0_script'] = f"script query should fail pre-upgrade (unknown type), got 200"
        log.info(f"Stage 0: script query status={s} (expect non-200 on pre-upgrade node)")

        # Stage 1: upgrade one FTS node
        nodes_out = [fts_nodes[0]]
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
        rebalance.result()
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== First FTS node upgraded ====")
        self.sleep(120)

        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                if "{0}:{1}".format(node.ip, node.port) in self.services_map[service]:
                    services_in.append(service)
        self.cluster.async_rebalance(
            self.servers[:self.nodes_init], nodes_out, [], services=services_in
        ).result()

        # Stage 2: mixed cluster
        # old node: unknown query type → error
        # new node: toggle OFF by default → 400 udf_disabled
        # coordinator: error from at least one shard → returns error (design doc Case 3)
        log.info("=" * 20 + " Stage 2: mixed cluster UDF check")

        s, hits = self._udf_normal_query()
        if s != 200:
            errors['s2_normal'] = f"normal query failed in mixed cluster: status={s}"
        log.info(f"Stage 2: normal query status={s} hits={hits}")

        s, r = self._udf_script_query()
        if s == 200:
            errors['s2_script'] = f"script query should fail in mixed cluster, got 200"
        log.info(f"Stage 2: script query status={s} (expect non-200, mixed cluster)")

        # Stage 3: upgrade remaining FTS nodes
        nodes_out = fts_nodes[1:]
        rebalance = self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out)
        rebalance.result()
        upgrade_th = self._async_update(self.upgrade_to, nodes_out)
        for th in upgrade_th:
            th.join()
        log.info("==== All FTS nodes upgraded ====")
        self.sleep(120)

        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                if "{0}:{1}".format(node.ip, node.port) in self.services_map[service]:
                    services_in.append(service)
        self.cluster.async_rebalance(
            self.servers[:self.nodes_init], nodes_out, [], services=services_in
        ).result()

        # Stage 4: post-upgrade, toggle OFF (default per design doc)
        log.info("=" * 20 + " Stage 4: post-upgrade toggle OFF")

        s, hits = self._udf_normal_query()
        if s != 200:
            errors['s4_normal'] = f"normal query failed post-upgrade: status={s}"
        log.info(f"Stage 4: normal query status={s} hits={hits}")

        s, r = self._udf_script_query()
        if s != 400:
            errors['s4_script'] = f"post-upgrade toggle OFF: expected 400 (udf_disabled), got {s}"
        log.info(f"Stage 4: script query status={s} (expect 400 — toggle OFF by default)")

        # Stage 5: enable toggle
        log.info("=" * 20 + " Stage 5: enable UDF toggle")
        self._udf._enable_udf()
        time.sleep(3)  # propagation ~1-2s

        s, hits = self._udf_normal_query()
        if s != 200:
            errors['s5_normal'] = f"normal query failed after toggle ON: status={s}"
        log.info(f"Stage 5: normal query status={s} hits={hits}")

        gt = self._udf_gt
        hits_script, err_script = self._udf._udf_query({
            "size": gt["cf_hotels"],
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        if err_script or hits_script != gt["cf_hotels"]:
            errors['s5_script'] = f"script query failed after toggle ON: hits={hits_script} err={err_script}"
        log.info(f"Stage 5: script query hits={hits_script} (expect {gt['cf_hotels']})")

        if errors:
            self.fail("test_udf_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_udf_online_upgrade PASSED")

    # =========================================================================
    # =========================================================================

    def _upgrade_workload(self, label, driver, index, load_fn=None, nodes_changing=()):
        """Concurrent CRUD + query workload around one rebalance of an upgrade."""
        if driver is None:
            return contextlib.nullcontext()

        driver_cluster = getattr(driver, 'cb_cluster', None)
        if driver_cluster is not None and hasattr(driver_cluster, 'update_servers'):
            changing = {n.ip for n in nodes_changing}
            servers = self.servers[:self.nodes_init]
            stable = [s for s in servers if s.ip not in changing]
            if not stable:
                self.fail(f"{label}: every node is changing, no node left to drive the workload")
            driver_cluster.update_servers(stable + [s for s in servers if s.ip in changing])

        workload = FTSConcurrentWorkload(self, index=index, driver=driver, label=label,
                                         load_fn=load_fn)

        @contextlib.contextmanager
        def _run():
            with workload:
                yield
            self.upgrade_workload_errors.extend(workload.errors)

        return _run()

    def _assert_cluster_fully_upgraded(self, label=""):
        """Every cluster node must be on upgrade_to before version-gated checks run.

        A single node left behind silently disables cluster-wide features
        (encryption at rest among them) while every individual node upgrade still
        reports success, so the suite would otherwise carry on testing nothing.
        Returns a list of findings.
        """
        errors = []
        target = str(self.upgrade_to or "").split('-')[0]
        try:
            rest = RestConnection(self.master)
            versions = rest.get_nodes_versions()
        except Exception as err:
            return [f"[{label}] could not read node versions: {err}"]

        stale = [v for v in versions if not str(v).startswith(target)]
        if stale:
            errors.append(
                f"[{label}] not every cluster node is on {self.upgrade_to}: {versions}. "
                f"A node left on the old build blocks cluster-wide features.")
        else:
            log.info(f"[{label}] all cluster nodes on {target}: {versions}")

        try:
            compat = rest.get_pools_default().get("nodes", [{}])[0].get("clusterCompatibility")
            major = str(target).split('.')[0]
            minor = str(target).split('.')[1] if '.' in str(target) else '0'
            expected = int(major) * 65536 + int(minor)
            if compat is not None and int(compat) < expected:
                errors.append(
                    f"[{label}] cluster compatibility is {compat}, expected >= {expected} "
                    f"for {target}. Version-gated features stay disabled until it advances.")
            else:
                log.info(f"[{label}] cluster compatibility {compat} (>= {expected})")
        except Exception as err:
            log.warning(f"[{label}] could not read cluster compatibility: {err}")
        return errors

    def _remaining_cluster_nodes(self, already_upgraded):
        """Cluster nodes not in `already_upgraded`, master last."""
        done = {(n.ip, str(n.port)) for n in already_upgraded}
        rest = [n for n in self.servers[:self.nodes_init]
                if (n.ip, str(n.port)) not in done]
        master_ip = getattr(self.master, 'ip', None)
        return sorted(rest, key=lambda n: n.ip == master_ip)

    def _upgrade_rest_of_cluster(self, already_upgraded, label, driver=None, index=None,
                                 load_fn=None):
        """Upgrade every remaining cluster node, so the cluster ends fully upgraded.

        Upgrading only the FTS nodes leaves cluster-wide features (encryption at
        rest, for one) still served by a pre-upgrade master.
        """
        remaining = self._remaining_cluster_nodes(already_upgraded)
        if not remaining:
            return []
        for node in remaining:
            self._move_rest_endpoint_off(node, label)
            self._rolling_upgrade_fts_nodes([node], label=f"{label} [{node.ip}]",
                                            driver=driver, index=index, load_fn=load_fn)
        return remaining

    def _move_rest_endpoint_off(self, node, label=""):
        """Ensure `node` is not self.servers[0] before it is rebalanced out.

        RebalanceTask talks to servers[0] (task.py: RestConnection(self.servers[0])),
        so rebalancing that same node out and back in makes ns_server reject the
        add as a self-join. Rotate another cluster node to the front instead;
        membership is unchanged, only the order.
        """
        if self.servers[0].ip != node.ip:
            return
        cluster = self.servers[:self.nodes_init]
        tail = self.servers[self.nodes_init:]
        replacement = next((s for s in cluster if s.ip != node.ip), None)
        if replacement is None:
            return
        self.servers = ([replacement] + [s for s in cluster if s.ip != replacement.ip]) + tail
        self.master = replacement
        self.rest = RestConnection(self.master)
        log.info(f"{label}: REST endpoint moved to {replacement.ip} before upgrading {node.ip}")

    def construct_custom_plan_params(self, replicas, partitions):
        """Plan params for an FTS index."""
        return {'numReplicas': replicas, 'indexPartitions': partitions}

    def get_fts_query_node(self):
        """Node to send FTS queries to; servers[0] may not run fts."""
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes:
            self.log.warning("no node in the cluster runs fts, falling back to %s"
                             % self.servers[0].ip)
            return self.servers[0]
        return fts_nodes[0]

    def _rolling_upgrade_fts_nodes(self, nodes_out, label="", version=None,
                                   driver=None, index=None, load_fn=None):
        """Rebalance nodes out, install `version` on them, rebalance back in."""
        version = version or self.upgrade_to
        log.info("=" * 20 + f" Rolling upgrade {label}: {[n.ip for n in nodes_out]} -> {version}")

        # CBQE-8242
        with self._upgrade_workload(f"{label} rebalance-out", driver, index, load_fn,
                                    nodes_changing=nodes_out):
            self.cluster.async_rebalance(self.servers[:self.nodes_init], [], nodes_out).result()

        for thread in self._async_update(version, nodes_out):
            thread.join()
        log.info(f"==== {label}: nodes upgraded to {version} ====")
        self.sleep(120)

        services_in = []
        for service in list(self.services_map.keys()):
            for node in nodes_out:
                if "{0}:{1}".format(node.ip, node.port) in self.services_map[service]:
                    services_in.append(service)
        with self._upgrade_workload(f"{label} rebalance-in", driver, index, load_fn,
                                    nodes_changing=nodes_out):
            self.cluster.async_rebalance(
                self.servers[:self.nodes_init], nodes_out, [], services=services_in
            ).result()
        log.info(f"==== {label}: nodes rebalanced back in ====")
        return nodes_out

    def _offline_upgrade_all_nodes(self, label="", version=None):
        # CBQE-8242
        """Stop every node, upgrade them all to `version`, bring the cluster back up."""
        version = version or self.upgrade_to
        log.info("=" * 20 + f" Offline upgrade {label}: stopping all nodes -> {version}")
        for server in self.servers:
            remote = RemoteMachineShellConnection(server)
            remote.stop_server()
            remote.disconnect()

        for thread in self._async_update(version, self.servers):
            thread.join()
        self.add_built_in_server_user()
        log.info(f"==== {label}: offline upgrade to {version} complete ====")
        self.sleep(120)

    # =========================================================================
    # =========================================================================

    def _totoro_post_upgrade_checks(self, label):
        """CBQE-8242 items 2-4 applied to the Totoro feature upgrade tests."""
        errors = {}
        if self.upgrade_workload_errors:
            errors['workload_during_upgrade'] = list(self.upgrade_workload_errors)
            self.upgrade_workload_errors = []

        crud_errors = self._post_upgrade_crud_all_buckets(label=label)
        if crud_errors:
            errors['post_upgrade_crud_all_buckets'] = crud_errors

        index_errors = self._post_upgrade_new_index_check(
            label=label, index_name="totoro_post_idx")
        if index_errors:
            errors['post_upgrade_new_index'] = index_errors
        return errors

    def _vector_feature_knobs(self):
        """Read the Totoro vector knobs from conf params."""
        knobs = {}
        bq_index_type = self.input.param("bq_index_type", None)
        if bq_index_type:
            # A value containing a comma has to be written """ivf,rabitq""" in the
            # conf so the parser does not split it on the comma, but testrunner
            # hands the quotes through verbatim. Unstripped, FTS rejects it:
            #   invalid vector index optimization: '"""ivf,rabitq"""',
            #   valid optimizations are: [bivf-sq8 ivf,rabitq ...]
            # -- i.e. the value is right and only the quoting is wrong.
            knobs['bq_index_type'] = str(bq_index_type).strip().strip('"').strip("'")
        if self.input.param("fastmerge", False):
            knobs['fastmerge'] = True
        if self.input.param("gpu_index", False):
            knobs['gpu'] = True
        return knobs

    def _vector_feature_label(self, knobs):
        return ", ".join(f"{k}={v}" for k, v in sorted(knobs.items())) or "none"

    @staticmethod
    def _version_at_least(version, major, minor):
        """True if a 'X.Y.Z-build' string is >= major.minor. False if unparseable."""
        try:
            parts = str(version or "").split('-')[0].split('.')
            return (int(parts[0]), int(parts[1] if len(parts) > 1 else 0)) >= (major, minor)
        except (ValueError, IndexError):
            log.warning(f"could not parse version {version!r}; treating it as older")
            return False

    def _initial_version_is_totoro(self):
        """True when the pre-upgrade build is already on the upgrade_to line.

        The Totoro knob validation ("binary quantized vector fields not supported
        in this cluster") only exists on the target build, so a pre-upgrade
        negative check is only meaningful when initial_version is already there --
        otherwise the old build just stores the unknown value and ignores it.
        Keyed off upgrade_to rather than a hardcoded version: 8.0.0 does NOT
        validate these knobs any more than 7.6 does.
        """
        target = str(self.upgrade_to or "").split('-')[0].split('.')
        try:
            return self._version_at_least(
                self.initial_version, int(target[0]), int(target[1] if len(target) > 1 else 0))
        except (ValueError, IndexError):
            log.warning(f"could not parse upgrade_to {self.upgrade_to!r}; "
                        f"treating initial_version as pre-feature")
            return False

    def _pre_upgrade_has_secrets_api(self):
        """True when initial_version already ships the ns_server secrets API.

        encryptionKeys/secrets and bucket-level encryption-at-rest are ns_server
        features that exist from 8.0 onward; only FTS *service* encryption is new
        on the Totoro line. So "the secrets API must not answer before the
        upgrade" is only a valid assertion when starting below 8.0.
        """
        return self._version_at_least(self.initial_version, 8, 0)

    def _wait_vector_index_ready(self, index_name, label="", timeout=None, poll=15,
                                 bucket="_default", scope="_default", min_count=None):
        """Block until an FTS index is really serving, before measuring recall.

        A fixed sleep is not enough. A kNN query fired seconds after a rebalance or
        an index rebuild comes back empty, and run_vector_queries_stats reports that
        as 0 accuracy/recall rather than as a not-ready index.

        fts_callable.wait_for_indexing_complete() cannot be used here: it walks the
        in-memory index registry, which an FTSCallable rebuilt after a rebalance does
        not have.

        Ready means the indexed doc count is at least k (so a k-NN query can fill its
        result set) and has stopped moving across two consecutive polls. Returns
        True if it settled; on timeout it warns and returns False, leaving the
        caller's own query assertion to decide the outcome.
        """
        timeout = self.vector_index_ready_timeout if timeout is None else timeout
        deadline = time.time() + timeout
        previous, count = None, None
        while time.time() < deadline:
            try:
                count = RestConnection(
                    self.get_fts_query_node()).get_fts_index_doc_count(
                    index_name, bucket=bucket, scope=scope)
            except Exception as err:
                log.info(f"{label}waiting for '{index_name}' to answer /count: {err}")
                count = None
            if count is not None:
                log.info(f"{label}'{index_name}' indexed doc count: {count} "
                         f"(previous poll {previous})")
                if count >= max(self.vector_k, min_count or 0) and count == previous:
                    log.info(f"{label}'{index_name}' is steady at {count} docs - ready")
                    return True
                previous = count
            self.sleep(poll, f"{label}waiting for '{index_name}' to finish indexing")
        log.warning(f"{label}'{index_name}' never steadied within {timeout}s "
                    f"(last indexed doc count {count}, k={self.vector_k}); "
                    f"querying it anyway")
        return False

    # Load the WHOLE base set. The loader starts at id 10000000 and
    # run_vector_query maps a hit back to a dataset index with
    # int(id[3:]) - 10000001, so end_index 10005001 covered only indices 0..4999 --
    # half of siftsmall's 10000 base vectors. The groundtruth is computed over all
    # 10000 (observed references up to index 9814), so ~half of every query's true
    # neighbours were never in the index and recall was capped near 50% by
    # construction. That ceiling is why the baseline measured ~52% and why
    # expected_accuracy_and_recall was set to 50 -- a threshold calibrated to the
    # bug, which made the gate both vacuous and razor-thin at once.
    VECTOR_END_INDEX = 10010001

    def _wait_vector_recall_stable(self, fts_callable, index_name, label="",
                                   timeout=None, poll=30, delta=1.0, measure=None):
        """Re-measure recall until it stops moving, for index types that train.

        _wait_vector_index_ready only proves the DOC COUNT is steady. A quantized
        (BQ/IVF) index can report every document while its quantizer is still
        training, and it answers happily with a full k results that are close to
        random -- which is indistinguishable from "BQ is broken" in a single
        measurement.

        So sample recall repeatedly and watch the trajectory. A flat one rules out
        "queried too early" and makes a low number worth reporting; a climbing one
        means the wait was needed. Either way the trajectory is logged, so the next
        run answers the question instead of leaving it to be argued.
        """
        timeout = self.vector_recall_settle_timeout if timeout is None else timeout
        deadline = time.time() + timeout
        trajectory, previous = [], None
        while time.time() < deadline:
            if measure is not None:
                stats = measure()
            else:
                _, stats = fts_callable.run_vector_queries_stats(index_name=index_name)
            recall = stats.get('fts_recall', 0)
            trajectory.append(recall)
            if previous is not None and abs(recall - previous) <= delta:
                break
            previous = recall
            self.sleep(poll, f"{label}re-measuring '{index_name}' recall "
                             f"(trajectory so far: {trajectory})")
        verdict = ("flat - not a training/timing artefact"
                   if len(trajectory) > 1 and max(trajectory) - min(trajectory) <= delta
                   else "moved while settling")
        self.log.info(f"{label}'{index_name}' recall trajectory {trajectory} "
                      f"({verdict})")
        return trajectory

    def _push_all_vector_data(self, fts_callable, end_index=None):
        """Load the vector dataset in the four xattr/base64 permutations.

        The corpus MUST NOT share a key space with the emp docs. push_vector_data
        defaults to documentIdPrefix="emp" over startIndex=10000000, and
        JsonDocGenerator(name="emp") keys its docs "emp" + str(10000000 + i) --
        so by default the vector docs ARE the first 5001 emp docs.
        FTSConcurrentWorkload reloads emp10000000..emp10009999 (workload_items,
        default 10000) and runs update/delete over the same range on every
        topology change, rewriting those docs without vector_data. The symptom is
        every kNN query after the first rebalance returning 0 hits for the rest of
        the test, while doc counts sit at a reassuring 100000 because the loader
        overwrote rather than inserted.

        VECTOR_DOC_PREFIX keeps the 3-character prefix that run_vector_query's
        int(match['id'][3:]) - 10000001 groundtruth mapping depends on, and the
        index does not key off the prefix (docid_prefix_delim is "").
        """
        end_index = self.VECTOR_END_INDEX if end_index is None else end_index
        for xattr in (False, True):
            for base64_flag in (False, True):
                # Only the FIRST pass creates the documents. All four passes write
                # the same key range, and a loader run with provideDefaultDocs=True
                # writes a whole document rather than adding a field to one -- so
                # asking every pass to create left the final doc shaped by the last
                # pass (xattr+base64) with no plain `vector_data` left in the body,
                # which is the field vec_legacy_idx maps. The historical emp-prefix
                # behaviour was exactly this: create once (by load_data), then layer
                # the three variants on top.
                create_docs = (not xattr) and (not base64_flag)
                try:
                    fts_callable.push_vector_data(
                        self.servers[0],
                        str(self.rest_settings.rest_username),
                        str(self.rest_settings.rest_password),
                        prefix=self.VECTOR_DOC_PREFIX,
                        provide_default_docs=create_docs,
                        xattr=xattr, base64Flag=base64_flag, end_index=end_index)
                except Exception as err:
                    log.warning(f"push_vector_data(xattr={xattr}, base64={base64_flag}) failed: {err}")

        # GoVectorLoader.load_data turns a failed container into a printed message
        # and returns normally, so the try/except above catches nothing: in one run
        # all 28 invocations failed with "Upsert operation failed. Retrying." and
        # the suite carried on to a baseline reporting 0 recall for what was really
        # "no vectors were ever loaded".
        #
        # A bucket item count cannot answer this -- basicStats.itemCount lags behind
        # the load, and 5k vector docs are lost in the noise of 100k emp docs, so a
        # delta can pass while nothing landed. Fetch real documents and look for the
        # field the index actually maps.
        self._assert_vector_corpus_landed()

    def _assert_vector_corpus_landed(self, sample=3, timeout=120, poll=10):
        """Fail unless sampled vector docs exist AND carry the indexed field."""
        keys = [f"{self.VECTOR_DOC_PREFIX}{10000001 + i}" for i in range(sample)]
        deadline = time.time() + timeout
        found, with_field, shapes = {}, [], {}
        while time.time() < deadline:
            try:
                found = RestConnection(self.master).get_items_info(keys, "default") or {}
            except Exception as err:
                log.warning(f"could not fetch vector docs {keys}: {err}")
                found = {}
            with_field, shapes = [], {}
            for key, doc in found.items():
                body = doc.get("json", doc) if isinstance(doc, dict) else doc
                if isinstance(body, (str, bytes)):
                    try:
                        body = json.loads(body)
                    except ValueError:
                        body = {}
                if isinstance(body, dict):
                    shapes[key] = sorted(body.keys())
                    if body.get(self.VECTOR_FIELD):
                        with_field.append(key)
            if with_field:
                break
            self.sleep(poll, f"waiting for '{self.VECTOR_DOC_PREFIX}' docs to land")

        # Log the shape either way -- if this ever fails again the log says exactly
        # what the loader wrote instead of leaving it to be inferred.
        log.info(f"vector corpus sample {keys}: fetched={sorted(found)}, "
                 f"carrying '{self.VECTOR_FIELD}'={with_field}, bodies={shapes}")
        if not found:
            self.fail(
                f"the vector corpus did not load: none of {keys} exist in 'default'. "
                f"Check the govectorloader output above for 'Upsert operation failed'.")
        if not with_field:
            self.fail(
                f"the vector corpus loaded but carries no '{self.VECTOR_FIELD}': "
                f"{shapes}. vec_legacy_idx maps that field, so kNN would return 0 "
                f"hits. A later loader pass has most likely replaced the document "
                f"written by the first.")

    def _validate_vector_feature_definition(self, index_name, knobs, node=None):
        """Confirm the requested Totoro knobs survived a round trip through FTS."""
        errors = []
        target = node if node is not None else self.get_fts_query_node()
        status, index_def = RestConnection(target).get_fts_index_definition(name=index_name)
        if not status:
            return [f"could not read definition of '{index_name}': {index_def}"]

        definition = index_def['indexDef']
        store = definition.get('params', {}).get('store', {})
        properties = (definition.get('params', {}).get('mapping', {})
                      .get('types', {}).get('_default._default', {}).get('properties', {}))

        vector_field = None
        for prop in properties.values():
            fields = prop.get('fields') or []
            if fields and fields[0].get('type', '').startswith('vector'):
                vector_field = fields[0]
                break
        if vector_field is None:
            errors.append(f"'{index_name}': no vector field found in definition {properties}")
            return errors

        if 'bq_index_type' in knobs:
            actual = vector_field.get('vector_index_optimized_for')
            if actual != knobs['bq_index_type']:
                errors.append(f"'{index_name}': vector_index_optimized_for="
                              f"{actual!r}, expected {knobs['bq_index_type']!r}")
        if 'fastmerge' in knobs:
            if not store.get('vector_index_fast_merge', False):
                errors.append(f"'{index_name}': vector_index_fast_merge not set in params.store: {store}")
        if 'gpu' in knobs:
            if not vector_field.get('gpu', False):
                errors.append(f"'{index_name}': gpu not set on vector field: {vector_field}")

        if not errors:
            log.info(f"'{index_name}': Totoro knobs validated ({self._vector_feature_label(knobs)})")
        return errors

    def _vector_upgrade_setup(self):
        """Pre-upgrade: load vectors, build a legacy index, capture a recall baseline."""
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(),
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        self._push_all_vector_data(fts_callable)

        plans = self.construct_custom_plan_params(0, self.input.param("num_partitions", 1))
        result, status = fts_callable.create_vector_index(
            False, False, self.LEGACY_VECTOR_INDEX, plans, dimensions=self.vector_dimension, node=self.get_fts_query_node())
        self.assertEqual(status, 200,
                         f"failed to create pre-upgrade legacy vector index: {result}")
        self._wait_vector_index_ready(self.LEGACY_VECTOR_INDEX, label="[baseline] ")

        passed, baseline = fts_callable.run_vector_queries_stats(
            index_name=self.LEGACY_VECTOR_INDEX)
        self.assertTrue(passed,
                        f"pre-upgrade baseline kNN queries failed on the old build: {baseline}")
        log.info(f"Pre-upgrade baseline for '{self.LEGACY_VECTOR_INDEX}': {baseline}")
        return fts_callable, baseline

    def _assert_feature_index_rejected(self, fts_callable, knobs, index_name, stage,
                                       node=None, strict=True):
        """A Totoro-knob index must not be usable before the cluster supports it.

        `strict` picks what "not usable" means, because the two pre-upgrade states
        behave differently:

        * strict=True -- some node is already 8.0+, so FTS knows the knob and
          actively refuses it ("binary quantized vector fields not supported in
          this cluster"). A 200 is a real failure.
        * strict=False -- the whole cluster predates the knob and does not
          validate it: vector_index_optimized_for already exists in 7.6 with a
          different value set, so an unknown value like bivf-sq8 is accepted,
          stored and ignored. A 200 is therefore expected and is NOT failed on.
          Reading the definition back cannot tell the two apart either, since the
          old build echoes the value it stored. The meaningful negative check is
          the strict one at Stage 2 / mixed-cluster; here we only record what the
          old build did.
        """
        errors = []
        plans = self.construct_custom_plan_params(0, 1)
        result, status = fts_callable.create_vector_index(
            False, False, index_name, plans, dimensions=self.vector_dimension,
            node=node, **knobs)
        if status != 200:
            log.info(f"[{stage}] got the expected rejection for "
                     f"{self._vector_feature_label(knobs)}: {result}")
            return errors

        if strict:
            errors.append(
                f"[{stage}] vector index with {self._vector_feature_label(knobs)} was "
                f"created on a cluster that does not fully support it (result={result})")
        else:
            log.info(
                f"[{stage}] initial_version={self.initial_version} accepted "
                f"{self._vector_feature_label(knobs)} (result={result}). Expected: a "
                f"pre-8.0 build stores the knob without implementing it. Acceptance "
                f"here is not evidence of support - the enforcing check is the "
                f"mixed-cluster stage.")

        try:
            fts_callable.delete_fts_index(index_name)
        except Exception as err:
            log.warning(f"could not clean up index '{index_name}': {err}")
        return errors

    def _metric_tolerance(self, metric):
        """Allowed drop for a recall/accuracy comparison.

        fts_accuracy is the mean of a per-query 0/1 outcome over
        vector_queries_count queries, so it can ONLY move in steps of
        100/vector_queries_count -- with the default 10 queries that is 10 points.
        vector_recall_tolerance defaults to 5, which is finer than one step, so a
        single borderline query flipping (70.0 -> 50.0 is two of them) is reported
        as a regression when it is quantisation noise. Never allow a tolerance
        below one query's worth.

        fts_recall is a continuous percentage, so it keeps the configured value.
        """
        tolerance = self.vector_recall_tolerance
        if metric == 'fts_accuracy':
            queries = max(1, int(self.input.param("vector_queries_count", 10)))
            tolerance = max(tolerance, 100.0 / queries)
        return tolerance

    def _validate_legacy_index_survived(self, fts_callable, baseline, stage):
        """The pre-upgrade index must still answer kNN queries at its baseline recall."""
        errors = []
        # Both call sites land immediately after a node upgrade + rebalance-in, when
        # the pindexes are still being replanned. Querying then returns 0 hits and
        # looks like a recall collapse.
        self._wait_vector_index_ready(self.LEGACY_VECTOR_INDEX, label=f"[{stage}] ")
        passed, stats = fts_callable.run_vector_queries_stats(index_name=self.LEGACY_VECTOR_INDEX)
        if not passed:
            errors.append(f"[{stage}] legacy vector index queries failed after upgrade: {stats}")
            return errors

        tolerance = self._metric_tolerance('fts_recall')
        before, after = baseline.get('fts_recall', 0), stats.get('fts_recall', 0)
        if after < before - tolerance:
            errors.append(
                f"[{stage}] legacy index fts_recall regressed across upgrade: "
                f"{before} -> {after} (tolerance {tolerance})")
        log.info(f"[{stage}] legacy index top-1 fts_accuracy "
                 f"{baseline.get('fts_accuracy', 0)} -> {stats.get('fts_accuracy', 0)}")
        log.info(f"[{stage}] legacy index survived upgrade: {stats} (baseline {baseline})")
        return errors

    def test_vector_features_online_upgrade(self):
        """Online rolling upgrade for the Totoro vector index features."""
        errors = {}
        knobs = self._vector_feature_knobs()
        if not knobs:
            self.skipTest("no vector feature requested - set bq_index_type, "
                          "fastmerge=True and/or gpu_index=True in the conf entry")
        log.info(f"Vector feature upgrade under test: {self._vector_feature_label(knobs)}")

        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_vector_features_online_upgrade requires >= 2 FTS nodes")

        log.info("=" * 20 + " Stage 0: pre-upgrade vector baseline")
        fts_callable, baseline = self._vector_upgrade_setup()

        # The whole cluster is still on initial_version here. Only a build already
        # on the upgrade_to line knows the Totoro knobs well enough to reject them.
        stage0 = self._assert_feature_index_rejected(
            fts_callable, knobs, "vec_feature_stage0", "Stage 0",
            strict=self._initial_version_is_totoro())
        if stage0:
            errors['s0_feature_index'] = stage0

        # CBQE-8242
        self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                        driver=fts_callable)

        log.info("=" * 20 + " Stage 2: mixed-cluster vector checks")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(), servers=self.servers)
        stage2 = self._validate_legacy_index_survived(fts_callable, baseline, "Stage 2")
        if stage2:
            errors['s2_legacy_index'] = stage2

        stage2_feature = self._assert_feature_index_rejected(
            fts_callable, knobs, "vec_feature_stage2", "Stage 2")
        if stage2_feature:
            errors['s2_feature_index'] = stage2_feature

        self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                      driver=fts_callable)

        log.info("=" * 20 + " Stage 4: post-upgrade vector feature checks")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(), servers=self.servers)
        errors.update(self._vector_post_upgrade_checks(fts_callable, knobs, baseline))

        errors.update(self._totoro_post_upgrade_checks("vector online upgrade"))

        if errors:
            self.fail("test_vector_features_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_vector_features_online_upgrade PASSED")

    def test_vector_features_offline_upgrade(self):
        """Offline upgrade for the Totoro vector index features."""
        errors = {}
        knobs = self._vector_feature_knobs()
        if not knobs:
            self.skipTest("no vector feature requested - set bq_index_type, "
                          "fastmerge=True and/or gpu_index=True in the conf entry")
        log.info(f"Vector feature offline upgrade under test: {self._vector_feature_label(knobs)}")

        log.info("=" * 20 + " Pre-upgrade vector baseline")
        fts_callable, baseline = self._vector_upgrade_setup()

        pre = self._assert_feature_index_rejected(
            fts_callable, knobs, "vec_feature_pre", "pre-upgrade",
            strict=self._initial_version_is_totoro())
        if pre:
            errors['pre_feature_index'] = pre

        self._offline_upgrade_all_nodes(label="vector features")

        log.info("=" * 20 + " Post-upgrade vector feature checks")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(), servers=self.servers)
        errors.update(self._vector_post_upgrade_checks(fts_callable, knobs, baseline))

        errors.update(self._totoro_post_upgrade_checks("vector offline upgrade"))

        if errors:
            self.fail("test_vector_features_offline_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_vector_features_offline_upgrade PASSED")

    def _bq_uses_cars(self, knobs):
        return 'bq_index_type' in knobs and self.bq_dataset == "cars"

    def _bq_cars_namespace(self):
        return self._bq_target

    def _bq_use_tls(self):
        return bool(getattr(self, "use_https", False) or getattr(self, "enforce_tls", False))

    def _bq_cars_index_body(self, index_name, knobs=None, store=None):
        bucket, scope, collections = self._bq_cars_namespace()
        knobs = knobs or {}
        field = {"name": self.bq_vector_field, "type": "vector", "index": True,
                 "dims": self.bq_dimension, "similarity": self.bq_similarity,
                 "vector_index_optimized_for": knobs.get('bq_index_type', "recall")}
        if knobs.get('gpu'):
            field["gpu"] = True
        store = dict(store) if store else {"indexType": "scorch"}
        if knobs.get('fastmerge'):
            store["vector_index_fast_merge"] = True
        types = {f"{scope}.{collection}": {
            "dynamic": False, "enabled": True,
            "properties": {self.bq_vector_field: {
                "enabled": True, "dynamic": False, "fields": [dict(field)]}}}
            for collection in collections}
        return {
            "name": index_name,
            "type": "fulltext-index",
            "sourceType": "gocbcore",
            "sourceName": bucket,
            "sourceParams": {},
            "planParams": {"maxPartitionsPerPIndex": 1024,
                           "indexPartitions": int(self.input.param("num_partitions", 1)),
                           "numReplicas": 0},
            "params": {
                "doc_config": {"docid_prefix_delim": "", "docid_regexp": "",
                               "mode": "scope.collection.type_field", "type_field": "type"},
                "mapping": {
                    "default_analyzer": "standard",
                    "default_datetime_parser": "dateTimeOptional",
                    "default_field": "_all",
                    "default_mapping": {"dynamic": True, "enabled": False},
                    "default_type": "_default",
                    "docvalues_dynamic": False,
                    "index_dynamic": True,
                    "store_dynamic": False,
                    "type_field": "_type",
                    "types": types},
                "store": store}}

    def _bq_cars_restore(self):
        try:
            restore_vector_backup(self.master, self.bq_backup_filename, self.bq_s3_bucket,
                                  region=self.input.param("region", "us-east-1"), log=self.log,
                                  use_https=self._bq_use_tls())
        except Exception as err:
            return [f"could not restore {self.bq_backup_filename}: {err}"]
        self.sleep(10, "waiting for the restored bucket to be ready")
        namespaces = restored_vector_namespaces(RestConnection(self.master))
        log.info(f"Restored namespaces: {namespaces}")
        if not namespaces:
            return [f"no namespaces found after restoring {self.bq_backup_filename}"]
        bucket, scope = namespaces[0]['bucket'], namespaces[0]['scope']
        collections = [ns['collection'] for ns in namespaces
                       if ns['bucket'] == bucket and ns['scope'] == scope]
        self._bq_target = (bucket, scope, collections)

        body = self._bq_cars_index_body(self.BQ_LEGACY_VECTOR_INDEX,
                                        store={"indexType": "scorch", "segmentVersion": 16})
        status, content = RestConnection(self.get_fts_query_node()).create_fts_index(
            self.BQ_LEGACY_VECTOR_INDEX, body, bucket=bucket, scope=scope, mode=True)
        if not status:
            return [f"failed to create '{self.BQ_LEGACY_VECTOR_INDEX}' "
                    f"on {bucket}.{scope}.{collections}: {content}"]
        log.info(f"'{self.BQ_LEGACY_VECTOR_INDEX}' created on {bucket}.{scope}.{collections}")
        return []

    def _bq_cars_fetch_vectors(self, node):
        from datetime import timedelta
        from couchbase.auth import PasswordAuthenticator
        from couchbase.cluster import Cluster
        from couchbase.kv_range_scan import RangeScan
        from couchbase.options import ClusterOptions, TLSVerifyMode
        bucket, scope, collections = self._bq_cars_namespace()
        rest = RestConnection(node)
        auth = PasswordAuthenticator(rest.username, rest.password)
        if self._bq_use_tls():
            cluster = Cluster.connect(f"couchbases://{node.ip}?tls_verify=none",
                                      ClusterOptions(auth, tls_verify=TLSVerifyMode.NONE))
        else:
            cluster = Cluster.connect(f"couchbase://{node.ip}", ClusterOptions(auth))
        doc_ids, vectors = [], []
        scanned = {}
        try:
            cluster.wait_until_ready(timedelta(seconds=60))
            for collection in collections:
                coll = cluster.bucket(bucket).scope(scope).collection(collection)
                scanned[collection] = 0
                for row in coll.scan(RangeScan()):
                    scanned[collection] += 1
                    body = row.content_as[dict]
                    vec = body.get(self.bq_vector_field) if isinstance(body, dict) else None
                    if isinstance(vec, list) and len(vec) == self.bq_dimension:
                        doc_ids.append(row.id)
                        vectors.append(vec)
        finally:
            cluster.close()
        log.info(f"fetched {len(vectors)} '{self.bq_vector_field}' vectors from "
                 f"{bucket}.{scope}.{collections}")
        kv_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        stats = CollectionsStats(node)
        shortfalls = []
        for collection, count in scanned.items():
            expected = stats.get_collection_item_count_cumulative(
                bucket, scope, collection, kv_nodes or [node])
            log.info(f"range scan of {bucket}.{scope}.{collection} returned {count} of "
                     f"{expected} docs")
            if count < expected:
                shortfalls.append(f"range scan of {bucket}.{scope}.{collection} returned "
                                  f"{count} docs but the collection holds {expected}")
        return doc_ids, vectors, shortfalls

    def _bq_cars_recall(self, index_name, ground_truth, doc_ids, query_vectors):
        import numpy as np
        bucket, scope, _ = self._bq_cars_namespace()
        rest = RestConnection(self.get_fts_query_node())
        k = int(self.vector_k)
        recalls, failures = [], 0
        for qvec in query_vectors:
            probe = np.array([qvec], dtype='float32')
            if self.bq_similarity in ("cosine", "COSINE"):
                probe = probe / max(np.linalg.norm(probe), 1e-12)
            _, idx = ground_truth.search(probe, k)
            truth = {doc_ids[i] for i in idx[0] if 0 <= i < len(doc_ids)}
            query = {"query": {"match_none": {}},
                     "knn": [{"field": self.bq_vector_field, "vector": qvec, "k": k}],
                     "size": k, "explain": False, "ctl": {"timeout": 60000}}
            try:
                hits, matches, _, _ = rest.run_fts_query(index_name, query,
                                                         bucket=bucket, scope=scope)
            except Exception as err:
                failures += 1
                log.warning(f"kNN query on '{index_name}' failed: {err}")
                continue
            if hits == -1 or not isinstance(matches, list):
                failures += 1
                log.warning(f"kNN query on '{index_name}' returned an error: {matches}")
                continue
            got = {m.get('id') for m in matches[:k]}
            recalls.append(100.0 * len(got & truth) / k)
        recall = round(sum(recalls) / len(recalls), 2) if recalls else 0
        stats = {'index_name': index_name, 'fts_recall': recall,
                 'queries': len(recalls), 'query_failures': failures}
        self.log.info(f"cars recall on '{index_name}': {stats}")
        return stats

    def _bq_cars_measure(self, index_name, label, ground_truth, doc_ids, query_vectors):
        bucket, scope, _ = self._bq_cars_namespace()
        self._wait_vector_index_ready(index_name, label=label, bucket=bucket, scope=scope,
                                      min_count=len(doc_ids))
        trajectory = self._wait_vector_recall_stable(
            None, index_name, label=label,
            measure=lambda: self._bq_cars_recall(index_name, ground_truth, doc_ids, query_vectors))
        return self._bq_cars_recall(index_name, ground_truth, doc_ids, query_vectors), trajectory

    def _bq_cars_post_upgrade_checks(self, knobs):
        errors = {}
        restore_errors = self._bq_cars_restore()
        if restore_errors:
            return {'bq_cars_restore': restore_errors}
        bucket, scope, _ = self._bq_cars_namespace()
        kv_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
        kv_node = kv_nodes[0] if kv_nodes else self.master
        doc_ids, vectors, shortfalls = self._bq_cars_fetch_vectors(kv_node)
        if shortfalls:
            return {'bq_cars_vector_fetch': shortfalls}
        if len(vectors) < self.vector_k:
            return {'bq_cars_restore': [
                f"{self.bq_backup_filename} restored only {len(vectors)} docs carrying "
                f"'{self.bq_vector_field}' into {bucket}.{scope}"]}

        ground_truth = build_faiss_flat_index(vectors, similarity=self.bq_similarity)
        rng = random.Random(len(vectors))
        query_vectors = [vectors[i] for i in
                         rng.sample(range(len(vectors)), min(self.bq_num_queries, len(vectors)))]

        flat, _ = self._bq_cars_measure(self.BQ_LEGACY_VECTOR_INDEX, "[bq cars flat] ",
                                        ground_truth, doc_ids, query_vectors)
        if flat['query_failures'] or not flat['queries']:
            errors['bq_cars_flat_query'] = [
                f"'{self.BQ_LEGACY_VECTOR_INDEX}' could not answer kNN queries: {flat}"]

        rest = RestConnection(self.get_fts_query_node())
        status, current = rest.get_fts_index_definition(self.BQ_LEGACY_VECTOR_INDEX,
                                                        bucket=bucket, scope=scope)
        if not status:
            errors['bq_cars_legacy_update'] = [
                f"could not read '{self.BQ_LEGACY_VECTOR_INDEX}': {current}"]
        else:
            index_def = current['indexDef']
            body = self._bq_cars_index_body(self.BQ_LEGACY_VECTOR_INDEX, knobs,
                                            store=index_def.get('params', {}).get('store'))
            body['uuid'] = index_def.get('uuid', "")
            body['planParams'].update(index_def.get('planParams') or {})
            status, content = rest.update_fts_index(self.BQ_LEGACY_VECTOR_INDEX, body,
                                                    bucket=bucket, scope=scope, mode=True)
            if not status:
                errors['bq_cars_legacy_update'] = [
                    f"could not enable {self._vector_feature_label(knobs)} on "
                    f"'{self.BQ_LEGACY_VECTOR_INDEX}': {content}"]
            else:
                self.sleep(30, f"letting '{self.BQ_LEGACY_VECTOR_INDEX}' start rebuilding")
                stats, trajectory = self._bq_cars_measure(
                    self.BQ_LEGACY_VECTOR_INDEX, "[bq cars feature-enable] ",
                    ground_truth, doc_ids, query_vectors)
                for key, value in self._check_bq_recall(
                        knobs, stats, flat, trajectory, self.BQ_LEGACY_VECTOR_INDEX,
                        corpus=len(vectors), threshold=self.bq_cars_recall_threshold).items():
                    errors[f"{key}[{self.BQ_LEGACY_VECTOR_INDEX}]"] = value

        body = self._bq_cars_index_body(self.BQ_FEATURE_VECTOR_INDEX, knobs)
        status, content = rest.create_fts_index(self.BQ_FEATURE_VECTOR_INDEX, body,
                                                bucket=bucket, scope=scope, mode=True)
        if not status:
            errors['bq_cars_feature_create'] = [
                f"could not create a {self._vector_feature_label(knobs)} index on "
                f"{bucket}.{scope}: {content}"]
            return errors
        def_errors = self._validate_bq_cars_definition(self.BQ_FEATURE_VECTOR_INDEX, knobs)
        if def_errors:
            errors['bq_cars_feature_definition'] = def_errors
        stats, trajectory = self._bq_cars_measure(
            self.BQ_FEATURE_VECTOR_INDEX, "[bq cars feature] ",
            ground_truth, doc_ids, query_vectors)
        for key, value in self._check_bq_recall(
                knobs, stats, flat, trajectory, self.BQ_FEATURE_VECTOR_INDEX,
                corpus=len(vectors), threshold=self.bq_cars_recall_threshold).items():
            errors[f"{key}[{self.BQ_FEATURE_VECTOR_INDEX}]"] = value
        return errors

    def _validate_bq_cars_definition(self, index_name, knobs):
        bucket, scope, collections = self._bq_cars_namespace()
        status, index_def = RestConnection(self.get_fts_query_node()).get_fts_index_definition(
            index_name, bucket=bucket, scope=scope)
        if not status:
            return [f"could not read definition of '{index_name}': {index_def}"]
        params = index_def['indexDef'].get('params', {})
        errors = []
        for collection in collections:
            prop = (params.get('mapping', {}).get('types', {}).get(f"{scope}.{collection}", {})
                    .get('properties', {}).get(self.bq_vector_field, {}))
            field = (prop.get('fields') or [{}])[0]
            if field.get('vector_index_optimized_for') != knobs.get('bq_index_type'):
                errors.append(f"'{index_name}' {scope}.{collection}: vector_index_optimized_for="
                              f"{field.get('vector_index_optimized_for')!r}, expected "
                              f"{knobs.get('bq_index_type')!r}")
            if knobs.get('gpu') and not field.get('gpu'):
                errors.append(f"'{index_name}' {scope}.{collection}: gpu not set: {field}")
        if knobs.get('fastmerge') and not params.get('store', {}).get('vector_index_fast_merge'):
            errors.append(f"'{index_name}': vector_index_fast_merge not set: {params.get('store')}")
        return errors

    def _vector_post_upgrade_checks(self, fts_callable, knobs, baseline):
        """Shared post-upgrade stage for the online and offline vector tests."""
        errors = {}

        survived = self._validate_legacy_index_survived(fts_callable, baseline, "post-upgrade")
        if survived:
            errors['post_legacy_index'] = survived

        if self._bq_uses_cars(knobs):
            errors.update(self._bq_cars_post_upgrade_checks(knobs))
            return errors

        result, status = fts_callable.update_vector_index(
            False, False, self.LEGACY_VECTOR_INDEX, dimensions=self.vector_dimension, **knobs, node=self.get_fts_query_node())
        if status != 200:
            errors['post_legacy_update'] = [
                f"could not enable {self._vector_feature_label(knobs)} on the existing "
                f"index '{self.LEGACY_VECTOR_INDEX}': {result}"]
        else:
            # Switching the index onto the feature rebuilds every vector in it, so
            # wait for it to come back rather than guessing at a sleep.
            self._wait_vector_index_ready(self.LEGACY_VECTOR_INDEX,
                                          label="[post-upgrade feature-enable] ")
            trajectory = []
            if 'bq_index_type' in knobs:
                trajectory = self._wait_vector_recall_stable(
                    fts_callable, self.LEGACY_VECTOR_INDEX,
                    label="[post-upgrade feature-enable] ")
            def_errors = self._validate_vector_feature_definition(self.LEGACY_VECTOR_INDEX, knobs)
            if def_errors:
                errors['post_legacy_definition'] = def_errors
            passed, stats = fts_callable.run_vector_queries_stats(
                index_name=self.LEGACY_VECTOR_INDEX)
            if 'bq_index_type' in knobs:
                # `passed` here is the flat bar; judge BQ on a BQ bar instead.
                errors.update(self._check_bq_recall(
                    knobs, stats, baseline, trajectory, self.LEGACY_VECTOR_INDEX))
            elif not passed:
                errors['post_legacy_feature_query'] = [
                    self._vector_query_failure_detail(
                        knobs, stats, baseline, trajectory, self.LEGACY_VECTOR_INDEX,
                        "after switching the existing index onto")]
            else:
                log.info(f"in-place feature enable on the legacy index: {stats}")

        plans = self.construct_custom_plan_params(0, self.input.param("num_partitions", 1))
        result, status = fts_callable.create_vector_index(
            False, False, self.FEATURE_VECTOR_INDEX, plans,
            dimensions=self.vector_dimension, **knobs, node=self.get_fts_query_node(),
            segment_version="server_default")
        if status != 200:
            errors['post_feature_index_create'] = [
                f"could not create a {self._vector_feature_label(knobs)} index on the "
                f"upgraded cluster: {result}"]
            return errors

        self._wait_vector_index_ready(self.FEATURE_VECTOR_INDEX, label="[post-upgrade feature] ")
        trajectory = []
        if 'bq_index_type' in knobs:
            trajectory = self._wait_vector_recall_stable(
                fts_callable, self.FEATURE_VECTOR_INDEX,
                label="[post-upgrade feature] ")
        def_errors = self._validate_vector_feature_definition(self.FEATURE_VECTOR_INDEX, knobs)
        if def_errors:
            errors['post_feature_definition'] = def_errors

        passed, stats = fts_callable.run_vector_queries_stats(index_name=self.FEATURE_VECTOR_INDEX)
        if 'bq_index_type' in knobs:
            errors.update(self._check_bq_recall(
                knobs, stats, baseline, trajectory, self.FEATURE_VECTOR_INDEX))
        elif not passed:
            errors['post_feature_query'] = [
                self._vector_query_failure_detail(
                    knobs, stats, baseline, trajectory, self.FEATURE_VECTOR_INDEX,
                    "on a new index created with")]
        else:
            errors.update(self._check_feature_index_recall(knobs, stats, baseline))

        return errors

    def _vector_query_failure_detail(self, knobs, stats, baseline, trajectory,
                                     index_name, what):
        """Make a low-recall result self-explanatory in the failure report.

        "fts_recall: 3.5" on its own says nothing about whether that is bad. Carry
        the three numbers that make it readable without opening the log: what the
        SAME data recalls on the flat index, what pure chance would give, and
        whether the figure was still moving when sampled.
        """
        recall = stats.get('fts_recall', 0)
        flat = baseline.get('fts_recall', 0)
        corpus = max(1, self.VECTOR_END_INDEX - 10000001)
        chance = 100.0 * min(self.vector_k, corpus) / corpus
        detail = (f"kNN queries failed {what} {self._vector_feature_label(knobs)} "
                  f"('{index_name}'): {stats}. For comparison the same data recalls "
                  f"{flat}% on the flat index, and chance at k={self.vector_k} over "
                  f"{corpus} vectors is ~{chance:.1f}%.")
        if trajectory:
            settled = (len(trajectory) > 1
                       and max(trajectory) - min(trajectory) <= 1.0)
            detail += (f" Recall was re-measured until stable: {trajectory} - "
                       + ("flat, so this is a settled index and not one still "
                          "training." if settled else
                          "still moving when sampled, so treat it as provisional."))
        return detail

    def _check_bq_recall(self, knobs, stats, baseline, trajectory=None, index_name="",
                         corpus=None, threshold=None):
        """Gate a quantized index on a BQ-appropriate bar, never the flat one.

        expected_accuracy_and_recall is calibrated for the FLAT index (it recalls
        ~93% here). A quantized index is lossy by design, so judging it with that
        number says nothing except "it is quantized". Worse, run_vector_queries_stats
        bakes that threshold into its own pass/fail, which meant the BQ branch below
        used to be unreachable -- every BQ run failed on the flat bar before any
        BQ-aware check ran.

        So: if the conf states a bar (bq_recall_threshold), enforce it. If it does
        not, do NOT invent one -- fail only on a result indistinguishable from
        noise (bq_chance_multiple x random) and report the measurement so somebody
        who knows the expected figure can set it.
        """
        recall = stats.get('fts_recall', 0)
        corpus = max(1, corpus if corpus else self.VECTOR_END_INDEX - 10000001)
        threshold = self.bq_recall_threshold if threshold is None else threshold
        chance = 100.0 * min(self.vector_k, corpus) / corpus
        floor = chance * self.bq_chance_multiple
        context = (f"{self._vector_feature_label(knobs)} recall {recall}% "
                   f"(flat index on the same data: {baseline.get('fts_recall')}%, "
                   f"chance ~{chance:.1f}%)")
        if trajectory:
            context += f", stable across re-measurement {trajectory}"

        if threshold is not None:
            if recall < float(threshold):
                return {'post_feature_recall': [
                    f"{context} is below bq_recall_threshold="
                    f"{threshold}"]}
            # self.log, not the module logger: `log` stops reaching the console
            # after the first test in a suite run, and these two lines exist
            # specifically to be read.
            self.log.info(f"BQ recall OK: {context} "
                          f">= bq_recall_threshold={threshold}")
            return {}

        if recall < floor:
            return {'post_feature_recall': [
                f"{context} is within {self.bq_chance_multiple}x of random - the "
                f"index is returning noise, not degraded results. (No "
                f"bq_recall_threshold is set, so this is the only automatic bar.)"]}
        self.log.warning(
            f"BQ recall UNASSERTED: {context}. Above the {self.bq_chance_multiple}x "
            f"chance floor but no bq_recall_threshold is set, so nothing is being "
            f"enforced. Set bq_recall_threshold per bq_index_type once the expected "
            f"figure is known.")
        return {}

    def _check_feature_index_recall(self, knobs, stats, baseline):
        """Hold the feature index to the right recall bar for what it actually is.

        The baseline was measured on the flat pre-upgrade index. A binary-quantized
        (BQ) index trades recall for footprint by design, so comparing it against
        that baseline within vector_recall_tolerance fails on correct behaviour. BQ
        runs are gated on an absolute floor instead: bq_recall_threshold when the
        conf sets one, otherwise expected_accuracy_and_recall, which
        run_vector_queries_stats has already enforced for us to get here.

        fastmerge and gpu do not change what is stored, so they keep the baseline
        comparison.
        """
        recall = stats.get('fts_recall', 0)
        if 'bq_index_type' in knobs:
            return self._check_bq_recall(knobs, stats, baseline)

        tolerance = self.vector_recall_tolerance
        if recall < baseline.get('fts_recall', 0) - tolerance:
            return {'post_feature_recall': [
                f"{self._vector_feature_label(knobs)} recall {recall} is more than "
                f"{tolerance} below the pre-upgrade baseline "
                f"{baseline.get('fts_recall')}"]}
        log.info(f"new feature index stats: {stats} (baseline {baseline})")
        return {}

    # =========================================================================
    # =========================================================================

    def _workload_hit_tolerance(self, expected):
        """How far below `expected` a hit count may legitimately fall.

        FTSConcurrentWorkload reloads the first `workload_items` emp docs on every
        topology change, and when the job passes deletes=True
        async_perform_update_delete removes the top 70% of that range
        (__populate_delete_gen starts at 30% of create_gen.end). It is the SAME key
        range every round, so the corpus can lose at most 0.7 * workload_items docs
        however many changes run. EAR_QUERY matches a subset of the corpus, so that
        bound is scaled by the share of it the query represents.

        Returns 0 when the workload is not deleting, keeping the strict
        exact-match behaviour for jobs that do not pass deletes=True.
        """
        if not self.input.param("deletes", False):
            return 0
        corpus = max(1, int(self.num_items))
        removable = 0.7 * min(int(self.input.param("workload_items", 10000)), corpus)
        return int(expected * removable / corpus) + 1

    def _wait_for_hits(self, index, expected, timeout=300, poll=15, tolerance=0,
                       query=None):
        """Poll an index until it reports `expected` hits, or time out.

        Used after a rebalance: the index serves fewer hits until it has caught
        up, which is lag rather than data loss. `tolerance` additionally allows
        for a concurrent workload having genuinely deleted documents out from
        under the baseline -- see _workload_hit_tolerance.
        """
        deadline = time.time() + timeout
        hits, status = -1, None
        while time.time() < deadline:
            hits, _, _, status = index.execute_query(query=query or self.EAR_QUERY,
                                                     zero_results_ok=True)
            if hits >= expected - tolerance:
                return hits, status
            log.info(f"index at {hits}/{expected} hits (tolerance {tolerance}), "
                     f"waiting for it to catch up")
            time.sleep(poll)
        return hits, status

    def _ear_setup_baseline(self, ear):
        """Pre-upgrade baseline, in one of the two supported shapes.

        ear_encrypt_before_upgrade=True (an 8.0+ start): the cluster already uses
        encryption at rest, so turn it on here and carry it through the upgrade.
        False (a 7.6 start): encryption does not exist yet, so the cluster stays
        plaintext and is encrypted only once fully upgraded.
        """
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(),
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        index = fts_callable.create_fts_index(
            self.EAR_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(self.num_items)

        hits, _, _, status = index.execute_query(query=self.EAR_QUERY)
        self.assertNotEqual(hits, -1, f"pre-upgrade baseline query failed: status={status}")
        log.info(f"Pre-upgrade baseline: {hits} hits for {self.EAR_QUERY}")

        if self.ear_encrypt_before_upgrade:
            secret_id = ear.create_kek()
            self.assertIsNotNone(
                secret_id, "could not create a KEK on the pre-upgrade build - "
                           "ear_encrypt_before_upgrade needs an 8.0+ initial_version")
            status, response = ear.try_enable_bucket_encryption("default", secret_id)
            self.assertTrue(status, f"enabling bucket encryption pre-upgrade failed: {response}")
            applied = ear.bucket_encryption_key_id("default")
            self.assertEqual(
                str(applied), str(secret_id),
                f"bucket encryption did not apply pre-upgrade (reads back {applied!r})")
            log.info(f"Pre-upgrade: bucket encrypted with key {applied}")
        else:
            plaintext_errors = ear.segments_plaintext_errors(
                label="pre-upgrade segments should be plaintext")
            self.assertEqual(
                plaintext_errors, [],
                "pre-upgrade segments were not readable as plaintext, so a later "
                f"'encrypted' verdict would prove nothing: {plaintext_errors}")

        return fts_callable, index, hits

    def _assert_post_upgrade_index_encrypts(self, ear, bucket="default"):
        """A brand-new index on the upgraded cluster MUST get a DEK.

        The carried index is exempt from encryption because of its segment version,
        so this is what actually proves encryption at rest works after an upgrade.
        A fresh index writes segments at the current version, which is >=
        EAR_MIN_SEGMENT_VERSION, so FTS has no reason not to encrypt it.
        """
        errors = {}
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        new_index = None
        try:
            new_index = fts_callable.create_fts_index(
                self.EAR_POST_UPGRADE_INDEX, source_type='couchbase', source_name=bucket,
                index_type='fulltext-index', index_params=None, plan_params=None,
                source_params=None, source_uuid=None, collection_index=False,
                _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
            fts_callable.wait_for_indexing_complete(self.num_items)

            segver = self._fts_index_segment_version(self.EAR_POST_UPGRADE_INDEX)
            if segver is not None and int(segver) < self.EAR_MIN_SEGMENT_VERSION:
                errors['post_upgrade_index_segver'] = (
                    f"an index created on the fully upgraded cluster still reports "
                    f"segmentVersion {segver}, below v{self.EAR_MIN_SEGMENT_VERSION} - "
                    f"it can never be encrypted")
                return errors
            log.info(f"post-upgrade index '{self.EAR_POST_UPGRADE_INDEX}' is on "
                     f"segmentVersion {segver}")

            deadline = time.time() + self.ear_reencryption_timeout
            deks = []
            while time.time() < deadline:
                _, deks = ear.in_use_deks(bucket)
                if deks:
                    break
                self.sleep(15, "waiting for the post-upgrade index to pick up a DEK")
            if not deks:
                errors['post_upgrade_index_not_encrypted'] = (
                    f"a NEW index created on the fully upgraded cluster "
                    f"(segmentVersion {segver}) did not get a DEK for '{bucket}' within "
                    f"{self.ear_reencryption_timeout}s. The carried index is exempt "
                    f"because of its segment version, but this one is not - encryption "
                    f"at rest is not working on the upgraded cluster.")
            else:
                log.info(f"post-upgrade index encrypted: DEK(s) {deks} in use for "
                         f"'{bucket}'")
        except Exception as err:
            errors['post_upgrade_index_error'] = (
                f"could not build/validate the post-upgrade encryption index: {err}")
        finally:
            if new_index is not None:
                try:
                    fts_callable.delete_fts_index(self.EAR_POST_UPGRADE_INDEX)
                except Exception as err:
                    log.warning(f"could not clean up "
                                f"'{self.EAR_POST_UPGRADE_INDEX}': {err}")
        return errors

    def _ear_post_upgrade_checks(self, ear, index, baseline_hits):
        """Enable encryption on the fully upgraded cluster and verify it took effect."""
        errors = {}

        upgrade_errors = self._assert_cluster_fully_upgraded("post-upgrade")
        if upgrade_errors:
            errors['cluster_not_fully_upgraded'] = upgrade_errors
            return errors

        # This runs the instant the last rebalance-in returns -- in one run,
        # encryption was enabled 0.26s after it, while the preceding workload was
        # still logging "No node in the cluster has 'fts' service enabled" and the
        # vbucket map had not come back. cbauth has to re-register its encryption
        # callbacks with FTS after a node restart, and enabling into that window
        # is what the later DEK wait then pays for. Let the cluster settle first.
        self.sleep(self.ear_post_rebalance_settle,
                   "letting the cluster settle after the final rebalance before "
                   "touching encryption")

        # Checkpoint: prove FTS is serving BEFORE anything touches encryption.
        #
        # Without this the suite cannot answer the first question anyone asks of a
        # run where the index later goes unqueryable ("pindex: could not get wanted
        # nodeDefs, err: unexpected EOF"): did the UPGRADE break FTS, or did
        # enabling encryption / dropping the DEKs break it? Both land in the same
        # place otherwise, and the test goes straight from the settle to creating a
        # KEK, so there is no evidence either way.
        tolerance = self._workload_hit_tolerance(baseline_hits)
        pre_hits, pre_status = self._wait_for_hits(index, baseline_hits,
                                                   tolerance=tolerance)
        if pre_status == 'fail' or pre_hits < 0:
            errors['unqueryable_before_encryption'] = (
                f"the index was already unqueryable after the upgrade and BEFORE any "
                f"encryption change (hits={pre_hits}, status={pre_status}). The "
                f"upgrade broke FTS, not encryption at rest.")
            return errors
        log.info(f"pre-encryption checkpoint: index serving {pre_hits} hits "
                 f"(baseline {baseline_hits}) - FTS is healthy before EAR is touched")

        if self.ear_encrypt_before_upgrade:
            # Encryption came across the upgrade; it must still be in force.
            secret_id = ear.bucket_encryption_key_id("default")
            if secret_id is None:
                errors['encryption_lost'] = (
                    "bucket encryption was enabled before the upgrade but "
                    "encryptionAtRestKeyId is unset afterwards")
                return errors
            log.info(f"encryption survived the upgrade: encryptionAtRestKeyId={secret_id}")
        else:
            secret_id = ear.create_kek()
            if secret_id is None:
                errors['kek'] = "failed to create the bucket-encryption KEK after upgrade"
                return errors

        status, response = (True, "already encrypted") if self.ear_encrypt_before_upgrade \
            else ear.try_enable_bucket_encryption("default", secret_id)
        if not status:
            errors['enable'] = (f"enabling bucket encryption failed on the fully "
                                f"upgraded cluster: {response}")
            return errors
        log.info("Bucket encryption enabled post-upgrade")

        # A 200 from the bucket POST only means the request was accepted -- a
        # pre-8.1 node returns 200 while ignoring the parameter entirely. Read the
        # setting back so "enabled" means the cluster actually stored it.
        applied = ear.bucket_encryption_key_id("default")
        if applied is None or str(applied) != str(secret_id):
            errors['enable_not_applied'] = (
                f"bucket encryption was accepted but not applied: "
                f"encryptionAtRestKeyId reads back as {applied!r}, expected {secret_id!r}")
        else:
            log.info(f"bucket 'default' reports encryptionAtRestKeyId={applied}")

        # Do NOT call controller/dropEncryptionAtRestDeks here. That drops the DEKs
        # to force a ROTATION of already-encrypted data; calling it right after
        # enabling encryption throws away the DEK FTS has just started using and
        # restarts from nothing. cbauth polls FTS for keys in use, sees the empty
        # key meaning unencrypted data remains, and drives the re-encryption on its
        # own -- the test just has to wait for that cycle.

        if not ear.getinusekeys_available():
            errors['getinusekeys'] = (
                "FTS GetInUseKeys (:8094/api/encryption/GetInUseKeys) answered "
                "'Page not found' after the upgrade. FTS encryption-at-rest is "
                "expected to work on this build, so the endpoint should be present.")

        # cbauth owns re-encryption, and its poll can be hourly or daily, so the
        # test checks what cbauth actually told FTS rather than waiting for the
        # rewrite. fts.log carries the callbacks: the manager must be registered
        # at all, and re-encryption needs refreshKeys (key allocated) followed by
        # dropKeys (FTS told to re-encrypt). cbauth also refuses to enable
        # encryption unless the whole cluster is 8.5+, which is asserted above.
        callbacks = ear.cbauth_callbacks_seen()
        no_init = [ip for ip, c in callbacks.items() if c.get('init') is False]
        if no_init:
            errors['cbauth_not_registered'] = (
                f"fts.log on {no_init} never logged "
                f"'{ear.CBAUTH_INIT}' - cbauth never registered its encryption "
                f"callbacks with FTS, so encryption cannot be driven at all")

        # cbauth's natural poll can be hourly or daily, so force it: dropping the
        # bucket DEKs makes cbauth drive the refreshKeys/dropKeys callbacks now.
        # Wait for the in-use key set to CHANGE rather than for any end state --
        # same approach as the GSI upgrade suite's force-reencryption test.
        # An index carried across the upgrade still has PRE-UPGRADE segments, and
        # FTS does not encrypt segments below EAR_MIN_SEGMENT_VERSION -- confirmed
        # by the Search team: "any indexes with <v17 segments will not be
        # encrypted". So for the carried index the correct end state is the
        # unencrypted marker staying put and NO DEK ever appearing. Demanding a DEK
        # here asserted the pre-MB-74454 behaviour, which is why this went red the
        # moment that bug was fixed.
        carried_segver = self._fts_index_segment_version(index.name)
        carried_can_encrypt = (carried_segver is not None
                               and int(carried_segver) >= self.EAR_MIN_SEGMENT_VERSION)
        log.info(f"carried index '{index.name}' segmentVersion={carried_segver}; "
                 f"{'eligible for' if carried_can_encrypt else 'NOT eligible for'} "
                 f"encryption (needs >= v{self.EAR_MIN_SEGMENT_VERSION})")

        # When the carried index cannot be encrypted we are confirming a negative,
        # so still issue the drop but do not sit out the full timeout waiting for a
        # DEK that is never coming -- that was 300s burned twice per run.
        reencrypt_timeout = (self.ear_reencryption_timeout if carried_can_encrypt
                             else min(60, self.ear_reencryption_timeout))
        changed, before, after = ear.force_reencrypt_and_wait(
            "default", timeout=reencrypt_timeout)
        if not changed and not carried_can_encrypt:
            log.info(
                f"no DEK appeared for 'default', as expected - the carried index is "
                f"on segmentVersion {carried_segver} (< v{self.EAR_MIN_SEGMENT_VERSION}) "
                f"so FTS leaves it unencrypted. Encryption is proven instead on a "
                f"post-upgrade index below.")
            # OPEN QUESTION, deliberately observed and NOT asserted: does a merge
            # rewrite those old segments at the current version and pull the index
            # into encryption? The Search team confirmed <v17 is never encrypted in
            # place; they did not say whether a merge changes that. Asserting
            # either way would repeat the mistake that put this check wrong in the
            # first place, so record what actually happens and let the next run
            # settle it. Previously the merge lived in the `changed` branch below,
            # which a carried index can no longer reach -- without this the merge
            # path would be silently untested.
            try:
                ear.force_merge_and_wait(index.name)
                merged_segver = self._fts_index_segment_version(index.name)
                _, post_merge_deks = ear.in_use_deks("default")
                verdict = ("a merge DOES bring the carried index into encryption - "
                           "this suite should start asserting that"
                           if post_merge_deks else
                           "a merge does NOT bring it into encryption")
                log.info(
                    f"[observation] force-merged '{index.name}': segmentVersion "
                    f"{carried_segver} -> {merged_segver}, DEKs for 'default' now "
                    f"{post_merge_deks or 'none'}. Reading: {verdict}.")
            except Exception as err:
                log.warning(f"[observation] could not probe the merge path: {err}")
        elif not changed:
            # Say whether FTS actually reported this bucket. "keys stayed []" reads
            # like a product failure but is identical to the output we produce when
            # the bucket uuid we look up is not one FTS mentions at all.
            datatype = ear.bucket_datatype("default")
            try:
                merged, _ = ear.in_use_deks("default")
            except Exception as err:
                merged = f"<could not re-read GetInUseKeys: {err}>"
            where = ("present in" if isinstance(merged, dict) and datatype in merged
                     else "ABSENT from")
            errors['reencryption'] = (
                f"forcing re-encryption did not produce new FTS DEKs for 'default' "
                f"within {self.ear_reencryption_timeout}s (keys stayed {after}). "
                f"Datatype '{datatype}' is {where} FTS's response {merged}. "
                f"cbauth callbacks seen in fts.log: {callbacks}")
        else:
            log.info(f"re-encryption produced new DEKs: {before} -> {after}")
            # Merge so the rotated DEK is applied to segments already on disk, then
            # look for the same end state GSI looks for: keysInUse holding real DEKs
            # with the unencrypted marker gone.
            #
            # This is reported, NOT asserted. Encryption is enabled here on an index
            # that already holds a full pre-upgrade corpus of plaintext segments, and
            # FTS clears the "" marker only as it rewrites them, which trails the DEK
            # rotation by an unbounded amount. GSI's _wait_for_no_empty_keys_in_use
            # reaches the same conclusion and downgrades its own timeout to a warning
            # ("empty key IDs still present ...; proceeding anyway"), and the FTS EAR
            # suite's test_fts_ear_force_reencryption asserts only that a new DEK came
            # into use. The hard assertion stays where it belongs: 'reencryption'
            # above, which proves the DEK actually rotated.
            ear.force_merge_and_wait(index.name)
            converged, deks, full_map = ear.wait_for_keys_converged(
                "default", timeout=self.ear_convergence_timeout)
            if not converged:
                log.warning(
                    f"keysInUse did not converge for 'default' within "
                    f"{self.ear_convergence_timeout}s - deks={deks}, map={full_map}. "
                    f"Re-encryption of the pre-upgrade segments is still in flight; "
                    f"not failing the test on it.")
            else:
                log.info(f"keysInUse converged for 'default': {deks}")

        # Positive coverage. The carried index legitimately stays unencrypted, so
        # without this the suite would no longer prove encryption works AT ALL on an
        # upgraded cluster. A fresh index writes segments at the current version, so
        # this one must pick up a DEK.
        errors.update(self._assert_post_upgrade_index_encrypts(ear))

        hits, status = self._wait_for_hits(index, baseline_hits, tolerance=tolerance)
        if status == 'fail' or hits < 0:
            # execute_query returns hits=-1/status='fail' when the QUERY ERRORED.
            # Reporting that as "hits dropped" reads like document loss and sends
            # the reader hunting for missing data; the real cause is in the FTS
            # error above (e.g. "pindex: could not get wanted nodeDefs").
            errors['index_unqueryable_after_encryption'] = (
                f"the index served {pre_hits} hits before encryption was touched but "
                f"cannot be queried at all now (hits={hits}, status={status}). This is "
                f"a query failure, not missing documents - see the FTS error in the "
                f"log above.")
        elif hits < baseline_hits - tolerance:
            errors['data_loss'] = (f"hits dropped across upgrade + encryption beyond what "
                                   f"the workload can account for: baseline={baseline_hits}, "
                                   f"now={hits}, tolerance={tolerance} (status={status})")
        else:
            log.info(f"Post-upgrade query returns {hits} hits "
                     f"(baseline {baseline_hits}, tolerance {tolerance}) - no data loss")

        return errors

    def test_ear_online_upgrade(self):
        """Online rolling upgrade for FTS encryption at rest."""
        errors = {}
        ear = EARUpgradeHelper(self)

        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_ear_online_upgrade requires >= 2 FTS nodes")

        try:
            log.info("=" * 20 + " Stage 0: pre-upgrade EAR baseline")
            fts_callable, index, baseline_hits = self._ear_setup_baseline(ear)

            if ear.getinusekeys_available():
                errors['s0_getinusekeys'] = (
                    "GetInUseKeys answered on the pre-upgrade build - the cluster is "
                    "not actually running a pre-8.1 version, so this run proves nothing")

            if ear.create_kek() is not None:
                if self._pre_upgrade_has_secrets_api():
                    log.info(f"Stage 0: secrets API answered on "
                             f"initial_version={self.initial_version}, as expected for an "
                             f"8.0+ base - the Totoro-new piece is FTS service encryption, "
                             f"not the ns_server secrets API. Not asserting on it.")
                else:
                    errors['s0_enable'] = (
                        f"the encryption-at-rest secrets API answered on the pre-upgrade "
                        f"build (initial_version={self.initial_version}), which should "
                        f"predate it")
            else:
                log.info("Stage 0: secrets API unreachable pre-upgrade, as expected")

            # CBQE-8242
            self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                            driver=fts_callable, index=index)

            log.info("=" * 20 + " Stage 2: mixed-cluster EAR checks")
            if self._pre_upgrade_has_secrets_api():
                # Do NOT probe the mixed-mode enable from an 8.0+ base.
                #
                # Bucket-level EAR already exists there, so "is it blocked mid
                # upgrade?" has a known and uninteresting answer: no, and it
                # should not be. Asking anyway costs real coverage, because the
                # probe enables encryption and then disables it again halfway
                # through the upgrade -- a state no user ever produces, and the
                # ONLY thing that differs from the 7.6 path. On 7.6 the secrets
                # API is unreachable here, so the bucket reaches Stage 4 never
                # having been encrypted, and Stage 4 then works. Leave the bucket
                # alone so Stage 4 tests the same clean transition either way.
                log.info(f"Stage 2: skipping the mixed-mode bucket-encryption probe - "
                         f"initial_version={self.initial_version} already ships bucket "
                         f"EAR, so the probe would prove nothing and would churn the "
                         f"bucket (enable then disable) before the Stage 4 checks")
            else:
                secret_id = ear.create_kek()
                if secret_id is None:
                    log.info("Stage 2: KEK could not be created in a mixed cluster - "
                             "encryption is unreachable, which satisfies the gate")
                else:
                    status, response = ear.try_enable_bucket_encryption("default", secret_id)
                    if status:
                        errors['s2_enable'] = (
                            f"bucket encryption was accepted on a MIXED-version cluster - "
                            f"it must be blocked until every node is upgraded: {response}")
                        ear.try_disable_bucket_encryption("default")
                    else:
                        log.info(f"Stage 2: encryption correctly blocked in mixed mode: "
                                 f"{response}")

            # A node has just rebalanced back in, so the index is still catching up
            # for a while -- a low count here is lag, not loss. Poll until it
            # reaches the baseline before deciding, allowing for the documents the
            # concurrent workload has legitimately deleted since the baseline was
            # taken (deletes=True in the dispatcher's params).
            tolerance = self._workload_hit_tolerance(baseline_hits)
            hits, status = self._wait_for_hits(index, baseline_hits, tolerance=tolerance)
            if hits < baseline_hits - tolerance:
                errors['s2_query'] = (f"mixed-cluster query returned {hits} hits, baseline "
                                      f"was {baseline_hits} and the workload can only "
                                      f"account for {tolerance} of that (status={status})")

            self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                          driver=fts_callable, index=index)

            log.info("=" * 20 + " Stage 4: post-upgrade EAR checks")
            errors.update(self._ear_post_upgrade_checks(ear, index, baseline_hits))
        finally:
            ear.cleanup_secrets()

        errors.update(self._totoro_post_upgrade_checks("EAR online upgrade"))

        if errors:
            self.fail("test_ear_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_ear_online_upgrade PASSED")

    def test_ear_offline_upgrade(self):
        """Offline upgrade for FTS encryption at rest."""
        errors = {}
        ear = EARUpgradeHelper(self)

        try:
            log.info("=" * 20 + " Pre-upgrade EAR baseline")
            fts_callable, index, baseline_hits = self._ear_setup_baseline(ear)

            if ear.create_kek() is not None:
                if self._pre_upgrade_has_secrets_api():
                    log.info(f"secrets API answered on "
                             f"initial_version={self.initial_version}, as expected for an "
                             f"8.0+ base - the Totoro-new piece is FTS service encryption, "
                             f"not the ns_server secrets API. Not asserting on it.")
                else:
                    errors['pre_enable'] = (
                        f"the encryption-at-rest secrets API answered on the pre-upgrade "
                        f"build (initial_version={self.initial_version}), which should "
                        f"predate it")

            self._offline_upgrade_all_nodes(label="encryption at rest")

            log.info("=" * 20 + " Post-upgrade EAR checks")
            errors.update(self._ear_post_upgrade_checks(ear, index, baseline_hits))
        finally:
            ear.cleanup_secrets()

        errors.update(self._totoro_post_upgrade_checks("EAR offline upgrade"))

        if errors:
            self.fail("test_ear_offline_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_ear_offline_upgrade PASSED")

    # =========================================================================
    # CBQE-8244, MB-63246, MB-62427
    # =========================================================================

    def _fts_index_segment_version(self, index_name, node=None):
        """Read params.store.segmentVersion for an index, or None if unavailable."""
        try:
            target = node if node is not None else self.get_fts_query_node()
            status, index_def = RestConnection(target).get_fts_index_definition(name=index_name)
            if not status:
                return None
            return index_def['indexDef'].get('params', {}).get('store', {}).get('segmentVersion')
        except Exception as err:
            log.warning(f"could not read segmentVersion for '{index_name}': {err}")
            return None

    def _fts_panic_counts(self):
        """Panic/crash counts in fts.log per node, summed across keywords."""
        from lib.log_scanner import LogScanner
        counts = {}
        for node in self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True) or []:
            try:
                matches = LogScanner(server=node, skip_security_scan=True).scan() or {}
                counts[node.ip] = sum(matches.get('fts.log', {}).values())
            except Exception as err:
                log.warning(f"panic scan failed on {node.ip}: {err}")
                counts[node.ip] = 0
        return counts

    def _check_new_panics(self, baseline, label):
        """Errors for any fts.log panic that appeared since `baseline`."""
        errors = []
        current = self._fts_panic_counts()
        for node_ip, count in current.items():
            before = baseline.get(node_ip, 0)
            if count > before:
                errors.append(
                    f"[{label}] {count - before} new panic/crash line(s) in fts.log on "
                    f"{node_ip} (was {before}, now {count}) - see MB-62427")
        return errors, current

    def test_chained_upgrade(self):
        """Multi-hop chained upgrade carrying one index the whole way (CBQE-8244)."""
        errors = {}
        chain = [v for v in (self.upgrade_versions or []) if v]
        if len(chain) < 2:
            self.skipTest(
                "test_chained_upgrade needs at least two hops - the dispatcher "
                "must pass upgrade_version=A;B[;C] (got: %s)" % chain)

        upgrade_type = self.input.param("chained_upgrade_type", "offline")
        log.info("=" * 20 + f" Chained upgrade: {self.initial_version} -> " +
                 " -> ".join(chain) + f" ({upgrade_type})")

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        carried_idx = fts_callable.create_fts_index(
            self.CHAINED_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(self.num_items)

        baseline_hits, _, _, status = carried_idx.execute_query(query=self.EAR_QUERY)
        self.assertNotEqual(baseline_hits, -1,
                            f"baseline query failed on {self.initial_version}: {status}")
        indexed_before = carried_idx.get_indexed_doc_count()
        segment_versions = {self.initial_version: self._fts_index_segment_version(self.CHAINED_INDEX)}
        panic_baseline = self._fts_panic_counts()
        log.info(f"Baseline on {self.initial_version}: hits={baseline_hits}, "
                 f"indexed={indexed_before}, segmentVersion={segment_versions[self.initial_version]}")

        for hop, version in enumerate(chain, start=1):
            label = f"hop {hop} ({version})"
            log.info("=" * 20 + f" Chained upgrade {label}")

            if upgrade_type == "online":
                fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
                self._rolling_upgrade_fts_nodes(fts_nodes, label=label, version=version)
            else:
                self._offline_upgrade_all_nodes(label=label, version=version)

            fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                       variable_node=self.get_fts_query_node(),
                                       servers=self.servers)

            # MB-63246
            ingest_errors = self._validate_carried_index_ingests(
                fts_callable, carried_idx, indexed_before, label)
            if ingest_errors:
                errors[f"h{hop}_ingest"] = ingest_errors
            indexed_before = carried_idx.get_indexed_doc_count()

            hits, _, _, status = carried_idx.execute_query(query=self.EAR_QUERY)
            if hits == -1 or status == 'fail':
                errors[f"h{hop}_query"] = f"carried index could not be queried at {version}: {status}"
            elif hits < baseline_hits:
                errors[f"h{hop}_hits"] = (f"carried index lost data at {version}: "
                                          f"{hits} hits, baseline was {baseline_hits}")

            # MB-62427
            panic_errors, panic_baseline = self._check_new_panics(panic_baseline, label)
            if panic_errors:
                errors[f"h{hop}_panic"] = panic_errors

            segment_versions[version] = self._fts_index_segment_version(self.CHAINED_INDEX)
            log.info(f"{label}: hits={hits}, indexed={indexed_before}, "
                     f"segmentVersion={segment_versions[version]}")

        log.info(f"segmentVersion across the chain: {segment_versions}")

        post_errors = self._post_upgrade_new_index_check(
            label="post-chain", index_name="chained_post_idx")
        if post_errors:
            errors['post_chain_new_index'] = post_errors

        crud_errors = self._post_upgrade_crud_all_buckets(label="post-chain")
        if crud_errors:
            errors['post_chain_crud'] = crud_errors

        if errors:
            self.fail(f"test_chained_upgrade failed (chain: {self.initial_version} -> "
                      + " -> ".join(chain) + "):\n"
                      + "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_chained_upgrade PASSED")

    def _validate_carried_index_ingests(self, fts_callable, index, indexed_before, label):
        """The carried index must pick up docs written after the hop (MB-63246)."""
        errors = []
        batch = self.input.param("chained_ingest_batch", 10000)
        try:
            fts_callable.load_data(batch)
        except Exception as err:
            return [f"[{label}] could not load the post-hop batch: {err}"]

        deadline = time.time() + self.input.param("chained_ingest_timeout", 600)
        indexed_after = indexed_before
        while time.time() < deadline:
            try:
                indexed_after = index.get_indexed_doc_count()
                if indexed_after > indexed_before:
                    break
            except Exception as err:
                log.info(f"[{label}] waiting for ingestion: {err}")
            time.sleep(10)

        if indexed_after <= indexed_before:
            errors.append(
                f"[{label}] carried index stopped ingesting after the upgrade: "
                f"indexed {indexed_before} before, {indexed_after} after loading "
                f"{batch} new docs - this is the MB-63246 signature")
        else:
            log.info(f"[{label}] carried index still ingests: "
                     f"{indexed_before} -> {indexed_after}")
        return errors

    # =========================================================================
    # =========================================================================

    def _search_history_supported(self, node):
        """True when :8094/api/searchHistory answers on this node (8.1+)."""
        try:
            RestConnection(node).get_search_history(limit=1)
            return True
        except Exception as err:
            log.info(f"searchHistory unavailable on {node.ip}: {err}")
            return False

    def _set_search_history(self, node, enabled):
        """Toggle searchHistoryEnabled on one node. Returns (ok, detail)."""
        try:
            RestConnection(node).set_node_setting("searchHistoryEnabled",
                                                  "true" if enabled else "false")
            return True, "ok"
        except Exception as err:
            return False, str(err)

    def _search_history_entries(self, node, index_name=None, limit=100):
        try:
            response = RestConnection(node).get_search_history(limit=limit, index=index_name)
            return response.get("results") or [], response.get("total", 0)
        except Exception as err:
            log.info(f"could not read search history from {node.ip}: {err}")
            return None, 0

    def test_search_history_online_upgrade(self):
        """Online rolling upgrade for FTS search history."""
        errors = {}
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_search_history_online_upgrade requires >= 2 FTS nodes")

        log.info("=" * 20 + " Stage 0: pre-upgrade search-history baseline")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        index = fts_callable.create_fts_index(
            self.SEARCH_HISTORY_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(self.num_items)

        if any(self._search_history_supported(n) for n in fts_nodes):
            errors['s0_endpoint'] = ("the searchHistory endpoint answered on the pre-upgrade "
                                     "build - the cluster is not actually pre-8.1, so this "
                                     "run proves nothing")

        self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                        driver=fts_callable, index=index)

        log.info("=" * 20 + " Stage 2: mixed-cluster search-history checks")
        upgraded, old = fts_nodes[0], fts_nodes[1]
        if not self._search_history_supported(upgraded):
            errors['s2_upgraded_node'] = (f"searchHistory did not answer on the upgraded node "
                                          f"{upgraded.ip}")
        if self._search_history_supported(old):
            errors['s2_old_node'] = (f"searchHistory answered on the NOT-yet-upgraded node "
                                     f"{old.ip}")

        hits, _, _, status = index.execute_query(query=self.EAR_QUERY)
        if hits == -1 or status == 'fail':
            errors['s2_query'] = f"query failed in the mixed cluster: status={status}"

        self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                      driver=fts_callable, index=index)

        log.info("=" * 20 + " Stage 4: post-upgrade search-history checks")
        current_fts = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)

        unsupported = [n.ip for n in current_fts if not self._search_history_supported(n)]
        if unsupported:
            errors['s4_endpoint'] = f"searchHistory still unavailable on {unsupported}"

        for node in current_fts:
            ok, detail = self._set_search_history(node, True)
            if not ok:
                errors.setdefault('s4_enable', []).append(f"{node.ip}: {detail}")
        self.sleep(10, "letting the searchHistoryEnabled setting propagate")

        probe_queries = self.input.param("search_history_queries", 10)
        for _ in range(probe_queries):
            index.execute_query(query=self.EAR_QUERY, zero_results_ok=True)
        self.sleep(15, "letting search history flush")

        total_entries = 0
        for node in current_fts:
            entries, total = self._search_history_entries(node, index_name=index.name)
            if entries is None:
                errors.setdefault('s4_read', []).append(f"could not read history from {node.ip}")
                continue
            total_entries += max(total, len(entries))
            log.info(f"search history on {node.ip}: {len(entries)} entries (total={total})")

        if total_entries == 0:
            errors['s4_recorded'] = (f"ran {probe_queries} queries with searchHistoryEnabled on "
                                     f"every FTS node, but no history was recorded")

        errors.update(self._totoro_post_upgrade_checks("search history upgrade"))
        if errors:
            self.fail("test_search_history_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_search_history_online_upgrade PASSED")

    # =========================================================================
    # =========================================================================

    DEEP_PAGINATION_FIELDS = {
        "salary": "number",
        "join_date": "datetime",
        "location": "geopoint",
    }

    def _nontextual_sort_mode(self, sort_type):
        """Sort spec for a non-textual field; "_id" breaks ties deterministically."""
        if sort_type == "numeric":
            return [{"by": "field", "field": "salary", "type": "number"}, "_id"]
        if sort_type == "datetime":
            return [{"by": "field", "field": "join_date", "type": "date"}, "_id"]
        if sort_type == "geo":
            return [{"by": "geo_distance", "field": "location", "unit": "mi",
                     "location": {"lat": 40.7128, "lon": -74.0060}}, "_id"]
        raise ValueError(f"unknown sort_type: {sort_type}")

    def _create_deep_pagination_index(self, fts_callable, index_name):
        """Index the emp dataset with docvalues on the non-textual sort fields."""
        index = fts_callable.create_fts_index(
            index_name, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)

        properties = {}
        for field, ftype in self.DEEP_PAGINATION_FIELDS.items():
            properties[field] = {
                "enabled": True, "dynamic": False,
                "fields": [{"docvalues": True, "include_term_vectors": True,
                            "index": True, "name": field, "type": ftype}],
            }
        # A plain create_fts_index leaves params == {} locally -- 'mapping' only
        # appears once something puts it there (custom map, synonym source,
        # scoring model). Indexing straight into it raises KeyError: 'mapping'.
        # add_child_field_to_default_mapping, which the scan_plus test uses for
        # the same job, guards it the same way; supplying only default_mapping
        # is fine, the server fills in the rest of the mapping defaults.
        mapping = index.index_definition['params'].setdefault('mapping', {})
        mapping['default_mapping'] = {"dynamic": False, "enabled": True, "properties": properties}
        mapping['docvalues_dynamic'] = True
        index.index_definition['uuid'] = index.get_uuid()
        index.update()
        fts_callable.wait_for_indexing_complete(self.num_items)
        return index

    @staticmethod
    def _human_sort_value(value, sort_type):
        if sort_type == "numeric":
            text = repr(float(value))
            return text[:-2] if text.endswith(".0") else text
        if sort_type == "datetime":
            return str(value)
        return None

    def _check_deep_pagination(self, index, sort_type, label, human_anchor=False):
        """search_after / search_before must line up with a full ordered scan."""
        errors = []
        partial_size = self.input.param("partial_size", 2)
        start_index = self.input.param("partial_start_index", 3)
        try:
            sort_mode = self._nontextual_sort_mode(sort_type)
        except ValueError as err:
            return [f"[{label}] {err}"]

        cluster = index.get_cluster()
        # The scan only has to go deep enough to anchor the page and check it: the
        # deepest row touched below is all_ids[start_index + partial_size], which
        # with the conf's values is row 5 or 7. Asking for self.num_items pulled
        # back all 100,000 documents WITH fields:["*"] on every call, for three
        # calls per sort type -- a large contributor to the testrunner reaching
        # 4.8GB RSS and being OOM-killed mid-suite.
        scan_size = start_index + partial_size + 5
        base_query = {"explain": False, "fields": ["*"], "highlight": {},
                      "query": {"match_all": {}}, "size": scan_size, "sort": sort_mode}
        all_hits, all_matches, _, _ = cluster.run_fts_query(index.name, base_query)
        if not all_matches or len(all_matches) <= start_index + partial_size:
            return [f"[{label}/{sort_type}] full scan returned too few rows to paginate "
                    f"(hits={all_hits}, matches={len(all_matches or [])})"]
        all_ids = [m['id'] for m in all_matches]

        anchor_match = all_matches[start_index]
        if human_anchor:
            field = {"numeric": "salary", "datetime": "join_date"}.get(sort_type)
            value = (anchor_match.get('fields') or {}).get(field) if field else None
            human = self._human_sort_value(value, sort_type) if value is not None else None
            if human is None:
                return [f"[{label}/{sort_type}] cannot build a human-readable anchor "
                        f"(field={field}, value={value}); the probe needs a numeric or "
                        f"datetime sort"]
            anchor = [human, anchor_match['id']]
        else:
            anchor = anchor_match.get('decoded_sort', anchor_match['sort'])
        after_q = dict(base_query, size=partial_size, search_after=anchor)
        _, after_matches, _, _ = cluster.run_fts_query(index.name, after_q)
        for i, match in enumerate(after_matches or []):
            expected = start_index + 1 + i
            if expected < len(all_ids) and match['id'] != all_ids[expected]:
                errors.append(f"[{label}/{sort_type}] search_after position {i}: got "
                              f"{match['id']}, expected {all_ids[expected]}")

        before_q = dict(base_query, size=partial_size, search_before=anchor)
        _, before_matches, _, _ = cluster.run_fts_query(index.name, before_q)
        before_ids = [m['id'] for m in (before_matches or [])]
        expected_before = all_ids[max(0, start_index - len(before_ids)):start_index]
        if before_ids and before_ids != expected_before:
            errors.append(f"[{label}/{sort_type}] search_before returned {before_ids}, "
                          f"expected {expected_before}")

        if not errors:
            log.info(f"[{label}/{sort_type}] deep pagination consistent with the full scan")
        return errors

    def test_deep_pagination_online_upgrade(self):
        """Online rolling upgrade for deep pagination over non-textual content."""
        errors = {}
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_deep_pagination_online_upgrade requires >= 2 FTS nodes")

        sort_types = [t.strip() for t in
                      str(self.input.param("sort_types", "numeric;datetime")).split(";") if t.strip()]

        log.info("=" * 20 + " Stage 0: pre-upgrade deep-pagination baseline")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        index = self._create_deep_pagination_index(fts_callable, self.DEEP_PAGINATION_INDEX)

        pre = self._check_deep_pagination(index, sort_types[0], "Stage 0",
                                          human_anchor=True)
        if not pre:
            errors['s0_worked'] = (f"deep pagination over a {sort_types[0]} sort already worked "
                                   f"on the pre-upgrade build - either the cluster is not "
                                   f"pre-8.1 or the check is not exercising the feature")
        else:
            log.info(f"Stage 0: deep pagination not yet supported, as expected: {pre}")

        self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                        driver=fts_callable, index=index)
        self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                      driver=fts_callable, index=index)

        log.info("=" * 20 + " Stage 4: post-upgrade deep-pagination checks")
        for sort_type in sort_types:
            found = self._check_deep_pagination(index, sort_type, "post-upgrade")
            if found:
                errors[f"post_{sort_type}"] = found

        errors.update(self._totoro_post_upgrade_checks("deep pagination upgrade"))
        if errors:
            self.fail("test_deep_pagination_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_deep_pagination_online_upgrade PASSED")

    # =========================================================================
    # =========================================================================

    FTS_MAX_COLLECTIONS_PER_INDEX = 100

    def _bulk_create_collections(self, num_scopes, collections_per_scope, bucket="default"):
        """Create num_scopes x collections_per_scope collections via the manifest API."""
        total = num_scopes * collections_per_scope
        log.info(f"Bulk creating {num_scopes} scopes x {collections_per_scope} collections "
                 f"({total} total) on '{bucket}'")
        status = BucketOperationHelper.bulk_create_collection_on_bucket(
            server_info=self.master, bucket_name=bucket,
            scopes=num_scopes, collections_per_scope=collections_per_scope,
            preserve_og_manifest=True,
            scope_prefix="bulk_scope_", collection_prefix="bulk_coll_")
        self.assertTrue(status, f"bulk collection creation failed on '{bucket}'")
        self.sleep(30, "letting the collection manifest settle")
        return total

    def test_collections_scale_online_upgrade(self):
        """Online rolling upgrade of a cluster carrying thousands of collections."""
        errors = {}
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_collections_scale_online_upgrade requires >= 2 FTS nodes")

        num_scopes = self.input.param("num_scopes", 1)
        per_scope = self.input.param("num_collections_per_scope", 1000)
        fts_collections = min(self.input.param("fts_collections", 100),
                              per_scope, self.FTS_MAX_COLLECTIONS_PER_INDEX)

        total = self._bulk_create_collections(num_scopes, per_scope)
        log.info(f"Indexing {fts_collections} of {total} collections")

        scope = "bulk_scope_0"
        collections = [f"bulk_coll_0_{i}" for i in range(fts_collections)]

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers, scope=scope, collections=collections,
                                   collection_index=True)
        fts_callable.load_data(self.num_items)

        index = fts_callable.create_fts_index(
            self.COLLECTIONS_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=True,
            _type=[f"{scope}.{c}" for c in collections], analyzer="standard",
            scope=scope, collections=collections, no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete()

        indexed_before = index.get_indexed_doc_count()
        hits_before, _, _, status = index.execute_query(query={"match_all": {}},
                                                        zero_results_ok=True)
        log.info(f"Pre-upgrade: {total} collections, index holds {indexed_before} docs, "
                 f"{hits_before} hits")
        if not indexed_before:
            self.fail(f"pre-upgrade index over {fts_collections} collections indexed 0 docs")

        self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                        driver=fts_callable, index=index)
        self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                      driver=fts_callable, index=index)

        log.info("=" * 20 + " Post-upgrade collection-scale checks")
        indexed_after = index.get_indexed_doc_count()
        if indexed_after < indexed_before:
            errors['doc_count'] = (f"carried index lost docs across the upgrade: "
                                   f"{indexed_before} -> {indexed_after}")

        hits_after, _, _, status = index.execute_query(query={"match_all": {}},
                                                       zero_results_ok=True)
        if hits_after == -1 or status == 'fail':
            errors['query'] = f"carried index could not be queried after upgrade: {status}"

        try:
            manifest = BucketOperationHelper.get_api_manifest_json_from_bucket(
                self.master, "default")
            scopes_after = len(manifest.get('scopes', []))
            log.info(f"Post-upgrade manifest holds {scopes_after} scopes")
            if scopes_after < num_scopes:
                errors['manifest'] = (f"scopes lost across the upgrade: expected at least "
                                      f"{num_scopes}, manifest has {scopes_after}")
        except Exception as err:
            errors['manifest_read'] = f"could not read the collection manifest: {err}"

        errors.update(self._totoro_post_upgrade_checks("collection scale upgrade"))
        if errors:
            self.fail("test_collections_scale_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_collections_scale_online_upgrade PASSED")

    # =========================================================================
    # =========================================================================

    def test_hierarchical_online_upgrade(self):
        """Online rolling upgrade with a hierarchical (nested) FTS index."""
        errors = {}
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_hierarchical_online_upgrade requires >= 2 FTS nodes")

        loader = SDKDataLoader(
            num_ops=self.num_items, percent_create=100,
            json_template=self.input.param("hierarchical_dataset", "hierarchical"),
            key_prefix=self.input.param("hierarchical_doc_prefix", "hier_"),
            scope="_default", collection="_default")
        for task in self.cb_cluster.async_load_all_buckets_from_generator(loader):
            task.result()

        index = None
        indexed_before = hits_before = 0
        if self._version_at_least(self.initial_version, 8, 1):
            index = self.cb_cluster.create_hierarchical_fts_index(
                name=self.HIERARCHICAL_INDEX, source_name="default")
            self.sleep(self.vector_index_build_wait, "letting the hierarchical index build")

            indexed_before = index.get_indexed_doc_count()
            hits_before, _, _, status = index.execute_query(query={"match_all": {}},
                                                            zero_results_ok=True)
            log.info(f"Pre-upgrade hierarchical index: {indexed_before} docs, {hits_before} hits")
            if not indexed_before:
                self.fail("pre-upgrade hierarchical index indexed 0 docs")
        else:
            log.info("=" * 20 + f" Stage 0: creating a hierarchical index on "
                                f"{self.initial_version}")
            try:
                self.cb_cluster.create_hierarchical_fts_index(
                    name=self.HIERARCHICAL_INDEX, source_name="default")
            except Exception as err:
                log.info(f"Stage 0: rejected as expected on the pre-8.1 build: {err}")
            else:
                log.info(f"Stage 0: {self.initial_version} accepted the hierarchical index "
                         f"definition and ignores the nested mapping; dropping it")
                try:
                    self.cb_cluster.delete_fts_index(self.HIERARCHICAL_INDEX)
                except Exception as err:
                    log.warning(f"could not clean up '{self.HIERARCHICAL_INDEX}': {err}")

        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)

        self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                        driver=fts_callable, index=index)
        self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                      driver=fts_callable, index=index)

        log.info("=" * 20 + " Post-upgrade hierarchical checks")
        if index is not None:
            indexed_after = index.get_indexed_doc_count()
            if indexed_after < indexed_before:
                errors['doc_count'] = (f"hierarchical index lost docs across the upgrade: "
                                       f"{indexed_before} -> {indexed_after}")

            hits_after, _, _, status = index.execute_query(query={"match_all": {}},
                                                           zero_results_ok=True)
            if hits_after == -1 or status == 'fail':
                errors['query'] = f"hierarchical index could not be queried after upgrade: {status}"
            elif hits_after < hits_before:
                errors['hits'] = (f"hierarchical query lost hits across the upgrade: "
                                  f"{hits_before} -> {hits_after}")

        try:
            new_index = self.cb_cluster.create_hierarchical_fts_index(
                name="hier_post_idx", source_name="default")
            self.sleep(self.vector_index_build_wait, "letting the new hierarchical index build")
            validator = FTSPostChangeValidator(self, driver=fts_callable, label="post-upgrade")
            errors_new = validator.validate_index_end_to_end(new_index)
            if errors_new:
                errors['new_hierarchical_index'] = errors_new
        except Exception as err:
            errors['new_hierarchical_index'] = f"could not create one after the upgrade: {err}"
        finally:
            try:
                self.cb_cluster.delete_fts_index("hier_post_idx")
            except Exception as err:
                log.warning(f"could not clean up 'hier_post_idx': {err}")

        errors.update(self._totoro_post_upgrade_checks("hierarchical upgrade"))
        if errors:
            self.fail("test_hierarchical_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_hierarchical_online_upgrade PASSED")

    # =========================================================================
    # CBQE-9123: post-upgrade query correctness (CBSE-23367 / MB-73107)
    # =========================================================================

    def _wait_tasks(self, tasks, label, timeout=None):
        """Wait for KV load tasks against one shared deadline; raise TimeoutError past it.

        A load task that stalls never returns from an unbounded result(), and it
        wedges its cluster's single task-manager thread with it.
        """
        timeout = timeout or self.input.param("load_timeout", 600)
        deadline = time.time() + timeout
        for task in tasks:
            try:
                task.result(timeout=max(1, deadline - time.time()))
            except Exception as err:
                if time.time() >= deadline or type(err).__name__ == "TimeoutError":
                    raise TimeoutError(f"{label}: KV load did not finish within {timeout}s")
                raise

    QUERY_MATRIX_INDEX = "query_matrix_upgrade_idx"
    # The matrix docs carry their own type, and the index maps only that type,
    # so the emp workload that runs around every rebalance cannot change a
    # result set between the pre- and post-upgrade snapshots.
    QUERY_MATRIX_TYPE = "qmatrix"
    QUERY_MATRIX_KEY_PREFIX = "qm"
    QUERY_MATRIX_FIELDS = {
        "name": "text", "dept": "text", "languages_known": "text", "doc_set": "text",
        "salary": "number", "join_date": "datetime", "is_manager": "boolean",
        "location": "geopoint", "geoarea": "geoshape",
    }
    # Queries that are also run through N1QL SEARCH() -- the third shape
    # CBSE-23367 saw come back empty.
    QUERY_MATRIX_N1QL = ("match", "numeric_range", "geo_distance", "geo_bounding_box",
                         "geoshape_circle_intersects", "geoshape_polygon_within")

    @staticmethod
    def _qm_square(lon, lat, half=0.5):
        lon = min(max(lon, -179.0), 179.0)
        lat = min(max(lat, -89.0), 89.0)
        return {"type": "Polygon", "coordinates": [[
            [lon - half, lat - half], [lon + half, lat - half], [lon + half, lat + half],
            [lon - half, lat + half], [lon - half, lat - half]]]}

    def _load_query_matrix_docs(self, fts_callable, num_docs):
        """Load the matrix corpus into `default` under its own key prefix and type.

        Every doc gets a geoshape next to its geopoint: a Point for even docs and
        a small Polygon for odd ones, so the geoshape relations have both to test.
        """
        gen = JsonDocGenerator(self.QUERY_MATRIX_KEY_PREFIX, encoding="utf-8",
                               start=0, end=num_docs)
        for i, doc in gen.gen_docs.items():
            doc['type'] = self.QUERY_MATRIX_TYPE
            doc['doc_set'] = self.QUERY_MATRIX_TYPE
            lat, lon = doc['location']['lat'], doc['location']['lon']
            doc['geoarea'] = ({"type": "Point", "coordinates": [lon, lat]} if i % 2 == 0
                              else self._qm_square(lon, lat))
        docs = list(gen.gen_docs.values())
        bucket = fts_callable.cb_cluster.get_bucket_by_name("default")
        self._wait_tasks(fts_callable.cb_cluster.async_load_bucket_from_generator(bucket, gen),
                         "query matrix load")
        return docs

    def _create_query_matrix_index(self, fts_callable):
        index = fts_callable.create_fts_index(
            self.QUERY_MATRIX_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)

        properties = {}
        for field, ftype in self.QUERY_MATRIX_FIELDS.items():
            properties[field] = {
                "enabled": True, "dynamic": False,
                # Phrase queries need positions, i.e. term vectors on text fields.
                "fields": [{"name": field, "type": ftype, "index": True, "docvalues": True,
                            "include_in_all": ftype == "text",
                            "include_term_vectors": ftype == "text"}],
            }
        # params only carries a 'mapping' when a custom map was generated, so
        # write the whole mapping rather than patching a default one.
        index.index_definition['params']['mapping'] = {
            "default_analyzer": "standard",
            "default_datetime_parser": "dateTimeOptional",
            "default_field": "_all",
            "default_mapping": {"enabled": False, "dynamic": False},
            "default_type": "_default",
            "docvalues_dynamic": False,
            "index_dynamic": True,
            "store_dynamic": False,
            "type_field": "_type",
            "types": {self.QUERY_MATRIX_TYPE: {"enabled": True, "dynamic": False,
                                               "properties": properties}},
        }
        index.index_definition['params']['doc_config'] = {
            "mode": "type_field", "type_field": "type",
            "docid_prefix_delim": "", "docid_regexp": ""}
        index.index_definition['uuid'] = index.get_uuid()
        index.update()
        return index

    @staticmethod
    def _query_matrix(docs):
        """One query per type, with parameters drawn from the corpus so each has hits."""
        first_name = next(d['name'].split()[0] for d in docs
                          if d['name'].split()[0].isalpha() and len(d['name'].split()[0]) >= 4)
        full_name = next(d['name'] for d in docs if d['name'].startswith(first_name + " "))
        salaries = sorted(d['salary'] for d in docs)
        lo, mid = salaries[len(salaries) // 4], salaries[len(salaries) // 2]
        engineering = {"term": "engineering", "field": "dept"}
        salary_range = {"min": lo, "max": mid, "inclusive_min": True,
                        "inclusive_max": False, "field": "salary"}
        return {
            "match": {"match": first_name, "field": "name"},
            "match_phrase": {"match_phrase": full_name, "field": "name"},
            "fuzzy": {"match": first_name, "field": "name", "fuzziness": 1},
            "prefix": {"prefix": first_name[:3].lower(), "field": "name"},
            "wildcard": {"wildcard": first_name[:2].lower() + "*", "field": "name"},
            "term": engineering,
            "numeric_range": salary_range,
            "date_range": {"start": "1980-01-01T00:00:00", "end": "1995-01-01T00:00:00",
                           "field": "join_date"},
            "boolean_field": {"bool": True, "field": "is_manager"},
            "conjunction": {"conjuncts": [engineering, salary_range]},
            "disjunction": {"disjuncts": [engineering, {"term": "sales", "field": "dept"}]},
            "bool": {"must": {"conjuncts": [{"bool": True, "field": "is_manager"}]},
                     "must_not": {"disjuncts": [engineering]},
                     "should": {"disjuncts": [{"match": "english", "field": "languages_known"}]}},
            "query_string": {"query": f"+dept:engineering +salary:>={mid}"},
            "geo_distance": {"location": {"lon": 0, "lat": 0}, "distance": "2000km",
                             "field": "location"},
            "geo_bounding_box": {"top_left": {"lon": -30, "lat": 30},
                                 "bottom_right": {"lon": 30, "lat": -30}, "field": "location"},
            "geo_polygon": {"polygon_points": [{"lat": 40, "lon": -100}, {"lat": 40, "lon": -60},
                                               {"lat": 10, "lon": -60}, {"lat": 10, "lon": -100}],
                            "field": "location"},
            "geoshape_circle_intersects": {
                "field": "geoarea", "geometry": {
                    "shape": {"type": "circle", "coordinates": [0, 0], "radius": "2000km"},
                    "relation": "intersects"}},
            "geoshape_polygon_within": {
                "field": "geoarea", "geometry": {
                    "shape": {"type": "polygon", "coordinates": [
                        [[-30, -30], [30, -30], [30, 30], [-30, 30], [-30, -30]]]},
                    "relation": "within"}},
            "geoshape_envelope_intersects": {
                "field": "geoarea", "geometry": {
                    "shape": {"type": "envelope", "coordinates": [[-100, 40], [-60, 10]]},
                    "relation": "intersects"}},
            "match_all": {"match_all": {}},
        }

    def _run_matrix_query(self, node, query, size, attempts=3):
        """(total_hits, frozenset of ids) or an error string. Retries partial results."""
        body = {"query": query, "size": size, "from": 0, "fields": [], "explain": False}
        detail = None
        for attempt in range(attempts):
            try:
                total, hits, _, status = RestConnection(node).run_fts_query(
                    self.QUERY_MATRIX_INDEX, body, timeout=120)
                failed = status.get('failed', 0) if isinstance(status, dict) else None
                if total != -1 and failed == 0:
                    return total, frozenset(h['id'] for h in hits or [])
                detail = f"total_hits={total}, status={status}"
            except Exception as err:
                detail = str(err)
            if attempt < attempts - 1:
                time.sleep(15)
        return f"query failed on {node.ip}: {detail}"

    def _query_matrix_snapshot(self, node, queries, size):
        return {name: self._run_matrix_query(node, query, size) for name, query in queries.items()}

    def _n1ql_search_snapshot(self, queries):
        """Doc ids N1QL SEARCH() returns per query, or None when no query node exists."""
        n1ql_node = self.get_nodes_from_services_map(service_type="n1ql")
        if n1ql_node is None:
            return None
        snapshot = {}
        options = json.dumps({"index": self.QUERY_MATRIX_INDEX})
        for name in self.QUERY_MATRIX_N1QL:
            statement = (f"SELECT RAW META(t).id FROM `default` AS t "
                         f"WHERE SEARCH(t, {json.dumps({'query': queries[name]})}, {options})")
            try:
                result = RestConnection(n1ql_node).query_tool(statement, timeout=300,
                                                              verbose=False)
                snapshot[name] = frozenset(result.get('results', []))
            except Exception as err:
                snapshot[name] = f"SEARCH() failed on {n1ql_node.ip}: {err}"
        return snapshot

    def _wait_query_matrix_ready(self, num_docs, label, timeout=900, poll=15):
        """Block until every matrix doc is searchable on the FTS query node."""
        query = {"match": self.QUERY_MATRIX_TYPE, "field": "doc_set"}
        deadline = time.time() + timeout
        result = None
        while time.time() < deadline:
            result = self._run_matrix_query(self.get_fts_query_node(), query, 0, attempts=1)
            if isinstance(result, tuple) and result[0] == num_docs:
                log.info(f"[{label}] query matrix index serves all {num_docs} docs")
                return []
            log.info(f"[{label}] query matrix index not ready yet: {result}")
            time.sleep(poll)
        return [f"[{label}] query matrix index never served all {num_docs} docs "
                f"within {timeout}s (last: {result})"]

    @staticmethod
    def _diff_snapshots(baseline, current, label):
        """Errors for every query whose result set is not identical to the baseline."""
        errors = []
        for name, base in baseline.items():
            got = current.get(name)
            if isinstance(got, str):
                errors.append(f"[{label}] {name}: {got}")
                continue
            base_ids = base[1] if isinstance(base, tuple) else base
            got_ids = got[1] if isinstance(got, tuple) else got
            if got_ids != base_ids:
                missing, extra = base_ids - got_ids, got_ids - base_ids
                errors.append(
                    f"[{label}] {name}: {len(got_ids)} results vs {len(base_ids)} before the "
                    f"upgrade (missing {len(missing)}, e.g. {sorted(missing)[:5]}; "
                    f"unexpected {len(extra)}, e.g. {sorted(extra)[:5]})")
        return errors

    def _query_matrix_baseline(self):
        """Stage 0 for both correctness tests. Returns (queries, fts, n1ql, size, errors)."""
        errors = {}
        num_docs = self.input.param("query_matrix_items", 10000)
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        docs = self._load_query_matrix_docs(fts_callable, num_docs)
        self._create_query_matrix_index(fts_callable)
        ready = self._wait_query_matrix_ready(num_docs, "Stage 0")
        if ready:
            self.fail(f"query matrix index did not build before the upgrade: {ready}")

        queries = self._query_matrix(docs)
        fts_baseline = self._query_matrix_snapshot(self.get_fts_query_node(), queries, num_docs)
        failed = {k: v for k, v in fts_baseline.items() if isinstance(v, str)}
        if failed:
            self.fail(f"query matrix could not run before the upgrade: {failed}")
        empty = [k for k, v in fts_baseline.items() if not v[1]]
        if empty:
            # An empty baseline can never expose "returns nothing after upgrade".
            errors['s0_empty_baseline'] = (f"these queries matched nothing before the upgrade, "
                                           f"so they prove nothing: {empty}")
        log.info("Stage 0 query matrix: " +
                 ", ".join(f"{k}={len(v[1])}" for k, v in fts_baseline.items()))

        n1ql_baseline = self._n1ql_search_snapshot(queries)
        if n1ql_baseline is None:
            log.warning("no n1ql node in the cluster - SEARCH() is not covered by this run")
        else:
            for name, ids in n1ql_baseline.items():
                if isinstance(ids, str):
                    self.fail(f"SEARCH() could not run before the upgrade: {name}: {ids}")
                if ids != fts_baseline[name][1]:
                    errors.setdefault('s0_n1ql_vs_fts', []).append(
                        f"{name}: SEARCH() returned {len(ids)}, FTS {len(fts_baseline[name][1])}")
        return fts_callable, queries, fts_baseline, n1ql_baseline, num_docs, errors

    def _check_query_matrix(self, queries, fts_baseline, n1ql_baseline, num_docs, label):
        """Rerun the matrix through every FTS node and SEARCH(); diff against Stage 0."""
        errors = {}
        ready = self._wait_query_matrix_ready(num_docs, label)
        if ready:
            errors[f'{label}_ready'] = ready
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True) or []
        for node in fts_nodes:
            # Each node coordinates its own scatter-gather, so a regression that
            # only shows when an upgraded (or an old) node coordinates shows here.
            current = self._query_matrix_snapshot(node, queries, num_docs)
            diff = self._diff_snapshots(fts_baseline, current, f"{label} via {node.ip}")
            if diff:
                # Logged now too: a later stage that raises (a failed rebalance)
                # would otherwise take these findings down with it.
                log.warning(f"[{label}] query matrix mismatches via {node.ip}: {diff}")
                errors[f'{label}_fts_{node.ip}'] = diff
            else:
                log.info(f"[{label}] query matrix identical to the baseline via {node.ip}")
        if n1ql_baseline is not None:
            diff = self._diff_snapshots(n1ql_baseline, self._n1ql_search_snapshot(queries),
                                        f"{label} SEARCH()")
            if diff:
                log.warning(f"[{label}] SEARCH() mismatches: {diff}")
                errors[f'{label}_n1ql'] = diff
        return errors

    def test_query_correctness_online_upgrade(self):
        """Rolling upgrade: a query-type matrix must return identical result sets (CBSE-23367)."""
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_query_correctness_online_upgrade requires >= 2 FTS nodes")

        log.info("=" * 20 + " Stage 0: pre-upgrade query matrix baseline")
        fts_callable, queries, fts_baseline, n1ql_baseline, num_docs, errors = \
            self._query_matrix_baseline()

        self._rolling_upgrade_fts_nodes([fts_nodes[0]], label="Stage 1 (first FTS node)",
                                        driver=fts_callable)

        log.info("=" * 20 + " Stage 2: mixed-cluster query matrix")
        errors.update(self._check_query_matrix(queries, fts_baseline, n1ql_baseline,
                                               num_docs, "s2"))

        self._upgrade_rest_of_cluster([fts_nodes[0]], "Stage 3 (rest of cluster)",
                                      driver=fts_callable)
        errors.update({f"s3_{i}": e for i, e in
                       enumerate(self._assert_cluster_fully_upgraded("Stage 3"))})

        log.info("=" * 20 + " Stage 4: post-upgrade query matrix")
        errors.update(self._check_query_matrix(queries, fts_baseline, n1ql_baseline,
                                               num_docs, "s4"))

        errors.update(self._totoro_post_upgrade_checks("query correctness online upgrade"))
        if errors:
            self.fail("test_query_correctness_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_query_correctness_online_upgrade PASSED")

    def test_query_correctness_offline_upgrade(self):
        """Offline upgrade: a query-type matrix must return identical result sets (CBSE-23367)."""
        log.info("=" * 20 + " Pre-upgrade query matrix baseline")
        _, queries, fts_baseline, n1ql_baseline, num_docs, errors = self._query_matrix_baseline()

        self._offline_upgrade_all_nodes(label="query correctness")
        errors.update({f"post_{i}": e for i, e in
                       enumerate(self._assert_cluster_fully_upgraded("post-upgrade"))})

        log.info("=" * 20 + " Post-upgrade query matrix")
        errors.update(self._check_query_matrix(queries, fts_baseline, n1ql_baseline,
                                               num_docs, "post"))

        errors.update(self._totoro_post_upgrade_checks("query correctness offline upgrade"))
        if errors:
            self.fail("test_query_correctness_offline_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_query_correctness_offline_upgrade PASSED")

    # =========================================================================
    # CBQE-9123: docs written during/after the upgrade must be indexed (CBSE-22203)
    # =========================================================================

    INGEST_INDEX = "ingest_upgrade_idx"
    INGEST_UPDATE_TAG = "updatedpostupgrade"

    def _load_ingest_batch(self, fts_callable, tag, count):
        """Async-load `count` brand-new docs (keys ing<tag>...) carrying ingest_batch=<tag>."""
        gen = JsonDocGenerator(f"ing{tag}", encoding="utf-8", start=0, end=count)
        for doc in gen.gen_docs.values():
            doc['ingest_batch'] = tag
        bucket = fts_callable.cb_cluster.get_bucket_by_name("default")
        return fts_callable.cb_cluster.async_load_bucket_from_generator(bucket, gen)

    def _ingest_load_fn(self, fts_callable, batches, label):
        """A FTSConcurrentWorkload load_fn writing one new tagged batch per rebalance."""
        size = self.input.param("ingest_batch_size", 5000)

        def _load():
            tag = f"batch{len(batches)}"
            log.info(f"[{label}] loading ingest batch '{tag}' ({size} new docs)")
            # A fresh FTSCallable: the one from Stage 0 still points at the
            # original master, which may be the node out for upgrade right now
            # ("Bucket with name: default not found").
            loader = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                 servers=self.servers)
            tasks = self._load_ingest_batch(loader, tag, size)
            # Only now: a batch whose load never started must not be expected.
            batches[tag] = (label, size)
            return tasks
        return _load

    def _mutate_pre_upgrade_docs(self, fts_callable, num_updates, num_deletes):
        """Update the first `num_updates` pre-upgrade docs and delete the last `num_deletes`.

        Returns the deleted keys. Keys follow JsonDocGenerator: emp<10000000 + n>.
        """
        bucket = fts_callable.cb_cluster.get_bucket_by_name("default")
        update_gen = JsonDocGenerator("emp", encoding="utf-8", start=0, end=num_updates)
        for doc in update_gen.gen_docs.values():
            doc['ingest_batch'] = self.INGEST_UPDATE_TAG
        delete_start = self.num_items - num_deletes
        delete_gen = JsonDocGenerator("emp", op_type="delete", encoding="utf-8",
                                      start=delete_start, end=self.num_items)
        tasks = fts_callable.cb_cluster.async_load_bucket_from_generator(bucket, update_gen)
        tasks += fts_callable.cb_cluster.async_load_bucket_from_generator(
            bucket, delete_gen, ops=OPS.DELETE)
        self._wait_tasks(tasks, "post-upgrade updates/deletes")
        return [f"emp{10000000 + n + 1}" for n in range(delete_start, self.num_items)]

    def _wait_index_caught_up(self, index, label, timeout=None, poll=15, drained=True):
        """The index must reach the bucket's item count with nothing left to index.

        A DCP stall (CBSE-22203: sourceSeq < seqReceived) shows up as a doc count
        stuck below the source while num_mutations_to_index never drains. Pass
        drained=False while a mutation load is still running, since the backlog
        never reaches zero then.
        """
        timeout = timeout or self.input.param("ingest_timeout", 900)
        deadline = time.time() + timeout
        indexed = source = pending = None
        while time.time() < deadline:
            try:
                indexed = index.get_indexed_doc_count()
                source = index.get_src_bucket_doc_count()
                pending = index.get_num_mutations_to_index()
                if indexed == source and (pending == 0 or not drained):
                    log.info(f"[{label}] '{index.name}' caught up: {indexed} docs, "
                             f"nothing left to index")
                    return []
            except Exception as err:
                log.info(f"[{label}] waiting on '{index.name}': {err}")
            log.info(f"[{label}] '{index.name}' indexed={indexed} source={source} "
                     f"num_mutations_to_index={pending}")
            time.sleep(poll)
        return [f"[{label}] '{index.name}' never caught up within {timeout}s: indexed={indexed}, "
                f"source={source}, num_mutations_to_index={pending} - an index stuck below "
                f"its source after an upgrade is the CBSE-22203 signature"]

    def _check_ingest_batches(self, index, batches, label):
        """Every tagged batch must be searchable in full."""
        errors = []
        timeout = self.input.param("ingest_timeout", 900)
        for tag, (stage, size) in batches.items():
            hits, status = self._wait_for_hits(index, size, timeout=timeout,
                                               query={"match": tag, "field": "ingest_batch"})
            if hits != size:
                errors.append(f"[{label}] batch '{tag}' written during {stage}: {hits}/{size} "
                              f"docs searchable (status={status})")
        return errors

    def _check_post_upgrade_mutations(self, index, num_updates, deleted_keys, label):
        """Updates to pre-upgrade docs must be searchable; deletes must be gone."""
        errors = []
        hits, status = self._wait_for_hits(
            index, num_updates, timeout=self.input.param("ingest_timeout", 900),
            query={"match": self.INGEST_UPDATE_TAG, "field": "ingest_batch"})
        if hits != num_updates:
            errors.append(f"[{label}] {hits}/{num_updates} post-upgrade updates of pre-upgrade "
                          f"docs are searchable (status={status})")
        sample = deleted_keys[:200]
        hits, _, _, status = index.execute_query(query={"ids": sample}, zero_results_ok=True)
        if hits != 0:
            errors.append(f"[{label}] {hits} of {len(sample)} docs deleted after the upgrade "
                          f"are still returned (status={status})")
        return errors

    def _create_ingest_index(self, fts_callable):
        index = fts_callable.create_fts_index(
            self.INGEST_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(self.num_items)
        return index

    def _post_upgrade_ingest_checks(self, fts_callable, index, batches, label):
        errors = {}
        post_batches = dict(batches)
        size = self.input.param("ingest_batch_size", 5000)
        tag = f"batch{len(post_batches)}"
        post_batches[tag] = ("post-upgrade", size)
        self._wait_tasks(self._load_ingest_batch(fts_callable, tag, size), f"ingest {tag}")

        num_updates = self.input.param("ingest_updates", 1000)
        deleted = self._mutate_pre_upgrade_docs(
            fts_callable, num_updates, self.input.param("ingest_deletes", 1000))

        caught_up = self._wait_index_caught_up(index, label)
        if caught_up:
            errors[f'{label}_caught_up'] = caught_up
        batch_errors = self._check_ingest_batches(index, post_batches, label)
        if batch_errors:
            errors[f'{label}_batches'] = batch_errors
        mutation_errors = self._check_post_upgrade_mutations(index, num_updates, deleted, label)
        if mutation_errors:
            errors[f'{label}_mutations'] = mutation_errors
        return errors

    def test_ingestion_online_upgrade(self):
        """Rolling upgrade: docs written during and after it must become searchable (CBSE-22203)."""
        errors = {}
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_ingestion_online_upgrade requires >= 2 FTS nodes")

        log.info("=" * 20 + " Stage 0: pre-upgrade index")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        index = self._create_ingest_index(fts_callable)
        batches = {}

        # Each rebalance of the upgrade writes its own batch of new keys, so a
        # batch that never becomes searchable names the window it was written in.
        self._rolling_upgrade_fts_nodes(
            [fts_nodes[0]], label="Stage 1 (first FTS node)", driver=fts_callable, index=index,
            load_fn=self._ingest_load_fn(fts_callable, batches, "Stage 1"))

        log.info("=" * 20 + " Stage 2: mixed-cluster ingestion")
        size = self.input.param("ingest_batch_size", 5000)
        tag = f"batch{len(batches)}"
        batches[tag] = ("Stage 2 (mixed cluster)", size)
        self._wait_tasks(self._load_ingest_batch(fts_callable, tag, size), f"ingest {tag}")
        stage2 = self._check_ingest_batches(index, batches, "Stage 2")
        if stage2:
            errors['s2_batches'] = stage2

        self._upgrade_rest_of_cluster(
            [fts_nodes[0]], "Stage 3 (rest of cluster)", driver=fts_callable, index=index,
            load_fn=self._ingest_load_fn(fts_callable, batches, "Stage 3"))
        errors.update({f"s3_{i}": e for i, e in
                       enumerate(self._assert_cluster_fully_upgraded("Stage 3"))})

        log.info("=" * 20 + " Stage 4: post-upgrade ingestion")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(), servers=self.servers)
        errors.update(self._post_upgrade_ingest_checks(fts_callable, index, batches, "s4"))

        # Last: the generic post-upgrade CRUD rewrites the emp docs updated above.
        errors.update(self._totoro_post_upgrade_checks("ingestion online upgrade"))
        if errors:
            self.fail("test_ingestion_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_ingestion_online_upgrade PASSED")

    def test_ingestion_offline_upgrade(self):
        """Offline upgrade: docs written after it must become searchable (CBSE-22203)."""
        errors = {}
        log.info("=" * 20 + " Pre-upgrade index")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        index = self._create_ingest_index(fts_callable)

        # A batch written just before the shutdown, so the index carries
        # recently-ingested data across the upgrade rather than a settled build.
        size = self.input.param("ingest_batch_size", 5000)
        batches = {"batch0": ("pre-upgrade", size)}
        self._wait_tasks(self._load_ingest_batch(fts_callable, "batch0", size), "ingest batch0")
        pre = self._check_ingest_batches(index, batches, "pre-upgrade")
        if pre:
            self.fail(f"pre-upgrade ingestion already broken: {pre}")

        self._offline_upgrade_all_nodes(label="ingestion")
        errors.update({f"post_{i}": e for i, e in
                       enumerate(self._assert_cluster_fully_upgraded("post-upgrade"))})

        log.info("=" * 20 + " Post-upgrade ingestion")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   variable_node=self.get_fts_query_node(), servers=self.servers)
        errors.update(self._post_upgrade_ingest_checks(fts_callable, index, batches, "post"))

        errors.update(self._totoro_post_upgrade_checks("ingestion offline upgrade"))
        if errors:
            self.fail("test_ingestion_offline_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_ingestion_offline_upgrade PASSED")

    # =========================================================================
    # CBQE-9123: query load + index rollback across the upgrade (CBSE-21687 / MB-69830)
    # =========================================================================

    ROLLBACK_INDEX = "rollback_load_upgrade_idx"

    def _numeric_range_query_fn(self, fts_nodes):
        """MB-69830's trigger: numeric range queries, one goroutine per segment each.

        Uses a private RNG -- JsonDocGenerator reseeds the global one on every
        construction, which the mutation loop does continuously.
        """
        rng = random.Random(9123)
        width = self.input.param("numeric_range_width", 5000)
        rests = [RestConnection(node, check_connectivity=False) for node in fts_nodes]

        def _query():
            low = rng.uniform(50000, 150000 - width)
            body = {"query": {"min": low, "max": low + width, "field": "salary"},
                    "size": 10, "fields": []}
            # Not run_fts_query: urllib_request logs every call at INFO, which
            # at query_load_threads x back-to-back queries floods the job log.
            rest = rng.choice(rests)
            ok, content, _ = rest._http_request(
                rest.fts_baseUrl + f"api/index/{self.ROLLBACK_INDEX}/query", 'POST',
                params=json.dumps(body), headers=rest._create_capi_headers(), timeout=60)
            return ok and json.loads(content).get('total_hits', -1) != -1
        return _query

    def _segment_mutation_fn(self, first_key):
        """Upserts a small rotating batch so the index keeps cutting new in-memory segments.

        Returns (mutate, cleanup). Uses one persistent VBucketAwareMemcached
        client rather than the task framework: every LoadDocumentsGeneratorsTask
        opens a client it never closes and holds the process-wide
        CONCURRENCY_LOCK, so a round per few seconds both leaked connections and
        stalled behind the stage's own workload. A failed round drops the client
        and the next round reconnects to the current cluster.
        """
        batch = self.input.param("segment_mutation_batch", 500)
        state = {"start": first_key, "client": None}

        def _close():
            client, state["client"] = state["client"], None
            if client is not None:
                try:
                    client.done()
                except Exception:
                    pass

        def _mutate():
            if state["client"] is None:
                state["client"] = VBucketAwareMemcached(RestConnection(self.servers[0]), "default")
            start = state["start"]
            if start + batch > self.num_items:
                start = first_key
            state["start"] = start + batch
            gen = JsonDocGenerator("emp", encoding="utf-8", start=start, end=start + batch)
            # Same keys JsonDocGenerator emits: emp<10000000 + n + 1>.
            docs = {f"emp{10000000 + n + 1}": json.dumps(doc) for n, doc in gen.gen_docs.items()}
            try:
                state["client"].setMulti(0, 0, docs)
            except Exception:
                _close()
                raise
        return _mutate, _close

    def _query_load_monitor(self, fts_nodes, label):
        mutate, cleanup = self._segment_mutation_fn(self.input.param("rollback_mutations", 5000))
        return FTSQueryLoadMonitor(
            self, fts_nodes, self._numeric_range_query_fn(fts_nodes), label=label,
            query_threads=self.input.param("query_load_threads", 16),
            mutate_fn=mutate, cleanup_fn=cleanup,
            sample_interval=self.input.param("goroutine_sample_interval", 5))

    def _segment_counts(self, fts_nodes):
        """In-memory and on-disk segment counts per node, for the log only."""
        counts = {}
        for node in fts_nodes:
            node_counts = {}
            for stat in ("num_root_memorysegments", "num_root_filesegments"):
                try:
                    _, value = RestConnection(node).get_fts_stats(
                        index_name=self.ROLLBACK_INDEX, bucket_name="default", stat_name=stat)
                    node_counts[stat] = value
                except Exception:
                    node_counts[stat] = None
            counts[node.ip] = node_counts
        return counts

    def _idle_goroutines(self, fts_nodes, samples=3, interval=10):
        """Per-node goroutine count with no query load running (max of a few samples)."""
        idle = {}
        for _ in range(samples):
            for ip, count in FTSQueryLoadMonitor.goroutine_counts(fts_nodes).items():
                if count is not None:
                    idle[ip] = max(idle.get(ip, 0), count)
            time.sleep(interval)
        return idle

    def _check_goroutine_storm(self, monitor, idle, label):
        """A node's goroutine peak under load must stay within ratio x its idle count."""
        errors = []
        ratio = self.input.param("goroutine_storm_ratio", 10)
        floor = self.input.param("goroutine_storm_floor", 20000)
        for ip, peak in monitor.goroutine_peaks.items():
            limit = max(idle.get(ip, 0) * ratio, floor)
            if peak > limit:
                errors.append(f"[{label}] {ip} peaked at {peak} goroutines under numeric-range "
                              f"query load (idle {idle.get(ip)}, limit {limit}) - the MB-69830 "
                              f"term-dictionary lock contention signature")
        if not monitor.goroutine_peaks:
            errors.append(f"[{label}] no goroutine sample could be read from any FTS node")
        # Without new segments the window never reproduces MB-69830's condition.
        errors.extend(monitor.errors)
        if monitor.query_count and monitor.query_failures == monitor.query_count:
            errors.append(f"[{label}] all {monitor.query_count} load queries failed")
        return errors

    def _check_goroutines_settle(self, fts_nodes, idle, label):
        """Once the load stops, goroutines and CPU must come back down.

        Busy-waiting goroutines (CBSE-21687) do not drain when the queries that
        spawned them stop, so a node that stays high is the storm, not the load.
        """
        settle_ratio = self.input.param("goroutine_settle_ratio", 3)
        settle_floor = self.input.param("goroutine_settle_floor", 5000)
        cpu_limit = self.input.param("cpu_settle_threshold", 50)
        timeout = self.input.param("goroutine_settle_timeout", 300)
        servers = self.servers[:self.nodes_init]
        deadline = time.time() + timeout
        high_goroutines, high_cpu = {}, {}
        while time.time() < deadline:
            counts = FTSQueryLoadMonitor.goroutine_counts(fts_nodes)
            cpu = FTSQueryLoadMonitor.cpu_rates(servers)
            high_goroutines = {ip: c for ip, c in counts.items() if c is not None
                               and c > max(idle.get(ip, 0) * settle_ratio, settle_floor)}
            high_cpu = {n.ip: cpu[n.ip] for n in fts_nodes
                        if cpu.get(n.ip) is not None and cpu[n.ip] > cpu_limit}
            if not high_goroutines and not high_cpu:
                log.info(f"[{label}] goroutines and CPU settled: {counts}, cpu={cpu}")
                return []
            time.sleep(15)
        errors = []
        if high_goroutines:
            errors.append(f"[{label}] goroutines still high {timeout}s after the query load "
                          f"stopped: {high_goroutines} (idle {idle})")
        if high_cpu:
            errors.append(f"[{label}] FTS node CPU still above {cpu_limit}% {timeout}s after "
                          f"the query load stopped: {high_cpu}")
        return errors

    def _rollback_count(self, fts_nodes):
        total, seen = 0, False
        for node in fts_nodes:
            try:
                status, value = RestConnection(node).get_fts_stats(
                    index_name=self.ROLLBACK_INDEX, bucket_name="default",
                    stat_name="timer_rollback_count")
                if status and value is not None:
                    total += int(value)
                    seen = True
            except Exception:
                pass
        return total if seen else None

    def _force_index_rollback(self, fts_callable, index, fts_nodes, label):
        """Drive a DCP rollback of the index in the mixed cluster.

        Same recipe as StableTopFTS.test_partial_rollback_oso: with persistence
        stopped on both KV nodes, write mutations FTS indexes from memory, kill
        memcached on one node and fail the other over, so the surviving vbuckets
        are behind what FTS has seen. Then recover the failed-over node.
        """
        errors = []
        kv_nodes = self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True) or []
        if len(kv_nodes) < 2:
            return [f"[{label}] index rollback needs >= 2 KV nodes, found {len(kv_nodes)}"]
        node_a, node_b = kv_nodes[0], kv_nodes[1]
        bucket = fts_callable.cb_cluster.get_bucket_by_name("default")
        rollback_query = {"query": "mutated:>0"}
        num_mutations = self.input.param("rollback_mutations", 5000)
        rollbacks_before = self._rollback_count(fts_nodes)

        log.info(f"[{label}] stopping persistence on {node_a.ip} and {node_b.ip}")
        for node in (node_a, node_b):
            MemcachedClientHelper.direct_client(node, bucket).stop_persistence()

        gen = JsonDocGenerator("emp", encoding="utf-8", start=0, end=num_mutations)
        for doc in gen.gen_docs.values():
            doc['mutated'] = 1
        self._wait_tasks(fts_callable.cb_cluster.async_load_bucket_from_generator(bucket, gen),
                         f"{label} rollback mutations")
        hits_before, _ = self._wait_for_hits(index, num_mutations, query=rollback_query)
        log.info(f"[{label}] {hits_before} unpersisted mutations indexed before the rollback")

        log.info(f"[{label}] killing memcached on {node_a.ip}")
        shell = RemoteMachineShellConnection(node_a)
        shell.kill_memcached()
        shell.disconnect()
        MemcachedClientHelper.direct_client(node_b, bucket).start_persistence()

        log.info(f"[{label}] hard failover of {node_b.ip}")
        self.cluster.async_failover(self.servers[:self.nodes_init], [node_b],
                                    graceful=False).result(
            timeout=self.input.param("failover_timeout", 600))
        self.sleep(60, "letting memcached warm up and FTS roll back")

        caught_up = self._wait_index_caught_up(index, f"{label} after failover",
                                               drained=False)
        errors.extend(caught_up)
        hits_after, _, _, _ = index.execute_query(query=rollback_query, zero_results_ok=True)
        rollbacks_after = self._rollback_count(fts_nodes)
        log.info(f"[{label}] mutated:>0 hits {hits_before} -> {hits_after}, "
                 f"timer_rollback_count {rollbacks_before} -> {rollbacks_after}")
        rolled_back = (hits_after < hits_before or
                       (rollbacks_after is not None and rollbacks_before is not None
                        and rollbacks_after > rollbacks_before))
        if not rolled_back:
            errors.append(f"[{label}] the index never rolled back (mutated:>0 hits "
                          f"{hits_before} -> {hits_after}, timer_rollback_count "
                          f"{rollbacks_before} -> {rollbacks_after}), so this run did not "
                          f"exercise rollback under load")

        log.info(f"[{label}] full recovery of {node_b.ip}")
        rest = RestConnection(self.master)
        for status in rest.node_statuses():
            if status.ip == node_b.ip:
                rest.set_recovery_type(otpNode=status.id, recoveryType="full")
                rest.add_back_node(status.id)
        self.cluster.async_rebalance(self.servers[:self.nodes_init], [], []).result(
            timeout=self.input.param("rebalance_timeout", 1800))
        return errors

    def test_query_load_rollback_online_upgrade(self):
        """Rolling upgrade + index rollback under numeric-range query load (CBSE-21687 / MB-69830)."""
        errors = {}
        if self.bucket_storage == "magma":
            self.skipTest("the rollback is driven by stopping persistence, which magma does "
                          "not support - run with bucket_storage=couchstore")
        fts_nodes = self.get_nodes_from_services_map(service_type="fts", get_all_nodes=True)
        if not fts_nodes or len(fts_nodes) < 2:
            self.fail("test_query_load_rollback_online_upgrade requires >= 2 FTS nodes")
        window = self.input.param("query_load_window", 120)

        log.info("=" * 20 + " Stage 0: pre-upgrade index and goroutine baseline")
        fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                   servers=self.servers)
        fts_callable.load_data(self.num_items)
        index = fts_callable.create_fts_index(
            self.ROLLBACK_INDEX, source_type='couchbase', source_name="default",
            index_type='fulltext-index', index_params=None, plan_params=None,
            source_params=None, source_uuid=None, collection_index=False,
            _type=None, analyzer="standard", no_check=False, cluster=self.cb_cluster)
        fts_callable.wait_for_indexing_complete(self.num_items)
        idle = self._idle_goroutines(fts_nodes)
        if not idle:
            self.fail("could not read a goroutine count from :8094/debug/pprof on any FTS "
                      "node, so a goroutine storm could not be detected")
        log.info(f"Stage 0 idle goroutines: {idle}")

        # Informational only: the pre-upgrade build may itself carry MB-69830.
        with self._query_load_monitor(fts_nodes, "Stage 0 load") as monitor:
            self.sleep(window, "numeric-range query load on the pre-upgrade build")
        log.info(f"Stage 0 (pre-upgrade build) under load: goroutine peaks "
                 f"{monitor.goroutine_peaks}, cpu peaks {monitor.cpu_peaks}, "
                 f"segments {self._segment_counts(fts_nodes)}")
        pre_settle = self._check_goroutines_settle(fts_nodes, idle, "Stage 0")
        if pre_settle:
            log.warning(f"the pre-upgrade build did not settle after load: {pre_settle}")

        def _rollback():
            rollback_errors = self._force_index_rollback(
                fts_callable, index, fts_nodes, "Stage 2 (mixed cluster)")
            if rollback_errors:
                errors['s2_rollback'] = rollback_errors

        stages = (
            ("Stage 1", lambda: self._rolling_upgrade_fts_nodes(
                [fts_nodes[0]], label="Stage 1 (first FTS node)", driver=fts_callable,
                index=index)),
            ("Stage 2", _rollback),
            ("Stage 3", lambda: self._upgrade_rest_of_cluster(
                [fts_nodes[0]], "Stage 3 (rest of cluster)", driver=fts_callable,
                index=index)),
            ("Stage 4", lambda: self.sleep(window, "numeric-range query load post-upgrade")),
        )
        for stage, action in stages:
            log.info("=" * 20 + f" {stage} under numeric-range query load")
            fts_callable = FTSCallable(self.servers, es_validate=False, es_reset=False,
                                       variable_node=self.get_fts_query_node(),
                                       servers=self.servers)
            with self._query_load_monitor(fts_nodes, stage) as monitor:
                action()
            log.info(f"{stage} segments: {self._segment_counts(fts_nodes)}")
            storm = self._check_goroutine_storm(monitor, idle, stage)
            settle = self._check_goroutines_settle(fts_nodes, idle, stage)
            if storm or settle:
                errors[f"{stage.lower().replace(' ', '')}_goroutines"] = storm + settle

        errors.update({f"s4_{i}": e for i, e in
                       enumerate(self._assert_cluster_fully_upgraded("Stage 4"))})
        caught_up = self._wait_index_caught_up(index, "Stage 4")
        if caught_up:
            errors['s4_caught_up'] = caught_up

        errors.update(self._totoro_post_upgrade_checks("query load + rollback upgrade"))
        if errors:
            self.fail("test_query_load_rollback_online_upgrade failed:\n" +
                      "\n".join(f"  {k}: {v}" for k, v in errors.items()))
        log.info("test_query_load_rollback_online_upgrade PASSED")
