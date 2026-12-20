import json, logging, os, queue, time, requests
from threading import Thread

from eventing.eventing_base import EventingBaseTest
from membase.api.rest_client import RestHelper
from membase.helper.cluster_helper import ClusterOperationHelper
from lib.testconstants import STANDARD_BUCKET_PORT, MIN_KV_QUOTA, INDEX_QUOTA, CBAS_QUOTA, EVENTING_QUOTA
from lib.membase.api.rest_client import RestConnection
from lib.remote.remote_util import RemoteMachineShellConnection
from lib.couchbase_helper.encryption_at_rest_helper import EncryptionAtRestHelper
from lib.membase.helper.encryption_at_rest_helper import EncryptionUtil
from lib.collection.collections_rest_client import CollectionsRest
from membase.api.exception import RebalanceFailedException
from pytests.security.ntonencryptionBase import ntonencryptionBase
from pytests.security.jwt_utils import JWTUtils
from pytests.eventing.eventing_crl_callable import EventingCRLCallable
from pytests.fts.fts_callable import FTSCallable
from lib.Cb_constants.CBServer import CbServer
from TestInput import TestInputSingleton

from upgrade.newupgradebasetest import NewUpgradeBaseTest

log = logging.getLogger()

class EventingUpgrade(NewUpgradeBaseTest, EventingBaseTest):
    def setUp(self):
        """Initialize upgrade test: REST connections, bucket names, handler tracking, FTS setup."""
        log.info("==============  EventingUpgrade setup has started ==============")
        TestInputSingleton.input.test_params.setdefault('bucket_size', 100)
        TestInputSingleton.input.test_params.setdefault('bucket_storage', 'couchstore')
        TestInputSingleton.input.test_params.setdefault('src_bucket_name', 'eventing_src')
        TestInputSingleton.input.test_params.setdefault('dst_bucket_name', 'eventing_dst')
        TestInputSingleton.input.test_params.setdefault('dst_bucket_name1', 'eventing_dst_timers')
        TestInputSingleton.input.test_params.setdefault('metadata_bucket_name', 'metadata')
        TestInputSingleton.input.test_params.setdefault('host', 'https://postman-echo.com/')
        super(EventingUpgrade, self).setUp()
        try:
            requests.get(self.hostname, timeout=10)
        except requests.exceptions.RequestException as e:
            raise Exception(
                "Curl handler target '{0}' is not reachable. Failing fast instead of "
                "running the full upgrade cycle but fail due to curl connection failures. "
                "Underlying error: {1}".format(self.hostname, e))
        self.init_nodes = False
        self.rest = RestConnection(self.master)
        self.server = self.master
        self.queue = queue.Queue()
        self.num_test_buckets = 7
        self.bucket_ram_mb = 100
        self.travel_sample_ram_mb = 300
        self.fts_quota_mb = 1024
        self.eventing_quota_mb = EVENTING_QUOTA
        self.during_upgrade_src_bucket_name = self.input.param('during_upgrade_src_bucket_name', 'eventing_during_upgrade_src')
        self.during_upgrade_dst_bucket_name = self.input.param('during_upgrade_dst_bucket_name', 'eventing_during_upgrade_dst')
        self.n1ql_bucket_name = self.input.param('n1ql_op_dst', 'n1ql_op_dst')
        self.event_scope_name = self.input.param('event_scope_name', 'event')
        self.src_collection_name = 'src'
        self.sbm_collection_name = 'sbm'
        self.on_deploy_collection_name = 'on_deploy'
        self.curl_collection_name = self.input.param('curl_collection_name', 'curl')
        self.analytics_collection_name = self.input.param('analytics_collection_name', 'analytics')
        self.fts_collection_name = self.input.param('fts_collection_name', 'fts')
        self.n1ql_collection_name = 'coll_0'
        self.gens_load = self.generate_docs(self.docs_per_day)
        self.upgrade_version = self.input.param("upgrade_version")
        # MB-73422: True when the upgrade crosses the cluster compat 8.0 boundary (7.x -> 8.x).
        #   - Only then does eventing mark the cluster unbalanced after the final upgrade
        #     rebalance, if that rebalance still had an old node (old distribution path).
        #   - Upgrades from 8.0+ never take the old path and stay balanced.
        #   - Read here because self.initial_version is overwritten with upgrade_version
        #     before the spare nodes are installed.
        self.crosses_8_0_compat = int(str(self.initial_version).split('.')[0]) < 8
        #self.exported_handler_version = self.input.param("exported_handler_version", '6.6.1')
        self.enable_n2n_encryption_and_tls = self.input.param("enable_n2n_encryption_and_tls", False)
        self.is_encryption = self.input.param("is_encryption", False)
        if self.is_encryption:
            self.created_secret_ids = []
            self._log_encryption_enabled = False
        self.kill_eventing_producer = self.input.param("kill_eventing_producer", False)
        self.failover_type = self.input.param("failover_type", "hard")
        self.recovery_type = self.input.param("recovery_type", "delta")
        # True when the cluster is upgraded in place (no spare nodes join the cluster)
        self.in_place_upgrade = False
        self.rebalance_settle_time = self.input.param("sleep_before_rebalance", 60)
        # FTS setup
        self.fts_index_name = self.input.param("fts_index_name", "travel_sample_test")
        self.fts_doc_count = self.input.param("fts_doc_count", 31500)
        self.fts_index = None
        self.fts_callable = FTSCallable(nodes=self.servers, es_validate=False)
        # Handler tracking — populated during deploy, used by pause/resume helpers
        self.all_handler_names = []
        self.clientauth_crl = self.input.param('clientauth_crl', False)
        if self.clientauth_crl:
            self.clientauth_crl_eventing_ssl_port = self.input.param('eventing_ssl_port', 18096)
            self.clientauth_crl_mode = self.input.param('clientauth_crl_mode', 'Require')
        # nodeToNode CRL: one KV node revoked + un-revoked on the upgraded cluster
        self.n2n_crl_revoke = self.input.param('n2n_crl_revoke', False)
        self.n2n_crl_docs = self.input.param('n2n_crl_docs', 2000)
        log.info("==============  EventingUpgrade setup has completed ==============")

    def _verify_doc_count(self, namespace, expected_count, *args, **kwargs):
        log.info("Verifying doc count for {0}, expecting {1}".format(namespace, expected_count))
        kwargs.setdefault('timeout', 3600)
        return self.verify_doc_count_collections(namespace, expected_count, *args, **kwargs)

    def tearDown(self):
        """Clean up FTS index, analytics link, then delegate to parent tearDown."""
        log.info("==============  EventingUpgrade tearDown has started ==============")
        try:
            if getattr(self, 'fts_index', None):
                self.fts_callable.delete_fts_index(self.fts_index_name)
                self.fts_index = None
        except Exception:
            log.exception("FTS index cleanup failed")
        # Clean up analytics link
        try:
            cbas_node = self.get_nodes_from_services_map(service_type="cbas")
            if cbas_node:
                cbas_rest = RestConnection(cbas_node)
                cbas_rest.execute_statement_on_cbas("DISCONNECT LINK Local", None)
        except Exception:
            log.exception("Analytics teardown cleanup failed")
        # Clean up encryption-at-rest secrets/log encryption
        if getattr(self, '_log_encryption_enabled', False):
            try:
                self.rest.configure_encryption_at_rest({"log.encryptionMethod": "disabled"})
            except Exception as e:
                log.warning("Failed to disable log encryption in tearDown: {}".format(e))
        for secret_id in getattr(self, 'created_secret_ids', []):
            try:
                self.rest.delete_secret(secret_id)
            except Exception as e:
                log.warning("Failed to delete encryption secret {}: {}".format(secret_id, e))
        if getattr(self, 'crl', None) is not None:
            try:
                self.crl.cleanup()
            except Exception as e:
                log.warning("CRL cleanup failed: %s" % str(e))
        super(EventingUpgrade, self).tearDown()
        log.info("==============  EventingUpgrade tearDown has completed ==============")

    ###########################################################################
    # Offline upgrade test
    ###########################################################################

    def test_offline_upgrade_with_eventing(self):
        """
        Offline upgrade: stop all nodes, install new version in-place, restart, verify eventing.
        """
        # Pre-upgrade: install old version, set up cluster, deploy handlers
        self._install_and_setup_cluster()
        self._create_upgrade_buckets()
        self._load_pre_upgrade_data()
        self._deploy_pre_upgrade_handlers()
        self.print_eventing_stats_from_all_eventing_nodes()
        # Upgrade all nodes offline
        self._perform_offline_upgrade()
        self._verify_cluster_services_after_upgrade()
        self._rebalance_if_unbalanced_after_offline_upgrade()
        # Post-upgrade infra
        self._enable_tls_if_configured()
        self._verify_pre_upgrade_handlers_survived()
        # Re-assert memory quotas after upgrade — new version may auto-detect different values
        self._set_memory_quotas()
        # Post-upgrade features: collections, FTS, analytics, new handlers
        self._create_event_scope_collections()
        self._setup_fts_index()
        self._setup_analytics()
        self._deploy_post_upgrade_handlers()
        # Encryption at Rest
        self._verify_encryption_at_rest_post_upgrade()
        # Validation cycles
        self._run_full_mutation_cycle()
        self._run_pause_resume_cycle()
        self._verify_jwt_auth()
        self._verify_rbac()
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    ###########################################################################
    # Online upgrade test — regular rebalance
    ###########################################################################

    def test_online_upgrade_with_regular_rebalance_with_eventing(self):
        """Online upgrade via regular rebalance: swap old nodes for new-version nodes, verify eventing."""
        # Pre-upgrade: install old + new versions, set up cluster, deploy handlers
        self._install_and_setup_online_cluster()
        self._install_travel_sample()
        self._create_upgrade_buckets()
        self._load_pre_upgrade_data()
        self._deploy_pre_upgrade_handlers()
        self.print_eventing_stats_from_all_eventing_nodes()
        # Online upgrade: rebalance in new nodes, rebalance out old nodes
        self._perform_online_upgrade_regular_rebalance()
        self._kill_eventing_producer_if_configured()
        # Post-upgrade infra
        self._enable_tls_if_configured()
        self._verify_pre_upgrade_handlers_survived()
        # Re-assert memory quotas after upgrade — new nodes may have different auto-detected values
        self._set_memory_quotas()
        # Post-upgrade features: collections, FTS, analytics, new handlers
        self._create_event_scope_collections()
        self._setup_fts_index()
        self._setup_analytics()
        self._deploy_post_upgrade_handlers()
        # Encryption at Rest
        self._verify_encryption_at_rest_post_upgrade()
        # Validation cycles
        self._run_full_mutation_cycle()
        self._run_pause_resume_cycle()
        self._verify_jwt_auth()
        self._verify_rbac()
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    ###########################################################################
    # Online upgrade test — swap rebalance
    ###########################################################################

    def test_online_upgrade_with_swap_rebalance_with_eventing(self):
        """Online upgrade via swap rebalance: replace nodes one-by-one, verify eventing."""
        # Pre-upgrade: install old + new versions, set up cluster, deploy handlers
        self._install_and_setup_online_cluster()
        self._create_upgrade_buckets()
        self._load_pre_upgrade_data()
        self._deploy_pre_upgrade_handlers()
        self.print_eventing_stats_from_all_eventing_nodes()
        # Online upgrade: swap rebalance nodes one at a time
        self._perform_online_upgrade_swap_rebalance()
        self._kill_eventing_producer_if_configured()
        # Post-upgrade infra
        self._enable_tls_if_configured()
        # clientAuth CRL: revoked cert rejected, valid cert accepted, on the upgraded cluster
        self._verify_clientauth_crl_post_upgrade()
        # nodeToNode CRL: one KV node revoked -> partial, un-revoked -> full (self-contained)
        self._verify_n2n_crl_revoke_post_upgrade()
        self._verify_pre_upgrade_handlers_survived()
        # Re-assert memory quotas after upgrade — swapped nodes may have different auto-detected values
        self._set_memory_quotas()
        # Post-upgrade features: collections, travel-sample, FTS, analytics, new handlers
        self._create_event_scope_collections()
        self._load_travel_sample_post_upgrade()
        self._setup_fts_index()
        self._setup_analytics()
        self._deploy_post_upgrade_handlers()
        # Encryption at Rest
        self._verify_encryption_at_rest_post_upgrade()
        # Validation cycles
        self._run_full_mutation_cycle()
        self._run_pause_resume_cycle()
        self._verify_jwt_auth()
        self._verify_rbac()
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    ###########################################################################
    # Online upgrade test — failover + rebalance / recovery
    ###########################################################################

    def test_online_upgrade_with_failover_recovery_rebalance_with_eventing(self):
        """Online upgrade that fails the eventing node over, per recovery_type:

        - "out": rebalances the failed node OUT and a new-version node IN
          (plain failover, no recovery).
        - "delta"/"full": 3-node rolling in-place upgrade, no spare nodes.
          Each non-master node is failed over, upgraded and recovered; then the
          master moves to an upgraded node and the old master is failed over,
          upgraded and recovered.

        Fails over per failover_type (hard/graceful) in all cases.
        """
        # Pre-upgrade: install old (+ new on spares for "out"), set up cluster, deploy handlers
        if self.recovery_type == "out":
            self._install_and_setup_online_cluster()
        else:
            # In-place rolling upgrade: eventing on all 3 nodes so eventing stays
            # available while any one node is failed over / being upgraded.
            self.in_place_upgrade = True
            self._install_and_setup_online_cluster(
                install_spares=False,
                services="kv,index,n1ql,eventing-kv,fts,eventing-kv,cbas,eventing")
        self._create_upgrade_buckets()
        self._load_pre_upgrade_data()
        self._deploy_pre_upgrade_handlers()
        self.print_eventing_stats_from_all_eventing_nodes()
        self._log_memory_quotas("before upgrade")
        # Online upgrade: failover eventing node, recover it, then swap to new version
        self._perform_online_upgrade_with_failover(recovery_type=self.recovery_type)
        self._log_memory_quotas("right after upgrade")
        self._kill_eventing_producer_if_configured()
        # Post-upgrade infra
        self._enable_tls_if_configured()
        # clientAuth CRL: revoked cert rejected, valid cert accepted, on the upgraded cluster
        self._verify_clientauth_crl_post_upgrade()
        # nodeToNode CRL: one KV node revoked -> partial, un-revoked -> full (self-contained)
        self._verify_n2n_crl_revoke_post_upgrade()
        self._verify_pre_upgrade_handlers_survived()
        self._set_memory_quotas()
        self._log_memory_quotas("after post-upgrade quota re-assert")
        # Post-upgrade features: collections, travel-sample, FTS, analytics, new handlers
        self._create_event_scope_collections()
        self._load_travel_sample_post_upgrade()
        self._setup_fts_index()
        self._setup_analytics()
        self._deploy_post_upgrade_handlers()
        # Encryption at Rest
        self._verify_encryption_at_rest_post_upgrade()
        # Validation cycles
        self._run_full_mutation_cycle()
        self._run_pause_resume_cycle()
        self._verify_jwt_auth()
        self._verify_rbac()
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True


    def test_online_upgrade_7_node_kv_eventing_graceful_delta(self):
        """
        Rolling in-place upgrade of a 7-node cluster with kv,eventing on every node.
        Each node (master last): graceful failover -> upgrade -> delta recovery -> rebalance.
          - Functions deployed before the upgrade must still be deployed after it.
          - Mutations loaded while the upgrade is in progress must all be processed.
          - New collection-scoped functions are deployed and verified after the upgrade.
        No n1ql/fts/analytics handlers: the cluster has no query, index, fts or cbas service.
        """
        self.assertEqual(self.nodes_init, 7, "Test requires nodes_init=7, got {0}".format(self.nodes_init))
        self.assertGreaterEqual(self.num_replicas, 1, "Graceful failover needs at least 1 replica")
        self.failover_type = "graceful"
        self.in_place_upgrade = True
        # Pre-upgrade: install old version, form the cluster, deploy handlers
        self._install_and_setup_online_cluster(
            install_spares=False, services="-".join(["kv,eventing"] * self.nodes_init))
        self._capture_pre_upgrade_node_services()
        self._create_upgrade_buckets()
        self._load_pre_upgrade_data()
        self._deploy_pre_upgrade_handlers()
        self.deploy_handler_by_name("bucket_op")
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), self.docs_per_day * 2016)
        self.print_eventing_stats_from_all_eventing_nodes()
        # Online upgrade: graceful failover + delta recovery of each node, master last
        load_thread = self._start_eventing_background_load()
        self.online_upgrade_failover_in_place(recovery_type="delta", graceful=True)
        self._finish_eventing_background_load(load_thread)
        self._refresh_after_online_upgrade()
        self._verify_cluster_services_after_upgrade()
        # Post-upgrade infra
        self._enable_tls_if_configured()
        # Pre-upgrade handlers: still deployed and nothing lost
        total_docs = self.docs_per_day * 2016
        for name in ("bucket_op", "timers", "during_upgrade_handler"):
            self.wait_for_handler_state(name, "deployed")
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), total_docs)
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name1), total_docs)
        # Post-upgrade handlers and validation cycles
        self._deploy_post_upgrade_handlers(include_fts_analytics=False, include_n1ql=False)
        self._run_full_mutation_cycle(include_fts_analytics=False, include_n1ql=False)
        self._run_pause_resume_cycle(include_fts_analytics=False, include_n1ql=False)
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    def test_online_upgrade_two_hop_timer_graceful_failover(self):
        """
        MB-75251: timer function deployed on 7.6.x hangs graceful failover on the second upgrade.
        Two in-place upgrades (graceful failover -> upgrade -> delta recovery -> rebalance per node):
          - initial_version: deploy a scoped timer function.
          - Hop 1 to intermediate_version (8.0.0): deploy two scoped bucket-op functions.
          - Hop 2 to upgrade_version: the failover hang shows up here.
        """
        target_version = self.upgrade_version
        intermediate_version = self.input.param("intermediate_version", "8.0.0-3777")
        doc_count = self.docs_per_day * 2016
        timer_handler = "handler_code/bucket_op_with_timers.js"
        bucket_op_handler = "handler_code/delete_doc_bucket_op.js"
        collections = ["timers", "bucket-op1", "bucket-op2"]
        self.failover_type = "graceful"
        self.in_place_upgrade = True
        # Initial version: form the cluster, create buckets and collections
        self._install_and_setup_online_cluster(
            install_spares=False, services="-".join(["kv,eventing"] * self.nodes_init))
        self._create_minimal_upgrade_buckets()
        collections_rest = CollectionsRest(self.master)
        for bucket in (self.src_bucket_name, self.dst_bucket_name, self.metadata_bucket_name):
            collections_rest.create_scope(bucket, self.event_scope_name)
            for collection in collections:
                collections_rest.create_collection(bucket, self.event_scope_name, collection)
        self.function_scope = {"bucket": self.src_bucket_name, "scope": self.event_scope_name}
        self._refresh_after_online_upgrade()
        self._load_and_deploy_scoped_handler("timers", timer_handler, doc_count)
        # Hop 1: initial -> intermediate version
        self.upgrade_version = intermediate_version
        self.online_upgrade_failover_in_place(recovery_type="delta", graceful=True)
        self._refresh_after_online_upgrade()
        self.wait_for_handler_state("timers", "deployed")
        for name in ("bucket-op1", "bucket-op2"):
            self._load_and_deploy_scoped_handler(name, bucket_op_handler, doc_count)
        # Hop 2: intermediate -> target version
        self.upgrade_version = target_version
        self.online_upgrade_failover_in_place(recovery_type="delta", graceful=True)
        self._refresh_after_online_upgrade()
        # All functions still deployed and processing: delete everything, then load again
        for name in collections:
            self.wait_for_handler_state(name, "deployed")
            self._verify_doc_count(self._ns(self.dst_bucket_name, name), doc_count)
        for is_delete, expected_count in ((True, 0), (False, doc_count)):
            for name in collections:
                self.load_data_to_collection(doc_count, self._ns(self.src_bucket_name, name), is_delete=is_delete)
            for name in collections:
                self._verify_doc_count(self._ns(self.dst_bucket_name, name), expected_count)
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    def test_killing_eventing_producer_and_rebalance_in_after_upgrade(self):
        """
        MB-71327, CBSE-22907 -  Scenario 1
        Online upgrade: (kv, eventing) -> (kv:eventing, eventing)
          - After upgrade remove 2nd eventing node
          - kill eventing producer on the surviving node
          - rebalance in a new eventing node.
        (nodes_init=2, num_servers>=5):
        servers[0]           = pre-8.x kv node
        servers[1]           = pre-8.x eventing node
        servers[nodes_init]  = post-upgrade kv+eventing (node1)
        servers[nodes_init+1]= post-upgrade eventing only (node2)
        servers[nodes_init+2]= spare node for final rebalance-in
        """
        if self.nodes_init < 2 or len(self.servers) < self.nodes_init + 3:
            self.fail("Test requires nodes_init=2 and at least 5 servers total")

        node1 = self.servers[self.nodes_init]  # post-upgrade kv+eventing
        node2 = self.servers[self.nodes_init + 1]  # post-upgrade eventing only
        new_eventing_node = self.servers[self.nodes_init + 2]  # spare for step 6

        # Install pre-8.x on initial nodes
        log.info("Installing pre-8.x on initial nodes")
        self._install(self.servers[:self.nodes_init])
        self.initial_version = self.upgrade_version
        self._install(self.servers[self.nodes_init:self.num_servers])

        # Initialize 2-node pre-8.x cluster (kv, kv+eventing)
        log.info("Initializing 2-node pre-8.x cluster (kv, kv+eventing)")
        self.operations(self.servers[:self.nodes_init], services="kv-kv,eventing")
        self._create_minimal_upgrade_buckets()

        # Load data and deploy handler on the pre-8.x cluster
        log.info("Loading data on the pre-8.x cluster")
        self._load_pre_upgrade_data()
        self.restServer = self.get_nodes_from_services_map(service_type="eventing")
        self.rest = RestConnection(self.restServer)
        log.info("Deploying handler on pre-8.x cluster")
        self._create_pre_upgrade_handler("bucket_op", "handler_code/ABO/insert.js")
        self.deploy_handler_by_name("bucket_op")
        self.wait_for_handler_state("bucket_op", "deployed")
        self.print_eventing_stats_from_all_eventing_nodes()

        # Rebalance in both post-upgrade nodes, rebalance out both pre-8.x nodes
        log.info("Upgrade rebalance: adding post-upgrade nodes and removing pre-8.x nodes")
        self.cluster.rebalance(
            list(self.servers[:self.nodes_init]),
            [node1, node2],
            list(self.servers[:self.nodes_init]),
            services=["kv,eventing", "eventing"]
        )
        self.sleep(300)
        self._switch_master(node1)
        self.add_built_in_server_user()
        self.wait_for_handler_state("bucket_op", "deployed")
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), self.docs_per_day * 2016)

        # Remove node2 (second eventing node) from the cluster
        log.info("Removing second eventing node (node2) from cluster")
        rebalance = self.cluster.async_rebalance([node1, node2], [], [node2])
        reached = RestHelper(self.rest).rebalance_reached()
        self.assertTrue(reached, "rebalance-out of node2 failed or did not complete")
        rebalance.result()
        self.wait_for_handler_state("bucket_op", "deployed")

        # Kill eventing producer on node1 (sole remaining eventing node)
        log.info("Killing eventing producer on node1")
        self.kill_producer(node1)
        self.sleep(120)
        # self.wait_for_handler_state("bucket_op", "deployed")

        # Rebalance in a new eventing node
        log.info("Rebalancing in new eventing node after producer kill")
        try:
            rebalance = self.cluster.async_rebalance(
                [node1],
                [new_eventing_node],
                [],
                services=["eventing"]
            )
            self.sleep(5)
            reached = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(reached, "rebalance-in of new eventing node failed or did not complete")
            rebalance.result()
        except Exception as ex:
            log.info("Rebalance-in failed: {0}".format(str(ex)))
            self.fail("Rebalance-in of new eventing node should succeed after eventing producer recovered")

        self.wait_for_handler_state("bucket_op", "deployed")
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), self.docs_per_day * 2016)

        self.undeploy_function_by_name("bucket_op")
        self.rest.delete_single_function("bucket_op", self.function_scope)
        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    def test_rebalance_eventing_node_swap_post_upgrade(self):
        """
        MB-71327, CBSE-22907 -  Scenario 2
        Create a 2-node cluster with (kv, kv+eventing)
        Upgrade the cluster to 8.x
        Add a new Eventing node -> rebalance hangs here if eventing functions are present
        Remove the old Eventing node
        Add another Eventing node (or perform a swap rebalance) -> rebalance hangs here
        """
        if self.nodes_init < 2 or len(self.servers) < self.nodes_init + 4:
            self.fail("Test requires nodes_init=2 and at least 6 servers total")

        deploy_functions = self.input.param("deploy_functions", False)

        upgraded_kv = self.servers[self.nodes_init]
        upgraded_eventing = self.servers[self.nodes_init + 1]
        new_eventing_1 = self.servers[self.nodes_init + 2]
        new_eventing_2 = self.servers[self.nodes_init + 3]

        log.info("Installing pre-8.x on initial nodes")
        self._install(self.servers[:self.nodes_init])
        self.initial_version = self.upgrade_version
        self._install(self.servers[self.nodes_init:self.num_servers])

        log.info("Initializing 2-node pre-8.x cluster (kv, kv+eventing)")
        self.operations(self.servers[:self.nodes_init], services="kv-kv,eventing")
        self._create_minimal_upgrade_buckets()
        self.restServer = self.get_nodes_from_services_map(service_type="eventing")
        self.rest = RestConnection(self.restServer)

        if deploy_functions:
            log.info("Deploying handler on pre-8.x cluster")
            self._load_pre_upgrade_data()
            self._create_pre_upgrade_handler("bucket_op", "handler_code/ABO/insert.js")
            self.deploy_handler_by_name("bucket_op")
            self.wait_for_handler_state("bucket_op", "deployed")

        # Upgrade rebalance
        log.info("Upgrade rebalance: swapping pre-8.x nodes for 8.x nodes")
        self.cluster.rebalance(
            list(self.servers[:self.nodes_init]),
            [upgraded_kv, upgraded_eventing],
            list(self.servers[:self.nodes_init]),
            services=["kv", "eventing"]
        )
        self.sleep(300)
        self._switch_master(upgraded_kv)
        self.add_built_in_server_user()
        self.rest = RestConnection(upgraded_eventing)

        if deploy_functions:
            self.wait_for_handler_state("bucket_op", "deployed")
            self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), self.docs_per_day * 2016)

        # Add a new eventing node - hangs if functions are present
        log.info("Step 3: adding new eventing node")
        self.cluster.rebalance(
            [upgraded_kv, upgraded_eventing],
            [new_eventing_1],
            [],
            services=["eventing"]
        )
        if deploy_functions:
            self.wait_for_handler_state("bucket_op", "deployed")

        # Remove the old eventing node
        log.info("Step 4: removing old eventing node")
        self.cluster.rebalance(
            [upgraded_kv, upgraded_eventing, new_eventing_1],
            [],
            [upgraded_eventing]
        )
        self.rest = RestConnection(new_eventing_1)
        if deploy_functions:
            self.wait_for_handler_state("bucket_op", "deployed")

        # Add another eventing node - hangs here if functions are not present
        log.info("Step 5: adding another eventing node (deploy_functions={0})".format(deploy_functions))
        try:
            rebalance = self.cluster.async_rebalance(
                [upgraded_kv, new_eventing_1],
                [new_eventing_2],
                [],
                services=["eventing"]
            )
            reached = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(reached, "Rebalance failed or hung when adding eventing node")
            rebalance.result()
        except Exception as ex:
            log.info("Rebalance failed: {0}".format(str(ex)))
            self.fail("Rebalance of new eventing node should succeed")

        if deploy_functions:
            self.wait_for_handler_state("bucket_op", "deployed")
            self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), self.docs_per_day * 2016)
            self.undeploy_function_by_name("bucket_op")
            self.rest.delete_single_function("bucket_op", self.function_scope)

        self.print_eventing_stats_from_all_eventing_nodes()
        self.skip_metabucket_check = True

    ###########################################################################
    # Common Helper Methods — shared by offline and online upgrade tests
    ###########################################################################

    def _ns(self, bucket, collection, scope=None):
        return "{0}.{1}.{2}".format(bucket, scope or self.event_scope_name, collection)

    def _log_memory_quotas(self, label):
        """Log the live service memory quotas from pools/default, the per-node
        sum (based on the services each node runs) and the cluster total."""
        pools = RestConnection(self.master).get_pools_default()
        quota_keys = {
            'kv': 'memoryQuota',
            'index': 'indexMemoryQuota',
            'fts': 'ftsMemoryQuota',
            'cbas': 'cbasMemoryQuota',
            'eventing': 'eventingMemoryQuota',
        }
        quotas = {svc: pools.get(key, 0) for svc, key in quota_keys.items()}
        log.info("=== Memory quotas [{0}] === KV={1}, Index={2}, FTS={3}, CBAS={4}, Eventing={5} (MB)".format(
            label, quotas['kv'], quotas['index'], quotas['fts'], quotas['cbas'], quotas['eventing']))
        cluster_total = 0
        for node in pools.get('nodes', []):
            services = node.get('services', [])
            node_total = sum(quotas[svc] for svc in quotas if svc in services)
            cluster_total += node_total
            log.info("    {0} {1} (version {2}): {3} MB of {4} MB RAM".format(
                node.get('hostname'), sorted(services), node.get('version'),
                node_total, node.get('memoryTotal', 0) // (1024 * 1024)))
        log.info("    Cluster total of service quotas [{0}]: {1} MB".format(label, cluster_total))
        return quotas, cluster_total

    def _set_memory_quotas(self):
        """Set explicit service memory quotas right after cluster setup, before
        any buckets exist, so auto-detected quotas don't over-commit RAM on small
        test machines (KV=computed, Index=256, FTS=1024, CBAS=1024, Eventing=512)."""
        rest = RestConnection(self.master)
        # Delete default bucket if it exists (e.g., when run without default_bucket=False)
        try:
            if rest.get_bucket_by_name("default"):
                rest.delete_bucket("default")
                self.sleep(5, "Waiting for default bucket deletion before setting memory quota")
        except Exception:
            pass
        kv_quota = max(MIN_KV_QUOTA, self.num_test_buckets * self.bucket_ram_mb + self.travel_sample_ram_mb)
        quotas = {
            'memoryQuota': kv_quota,
            'indexMemoryQuota': INDEX_QUOTA,
            'ftsMemoryQuota': self.fts_quota_mb,
            'cbasMemoryQuota': CBAS_QUOTA,
            'eventingMemoryQuota': self.eventing_quota_mb,
        }
        for service, mb in quotas.items():
            log.info("Setting {0} = {1}MB".format(service, mb))
            ok = rest.set_service_memoryQuota(service=service, memoryQuota=mb)
            if not ok:
                log.error("FAILED to set {0} to {1}MB — API returned False".format(service, mb))
            else:
                log.info("Successfully set {0} = {1}MB".format(service, mb))
        log.info("Service memory quotas set: KV={0}, Index={1}, FTS={2}, CBAS={3}, Eventing={4}".format(
            kv_quota, INDEX_QUOTA, self.fts_quota_mb, CBAS_QUOTA, self.eventing_quota_mb))

    def _create_upgrade_buckets(self):
        """Create all buckets needed by the upgrade test (quotas already set)."""
        self.bucket_size = self.bucket_ram_mb
        log.info("Creating the required buckets in the initial version")
        bucket_params = self._create_bucket_params(server=self.server, size=self.bucket_size,
                                                   replicas=self.num_replicas,
                                                   bucket_storage='couchstore')
        bucket_names = [
            self.src_bucket_name,
            self.dst_bucket_name,
            self.dst_bucket_name1,
            self.metadata_bucket_name,
            self.during_upgrade_src_bucket_name,
            self.during_upgrade_dst_bucket_name,
            self.n1ql_bucket_name,
        ]
        for i, name in enumerate(bucket_names):
            self.cluster.create_standard_bucket(name=name, port=STANDARD_BUCKET_PORT + 1 + i,
                                                bucket_params=bucket_params)
            self.sleep(30)
        self.buckets = RestConnection(self.master).get_buckets()
        self.src_bucket = [b for b in self.buckets if b.name == self.src_bucket_name]
        if not self.src_bucket:
            self.fail("src_bucket '{0}' not found in cluster buckets: {1}".format(
                self.src_bucket_name, [b.name for b in self.buckets]))
        self.during_upgrade_src_bucket = [b for b in self.buckets if b.name == self.during_upgrade_src_bucket_name]
        if not self.during_upgrade_src_bucket:
            self.fail("during_upgrade_src_bucket '{0}' not found in cluster buckets: {1}".format(
                self.during_upgrade_src_bucket_name, [b.name for b in self.buckets]))
        self._create_event_scope_collections()

    def _load_pre_upgrade_data(self):
        """Load generated docs into source bucket before upgrade."""
        self.load(self.gens_load, buckets=self.src_bucket, verify_data=False)

    def _create_minimal_upgrade_buckets(self):
        """Create only src_bucket, dst_bucket and metadata — for chaos tests
        that deploy a single non-collection handler and don't need the full
        upgrade bucket set."""
        self.bucket_size = 100
        log.info("Creating minimal buckets (src, dst, metadata) for chaos test")
        bucket_params = self._create_bucket_params(server=self.server, size=self.bucket_size,
                                                   replicas=self.num_replicas,
                                                   bucket_storage='couchstore')
        bucket_names = [self.src_bucket_name, self.dst_bucket_name, self.metadata_bucket_name]
        for i, name in enumerate(bucket_names):
            self.cluster.create_standard_bucket(name=name, port=STANDARD_BUCKET_PORT + 1 + i,
                                                bucket_params=bucket_params)
            self.sleep(30)
        self.buckets = RestConnection(self.master).get_buckets()
        self.src_bucket = [b for b in self.buckets if b.name == self.src_bucket_name]
        if not self.src_bucket:
            self.fail("src_bucket '{0}' not found in cluster buckets: {1}".format(
                self.src_bucket_name, [b.name for b in self.buckets]))

    def _kill_eventing_producer_if_configured(self):
        """Kill the eventing producer on the current eventing node post-upgrade,
        if kill_eventing_producer=True — chaos coverage for producer crash/restart
        recovery immediately after an online upgrade rebalance."""
        if self.kill_eventing_producer:
            eventing_node = self.get_nodes_from_services_map(service_type="eventing")
            log.info("Killing eventing producer post-upgrade on node: {0}".format(eventing_node))
            self.kill_producer(eventing_node)
            self.sleep(120, "Waiting for eventing producer to restart")

    def _create_pre_upgrade_handler(self, appname, appcode, meta_bucket=None,
                                    src_bucket=None,
                                    bucket_bindings=None,
                                    dcp_stream_boundary="everything"):
        """Create a handler with bucket-level bindings for pre-upgrade (old version without collections)."""
        if meta_bucket is None:
            meta_bucket = self.metadata_bucket_name
        if src_bucket is None:
            src_bucket = self.src_bucket_name
        if bucket_bindings is None:
            bucket_bindings = ["dst_bucket.{0}.rw".format(self.dst_bucket_name)]
        body = {}
        body['appname'] = appname
        script_dir = os.path.dirname(__file__)
        abs_file_path = os.path.join(script_dir, appcode)
        with open(abs_file_path, "r") as fh:
            body['appcode'] = fh.read()
        body['depcfg'] = {}
        body['depcfg']['metadata_bucket'] = meta_bucket
        body['depcfg']['source_bucket'] = src_bucket
        body['depcfg']['curl'] = []
        body['depcfg']['buckets'] = []
        body['settings'] = {}
        body['settings']['dcp_stream_boundary'] = dcp_stream_boundary
        body['settings']['deployment_status'] = False
        body['settings']['processing_status'] = False
        body['settings']['log_level'] = self.eventing_log_level
        body['function_scope'] = self.function_scope
        for binding in bucket_bindings:
            bind_map = binding.split(".")
            if len(bind_map) < 3:
                raise Exception("Binding {} doesn't have all the fields".format(binding))
            body['depcfg']['buckets'].append(
                {"alias": bind_map[0], "bucket_name": bind_map[1], "access": bind_map[2]})
        self.rest.create_function(body['appname'], body)
        log.info("Saved pre-upgrade function: {}".format(body['appname']))
        return body

    def _deploy_pre_upgrade_handlers(self):
        """Deploy handlers on the old version before upgrade."""
        self.restServer = self.get_nodes_from_services_map(service_type="eventing")
        self.rest = RestConnection(self.restServer)
        log.info("Deploying pre-upgrade handlers on initial version")
        self._create_pre_upgrade_handler("bucket_op", "handler_code/delete_doc_bucket_op.js")
        self._create_pre_upgrade_handler("timers", "handler_code/bucket_op_with_timers_upgrade.js",
            bucket_bindings=["dst_bucket.{0}.rw".format(self.dst_bucket_name1)])
        self._create_pre_upgrade_handler("during_upgrade_handler", "handler_code/delete_doc_bucket_op.js",
            src_bucket=self.during_upgrade_src_bucket_name,
            bucket_bindings=["dst_bucket.{0}.rw".format(self.during_upgrade_dst_bucket_name)])
        self.sleep(20)
        self.deploy_handler_by_name("timers")
        self.deploy_handler_by_name("during_upgrade_handler")
        self.all_handler_names.extend(["bucket_op", "timers", "during_upgrade_handler"])

    def _install_travel_sample(self):
        log.info("Loading travel-sample bucket on pre-upgrade cluster")
        rest = RestConnection(self.master)
        rest.set_internalSetting("magmaMinMemoryQuota", 100)
        status = rest.load_sample("travel-sample")
        log.info("travel-sample install request status: {0}".format(status))
        self.assertTrue(self._wait_for_travel_sample(rest), "travel-sample did not finish loading on pre-upgrade cluster.")

    def _load_travel_sample_post_upgrade(self):
        """Load travel-sample on the upgraded cluster via the sample loader.

        Re-lowers magmaMinMemoryQuota (the upgrade resets it) so the loader's
        bucket clears magma's 1024MB minimum; the bucket must not be pre-created.
        """
        log.info("Lowering magmaMinMemoryQuota to 100MB on upgraded cluster")
        rest = RestConnection(self.master)
        rest.set_internalSetting("magmaMinMemoryQuota", 100)
        log.info("Running sample loader to load travel-sample")
        rest.load_sample("travel-sample")
        self.assertTrue(self._wait_for_travel_sample(rest), "travel-sample did not finish loading post-upgrade.")

    def _wait_for_travel_sample(self, rest, timeout=300):
        """Poll until travel-sample exists with a stable item count.
        Returns True on success, False on timeout."""
        bucket_api = '{0}pools/default/buckets/travel-sample'.format(rest.baseUrl)
        end_time = time.time() + timeout
        previous_count = -1
        stable_polls = 0
        while time.time() < end_time:
            self.sleep(10)
            try:
                status, content, _ = rest._http_request(bucket_api, method='GET')
                if not status:
                    continue  # bucket not created yet
                current_count = int(json.loads(content)["basicStats"]["itemCount"])
                log.info("travel-sample item count: {0}".format(current_count))
                if current_count > 0 and current_count == previous_count:
                    stable_polls += 1
                    if stable_polls >= 2:
                        log.info("travel-sample loading complete with {0} items".format(current_count))
                        return True
                else:
                    stable_polls = 0
                previous_count = current_count
            except (json.JSONDecodeError, ValueError, KeyError, TypeError):
                pass  # transient/incomplete response while bucket is still initializing

        log.error("travel-sample bucket did not appear/stabilize within {0}s".format(timeout))
        return False

    def _enable_tls_if_configured(self):
        """Enable N2N encryption and TLS strict mode if configured."""
        if self.enable_n2n_encryption_and_tls:
            ntonencryptionBase().setup_nton_cluster([self.master], clusterEncryptionLevel="strict")
            CbServer.use_https = True
            # Re-establish REST connection to eventing node over TLS
            self.restServer = self.get_nodes_from_services_map(service_type="eventing")
            self.rest = RestConnection(self.restServer)
            # Bounce the timers handler to pick up TLS config
            self.wait_for_handler_state("timers", "deployed")
            self.pause_handler_by_name("timers")
            self.resume_handler_by_name("timers")

    def _load_and_deploy_scoped_handler(self, name, appcode, doc_count):
        """Load <src>.<scope>.<name>, deploy function <name> on it, verify <dst>.<scope>.<name>."""
        src_ns = self._ns(self.src_bucket_name, name)
        dst_ns = self._ns(self.dst_bucket_name, name)
        self.load_data_to_collection(doc_count, src_ns)
        self.create_function_with_collection(
            name, appcode, src_namespace=src_ns,
            meta_namespace=self._ns(self.metadata_bucket_name, name),
            collection_bindings=["dst_bucket.{0}.rw".format(dst_ns)])
        self.deploy_handler_by_name(name)
        self._verify_doc_count(dst_ns, doc_count)

    def _verify_pre_upgrade_handlers_survived(self):
        """Verify pre-upgrade handlers survived the upgrade and data is intact."""
        self.wait_for_handler_state("bucket_op", "undeployed")
        self.wait_for_handler_state("timers", "deployed")
        self.deploy_handler_by_name("bucket_op")
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), self.docs_per_day * 2016)
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name1), self.docs_per_day * 2016)

    def _create_event_scope_collections(self):
        collections_rest = CollectionsRest(self.master)
        collections_rest.create_scope(self.src_bucket_name, self.event_scope_name)
        collections_rest.create_collection(self.src_bucket_name, self.event_scope_name, self.src_collection_name)
        collections_rest.create_collection(self.src_bucket_name, self.event_scope_name, self.sbm_collection_name)
        collections_rest.create_scope(self.dst_bucket_name, self.event_scope_name)
        for collection_name in (self.on_deploy_collection_name, self.curl_collection_name,
                                self.analytics_collection_name, self.fts_collection_name):
            collections_rest.create_collection(self.dst_bucket_name, self.event_scope_name, collection_name)
        collections_rest.create_scope(self.n1ql_bucket_name, self.event_scope_name)
        collections_rest.create_collection(self.n1ql_bucket_name, self.event_scope_name, self.n1ql_collection_name)

    def _setup_fts_index(self):
        """Create the FTS index on travel-sample and wait for it to ingest.

        Uses FTSCallable (matching the eventing FTS suite) so the index is the
        default index the fts_query handler queries by its bare name.
        """
        self.fts_index = self.fts_callable.create_default_index(
            index_name=self.fts_index_name,
            bucket_name="travel-sample",
            plan_params={"indexPartitions": 1, "numReplicas": 0})
        self.fts_callable.wait_for_indexing_complete(
            item_count=self.fts_doc_count, idx=self.fts_index)
        self.sleep(30, "Waiting for FTS indexing to complete")

    def _setup_analytics(self):
        """Create the analytics dataverse/collection, connect the link, and wait
        for ingestion. Statements are retried since CBAS can be unstable post-upgrade."""
        log.info("Setting up analytics for upgrade test")
        cbas_node = self.get_nodes_from_services_map(service_type="cbas")
        cbas_rest = RestConnection(cbas_node)
        # Helper: execute a CBAS statement with retries
        def _cbas_exec_with_retry(statement, retries=3, delay=30):
            for attempt in range(1, retries + 1):
                try:
                    return cbas_rest.execute_statement_on_cbas(statement, None)
                except Exception as e:
                    if attempt < retries:
                        log.warning("CBAS statement attempt {0}/{1} failed: {2}. "
                                    "Retrying after {3}s...".format(attempt, retries, e, delay))
                        self.sleep(delay, "Waiting for CBAS to stabilise before retry")
                    else:
                        raise
        _cbas_exec_with_retry("CREATE DATAVERSE `travel-sample`.`inventory`")
        _cbas_exec_with_retry(
            "CREATE ANALYTICS COLLECTION `travel-sample`.`inventory`.`airline` "
            "ON `travel-sample`.`inventory`.`airline`")
        _cbas_exec_with_retry("CONNECT LINK Local")
        # Poll until analytics ingests data
        count = 0
        poll_count = 0
        while count == 0 and poll_count < 20:
            self.sleep(15, "Waiting for analytics to ingest travel-sample data")
            try:
                result = cbas_rest.execute_statement_on_cbas(
                    "SELECT COUNT(*) AS cnt FROM `travel-sample`.`inventory`.`airline`", None)
                if isinstance(result, bytes):
                    result = result.decode("utf-8")
                parsed = json.loads(result)
                count = parsed["results"][0]["cnt"]
            except Exception as e:
                log.warning("Analytics count poll failed: {0}".format(e))
            poll_count += 1
        log.info("Analytics airline collection has {} docs".format(count))
        if count == 0:
            self.fail("Analytics airline collection has 0 docs — ingestion failed")

    def _deploy_post_upgrade_handlers(self, include_fts_analytics=True, include_n1ql=True):
        """Deploy post-upgrade (collection-scoped) handlers; pass
        include_fts_analytics=False to skip the travel-sample-dependent ones and
        include_n1ql=False on clusters without a query service."""
        self.add_built_in_server_user()
        self.restServer = self.get_nodes_from_services_map(service_type="eventing")
        self.rest = RestConnection(self.restServer)
        meta_ns = "{0}._default._default".format(self.metadata_bucket_name)
        src_ns = self._ns(self.src_bucket_name, self.src_collection_name)
        sbm_ns = self._ns(self.src_bucket_name, self.sbm_collection_name)
        # Core handlers: sbm, curl, n1ql, on_deploy
        self.create_function_with_collection(
            "sbm", "handler_code/ABO/insert_sbm.js",
            src_namespace=sbm_ns, meta_namespace=meta_ns,
            collection_bindings=["src_bucket.{0}.rw".format(sbm_ns)])
        self.create_function_with_collection(
            "curl", "handler_code/ABO/curl_get_postman.js",
            src_namespace=src_ns, meta_namespace=meta_ns,
            collection_bindings=["dst_bucket.{0}.rw".format(
                self._ns(self.dst_bucket_name, self.curl_collection_name))],
            is_curl=True)
        if include_n1ql:
            self.create_function_with_collection(
                "n1ql", "handler_code/collections/n1ql_insert_update.js",
                src_namespace=src_ns, meta_namespace=meta_ns)
        self.create_function_with_collection(
            "on_deploy", "handler_code/ondeploy_basic_bucket_op.js",
            src_namespace=src_ns, meta_namespace=meta_ns,
            collection_bindings=["dst_bucket.{0}.rw".format(
                self._ns(self.dst_bucket_name, self.on_deploy_collection_name))])
        post_upgrade_handlers = ["sbm", "curl"] + (["n1ql"] if include_n1ql else []) + ["on_deploy"]
        # Optional: analytics and FTS handlers (require travel-sample)
        if include_fts_analytics:
            self.create_function_with_collection(
                "analytics", "handler_code/analytics/analytics_basic_select.js",
                src_namespace=src_ns, meta_namespace=meta_ns,
                collection_bindings=["dst_bucket.{0}.rw".format(
                    self._ns(self.dst_bucket_name, self.analytics_collection_name))])
            self.create_function_with_collection(
                "fts_query", "handler_code/fts_query_support/match_query.js",
                src_namespace=src_ns, meta_namespace=meta_ns,
                collection_bindings=["dst_bucket.{0}.rw".format(
                    self._ns(self.dst_bucket_name, self.fts_collection_name))])
            post_upgrade_handlers.extend(["analytics", "fts_query"])
        # Deploy all handlers
        for handler in post_upgrade_handlers:
            self.deploy_handler_by_name(handler)
        self.all_handler_names.extend(post_upgrade_handlers)

    ###########################################################################
    # Encryption at Rest
    ###########################################################################

    def _create_log_encryption_secret(self):
        params = EncryptionUtil.create_secret_params(
            name=EncryptionUtil.generate_random_name("UpgradeLogSecret"),
            usage=["log-encryption"],
        )
        status, response = self.rest.create_secret(params)
        if not status:
            self.fail("Failed to create log-encryption secret: {}".format(response))
        secret_id = json.loads(response).get("id")
        if secret_id is None:
            self.fail("Log-encryption secret created but no id returned: {}".format(response))
        log.info("Created log-encryption secret with id: {}".format(secret_id))
        self.created_secret_ids.append(secret_id)
        return secret_id

    def _set_log_encryption_method(self, method, key_id=None):
        params = {"log.encryptionMethod": method}
        if method == "encryptionKey":
            if key_id is None:
                raise Exception("encryptionKey method requires a key_id")
            params["log.encryptionKeyId"] = key_id
        status, response = self.rest.configure_encryption_at_rest(params)
        if not status:
            self.fail("Failed to set log encryption to {}: {}".format(method, response))
        self._log_encryption_enabled = (method != "disabled")
        log.info("Configured log encryption: method={} key_id={}".format(method, key_id))

    def _get_eventing_log_dir(self):
        eventing_log_root = "/opt/couchbase/var/lib/couchbase/data/@eventing"
        if self.global_function_scope:
            return eventing_log_root
        bucket_uuid = "b_" + self.rest.fetch_bucket_uuid(self.src_bucket_name)
        manifest = self.rest.get_bucket_manifest(self.src_bucket_name)
        scope_id = None
        for scope in manifest["scopes"]:
            if scope["name"] == "_default":
                scope_id = "s_" + scope["uid"]
                break
        if scope_id is None:
            raise Exception("_default scope not found in bucket {}".format(self.src_bucket_name))
        return "{}/{}/{}".format(eventing_log_root, bucket_uuid, scope_id)

    def _verify_log_encrypted_on_node(self, node):
        ear_helper = EncryptionAtRestHelper(log)
        log_dir = self._get_eventing_log_dir()
        shell = RemoteMachineShellConnection(node)
        cmd = "ls -1t {}/*.log* 2>/dev/null | head -1".format(log_dir)
        output, _ = shell.execute_command(cmd)
        shell.disconnect()
        log_files = [p.strip() for p in output if p.strip()]
        if not log_files:
            log.warning("No log files found in {} on {}".format(log_dir, node.ip))
            return
        latest_log = log_files[0]
        is_encrypted, details = ear_helper.verify_file_encryption_magic_bytes(node, latest_log)
        self.assertTrue(is_encrypted,
                        "Active log file {} is not encrypted post-upgrade. Details: {}".format(
                            latest_log, details))
        log.info("Verified active log {} is encrypted on {}".format(latest_log, node.ip))

    def _verify_encryption_at_rest_post_upgrade(self):
        """If is_encryption=True, enable eventing log encryption on the fully
        upgraded cluster and verify the active log is encrypted."""
        if not getattr(self, 'is_encryption', False):
            return
        log.info("Verifying Encryption at Rest functionality post-upgrade")
        key_id = self._create_log_encryption_secret()
        self._set_log_encryption_method("encryptionKey", key_id=key_id)
        eventing_node = self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=False)
        self._verify_log_encrypted_on_node(eventing_node)

    ###########################################################################
    # clientAuth CRL
    ###########################################################################

    def _setup_clientauth_crl_on_node(self, eventing_node):
        """clientAuth CRL: deploy a CA-signed node cert, enable clientCertAuth, revoke client 'a'."""
        self.crl.trust_ca_on_cluster(self.crl.ca_cert, server=eventing_node)
        self.crl.deploy_node_cert(eventing_node)
        self._crl_clients, self._crl_ca_path = self.crl.setup_clientauth_crl(mode=self.clientauth_crl_mode)

    def _assert_clientauth_crl_gating(self, eventing_node):
        """clientAuth CRL: revoked cert rejected, valid cert accepted."""
        revoked, valid = self._crl_clients['a'], self._crl_clients['b']
        self.assertFalse(
            self.crl.probe_eventing_ssl(eventing_node, revoked['cert_path'], revoked['key_path'], self._crl_ca_path),
            "Revoked clientAuth cert was NOT rejected on {0}".format(eventing_node.ip))
        self.assertTrue(
            self.crl.probe_eventing_ssl(eventing_node, valid['cert_path'], valid['key_path'], self._crl_ca_path),
            "Valid clientAuth cert was unexpectedly rejected on {0}".format(eventing_node.ip))

    def _verify_clientauth_crl_post_upgrade(self):
        """clientAuth CRL: set up and gate on the current eventing node, once the
        cluster is fully on upgrade_version. self.crl is constructed here, not in
        setUp(), against the post-upgrade self.master """
        if not getattr(self, 'clientauth_crl', False):
            return
        self.crl = EventingCRLCallable(self.master, self.servers, log=log,
                                       eventing_ssl_port=self.clientauth_crl_eventing_ssl_port)
        eventing_node = self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=False)
        self._setup_clientauth_crl_on_node(eventing_node)
        self._assert_clientauth_crl_gating(eventing_node)

    def _verify_n2n_crl_revoke_post_upgrade(self):
        if not getattr(self, 'n2n_crl_revoke', False):
            return
        if getattr(self, 'crl', None) is None:
            self.crl = EventingCRLCallable(self.master, self.servers, log=log,
                                           eventing_ssl_port=self.input.param('eventing_ssl_port', 18096))
        self.crl.enable_n2n_encryption()  # no-op if already strict (enable_n2n_encryption_and_tls)
        eventing_node = self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=False)
        self.crl.trust_ca_on_cluster(self.crl.ca_cert, server=eventing_node)
        target = next(n for n in self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True)
                      if n.ip not in (eventing_node.ip, self.master.ip))
        # dedicated keyspaces + function -- no other handler sees these mutations
        src_ns = self._ns(self.src_bucket_name, "n2n_crl_src", scope="_default")
        dst_ns = self._ns(self.dst_bucket_name, "n2n_crl_dst", scope="_default")
        collections_rest = CollectionsRest(self.master)
        collections_rest.create_collection(self.src_bucket_name, "_default", "n2n_crl_src")
        collections_rest.create_collection(self.dst_bucket_name, "_default", "n2n_crl_dst")
        self.rest = RestConnection(eventing_node)
        self.create_function_with_collection(
            "n2n_crl", "handler_code/delete_doc_bucket_op.js", src_namespace=src_ns,
            meta_namespace="{0}._default._default".format(self.metadata_bucket_name),
            collection_bindings=["dst_bucket.{0}.rw".format(dst_ns)])
        self.deploy_handler_by_name("n2n_crl")

        self.crl.revoke_node_certs([target])
        self.crl.set_nodetonode_crl_mode("Require")
        self.crl.wait_for_crl_poll_interval(self.crl.n2n_crl_filename)
        self.crl.restart_eventing_producer_and_wait(self, "n2n_crl", tolerate_failure=True)
        self.load_data_to_collection(self.n2n_crl_docs, src_ns)
        dst_count = self.crl.wait_for_collection_count_stable(self, dst_ns)
        self.assertTrue(0 < dst_count < self.n2n_crl_docs,
                        "Expected 0 < {0} count < {1} with KV node {2} revoked, got {3}".format(
                            dst_ns, self.n2n_crl_docs, target.ip, dst_count))

        self.crl.unrevoke_n2n()
        self.crl.restart_eventing_producer_and_wait(self, "n2n_crl")
        self._verify_doc_count(dst_ns, self.n2n_crl_docs)
        self.undeploy_function_by_name("n2n_crl")
        self.rest.delete_single_function("n2n_crl", self.function_scope)

    def _run_full_mutation_cycle(self, include_fts_analytics=True, include_n1ql=True):
        """Load data, verify all handlers processed, delete data, verify cleanup."""
        doc_count = self.docs_per_day * 2016
        sbm_ns = self._ns(self.src_bucket_name, self.sbm_collection_name)
        src_ns = self._ns(self.src_bucket_name, self.src_collection_name)
        n1ql_ns = self._ns(self.n1ql_bucket_name, self.n1ql_collection_name)
        # Load data into collection sources
        self.load_data_to_collection(doc_count, namespace=sbm_ns)
        self.load_data_to_collection(doc_count, namespace=src_ns)
        # Verify existing handlers
        self._verify_doc_count(self._ns(self.dst_bucket_name, self.curl_collection_name), doc_count)
        if include_n1ql:
            self._verify_doc_count(n1ql_ns, doc_count)
        self._verify_doc_count(sbm_ns, doc_count * 2)
        # Verify FTS/analytics handlers if deployed
        if include_fts_analytics:
            self._verify_doc_count(self._ns(self.dst_bucket_name, self.analytics_collection_name), doc_count)
            self._verify_doc_count(self._ns(self.dst_bucket_name, self.fts_collection_name), doc_count)
        # Delete data from all sources
        self.load_data_to_collection(doc_count, namespace=sbm_ns, is_delete=True)
        self.load_data_to_collection(doc_count, namespace=src_ns, is_delete=True)
        self.load(self.gens_load, buckets=self.src_bucket, flag=self.item_flag, verify_data=False, batch_size=self.batch_size, op_type='delete')
        rest = RestConnection(self.master)
        dst_cleanup = rest.get_bucket_by_name(self.dst_bucket_name) + \
                      rest.get_bucket_by_name(self.dst_bucket_name1)
        if not dst_cleanup:
            log.warning("dst_cleanup is empty — skipping destination bucket delete")
        else:
            self.load(self.gens_load, buckets=dst_cleanup, verify_data=False, batch_size=self.batch_size, op_type='delete')
        # Verify all destinations are empty
        self._verify_doc_count(self._ns(self.dst_bucket_name, self.curl_collection_name), 0)
        if include_n1ql:
            self._verify_doc_count(n1ql_ns, 0)
        self._verify_doc_count(sbm_ns, doc_count)
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), 0)
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name1), 0)
        if include_fts_analytics:
            self._verify_doc_count(self._ns(self.dst_bucket_name, self.analytics_collection_name), 0)
            self._verify_doc_count(self._ns(self.dst_bucket_name, self.fts_collection_name), 0)

    def _pause_all_handlers(self):
        for name in self.all_handler_names:
            self.pause_handler_by_name(name)

    def _resume_all_handlers(self):
        for name in self.all_handler_names:
            self.resume_handler_by_name(name)

    def _run_pause_resume_cycle(self, include_fts_analytics=True, include_n1ql=True):
        """Pause all handlers, load data while paused, resume, verify processing."""
        doc_count = self.docs_per_day * 2016
        sbm_ns = self._ns(self.src_bucket_name, self.sbm_collection_name)
        src_ns = self._ns(self.src_bucket_name, self.src_collection_name)
        self._pause_all_handlers()
        # Load data while handlers are paused
        self.load_data_to_collection(doc_count, namespace=sbm_ns)
        self.load_data_to_collection(doc_count, namespace=src_ns)
        self.load_data_to_collection(doc_count, namespace="{0}._default._default".format(self.src_bucket_name))
        # Resume all handlers
        self._resume_all_handlers()
        # Verify handlers processed the mutations after resume
        self._verify_doc_count(self._ns(self.dst_bucket_name, self.curl_collection_name), doc_count)
        if include_n1ql:
            self._verify_doc_count(self._ns(self.n1ql_bucket_name, self.n1ql_collection_name), doc_count)
        self._verify_doc_count(sbm_ns, doc_count * 3)
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name), doc_count)
        if include_fts_analytics:
            self._verify_doc_count(self._ns(self.dst_bucket_name, self.analytics_collection_name), doc_count)
            self._verify_doc_count(self._ns(self.dst_bucket_name, self.fts_collection_name), doc_count)
        self.sleep(300)  # wait for timers to fire
        self._verify_doc_count("{0}._default._default".format(self.dst_bucket_name1), doc_count)

    def _verify_jwt_auth(self):
        """Verify eventing handler lifecycle operations work with JWT authentication."""
        log.info("Verifying JWT authentication for eventing operations")
        jwt_utils = JWTUtils(log=log)
        private_key, public_key = jwt_utils.generate_key_pair("ES256", key_size=2048)
        # Create group with eventing permissions
        status, content = self.rest.add_group_role(
            group_name="jwt_upgrade_group",
            description="Group for upgrade JWT test",
            roles="admin"
        )
        if not status:
            self.fail("Failed to create JWT group: {}".format(content))
        # Create external user
        import urllib.parse
        payload = urllib.parse.urlencode({
            "name": "jwt_upgrade_user",
            "groups": "jwt_upgrade_group"
        })
        self.rest.add_external_user("jwt_upgrade_user", payload)
        # Configure JWT on cluster
        jwt_config = jwt_utils.get_jwt_config(
            issuer_name="upgrade-test-issuer",
            algorithm="ES256",
            pub_key=public_key,
            token_audience=["cb-cluster"],
            token_group_matching_rule=["^.jwt_upgrade_user$ jwt_upgrade_group"],
            jit_provisioning=False
        )
        status, content, _ = self.rest.create_jwt_with_config(jwt_config)
        if not status:
            self.fail("Failed to configure JWT: {}".format(content))
        # Generate JWT token
        jwt_token = jwt_utils.create_token(
            issuer_name="upgrade-test-issuer",
            user_name="jwt_upgrade_user",
            algorithm="ES256",
            private_key=private_key,
            token_audience=["cb-cluster"],
            user_groups=["jwt_upgrade_group"],
            ttl=3600
        )
        # Test handler lifecycle with JWT: create, deploy, pause, resume, undeploy, delete
        body = self.create_function_with_collection(
            "jwt_test", "handler_code/no_op.js",
            src_namespace=self._ns(self.src_bucket_name, self.src_collection_name),
            meta_namespace="{0}._default._default".format(self.metadata_bucket_name),
            collection_bindings=["dst_bucket.{0}.rw".format(
                self._ns(self.dst_bucket_name, self.on_deploy_collection_name))])
        self.deploy_function(body, jwt_token=jwt_token)
        self.pause_function(body, jwt_token=jwt_token)
        self.resume_function(body, jwt_token=jwt_token)
        self.undeploy_function(body, jwt_token=jwt_token)
        self.delete_function(body, jwt_token=jwt_token)
        log.info("JWT authentication verification passed")

    def _verify_rbac(self):
        """Verify eventing_manage_functions role works after upgrade."""
        payload = ("name=john&roles=data_reader[{0}],data_writer[{0}],"
                   "data_writer[{1}],data_dcp_reader[{2}],"
                   "eventing_manage_functions[{2}:_default]&password=asdasd").format(
            self.metadata_bucket_name, self.dst_bucket_name, self.src_bucket_name)
        self.rest.add_set_builtin_user(user_id="john", payload=payload)
        self._create_pre_upgrade_handler("test", "handler_code/no_op.js")
        self.deploy_handler_by_name("test")
        self.pause_handler_by_name("test")
        self.resume_handler_by_name("test")
        self.undeploy_function_by_name("test")
        self.rest.delete_single_function("test", self.function_scope)

    ###########################################################################
    # Private helpers — offline upgrade only
    ###########################################################################

    def _form_cluster_low_quota(self, servers, services):
        set_services = self.initial_services(services)
        if 4.5 > float(self.initial_version[:3]):
            self.gsi_type = "forestdb"
        self.quota = self._initialize_nodes(self.cluster, [servers[0]],
                                            self.disabled_consistent_view,
                                            self.rebalanceIndexWaitingDisabled,
                                            self.rebalanceIndexPausingDisabled,
                                            self.maxParallelIndexers,
                                            self.maxParallelReplicaIndexers, self.port,
                                            services=[set_services[0]])
        if 5.0 <= float(self.initial_version[:3]):
            self.add_built_in_server_user()
        self.sleep(7, "wait to make sure node is ready")
        self._set_memory_quotas()
        for i in range(1, len(set_services)):
            self.cluster.rebalance([servers[0]], [servers[i]], [],
                                   use_hostnames=self.use_hostnames,
                                   services=[set_services[i]])
            self.sleep(10)

    def _install_and_setup_cluster(self):
        self._install(self.servers[:self.nodes_init])
        self._form_cluster_low_quota(self.servers[:self.nodes_init], "kv,index,n1ql-kv,eventing-kv,fts,cbas")
        self._install_travel_sample()
        self._capture_pre_upgrade_node_services()

    def _capture_pre_upgrade_node_services(self):
        """Snapshot each node's service assignment before upgrade, so
        _verify_cluster_services_after_upgrade can check the actual topology
        survived instead of comparing against a hardcoded service list."""
        rest = RestConnection(self.master)
        self.pre_upgrade_node_services = {
            node.ip: set(getattr(node, 'services', []) or [])
            for node in rest.get_nodes()
        }
        log.info("Captured pre-upgrade node services: {0}".format(
            {ip: sorted(s) for ip, s in self.pre_upgrade_node_services.items()}))

    def _perform_offline_upgrade(self):
        upgrade_threads = self._async_update(self.upgrade_version, self.servers[:self.nodes_init])
        for upgrade_thread in upgrade_threads:
            upgrade_thread.join()
        self.sleep(120)
        success_upgrade = True
        while not self.queue.empty():
            success_upgrade &= self.queue.get()
        if not success_upgrade:
            self.fail("Offline upgrade failed!")

    def _verify_cluster_services_after_upgrade(self):
        """
        Verify every node retained the exact service assignment it had before
        upgrade (against the snapshot from _capture_pre_upgrade_node_services).
        Offline upgrade can drop node service assignments (esp. index/n1ql on
        master); fail fast here instead of hours of silent N1QL/FTS failures.
        """
        rest = RestConnection(self.master)
        nodes = rest.get_nodes()
        log.info("=== Post-upgrade service verification ===")
        post_upgrade_node_services = {}
        for node in nodes:
            node_services = set(getattr(node, 'services', []) or [])
            log.info("Node {0}: services = {1}".format(
                getattr(node, 'hostname', 'unknown'), sorted(node_services)))
            post_upgrade_node_services[node.ip] = node_services
        mismatches = {}
        for ip, pre_services in self.pre_upgrade_node_services.items():
            missing = pre_services - post_upgrade_node_services.get(ip, set())
            if missing:
                mismatches[ip] = sorted(missing)
        if mismatches:
            self.fail("Node service assignments lost after offline upgrade: {0} "
                      "(pre-upgrade: {1}, post-upgrade: {2})".format(
                mismatches,
                {ip: sorted(s) for ip, s in self.pre_upgrade_node_services.items()},
                {ip: sorted(s) for ip, s in post_upgrade_node_services.items()}))
        log.info("All pre-upgrade node service assignments preserved after upgrade: {0}".format(
            {ip: sorted(s) for ip, s in post_upgrade_node_services.items()}))

    ###########################################################################
    # Private helpers — online upgrade only
    ###########################################################################

    def _install_and_setup_online_cluster(self, install_spares=True,
                                          services="kv,index,n1ql-kv,eventing-kv,fts,cbas"):
        """Install old version on first N nodes, new version on next N spare nodes, form cluster.
        install_spares=False skips the spare nodes (in-place upgrade on the original nodes).
        services: per-node service string ("-" separates nodes)."""
        self._install(self.servers[:self.nodes_init])
        if install_spares:
            self.initial_version = self.upgrade_version
            self._install(self.servers[self.nodes_init:self.num_servers])
        self._form_cluster_low_quota(self.servers[:self.nodes_init], services)

    def _eventing_background_load_loop(self, duration_secs=900, sleep_secs=30):
        bucket = self.during_upgrade_src_bucket[0]
        end_time = time.time() + duration_secs
        iteration = 0
        while time.time() < end_time:
            gens_load = self.generate_docs((iteration + 1) * self.docs_per_day,
                                           start=iteration * self.docs_per_day)
            try:
                task = self.cluster.async_load_gen_docs(
                    self.master, bucket.name, gens_load, bucket.kvs[1], 'create',
                    compression=self.sdk_compression)
                task.result()
                self.during_upgrade_total_docs += self.docs_per_day * 2016
                iteration += 1
                log.info("During-upgrade load: iteration {0} complete, {1} total docs "
                         "loaded into {2} so far".format(iteration, self.during_upgrade_total_docs, bucket.name))
            except Exception as e:
                log.warning("During-upgrade load: iteration {0} failed, will retry "
                           "same batch next pass: {1}".format(iteration + 1, e))
            if time.time() < end_time:
                self.sleep(sleep_secs)

    def _start_eventing_background_load(self):
        """Load docs so that there are mutations to process for the eventing service while upgrade is in progress."""
        self.during_upgrade_total_docs = 0
        thread = Thread(target=self._eventing_background_load_loop,
                        name="during_upgrade_load_loop")
        thread.start()
        return thread

    def _finish_eventing_background_load(self, thread):
        """verify doc count right after upgarde finishes."""
        thread.join()
        src_count = self.get_item_count(self.master, self.during_upgrade_src_bucket_name)
        log.info("Background load loop into during_upgrade_src_bucket completed: "
                 "{0} docs counted by loader, {1} docs actually in source".format(
                     self.during_upgrade_total_docs, src_count))
        self._verify_doc_count(
            "{0}._default._default".format(self.during_upgrade_dst_bucket_name),
            src_count, expected_duplicate=True)

    def _perform_online_upgrade_regular_rebalance(self):
        """Rebalance in new-version nodes while removing old-version nodes, then update master."""
        load_thread = self._start_eventing_background_load()
        self.online_upgrade(services=["kv,index,n1ql", "kv,eventing", "kv,fts,cbas"])
        self._finish_eventing_background_load(load_thread)
        self._refresh_after_online_upgrade()

    def _perform_online_upgrade_swap_rebalance(self):
        """Swap rebalance nodes one at a time to new version, then update master."""
        load_thread = self._start_eventing_background_load()
        self.online_upgrade_swap_rebalance(services=["kv,index,n1ql", "kv,eventing", "kv,fts,cbas"])
        self._finish_eventing_background_load(load_thread)
        self._refresh_after_online_upgrade()

    def _perform_online_upgrade_with_failover(self, recovery_type="out"):
        """Failover the eventing node during upgrade, then recover or rebalance out."""
        load_thread = self._start_eventing_background_load()
        # services = spare-node services for recovery_type "out" only; delta/full upgrade in place and keep their original services.
        self.online_upgrade_with_failover(
            services=["kv,index,n1ql", "kv,eventing", "kv,fts,cbas"],
            recovery_type=recovery_type)
        self._finish_eventing_background_load(load_thread)
        self._refresh_after_online_upgrade()

    def online_upgrade(self, services=None):
        """Rebalance in new-version nodes and out old-version nodes in one step, then find new master."""
        servers_in = self.servers[self.nodes_init:self.num_servers]
        servers_out = self.servers[:self.nodes_init]
        self.cluster.rebalance(self.servers[:self.nodes_init], servers_in, servers_out, services=services,
                               sleep_before_rebalance=self.rebalance_settle_time)
        self._switch_master(servers_in[0])
        self.sleep(300)
        self.log.info("Rebalance in all {0} nodes".format(self.input.param("upgrade_version", "")))
        self.log.info("Rebalanced out all old version nodes")
        status, content = ClusterOperationHelper.find_orchestrator(servers_in[0])
        self.assertTrue(status, msg="Unable to find orchestrator: {0}:{1}".format(status, content))
        for new_server in servers_in:
            if content.find(new_server.ip) >= 0:
                self._switch_master(new_server)
                self.log.info("%s node %s becomes the master"
                              % (self.input.param("upgrade_version", ""), new_server.ip))
                self.master = new_server
                break
        self._rebalance_after_full_upgrade(servers_in, "Regular rebalance upgrade")

    def online_upgrade_swap_rebalance(self, services=None):
        """Replace nodes one at a time via swap rebalance, swapping the master last."""
        servers_in = self.servers[self.nodes_init:self.num_servers]
        self.sleep(self.sleep_time)
        status, content = ClusterOperationHelper.find_orchestrator(self.master)
        self.assertTrue(status, msg="Unable to find orchestrator: {0}:{1}".format(status, content))
        # Track which nodes are currently in the cluster.
        active_nodes = list(self.servers[:self.nodes_init])
        # Swap non-master nodes first (index 1, 2 → eventing, fts/cbas).
        i = 1
        for server_in, service_in in zip(servers_in[1:], services[1:]):
            log.info("Swap rebalance nodes : server_in: {0} service_in:{1} service_out:{2}".format(
                server_in, service_in, self.servers[i]))
            self.cluster.rebalance(active_nodes, [server_in], [self.servers[i]],
                                   services=[service_in],
                                   sleep_before_rebalance=self.rebalance_settle_time)
            # Update active list: remove old, add new
            active_nodes.remove(self.servers[i])
            active_nodes.append(server_in)
            self._wait_for_cluster_balanced_state(
                expected=True, context="Swap upgrade: {0} -> {1}".format(self.servers[i].ip, server_in.ip))
            i += 1
        # Switch master to a new-version node BEFORE swapping the old master out.
        self._switch_master(servers_in[1])
        # Swap the old master (servers[0]) last
        self.cluster.rebalance(active_nodes, [servers_in[0]], [self.servers[0]],
                               services=[services[0]],
                               sleep_before_rebalance=self.rebalance_settle_time)
        active_nodes.remove(self.servers[0])
        active_nodes.append(servers_in[0])
        self.sleep(60, "Settling after ejecting old master via swap rebalance")
        # Discover the actual orchestrator on the fully-upgraded cluster
        status, content = ClusterOperationHelper.find_orchestrator(servers_in[0])
        self.assertTrue(status, msg="Unable to find orchestrator after swap rebalance: {0}:{1}".format(
            status, content))
        for node in active_nodes:
            if content.find(node.ip) >= 0:
                self._switch_master(node)
                self.log.info("Swap rebalance complete — orchestrator is {0}".format(node.ip))
                break
        self._rebalance_after_full_upgrade(active_nodes, "Swap rebalance upgrade")

    def _get_otp_node(self, rest, server_ip):
        for node in rest.node_statuses():
            if node.ip == server_ip:
                return node.id
        return None

    def _wait_for_failover_complete(self, rest, server_ip, timeout=300):
        """Poll until server_ip reaches 'inactiveFailed'.
        Graceful failover is async (cluster.failover() returns before it
        finishes), so recovery must wait or set_recovery_type is rejected.
        """
        end = time.time() + timeout
        while time.time() < end:
            for node in rest.get_nodes(get_all_nodes=True):
                if node.ip == server_ip:
                    if node.clusterMembership == "inactiveFailed":
                        log.info("Node {0} is now inactiveFailed".format(server_ip))
                        return True
                    break
            self.sleep(10, "Waiting for {0} to reach inactiveFailed".format(server_ip))
        self.fail("Node {0} did not reach inactiveFailed within {1}s".format(server_ip, timeout))

    def _rebalance_eventing_retry(self, active_nodes, to_in, to_out, services=None, retries=4):
        """Rebalance, retrying the eventing 'deploying or resuming' guard.
        After add-back a function auto-resumes and ns_server rejects the eventing
        rebalance; the failed attempt rolls back and lets it settle, so retry.
        """
        for attempt in range(1, retries + 1):
            try:
                self.cluster.rebalance(active_nodes, to_in, to_out, services=services,
                                       sleep_before_rebalance=self.rebalance_settle_time if to_in else None)
                return
            except Exception as e:
                retryable = isinstance(e, RebalanceFailedException) or "deploying or resuming" in str(e)
                if retryable and attempt < retries:
                    self.sleep(60, "Eventing rebalance failed (likely an app still "
                                   "deploying/resuming); letting it settle and retrying "
                                   "(attempt {0}/{1})".format(attempt, retries))
                    continue
                raise

    def online_upgrade_with_failover(self, services=None, recovery_type="out"):
        """Upgrade the cluster using FAILOVER, per recovery_type:
          - out: swap the fts/cbas node mixed-version, fail the eventing node
            over, rebalance it out and rebalance in the new-version spare node;
            master is swapped last. Needs spare nodes (servers >= 2 * nodes_init).
          - delta/full: rolling in-place upgrade of the original nodes only (no
            spares), see online_upgrade_failover_in_place().
        """
        graceful = (self.failover_type == "graceful")
        self.assertIn(self.failover_type, ("hard", "graceful"),
                      "failover_type must be 'hard' or 'graceful', got {0}".format(self.failover_type))
        if recovery_type not in ("out", "delta", "full"):
            self.fail("recovery_type must be 'out', 'delta' or 'full', got {0}".format(recovery_type))

        self.sleep(self.sleep_time)
        status, content = ClusterOperationHelper.find_orchestrator(self.master)
        self.assertTrue(status, msg="Unable to find orchestrator: {0}:{1}".format(status, content))

        if recovery_type in ("delta", "full"):
            self.online_upgrade_failover_in_place(recovery_type=recovery_type, graceful=graceful)
            return

        servers_in = self.servers[self.nodes_init:self.num_servers]
        old_master, old_eventing, old_ftscbas = (self.servers[0], self.servers[1], self.servers[2])
        new_master, new_eventing, new_ftscbas = (servers_in[0], servers_in[1], servers_in[2])
        svc_master, svc_eventing, svc_ftscbas = (services[0], services[1], services[2])

        active_nodes = list(self.servers[:self.nodes_init])

        # --- Step 1: swap fts/cbas node so the cluster becomes mixed-version ---
        log.info("Failover upgrade: swap rebalance fts/cbas {0} -> {1}".format(
            old_ftscbas.ip, new_ftscbas.ip))
        self.cluster.rebalance(active_nodes, [new_ftscbas], [old_ftscbas], services=[svc_ftscbas],
                               sleep_before_rebalance=self.rebalance_settle_time)
        active_nodes.remove(old_ftscbas)
        active_nodes.append(new_ftscbas)
        self._wait_for_cluster_balanced_state(
            expected=True, context="Failover upgrade: fts/cbas swapped")

        # --- Step 2: failover the eventing node ---
        log.info("Failover upgrade: {0} failover of eventing node {1}".format(
            self.failover_type, old_eventing.ip))
        self.cluster.failover(active_nodes, failover_nodes=[old_eventing], graceful=graceful)
        rest = RestConnection(self.master)
        if graceful:
            # Graceful failover runs as an async rebalance; cluster.failover()
            # returns once the request is accepted, not once it completes. Wait
            # for the rebalance to finish before attempting recovery.
            rest.monitorRebalance()
        # Confirm the node is actually failed over before recovery / rebalance-out.
        self._wait_for_failover_complete(rest, old_eventing.ip)
        self.sleep(30, "Settling after failover of eventing node")

        # --- Step 3: rebalance the failed node out, new-version eventing node in ---
        log.info("Failover upgrade: rebalance out failed eventing node {0}".format(old_eventing.ip))
        self._rebalance_eventing_retry(active_nodes, [], [old_eventing])
        active_nodes.remove(old_eventing)
        self._wait_for_cluster_balanced_state(
            expected=True, context="Failover upgrade: failed eventing node rebalanced out")
        log.info("Failover upgrade: rebalance in new-version eventing node {0}".format(new_eventing.ip))
        self._rebalance_eventing_retry(active_nodes, [new_eventing], [], services=[svc_eventing])
        active_nodes.append(new_eventing)
        self._wait_for_cluster_balanced_state(
            expected=True, context="Failover upgrade: new eventing node rebalanced in")

        # --- Step 4: swap the old master out last ---
        # Move the test's orchestrator handle off the old master before removing it.
        self._switch_master(new_eventing)
        log.info("Failover upgrade: swap master node {0} -> {1}".format(old_master.ip, new_master.ip))
        self._rebalance_eventing_retry(active_nodes, [new_master], [old_master], services=[svc_master])
        active_nodes.remove(old_master)
        active_nodes.append(new_master)

        self.sleep(60, "Settling after ejecting old master via failover upgrade")
        # Discover the actual orchestrator on the fully-upgraded cluster
        status, content = ClusterOperationHelper.find_orchestrator(new_master)
        self.assertTrue(status, msg="Unable to find orchestrator after failover upgrade: {0}:{1}".format(
            status, content))
        for node in active_nodes:
            if content.find(node.ip) >= 0:
                self._switch_master(node)
                self.log.info("Failover upgrade complete — orchestrator is {0}".format(node.ip))
                break
        self._rebalance_after_full_upgrade(active_nodes, "Failover (out) upgrade")

    def online_upgrade_failover_in_place(self, recovery_type="delta", graceful=False):
        """Rolling in-place upgrade on the original nodes only (no spare nodes),
        modelled on eventing_old_upgrade.online_upgrade_graceful_failover_delta_recovery:
          1. failover -> upgrade -> recover every non-master node, one at a time
          2. move the master handle to an upgraded node
          3. failover -> upgrade -> recover the previous master
        """
        cluster_nodes = list(self.servers[:self.nodes_init])
        old_master = self.master
        non_master_nodes = [n for n in cluster_nodes if n.ip != old_master.ip]
        for node in non_master_nodes:
            self._failover_upgrade_recover_node(node, cluster_nodes, recovery_type, graceful)
        # Change master to an already-upgraded node before taking the old master down.
        self._switch_master(non_master_nodes[0])
        log.info("In-place upgrade: master switched {0} -> {1}".format(old_master.ip, self.master.ip))
        self._failover_upgrade_recover_node(old_master, cluster_nodes, recovery_type, graceful)

        # Discover the actual orchestrator on the fully-upgraded cluster
        status, content = ClusterOperationHelper.find_orchestrator(self.master)
        self.assertTrue(status, msg="Unable to find orchestrator after in-place upgrade: {0}:{1}".format(
            status, content))
        for node in cluster_nodes:
            if content.find(node.ip) >= 0:
                self._switch_master(node)
                self.log.info("In-place failover upgrade complete — orchestrator is {0}".format(node.ip))
                break

    def _failover_upgrade_recover_node(self, node, cluster_nodes, recovery_type, graceful):
        """Failover one node, upgrade it in place, recover it (delta/full) and rebalance."""
        # cluster.failover()/rebalance() send REST calls to the first server in the list,
        # so keep the current (healthy) master first.
        active_nodes = [self.master] + [n for n in cluster_nodes if n.ip != self.master.ip]

        # --- failover ---
        log.info("In-place upgrade: {0} failover of {1}".format(self.failover_type, node.ip))
        try:
            self.cluster.failover(active_nodes, failover_nodes=[node], graceful=graceful)
        except Exception as e:
            # A hard failover's REST call can time out (120s) while the failover is
            # still running on the server; wait for it below instead of failing.
            if graceful:
                raise
            log.warning("Hard failover call for {0} timed out, waiting for it to finish: {1}".format(node.ip, e))
        rest = RestConnection(self.master)
        if graceful:
            # Graceful failover is async; wait for it to finish before upgrading.
            rest.monitorRebalance()
        self._wait_for_failover_complete(rest, node.ip, timeout=900)
        self.sleep(30, "Settling after failover of {0}".format(node.ip))

        # --- upgrade the same node in place ---
        log.info("In-place upgrade: upgrading {0} to {1}".format(node.ip, self.upgrade_version))
        upgrade_result = self._upgrade(self.upgrade_version, node)
        output = upgrade_result[0] if upgrade_result else []
        if "You have successfully installed Couchbase Server." not in output:
            self.fail("In-place upgrade of node {0} failed".format(node.ip))
        # _upgrade() repoints self.rest at the upgraded node; restore the master handles.
        self._switch_master(self.master)

        # --- recovery + add back + rebalance ---
        rest = RestConnection(self.master)
        otp = self._get_otp_node(rest, node.ip)
        self.assertTrue(otp, "Could not find otpNode for failed-over node {0}".format(node.ip))
        log.info("In-place upgrade: add-back + {0} recovery of {1}".format(recovery_type, node.ip))
        # Same order as upgrade_tests.failover_add_back / upgrade_gsi: reAddNode, then setRecoveryType.
        rest.add_back_node(otpNode=otp)
        self.assertTrue(rest.set_recovery_type(otpNode=otp, recoveryType=recovery_type),
                        "Failed to set {0} recovery for {1}".format(recovery_type, node.ip))
        # On add-back eventing auto-resumes deployed functions and ns_server rejects the
        # rebalance while that is in flight; _rebalance_eventing_retry handles it.
        self.sleep(60, "Letting eventing auto-resume settle after add-back")
        self._rebalance_eventing_retry(active_nodes, [], [])
        log.info("In-place upgrade: {0} recovered on {1}".format(node.ip, self.upgrade_version))
        # MB-73422: expect balanced after every node's recovery, including the last one.
        #   - Mixed-mode rebalances (compat < 8.0) keep the cluster balanced.
        #   - The last node is upgraded before it is added back, so its recovery rebalance
        #     already runs at compat >= 8.0 (new distribution path); no extra rebalance needed.
        self._wait_for_cluster_balanced_state(
            expected=True, context="In-place upgrade: {0} recovered".format(node.ip))

    def _wait_for_cluster_balanced_state(self, expected=True, context="", timeout=300, interval=10):
        """Poll /pools/default until 'balanced' == expected, else fail.

        MB-73422 background:
          - Eventing allows lifecycle ops only when
            lifeCycleAllowed && stateRecovered && !oldDistributionApplied;
            otherwise they fail with ERR_MIXED_MODE.
          - Rebalance at compat < 8.0 (old path): the master writes only keepNodes,
            each node takes its own vbucket slice, oldDistributionApplied = true.
          - Rebalance at compat >= 8.0 (new path): the master writes the full vbucket
            map to VbucketTopologyID, oldDistributionApplied = false.
          - On the compat bump to 8.0, markUnbalancedIfOldDistribution() marks the
            cluster unbalanced (service_not_balanced) if oldDistributionApplied is
            still true. Only a rebalance started at compat >= 8.0 clears it.

        Expected states during a 7.x -> 8.x online upgrade:
          - balanced after each node's upgrade (cluster still mixed mode),
          - unbalanced once the last old node leaves (that rebalance ran on the old path),
          - balanced again after one more rebalance at compat >= 8.0.
        """
        rest = RestConnection(self.master)
        end = time.time() + timeout
        pools = {}
        while True:
            try:
                pools = rest.get_pools_default()
            except Exception as e:
                # e.g. non-JSON error body while the orchestrator settles after a rebalance
                log.warning("[{0}] /pools/default request failed, retrying: {1}".format(context, e))
                pools = {}
            balanced = pools.get('balanced')
            log.info("[{0}] /pools/default balanced={1} (expected {2}), servicesNeedRebalance={3}".format(
                context, balanced, expected, pools.get('servicesNeedRebalance')))
            if balanced == expected:
                return pools
            if time.time() >= end:
                break
            self.sleep(interval, "Waiting for cluster balanced={0} ({1})".format(expected, context))
        self.fail("[{0}] cluster balanced did not become {1} within {2}s. balanced={3}, "
                  "servicesNeedRebalance={4}".format(context, expected, timeout, pools.get('balanced'),
                                                     pools.get('servicesNeedRebalance')))

    def _rebalance_after_full_upgrade(self, nodes, context):
        """MB-73422: extra rebalance after an upgrade whose final rebalance still had an old node.

        7.x -> 8.x upgrade:
          - The final upgrade rebalance ran at compat < 8.0 (old distribution path).
          - Expect the cluster to turn unbalanced once compat is bumped to 8.0.
          - Rebalance once more (no nodes in/out) at compat >= 8.0 to take the new path.
          - Expect balanced; eventing lifecycle ops no longer fail with ERR_MIXED_MODE.

        8.0+ -> higher upgrade:
          - No compat 8.0 boundary is crossed, so just expect balanced; no extra rebalance.
        """
        if not self.crosses_8_0_compat:
            self._wait_for_cluster_balanced_state(
                expected=True, context="{0}: after last old node removed (8.x -> 8.x)".format(context))
            return
        self._wait_for_cluster_balanced_state(
            expected=False, context="{0}: after last old node removed".format(context))
        # cluster.rebalance() sends REST calls to the first server, so keep the master first.
        ordered_nodes = [self.master] + [n for n in nodes if n.ip != self.master.ip]
        log.info("{0}: rebalancing again at compat >= 8.0 to clear eventing old distribution".format(context))
        self._rebalance_eventing_retry(ordered_nodes, [], [])
        self._wait_for_cluster_balanced_state(
            expected=True, context="{0}: after post-upgrade rebalance".format(context))

    def _rebalance_if_unbalanced_after_offline_upgrade(self):
        """MB-73422: offline upgrade check.

          - Offline upgrade runs no rebalance on the new version, and the rebalances
            done while forming the old cluster may have left eventing on the old path.
          - If /pools/default shows the cluster unbalanced after the compat bump,
            rebalance once (no nodes in/out) at compat >= 8.0.
          - Either way, expect balanced before moving on to eventing lifecycle ops.
        """
        nodes = self.servers[:self.nodes_init]
        pools = RestConnection(self.master).get_pools_default()
        log.info("Offline upgrade: /pools/default balanced={0}, servicesNeedRebalance={1}".format(
            pools.get('balanced'), pools.get('servicesNeedRebalance')))
        if pools.get('balanced') is False:
            log.info("Offline upgrade: cluster unbalanced after upgrade, rebalancing")
            ordered_nodes = [self.master] + [n for n in nodes if n.ip != self.master.ip]
            self._rebalance_eventing_retry(ordered_nodes, [], [])
        self._wait_for_cluster_balanced_state(expected=True, context="offline upgrade")

    def _switch_master(self, server):
        """Point self.master and REST connections to a new orchestrator node."""
        self.master = server
        self.rest = RestConnection(self.master)
        self.rest_helper = RestHelper(self.rest)

    def _refresh_after_online_upgrade(self):
        """Re-point cached handles (REST, server, fts_callable, buckets) at the
        new cluster after an online upgrade removes the old nodes."""
        # REST & eventing connections
        self.restServer = self.get_nodes_from_services_map(service_type="eventing")
        self.rest = RestConnection(self.restServer)
        self.add_built_in_server_user()
        # self.server is used by _create_bucket_params / load_sample_buckets
        self.server = self.master
        # Re-create FTSCallable so its internal CouchbaseCluster.__master_node
        # points to a live node, not the old master that was rebalanced out.
        # In-place (delta/full failover) upgrades use no spare nodes, so the
        # original nodes are still the live cluster.
        if self.in_place_upgrade:
            active_servers = self.servers[:self.nodes_init]
        else:
            active_servers = self.servers[self.nodes_init:self.num_servers]
        self.fts_callable = FTSCallable(nodes=active_servers, es_validate=False)
        # Refresh bucket objects so KV operations use metadata from the new cluster.
        self.buckets = RestConnection(self.master).get_buckets()
        self.src_bucket = [b for b in self.buckets if b.name == self.src_bucket_name]
        if not self.src_bucket:
            self.fail("src_bucket '{0}' not found after online upgrade: {1}".format(
                self.src_bucket_name, [b.name for b in self.buckets]))

# TO-DO: pending patches to track for this suite
#   - Import/Export Handlers
#   - Base64/XATTRS
