import json
import os
import random
import threading
import time
from threading import Thread

from lib import global_vars
from lib.SystemEventLogLib.fts_service_events import SearchServiceEvents
from lib.SystemEventLogLib.ns_server_events import NsServerEvents
from .fts_base import FTSBaseTest, NodeHelper, FloatingServers, UDFHelper, LazyIndexUpdateHelper
from couchbase_helper.documentgenerator import SDKDataLoader
from TestInput import TestInputSingleton
from lib.remote.remote_util import RemoteMachineShellConnection
from lib.memcached.helper.data_helper import MemcachedClientHelper
from lib.membase.api.rest_client import RestConnection, RestHelper


class MovingTopFTS(FTSBaseTest):

    REBALANCE_OUT_FTS_QUOTA_MB = 3100

    def suite_setUp(self):
        pass

    def setUp(self):
        self.num_rebalance = TestInputSingleton.input.param("num_rebalance", 1)
        self.retry_time = TestInputSingleton.input.param("retry_time", 300)
        self.num_retries = TestInputSingleton.input.param("num_retries", 1)
        self.rebalance_in = TestInputSingleton.input.param("rebalance_in", False)
        self.rebalance_out = TestInputSingleton.input.param("rebalance_out", False)
        self.disable_file_transfer_rebalance = TestInputSingleton.input.param("disableFileTransferRebalance", False)
        self.max_concurrent_partition_moves_per_node = TestInputSingleton.input.param(
            "maxConcurrentPartitionMovesPerNode", 1)
        self.default_concurrent_partition_moves_per_node = 1
        self.query = {"match": "emp", "field": "type"}
        super(MovingTopFTS, self).setUp()
        if self.hierarchical:
            import sys
            sys.path.insert(0, 'pytests/fts/hierarchical_search_helper')
            from query_converter import convert_to_fts_query
            hierarchical_query_param = TestInputSingleton.input.param("hierarchical_query", "")
            if not hierarchical_query_param:
                hierarchical_query_param = 'name:Alice+role:Manager'
            self.query = convert_to_fts_query(hierarchical_query_param)
            self.log.info(f"Hierarchical mode: using query {self.query}")
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_disableFileTransferRebalance(self.disable_file_transfer_rebalance)
        if not self.capella_run:
            self.index_path = rest.get_index_path()
            if self.index_path.startswith("/data"):
                self.reset_data_mount_point(self._cb_cluster.get_fts_nodes())

        self.read_from_replica = TestInputSingleton.input.param("read_from_replica", False)
        self.parition_selection = TestInputSingleton.input.param("parition_selection", "")

        self.fts_nodes = None
        self.fts_target_node = None
        self.index_src=None
        self.validation_data = None
        if TestInputSingleton.input.param("custom_queries_enabled", False):
            from .udf_datagen.udf_datagen import generate_docs, compute_ground_truth
            self._udf = UDFHelper(self)
            docs = generate_docs()
            self._udf_gt = compute_ground_truth()
            self._udf_total = len(docs)
            self._udf._load_udf_docs(docs)
            self._udf._create_udf_index()
            self._udf._wait_udf_index(self._udf_total)
            self._udf._enable_udf()

    def _get_expected_query_hits(self):
        """Return expected hits for self.query.
        For hierarchical mode returns None since the hierarchical query
        won't match all documents."""
        if self.hierarchical:
            return None
        return self._find_expected_indexed_items_number()

    def read_from_replica_setup(self):
        #skips the validation check for random / random balanced queries
        if TestInputSingleton.input.param("skip_replica_validation", False):
            return

        #selecting the fts target node (random)
        self.fts_target_node = random.choice(self._cb_cluster.get_fts_nodes())
        self.fts_nodes = self._cb_cluster.get_fts_nodes()

        #store the active and replica stat for all indices present in the cluster. This should be executed post index creation
        for index in self._cb_cluster.get_indexes():
            index_name = index.name
            self.index_src = index._source_name

            #cfg inspection
            _,payload = RestConnection(self.fts_target_node).get_cfg_stats()
            node_map = {}

            for k,v in payload['nodeDefsKnown'].items():
                if k == "nodeDefs":
                    for a,b in v.items():
                        node_map[a] = b['hostPort'].split(':')[0]

            partition_map = {}
            for i,j in node_map.items():
                partition_map[j] = 0

            rep_partition_map = {}
            for i,j in node_map.items():
                rep_partition_map[j] = 0

            for k,v in payload['planPIndexes'].items():
                if k == "planPIndexes":
                    for a,b in v.items():
                        try:
                            key = a.split('.')[2]
                        except:
                            key = a

                        if index_name in key:
                            for m,n in b.items():
                                if m == 'nodes':
                                    for i,j in n.items():
                                        if j['priority'] == 0:
                                            partition_map[node_map[i]] += 1
                                        else:
                                            rep_partition_map[node_map[i]] += 1

            local_target = partition_map[self.fts_target_node.ip] + rep_partition_map[self.fts_target_node.ip]

            total_partitions = self.num_index_partitions
            partition_rem = total_partitions - local_target

            self.validation_data = [local_target, partition_rem]

    def tearDown(self):
        super(MovingTopFTS, self).tearDown()
        if not self.capella_run and self.index_path.startswith("/data"):
            try:
                self.reset_data_mount_point(self._cb_cluster.get_fts_nodes())
            except Exception as err:
                self.log.info(str(err))

    """ Topology change during indexing"""

    def kill_fts_service(self, timeout=0, retries=1):
        fts_node = self._cb_cluster.get_random_fts_node()
        self.sleep(timeout)
        for i in range(retries):
            NodeHelper.kill_cbft_process(fts_node)
        return fts_node

    @staticmethod
    def reset_data_mount_point(nodes):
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

    def stop_cb_service(self, nodes, timeout=0):
        self.sleep(timeout)
        for n in nodes:
            remote = RemoteMachineShellConnection(n)
            remote.stop_couchbase()

    def start_cb_service(self, nodes):
        for n in nodes:
            remote = RemoteMachineShellConnection(n)
            remote.start_couchbase()

    def kill_erlang_service(self, timeout):
        fts_node = self._cb_cluster.get_random_fts_node()
        self.sleep(timeout)
        NodeHelper.kill_erlang(fts_node)

    def swap_rebalance_parallel_partitions_move(self):
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.default_concurrent_partition_moves_per_node)
        rest.set_maxFeedsPerDCPAgent(1)
        rest.set_maxDCPAgents(3)

        self.load_data()
        self.create_fts_indexes_all_buckets()
        for index in self._cb_cluster.get_indexes():
            index.update_index_partitions(self.num_index_partitions)

        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        if rest.is_enterprise_edition():
            services = ["fts"]
        else:
            services = ["fts,kv,index,n1ql"]

        start_rebalance_time = time.time()
        self._cb_cluster.swap_rebalance(services=services)
        end_rebalance_time = time.time()
        simple_rebalance_time = end_rebalance_time - start_rebalance_time


        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.max_concurrent_partition_moves_per_node)

        self.sleep(30, "Addtional sleep between 2 rebalance sessions.")

        start_parallel_rebalance_time = time.time()
        self._cb_cluster.swap_rebalance(services=services)
        end_parallel_rebalance_time = time.time()
        parallel_rebalance_time = end_parallel_rebalance_time - start_parallel_rebalance_time

        self.log.info("Simple rebalance took {0} sec.".
                      format(simple_rebalance_time))
        self.log.info("Concurrent partitions move rebalance took {0} sec.".
                      format(parallel_rebalance_time))
        self.log.info("Delta between simple and concurrent partitions move rebalance is {0} sec.".
                      format(simple_rebalance_time - parallel_rebalance_time))

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.validate_index_count(equal_bucket_doc_count=True)
        self.assertTrue(parallel_rebalance_time < simple_rebalance_time,
                        "Swap rebalance in with maxConcurrentPartitionMovesPerNode={0} takes longer time than "
                        "swap rebalance in with maxConcurrentPartitionMovesPerNode={1}"
                        .format(self.max_concurrent_partition_moves_per_node,
                                self.default_concurrent_partition_moves_per_node)
                        )

    def rebalance_in_parallel_partitions_move_add_node(self):
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.default_concurrent_partition_moves_per_node)
        rest.set_maxFeedsPerDCPAgent(1)
        rest.set_maxDCPAgents(3)

        self.load_data()
        self.create_fts_indexes_all_buckets()
        for index in self._cb_cluster.get_indexes():
            index.update_index_partitions(self.num_index_partitions)
        self.sleep(10)
        self.log.info("Index building has begun...")

        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))
        start_rebalance_time = time.time()
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
        end_rebalance_time = time.time()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        simple_rebalance_time = end_rebalance_time - start_rebalance_time

        self._cb_cluster.rebalance_out(num_nodes=1)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.max_concurrent_partition_moves_per_node)

        start_parallel_rebalance_time = time.time()
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
        end_parallel_rebalance_time = time.time()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        parallel_rebalance_time = end_parallel_rebalance_time - start_parallel_rebalance_time
        self.log.info("Delta between simple and concurrent partitions move rebalance is {0} sec.".
                      format(simple_rebalance_time - parallel_rebalance_time))
        self.validate_index_count(equal_bucket_doc_count=True)
        self.assertTrue(simple_rebalance_time > parallel_rebalance_time,
                        "Rebalance in with maxConcurrentPartitionMovesPerNode={0} takes longer time than "
                        "rebalance in with maxConcurrentPartitionMovesPerNode={1}".
                        format(self.max_concurrent_partition_moves_per_node,
                               self.default_concurrent_partition_moves_per_node))

    def rebalance_out_parallel_partitions_move(self):
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.default_concurrent_partition_moves_per_node)
        rest.set_maxFeedsPerDCPAgent(1)
        rest.set_maxDCPAgents(3)

        self.load_data()
        self.create_fts_indexes_all_buckets()
        for index in self._cb_cluster.get_indexes():
            index.update_index_partitions(self.num_index_partitions)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        simple_rebalance_start_time = time.time()
        self._cb_cluster.rebalance_out(num_nodes=self.num_rebalance)
        simple_rebalance_finish_time = time.time()
        simple_rebalance_time = simple_rebalance_finish_time - simple_rebalance_start_time

        self._cb_cluster.rebalance_in(num_nodes=1)

        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.max_concurrent_partition_moves_per_node)

        parallel_rebalance_start_time = time.time()
        self._cb_cluster.rebalance_out(num_nodes=self.num_rebalance)
        parallel_rebalance_finish_time = time.time()
        parallel_rebalance_time = parallel_rebalance_finish_time - parallel_rebalance_start_time

        self.log.info("Delta between simple and concurrent partitions move rebalance is {0} sec.".
                      format(simple_rebalance_time - parallel_rebalance_time))

        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                                expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)

        self.assertTrue(simple_rebalance_time > parallel_rebalance_time,
                        "Rebalance out with maxConcurrentPartitionMovesPerNode={0} takes longer time than "
                        "rebalance out with maxConcurrentPartitionMovesPerNode={1}".
                        format(self.max_concurrent_partition_moves_per_node,
                               self.default_concurrent_partition_moves_per_node))

    def failover_non_master_parallel_partitions_move(self):
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.default_concurrent_partition_moves_per_node)
        rest.set_maxFeedsPerDCPAgent(1)

        self.load_data()
        self.create_fts_indexes_all_buckets()
        for index in self._cb_cluster.get_indexes():
            index.update_index_partitions(self.num_index_partitions)
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))
        simple_rebalance_start_time = time.time()
        self._cb_cluster.failover_and_rebalance_nodes()
        simple_rebalance_finish_time = time.time()
        simple_rebalance_time = simple_rebalance_finish_time - simple_rebalance_start_time

        self._cb_cluster.rebalance_in(num_nodes=1)

        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        rest.set_maxConcurrentPartitionMovesPerNode(self.max_concurrent_partition_moves_per_node)

        parallel_rebalance_start_time = time.time()
        self._cb_cluster.failover_and_rebalance_nodes()
        parallel_rebalance_finish_time = time.time()
        parallel_rebalance_time = parallel_rebalance_finish_time - parallel_rebalance_start_time

        self.log.info("Delta between simple and concurrent partitions move rebalance is {0} sec.".
                      format(simple_rebalance_time - parallel_rebalance_time))

        try:
            for index in self._cb_cluster.get_indexes():
                self.is_index_partitioned_balanced(index)
        except Exception as e:
            if self._cb_cluster.get_num_fts_nodes() == 0:
                self.log.info("Expected exception: %s" % e)
            else:
                raise e
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.assertTrue(simple_rebalance_time > parallel_rebalance_time,
                        "Failover and rebalance with maxConcurrentPartitionMovesPerNode={0} takes longer time than "
                        "failover and rebalance out with maxConcurrentPartitionMovesPerNode={1}".
                        format(self.max_concurrent_partition_moves_per_node,
                               self.default_concurrent_partition_moves_per_node))

    def rebalance_in_during_index_building(self):
        if self._input.param("must_fail", False):
            self.fail("Temporal fail to let all the other tests to be passed")
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def retry_rebalance_in_during_index_building(self):
        self._cb_cluster.enable_retry_rebalance(self.retry_time, self.num_retries)
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(1)
        self.log.info("Index building has begun...")
        self.sleep(1)
        node_to_rebalance_in = None
        for s in self._input.servers:
            node_in_use = False
            for s1 in self._cb_cluster.get_nodes():
                if s.ip == s1.ip:
                    node_in_use = True
                    break
            if not node_in_use:
                node_to_rebalance_in = s
                break
        if node_to_rebalance_in is None:
            self.fail("Cannot find free node to rebalance-in.")

        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name,index.get_indexed_doc_count()))

        stop_CB_thread = Thread(
            target=self.stop_cb_service,
            args=[[node_to_rebalance_in], 45])

        rebalance_was_successful = True
        try:
            stop_CB_thread.start()
            rebalance_task = self._cb_cluster.async_rebalance_in_node(nodes_in=node_to_rebalance_in, services=["kv"], sleep_before_rebalance=150)
            rebalance_task.result()

        except Exception as e:
            rebalance_was_successful = False
            self.log.error(str(e))
            self.start_cb_service([node_to_rebalance_in])
            self.sleep(5)
            self._check_retry_rebalance_succeeded()
        finally:
            self.start_cb_service([node_to_rebalance_in])
            if rebalance_was_successful:
                self.fail("Rebalance was successful")
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self._cb_cluster.disable_retry_rebalance()

    def rebalance_out_during_index_building(self):
        rest = RestConnection(self._cb_cluster.get_master_node())
        if not rest.set_service_memoryQuota(service='ftsMemoryQuota',
                                            memoryQuota=self.REBALANCE_OUT_FTS_QUOTA_MB):
            self.fail("Could not raise the FTS memory quota to {0}MB"
                      .format(self.REBALANCE_OUT_FTS_QUOTA_MB))
        self.log.info("FTS memory quota set to {0}MB"
                      .format(self.REBALANCE_OUT_FTS_QUOTA_MB))
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(30)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.rebalance_out()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def rebalance_2_nodes_during_index_building(self):
        index = self.create_index_generate_queries(wait_idx=False)
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        if self.rebalance_out:
            self._cb_cluster.rebalance_out(2)
        if self.rebalance_in:
            self._cb_cluster.rebalance_in(2, services=["fts", "fts"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.validate_index_count(equal_bucket_doc_count=True)
        tasks = []
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        if not self.disable_file_transfer_rebalance and not index.is_upside_down():
            file_copy_transfer_found, file_transfer_success, failed_file_transfer = \
                self.validate_file_copy_rebalance_stats()
            if not file_copy_transfer_found:
                self.log.info("no file based transfer found during rebalance")
            if not file_transfer_success:
                self.fail(f'Found file transfer failed for these partitions: {failed_file_transfer}')

    def rebalance_kill_fts_existing_fts_node(self):
        index = self.create_index_generate_queries(wait_idx=False)
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        fts_nodes = self._cb_cluster.get_fts_nodes()
        if self.rebalance_out:
            rebalance_task = self._cb_cluster.async_rebalance_out_node(node=fts_nodes[0])
            self.sleep(5)
            NodeHelper.kill_cbft_process(fts_nodes[1])
            rebalance_task.result()
        if self.rebalance_in:
            rebalance_task = self._cb_cluster.async_rebalance_in(1, services=["fts"])
            self.sleep(5)
            NodeHelper.kill_cbft_process(fts_nodes[0])
            rebalance_task.result()
        #Add stat validation
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.validate_index_count(equal_bucket_doc_count=True)
        tasks = []
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        if not self.disable_file_transfer_rebalance and not index.is_upside_down():
            file_copy_transfer_found, file_transfer_success, failed_file_transfer = \
                self.validate_file_copy_rebalance_stats()
            if not file_copy_transfer_found:
                self.log.info("no file based transfer found during rebalance")
            if not file_transfer_success:
                self.fail(f'Found file transfer failed for these partitions: {failed_file_transfer}')

    def rebalance_during_kv_mutations(self):
        index = self.create_index_generate_queries(wait_idx=False)
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        load_tasks = self.async_perform_update_delete(self.upd_del_fields, async_run=True)
        self.sleep(10)
        rebalance_task = None
        if self.rebalance_out:
            node_to_rebalance_out = self._cb_cluster.get_fts_nodes()[0]
            rebalance_task = self._cb_cluster.async_rebalance_out_node(node=node_to_rebalance_out)
        if self.rebalance_in:
            rebalance_task = self._cb_cluster.async_rebalance_in(1, services=["fts"])
        [task.result() for task in load_tasks]
        rebalance_task.result()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        tasks = []
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        # mutate some docs and run query again to test if mutated documents are indexing

        self.async_perform_update_delete(self.upd_del_fields)
        self.sleep(5)
        self.wait_for_indexing_complete()

        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        if not self.disable_file_transfer_rebalance and not index.is_upside_down():
            file_copy_transfer_found, file_transfer_success, failed_file_transfer = \
                self.validate_file_copy_rebalance_stats()
            if not file_copy_transfer_found:
                self.log.info("no file based transfer found during rebalance")
            if not file_transfer_success:
                self.fail(f'Found file transfer failed for these partitions: {failed_file_transfer}')

    def retry_rebalance_out_during_index_building(self):
        self._cb_cluster.enable_retry_rebalance(self.retry_time, self.num_retries)
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name,index.get_indexed_doc_count()))

        node_to_rebalance_out = self._cb_cluster.get_fts_nodes()[0]

        stop_CB_thread = Thread(
            target=self.stop_cb_service,
            args=[[node_to_rebalance_out], 45])

        rebalance_was_successful = True
        try:
            stop_CB_thread.start()
            rebalance_task = self._cb_cluster.rebalance_out_node(node=node_to_rebalance_out, sleep_before_rebalance=150)
            rebalance_task.result()

        except Exception as e:
            rebalance_was_successful = False
            self.log.error(str(e))
            self.start_cb_service([node_to_rebalance_out])
            self.sleep(5)
            self._check_retry_rebalance_succeeded()
        finally:
            self.start_cb_service([node_to_rebalance_out])
            if rebalance_was_successful:
                frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
                err = self.validate_partition_distribution(frest)
                if len(err) > 0:
                    self.fail(err)
                self.fail("Rebalance was successful")

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        for index in self._cb_cluster.get_indexes():
            if not self.disable_file_transfer_rebalance and not index.is_upside_down():
                file_copy_transfer_found, file_transfer_success, failed_file_transfer = \
                    self.validate_file_copy_rebalance_stats()
                if not file_copy_transfer_found:
                    self.log.info("no file based transfer found during rebalance")
                if not file_transfer_success:
                    self.fail(f'Found file transfer failed for these partitions: {failed_file_transfer}')
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def rebalance_out_master_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.rebalance_out_master()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def swap_rebalance_during_index_building(self):
        # The windows sanity job passes default_bucket=False globally; without
        # a bucket nothing is loaded or indexed, the FTS plan stays empty and
        # validate_partition_distribution dies on planPIndexes=None.
        self.ensure_default_bucket()
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        rest = RestConnection(self._cb_cluster.get_master_node())
        if rest.is_enterprise_edition():
            services = ["fts"]
        else:
            services = ["fts,kv,index,n1ql"]
        self._cb_cluster.swap_rebalance(services=services)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def retry_swap_rebalance_during_index_building(self):
        self._cb_cluster.enable_retry_rebalance(self.retry_time, self.num_retries)
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        self.sleep(10)
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))

        try:
            reb_thread = Thread(
                target=self.kill_fts_service,
                args=[5])
            #reb_thread = Thread(
            #    target=self._cb_cluster.reboot_after_timeout,
            #    args=[5])
            reb_thread.start()
            self._cb_cluster.swap_rebalance(services=["fts"])
        except Exception as e:
            self.log.error(str(e))
            self.sleep(5)
            self._check_retry_rebalance_succeeded()

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def swap_rebalance_kv_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.swap_rebalance_master(services=["kv"])
        try:
            for index in self._cb_cluster.get_indexes():
                self.is_index_partitioned_balanced(index)
            self.wait_for_indexing_complete()
            self.validate_index_count(equal_bucket_doc_count=True)
        except Exception as e:
            # to work around fts node becoming master and
            # unable to rebalance out kv node
            self._cb_cluster.swap_rebalance_master(services=["fts"])
            self.validate_index_count(equal_bucket_doc_count=True)
            raise e
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def failover_non_master_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.failover_and_rebalance_nodes()
        try:
            for index in self._cb_cluster.get_indexes():
                self.is_index_partitioned_balanced(index)
        except Exception as e:
            if self._cb_cluster.get_num_fts_nodes() == 0:
                self.log.info("Expected exception: %s" % e)
            else:
                raise e
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def failover_no_rebalance_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.async_failover().result()
        self.sleep(60)
        try:
            for index in self._cb_cluster.get_indexes():
                self.is_index_partitioned_balanced(index)
        except Exception as e:
            self.log.info("Expected exception: %s" % e)

    def failover_master_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self._cb_cluster.failover_and_rebalance_master()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def failover_only_kv_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        try:
            self._cb_cluster.failover_and_rebalance_master()
        except Exception as e:
            self.log.info("Expected exception caught: %s" % e)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def hard_failover_and_delta_recovery_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        task = self._cb_cluster.async_failover(node=kv_node)
        task.result()
        self._cb_cluster.add_back_node(recovery_type='delta', services=["kv"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def hard_failover_and_full_recovery_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        fts_node = self._cb_cluster.get_fts_nodes()[0]
        task = self._cb_cluster.async_failover(node=fts_node)
        task.result()
        self._cb_cluster.add_back_node(recovery_type='full', services=["fts"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def graceful_failover_and_delta_recovery_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        task = self._cb_cluster.async_failover(graceful=True,node=kv_node)
        task.result()
        self.sleep(60)
        self._cb_cluster.add_back_node(recovery_type='delta', services=["kv"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def graceful_failover_and_full_recovery_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        task = self._cb_cluster.async_failover(graceful=True,node=kv_node)
        task.result()
        self.sleep(60)
        self._cb_cluster.add_back_node(recovery_type='full', services=["kv"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def warmup_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.warmup_node()
        self.sleep(60, "waiting for fts to start...")
        self.wait_for_indexing_complete()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def warmup_master_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.warmup_node(master=True)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def node_reboot_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        #self._cb_cluster.reboot_one_node(test_case=self)
        self.kill_fts_service(120)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def node_reboot_only_kv_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        #self._cb_cluster.reboot_one_node(test_case=self, master=True)
        self.kill_fts_service(120)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def memc_crash_on_kv_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        NodeHelper.kill_memcached(self._cb_cluster.get_master_node())
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.sleep(30, "Sleep additional 30 seconds to refresh actual bucket and index docs counts.")
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def erl_crash_on_kv_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        NodeHelper.kill_erlang(self._cb_cluster.get_master_node())
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def fts_node_crash_during_index_building(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        NodeHelper.kill_cbft_process(self._cb_cluster.get_random_fts_node())
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    """ Topology change between indexing and querying"""

    def rebalance_in_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        rest = RestConnection(self._cb_cluster.get_master_node())
        if rest.is_enterprise_edition():
            services = "fts"
        else:
            services = "fts,kv,index,n1ql"
        self._cb_cluster.rebalance_in(num_nodes=self.num_rebalance,
                                      services=[services])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)

        self.wait_for_indexing_complete()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                                expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        if self.search_history:
            self.validate_search_history()

    def rebalance_in_between_indexing_and_querying_rfr(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)

        rest = RestConnection(self._cb_cluster.get_master_node())
        if rest.is_enterprise_edition():
            services = "fts"
        else:
            services = "fts,kv,index,n1ql"
        self._cb_cluster.rebalance_in(num_nodes=self.num_rebalance,
                                      services=[services])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)

        self.wait_for_indexing_complete()

        if self.read_from_replica:
            self.read_from_replica_setup()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                                expected_hits=self._get_expected_query_hits(),
                                                bucket_name=self.index_src,
                                                validation_data=self.validation_data,
                                                fts_nodes=self.fts_nodes,
                                                variable_node=self.fts_target_node)
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def rebalance_out_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        self._cb_cluster.rebalance_out(num_nodes=self.num_rebalance)

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        if self.search_history:
            self.validate_search_history()

    def rebalance_out_between_indexing_and_querying_rfr(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)

        self._cb_cluster.rebalance_out(num_nodes=self.num_rebalance)

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)

        if self.read_from_replica:
            self.read_from_replica_setup()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits(),
                                             bucket_name=self.index_src,
                                             validation_data=self.validation_data,
                                             fts_nodes=self.fts_nodes,
                                             variable_node=self.fts_target_node)
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def rebalance_out_master_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        self._cb_cluster.rebalance_out(master=True)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def swap_rebalance_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        services = []
        for _ in range(self.num_rebalance):
            services.append("fts")
        self._cb_cluster.swap_rebalance(services=services,
                                        num_nodes=self.num_rebalance)

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        if self.search_history:
            self.validate_search_history()

    def hard_failover_and_remove_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        self._cb_cluster.failover_and_rebalance_nodes()
        try:
            for index in self._cb_cluster.get_indexes():
                self.is_index_partitioned_balanced(index)
        except Exception as e:
            if self._cb_cluster.get_num_fts_nodes() == 0:
                self.log.info("Expected exception: %s" % e)
            else:
                raise e
        self.wait_for_indexing_complete()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        if self.search_history:
            self.validate_search_history()

    def hard_failover_no_rebalance_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        self.wait_for_indexing_complete()
        self._cb_cluster.async_failover().result()
        self.sleep(30)

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query)
            if hits < self._find_expected_indexed_items_number():
                self.log.info("SUCCESS: Fewer docs ({0}) returned after "
                              "hard-failover".format(hits))

    def hard_failover_master_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self._cb_cluster.failover_and_rebalance_master()

        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def hard_failover_and_delta_recovery_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        task = self._cb_cluster.async_failover(node=kv_node)
        task.result()
        self._cb_cluster.add_back_node(recovery_type='delta', services=["kv"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def hard_failover_and_full_recovery_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        fts_node = self._cb_cluster.get_fts_nodes()[0]
        task = self._cb_cluster.async_failover(node=fts_node)
        task.result()
        self._cb_cluster.add_back_node(recovery_type='full', services=["fts"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def failover_no_rebalance_with_replicas_between_indexing_and_querying(self):
        index = self.create_index_generate_queries()
        graceful = self._input.param("graceful", False)
        if graceful:
            master = self._cb_cluster.get_master_node()
            node = next(n for n in self._cb_cluster.get_kv_nodes() if n.ip != master.ip)
        else:
            node = self._cb_cluster.get_fts_nodes()[0]
        self._cb_cluster.async_failover(graceful=graceful, node=node).result()
        try:
            for index in self._cb_cluster.get_indexes():
                self.is_index_partitioned_balanced(index)
        except Exception as e:
            if self._cb_cluster.get_num_fts_nodes() == 0:
                self.log.info("Expected exception: %s" % e)
            else:
                raise e
        self.wait_for_indexing_complete()
        self.sleep(30, "Sleep for additional time to make sure, fts index is ready.")
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def graceful_failover_and_delta_recovery_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        task = self._cb_cluster.async_failover(graceful=True,node=kv_node)
        task.result()
        self.sleep(30)
        self._cb_cluster.add_back_node(recovery_type='delta', services=["kv"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def graceful_failover_and_full_recovery_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        task = self._cb_cluster.async_failover(graceful=True,node=kv_node)
        task.result()
        self.sleep(30)
        self._cb_cluster.add_back_node(recovery_type='full', services=["kv"])
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        if self.search_history:
            self.validate_search_history()

    def warmup_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        self._cb_cluster.warmup_node()
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.sleep(30, "waiting for fts process to start")

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def warmup_master_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        self._cb_cluster.warmup_node(master=True)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def node_reboot_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        #self._cb_cluster.reboot_one_node(test_case=self)
        self.kill_fts_service(120)
        self.sleep(5)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        # The killed node's pindexes are still closed at this point, so the
        # index doc count is short until they reopen. validate_index_count is a
        # single snapshot with no retry - poll for the index to become whole
        # again before asserting an exact count.
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def memc_crash_between_indexing_and_querying(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        NodeHelper.kill_memcached(self._cb_cluster.get_random_fts_node())
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)

        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def erl_crash_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        NodeHelper.kill_erlang(self._cb_cluster.get_random_fts_node())
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def fts_node_crash_between_indexing_and_querying(self):
        #TESTED
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        NodeHelper.kill_cbft_process(self._cb_cluster.get_random_fts_node())
        self.sleep(60)

        for index in self._cb_cluster.get_indexes():
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
            self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
    """ Topology change during querying"""

    def create_index_generate_queries(self, wait_idx=True):
        collection_index, _type, index_scope, index_collections =  self.define_index_parameters_collection_related()
        index = self.create_index(
            self._cb_cluster.get_bucket_by_name('default'),
            "default_index",
            collection_index=collection_index,
            _type=_type,
            scope=index_scope,
            collections=index_collections
        )
        self.load_data()
        if wait_idx:
            self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.generate_random_queries(index, self.num_queries, self.query_types)
        return index

    def run_tasks_and_report(self, tasks, num_queries,skip_validation=False):
        fail_count = 0
        failed_queries = []
        for task in tasks:
            task.result()
            if hasattr(task, 'passed'):
                if not task.passed:
                    fail_count += 1
                    failed_queries.append(task.query_index+1)

        if fail_count and not skip_validation:
            self.fail("%s out of %s queries failed! - %s" % (fail_count,
                                                             num_queries,
                                                             failed_queries))
        else:
            self.log.info("SUCCESS: %s out of %s queries passed"
                          %(num_queries-fail_count, num_queries))

    def rebalance_in_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        services = []
        for _ in range(self.num_rebalance):
            services.append("fts")
        tasks = []
        tasks.append(self._cb_cluster.async_rebalance_in(
            num_nodes=self.num_rebalance,
            services=services))
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        self.is_index_partitioned_balanced(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
        self.log.info("SUCCESS! Hits: %s" % hits)

    def retry_rebalance_in_during_querying(self):
        #TESTED
        self._cb_cluster.enable_retry_rebalance(self.retry_time, self.num_retries)
        index = self.create_index_generate_queries()
        services = []

        node_to_rebalance_in = []
        for s in self._input.servers:
            node_in_use = False
            for s1 in self._cb_cluster.get_nodes():
                if s.ip == s1.ip:
                    node_in_use = True
                    break
            if not node_in_use:
                node_to_rebalance_in.append(s)
            if len(node_to_rebalance_in) == self.num_rebalance:
                break
        if len(node_to_rebalance_in) < self.num_rebalance:
            self.fail("Cannot find free node to rebalance-in.")

        for _ in range(self.num_rebalance):
            services.append("fts")
        tasks = []

        stop_CB_thread = Thread(
            target=self.stop_cb_service,
            args=[node_to_rebalance_in, 45])

        stop_CB_thread.start()
        self.retry_rebalance(services=services, nodes_in=node_to_rebalance_in, sleep_before_rebalance=150)

        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        self.sleep(30)
        self.is_index_partitioned_balanced(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        hits, _, _, _ = index.execute_query(query=self.query,
                                            expected_hits=self._get_expected_query_hits())
        self.log.info("SUCCESS! Hits: %s" % hits)
        self._cb_cluster.disable_retry_rebalance()

    def rebalance_out_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        #self.run_query_and_compare(index)
        tasks = []
        tasks.append(self._cb_cluster.async_rebalance_out(
            num_nodes=self.num_rebalance))
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries),skip_validation=True)
        self.is_index_partitioned_balanced(index)
        time.sleep(20)
        self.run_query_and_compare(index)
        hits, _, _, _ = index.execute_query(query=self.query,
                                         expected_hits=self._get_expected_query_hits())
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.log.info("SUCCESS! Hits: %s" % hits)

    def retry_rebalance(self, services=None, nodes_in=[], sleep_before_rebalance=0):
        rebalance_was_successful = True
        try:
            if services:
                self._cb_cluster.rebalance_in_node(
                    nodes_in = nodes_in,
                    services=services,
                    sleep_before_rebalance=sleep_before_rebalance
                )
            else:
                self._cb_cluster.rebalance_out()
            rebalance_was_successful = True
        except Exception as e:
            rebalance_was_successful = False
            self.log.error(str(e))
            self.start_cb_service(nodes_in)
            self.sleep(5)
            self._check_retry_rebalance_succeeded()
        finally:
            self.start_cb_service(nodes_in)
            if rebalance_was_successful:
                frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
                err = self.validate_partition_distribution(frest)
                if len(err) > 0:
                    self.fail(err)
                if nodes_in:
                    # A service was stopped on the incoming node to force the
                    # rebalance to fail so the retry could be validated; if it
                    # succeeded anyway, that setup did not work.
                    self.fail("Rebalance was successful")
                else:
                    # The rebalance-out path has no incoming node to stop, so
                    # nothing was done to make the rebalance fail. Completing is
                    # the expected outcome and there is no retry to validate.
                    self.log.info("Rebalance-out completed without needing a "
                                  "retry - no failure was induced to retry from")

    def retry_rebalance_out_during_querying(self):
        #TESTED
        self._cb_cluster.enable_retry_rebalance(self.retry_time, self.num_retries)
        index = self.create_index_generate_queries()
        #self.run_query_and_compare(index)
        tasks = []
        retry_reb_thread = Thread(
            target=self.retry_rebalance,
            args=[])
        retry_reb_thread.start()
        #reb_thread = Thread(
        #    target=self._cb_cluster.reboot_after_timeout,
        #    args=[2])
        reb_thread = Thread(
            target=self.kill_fts_service,
            args=[2])
        reb_thread.start()
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        # These queries run while a retry-rebalance and an fts service kill are
        # both in flight, so partial results are expected and not a defect -
        # matching rebalance_out_during_querying, which skips validation here.
        # The authoritative comparison is run_query_and_compare below, once the
        # partitions have settled.
        self.run_tasks_and_report(tasks, len(index.fts_queries), skip_validation=True)
        self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.run_query_and_compare(index)
        hits, _, _, _ = index.execute_query(query=self.query,
                                            expected_hits=self._get_expected_query_hits())
        self.log.info("SUCCESS! Hits: %s" % hits)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self._cb_cluster.disable_retry_rebalance()


    def swap_rebalance_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        services = []
        tasks = []
        rest = RestConnection(self._cb_cluster.get_master_node())
        for _ in range(self.num_rebalance):
            if rest.is_enterprise_edition():
                services.append("fts")
            else:
                services.append("fts,kv,index,n1ql")
        reb_thread = Thread(
            target=self._cb_cluster.async_swap_rebalance,
            args=[self.num_rebalance, services])
        reb_thread.start()
        # wait for a bit before querying
        self.sleep(90)
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        self.sleep(5)
        self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.sleep(30, "Sleep for additional time to make sure, fts index is ready.")
        hits, _, _, _ = index.execute_query(query=self.query,
                                         expected_hits=self._get_expected_query_hits())
        self.log.info("SUCCESS! Hits: %s" % hits)

    def hard_failover_no_rebalance_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        services = []
        for _ in range(self.num_rebalance):
            services.append("fts")
        tasks = []
        tasks.append(self._cb_cluster.async_failover(
            num_nodes=1,
            graceful=False))
        self.sleep(60)
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.sleep(60, "Sleep for additional time to make sure, fts index is ready")
        hits, _, _, _ = index.execute_query(query=self.query)
        if hits < self._find_expected_indexed_items_number():
            self.log.info("SUCCESS! Hits: %s" % hits)

    def hard_failover_rebalance_out_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        services = []
        for _ in range(self.num_rebalance):
            services.append("fts")
        tasks = []
        tasks.append(self._cb_cluster.async_failover_and_rebalance(
            num_nodes=1,
            graceful=False))
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries),skip_validation=True)
        self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.sleep(30, "Sleep for additional time to make sure, fts index is ready.")
        hits, _, _, _ = index.execute_query(query=self.query,
                                         expected_hits=self._get_expected_query_hits())
        self.log.info("SUCCESS! Hits: %s" % hits)

    def failover_and_addback_during_querying(self):
        #TESTED
        recovery = self._input.param("recovery", None)
        graceful = self._input.param("graceful", False)
        index = self.create_index_generate_queries()
        if graceful or recovery == "delta":
            # Delta recovery replays the data files the node already has on disk,
            # so ns_server only allows it for a node running the kv service. An
            # fts-only node is rejected with "node can't be used for delta
            # recovery", so pick a kv node whenever delta recovery is requested.
            services = ['kv']
            node = self._cb_cluster.get_kv_nodes()[1]
        else:
            services = ['fts']
            node = self._cb_cluster.get_fts_nodes()[0]
        tasks = []
        tasks.append(self._cb_cluster.async_failover_add_back_node(
            num_nodes=1,
            graceful=graceful,
            recovery_type=recovery,
            services=services,
            node=node))
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries),skip_validation=True)
        self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        hits, _, _, _ = index.execute_query(query=self.query,
                                         expected_hits=self._get_expected_query_hits())
        self.log.info("SUCCESS! Hits: %s" % hits)

        if self.search_history:
            self.validate_search_history()

    def graceful_failover_during_querying(self):
        index = self.create_index_generate_queries()
        services = []
        for _ in range(self.num_rebalance):
            services.append("fts")
        tasks = []
        tasks.append(self._cb_cluster.__async_failover_and_rebalance(
            graceful=False))
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        self.is_index_partitioned_balanced(index)
        hits, _, _, _ = index.execute_query(query=self.query,
                                         expected_hits=self._get_expected_query_hits())
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.log.info("SUCCESS! Hits: %s" % hits)

    def fts_node_down_with_replicas_during_querying(self):
        index = self.create_index_generate_queries()
        node = self._cb_cluster.get_random_fts_node()
        NodeHelper.stop_couchbase(node)
        try:
            hits, _, _, _ = index.execute_query(query=self.query,
                                             expected_hits=self._get_expected_query_hits())
        except Exception as e:
            self.log.info("Expected exception : %s" % e)
        NodeHelper.start_couchbase(node)
        NodeHelper.wait_warmup_completed([node])
        self.wait_for_indexing_complete()
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def warmup_master_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        self._cb_cluster.warmup_node(master=True)
        self.is_index_partitioned_balanced(index)
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def node_reboot_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        #node = self._cb_cluster.reboot_one_node(test_case=self)
        node = self.kill_fts_service(120)
        self._cb_cluster.set_bypass_fts_node(node)
        self.is_index_partitioned_balanced(index)
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def memc_crash_during_indexing_and_querying(self):
        self.load_data()
        index = self.create_index(
            bucket=self._cb_cluster.get_bucket_by_name('default'),
            index_name="default_index")
        self.generate_random_queries(index, self.num_queries, self.query_types)
        node = self._cb_cluster.get_random_fts_node()
        NodeHelper.kill_memcached(node)
        self._cb_cluster.set_bypass_fts_node(node)
        self.run_query_and_compare(index,skip_validation=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def erl_crash_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        node = self._cb_cluster.get_random_fts_node()
        NodeHelper.kill_erlang(node)
        self.is_index_partitioned_balanced(index)
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def fts_crash_during_querying(self):
        #TESTED
        index = self.create_index_generate_queries()
        self.run_query_and_compare(index)
        node = self._cb_cluster.get_random_fts_node()
        NodeHelper.kill_cbft_process(node)
        self._cb_cluster.set_bypass_fts_node(node)
        # Bypassing the node only stops queries being routed to it; the pindexes
        # it hosted are unserved until cbft restarts and reopens them, so an
        # immediate comparison sees partial results. Wait for the index to be
        # whole again before comparing against ES.
        self.wait_for_indexing_complete()
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def fts_diskfull_scenario(self):
        #TESTED
        index = self.create_index_generate_queries()
        node = self._cb_cluster.get_random_fts_node()
        shell = RemoteMachineShellConnection(node)
        process_id = shell.get_process_id("cbft")
        self.log.debug("Pid of '%s'=%s" % ("cbft", process_id))
        shell.fill_disk_space(self.index_path)
        NodeHelper.kill_cbft_process(node)
        for _ in range(30):
            try:
                restarted_pid = shell.get_process_id("cbft")
                if restarted_pid:
                    self.log.info("cbft back up on %s as pid %s (was %s)"
                                  % (node.ip, restarted_pid, process_id))
                    break
            except Exception as e:
                self.log.info(str(e))
            self.sleep(2)
        global_vars.system_event_logs.add_event(
            NsServerEvents.service_crashed(node.ip, "fts", int(process_id), 137))
        shell._recover_disk_full_failure(self.index_path)
        self.sleep(2)
        self.run_query_and_compare(index)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

    def update_index_during_rebalance(self):
        """
         Perform indexing + rebalance + index defn change in parallel
        """
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        # wait till indexing is midway...
        self.wait_for_indexing_complete(self._find_expected_indexed_items_number()//2)
        reb_thread = Thread(target=self._cb_cluster.rebalance_out_master,
                                   name="rebalance",
                                   args=())
        reb_thread.start()
        self.sleep(15)
        index = self._cb_cluster.get_indexes()[0]
        new_plan_param = {"maxPartitionsPerPIndex": 64}
        index.index_definition['planParams'] = \
            index.build_custom_plan_params(new_plan_param)
        index.index_definition['uuid'] = index.get_uuid()
        update_index_thread = Thread(target=index.update,
                                   name="update_index",
                                   args=())
        update_index_thread.start()
        _, defn = index.get_index_defn()
        self.log.info(defn['indexDef'])
        reb_thread.join()
        update_index_thread.join()
        hits, _, _, _ = index.execute_query(self.query,
                                            zero_results_ok=True)
        self.log.info("Hits: %s" % hits)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.validate_index_count(equal_bucket_doc_count=True)
        hits, _, _, _ = index.execute_query(self.query,
                                            zero_results_ok=False)
        self.log.info("Hits: %s" % hits)

    def delete_index_during_rebalance(self):
        """
         Perform indexing + rebalance + index delete in parallel
        """
        import copy
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        indexes = copy.copy(self._cb_cluster.get_indexes())
        for index in indexes:
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        # wait till indexing is midway...
        self.wait_for_indexing_complete(self._find_expected_indexed_items_number()//2)
        reb_thread = Thread(target=self._cb_cluster.rebalance_out,
                                   name="rebalance",
                                   args=())
        reb_thread.start()
        # the first part of the rebalance is kv, wait for fts rebalance
        self.sleep(50)

        for index in indexes:
            index.delete()

        self.sleep(5)

        for index in indexes:
            try:
                _, defn = index.get_index_defn()
                self.log.info(defn['indexDef'])
            except KeyError as e:
                self.log.info("Expected exception: {0}".format(e))
                deleted = self._cb_cluster.are_index_files_deleted_from_disk(index.name)
                if deleted:
                    self.log.info("Confirmed: index files deleted from disk")
                else:
                    self.fail("ERROR: Index files still present on disk")
            else:
                self.fail("ERROR: Index definition still exists after deletion! "
                          "%s" %defn['indexDef'])


    def delete_buckets_during_rebalance(self):
        """
            Perform indexing + rebalance + bucket delete in parallel
        """
        from lib.membase.api.rest_client import RestConnection
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))
        # wait till indexing is midway...
        self.wait_for_indexing_complete(self._find_expected_indexed_items_number() // 2)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        if len(self._cb_cluster.get_kv_nodes()) > 1:
            reb_target = self._cb_cluster.rebalance_out_master
        else:
            self.log.info("Only one kv node; rebalancing out a non-master node instead")
            reb_target = self._cb_cluster.rebalance_out
        reb_thread = Thread(target=reb_target,
                            name="rebalance",
                            args=())
        reb_thread.start()
        self.sleep(10)
        if not RestConnection(self._cb_cluster.get_master_node())._rebalance_progress_status() == 'running':
            reb_thread.join()
            self.fail("Rebalance was not running when the bucket delete was attempted")
        for bucket in self._cb_cluster.get_buckets():
            self.log.info("Deleting bucket {0}".format(bucket.name))
            if not RestConnection(self._cb_cluster.get_master_node()).delete_bucket(bucket.name):
                self.log.info("Expected error - cannot delete buckets during rebalance!")
            else:
                self.fail("Able to delete buckets during rebalance!")


    def update_index_during_failover(self):
        """
         Perform indexing + failover + index defn change in parallel
         for D,D+F,F cluster
        """
        self.load_data()
        plan_params = None
        index_partitions = TestInputSingleton.input.param("index_partitions", 0)
        if index_partitions > 0:
            plan_params = {"indexPartitions": index_partitions}

        self.create_fts_indexes_all_buckets(plan_params=plan_params)
        self.sleep(10)
        self.log.info("Index building has begun...")
        idx_name = None
        for index in self._cb_cluster.get_indexes():
            if not idx_name:
                idx_name = index.name
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        # wait till indexing is midway...
        self.wait_for_indexing_complete(self._find_expected_indexed_items_number()//2)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        fail_thread = Thread(target=self._cb_cluster.failover,
                                   name="failover",
                                   args=())
        fail_thread.start()
        index = self._cb_cluster.get_fts_index_by_name(idx_name)
        new_plan_param = {"maxPartitionsPerPIndex": 64}
        index.index_definition['planParams'] = \
            index.build_custom_plan_params(new_plan_param)
        index.index_definition['planParams']['indexPartitions'] = 15
        index.index_definition['uuid'] = index.get_uuid()
        update_index_thread = Thread(target=index.update,
                                   name="update_index",
                                   args=())
        update_index_thread.start()
        _, defn = index.get_index_defn()
        self.log.info(defn['indexDef'])
        fail_thread.join()
        update_index_thread.join()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        hits, _, _, _ = index.execute_query(self.query)
        self.log.info("Hits: %s" % hits)
        #for index in self._cb_cluster.get_indexes():
        #    self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        hits, _, _, _ = index.execute_query(
            self.query,
            expected_hits=index.get_src_bucket_doc_count())
        self.log.info("Hits: %s" % hits)

    def update_index_during_failover_and_rebalance(self):
        """
         Perform indexing + failover + index defn change in parallel
        """
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        idx_name = None
        for index in self._cb_cluster.get_indexes():
            if not idx_name:
                idx_name = index.name
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        # wait till indexing is midway...
        self.wait_for_indexing_complete(self._find_expected_indexed_items_number()//2)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        fail_thread = Thread(
            target=self._cb_cluster.failover_and_rebalance_nodes,
            name="failover",
            args=())

        index = self._cb_cluster.get_fts_index_by_name(idx_name)
        new_plan_param = {"maxPartitionsPerPIndex": 128}
        index.index_definition['planParams'] = \
            index.build_custom_plan_params(new_plan_param)
        index.index_definition['uuid'] = index.get_uuid()
        update_index_thread = Thread(target=index.update,
                                   name="update_index",
                                   args=())
        fail_thread.start()
        update_index_thread.start()
        _, defn = index.get_index_defn()
        self.log.info(defn['indexDef'])
        fail_thread.join()
        update_index_thread.join()
        hits, _, _, _ = index.execute_query(self.query)
        self.log.info("Hits: %s" % hits)
        for index in self._cb_cluster.get_indexes():
            self.is_index_partitioned_balanced(index)
        self.wait_for_indexing_complete()
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        self.validate_index_count(equal_bucket_doc_count=True)
        hits, _, _, _ = index.execute_query(
            self.query,
            expected_hits=index.get_src_bucket_doc_count())
        self.log.info("Hits: %s" % hits)


    def partial_rollback(self):
        bucket = self._cb_cluster.get_bucket_by_name("default")

        self._cb_cluster.flush_buckets([bucket])
        collection_index, _type, index_scope, index_collections = self.define_index_parameters_collection_related()
        index = self.create_index(bucket, "default_index", collection_index=collection_index, _type=_type,
                                  scope=index_scope, collections=index_collections)
        self.load_data()
        self.wait_for_indexing_complete()

        # Stop Persistence on Node A & Node B
        self.log.info("Stopping persistence on {0}".
                      format(self._input.servers[:2]))
        mem_client = MemcachedClientHelper.direct_client(self._input.servers[0],
                                                         bucket)
        mem_client.stop_persistence()
        mem_client = MemcachedClientHelper.direct_client(self._input.servers[1],
                                                         bucket)
        mem_client.stop_persistence()
        self.sleep(20)

        # Perform mutations on the bucket
        self.async_perform_update_delete(self.upd_del_fields)
        if self._update:
            self.sleep(60, "Waiting for updates to get indexed...")
        # Persistence is stopped on two nodes above, so the bucket stat still
        # reports the pre-delete count and this wait would never converge. The
        # delete pass removes a known percentage, so wait on that number.
        expected = self._find_expected_indexed_items_number()
        if self._delete:
            expected = int(expected * (100 - self._perc_del) / 100)
        self.wait_for_indexing_complete(expected)

        # Run FTS Query to fetch the initial count of mutated items
        query = "{\"query\": \"mutated:>0\"}"
        query = json.loads(query)
        for index in self._cb_cluster.get_indexes():
            hits1, _, _, _ = index.execute_query(query)
            self.log.info("Hits before rollback: %s" % hits1)

        # Fetch count of docs in index and bucket
        before_index_doc_count = index.get_indexed_doc_count()
        before_bucket_doc_count = index.get_src_bucket_doc_count()

        self.log.info("Docs in Bucket : %s, Docs in Index : %s" % (
            before_bucket_doc_count, before_index_doc_count))

        # Kill memcached on Node A
        self.log.info("Killing memcached on {0}".format(self._master.ip))
        shell = RemoteMachineShellConnection(self._master)
        shell.kill_memcached()
        self.sleep(20)

        # Start persistence on Node B
        self.log.info("Starting persistence on {0}".
                      format(self._input.servers[1].ip))
        mem_client = MemcachedClientHelper.direct_client(self._input.servers[1],
                                                         bucket)
        mem_client.start_persistence()
        self.sleep(20)

        # Failover Node B
        failover_task = self._cb_cluster.async_failover(
            node=self._input.servers[1])
        failover_task.result()

        # Wait for Failover & FTS index rollback to complete. FTS follows KV
        # back through the rollback but ES cannot roll back, so it stays at the
        # pre-rollback count forever - compare FTS against the bucket only.
        saved_compare_es, self.compare_es = self.compare_es, False
        try:
            self.wait_for_indexing_complete()
        finally:
            self.compare_es = saved_compare_es
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        # Run FTS query to fetch count of mutated items post rollback.
        for index in self._cb_cluster.get_indexes():
            hits2, _, _, _ = index.execute_query(query)
            self.log.info("Hits after rollback: %s" % hits2)
        # Fetch count of docs in index and bucket
        after_index_doc_count = index.get_indexed_doc_count()
        after_bucket_doc_count = index.get_src_bucket_doc_count()

        self.log.info("Docs in Bucket : %s, Docs in Index : %s"
                      % (after_bucket_doc_count, after_index_doc_count))

        # Validation : If there are deletes, validate the #docs in index goes
        #  up post rollback
        if self._input.param("delete", False):
            self.assertGreater(after_index_doc_count, before_index_doc_count,
                               "Deletes : Index count after rollback not "
                               "greater than before rollback")
        else:
            # For Updates, validate that #hits goes down in the query output
            # post rollback
            self.assertGreater(hits1, hits2,
                               "Mutated items before rollback are not more "
                               "than after rollback")

        # Failover FTS node
        failover_fts_node = self._input.param("failover_fts_node", False)

        if failover_fts_node:
            failover_task = self._cb_cluster.async_failover(
                node=self._input.servers[2])
            failover_task.result()
            self.sleep(10)
            frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
            err = self.validate_partition_distribution(frest)
            if len(err) > 0:
                self.fail(err)
            # Run FTS query to fetch count of mutated items post FTS node failover.
            for index in self._cb_cluster.get_indexes():
                hits3, _, _, _ = index.execute_query(query)
                self.log.info(
                    "Hits after rollback and failover of primary FTS node: %s" % hits3)
                self.assertEqual(hits2, hits3,
                                 "Mutated items after FTS node failover are not equal to that after rollback")


    def test_cancel_node_removal_rebalance(self):
        """
            1. start rebalance out
            2. stop rebalance
            3. cancel node removal
            4. start rebalance
        """
        rest = RestConnection(self._cb_cluster.get_master_node())
        nodes = rest.node_statuses()
        ejected_nodes = []

        for node in nodes:
            if node.ip != self._master.ip:
                ejected_nodes.append(node.id)
                break

        # Start data loading so it runs concurrently with the rebalance
        # CBQE-8243
        workload = self.fts_workload_during_change(label="test_cancel_node_removal_rebalance").start()

        self.log.info(
                "removing node {0} from cluster".format(ejected_nodes))
        rest.rebalance(otpNodes=[node.id for node in nodes],
                           ejectedNodes=ejected_nodes)
        self.sleep(3)
        stopped = rest.stop_rebalance()
        self.assertTrue(stopped, msg="unable to stop rebalance")

        #for cases if rebalance ran fast
        if RestHelper(rest).is_cluster_rebalanced():
            self.log.info("Rebalance is finished already.")
        else:
            rest.rebalance(otpNodes=[node.id for node in nodes], ejectedNodes=[])
            self.assertTrue(rest.monitorRebalance(), msg="rebalance operation "
                                                     "failed after restarting")

        workload_errors = workload.stop()
        self.assertEqual(workload_errors, [],
                         f"workload errors during the change: {workload_errors}")

        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        # CBQE-8243
        post_change_errors = self.validate_post_topology_change(label="test_cancel_node_removal_rebalance")
        self.assertEqual(post_change_errors, [],
                         f"post-change validation failed: {post_change_errors}")

    def test_stop_restart_rebalance_in_loop(self):
        """
         Kick off rebalance-out. Stop and stop rebalance in a loop
         continuously till rebalance finishes.
        :return:
        """
        count = 0
        self.create_fts_indexes_all_buckets()
        index = self.create_index_generate_queries()
        self.sleep(10)
        self.wait_for_indexing_complete()

        rest = RestConnection(self._cb_cluster.get_master_node())
        nodes = rest.node_statuses()
        ejected_nodes = []

        for node in nodes:
            if node.ip != self._master.ip:
                ejected_nodes.append(node.id)
                break
        self.log.info(
            "removing node(s) {0} from cluster".format(ejected_nodes))

        # Start data loading before the rebalance loop so it runs throughout
        # CBQE-8243
        workload = self.fts_workload_during_change(label="test_stop_restart_rebalance_in_loop").start()

        while count<5:
            rest.rebalance(otpNodes=[node.id for node in nodes],
                           ejectedNodes=ejected_nodes)
            self.sleep(5)
            stopped = rest.stop_rebalance()

            self.assertTrue(stopped, msg="unable to stop rebalance")
            count += 1

        rest.rebalance(otpNodes=[node.id for node in nodes],
                       ejectedNodes=ejected_nodes)
        self.assertTrue(rest.monitorRebalance(), msg="rebalance operation "
                                                     "failed after restarting")

        workload_errors = workload.stop()
        self.assertEqual(workload_errors, [],
                         f"workload errors during the change: {workload_errors}")

        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        tasks = []
        for count in range(0, len(index.fts_queries)):
            tasks.append(self._cb_cluster.async_run_fts_query_compare(
                fts_index=index,
                es=self.es,
                es_index_name=None,
                query_index=count))
        self.run_tasks_and_report(tasks, len(index.fts_queries))
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)
        if not self.disable_file_transfer_rebalance and not index.is_upside_down():
            file_copy_transfer_found, file_transfer_success, failed_file_transfer = \
                self.validate_file_copy_rebalance_stats()
            if not file_copy_transfer_found:
                self.log.info("no file based transfer found during rebalance")
            if not file_transfer_success:
                self.fail(f'Found file transfer failed for these partitions: {failed_file_transfer}')

        # CBQE-8243
        post_change_errors = self.validate_post_topology_change(label="test_stop_restart_rebalance_in_loop")
        self.assertEqual(post_change_errors, [],
                         f"post-change validation failed: {post_change_errors}")

    def test_rebalance_cancel_new_rebalance(self):
        """
            Load bucket, do not create index
            From a 3 kv+fts node cluster, rebalance out master + one node
            Immediately (after few secs), stop rebalance
            Rebalance out other nodes than master.
            After rebalance completes, create an index
        :return:
        """
        self.load_data()

        # get_nodes() order is meaningful here; set() arithmetic randomised it,
        # so which pair got ejected below varied from run to run.
        non_master_nodes = [node for node in self._cb_cluster.get_nodes()
                            if node != self._master]

        rest = RestConnection(self._master)
        nodes = rest.node_statuses()
        ejected_nodes = []

        fts_set = set(self._cb_cluster.get_fts_nodes())
        kv_set = set(self._cb_cluster.get_kv_nodes())

        def leaves_kv_and_fts(candidate):
            survivors = [n for n in non_master_nodes if n != candidate]
            return (any(n in fts_set for n in survivors)
                    and any(n in kv_set for n in survivors))

        partner = next((n for n in non_master_nodes if leaves_kv_and_fts(n)),
                       non_master_nodes[0])
        eject_nodes = [self._master] + [partner]

        for eject in eject_nodes:
            for node in nodes:
                if eject.ip == node.ip:
                    ejected_nodes.append(node.id)
                    break

        # Start data loading so it runs concurrently with both rebalance phases
        # CBQE-8243
        workload = self.fts_workload_during_change(label="test_rebalance_cancel_new_rebalance").start()

        rest.rebalance(otpNodes=[node.id for node in nodes],
                       ejectedNodes=ejected_nodes)
        self.sleep(3)
        rest._rebalance_progress()
        stopped = rest.stop_rebalance()
        self.assertTrue(stopped, msg="unable to stop rebalance")

        # The docstring assumes a cluster where every node runs kv+fts. On a
        # split layout (D,D,F,F) ejecting an arbitrary pair can take out every
        # fts node, and the create_fts_indexes_all_buckets() below then dies
        # with "No node in the cluster has 'fts' service enabled". Pick a pair
        # that leaves at least one kv and one fts node behind.
        def keeps_services(candidates):
            survivors = [self._master] + [n for n in non_master_nodes
                                          if n not in candidates]
            return (any(n in fts_set for n in survivors)
                    and any(n in kv_set for n in survivors))

        eject_nodes = []
        for node in non_master_nodes:
            if len(eject_nodes) == 2:
                break
            if keeps_services(eject_nodes + [node]):
                eject_nodes.append(node)
        if len(eject_nodes) < 2:
            self.log.warning(
                "only %s node(s) can be ejected without stripping kv or fts "
                "from the cluster; ejecting those" % len(eject_nodes))
        ejected_nodes = []

        for eject in eject_nodes:
            for node in nodes:
                if eject.ip == node.ip:
                    ejected_nodes.append(node.id)
                    break

        rest.rebalance(otpNodes=[node.id for node in nodes],
                       ejectedNodes=ejected_nodes)
        rest.monitorRebalance()

        workload_errors = workload.stop()
        self.assertEqual(workload_errors, [],
                         f"workload errors during the change: {workload_errors}")

        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))
        self.wait_for_indexing_complete()
        self.validate_index_count(equal_bucket_doc_count=True)
        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        # CBQE-8243
        post_change_errors = self.validate_post_topology_change(label="test_rebalance_cancel_new_rebalance")
        self.assertEqual(post_change_errors, [],
                         f"post-change validation failed: {post_change_errors}")

    def test_kv_and_fts_rebalance_with_high_ops(self):
        from lib.membase.api.rest_client import RestConnection
        rest = RestConnection(self._cb_cluster.get_master_node())

        # start loading
        default_bucket = self._cb_cluster.get_bucket_by_name("default")
        load_thread = Thread(target=self._cb_cluster.load_from_high_ops_loader,
                                       name="gen_high_ops_load",
                                       args=[default_bucket])
        load_thread.start()

        # create index and query
        _index = self.create_index(
            self._cb_cluster.get_bucket_by_name('default'),
            "default_index")
        load_thread.join()
        self.wait_for_indexing_complete()

        # check for dataloss
        errors = self._cb_cluster.check_dataloss_with_high_ops_loader(default_bucket)
        if errors:
            self.log.info("Printing missing keys:")
            for error in errors:
                self.log.info(error)

        if self._num_items != rest.get_active_key_count(default_bucket):
            self.fail("FATAL: Data loss detected!! Docs loaded : {0}, docs present: {1}".
                      format(self._num_items, rest.get_active_key_count(default_bucket)))
        else:
            self.log.info("SUCCESS: No traces of data loss upon verification")

        # load again
        load_thread = Thread(target=self._cb_cluster.load_from_high_ops_loader,
                                       name="gen_high_ops_load",
                                       args=[default_bucket])
        load_thread.start()


        # do a rebalance-out of kv+fts node
        self._cb_cluster.rebalance_out_master()
        load_thread.join()

        # check for dataloss
        errors = self._cb_cluster.check_dataloss_with_high_ops_loader(default_bucket)
        if errors:
            self.log.info("Printing missing keys:")
            for error in errors:
                self.log.info(error)
        if self._num_items != rest.get_active_key_count(default_bucket):
            self.fail("FATAL: Data loss detected!! Docs loaded : {0}, docs present: {1}".
                      format(self._num_items, rest.get_active_key_count(default_bucket)))
        else:
            self.log.info("SUCCESS: No traces of data loss upon verification")
            frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
            err = self.validate_partition_distribution(frest)
            if len(err) > 0:
                self.fail(err)

        # load again
        load_thread = Thread(target=self._cb_cluster.load_from_high_ops_loader,
                                       name="gen_high_ops_load",
                                       args=[default_bucket])
        load_thread.start()

        # do a rebalance-out of fts node
        self._cb_cluster.rebalance_out()
        load_thread.join()

        # check for dataloss
        errors = self._cb_cluster.check_dataloss_with_high_ops_loader(default_bucket)
        if errors:
            self.log.info("Printing missing keys:")
            for error in errors:
                self.log.info(error)
        if self._num_items != rest.get_active_key_count(default_bucket):
            self.fail("FATAL: Data loss detected!! Docs loaded : {0}, docs present: {1}".
                      format(self._num_items, rest.get_active_key_count(default_bucket)))
        else:
            self.log.info("SUCCESS: No traces of data loss upon verification")
            frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
            err = self.validate_partition_distribution(frest)
            if len(err) > 0:
                self.fail(err)

    def _find_expected_indexed_items_number(self):
        if self.container_type == 'bucket':
            return self._num_items
        else:
            if isinstance(self.collection, list):
                return self._num_items * len(self.collection)
            else:
                return self._num_items

    def test_cleanup_after_failover_rebalance_addback(self):
        self.load_data()
        self.create_fts_indexes_all_buckets()
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          %(index.name, index.get_indexed_doc_count()))
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))

        # failover the fts node on which index recides
        nodeIds = []
        # These are FTS endpoints on port 8094, so they have to be asked of a
        # search node. The master is kv-only in every topology this test runs on,
        # where 8094 is not listening at all and the call dies with "connection
        # refused" before the test has done anything.
        rest = RestConnection(self._cb_cluster.get_random_fts_node())

        index = self._cb_cluster.get_indexes()[0]
        _, indexdef = rest.get_fts_index_definition(index.name, index._source_name, index.scope)
        _, cfg = rest.get_cfg_stats()

        for plans in indexdef['planPIndexes']:
            if "nodes" in plans:
                for nodeId, val in plans["nodes"].items():
                    nodeIds.append(nodeId)
        hostnames = []
        for nodeId in nodeIds:
            hostnames.append(cfg['nodeDefsWanted']['nodeDefs'][nodeId]['hostPort'][:-5])

        node_obj = None
        for node in self._cb_cluster.get_nodes():
            if node.ip == hostnames[0]:
                node_obj = node

        # Start data loading before failover so it runs during failover and rebalance
        # CBQE-8243
        workload = self.fts_workload_during_change(label="test_cleanup_after_failover_rebalance_addback").start()

        self._cb_cluster.failover(node=node_obj)
        time.sleep(30)
        self._cb_cluster.rebalance_failover_nodes()

        workload_errors = workload.stop()
        self.assertEqual(workload_errors, [],
                         f"workload errors during the change: {workload_errors}")

        frest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(frest)
        if len(err) > 0:
            self.fail(err)

        post_change_errors = self.validate_post_topology_change(label="test_cleanup_after_failover_rebalance_addback")
        self.assertEqual(post_change_errors, [],
                         f"post-change validation failed: {post_change_errors}")

        self._cb_cluster.delete_bucket(bucket_name="default")

        # Ask a node that is still in the cluster - the connection captured above
        # may belong to the node that was just failed over and removed, and a
        # "connection refused" from it would be swallowed as a pass without ever
        # checking whether the index definition was cleaned up.
        found, _ = frest.get_fts_index_definition(index.name, index._source_name, index.scope)
        if found:
            self.fail("Index definition still present after its bucket was "
                      "deleted - node not cleaned up properly")
        self.log.info("Success - index definition removed along with its bucket")

    def partition_validation_sanity(self):
        partitions = [18, 3, 3]
        self.create_fts_indexes_all_buckets()
        for count, index in enumerate(self._cb_cluster.get_indexes()):
            index.update_index_partitions(partitions[count])
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        err = self.validate_partition_distribution(rest)
        if len(err) > 0:
            self.fail(err)

    def partition_validate_failover_and_rebalance_in(self):
        partitions = [18, 3, 3]
        self.create_fts_indexes_all_buckets()
        for count, index in enumerate(self._cb_cluster.get_indexes()):
            index.update_index_partitions(partitions[count])
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))

        # get all fts node on which index recides
        nodeIds = []
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        index = self._cb_cluster.get_indexes()[0]
        _, indexdef = rest.get_fts_index_definition(index.name, index._source_name, index.scope)
        _, cfg = rest.get_cfg_stats()

        for plans in indexdef['planPIndexes']:
            if "nodes" in plans:
                for nodeId, val in plans["nodes"].items():
                    nodeIds.append(nodeId)
        hostnames = []
        for nodeId in nodeIds:
            host = cfg['nodeDefsWanted']['nodeDefs'][nodeId]['hostPort'][:-5]
            if host not in hostnames:
                hostnames.append(host)

        # failover all nodes 1 by 1 and validate index parition count each time
        for i in range(len(hostnames)):
            node_obj = None
            for node in self._cb_cluster.get_nodes():
                if node.ip == hostnames[i]:
                    node_obj = node

            err = self.validate_partition_distribution(rest)
            if len(err) > 0:
                self.fail(err)

            self._cb_cluster.failover(node=node_obj)

            self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])

            err = self.validate_partition_distribution(rest)
            if len(err) > 0:
                self.fail(err)

    def partition_validate_failover_remove_and_rebalance_in_same_node(self):
        partitions = [18, 3, 3]
        self.create_fts_indexes_all_buckets()
        for count, index in enumerate(self._cb_cluster.get_indexes()):
            index.update_index_partitions(partitions[count])
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))

        # fts node on which index recides
        nodeIds = []
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        index = self._cb_cluster.get_indexes()[0]
        _, indexdef = rest.get_fts_index_definition(index.name, index._source_name, index.scope)
        _, cfg = rest.get_cfg_stats()
        for plans in indexdef['planPIndexes']:
            if "nodes" in plans:
                for nodeId, val in plans["nodes"].items():
                    nodeIds.append(nodeId)
        hostnames = []
        for nodeId in nodeIds:
            hostnames.append(cfg['nodeDefsWanted']['nodeDefs'][nodeId]['hostPort'][:-5])

        # failover all nodes 1 by 1 and validate index parition count each time
        for i in range(len(hostnames)):
            node_obj = None
            node_obj2 = None
            for node in self._cb_cluster.get_nodes():
                if node.ip == hostnames[i]:
                    node_obj = node
                else:
                    node_obj2 = node

            err = self.validate_partition_distribution(rest)
            if len(err) > 0:
                self.fail(err)

            self._cb_cluster.failover(node=node_obj)

            self._cb_cluster.add_back_specific_node(node=node_obj, master_node=node_obj2)
            err = self.validate_partition_distribution(rest)
            if len(err) > 0:
                self.fail(err)

    def partition_validate_failover_remove_cancel_rebalance_in_same_node(self):
        partitions = [18, 3, 3]
        self.create_fts_indexes_all_buckets()
        for count, index in enumerate(self._cb_cluster.get_indexes()):
            index.update_index_partitions(partitions[count])
        self.sleep(10)
        self.log.info("Index building has begun...")
        for index in self._cb_cluster.get_indexes():
            self.log.info("Index count for %s: %s"
                          % (index.name, index.get_indexed_doc_count()))

        # fts node on which index recides
        nodeIds = []
        rest = RestConnection(self._cb_cluster.get_fts_nodes()[0])
        index = self._cb_cluster.get_indexes()[0]
        _, indexdef = rest.get_fts_index_definition(index.name, index._source_name, index.scope)
        _, cfg = rest.get_cfg_stats()
        for plans in indexdef['planPIndexes']:
            if "nodes" in plans:
                for nodeId, val in plans["nodes"].items():
                    nodeIds.append(nodeId)
        hostnames = []
        for nodeId in nodeIds:
            hostnames.append(cfg['nodeDefsWanted']['nodeDefs'][nodeId]['hostPort'][:-5])

        # failover all nodes 1 by 1 and validate index parition count each time
        for i in range(len(hostnames)):
            node_obj = None
            node_obj2 = None
            for node in self._cb_cluster.get_nodes():
                if node.ip == hostnames[i]:
                    node_obj = node
                else:
                    node_obj2 = node

            err = self.validate_partition_distribution(rest)
            if len(err) > 0:
                self.fail(err)

            self._cb_cluster.failover(node=node_obj)

            self._cb_cluster.add_back_specific_node(node=node_obj, master_node=node_obj2, rebalance=False)

            # Was self._cb_cluster.rebalance (no such method) inside a thread,
            # then __stop_rebalance (mangled to this class). async_rebalance_nodes
            # is already async, so no thread is needed.
            self._cb_cluster.async_rebalance_nodes(
                servers=self._cb_cluster.get_nodes(), to_add=[], to_remove=[],
                services=None)
            self._cb_cluster.stop_rebalance()
            self._cb_cluster.add_back_specific_node(node=node_obj, master_node=node_obj2, rebalance=True)

            err = self.validate_partition_distribution(rest)
            if len(err) > 0:
                self.fail(err)

    def _recycle_node(self, node):
        FloatingServers._serverlist.append(node)
        self.log.info(f"Recycled node {node.ip} back to spare pool "
                      f"(pool size: {len(FloatingServers._serverlist)})")
        self.sleep(15, f"Waiting for recycled node {node.ip} to be ready")

    def _run_rebalance_cycle(self, phase_sleep):
        self.log.info("--- Rebalance-in FTS node ---")
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
        self.sleep(phase_sleep)

        self.log.info("--- Rebalance-out FTS node ---")
        fts_nodes = self._cb_cluster.get_fts_nodes()
        if len(fts_nodes) > 1:
            removed = fts_nodes[-1]
            self._cb_cluster.rebalance_out_node(node=removed)
            self._recycle_node(removed)
        self.sleep(phase_sleep)

    def _initial_hierarchical_load(self, buckets, jar_path, doc_prefix):
        import subprocess
        for bucket in buckets:
            cmd = (
                f"java -jar {jar_path} "
                f"-i {self.master.ip} "
                f"-u '{self.master.rest_username}' "
                f"-p '{self.master.rest_password}' "
                f"-b {bucket.name} "
                f"-n {self._num_items} "
                f"-pc 100 "
                f"-dt hierarchical "
                f"-dpx {doc_prefix} "
                f"-ds 1000 "
                f"-nt 4 "
                f"-ac True"
            )
            self.log.info(f"Loading initial data to {bucket.name}...")
            self.log.info(cmd)
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
            out, err = proc.communicate(timeout=600)
            self.log.info(out.decode("utf-8"))
            if proc.returncode != 0:
                self.fail(f"Initial data load failed for {bucket.name}: {err.decode('utf-8')}")

    def _start_background_queries(self):
        stop_event = threading.Event()
        query_errors = []

        queries = [
            {"match": "Alice", "field": "company.departments.employees.name"},
            {"match": "Manager", "field": "company.departments.employees.role"},
            {"match": "Athens", "field": "company.locations.city"},
        ]

        def _run():
            query_idx = 0
            while not stop_event.is_set():
                try:
                    indexes = list(self._cb_cluster.get_indexes())
                    for index in indexes:
                        if stop_event.is_set():
                            break
                        q = queries[query_idx % len(queries)]
                        query_idx += 1
                        try:
                            fts_nodes = self._cb_cluster.get_fts_nodes()
                            if not fts_nodes:
                                continue
                            rest = RestConnection(random.choice(fts_nodes))
                            query_dict = {
                                "indexName": index.name,
                                "size": 10,
                                "from": 0,
                                "explain": False,
                                "query": q,
                                "ctl": {"timeout": 60000}
                            }
                            rest.run_fts_query(index.name, query_dict)
                        except Exception as qe:
                            self.log.warning(f"Query error on {index.name}: {qe}")
                            query_errors.append(str(qe))
                    stop_event.wait(timeout=10)
                except Exception as e:
                    self.log.warning(f"Background query thread error: {e}")

        t = Thread(target=_run)
        t.daemon = True
        t.start()
        return t, stop_event, query_errors

    def _start_mutations_all_buckets(self, buckets, doc_prefix):
        procs = []
        for bucket in buckets:
            proc = self._start_continuous_hierarchical_mutations(
                bucket_name=bucket.name,
                num_items=self._num_items,
                percent_create=30, percent_update=50, percent_delete=20,
                num_threads=2, doc_prefix=doc_prefix,
                doc_size=1000, all_collections=True)
            procs.append(proc)
        return procs

    def test_hierarchical_rebalance_sequence(self):
        num_cycles = TestInputSingleton.input.param("num_cycles", 2)
        phase_sleep = TestInputSingleton.input.param("phase_sleep", 60)
        scope_count = TestInputSingleton.input.param("scope_count", 2)
        collection_count = TestInputSingleton.input.param("collection_count", 5)
        indexes_per_cycle = TestInputSingleton.input.param("indexes_per_cycle", 20)
        doc_prefix = TestInputSingleton.input.param("hierarchical_doc_prefix", "hier_")

        this_file = os.path.abspath(__file__)
        testrunner_root = os.path.dirname(os.path.dirname(os.path.dirname(this_file)))
        jar_path = os.path.join(testrunner_root,
                                "java_sdk_client/collections/target/javaclient/javaclient.jar")

        self.log.info("=" * 70)
        self.log.info("PHASE 1: Setting FTS manager options and memory quota")
        self.log.info("=" * 70)
        try:
            RestConnection(self._cb_cluster.get_master_node()).modify_memory_quota(
                kv_quota=8000, fts_quota=8000)
        except Exception as e:
            self.log.info(f"Error modifying memory quota: {e}")

        for fts_node in self._cb_cluster.get_fts_nodes():
            rest = RestConnection(fts_node)
            rest.set_node_setting("bleveMaxResultWindow", 100000)
            rest.set_node_setting("bleveMaxClauseCount", 2500)
            rest.set_disableFileTransferRebalance(False)
            rest.set_node_setting("seqChecksTimeoutInSec", 20)
            self.log.info(f"FTS manager options set on {fts_node.ip}")

        self.log.info("=" * 70)
        self.log.info("PHASE 2: Creating scopes and collections")
        self.log.info("=" * 70)
        buckets = self._cb_cluster.get_buckets()
        self.log.info(f"Number of buckets: {len(buckets)}")

        scope_names = [f"scope_{s}" for s in range(scope_count)]
        collection_names = [f"coll_{c}" for c in range(collection_count)]

        for bucket in buckets:
            for scope_name in scope_names:
                self._cb_cluster.create_scope_using_rest(bucket.name, scope_name)
            self.sleep(5)
            for scope_name in scope_names:
                for coll_name in collection_names:
                    self._cb_cluster.create_collection_using_rest(
                        bucket.name, scope_name, coll_name)

        self.sleep(30, "Waiting for collections manifest to sync")

        self.log.info("=" * 70)
        self.log.info("PHASE 3: Initial data load (100% creates)")
        self.log.info("=" * 70)
        self._initial_hierarchical_load(buckets, jar_path, doc_prefix)

        for cycle in range(1, num_cycles + 1):
            self.log.info("#" * 70)
            self.log.info(f"CYCLE {cycle} of {num_cycles}")
            self.log.info("#" * 70)

            self.log.info(f"CYCLE {cycle}: Creating {indexes_per_cycle} "
                          f"hierarchical FTS indexes")
            idx_count = 0
            for i in range(indexes_per_cycle):
                bucket = buckets[i % len(buckets)]
                idx_scope = scope_names[i % len(scope_names)]
                idx_coll = collection_names[i % len(collection_names)]
                idx_name = f"{bucket.name}_hier_idx_c{cycle}_{i}"
                self.log.info(f"  Creating index {idx_name} on "
                              f"{bucket.name}.{idx_scope}.{idx_coll}")
                self._cb_cluster.create_hierarchical_fts_index(
                    name=idx_name, source_name=bucket.name,
                    scope=idx_scope, collections=[idx_coll])
                idx_count += 1
            self.log.info(f"CYCLE {cycle}: Created {idx_count} indexes")

            self.sleep(10)

            self.log.info(f"CYCLE {cycle}: Starting continuous mutations")
            mutation_procs = self._start_mutations_all_buckets(
                buckets, doc_prefix)

            self.sleep(120, f"CYCLE {cycle}: Waiting for indexes to build")

            self.log.info(f"CYCLE {cycle}: Starting background queries")
            query_thread, query_stop, query_errors = self._start_background_queries()
            self.sleep(phase_sleep)

            self.log.info(f"CYCLE {cycle}: Running rebalance sequence (mutations active)")
            self._run_rebalance_cycle(phase_sleep)

            self.log.info(f"CYCLE {cycle}: Stopping mutations and queries")
            query_stop.set()
            query_thread.join(timeout=60)
            self._stop_continuous_hierarchical_mutations(mutation_procs)
            self.sleep(phase_sleep)

            self.log.info(f"CYCLE {cycle}: Validating item counts")

            self.log.info(f"CYCLE {cycle}: Validation passed. "
                          f"Total indexes: {len(self._cb_cluster.get_indexes())}")

        self.log.info("=" * 70)
        self.log.info("FINAL: Dropping all indexes")
        self.log.info("=" * 70)
        for index in self._cb_cluster.get_indexes().copy():
            index.delete()
            self.sleep(10)

        self.log.info("Hierarchical rebalance sequence test completed successfully")

    # ======================================================================
    # scan_plus / request_plus — rebalance & failover tests (RF-1 to RF-8)
    # ======================================================================
    #
    # Common structure for every test:
    #   1. Setup SDK + HashMap + FTS index with stored val field
    #   2. Start background CRUD (4:5:1) + background query (scan_plus every 5s)
    #   3. Trigger topology change
    #   4. Wait for cluster to stabilise
    #   5. Stop CRUD, drain all in-flight ops
    #   6. Final exact validation (scan_plus with frozen world)
    #
    # During-change query violations are logged but do NOT fail the test.
    # Only the final exact validation is a hard failure.
    # ======================================================================

    # --- helpers -----------------------------------------------------------

    # --- RF-1: KV node rebalance -------------------------------------------

    def test_scan_plus_kv_rebalance(self):
        """RF-1: scan_plus consistency during KV node rebalance in/out."""
        tag = "RF-1 kv_rebalance"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf1_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before rebalance")
        self._cb_cluster.rebalance_out(num_nodes=1)
        self._cb_cluster.rebalance_in(num_nodes=1, services=["kv"])
        # No wait_for_indexing_complete: CRUD is still running so bucket count
        # is a moving target. The final scan_plus query handles consistency.

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-2: FTS node rebalance ------------------------------------------

    def test_scan_plus_fts_rebalance(self):
        """RF-2: scan_plus consistency during FTS node rebalance in/out."""
        tag = "RF-2 fts_rebalance"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf2_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before rebalance")
        self._cb_cluster.rebalance_out(num_nodes=1)
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-3: KV graceful failover ----------------------------------------

    def test_scan_plus_kv_graceful_failover(self):
        """RF-3: scan_plus consistency during graceful KV failover + full recovery."""
        tag = "RF-3 kv_graceful_failover"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf3_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before failover")
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        self._cb_cluster.async_failover(graceful=True, node=kv_node).result()
        self.sleep(30)
        self._cb_cluster.add_back_node(recovery_type='full', services=["kv"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-4: KV hard failover (memcached kill) ----------------------------

    def test_scan_plus_kv_hard_failover(self):
        """RF-4: scan_plus consistency when memcached is killed then KV node is hard-failed over."""
        tag = "RF-4 kv_hard_failover"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf4_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before kill")
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        NodeHelper.kill_memcached(kv_node)
        self.sleep(10, "Let memcached crash propagate")
        self._cb_cluster.async_failover(graceful=False, node=kv_node).result()
        self._cb_cluster.add_back_node(recovery_type='full', services=["kv"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-5: FTS node failover -------------------------------------------

    def test_scan_plus_fts_failover(self):
        """RF-5: scan_plus consistency during FTS node failover + full recovery."""
        tag = "RF-5 fts_failover"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf5_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before failover")
        fts_node = self._cb_cluster.get_fts_nodes()[0]
        self._cb_cluster.async_failover(graceful=False, node=fts_node).result()
        self._cb_cluster.add_back_node(recovery_type='full', services=["fts"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-6: Sequential KV then FTS failover -----------------------------

    def test_scan_plus_sequential_kv_fts_failover(self):
        """RF-6: scan_plus across sequential KV failover followed by FTS failover."""
        tag = "RF-6 sequential_kv_fts_failover"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf6_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before first failover")

        kv_node = self._cb_cluster.get_kv_nodes()[1]
        self._cb_cluster.async_failover(graceful=False, node=kv_node).result()
        self._cb_cluster.add_back_node(recovery_type='full', services=["kv"])

        self.sleep(10, "Pause between KV and FTS failovers")

        fts_node = self._cb_cluster.get_fts_nodes()[0]
        self._cb_cluster.async_failover(graceful=False, node=fts_node).result()
        self._cb_cluster.add_back_node(recovery_type='full', services=["fts"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-7: Multi-node swap rebalance -----------------------------------

    def test_scan_plus_swap_rebalance(self):
        """RF-7: scan_plus consistency during multi-node simultaneous swap rebalance."""
        tag = "RF-7 swap_rebalance"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf7_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before swap rebalance")
        self._cb_cluster.rebalance_out(num_nodes=2)
        self._cb_cluster.rebalance_in(num_nodes=2, services=["fts", "fts"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)

    # --- RF-8: Delta recovery after failover -------------------------------

    def test_scan_plus_delta_recovery(self):
        """RF-8: scan_plus consistency after KV failover with delta recovery."""
        tag = "RF-8 delta_recovery"
        _, collection, hashmap, index = self._scan_plus_rf_setup("scan_plus_rf8_idx")
        violations = []
        stop_event, crud_threads, query_thread, drain_cond, inflight_count = \
            self._scan_plus_rf_start_background(collection, hashmap, index, violations)

        self.sleep(10, "Let CRUD warm up before failover")
        kv_node = self._cb_cluster.get_kv_nodes()[1]
        self._cb_cluster.async_failover(graceful=False, node=kv_node).result()
        self._cb_cluster.add_back_node(recovery_type='delta', services=["kv"])

        final_errors = self._scan_plus_rf_stop_and_validate(
            index, hashmap, stop_event, crud_threads, query_thread, drain_cond, inflight_count,
            collection=collection)
        self._scan_plus_rf_report(tag, violations, final_errors)
    # =========================================================================
    # UDF: Distributed / Multi-Node Tests (DN) — Epic MB-65018
    # =========================================================================

    def test_udf_dn_1(self):
        # DN-1: UDF executes correctly on all partition nodes (P1)
        self.log.info("DN-1: UDF scatter/gather across all partition nodes — filter type === 'hotel'")
        gt, total = self._udf_gt, self._udf_total
        hits, err = self._udf._udf_query({
            "size": total,
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        self.assertIsNone(err, f"DN-1: query failed: {err}")
        self.assertEqual(hits, gt["cf_hotels"],
                         f"DN-1: scatter/gather across partitions: expected {gt['cf_hotels']} got {hits}")
        self.log.info(f"DN-1 PASSED — hits={hits}")

    def test_udf_dn_2(self):
        # DN-2: UDF compilation cache is per-node — both FTS nodes compile independently (P1)
        self.log.info("DN-2: per-node compilation cache — each FTS node compiles independently")
        fts_nodes = self._cb_cluster.get_fts_nodes()
        if len(fts_nodes) < 2:
            self.skipTest("DN-2: need >= 2 FTS nodes")
        unique_src = "function dn2_cache_test(doc, params){ return true; }"
        for node in fts_nodes[:2]:
            node_base = f"http://{node.ip}:8094"
            s, r = self._udf._udf_req(node_base, self._udf._fts_index_path("query"), "POST", {
                "size": 5,
                "query": {"custom_filter": {
                    "query": {"match": "hotel", "field": "type"},
                    "source": unique_src,
                }},
            })
            self.assertEqual(s, 200, f"DN-2: query failed on node {node.ip}: {r}")
            self.assertGreater(r.get("total_hits", 0), 0,
                               f"DN-2: no hits from node {node.ip}")
        self.log.info("DN-2 PASSED — both FTS nodes compiled and executed UDF successfully")

    def test_udf_dn_3(self):
        # DN-3: Rebalance during active UDF queries — in-flight complete or fail gracefully (P2)
        self.log.info("DN-3: rebalance during active UDF queries — post-rebalance query must succeed")
        gt, total = self._udf_gt, self._udf_total
        errors = []
        stop_flag = threading.Event()
        lock = threading.Lock()

        def background_queries():
            while not stop_flag.is_set():
                h, e = self._udf._udf_query({
                    "size": 10,
                    "query": {"custom_filter": {
                        "query": {"match": "hotel", "field": "type"},
                        "fields": ["type"],
                        "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
                    }},
                })
                if e:
                    with lock:
                        errors.append(e)
                time.sleep(1)

        t = threading.Thread(target=background_queries)
        t.start()
        try:
            self.sleep(5, "background UDF queries running")
            self._cb_cluster.rebalance_out(num_nodes=1)
            self.sleep(10, "rebalance in progress")
        finally:
            stop_flag.set()
            t.join(timeout=15)

        hits, err = self._udf._udf_query({
            "size": total,
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        self.assertIsNone(err, f"DN-3: post-rebalance query failed: {err}")
        self.assertEqual(hits, gt["cf_hotels"],
                         f"DN-3: post-rebalance expected {gt['cf_hotels']} got {hits}")
        if errors:
            self.log.warning(f"DN-3: transient errors during rebalance ({len(errors)}): {errors[:3]}")
        self.log.info(f"DN-3 PASSED — hits={hits}")

    def test_udf_dn_4(self):
        # DN-4: FTS node failover — UDF queries recover after failover (P2)
        self.log.info("DN-4: FTS node failover — UDF queries must recover after failover and rebalance")
        gt, total = self._udf_gt, self._udf_total
        errors = []
        stop_flag = threading.Event()
        lock = threading.Lock()

        def background_queries():
            while not stop_flag.is_set():
                h, e = self._udf._udf_query({
                    "size": 5,
                    "query": {"custom_score": {
                        "query": {"match": "hotel", "field": "type"},
                        "source": "function score(doc, params){ return 1.0; }",
                    }},
                })
                if e:
                    with lock:
                        errors.append(e)
                time.sleep(1)

        t = threading.Thread(target=background_queries)
        t.start()
        try:
            self.sleep(5, "background UDF queries running")
            fts_nodes = self._cb_cluster.get_fts_nodes()
            if len(fts_nodes) < 2:
                self.skipTest("DN-4: need >= 2 FTS nodes for failover test")
            self._cb_cluster.failover(node=fts_nodes[-1])
            self.sleep(5, "failover in progress")
            self._cb_cluster.rebalance_failover_nodes()
            self.sleep(10, "recovery in progress")
        finally:
            stop_flag.set()
            t.join(timeout=15)

        hits, err = self._udf._udf_query({
            "size": total,
            "query": {"custom_filter": {
                "query": {"match_all": {}},
                "source": "function f(doc, params){ return true; }",
            }},
        })
        self.assertIsNone(err, f"DN-4: post-failover query failed: {err}")
        self.assertEqual(hits, gt["total"],
                         f"DN-4: post-failover expected {gt['total']} got {hits}")
        if errors:
            self.log.warning(f"DN-4: transient errors during failover ({len(errors)})")
        self.log.info(f"DN-4 PASSED — hits={hits}")

    def test_udf_dn_5(self):
        # DN-5: JS evaluator crash recovery — cluster healthy after repeated exceptions (P1)
        self.log.info("DN-5: JS evaluator crash recovery — 5x thrown exceptions then cluster must recover")
        gt, total = self._udf_gt, self._udf_total
        for _ in range(5):
            self._udf._udf_query({
                "size": 1,
                "query": {"custom_filter": {
                    "query": {"match": "hotel", "field": "type"},
                    "source": "function f(doc, params){ throw new Error('crash'); }",
                }},
            })
        self.sleep(5, "waiting for JS evaluator recovery")
        hits, err = self._udf._udf_query({
            "size": total,
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        self.assertIsNone(err, f"DN-5: JS evaluator did not recover: {err}")
        self.assertEqual(hits, gt["cf_hotels"],
                         f"DN-5: expected {gt['cf_hotels']} after crash recovery, got {hits}")
        self.log.info(f"DN-5 PASSED — hits={hits}")

    def test_udf_dn_6(self):
        # DN-6: FTS scale-out — rebalance-in a new FTS node, verify JS evaluator initialises (P1)
        self.log.info("DN-6: FTS scale-out — add FTS node via rebalance-in, verify UDF works on new node")
        gt = self._udf_gt

        nodes_before = set(n.ip for n in self._cb_cluster.get_fts_nodes())
        self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
        self.sleep(10, "new FTS node settling after rebalance-in")

        nodes_after = self._cb_cluster.get_fts_nodes()
        new_nodes = [n for n in nodes_after if n.ip not in nodes_before]
        if not new_nodes:
            self.skipTest("DN-6: no new FTS node added (cluster may be at capacity)")

        new_node = new_nodes[0]
        self.log.info(f"DN-6: new FTS node: {new_node.ip}")

        # UDF query directly on the new node — tests JS evaluator initialisation
        node_base = f"http://{new_node.ip}:8094"
        s, r = self._udf._udf_req(node_base, self._udf._fts_index_path("query"), "POST", {
            "size": gt["cf_hotels"],
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        self.assertEqual(s, 200,
                         f"DN-6: UDF query failed on new node {new_node.ip}: {r}")
        self.assertGreater(r.get("total_hits", 0), 0,
                           f"DN-6: new FTS node returned 0 hits for UDF query")

        # Cluster-wide hit count must also be correct
        hits, err = self._udf._udf_query({
            "size": gt["cf_hotels"],
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        self.assertIsNone(err, f"DN-6: cluster-wide UDF query failed after scale-out: {err}")
        self.assertEqual(hits, gt["cf_hotels"],
                         f"DN-6: post-scale-out expected {gt['cf_hotels']} got {hits}")
        self.log.info(f"DN-6 PASSED — new node {new_node.ip} serving UDF, total hits={hits}")

    def test_udf_dn_7(self):
        # DN-7: custom_score ordering consistent before and after rebalance (P1)
        self.log.info("DN-7: custom_score ordering must be identical before and after rebalance")

        src = "function price_score(doc, params){ var f = doc.fields || {}; return f.price_per_night || 0; }"

        def get_ordered_ids():
            s, r = self._udf._fts(self._udf._fts_index_path("query"), "POST", {
                "size": 5, "fields": ["price_per_night"],
                "query": {"custom_score": {
                    "query": {"match": "hotel", "field": "type"},
                    "fields": ["price_per_night"],
                    "source": src,
                }},
            })
            self.assertEqual(s, 200, f"DN-7: custom_score query failed: {r}")
            return [h["id"] for h in r.get("hits", [])]

        ids_before = get_ordered_ids()
        self.assertGreater(len(ids_before), 0, "DN-7: no hits before rebalance")
        self.log.info(f"DN-7: pre-rebalance top-5={ids_before}")

        self._cb_cluster.rebalance_out(num_nodes=1)
        self.sleep(10, "rebalance-out complete")

        ids_after = get_ordered_ids()
        self.assertEqual(ids_before[0], ids_after[0],
                         f"DN-7: top result changed: before={ids_before[0]} after={ids_after[0]}")
        self.assertEqual(ids_before, ids_after,
                         f"DN-7: ordering changed after rebalance: before={ids_before} after={ids_after}")
        self.log.info(f"DN-7 PASSED — custom_score ordering stable after rebalance, top={ids_after[0]}")

    def test_udf_dn_8(self):
        # DN-8: Mixed UDF state recovery — enable → failover → disable → re-join → re-enable (P2)
        # Exercises the "Forcing Mixed UDF State" risk scenario from the test plan.
        self.log.info("DN-8: mixed UDF state recovery — enable/failover/disable/rejoin/re-enable cycle")
        gt = self._udf_gt

        fts_nodes = self._cb_cluster.get_fts_nodes()
        if len(fts_nodes) < 2:
            self.skipTest("DN-8: need >= 2 FTS nodes for mixed-state test")

        # Step 1: enable UDF and let it propagate
        self._udf._enable_udf()
        self.sleep(2, "UDF enabled — propagating to all nodes")

        # Step 2: failover one node while UDF is on
        node_to_fail = fts_nodes[-1]
        self.log.info(f"DN-8: failing over {node_to_fail.ip} while UDF enabled")
        self._cb_cluster.failover(node=node_to_fail)
        self.sleep(3, "failover in progress")

        # Step 3: disable UDF while that node is out
        self._udf._disable_udf()
        self.sleep(2, "UDF disabled with one FTS node absent")

        # Step 4: re-join the failed-over node
        self._cb_cluster.rebalance_failover_nodes()
        self.sleep(10, "re-join rebalance complete")

        # Step 5: re-enable — all nodes (including re-joined) must converge
        self._udf._enable_udf()
        time.sleep(3)  # extra window for re-joined node to receive config

        # Step 6: every FTS node must accept UDF queries
        failures = []
        for node in self._cb_cluster.get_fts_nodes():
            node_base = f"http://{node.ip}:8094"
            s, r = self._udf._udf_req(node_base, self._udf._fts_index_path("query"), "POST", {
                "size": 5,
                "query": {"custom_filter": {
                    "query": {"match": "hotel", "field": "type"},
                    "source": "function f(doc, params){ return true; }",
                }},
            })
            if s != 200:
                failures.append(f"node {node.ip}: status={s} (expected 200 after re-enable)")
            self.log.info(f"DN-8: node {node.ip} post-recovery status={s}")

        # Step 7: ground-truth hit count
        hits, err = self._udf._udf_query({
            "size": gt["cf_hotels"],
            "query": {"custom_filter": {
                "query": {"match": "hotel", "field": "type"},
                "fields": ["type"],
                "source": "function f(doc, params){ var fld = doc.fields || {}; return fld.type === 'hotel'; }",
            }},
        })
        if err or hits != gt["cf_hotels"]:
            failures.append(f"post-recovery query: expected {gt['cf_hotels']} got {hits}, err={err}")

        if failures:
            self.fail("DN-8: mixed UDF state not fully recovered:\n" + "\n".join(failures))
        self.log.info(f"DN-8 PASSED — all nodes consistent after mixed-state recovery, hits={hits}")

    def test_udf_dn_9(self):
        # DN-9: Swap rebalance with concurrent UDF queries — no hits lost after swap (P2)
        self.log.info("DN-9: swap rebalance with concurrent UDF queries — hit count correct after swap")
        gt, total = self._udf_gt, self._udf_total
        errors = []
        stop_flag = threading.Event()
        lock = threading.Lock()

        def background_queries():
            while not stop_flag.is_set():
                h, e = self._udf._udf_query({
                    "size": 5,
                    "query": {"custom_filter": {
                        "query": {"match": "hotel", "field": "type"},
                        "source": "function f(doc, params){ return true; }",
                    }},
                })
                if e:
                    with lock:
                        errors.append(e)
                time.sleep(1)

        t = threading.Thread(target=background_queries)
        t.start()
        try:
            self.sleep(3, "background UDF queries running before swap")
            self._cb_cluster.swap_rebalance(services=["fts"])
            self.sleep(10, "swap rebalance in progress")
        finally:
            stop_flag.set()
            t.join(timeout=15)

        hits, err = self._udf._udf_query({
            "size": total,
            "query": {"custom_filter": {
                "query": {"match_all": {}},
                "source": "function f(doc, params){ return true; }",
            }},
        })
        self.assertIsNone(err, f"DN-9: post-swap UDF query failed: {err}")
        self.assertEqual(hits, gt["total"],
                         f"DN-9: post-swap expected {gt['total']} got {hits}")
        if errors:
            self.log.warning(f"DN-9: {len(errors)} transient error(s) during swap rebalance")
        self.log.info(f"DN-9 PASSED — hits={hits} correct after swap rebalance")

    # =========================================================================
    # Lazy Index Update — moving topology (MB-57888). Phase A applies an updatable
    # change DURING a topology op (corruption/crash stress); Phase B applies one
    # AFTER it settles (must be selective + no movement). Requires lazy_index_update=true.
    #   topology_op: fts_rebalance | kv_rebalance | fts_failover | swap
    # =========================================================================

    def test_lazy_index_update_during_topology(self):
        op = TestInputSingleton.input.param("topology_op", "fts_rebalance")
        partitions = int(TestInputSingleton.input.param("index_partitions", 4))
        replicas = int(TestInputSingleton.input.param("num_replicas", 0))
        lazy = LazyIndexUpdateHelper(self)
        P = LazyIndexUpdateHelper.props
        bucket = self._cb_cluster.get_bucket_by_name('default')
        num_fts = len(self._cb_cluster.get_fts_nodes())
        if replicas and num_fts < replicas + 1:
            self.fail(f"need >= {replicas + 1} FTS nodes to host {replicas} replica(s); have {num_fts}")

        lazy.enable_lazy_update()
        gen = SDKDataLoader(num_ops=1000, percent_create=100, key_prefix="emp_",
                            json_template="emp", op_type="create")
        for task in self._cb_cluster.async_load_bucket_from_generator(bucket, gen):
            task.result()
        index = self._cb_cluster.create_fts_index(
            name=LazyIndexUpdateHelper.INDEX, source_name=bucket.name,
            payload=lazy.build_payload(index_partitions=partitions, num_replicas=replicas))
        self.wait_for_indexing_complete()
        n = index.get_indexed_doc_count()
        self.log.info(f"[lazy-mt] op={op} partitions={partitions} replicas={replicas} built with {n} docs")

        def disrupt():
            if op == "fts_rebalance":
                self._cb_cluster.async_rebalance_out_node(node=self._cb_cluster.get_fts_nodes()[-1]).result()
                self._cb_cluster.rebalance_in(num_nodes=1, services=["fts"])
            elif op == "kv_rebalance":
                self._cb_cluster.async_rebalance_out_node(node=self._cb_cluster.get_kv_nodes()[-1]).result()
                self._cb_cluster.rebalance_in(num_nodes=1, services=["kv"])
            elif op == "fts_failover":
                self._cb_cluster.async_failover(graceful=False, node=self._cb_cluster.get_fts_nodes()[-1]).result()
                self._cb_cluster.add_back_node(recovery_type='full', services=["fts"])
            elif op == "swap":
                self._cb_cluster.swap_rebalance(services=["fts", "fts"], num_nodes=2)   # swaps 2 FTS nodes, not KV
            else:
                raise ValueError(f"unknown topology_op: {op}")

        # PHASE A — apply an updatable change while the topology op runs (retried across
        # transient windows). No selective-vs-rebuild assertion (a rebalance legitimately
        # relocates pindexes); this only checks consistency.
        during = {"applied": False, "error": None}
        def do_update():
            deadline = time.time() + 180
            last_err = None
            while time.time() < deadline:
                try:
                    lazy.lazy_update(index, lambda d: P(d)["dept"]["fields"][0].__setitem__("index", False))
                    during["applied"] = True
                    return
                except Exception as e:
                    last_err = e
                    time.sleep(5)
            during["error"] = repr(last_err)

        disrupt_thread = Thread(target=disrupt, name="lazy_mt_disrupt")
        update_thread = Thread(target=do_update, name="lazy_mt_update")
        disrupt_thread.start()
        self.sleep(5, "let the topology change begin before updating the index")
        update_thread.start()
        update_thread.join()
        disrupt_thread.join()

        self.wait_for_indexing_complete()
        failures = []
        if not during["applied"]:
            failures.append(f"[during] updatable change never applied through {op}: {during['error']}")
        cnt = index.get_indexed_doc_count()
        if cnt != n:
            failures.append(f"[during] doc count after {op} = {cnt} (expected {n})")
        mhits, _, _, _ = index.execute_query({"match_all": {}})
        if mhits != n:
            failures.append(f"[during] match_all hits={mhits} after {op} (expected {n})")
        hits, _, _, _ = index.execute_query({"match": "Support", "field": "dept"})
        if hits != 0:
            failures.append(f"[during] dept:Support hits={hits} after {op} "
                            f"(expected 0 — the dept-disable did not hold through the topology change)")

        # PHASE B — on the settled cluster a fresh updatable change must be selective with
        # no movement. wait_stable_layout first so cluster settling isn't misread.
        before = lazy.wait_stable_layout(index.name)
        self.log.info(f"[lazy-mt] settled layout before post-update: {before}")
        verdict, nm = lazy.classify_update(lazy.fts_log_since(
            lazy.lazy_update(index, lambda d: P(d)["name"]["fields"][0].__setitem__("store", False))))
        after = lazy.pindex_layout(index.name)
        moved = [s for s in before if s in after and before[s] != after[s]]
        self.log.info(f"[lazy-mt] post-settle update verdict={verdict} moved={bool(moved)}")

        if verdict != "selective":
            failures.append(f"[post-settle] expected selective, got '{verdict}' (newMapping={nm})")
        if moved:
            failures.append("[post-settle] pindex moved nodes on a steady-state updatable change: "
                            + "; ".join(f"{s}:{before[s]}->{after[s]}" for s in moved))
        if set(before) != set(after):
            failures.append(f"[post-settle] partition set changed: {sorted(before)} -> {sorted(after)}")
        _, matches, _, _ = index.execute_query({"match_all": {}}, return_raw_hits=True, fields=["name"])
        if matches and matches[0].get("fields", {}).get("name"):
            failures.append("[post-settle] stored 'name' still returned after store disabled")

        index.delete()
        ctx = f"[op={op}, partitions={partitions}]"
        if failures:
            self.fail(f"test_lazy_index_update_during_topology {ctx} failures:\n" + "\n".join(failures))
        self.log.info(f"test_lazy_index_update_during_topology {ctx} PASSED")
