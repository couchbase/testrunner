"""
gsi_encryption_at_rest_bhive_dropkey.py: QE coverage for MB-73573
("Bhive slice.DropKey Force recovery point for no mutation workload").

When a bhive (vector) index's bucket DEK is rotated and the old DEK expires,
the indexer must drop the old key. handleEncryptionDropKey waits for up to
max_disksnaps+2 (default 4+2=6) recovery points (RPs) per bhive slice so that
RPs still referencing the old key get cleaned up by cleanupOldRecoveryPoints.
RPs are only created by a flush/commit, so a keyspace with no mutation
workload never created one and the drop hung forever. The fix forces
periodic FORCE_COMMIT_BHIVE commits (indexer.timekeeper.forceCommitInterval)
on quiescent keyspaces of the bucket with a bhive index while the wait is
outstanding, in MAINT_STREAM and INIT_STREAM, and persists one taken with an
open OSO snapshot as DISK_SNAP_OSO.

An upstream Go functional test (TestIndexEncryptionBhiveDropKeyIdleBucket)
covers only the simplest case (idle MAINT_STREAM). This file covers:
  1. DropKey with no mutations on MAINT_STREAM
  2. DropKey with slow INIT_STREAM (OSO off)
  3. DropKey with slow INIT_STREAM + OSO
  4. DropKey with indexer.recovery.max_disksnaps varied

Every variant asserts, from indexer.log, that the RP wait started for this
bucket with max_disksnaps+2 RPs, that FORCE_COMMIT_BHIVE fired in the intended
stream, and that the old key left GetInUseKeys within
forceCommitInterval x (max_disksnaps+2) plus slack.
"""

import re
import time

from couchbase_helper.documentgenerator import SDKDataLoader
from membase.api.rest_client import RestConnection
from lib.remote.remote_util import RemoteMachineShellConnection
from .gsi_encryption_helpers import GSIEncryptionAtRestBase
from .base_gsi import BaseSecondaryIndexingTests


class GSIEncryptionAtRestBhiveDropKey(GSIEncryptionAtRestBase, BaseSecondaryIndexingTests):

    # Restored in tearDown for every setting a test changed.
    INDEXER_SETTING_DEFAULTS = {
        "indexer.timekeeper.forceCommitInterval": 300000,
        "indexer.build.enableOSO": True,
        "indexer.settings.persisted_snapshot_init_build.moi.interval": 600000,
        "indexer.recovery.max_disksnaps": 4,
        "indexer.stream_reader.moi.syncBatchInterval": 3,
    }

    def setUp(self):
        self.skip_corruption_checks = False
        super(GSIEncryptionAtRestBhiveDropKey, self).setUp()
        self.log.info("==============  GSIEncryptionAtRestBhiveDropKey setup has started ==============")
        self.rest.delete_all_buckets()
        self.json_template = self.input.param("json_template", "MSMARCOSiftEmbeddingProduct")
        self.num_of_docs_per_collection = self.input.param("num_of_docs_per_collection", 50000)
        self.index_online_timeout = self.input.param("index_online_timeout", 1200)
        self.force_commit_interval_ms = self.input.param("force_commit_interval_ms", 120000)
        self.max_disksnaps = self.input.param("max_disksnaps", 4)
        self.dropkey_slack_seconds = self.input.param("dropkey_slack_seconds", 300)
        self.init_build_persist_interval_ms = self.input.param("init_build_persist_interval_ms", 86400000)
        self.init_sync_batch_interval_ms = self.input.param("init_sync_batch_interval_ms", 5000)
        self.dek_rotation_interval_seconds = self.input.param("dek_rotation_interval_seconds", 60)
        self.dek_lifetime_seconds = self.input.param("dek_lifetime_seconds", 60)
        self._changed_settings = {}
        self._log_paths = {}
        self.log.info("==============  GSIEncryptionAtRestBhiveDropKey setup has completed ==============")

    def tearDown(self):
        # basetestcase.setUp calls tearDown before this class's setUp has run
        for key, node in getattr(self, "_changed_settings", {}).items():
            try:
                RestConnection(node).set_index_settings({key: self.INDEXER_SETTING_DEFAULTS[key]})
            except Exception as ex:
                self.log.warning(f"tearDown: failed to revert {key}: {ex}")
        # an index still building fails the cleanup rebalance of the next test
        if hasattr(self, "_changed_settings"):
            try:
                self.drop_all_indexes()
            except Exception as ex:
                self.log.warning(f"tearDown: failed to drop indexes: {ex}")
        self.log.info("==============  GSIEncryptionAtRestBhiveDropKey tearDown has started ==============")
        super(GSIEncryptionAtRestBhiveDropKey, self).tearDown()
        self.log.info("==============  GSIEncryptionAtRestBhiveDropKey tearDown has completed ==============")

    def suite_setUp(self):
        super(GSIEncryptionAtRestBhiveDropKey, self).suite_setUp()

    def suite_tearDown(self):
        super(GSIEncryptionAtRestBhiveDropKey, self).suite_tearDown()

    # ------------------------------------------------------------------
    # Shared helpers
    # ------------------------------------------------------------------

    def _set_indexer_setting(self, index_nodes, key, value):
        RestConnection(index_nodes[0]).set_index_settings({key: value})
        self._changed_settings[key] = index_nodes[0]
        self.log.info(f"Set {key}={value}")

    def _pin_test_settings(self, index_nodes):
        self._set_indexer_setting(index_nodes, "indexer.timekeeper.forceCommitInterval",
                                  self.force_commit_interval_ms)
        self._set_indexer_setting(index_nodes, "indexer.recovery.max_disksnaps", self.max_disksnaps)

    def _slow_init_stream(self, index_nodes):
        """Forced commits are only issued while a keyspace is quiescent, i.e. no
        new stability TS is due and no flush is in progress. New TS come from
        the stream reader's sync messages, every syncBatchInterval (3ms), so a
        building INIT_STREAM is never quiescent. A longer interval, read when
        the stream reader is created on stream open, leaves the INIT_STREAM
        quiescent between syncs while the build goes on. The init build disk
        snapshot is pushed out so that forced commits are the only RPs."""
        self._set_indexer_setting(index_nodes, "indexer.settings.persisted_snapshot_init_build.moi.interval",
                                  self.init_build_persist_interval_ms)
        self._set_indexer_setting(index_nodes, "indexer.stream_reader.moi.syncBatchInterval",
                                  self.init_sync_batch_interval_ms)

    def _restore_sync_batch_interval(self, index_nodes):
        # so that the MAINT_STREAM reader opened at build done gets the default
        key = "indexer.stream_reader.moi.syncBatchInterval"
        self._set_indexer_setting(index_nodes, key, self.INDEXER_SETTING_DEFAULTS[key])

    def _enable_kv_oso_backfill(self, bucket_name):
        """KV's default dcp_oso_backfill=auto only backfills a collection in OSO
        if it holds under 4% of the vbucket items (large values), so it is never
        used for a collection holding all of them. The setting is per bucket and
        not persisted, so it is set on the newly created bucket."""
        bucket = self.rest.get_bucket(bucket_name)
        for node in self.get_nodes_from_services_map(service_type="kv", get_all_nodes=True):
            shell = RemoteMachineShellConnection(node)
            try:
                output, error = shell.execute_cbepctl(bucket, "", "set dcp_param", "dcp_oso_backfill", "enabled",
                                                      cbadmin_user=node.rest_username,
                                                      cbadmin_password=node.rest_password)
            finally:
                shell.disconnect()
            self.assertIn("set dcp_oso_backfill to enabled", output,
                          f"Failed to enable OSO backfill for {bucket_name} on {node.ip}: {output} {error}")

    def _dropkey_timeout(self):
        """The RP wait takes at most max_disksnaps+2 forced commits, one
        forceCommitInterval apart; the old DEK also has to expire first."""
        return ((self.force_commit_interval_ms // 1000) * (self.max_disksnaps + 2)
                + self.dek_lifetime_seconds + self.dropkey_slack_seconds)

    def _load_docs(self, bucket_name, scope="_default", collection="_default"):
        # MSMARCOSiftEmbeddingProduct is only supported by the magma doc loader;
        # the java_sdk_client jar NPEs on it per batch yet exits 0 (zero docs).
        gen_create = SDKDataLoader(
            num_ops=self.num_of_docs_per_collection, percent_create=100,
            percent_update=0, percent_delete=0,
            scope=scope, collection=collection,
            json_template=self.json_template, output=True,
            username=self.username, password=self.password
        )
        task = self.cluster.async_load_gen_docs(
            self.master, bucket=bucket_name, generator=gen_create, use_magma_loader=True
        )
        task.result()
        self._wait_for_item_count(bucket_name, self.num_of_docs_per_collection)

    def _wait_for_item_count(self, bucket_name, expected, timeout=300):
        deadline = time.time() + timeout
        count = None
        while time.time() < deadline:
            count = self.rest.get_buckets_itemCount().get(bucket_name, 0)
            if count >= expected:
                self.log.info(f"Bucket {bucket_name} has {count} items (expected {expected})")
                return
            self.sleep(10, f"Waiting for {expected} items in {bucket_name} (have {count})")
        self.fail(f"Doc load incomplete: bucket {bucket_name} has {count} items, expected {expected}")

    def _create_single_bhive_index(self, namespace, index_nodes, prefix, wait_for_build=True):
        """Create one dense BHIVE vector index on namespace.

        bhive_index must be passed explicitly to get_index_definition_list /
        get_create_index_list — it is not inferred from json_template, so the
        generic create_indexes_on_namespace() helper (which never passes it)
        would silently create a composite, not bhive, index here.

        A non-deferred CREATE INDEX blocks until the index is active, so with
        wait_for_build=False the index is created deferred and then BUILD INDEX
        (which returns as soon as the build is accepted) is issued, leaving the
        build running in INIT_STREAM when this returns.

        Returns (select_queries, index_names).
        """
        deploy_nodes = [f"{node.ip}:{self.node_port}" for node in index_nodes]
        query_node = self.get_nodes_from_services_map(service_type="n1ql")
        definitions = self.gsi_util_obj.get_index_definition_list(
            dataset=self.json_template,
            prefix=prefix,
            similarity=self.similarity,
            scan_nprobes=self.scan_nprobes,
            quantization_algo_description_vector=self.quantization_algo_description_vector,
            description_dimension=self.dimension,
            bhive_index=True,
            skip_primary=True
        )
        # An ANN scan only uses a vector index when it has a LIMIT, and
        # get_index_definition_list leaves limit unset (bhive_e2e_tests precedent).
        select_queries = set(self.gsi_util_obj.get_select_queries(
            definition_list=definitions, namespace=namespace, limit=self.scan_limit
        ))
        create_queries = self.gsi_util_obj.get_create_index_list(
            definition_list=definitions, namespace=namespace,
            num_replica=self.num_index_replica, deploy_node_info=deploy_nodes,
            defer_build=not wait_for_build, bhive_index=True
        )
        # create_gsi_indexes swallows query errors, so a failed CREATE
        # (e.g. vector training error) is caught by the status check below.
        self.gsi_util_obj.create_gsi_indexes(
            create_queries=create_queries, database=namespace, query_node=query_node
        )
        if not wait_for_build:
            self.gsi_util_obj.build_indexes(
                definition_list=definitions, namespace=namespace, query_node=query_node
            )
        index_names = [d.index_name for d in definitions]
        bucket = namespace.split(":")[-1].split(".")[0]
        # /indexStatus is refreshed periodically by ns_server, so a just-created
        # index may not be listed yet.
        deadline = time.time() + 60
        while True:
            status_map = self.rest.get_index_status().get(bucket, {})
            statuses = {name: status_map.get(name, {}).get("status") for name in index_names}
            errored = [name for name, status in statuses.items() if status == "Error"]
            if errored:
                self.fail(f"Index creation failed for {errored}: "
                          f"{[status_map.get(name) for name in errored]}")
            if None not in statuses.values():
                break
            if time.time() > deadline:
                self.fail(f"Indexes not listed in index status 60s after create: {statuses}")
            self.sleep(5, f"Waiting for created indexes to show in index status: {statuses}")
        return select_queries, index_names

    def _get_index_host_node(self, bucket, index_name, index_nodes):
        """The index node hosting the (non-replica) instance of index_name.

        Index stats (:9102/stats) are node-local and a replica is reported as
        'name (replica N)', so per-index stats must be read from this node.
        """
        host = self.rest.get_index_status()[bucket][index_name]["hosts"]
        host_ip = host.split(":")[0]
        for node in index_nodes:
            if node.ip == host_ip:
                return node
        self.fail(f"Host {host} of index {index_name} not among index nodes "
                  f"{[n.ip for n in index_nodes]}")

    def _wait_until_building(self, bucket, index_name, index_node, timeout=1200):
        """Poll until the index is observed 'Building' (INIT_STREAM); False if
        it is past that ('Graph Building'/'Ready') first. Training precedes
        'Building' for vector indexes, hence the long timeout."""
        deadline = time.time() + timeout
        last_status = None
        while time.time() < deadline:
            index_map = RestConnection(index_node).get_index_status()
            last_status = index_map.get(bucket, {}).get(index_name, {}).get("status")
            if last_status == "Building":
                return True
            if last_status in ("Graph Building", "Ready"):
                return False
            if last_status == "Error":
                self.fail(f"Index {index_name} went into Error: {index_map.get(bucket, {}).get(index_name)}")
            self.sleep(2, f"Waiting for index {index_name} to start building (status={last_status})")
        self.log.warning(f"Index {index_name} never observed as 'Building' within {timeout}s "
                          f"(last status={last_status})")
        return False

    def _get_num_commits(self, index_node, bucket, index_name):
        stats = RestConnection(index_node).get_index_stats()
        return stats.get(bucket, {}).get(index_name, {}).get("num_commits", 0)

    def _log_lines(self, nodes, log_filter, log_name="indexer.log"):
        """{node ip: output lines of `zcat <log_name>* | log_filter`} per node."""
        lines = {}
        for node in nodes:
            if node.ip not in self._log_paths:
                self._log_paths[node.ip] = self.gsi_encryption_helper.get_log_path(node)
            shell = RemoteMachineShellConnection(node)
            try:
                output, _ = shell.execute_command(
                    f"zcat -f {self._log_paths[node.ip]}/{log_name}* 2>/dev/null | {log_filter}")
            finally:
                shell.disconnect()
            lines[node.ip] = [line.strip() for line in output if line.strip()]
        return lines

    def _grep_log(self, nodes, pattern, log_name="indexer.log"):
        return self._log_lines(nodes, f"grep -- '{pattern}'", log_name)

    @staticmethod
    def _new_lines(before, after):
        """Lines in after but not in before, per node. Logs are cumulative for
        the suite, and every line carries a timestamp."""
        return {ip: [line for line in lines if line not in set(before.get(ip, []))]
                for ip, lines in after.items()}

    def _open_stream_lines(self, index_nodes):
        """One "<timestamp> <stream> <keyspaceId> <enableOSO>" line per
        MutationMgr::handleOpenStream, whose message is logged over several lines."""
        return self._log_lines(
            index_nodes,
            "awk '/MutationMgr::handleOpenStream/ {b=1; t=$1; s=\"\"; k=\"\"} "
            "b && /^[ \\t]*Stream: / {s=$2} "
            "b && /^[ \\t]*KeyspaceId: / {k=$2} "
            "b && /^[ \\t]*EnableOSO: / {print t, s, k, $2; b=0}'")

    def _assert_init_stream_oso(self, before, index_nodes, keyspace, enabled, label):
        new = self._new_lines(before, self._open_stream_lines(index_nodes))
        flags = [line.split()[3] for lines in new.values() for line in lines
                 if line.split()[1:3] == ["INIT_STREAM", keyspace]]
        self.log.info(f"{label}INIT_STREAM {keyspace} opened with EnableOSO {flags}")
        self.assertTrue(flags, f"{label}No MutationMgr::handleOpenStream for INIT_STREAM {keyspace}")
        self.assertEqual(set(flags), {str(enabled).lower()},
                         f"{label}INIT_STREAM {keyspace} EnableOSO should be {enabled}: {flags}")

    def _oso_recovery_point_lines(self, index_nodes, bucket_name):
        # A bhive snapshot logs its TS, whose first line has the snapType. With
        # the init build disk snapshot pushed out, only a FORCE_COMMIT_BHIVE
        # taken with an open OSO snapshot is persisted as DISK_SNAP_OSO.
        return self._grep_log(index_nodes, f"bhiveSlice::OpenSnapshot .*Creating New Snapshot "
                                           f".*bucket: {bucket_name}, .*snapType DISK_SNAP_OSO OpenOSOSnap true")

    def _assert_oso_recovery_point(self, before, index_nodes, bucket_name, label):
        new = self._new_lines(before, self._oso_recovery_point_lines(index_nodes, bucket_name))
        count = sum(len(lines) for lines in new.values())
        self.log.info(f"{label}{count} bhive snapshots persisted as DISK_SNAP_OSO")
        self.assertGreater(count, 0,
                           f"{label}No forced commit was taken with an open OSO snapshot "
                           f"(DISK_SNAP_OSO), so the OSO path of the fix was not exercised. The first "
                           f"forced commit is one forceCommitInterval after stream open, so the OSO "
                           f"build must outlast it: increase num_of_docs_per_collection")

    def _rp_wait_lines(self, index_nodes, bucket_name, stream, keyspace):
        tag = "{service_bucket %s}" % self.rest.get_bucket_json(bucket_name)['uuid']
        patterns = {
            "wait": f"handleEncryptionDropKey waiting for up to [0-9]* RP creations post DropKeys for {tag}",
            "rp": f"handleEncryptionDropKey post-DropKeys RP creation [0-9]*/[0-9]* complete for {tag}",
            "forced": f"Timekeeper:: {stream} {keyspace} Forcing Overdue Commit SnapType FORCE_COMMIT_BHIVE",
        }
        return {name: self._grep_log(index_nodes, pattern) for name, pattern in patterns.items()}

    def _assert_rp_wait(self, before, index_nodes, bucket_name, stream, keyspace, label):
        """The drop key's RP wait started for max_disksnaps+2 RPs, no wait went
        past that, and FORCE_COMMIT_BHIVE fired for keyspace in stream."""
        after = self._rp_wait_lines(index_nodes, bucket_name, stream, keyspace)
        new = {name: self._new_lines(before[name], after[name]) for name in after}
        num_rp_waits = self.max_disksnaps + 2

        waits = [int(re.search(r"waiting for up to (\d+) RP", line).group(1))
                 for lines in new["wait"].values() for line in lines]
        self.log.info(f"{label}RP waits started: {waits}")
        self.assertTrue(waits, f"{label}handleEncryptionDropKey RP wait never started for {bucket_name}")
        self.assertEqual(set(waits), {num_rp_waits},
                         f"{label}RP wait should be for max_disksnaps+2={num_rp_waits} RPs: {waits}")

        for ip, lines in new["rp"].items():
            totals = {int(re.search(r"RP creation \d+/(\d+)", line).group(1)) for line in lines}
            self.assertTrue(totals <= {num_rp_waits},
                            f"{label}{ip}: RP creation lines not out of {num_rp_waits}: {lines}")
            self.assertLessEqual(len(lines), num_rp_waits * len(new["wait"][ip]),
                                 f"{label}{ip}: more than {num_rp_waits} RP creations per wait: {lines}")

        forced = [line for lines in new["forced"].values() for line in lines]
        self.log.info(f"{label}{len(forced)} FORCE_COMMIT_BHIVE commits for {stream} {keyspace}")
        self.assertTrue(forced, f"{label}No FORCE_COMMIT_BHIVE commit for {stream} {keyspace}")

    def _assert_idle_keyspace_does_not_commit(self, index_node, bucket_name, index_name, label):
        """With no drop key in progress an idle keyspace must not commit, so the
        RPs of the drop key wait can only come from forced commits."""
        before = self._get_num_commits(index_node, bucket_name, index_name)
        self.sleep(self.force_commit_interval_ms // 1000 + 30, f"{label}Idle interval")
        after = self._get_num_commits(index_node, bucket_name, index_name)
        self.assertEqual(after, before,
                         f"{label}Idle keyspace committed without a drop key in progress: "
                         f"num_commits {before} -> {after}")
        return after

    def _scan_row_counts(self, select_queries):
        return {query: len(self.run_cbq_query(query=query, scan_consistency='request_plus').get('results', []))
                for query in select_queries}

    def _get_bucket_key_ids(self, index_nodes, bucket_name):
        """Key IDs in use for bucket_name's "{service_bucket <uuid>}" entry,
        unioned across index nodes; None if any node did not answer.

        GetInUseKeys also lists config/log keys and keys still held for
        buckets dropped by earlier tests, none of which this test rotates.
        """
        per_node = self.gsi_encryption_helper.build_per_node_bucket_key_map(index_nodes, [bucket_name])
        key_ids = set()
        for node in index_nodes:
            bucket_entry = per_node.get(node.ip, {}).get(bucket_name)
            if not bucket_entry or not bucket_entry["uuid"]:
                return None
            key_ids.update(bucket_entry["key_ids"])
        return key_ids

    def _poll_bucket_key_ids(self, index_nodes, bucket_name, done, timeout, what, label=""):
        deadline = time.time() + timeout
        key_ids = None
        while time.time() < deadline:
            key_ids = self._get_bucket_key_ids(index_nodes, bucket_name)
            if key_ids is not None and done(key_ids):
                return key_ids
            self.sleep(15, f"{label}Waiting for {what} (bucket {bucket_name} key IDs: {key_ids})")
        self.fail(f"{label}Timed out after {timeout}s waiting for {what} "
                  f"(bucket {bucket_name} key IDs: {key_ids})")

    def _trigger_dropkey_and_wait(self, bucket_name, key_id, index_nodes, label=""):
        """Rotate+expire the bucket DEK and wait until the old key is fully
        dropped from every index node's GetInUseKeys — the actual MB-73573
        pass/fail signal.

        The "new key appears" phase is DEK rotation, governed by
        dek_rotation_interval_seconds and unrelated to the bug. The "old key
        gone" phase is bounded by _dropkey_timeout(), which a drop key that
        does not get its RPs from forced commits exceeds.

        Returns (old_key_ids, new_key_ids, drop_elapsed, total_elapsed).
        """
        old = self._poll_bucket_key_ids(
            index_nodes, bucket_name, lambda ids: bool(ids), 300,
            "the bucket's key IDs to be reported", label
        )
        old_key_ids = sorted(old)
        total_start = time.time()
        self.set_bucket_dek_rotation_config(
            bucket_name, key_id,
            dek_rotation_interval=self.dek_rotation_interval_seconds,
            dek_lifetime=self.dek_lifetime_seconds
        )
        current = self._poll_bucket_key_ids(
            index_nodes, bucket_name, lambda ids: bool(ids - old),
            self.dek_rotation_interval_seconds + 300, "a new bucket key ID", label
        )
        new_key_ids = sorted(current - old)
        drop_start = time.time()
        self._poll_bucket_key_ids(
            index_nodes, bucket_name, lambda ids: not (ids & old), self._dropkey_timeout(),
            f"old bucket key IDs {old_key_ids} to be dropped", label
        )
        drop_elapsed = time.time() - drop_start
        total_elapsed = time.time() - total_start
        # back to the ns_server defaults, a DropKey every minute slows down a build still in progress
        self.set_bucket_dek_rotation_config(bucket_name, key_id, dek_rotation_interval=2592000,
                                            dek_lifetime=31536000)
        self.log.info(f"{label}DropKey completed: drop_elapsed={drop_elapsed:.1f}s "
                       f"(bound {self._dropkey_timeout()}s), total_elapsed={total_elapsed:.1f}s, "
                       f"old={old_key_ids}, new={new_key_ids}")
        return old_key_ids, new_key_ids, drop_elapsed, total_elapsed

    # ------------------------------------------------------------------
    # Variants 1 and 4: DropKey with no mutations on MAINT_STREAM
    # ------------------------------------------------------------------

    def test_bhive_dropkey_idle_maint_stream(self):
        """
        MB-73573 variant 1: DropKey on an idle (no further mutations) bhive
        index in steady state (MAINT_STREAM). Before the fix this hung
        forever, since an idle keyspace never creates the recovery points
        handleEncryptionDropKey waits for.
        """
        label = f"[idle_maint_stream max_disksnaps={self.max_disksnaps}] "
        self.log.info("=" * 80)
        self.log.info(f"STARTING TEST: {label}")
        self.log.info("=" * 80)

        index_nodes = self.verify_prerequisites(min_index_nodes=2)
        self._pin_test_settings(index_nodes)

        bucket_name = self.test_bucket
        namespace = f"default:{bucket_name}._default._default"
        key_id = self.encryption_at_rest_id

        self.create_bucket_with_encryption(bucket_name, enable_encryption=True)
        self._load_docs(bucket_name)

        select_queries, index_names = self._create_single_bhive_index(
            namespace, index_nodes, "idle_mnt_"
        )
        self.wait_until_indexes_online(timeout=self.index_online_timeout)
        index_name = index_names[0]
        host_node = self._get_index_host_node(bucket_name, index_name, index_nodes)

        scans_before = self._scan_row_counts(select_queries)
        baseline_commits = self._assert_idle_keyspace_does_not_commit(
            host_node, bucket_name, index_name, label)
        logs_before = self._rp_wait_lines(index_nodes, bucket_name, "MAINT_STREAM", bucket_name)

        old_key_ids, new_key_ids, elapsed, total_elapsed = self._trigger_dropkey_and_wait(
            bucket_name, key_id, index_nodes, label=label
        )

        self._assert_rp_wait(logs_before, index_nodes, bucket_name, "MAINT_STREAM", bucket_name, label)
        # The RP wait ends as soon as no bhive slice needs more RPs, so only
        # one forced commit is guaranteed.
        final_commits = self._get_num_commits(host_node, bucket_name, index_name)
        self.assertGreaterEqual(
            final_commits, baseline_commits + 1,
            f"{label}Expected num_commits to rise from forced commits during the "
            f"DropKey wait (baseline={baseline_commits}, final={final_commits})"
        )

        self.assertEqual(self._scan_row_counts(select_queries), scans_before,
                         f"{label}Scan results changed across the DropKey")
        self.item_count_related_validations()

        self.log.info(
            f"TEST PASSED: {label}drop_elapsed={elapsed:.1f}s, "
            f"total_elapsed={total_elapsed:.1f}s, old_key_ids={old_key_ids}, "
            f"new_key_ids={new_key_ids}, num_commits {baseline_commits}->{final_commits}"
        )

    def test_bhive_dropkey_max_disksnaps(self):
        """
        MB-73573 variant 4: variant 1 with indexer.recovery.max_disksnaps set
        to the max_disksnaps param. The drop key waits for up to
        max_disksnaps+2 RPs, so the RP wait lines must carry that count.
        """
        self.test_bhive_dropkey_idle_maint_stream()

    # ------------------------------------------------------------------
    # Variant 2: DropKey with slow INIT_STREAM
    # ------------------------------------------------------------------

    def test_bhive_dropkey_slow_init_stream(self):
        """
        MB-73573 variant 2: DropKey triggered while a bhive index is still
        in its initial build (INIT_STREAM), with OSO off.

        The INIT_STREAM is made quiescent between syncs while it builds (see
        _slow_init_stream), forced commits are the only source of RPs, and
        the RP wait must show a FORCE_COMMIT_BHIVE in INIT_STREAM, so this
        cannot pass as variant 1.
        """
        label = "[slow_init_stream] "
        self.log.info("=" * 80)
        self.log.info("STARTING TEST: test_bhive_dropkey_slow_init_stream")
        self.log.info("=" * 80)

        index_nodes = self.verify_prerequisites(min_index_nodes=2)
        self._pin_test_settings(index_nodes)
        self._set_indexer_setting(index_nodes, "indexer.build.enableOSO", False)

        bucket_name = self.test_bucket
        namespace = f"default:{bucket_name}._default._default"
        key_id = self.encryption_at_rest_id

        self.create_bucket_with_encryption(bucket_name, enable_encryption=True)
        self._load_docs(bucket_name)

        open_streams_before = self._open_stream_lines(index_nodes)
        self._slow_init_stream(index_nodes)
        select_queries, index_names = self._create_single_bhive_index(
            namespace, index_nodes, "slow_init_", wait_for_build=False
        )
        index_name = index_names[0]

        was_building = self._wait_until_building(bucket_name, index_name, index_nodes[0])
        self.assertTrue(
            was_building,
            "Index was never observed in 'Building' state before DropKey was "
            "triggered — increase num_of_docs_per_collection so the build is "
            "slow enough for this variant to be meaningful"
        )
        # INIT_STREAM keyspaceId of the default collection is the bucket
        self._assert_init_stream_oso(open_streams_before, index_nodes, bucket_name, False, label)
        self._restore_sync_batch_interval(index_nodes)

        logs_before = self._rp_wait_lines(index_nodes, bucket_name, "INIT_STREAM", bucket_name)
        old_key_ids, new_key_ids, elapsed, total_elapsed = self._trigger_dropkey_and_wait(
            bucket_name, key_id, index_nodes, label=label
        )
        # a failure while the build is in progress fails the cleanup rebalance
        self.wait_until_indexes_online(timeout=self.index_online_timeout)
        self._assert_rp_wait(logs_before, index_nodes, bucket_name, "INIT_STREAM", bucket_name, label)

        for query, rows in self._scan_row_counts(select_queries).items():
            self.assertGreater(rows, 0, f"{label}No rows for scan query: {query[:100]}")
        self.item_count_related_validations()

        self.log.info(
            f"TEST PASSED: test_bhive_dropkey_slow_init_stream, drop_elapsed={elapsed:.1f}s, "
            f"total_elapsed={total_elapsed:.1f}s, old_key_ids={old_key_ids}, new_key_ids={new_key_ids}"
        )

    # ------------------------------------------------------------------
    # Variant 3: DropKey with slow INIT_STREAM + OSO
    # ------------------------------------------------------------------

    def test_bhive_dropkey_slow_init_stream_oso(self):
        """
        MB-73573 variant 3: same as variant 2 (slow INIT_STREAM) but with
        Ordered Scan Optimization (OSO) for the initial build.

        A forced commit taken while an OSO snapshot is open is persisted as
        DISK_SNAP_OSO. That path only runs if the indexer asked for OSO and a
        forced commit was taken with an OSO snapshot open, so both are asserted.
        """
        label = "[slow_init_stream_oso] "
        self.log.info("=" * 80)
        self.log.info("STARTING TEST: test_bhive_dropkey_slow_init_stream_oso")
        self.log.info("=" * 80)

        index_nodes = self.verify_prerequisites(min_index_nodes=2)
        self._pin_test_settings(index_nodes)

        bucket_name = self.test_bucket
        scope, collection = "oso_scope", "oso_coll"
        namespace = f"default:{bucket_name}.{scope}.{collection}"
        keyspace = f"{bucket_name}:{scope}:{collection}"
        key_id = self.encryption_at_rest_id

        self.create_bucket_with_encryption(bucket_name, enable_encryption=True)
        self._enable_kv_oso_backfill(bucket_name)
        self.assertTrue(
            self.collection_rest.create_scope_collection(
                bucket=bucket_name, scope=scope, collection=collection
            ),
            f"Failed to create {scope}.{collection} in {bucket_name}"
        )
        self.sleep(10, "Allowing time after collection creation")
        self._load_docs(bucket_name, scope=scope, collection=collection)

        open_streams_before = self._open_stream_lines(index_nodes)
        oso_rps_before = self._oso_recovery_point_lines(index_nodes, bucket_name)
        self._slow_init_stream(index_nodes)
        select_queries, index_names = self._create_single_bhive_index(
            namespace, index_nodes, "slow_init_oso_", wait_for_build=False
        )
        index_name = index_names[0]

        was_building = self._wait_until_building(bucket_name, index_name, index_nodes[0])
        self.assertTrue(
            was_building,
            "Index was never observed in 'Building' state before DropKey was "
            "triggered — increase num_of_docs_per_collection so the build is "
            "slow enough for this variant to be meaningful"
        )
        self._assert_init_stream_oso(open_streams_before, index_nodes, keyspace, True, label)
        self._restore_sync_batch_interval(index_nodes)

        logs_before = self._rp_wait_lines(index_nodes, bucket_name, "INIT_STREAM", keyspace)
        old_key_ids, new_key_ids, drop_elapsed, total_elapsed = self._trigger_dropkey_and_wait(
            bucket_name, key_id, index_nodes, label=label
        )
        # a failure while the build is in progress fails the cleanup rebalance
        self.wait_until_indexes_online(timeout=self.index_online_timeout)
        self._assert_rp_wait(logs_before, index_nodes, bucket_name, "INIT_STREAM", keyspace, label)
        self._assert_oso_recovery_point(oso_rps_before, index_nodes, bucket_name, label)

        for query, rows in self._scan_row_counts(select_queries).items():
            self.assertGreater(rows, 0, f"{label}No rows for scan query: {query[:100]}")
        self.item_count_related_validations()

        self.log.info(
            f"TEST PASSED: test_bhive_dropkey_slow_init_stream_oso, drop_elapsed={drop_elapsed:.1f}s, "
            f"total_elapsed={total_elapsed:.1f}s, old_key_ids={old_key_ids}, new_key_ids={new_key_ids}"
        )
