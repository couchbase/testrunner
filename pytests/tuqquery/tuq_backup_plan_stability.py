"""
Backup/restore of the QUERY_METADATA bucket that holds plan stability data.

cbbackupmgr transfers QUERY_METADATA after every other bucket, so the saved plans the query
service checks during backup match the index definitions already backed up. It also refuses
to back up or restore without QUERY_METADATA while plan_stability.mode is not "off".

Hotel data and the hotel GSI index set (replicas via num_index_replica, plus a partitioned
index) are used so restore has to re-plan real index placement before saved plans are
pointed at the new index ids.
"""

import json
import re

import testconstants
from membase.api.exception import CBQError
from membase.api.rest_client import RestConnection
from pytests.gsi.base_gsi import BaseSecondaryIndexingTests
from remote.remote_util import RemoteMachineShellConnection


class QueryBackupPlanStabilityTests(BaseSecondaryIndexingTests):

    QM_BUCKET = "QUERY_METADATA"
    ARCHIVE = "/backup-qm"
    # cbbackupmgr prints one "| <bucket> | <status> | ..." summary row per bucket, in the
    # order the buckets were transferred.
    BUCKET_ROW_PATTERN = re.compile(r"^\| (\S+)\s+\| (?:Succeeded|Failed)\s+\|", re.MULTILINE)
    # Under plan_stability.mode = "ad_hoc" a SELECT on QUERY_METADATA is itself persisted
    # there; drop those self-referencing docs from every observation.
    SELF_FILTER = '(text IS NOT VALUED OR text NOT LIKE "%QUERY_METADATA%")'
    SAMPLE_DOC_COUNT = 10

    def setUp(self):
        super(QueryBackupPlanStabilityTests, self).setUp()
        self.log.info("==============  QueryBackupPlanStabilityTests setup has started ==============")
        self.plan_stability_mode = self.input.param("plan_stability_mode", "prepared_only")
        self.num_scopes = self.input.param("num_scopes", 1)
        self.num_collections = self.input.param("num_collections", 1)
        self.num_of_docs_per_collection = self.input.param("num_of_docs_per_collection", 1000)
        self.json_template = self.input.param("json_template", "Hotel")
        self.data_buckets = [self.test_bucket, f"{self.test_bucket}_2"]
        self.index_definitions = {}
        # newtuq.QueryTests only sets self.path in suite_setUp, which this class does not run.
        self.path = testconstants.LINUX_NONROOT_CB_BIN_PATH if self.nonroot else testconstants.LINUX_COUCHBASE_BIN_PATH
        self.backup_user = self.username
        self.backup_password = self.password
        self._reset_plan_stability_state()
        self.rest.delete_all_buckets()
        self.log.info("==============  QueryBackupPlanStabilityTests setup has completed ==============")

    def tearDown(self):
        self.log.info("==============  QueryBackupPlanStabilityTests tearDown has started ==============")
        try:
            self._reset_plan_stability_state()
        except Exception as ex:
            self.log.error(f"plan stability cleanup failed: {ex}")
        self.log.info("==============  QueryBackupPlanStabilityTests tearDown has completed ==============")
        super(QueryBackupPlanStabilityTests, self).tearDown()

    def _wait_until(self, func, eval, delay=5, tries=10):
        """BaseSecondaryIndexingTests comes from newtuq.QueryTests, which has no with_retry."""
        result = None
        for _ in range(tries):
            try:
                result = func()
                if result == eval:
                    return result
            except Exception as ex:
                self.log.info(f"retrying after: {ex}")
            self.sleep(delay, f"waiting for {eval}, last result {result}")
        self.fail(f"timed out waiting for {eval}, last result {result}")

    # ---- cbbackupmgr -------------------------------------------------------------------

    def _cbbackupmgr(self, args, cluster=True):
        command = f"{self.path}/cbbackupmgr {args}"
        if cluster:
            command += f" -c http://{self.master.ip}:8091 -u {self.backup_user} -p {self.backup_password}"
        shell = RemoteMachineShellConnection(self.master)
        try:
            output, error, exit_code = shell.execute_command(command, get_exit_code=True)
        finally:
            shell.disconnect()
        text = "\n".join(output + error)
        self.log.info(f"cbbackupmgr exit code {exit_code}, output:\n{text}")
        return text, exit_code

    def _config_repo(self, repo, flags=""):
        output, exit_code = self._cbbackupmgr(f"config -a {self.ARCHIVE} -r {repo} {flags}", cluster=False)
        self.assertEqual(exit_code, 0, f"cbbackupmgr config of repo {repo} failed: {output}")

    def _backup_repo(self, repo):
        return self._cbbackupmgr(f"backup -a {self.ARCHIVE} -r {repo} --no-progress-bar")

    def _restore_repo(self, repo, flags=""):
        # --purge drops the progress a previously refused restore leaves behind, which
        # otherwise blocks the next restore from the same repo.
        return self._cbbackupmgr(f"restore -a {self.ARCHIVE} -r {repo} --purge --no-progress-bar {flags}")

    def _assert_succeeded(self, output, exit_code, operation):
        self.assertEqual(exit_code, 0, f"{operation} was expected to succeed: {output}")

    def _assert_query_metadata_excluded_error(self, output, exit_code, operation):
        self.assertNotEqual(exit_code, 0,
                            f"{operation} without {self.QM_BUCKET} succeeded with plan stability "
                            f"'{self.plan_stability_mode}': {output}")
        self.assertIn(f"the '{self.QM_BUCKET}' bucket has been excluded from the transfer", output)
        self.assertIn(f"'plan_stability.mode' is '{self.plan_stability_mode}'", output)

    def _assert_query_metadata_transferred_last(self, output, operation):
        order = self.BUCKET_ROW_PATTERN.findall(output)
        self.log.info(f"{operation} bucket transfer order: {order}")
        self.assertTrue(set(self.data_buckets) <= set(order), f"{operation} missing data buckets: {order}")
        self.assertEqual(order[-1:], [self.QM_BUCKET], f"{operation} did not transfer {self.QM_BUCKET} last: {order}")

    # ---- plan stability / data -------------------------------------------------------------

    def _query_metadata_keyspace_count(self):
        return self.run_cbq_query(
            f'SELECT RAW COUNT(*) FROM system:keyspaces WHERE name = "{self.QM_BUCKET}"')['results'][0]

    def _query_metadata_keys(self):
        return self.run_cbq_query(
            f"SELECT RAW META().id FROM `{self.QM_BUCKET}`.`_system`.`_query` "
            f"WHERE {self.SELF_FILTER} ORDER BY META().id")['results']

    def _reset_plan_stability_state(self):
        self.run_cbq_query('UPDATE system:settings SET plan_stability.mode = "off"')
        self.run_cbq_query('UPDATE system:settings SET plan_stability.error_policy = "moderate"')
        self.run_cbq_query('DELETE FROM system:prepareds')
        self.run_cbq_query(f'DROP BUCKET IF EXISTS {self.QM_BUCKET}')
        self._wait_until(self._query_metadata_keyspace_count, eval=0, delay=2, tries=30)
        shell = RemoteMachineShellConnection(self.master)
        try:
            shell.execute_command(f"rm -rf {self.ARCHIVE}")
        finally:
            shell.disconnect()

    def _index_copies(self):
        """{(bucket, scope, collection, index): [getIndexStatus entry per replica]}"""
        index_node = self.get_nodes_from_services_map(service_type="index")
        status = RestConnection(index_node).get_indexer_metadata().get('status', [])
        copies = {}
        for item in status:
            key = (item['bucket'], item['scope'], item['collection'], item['indexName'])
            copies.setdefault(key, []).append(item)
        return copies

    def _assert_index_layout(self):
        """Every hotel index has 1 + num_index_replica copies; non-partitioned replicas sit on
        distinct index nodes. Returns {index key: sorted defnIds} for later comparison."""
        expected_count = sum(len(defs) for defs in self.index_definitions.values())
        copies = self._index_copies()
        self.assertEqual(len(copies), expected_count, f"index count mismatch: {sorted(copies)}")
        for key, entries in copies.items():
            self.assertEqual(len(entries), self.num_index_replica + 1, f"{key} copies: {entries}")
            if not entries[0].get('partitioned', False):
                hosts = [entry['hosts'][0] for entry in entries]
                self.assertEqual(len(set(hosts)), len(hosts), f"{key} replicas share a node: {hosts}")
        return {key: sorted({entry['defnId'] for entry in entries}) for key, entries in copies.items()}

    def _setup_plan_stability(self):
        """Load hotel data into two buckets, create the hotel index set on every namespace,
        enable plan stability and PREPARE SAVE every hotel select. Returns {name: statement}."""
        for bucket in self.data_buckets:
            bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                       replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                       enable_replica_index=self.enable_replica_index,
                                                       eviction_policy=self.eviction_policy, lww=self.lww)
            self.cluster.create_standard_bucket(name=bucket, port=11222, bucket_params=bucket_params)
            self.sleep(10, f"waiting after creating bucket {bucket}")
            # The SDK loader writes to every bucket in self.buckets, which still lists the
            # default bucket setUp deleted; point it at just the bucket being loaded.
            self.buckets = [b for b in self.rest.get_buckets() if b.name == bucket]
            self.prepare_collection_for_indexing(num_scopes=self.num_scopes, num_collections=self.num_collections,
                                                 num_of_docs_per_collection=self.num_of_docs_per_collection,
                                                 json_template=self.json_template, bucket_name=bucket)
        self.buckets = self.rest.get_buckets()
        self.log.info(f"namespaces: {self.namespaces}")

        statements = {}
        for i, namespace in enumerate(self.namespaces):
            definitions = self.gsi_util_obj.generate_hotel_data_index_definition(
                index_name_prefix=f"qm{i}_", skip_primary=True)
            self.index_definitions[namespace] = definitions
            for query in self.gsi_util_obj.get_create_index_list(definition_list=definitions, namespace=namespace,
                                                                 num_replica=self.num_index_replica):
                self.run_cbq_query(query)
            for j, query in enumerate(self.gsi_util_obj.get_select_queries(definition_list=definitions,
                                                                           namespace=namespace)):
                statements[f"qm_saved_{i}_{j}"] = query
        self.wait_until_indexes_online(timeout=600)
        self._assert_index_layout()

        self.run_cbq_query(f'UPDATE system:settings SET plan_stability.mode = "{self.plan_stability_mode}"')
        for name, statement in statements.items():
            self.run_cbq_query(f"PREPARE SAVE {name} AS {statement}")
        self._wait_until(lambda: len(self._query_metadata_keys()) >= len(statements),
                        eval=True, delay=2, tries=30)
        return statements

    def _delete_sample_docs(self):
        namespace = self.namespaces[0]
        keys = self.run_cbq_query(
            f"SELECT RAW META().id FROM {namespace} WHERE price > 0 LIMIT {self.SAMPLE_DOC_COUNT}")['results']
        self.assertEqual(len(keys), self.SAMPLE_DOC_COUNT, f"not enough docs in {namespace}")
        self.run_cbq_query(f"DELETE FROM {namespace} USE KEYS {json.dumps(keys)}")
        self.assertEqual(self._count_keys(keys), 0)
        return keys

    def _count_keys(self, keys):
        return self.run_cbq_query(
            f"SELECT RAW COUNT(*) FROM {self.namespaces[0]} USE KEYS {json.dumps(keys)}")['results'][0]

    def _execute_sorted(self, name):
        return sorted(json.dumps(row, sort_keys=True) for row in self.run_cbq_query(f"EXECUTE {name}")['results'])

    # ---- tests -----------------------------------------------------------------------------

    def test_plan_stability_backup_excluding_query_metadata_errors(self):
        self._setup_plan_stability()
        for repo, flags in [("qm_include", f"--include-data {self.data_buckets[0]}"),
                            ("qm_exclude", f"--exclude-data {self.QM_BUCKET}")]:
            self._config_repo(repo, flags)
            output, exit_code = self._backup_repo(repo)
            self._assert_query_metadata_excluded_error(output, exit_code, f"backup with {flags}")

    def test_plan_stability_restore_excluding_query_metadata_errors(self):
        self._setup_plan_stability()
        self._config_repo("qm_full")
        output, exit_code = self._backup_repo("qm_full")
        self._assert_succeeded(output, exit_code, "full backup")
        keys = self._delete_sample_docs()
        # --force-updates so a restore that ran would overwrite the deletes made above.
        for flags in [f"--include-data {self.data_buckets[0]} --force-updates",
                      f"--exclude-data {self.QM_BUCKET} --force-updates"]:
            output, exit_code = self._restore_repo("qm_full", flags)
            self._assert_query_metadata_excluded_error(output, exit_code, f"restore with {flags}")
            # The check runs before any bucket is transferred, so nothing is written.
            self.assertEqual(self._count_keys(keys), 0, f"restore with {flags} wrote data before failing")

    def test_plan_stability_restore_auto_create_excluding_query_metadata_errors(self):
        self._setup_plan_stability()
        target_bucket = self.data_buckets[0]
        keys = self.run_cbq_query(
            f"SELECT RAW META().id FROM {self.namespaces[0]} WHERE price > 0 "
            f"LIMIT {self.SAMPLE_DOC_COUNT}")['results']
        self.assertEqual(len(keys), self.SAMPLE_DOC_COUNT, f"not enough docs in {self.namespaces[0]}")
        self._config_repo("qm_full")
        output, exit_code = self._backup_repo("qm_full")
        self._assert_succeeded(output, exit_code, "full backup")

        self.rest.delete_bucket(target_bucket)
        self._wait_until(lambda: target_bucket in [b.name for b in self.rest.get_buckets()],
                        eval=False, delay=5, tries=24)

        flags = f"--include-data {target_bucket} --auto-create-buckets"
        output, exit_code = self._restore_repo("qm_full", flags)
        self._assert_query_metadata_excluded_error(output, exit_code, f"restore with {flags}")
        # The check runs before any bucket operation, so the bucket is not auto-created.
        self.assertNotIn(target_bucket, [b.name for b in self.rest.get_buckets()],
                         f"restore with {flags} created {target_bucket} before failing")

        # With the target's mode off the same restore goes through and recreates the bucket.
        self.run_cbq_query('UPDATE system:settings SET plan_stability.mode = "off"')
        output, exit_code = self._restore_repo("qm_full", flags)
        self._assert_succeeded(output, exit_code, f"restore with {flags} and mode off")
        self.assertIn(target_bucket, [b.name for b in self.rest.get_buckets()])
        self._wait_until(lambda: self._count_keys(keys), eval=self.SAMPLE_DOC_COUNT, delay=5, tries=24)

    def test_plan_stability_off_excluding_query_metadata_succeeds(self):
        self._setup_plan_stability()
        self._config_repo("qm_full")
        output, exit_code = self._backup_repo("qm_full")
        self._assert_succeeded(output, exit_code, "full backup")
        # QUERY_METADATA still exists; only the mode is off now.
        self.run_cbq_query('UPDATE system:settings SET plan_stability.mode = "off"')
        self.assertEqual(self._query_metadata_keyspace_count(), 1)

        self._config_repo("qm_exclude", f"--exclude-data {self.QM_BUCKET}")
        output, exit_code = self._backup_repo("qm_exclude")
        self._assert_succeeded(output, exit_code, "backup excluding QUERY_METADATA with mode off")

        # Restore checks the target's mode: the backup was taken with the mode on.
        keys = self._delete_sample_docs()
        # --force-updates: the deletes above are newer than the backup and would win conflict resolution.
        output, exit_code = self._restore_repo("qm_full", f"--exclude-data {self.QM_BUCKET} --force-updates")
        self._assert_succeeded(output, exit_code, "restore excluding QUERY_METADATA with mode off")
        self.assertEqual(self._count_keys(keys), self.SAMPLE_DOC_COUNT)

    def test_backup_restore_transfers_query_metadata_last(self):
        self._setup_plan_stability()
        self._config_repo("qm_full")
        output, exit_code = self._backup_repo("qm_full")
        self._assert_succeeded(output, exit_code, "full backup")
        self._assert_query_metadata_transferred_last(output, "backup")

        output, exit_code = self._restore_repo("qm_full")
        self._assert_succeeded(output, exit_code, "full restore")
        self._assert_query_metadata_transferred_last(output, "restore")

    def test_plan_stability_backup_restore_round_trip(self):
        statements = self._setup_plan_stability()
        expected_results = {name: self._execute_sorted(name) for name in statements}
        defn_ids_before = self._assert_index_layout()
        keys_before = self._query_metadata_keys()
        self._config_repo("qm_full")
        output, exit_code = self._backup_repo("qm_full")
        self._assert_succeeded(output, exit_code, "full backup")

        # Lose the saved plans and every index they use, so restore must bring the plans
        # back, re-plan replica/partition placement and point the plans at new index ids.
        self.run_cbq_query('UPDATE system:settings SET plan_stability.mode = "off"')
        self.run_cbq_query('DELETE FROM system:prepareds')
        self.run_cbq_query(f'DROP BUCKET {self.QM_BUCKET}')
        self._wait_until(self._query_metadata_keyspace_count, eval=0, delay=2, tries=30)
        for namespace, definitions in self.index_definitions.items():
            for query in self.gsi_util_obj.get_drop_index_list(definition_list=definitions, namespace=namespace):
                self.run_cbq_query(query)
        self._wait_until(lambda: len(self._index_copies()), eval=0, delay=5, tries=24)

        output, exit_code = self._restore_repo("qm_full", "--auto-create-buckets")
        self._assert_succeeded(output, exit_code, "full restore")
        for namespace, definitions in self.index_definitions.items():
            try:
                self.run_cbq_query(self.gsi_util_obj.get_build_indexes_query(definition_list=definitions,
                                                                             namespace=namespace))
            except CBQError as ex:
                # cbbackupmgr may already have started the build.
                self.log.info(f"BUILD INDEX on {namespace}: {ex}")
        # wait_until_indexes_online only honours the last bucket's state; check every index copy.
        self._wait_until(lambda: {entry['status'] for entries in self._index_copies().values() for entry in entries},
                        eval={"Ready"}, delay=10, tries=60)
        defn_ids_after = self._assert_index_layout()
        self.assertEqual(set(defn_ids_after), set(defn_ids_before), "restored index set differs")
        for key, ids in defn_ids_after.items():
            self.assertNotEqual(ids, defn_ids_before[key], f"{key} kept its old defnId; it was not recreated")

        self.run_cbq_query(f'UPDATE system:settings SET plan_stability.mode = "{self.plan_stability_mode}"')
        self._wait_until(lambda: set(keys_before) <= set(self._query_metadata_keys()),
                        eval=True, delay=2, tries=30)
        # Under the default "moderate" policy a plan still pointing at an old index id is silently
        # re-prepared and returns the right rows; "strict" makes EXECUTE fail instead. Set after
        # the restore, which overwrites the plan stability settings with the backed up ones.
        self.run_cbq_query('UPDATE system:settings SET plan_stability.error_policy = "strict"')
        for name, expected in expected_results.items():
            self.assertEqual(self._execute_sorted(name), expected,
                             f"restored saved statement {name} returned different results")
