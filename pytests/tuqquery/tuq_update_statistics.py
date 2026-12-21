from remote.remote_util import RemoteMachineShellConnection
from .tuq import QueryTests
import time
from deepdiff import DeepDiff
from membase.api.exception import CBQError
from membase.api.rest_client import RestConnection
import threading

class QueryUpdateStatsTests(QueryTests):

    def setUp(self):
        super(QueryUpdateStatsTests, self).setUp()
        self.log.info("==============  QueryUpdateStatsTests setup has started ==============")
        self.analyze = self.input.param("analyze", False)
        self.opt_keyspace = self.input.param("opt_keyspace", "")
        self.scope = self.input.param("scope", "_default")
        self.collection = self.input.param("collection", "_default")
        self.resolution = self.input.param("resolution", 1)
        self.sample_size = self.input.param("sample_size", 0)
        self.process = self.input.param("process","indexer")

        # Set update statistics vs analyze syntax
        if self.analyze:
            self.UPDATE_STATISTICS = "ANALYZE"
            self.DELETE = "DELETE STATISTICS"
            self.DELETE_ALL = "DELETE STATISTICS"
            self.FOR = ""
        else:
            self.UPDATE_STATISTICS = "UPDATE STATISTICS"
            self.DELETE = "DELETE"
            self.DELETE_ALL = "DELETE ALL"
            self.FOR = "FOR"

        # Set keyspace for default or scope/collection
        if self.scope == "_default" and self.collection == "_default":
            self.keyspace = f"`{self.bucket_name}`"
        else:
            self.keyspace = f"`{self.bucket_name}`.`{self.scope}`.`{self.collection}`"

        if self.load_sample:
            self.rest.load_sample("travel-sample")
            init_time = time.time()
            while True:
                next_time = time.time()
                query_response = self.run_cbq_query("SELECT COUNT(*) FROM `" + self.bucket_name + "`")
                self.log.info(f"{self.bucket_name}+ count: {query_response['results'][0]['$1']}")
                if query_response['results'][0]['$1'] == 31591:
                    break
                if next_time - init_time > 600:
                    break
                time.sleep(2)

            self.wait_for_all_indexes_online(build_deferred=True)
        
        self.delete_stats(bucket="travel-sample")
        # wait for 8 seconds for stats to be deleted
        self.sleep(8)
        # delete from travel-sample bucket stats via delete query
        if self.get_bucket_from_name("travel-sample"):
            self.run_cbq_query(query="DELETE FROM `travel-sample`._system._query WHERE type = 'histogram'")

        self.log.info("==============  QueryUpdateStatsTests setup has completed ==============")
        self.log_config_info()

    def suite_setUp(self):
        super(QueryUpdateStatsTests, self).suite_setUp()
        self.log.info("==============  QueryUpdateStatsTests suite_setup has started ==============")
        self.log.info("==============  QueryUpdateStatsTests suite_setup has completed ==============")

    def tearDown(self):
        self.log.info("==============  QueryUpdateStatsTests tearDown has started ==============")
        travel_sample = self.get_bucket_from_name("travel-sample")
        if travel_sample:
            self.delete_bucket(travel_sample)
        self.log.info("==============  QueryUpdateStatsTests tearDown has completed ==============")
        super(QueryUpdateStatsTests, self).tearDown()

    def suite_tearDown(self):
        self.log.info("==============  QueryUpdateStatsTests suite_tearDown has started ==============")
        self.log.info("==============  QueryUpdateStatsTests suite_tearDown has completed ==============")
        super(QueryUpdateStatsTests, self).suite_tearDown()

    def test_update_stats(self):
        histogram_expected = [
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': '(meta().id)'},
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': 'city'},
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': 'country'}
        ]
        update_stats_queries = [
            f"{self.UPDATE_STATISTICS} {self.keyspace}(city, country)", 
            f"UPDATE STATISTICS FOR {self.keyspace}(city, country)"]
        for update_stats in update_stats_queries:
            try:
                stats = self.run_cbq_query(query=update_stats)
                histogram = self.run_cbq_query(query="select `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
                with self.subTest("Update stats syntax", query=update_stats):
                    self.assertEqual(histogram['results'],histogram_expected)
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()

    def test_update_stats_with(self):
        with_clauses = [
            "{'resolution':0.5}",
            "{'resolution':1, 'sample_size':20000}",
            "{'resolution':1.5, 'sample_size':20000, 'update_statistics_timeout':120}",
            "{'resolution':1.5, 'sample_size':20000, 'update_statistics_timeout':120, 'batch_size':5}"
        ]
        for with_clause in with_clauses:
            update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}(city, country) WITH {with_clause}"
            try:
                stats = self.run_cbq_query(query=update_stats)
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()

    def test_delete_stats_all(self):
        histogram_expected = [
            {'scope': '_default', 'collection': '_default', 'histogramKey': '(meta().id)'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': 'city'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': 'country'}, 
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': '(meta().id)'}, 
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': 'city'}, 
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': 'country'}
        ]
        update_stats_collection = "UPDATE STATISTICS FOR `travel-sample`.inventory.airport(city, country)"
        update_stats_default = "UPDATE STATISTICS `travel-sample`(city, country)"
        if self.scope == "_default" and self.collection == "_default":
            histogram_expected_after_delete = histogram_expected[3:]
        else:
            histogram_expected_after_delete = histogram_expected[:3]
        delete_stats = f"{self.UPDATE_STATISTICS} {self.opt_keyspace} {self.keyspace} {self.DELETE_ALL}"
        try:
            # collect statistics
            stats = self.run_cbq_query(query=update_stats_default)
            stats = self.run_cbq_query(query=update_stats_collection)
            histogram = self.run_cbq_query(query="select `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.assertEqual(histogram['results'],histogram_expected)
            # delete statistics
            del_stats = self.run_cbq_query(query=delete_stats)
            histogram = self.run_cbq_query(query="select `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.assertEqual(histogram['results'],histogram_expected_after_delete)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_delete_stats_fields(self):
        histogram_expected = [
            {'scope': '_default', 'collection': '_default', 'histogramKey': '(meta().id)'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': 'city'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': 'country'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': 'state'}, 
            {'scope': 'inventory', 'collection': 'landmark', 'histogramKey': '(meta().id)'}, 
            {'scope': 'inventory', 'collection': 'landmark', 'histogramKey': 'city'}, 
            {'scope': 'inventory', 'collection': 'landmark', 'histogramKey': 'country'},
            {'scope': 'inventory', 'collection': 'landmark', 'histogramKey': 'state'}
        ]
        update_stats_default = "UPDATE STATISTICS `travel-sample`(city, country, state)"
        update_stats_collection = "UPDATE STATISTICS `travel-sample`.inventory.landmark(city, country, state)"
        if self.scope == "_default" and self.collection == "_default":
            histogram_expected_after_delete = histogram_expected[:1] + histogram_expected[3:]
        else:
            histogram_expected_after_delete = histogram_expected[:5] +  histogram_expected[-1:]
        delete_stats = f"{self.UPDATE_STATISTICS} {self.opt_keyspace} {self.keyspace} {self.DELETE} (city,country)"
        try:
            # collect statistics
            stats = self.run_cbq_query(query=update_stats_default)
            stats = self.run_cbq_query(query=update_stats_collection)
            histogram = self.run_cbq_query(query="select `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.assertEqual(histogram['results'],histogram_expected)
            # delete statistics
            del_stats = self.run_cbq_query(query=delete_stats)
            histogram = self.run_cbq_query(query="SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.log.info(histogram['results'])
            self.assertEqual(histogram['results'],histogram_expected_after_delete)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_stats_timeout(self):
        error_code = 5360
        error_message = "Update Statistics timeout (1 seconds) exceeded."
        update_stats = f"UPDATE STATISTICS `{self.bucket_name}`(city, country, meta().id) WITH {{'update_statistics_timeout':1,'batch_size':1}}"
        try:
            stats = self.run_cbq_query(query=update_stats)
            self.fail(f"Update statistics did not time-out. Expected error is {error_message}")
        except CBQError as ex:
            error = self.process_CBQE(ex)
            self.assertEqual(error['code'], error_code)
            self.assertEqual(error['msg'], error_message)

    def test_update_stats_index(self):
        histogram_expected = [
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': '(meta().id)'},
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': 'city'}
        ]
        if self.scope == "_default" and self.collection == "_default":
            index_name = "def_city"
        else:
            index_name = "def_inventory_airport_city"
            self.keyspace = "default:" + self.keyspace
        update_stats_indexes = [
            f"{self.UPDATE_STATISTICS} {self.FOR} INDEX {self.keyspace}.{index_name}",
            f"{self.UPDATE_STATISTICS} {self.FOR} INDEX {index_name} ON {self.keyspace}"
        ]
        for update_stats in update_stats_indexes:
            try:
                stats = self.run_cbq_query(query=update_stats)
                # Check
                histogram = self.run_cbq_query(query="SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
                self.assertEqual(histogram['results'],histogram_expected)
                # delete stats
                delete = self.run_cbq_query(query=f"UPDATE STATISTICS {self.keyspace} DELETE ALL")
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()        

    def test_update_stats_index_multi(self):
        histogram_expected = [
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': '(meta().id)'},
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': 'airportname'},
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': 'city'},
            {'scope': self.scope, 'collection': self.collection, 'histogramKey': 'faa'}
        ]
        if self.scope == "_default" and self.collection == "_default":
            index_list = "def_airportname,def_city,def_faa"
        else:
            index_list = "def_inventory_airport_airportname,def_inventory_airport_city,def_inventory_airport_faa"
        update_stats_indexes = [
            f"{self.UPDATE_STATISTICS} {self.keyspace} INDEX ({index_list})",
            f"{self.UPDATE_STATISTICS} {self.FOR} {self.keyspace} INDEX ((SELECT RAW name FROM system:indexes WHERE state = 'online' AND `using` = 'gsi' AND keyspace_id = 'travel-sample' and name in {index_list.split(',')}))"
        ]
        
        self.run_cbq_query(query="UPDATE STATISTICS `travel-sample` DELETE ALL")
        
        for update_stats in update_stats_indexes:
            try:
                stats = self.run_cbq_query(query=update_stats)
                # Check
                # Only this keyspace's histograms: travel-sample's other collections can hold
                # histograms too (e.g. (meta().id) for inventory.airline), which are not part of this check.
                histogram = self.run_cbq_query(
                    query="SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data "
                          "WHERE type = 'histogram' AND `scope` = '{0}' AND `collection` = '{1}' "
                          "ORDER BY `histogramKey`".format(self.scope, self.collection))
                self.assertEqual(histogram['results'], histogram_expected)
                # delete stats
                delete = self.run_cbq_query(query="UPDATE STATISTICS `travel-sample` DELETE ALL")
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()
    
    def test_negative_index_all(self):
        error = "INDEX ALL option for UPDATE STATISTICS (ANALYZE) can only be used for a collection."
        update_stats = "UPDATE STATISTICS `travel-sample` INDEX ALL"
        try:
            self.run_cbq_query(query=update_stats)
            self.fail(f"Query did not fail as expected with error: {error}")
        except CBQError as ex:
            self.assertTrue(str(ex).find(error) > 0)

    def test_update_stats_index_all(self):
        histogram_expected = [
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': '(meta().id)'},
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': 'airportname'},
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': 'city'},
            {'scope': 'inventory', 'collection': 'airport', 'histogramKey': 'faa'}
        ]
        update_stats = f"{self.UPDATE_STATISTICS} {self.FOR} {self.opt_keyspace} `travel-sample`.`inventory`.`airport` INDEX ALL"
        try:
            stats = self.run_cbq_query(query=update_stats)
            # Check
            histogram = self.run_cbq_query(query="SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.assertEqual(histogram['results'],histogram_expected)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_stats_function(self):
        histogram_expected = [
            {'scope': '_default', 'collection': '_default', 'histogramKey': '(meta().id)'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': 'lower(city)'}
        ]
        update_stats = f"UPDATE STATISTICS `{self.bucket_name}`(LOWER(city))"
        try:
            stats = self.run_cbq_query(query=update_stats)
            # Check
            histogram = self.run_cbq_query(query="SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.assertEqual(histogram['results'],histogram_expected)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()        

    def test_update_stats_array(self):
        histogram_expected = [
            {'scope': '_default', 'collection': '_default', 'histogramKey': '(meta().id)'}, 
            {'scope': '_default', 'collection': '_default', 'histogramKey': '(all (array (_usv_1.utc) for _usv_1 in schedule end))'},
            {'scope': '_default', 'collection': '_default', 'histogramKey': '(distinct (array (_usv_1.day) for _usv_1 in schedule end))'},
        ]
        update_stats_array = [
            f"UPDATE STATISTICS `{self.bucket_name}`(DISTINCT (ARRAY (`v`.`day`) FOR `v` IN `schedule` END))",
            f"UPDATE STATISTICS `{self.bucket_name}`(ALL (ARRAY (`s`.`utc`) FOR `s` in `schedule` END))"
        ]
        try:
            # collect stats for distinc and all arrays
            stats = self.run_cbq_query(query=update_stats_array[0])
            stats = self.run_cbq_query(query=update_stats_array[1])
            # check
            histogram = self.run_cbq_query(query="SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'")
            self.assertEqual(histogram['results'],histogram_expected)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_stats_gsi(self):
        update_stats = "UPDATE STATISTICS FOR INDEX `travel-sample`.def_city USING GSI"
        try:
            stats = self.run_cbq_query(query=update_stats)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_stats_fts(self):
        error = "UPDATE STATISTICS (ANALYZE) supports GSI indexes only for INDEX option."
        update_stats = "UPDATE STATISTICS FOR INDEX `travel-sample`.def_city USING FTS"
        try:
            stats = self.run_cbq_query(query=update_stats)
            self.fail(f"Update statistics did return expected error: {error}")
        except CBQError as ex:
            self.assertTrue(str(ex).find(error) > 0)

    def test_drop_sys_collection(self):
        update_stats = "UPDATE STATISTICS `travel-sample`(city) WITH {'update_statistics_timeout':600}"
        self.run_cbq_query(query=update_stats, query_params={'timeout':'600s'})
        try:
            # drop collection
            self.run_cbq_query(query="DROP COLLECTION `travel-sample`.`_system`.`_query`")
            self.fail(f"Query did not fail as expected!")
        except CBQError as ex:
            error = self.process_CBQE(ex)
            self.assertEqual(error['code'], 12028)
            self.assertTrue('Error while dropping collection default:travel-sample._system._query' in str(error), f'Error message is not what we expect please check {str(error)}')
            self.assertTrue('Cannot drop system collection "_query" for scope "_system"' in str(error), f'Error message is not what we expect please check {str(error)}')

    def test_drop_sys_scope(self):
        update_stats = "UPDATE STATISTICS `travel-sample`(city) WITH {'update_statistics_timeout':600}"
        self.run_cbq_query(query=update_stats, query_params={'timeout':'600s'})
        try:
            # drop scope
            self.run_cbq_query(query="DROP SCOPE `travel-sample`.`_system`")
            self.fail(f"Query did not fail as expected!")
        except CBQError as ex:
            error = self.process_CBQE(ex)
            self.assertEqual(error['code'], 12026)
            self.assertTrue('Error while dropping scope default:travel-sample._system' in str(error), f'Error message is not what we expect please check {str(error)}')
            self.assertTrue('Deleting _system scope is not allowed' in str(error), f'Error message is not what we expect please check {str(error)}')

    def test_drop_sys_bucket(self):
        histogram_query = "SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'"
        histogram_expected = [
            {"bucket": "travel-sample", "collection": "_default", "histogramKey": "city", "scope": "_default"}
        ]
        update_stats = "UPDATE STATISTICS `travel-sample`(city) WITH {'update_statistics_timeout':600}"
        try:
            stats = self.run_cbq_query(query=update_stats, query_params={'timeout':'600s'})
            # drop bucket
            self.delete_bucket("N1QL_SYSTEM_BUCKET")
            self.sleep(2)
            # update stats after drop sytem bucket
            stats = self.run_cbq_query(query=update_stats)
            # check stats
            histogram = self.run_cbq_query(query=histogram_query)
            self.assertEqual(histogram['results'],histogram_expected)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_negative_txn(self):
        error_code = 17002
        error_msg = "UPDATE_STATISTICS statement is not supported within the transaction"
        results = self.run_cbq_query(query="BEGIN WORK", server=self.master)
        txid = results['results'][0]['txid']
        try:
            start = self.run_cbq_query(query="UPDATE STATISTICS `travel-sample`(city)", txnid=txid, server=self.master)
            self.fail("Update statistics did not fail. Error expected: {0}".format(error))
        except CBQError as ex:
            error = self.process_CBQE(ex)
            self.assertEqual(error['code'], error_code)
            self.assertEqual(error['msg'], error_msg)

    def test_negative_authorization(self):
        # DDL on a collection is denied with its own message (missing scope_admin)
        queries = [
            ("DELETE FROM `travel-sample`.`_system`.`_query` WHERE type = 'histogram'",
             "User does not have credentials to run"),
            ("DROP COLLECTION `travel-sample`.`_system`.`_query`",
             "User does not have credentials to manage scopes and collections")
        ]
        # create user with select permission on travel-sample only
        self.users = [{"id": "jackDoe", "name": "Jack Downing", "password": "password1"}]
        self.create_users()
        user_id, user_pwd = self.users[0]['id'], self.users[0]['password']
        self.run_cbq_query(query=f"GRANT query_select on `{self.bucket_name}` to {user_id}")
        # collect some stats
        self.run_cbq_query(query="UPDATE STATISTICS `travel-sample`(city)")
        # try to access system bucket with user
        for query, error in queries:
            try:
                self.run_cbq_query(query=query, username=user_id, password=user_pwd)
                self.fail(f"Query did not fail as expected with error: {error}")
            except CBQError as ex:
                self.assertTrue(str(ex).find(error) > 0, f"Expected '{error}' in: {ex}")

    def test_sys_bucket_100mb(self):
        # Update stats in order to create N1QL_SYSTEM_BUCKET
        self.run_cbq_query(query="UPDATE STATISTICS `travel-sample`(city) WITH {'update_statistics_timeout':240}")
        # Check N1QL_SYSTEM_BUCKET memory quota
        system_bucket = self.rest.get_bucket_json(bucket="N1QL_SYSTEM_BUCKET")
        system_stats = self.rest.fetch_system_stats()
        num_nodes = len(system_stats['nodes'])
        self.assertEqual(system_bucket['quota']['ram'], 100*1024*1024*num_nodes)

    def test_update_stats_quota_full(self):
        error = "Error while creating system bucket N1QL_SYSTEM_BUCKET - cause: [ramQuota:RAM quota specified is too large to be provisioned into this cluster.]"
        histogram_query = "SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'"
        histogram_expected = [
            {"bucket": "travel-sample", "collection": "_default", "histogramKey": "city", "scope": "_default"}
        ]
        self.log.info("Drop N1QL_SYSTEM_BUCKET if exists")
        self.ensure_bucket_does_not_exist("N1QL_SYSTEM_BUCKET")
        system_stats = self.rest.fetch_system_stats()
        num_nodes = len(system_stats['nodes'])
        quota_total = system_stats['storageTotals']['ram']['quotaTotal']
        quota_used = system_stats['storageTotals']['ram']['quotaUsed']
        quota_remaining = (quota_total - quota_used) // 1024 // 1024
        # create big bucket to fill up quota
        self.rest.create_bucket(bucket="bigbucket",ramQuotaMB=quota_remaining//num_nodes)
        # update statistics should fail since there is no more quota
        try:
            self.run_cbq_query(query="UPDATE STATISTICS `travel-sample`(city)")
            self.fail(f"Query did not fail as expected with error: {error}")
        except CBQError as ex:
            self.assertTrue(str(ex).find(error) > 0)
        # update bucket quota
        self.rest.change_bucket_props(bucket="bigbucket", ramQuotaMB=256)
        try:
            self.run_cbq_query(query="UPDATE STATISTICS `travel-sample`(city)")
            # check stats
            histogram = self.run_cbq_query(query=histogram_query)
            self.assertEqual(histogram['results'],histogram_expected)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_stats_resolution(self):
        error_message = f"Invalid resolution ({'%.2f' % self.resolution})specified, resolution must be between 0.02 and 5.0"
        error_code = 5360
        field = "city"
        distribution_query = f"with distribution as (select meta().distributions.{field} from system:dictionary where `bucket` = \"travel-sample\" and `scope` = \"{self.scope}\" and `keyspace` = \"{self.collection}\") select distribution[0].{field}.resolution"
        update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}({field}) WITH {{'resolution':{self.resolution}}}"
        if self.resolution >= 0.02 and self.resolution <= 5:
            # Valid values for resolution
            try:
                # run stats
                self.run_cbq_query(query=update_stats)
                # check resolution
                self.sleep(2)
                distribution = self.run_cbq_query(query=distribution_query)
                self.assertEqual(distribution['results'][0]['resolution'], self.resolution)
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()
        else:
            # Out of range values for resolution
            try:
                self.run_cbq_query(query=update_stats)
                self.fail(f"Query did not fail as expected with error: {error_message}")
            except CBQError as ex:
                error = self.process_CBQE(ex)
                self.assertEqual(error['code'], error_code)
                self.assertEqual(error['msg'], error_message)

    def test_update_stats_sample(self):
        field = "city"
        distribution_query = f"with distribution as (select meta().distributions.{field} from system:dictionary where `bucket` = \"travel-sample\" and `scope` = \"{self.scope}\" and `keyspace` = \"{self.collection}\") select distribution[0].{field}.sampleSize"
        update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}({field}) WITH {{'sample_size':{self.sample_size}}}"
        if self.scope == '_default' and self.collection == '_default':
            min_size, max_size = 11507, 31591
        else:
            min_size, max_size = 1424, 1968
        try:
            # run stats
            self.run_cbq_query(query=update_stats)
            # check resolution
            self.sleep(3)
            distribution = self.run_cbq_query(query=distribution_query)
            if self.sample_size >= min_size and self.sample_size <=max_size:
                self.assertTrue(distribution['results'][0]['sampleSize'] >= self.sample_size)
            elif self.sample_size >= max_size:
                self.assertTrue(distribution['results'][0]['sampleSize'] >= min_size)
            elif self.scope == '_default':
                self.assertTrue(distribution['results'][0]['sampleSize'] >= min_size)
            else:
                self.assertEqual(distribution['results'][0]['sampleSize'], max_size)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def run_update_stats(self, query, server):
        try:
            results = self.run_cbq_query(query=query,server=server)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")

    def test_kill_service(self):
        node1 = self.servers[0]
        update_stats = "UPDATE STATISTICS FOR `travel-sample` INDEX ((select raw name from system:indexes where state = 'online' and keyspace_id = 'travel-sample')) WITH {'update_statistics_timeout':240}"
        th = threading.Thread(target=self.run_update_stats,args=(update_stats, node1))
        remote_client = RemoteMachineShellConnection(node1)
        # Spawn update statistics in a thread
        th.start()
        # Kill indexer
        self.sleep(1)
        self.log.info(f"Kill process: {self.process} ...")
        remote_client.terminate_process(process_name=self.process, force=True)
        th.join()
        self.sleep(3)
        try:
            self.run_cbq_query(query=update_stats, server=node1)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_drop_bucket(self):
        histogram_query = "SELECT `scope`, `collection`, `histogramKey` from `travel-sample`.`_system`.`_query` data WHERE type = 'histogram'"
        histogram_expected = [
            {"bucket": "travel-sample", "collection": "_default", "histogramKey": "city", "scope": "_default"}
        ]
        update_stats = "UPDATE STATISTICS `travel-sample`(city) WITH {'update_statistics_timeout':600}"
        try:
            stats = self.run_cbq_query(query=update_stats, query_params={'timeout':'600s'})
            # drop and recreate bucket
            self.log.info("Drop travel-sample bucket")
            self.delete_bucket("travel-sample")
            self.sleep(2)
            self.log.info("Recreate travel-sample bucket")
            self.rest.load_sample("travel-sample")
            init_time = time.time()
            while True:
                next_time = time.time()
                query_response = self.run_cbq_query("SELECT COUNT(*) FROM `" + self.bucket_name + "`")
                self.log.info(f"{self.bucket_name}+ count: {query_response['results'][0]['$1']}")
                if query_response['results'][0]['$1'] == 31591:
                    break
                if next_time - init_time > 600:
                    break
                time.sleep(2)
            # update stats after drop sytem bucket
            stats = self.run_cbq_query(query=update_stats)
            # check stats
            histogram = self.run_cbq_query(query=histogram_query)
            self.assertEqual(histogram['results'],histogram_expected)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_missing_field(self):
        for field in ["fake_field", "DISTINCT (ARRAY (`v`.`day`) FOR `v` IN `fake_field` END)"]:
            update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}({field})"
            try:
                self.run_cbq_query(query=update_stats)
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()
    
    def test_missing_keyspace(self):
        error_code = 12003
        fake_keyspaces = {
            "`fake-bucket`": "Keyspace not found in CB datastore: default:fake-bucket - cause: No bucket named fake-bucket",
            "`travel-sample`.inventory.`fake-collection`": "Keyspace not found in CB datastore: default:travel-sample.inventory.fake-collection"
        }
        for keyspace in fake_keyspaces:
            update_stats = f"{self.UPDATE_STATISTICS} {keyspace}(city)"
            try:
                self.run_cbq_query(query=update_stats)
            except CBQError as ex:
                error = self.process_CBQE(ex)
                self.assertEqual(error['code'], error_code)
                self.assertEqual(error['msg'], fake_keyspaces[keyspace])

    def test_multi_node(self):
        node1 = self.servers[0]
        node2 = self.servers[1]
        update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}(city) WITH {{'update_statistics_timeout':600}}"
        explain_query = f"explain select airportname from {self.keyspace} where city = 'Lyon'"
        try:
            explain_before = self.run_cbq_query(query=explain_query, server=node2)
            self.log.info(f"explain before update statistics on {node2.ip}: {explain_before['results'][0]}")
            self.assertEqual(list(explain_before['results'][0].keys()), ['plan', 'text'])
            # run update statistics
            self.run_cbq_query(query=update_stats, server=node1)
            explain_after = self.run_cbq_query(query=explain_query, server=node2)
            self.log.info(f"explain after update statistics on {node2.ip}: {explain_after['results'][0]}")
            self.assertTrue(explain_after['results'][0]['cost'] > 0 and explain_after['results'][0]['cardinality'] > 0)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_stats_query_join(self):
        update_stats = f"{self.UPDATE_STATISTICS} `travel-sample`.inventory.airport(city) WITH {{'update_statistics_timeout':600}}"
        explain_query = f"explain SELECT DISTINCT  MIN(aport.airportname) AS Airport__Name, MIN(lmark.name) AS Landmark_Name, MIN(aport.tz) AS Landmark_Time FROM `travel-sample`.inventory.airport aport LEFT JOIN `travel-sample`.inventory.landmark lmark ON aport.city = lmark.city WHERE lmark.country = 'United States' GROUP BY lmark.name ORDER BY lmark.name LIMIT 3"
        try:
            explain_before = self.run_cbq_query(query=explain_query)
            self.log.info(f"explain before update statistics: {explain_before['results'][0]}")
            fetch_operator = explain_before['results'][0]['plan']['~children'][0]['~children'][1]
            self.assertEqual(list(fetch_operator.keys()), ['#operator', 'as', 'bucket', 'early_projection', 'keyspace', 'namespace', 'scope'])
            # run update statistics
            self.run_cbq_query(query=update_stats)
            explain_after = self.run_cbq_query(query=explain_query)
            self.log.info(f"explain after update statistics: {explain_after['results'][0]}")
            fetch_operator = explain_after['results'][0]['plan']['~children'][0]['~children'][1]['optimizer_estimates']
            self.assertTrue(fetch_operator['cost'] > 0 and fetch_operator['cardinality'] > 0)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_stats_query(self):
        update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}(city, free_internet) WITH {{'update_statistics_timeout':600}}"
        explain_query = f"explain select name, city from {self.keyspace} where type = 'hotel' and state = 'Rhône-Alpes' and city='Chamonix-Mont-Blanc' and vacancy"
        try:
            explain_before = self.run_cbq_query(query=explain_query)
            interscan_operator = explain_before['results'][0]['plan']['~children'][0]['scans'][0]
            # index_definition_checksum is added to index scans from 8.5; the point here is
            # that there are no optimizer_estimates before UPDATE STATISTICS
            interscan_operator.pop('index_definition_checksum', None)
            self.assertEqual(list(interscan_operator.keys()), ['#operator', 'index', 'index_id', 'index_projection', 'keyspace', 'namespace', 'spans', 'using'])
            # run update statistics
            self.run_cbq_query(query=update_stats)
            explain_after = self.run_cbq_query(query=explain_query)
            self.log.info(f"plan is: {explain_after['results'][0]['plan']}")
            self.assertTrue("optimizer_estimates" in str(explain_after['results'][0]['plan']))
            # run query
            self.run_cbq_query(query=explain_query[8:])
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_histogram(self):
        update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}(city)"
        update_histogram = "update `travel-sample`.`_system`.`_query` set histogram = 'abcdef' where type = 'histogram'"
        select_histogram = "select histogram from `travel-sample`.`_system`.`_query` WHERE type = 'histogram'"
        select_query = f"select airportname from {self.keyspace} where type = 'airport' and city = 'Lyon' order by airportname"
        expected_results = [
            {"airportname": "Bron"},
            {"airportname": "Lyon Part-Dieu Railway"},
            {"airportname": "Saint Exupery"}
        ]
        try:
            # update stats
            self.run_cbq_query(query=update_stats)
            # run query
            results = self.run_cbq_query(query=select_query)
            self.assertEqual(results['results'], expected_results)
            # update histogram
            self.run_cbq_query(query=update_histogram)
            histogram = self.run_cbq_query(query=select_histogram)
            self.assertEqual(histogram['results'], [{"histogram": "abcdef"}, {"histogram": "abcdef"}])
            # run query
            results = self.run_cbq_query(query=select_query)
            self.assertEqual(results['results'], expected_results)
            # update stats again and check histogram
            self.run_cbq_query(query=update_stats)
            histogram = self.run_cbq_query(query=select_histogram)
            self.assertNotEqual(histogram['results'], [{"histogram": "abcdef"}, {"histogram": "abcdef"}])
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_stats_insert(self):
        update_query_lyon = f"update {self.keyspace} set best_airport = 'yes' where type = 'airport' and city = 'Lyon'"
        update_query_portland = f"update {self.keyspace} set best_airport = 'yes' where type = 'airport' and city = 'Portland'"
        update_stats_city = f"{self.UPDATE_STATISTICS} {self.keyspace}(city)"
        update_stats_best_airport = f"{self.UPDATE_STATISTICS} {self.keyspace}(best_airport)"
        select_query_city = f"select airportname from {self.keyspace} where type = 'airport' and city = 'Lyon' order by airportname"
        select_query_best_airport = f"select airportname from {self.keyspace} where type = 'airport' and best_airport = 'yes' order by airportname"
        expected_results_lyon = [
            {"airportname": "Bron"},
            {"airportname": "Lyon Part-Dieu Railway"},
            {"airportname": "Saint Exupery"}
        ]
        expected_results_best_airport = [
            {"airportname": "Bron"},
            {"airportname": "Lyon Part-Dieu Railway"},
            {"airportname": "Portland Intl"},
            {"airportname": "Portland Intl Jetport"},
            {"airportname": "Saint Exupery"}
        ]
        try:
            # update stats city
            self.run_cbq_query(query=update_stats_city)
            # run query on city
            results = self.run_cbq_query(query=select_query_city)
            self.assertEqual(results['results'], expected_results_lyon)
            # insert data (best airport)
            self.run_cbq_query(query=update_query_lyon)
            # update stats city
            self.run_cbq_query(query=update_stats_city)
            # run query on city
            results = self.run_cbq_query(query=select_query_city)
            self.assertEqual(results['results'], expected_results_lyon)
            # update stats best
            self.run_cbq_query(query=update_stats_best_airport)
            # run query on city
            results = self.run_cbq_query(query=select_query_city)
            self.assertEqual(results['results'], expected_results_lyon)
            # run query on best
            results = self.run_cbq_query(query=select_query_best_airport)
            self.assertEqual(results['results'], expected_results_lyon)
            # insert data (best airport)
            self.run_cbq_query(query=update_query_portland)
            # run query on best
            results = self.run_cbq_query(query=select_query_best_airport)
            self.assertEqual(results['results'], expected_results_best_airport)
            # update stats best
            self.run_cbq_query(query=update_stats_best_airport)
            # run query on best
            results = self.run_cbq_query(query=select_query_best_airport)
            self.assertEqual(results['results'], expected_results_best_airport)
        except Exception as e:
            self.log.error(f"Update statistics failed: {e}")
            self.fail()

    def test_update_stats_batch(self):
        for batch in [0,10,5,99]:
            update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}(city) WITH {{'batch_size':{batch}}}"
            try:
                self.run_cbq_query(query=update_stats)
            except Exception as e:
                self.log.error(f"Update statistics failed: {e}")
                self.fail()

    def test_negative_batch(self):
        cases = [
            {'code': 5360, 'message': "'batch_size' option must be an integer, not string", 'batch_size': {'batch_size': '20'}},
            {'code': 5360, 'message': "'batch_size' option must be an integer, not float", 'batch_size': {'batch_size': 3.1}}
        ]
        for case in cases:
            error_code = case['code']
            error_message = case['message']
            update_stats = f"{self.UPDATE_STATISTICS} {self.keyspace}(city) WITH {case['batch_size']}"
            try:
                self.run_cbq_query(query=update_stats)
                self.fail(f"Query did not fail as expected with error: {error_message}")
            except CBQError as ex:
                error = self.process_CBQE(ex)
                self.assertEqual(error['code'], error_code)
                self.assertEqual(error['msg'], error_message)

    def test_more_than_ten_column(self):
        update_stats = "UPDATE STATISTICS FOR `travel-sample`.inventory.hotel(title, name, address, directions, phone, tollfree, email, fax, url, checkin, checkout, price, geo.lat, geo.lon, geo.accuracy)"
        select_distribution = "SELECT distributionKeys FROM system:dictionary WHERE `bucket` = 'travel-sample' and `keyspace` = 'hotel';"
        self.run_cbq_query(update_stats)
        system_dictionary = self.run_cbq_query(select_distribution)
        expected_result = [
            '(geo.accuracy)', '(geo.lat)', '(geo.lon)', '(meta().id)',
            'address', 'checkin', 'checkout', 'directions',
            'email', 'fax', 'name', 'phone', 'price',
            'title', 'tollfree', 'url']
        actual_result = system_dictionary['results'][0]['distributionKeys']
        actual_result.sort()
        self.assertEqual(actual_result, expected_result)

    def test_mb71031_no_duplicate_primary_index_on_query_collection(self):
        """
        MB-71031: _query collection must not have multiple primary indexes.
        Dropping ix_system_query and triggering UPDATE STATISTICS must not
        create a second primary — only one primary index should exist.
        """
        bucket = "travel-sample"
        query_collection = f"`{bucket}`._system._query"

        # Drop ix_system_query if present (cleanup from previous state)
        try:
            self.run_cbq_query(f"DROP INDEX ix_system_query ON {query_collection}")
            self.log.info("MB-71031: Dropped pre-existing ix_system_query")
        except CBQError:
            pass

        # Create a primary index (simulates post-name-change state where #primary exists)
        try:
            self.run_cbq_query(f"CREATE PRIMARY INDEX ON {query_collection}")
            self.log.info("MB-71031: Created primary index on _query collection")
        except CBQError:
            self.log.info("MB-71031: Primary index already exists, continuing")

        # Trigger UPDATE STATISTICS — previously this would create ix_system_query as a duplicate
        self.run_cbq_query(f"UPDATE STATISTICS FOR `{bucket}`.inventory.hotel(name)")
        self.log.info("MB-71031: UPDATE STATISTICS completed")

        # Verify via indexer REST endpoint (9102) that only 1 primary exists on _query collection
        index_node = self.get_nodes_from_services_map(service_type="index", get_all_nodes=False)
        index_rest = RestConnection(index_node)
        index_map = index_rest.get_indexer_metadata(return_system_query_scope=True)
        primary_indexes = [
            idx for idx in index_map.get('status', [])
            if idx.get('bucket') == bucket
            and idx.get('scope') == '_system'
            and idx.get('collection') == '_query'
            and 'PRIMARY INDEX' in idx.get('definition', '')
        ]
        self.log.info(f"MB-71031: Primary indexes on _query collection: {[idx.get('name') for idx in primary_indexes]}")
        self.assertEqual(len(primary_indexes), 1,
                         f"MB-71031: Expected exactly 1 primary index on _query collection "
                         f"but found {len(primary_indexes)}: {[idx.get('name') for idx in primary_indexes]}")

        # Cleanup
        try:
            self.run_cbq_query(f"DROP PRIMARY INDEX ON {query_collection}")
        except CBQError:
            self.log.info("MB-71031: Cleanup — primary index already dropped or not found")

    def test_mb70745_cbo_stats_key_with_double_colon(self):
        """
        MB-70745: UPDATE STATISTICS on an index whose key expression contains '::'
        must store stats correctly in _system._query.
        Previously, CBO stats documents with '::' in the key were rejected during restore.
        """
        scope = "mb70745_scope"
        collection = "mb70745_coll"
        index_name = "mb70745_idx"
        bucket = "travel-sample"

        try:
            self.run_cbq_query(f"CREATE SCOPE `{bucket}`.`{scope}` IF NOT EXISTS")
            self.sleep(2)
            self.run_cbq_query(f"CREATE COLLECTION `{bucket}`.`{scope}`.`{collection}` IF NOT EXISTS")
            self.sleep(2)
            self.run_cbq_query(
                f"INSERT INTO `{bucket}`.`{scope}`.`{collection}` (KEY _k, VALUE _v) "
                f"SELECT 'id::'||TO_STRING(i) AS _k, {{\"c1\": i, \"c2\": 100 + i}} AS _v "
                f"FROM ARRAY_RANGE(1, 1000) AS i"
            )
            self.log.info("MB-70745: Inserted 999 docs with '::' in keys")
            self.run_cbq_query(
                f"CREATE INDEX {index_name} ON `{bucket}`.`{scope}`.`{collection}`"
                f"(split(meta().id, '::')[1])"
            )
            self.log.info(f"MB-70745: Created index {index_name} with '::' in key expression")
            self.run_cbq_query(
                f"UPDATE STATISTICS FOR `{bucket}`.`{scope}`.`{collection}` INDEX ({index_name})"
            )
            self.log.info("MB-70745: UPDATE STATISTICS completed")
            result = self.run_cbq_query(
                f"SELECT COUNT(*) AS cnt FROM `{bucket}`.`_system`.`_query` "
                f"WHERE type = 'histogram' AND `collection` = '{collection}'"
            )
            count = result['results'][0].get('cnt', 0)
            self.assertGreater(count, 0,
                               f"MB-70745: No histogram stats found in _system._query for {collection}")
            self.log.info(f"MB-70745: {count} histogram entries stored — '::' key handled correctly")
        finally:
            try:
                self.run_cbq_query(f"DROP INDEX {index_name} ON `{bucket}`.`{scope}`.`{collection}`")
            except Exception:
                pass
            try:
                self.run_cbq_query(f"DROP COLLECTION `{bucket}`.`{scope}`.`{collection}` IF EXISTS")
            except Exception:
                pass
            try:
                self.run_cbq_query(f"DROP SCOPE `{bucket}`.`{scope}` IF EXISTS")
            except Exception:
                pass

    def test_mb70666_index_updated_timestamp_in_dictionary(self):
        """
        MB-70666: The 'updated' timestamp for index optimizer stats must appear
        in system:dictionary under each index entry after UPDATE STATISTICS runs.
        Previously, the per-index 'updated' field was missing.
        """
        bucket = "travel-sample"
        index_name = "mb70666_idx"
        try:
            try:
                self.run_cbq_query(
                    f"CREATE INDEX {index_name} ON `{bucket}`.`inventory`.`hotel`(city, country)"
                )
            except CBQError:
                self.log.info(f"MB-70666: Index {index_name} already exists, continuing")
            self.sleep(2)

            self.run_cbq_query(
                f"UPDATE STATISTICS FOR `{bucket}`.`inventory`.`hotel`(city, country)"
            )
            self.log.info("MB-70666: UPDATE STATISTICS completed")
            self.sleep(3)

            result = self.run_cbq_query(
                f"SELECT * FROM system:dictionary WHERE `bucket` = '{bucket}' "
                f"AND `scope` = 'inventory' AND `keyspace` = 'hotel'"
            )
            self.assertGreater(len(result['results']), 0,
                               "MB-70666: No dictionary entry found for hotel collection")

            dictionary = result['results'][0]['dictionary']
            indexes = dictionary.get('indexes', [])
            self.assertGreater(len(indexes), 0,
                               "MB-70666: No indexes found in system:dictionary for hotel")

            our_index = next((idx for idx in indexes if idx.get('indexName') == index_name), None)
            self.assertIsNotNone(our_index,
                                 f"MB-70666: Index '{index_name}' not found in system:dictionary")
            self.assertIn('updated', our_index,
                          f"MB-70666: 'updated' timestamp missing from index '{index_name}': {our_index}")
            self.assertIsNotNone(our_index['updated'],
                                 f"MB-70666: 'updated' timestamp is None for index '{index_name}'")
            self.log.info(f"MB-70666: Index '{index_name}' has updated={our_index['updated']} — fix verified")

        finally:
            try:
                self.run_cbq_query(
                    f"DROP INDEX {index_name} ON `{bucket}`.`inventory`.`hotel`"
                )
            except CBQError:
                pass

    def test_mb71168_aggregate_case_expressions_correctness(self):
        """
        MB-71168: Complex aggregate CASE expressions previously took ~14s vs ~6s
        for an equivalent LET-based rewrite. Fix caches aggregate string so
        expressions are not computed multiple times per row.
        Verifies both query forms return identical results.
        """
        bucket = "travel-sample"
        scope = "mb71168_scope"
        collection = "mb71168_coll"
        ix1 = "mb71168_ix1"
        ix2 = "mb71168_ix2"
        doc_count = 10000

        try:
            self.run_cbq_query(f"CREATE SCOPE `{bucket}`.`{scope}` IF NOT EXISTS")
            self.sleep(2)
            self.run_cbq_query(f"CREATE COLLECTION `{bucket}`.`{scope}`.`{collection}` IF NOT EXISTS")
            self.sleep(2)

            # Insert test docs matching the bug repro pattern
            self.run_cbq_query(f"""
                UPSERT INTO `{bucket}`.`{scope}`.`{collection}` (KEY k, VALUE doc)
                SELECT "k"||TO_STR(d) AS k,
                       {{"updated":"2026-03-25T01:00:00",
                         "created":"2026-03-25T01:00:00",
                         "geo": CASE WHEN IMOD(d,2) == 0 THEN "US" ELSE MISSING END,
                         "segment":"consumer",
                         "comparisonResults":{{
                             "v1-vs-v2":{{"summary":{{"overallMatch": CASE IMOD(d,4) WHEN 0 THEN true WHEN 1 THEN false WHEN 2 THEN NULL END, "totalFields": IMOD(d,7)}}}},
                             "v1-vs-v3":{{"summary":{{"overallMatch": CASE IMOD(d,4) WHEN 0 THEN true WHEN 1 THEN false WHEN 2 THEN NULL END, "totalFields": IMOD(d,7)}}}},
                             "v1-vs-v4":{{"summary":{{"overallMatch": CASE IMOD(d,4) WHEN 0 THEN true WHEN 1 THEN false WHEN 2 THEN NULL END, "totalFields": IMOD(d,7)}}}}
                         }}}} AS doc
                FROM ARRAY_RANGE(0,{doc_count}) AS d
            """)
            self.log.info(f"MB-71168: Inserted {doc_count} docs")

            self.run_cbq_query(
                f"CREATE INDEX {ix1} ON `{bucket}`.`{scope}`.`{collection}`(geo, segment, created)"
            )
            self.run_cbq_query(
                f"CREATE INDEX {ix2} ON `{bucket}`.`{scope}`.`{collection}`("
                f"updated, "
                f"comparisonResults.`v1-vs-v2`.summary.overallMatch, comparisonResults.`v1-vs-v2`.summary.totalFields, "
                f"comparisonResults.`v1-vs-v3`.summary.overallMatch, comparisonResults.`v1-vs-v3`.summary.totalFields, "
                f"comparisonResults.`v1-vs-v4`.summary.overallMatch, comparisonResults.`v1-vs-v4`.summary.totalFields)"
            )
            self.sleep(3)
            self.log.info("MB-71168: Indexes created")

            ks = f"`{bucket}`.`{scope}`.`{collection}`"
            where = (f'cr.updated BETWEEN "2026-03-25T00:00:00" AND "2026-03-25T23:59:59" '
                     f'AND od.created BETWEEN "2026-03-25T00:00:00" AND "2026-03-25T23:59:59" '
                     f'AND od.geo = "US" AND od.segment = "consumer"')

            # Original complex query — repeated CASE expressions in each COUNT
            complex_query = f"""
                SELECT COUNT(1) AS totalOrders,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v2`.summary.overallMatch = true AND cr.comparisonResults.`v1-vs-v2`.summary.totalFields > 0 THEN 1 END) AS v1v2_success,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v2`.summary.overallMatch = false THEN 1 END) AS v1v2_failures,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v2`.summary.overallMatch IS NULL THEN 1 END) AS v1v2_null,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v3`.summary.overallMatch = true AND cr.comparisonResults.`v1-vs-v3`.summary.totalFields > 0 THEN 1 END) AS v1v3_success,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v3`.summary.overallMatch = false THEN 1 END) AS v1v3_failures,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v3`.summary.overallMatch IS NULL THEN 1 END) AS v1v3_null,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v4`.summary.overallMatch = true AND cr.comparisonResults.`v1-vs-v4`.summary.totalFields > 0 THEN 1 END) AS v1v4_success,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v4`.summary.overallMatch = false THEN 1 END) AS v1v4_failures,
                    COUNT(CASE WHEN cr.comparisonResults.`v1-vs-v4`.summary.overallMatch IS NULL THEN 1 END) AS v1v4_null
                FROM {ks} cr
                JOIN {ks} AS od ON META(cr).id = META(od).id
                WHERE {where}
            """

            # LET-based rewrite — expressions computed once
            let_query = f"""
                SELECT COUNT(1) AS totalOrders,
                    COUNT(v2s) AS v1v2_success, COUNT(v2f) AS v1v2_failures, COUNT(v2n) AS v1v2_null,
                    COUNT(v3s) AS v1v3_success, COUNT(v3f) AS v1v3_failures, COUNT(v3n) AS v1v3_null,
                    COUNT(v4s) AS v1v4_success, COUNT(v4f) AS v1v4_failures, COUNT(v4n) AS v1v4_null
                FROM {ks} cr
                JOIN {ks} AS od ON META(cr).id = META(od).id
                LET v2s = CASE WHEN cr.comparisonResults.`v1-vs-v2`.summary.overallMatch = true AND cr.comparisonResults.`v1-vs-v2`.summary.totalFields > 0 THEN 1 END,
                    v2f = CASE WHEN cr.comparisonResults.`v1-vs-v2`.summary.overallMatch = false THEN 1 END,
                    v2n = CASE WHEN cr.comparisonResults.`v1-vs-v2`.summary.overallMatch IS NULL THEN 1 END,
                    v3s = CASE WHEN cr.comparisonResults.`v1-vs-v3`.summary.overallMatch = true AND cr.comparisonResults.`v1-vs-v3`.summary.totalFields > 0 THEN 1 END,
                    v3f = CASE WHEN cr.comparisonResults.`v1-vs-v3`.summary.overallMatch = false THEN 1 END,
                    v3n = CASE WHEN cr.comparisonResults.`v1-vs-v3`.summary.overallMatch IS NULL THEN 1 END,
                    v4s = CASE WHEN cr.comparisonResults.`v1-vs-v4`.summary.overallMatch = true AND cr.comparisonResults.`v1-vs-v4`.summary.totalFields > 0 THEN 1 END,
                    v4f = CASE WHEN cr.comparisonResults.`v1-vs-v4`.summary.overallMatch = false THEN 1 END,
                    v4n = CASE WHEN cr.comparisonResults.`v1-vs-v4`.summary.overallMatch IS NULL THEN 1 END
                WHERE {where}
            """

            complex_result = self.run_cbq_query(complex_query, query_params={"timeout": "300s"})
            self.assertEqual(complex_result['status'], 'success', f"MB-71168: Complex query failed: {complex_result}")
            complex_elapsed = complex_result['metrics']['elapsedTime']
            self.log.info(f"MB-71168: Complex query elapsed: {complex_elapsed}")

            let_result = self.run_cbq_query(let_query, query_params={"timeout": "300s"})
            self.assertEqual(let_result['status'], 'success', f"MB-71168: LET query failed: {let_result}")
            let_elapsed = let_result['metrics']['elapsedTime']
            self.log.info(f"MB-71168: LET query elapsed: {let_elapsed}")

            # Verify both return same results
            self.assertEqual(complex_result['results'], let_result['results'],
                             f"MB-71168: Results mismatch between complex and LET queries")
            self.log.info("MB-71168: Both queries return identical results — fix verified")

        finally:
            try:
                self.run_cbq_query(f"DROP INDEX {ix1} ON `{bucket}`.`{scope}`.`{collection}`")
            except Exception:
                pass
            try:
                self.run_cbq_query(f"DROP INDEX {ix2} ON `{bucket}`.`{scope}`.`{collection}`")
            except Exception:
                pass
            try:
                self.run_cbq_query(f"DROP COLLECTION `{bucket}`.`{scope}`.`{collection}` IF EXISTS")
            except Exception:
                pass
            try:
                self.run_cbq_query(f"DROP SCOPE `{bucket}`.`{scope}` IF EXISTS")
            except Exception:
                pass

    def test_mb73586_index_stats_with_zero_residency(self):
        """
        MB-73586: UPDATE STATISTICS INDEX ALL must capture non-zero index stats
        even when the index memory residence ratio is 0.

        Verification steps per Bingjie Miao (bug reporter):
          1. Load travel-sample, all indexes built (done in setUp via load_sample=True).
          2. Restart server so indexes are 0% memory resident.
          3. UPDATE STATISTICS FOR `travel-sample`.inventory.route INDEX ALL
          4. SELECT * FROM system:dictionary WHERE `bucket`="travel-sample" AND `keyspace`="route"
          5. Each index entry in 'indexes' has an 'indexStats' list; inside that list:
             numPages/numItems/avgPageSize/avgItemSize must NOT be 0;
             resRatio MUST be 0 (confirms stats captured while truly 0% resident).

        system:dictionary shape (Bingjie's example):
          { "indexName": "...",
            "indexStats": [{ "avgItemSize": N, "avgPageSize": N,
                             "numItems": N, "numPages": N, "resRatio": 0 }],
            "updated": "..." }
        """
        bucket = "travel-sample"
        scope = "inventory"
        collection = "route"

        # travel-sample is already loaded and indexes are online via setUp (load_sample=True).
        self.wait_for_all_indexes_online(build_deferred=True)

        # Restart couchbase on all index nodes to flush in-memory pages → 0% residency.
        index_nodes = self.get_nodes_from_services_map(service_type="index", get_all_nodes=True)
        if not index_nodes:
            index_nodes = [self.master]
        for node in index_nodes:
            shell = RemoteMachineShellConnection(node)
            try:
                shell.stop_couchbase()
                self.sleep(5)
                shell.start_couchbase()
            finally:
                shell.disconnect()

        # Wait for indexer back up and indexes online (they start at 0% residency after restart).
        self.sleep(30)
        self.wait_for_all_indexes_online(build_deferred=False)

        # Log residency for route indexes to confirm the scenario before capturing stats.
        index_node = index_nodes[0]
        indexer_rest = RestConnection(index_node)
        storage_stats = indexer_rest.get_index_storage_stats()
        zero_residency_found = False
        for index_key in storage_stats:
            if collection not in index_key:
                continue
            for shard_stats in storage_stats[index_key].values():
                if isinstance(shard_stats, dict) and "MainStore" in shard_stats:
                    rr = shard_stats["MainStore"].get("resident_ratio", 1)
                    self.log.info("MB-73586: {0} resident_ratio={1}".format(index_key, rr))
                    if rr == 0:
                        zero_residency_found = True
        if not zero_residency_found:
            self.log.warning(
                "MB-73586: No route index at resident_ratio=0 right after restart "
                "-- indexes may have warmed up. Continuing to verify stats anyway."
            )

        # Step 3: UPDATE STATISTICS INDEX ALL (Bingjie's exact operation).
        self.run_cbq_query(
            "UPDATE STATISTICS FOR `{0}`.`{1}`.`{2}` INDEX ALL".format(bucket, scope, collection)
        )
        self.sleep(3)

        # Step 4: Query system:dictionary exactly as Bingjie specified (keyspace only, no scope).
        result = self.run_cbq_query(
            "SELECT * FROM system:dictionary WHERE `bucket` = '{0}' AND `keyspace` = '{1}'".format(
                bucket, collection)
        )
        self.assertGreater(
            len(result['results']), 0,
            "MB-73586: No system:dictionary entry for {0}.{1}.{2}".format(bucket, scope, collection)
        )

        dictionary = result['results'][0].get('dictionary', {})
        indexes = dictionary.get('indexes', [])
        self.assertGreater(
            len(indexes), 0,
            "MB-73586: 'indexes' empty in system:dictionary for {0}.{1} -- "
            "pre-fix CBO drops all stats when resident_ratio=0".format(scope, collection)
        )

        # Step 5: Validate stats inside indexStats list for each index.
        # All stat fields must be non-zero; resRatio must be 0 (confirms 0%-residency scenario).
        # A restart does not guarantee 0% residency (plasma recovery warms pages back in), so
        # the resRatio CBO recorded decides whether the MB-73586 scenario was exercised.
        stat_fields = ['numPages', 'numItems', 'avgPageSize', 'avgItemSize']
        zero_residency_indexes = []
        for idx in indexes:
            index_name = idx.get('indexName', 'unknown')
            stats_list = idx.get('indexStats', [])
            self.assertGreater(
                len(stats_list), 0,
                "MB-73586: 'indexStats' empty for index '{0}'".format(index_name)
            )
            for stats_entry in stats_list:
                self.log.info("MB-73586: index={0} indexStats={1}".format(index_name, stats_entry))
                self.assertIn('resRatio', stats_entry,
                    "MB-73586: 'resRatio' missing from indexStats for index '{0}'".format(index_name))
                if stats_entry['resRatio'] == 0:
                    zero_residency_indexes.append(index_name)
                for field in stat_fields:
                    self.assertIn(
                        field, stats_entry,
                        "MB-73586: field '{0}' missing from indexStats for index '{1}'".format(
                            field, index_name)
                    )
                    self.assertNotEqual(
                        stats_entry[field], 0,
                        "MB-73586: '{0}'=0 for index '{1}' at resRatio={2} -- "
                        "pre-fix: CBO ignores stats at 0% residency. Full entry: {3}".format(
                            field, index_name, stats_entry['resRatio'], stats_entry)
                    )

        if not zero_residency_indexes:
            self.skipTest(
                "MB-73586: no route index was at 0% residency when UPDATE STATISTICS ran "
                "(index stats are non-zero, but the 0% residency scenario was not exercised)"
            )
        self.log.info(
            "MB-73586: non-zero stats captured at 0% memory residency for {0} -- fix verified".format(
                zero_residency_indexes)
        )



    def test_update_stats_pairs_index_spill(self):
        """
        UPDATE STATISTICS on a DISTINCT PAIRS(self) index with a tiny per-request memory_quota
        forces the histogram sort to spill many files. It must succeed (previously failed with
        error 5360 'Failed to write to spill file') and store the histogram.
        """
        scope = "pairs_spill_scope"
        collection = "pairs_spill_coll"
        keyspace = f"`{self.bucket_name}`.`{scope}`.`{collection}`"
        try:
            self.run_cbq_query(f"CREATE SCOPE `{self.bucket_name}`.`{scope}` IF NOT EXISTS")
            self.sleep(2)
            self.run_cbq_query(f"CREATE COLLECTION {keyspace} IF NOT EXISTS")
            self.sleep(5)
            for low in range(0, 40000, 10000):
                self.run_cbq_query(
                    f"UPSERT INTO {keyspace} (KEY k, VALUE v) "
                    f"SELECT 'd' || TO_STR(i) AS k, "
                    f"{{'type': 't' || TO_STR(i % 4), 'id': 'G' || TO_STR(i), "
                    f"'status': ['active', 'pending', 'closed'][i % 3], "
                    f"'email': 'u' || TO_STR(i) || '@example.org', "
                    f"'phones': ['555-' || TO_STR(i), '556-' || TO_STR(i % 97)], "
                    f"'assigned': {{'assigned': ARRAY {{'status': ['on', 'off'][(i + j) % 2], "
                    f"'items': ARRAY {{'sku': 'S' || TO_STR(i * 7 + k), 'qty': k}} FOR k IN ARRAY_RANGE(0, 3) END}} "
                    f"FOR j IN ARRAY_RANGE(0, 3) END, "
                    f"'byService': OBJECT 'G' || TO_STR(i * 10 + j): "
                    f"{{'active': (i + j) % 2 = 0, 'price': ROUND(RANDOM() * 300, 2), 'name': 'Plan ' || TO_STR(j)}} "
                    f"FOR j IN ARRAY_RANGE(0, 4) END}}, "
                    f"'byService': OBJECT 'G' || TO_STR(i * 10 + j): "
                    f"{{'active': (i + j) % 2 = 0, 'price': ROUND(RANDOM() * 300, 2), 'name': 'Service ' || TO_STR(j)}} "
                    f"FOR j IN ARRAY_RANGE(0, 5) END, "
                    f"'txn': {{'lines': ARRAY {{'itemId': 'I-' || TO_STR(i + j), 'seq': j, "
                    f"'ret': {{'amt': {{'_value': TO_STR(ROUND(RANDOM() * 5000, 2))}}}}}} FOR j IN ARRAY_RANGE(0, 4) END, "
                    f"'end': {{'_value': '2025-07-18T05:11:18.7284Z'}}}}, "
                    f"'notes': [{{'note': 'note text ' || TO_STR(i), 'tags': ['a', 'b']}}], "
                    f"'classification': {{'confidence': 0.7, 'labels': ['x', 'y']}}}} AS v "
                    f"FROM ARRAY_RANGE({low}, {low + 10000}) AS i")
            count = self.run_cbq_query(f"SELECT RAW COUNT(*) FROM {keyspace}")['results'][0]
            self.assertEqual(count, 40000, f"Expected 40000 docs loaded, got {count}")
            self.run_cbq_query(f"CREATE INDEX ix_pairs ON {keyspace}(DISTINCT PAIRS(self))")
            self.wait_for_all_indexes_online()
            # memory_quota is in MB; 1 forces the sort to spill on nearly every append
            self.run_cbq_query(f"UPDATE STATISTICS FOR {keyspace} INDEX ALL",
                               query_params={'memory_quota': 1})
            result = self.run_cbq_query(
                f"SELECT RAW META().id FROM `{self.bucket_name}`._system._query "
                f"WHERE META().id LIKE 'cbo::%{scope}.{collection}(histogram)%'")
            self.log.info(f"Histogram documents: {result['results']}")
            self.assertTrue(any('pairs' in key for key in result['results']),
                            f"No histogram stored for the PAIRS(self) index: {result['results']}")
        finally:
            self.run_cbq_query(f"DROP SCOPE `{self.bucket_name}`.`{scope}` IF EXISTS")
