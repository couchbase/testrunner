import time
from lib.membase.api.rest_client import RestConnection
from lib.remote.remote_util import RemoteMachineShellConnection
import os
from .tuq import QueryTests
from deepdiff import DeepDiff
import re
class QueryAiQGTests(QueryTests):

    # Floats are rounded to this many decimals before comparing (see _round_floats), and values
    # that still differ by at most one rounding step are treated as equal (see _diff_results).
    FLOAT_DECIMALS = 6

    @staticmethod
    def _round_floats(obj, ndigits=FLOAT_DECIMALS):
        """Recursively round floats before handing results to DeepDiff(ignore_order=True).
        That pairing step runs before significant_digits rounding, so a float-only difference
        from non-associative SUM() aggregation (a different partial-sum merge order between
        plans, not a real data mismatch) can fail to pair at all and show up as one item
        added/removed instead of a tolerated match. Pre-rounding here avoids that without
        needing DeepDiff's math_epsilon param, which this repo's pinned deepdiff==5.0.2 (see
        requirements.txt) does not support.
        """
        if isinstance(obj, float):
            return round(obj, ndigits)
        if isinstance(obj, dict):
            return {k: QueryAiQGTests._round_floats(v, ndigits) for k, v in obj.items()}
        if isinstance(obj, list):
            return [QueryAiQGTests._round_floats(v, ndigits) for v in obj]
        return obj

    @staticmethod
    def _diff_results(actual, expected, ndigits=FLOAT_DECIMALS):
        """DeepDiff of two query results that tolerates float noise from a different aggregation
        order between plans. Rounding alone fails when a value sits on a rounding boundary
        (an AVG of cent prices such as 421.175 rounds to .17 on one plan and .18 on the other),
        so numeric changes of at most one rounding step, or a tiny relative amount for large
        values, are dropped. Any other difference (missing or extra rows, NULL vs number,
        a larger numeric change) is returned as before."""
        diff = DeepDiff(QueryAiQGTests._round_floats(actual, ndigits),
                        QueryAiQGTests._round_floats(expected, ndigits),
                        ignore_order=True, significant_digits=5)
        if not diff or not set(diff.keys()) <= {'values_changed', 'type_changes'}:
            return diff
        step = 1.5 * 10 ** -ndigits

        def is_number(v):
            return isinstance(v, (int, float)) and not isinstance(v, bool)

        def within_noise(change):
            old, new = change.get('old_value'), change.get('new_value')
            if not (is_number(old) and is_number(new)):
                return False
            return abs(old - new) <= max(step, 1e-9 * max(abs(old), abs(new)))

        for kind in ('values_changed', 'type_changes'):
            if kind in diff and all(within_noise(c) for c in diff[kind].values()):
                del diff[kind]
        return diff

    def setUp(self):
        super(QueryAiQGTests, self).setUp()
        self.log.info("==============  QueryAiQGTests setup has started ==============")
        self.sql_file_path = self.input.param("sql_file_path", "resources/AiQG/sql/sample_queries.sql")
        self.query_number = self.input.param("query_number", 1) # Changed default to 1
        self.query_context = self.input.param("query_context", "default._default")
        self.gen_hotel_data = self.input.param("gen_hotel_data", False)
        self.gen_hotel_factor = self.input.param("gen_hotel_factor", 1000)
        self.log.info("==============  QueryAiQGTests setup has ended ==============")
        self.log_config_info()

    def suite_setUp(self):
        super(QueryAiQGTests, self).suite_setUp()
        self.log.info("==============  QueryAiQGTests suite_setup has started ==============")
        # Create and load collections in default._default scope
        try:
            collections_config = {
                'hotel': {'key_field': 'hotel_id', 'prefix': 'hotel'},
                'reviews': {'key_field': 'review_id', 'prefix': 'review'}, 
                'bookings': {'key_field': 'booking_id', 'prefix': 'booking'},
                'users': {'key_field': 'user_id', 'prefix': 'user'}
            }

            # Generate data locally using gen.py
            if self.gen_hotel_data:
                self.log.info("Generating test data...")
                gen_cmd = f"python3 resources/AiQG/data/gen.py --hotels {30*self.gen_hotel_factor} --users {100*self.gen_hotel_factor} --bookings {150*self.gen_hotel_factor} --reviews {50*self.gen_hotel_factor} --seed 42 --output-dir resources/AiQG/data"
                self.log.info(f"Running command: {gen_cmd}")
                output = os.system(gen_cmd)
                error = output != 0
                if error:
                    self.log.error(f"Error generating data: {error}")
                    raise Exception(f"Failed to generate data")
                self.log.info("Successfully generated test data")

            shell = RemoteMachineShellConnection(self.master)
            for collection, config in collections_config.items():
                try:
                    # Create collection
                    self.run_cbq_query(f"CREATE COLLECTION default._default.{collection} IF NOT EXISTS")
                    self.log.info(f"Created collection: {collection}")

                    # Copy data file to remote
                    src_file = f"resources/AiQG/data/{collection}.json"
                    des_file = f"/tmp/{collection}.json"
                    shell.copy_file_local_to_remote(src_file, des_file)
                    self.log.info(f"Copied {collection} data file to remote")

                    # Import data using cbimport
                    import_cmd = f"/opt/couchbase/bin/cbimport json --cluster {self.master.ip} "\
                               f"--username {self.master.rest_username} "\
                               f"--password {self.master.rest_password} "\
                               f"--bucket default "\
                               f"--scope-collection-exp _default.{collection} "\
                               f"--format list "\
                               f"--generate-key \"{config['prefix']}::%{config['key_field']}%\" "\
                               f"--dataset file:///tmp/{collection}.json"
                    
                    output, error = shell.execute_command(import_cmd)
                    if error:
                        self.log.error(f"Error importing {collection} data: {error}")
                        raise Exception(f"Failed to import {collection} data")
                    self.log.info(f"Successfully imported {collection} data: {output}")

                    # Create primary index and update statistics
                    self.run_cbq_query(f"CREATE PRIMARY INDEX idx_primary_{collection} IF NOT EXISTS ON {collection}", query_context=self.query_context)
                    self.run_cbq_query(f"UPDATE STATISTICS FOR {collection} INDEX(`idx_primary_{collection}`)", query_context=self.query_context)
                    self.log.info(f"Created primary index and updated statistics for {collection}")

                except Exception as e:
                    self.log.error(f"Error processing collection {collection}: {str(e)}")
                    raise

            shell.disconnect()

        except Exception as e:
            self.log.error(f"Error creating collections: {str(e)}")
            raise
        self.log.info("==============  QueryAiQGTests suite_setup has ended ==============")
        self.log_config_info()

    def tearDown(self):
        self.log_config_info()
        self.log.info("==============  QueryAiQGTests tearDown has started ==============")
        self.log.info("==============  QueryAiQGTests tearDown has ended ==============")
        super(QueryAiQGTests, self).tearDown()

    def suite_tearDown(self):
        self.log_config_info()
        self.log.info("==============  QueryAiQGTests suite_tearDown has started ==============")
        self.log.info("==============  QueryAiQGTests suite_tearDown has ended ==============")
        super(QueryAiQGTests, self).suite_tearDown()

    def test_AiQG_runner(self):
        # Read queries from file
        try:
            with open(self.sql_file_path, 'r') as f:
                queries = f.readlines()
        except FileNotFoundError:
            self.log.error(f"SQL file not found: {self.sql_file_path}")
            raise
        except Exception as e:
            self.log.error(f"Error reading SQL file: {str(e)}")
            raise

        # Validate query number (adjusted for 1-based indexing)
        if self.query_number < 1 or self.query_number > len(queries):
            raise ValueError(f"Invalid query number {self.query_number}. File contains {len(queries)} queries.")

        # Get the specified query (adjusted for 1-based indexing)
        query = queries[self.query_number - 1].strip()

        if query:  # Ensure query isn't empty
            try:
                # Drop any existing indexes and use sequential scan for first query run
                try:
                    result = self.run_cbq_query("SELECT name,keyspace_id,scope_id,bucket_id FROM system:indexes")
                    for index in result['results']:
                        if 'scope_id' not in index or 'bucket_id' not in index:
                            self.run_cbq_query(f"DROP INDEX default:{index['keyspace_id']}.{index['name']}")
                        else:
                            self.run_cbq_query(f"DROP INDEX default:{index['bucket_id']}.{index['scope_id']}.{index['keyspace_id']}.{index['name']}")
                    self.log.info("Dropped all existing indexes")
                except Exception as e:
                    self.log.error(f"Error dropping indexes: {str(e)}")
                    raise

                # Execute the query
                try:
                    expected_result = self.run_cbq_query(query,query_context=self.query_context)
                    self.log.info(f"Successfully executed the query {self.query_number}: {query} without any indexes")
                except Exception as e:
                    self.log.warning(f"Error executing query {self.query_number}: {query}")
                    if "cannot have more than 1000 documents without appropriate secondary index" in str(e):
                        expected_result = None
                    else:
                        raise

                # Get index recommendations from advisor and create indexes
                main_index_name, subquery_index_names = self._create_recommended_indexes(query)

                # Get explain plan and validate indexes are being used
                explain_result = self.run_cbq_query(f"EXPLAIN {query}",query_context=self.query_context)
                self.log.info(f"Explain plan for query {self.query_number}: {explain_result}")
                self._validate_indexes_in_plan(explain_result, main_index_name, subquery_index_names)

                # Execute the query
                memory_quota = self.input.param("memory_quota", 300)
                timeout = self.input.param("timeout", "600s")
                compare_cbo = self.input.param("compare_cbo", False)
                profile = self.input.param("profile", "off")
                compare_udf = self.input.param("compare_udf", False)
                compare_prepared = self.input.param("compare_prepared", False)
                node1 = self.servers[0]
                node2 = node1
                if len(self.servers) > 1:
                    node2 = self.servers[1]

                # if compare_udf then create inline sql++ udf with query
                if compare_udf:
                    udf_name = f"udf_query_{self.query_number}"
                    query = query.rstrip(';')
                    
                    # Check if query has a predicate with a string value
                    predicate = re.search(r"\s+(\w+)\.(\w+) = \"([^\"]+)\"", query, re.IGNORECASE)

                    if predicate:
                        field = predicate.group(2)
                        value = predicate.group(3)
                        query = query.replace(f'"{value}"', f"param_{field}")
                        self.run_cbq_query(f"CREATE OR REPLACE FUNCTION {udf_name}(param_{field}) {{ ({query}) }}", 
                                         query_context=self.query_context, server=node1)
                        self.log.info(f"Successfully created UDF {udf_name} on node {node1.ip}")
                        udf_query = f"SELECT {udf_name}('{value}')"
                    else:
                        self.run_cbq_query(f"CREATE OR REPLACE FUNCTION {udf_name}() {{ ({query}) }}", 
                                         query_context=self.query_context, server=node1)
                        self.log.info(f"Successfully created UDF {udf_name} on node {node1.ip}")
                        udf_query = f"SELECT {udf_name}()"

                    # Check explain plan for udf query
                    explain_udf = self.run_cbq_query(f"EXPLAIN FUNCTION {udf_name}", query_context=self.query_context)
                    self.log.info(f"Explain plan for UDF query {self.query_number}: {explain_udf}")
                    self._validate_indexes_in_plan(explain_udf, main_index_name, subquery_index_names, "udf")

                    # Execute udf query
                    actual_result = self.run_cbq_query(udf_query, 
                                                      query_context=self.query_context,
                                                      query_params={'memory_quota': memory_quota, 'timeout': timeout}, server=node2)
                    self.log.info(f"Successfully executed query {self.query_number} with UDF on node {node2.ip}: {query}")
                elif compare_prepared:
                    # prepare query
                    prepared_query = self.run_cbq_query(f"PREPARE prepared_query_{self.query_number} FROM {query}", query_context=self.query_context, server=node1)
                    self.log.info(f"Successfully prepared query {self.query_number} on node {node1.ip}: {prepared_query}")

                    # execute prepared query with profile timings to get explain plan
                    actual_result = self.run_cbq_query(f"EXECUTE prepared_query_{self.query_number}", query_context=self.query_context,
                                                      query_params={'memory_quota': memory_quota, 'timeout': timeout, 'profile': 'timings'}, server=node2)
                    self.log.info(f"Successfully executed query {self.query_number} with prepared query on node {node2.ip}: {query}")

                    # Check explain plan for prepared query
                    explain_prepared = actual_result['profile']['executionTimings']
                    self.log.info(f"Explain plan for prepared query {self.query_number}: {explain_prepared}")
                    self._validate_indexes_in_plan(explain_prepared, main_index_name, subquery_index_names, "prepared")
                elif compare_cbo:
                    # Wait for 3 seconds for stats to be updated
                    time.sleep(3)
                    # Get explain plan without CBO
                    explain_no_cbo = self.run_cbq_query(f"EXPLAIN {query}", query_context=self.query_context,
                                                       query_params={'use_cbo': False})
                    explain_str = str(explain_no_cbo)
                    # Check that CBO keywords are NOT present when CBO is disabled
                    if any(keyword in explain_str for keyword in ['optimizer_estimates', 'cardinality', 'fr_cost']):
                        self.log.error(f"Explain plan without CBO: {explain_no_cbo}")
                        self.fail(f"Explain plan without CBO should not contain CBO keywords for query {self.query_number}")

                    # Get explain plan with CBO
                    explain_cbo = self.run_cbq_query(f"EXPLAIN {query}", query_context=self.query_context,
                                                    query_params={'use_cbo': True})
                    explain_str = str(explain_cbo)
                    # Check that CBO keywords are present when CBO is enabled
                    if not all(keyword in explain_str for keyword in ['optimizer_estimates', 'cardinality', 'fr_cost']):
                        self.log.error(f"Explain plan with CBO: {explain_cbo}")
                        self.fail(f"Explain plan with CBO missing required keywords for query {self.query_number}")

                    # Run with CBO disabled
                    self.log.info(f"Executing query {self.query_number} without CBO...")
                    result_no_cbo = self.run_cbq_query(query, query_context=self.query_context, 
                                                      query_params={'memory_quota': memory_quota, 
                                                                  'timeout': timeout,
                                                                  'use_cbo': False,
                                                                  'profile': profile})
                    # Log usedMemory metrics
                    if "usedMemory" in result_no_cbo['metrics']:
                        self.log.info(f"Used memory for query {self.query_number} without CBO: {result_no_cbo['metrics']['usedMemory']}")

                    # Parse execution time to milliseconds
                    time_str_no_cbo = result_no_cbo['metrics']['executionTime']
                    time_no_cbo = self._parse_execution_time_to_ms(time_str_no_cbo)

                    self.log.info(f"Executing query {self.query_number} with CBO...")
                    result_cbo = self.run_cbq_query(query, query_context=self.query_context,
                                                   query_params={'memory_quota': memory_quota,
                                                               'timeout': timeout, 
                                                               'use_cbo': True,
                                                               'profile': profile})
                    # Log usedMemory metrics
                    if "usedMemory" in result_cbo['metrics']:
                        self.log.info(f"Used memory for query {self.query_number} with CBO: {result_cbo['metrics']['usedMemory']}")

                    # Parse execution time to milliseconds
                    time_str_cbo = result_cbo['metrics']['executionTime']
                    time_cbo = self._parse_execution_time_to_ms(time_str_cbo)

                    # Compare results
                    self.log.info("Comparing results between CBO and non-CBO runs...")
                    diff = self._diff_results(result_cbo['results'], result_no_cbo['results'])
                    if diff:
                        if len(str(diff)) < 5000:
                            self.log.error(f"Results do not match between CBO and non-CBO runs for query {self.query_number}. Differences: {diff}")
                        else:
                            self.log.error(f"Results do not match between CBO and non-CBO runs for query {self.query_number}. Differences too large to display.")
                        self.fail(f"Results do not match between CBO and non-CBO runs for query {self.query_number}")

                    # Compare execution times from metrics
                    time_diff_percent = ((time_no_cbo - time_cbo) / time_no_cbo) * 100
                    self.log.info(f"Query {self.query_number} execution times - No CBO: {time_str_no_cbo}, With CBO: {time_str_cbo}")
                    self.log.info(f"CBO improved execution time by {time_diff_percent:.1f}%")

                    if time_cbo > time_no_cbo * 1.33:  # Allow 33% margin
                        self.log.error(f"CBO execution was significantly slower for query {self.query_number}")
                        self.log.error(f"Explain plan without CBO: {explain_no_cbo}")
                        self.log.warning(f"CBO execution was {((time_cbo - time_no_cbo) / time_no_cbo) * 100:.1f}% slower than non-CBO for query {self.query_number}")
                    
                    actual_result = result_cbo  # Use CBO result for further validation
                else:
                    # Original execution path
                    actual_result = self.run_cbq_query(query, query_context=self.query_context, 
                                                     query_params={'memory_quota': memory_quota, 'timeout': timeout})
                    self.log.info(f"Successfully executed query {self.query_number}: {query} with secondary indexes, memory_quota={memory_quota} and timeout={timeout}")

                # Validate actual result matches expected result
                if expected_result is not None:
                    if compare_udf:
                        diff = self._diff_results(actual_result['results'][0]['$1'], expected_result['results'])
                    else:
                        diff = self._diff_results(actual_result['results'], expected_result['results'])
                    if diff:
                        # Only log diff if it's not too large
                        if len(str(diff)) < 5000:
                            self.log.error(f"Results do not match for query {self.query_number}. Differences: {diff}")
                        else:
                            self.log.error(f"Results do not match for query {self.query_number}. Differences too large to display.")
                        self.fail(f"Results do not match for query {self.query_number}")
            except Exception as e:
                error_msg = str(e)[:500] + "..." if len(str(e)) > 500 else str(e)
                self.log.error(f"Error details for query {self.query_number}: {error_msg}")
                self.fail(f"Error executing query {self.query_number}: {query}")

    def _validate_indexes_in_plan(self, explain_result, main_index_name, subquery_index_names, type="query"):
        explain_subqueries = None
        if type == "udf":
            explain_plan = explain_result['results'][0]['plans']
            explain_subqueries = explain_result['results'][0]
        elif type == "prepared":
            explain_plan = explain_result['~child']
            if '~subqueries' in explain_result:
                explain_subqueries = explain_result['~subqueries']
        else:
            explain_plan = explain_result['results'][0]['plan']
            if '~subqueries' in explain_result['results'][0]:
                explain_subqueries = explain_result['results'][0]['~subqueries']

        # Check main index usage
        if main_index_name:
            self.log.info(f"Checking main index: {main_index_name} in explain")
            self.assertTrue(main_index_name in str(explain_plan), f"Main index {main_index_name} is not being used in the query plan please check the plan{explain_plan}")

        # Check subquery indexes usage
        if subquery_index_names:
            for subquery_index in subquery_index_names:
                self.log.info(f"Checking subquery index: {subquery_index} in explain")
                if subquery_index == "no-keyspace":
                    self.log.info("Skipping index check for subquery as no keyspace found")
                else:
                    if explain_subqueries:
                        self.assertTrue(subquery_index in str(explain_subqueries), f"Subquery index {subquery_index} is not being used in the query plan please check the plan{explain_subqueries}")
                    else:
                        self.fail("No subquery indexes are being used in the query plan")

    def _create_recommended_indexes(self, query):
        """Helper method to get index recommendations and create indexes"""
        # Get index recommendations from advisor
        advise_query = f"ADVISE {query}"
        advise_result = self.run_cbq_query(advise_query)
        self.log.info(f"Index advice for query {self.query_number}: {advise_result}")

        # Variables to store and return index names
        main_index_name = None
        subquery_index_names = []

        # Create recommended indexes if any
        if 'advice' in advise_result['results'][0]:
            advice = advise_result['results'][0]['advice']['adviseinfo']
            # Handle main query indexes
            if 'recommended_indexes' in advice:
                # Handle covering indexes
                if 'covering_indexes' in advice['recommended_indexes']:
                    index = advice['recommended_indexes']['covering_indexes'][0]
                    try:
                        create_index_result = self.run_cbq_query(index['index_statement'],query_context=self.query_context)
                        main_index_name = create_index_result['results'][0]['name']
                        self.log.info(f"Created recommended covering index: {main_index_name}")
                    except Exception as e:
                        self.log.error(f"Error creating covering index: {str(e)}")

                # Handle regular indexes if no covering indexes are found
                elif 'indexes' in advice['recommended_indexes']:
                    index = advice['recommended_indexes']['indexes'][0]
                    try:
                        create_index_result = self.run_cbq_query(index['index_statement'],query_context=self.query_context)
                        main_index_name = create_index_result['results'][0]['name']
                        self.log.info(f"Created recommended index: {main_index_name}")
                    except Exception as e:
                        self.log.error(f"Error creating index: {str(e)}")

        # Handle subquery indexes
        if '~subqueries' in advise_result['results'][0]:
            for subquery in advise_result['results'][0]['~subqueries']:
                if 'recommended_indexes' in subquery['adviseinfo']:
                    # Handle no index recommendation at this time
                    if (subquery['adviseinfo']['recommended_indexes'] == "No index recommendation at this time: no keyspace found." or
                        subquery['adviseinfo']['recommended_indexes'] == "No secondary index recommendation at this time, primary index may apply."):
                        self.log.info(f"No index recommendation at this time for subquery: {subquery['adviseinfo']['recommended_indexes']}")
                        index_name = "no-keyspace"
                        subquery_index_names.append(index_name)
                    # Handle covering indexes for subquery
                    elif 'covering_indexes' in subquery['adviseinfo']['recommended_indexes']:
                        index = subquery['adviseinfo']['recommended_indexes']['covering_indexes'][0]
                        try:
                            # Add "IF NOT EXISTS" after index name
                            index_stmt = index['index_statement']
                            index_stmt = index_stmt.replace(" ON ", " IF NOT EXISTS ON ")
                            create_index_result = self.run_cbq_query(index_stmt, query_context=self.query_context)
                            index_name = create_index_result['results'][0]['name']
                            subquery_index_names.append(index_name)
                            self.log.info(f"Created recommended covering index for subquery: {index_name}")
                        except Exception as e:
                            self.log.error(f"Error creating covering index for subquery: {str(e)}")
                    # Handle regular indexes for subquery if no covering indexes
                    elif 'indexes' in subquery['adviseinfo']['recommended_indexes']:
                        index = subquery['adviseinfo']['recommended_indexes']['indexes'][0]
                        try:
                            # Add "IF NOT EXISTS" after index name
                            index_stmt = index['index_statement']
                            index_stmt = index_stmt.replace(" ON ", " IF NOT EXISTS ON ")
                            create_index_result = self.run_cbq_query(index_stmt, query_context=self.query_context)
                            index_name = create_index_result['results'][0]['name']
                            subquery_index_names.append(index_name)
                            self.log.info(f"Created recommended index for subquery: {index_name}")
                        except Exception as e:
                            self.log.error(f"Error creating index for subquery: {str(e)}")

        return main_index_name, subquery_index_names

    def _parse_execution_time_to_ms(self, time_str):
            """Helper method to parse execution time string to milliseconds.
            Handles formats like '100ms', '1.5s', and '1m7.459426389'
            """
            if time_str.endswith('ms'):
                return float(time_str[:-2])
            elif time_str.endswith('s') and not 'm' in time_str:
                return float(time_str[:-1]) * 1000
            elif 'm' in time_str:
                # Extract minutes and seconds from format like "1m2.346" or "1m23.456"
                match = re.match(r'(\d+)m(\d+\.\d+)', time_str)
                if match:
                    minutes = float(match.group(1))
                    seconds = float(match.group(2))
                    return (minutes * 60 + seconds) * 1000
                else:
                    return float(time_str[:-1]) * 60 * 1000