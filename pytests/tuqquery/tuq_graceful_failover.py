from .tuq import QueryTests
import re
import threading
import json
import time
from membase.api.rest_client import RestHelper
from membase.api.exception import CBQError

class QueryGracefulFailoverTests(QueryTests):

    def setUp(self):
        super(QueryGracefulFailoverTests, self).setUp()
        self.log.info("==============  QueryFilterTests setup has started ==============")
        self.graceful = self.input.param("graceful", False)
        self.action = self.input.param("action", "")
        self.thread_count = self.input.param("thread_count", 12)
        self.servicers_count = self.input.param("servicers_count", 8)

        # Because we want to have queries in running and queued state, number of query thread should be
        # greater than the number of servicers.
        self.assertTrue(self.thread_count > self.servicers_count, f"Make sure thread_count [{self.thread_count}] is greater than servicers_count [{self.servicers_count}]")

        # Let's make the query node (second node) has proper services per services_init
        query_node = self.servers[1]
        current_node_services = self.get_nodes_services()
        node_services = self.get_services(self.servers, self.services_init, start_node=1)
        if query_node.ip not in current_node_services.keys() or not current_node_services[query_node.ip] == node_services[0]:
            self.log.info(f"Remove and add node:{query_node} to the cluster with services: {node_services}")
            self.cluster.rebalance(self.servers, [], [query_node])
            self.cluster.rebalance(self.servers, [query_node], [], services = node_services)
        else:
            self.log.info(f"Query node aready has services: {current_node_services[query_node.ip]}")

        self.log.info("==============  QueryGracefulFailoverTests setup has completed ==============")
        self.log_config_info()

    def suite_setUp(self):
        super(QueryGracefulFailoverTests, self).suite_setUp()
        self.log.info("==============  QueryGracefulFailoverTests suite_setup has started ==============")
        # Add Javascript library and sleep function. This will be used to simulate long running queries.
        functions = 'function sleep(delay) { var start = new Date().getTime(); while (new Date().getTime() < start + delay); return delay; }'
        function_names = ["sleep"]
        self.log.info("Create helper library")
        self.create_library("helper", functions, function_names)
        self.run_cbq_query('CREATE OR REPLACE FUNCTION sleep(t) LANGUAGE JAVASCRIPT AS "sleep" AT "helper"')
        self.log.info("==============  QueryGracefulFailoverTests suite_setup has completed ==============")

    def tearDown(self):
        self.log.info("==============  QueryGracefulFailoverTests tearDown has started ==============")
        self.log.info("==============  QueryGracefulFailoverTests tearDown has completed ==============")
        super(QueryGracefulFailoverTests, self).tearDown()

    def suite_tearDown(self):
        self.log.info("==============  QueryGracefulFailoverTests suite_tearDown has started ==============")
        self.log.info("==============  QueryGracefulFailoverTests suite_tearDown has completed ==============")
        super(QueryGracefulFailoverTests, self).suite_tearDown()

    def run_query(self, query, server, results, index=1, waitfor=0, txid=None):
        try:
            self.sleep(waitfor)
            if txid:
                response = self.run_cbq_query(query=query,server=server,txnid=txid)
                commit = self.run_cbq_query(query="COMMIT",server=server,txnid=txid)
                try:
                    # We expect the query to fail here with error: "Service shut down"
                    # as we expect to still be in middle of the failover at this point
                    # Update: because of MB-56314 we don't expect to fail now
                    fail = self.run_cbq_query(query="select 10",server=server)
                    # self.log.fail("Query should have failed with error code 1180/1181")
                except CBQError as ex:
                    error = self.process_CBQE(ex)
                    self.assertTrue(error['code'] == 1180 or error['code'] == 1181)
                    self.assertTrue(error['msg'] == "Service shut down" or error['msg'] == "Service shutting down")
            else:
                response = self.run_cbq_query(query=query,server=server)
            results[index] = response['results']
            self.log.info(results[index])
        except Exception as e:
            self.log.error(f"Query failed: {e}")

    def test_failover(self):
        sleep_time_ms = 10000
        threads = [None] * self.thread_count
        results = [None] * self.thread_count
        query_node = self.servers[1]
        self.servicers_count = 8

        # Lower query servicers setting to limit number of query threads that will be running
        self.log.info(f"Set query servicers to {self.servicers_count}")
        response, content = self.rest.set_query_servicers(query_node, self.servicers_count, servicers="plus-servicers")
        self.assertEqual(response['status'], '200')
        settings = json.loads(content)
        self.assertEqual(settings['plus-servicers'], self.servicers_count)

        # Launch query threads
        select_statement = f"select sleep({sleep_time_ms})"
        for i in range(len(threads)):
            self.log.info(f"Lauching query thread {i}")
            threads[i] = threading.Thread(target=self.run_query,args=(select_statement, query_node, results, i))
            threads[i].start()

        # Check active requests for overall cluster: running should be equal to number of servicers while submitted will be remaining that are in effect queued.
        self.sleep(3)    
        active_requests = self.run_cbq_query(f"SELECT state, count(*) as count FROM system:active_requests WHERE statement = '{select_statement}' and node like '{query_node.ip}%' GROUP BY state ORDER BY state")
        self.log.info(active_requests['results'])
        self.assertEqual(active_requests['results'][0]['state'], "running")
        self.assertEqual(active_requests['results'][0]['count'], self.servicers_count)
        self.assertEqual(active_requests['results'][1]['state'], "submitted")
        self.assertEqual(active_requests['results'][1]['count'], max(0, self.thread_count - self.servicers_count))

        # Check stats for query node: active are all executed query thread (running + queued).
        # Queued will be the diff between active count and servicers.
        query_stats = self.rest.query_tool_stats(query_node)
        self.log.info(f"active_requests: {query_stats['active_requests.count']}")
        self.log.info(f"queued_requests: {query_stats['queued_requests.count']}")
        self.assertEqual(query_stats['active_requests.count'], self.thread_count)
        self.assertEqual(query_stats['queued_requests.count'], max(0, self.thread_count - self.servicers_count))
        
        # Perform failover or remove of query node
        if self.action == 'failover':
            failover = self.cluster.failover(servers=self.servers, failover_nodes=[query_node], graceful=self.graceful)
        elif self.action == 'remove':
            rebalance = self.cluster.async_rebalance(servers=self.servers, to_add=[], to_remove=[query_node])
            reached = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(reached, "rebalance failed, stuck or did not complete")
            rebalance.result()

        # Check that at least 70% of the query threads completed successfully
        for i in range(len(threads)):
            threads[i].join()
        self.log.info(results)
        success_count = 0
        for i in range(len(threads)):
            if results[i] == [{'$1': sleep_time_ms}]:
                success_count += 1
        required_successes = int(0.7 * self.thread_count)
        self.log.info(f"Successful queries: {success_count} out of {self.thread_count} (required: {required_successes})")
        self.assertGreaterEqual(success_count, required_successes, 
            f"Expected at least {required_successes} successful queries, but got {success_count}")

    def test_failover_transaction(self):
        query_node = self.servers[1]
        sleep_time_ms = 10000
        threads = [None] * self.thread_count
        results = [None] * self.thread_count

        # Start a transaction
        begin_work = self.run_cbq_query(query="BEGIN WORK", server=query_node, txtimeout="2m")
        txid = begin_work['results'][0]['txid']

        # Launch query thread/s (should be single)
        select_statement = f"select {sleep_time_ms}"
        for i in range(len(threads)):
            self.log.info(f"Lauching query thread {i}")
            threads[i] = threading.Thread(target=self.run_query,args=(select_statement, query_node, results, i, 60, txid))
            threads[i].start()

        # Perform failover or removal of query node
        self.sleep(2)
        if self.action == 'failover':
            failover = self.cluster.failover(servers=self.servers, failover_nodes=[query_node], graceful=self.graceful)
        elif self.action == 'remove':
            rebalance = self.cluster.async_rebalance(servers=self.servers, to_add=[], to_remove=[query_node])
            reached = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(reached, "rebalance failed, stuck or did not complete")
            rebalance.result()

        # Check query thread/s completed successfuly
        for i in range(len(threads)):
            threads[i].join()
        self.log.info(results)
        for i in range(len(threads)):
            self.assertEqual(results[i], [{'$1': sleep_time_ms}])

    def test_failover_transaction_timeout(self):
        query_node = self.servers[1]

        # Start a transaction and let it time out
        begin_work = self.run_cbq_query(query="BEGIN WORK", server=query_node, txtimeout="1m")
        txid = begin_work['results'][0]['txid']
        self.log.info(f"Started transaction ID:{txid}")

        # Perform failover or removal of query node
        self.sleep(2)
        start_time = time.time()
        if self.action == 'failover':
            failover = self.cluster.failover(servers=self.servers, failover_nodes=[query_node], graceful=self.graceful)
            self.assertTrue(failover)
        elif self.action == 'remove':
            rebalance = self.cluster.async_rebalance(servers=self.servers, to_add=[], to_remove=[query_node])
            reached = RestHelper(self.rest).rebalance_reached()
            self.assertTrue(reached, "rebalance failed, stuck or did not complete")
            rebalance.result()
        end_time = time.time()
        time_elapsed = (end_time - start_time)
        self.assertTrue(60 <= time_elapsed <= 180, "Failover should have completed once transaction timed out after 1min")
    def test_kv_node_down_up_connection_pool(self):
        """MB-76100: when a data node goes unhealthy and comes back, Query must
        renew its pooled KV connections to it, so that once the node is healthy
        again KV fetches do not fail with 12008 i/o timeout and COMMIT does not
        hang. Query runs on node 1; node 2 is a data-only node that is stopped
        and started. Uses the employee dataset setUp loads."""
        from remote.remote_util import RemoteMachineShellConnection
        import testconstants

        # First build with the fix on each release line.
        fixed_in = {(7, 6): ((7, 6, 14), 9841), (8, 0): ((8, 0, 5), 6726),
                    (8, 5): ((8, 5, 0), 1596), (8, 6): ((8, 6, 0), 1065)}
        version = str(self.rest.get_nodes_versions()[0])
        match = re.match(r"(\d+)\.(\d+)\.(\d+)-(\d+)", version)
        if match:
            ver = tuple(int(x) for x in match.groups()[:3])
            line = ver[:2]
            if line in fixed_in:
                has_fix = (ver, int(match.group(4))) >= fixed_in[line]
            else:
                has_fix = line > max(fixed_in)
            if not has_fix:
                self.skipTest("MB-76100 is not fixed in %s" % version)

        kv_node = self.servers[1]
        query_node = self.master
        bucket = self.buckets[0].name
        ks = "default:`%s`" % bucket
        iterations = self.input.param("iterations", 2)
        down_seconds = self.input.param("down_seconds", 60)
        window_seconds = self.input.param("window_seconds", 300)
        max_read_seconds = self.input.param("max_read_seconds", 10)
        max_commit_seconds = self.input.param("max_commit_seconds", 10)
        check_commit_latency = self.input.param("check_commit_latency", True)
        query_log = testconstants.LINUX_COUCHBASE_LOGS_PATH + "/query.log"

        node_services = self.get_nodes_services()
        self.assertIn(kv_node.ip, node_services, "node 2 is not in the cluster")
        self.assertIn("kv", node_services[kv_node.ip], "node 2 must run the data service")
        self.assertNotIn("n1ql", node_services[kv_node.ip], "node 2 must not run the query service")
        self.assertIn("n1ql", node_services[query_node.ip], "node 1 must run the query service")

        def node_status():
            for node in self.rest.node_statuses():
                if node.ip == kv_node.ip:
                    return node.status
            return None

        def wait_status(want, timeout):
            end = time.time() + timeout
            while time.time() < end:
                status = node_status()
                if (status == want) if want == "healthy" else (status not in (None, "healthy")):
                    return status
                self.sleep(5, "waiting for node %s to be %s (now %s)" % (kv_node.ip, want, status))
            self.fail("node %s did not become %s within %ss (now %s)" % (kv_node.ip, want, timeout, node_status()))

        def renew_lines(transition):
            # "bucket <b> node <host> status <old> -> <new>: renewing its connection pool"
            shell = RemoteMachineShellConnection(query_node)
            try:
                out, _ = shell.execute_command(
                    "grep -E 'bucket %s node [^ ]*%s[^ ]* status %s: renewing its connection pool' %s* | wc -l"
                    % (bucket, kv_node.ip.replace(".", "\\."), transition, query_log))
            finally:
                shell.disconnect()
            return int(out[0].strip()) if out else 0

        def server_millis():
            return self.run_cbq_query("SELECT RAW NOW_MILLIS()", server=query_node)["results"][0]

        def fetch_names(quiet=False):
            # d.name is not in the primary index, so every document is fetched from KV.
            start = time.time()
            res = self.run_cbq_query("SELECT RAW d.name FROM %s AS d WHERE d.join_yr > 0" % ks,
                                     server=query_node, debug_query=not quiet)
            return sorted(res["results"]), time.time() - start

        def error_code(ex):
            try:
                return self.process_CBQE(ex)["code"]
            except Exception:
                return str(ex)

        # Baseline on the healthy cluster: the dataset spans both data nodes.
        baseline, elapsed = fetch_names()
        self.assertTrue(len(baseline) > 0, "employee dataset not loaded in %s" % bucket)
        self.log.info("baseline: %s documents fetched in %.2fs" % (len(baseline), elapsed))
        res = self.run_cbq_query("SELECT RAW META().id FROM %s ORDER BY META().id LIMIT 20" % ks,
                                 server=query_node)
        txn_keys = res["results"]
        self.assertEqual(len(txn_keys), 20, "not enough documents for the transaction check")
        keys_literal = "[%s]" % ", ".join("'%s'" % k for k in txn_keys)

        afo = self.rest.get_autofailover_settings()
        old_threshold = self.rest.get_query_admin_settings(query_node).get("completed-threshold", 1000)
        failures = []

        def fail_later(msg):
            self.log.error("FAILURE: %s" % msg)
            failures.append(msg)

        node_stopped = False
        try:
            self.rest.update_autofailover_settings(False, afo.timeout if afo else 120)
            # Log every request in system:completed_requests, so the 12008 check below sees all of them,
            # and make sure requestTime converts, or that check would match nothing.
            self.rest.set_completed_requests_collection_duration(query_node, 0)
            self.run_cbq_query("SELECT 'mb76100'", server=query_node)
            res = self.run_cbq_query("SELECT RAW STR_TO_MILLIS(requestTime) FROM system:completed_requests "
                                     "WHERE requestTime IS VALUED LIMIT 1", server=query_node)
            self.assertTrue(res["results"] and res["results"][0], "cannot read requestTime: %s" % res["results"])

            for it in range(1, iterations + 1):
                self.log.info("===== iteration %s of %s =====" % (it, iterations))
                down_before = renew_lines("[a-z]+ -> unhealthy")
                up_before = renew_lines("unhealthy -> [a-z]+")

                # Stop the data node and wait for the cluster map to mark it unhealthy.
                shell = RemoteMachineShellConnection(kv_node)
                shell.stop_server()
                shell.disconnect()
                node_stopped = True
                status = wait_status("unhealthy", 300)
                self.log.info("node %s is %s" % (kv_node.ip, status))
                self.sleep(down_seconds, "keeping node %s down" % kv_node.ip)
                down_after = renew_lines("[a-z]+ -> unhealthy")
                self.log.info("iteration %s: query.log 'renewing its connection pool' (-> unhealthy) lines: %s -> %s"
                              % (it, down_before, down_after))
                if down_after <= down_before:
                    fail_later("iteration %s: no 'renewing its connection pool' line when %s went unhealthy"
                                    % (it, kv_node.ip))

                # Start it again and wait for the cluster map to report it healthy.
                shell = RemoteMachineShellConnection(kv_node)
                shell.start_server()
                shell.disconnect()
                node_stopped = False
                wait_status("healthy", 600)
                healthy_ms = server_millis()
                self.log.info("node %s healthy at server time %s" % (kv_node.ip, healthy_ms))
                up_after = renew_lines("unhealthy -> [a-z]+")
                self.log.info("iteration %s: query.log 'renewing its connection pool' (unhealthy ->) lines: %s -> %s"
                              % (it, up_before, up_after))
                if up_after <= up_before:
                    fail_later("iteration %s: no 'renewing its connection pool' line when %s came back"
                                    % (it, kv_node.ip))

                # Window after healthy: reads and transactions must work at normal latency.
                reads = commits = 0
                self.log.info("iteration %s: checking reads and transactions for %ss (one line per cycle)"
                              % (it, window_seconds))
                end = time.time() + window_seconds
                while time.time() < end:
                    read_note = commit_note = "-"
                    try:
                        names, elapsed = fetch_names(quiet=True)
                        read_note = "%s docs in %.2fs" % (len(names), elapsed)
                        reads += 1
                        if names != baseline:
                            fail_later("iteration %s: read returned %s documents, expected %s"
                                            % (it, len(names), len(baseline)))
                        if elapsed > max_read_seconds:
                            fail_later("iteration %s: read took %.2fs (limit %ss)"
                                            % (it, elapsed, max_read_seconds))
                    except CBQError as ex:
                        fail_later("iteration %s: read failed with %s" % (it, error_code(ex)))

                    marker = "%s-%s" % (it, reads)
                    txid = None
                    try:
                        txid = self.run_cbq_query("BEGIN WORK", server=query_node, txtimeout="2m",
                                                  debug_query=False)["results"][0]["txid"]
                        self.run_cbq_query("UPDATE %s USE KEYS %s SET mb76100_marker = '%s'"
                                           % (ks, keys_literal, marker), server=query_node, txnid=txid,
                                           debug_query=False)
                        start = time.time()
                        self.run_cbq_query("COMMIT TRANSACTION", server=query_node, txnid=txid, debug_query=False)
                        elapsed = time.time() - start
                        commits += 1
                        commit_note = "commit %.3fs" % elapsed
                        if check_commit_latency and elapsed > max_commit_seconds:
                            fail_later("iteration %s: COMMIT took %.2fs (limit %ss)"
                                            % (it, elapsed, max_commit_seconds))
                        res = self.run_cbq_query("SELECT RAW mb76100_marker FROM %s USE KEYS %s"
                                                 % (ks, keys_literal), server=query_node, debug_query=False)
                        commit_note += ", marker read back" if res["results"] == [marker] * len(txn_keys) \
                            else ", marker NOT read back"
                        if res["results"] != [marker] * len(txn_keys):
                            fail_later("iteration %s: committed marker %s not read back: %s"
                                            % (it, marker, res["results"]))
                    except CBQError as ex:
                        fail_later("iteration %s: transaction failed with %s" % (it, error_code(ex)))
                        if txid:
                            try:
                                self.run_cbq_query("ROLLBACK TRANSACTION", server=query_node, txnid=txid,
                                                   debug_query=False)
                            except CBQError as rex:
                                self.log.info("rollback of %s failed: %s" % (txid, rex))
                    self.log.info("iteration %s cycle %s: read %s | txn %s" % (it, reads, read_note, commit_note))
                    time.sleep(5)
                self.log.info("iteration %s: %s reads, %s commits after healthy" % (it, reads, commits))

                # The Query service's own records: no 12008 after the node was healthy.
                res = self.run_cbq_query(
                    "SELECT requestTime, elapsedTime, state FROM system:completed_requests "
                    "WHERE STR_TO_MILLIS(requestTime) >= %s AND ANY e IN errors SATISFIES e.code = 12008 END"
                    % healthy_ms, server=query_node)
                self.log.info("iteration %s: requests with 12008 in completed_requests after healthy: %s"
                              % (it, len(res["results"])))
                if res["results"]:
                    fail_later("iteration %s: %s requests ended with 12008 after node was healthy: %s"
                                    % (it, len(res["results"]), res["results"][:5]))
        finally:
            # Each step on its own, so one failure does not leave the rest undone for later tests.
            def restore(what, func):
                try:
                    func()
                except Exception as ex:
                    self.log.error("cleanup: %s failed: %s" % (what, ex))
                    failures.append("cleanup: %s failed: %s" % (what, ex))

            def start_kv_node():
                if node_stopped:
                    shell = RemoteMachineShellConnection(kv_node)
                    shell.start_server()
                    shell.disconnect()
                wait_status("healthy", 600)

            def unset_marker():
                # Retry: a lost transaction can hold the documents until it expires (2m).
                end = time.time() + 180
                while True:
                    try:
                        self.run_cbq_query("UPDATE %s USE KEYS %s UNSET mb76100_marker" % (ks, keys_literal),
                                           server=query_node)
                        # Count the documents that still have the field: a RAW projection of a
                        # missing field is not a reliable "gone" signal.
                        res = self.run_cbq_query("SELECT RAW META().id FROM %s USE KEYS %s "
                                                 "WHERE mb76100_marker IS NOT MISSING" % (ks, keys_literal),
                                                 server=query_node)
                        if not res["results"]:
                            return
                        self.log.info("mb76100_marker still on %s: %s" % (len(res["results"]), res["results"][:3]))
                    except CBQError as ex:
                        if time.time() > end:
                            raise
                        self.log.info("unset marker: %s, retrying" % ex)
                    if time.time() > end:
                        raise Exception("mb76100_marker still set on test documents")
                    self.sleep(10)

            restore("start node %s" % kv_node.ip, start_kv_node)
            restore("remove mb76100_marker", unset_marker)
            if afo:
                restore("auto-failover settings", lambda: self.rest.update_autofailover_settings(afo.enabled, afo.timeout))
            restore("completed-threshold", lambda: self.rest.set_completed_requests_collection_duration(query_node, old_threshold))

        self.assertEqual(failures, [], "\n".join(failures))
