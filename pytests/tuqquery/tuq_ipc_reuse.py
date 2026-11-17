"""Query suites re-run with the internal identity password check on — MB-73874.

What can break on the Query side
--------------------------------
A SELECT on a system keyspace that fans out across query nodes
(completed_requests, active_requests, prepareds, ...) makes cbq-engine call
/admin/<keyspace> on every other query node over node-to-node TLS. With
clientCertAuth hybrid/mandatory, cbq-engine presents its internal client
certificate on those calls. Before query commit d464f2e (8.5.0-1236) it sent
no credentials with it, so once internalIdentityPasswordCheckUnderMtls is on
the remote node answers 401 and its rows are silently dropped (the request
still ends "success", with warning 11008 / W_SYSTEM_REMOTE).

Which inherited tests are used
------------------------------
Only tests whose assertions need rows from, or a DELETE on, a REMOTE query
node, so a dropped remote node fails them. Left out on purpose because they
would still pass with the bug present:
  - test_transaction_completed: every statement runs and is read on the
    master, so no remote call is made.
  - test_prepared_kill_by_node: asserts that a remote node's active_requests
    is EMPTY, which is also what a failed remote call returns.
Also left out, to avoid duplicating IPCQuerySystemKeyspaceTests:
  - test_simple_cluster_monitoring: its per-node active_requests and
    completed_requests checks are covered, with stricter assertions, by
    test_ipc_active_requests_alias and test_ipc_completed_requests_alias.

How the configuration is applied
--------------------------------
Reuses IPCEnforcementMixin from pytests/fts/fts_ipc_reuse.py (totoro):
  - multiple_ca=True,use_client_certs=True -> certs + node-to-node encryption
  - the mixin lowers encryption strict -> all, sets client_cert_state=hybrid,
    turns internalIdentityPasswordCheckUnderMtls on, fails fast if the run is
    not in that configuration, and restores everything in tearDown.

IPCQuerySystemKeyspaceTests adds what the inherited suites do not cover:
the aliased SELECT forms, vitals / functions_cache / transactions, DELETE ... AS s
on a remote node, internal password rotation, and the setting toggled off and
then on. Its prepareds and toggle tests also run with node-to-node encryption
left at strict (ipc_keep_strict=True).
"""

import threading
import uuid

from lib.membase.api.rest_client import RestConnection
from pytests.fts.fts_ipc_reuse import IPCEnforcementMixin
from TestInput import TestInputSingleton

from .tuq_auto_prepare import QueryAutoPrepareTests
from .tuq_monitoring import QueryMonitoringTests


class QueryIPCEnforcementMixin(IPCEnforcementMixin):
    """Adapts IPCEnforcementMixin (written on FTSBaseTest) to QueryTests:
    the test input is `self.input` here, not `self._input`, and
    BaseTestCase.setUp runs tearDown before the mixin's own setUp."""

    @property
    def _input(self):
        return TestInputSingleton.input

    def _ipc_reuse_cleanup(self):
        # BaseTestCase.setUp calls self.tearDown() first on case 1 and after a
        # failed case, which is before IPCEnforcementMixin.setUp has recorded
        # anything to restore. Nothing has been changed yet at that point.
        if not hasattr(self, "_original_ipc_state"):
            return
        super(QueryIPCEnforcementMixin, self)._ipc_reuse_cleanup()


class IPCQueryMonitoringTests(QueryIPCEnforcementMixin, QueryMonitoringTests):
    """system:active_requests / completed_requests / prepareds across query
    nodes, with the IPC setting on."""


class IPCQueryAutoPrepareTests(QueryIPCEnforcementMixin, QueryAutoPrepareTests):
    """Prepared statements fetched from another query node, with the IPC
    setting on."""


class IPCQuerySystemKeyspaceTests(QueryIPCEnforcementMixin, QueryMonitoringTests):
    """Remote system keyspace reads, deletes and internal password rotation
    with the IPC setting on.

    Covers what the inherited suites do not:
      - the aliased forms `SELECT s.* FROM system:<ks> AS s` and
        `SELECT * FROM system:<ks> AS s`, next to plain `SELECT *`
      - system:vitals, system:functions_cache and system:transactions, which
        go through the same remote path (RemoteAccess().GetRemoteKeys/Doc ->
        systemRemoteHttp.doRemoteEndpointOp)
      - `DELETE FROM system:<ks> AS s` aimed at a remote node
      - remote calls after on-demand internal password rotations
      - the setting off and then on (both must return every node's rows)

    Every read asserts rows from EVERY query node and no warning 11008
    (W_SYSTEM_REMOTE), so a dropped remote node fails the test. Every DELETE
    first proves the remote row exists and then that only it is gone.

    Extends QueryMonitoringTests to reuse its monitoring_sleep JS UDF (created
    in suite_setUp) for keeping requests active on remote nodes.
    """

    W_SYSTEM_REMOTE = 11008
    COMPLETED_THRESHOLD_DEFAULT = 1000

    def setUp(self):
        super(IPCQuerySystemKeyspaceTests, self).setUp()
        self.query_nodes = self.get_nodes_from_services_map(
            service_type="n1ql", get_all_nodes=True)
        self.expected_nodes = sorted(self._node_id(node)
                                     for node in self.query_nodes)
        self.remote_nodes = [node for node in self.query_nodes
                             if self._node_id(node) != self._node_id(self.master)]
        if not self.remote_nodes:
            self.fail("Needs at least 2 query nodes so the master has a remote "
                      "node to call, got {0}".format(self.expected_nodes))
        self.log.info("query nodes: {0}".format(self.expected_nodes))

    # ── Helpers ──────────────────────────────────────────────────────────────

    @staticmethod
    def _node_id(server):
        return "{0}:{1}".format(server.ip, server.port)

    @staticmethod
    def _unique(prefix):
        return "{0}_{1}".format(prefix, uuid.uuid4().hex[:8])

    def _run_checked(self, statement, server=None):
        """Run on `server` (default: master) and fail on any W_SYSTEM_REMOTE
        warning: with the bug present the request still ends "success" and
        only this warning says a remote node was dropped."""
        server = server or self.master
        result = self.run_cbq_query(query=statement, server=server)
        remote_warnings = [warning for warning in result.get("warnings", [])
                           if warning.get("code") == self.W_SYSTEM_REMOTE]
        self.assertFalse(
            remote_warnings,
            "'{0}' on {1} got warning {2} (a remote query node was not "
            "reached): {3}".format(statement, self._node_id(server),
                                   self.W_SYSTEM_REMOTE, remote_warnings))
        return result

    def _forms(self, keyspace, where=None):
        """(label, statement, node-of-row) for plain and aliased SELECTs. `where`
        is a template; {p} is the qualifier for that form ('' or 's.')."""
        def clause(prefix):
            return " WHERE " + where.replace("{p}", prefix) if where else ""
        return [
            ("SELECT *",
             "SELECT * FROM system:{0}{1}".format(keyspace, clause("")),
             lambda row: row[keyspace]["node"]),
            ("SELECT s.* ... AS s",
             "SELECT s.* FROM system:{0} AS s{1}".format(keyspace, clause("s.")),
             lambda row: row["node"]),
            ("SELECT * ... AS s",
             "SELECT * FROM system:{0} AS s{1}".format(keyspace, clause("s.")),
             lambda row: row["s"]["node"]),
        ]

    def _nodes_in(self, statement, node_of, server=None):
        rows = self._run_checked(statement, server)["results"]
        return sorted({node_of(row) for row in rows})

    def _assert_all_forms_see_nodes(self, keyspace, expected, where=None,
                                    wait=0, server=None):
        """Every form, run on `server` (default: master), returns rows from
        exactly `expected` nodes. With `wait`, the first form is polled for up
        to that many seconds first, for asynchronous setup (prepared plan
        distribution, requests becoming active)."""
        expected = sorted(expected)
        forms = self._forms(keyspace, where)
        if wait:
            # QueryTests.with_retry raises once `tries` attempts all differ.
            _, statement, node_of = forms[0]
            self.with_retry(
                lambda: self._nodes_in(statement, node_of, server),
                eval=expected, delay=1, tries=wait)
        caller = self._node_id(server or self.master)
        for label, statement, node_of in forms:
            seen = self._nodes_in(statement, node_of, server)
            self.assertEqual(
                seen, expected,
                "system:{0} [{1}] on {2} should have rows from {3}, got {4}. "
                "Statement: {5}".format(keyspace, label, caller, expected,
                                        seen, statement))
            self.log.info("system:{0} [{1}] on {2}: rows from {3}".format(
                keyspace, label, caller, seen))

    def _assert_alias_delete_on_remote(self, keyspace, where):
        """DELETE ... AS s aimed at one remote node removes only that node's
        rows. The row is proven to exist first, so an unreachable node (which
        also returns nothing) cannot pass."""
        remote = self._node_id(self.remote_nodes[0])
        check = "SELECT s.node FROM system:{0} AS s WHERE {1}".format(
            keyspace, where.replace("{p}", "s."))
        node_of = lambda row: row["node"]
        before = self._nodes_in(check, node_of)
        self.assertIn(remote, before,
                      "system:{0}: {1} has no row to delete: {2}".format(
                          keyspace, remote, before))
        self._run_checked(
            "DELETE FROM system:{0} AS s WHERE {1} AND s.node = '{2}'".format(
                keyspace, where.replace("{p}", "s."), remote))
        after = self._nodes_in(check, node_of)
        self.assertEqual(
            after, sorted(node for node in before if node != remote),
            "system:{0}: DELETE ... AS s on {1} should remove only that node's "
            "rows. Before {2}, after {3}".format(keyspace, remote, before,
                                                 after))

    def _set_completed_threshold(self, threshold):
        """Set completed-threshold on every query node and read it back."""
        for node in self.query_nodes:
            self.rest.set_completed_requests_collection_duration(node, threshold)
            actual = self.rest.get_query_admin_settings(node).get(
                "completed-threshold")
            self.assertEqual(
                actual, threshold,
                "completed-threshold on {0} is {1}, expected {2}".format(
                    self._node_id(node), actual, threshold))

    def _prepare_on_master(self):
        """PREPARE a uniquely named statement on the master; Query distributes
        it to every query node. Returns (name, where template)."""
        name = self._unique("ipc_prep")
        self.run_cbq_query(query="PREPARE {0} FROM SELECT 1".format(name),
                           server=self.master)
        return name, "{p}name = '" + name + "'"

    def _delete_prepared(self, name):
        self.run_cbq_query(
            query="DELETE FROM system:prepareds WHERE name = '{0}'".format(name),
            server=self.master)

    def _assert_every_caller_sees_every_node(self, prepared_where, wait=0):
        """From EVERY query node as the caller, in every SELECT form: vitals
        (one row per node) and the prepared statement (a remote document
        fetch) return rows from every query node."""
        for caller in self.query_nodes:
            self._assert_all_forms_see_nodes(
                "vitals", self.expected_nodes, server=caller)
            self._assert_all_forms_see_nodes(
                "prepareds", self.expected_nodes, prepared_where, wait=wait,
                server=caller)

    # ── Tests ────────────────────────────────────────────────────────────────

    def test_ipc_completed_requests_alias(self):
        marker = 'SELECT "{0}" AS marker'.format(self._unique("ipc_completed"))
        where = "{p}statement = '" + marker + "'"
        self._set_completed_threshold(0)
        try:
            for node in self.query_nodes:
                self.run_cbq_query(query=marker, server=node)
            # The request log is written just after the response, so poll briefly.
            self._assert_all_forms_see_nodes("completed_requests",
                                             self.expected_nodes, where, wait=10)
            self._assert_alias_delete_on_remote("completed_requests", where)
        finally:
            self._set_completed_threshold(self.COMPLETED_THRESHOLD_DEFAULT)

    def test_ipc_active_requests_alias(self):
        delay_ms = self.input.param("ipc_sleep_ms", 30000)
        statement = "EXECUTE FUNCTION monitoring_sleep({0})".format(delay_ms)
        where = "{p}statement = '" + statement + "'"
        errors = []

        def run_sleep(node):
            try:
                self._run_monitoring_sleep_query(delay_ms=delay_ms, server=node)
            except Exception as exc:
                errors.append("{0}: {1}".format(self._node_id(node), exc))

        threads = [threading.Thread(target=run_sleep, args=(node,))
                   for node in self.query_nodes]
        for thread in threads:
            thread.start()
        try:
            self._assert_all_forms_see_nodes("active_requests",
                                             self.expected_nodes, where,
                                             wait=delay_ms // 3000)
        finally:
            for thread in threads:
                thread.join(delay_ms // 1000 + 60)
            # Checked here so a failed sleep query is reported even when it is
            # why the row check above failed.
            self.assertFalse(errors, "monitoring_sleep failed: {0}".format(
                errors))

    def test_ipc_prepareds_alias(self):
        name, where = self._prepare_on_master()
        try:
            self._assert_all_forms_see_nodes("prepareds", self.expected_nodes,
                                             where, wait=30)
            self._assert_alias_delete_on_remote("prepareds", where)
        finally:
            self._delete_prepared(name)

    def test_ipc_functions_cache_alias(self):
        name = self._unique("ipc_fn")
        where = "{p}name = '" + name + "'"
        self.run_cbq_query(
            query="CREATE OR REPLACE FUNCTION {0}(x) {{ x + 1 }}".format(name),
            server=self.master)
        try:
            # Executing it on a node puts it in that node's functions cache.
            for node in self.query_nodes:
                self.run_cbq_query(
                    query="EXECUTE FUNCTION {0}(1)".format(name), server=node)
            self._assert_all_forms_see_nodes("functions_cache",
                                             self.expected_nodes, where)
        finally:
            self.run_cbq_query(query="DROP FUNCTION {0}".format(name),
                               server=self.master)

    def test_ipc_transactions_alias(self):
        open_txns = []
        try:
            for node in self.query_nodes:
                result = self.run_cbq_query(query="BEGIN WORK", server=node,
                                            txtimeout="2m")
                open_txns.append((node, result["results"][0]["txid"]))
            txids = ", ".join("'{0}'".format(txid) for _, txid in open_txns)
            self._assert_all_forms_see_nodes(
                "transactions", self.expected_nodes,
                "{p}id IN [" + txids + "]")
        finally:
            for node, txid in open_txns:
                try:
                    self.run_cbq_query(query="ROLLBACK", server=node, txnid=txid)
                except Exception as exc:
                    self.log.warning("ROLLBACK {0} on {1} failed: {2}".format(
                        txid, self._node_id(node), exc))

    def test_ipc_internal_password_rotation(self):
        """Remote calls keep working after internal password rotation.

        POST /node/controller/rotateInternalCredentials (rest.refresh_credentials)
        does a full rotation of the password of the node it is sent to only,
        and returns after the old password has been removed. Query calls a
        remote node with that node's password, so every query node is rotated,
        and the checks run from every query node so each one calls every
        other node with a freshly rotated password."""
        rotations = self.input.param("ipc_rotations", 2)
        name, where = self._prepare_on_master()
        try:
            self._assert_every_caller_sees_every_node(where, wait=30)
            for rotation in range(1, rotations + 1):
                for node in self.query_nodes:
                    status, content = RestConnection(node).refresh_credentials()
                    self.assertTrue(
                        status, "Internal password rotation {0} on {1} failed: "
                        "{2}".format(rotation, self._node_id(node), content))
                self.log.info("Internal password rotation {0}/{1} completed on "
                              "{2}".format(rotation, rotations,
                                           self.expected_nodes))
                self._assert_every_caller_sees_every_node(where)
        finally:
            self._delete_prepared(name)

    def test_ipc_setting_toggle(self):
        """Remote rows from every node with the setting off and then on.

        From the Query team's verification plan: "run with
        internalIdentityPasswordCheckUnderMtls=false and then =true. A fixed
        build should return both nodes' rows either way."
          - off: the certificate alone still identifies the caller (8.0.x
            behaviour). Proves sending credentials alongside it (the fix)
            does not break this case.
          - on: the certificate alone is rejected (8.5 default). Proves the
            credentials are sent and accepted.
        Each state is set with IPCMixin.set_ipc_setting, which fails unless
        /internalSettings reports the new value. Checks run in every SELECT
        form, from every query node as the caller, on vitals (one row per
        node) and a prepared statement (a remote document fetch)."""
        name, where = self._prepare_on_master()
        try:
            for enabled in (False, True):
                self.set_ipc_setting(enabled)
                self._assert_every_caller_sees_every_node(where, wait=30)
                self.log.info("{0}={1}: every query node sees rows from "
                              "{2}".format(self.IPC_SETTING, enabled,
                                           self.expected_nodes))
        finally:
            self._delete_prepared(name)
