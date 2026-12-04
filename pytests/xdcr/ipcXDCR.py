"""XDCR internal identity password check suite -- MB-73874.

The setting, the hot configuration it acts in and the four ways a p2p test
proves its result are described in ipc_xdcr_base.py, which holds the fixture
`XDCRIPCBase` and the constants and predicates both classes here use.

XDCRIPCLocalTests covers goxdcr's p2p inside one cluster: discovery, VB master
checks, replication creates, checkpoint push and pull, the connection
pre-check, runtime toggling of the setting (rapid, with a node down, across
clientCertAuth and encryption-level moves), internal password rotation (a
partitioned node, a goxdcr kill, the password never logged), rebalance,
failover, a node's and a whole cluster's restart, a partition, joins through
the client-certificate path and checkpoint resume.

XDCRIPCRemoteTests turns to the remote cluster reference, with the setting on
the target, and to XDCR's REST endpoints as an attack surface (per-request
identity, audit, an untrusted CA). The existing suites rerun under the
fixture are in ipcReuseXDCR.py.
"""
import json
import shlex
import time
import urllib.parse

import requests
# The CbServer RestConnection reads; see ipc_xdcr_base.py.
from lib.Cb_constants.CBServer import CbServer
from membase.api.exception import AddNodeException
from membase.api.rest_client import RestConnection
from xdcr.crlXDCR import XDCR_CLIENT_CN, XDCRCRLRemoteTests
from xdcr.crl_xdcr_utils import (AUDIT_LOG, HTTP_ACCESS_INTERNAL_LOG,
                                 goxdcr_log_count, goxdcr_pid,
                                 on_fresh_shell, wait_for_goxdcr_phrase)
from xdcr.ipc_xdcr_base import (ADDED_NOT_REBALANCED,
                                AUDIT_ACCESS_FORBIDDEN, AUDIT_ANY,
                                AUDIT_AUTH_FAILURE, AUDIT_CLOCK_GAP,
                                AUDIT_P2P_REQUEST,
                                AUDIT_POLL, AUDIT_RAW_URL,
                                AUDIT_WAIT, AUDIT_XDCR_ACCESS_DENIED,
                                AUTO_FAILOVER_TIMEOUT, C2C_PATH,
                                CHECKPOINT_DONE, CHECKPOINT_INTERVAL,
                                CLIENT_CERT_TRANSITIONS,
                                CONNECTION_REFUSED, DCP_READS,
                                ENGAGE_PATH, FAILOVER_KINDS, GAP_COUNTED,
                                HB_EXPIRY_FACTOR,
                                INERT_WITH_EMPTY_BODY,
                                IPC_CONFIG_KEY, MEMCACHED_INTERNAL_NO_BUCKET,
                                NODE_FAILURES,
                                NODEDOWN_DETECTION, P2P_CKPT_RECEIVED,
                                P2P_CONVERGENCE_ROUND,
                                P2P_CONVERGENCE_TIMEOUT,
                                P2P_COUNTED, P2P_DISCOVERED,
                                P2P_MANIFESTS_SHARE_FAILED,
                                P2P_MANIFESTS_SHARED, P2P_PATH,
                                P2P_PUSH_DONE, P2P_PUSH_FAILED,
                                P2P_PUSH_HANDLING_FAILED,
                                P2P_SEND_FAILED, P2P_SEND_PARTIAL,
                                PASSWORD_ROTATION_STARTED,
                                PINNED_HOW, PIPELINE_FIX, PIPELINE_RESTART,
                                PIPELINE_STARTED,
                                PRECHECK_P2P_OK, PRECHECK_P2P_PREFIX,
                                PRECHECK_SEND_FAILED, PUSH_INTERVAL,
                                PUSH_INTERVAL_KEY, PUSH_TICKER_UPDATED,
                                RAPID_MEMORY_GROWTH,
                                RAPID_RESTART_EVERY, RAPID_TOGGLE_GAP,
                                RAPID_TOGGLES,
                                RECORDED_BATCH_WAIT, RECOVERY_KINDS,
                                REF_AUTHS, REF_SECURE_TYPE,
                                REF_UNAUTHORIZED, REF_USER_AND_CERT,
                                REREAD_FRACTION,
                                ROT3_ROTATIONS, ROT6_ROUNDS,
                                ROT7_ROTATIONS,
                                ROTATION_INTERVAL_DEFAULT,
                                ROTATION_INTERVAL_MS,
                                ROTATION_INTERVALS_TRIED,
                                SECRET_CONTROL_WAIT, SECRET_SCAN_CONTROLS,
                                SEC_READ_PATH, SHARED_CA_FILE,
                                TOPOLOGY_CHECK_INTERVAL, TOPOLOGY_RESTART,
                                TOPOLOGY_RESTART_WAIT,
                                TOPOLOGY_WATCH_CHECKS, UNTRUSTED_CA_CN,
                                UPTIME_LAG,
                                XDCRIPCBase, answered,
                                audit_event_summary, audit_settings_changes,
                                bre_escape, classify_audit_events,
                                connect_counting_adapter,
                                failed_send_naming_only, forbidden,
                                heartbeat_ttl, host_pattern, host_pools,
                                idle_connections, is_ip_address,
                                p2p_access_pattern, past_auth, port_open,
                                precheck_entry, precheck_reached_targets,
                                refused, rejected_auth, same_address, served,
                                window_cap_exceeded, xdcr_endpoints)
from xdcr.targetAwarenessXDCR import TargetAwarenessXDCR
from xdcr.xdcrnewbasetests import (REPLICATION_TYPE, STAT_UNAVAILABLE,
                                   MetricsScrapeError, NodeHelper)


class XDCRIPCLocalTests(XDCRIPCBase):

    def test_ipc_fixture_smoke(self):
        """Scaffolding check: the setting is on, enforced on the p2p path,
        and p2p still works because goxdcr sends credentials."""
        self.assertTrue(self.ipc_get(self.src_cluster))
        self.assert_ipc_enforced(self.src_cluster)
        self.load_and_setup_xdcr()
        self.assert_p2p_exchange(self.src_cluster)
        self.assert_replicates_new_data("ipc-smoke-")

    def test_ipc_guard_rejects_cold_configuration(self):
        """The precondition guard must fire when internal certificates are
        not in play, or every test could pass on a cold cluster."""
        self.set_client_cert_state(self.src_cluster, "enable")
        with self.assertRaises(AssertionError) as caught:
            self.assert_internal_certs_in_play(self.src_cluster)
        self.assertIn("clientCertAuth", str(caught.exception),
                      "the guard fired, but not on clientCertAuth: "
                      "{0}".format(caught.exception))

    def test_ipc_restore_leaves_setting_unpinned(self):
        """ipc_restore must undo a write completely: a restored value that
        stays pinned no longer follows cluster compat (MB-74433)."""
        # run with ipc_src=default so setUp writes nothing
        self.assertFalse(
            self.ipc_is_pinned(self.src_cluster),
            "{0} is pinned on {1} before this test wrote it: an earlier test "
            "or suite left it so. {2}".format(
                IPC_CONFIG_KEY, self.src_cluster.get_name(), PINNED_HOW))
        derived = self.ipc_get(self.src_cluster)
        self.ipc_set(self.src_cluster, not derived)
        self.assertTrue(self.ipc_is_pinned(self.src_cluster))
        self.ipc_restore(self.src_cluster)
        self.assertFalse(self.ipc_is_pinned(self.src_cluster))
        self.assertEqual(derived, self.ipc_get(self.src_cluster))

    # ---- peer-to-peer core ---------------------------------------------------

    def test_p2p_discovery_and_checkpoint_pull(self):
        """P2P-1, P2P-3, P2P-4 (BL-1 with ipc_src=off; CRT-1, the fixture's
        internal certificates being custom-CA signed): after a goxdcr restart
        every node discovers every peer, and a pipeline restart's VB master
        check reaches every peer and is answered, with nothing failing."""
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        self.assert_no_p2p_failure_markers(self.src_cluster)
        # Restart the window here so a discovery line can only come from the
        # goxdcr restart below.
        self.reset_p2p_log_window(self.src_cluster)
        nodes = self.src_cluster.get_nodes()
        # The suite's one kill path, its exit code read. No sleep after it:
        # the discovery waits below are what bound goxdcr's return.
        for node in nodes:
            self.kill_goxdcr(node)
        # A node logs P2P_DISCOVERED when a discovery request reaches it,
        # naming the sender, and goxdcr sends one only about 10s after it
        # starts. So `node` naming `peer` is `peer`'s request getting through.
        for node in nodes:
            for peer in nodes:
                if peer.ip == node.ip:
                    continue
                pattern = "{0}.*{1}".format(P2P_DISCOVERED,
                                            host_pattern(peer))
                self.assertGreater(
                    self.wait_for_new_goxdcr_phrase(node, pattern,
                                                    timeout=300), 0,
                    "{0} never logged {1!r} within 300s of a goxdcr "
                    "restart".format(node.ip, pattern))
        # Each node's sends to its stopped peer failed during the restart:
        # markers this test caused itself, so the scan starts after them.
        self.reset_p2p_log_window(self.src_cluster)
        self.assert_p2p_exchange(self.src_cluster)
        self.assert_replicates_new_data("ipc-p2p-")

    def test_replication_create_from_each_source_node(self):
        """P2P-2: a replication can be created through every source node,
        orchestrator or not. The node handling the create sends the
        manifests to every source peer over p2p before saving the spec, and
        the create fails if that send fails."""
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        for index, node in enumerate(self.src_cluster.get_nodes()):
            shared_before = self.recreate_replications_through(node)
            self.assertEqual(
                0, self.count_new_goxdcr_lines(
                    node, P2P_MANIFESTS_SHARE_FAILED),
                "{0} logged {1!r} during this test".format(
                    node.ip, P2P_MANIFESTS_SHARE_FAILED))
            self.assert_replicates_new_data("ipc-create-{0}-".format(index))
            self.assertGreater(
                self.count_new_goxdcr_lines(node, P2P_MANIFESTS_SHARED),
                shared_before,
                "{0} never logged {1!r} for the create sent to it, so the "
                "create proves nothing about p2p".format(
                    node.ip, P2P_MANIFESTS_SHARED))
        self.assert_no_p2p_failure_markers(self.src_cluster)

    def test_p2p_failure_markers_fire_on_revocation(self):
        """Control for assert_no_p2p_failure_markers: a scan that cannot
        fire would pass every p2p test. The master's internal certificate
        is revoked, so its p2p sends fail and the scan must report them."""
        self.load_and_setup_xdcr()
        self.fail_master_p2p_sends()
        with self.assertRaises(AssertionError) as caught:
            self.assert_no_p2p_failure_markers(self.src_cluster)
        self.assertIn(P2P_SEND_FAILED, str(caught.exception),
                      "the scan fired, but not on {0!r}: {1}".format(
                          P2P_SEND_FAILED, caught.exception))

    # ---- peer-to-peer breadth -----------------------------------------------

    def test_periodic_push_between_peers(self):
        """P2P-6: every source node pushes its checkpoints to its peers on
        the replicateCkptIntervalMin period, each peer handles the pushes,
        no push fails, and the next pipeline start pulls back what was
        pushed: each node logs P2P_CKPT_RECEIVED naming each peer. A peer
        answers a VB master check with its checkpoints of the requester's
        vbuckets only (read in goxdcr), and with ownership unchanged since
        setUp only a push can have given it any; M4's restart, before any
        checkpoint, logged none."""
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        rest = RestConnection(self.src_cluster.get_master_node())
        buckets = [bucket.name for bucket in self.src_cluster.get_buckets()]
        # 8.5.0-1510: each replication reports replicateCkptIntervalMin (20
        # by default), takes 1 and reads it back.
        intervals = {name: rest.get_xdcr_param(name, name, PUSH_INTERVAL_KEY)
                     for name in buckets}
        self.assertNotIn(None, intervals.values(),
                         "{0} per replication, before this test: {1}".format(
                             PUSH_INTERVAL_KEY, intervals))
        nodes = self.src_cluster.get_nodes()
        passed = False
        try:
            for name in buckets:
                # Without a checkpoint there is nothing to push.
                self.set_xdcr_param_verified(
                    self.src_cluster, name, name, "checkpointInterval",
                    CHECKPOINT_INTERVAL)
                self.set_xdcr_param_verified(
                    self.src_cluster, name, name, PUSH_INTERVAL_KEY,
                    PUSH_INTERVAL)
            self._assert_pushes_and_pull(nodes)
            self.assert_replicates_new_data("ipc-push-")
            passed = True
        finally:
            self._put_push_intervals_back(intervals, nodes, failed=not passed)

    def _assert_pushes_and_pull(self, nodes):
        """P2P-6's checks, once each replication pushes every minute: every
        node of `nodes` receives three pushes from each other, no push
        fails at either end, and the next pipeline start pulls the pushed
        checkpoints from every peer."""
        self._wait_for_checkpoint_everywhere(self.src_cluster)
        for receiver in nodes:
            for sender in nodes:
                if sender.ip == receiver.ip:
                    continue
                pattern = "{0}.*{1}".format(P2P_PUSH_DONE,
                                            host_pattern(sender))
                # A changed interval resets the pushing ticker, so one push
                # a minute once a checkpoint exists. 8.5.0-1510: three landed
                # 174 s (hybrid) and 228 s (mandatory) after the first
                # checkpoint, on the slower receiver.
                pushes = self.wait_for_new_goxdcr_phrase(
                    receiver, pattern, timeout=420, at_least=3)
                self.assertGreaterEqual(
                    pushes, 3, "{0} logged {1!r} {2} time(s) within 420s at "
                               "{3}={4}".format(
                                   receiver.ip, pattern, pushes,
                                   PUSH_INTERVAL_KEY, PUSH_INTERVAL))
        # Counted before assert_p2p_exchange, whose pause can make a
        # receiver refuse a push that lands in it. The pushes counted above
        # came through the same reader and window, so a zero is not a blind
        # read.
        failed = {node.ip: {marker: self.count_new_goxdcr_lines(node, marker)
                            for marker in (P2P_PUSH_FAILED,
                                           P2P_PUSH_HANDLING_FAILED)}
                  for node in nodes}
        self.assertFalse(
            [ip for ip, counts in failed.items() if any(counts.values())],
            "failed pushes logged during this test, per node: {0}".format(
                failed))
        since = self._nodes_now(self.src_cluster)
        self.assert_p2p_exchange(self.src_cluster)
        for node in nodes:
            for peer in nodes:
                if peer.ip == node.ip:
                    continue
                pattern = "{0}.*{1}".format(P2P_CKPT_RECEIVED,
                                            host_pattern(peer))
                # 8.5.0-1510: a member logs this on a plain pipeline
                # restart once its peer holds pushed checkpoints.
                self.assertGreater(
                    wait_for_goxdcr_phrase(node, pattern, timeout=60,
                                           since=since[node.ip]), 0,
                    "{0} never logged {1!r} after a pipeline restart that "
                    "followed {2}'s pushes".format(node.ip, pattern, peer.ip))

    def _put_push_intervals_back(self, intervals, nodes, failed):
        """Set each replication's replicateCkptIntervalMin back to
        `intervals` ({bucket name: minutes}, read before the test changed
        it), and log whether goxdcr's push ticker followed on `nodes`:
        deleting the replication would leave that ticker at the test's 1
        minute (see PUSH_TICKER_UPDATED). A failure here is raised, unless
        the test had `failed` already: then it is logged, so that it cannot
        replace the test's own failure (undo_after_test)."""
        def put_back():
            for name, minutes in intervals.items():
                self.set_xdcr_param_verified(
                    self.src_cluster, name, name, PUSH_INTERVAL_KEY, minutes)
            # Setting it back moves the ticker: each node logs
            # PUSH_TICKER_UPDATED twice in this test, to 1 minute and back,
            # when it started above a minute (8.5.0-1510: from 20, twice).
            self._fact("P2P-6", "{0} back to {1}; {2!r} lines per node in "
                                "this test: {3}".format(
                                    PUSH_INTERVAL_KEY, intervals,
                                    PUSH_TICKER_UPDATED,
                                    {node.ip: self.wait_for_new_goxdcr_phrase(
                                        node, PUSH_TICKER_UPDATED, timeout=30,
                                        interval=5, at_least=2)
                                     for node in nodes}))

        self.undo_after_test(failed, (
            ("put {0} back".format(PUSH_INTERVAL_KEY), put_back),))

    def test_connection_precheck_from_every_node(self):
        """P2P-7: a connection pre-check against C2, run through each source
        node in turn, reaches its peers over p2p and C2 from every source
        node: each peer answers (PRECHECK_P2P_OK), no send fails
        (PRECHECK_SEND_FAILED), and every target node entry, the peers'
        included, reads PRECHECK_CONNECTION_OK."""
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        sources = self.src_cluster.get_nodes()
        # With one node there is no peer, and the p2p half would pass on
        # an empty list.
        self.assertGreaterEqual(
            len(sources), 2, "{0} has {1} node(s); p2p needs a peer".format(
                self.src_cluster.get_name(), len(sources)))
        for node in sources:
            # 8.5.0-1510: a plain pre-check (no demandEncryption) from a
            # cluster at encryption level all reaches C2's 8091 and KV, at
            # hybrid and at mandatory.
            payload = self.run_connection_precheck(
                RestConnection(node), self._precheck_clean_through(node),
                remoteIp=self.dest_master.ip, remotePort=self.dest_master.port,
                username=self.dest_master.rest_username,
                password=self.dest_master.rest_password, name="C2")
            self._fact("P2P-7", "pre-check through {0}: {1}".format(
                node.ip, payload.get("result")))
        self.assert_no_p2p_failure_markers(self.src_cluster)

    def _precheck_clean_through(self, requester):
        """run_connection_precheck's `done` for a pre-check through
        `requester`: every source peer answered it over p2p and none failed,
        and every source node reached every C2 node."""
        sources = self.src_cluster.get_nodes()
        targets = self.dest_cluster.get_nodes()
        peers = [node for node in sources if node.ip != requester.ip]

        def every_peer_and_target_answered_clean(payload):
            result = payload["result"]
            # The keys name nodes as `<node.ip>:<port>` (8.5.0-1510: the
            # sources at :18091, the targets at :8091).
            answered = precheck_entry(result, requester, PRECHECK_P2P_PREFIX)
            return (PRECHECK_SEND_FAILED not in str(result)
                    and isinstance(answered, dict)
                    and all(precheck_entry(answered, peer) is not None
                            for peer in peers)
                    and all(messages == [PRECHECK_P2P_OK]
                            for messages in answered.values())
                    and all(precheck_reached_targets(result, source, targets)
                            for source in sources))

        return every_peer_and_target_answered_clean

    def test_p2p_authenticates_as_internal_user(self):
        """P2P-12 and TOP-7. P2P-12: ns_server's access log shows goxdcr's
        p2p POSTs refused never and served as the user the setting gives
        them: @goxdcr, its password checked, with the setting on; the
        certificate's identity with it off (ipc_src=off, the control that
        the on-state identity is the setting's doing). TOP-7: every node of
        both clusters is registered by name, so that p2p ran between
        hostname-registered nodes; IPv6-only is not available on this
        fleet.

        No certificate-only probe comes before the access log is read: a
        probe writes a 401 line of its own. So the negative control comes
        last, and with the setting on its probes are the control that this
        read sees a 401 at all. ns_server writes this log through a buffer,
        so the 401s are counted again, up to the negative control, once the
        probe's own line is there."""
        self.load_and_setup_xdcr()
        for cluster in self._ipc_clusters():
            self.assert_registered_by_name(cluster)
        # Restarts the pipeline and waits for both VB-check legs, so the
        # access-log lines exist; ends with the marker scan.
        self.assert_p2p_exchange(self.src_cluster)
        rejected = self.assert_p2p_access_log(self.src_cluster)
        probed = self._nodes_now(self.src_cluster)
        self.assert_ipc_matches_setting(self.src_cluster)
        # With the setting off the certificate alone is served, so no probe
        # of that row writes a 401: the read of one is proven by the rows
        # with the setting on, and its recount below is a later read only.
        enforced = self.ipc_get(self.src_cluster)
        for node in self.src_cluster.get_nodes():
            if enforced:
                # The certificate-only probe's 401 is logged like goxdcr's
                # own POST (8.5.0-1510: within 6 s of the probe).
                seen = self.wait_for_new_goxdcr_phrase(
                    node, p2p_access_pattern(401), timeout=30, interval=5,
                    at_least=rejected[node.ip] + 1,
                    log_name=HTTP_ACCESS_INTERNAL_LOG)
                self.assertGreater(
                    seen, rejected[node.ip],
                    "{0}: no new 401 line for POST {1} in {2} after the "
                    "certificate-only probe it refused, so the 'no 401' "
                    "above may not be able to fail".format(
                        node.ip, P2P_PATH, HTTP_ACCESS_INTERNAL_LOG))
            # Everything logged before the probe is flushed once its line
            # is. `until` leaves out the whole second `probed` falls in,
            # which the probe's line may share, so a refusal of goxdcr's in
            # that second before the probe goes uncounted.
            late = self.count_p2p_access_lines(node, 401,
                                               until=probed[node.ip])
            self.assertEqual(
                0, late, "{0}: {1} p2p POST(s) refused (401) in {2} before "
                         "the negative control, seen once the log had "
                         "flushed".format(node.ip, late,
                                          HTTP_ACCESS_INTERNAL_LOG))

    # ---- runtime changes ----------------------------------------------------

    def test_toggle_during_replication(self):
        """RT-1 (ipc_src=off, turned on) and RT-2 (ipc_src=on, turned off):
        flipping the setting while a replication runs takes effect with no
        goxdcr restart, and p2p keeps working in the new state."""
        nodes = self.src_cluster.get_nodes()
        pids = self.goxdcr_pids(nodes)
        self.load_and_setup_xdcr()
        was_enforced = self.ipc_get(self.src_cluster)
        self.assert_ipc_matches_setting(self.src_cluster)
        self.ipc_set(self.src_cluster, not was_enforced)
        self.wait_for_ipc_enforcement(self.src_cluster, not was_enforced)
        self.assert_p2p_exchange(self.src_cluster)
        self.assert_replicates_new_data("ipc-toggle-")
        self.assertEqual(
            pids, {node.ip: goxdcr_pid(node) for node in nodes},
            "goxdcr restarted on a source node while the setting changed")
        self.assertEqual([], self.get_xdcr_errors(self.src_cluster))

    def test_setting_matrix_src_dest(self):
        """RT-3: every combination of the setting on the two clusters
        (ipc_src, ipc_dest). Only C1's p2p is exercised, plus C2's when
        rdirection=bidirection makes C2 a source too. The client_cert_state=
        mandatory bidirection row is P2P-10's: on C2 it shows the VB master
        check exchange only, not discovery, a create from each node, push,
        the pre-check or backfill there."""
        self.load_and_setup_xdcr()
        for cluster in self._ipc_clusters():
            self.assert_ipc_matches_setting(cluster)
        self.assert_p2p_exchange(self.src_cluster)
        if self._input.param("rdirection", "unidirection") == "bidirection":
            self.assert_p2p_exchange(self.dest_cluster)
        self.assert_replicates_new_data("ipc-matrix-")

    def test_rapid_toggle_under_p2p_load(self):
        """RT-4: the setting flipped RAPID_TOGGLES times, RAPID_TOGGLE_GAP s
        apart and ending on, while the pipeline restarts every
        RAPID_RESTART_EVERY s, so VB master checks run between the flips in
        whichever state the setting is then. For every pair of nodes, each
        of those restarts' VB master checks was logged both ways, received
        by the peer and answered to the requester (goxdcr always sends
        credentials, so the state must not matter), and no p2p failure
        marker was logged. At the end the setting is enforced, p2p reaches
        every peer, goxdcr restarted nowhere and data replicates. goxdcr's
        resident memory is read before and after the flips, and on each
        node must stay below RAPID_MEMORY_GROWTH times its own reading.

        Not automated: the goroutine growth RT-4 also names. Reading it
        needs goxdcr's pprof with administrator credentials on a node's
        command line, which lands in the logs."""
        cluster = self.src_cluster
        nodes = cluster.get_nodes()
        self.load_and_setup_xdcr()
        # The flips end as they begin, so they end on only from on.
        self.assert_ipc_enforced(cluster)
        pids = self.goxdcr_pids(nodes)
        baseline = self.goxdcr_resident_memory(cluster)
        restarts = []

        # RAPID_RESTART_EVERY s from one restart's start to the next's:
        # restart_pipeline holds a 10 s pause itself, so a wait counted from
        # its return put them 25 s apart (8.5.0-1510).
        def restart_until_stopped(stop):
            next_start = time.time() + RAPID_RESTART_EVERY
            while not stop.wait(max(0, next_start - time.time())):
                started = time.time()
                self.restart_pipeline(cluster)
                restarts.append(started)
                next_start = started + RAPID_RESTART_EVERY

        def flip():
            enabled = True
            for _ in range(RAPID_TOGGLES):
                enabled = not enabled
                self.ipc_set(cluster, enabled)
                time.sleep(RAPID_TOGGLE_GAP)

        flips_since = self._nodes_now(cluster)
        overlapped = self.run_beside(
            "RT-4", "{0} flips".format(RAPID_TOGGLES), "ipc-restarter",
            restart_until_stopped, flip)
        # The marker scan sees only the failures goxdcr logs, and a refused
        # answer is not one of them: the requester logs only once its 60 s
        # wait ends, if the next restart lets it. So every restart's
        # exchange must show, both legs of every pair. The last restart's
        # lines get P2P_CONVERGENCE_ROUND s to arrive. Each restart logs one
        # line of each kind per pair, and one 15 s after the last cuts none
        # short (8.5.0-1510: 4 restarts, 4 of each). Fewer lines than
        # restarts with no failure anywhere is a stop-and-report, never a
        # reason to lower the count.
        deadline = time.time() + P2P_CONVERGENCE_ROUND
        exchanged = {}
        for node, pattern in self.vbcheck_lines(nodes):
            exchanged["{0} {1!r}".format(node.ip, pattern)] = (
                wait_for_goxdcr_phrase(
                    node, pattern, timeout=max(0, deadline - time.time()),
                    since=flips_since[node.ip], at_least=len(restarts)))
        self._fact("RT-4", "{0} pipeline restarts during the flips, started "
                           "{1} s apart; VB master check lines logged since "
                           "the flips began: {2}".format(
                               len(restarts),
                               [round(later - earlier) for earlier, later
                                in zip(restarts, restarts[1:])],
                               exchanged))
        # A loop that ends only on `stop` is still running when the flips
        # end whether or not it ever restarted anything.
        self.assertTrue(restarts, "the pipeline was never restarted during "
                                  "the flips, so no p2p ran beside them")
        self.assertTrue(overlapped, "the pipeline restarts ended before the "
                                    "flips did")
        short = [line for line, count in exchanged.items()
                 if count < len(restarts)]
        self.assertFalse(
            short, "fewer VB master check lines than the {0} pipeline "
                   "restarts during the flips, so some exchanges did not get "
                   "through: {1}".format(len(restarts), short))
        self.wait_for_ipc_enforcement(cluster, True)
        self.assert_p2p_exchange(cluster)
        self.assertEqual(
            pids, {node.ip: goxdcr_pid(node) for node in nodes},
            "goxdcr restarted on a source node while the setting flipped")
        self.assert_replicates_new_data("ipc-rapid-")
        after = self.goxdcr_resident_memory(cluster)
        for node in nodes:
            self._fact("RT-4", "{0}: goxdcr resident memory {1} bytes before "
                               "the flips, {2} after, ratio {3:.3f}".format(
                                   node.ip, baseline[node.ip],
                                   after[node.ip],
                                   after[node.ip] / baseline[node.ip]))
        self.assertEqual(sorted(baseline), sorted(after),
                         "goxdcr's resident memory was not read on the same "
                         "nodes before and after the flips")
        # Each node against its own reading; the recorded runs are beside
        # the constant.
        grown = {ip: round(after[ip] / baseline[ip], 3) for ip in baseline
                 if after[ip] >= RAPID_MEMORY_GROWTH * baseline[ip]}
        self.assertFalse(
            grown, "goxdcr's resident memory grew by a factor of {0} or more "
                   "across the flips, per node: {1}".format(
                       RAPID_MEMORY_GROWTH, grown))

    def test_client_cert_state_transitions(self):
        """RT-6: clientCertAuth on C1 moved through CLIENT_CERT_TRANSITIONS
        (hybrid -> mandatory -> hybrid -> enable -> mandatory -> hybrid)
        while it replicates. After each move p2p converges within
        P2P_CONVERGENCE_TIMEOUT s (the pipeline restarted until a VB master
        check gets through between every pair), the time is recorded on an
        IPC-FACT line, then p2p reaches every peer with nothing failing, and
        at hybrid and mandatory the setting is enforced. enable -> mandatory
        is the move p2p can fail across (goxdcr, presenting no certificate
        at enable, meets a peer that requires one), so its convergence is a
        real one; the bound is what the row pins. At enable the hot
        configuration is off by design: goxdcr presents no certificate on
        p2p, so the negative control has nothing to refuse, and the probe's
        answer, TLS refusal included, is only recorded. Under mandatory the
        framework's plain REST on 8091 still answers (M8). Not automated:
        the case's move to `disable`, at which no node asks for a client
        certificate, so the fixture's certificate probes and checks have
        nothing to present one to; `enable` already shows p2p with goxdcr
        presenting none."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.require_hybrid(cluster, "this test starts from hybrid.")
        state = "hybrid"
        for moved_to in CLIENT_CERT_TRANSITIONS:
            move = "{0}->{1}".format(state, moved_to)
            # Before every move, so each reset below hides only that move's.
            self.assert_no_p2p_failure_markers(cluster)
            self.set_client_cert_state(cluster, moved_to)
            took = self.wait_for_p2p_convergence(cluster)
            self._fact("RT-6", "{0} converged in {1:.0f}s".format(move, took))
            self.assertLess(
                took, P2P_CONVERGENCE_TIMEOUT,
                "p2p on {0} took {1:.0f}s to converge after clientCertAuth "
                "{2}".format(cluster.get_name(), took, move))
            # Until goxdcr follows the move its exchanges may fail: the
            # window restarts after them, and they are recorded. Their causes
            # are logged and not judged: a failed round is what this window
            # tolerates, and the convergence bound above is what judges it
            # (the cause check is for a node that restarted). A failed
            # round's `did not hear back`, logged about 60 s after its
            # request, would land after this reset and fail the exchange's
            # scan (8.5.0-1510: none; every move converged in its first
            # round).
            self.record_and_reset_p2p_log_window(cluster, "RT-6", move,
                                                 judge_causes=False)
            self.assert_p2p_exchange(cluster)
            if moved_to == "enable":
                self._probe_facts(cluster, "RT-6", record_refusal=True)
            else:
                self.assert_ipc_enforced(cluster)
            state = moved_to
        self.assert_replicates_new_data("ipc-ccs-")

    def test_encryption_level_transitions(self):
        """RT-7 and P2P-11's hybrid + strict cell: C1's
        clusterEncryptionLevel taken from all to strict and back while it
        replicates. At strict the hot configuration holds, the setting is
        enforced and p2p reaches every peer; back at all, p2p still does
        and data replicates. Nothing fails on the way: no window reset.

        At strict C1's plain ports are closed to other hosts, the test
        host's included, so between the two changes the framework reaches
        C1 over HTTPS only (CbServer.use_https), and no data is loaded: the
        loader uses the plain KV port. goxdcr requires every reference of a
        cluster at strict to be full-encryption, so the C1 -> C2 reference
        is converted to one, with the target's username and password,
        before the window. mandatory + strict is not automatable: the
        framework presents no client certificate, which mandatory refuses
        on the only port strict leaves open, so this test runs at hybrid
        only. P2P-11's other cells, hybrid + all and mandatory + all, are
        P0's default rows and its client_cert_state=mandatory rows. Not
        automated: the case's `control` leg (the cold configuration)."""
        cluster = self.src_cluster
        self.require_hybrid(cluster, "at mandatory + strict nothing here "
                                     "could reach C1 again to put the level "
                                     "back.")
        # goxdcr requires full encryption of every reference at strict (read
        # in goxdcr totoro, remote_cluster_service.go). 8.5.0-1510: at strict
        # it runs this reference's pipeline. Not exercised on 8.5.0-1510: a
        # plain reference's pipeline refused at strict (none exists here).
        self._setup_full_encryption_replication(client_cert=False)
        # Scanned here, before the first change, and by each
        # assert_p2p_exchange after one; never reset in between: a marker
        # either level change logs is a finding to report (8.5.0-1510: none).
        self.assert_no_p2p_failure_markers(cluster)
        https_before = CbServer.use_https
        try:
            # Before the change, so its reply comes on 18091, which strict
            # leaves open.
            CbServer.use_https = True
            # ns_server takes strict on C1 in this fixture, and every REST
            # call below reaches C1 over 18091: each builds its own
            # RestConnection (8.5.0-1510).
            self.set_encryption_level(cluster, "strict")
            self.assert_internal_certs_in_play(
                cluster, encryption_levels=("strict",))
            self.assert_ipc_matches_setting(cluster)
            self.assert_p2p_exchange(cluster)
        finally:
            # Over HTTPS whatever the body did: 18091 is open at every
            # level, the plain ports only once the level is back.
            CbServer.use_https = True
            try:
                self.set_encryption_level(cluster, "all")
            except Exception as error:
                raise self.failureException(
                    "{0} may still be at clusterEncryptionLevel strict, with "
                    "its plain ports closed to this host. This tearDown's "
                    "and the next setUp's joinable-state restore try to set "
                    "it back to all over HTTPS first "
                    "(_reopen_strict_nodes); if they cannot, set it back by "
                    "hand over 18091 (POST /settings/security "
                    "clusterEncryptionLevel=all). The restore failed: {1}: "
                    "{2}".format(cluster.get_name(), type(error).__name__,
                                 error)) from error
            finally:
                CbServer.use_https = https_before
        # Over the plain port again, which shows it reopened, within the
        # 120 s a new RestConnection keeps retrying a refused connect
        # (CONNECT_RETRY_BUDGET; 8.5.0-1510: it answered at once).
        self.assert_internal_certs_in_play(cluster)
        self.assert_p2p_exchange(cluster)
        self.assert_replicates_new_data("ipc-enc-")

    def test_setting_changed_while_node_down(self):
        """RT-8 (ipc_src=off): the setting turned on while Couchbase is
        stopped on one source node reaches that node once it is back:
        every node, the returned one included, refuses its own internal
        certificate alone, p2p reaches every peer and data replicates. The
        node is prepare_failover's: not the framework's master, through
        which the setting is written, and the orchestrator only when no
        other node is left; the fixture keeps auto-failover off, so the
        stop fails nothing over. Not automated: the case's variant
        with only the node's goxdcr down, as ns_server starts a killed
        goxdcr again at once."""
        cluster = self.src_cluster
        started = time.time()
        self.load_and_setup_xdcr()
        self.assert_ipc_not_enforced(cluster)
        node, _, _ = self.prepare_failover(cluster)
        running = [other for other in cluster.get_nodes()
                   if other.ip != node.ip]
        # The write must find the node down, or this is RT-1 again: it runs
        # once the master lists the node `unhealthy`. 8.5.0-1510: the master
        # lists a node whose Couchbase is stopped as `unhealthy` at the
        # first read, and takes the setting with that member down.
        self._restart_couchbase(
            cluster, node, started, measurement="RT-8",
            while_down=lambda _stopped: self.ipc_set(cluster, True,
                                                     nodes=running))
        # The plan's bound: the returned node enforces the setting within
        # 180 s of being healthy, counted here from its goxdcr answering, a
        # few seconds later (8.5.0-1510: at once).
        took = self.wait_for_ipc_enforcement(cluster, True, timeout=180)
        self._fact("RT-8", "the setting enforced on every node {0:.0f}s after "
                           "{1}'s goxdcr answered again".format(took,
                                                                node.ip))
        # A node just restarted might refuse a certificate alone for a
        # reason of its own: with administrator credentials it must not.
        self.assert_ipc_enforced(cluster)
        # The peers' failed dials to the stopped node fall before this. An
        # exchange cut by the stop logs `did not hear back` about 60 s after
        # its request, which would land after this reset and fail the
        # exchange's scan (8.5.0-1510: none did).
        self.record_and_reset_p2p_log_window(cluster, "RT-8", "{0} stopped"
                                             .format(node.ip))
        self.assert_p2p_exchange(cluster)
        self.assert_replicates_new_data("ipc-down-")

    # ---- internal password rotation ------------------------------------------

    def test_p2p_across_rotations(self):
        """ROT-1: p2p keeps working through the cluster's own scheduled
        rotations of the internal password. Each cycle waits for every
        source node to log a new rotation, so one has been observed since
        the last check."""
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        start = seen = self.count_password_rotations(self.src_cluster)
        with self.rotating_every([self.src_cluster]):
            for cycle in range(self._input.param("rotation_cycles", 5)):
                seen = self.wait_for_password_rotations(
                    self.src_cluster, seen,
                    timeout=3 * ROTATION_INTERVAL_MS / 1000 + 30)
                self.assert_p2p_exchange(self.src_cluster)
                self.assert_replicates_new_data(
                    "ipc-rot-{0}-".format(cycle))
        self.log.info("rotations seen per node over the test: {0}".format(
            {ip: seen[ip] - start[ip] for ip in seen}))

    def test_on_demand_rotation_during_p2p(self):
        """ROT-2: rotating on demand, on every node, three times back to
        back, while p2p is in use (rotate_during=restart: a pipeline restart;
        create: a replication create through a non-orchestrator node;
        rebalance: a spare rebalanced into C1) breaks neither that p2p call
        nor the ones after it."""
        during = self._input.param("rotate_during", "restart")
        if during not in ("create", "restart", "rebalance"):
            self.fail("rotate_during: expected create, restart or rebalance, "
                      "got {0!r}".format(during))
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        # Taken before a rebalance adds a node: the rotator and the counts
        # cover the same nodes. A joined node is neither rotated nor
        # counted (its info.log holds every earlier test's rotations); the
        # checks after the rebalance cover it.
        nodes = list(self.src_cluster.get_nodes())
        before = self.count_password_rotations(self.src_cluster, nodes)

        def rotate(_stop):
            for _ in range(3):
                self.rotate_all_nodes(self.src_cluster, nodes)

        def act():
            if during == "restart":
                self.assert_p2p_exchange(self.src_cluster)
            elif during == "create":
                orchestrator = self.get_orchestrator_node(self.src_cluster)
                node = next(n for n in self.src_cluster.get_nodes()
                            if n.ip != orchestrator.ip)
                self.recreate_replications_through(node)
            else:
                self.provision_spare(self.src_cluster)
                self.async_rebalance_in_spare(self.src_cluster).result()

        overlapped = self.run_beside(
            "ROT-2", "rotate_during={0}".format(during), "ipc-rotator",
            rotate, act)
        # Checked after the rotator's own error, which run_beside raises and
        # which explains an early finish. Otherwise part of the action ran
        # with no rotation in flight, and the row would claim more than it
        # showed: on a build whose on-demand rotation does not block for
        # about 30 s, as 8.5.0-1510's does, the rotator can finish first.
        self.assertTrue(overlapped, "the rotator finished before the "
                                    "rotate_during={0} action did".format(
                                        during))
        seen = self.wait_for_password_rotations(
            self.src_cluster, before, at_least=3, nodes=nodes)
        self.log.info("rotations seen per node during the test: {0}".format(
            {ip: seen[ip] - before[ip] for ip in seen}))
        if during == "rebalance":
            self.assert_ipc_holds_after_topology_change(
                self.src_cluster, "ipc-ondemand-")
        else:
            self.assert_p2p_exchange(self.src_cluster)
            self.assert_replicates_new_data("ipc-ondemand-")

    # ---- rotation breadth ---------------------------------------------------

    def test_rotation_does_not_restart_pipelines(self):
        """ROT-3: ROT3_ROTATIONS scheduled rotations of the internal password
        on every node of both clusters restart no source pipeline and make
        no source node see a topology change: no RESTART_SIGNS line, and
        goxdcr's pid unchanged on every source node. Each rotation moves the
        clustermap revision (MB-75406); this is what shows goxdcr ignores a
        revision-only change. A source node logs source- and target-side
        topology lines apart, so rotating C1 and C2 together still tells
        one from the other.

        Control, so "unchanged" can fail: the pause and resume of
        assert_p2p_exchange must then raise PIPELINE_RESTART and
        PIPELINE_STARTED on every source node."""
        nodes = self.src_cluster.get_nodes()
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(self.src_cluster)
        # The replication's own start is logged before the counts are taken.
        for node in nodes:
            self.assertGreater(
                self.wait_for_new_goxdcr_phrase(node, PIPELINE_STARTED,
                                                timeout=60), 0,
                "{0} logged no {1!r} after the replication was created"
                .format(node.ip, PIPELINE_STARTED))
        pids = self.goxdcr_pids(nodes)
        before = self.restart_sign_counts(nodes)
        rotations = {cluster.get_name(): self.count_password_rotations(cluster)
                     for cluster in self._ipc_clusters()}
        with self.rotating_every(self._ipc_clusters()):
            for cluster in self._ipc_clusters():
                name = cluster.get_name()
                seen = self.wait_for_password_rotations(
                    cluster, rotations[name], at_least=ROT3_ROTATIONS,
                    timeout=ROT3_ROTATIONS * ROTATION_INTERVAL_MS / 1000 + 90)
                self._fact("ROT-3", "{0}: rotations per node {1}".format(
                    name, {ip: seen[ip] - rotations[name][ip]
                           for ip in seen}))
            # goxdcr's detector looks every TOPOLOGY_CHECK_INTERVAL s: the
            # one wait in this test that is not on a signal.
            time.sleep(TOPOLOGY_WATCH_CHECKS * TOPOLOGY_CHECK_INTERVAL)
            after = self.restart_sign_counts(nodes)
        self._fact("ROT-3", "RESTART_SIGNS lines per source node, before the "
                            "rotations: {0}; after: {1}".format(before, after))
        self.assertEqual(
            before, after, "a source node logged a pipeline restart or a "
                           "topology change while only the internal password "
                           "rotated (lines per node above). If the line also "
                           "comes with no rotation -- a periodic one -- stop "
                           "and report it rather than blame the rotation")
        self.assertEqual(pids, self.goxdcr_pids(nodes),
                         "goxdcr restarted on a source node while the "
                         "internal password rotated")
        self.assert_p2p_exchange(self.src_cluster)
        control = self.restart_sign_counts(nodes)
        quiet = ["{0} {1!r}: {2} -> {3}".format(
                     ip, pattern, after[ip][pattern], control[ip][pattern])
                 for ip in control
                 for pattern in (PIPELINE_RESTART, PIPELINE_STARTED)
                 if control[ip][pattern] <= after[ip][pattern]]
        self.assertFalse(
            quiet, "a pause and resume did not raise these, so the unchanged "
                   "counts above could not have moved and prove nothing; "
                   "stop and report the line goxdcr logs on a pause and "
                   "resume: {0}".format("; ".join(quiet)))
        self.assert_replicates_new_data("ipc-rot3-")

    def test_node_partitioned_across_rotations(self):
        """ROT-4: a source node is cut off from its peers by blackhole
        routes while the cluster's scheduled rotations go on, then let
        back. Afterwards p2p reaches every peer with nothing failing, the
        node's goxdcr was never restarted, and data replicates. The node
        is prepare_failover's: not the framework's master, through which
        every helper goes, and the orchestrator only when no other node is
        left; this host reaches every node throughout, so the peers'
        rotations are counted during the partition. The
        partition is this test's own action: the log window is reset after
        it, in the fixed order. Not automated: that the node's pipelines
        resume from their checkpoints is not checked, and the node's own
        rotation count during the cut is logged, not asserted."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        with self.rotating_every([cluster]):
            # After the interval change: the pre-disruption scans.
            node, _, _ = self.prepare_failover(cluster)
            peers = [other for other in cluster.get_nodes()
                     if other.ip != node.ip]
            pid = self.goxdcr_pids([node])[node.ip]

            def count_rotations(cut):
                own = self.count_password_rotations(cluster, [node])
                before = self.count_password_rotations(cluster, peers)
                # The peers' scheduled rotations go on while the node is
                # cut off, half of a two-node C1 included, once ns_server
                # has seen it down: the rotation in flight waits on it until
                # then (NODEDOWN_DETECTION; 8.5.0-1510, the first run: 69 s,
                # then a rotation every interval without it).
                seen = self.wait_for_password_rotations(
                    cluster, before, at_least=2, nodes=peers,
                    timeout=NODEDOWN_DETECTION
                    + 2 * ROTATION_INTERVAL_MS / 1000 + 60)
                own_after = self.count_password_rotations(cluster, [node])
                self._fact("ROT-4", "{0} cut off for {1:.0f}s: its peers "
                                    "rotated {2} time(s), it rotated "
                                    "{3}".format(
                                        node.ip, time.time() - cut,
                                        {ip: seen[ip] - before[ip]
                                         for ip in seen},
                                        own_after[node.ip] - own[node.ip]))

            # The route pair blocks the p2p port both ways while SSH from
            # this host still reaches both nodes (ROT-4's first run). The
            # master lists the node healthy within 120 s of the routes going
            # (8.5.0-1510: at once).
            down, held, healthy, _ = self.with_node_partitioned(
                cluster, node, count_rotations)
            # The listing is read only once the rotation wait has returned,
            # so `down` is when it was read, not how long node-down
            # detection took (NODEDOWN_DETECTION's comment has that).
            self._fact("ROT-4", "{0}: listed unhealthy when read {1:.0f}s "
                                "after the cut (read after the rotation "
                                "wait, not a detection time), cut off for "
                                "{2:.0f}s, healthy {3:.0f}s after the routes "
                                "went".format(
                                    node.ip, down, held, healthy))
            # No exchange the partition cut logs `did not hear back` after
            # this reset (8.5.0-1510: none; the reset hid no marker either).
            self.record_and_reset_p2p_log_window(
                cluster, "ROT-4", "{0} cut off".format(node.ip))
            self.assert_p2p_exchange(cluster)
            self.assertEqual(pid, goxdcr_pid(node),
                             "goxdcr restarted on {0} across the partition"
                             .format(node.ip))
            self.assert_replicates_new_data("ipc-rot4-")

    def test_goxdcr_killed_after_rotation(self):
        """ROT-5: goxdcr killed on a source node right after an on-demand
        rotation of every source node is started again by ns_server -- not
        by this test, so a pid that never changes fails it -- and works
        with the new credentials: every peer logs P2P_DISCOVERED naming it
        (a node logs that when a discovery request from a new sender or
        lifecycle reaches it, so the restarted node's own log has nothing
        to say), then p2p reaches every peer with nothing failing and data
        replicates. The rotation itself logs no failure marker on any node:
        the scan, made after the recovery, ends at the kill."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        # The pre-disruption scans, and the node no helper goes through.
        node, _, _ = self.prepare_failover(cluster)
        peers = [other for other in cluster.get_nodes()
                 if other.ip != node.ip]
        pid = self.goxdcr_pids([node])[node.ip]
        rotations = self.count_password_rotations(cluster)
        self.rotate_all_nodes(cluster)
        # Every node's clock, the kill's stamp: the rotation's own window
        # ends there, the peers' discovery wait starts there.
        killed = self._nodes_now(cluster)
        self.kill_goxdcr(node)
        # Proven by the log line, not by the 200.
        self.wait_for_password_rotations(cluster, rotations)
        # goxdcr_pid matches the process name exactly (`pgrep -x goxdcr`);
        # the kill changed it within 3 s on 8.5.0-1510 (ROT-5's first run).
        new_pid, took = self.wait_for_new_goxdcr_pid(node, pid)
        pattern = "{0}.*{1}".format(P2P_DISCOVERED, host_pattern(node))
        for peer in peers:
            self.assertGreater(
                wait_for_goxdcr_phrase(peer, pattern, timeout=300,
                                       since=killed[peer.ip]), 0,
                "{0} never logged {1!r} within 300s of goxdcr being killed "
                "on {2}".format(peer.ip, pattern, node.ip))
        self._fact("ROT-5", "{0}: goxdcr {1} killed after the rotation, "
                            "{2} running {3:.0f}s later".format(
                                node.ip, pid, new_pid, took))
        # The rotation, from the scan before it to the kill, logged no
        # failure: read now, before the reset, every line before the kill
        # being written by then.
        self.assert_no_p2p_failure_markers(cluster, until=killed)
        # The peers' sends to the killed process failed.
        self.record_and_reset_p2p_log_window(
            cluster, "ROT-5", "goxdcr killed on {0}".format(node.ip))
        self.assert_p2p_exchange(cluster)
        self.assert_replicates_new_data("ipc-rot5-")

    def test_enable_around_rotation(self):
        """ROT-6 (ipc_src=off): the setting turned on while an on-demand
        rotation of every source node is under way, and later turned on
        just before one, is enforced each time and p2p keeps reaching every
        peer, inside the rotation as after it: in both halves the negative
        control and a p2p exchange run while the rotation is in flight, so
        a window of rejected p2p, or of a certificate alone let through,
        around the enable fails the row. The rotator rotates every node
        ROT6_ROUNDS times back to back, so the rotation outlasts the action
        by more than one round. In between the setting is turned off again.
        Nothing here is expected to log a p2p error, so the window is never
        reset: each assert_p2p_exchange's marker scan covers the whole
        test."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.assert_ipc_not_enforced(cluster)
        rotations = self.count_password_rotations(cluster)
        # rotate_all_nodes rotates this node first.
        first = cluster.get_nodes()[:1]

        def rotate(_stop):
            for _ in range(ROT6_ROUNDS):
                self.rotate_all_nodes(cluster)

        def once_rotating(action):
            # `action` for run_beside, run once the first node has logged
            # its rotation's start, counted from before the rotator starts.
            # That line is about 50 ms before the rotation's 30 s last phase
            # (PASSWORD_ROTATION_STARTED), and reading the count takes
            # longer, so `action` starts inside that last phase.
            started = self.count_password_rotations(
                cluster, first, line=PASSWORD_ROTATION_STARTED)

            def run():
                self.wait_for_password_rotations(
                    cluster, started, timeout=30, interval=1, nodes=first,
                    line=PASSWORD_ROTATION_STARTED)
                action()
            return run

        def enforced_and_exchange():
            # The negative control beside the positive one, inside the
            # rotation: the probe presents a certificate, which a rotation
            # does not change. A certificate alone let through here, during
            # a rotation, is a finding about the product, not a wait to
            # stretch.
            took = self.wait_for_ipc_enforcement(cluster, True)
            self._fact("ROT-6", "certificate alone refused on every node "
                                "{0:.0f}s into the in-rotation check".format(
                                    took))
            self.assert_p2p_exchange(cluster)

        def enable_and_exchange():
            self.ipc_set(cluster, True)
            enforced_and_exchange()

        # The write lands in the first node's last rotation phase, once its
        # start line is read (8.5.0-1510, before this wait: 4 ms after phase
        # 0, the first phase, which the ROT-6 ruling also accepts), and the
        # check and the exchange follow while the rotation is in flight.
        overlapped = self.run_beside(
            "ROT-6", "the setting turned on, then p2p, during a rotation",
            "ipc-rotator", rotate, once_rotating(enable_and_exchange))
        # After the rotator's own error, which run_beside raises.
        self.assertTrue(overlapped, "the rotation was over before the "
                                    "setting was on everywhere and p2p had "
                                    "been exchanged")
        rotations = self.wait_for_password_rotations(cluster, rotations,
                                                     at_least=ROT6_ROUNDS)
        self.wait_for_ipc_enforcement(cluster, True)
        self.assert_p2p_exchange(cluster)
        self.ipc_set(cluster, False)
        self.wait_for_ipc_enforcement(cluster, False)
        self.ipc_set(cluster, True)
        overlapped = self.run_beside(
            "ROT-6", "p2p during a rotation just after the setting turned "
                     "on", "ipc-rotator", rotate,
            once_rotating(enforced_and_exchange))
        self.assertTrue(overlapped, "the rotation was over before the "
                                    "setting was shown enforced and p2p had "
                                    "been exchanged")
        self.wait_for_password_rotations(cluster, rotations,
                                         at_least=ROT6_ROUNDS)
        self.wait_for_ipc_enforcement(cluster, True)
        self.assert_p2p_exchange(cluster)
        self.assert_replicates_new_data("ipc-rot6-")

    def test_internal_password_never_logged(self):
        """ROT-7: no source node's SECRET_SCAN_LOGS file (goxdcr.log,
        http_access_internal.log, debug.log), rotated and compressed copies
        included, all time, holds any internal password a source node had
        during this test -- before and after each of ROT7_ROTATIONS
        on-demand rotations -- in any form secret_needles names (the base64
        an `Authorization: Basic` header carries among them), nor the text
        AUTH_HEADER_TEXT. In between, ns_server logs a refused p2p request
        on every node (assert_ipc_enforced's certificate-only probe), and
        goxdcr logs its own failing p2p sends, the path the spec names:
        the master's internal certificate is revoked, so its sends fail.

        The passwords searched for are the ones the nodes accept as
        P2P_USER_PASSWORD's, and each node's must change with every
        rotation: else the search would look for something other than what
        goxdcr sends. They stay in this process's memory; the logs come
        here to be searched (assert_secret_not_logged), and its controls
        show every log was read. Runs at client_cert_state=hybrid only: the
        password check is a TLS request with no client certificate, which
        mandatory refuses. Not searched: the xdcr trace logs and a
        cbcollect, which the case also names."""
        cluster = self.src_cluster
        nodes = cluster.get_nodes()
        # The node whose sends fail_master_p2p_sends makes fail.
        master = self.src_master
        marks = {}
        for node in nodes:
            controls = SECRET_SCAN_CONTROLS
            if node.ip == master.ip:
                controls += (("goxdcr.log", P2P_SEND_FAILED),)
            # Before anything this test does writes a control line.
            marks[node.ip] = self.secret_scan_marks(node, controls)
        self.require_hybrid(cluster, "the password check is a TLS request "
                                     "with no client certificate, which "
                                     "mandatory refuses.")
        self.load_and_setup_xdcr()
        # INTERNAL_PASSWORD_CALLS gives the password each node accepts (M12,
        # and ROT-7's first run on 8.5.0-1510: one value per node, 200 as
        # P2P_USER_PASSWORD's against 401 for a random one, at each of the
        # three collections, and a new one after each rotation).
        passwords, accepted = self.accepted_internal_passwords(nodes)
        rotations = self.count_password_rotations(cluster)
        for rotation in range(1, ROT7_ROTATIONS + 1):
            self.rotate_all_nodes(cluster)
            rotations = self.wait_for_password_rotations(cluster, rotations)
            found, now = self.accepted_internal_passwords(nodes)
            stale = [ip for ip in now if now[ip] == accepted[ip]]
            self.assertFalse(
                stale, "the password {0} accept(s) is the one from before "
                       "rotation {1}: what was read is not the rotating "
                       "internal password".format(stale, rotation))
            passwords.extend(value for value in found
                             if value not in passwords)
            accepted = now
        # The fixed order: everything so far is scanned before the
        # revocation, which makes goxdcr log failures on purpose.
        self.assert_no_p2p_failure_markers(cluster)
        self.assert_ipc_enforced(cluster)
        self.fail_master_p2p_sends()
        for node in nodes:
            self.assert_secret_not_logged(node, passwords, marks[node.ip])

    # ---- topology changes -----------------------------------------------------

    def test_rebalance_with_ipc(self):
        """TOP-1: a rebalance (`rebalance_kind`: in, out or swap) on
        `on_cluster` while new data is written. Afterwards the hot
        configuration and the setting hold on every node, a joined one
        included, p2p reaches every peer and data replicates. on_cluster=C2
        rows run bidirection, or C2 would send no p2p of its own to
        observe."""
        self.rebalance_and_assert_ipc_holds(self.load_and_setup_xdcr)

    def test_toggle_during_rebalance(self):
        """RT-5: the setting is turned on in C1 (ipc_src=off) while a spare
        is rebalanced in and new data is written. The rebalance completes,
        the setting is enforced on every node, the joined one included, p2p
        reaches every peer and data replicates.

        The toggle must lie inside the rebalance, or the row would claim
        more than it showed (ROT-2's overlap rule): it fails when the
        rebalance was no longer running once every member read the setting
        back. Neither a join nor a toggle is expected to log a p2p failure
        (P0's rebalance-in rows scanned their joins and found none), so the
        marker scan spans both: no window reset."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.assert_ipc_not_enforced(cluster)
        # Taken before the rebalance puts the spare in get_nodes(), which
        # async_rebalance_in does as it starts: what a joining node reports
        # for the setting has not been measured, so the toggle waits on the
        # members. The checks after the rebalance cover the joined node.
        members = list(cluster.get_nodes())
        self.provision_spare(cluster)
        rest = RestConnection(cluster.get_master_node())

        def turn_on():
            started = time.time()
            # ns_server takes a write of the setting while a rebalance runs,
            # and every member reads it back (8.5.0-1510: in 0.1 s, the
            # rebalance still running).
            self.ipc_set(cluster, True, nodes=members)
            status = rest._rebalance_progress_status()
            self._fact("RT-5", "{0}=True read back on every member {1:.1f}s "
                               "after the rebalance was seen running; "
                               "rebalance status then: {2!r}".format(
                                   self.IPC_SETTING, time.time() - started,
                                   status))
            return status == "running"

        overlapped = self.rebalance_while_loading(
            cluster, "in", "ipc-rt5-during-", during=turn_on,
            measurement="RT-5")
        # A rebalance here runs 10-13 s once seen running, 35-37 s from the
        # start of the join (8.5.0-1510) and the toggle a few seconds,
        # so a miss is unlikely; a longer rebalance (more `items`) is the
        # lever if it happens, never a looser check.
        self.assertTrue(
            overlapped, "the rebalance into {0} had ended by the time every "
                        "member read {1}=True back: the toggle missed it, and "
                        "this row would claim more than it showed".format(
                            cluster.get_name(), self.IPC_SETTING))
        self.assert_ipc_holds_after_topology_change(cluster, "ipc-rt5-")

    def test_node_join_with_client_cert(self):
        """TOP-3: with the setting on, a node join through the
        client-certificate path (clientCertAuth=true on addNode) needs
        credentials too.

        The spare, not C1, authenticates the master's engage call, so the
        shared join path provisions the spare with the ini's administrator
        credentials and puts it at clientCertAuth hybrid with the setting
        `spare_ipc` names, read back there; before each join it proves the
        spare refuses a request with neither certificate nor credentials,
        then probes its setting (prepare_spare_for_cert_join). C1 must read
        the same (ipc_src): which node governs a join is unconfirmed. What
        the spare answered the engage calls, by status and user, is read
        from its own access log.

        spare_ipc=on: the join with empty credentials is refused by
        ns_server, C1's node list is unchanged and the spare answered the
        engage call 401, then the same join with the administrator's
        credentials is accepted. spare_ipc=off, the control: the join with
        empty credentials is accepted, the spare listed
        ADDED_NOT_REBALANCED. Only the off row shows that ns_server honours
        clientCertAuth and that the certificate alone authenticates, so
        that the on row's refusal is the setting's: the on row's 401 names
        no user (`-`), as an engage with no certificate would, so it proves
        the setting only beside an off row passing on the same build.
        Either way the spare is then rebalanced in and the checks after it
        run (the setting off: not enforced).

        Each outcome is recorded (IPC-FACT TOP-3), and both rows assert
        theirs. Measured on 8.5.0-1510: on, refused with `Prepare join
        failed. Invalid credentials. Ensure client certificate
        authentication is enabled on the node being added, and verify
        username and password.`, the engage answered `401 -`, then `200
        Administrator` for the credentialed join; off, accepted, the engage
        answered `200 @internal`. On the on row, accepted without
        credentials is a product finding: the row fails saying so (stop and
        report). On the off row, refused means the parameter is not
        honoured or the certificate is not what this test takes it to be:
        the row fails saying so (stop and report)."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        spare = self.provision_spare(cluster)
        passed = False
        try:
            enabled = self.prepare_spare_for_cert_join(cluster,
                                                       spare)["enabled"]
            self.assertEqual(
                enabled, self.ipc_get(cluster),
                "{0} reads {1} otherwise than spare_ipc puts the spare: run "
                "ipc_src and spare_ipc alike, as which node governs the join "
                "is unconfirmed".format(cluster.get_name(),
                                        self.IPC_SETTING))
            before = self.listed_members(cluster)
            self.assertNotIn(spare.ip, before,
                             "{0} already lists the spare {1}: {2}".format(
                                 cluster.get_name(), spare.ip, before))
            since = self._nodes_now(cluster, [spare])[spare.ip]
            refusal = self.try_spare_join(cluster, spare, "", "")
            after = self.listed_members(cluster)
            self._fact("TOP-3", "spare_ipc={0}: the join of {1} through the "
                                "client-certificate path with empty "
                                "credentials: {2}; {3} lists, before {4}, "
                                "after {5}".format(
                                    "on" if enabled else "off", spare.ip,
                                    "accepted" if refusal is None else
                                    "refused by ns_server: {0}".format(
                                        self._loggable_error(refusal)),
                                    cluster.get_name(), before, after))
            engaged = self._engage_fact(spare, since,
                                        "with empty credentials")
            if not enabled:
                self.assertIsNone(
                    refusal, "spare_ipc=off: the join of {0} with empty "
                             "credentials through the client-certificate "
                             "path was refused, so ns_server did not honour "
                             "clientCertAuth, or the certificate the master "
                             "presents is not the internal one this test "
                             "takes it to be: stop and report".format(
                                 spare.ip))
                self.assertEqual(
                    ADDED_NOT_REBALANCED, after.get(spare.ip),
                    "spare_ipc=off: the join of {0} with empty credentials "
                    "was accepted, and {1} lists it as {2!r}".format(
                        spare.ip, cluster.get_name(), after.get(spare.ip)))
                # What shows the certificate path real for the on row: the
                # spare served the engage as the certificate's identity, not
                # the administrator's (8.5.0-1510: `200 @internal`).
                self.assertIn(
                    "200 @internal", engaged,
                    "spare_ipc=off: {0} did not answer the engage call of the "
                    "join with empty credentials `200 @internal` ({1}): the "
                    "certificate alone did not authenticate it".format(
                        spare.ip, engaged or "none logged"))
            else:
                # Pinned from the first run (8.5.0-1510): refused by
                # ns_server (try_spare_join: not add_node's own pre-send
                # refusal), the node list unchanged, and the spare itself
                # answered the engage 401 with no 2xx, so the refusal is not
                # the master's own checks. That 401 names no user, as an
                # engage with no certificate would: the off row, passing on
                # the same build, is what shows the certificate path real.
                self.assertIsNotNone(
                    refusal, "spare_ipc=on: the join of {0} with empty "
                             "credentials through the client-certificate "
                             "path was accepted with the setting on: a "
                             "product finding, stop and report".format(
                                 spare.ip))
                self.assertEqual(
                    before, after,
                    "spare_ipc=on: the refused join of {0} changed what {1} "
                    "lists".format(spare.ip, cluster.get_name()))
                self.assertTrue(
                    any(key.startswith("401 ") for key in engaged)
                    and not any(key.startswith("2") for key in engaged),
                    "spare_ipc=on: {0} did not answer the refused join's "
                    "engage call 401, and only 401 ({1}): the refusal may be "
                    "the master's own".format(spare.ip,
                                              engaged or "none logged"))
                since = self._nodes_now(cluster, [spare])[spare.ip]
                try:
                    self.pre_add_spare(cluster, spare)
                except AddNodeException as error:
                    self.fail("the join of {0} with the administrator's "
                              "credentials failed after the join with none "
                              "was refused, so the refused attempt may have "
                              "left state on the spare: stop and report "
                              "({1})".format(spare.ip,
                                             self._loggable_error(
                                                 str(error))))
                credentialed = self._engage_fact(
                    spare, since, "with the administrator's credentials, "
                                  "accepted")
                # 8.5.0-1510: `200 Administrator`, the ini's user.
                user = cluster.get_master_node().rest_username
                self.assertIn(
                    "200 {0}".format(user), credentialed,
                    "spare_ipc=on: {0} did not answer the credentialed join's "
                    "engage call 200 as {1} ({2})".format(
                        spare.ip, user, credentialed or "none logged"))
            self.rebalance_in_pre_added(cluster, spare, "TOP-3")
            self.assert_ipc_holds_after_topology_change(
                cluster, "ipc-top3-", enforced=enabled)
            passed = True
        finally:
            self.undo_spare_join(cluster, spare, not passed)

    def _engage_fact(self, spare, since, join):
        """An IPC-FACT TOP-3 line: what the spare answered the engage
        calls of the join `join` names, from `since` (its clock), as
        {"<status> <user>": lines} (engage_answers), which it returns."""
        answers = self.engage_answers(spare, since)
        self._fact("TOP-3", "{0}'s {1} {2} for the join {3}: {4}".format(
            spare.ip, HTTP_ACCESS_INTERNAL_LOG, ENGAGE_PATH, join,
            answers or "none logged"))
        return answers

    def test_p2p_between_join_and_rebalance(self):
        """TOP-4: p2p in the gap after a spare is added to C1 and before it
        is rebalanced in, a gap a test holds open (P0's rebalance-in rows
        add and rebalance back to back). In the gap a pipeline restart's VB
        master checks go between the members, both legs, so the gap is
        known to hold p2p traffic; then GAP_COUNTED is counted on every
        node, the spare included, and logged. After the rebalance the
        errors the gap may hold must have cleared without intervention: the
        hot configuration and the setting hold on every node, p2p reaches
        every peer with nothing failing, and data replicates.

        The gap and the rebalance are this test's own action: the log
        window is reset after the rebalance, in the fixed order, once what
        the reset hides is logged. The causes on its hidden checkpoint-pull
        lines are logged and not judged (judge_causes=False): a failed pull
        in the gap is among the errors the case allows, so long as they
        clear. The spare joins in the state TOP-3's default row puts it in
        (prepare_spare_for_cert_join).

        What the gap held on 8.5.0-1510 (first run): each member logged
        one VB master check from the other and no failure; the added spare
        logged none of the three (one run: no VB master check reached the
        node added and not rebalanced in), and over the gap and the
        rebalance no node logged any failure marker, so the reset hid
        nothing. The counts
        stay logged facts, never compared with a number from one run (the
        P0 ruling for P2P-5); the checks after the rebalance are the
        assertions."""
        cluster = self.src_cluster
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        self.assert_no_p2p_failure_markers(cluster)
        members = list(cluster.get_nodes())
        spare = self.provision_spare(cluster)
        passed = False
        try:
            # First: the spare's clock can be read once it is prepared.
            self.prepare_spare_for_cert_join(cluster, spare)
            gap_since = self._nodes_now(cluster, members + [spare])
            self.pre_add_spare(cluster, spare)
            since = self._nodes_now(cluster, members)
            self.restart_pipeline(cluster)
            # Both legs get through between the members while a node is
            # added and not rebalanced in (8.5.0-1510: within about 20 s).
            missing = self._missing_vbcheck_line(members, since, 180)
            if missing is not None:
                self.fail("with {0} added and not rebalanced in, {1} never "
                          "logged {2!r} within 180s of a pipeline "
                          "restart".format(spare.ip, missing[0].ip,
                                           missing[1]))
            # Logged, not asserted (see the docstring).
            counts = {node.ip: {pattern: goxdcr_log_count(
                                    node, pattern, since=gap_since[node.ip])
                                for pattern in GAP_COUNTED}
                      for node in members + [spare]}
            self._fact("TOP-4", "lines per node between the add of {0} and "
                                "the end of the members' VB master checks: "
                                "{1}".format(spare.ip, counts))
            self.rebalance_in_pre_added(cluster, spare, "TOP-4")
            # The reset below also moves the window the memcached check
            # reads.
            self.assert_no_peer_cert_refusals()
            self.record_and_reset_p2p_log_window(
                cluster, "TOP-4", "the gap and the rebalance of {0}".format(
                    spare.ip), judge_causes=False)
            self.assert_ipc_holds_after_topology_change(cluster, "ipc-top4-")
            passed = True
        finally:
            self.undo_spare_join(cluster, spare, not passed)

    def test_failover_with_ipc(self):
        """TOP-2: a node of `on_cluster` other than the framework's master
        (prepare_failover's: the orchestrator only when no other node is
        left) is failed over (`failover_kind`: graceful, hard, or auto --
        ns_server's own, after its Couchbase is stopped) and added back
        with `recovery` delta or full. Afterwards the hot configuration and
        the setting hold on every node, p2p reaches every peer and data
        replicates. on_cluster=C2 rows run bidirection."""
        failover = self._input.param("failover_kind", "graceful")
        recovery = self._input.param("recovery", "delta")
        if failover not in FAILOVER_KINDS:
            self.fail("failover_kind: expected one of {0}, got {1!r}".format(
                FAILOVER_KINDS, failover))
        if recovery not in RECOVERY_KINDS:
            self.fail("recovery: expected one of {0}, got {1!r}".format(
                RECOVERY_KINDS, recovery))
        if failover == "auto" and recovery != "full":
            self.fail("failover_kind=auto adds the restarted node back with "
                      "full recovery; recovery={0!r} is not a variant of it"
                      .format(recovery))
        cluster = self.cluster_of(self._input.param("on_cluster", "C1"))
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        if failover == "auto":
            self._auto_failover_and_recover(cluster)
        else:
            self._failover_and_recover(cluster, failover, recovery)
        self.assert_ipc_holds_after_topology_change(cluster, "ipc-fo-")

    def _failover_and_recover(self, cluster, failover, recovery):
        victim, orchestrator, failed_over_since = self.prepare_failover(
            cluster)
        started = time.time()
        cluster.failover_and_rebalance_nodes(
            graceful=failover == "graceful", rebalance=False, nodes=[victim])
        failed_over = self.wait_for_member(
            cluster, victim, "failed over",
            lambda member: member.failed_over_state_a, 30, started)
        started = time.time()
        cluster.add_back_node(recovery)
        # The graceful time includes the helper's own fixed 60 s wait.
        self._fact("TOP-2", "failover_kind={0} of {1} (orchestrator {2}) on "
                            "{3}: failed over after {4:.0f}s, recovery={5} "
                            "rebalance done after {6:.0f}s".format(
                                failover, victim.ip, orchestrator.ip,
                                cluster.get_name(), failed_over, recovery,
                                time.time() - started))
        if failover == "hard":
            self.restart_window_after_add_back(victim, failed_over_since)

    def _auto_failover_and_recover(self, cluster):
        """ns_server needs three nodes to fail one over by itself, so the
        spare joins first."""
        self.provision_spare(cluster)
        self.async_rebalance_in_spare(cluster).result()
        victim, orchestrator, failed_over_since = self.prepare_failover(
            cluster)
        peers = [node for node in cluster.get_nodes() if node.ip != victim.ip]
        rest = RestConnection(cluster.get_master_node())
        # Turned off again here once it has fired. When the test fails first,
        # _restore_joinable_state turns it off on every node (tearDown, and
        # the next setUp): it must be off before any network setting moves.
        self.assertTrue(
            rest.update_autofailover_settings(True, AUTO_FAILOVER_TIMEOUT),
            "enabling auto-failover was refused on {0}".format(
                cluster.get_name()))
        stop_since = {}

        def fail_over_while_stopped(stopped):
            failed_over = self.wait_for_member(
                cluster, victim, "failed over",
                lambda member: member.failed_over_state_a,
                AUTO_FAILOVER_TIMEOUT + 120, stopped)
            self.assertTrue(
                rest.update_autofailover_settings(False,
                                                  AUTO_FAILOVER_TIMEOUT),
                "disabling auto-failover was refused on {0}".format(
                    cluster.get_name()))
            return failed_over

        # The stop is the victim's first SSH since the rebalance it took
        # part in, over a fresh connection.
        stopped, back, failed_over = self.with_couchbase_stopped(
            [victim], fail_over_while_stopped,
            before_stop=lambda: stop_since.update(
                self._nodes_now(cluster, peers)))
        back_since = self._nodes_now(cluster, peers)
        # ns_server can still count a node that answers again as down for a
        # few seconds, and a rebalance then refuses it.
        healthy = self.wait_until_listed(cluster, victim, "healthy", 120,
                                         stopped)
        started = time.time()
        cluster.add_back_node("full", nodes=[victim])
        self._fact("TOP-2", "failover_kind=auto of {0} (orchestrator {1}) "
                            "on {2}: Couchbase stopped, failed over by "
                            "ns_server after {3:.0f}s (timeout {4}s), "
                            "answering again after {5:.0f}s, healthy after "
                            "{6:.0f}s, recovery=full rebalance done after "
                            "{7:.0f}s"
                            .format(victim.ip, orchestrator.ip,
                                    cluster.get_name(), failed_over,
                                    AUTO_FAILOVER_TIMEOUT, back, healthy,
                                    time.time() - started))
        # While the victim's Couchbase is stopped its peers' p2p dials to it
        # are refused: 8 `P2PSend resulted in dial tcp <victim>:18091:
        # connect: connection refused` on the spare, all inside the 35 s the
        # service was stopped (auto + full, measured on 8.5.0-1510). A
        # refused TCP connect never reaches TLS or authentication, so it
        # cannot be what this suite looks for. With another peer to reach,
        # a peer also logs P2P_SEND_PARTIAL naming the victim once its
        # retries end; only a line naming the victim alone is ignored, so a
        # failed send to any other node still fails the scan. Only a test
        # that stops a node ignores either: anywhere else a refused connect
        # means goxdcr or ns_server died unexpectedly, and the scan must
        # still fail on it.
        naming_victim = failed_send_naming_only(victim)
        for peer in peers:
            self._scan_excludes[peer.ip] = (CONNECTION_REFUSED, naming_victim)
            self._fact("TOP-2", "{0} while Couchbase was stopped on {1}, per "
                                "failure marker: {2}".format(
                                    peer.ip, victim.ip, self.marker_counts(
                                        peer, stop_since[peer.ip],
                                        until=back_since[peer.ip])))
            self._fact("TOP-2", "{0}: ignored by this test's failure-marker "
                                "scan: {1} goxdcr.log lines with {2!r}, {3} "
                                "{4!r} lines naming only {5}".format(
                                    peer.ip, self.count_new_goxdcr_lines(
                                        peer, CONNECTION_REFUSED),
                                    CONNECTION_REFUSED,
                                    self.count_new_goxdcr_lines(
                                        peer, naming_victim.pattern),
                                    P2P_SEND_PARTIAL, victim.ip))
        self.restart_window_after_add_back(victim, failed_over_since)

    def test_node_failure_with_ipc(self):
        """TOP-5: one node of `on_cluster` other than the framework's master
        (prepare_failover's: the orchestrator only when no other node is
        left) fails and recovers. `node_failure`
        restart_couchbase stops Couchbase there and starts it again;
        partition cuts it off from its peers with blackhole routes until
        the master lists it unhealthy, then lets it back. Afterwards the hot
        configuration and the setting hold on every node, the returned one
        included, p2p reaches every peer with nothing failing and data
        replicates. The failure is this test's own action, so the log
        window is reset after the recovery, in the fixed order.
        on_cluster=C2 rows run bidirection. A goxdcr kill is P0's discovery
        test; a machine reboot is a cbvm operation, not a test step."""
        failure = self._input.param("node_failure", "restart_couchbase")
        if failure not in NODE_FAILURES:
            self.fail("node_failure: expected one of {0}, got {1!r}".format(
                NODE_FAILURES, failure))
        cluster = self.cluster_of(self._input.param("on_cluster", "C1"))
        started = time.time()
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        # The pre-disruption scans, and the node no helper goes through.
        node, _, _ = self.prepare_failover(cluster)
        if failure == "restart_couchbase":
            self._restart_couchbase(cluster, node, started)
        else:
            self._partition_and_heal(cluster, node)
        # The reset below moves the memcached window too, and neither
        # failure is a reason for a refused peer certificate (8.5.0-1510:
        # none across a restart on C1 or C2, or a partition's heal, after a
        # 60 s cut and after one held to node-down, 83 s, the orchestrator
        # cut off: the orchestrator pass).
        self.assert_no_peer_cert_refusals()
        # No p2p exchange the failure cut logs `did not hear back` after
        # this reset (8.5.0-1510: none; after a partition, 60 s or held to
        # node-down, the reset hid nothing on either node,
        # and on a restarted node the checkpoint-pull pair whose cause is
        # goxdcr's start-up race, `source bucket default wasn't registered`;
        # a hidden pull with any other cause fails the row there).
        self.record_and_reset_p2p_log_window(
            cluster, "TOP-5", "{0} of {1}".format(failure, node.ip))
        self.assert_ipc_holds_after_topology_change(cluster, "ipc-fail-")

    def _restart_couchbase(self, cluster, node, running_since,
                           measurement="TOP-5", while_down=None):
        """Couchbase restarted on `node` of `cluster`, where it has run
        since `running_since` (TOP-5's restart_couchbase, RT-8): stopped,
        shown down by the master listing it unhealthy, then
        `while_down(stopped)` when given, Couchbase still stopped there;
        started again, waited for until the master lists it healthy and its
        goxdcr answers, and shown to be a new process. The timings go on an
        `IPC-FACT <measurement>:` line. Returns what while_down returned.
        Killed while the node is stopped, the row leaves it to the next
        setUp's restore path to start."""
        before = self._couchbase_uptimes([node], running_since)[node.ip]

        def down_then(stopped):
            # The master lists the stopped node `unhealthy` within 60 s
            # (8.5.0-1510: as soon as the stop returned, on C1 and on C2).
            down = self.wait_until_listed(cluster, node, "unhealthy", 60,
                                          stopped)
            return down, (None if while_down is None
                          else while_down(stopped))

        stopped, back, (down, outcome) = self.with_couchbase_stopped(
            [node], down_then)
        healthy = self.wait_until_listed(cluster, node, "healthy", 120,
                                         stopped)
        # ns_server answers before goxdcr is back.
        self.assertTrue(NodeHelper.wait_for_goxdcr_rest(node),
                        "goxdcr on {0} not answering within 180s of "
                        "Couchbase there being healthy again".format(node.ip))
        answering = time.time() - stopped
        after = self._assert_new_couchbase([node], stopped)[node.ip]
        self._fact(measurement, "restart_couchbase of {0} on {1}: unhealthy "
                                "after {2:.0f}s, answering again after "
                                "{3:.0f}s, healthy after {4:.0f}s, goxdcr "
                                "answering after {5:.0f}s; ns_server up {6}s "
                                "before the stop, {7}s after".format(
                                    node.ip, cluster.get_name(), down, back,
                                    healthy, answering, before, after))
        return outcome

    def _partition_and_heal(self, cluster, node):
        """TOP-5's partition: `node` cut off from its peers in `cluster`
        until the master lists it unhealthy, then let back and waited for
        until the master lists it healthy (with_node_partitioned). The cut
        outlasts ns_server's node-down detection: a 60 s cut, the first
        run's, ended before it (8.5.0-1510: the master saw the link go down
        17 s after the heal and come up 3 ms later, inside the after-check).
        The route pair blocks the p2p port both ways while SSH from this
        host still reaches both nodes (TOP-5's first run: EINVAL in 3-6 ms
        both ways, at the start and at the end)."""
        down, held, healthy, _ = self.with_node_partitioned(
            cluster, node, lambda _cut: None)
        self._fact("TOP-5", "partition of {0} on {1}: listed unhealthy "
                            "{2:.0f}s after the cut, cut off from its peers "
                            "for {3:.0f}s, healthy {4:.0f}s after the routes "
                            "went".format(node.ip, cluster.get_name(), down,
                                          held, healthy))

    def test_full_cluster_restart_with_ipc(self):
        """TOP-6: Couchbase stopped on every source node, the master and the
        orchestrator included, and started again. The setting, stored, and
        its pin survive the restart; afterwards the hot configuration and
        the setting hold on every node, p2p reaches every peer with nothing
        failing and data replicates. While the source is down nothing here
        talks to it over REST: every cluster helper goes through its
        master. Killed while it is down, the row leaves the next setUp's
        restore path to start Couchbase on every node it finds stopped.
        Not automated: that replication resumes from its checkpoints after
        the restart is not checked."""
        cluster = self.src_cluster
        started = time.time()
        self.load_and_setup_xdcr()
        self.assert_ipc_matches_setting(cluster)
        # A value derived from cluster compat is stored nowhere and would
        # survive any restart: the claim is about a stored one. A POST pins
        # the key even when it writes the value already reported
        # (MB-74433); tearDown deletes the key again.
        if not self.ipc_is_pinned(cluster):
            self.ipc_set(cluster, self.ipc_get(cluster))
        enabled = self.ipc_get(cluster)
        self.assertTrue(self.ipc_is_pinned(cluster),
                        "{0} is not pinned on {1} after writing it".format(
                            IPC_CONFIG_KEY, cluster.get_name()))
        # After the write, so the scan covers it.
        self.assert_no_p2p_failure_markers(cluster)
        nodes = cluster.get_nodes()
        buckets = [bucket.name for bucket in cluster.get_buckets()]
        before = self._couchbase_uptimes(nodes, started)
        # Every node's start is issued before any node is waited for: as the
        # review reads ns_server (unverified), ns_janitor marks a bucket
        # warmed only after a cleanup that finds no zombie node, so a node
        # started while its peer is still down could stay in `warmup`.
        # 8.5.0-1510 (TOP-6's first run): both starts went out 6 s apart,
        # then the master reported itself `warmup` once and running 5 s
        # later, its peer at once, and the master listed both healthy 40 s
        # after the stops. If a wait fails, look for `not yet ready on` in
        # node 1's debug.log: the janitor still waiting for a node.
        stopped, back, closed = self.with_couchbase_stopped(
            nodes, lambda stopped: self._wait_for_rest_refused(nodes))
        # Every node answered once all were started, the master included,
        # so from here the master answers. Warm-up first: its wait fails
        # nothing by itself, so the healthy wait after it is the gate. A
        # memcached client from this host reaches each node's buckets at
        # clusterEncryptionLevel all (8.5.0-1510: `Warmed up: 1000 items`
        # on each).
        NodeHelper.wait_warmup_completed(nodes, buckets)
        healthy = {node.ip: self.wait_until_listed(cluster, node, "healthy",
                                                   120, stopped)
                   for node in nodes}
        # ns_server answers before goxdcr is back.
        for node in nodes:
            self.assertTrue(NodeHelper.wait_for_goxdcr_rest(node),
                            "goxdcr on {0} not answering within 180s of "
                            "{1} being healthy again".format(
                                node.ip, cluster.get_name()))
        answering = time.time() - stopped
        after = self._assert_new_couchbase(nodes, stopped)
        self.assertEqual(enabled, self.ipc_get(cluster),
                         "{0} on {1} changed across a restart of every node"
                         .format(self.IPC_SETTING, cluster.get_name()))
        self.assertTrue(self.ipc_is_pinned(cluster),
                        "{0} is no longer pinned on {1} after a restart of "
                        "every node".format(IPC_CONFIG_KEY,
                                            cluster.get_name()))
        self._fact("TOP-6", "{0} restarted: every REST port closed {1:.0f}s "
                            "after the stops, every node answering again "
                            "after {2:.0f}s, healthy after (s) {3}, goxdcr "
                            "answering everywhere after {4:.0f}s; ns_server "
                            "up (s) {5} before the stop, {6} after; {7}={8}, "
                            "pinned, before and after".format(
                                cluster.get_name(), closed, back,
                                {ip: round(took)
                                 for ip, took in healthy.items()},
                                answering, before, after, self.IPC_SETTING,
                                enabled))
        # The reset below moves the memcached window too, and a restart is
        # no reason for a refused peer certificate (8.5.0-1510: none).
        self.assert_no_peer_cert_refusals()
        # No p2p failure from the restart (a node whose goxdcr started
        # before its peer's could) is logged after this reset, e.g. a `did
        # not hear back` about 60 s after its request. 8.5.0-1510: none; the
        # reset hid on each node the checkpoint-pull pair whose cause is
        # goxdcr's start-up race, `source bucket default wasn't registered`;
        # a hidden pull with any other cause fails the row there.
        self.record_and_reset_p2p_log_window(
            cluster, "TOP-6", "{0} restarted".format(cluster.get_name()))
        self.assert_ipc_holds_after_topology_change(cluster, "ipc-restart-")

    def _wait_for_rest_refused(self, nodes, timeout=60):
        """Seconds until every one of `nodes` refuses a connection on its
        REST port from this host, all at once: Couchbase is down on each. A
        TCP connect, not a REST call: there is nothing to answer one."""
        # The REST port refuses once the stop returns (`systemctl stop`
        # waits for the unit to stop; 8.5.0-1510: every port closed within
        # 2 s of the last stop returning).
        started = time.time()
        while True:
            answering = [node.ip for node in nodes
                         if port_open(node.ip, node.port or CbServer.port)]
            if not answering:
                return time.time() - started
            if time.time() - started >= timeout:
                self.fail("{0} still take connections on their REST port "
                          "{1}s after Couchbase was stopped there".format(
                              answering, timeout))
            time.sleep(2)

    def _couchbase_uptimes(self, nodes, running_since=None):
        """{node.ip: seconds ns_server has been up there, as the node reports
        itself (nodes/self `uptime`)}. With `running_since`, a time.time()
        since which Couchbase has run on each of `nodes`, each reading must
        be that long at least, less UPTIME_LAG, and more than UPTIME_LAG in
        any case: the control that a reading after a restart can tell the
        old process from a new one, which a field stuck at 0 could not. The
        second half keeps the control from being empty when less than
        UPTIME_LAG has passed since `running_since`."""
        uptimes = {}
        for node in nodes:
            running = (None if running_since is None
                       else time.time() - running_since)
            answer = RestConnection(node).get_nodes_self()
            self.assertIsNotNone(answer, "{0}: nodes/self did not answer"
                                 .format(node.ip))
            # nodes/self `uptime` is ns_server's own in whole seconds, trails
            # its real age by under UPTIME_LAG s and starts from 0 when
            # Couchbase restarts (8.5.0-1510, TOP-5 and TOP-6: 1287 s for a
            # node whose `systemctl start` ran 1288 s before; 6 s 11 s after
            # a stop; a PRE-INIT node between rows keeps its process).
            uptimes[node.ip] = int(answer.uptime)
            if running is not None:
                self.assertGreaterEqual(
                    uptimes[node.ip], max(running - UPTIME_LAG,
                                          UPTIME_LAG + 1),
                    "{0}: ns_server reports {1}s of uptime, but Couchbase "
                    "has run there for {2:.0f}s (and the reading must "
                    "exceed {3}s): the reading cannot tell a restarted "
                    "Couchbase from the old one".format(
                        node.ip, uptimes[node.ip], running, UPTIME_LAG))
        return uptimes

    def _assert_new_couchbase(self, nodes, stopped):
        """{node.ip: uptime}, once each of `nodes` is shown to run a
        Couchbase started after `stopped` (time.time() once its stop
        returned): ns_server there reports less uptime than has passed
        since. The old one, up since before the test body (see
        _couchbase_uptimes), would report more."""
        uptimes = self._couchbase_uptimes(nodes)
        since = time.time() - stopped
        old = {ip: uptime for ip, uptime in uptimes.items() if uptime >= since}
        self.assertFalse(old, "ns_server reports uptimes (s) {0} {1:.0f}s "
                              "after Couchbase was stopped there: not a "
                              "Couchbase started since".format(old, since))
        return uptimes

    def test_checkpoint_resume_after_rebalance_in(self):
        """P2P-5: the vbuckets a spare takes over when it is rebalanced into
        the source resume from the checkpoints their old owners hold, pulled
        over p2p (preReplicateVBMasterCheck, which p2p_ckpt_pull sets; true is
        the default), instead of being read again from seqno 0; nor do the
        pipeline restarts goxdcr makes by itself after the topology change
        read them again. p2p_ckpt_pull=false is the control: the resume
        assertion must fail on it, and did on 8.5.0-1510 (M10 below)."""
        pull = self._input.param("p2p_ckpt_pull", True)
        if pull not in (True, False):
            self.fail("p2p_ckpt_pull: expected true or false, got {0!r}"
                      .format(pull))
        self.setup_xdcr()
        for bucket in self.src_cluster.get_buckets():
            self.set_xdcr_param_verified(
                self.src_cluster, bucket.name, bucket.name,
                "checkpointInterval", CHECKPOINT_INTERVAL)
            self.set_xdcr_param_verified(
                self.src_cluster, bucket.name, bucket.name,
                "preReplicateVBMasterCheck", pull)
        self.load_data_topology()
        self.assert_ipc_matches_setting(self.src_cluster)
        self.assert_replication_moving()
        self._wait_for_checkpoint_everywhere(self.src_cluster)
        loaded = sum(self._source_item_counts().values())
        old_owners = list(self.src_cluster.get_nodes())
        last = self._read_dcp_reads()
        before = sum(last.values())
        # Nothing was written after the load and nothing restarted the
        # pipeline since, so the counter holds the whole load: a counter
        # that is missing or reads low could not show a re-read either.
        self.assertGreaterEqual(
            before, loaded, "{0} reads {1:.0f} on {2} with {3} documents "
                            "loaded and replicated".format(
                                DCP_READS, before, self.src_cluster.get_name(),
                                loaded))
        spare = self.provision_spare(self.src_cluster)
        since = self._nodes_now(self.src_cluster)
        self.async_rebalance_in_spare(self.src_cluster).result()
        # The spare starts its pipeline, with every vbucket it took over, as
        # the rebalance ends; the old owners restart theirs about two minutes
        # later and log TOPOLOGY_RESTART, the last thing goxdcr does by
        # itself, about five minutes later. No restart of our own: goxdcr's
        # are under test.
        restarted, reread = self._wait_for_topology_restart(old_owners, since,
                                                            last)
        acted = self._wait_for_restarted_pipelines(old_owners, since)
        settled, more = self._wait_for_dcp_reads_to_settle(last)
        reread += more
        self._fact("M10", "p2p_ckpt_pull={0}: {1} {2:.0f} with {3} loaded, "
                          "{4:.0f} read again after the rebalance-in; {5!r} "
                          "on {6} (s after the rebalance), on the spare {7}x; "
                          "spare logged {8!r} {9}x; reads settled {10:.0f}s "
                          "after every old owner had logged {5!r}; goxdcr "
                          "acted on it: {11}".format(
                              pull, DCP_READS, before, loaded, reread,
                              TOPOLOGY_RESTART, restarted,
                              self.count_new_goxdcr_lines(
                                  spare, TOPOLOGY_RESTART),
                              P2P_CKPT_RECEIVED,
                              self.count_new_goxdcr_lines(
                                  spare, P2P_CKPT_RECEIVED), settled, acted))
        # M10: with p2p_ckpt_pull=false DCP sent a third of the load again --
        # the vbuckets the spare took over, read from seqno 0 -- and with
        # true nothing. Each old owner hands the spare about a sixth of the
        # load, so a tenth also fails when only one peer's checkpoints went
        # unused. docs_processed and docs_checked cannot tell the runs apart:
        # a pipeline start restores both from its checkpoints.
        bound = loaded * REREAD_FRACTION
        self.assertLess(
            reread, bound,
            "DCP sent {0:.0f} documents again after the rebalance-in, {1} "
            "loaded (bound {2:.0f}): vbuckets the spare took over were read "
            "from seqno 0, not resumed from their old owners' "
            "checkpoints".format(reread, loaded, bound))
        for peer in old_owners:
            pattern = "{0}.*{1}".format(P2P_CKPT_RECEIVED,
                                        host_pattern(peer))
            self.assertGreater(
                self.count_new_goxdcr_lines(spare, pattern), 0,
                "the spare {0} never logged {1!r}: it did not pull the "
                "checkpoints of the vbuckets it took from {2}".format(
                    spare.ip, pattern, peer.ip))
        # Restarts the pipeline, so only once the reads are counted.
        self.assert_ipc_holds_after_topology_change(self.src_cluster,
                                                    "ipc-ckpt-")

    def _wait_for_checkpoint_everywhere(self, cluster):
        """Wait until every node of `cluster` has checkpointed after now, so
        each holds checkpoints covering everything replicated so far.
        get_successful_checkpoint_count cannot tell: it read 0 before and
        after every node logged a checkpoint (M10, 8.5.0-1510)."""
        since = self._nodes_now(cluster)
        deadline = time.time() + 3 * CHECKPOINT_INTERVAL
        for node in cluster.get_nodes():
            self.assertGreater(
                wait_for_goxdcr_phrase(
                    node, CHECKPOINT_DONE, since=since[node.ip],
                    timeout=max(0, deadline - time.time())), 0,
                "{0} logged no {1!r} within {2}s at checkpointInterval={3}"
                .format(node.ip, CHECKPOINT_DONE, 3 * CHECKPOINT_INTERVAL,
                        CHECKPOINT_INTERVAL))

    def _read_dcp_reads(self):
        """{series labels: latest value} of DCP_READS on the source, one
        series per node and pipeline type."""
        return {json.dumps(series["labels"], sort_keys=True): series["value"]
                for series in self.query_prometheus_metric_series(
                    self.src_cluster, DCP_READS)}

    def _dcp_reads_since(self, last):
        """Documents DCP sent the source since `last` (a _read_dcp_reads,
        which becomes this reading), or None when it could not be read.

        A pipeline start sets the counter back to 0, and the spare's runs
        from its start until goxdcr restarts it, so after-minus-before would
        lose what it read. A fall is a restart, and all of the new value was
        read since, as was all of a series first seen."""
        try:
            now = self._read_dcp_reads()
        except MetricsScrapeError as error:
            self.log.warning("{0} unreadable this time: {1}".format(
                DCP_READS, error))
            return None
        grown = 0.0
        for key, value in now.items():
            previous = last.get(key)
            if previous is None or value < previous:
                grown += value
            else:
                grown += value - previous
        last.update(now)
        return grown

    def _wait_for_topology_restart(self, nodes, since, last, interval=15):
        """({node.ip: seconds}, documents read) once each of `nodes` has
        logged TOPOLOGY_RESTART after `since` (per node). The reads are
        counted from `last` (see _dcp_reads_since) while waiting."""
        started = time.time()
        restarted = {}
        reread = 0.0
        while True:
            reread += self._dcp_reads_since(last) or 0
            for node in nodes:
                if node.ip not in restarted and goxdcr_log_count(
                        node, TOPOLOGY_RESTART, since=since[node.ip]):
                    restarted[node.ip] = round(time.time() - started)
            if len(restarted) == len(nodes):
                return restarted, reread
            if time.time() - started >= TOPOLOGY_RESTART_WAIT:
                self.fail("not every source node logged {0!r} within {1}s "
                          "of the rebalance; logged it (s): {2}".format(
                              TOPOLOGY_RESTART, TOPOLOGY_RESTART_WAIT,
                              restarted))
            time.sleep(interval)

    def _wait_for_restarted_pipelines(self, nodes, since, timeout=120):
        """{node.ip: whether goxdcr acted on its newest TOPOLOGY_RESTART line}
        once each of `nodes` has started its main pipeline again since
        before the rebalance: after that line when goxdcr acted on it (a
        PIPELINE_FIX follows it), else after `since` (per node). Until then a
        reading that grows nothing proves nothing: the restarted pipeline
        has not read yet.

        M10, 8.5.0-1510: a node that gave vbuckets away restarts its pipeline
        about two minutes after the rebalance, on their DCP stream ends. Its
        TOPOLOGY_RESTART line comes three minutes after that, about the
        pipeline that restart stopped, and the supervisor ignores it (`but
        error is ignored`): no restart follows the line."""
        deadline = time.time() + timeout
        acted = {}
        for node in nodes:
            restart = self._node_log_tail(node, "goxdcr.log", TOPOLOGY_RESTART)
            self.assertTrue(restart, "{0}: no {1!r} line to wait after".format(
                node.ip, TOPOLOGY_RESTART))
            logged = restart[-1].split()[0]
            acted[node.ip] = goxdcr_log_count(node, PIPELINE_FIX,
                                              since=logged) > 0
            after = logged if acted[node.ip] else since[node.ip]
            self.assertGreater(
                wait_for_goxdcr_phrase(
                    node, PIPELINE_STARTED, since=after,
                    timeout=max(0, deadline - time.time())), 0,
                "{0} logged no {1!r} after {2}: {3}".format(
                    node.ip, PIPELINE_STARTED, after,
                    "goxdcr acted on its {0!r} and no pipeline started "
                    "within {1}s".format(TOPOLOGY_RESTART, timeout)
                    if acted[node.ip] else
                    "its pipeline was not restarted between the start of "
                    "the rebalance and {0}s after its {1!r}, which goxdcr "
                    "did not act on".format(timeout, TOPOLOGY_RESTART)))
        return acted

    def _wait_for_dcp_reads_to_settle(self, last, interval=30, timeout=300):
        """(seconds, documents read) once a reading `interval` after the one
        before it shows nothing new."""
        started = time.time()
        reread = 0.0
        while True:
            time.sleep(interval)
            grown = self._dcp_reads_since(last)
            if grown == 0:
                return time.time() - started, reread
            reread += grown or 0
            if time.time() - started >= timeout:
                self.fail("{0} still moving {1}s after goxdcr's restart "
                          "({2:.0f} read meanwhile)".format(
                              DCP_READS, timeout, reread))

    # ---- characterisation (MB-73874 phase 0) --------------------------------

    def _probe_facts(self, cluster, measurement, with_admin=False,
                     record_refusal=False):
        """Log, per node, the status and body of the p2p probe; the
        measurement is only taken when a response came back.
        record_refusal: a connection refused before HTTP -- the TLS
        handshake refusing the certificate, say -- is logged by its class
        name instead of failing the test."""
        for node in cluster.get_nodes():
            cert_path, key_path = self.internal_cert_paths(node)
            auth = (node.rest_username, node.rest_password) \
                if with_admin else None
            if not record_refusal:
                response = self._p2p_probe_past_tls(node, cert_path,
                                                    key_path, auth=auth)
            else:
                try:
                    response = self.p2p_probe(node, cert_path, key_path,
                                              auth=auth)
                except requests.exceptions.ConnectionError as error:
                    # SSLError is one, and a TLS 1.3 refusal of the
                    # certificate can arrive as a reset connection instead.
                    # Only the class name: nothing of the certificate.
                    self._fact(measurement, "{0} admin_auth={1} refused "
                                            "before HTTP: {2}".format(
                                                node.ip, with_admin,
                                                type(error).__name__))
                    continue
            self.assertIsInstance(
                response.status_code, int,
                "{0}: no status from the probe".format(node.ip))
            self._fact(measurement, "{0} admin_auth={1} status={2} "
                                    "body={3!r}".format(
                                        node.ip, with_admin,
                                        response.status_code,
                                        response.text[:300]))

    def _node_log_tail(self, node, log_name, pattern, lines=1):
        """The last `lines` lines of `log_name` containing `pattern`. Only the
        current log, so the answer is the newest line, not a rotated one."""
        log_dir = NodeHelper.get_goxdcr_log_dir(node)
        command = "grep -a -- {0} {1}/{2} | tail -n {3}".format(
            shlex.quote(pattern), log_dir, log_name, lines)
        output, _ = on_fresh_shell(
            node, "read the newest {0} lines".format(log_name),
            lambda shell: shell.execute_command(command))
        return [str(line) for line in output]

    def _p2p_counts(self, cluster):
        counts = {}
        for node in cluster.get_nodes():
            counts[node.ip] = {
                pattern: self.count_new_goxdcr_lines(node, pattern)
                for pattern in P2P_COUNTED}
            for pattern, count in counts[node.ip].items():
                self.assertIsInstance(count, int, "{0}: no count for {1!r}"
                                      .format(node.ip, pattern))
        return counts

    def test_ipc_characterize(self):
        """Diagnostic: logs what only a live cluster can say, each on a line
        starting `IPC-FACT M<n>:`. It makes no claim about what the product
        should answer; it fails only when a measurement cannot be taken."""
        cluster = self.src_cluster
        self._fact("M6", "setUp initial (pinned, value)={0}; at test start "
                         "ns_config:search={1}".format(
                             self._ipc_initial[cluster.get_name()],
                             self._ns_config_search(cluster)))
        self._fact("M1", "setting={0}".format(self.ipc_get(cluster)))
        self._probe_facts(cluster, "M1")
        self._probe_facts(cluster, "M3", with_admin=True)

        self.ipc_set(cluster, False)
        self._fact("M2", "setting={0}".format(self.ipc_get(cluster)))
        self._probe_facts(cluster, "M2")
        self._fact("M6", "after POST False ns_config:search={0}".format(
            self._ns_config_search(cluster)))
        self.ipc_restore(cluster)
        self._fact("M6", "after ipc_restore (delete when unpinned at setUp) "
                         "ns_config:search={0} setting={1}".format(
                             self._ns_config_search(cluster),
                             self.ipc_get(cluster)))

        self.load_and_setup_xdcr()
        self.restart_pipeline(cluster)
        time.sleep(30)
        for node in cluster.get_nodes():
            for pattern in P2P_COUNTED:
                count = self.count_new_goxdcr_lines(node, pattern)
                self.assertIsInstance(count, int)
                sample = self._node_log_tail(node, "goxdcr.log", pattern)
                self._fact("M4", "{0} pattern={1!r} count={2} sample={3}"
                           .format(node.ip, pattern, count,
                                   sample[-1] if sample else None))
        receiver = cluster.get_nodes()[-1]
        access = self._node_log_tail(receiver, "http_access_internal.log",
                                     "p2pCommunications", lines=3)
        self.assertIsInstance(access, list)
        self._fact("M5", "{0} last {1} p2pCommunications lines: {2}".format(
            receiver.ip, len(access), access))

        rest = RestConnection(cluster.get_master_node())
        try:
            for milliseconds in ROTATION_INTERVALS_TRIED:
                # a refused value is the answer, so do not raise on it
                _, body, response = rest.set_internal_password_rotation_interval(
                    milliseconds, raise_on_error=False)
                self.assertIsNotNone(response["status"])
                self._fact("M7", "intCredsRotationInterval={0} status={1} "
                                 "body={2!r}".format(
                                     milliseconds, response["status"], body))
        finally:
            rest.set_internal_password_rotation_interval(
                ROTATION_INTERVAL_DEFAULT)

        try:
            self.set_client_cert_state(cluster, "mandatory")
            try:
                status, _, response = rest._http_request(
                    rest.baseUrl + "pools/default", "GET")
                outcome = "status={0}".format(response["status"])
            except Exception as error:
                # a refusal at the socket is the answer, not a failure
                outcome = "raised {0}: {1}".format(type(error).__name__, error)
            self._fact("M8", "plain REST GET on 8091 under mandatory: "
                             "{0}".format(outcome))
            before = self._p2p_counts(cluster)
            self.restart_pipeline(cluster)
            time.sleep(30)
            after = self._p2p_counts(cluster)
            for node in cluster.get_nodes():
                self._fact("M8", "{0} counts before={1} after={2}".format(
                    node.ip, before[node.ip], after[node.ip]))
        finally:
            self.set_client_cert_state(cluster, "hybrid")


class XDCRIPCRemoteTests(XDCRIPCBase):
    """The remote cluster reference, with the setting on the TARGET (C2).

    A reference authenticates with a user-mapped client certificate (the CRL
    suite's xdcrclient leaf, which carries no internal SAN) or with a
    username and password, and the setting must change neither. A
    certificate that does carry the internal SAN, under a CN mapped to no
    user, must not create one.
    """

    IPC_SRC_DEFAULT = "default"
    IPC_DEST_DEFAULT = "on"

    # Borrowed from the CRL suite, not copied: they need only XDCRCRLBase
    # state plus what _setup_xdcr_client sets. The reference conversion
    # helpers both classes use are borrowed in XDCRIPCBase.
    _setup_xdcr_client = XDCRCRLRemoteTests._setup_xdcr_client
    _provision_xdcr_client_user = (
        XDCRCRLRemoteTests._provision_xdcr_client_user)
    _remote_ref_payload = XDCRCRLRemoteTests._remote_ref_payload
    _post_remote_cluster_raw = XDCRCRLRemoteTests._post_remote_cluster_raw
    # A static method there. Read through the class it comes back as a plain
    # function, which would bind to the instance here.
    _response_text = staticmethod(XDCRCRLRemoteTests._response_text)

    # Borrowed from the target-awareness suite for REF-10, with the
    # constants they read; setUp sets the state. Here, not in XDCRIPCBase,
    # because only REF-10 uses them. The settings are
    # ordinary internal ones, not dev-only (goxdcr totoro
    # metadata/internal_settings.go:284-285 and :669-670, no build tag), so
    # a release build takes them.
    HB_MIN_INTERVAL = TargetAwarenessXDCR.HB_MIN_INTERVAL
    HB_MAX_INTERVAL_FACTOR = TargetAwarenessXDCR.HB_MAX_INTERVAL_FACTOR
    DEFAULT_HB_MIN_INTERVAL = TargetAwarenessXDCR.DEFAULT_HB_MIN_INTERVAL
    DEFAULT_HB_MAX_INTERVAL_FACTOR = (
        TargetAwarenessXDCR.DEFAULT_HB_MAX_INTERVAL_FACTOR)
    DEFAULT_HB_MAX_INTERVAL = TargetAwarenessXDCR.DEFAULT_HB_MAX_INTERVAL
    SETTINGS_POST_ATTEMPTS = TargetAwarenessXDCR.SETTINGS_POST_ATTEMPTS
    speed_up_heartbeats = TargetAwarenessXDCR.speed_up_heartbeats
    set_internal_xdcr_settings = TargetAwarenessXDCR.set_internal_xdcr_settings
    restore_heartbeat_cadence = TargetAwarenessXDCR.restore_heartbeat_cadence
    hb_timeout = TargetAwarenessXDCR.hb_timeout
    get_cluster_uuid = TargetAwarenessXDCR.get_cluster_uuid
    get_incoming_entry = TargetAwarenessXDCR.get_incoming_entry
    wait_for_source_cluster_nodes = (
        TargetAwarenessXDCR.wait_for_source_cluster_nodes)

    def setUp(self):
        # The state the heartbeat borrows read, set before anything can
        # fail: tearDown restores the cadence of every cluster listed.
        self.hb_tuned_clusters = []
        self.hb_max_interval = self.DEFAULT_HB_MAX_INTERVAL
        super(XDCRIPCRemoteTests, self).setUp()
        try:
            self._setup_xdcr_client()
        except Exception:
            # The base's own failure path is already behind us, and unittest
            # skips tearDown when setUp raises: without this the setting it
            # pinned and the encrypted fleet outlive this test.
            self.tearDown()
            raise

    def tearDown(self):
        try:
            super(XDCRIPCRemoteTests, self).tearDown()
        finally:
            # Last, as in TargetAwarenessXDCR: the goxdcr restart the write
            # causes cannot race the cleanup's REST calls. It logs a failure
            # and never raises.
            self.restore_heartbeat_cadence()

    def _listed_references(self, rest=None):
        """The references `rest`'s cluster (C1 by default) lists, deleted
        ones left out, as active_remote_refs gives them. Fails when the GET
        does not succeed: RestConnection.get_remote_clusters reads that as
        no reference at all, which would make every "C1 lists none" check
        here vacuous. An entry carries certificates: never log one."""
        rest = rest or self.src_rest
        status, content, response = rest._http_request(
            rest.baseUrl + "pools/default/remoteClusters/", "GET")
        code = response.get("status") if isinstance(response, dict) else None
        self.assertTrue(
            status, "GET pools/default/remoteClusters on {0} failed (HTTP "
                    "{1}): {2}".format(rest.ip, code, self._loggable_error(
                        self._response_text(content))))
        refs = self.crl.parse_content(content)
        if not isinstance(refs, list):
            self.fail("GET pools/default/remoteClusters on {0} answered no "
                      "list: {1}".format(rest.ip, self._loggable_error(
                          self._response_text(content))))
        return [ref for ref in refs if not ref.get("deleted")]

    def _reference_names(self, rest=None):
        """The references `rest`'s cluster (C1 by default) lists, by name
        only: an entry carries certificates, which stay out of the log.
        Fails when the list cannot be read (see _listed_references)."""
        return sorted(ref.get("name")
                      for ref in self._listed_references(rest))

    @staticmethod
    def _replication_ids(rest):
        """Ids of the replications `rest`'s cluster lists, ignoring their
        status."""
        return sorted(task["id"] for task in rest.get_replications())

    def _loggable_reference(self, body):
        """An accepted reference POST answers with the reference record,
        the certificate PEMs included: the record without them."""
        record = self.crl.parse_content(body)
        if not isinstance(record, dict):
            return "<record withheld>"
        return {key: value for key, value in record.items()
                if "certificate" not in key.lower()
                and "key" not in key.lower()
                and "password" not in key.lower()}

    def _remove_reference_if_listed(self, rest, name, replications=False):
        """Cleanup for a reference a test may have left behind. With
        replications=True every replication on `rest`'s cluster is removed
        first: goxdcr refuses to delete a reference a replication uses
        (goxdcr totoro replication_manager/adminport.go:570). A failure
        here is logged: raised from a `finally`, it would replace the
        test's own failure."""
        try:
            if name in self._reference_names(rest):
                if replications:
                    self.remove_replications(rest)
                rest.remove_remote_cluster(name)
        except Exception as error:
            self.log.warning("could not remove reference {0} via {1}: "
                             "{2}".format(name, rest.ip, error))

    @staticmethod
    def _pem_pair(cert_path, key_path):
        """The PEM texts of a certificate and its key, read from their
        files."""
        with open(cert_path) as cert_file, open(key_path) as key_file:
            return cert_file.read(), key_file.read()

    def _xdcr_client_pems(self):
        """The xdcrclient leaf setUp made, and its key, as PEM: a clean
        client certificate, mapped to a user and carrying no internal
        SAN."""
        return (self.crl.cert_to_pem(self.xdcr_client_cert),
                self.crl.key_to_pem(self.xdcr_client_key))

    def _post_reference(self, measurement, payload, what):
        """POST `payload` raw as a new reference on C1, and log the outcome
        on an `IPC-FACT <measurement>:` line that names it `what`. Returns
        (accepted, raw body, body for the log). Only the last goes into a
        fact or a message: the payload carries a private key, which a body
        can echo.

        goxdcr refuses a second reference to a cluster it already
        references (the CRL suite's F12), so with one listed the POST would
        fail whatever the payload does: C1 must list none."""
        names = self._reference_names()
        self.assertEqual(
            [], names, "C1 already lists references {0}: {1} would be "
                       "refused as a duplicate".format(names, what))
        status, content, _ = self._post_remote_cluster_raw(payload)
        raw = self._response_text(content)
        body = (self._loggable_reference(raw) if status
                else self._loggable_error(raw))
        self._fact(measurement, "{0}: {1}={2} clientCertAuth={3} status={4} "
                                "body={5}".format(
                                    what, self.IPC_SETTING,
                                    self.ipc_get(self.dest_cluster),
                                    self.client_cert_state(self.dest_cluster),
                                    status, body))
        return status, raw, body

    def _assert_reference_refused(self, measurement, payload, what,
                                  text=None):
        """`what`, POSTed raw as a new reference on C1, creates none: the
        POST is refused, its body says `text` when one is given, and C1
        still lists no reference. A reference created after all is removed.
        The caller names the control that shows the refusal is the one it
        claims."""
        name = payload["name"]
        try:
            accepted, raw, body = self._post_reference(measurement, payload,
                                                       what)
            self.assertFalse(accepted, "{0} created reference {1}: "
                                       "{2}".format(what, name, body))
            if text is not None:
                # Any refusal would pass the line above: a malformed
                # payload, a trust bundle the target does not match, TLS, a
                # dead target. assertTrue, not assertIn: assertIn puts the
                # raw body in front of the message when it fails.
                self.assertTrue(
                    text in raw, "{0} was refused, but not with {1!r}: "
                                 "{2}".format(what, text, body))
            names = self._reference_names()
            self.assertEqual([], names, "C1 lists references {0} after the "
                                        "refusal".format(names))
        finally:
            self._remove_reference_if_listed(self.src_rest, name)

    def _assert_reference_accepted(self, measurement, payload, what):
        """`what`, POSTed raw as a new reference on C1, creates it and C1
        lists it; it is removed again, and C1 lists it no more. The control
        for a refusal: the same raw POST, payload shape and target,
        accepted."""
        name = payload["name"]
        try:
            accepted, _, body = self._post_reference(measurement, payload,
                                                     what)
            self.assertTrue(
                accepted, "{0} created no reference, so the refusal it is "
                          "the control for may not be the one claimed: "
                          "{1}".format(what, body))
            self.assertIn(name, self._reference_names(),
                          "C1 does not list reference {0} after its create "
                          "was accepted".format(name))
        finally:
            self._remove_reference_if_listed(self.src_rest, name)
        self.assertNotIn(name, self._reference_names(),
                         "C1 still lists reference {0} after removing "
                         "it".format(name))

    def _assert_no_data_through_internal_san(self, measurement, payload,
                                             what):
        """BL-4, the setting off on C2: `what`, an internal-SAN client
        certificate POSTed raw as a new reference, creates it, C1 lists it
        and a replication of every bucket through it is created; but no
        document of a batch reaches C2 within RECORDED_BATCH_WAIT s per
        bucket (C2's count is the one read before the replications), and
        every C2 node's memcached logged, since the replications were
        created, that it refused @internal the bucket
        (MEMCACHED_INTERNAL_NO_BUCKET), the positive signal that the batch
        is missing for that reason on every node that holds vbuckets. The
        caller removes the reference and the replications."""
        name = payload["name"]
        accepted, _, body = self._post_reference(measurement, payload, what)
        self.assertTrue(accepted, "{0} created no reference with {1} off: "
                                  "{2}".format(what, self.IPC_SETTING, body))
        self.assertIn(name, self._reference_names(),
                      "C1 does not list reference {0} after its create was "
                      "accepted".format(name))
        target_before = {bucket.name: self._wait_for_items(
                             bucket.name, 0, cluster=self.dest_cluster)
                         for bucket in self.dest_cluster.get_buckets()}
        since = self._nodes_now(self.dest_cluster)
        for bucket in self.src_cluster.get_buckets():
            # None when its retries ran out on a body that was not JSON.
            self.assertTrue(
                self.src_rest.start_replication(
                    REPLICATION_TYPE.CONTINUOUS, bucket.name, name,
                    toBucket=bucket.name),
                "creating the replication of {0} through {1} returned no "
                "id".format(bucket.name, name))
        arrived, counts = self._batch_to_target("ipc-san-")
        refusals = {node.ip: goxdcr_log_count(
                        node, MEMCACHED_INTERNAL_NO_BUCKET,
                        since=since[node.ip], log_name="memcached.log")
                    for node in self.dest_cluster.get_nodes()}
        self._fact(measurement, "{0}: batch reached C2 within {1}s per "
                                "bucket: {2}; (C1, C2) items per bucket: {3}; "
                                "C2 items per bucket before: {4}; memcached "
                                "refusing @internal the bucket, lines per C2 "
                                "node since the replications: {5}".format(
                                    what, RECORDED_BATCH_WAIT, arrived,
                                    counts, target_before, refusals))
        self.assertFalse(arrived, "{0}: the batch reached C2 through a "
                                  "reference on it: {1}".format(what, counts))
        moved = {name: (target_before.get(name), pair[1])
                 for name, pair in counts.items()
                 if pair[1] != target_before.get(name)}
        self.assertFalse(moved, "{0}: C2's item count changed during the "
                                "batch, so documents went through the "
                                "reference: (before, after) per bucket: "
                                "{1}".format(what, moved))
        self.assertTrue(all(refusals.values()),
                        "{0}: not every C2 node's memcached logged refusing "
                        "@internal the bucket since the replications were "
                        "created, so the missing batch is not shown to be "
                        "that refusal on every node: {1}".format(what,
                                                                 refusals))

    def _reference_fields(self, name, fields, rest=None):
        """{field: value} for `fields` of reference `name` as `rest`'s
        cluster (C1 by default) lists it; None when it lists no such
        reference. The record also carries certificates, which stay out of
        the log. Fails when the list cannot be read (see
        _listed_references)."""
        for ref in self._listed_references(rest):
            if ref.get("name") == name:
                return {field: ref.get(field) for field in fields}
        return None

    def _batch_to_target(self, key_prefix, num_items=100,
                         timeout=RECORDED_BATCH_WAIT):
        """Write `num_items` new documents to every source bucket, then
        wait for C2 to hold as many items as the source, up to `timeout` s
        for each bucket in turn. Returns (arrived, {bucket: (source count,
        C2's count then)}): arrived when every bucket of C2 holds at least
        its source's count.

        Its premise: C2's buckets are written only through the replication
        from C1, so "C2 reached the source's count" means the batch
        arrived. A bidirectional row, or writes on C2's side, would make
        that meaningless.

        For a replication the framework does not track, made through a raw
        reference (assert_replicates_new_data walks only the framework's
        own), and for a test to which a batch that does not arrive is the
        expected outcome (BL-4): it never fails because C2 lacks the batch,
        only when a count cannot be read at all, which leaves the outcome
        unknown. The caller asserts on what it returns."""
        before = self._source_item_counts()
        self.load_second_batch(key_prefix, num_items=num_items)
        self._wait_for_batch(before, num_items)
        counts = {name: (count + num_items, self._wait_for_items(
                      name, count + num_items, cluster=self.dest_cluster,
                      timeout=timeout, required=False))
                  for name, count in before.items()}
        self.assertNotIn(
            STAT_UNAVAILABLE, [count for pair in counts.values()
                               for count in pair],
            "batch {0}: an item count could not be read, so whether it "
            "arrived is not recorded: {1}".format(key_prefix, counts))
        return (all(target >= source for source, target in counts.values()),
                counts)

    def _heartbeat_source_nodes(self, cluster):
        """The source nodes goxdcr names in `cluster`'s heartbeats: each
        active data node (get_active_kv_nodes) as `<host>:<its httpsMgmt
        port>`. At clusterEncryptionLevel all, which setUp asserts, goxdcr
        advertises that port, not the one pools/default's `hostname` holds
        (goxdcr totoro service_impl/xdcr_comp_topology_service.go:336 and
        :407), so get_active_kv_nodes alone never matches."""
        tls_ports = {
            node["hostname"]: node["ports"]["httpsMgmt"]
            for node in self.get_live_rest(cluster).get_pools_default()[
                "nodes"]}
        # SourceClusterNodes holds `<host>:<the node's ports.httpsMgmt>`
        # (18091) at clusterEncryptionLevel all (8.5.0-1510).
        return sorted("{0}:{1}".format(hostname.rsplit(":", 1)[0],
                                       tls_ports[hostname])
                      for hostname in self.get_active_kv_nodes(cluster))

    def _tune_heartbeats(self, cluster):
        """speed_up_heartbeats on `cluster`, listed for tearDown's restore
        BEFORE the POST: the borrowed method lists it only once the POST
        read back cleanly, so a POST that applied but failed its read-back
        would be left on the 10 s cadence. Restoring a cluster that was
        never tuned writes the shipped values: harmless."""
        if cluster not in self.hb_tuned_clusters:
            self.hb_tuned_clusters.append(cluster)
        self.speed_up_heartbeats(cluster)

    def _sped_up(self, entry):
        """True when the cached heartbeat `entry` was last refreshed by a
        heartbeat sent under the sped-up cadence: its TTL (heartbeat_ttl)
        is HB_EXPIRY_FACTOR x hb_max_interval, not the 600 s of the
        shipped one. The source's nodes and replications are the same in
        both, so nothing else tells an entry from before the speed-up."""
        ttl = heartbeat_ttl(entry)
        return (ttl is not None
                and abs(ttl - HB_EXPIRY_FACTOR * self.hb_max_interval) <= 1)

    def _wait_for_sped_up_heartbeat(self, dest_rest, src_uuid):
        """Wait, up to hb_timeout(), until `dest_rest`'s node caches a
        heartbeat from `src_uuid` that is _sped_up."""
        deadline = time.time() + self.hb_timeout()
        while True:
            entry = self.get_incoming_entry(dest_rest, src_uuid)
            if self._sped_up(entry):
                return
            if time.time() >= deadline:
                self.fail("{0} caches C1's heartbeat for {1} s (None: no "
                          "entry, or no times in it), not the sped-up {2} s, "
                          "after {3} s: no heartbeat sent since the speed-up "
                          "refreshed it".format(
                              dest_rest.ip, heartbeat_ttl(entry),
                              HB_EXPIRY_FACTOR * self.hb_max_interval,
                              self.hb_timeout()))
            self.wait_interval(5, "waiting for a heartbeat sent under the "
                                  "sped-up cadence on {0}".format(
                                      dest_rest.ip))

    def _sweep(self, node, endpoints, cert_path, key_path, auth=None,
               bodies=None):
        """{"<method> <path>": response} for each (method, path). `bodies`
        maps a (method, path) to the form it sends instead of nothing."""
        bodies = bodies or {}
        return {"{0} {1}".format(method, path): self.sweep_request(
                    node, cert_path, key_path, method, path, auth=auth,
                    data=bodies.get((method, path)))
                for method, path in endpoints}

    def _assert_responses(self, responses, settled, measurement, condition):
        """Log every status as an `IPC-FACT <measurement>:` line, then assert
        each response satisfies `settled`. Only statuses: a body that got
        through can carry certificates."""
        statuses = {label: response.status_code
                    for label, response in responses.items()}
        self._fact(measurement, "{0}: {1}".format(condition, statuses))
        wrong = sorted(label for label, response in responses.items()
                       if not settled(response))
        self.assertFalse(wrong, "{0}: not {1}: {2}; status per request: "
                                "{3}".format(condition, settled.__name__,
                                             wrong, statuses))

    def _assert_403s_name_xdcr_permission(self, responses, measurement):
        """Every 403 in `responses` names an XDCR permission, so the server
        matched the route to its permission and the path is real. A 401
        shows nothing of the kind (see `served`)."""
        unnamed = sorted(label for label, response in responses.items()
                         if response.status_code == 403
                         and "xdcr" not in response.text)
        for label in unnamed:
            self._fact(measurement, "403 naming no XDCR permission, {0}: "
                                    "{1}".format(label, self._loggable_error(
                                        responses[label].text)))
        self.assertFalse(unnamed, "403 bodies naming no XDCR permission: "
                                  "{0}".format(unnamed))

    def _assert_reference_lifecycle(self, key_prefix, edit):
        """REF-1 and REF-2 from a full-encryption replication already in
        place: data moves; `edit` changes the reference in place to the
        settings it already has, and data still moves; then the replication
        and the reference delete, and C1 lists no reference."""
        self.assert_replicates_new_data(key_prefix)
        edit()
        self.assert_replicates_new_data(key_prefix + "2-")
        self.remove_replications(self.src_rest)
        self.src_rest.remove_remote_cluster(self.remote_ref_name)
        names = self._reference_names()
        self.assertEqual(
            [], names, "C1 still lists references {0} after deleting "
                       "{1}".format(names, self.remote_ref_name))

    def test_client_cert_reference_lifecycle(self):
        """REF-2 (BL-2 with ipc_dest=off): a full-encryption reference
        authenticated by a user-mapped client certificate replicates, takes
        an edit to the same certificate, replicates again and deletes, with
        the target at hybrid or mandatory."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        self._setup_full_encryption_replication()
        cert_pem, key_pem = self._xdcr_client_pems()
        self._assert_reference_lifecycle(
            "ipc-ref-cert-",
            lambda: self._convert_reference_to_full_encryption(
                cert_pem, key_pem))

    def test_userpass_reference_lifecycle(self):
        """REF-1 (BL-2 with ipc_dest=off): the same lifecycle for a
        full-encryption reference authenticated by the target's username and
        password, with no client certificate."""
        self.require_hybrid(
            self.dest_cluster,
            "this reference presents no client certificate, so only a "
            "hybrid target completes its TLS handshake.")
        self.assert_ipc_matches_setting(self.dest_cluster)
        self._setup_full_encryption_replication(client_cert=False)
        self._assert_reference_lifecycle(
            "ipc-ref-userpass-", self._convert_reference_to_full_encryption)

    def test_forged_internal_cert_reference_rejected(self):
        """REF-3: no reference can be created with a forged certificate --
        the internal SAN under a CN mapped to no user, signed by the target's
        own CA -- while the target enforces the setting: the target refuses
        it as unauthorized and nothing persists on C1.

        Then the setting is turned off on the target and the same payload
        must create the reference (HTTP 200 on 8.5.0-1510), so the refusal
        was the setting's, not a malformed payload, a wrong trust bundle or
        an unreachable target. That half is the plan's BL-4 for an unmapped
        CN with the setting off: reference creation only, not a replication
        over it. tearDown restores the setting."""
        self.assertTrue(
            self.ipc_get(self.dest_cluster),
            "{0} is off on {1}; this test turns it off itself. Run it with "
            "ipc_dest=on, this class's default.".format(
                self.IPC_SETTING, self.dest_cluster.get_name()))
        self.assert_ipc_enforced(self.dest_cluster)
        payload = self._remote_ref_payload(
            *self._pem_pair(*self.forge_internal_cert(self.dest_cluster)),
            name="ipc-forged")
        self._assert_reference_refused("REF-3", payload,
                                       "the forged certificate",
                                       text=REF_UNAUTHORIZED)
        # The control, in the same row: the refusal above was the
        # setting's.
        self.ipc_set(self.dest_cluster, False)
        self.wait_for_ipc_enforcement(self.dest_cluster, False)
        self._assert_reference_accepted(
            "REF-3", payload, "the forged certificate with {0} off".format(
                self.IPC_SETTING))

    # ---- reference breadth --------------------------------------------------

    def test_internal_san_reference(self):
        """BL-4 and REF-6: a reference whose client certificate carries the
        internal SAN, signed by the target's own CA, under a CN mapped to
        the xdcrclient user (cn_mapped=true) or to no user (false).

        With the setting on the target (REF-6; the unmapped CN is P0's
        REF-3) it is refused as unauthorized by the target: the internal
        identity takes precedence over the prefix mapping.

        With it off (BL-4) ns_server serves the certificate as @internal:
        the reference is created, and a replication through it. But the
        target's memcached also takes the certificate as @internal, before
        any CN mapping, and refuses it the bucket (`select_bucket failed -
        No access`), so no document arrives: on 8.5.0-1510 the exposure the
        setting closes is the REST half only, for either CN. That refusal,
        in every C2 node's memcached.log since the replications were
        created, is the positive signal beside C2's item count, which the
        batch leaves unchanged.

        The control, in the same row: the xdcrclient leaf, CN mapped and no
        internal SAN, creates a reference through the same raw POST, so a
        refusal above is the internal SAN's, not the payload's or the
        mapping's.

        No test follows this one to turn the target's setting on under a
        running replication over such a reference (the test plan's REF-7):
        with the setting off no data flows on that certificate, so there is
        no running replication for the target to break."""
        cn_mapped = self._input.param("cn_mapped", None)
        if cn_mapped not in (True, False):
            self.fail("cn_mapped: expected true or false, got "
                      "{0!r}".format(cn_mapped))
        self.assert_ipc_matches_setting(self.dest_cluster)
        enabled = self.ipc_get(self.dest_cluster)
        case = "REF-6" if cn_mapped and enabled else "BL-4"
        cn = XDCR_CLIENT_CN if cn_mapped else None
        what = "internal SAN under CN {0}".format(
            cn or "mapped to no user")
        name = "ipc-internal-san"
        payload = self._remote_ref_payload(
            *self._pem_pair(*self.forge_internal_cert(self.dest_cluster,
                                                      cn=cn)),
            name=name)
        if enabled:
            self._assert_reference_refused(case, payload, what,
                                           text=REF_UNAUTHORIZED)
        else:
            try:
                self._assert_no_data_through_internal_san(case, payload,
                                                          what)
            finally:
                self._remove_reference_if_listed(self.src_rest, name,
                                                 replications=True)
        self._assert_reference_accepted(
            case, self._remote_ref_payload(*self._xdcr_client_pems(),
                                           name="ipc-xdcrclient"),
            "control: the xdcrclient leaf, CN {0}, no internal "
            "SAN".format(XDCR_CLIENT_CN))

    def test_shared_ca_cluster_boundary(self):
        """REF-4 and CRT-3: C2 trusts C1's CA too, and C1's genuine internal
        certificate, presented to C2, names nobody there: the TLS handshake
        passes (so C2 does trust it), /pools/default is 401, /whoami is
        anonymous, and GET /pools/default/remoteClusters is a 403 naming an
        XDCR permission, which the same certificate with C2's administrator
        credentials is served. A reference using it as its client
        certificate is refused as unauthorized by the target, and one with
        the clean xdcrclient credentials then replicates: the control that
        a reference can be created at all.

        The extra CA and its inbox/CA file are removed by tearDown's
        _restore_joinable_state (every trusted CA not in use is deleted and
        inbox/CA wiped on every node), on the failure path too."""
        self.assertTrue(
            self.ipc_get(self.dest_cluster),
            "{0} is off on {1}. Run this test with ipc_dest=on, this class's "
            "default.".format(self.IPC_SETTING, self.dest_cluster.get_name()))
        self.assert_ipc_matches_setting(self.dest_cluster)
        ca1_cert, _ = self.ca_for(self.src_cluster)
        self._trust_ca(self.dest_cluster, ca1_cert, filename=SHARED_CA_FILE)
        source, target = self.src_master, self.dest_master
        cert_path, key_path = self.internal_cert_paths(source)
        self.assert_no_identity_from_cert(cert_path, key_path, server=target)

        path = "/pools/default/remoteClusters"
        label = "GET {0}".format(path)
        alone = {label: self.sweep_request(target, cert_path, key_path, "GET",
                                           path)}
        self._assert_responses(alone, forbidden, "REF-4", self._setting_label(
            "{0}'s internal certificate alone".format(source.ip)))
        self._assert_403s_name_xdcr_permission(alone, "REF-4")
        self._assert_responses(
            {label: self.sweep_request(
                target, cert_path, key_path, "GET", path,
                auth=(target.rest_username, target.rest_password))},
            served, "REF-4", self._setting_label(
                "{0}'s internal certificate with administrator "
                "credentials".format(source.ip)))

        # This refusal says REF_UNAUTHORIZED, as REF-3's forged certificate's
        # does, at hybrid and at mandatory (8.5.0-1510).
        self._assert_reference_refused(
            "REF-4", self._remote_ref_payload(
                *self._pem_pair(cert_path, key_path), name="ipc-shared-ca"),
            "{0}'s internal certificate as the client certificate".format(
                source.ip), text=REF_UNAUTHORIZED)
        self._setup_full_encryption_replication()
        self.assert_replicates_new_data("ipc-ref4-")

    def test_username_and_cert_reference_refused(self):
        """REF-8: goxdcr refuses a full-encryption reference that carries a
        username and password and a client certificate both, so adding
        credentials to a certificate the setting stops is no remediation
        for XDCR. The control: the same payload without the username and
        password creates the reference, so the refusal is the combination's,
        not the payload's."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        payload = self._remote_ref_payload(*self._xdcr_client_pems(),
                                           name="ipc-user-and-cert")
        # REF_USER_AND_CERT is the refusal's whole text (8.5.0-1510).
        self._assert_reference_refused(
            "REF-8", dict(payload, username=self.dest_master.rest_username,
                          password=self.dest_master.rest_password),
            "the xdcrclient leaf with C2's username and password",
            text=REF_USER_AND_CERT)
        self._assert_reference_accepted(
            "REF-8", payload, "control: the same without the username and "
                              "password")

    def test_half_encryption_reference(self):
        """REF-5: a half-encryption reference (the target's username and
        password, SCRAM-SHA, no certificate) replicates with the setting on
        the target. Its unencrypted half is every P0 XDCRIPCLocalTests row
        with C2's setting on, over the fixture's plain reference."""
        self.require_hybrid(
            self.dest_cluster,
            "this reference presents no client certificate, so a mandatory "
            "target may refuse its TLS connections.")
        self.assert_ipc_matches_setting(self.dest_cluster)
        self.load_and_setup_xdcr()
        self.remote_ref_name = self._discover_remote_ref_name()
        self._convert_reference_to_full_encryption(encryption_type="half")
        # An edit that changed nothing would leave the plain reference, and
        # the data check below would pass for it.
        # goxdcr takes the edit to half with the target's generated CAs as
        # `certificate`, and the listed reference then reads secureType half
        # (8.5.0-1510).
        fields = self._reference_fields(self.remote_ref_name,
                                        (REF_SECURE_TYPE,))
        self.assertEqual({REF_SECURE_TYPE: "half"}, fields,
                         "reference {0} after the edit to half "
                         "encryption".format(self.remote_ref_name))
        self.restart_pipeline(self.src_cluster)
        self.assert_replicates_new_data("ipc-half-")

    def test_rebalance_with_cert_reference(self):
        """REF-9: TOP-1 (test_rebalance_with_ipc's body) with C1's reference
        to C2 a full-encryption one authenticated by the xdcrclient
        certificate: `on_cluster`, C2 in its rows, is rebalanced
        (`rebalance_kind` in or out) while new data is written. Besides
        TOP-1's checks on C2, new C1 documents reach C2 through that
        reference, which they cannot unless C1 took up C2's new node list.
        P0's test_rebalance_with_ipc rows on C2 cover the username and
        password reference.

        On the in row the reference trusts the spare's own generated CA
        too, from before the join (_trust_spare_in_reference): ns_server
        keeps a joining node's own node certificate when the node carries a
        custom certificate (8.5.0-1510, the spare's debug.log at the join:
        `Not using autogenerated certs because this node uses custom
        certs`; going by the load time, provision_spare's internal client
        certificate, the one custom certificate it carries), so
        C2's generated CAs as they were at conversion do not verify the
        spare, and C1 then logged `x509: certificate signed by unknown
        authority` dialling it until the data check failed. The reference
        is not edited after the join, so C1 still has to take up C2's new
        node list by itself."""
        self.rebalance_and_assert_ipc_holds(
            self._setup_full_encryption_replication, "ipc-ref9-",
            measurement="REF-9", provisioned=self._trust_spare_in_reference)

    def _trust_spare_in_reference(self, spare):
        """Convert C1's reference to C2 again, as
        _setup_full_encryption_replication did, with the spare's own
        generated CA added to its trusted certificate, and settle it the
        same way (pipeline restarted, replication moving)."""
        self._convert_reference_to_full_encryption(
            *self._xdcr_client_pems(),
            extra_trust="".join(self._generated_ca_pems(
                RestConnection(spare))))
        self.restart_pipeline(self.src_cluster)
        self.assert_replication_moving()

    def test_incoming_replications_on_every_target_node(self):
        """REF-10: with a reference whose user, xdcrclient, holds only the
        inbound role replication_target[*], C1's heartbeats reach C2, and
        every C2 node lists C1 with both its data nodes and C1's
        replication under /xdcr/sourceClusters (the receiving node proxies
        the heartbeat to its peers).

        The heartbeat cadence is shortened on C1 (restored last in
        tearDown), which restarts goxdcr on every C1 node; nothing here
        reads goxdcr.log, so no failure-marker scan spans that restart.

        A target caches a heartbeat for HB_EXPIRY_FACTOR x the maximum
        interval, 600 s at the shipped cadence, and one cached before the
        speed-up holds the same nodes and replications: each node's match
        must be on an entry a heartbeat sent since refreshed (_sped_up)."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        self._setup_full_encryption_replication()
        replications = self._replication_ids(self.src_rest)
        self.assertTrue(replications, "C1 lists no replication")
        # C1's orchestrator sends the heartbeats.
        self._tune_heartbeats(self.src_cluster)
        src_uuid = self.get_cluster_uuid(self.src_cluster)
        for node in self.dest_cluster.get_nodes():
            rest = RestConnection(node)
            self._wait_for_sped_up_heartbeat(rest, src_uuid)
            matched, entry, expected = self.wait_for_source_cluster_nodes(
                rest, src_uuid,
                lambda: self._heartbeat_source_nodes(self.src_cluster))
            advertised = specs = None
            if entry:
                advertised = sorted(entry.get("SourceClusterNodes") or [])
                specs = sorted(spec.get("id") for spec
                               in entry.get("SourceClusterReplSpecs") or [])
            self._fact("REF-10", "{0}: source nodes {1}, expected {2}; "
                                 "replications {3}; cached for {4}s".format(
                                     node.ip, advertised, expected, specs,
                                     heartbeat_ttl(entry)))
            self.assertTrue(
                matched, "{0} lists C1's source nodes as {1} within {2}s, "
                         "expected {3}".format(node.ip, advertised,
                                               self.hb_timeout(), expected))
            self.assertTrue(
                self._sped_up(entry),
                "{0}'s matched heartbeat is cached for {1}s, not the "
                "sped-up {2}s: it may predate the speed-up".format(
                    node.ip, heartbeat_ttl(entry),
                    HB_EXPIRY_FACTOR * self.hb_max_interval))
            # A heartbeat spec's `id` is the replication's task id
            # (8.5.0-1510).
            self.assertEqual(
                replications, specs, "{0} lists C1's replications as {1}, "
                                     "C1 lists {2}".format(
                                         node.ip, specs, replications))

    def test_precheck_against_target(self):
        """REF-11: a full-encryption connection pre-check from C1 against
        C2 with the setting on the target, for each credential a reference
        uses (ref_auth): C2's administrator username and password with no
        client certificate (the reference REF-1 makes), or the xdcrclient
        certificate. Every C2 node entry, under every C1 node, reads
        PRECHECK_CONNECTION_OK. A plain pre-check is P2P-7's."""
        ref_auth = self._input.param("ref_auth", None)
        if ref_auth not in REF_AUTHS:
            self.fail("ref_auth: expected one of {0}, got {1!r}".format(
                REF_AUTHS, ref_auth))
        if ref_auth == "userpass":
            self.require_hybrid(
                self.dest_cluster,
                "this pre-check presents no client certificate, so only a "
                "hybrid target completes its TLS handshake.")
        self.assert_ipc_matches_setting(self.dest_cluster)
        target = self.dest_master
        params = dict(remoteIp=target.ip, remotePort=target.port,
                      username=target.rest_username,
                      password=target.rest_password, name="C2",
                      demandEncryption=1,
                      certificate=self._target_trust_certificate(),
                      encryptionType="full")
        if ref_auth == "cert":
            # The REST helper drops the username and password when a client
            # certificate is given.
            cert_pem, key_pem = self._xdcr_client_pems()
            params.update(clientCertificate=self._pem_str(cert_pem),
                          clientKey=self._pem_str(key_pem))
        # For ref_auth=userpass goxdcr's pre-check takes a username and
        # password with full encryption and no client certificate, at
        # hybrid (8.5.0-1510).
        sources = self.src_cluster.get_nodes()
        targets = self.dest_cluster.get_nodes()

        def every_target_entry_clean(payload):
            return all(precheck_reached_targets(payload["result"], source,
                                                targets)
                       for source in sources)

        payload = self.run_connection_precheck(
            self.src_rest, every_target_entry_clean, **params)
        self._fact("REF-11", "{0}: {1}".format(ref_auth,
                                               payload.get("result")))

    # ---- XDCR endpoints as an attack surface --------------------------------

    def _setting_label(self, what):
        return "{0}={1}, {2}".format(
            self.IPC_SETTING, self.ipc_get(self.dest_cluster), what)

    def _whoami_fact(self, measurement, node, cert_path, key_path):
        """Log who `node` takes the certificate alone for. Not
        whoami_via_mtls: it raises on a non-2xx, and this line only
        records."""
        response = self.mtls_request(cert_path, key_path, path="/whoami",
                                     server=node)
        self._fact(measurement, self._setting_label(
            "GET /whoami, certificate alone: status={0} body={1}".format(
                response.status_code, response.text[:300])))

    def test_xdcr_endpoint_sweep_cert_only(self):
        """SEC-1 and BL-3: XDCR's REST endpoints on C2 against the forged
        certificate (internal SAN, C2's own CA, CN mapped to no user) with
        no credentials. With the setting on the certificate names nobody,
        every endpoint refuses it (401, or 403 for the anonymous caller it
        becomes) and C2's references and replications are untouched. With
        it off the read-only endpoints answer, and the certificate alone
        creates a reference on C2 and deletes it: the exposure the setting
        closes.

        Run with rdirection=bidirection: the DELETEs name C2's own reference
        and replication."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        self.load_and_setup_xdcr()
        refs_before = self._reference_names(self.dest_rest)
        repls_before = self._replication_ids(self.dest_rest)
        self.assertTrue(
            refs_before and repls_before,
            "C2 lists references {0} and replications {1}; the DELETEs need "
            "one of each. Run with rdirection=bidirection.".format(
                refs_before, repls_before))
        node = self.dest_master
        cert_path, key_path = self.forge_internal_cert(self.dest_cluster)
        read_only = xdcr_endpoints(changes_state=False)
        self._whoami_fact("SEC-1", node, cert_path, key_path)
        self.assert_no_identity_from_cert(cert_path, key_path, server=node)

        # Every read-only endpoint must refuse the certificate before any
        # state-changing request is sent: were enforcement off, the DELETEs
        # below would really delete the fixture's replication and reference.
        alone = self._sweep(node, read_only, cert_path, key_path)
        self._assert_responses(alone, refused, "SEC-1",
                               self._setting_label("certificate alone"))
        self._assert_403s_name_xdcr_permission(alone, "SEC-1")
        # The paths exist, for the read-only endpoints and the inert
        # state-changing ones: ns_server answers 401 to any /xdcr/ path
        # without credentials, so the refusals cannot show it.
        self._assert_responses(
            self._sweep(node, read_only + list(INERT_WITH_EMPTY_BODY),
                        cert_path, key_path,
                        auth=(node.rest_username, node.rest_password)),
            served, "SEC-1",
            self._setting_label("certificate with administrator credentials"))

        names = {"<repl_id>": repls_before[0], "<ref_name>": refs_before[0]}
        changing = []
        for method, path in xdcr_endpoints(changes_state=True):
            for placeholder, value in names.items():
                # A replication id holds slashes.
                path = path.replace(placeholder,
                                    urllib.parse.quote(value, safe=""))
            changing.append((method, path))
        # goxdcr validates fromBucket before it authenticates, so an empty
        # body gets 400 from anybody. Named alone, with no target, the
        # request reaches the permission check and could still create
        # nothing.
        bucket = self.dest_cluster.get_buckets()[0].name
        bodies = {("POST", "/controller/createReplication"):
                  {"fromBucket": bucket}}
        alone = self._sweep(node, changing, cert_path, key_path,
                            bodies=bodies)
        self._assert_responses(
            alone, refused, "SEC-1", self._setting_label(
                "certificate alone, createReplication with only "
                "fromBucket={0}".format(bucket)))
        self._assert_403s_name_xdcr_permission(alone, "SEC-1")
        self.assertEqual(refs_before, self._reference_names(self.dest_rest),
                         "C2's references changed")
        self.assertEqual(repls_before, self._replication_ids(self.dest_rest),
                         "C2's replications changed")

        self.ipc_set(self.dest_cluster, False)
        self.wait_for_ipc_enforcement(self.dest_cluster, False)
        self._whoami_fact("SEC-1", node, cert_path, key_path)
        self._assert_responses(
            self._sweep(node, read_only, cert_path, key_path),
            served, "SEC-1", self._setting_label("certificate alone"))

        name = "ipc-evidence"
        ref_path = "/pools/default/remoteClusters"
        try:
            # C2 references itself: it already references C1, and goxdcr
            # refuses a second reference to the same cluster whatever the
            # caller's credentials. At clusterEncryptionLevel all a reference
            # to its own cluster must be full-encryption, so goxdcr reaches
            # C2 with the xdcrclient certificate setUp provisioned there. The
            # body carries that certificate's private key: never logged.
            created = self.mtls_request(
                cert_path, key_path, path=ref_path, server=node,
                method="POST", data=self._remote_ref_payload(
                    *self._xdcr_client_pems(), name=name))
            body = (self._loggable_reference(created.text) if created.ok
                    else self._loggable_error(created.text))
            self._fact("SEC-1", self._setting_label(
                "certificate alone, POST {0} {1} (C2 referencing itself, "
                "full encryption): status={2} body={3}".format(
                    ref_path, name, created.status_code, body)))
            self.assertEqual(
                200, created.status_code,
                "the forged certificate did not create reference {0} on C2 "
                "with the setting off: HTTP {1}".format(
                    name, created.status_code))
            self.assertIn(name, self._reference_names(self.dest_rest),
                          "C2 does not list reference {0} after its create "
                          "returned 200".format(name))
            deleted = self.sweep_request(
                node, cert_path, key_path, "DELETE",
                "{0}/{1}".format(ref_path, urllib.parse.quote(name, safe="")))
            self._fact("SEC-1", self._setting_label(
                "certificate alone, DELETE {0}/{1}: status={2}".format(
                    ref_path, name, deleted.status_code)))
            self.assertEqual(
                200, deleted.status_code,
                "the forged certificate did not delete reference {0} on C2 "
                "with the setting off: HTTP {1}".format(
                    name, deleted.status_code))
            self.assertNotIn(name, self._reference_names(self.dest_rest),
                             "C2 still lists reference {0} after its delete "
                             "returned 200".format(name))
        finally:
            self._remove_reference_if_listed(self.dest_rest, name)

    def test_forged_cert_p2p_and_heartbeat_rejected(self):
        """SEC-2: the forged certificate alone posts to the p2p path and to
        the source-heartbeat (c2c) path on every C2 node and is refused;
        C2's replication list stays as it was and goxdcr logs no p2p
        failure. The same posts with administrator credentials get past
        authentication, so both paths exist, and goxdcr on C2 still answers
        afterwards. Run with rdirection=bidirection, so C2 has replications.

        The payload is `{}`, not a valid p2p message or heartbeat. This
        proves the request is refused before goxdcr sees it, not what a
        valid forged message would have done with the setting off."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        self.load_and_setup_xdcr()
        replications = self._replication_ids(self.dest_rest)
        self.assertTrue(
            replications, "C2 lists no replication, so 'unchanged' would "
                          "compare two empty lists. Run with "
                          "rdirection=bidirection.")
        checkpoints = self.get_successful_checkpoint_count(self.dest_rest)
        cert_path, key_path = self.forge_internal_cert(self.dest_cluster)
        responses = {}
        for node in self.dest_cluster.get_nodes():
            for path in (P2P_PATH, C2C_PATH):
                responses["{0} POST {1}".format(node.ip, path)] = (
                    self._p2p_probe_past_tls(node, cert_path, key_path,
                                             path=path))
        self._assert_responses(
            responses, rejected_auth, "SEC-2",
            self._setting_label("certificate alone, body {}"))
        self.assertEqual(replications, self._replication_ids(self.dest_rest),
                         "C2's replications changed")
        # Logged, not compared: a stats sample that moves on its own.
        self._fact("SEC-2", "C2 successful checkpoint count before={0} "
                            "after={1}".format(
                                checkpoints,
                                self.get_successful_checkpoint_count(
                                    self.dest_rest)))
        # Before the control below: its posts reach goxdcr, so anything they
        # log is not the forged requests' doing.
        self.assert_no_p2p_failure_markers(self.dest_cluster)

        # ns_server answers an unauthenticated /xdcr/<anything> with 401, so
        # the 401s above prove nothing about a path until the administrator
        # gets past authentication on it. Below 500 too: ns_server's proxy
        # answers 5xx for a dead goxdcr (measured on 8.5.0-1510 with `{}`:
        # p2p 200, c2c 400). Every node the forged posts reached.
        self._assert_responses(
            {"{0} POST {1}".format(node.ip, path): self._p2p_probe_past_tls(
                node, cert_path, key_path,
                auth=(node.rest_username, node.rest_password), path=path)
             for node in self.dest_cluster.get_nodes()
             for path in (P2P_PATH, C2C_PATH)},
            answered, "SEC-2", self._setting_label(
                "certificate with administrator credentials, body {}"))
        self.assert_ipc_matches_setting(self.dest_cluster)

    # ---- security breadth (SEC-4 to SEC-6) ---------------------------------

    def test_identity_is_per_request_on_one_connection(self):
        """SEC-4: ns_server takes the caller's identity from each request,
        not from the TLS connection it arrives on. One requests.Session and
        the forged certificate (internal SAN, C2's own CA, CN mapped to no
        user), no credentials: GET SEC_READ_PATH on C2's master is served
        with the setting off (the certificate alone is @internal, SEC-1),
        the control that the path is real and the certificate gets through;
        the setting goes on; the same request on the same connection is
        refused with the 403 naming an XDCR permission that the anonymous
        caller gets there (not 401).

        The premise, both requests on one TLS connection, is shown, not
        assumed: the session sends through its own adapter
        (connect_counting_adapter), which counts the TCP connections it
        opens, and exactly one must have been opened after both requests.
        An answer's `Connection: close` changes nothing about a connection
        already used, so it cannot fail this; a reconnect -- after the first
        answer closed the connection, or after an idle timeout during the
        flip -- makes two, and the row fails saying so. No cookie may ride
        on the second request. Both go through sweep_request, SEC-1's
        request path. Run with ipc_dest=off; tearDown puts the setting
        back. Not sent: the case's `/xdcr/` path, answered 401, on the same
        kept-alive connection; this is its 403 path only."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        self.assertFalse(
            self.ipc_get(self.dest_cluster),
            "{0} is on on {1} at the start, so the first request cannot show "
            "the certificate served: run with ipc_dest=off".format(
                self.IPC_SETTING, self.dest_cluster.get_name()))
        node = self.dest_master
        cert_path, key_path = self.forge_internal_cert(self.dest_cluster)
        label = "GET {0}".format(SEC_READ_PATH)
        with requests.Session() as session:
            adapter, connects = connect_counting_adapter()
            session.mount("https://", adapter)
            first = self.sweep_request(node, cert_path, key_path, "GET",
                                       SEC_READ_PATH, session=session)
            # Statuses only: a served list of references holds certificates.
            self._assert_responses(
                {label: first}, served, "SEC-4", self._setting_label(
                    "certificate alone, a new connection's first request"))
            self.assertEqual(
                1, len(connects), "the first request opened {0} TCP "
                                  "connection(s) to {1}".format(
                                      len(connects), node.ip))
            # A cookie would ride on the second request beside the
            # certificate, which would then not be presented alone. Names
            # only, not the jar: a cookie's value can be a session token.
            cookies = sorted(session.cookies.keys())
            self.assertFalse(cookies, "the first answer left these cookies "
                                      "in the session, so the second request "
                                      "would not present the certificate "
                                      "alone")
            # ns_server keeps the idle TLS connection open across the flip
            # below, which takes under a second (8.5.0-1510; its keep-alive
            # timeout is not measured; the row fails, not passes, if not).
            flipped = time.time()
            self.ipc_set(self.dest_cluster, True)
            self.wait_for_ipc_enforcement(self.dest_cluster, True)
            idle = time.time() - flipped
            # For the fact line only; the count below is the proof.
            looked_open = [conn.is_connected for pool in host_pools(
                session, node.ip, self.MGMT_SSL_PORT)
                for conn in idle_connections(pool)]
            second = self.sweep_request(node, cert_path, key_path, "GET",
                                        SEC_READ_PATH, session=session)
            self._fact("SEC-4", self._setting_label(
                "certificate alone, {0} again on that connection {1:.0f} s "
                "later (open to urllib3 before it: {2}): status={3}, "
                "Connection: {4!r}; first answer's Connection: {5!r}; TCP "
                "connections opened: {6}".format(
                    label, idle, looked_open, second.status_code,
                    second.headers.get("Connection"),
                    first.headers.get("Connection"), len(connects))))
            self.assertEqual(
                1, len(connects),
                "the session opened {0} TCP connections to {1} for the two "
                "requests (the first answer said Connection: {2!r}), so "
                "SEC-4's premise, both requests on one TLS connection, does "
                "not hold: report it, do not rerun the row to pass".format(
                    len(connects), node.ip, first.headers.get("Connection")))
        self._assert_responses(
            {label: second}, forbidden, "SEC-4", self._setting_label(
                "certificate alone, the same connection's second request"))
        self._assert_403s_name_xdcr_permission({label: second}, "SEC-4")

    def _put_audit_settings_back(self, rest, original):
        """`rest`'s cluster's audit settings back to `original`, GET
        /settings/audit's answer at the test's start: written only when they
        differ now, then read back. setAuditSettings names the disabled ids
        only when there are some, and never disabledUsers or rotateSize, so
        a change to those it cannot undo fails here, by name."""
        if not audit_settings_changes(original, rest.getAuditSettings()):
            return
        result = rest.setAuditSettings(
            enabled=str(bool(original.get("auditdEnabled"))).lower(),
            rotateInterval=original["rotateInterval"],
            logPath=original["logPath"],
            services_to_disable=[str(event) for event
                                 in original.get("disabled") or []] or None)
        self.assertIs(True, result, "POST /settings/audit putting {0}'s "
                                    "settings back failed".format(rest.ip))
        # A POST naming auditdEnabled, logPath, rotateInterval (and
        # disabled) leaves the other settings as they were (8.5.0-1510).
        changes = audit_settings_changes(original, rest.getAuditSettings())
        self.assertFalse(changes, "{0}'s audit settings, put back, still "
                                  "differ from the test's start: {1}".format(
                                      rest.ip, changes))

    def _wait_for_audit_writing(self, node, since):
        """Wait up to AUDIT_WAIT s until `node`'s AUDIT_LOG holds an event
        from `since` (that node's clock) on: audit was just enabled, and
        auditd opens its file, and the link to it, on its own time. Returns
        how many it holds. Read as lines, not counted: that read waits out
        a last line auditd is still writing."""
        deadline = time.time() + AUDIT_WAIT
        while True:
            try:
                written, error = len(goxdcr_log_count(
                    node, AUDIT_ANY, since=since, log_name=AUDIT_LOG,
                    lines=True)), None
            except RuntimeError as failure:
                # More lines than the count helper returns will not become
                # fewer by waiting: fail now, naming them.
                if window_cap_exceeded(failure):
                    self.fail("{0} on {1}: {2}".format(AUDIT_LOG, node.ip,
                                                       failure))
                # The count helper's "not readable": no link yet, or a
                # read that failed. Only the deadline decides.
                written, error = 0, failure
            if written:
                return written
            if time.time() >= deadline:
                self.fail("{0} on {1} holds no event {2} s after audit was "
                          "enabled: {3}".format(AUDIT_LOG, node.ip,
                                                AUDIT_WAIT, error))
            time.sleep(AUDIT_POLL)

    def _client_address(self, node, user, status):
        """This host's address as `node` saw it: the client field of
        `node`'s access-log line, in this test's window, of `user`'s POST
        to P2P_PATH answered `status`. Read, never written; M5 shows the
        field is an IP address."""
        pattern = p2p_access_pattern(status, "[^ ]*" + bre_escape(user))
        since = self._since_for(node)
        deadline = time.time() + SECRET_CONTROL_WAIT
        while True:
            lines = goxdcr_log_count(node, pattern, since=since,
                                     log_name=HTTP_ACCESS_INTERNAL_LOG,
                                     lines=True)
            if lines or time.time() >= deadline:
                break
            time.sleep(AUDIT_POLL)
        clients = sorted({line.split(" ", 1)[0] for line in lines})
        # The access log names a local user's p2p POST by the user's name
        # (8.5.0-1510).
        self.assertTrue(
            len(clients) == 1 and is_ip_address(clients[0]),
            "{0}: {1} holds {2} line(s) of {3}'s POST {4} answered {5} in "
            "this test, from clients {6}: expected one, an IP "
            "address".format(node.ip, HTTP_ACCESS_INTERNAL_LOG, len(lines),
                             user, P2P_PATH, status, clients))
        return clients[0]

    def _read_audit(self, node, since, host, user, probes_from,
                    probes_until):
        """classify_audit_events over every event of `node`'s AUDIT_LOG
        from `since` (that node's clock): read again every AUDIT_POLL s
        until the controls and both probes have events, or AUDIT_WAIT s
        have passed.

        Every event, with no text filter on the node: this host's address
        is matched in classify_audit_events, by address, not spelling. The
        access log and the audit log may write one address two ways
        (`a.b.c.d`, `::ffff:a.b.c.d`), and a literal filter on the access
        log's spelling would drop the certificate-alone probe's event, read
        then as "not audited"."""
        deadline = time.time() + AUDIT_WAIT
        while True:
            lines = goxdcr_log_count(node, AUDIT_ANY, since=since,
                                     log_name=AUDIT_LOG, lines=True)
            roles = classify_audit_events(
                [(line, json.loads(line)) for line in lines], host, user,
                node.rest_username, probes_from, probes_until)
            if time.time() >= deadline or all(
                    roles[role] for role in ("leading", "trailing",
                                             "alone", "with_user")):
                return roles
            time.sleep(AUDIT_POLL)

    @staticmethod
    def _audit_list(events):
        """Each event's audit_event_summary, or "none"."""
        return [audit_event_summary(event) for event in events] or "none"

    def test_rejections_are_audited(self):
        """SEC-5: what C2's master audits for the two refusals P0 measured
        on the p2p path, POST {} to P2P_PATH with the forged certificate
        alone (401, SEC-2) and with it and a read-only user's credentials
        (403, SEC-3). Those statuses are P0's to assert. Each is audited by
        ns_server once, naming the path: the certificate alone as
        AUDIT_AUTH_FAILURE from this host, the user's as
        AUDIT_ACCESS_FORBIDDEN naming the user (8.5.0-1510). ns_server
        answers both itself, so goxdcr writes no AUDIT_XDCR_ACCESS_DENIED;
        that is recorded on a fact line, not asserted.

        This host's address is read, never written: the client field of the
        user's probe in C2's access log. The reading has a control on each
        side, so finding nothing is not mistaken for nothing audited: the
        administrator creating the user, from this host, before the probes,
        and deleting it after them, both in the reading that holds the
        probes' events. The controls are found by the same address
        comparison that finds the certificate-alone probe's event, so a
        comparison that matches nothing fails the row (naming the addresses
        the administrator's events came from) instead of recording "none".

        Audit is enabled on C2 only if it was off. The settings read at the
        start are put back on every path, and the user is deleted."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        node, rest = self.dest_master, self.dest_rest
        cert_path, key_path = self.forge_internal_cert(self.dest_cluster)
        user = "ipc_audit_ro"
        original = rest.getAuditSettings()
        log_dir = NodeHelper.get_goxdcr_log_dir(node)
        self.assertEqual(
            log_dir.rstrip("/"), str(original.get("logPath")).rstrip("/"),
            "{0}'s audit logPath is not {1}, the directory the windowed read "
            "searches".format(node.ip, log_dir))
        # The whole list, so a pin can tell "not audited" from "disabled by
        # default" for an id this test does not know in advance.
        disabled = sorted(original.get("disabled") or [],
                          key=lambda event: (len(str(event)), str(event)))
        self._fact("SEC-5", "{0}'s audit at the start: enabled={1}, {2} event "
                            "id(s) disabled ({3} among them: {4}): "
                            "{5}".format(
                                node.ip, original.get("auditdEnabled"),
                                len(disabled), AUDIT_XDCR_ACCESS_DENIED,
                                str(AUDIT_XDCR_ACCESS_DENIED)
                                in [str(event) for event in disabled],
                                disabled))
        since = self._read_node_started_utc(rest)
        passed = False
        try:
            if original.get("auditdEnabled") is not True:
                result = rest.setAuditSettings(
                    enabled="true", rotateInterval=original["rotateInterval"],
                    logPath=original["logPath"])
                self.assertIs(True, result, "POST /settings/audit enabling "
                                            "audit on {0} failed".format(
                                                node.ip))
                # auditd writes an event of its own once enabled, so this
                # wait ends (8.5.0-1510: two, at once).
                written = self._wait_for_audit_writing(node, since)
                self._fact("SEC-5", "audit enabled on {0}: {1} event(s) "
                                    "written since; settings that changed "
                                    "besides: {2}".format(
                                        node.ip, written,
                                        audit_settings_changes(
                                            original,
                                            rest.getAuditSettings())))
            auth = self._create_rbac_test_user(user, "ro_admin", server=node)
            # The node clock read here and the audit's timestamps are two
            # clocks (AUDIT_CLOCK_GAP): each read is kept clear of the
            # events on either side of it, so their skew cannot reorder
            # them.
            time.sleep(AUDIT_CLOCK_GAP)
            probes_from = self._read_node_started_utc(rest)
            time.sleep(AUDIT_CLOCK_GAP)
            alone = self._p2p_probe_past_tls(node, cert_path, key_path)
            with_user = self._p2p_probe_past_tls(node, cert_path, key_path,
                                                 auth=auth)
            time.sleep(AUDIT_CLOCK_GAP)
            probes_until = self._read_node_started_utc(rest)
            time.sleep(AUDIT_CLOCK_GAP)
            # The trailing control: deleting the user is audited after the
            # probes. _cleanup_rbac_users only warns when a delete fails and
            # forgets the user either way, so whether it is gone is read
            # back (a failed read raises). The user is handed back to the
            # `finally` before that read, so a read that raises still leaves
            # it deleted there, and taken back only once it reads gone.
            self._cleanup_rbac_users(server=node)
            self._rbac_users.append(user)
            left = [entry for entry in rest.retrieve_user_roles()
                    if (entry.get("domain"), entry.get("id"))
                    == ("local", user)]
            if not left:
                self._rbac_users.remove(user)
            self.assertFalse(
                [entry.get("id") for entry in left],
                "{0} still lists the user after deleting it (see the "
                "warning above): its deletion cannot be the trailing "
                "control".format(node.ip))
            host = self._client_address(node, user, with_user.status_code)
            roles = self._read_audit(node, since, host, user, probes_from,
                                     probes_until)

            self._fact("SEC-5", "this host as {0} saw it: {1}; by {2} from "
                                "it, creating {3}: {4}; deleting {3}: "
                                "{5}".format(
                                    node.ip, host, node.rest_username, user,
                                    self._audit_list(roles["leading"]),
                                    self._audit_list(roles["trailing"])))
            # ns_server audits a local user's creation (two `set user`
            # events) and deletion, naming this host as `remote` and the
            # user in the event (8.5.0-1510).
            missing = [what for what, role in (("creating", "leading"),
                                               ("deleting", "trailing"))
                       if not roles[role]]
            elsewhere = sorted({str((event.get("remote") or {}).get("ip"))
                                for event in roles["admin_elsewhere"]})
            self.assertFalse(
                missing and elsewhere,
                "{0}'s {1} holds {2} event(s) of {3} acting on {4}, from "
                "the addresses {5}, none matching this host's address {6} "
                "as the access log gives it: the comparison that finds the "
                "certificate-alone probe's event matched nothing, so its "
                "reading would be wrong".format(
                    node.ip, AUDIT_LOG, len(roles["admin_elsewhere"]),
                    node.rest_username, user, elsewhere, host))
            self.assertFalse(
                missing, "{0}'s {1}, read for up to {2} s after the probes, "
                         "holds no event of {3} {4} {5} from {6}: the window "
                         "shows nothing ({7} event id(s) disabled), so no "
                         "probe's reading of it would mean anything".format(
                             node.ip, AUDIT_LOG, AUDIT_WAIT,
                             node.rest_username, " or ".join(missing), user,
                             host, len(disabled)))
            self._fact("SEC-5", self._setting_label(
                "certificate alone, POST {{}} to {0}: HTTP {1}; audited: "
                "{2}".format(P2P_PATH, alone.status_code,
                             self._audit_list(roles["alone"]))))
            self._fact("SEC-5", self._setting_label(
                "certificate with {0}'s (ro_admin) credentials, POST {{}} to "
                "{1}: HTTP {2}; audited: {3}".format(
                    user, P2P_PATH, with_user.status_code,
                    self._audit_list(roles["with_user"]))))
            self._fact("SEC-5", "events naming {0}, from any client: {1}; "
                                "other events from this host: {2}".format(
                                    AUDIT_P2P_REQUEST,
                                    self._audit_list(roles["xdcr_p2p"]),
                                    self._audit_list(roles["other"])))
            # Pinned to the first run (8.5.0-1510): ns_server answers both
            # probes itself and audits each once, naming the path; goxdcr
            # sees neither, so it writes no AUDIT_XDCR_ACCESS_DENIED. One
            # naming the user would land in with_user and fail the row; one
            # for the certificate alone, whose remote would be ns_server's
            # proxy, is only recorded on the fact line above.
            for role, expected in (("alone", AUDIT_AUTH_FAILURE),
                                   ("with_user", AUDIT_ACCESS_FORBIDDEN)):
                # Once each (8.5.0-1510: one event per probe).
                self.assertEqual(
                    [expected], [event.get("id") for event in roles[role]],
                    "{0}: the {1} probe's audit events on {2}: {3}".format(
                        P2P_PATH, role, node.ip,
                        self._audit_list(roles[role])))
                self.assertEqual(
                    [P2P_PATH], sorted({str(event.get(AUDIT_RAW_URL))
                                        for event in roles[role]}),
                    "the {0} probe's audit events on {1} name another "
                    "path".format(role, node.ip))
            # The case's "real remote address": the user's event is found by
            # its user, so its address is compared here (8.5.0-1510: this
            # host's); the certificate-alone one was found by address.
            self.assertTrue(
                all(same_address((event.get("remote") or {}).get("ip"), host)
                    for event in roles["with_user"]),
                "the with_user probe's audit event on {0} names another "
                "address than this host's {1}: {2}".format(
                    node.ip, host, self._audit_list(roles["with_user"])))
            passed = True
        finally:
            self.undo_after_test(not passed, (
                ("delete user {0} on {1}".format(user, node.ip),
                 lambda: self._cleanup_rbac_users(server=node)),
                ("put {0}'s audit settings back".format(node.ip),
                 lambda: self._put_audit_settings_back(rest, original))))

    @staticmethod
    def _outcome_text(outcome):
        """A response's status, or an exception's type and text, for a
        message: never a body (a served one holds certificates)."""
        if isinstance(outcome, requests.Response):
            return "HTTP {0}".format(outcome.status_code)
        return "{0}: {1}".format(type(outcome).__name__, str(outcome)[:300])

    def _read_or_error(self, node, cert_path, key_path):
        """GET SEC_READ_PATH on `node`'s TLS port presenting the certificate
        alone: the response, or the requests exception that ended it."""
        try:
            return self.sweep_request(node, cert_path, key_path, "GET",
                                      SEC_READ_PATH)
        except requests.exceptions.RequestException as error:
            return error

    def test_untrusted_ca_fails_at_tls(self):
        """SEC-6: a forged certificate (internal SAN) from a CA no node
        trusts fails at TLS -- requests raises SSLError on GET SEC_READ_PATH
        -- with the setting on and again with it off: the setting acts after
        the handshake, on a certificate the cluster has already validated.

        The control in each state, so that an SSLError is the CA and not a
        TLS path broken some other way: the same request with the same kind
        of certificate from C2's own CA gets an HTTP answer, refused (a 403
        naming an XDCR permission) with the setting on and served with it
        off.

        The untrusted CA exists only in this process: no node is given it.
        Its leaf's certificate and key are temporary files tearDown
        deletes; tearDown also puts the setting back."""
        self.assert_ipc_matches_setting(self.dest_cluster)
        node = self.dest_master
        label = "GET {0}".format(SEC_READ_PATH)
        trusted = self.forge_internal_cert(self.dest_cluster)
        untrusted = self.generate_forged_internal_cert(
            *self.crl.generate_ca(UNTRUSTED_CA_CN))
        for enabled, settled in ((True, refused), (False, served)):
            if self.ipc_get(self.dest_cluster) != enabled:
                self.ipc_set(self.dest_cluster, enabled)
                self.wait_for_ipc_enforcement(self.dest_cluster, enabled)
            outcome = self._read_or_error(node, *untrusted)
            control = self._read_or_error(node, *trusted)
            self._fact("SEC-6", self._setting_label(
                "certificate alone, {0}: from a CA no node trusts, {1}; from "
                "C2's own CA, {2}".format(label, self._outcome_text(outcome),
                                         self._outcome_text(control))))
            self.assertTrue(
                isinstance(control, requests.Response),
                "{0}: the certificate from C2's own CA got no HTTP answer "
                "either ({1}), so a TLS failure of the untrusted one would "
                "say nothing of its CA".format(
                    self._setting_label(label), self._outcome_text(control)))
            self._assert_responses(
                {label: control}, settled, "SEC-6", self._setting_label(
                    "certificate from C2's own CA alone"))
            self._assert_403s_name_xdcr_permission({label: control}, "SEC-6")
            # At hybrid ns_server verifies a certificate it is offered and
            # ends the handshake: an SSLError, `TLSV1_ALERT_UNKNOWN_CA`, not
            # a reset and not an HTTP answer, with the setting on and off
            # (8.5.0-1510).
            self.assertTrue(
                isinstance(outcome, requests.exceptions.SSLError),
                "{0}: the certificate from a CA no node trusts got {1}, not "
                "an SSLError".format(self._setting_label(label),
                                     self._outcome_text(outcome)))

    def test_cert_adds_no_privilege(self):
        """SEC-3: the forged certificate presented WITH a user's credentials
        gets that user's access and no more. For a read-only user and an
        inbound-replication-only user, every read-only XDCR endpoint and the
        p2p path answer exactly as they do to the credentials without the
        certificate, /whoami names the user, and neither user gets past
        authorization on the p2p path."""
        self.require_hybrid(
            self.dest_cluster,
            "the requests sent without a certificate complete their TLS "
            "handshake only at hybrid.")
        self.assert_ipc_matches_setting(self.dest_cluster)
        node = self.dest_master
        cert_path, key_path = self.forge_internal_cert(self.dest_cluster)
        endpoints = xdcr_endpoints(changes_state=False) + [("POST", P2P_PATH)]
        measured = {}
        try:
            for username, role in (("ipc_ro", "ro_admin"),
                                   ("ipc_inbound", "replication_target[*]")):
                auth = self._create_rbac_test_user(username, role,
                                                   server=node)
                responses = {
                    (method, path): (
                        self.sweep_request(node, cert_path, key_path, method,
                                           path, auth=auth),
                        self.sweep_request(node, None, None, method, path,
                                           auth=auth))
                    for method, path in endpoints}
                identity = self.whoami_via_mtls(cert_path, key_path,
                                                server=node, auth=auth)
                self._fact("SEC-3", self._setting_label(
                    "{0} ({1}): whoami with the certificate {2}; status (with "
                    "the certificate, without) per endpoint: {3}".format(
                        username, role, identity,
                        {"{0} {1}".format(*endpoint):
                            (with_cert.status_code, without.status_code)
                         for endpoint, (with_cert, without)
                         in responses.items()})))
                measured[username] = (identity, responses)
            # Asserted once both users are measured, so a failure still
            # leaves every status in the log.
            for username, (identity, responses) in measured.items():
                # Two identical 404s would pass the equality below.
                missing = sorted("{0} {1}".format(*endpoint)
                                 for endpoint, pair in responses.items()
                                 if any(r.status_code == 404 for r in pair))
                self.assertFalse(missing, "{0}: 404 on {1}".format(
                    username, missing))
                for (method, path), (with_cert, without) in responses.items():
                    self.assertEqual(
                        without.status_code, with_cert.status_code,
                        "{0}: {1} {2} answered HTTP {3} with the forged "
                        "certificate and {4} without it".format(
                            username, method, path, with_cert.status_code,
                            without.status_code))
                with_cert, _ = responses[("POST", P2P_PATH)]
                self.assertFalse(
                    past_auth(with_cert),
                    "{0} got past authorization on {1} with the forged "
                    "certificate: HTTP {2}".format(
                        username, P2P_PATH, with_cert.status_code))
                self.assertEqual(
                    username, identity.get("id"),
                    "/whoami with the forged certificate and {0}'s "
                    "credentials resolved to {1}".format(username, identity))
            # Identical refusals everywhere would pass the equality too: the
            # certificate with ipc_ro's credentials must be served somewhere.
            _, ro_responses = measured["ipc_ro"]
            self.assertTrue(
                [endpoint for endpoint in xdcr_endpoints(changes_state=False)
                 if served(ro_responses[endpoint][0])],
                "ipc_ro was served on no read-only endpoint with the forged "
                "certificate, so the equality above may compare two "
                "unrelated failures")
            # ipc_inbound's role reads none of these endpoints; its positive
            # control is the /whoami identity asserted above.
        finally:
            self._cleanup_rbac_users(server=node)
