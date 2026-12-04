"""XDCR internal identity password check: existing suites under the fixture
-- MB-73874.

Single tests of five existing XDCR suites are run under the IPC fixture
(`XDCRIPCBase`, in ipc_xdcr_base.py) by thin classes here rather than
copied. Each puts
`IPCReuseGuard` first in its bases, so that a reused test can neither start
before the setting is shown to act nor pass once the hot configuration is
gone.

A reused suite goes in the bases only if it imports its base as
`xdcr.xdcrnewbasetests`, the module the fixture's own XDCRNewBaseTest comes
from: a second copy of that module puts a second XDCRNewBaseTest in the MRO,
whose setUp and tearDown end the chain before the fixture. Otherwise its test
bodies are borrowed by class attribute (XDCRIPCBackfillTests).
"""
from basetestcase import OnPremBaseTestCase
from lib.Cb_constants.CBServer import CbServer
from membase.api.rest_client import RestConnection
from xdcr.backfillXDCR import BackfillXDCR
from xdcr.conflictLoggingTests import ConflictLoggingTests
from xdcr.crlXDCR import XDCRCRLLocalTests
from xdcr.crl_xdcr_utils import wait_for_goxdcr_phrase
from xdcr.ipc_xdcr_base import XDCRIPCBase, host_pattern
from xdcr.pauseResumeXDCR import PauseResumeTest
from xdcr.uniXDCR import unidirectional
from xdcr.xdcrnewbasetests import (BUCKET_NAME, REPLICATION_DIRECTION,
                                   XDCRNewBaseTest)

# The one-time backfill actions in a replication's settings: a source
# namespace (`scope.collection`) to backfill, and a bool deleting every
# backfill. The node a request reaches applies it, then forwards it over p2p
# to each source peer under the opcode beside it, and answers the REST call
# only once that send is done. A peer that applies one logs nothing.
# 8.5.0-1510 (P2P-8): both keys are answered 2xx through each source node's
# /settings/replications/<id>, and that node's own goxdcr forwards them.
MANUAL_BACKFILL_KEY = "manualBackfill"
MANUAL_BACKFILL_OP = "ReqManualBackfill"
DEL_ALL_BACKFILLS_KEY = "delAllBackfills"
DELETE_BACKFILL_OP = "ReqDeleteBackfill"
# The forwarding node's line once every peer answered the p2p request with
# 200: `Successfully sent request type <opcode> to nodes with opaque:
# map[<peer host>:<port>:<opaque> ...]`. A peer that answered anything else
# is retried, and once the retries end the REST call fails. 8.5.0-1510
# (P2P-8): logged so for both backfill opcodes, naming the peer.
P2P_SENT_TO_PEERS = "Successfully sent request type {0} to nodes with opaque:"
BACKFILL_SCOPE = "S1"
BACKFILL_COLLECTION = "col1"

# goxdcr's conflict logger. Its connection manager (component conflictMgr)
# logs every data-service connection it opens, before dialing it: to its
# own node over plain localhost (isPeerNode=false), to a peer through the
# peer's host and, at clusterEncryptionLevel all, its TLS port, with the
# internal certificate when clientCertAuth is hybrid or mandatory, then
# SASL with cbauth's memcached credentials. Patterns for the count
# helper's basic-regex grep. 8.5.0-1510 (REG-2): `GOXDCR.conflictMgr:
# connecting to memcached id=<n> user=... addr=<host>:<port> bucket=...
# isPeerNode=... encStrictOrAll=... clientCertHybridOrMandatory=... ...`,
# a peer as `<node.ip>:11207`, the node itself as `127.0.0.1:11210`.
CLOG_CONNECTING = "GOXDCR\\.conflictMgr: connecting to memcached "
CLOG_LOCAL = "isPeerNode=false"
CLOG_PEER_HOT = ("isPeerNode=true encStrictOrAll=true "
                 "clientCertHybridOrMandatory=true")
# Every error line of the connection manager or of a replication's conflict
# logger (component conflictLogger): goxdcr.log lines start `<time> <level>
# GOXDCR.<component>: `, ERRO at error level (8.5.0-1510: other
# components' ERRO lines, these two components' INFO lines).
CLOG_ERRORS = "ERRO GOXDCR\\.conflict"
# The one write error the conflict logger logs; the others only count in
# its stats. Not exercised on 8.5.0-1510: no run has logged it (read in
# goxdcr totoro, conflictlog/loggerimpl.go:760).
CLOG_WRITE_FAILED = "writeDocRetry failed"
# The most connections the conflict manager's pool holds per bucket and
# node: 8.5.0-1510 logs `creating conflict manager gomemcached connection
# pool, connLimit=30` (goxdcr totoro DefaultCLogPoolConnLimit). Its 20
# workers (`spawning conflict logger workers ... count=20`) opened 20 to
# each node of C1 in REG-2. A peer refusing them is dialled again on each
# retry.
CLOG_POOL_CONN_LIMIT = 30
# A peer's memcached.log once it has authenticated a conflict logger's TLS
# connection: the HELO of client `cLog <bucket>` on its TLS data port, as
# @goxdcr. 8.5.0-1510 (REG-2): each such connection first logs `Client
# authenticated via X.509 certificate` as @internal, then a PLAIN login
# as @goxdcr: the internal certificate and the password, both.
CLOG_TLS_LOGIN = ('"i":"cLog [^"]*".*"port":{0}}}.*"name":"@goxdcr"'
                  .format(CbServer.ssl_memcached_port))


class IPCReuseGuard(object):
    """The first base of every class here, ahead of the reused suite and of
    `XDCRIPCBase`, so it wraps both. The reused test bodies know nothing of
    the setting, so the guard brackets them:

    - at the end of setUp, before a body can revoke or rotate anything, the
      negative control for the row's setting on both clusters;
    - in tearDown, that internal certificates are still in play on both:
      a body that turned the hot configuration off has tested nothing;
    - in tearDown too, where the class sets SCAN_P2P_MARKERS and the body
      passed, no p2p failure marker in the test's window. Reused revocation
      tests log p2p failures on purpose, so it is off by default.

    A reused suite placed ahead of the fixture in the bases runs the rest
    of its own setUp after the fixture's has returned. If that part raises,
    nothing else tears the fixture down, so the guard does, provided the
    fixture says it is up: such a reuse class ends its bases with
    XDCRIPCReuseBase rather than XDCRIPCBase.
    """

    # XDCRNewBaseTest's own check reads attributes unittest no longer sets.
    # Not through basetestcase.BaseTestCase, which is the Capella class on a
    # capella_run.
    is_test_failed = OnPremBaseTestCase.is_test_failed

    # Set by XDCRIPCReuseBase once the fixture's setUp has returned. Until
    # then a setUp failure is the fixture's own, which its except path has
    # already undone.
    _ipc_fixture_up = False

    # Set at the end of setUp, so tearDown knows the body has run: the
    # setUp failure paths call tearDown too.
    _ipc_set_up = False

    # True on a class whose reused body logs no p2p failure marker by
    # itself; never on XDCRIPCCRLLocalTests.
    SCAN_P2P_MARKERS = False

    def setUp(self):
        try:
            super(IPCReuseGuard, self).setUp()
        except Exception:
            if self._ipc_fixture_up:
                self._tear_down_after_failed_setup(
                    "the reused suite's own setUp failed")
            raise
        try:
            for cluster in self._ipc_clusters():
                self.assert_ipc_matches_setting(cluster)
        except Exception:
            self._tear_down_after_failed_setup("the failed negative control")
            raise
        self._ipc_set_up = True

    def _tear_down_after_failed_setup(self, after):
        """unittest skips tearDown when setUp raises: without this the
        setting the fixture pinned and the encrypted fleet outlive the row.
        A tearDown failure is logged, and the caller re-raises the setUp
        failure, unless it is a TypeError, ValueError or AttributeError:
        _log_warning_unless_bug raises those, a bug in our own call, in its
        place."""
        try:
            self.tearDown()
        except Exception as error:
            self._log_warning_unless_bug(
                "tearDown after {0}: {1}".format(after, error), error)

    def tearDown(self):
        # Every check runs, each finding is logged, and the first is raised
        # once the fixture is torn down. The fixture's tearDown may raise in
        # its turn and be the error reported: the findings are in the log.
        findings = []
        try:
            self._check_at_teardown(findings, "hot configuration",
                                    self._assert_still_hot)
            for cluster in self._marker_scan_clusters():
                self._check_at_teardown(
                    findings, "p2p failure markers on {0}".format(
                        cluster.get_name()),
                    self.assert_no_p2p_failure_markers, cluster)
        finally:
            super(IPCReuseGuard, self).tearDown()
        if findings:
            raise findings[0]

    def _check_at_teardown(self, findings, what, check, *args):
        """check(*args); a failure is logged now and kept in `findings`."""
        try:
            check(*args)
        except Exception as error:
            self.log.error("IPCReuseGuard: {0} check at tearDown failed: "
                           "{1}: {2}".format(what, type(error).__name__,
                                             error))
            findings.append(error)

    def _marker_scan_clusters(self):
        """The clusters tearDown scans for p2p failure markers: the source,
        and the destination too for a bidirectional row, where the class
        asks for it. None unless the body ran and passed: the scan can fail
        a passing row, never stand in for a failing one's own failure."""
        if (not self.SCAN_P2P_MARKERS or not self._ipc_set_up
                or self.is_test_failed()):
            return []
        clusters = [self.src_cluster]
        if self._rdirection == REPLICATION_DIRECTION.BIDIRECTION:
            clusters.append(self.dest_cluster)
        return clusters

    def _assert_still_hot(self):
        """assert_internal_certs_in_play on both clusters. Once the row has
        failed it is a diagnostic only, logged: unittest would report it
        beside the body's failure, and testrunner's xunit line would then
        name it first whenever the body raised an error rather than failed
        an assertion."""
        try:
            for cluster in self._ipc_clusters():
                self.assert_internal_certs_in_play(cluster)
        except Exception as error:
            if not self.is_test_failed():
                raise
            self._log_warning_unless_bug(
                "after the test had already failed, the hot configuration "
                "is not in play: {0}".format(error), error)


class XDCRIPCReuseBase(XDCRIPCBase):
    """XDCRIPCBase as the last base of a reuse class whose suite, ahead of
    it, has a setUp of its own: it tells IPCReuseGuard the fixture is up,
    so the guard tears it down when the suite's own setUp raises after it.
    """

    def setUp(self):
        super(XDCRIPCReuseBase, self).setUp()
        self._ipc_fixture_up = True


class XDCRIPCBackfillTests(IPCReuseGuard, XDCRIPCBase):
    """BackfillXDCR's live update of an explicit mapping (P2P-9), and
    backfill requests made through each source node (P2P-8), with the
    setting on the source.

    BackfillXDCR is borrowed from, not inherited. backfillXDCR.py imports
    its base from pytests.xdcr.xdcrnewbasetests, a second copy of the module
    the fixture's base comes from (xdcr.xdcrnewbasetests). With BackfillXDCR
    in the bases the MRO holds both XDCRNewBaseTest classes, the second copy
    ahead of XDCRIPCBase, and its setUp and tearDown call unittest.TestCase's
    directly rather than super(): the fixture would be neither built nor
    torn down, and every row would run cold.
    """

    def setUp(self):
        super(XDCRIPCBackfillTests, self).setUp()
        # The part of BackfillXDCR.setUp's state that test_live_update reads
        # and the fixture lacks: it sets the clusters and masters alike.
        self.src_master_rest = self.src_rest
        self.dest_master_rest = self.dest_rest

    def load_docs_with_pillowfight(self, server, items, bucket, *args,
                                   **kwargs):
        """BackfillXDCR's loader, checked. It runs cbc-pillowfight over a
        pty, where a failed load reaches neither stderr nor an exception,
        and a load that wrote nothing would leave the count check that ends
        test_live_update comparing 0 with 0. Every load the borrowed tests
        make goes to the source master."""
        before = self._wait_for_items(bucket, 0)
        BackfillXDCR.load_docs_with_pillowfight(self, server, items, bucket,
                                                *args, **kwargs)
        # 8.5.0-1510 (P2P-9): cbc-pillowfight connects over plain
        # couchbase://localhost at clusterEncryptionLevel=all with
        # clientCertAuth hybrid, and a --populate-only load of N items into
        # a collection adds N to the bucket's count.
        self._wait_for_items(bucket, before + items)

    def test_live_update(self):
        """P2P-9: BackfillXDCR.test_live_update as it is -- explicit mapping
        turned on for a running replication, the target collections created
        afterwards, ending once the backfill they raise has caught up --
        then the p2p checks it does not make. A failed p2p exchange in a
        backfill pipeline is silent in the data, which still replicates
        from local checkpoints only; the failure-marker scan covers the
        whole test."""
        BackfillXDCR.test_live_update(self)
        self.assert_p2p_exchange(self.src_cluster)

    def test_backfill_requests_from_each_node(self):
        """P2P-8: a manualBackfill and a delAllBackfills request made
        through each source node in turn reaches every peer: the node logs
        that each peer answered its forward with 200, which with the setting
        on needs goxdcr to send the password with its internal certificate.
        The negative control is IPCReuseGuard's, at the end of setUp."""
        bucket = BUCKET_NAME.DEFAULT
        for rest in (self.src_rest, self.dest_rest):
            rest.create_scope(bucket, BACKFILL_SCOPE)
            rest.create_collection(bucket, BACKFILL_SCOPE,
                                   BACKFILL_COLLECTION)
        self.setup_xdcr()
        namespace = "{0}.{1}".format(BACKFILL_SCOPE, BACKFILL_COLLECTION)
        for node in self.src_cluster.get_nodes():
            self._backfill_request_through(
                node, bucket, {MANUAL_BACKFILL_KEY: namespace},
                MANUAL_BACKFILL_OP)
            self._backfill_request_through(
                node, bucket, {DEL_ALL_BACKFILLS_KEY: "true"},
                DELETE_BACKFILL_OP)
        self.assert_p2p_exchange(self.src_cluster)
        self.assert_replicates_new_data("ipc-backfill-")

    def _backfill_request_through(self, node, bucket, setting, opcode):
        """POST the one-time backfill `setting` to the replication of
        `bucket` through `node`, and wait for `node` to log that every peer
        answered the forward of it, `opcode`, with 200. The line is written
        before the REST call returns."""
        rest = RestConnection(node)
        since = self._read_node_started_utc(rest)
        # A forward a peer refused is no 2xx: goxdcr answers an error naming
        # `Unable to send to the following nodes` (or, every peer refusing,
        # each peer's error), which set_xdcr_params raises with the body
        # (read in goxdcr totoro). The per-peer line below is the claim.
        rest.set_xdcr_params(bucket, bucket, setting)
        for peer in self.src_cluster.get_nodes():
            if peer.ip == node.ip:
                continue
            pattern = "{0}.*{1}".format(P2P_SENT_TO_PEERS.format(opcode),
                                        host_pattern(peer))
            self.assertGreater(
                wait_for_goxdcr_phrase(node, pattern, timeout=60, interval=5,
                                       since=since), 0,
                "{0} never logged {1!r} within 60s of {2} through it".format(
                    node.ip, pattern, setting))


class XDCRIPCCRLLocalTests(IPCReuseGuard, XDCRIPCBase, XDCRCRLLocalTests):
    """The CRL suite's local tests with the setting on the source (CRT-4:
    a revoked internal certificate still reads as a revocation; CRT-2:
    test_hot_reload_local_cert replaces it during replication) or off
    (BL-5). Not run for BL-5: the rest of py-xdcr-crl.conf,
    py-xdcr-secure-2.conf and the p2p confs; two CRL local tests run with
    ipc_src=off, and C2 stays at its derived default.

    The fixture sits ahead of XDCRCRLLocalTests, which has no setUp or
    tearDown, so the chain is the fixture's alone; XDCRIPCBase already
    points _disable_client_cert_auth back at the CRL fixture's.

    The guard's tearDown check survives these tests' revocations and
    rotation: assert_internal_certs_in_play reads the configuration
    (clusterEncryptionLevel, clientCertAuth, nodeEncryption), not whether a
    node's certificate is still trusted, and none of the three tests
    changes the configuration. Nothing here probes p2p with the cached
    internal_cert_paths after the body, which after test_hot_reload_local_cert
    would still hold the master's revoked certificate.
    """
    # 8.5.0-1510 (CRT-4): with the setting on, a revoked internal
    # certificate still fails goxdcr's p2p at TLS, ahead of the password
    # check the setting adds, so test_local_revocation_p2p still finds the
    # revocation phrase on one line with the peer's :18091 and the
    # `may have been revoked` replication error.
    # 8.5.0-1510 (CRT-2): after test_hot_reload_local_cert rotates in its
    # certificate (_issue_internal_cert, CN `int-<host>-rotated`) with the
    # setting on, new data replicated, goxdcr's pid stayed the same and a
    # p2p exchange after the reload passed (the wrapper below; fix wave).
    # 8.5.0-1510 (BL-5): on test_local_revocation_p2p,ipc_src=off the
    # fixture's tearDown deletes the pinned key and reads the setting back
    # on every node while the master's internal certificate is still
    # revoked (_restore_ipc_settings runs before _reset_crl_state lifts the
    # CRL).

    def test_crl_enforced_happy_path(self):
        """CRT-4's happy path: XDCRCRLLocalTests.test_crl_enforced_happy_path
        as it is, then a p2p exchange. The reused body asserts data and no
        revocation phrase, which a refused p2p passes too: data still
        replicates from local checkpoints only."""
        XDCRCRLLocalTests.test_crl_enforced_happy_path(self)
        self.assert_p2p_exchange(self.src_cluster)

    def test_hot_reload_local_cert(self):
        """CRT-2: XDCRCRLLocalTests.test_hot_reload_local_cert as it is (the
        master's internal certificate revoked, then a new one reloaded
        during replication, goxdcr's pid unchanged), then a p2p exchange,
        which with the setting on needs the reloaded certificate and the
        password both. The body's revocation fails p2p on purpose, so the
        log window is reset first; the exchange's lines and its marker scan
        then come from after the reload. assert_p2p_exchange reads goxdcr's
        own lines: it presents no certificate of its own."""
        XDCRCRLLocalTests.test_hot_reload_local_cert(self)
        self.reset_p2p_log_window(self.src_cluster)
        self.assert_p2p_exchange(self.src_cluster)


class XDCRIPCUniTests(IPCReuseGuard, unidirectional, XDCRIPCReuseBase):
    """REG-1: unidirectional.load_with_ops -- load, updates and deletes on
    the source, with or without expiry, then verify_results -- with the
    setting on the source. The suite's own setUp only reads back the
    clusters and masters the fixture has already set. Not run for REG-1:
    filters, collections mapping and migration, compression, LWW and
    custom conflict resolution, checkpointing (backfill is P2P-9's)."""

    SCAN_P2P_MARKERS = True


class XDCRIPCPauseResumeTests(IPCReuseGuard, PauseResumeTest,
                              XDCRIPCReuseBase):
    """REG-1: PauseResumeTest.replication_with_pause_and_resume -- pause and
    resume rounds under load, catch-up, then verify_results -- with the
    setting on the source. Each resume restarts the source pipelines, whose
    VB master check is p2p between the source nodes. The suite's own setUp
    reads back the clusters and its params; none is one the fixture reads.
    What REG-1 leaves unrun: see XDCRIPCUniTests.
    """

    SCAN_P2P_MARKERS = True


class XDCRIPCConflictLoggingTests(IPCReuseGuard, ConflictLoggingTests,
                                  XDCRIPCReuseBase):
    """REG-2: ConflictLoggingTests.test_conflict_logging_basic with the
    setting on the source: conflict logging on the C1 -> C2 replication of a
    bidirectional pair, conflicting writes on both sides while paused, then
    at least one conflict record in C1's conflict collection.

    To its own node the conflict logger writes over plain localhost; to a
    peer node's data service it dials TLS with the internal certificate,
    then logs in with its password (8.5.0-1510: the peer's memcached
    authenticates the certificate as @internal, then the PLAIN login as
    @goxdcr). That is where goxdcr presents the internal certificate to a
    peer's KV port. The reused count > 0 check does not show that path:
    the records for the logging node's own vbuckets satisfy it alone. The
    wrapper below asserts it after the reused body."""

    SCAN_P2P_MARKERS = True

    # Measured on 8.5.0-1510 (run phase 1): the reused loader reaches both
    # masters at level `all` with clientCertAuth hybrid through the node's
    # bundled cbc-pillowfight over SSH, after this host's own has exited
    # non-zero twice (it cannot connect from the cbvm host).
    # Measured on 8.5.0-1510 (run phase 1): cbvm initialises its nodes
    # kv-only, whatever the ini's services line says, and the row failed
    # after 884 s on the reused N1QL COUNT on C1's master (8093 refused);
    # the test below checks for the query service first.

    # ConflictLoggingTests replaces XDCRNewBaseTest's skipped suite_tearDown
    # with a plain one. testrunner runs it after the last test of every run
    # as a pseudo-test, setUp included: a second fixture build, which a
    # runner that ends the process once the result is printed cuts off in
    # the middle, with the fleet encrypted and the setting maybe pinned.
    suite_tearDown = XDCRNewBaseTest.suite_tearDown

    def test_conflict_logging_basic(self):
        """REG-2: ConflictLoggingTests.test_conflict_logging_basic as it is,
        then what its count check cannot show. Per logging node, on
        `IPC-FACT REG-2:` lines: the connections its conflict logger opened
        in this test to itself and to each peer, those to a peer with the
        internal certificate, the peers' conflict-logger TLS logins its
        memcached took as @goxdcr, and its error lines. Asserted: every
        connection to a peer was made with the internal certificate, at
        least one and no more than the pool holds; each node's memcached
        took as many such logins as its peers made such connections to it;
        no error line."""
        # The reused count is a N1QL query on C1's master: without the
        # query service there the body runs for minutes, then fails on it.
        services = RestConnection(self.src_master).get_nodes_self().services
        self.assertIn(
            "n1ql", services or [],
            "REG-2 needs the query service on C1's master {0}, which lists "
            "services {1}: give the cluster nodes services:kv,n1ql,index, "
            "as b/resources/6-nodes-template-xdcr.ini does".format(
                self.src_master.ip, services))
        ConflictLoggingTests.test_conflict_logging_basic(self)
        readings = self._conflict_logger_readings()
        for node_ip in sorted(readings):
            self._fact("REG-2", "{0}: {1}".format(node_ip, readings[node_ip]))
        self.assertTrue(
            readings and all(reading["peers"]
                             for reading in readings.values()),
            "REG-2 read no peer of a conflict-logging node, so the peer "
            "path was not recorded: {0}".format(readings))
        faults = self._conflict_logger_faults(readings)
        self.assertFalse(
            faults, "REG-2: the conflict logger's path to a peer's data "
                    "service: {0}".format("; ".join(faults)))

    @staticmethod
    def _conflict_logger_faults(readings):
        """What in `readings` (_conflict_logger_readings) breaks REG-2's
        pin. 8.5.0-1510: each node of C1 opened 20 connections to itself and
        20 to its peer, all 20 with the internal certificate; each node's
        memcached took 20 conflict-logger TLS logins as @goxdcr; no error
        line, no `writeDocRetry failed`."""
        faults = []
        for node_ip, reading in sorted(readings.items()):
            for peer_ip, (made, hot) in sorted(reading["peers"].items()):
                if not 0 < hot == made <= CLOG_POOL_CONN_LIMIT:
                    faults.append(
                        "{0} -> {1}: {2} connection(s), {3} of them with the "
                        "internal certificate (expected 1 to {4}, all "
                        "with it)".format(node_ip, peer_ip, made, hot,
                                          CLOG_POOL_CONN_LIMIT))
            sent = sum(other["peers"].get(node_ip, (0, 0))[1]
                       for other in readings.values())
            if reading["peer logins"] != sent:
                faults.append(
                    "{0}: its memcached took {1} conflict-logger TLS "
                    "login(s) as @goxdcr, its peers opened {2} connection(s) "
                    "to it with the internal certificate".format(
                        node_ip, reading["peer logins"], sent))
            if reading["errors"] or reading[CLOG_WRITE_FAILED]:
                faults.append("{0}: {1} conflict-logger error line(s), {2} "
                              "{3!r}".format(node_ip, reading["errors"],
                                             reading[CLOG_WRITE_FAILED],
                                             CLOG_WRITE_FAILED))
        return faults

    def _conflict_logger_readings(self):
        """{node ip: lines in this test's window} for every node of the
        clusters whose replications log conflicts: `local` connections,
        per peer ip `(connections, with the internal certificate)`, the
        `peer logins` (CLOG_TLS_LOGIN) in the node's memcached.log, all
        conflict-logger `errors` and `writeDocRetry failed`."""
        readings = {}
        logging_clusters, _ = self._split_by_conflict_logging()
        for cluster in logging_clusters:
            nodes = cluster.get_nodes()
            for node in nodes:
                peers = {}
                for peer in nodes:
                    if peer.ip == node.ip:
                        continue
                    to_peer = "{0}.*addr={1}".format(CLOG_CONNECTING,
                                                     host_pattern(peer))
                    peers[peer.ip] = (
                        self.count_new_goxdcr_lines(node, to_peer),
                        self.count_new_goxdcr_lines(
                            node, "{0}.*{1}".format(to_peer, CLOG_PEER_HOT)))
                readings[node.ip] = {
                    "local": self.count_new_goxdcr_lines(
                        node, "{0}.*{1}".format(CLOG_CONNECTING, CLOG_LOCAL)),
                    "peers": peers,
                    "peer logins": self.count_new_goxdcr_lines(
                        node, CLOG_TLS_LOGIN, log_name="memcached.log"),
                    "errors": self.count_new_goxdcr_lines(node, CLOG_ERRORS),
                    CLOG_WRITE_FAILED: self.count_new_goxdcr_lines(
                        node, CLOG_WRITE_FAILED)}
        return readings
