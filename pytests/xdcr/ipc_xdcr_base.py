"""XDCR internal identity password check fixture -- MB-73874.

The cluster setting `internalIdentityPasswordCheckUnderMtls` (IPC below) stops
a client certificate carrying the internal SAN from authenticating a request
by itself. In XDCR the only callers that present that certificate are goxdcr's
peer-to-peer (p2p) calls inside one cluster, and only in the "hot
configuration": clusterEncryptionLevel `all` and clientCertAuth `hybrid` or
`mandatory`. `XDCRCRLBase` already builds exactly that, with a test-generated
internal client certificate on every node, so `XDCRIPCBase` extends it and
mixes in `IPCMixin` for the setting and the mTLS probes.

A p2p failure can be silent (a 401 on the response leg is dropped), so every
p2p test proves its result four ways: the hot configuration is in play, a
certificate-only p2p request is refused (the negative control), goxdcr logs a
positive p2p signal from every peer, and no failure marker was logged.

The tests themselves are in ipcXDCR.py, and the existing suites rerun under
the fixture in ipcReuseXDCR.py.
"""
import base64
import contextlib
import gzip
import ipaddress
import json
import os
import re
import shlex
import shutil
import socket
import tempfile
import threading
import time
import urllib.parse

import requests
import requests.adapters
import urllib3.connection
import urllib3.connectionpool
# lib.Cb_constants.CBServer, the module RestConnection reads: imported as
# Cb_constants.CBServer it is a second module with a CbServer of its own,
# whose use_https no RestConnection sees.
from lib.Cb_constants.CBServer import CbServer
from membase.api.exception import AddNodeException
from membase.api.rest_client import RestConnection
from pytests.security.ipc_base import IPCMixin
from security.crl_utils import CRLUtils
from TestInput import TestInputSingleton
from xdcr.crlXDCR import (CLIENT_CERT_PREFIXES, XDCRCRLBase,
                          XDCRCRLRemoteTests)
from xdcr.crl_xdcr_utils import (HTTP_ACCESS_INTERNAL_LOG, WINDOW_LINES_MAX,
                                 _parse_iso_timestamp, goxdcr_log_count,
                                 goxdcr_pid, install_ca_cert, on_fresh_shell,
                                 wait_for_goxdcr_phrase)
from xdcr.xdcrnewbasetests import (REPLICATION_TYPE, STAT_UNAVAILABLE,
                                   NodeHelper, bucket_stat_total)

IPC_CONFIG_KEY = "internal_identity_password_check_under_mtls"
P2P_PATH = "/xdcr/p2pCommunications"
C2C_PATH = "/xdcr/c2cCommunications"
P2P_DISCOVERED = "Discovered peers:"
P2P_CKPT_RECEIVED = "Received peerToPeer checkpoint data from node"
# The two legs of VBMasterChk, which every pipeline start sends to every
# peer. Unlike P2P_CKPT_RECEIVED, both are logged whether or not the peer
# holds checkpoints. The requester's full line is "CheckVBMaster peer nodes'
# successful response times: <map keyed by peer>"; the apostrophe is left
# out so the pattern survives a remote shell grep.
P2P_VBCHECK_RECEIVED = "Received VB master check request from"
P2P_VBCHECK_RESPONSES = "successful response times:"
P2P_COUNTED = (P2P_DISCOVERED, P2P_VBCHECK_RECEIVED, P2P_VBCHECK_RESPONSES,
               P2P_CKPT_RECEIVED)
# Logged by the node handling a replication create, just before it sends the
# manifests to every source peer. The create fails if that send fails.
P2P_MANIFESTS_SHARED = "Sharing retrieved manifests"
P2P_MANIFESTS_SHARE_FAILED = ("Unable to share retrieved manifests with "
                              "source peers")
P2P_SEND_FAILED = "P2PSend resulted in"
# In goxdcr's refusal of a reference whose client certificate the target
# does not authenticate; the same at hybrid and mandatory on 8.5.0-1510.
REF_UNAUTHORIZED = "Received unauthorized error from target"
# goxdcr's refusal of a full-encryption reference that carries a username
# and a client certificate both (REF-8): goxdcr totoro
# replication_manager/msg_utils.go:729; the body is exactly
# {"_":"<this>"} on 8.5.0-1510.
REF_USER_AND_CERT = ("username and client certificate cannot both be given "
                     "when secure type is full")
# A listed reference's encryption, `none`, `half` or `full` (goxdcr totoro
# base/constant.go:346 and :377-379).
REF_SECURE_TYPE = "secureType"
# The credential a reference, or REF-11's pre-check, authenticates with:
# the target's username and password, or the xdcrclient certificate.
REF_AUTHS = ("userpass", "cert")
# C1's CA, as C2 trusts it beside its own in REF-4. Not CA_FILE: that is
# C2's own CA's file in inbox/CA, which this one would replace.
SHARED_CA_FILE = "ipc-shared-ca1.pem"
# How long BL-4 waits for a batch to reach C2, per bucket, before it reads
# C2's count; its pin fails when that count has moved.
RECORDED_BATCH_WAIT = 180
# A target caches a source's heartbeat for HB_EXPIRY_FACTOR times the
# source's maximum heartbeat interval (goxdcr totoro base/constant.go:2106,
# metadata_svc/topologyHeartbeat.go:73), and reports, per source cluster
# in /xdcr/sourceClusters, when it last refreshed the entry and when it
# expires: refresh time plus the TTL of the heartbeat that last refreshed it
# (replication_manager/msg_utils.go:207-208,
# peerToPeer/srcHeartbeatHandler.go:277).
# Measured on 8.5.0-1510 (REF-10): these field names, Go's RFC 3339 times,
# and expiry minus receipt 20 s once sped up (10 s x factor 1, times 2).
HB_EXPIRY_FACTOR = 2
HB_RECEIVE_TIME = "SourceClusterHBReceiveTime"
HB_EXPIRY_TIME = "SourceClusterHBExpiryTime"
# The only trace of a send that failed to some peers but not all of them,
# logged at Info once the send's retries end. A 401 with an empty body is
# not logged as P2P_SEND_FAILED (goxdcr clears that error), and "to all
# the nodes" is logged only when every peer failed, so on a cluster of
# three or more nodes a peer refusing one node's p2p shows nowhere else.
# Read from goxdcr source (master); its exact text on 8.5.0-1510 is not yet
# confirmed by a run of three nodes.
P2P_SEND_PARTIAL = "failed to send to nodes"
# A node's periodic push of its checkpoints to the peers holding replicas of
# its vbuckets: the receiver logs this naming the sender (`<host>:<port>`, as
# P2P_VBCHECK_RECEIVED does) once a push is handled with no error
# (8.5.0-1510, P2P-6).
P2P_PUSH_DONE = "Done handling peer-to-peer push requests from"
# A sender whose push could not be sent logs P2P_PUSH_FAILED; a receiver
# that could not store a push it got logs P2P_PUSH_HANDLING_FAILED, with
# the sender and the errors. Both spellings are goxdcr totoro's own
# (peerToPeer/replicaReplicator.go:296 and periodicPushHandler.go:165): a
# passing run never logs either, so none confirms them.
P2P_PUSH_FAILED = "Unable to do periodic ckpt replicate this time around"
# Not a P2P_FAILURE_MARKERS entry: the receiver logs it when it cannot find
# the replication's running pipeline within about 3 s, which a push landing
# during a pause, a pipeline restart or a replication's re-creation causes
# (pipeline_manager.go HandlePeerCkptPush); assert_p2p_exchange pauses.
P2P_PUSH_HANDLING_FAILED = ("Handling peer-to-peer push requests from .* "
                            "finished with errs")
# The minutes between a node's periodic pushes, per replication: the test's
# is 1, its minimum (the default is 20). Neither it nor checkpointInterval
# restarts a pipeline when changed (a live update, read in goxdcr).
PUSH_INTERVAL_KEY = "replicateCkptIntervalMin"
PUSH_INTERVAL = 1
# goxdcr's one push ticker per node runs at the smallest interval of its
# replications; a changed interval moves it with this line
# (replicaReplicator.go:308). Deleting the replication with the smallest one
# does not move it back when no replication is left.
PUSH_TICKER_UPDATED = "Updated ticker to"
# The path Prometheus scrapes goxdcr on; see assert_no_p2p_failure_markers.
PROMETHEUS_SCRAPE_PATH = "/_prometheusMetrics"
# A refused TCP connect in goxdcr's dial errors; see
# _auto_failover_and_recover.
CONNECTION_REFUSED = "connect: connection refused"
# memcached.log, when a connecting client's certificate maps to no user.
# Between nodes that client is ns_server opening the replica streams.
MEMCACHED_CERT_REFUSED = ("Failed to map a user from the client provided "
                          "X.509 certificate")
# memcached.log, when a client its certificate authenticated as @internal
# (the internal SAN, before any CN mapping) selects a bucket with no
# password behind it: goxdcr's XMEM over a reference whose certificate
# carries that SAN (BL-4, measured on 8.5.0-1510, the setting off).
MEMCACHED_INTERNAL_NO_BUCKET = ('select_bucket failed - No access.*'
                                '"name":"@internal"')
# ns_server retries a refused replica stream about every 5 s.
REPLICA_RETRY_SECONDS = 5
ROTATION_INTERVAL_DEFAULT = 1800000
ROTATION_INTERVALS_TRIED = (60000, 30000, 10000)
# The smallest value the server accepts (M7: 10000 is refused with HTTP 400).
ROTATION_INTERVAL_MS = 30000
# How long ns_server may take to see a node cut off by blackhole routes as
# down: its distribution link's tick timeout (ns_server logs `net_ticktime
# => 60`; a link is declared down 60-75 s after it goes quiet). Measured on
# 8.5.0-1510: 69 s in ROT-4's run (routes 09:12:13Z, `saw that node ...
# went down` 09:13:22Z) and about 80 s in TOP-5's (routes 10:49:53Z, down
# at 10:51:13Z, 17 s after a 60 s cut had ended). A rotation in flight
# waits on the cut-off node until then; after it the others rotate without
# it (ROT-4: `Start password rotation phase 0` 09:12:17Z and no phase 1,
# the next rotation finished in 45 ms at 09:13:52Z). A bound for waits on
# the master's `unhealthy` listing, which is the proof, not a sleep.
NODEDOWN_DETECTION = 100
# GET /settings/security's field for it, in ms (TAF's security_utils.py:76
# reads it there; 8.5.0-1510 reports it as a whole number: no row's setUp
# or tearDown warned of it missing or unreadable).
ROTATION_INTERVAL_KEY = "intCredsRotationInterval"
# The intervals these tests set: a row that died, or whose `finally` failed,
# leaves one of these behind, and the fixture puts the default back. Any
# other value is someone else's and is left alone.
ROTATION_INTERVALS_OURS = frozenset(ROTATION_INTERVALS_TRIED
                                    + (ROTATION_INTERVAL_MS,))
# ns_server's info.log (cb_creds_rotation), once per node per rotation.
PASSWORD_ROTATION_FINISHED = "Password rotation finished"
# The first line of a node's rotation, in the same log. 8.5.0-1510 (ROT-6's
# first run, cbvm-node-1): phase 0 10:14:38.358Z, phase 3 .407Z, finished
# 10:15:08.408Z: the rotation is in its 30 s last phase about 50 ms after
# this line.
PASSWORD_ROTATION_STARTED = "Start password rotation phase 0"
# How long p2p may take to follow a change of clientCertAuth (RT-6): goxdcr
# caches whether it is hybrid or mandatory for 60 s, 120 s after a failed
# read (TopologySvcCoolDownPeriod / TopologySvcErrCoolDownPeriod, goxdcr
# totoro base/constant.go), though a clientCertAuth change also clears that
# cache through the security service's callback. 8.5.0-1510: each of
# RT-6's moves converged at its first restart, in 13 s (four moves) and
# 14 s (all five, enable -> mandatory included, the fix wave).
P2P_CONVERGENCE_TIMEOUT = 180
# wait_for_p2p_convergence restarts the pipeline again when a VB master
# check line is not logged within this many seconds of the last restart;
# RT-4 waits as long for its last restart's lines. Measured on 8.5.0-1510:
# both legs within 22 s normally (RT-6, RT-4, RT-7 at strict 11-22 s), 33 to
# 57 s after a resume under P2P-6's push load (assert_p2p_exchange, which
# waits 180 s). A late leg costs wait_for_p2p_convergence one more round
# (about 45 s and one more restart; the next round's window still sees the
# late line), not a failure; RT-4's wait would fail on one.
P2P_CONVERGENCE_ROUND = 30
# RT-6's clientCertAuth moves, from the hybrid the fixture starts at. The
# move enable -> mandatory is the one p2p can fail across: at enable goxdcr
# presents no client certificate, and mandatory refuses a TLS handshake
# without one until goxdcr follows the move.
CLIENT_CERT_TRANSITIONS = ("mandatory", "hybrid", "enable", "mandatory",
                           "hybrid")
# RT-4: the setting is flipped this many times -- an even number, so it ends
# as it began, on -- this many seconds apart, while the pipeline restarts
# every RAPID_RESTART_EVERY seconds, counted from one restart's start to the
# next's.
RAPID_TOGGLES = 20
RAPID_TOGGLE_GAP = 3
RAPID_RESTART_EVERY = 15
# RT-4: goxdcr's resident memory on each node after the flips stays below
# this factor of its own reading before them. Recorded on 8.5.0-1510 (2
# restarts, 25 s apart): cbvm-node-1 46551040 -> 47587328 bytes (1.022),
# cbvm-node-2 62509056 -> 67960832 (1.087). The headroom is the reading's
# own noise: goxdcr runs at GOGC 100 (none in its environment; its own
# `gogc` setting defaults to 100), so its heap may reach twice its live
# size before a collection, and RSS follows the heap down only as the
# scavenger returns pages (cbvm-node-1's goxdcr read VmRSS 39200 kB beside
# a VmHWM of 72308 kB). It still fails on half as much again, 23 MB or
# more here: over 1 MB kept per flip or restart.
RAPID_MEMORY_GROWTH = 1.5
# _reopen_strict_nodes: how long a TCP connect to a node's REST port may
# take before the port counts as closed, and how long a node set back to
# clusterEncryptionLevel all may take to accept on its plain port again.
PORT_PROBE_TIMEOUT = 3
REOPEN_WAIT = 60
# _start_if_stopped: how long a node whose Couchbase the restore path
# started may take to accept on a REST port: 6 s on 8.5.0-1510, in P0's
# auto row (systemctl start 15:29:12.6Z, ns_server answering 15:29:18Z) and
# in the restore path's own first start (run phase 2b, `IPC-FACT
# CB-STOPPED: ... a REST port accepting 6s later`).
COUCHBASE_START_WAIT = 120
# A process's resident set in /proc/<pid>/status, proc(5); the SSH user
# reads goxdcr's on the Debian guests (8.5.0-1510).
VMRSS_LINE = re.compile(r"^VmRSS:\s+(\d+)\s+kB$")
# goxdcr could not put credentials for a peer on a p2p request; it takes
# them from cbauth's node table, which a node just added may not be in yet
# (the test plan's TOP-4).
P2P_AUTH_NOT_SET = "Failed to set authentication to request"
# The pair a pipeline start logs when its p2p checkpoint pull fails, each
# line ending in the cause goxdcr was given, after the text mapped here
# (goxdcr master factory/xdcr_factory.go:1320,
# pipeline/generic_pipeline.go:464; the same on 8.5.0-1510).
P2P_LOCAL_CKPTS_ONLY = "starting with local ckpts only"
P2P_PULL_MERGE_FAILED = "P2P PreReplicate Ckpt Pull and merge had errors"
P2P_PULL_CAUSE_AFTER = {
    P2P_LOCAL_CKPTS_ONLY: "for the errored out nodes: ",
    P2P_PULL_MERGE_FAILED: "will continue to replicate: ",
}
# The causes on a P2P_PULL_MERGE_FAILED line that
# record_and_reset_p2p_log_window lets its reset hide, each matched against
# the whole cause; a hidden line with any other cause fails the row, since
# the marker is generic and an authentication failure logs it too.
BENIGN_PULL_MERGE_CAUSES = (
    # goxdcr's start-up race: a pipeline that starts on a node whose goxdcr
    # or Couchbase has just restarted, before its source bucket is
    # registered for the VB master check. Read on 8.5.0-1510 by the
    # controller on two nodes, and on cbvm-node-2's goxdcr.log* (the fix
    # wave, 2026-12-03): 17 lines from 2026-12-01T21:59Z, before any P1 test
    # existed, to 12-03T15:25Z, ROT-5's at 10:26:38Z among them, each paired
    # with a P2P_LOCAL_CKPTS_ONLY line of the same cause.
    re.compile(r"map\[genericPipeline\.vbMasterCheckFunc:source bucket \S+ "
               r"wasn't registered\]"),
)
# How much of a cause an IPC-FACT line shows.
P2P_CAUSE_SHOWN = 160
P2P_FAILURE_MARKERS = (
    P2P_SEND_FAILED,
    "to all the nodes",
    P2P_SEND_PARTIAL,
    "did not hear back from node after",
    P2P_AUTH_NOT_SET,
    P2P_LOCAL_CKPTS_ONLY,
    P2P_PULL_MERGE_FAILED,
    P2P_PUSH_FAILED,
    P2P_MANIFESTS_SHARE_FAILED,
    "Error authenticating request",
    "panic:",
)

# ipc_src / ipc_dest conf values. "default" leaves the cluster alone, so a
# test can run against the version-derived value without pinning it.
IPC_PARAM_VALUES = {"on": True, "off": False, "default": None}
# Who leaves the key pinned, and how to undo it.
PINNED_HOW = (
    "Any POST of the setting pins it (MB-74433), IPCMixin's own restore "
    "included, which the FTS IPC suites and security.ipc_test use. To clear "
    "it, delete the key through diag/eval: ns_config:delete({0}).".format(
        IPC_CONFIG_KEY))

# What a spare joins as. The spares' ini sections name no services, and p2p
# runs between data nodes.
SPARE_SERVICES = "kv"
# pools/default's clusterMembership of a node added and not yet rebalanced
# in (M9, 8.5.0-1510), and of a member.
ADDED_NOT_REBALANCED = "inactiveAdded"
MEMBER = "active"
# What TOP-4 counts on every node in the gap between a spare's add and its
# rebalance: a peer's credentials missing, a send failing, and a VB master
# check received (on the spare: whether p2p reached it before it held any
# vbucket).
GAP_COUNTED = (P2P_AUTH_NOT_SET, P2P_SEND_FAILED, P2P_VBCHECK_RECEIVED)
# The reason RestConnection.add_node gives when it refuses a join itself and
# sends nothing (it found a rebalance running, or could not read the
# rebalance status): no answer of ns_server's.
ADD_NODE_PRE_SEND = "Rebalance error, cannot add node"
# The request the master makes of a node it adds, which that node
# authenticates, so the node's own clientCertAuth and setting decide a join.
# The added node logs it in its access log as `POST /engageCluster2`;
# measured on 8.5.0-1510 by TOP-3's rows on the spare: `401 -` with the
# setting on and no credentials, `200 @internal` with it off (the
# certificate's identity), `200 Administrator` with credentials.
ENGAGE_PATH = "/engageCluster2"
# How long TOP-3 waits for the spare to log an engage request.
ENGAGE_LOG_WAIT = 20
# An HTTP_ACCESS_INTERNAL_LOG line's user and status (M5: `<client> -
# <user> [<time>] "<method> <path> HTTP/1.1" <status> ...`).
ACCESS_LINE = re.compile(r'^\S+ \S+ (\S+) \[[^]]*\] "[^"]*" (\d{3}) ')
# The values of `spare_ipc`, the setting a spare is put at before a join
# through the client-certificate path.
SPARE_IPC_VALUES = {"on": True, "off": False}
REBALANCE_KINDS = ("in", "out", "swap")
FAILOVER_KINDS = ("graceful", "hard", "auto")
RECOVERY_KINDS = ("delta", "full")
AUTO_FAILOVER_TIMEOUT = 30
# TOP-5's one-node failures. A goxdcr kill is P0's discovery test; a machine
# reboot is a cbvm operation, not a test step.
NODE_FAILURES = ("restart_couchbase", "partition")
# How far ns_server's reported uptime may trail the process's real age: it
# comes through the node's heartbeat.
UPTIME_LAG = 10

# goxdcr's topology change detector asking for a pipeline restart, once the
# source topology has been stable for MaxTopologyStableCountBeforeRestart=30
# checks 10 s apart. Not a restart by itself: a node that gave vbuckets away
# has restarted on their stream ends by then, and the request is ignored
# (M10 in ipcXDCR.py).
TOPOLOGY_RESTART = "Restarting pipeline due to source topology change"
# Every main pipeline start, whatever preReplicateVBMasterCheck says.
PIPELINE_STARTED = "MainPipeline .* has been started"
# The pipeline manager acting on an error report: a restart follows. A report
# it does not act on is logged with `but error is ignored`.
PIPELINE_FIX = "Try to fix Pipeline"
TOPOLOGY_RESTART_WAIT = 480
# The pipeline updater on every source node before it stops and starts a
# pipeline with no error pending: a pause, a resume, a spec change that
# needs a restart (goxdcr totoro, pipeline_manager/pipeline_manager.go:2297;
# with an error pending it logs PIPELINE_FIX instead). 8.5.0-1510: logged
# once at the replication's creation, once at a pause and once at the
# resume, with PIPELINE_STARTED at the creation and the resume (ROT-3's
# control).
PIPELINE_RESTART = "Try to start/restart Pipeline"
# goxdcr's topology change detector, on a source node whose vbuckets moved
# (P0 Task 9a saw it after a rebalance; pipeline_svc/
# topology_change_detector.go:283).
SRC_TOPOLOGY_CHANGED = "Source topology changed for pipeline"
# The same detector counting a target topology change
# (topology_change_detector.go:508). 8.5.0-1510 (read by the controller on
# cbvm-node-1's goxdcr.log, 24 lines in the hours of the C2 rebalance rows):
# `INFO GOXDCR.TopoChangeDet: pipelineFullTopic=<id>/default/default,
# Number of target topology changes seen by pipeline is N`, so the count
# moves on a target rebalance.
TGT_TOPOLOGY_CHANGES = "Number of target topology changes seen by pipeline"
# What a pipeline restart, by any path, or a detected topology change makes
# a source node log. ROT-3: a rotation moves the clustermap revision
# (MB-75406) and none of these.
RESTART_SIGNS = (PIPELINE_RESTART, PIPELINE_FIX, PIPELINE_STARTED,
                 SRC_TOPOLOGY_CHANGED, TGT_TOPOLOGY_CHANGES)
# goxdcr's topology change detector looks this often, in seconds
# (TopologyChangeCheckInterval, base/constant.go:910 on totoro).
TOPOLOGY_CHECK_INTERVAL = 10
# ROT-3's scheduled rotations per node, and how many detector checks it
# keeps watching after the last of them.
ROT3_ROTATIONS = 10
TOPOLOGY_WATCH_CHECKS = 6
# ROT-6's on-demand rotations of every source node, back to back, beside
# each half's action. 8.5.0-1510: one round of C1's two nodes took 60 s and
# the action ended 40 s after the rotator started, so one round left 20 s;
# two leave about 80 s.
ROT6_ROUNDS = 2

# ---- partitions (blackhole_between) ------------------------------------
# How long a TCP connect from one node to another may take before the
# probe gives up and counts the port as blocked.
PARTITION_PROBE_TIMEOUT = 5
# Run on a node over SSH: a TCP connect to {host}:{port} through bash's
# /dev/tcp (nothing is installed on the guests), under `timeout`. It prints
# the milliseconds the connect took and exits with its code.
CONNECT_PROBE = ("s=$(date +%s%N); timeout {timeout} bash -c {connect}; "
                 "rc=$?; echo $(( ($(date +%s%N) - s) / 1000000 )); "
                 "exit $rc")
# CONNECT_PROBE's exit codes: connected, failed (refused, unreachable, or
# through a blackhole route: `connect: Invalid argument`, EINVAL, at once on
# 8.5.0-1510's guests), timed out. Anything else means the probe itself did
# not run.
CONNECT_OPEN = 0
CONNECT_FAILED = 1
CONNECT_TIMED_OUT = 124
# remote_util opens SSH on paramiko's default port. The restore path's
# sweep connects to it first, for PORT_PROBE_TIMEOUT s at most, so a node
# that does not answer costs that instead of the framework's connect
# retries (about 7.5 min).
SSH_PORT = 22
# The longest a route command may go without output before it counts as
# stalled: execute_command's channel timeout. Never with get_exit_code:
# paramiko's wait for the exit status has no timeout.
ROUTE_COMMAND_TIMEOUT = 15

# ---- the internal password (ROT-7) ---------------------------------------
# diag/eval expressions that give a node's internal password, the one a
# peer sends with P2P_USER_PASSWORD. 8.5.0-1510 (M12): this one gives a
# value the node accepts as P2P_USER_PASSWORD's (200, a random one 401); an
# on-demand rotation changes it and the old value is refused at once; each
# node of a cluster holds its own. `ns_config:search_node_prop(node(),
# ns_config:latest(), memcached, admin_pass)` answered `{error,badarg}`
# and was dropped.
INTERNAL_PASSWORD_CALLS = (
    "ns_config_auth:get_password(special)",
)
# A value shorter than this is not taken for a password: a search for it
# would match by chance.
SECRET_MIN_LENGTH = 8
# The shortest run of a password's bytes searched for in base64: 12 bytes
# are 16 characters, which a log matches by chance far less than once.
BASE64_NEEDLE_MIN_BYTES = 12
# The logs ROT-7 searches, every rotated copy included.
SECRET_SCAN_LOGS = ("goxdcr.log", HTTP_ACCESS_INTERNAL_LOG, "debug.log")
# A request's credentials as an HTTP header line would show them. goxdcr
# logs a request's headers only at debug level, and then as
# `Authorization:[Basic xxxxx]` (base.CloneAndTagHttpRequest), which this
# does not match. 8.5.0-1510 (ROT-7's first run): no SECRET_SCAN_LOGS file
# of C1's two nodes, 15 each all time, held it. A line older than a test
# still fails its row: report it, never exclude it.
AUTH_HEADER_TEXT = "Authorization: Basic"
# The access-log line of a p2p POST refused as unauthenticated (M5's line
# format; the probe speaks HTTP/1.1 through requests). 8.5.0-1510: a
# certificate-only probe's refusal is logged so (ROT-7's control grew).
P2P_REFUSED_ACCESS = '"POST {0} HTTP/1.1" 401 '.format(P2P_PATH)
# Per log, a literal ROT-7 makes every source node write into it: the
# control that a search finding nothing read the log at all. ns_server's
# debug.log carries every info.log line, PASSWORD_ROTATION_FINISHED
# included (8.5.0-1510, ROT-7's control grew).
SECRET_SCAN_CONTROLS = (("goxdcr.log", P2P_VBCHECK_RECEIVED),
                        (HTTP_ACCESS_INTERNAL_LOG, P2P_REFUSED_ACCESS),
                        ("debug.log", PASSWORD_ROTATION_FINISHED))
# How long a control's count may take to grow: ns_server writes the access
# log through a buffer.
SECRET_CONTROL_WAIT = 60
ROT7_ROTATIONS = 2
# The bytes a gzip file starts with: a rotated log may be compressed
# whatever its name says.
GZIP_MAGIC = b"\x1f\x8b"
LOG_READ_CHUNK = 1 << 20
# How long ns_server may take to start a killed goxdcr again.
GOXDCR_RESTART_TIMEOUT = 120
# Logged by each source node's periodic checkpoint (not the one-time
# checkpoint a pipeline writes as it stops).
CHECKPOINT_DONE = "Done checkpointing for replication"
CHECKPOINT_INTERVAL = 60
# What DCP sent a source pipeline since it started: the resume counter (M10).
DCP_READS = "xdcr_docs_received_from_dcp_total"
REREAD_FRACTION = 0.1

# Who ns_server's HTTP_ACCESS_INTERNAL_LOG names for goxdcr's p2p POST. With
# the setting on, the user of the password goxdcr sends with its internal
# certificate (M5: `@goxdcr`, status 200). With it off, the certificate's own
# identity, which SEC-1 measured as `@internal` for a certificate with SAN
# internal@ presented alone, and goxdcr's own p2p POST is logged so with the
# setting off (8.5.0-1510, P2P-12).
P2P_USER_PASSWORD = "@goxdcr"
P2P_USER_CERT = "@internal"

# A connection pre-check's `result`, as goxdcr builds it: for the node it
# ran through and each peer that answered, `{"<host>:<port>": {"<target
# host>:<port>": [message, ...]}}`, and for the node it ran through
# `{"P2P/<host>:<port>": {"<peer host>:<port>": [message]}}`. 8.5.0-1510:
# that shape and these texts (PRECHECK_SEND_FAILED in the CRL suite's
# revocation row); a peer not yet answered reads `P2PSend was successful,
# waiting for the node's response`.
PRECHECK_P2P_PREFIX = "P2P/"
PRECHECK_P2P_OK = "P2P protocol successfully executed, no errors"
PRECHECK_CONNECTION_OK = "Connection check was successful, no errors"
PRECHECK_SEND_FAILED = "Could not send request to peer"

# (method, path, changes_state). <repl_id> and <ref_name> are filled by the
# test.
XDCR_ENDPOINTS = (
    ("GET",    "/pools/default/remoteClusters", False),
    ("GET",    "/pools/default/replications", False),
    ("GET",    "/settings/replications", False),
    ("GET",    "/xdcr/internalSettings", False),
    ("GET",    "/xdcr/sourceClusters", False),
    ("POST",   "/pools/default/remoteClusters", True),
    ("POST",   "/controller/createReplication", True),
    ("POST",   "/settings/replications", True),
    ("POST",   "/xdcr/connectionPreCheck", True),
    ("POST",   P2P_PATH, True),
    ("POST",   C2C_PATH, True),
    ("DELETE", "/controller/cancelXDCR/<repl_id>", True),
    ("DELETE", "/pools/default/remoteClusters/<ref_name>", True),
)

# The state-changing XDCR_ENDPOINTS that an empty body leaves inert: goxdcr
# rejects the body without acting, so SEC-1 may send them WITH administrator
# credentials to show the paths exist. Never add a DELETE or
# createReplication here: with administrator credentials those really run.
INERT_WITH_EMPTY_BODY = (
    ("POST", "/xdcr/connectionPreCheck"),
    ("POST", P2P_PATH),
    ("POST", C2C_PATH),
)


def xdcr_endpoints(changes_state):
    """(method, path) of every XDCR_ENDPOINTS entry with that changes_state."""
    return [(method, path) for method, path, changes in XDCR_ENDPOINTS
            if changes == changes_state]


def rejected_auth(response):
    """The request was refused as unauthenticated."""
    return response.status_code == 401


def refused(response):
    """Refused by authentication or RBAC. An anonymous caller gets 403, not
    401, on the XDCR endpoints outside /xdcr/, so a certificate that names
    nobody can come back as either."""
    return response.status_code in (401, 403)


def forbidden(response):
    """`refused` by RBAC: the answer the anonymous identity gets on XDCR's
    endpoints outside /xdcr/."""
    return response.status_code == 403


def past_auth(response):
    """The request got beyond authentication and RBAC. Whatever goxdcr made
    of the body (a probe sends `{}`) is irrelevant here."""
    return not refused(response)


def served(response):
    """past_auth on a path this build serves. ns_server refuses an
    unauthenticated /xdcr/<anything> with 401 before routing it, so a 401
    proves a path exists only next to this."""
    return past_auth(response) and response.status_code != 404


def answered(response):
    """served, by a goxdcr that answered: ns_server's proxy also answers a
    5xx when the goxdcr behind it is down."""
    return served(response) and response.status_code < 500


def bre_escape(text):
    """`text` as a pattern of the count helper's basic-regex grep that
    matches it literally."""
    return re.sub(r"([.\[*^$\\])", r"\\\1", text)


def host_pattern(node):
    """`node`'s name for a pattern of the count helper's basic-regex grep:
    metacharacters escaped, and the `:` that follows the host in every
    goxdcr line that names a node appended, or x.y.z.15 would also match
    the lines of x.y.z.154."""
    return bre_escape(node.ip) + ":"


def failed_send_naming_only(node):
    """A P2P_SEND_PARTIAL line whose failed nodes are `node` alone. goxdcr
    lists them as `[<host>:<port> ...]` in no fixed order, so a line naming
    another node as well, or only another node, does not match. The
    pattern text means the same to the count helper's grep and to `re`."""
    return re.compile("{0}: \\[{1}[0-9]*]".format(P2P_SEND_PARTIAL,
                                                  host_pattern(node)))


def p2p_pull_cause(line, marker):
    """The cause goxdcr names at the end of a `marker` line, `marker` one of
    P2P_PULL_CAUSE_AFTER's keys; None when the line holds no such text."""
    _, found, cause = line.partition(P2P_PULL_CAUSE_AFTER[marker])
    return cause.strip() if found else None


def benign_pull_merge_cause(cause):
    """True when `cause`, from p2p_pull_cause, is one of
    BENIGN_PULL_MERGE_CAUSES as a whole."""
    return cause is not None and any(
        known.fullmatch(cause) for known in BENIGN_PULL_MERGE_CAUSES)


def p2p_access_pattern(status, user=None):
    """A pattern for the count helper's basic-regex grep: an
    HTTP_ACCESS_INTERNAL_LOG line of a POST to P2P_PATH answered `status`,
    by `user` when given. M5: `<client ip> - @goxdcr [01/Dec/2026:21:33:38
    +0000] "POST /xdcr/p2pCommunications HTTP/1.1" 200 0 - "<agent>" 1`.
    The client is the caller's IP address, not its name, so no node.ip
    can pick out a peer."""
    return '^[^ ]* [^ ]* {0} \\[[^]]*] "POST {1} HTTP/[^"]*" {2} '.format(
        "[^ ]*" if user is None else user, P2P_PATH, status)


def is_ip_address(host):
    """True when `host` is an IPv4 or IPv6 address, not a name."""
    try:
        ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        return False
    return True


def precheck_entry(entries, node, prefix=""):
    """`node`'s value in `entries`, a pre-check `result` or one of its
    values: the key `prefix` + `<node.ip>:<port>` (or + `node.ip`). None
    when it has none, or when `entries` is no mapping -- a payload of
    another shape than expected fails its caller's wait, with the payload,
    instead of raising inside it."""
    if not isinstance(entries, dict):
        return None
    for key, value in entries.items():
        if not key.startswith(prefix):
            continue
        host = key[len(prefix):]
        if host == node.ip or host.startswith(node.ip + ":"):
            return value
    return None


def precheck_reached_targets(result, source, targets):
    """True when the pre-check `result` holds `source`'s check of every node
    of `targets`, and every target entry under `source` reads
    PRECHECK_CONNECTION_OK alone."""
    checked = precheck_entry(result, source)
    return (isinstance(checked, dict)
            and all(precheck_entry(checked, target) is not None
                    for target in targets)
            and all(messages == [PRECHECK_CONNECTION_OK]
                    for messages in checked.values()))


def go_time(text):
    """A Go time.Time as its JSON spells it (RFC 3339, up to nine
    fractional digits) as an aware datetime; None when `text` is not one.
    Python 3.10 reads at most six fractional digits, so the rest are cut."""
    if not isinstance(text, str):
        return None
    return _parse_iso_timestamp(re.sub(
        r"\.(\d+)", lambda found: "." + (found.group(1) + "000000")[:6],
        text, count=1))


def heartbeat_ttl(entry):
    """Seconds from a cached heartbeat's last refresh to its expiry, an
    /xdcr/sourceClusters entry's HB_EXPIRY_TIME minus its HB_RECEIVE_TIME:
    the TTL of the heartbeat that last refreshed it. None when `entry`
    carries no readable pair."""
    if not isinstance(entry, dict):
        return None
    received = go_time(entry.get(HB_RECEIVE_TIME))
    expires = go_time(entry.get(HB_EXPIRY_TIME))
    if received is None or expires is None:
        return None
    return (expires - received).total_seconds()


def port_open(host, port, timeout=PORT_PROBE_TIMEOUT):
    """True when `host` accepts a TCP connection on `port` within `timeout`
    seconds."""
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def resident_bytes(lines):
    """The resident set, in bytes, that `lines` (the output of a grep of a
    process's /proc/<pid>/status for VmRSS) give, or None when no line is
    a VMRSS_LINE."""
    for line in lines:
        match = VMRSS_LINE.match(str(line).strip())
        if match:
            return int(match.group(1)) * 1024
    return None


# ---- partitions ----------------------------------------------------------

def _address(text):
    """`text` (an address, with a /prefix or a %zone it may carry) as an
    ipaddress object, or None when it is no address."""
    try:
        return ipaddress.ip_address(str(text).split("/")[0].split("%")[0])
    except ValueError:
        return None


def parse_getent_addresses(lines):
    """The addresses, in order and each once, in `getent ahosts` output
    (`<address> STREAM <name>`, one line per address and socket type),
    written as parse_blackhole_routes writes them."""
    found = []
    for line in lines:
        fields = str(line).split()
        address = _address(fields[0]) if fields else None
        if address is not None and str(address) not in found:
            found.append(str(address))
    return found


def parse_blackhole_routes(lines):
    """The destinations of the host routes in `ip route show type
    blackhole` output, a line per route (`blackhole <address>`, the type
    word left out by some iproute2 versions). A route to a network, not a
    host, is not one blackhole_between adds and is left out."""
    found = []
    for line in lines:
        fields = str(line).split()
        if fields and fields[0] == "blackhole":
            fields = fields[1:]
        if not fields:
            continue
        address = _address(fields[0])
        prefix = fields[0].partition("/")[2]
        if address is None or (prefix and prefix != str(
                address.max_prefixlen)):
            continue
        found.append(str(address))
    return found


def parse_own_addresses(lines):
    """Every address in `ip -o addr show` output (`... inet <a>/<n> ...`,
    `... inet6 <a>/<n> ...`)."""
    found = set()
    for line in lines:
        fields = str(line).split()
        for index, field in enumerate(fields[:-1]):
            if field in ("inet", "inet6"):
                address = _address(fields[index + 1])
                if address is not None:
                    found.add(address)
    return found


def parse_gateways(lines):
    """The `via` address of every route in `ip route show default`
    output."""
    found = set()
    for line in lines:
        fields = str(line).split()
        for index, field in enumerate(fields[:-1]):
            if field == "via":
                address = _address(fields[index + 1])
                if address is not None:
                    found.add(address)
    return found


def blackhole_route_command(verb, address):
    """`ip route <verb> blackhole <address>` (replace or del), in the
    address's family. `replace` adds the route, or leaves it as it is when
    a transport retry runs it again; `del` names the type, so it can only
    take a blackhole route."""
    family = "-6" if _address(address).version == 6 else "-4"
    return "ip {0} route {1} blackhole {2}".format(family, verb, address)


def connect_probe_command(host, port):
    """CONNECT_PROBE to `host`:`port`, as one command line: through bash
    -c, so that a sudo prefix applies to all of it."""
    connect = shlex.quote("</dev/tcp/{0}/{1}".format(host, port))
    return "bash -c {0}".format(shlex.quote(CONNECT_PROBE.format(
        timeout=PARTITION_PROBE_TIMEOUT, connect=connect)))


# ---- secrets -------------------------------------------------------------

class RedactedSecret(object):
    """A secret this test holds in memory and nowhere else. Formatting one
    -- str, repr, format, a log line, an assertion message -- gives
    `<redacted>`, never the value. `reveal()` is the only way to the value:
    its callers send it back to the node it came from, over TLS, or search
    for it in this host's memory. Equal when the values are, so a set
    keeps each password once."""

    __slots__ = ("_value",)

    def __init__(self, value):
        self._value = value

    def reveal(self):
        return self._value

    def __repr__(self):
        return "<redacted>"

    __str__ = __repr__

    def __format__(self, spec):
        return "<redacted>"

    def __eq__(self, other):
        return (isinstance(other, RedactedSecret)
                and other._value == self._value)

    def __ne__(self, other):
        return not self == other

    def __hash__(self):
        return hash(self._value)

    def __reduce__(self):
        raise TypeError("a RedactedSecret is not pickled: it would reach "
                        "a file")


def secret_eval(call):
    """A diag/eval expression that answers `call`'s value base64-encoded,
    or, when `call` raises, the class and reason of the error, an atom
    each: never anything that could carry the value. A crash in diag/eval
    would come back as a 500, whose body RestConnection logs at ERROR."""
    return ("try base64:encode(iolist_to_binary(" + call + ")) "
            "catch Class:Reason when is_atom(Reason) -> {Class, Reason}; "
            "Class:Reason when is_tuple(Reason), "
            "is_atom(element(1, Reason)) -> {Class, element(1, Reason)}; "
            "Class:_ -> Class end.")


def secret_from_diag(content):
    """The RedactedSecret a secret_eval answer holds, or None when it holds
    no value of SECRET_MIN_LENGTH characters or more. ns_server prints the
    answer as an Erlang binary, `<<"...">>`, a long one possibly in several
    quoted pieces."""
    text = str(content).strip()
    if not (text.startswith("<<") and text.endswith(">>")):
        return None
    encoded = "".join(re.findall(r'"([A-Za-z0-9+/=]*)"', text))
    try:
        value = base64.b64decode(encoded, validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        # binascii.Error is a ValueError; neither message is shown
        return None
    return RedactedSecret(value) if len(value) >= SECRET_MIN_LENGTH else None


def diag_answer_shape(status, content):
    """What a secret_eval answer that held no secret was, for a log line:
    its shape only, never its content or its length, since an answer of a
    shape nobody has seen (another print format, bytes that did not
    decode) could still hold the value. secret_eval makes every error an
    atom or a tuple of atoms."""
    if not status:
        return "diag/eval failed"
    text = str(content).strip()
    if text.startswith("<<"):
        return "a binary that is no password of {0} characters or more" \
            .format(SECRET_MIN_LENGTH)
    if re.fullmatch(r"[a-z_{}, ]+", text):
        return "atoms only (an error secret_eval made), not shown"
    return "an answer of another shape, not shown"


def secret_needles(secret):
    """The byte strings a log could hold `secret` as: the value, its URL-
    and JSON-escaped forms when they differ, and three runs of its base64.
    goxdcr's p2p requests carry it as `Authorization: Basic
    base64(<user>:<password>)` (cbauth.SetRequestAuth, utils/utils.go:3110
    on totoro), where the password starts at any offset modulo 3; for each
    offset, the base64 of the password's whole 3-byte groups from there on
    is the same whatever comes before or after it."""
    value = secret.reveal().encode("utf-8")
    needles = [value]
    for escaped in (urllib.parse.quote(secret.reveal(), safe=""),
                    json.dumps(secret.reveal())[1:-1]):
        escaped = escaped.encode("utf-8")
        if escaped not in needles:
            needles.append(escaped)
    for start in range(3):
        usable = (len(value) - start) // 3 * 3
        if usable < BASE64_NEEDLE_MIN_BYTES:
            # Only the length: the value is never shown.
            raise AssertionError(
                "an internal password of {0} bytes gives no base64 run of "
                "{1} bytes at offset {2}: a leak of it in an Authorization "
                "header could go unseen, so it is not searched for with "
                "fewer needles".format(len(value), BASE64_NEEDLE_MIN_BYTES,
                                       start))
        needles.append(base64.b64encode(value[start:start + usable]))
    return needles


def count_occurrences(stream, needles, chunk_size=LOG_READ_CHUNK):
    """[occurrences of each of `needles` (bytes)] in what `stream` reads,
    read `chunk_size` bytes at a time. The last bytes of each chunk are
    kept for the next, so a match across two chunks counts once: a match
    is counted in the first window it ends inside of."""
    counts = [0] * len(needles)
    keep = max(len(needle) for needle in needles) - 1
    carry = b""
    while True:
        chunk = stream.read(chunk_size)
        if not chunk:
            return counts
        window = carry + chunk
        for index, needle in enumerate(needles):
            counts[index] += window.count(
                needle, max(0, len(carry) - len(needle) + 1))
        carry = window[-keep:] if keep else b""


def open_log_copy(path):
    """`path` opened for reading bytes, decompressed when it is gzip --
    told by its first bytes, not by its name."""
    with open(path, "rb") as probe:
        compressed = probe.read(len(GZIP_MAGIC)) == GZIP_MAGIC
    return gzip.open(path, "rb") if compressed else open(path, "rb")


# ---- security breadth: one connection, the audit log, an untrusted CA ----

# The read SEC-4 and SEC-6 send. The forged certificate alone is served
# there with the setting off and gets 403, the anonymous caller's answer,
# naming an XDCR permission, with it on (SEC-1).
SEC_READ_PATH = "/pools/default/remoteClusters"
# goxdcr's audit event for a request it answers 401 or 403 (goxdcr totoro
# service_def/audit_types.go:28, replication_manager/adminport.go:254-256;
# etc/audit_descriptor.json:247-252, enabled by default). Its `remote` is
# the connection goxdcr took the request on: ns_server's proxy, for a
# request that came in on 18091 (adminport.go:1479, "The remoteIP is not
# really accurate since ns_server redirects").
# Not written for SEC-5's probes on 8.5.0-1510, though not disabled:
# ns_server answers a certificate-only or ro_admin POST to P2P_PATH itself
# (401, 403), so goxdcr never sees it.
AUDIT_XDCR_ACCESS_DENIED = 16396
# ns_server's events for those two refusals (8.5.0-1510, SEC-5): the
# certificate alone, 401, `authentication failure` with no real_userid; the
# ro_admin user's 403, `access forbidden` naming the user. Each names the
# path in `raw_url` and this host as `remote`.
AUDIT_AUTH_FAILURE = 8264
AUDIT_ACCESS_FORBIDDEN = 8275
# The field of an ns_server REST event that names the path requested.
AUDIT_RAW_URL = "raw_url"
# How an audit event's `request` is told to be the p2p path: by its last
# segment, whatever of the path ns_server's proxy passes on to goxdcr.
AUDIT_P2P_REQUEST = P2P_PATH.rsplit("/", 1)[1]
# How long SEC-5 reads the audit log for an event: auditd and goxdcr's
# audit service write asynchronously.
AUDIT_WAIT = 60
AUDIT_POLL = 5
# SEC-5 brackets its probes with reads of the node's clock, which is
# Erlang's system time; ns_server stamps an audit event with the OS clock.
# On 8.5.0-1510 (cbvm) Erlang's ran 30-57 ms ahead of the OS's while the
# events were 10-20 ms apart, and a deletion after the probes read as
# before them. Each read is kept this many seconds from the events beside
# it.
AUDIT_CLOCK_GAP = 2
# In every audit event: a pattern of the count helper's grep matching any.
AUDIT_ANY = '"timestamp"'
# What SEC-5 puts back and compares of GET /settings/audit. `uid` changes
# with every write and is left out.
AUDIT_SETTINGS_KEYS = ("auditdEnabled", "logPath", "rotateInterval",
                       "rotateSize", "disabled", "disabledUsers")
# SEC-6's CA: made in memory and given to no node, so none trusts it.
UNTRUSTED_CA_CN = "ipc-sec6-untrusted-ca"


def same_address(one, other):
    """True when two address texts name one address, however each is
    spelled: an IPv4 address and its IPv4-mapped IPv6 form, IPv6 in any
    case or compression, in brackets or not. A name is no address."""
    first, second = (_address(str(text).strip("[]")) for text in (one, other))
    if first is None or second is None:
        return False
    return ((getattr(first, "ipv4_mapped", None) or first)
            == (getattr(second, "ipv4_mapped", None) or second))


def host_pools(session, host, port):
    """The urllib3 connection pools `session` (a requests.Session) holds
    for https://`host`:`port`, one per TLS context (client certificate,
    server verification)."""
    manager = session.get_adapter(
        "https://{0}:{1}/".format(host, port)).poolmanager
    return [manager.pools[key] for key in manager.pools.keys()
            if key.key_scheme == "https" and key.key_host == host.lower()
            and key.key_port == port]


def idle_connections(pool):
    """The connections idle in urllib3 `pool`. Its queue holds None for
    each slot no connection has filled yet."""
    return [conn for conn in list(pool.pool.queue) if conn is not None]


def connect_counting_adapter():
    """(adapter, connects): a requests HTTPAdapter, to mount on a test's own
    session for https://, whose connection pools open their connections
    through a urllib3 HTTPSConnection that appends (host, port) to the list
    `connects` on every connect(). urllib3 calls connect() for each new TCP
    connection, a pooled one the server closed included, and not for a
    connection it reuses; so len(connects) is how many TCP connections
    the session opened, whatever the answers' Connection headers said.
    Public urllib3 API only: a pool class's ConnectionCls, and the pool
    classes a PoolManager makes per scheme."""
    connects = []

    class CountingConnection(urllib3.connection.HTTPSConnection):
        def connect(self):
            connects.append((self.host, self.port))
            return super(CountingConnection, self).connect()

    class CountingPool(urllib3.connectionpool.HTTPSConnectionPool):
        ConnectionCls = CountingConnection

    class CountingAdapter(requests.adapters.HTTPAdapter):
        def init_poolmanager(self, *args, **kwargs):
            super(CountingAdapter, self).init_poolmanager(*args, **kwargs)
            self.poolmanager.pool_classes_by_scheme = dict(
                self.poolmanager.pool_classes_by_scheme, https=CountingPool)

    return CountingAdapter(), connects


def access_answers(lines):
    """{"<status> <user>": lines} of HTTP_ACCESS_INTERNAL_LOG `lines`
    (ACCESS_LINE); a line it cannot read counts under "unread"."""
    answers = {}
    for line in lines:
        found = ACCESS_LINE.match(str(line))
        key = ("{0} {1}".format(found.group(2), found.group(1)) if found
               else "unread")
        answers[key] = answers.get(key, 0) + 1
    return answers


def server_refusal(error):
    """What ns_server answered, from the AddNodeException add_node raised
    on a refused join, or None when add_node refused by itself and sent
    nothing (ADD_NODE_PRE_SEND). The exception's text ends with the
    reason: `Error adding node: <node> to the cluster:<master> - <reason>`
    (membase/api/exception.py)."""
    reason = str(error).split(" - ", 1)[-1]
    return None if reason == ADD_NODE_PRE_SEND else reason


def window_cap_exceeded(error):
    """True when `error`, a RuntimeError from goxdcr_log_count(...,
    lines=True), is its refusal to return more than WINDOW_LINES_MAX lines
    (crl_xdcr_utils._window_lines), not a log it could not read yet."""
    return isinstance(error, RuntimeError) and (
        "more than the {0} goxdcr_log_count returns".format(WINDOW_LINES_MAX)
        in str(error))


class StandaloneNode(object):
    """A node in no cluster, a spare before it joins, seen as a one-node
    cluster: the helpers that read and write the setting and
    clientCertAuth through a cluster's master node (ipc_get, ipc_set,
    ipc_is_pinned, ipc_restore, set_client_cert_state, client_cert_state,
    assert_ipc_matches_setting) then act on that node alone."""

    def __init__(self, node):
        self.node = node

    def get_name(self):
        return self.node.ip

    def get_master_node(self):
        return self.node

    def get_nodes(self):
        return [self.node]


def audit_settings_changes(before, after):
    """{key: (before, after)} of AUDIT_SETTINGS_KEYS on which two answers of
    GET /settings/audit differ, the disabled event ids as a set."""
    changes = {}
    for key in AUDIT_SETTINGS_KEYS:
        old, new = before.get(key), after.get(key)
        if key == "disabled":
            old, new = sorted(old or []), sorted(new or [])
        if old != new:
            changes[key] = (old, new)
    return changes


def audit_event_summary(event):
    """An audit event as a fact line names it: id, name, who, from where,
    when, and the request a goxdcr event names. Nothing else of it."""
    who = event.get("real_userid") or {}
    remote = event.get("remote") or {}
    text = "{0} {1!r} by {2}/{3} from {4} at {5}".format(
        event.get("id"), event.get("name"), who.get("domain"),
        who.get("user"), remote.get("ip"), event.get("timestamp"))
    if "request" in event:
        text += " ({0} {1})".format(event.get("method"), event.get("request"))
    return text


def classify_audit_events(events, host, user, admin, probes_from,
                          probes_until):
    """SEC-5's reading of a node's audit log window, as {role: [event]}.

    `events`: [(line, event)]. `host`: this host's address as the node saw
    it. `user`: the read-only user the test made, used once and deleted.
    `admin`: the administrator's name. `probes_from`, `probes_until`: the
    node's clock just before the first probe and just after the second.

    "From this host" is `same_address` of the event's `remote` and `host`
    and nothing else, so the controls, which must be from this host, fail
    the reading when that comparison finds nothing.

    - leading, trailing: by the administrator, from this host, naming
      `user`, before the probes and after them: the user's creation and
      deletion, the controls that this window is written and read and that
      this host's address is matched;
    - admin_elsewhere: by the administrator, naming `user`, from an
      address that does not match `host`: what a failed address match
      leaves;
    - with_user: by `user`, whose only request is the second probe;
    - alone: from this host between the probes, by neither: the first
      probe, the certificate alone;
    - xdcr_p2p: whatever names AUDIT_P2P_REQUEST in its `request`, from
      anywhere;
    - other: from this host, and none of the above.
    """
    start = _parse_iso_timestamp(probes_from)
    end = _parse_iso_timestamp(probes_until)
    roles = {role: [] for role in ("leading", "trailing", "admin_elsewhere",
                                   "with_user", "alone", "xdcr_p2p",
                                   "other")}
    for line, event in events:
        stamp = _parse_iso_timestamp(event["timestamp"])
        who = (event.get("real_userid") or {}).get("user")
        from_host = same_address((event.get("remote") or {}).get("ip"),
                                 host)
        placed = []
        if who == user:
            placed.append("with_user")
        elif who == admin and user in line:
            if not from_host:
                placed.append("admin_elsewhere")
            elif stamp < start:
                placed.append("leading")
            elif stamp >= end:
                placed.append("trailing")
        elif from_host and who != admin and start <= stamp <= end:
            placed.append("alone")
        if AUDIT_P2P_REQUEST in str(event.get("request", "")):
            placed.append("xdcr_p2p")
        if from_host and not placed:
            placed.append("other")
        for role in placed:
            roles[role].append(event)
    return roles


class XDCRIPCBase(IPCMixin, XDCRCRLBase):

    # Conf defaults for ipc_src / ipc_dest. A class testing the other
    # direction overrides these rather than every one of its conf rows.
    IPC_SRC_DEFAULT = "on"
    IPC_DEST_DEFAULT = "default"

    # IPCMixin comes first in the MRO, so its no-argument
    # _disable_client_cert_auth would shadow the CRL fixture's, which
    # _restore_joinable_state calls with a RestConnection -- every setUp
    # would die on a TypeError before the clusters were even built.
    _disable_client_cert_auth = XDCRCRLBase._disable_client_cert_auth

    # Borrowed from the CRL suite, not copied: both test classes convert the
    # C1 -> C2 reference to full encryption (the Remote class for REF-1 and
    # REF-2, the Local class for RT-7). They need only XDCRCRLBase state,
    # plus the `remote_ref_name` _setup_full_encryption_replication sets.
    _discover_remote_ref = XDCRCRLRemoteTests._discover_remote_ref
    _discover_remote_ref_name = XDCRCRLRemoteTests._discover_remote_ref_name
    _target_trust_certificate = XDCRCRLRemoteTests._target_trust_certificate
    _convert_reference_to_full_encryption = (
        XDCRCRLRemoteTests._convert_reference_to_full_encryption)
    _setup_full_encryption_replication = (
        XDCRCRLRemoteTests._setup_full_encryption_replication)
    # A static method there. Read through the class it comes back as a plain
    # function, which would bind to the instance here.
    _pem_str = staticmethod(XDCRCRLRemoteTests._pem_str)

    def setUp(self):
        super(XDCRIPCBase, self).setUp()
        # Recorded before the try: the except path restores from it.
        self._ipc_initial = {}
        try:
            # The attributes IPCMixin's helpers read. Not _ipc_setup(): it
            # trusts a second CA, and its teardown turns client-certificate
            # auth off under the CRL fixture.
            self.crl_utils = self.crl
            self._temp_pem_files = []
            self._rbac_users = []
            self._internal_cert_paths = {}
            # {node.ip: substrings or compiled patterns} that node's
            # failure-marker scan also ignores; only a test that stops a node
            # sets any.
            self._scan_excludes = {}
            # (node, address) of every blackhole route blackhole_between
            # added and has not seen removed. Its existence also tells the
            # restore path's later calls from setUp's (see
            # _sweep_blackholes_if_due).
            self._blackholes = []
            # {spare.ip: record} of each spare put in the state a join
            # through the client-certificate path starts from and not yet
            # undone (prepare_spare_for_cert_join, undo_spare_join).
            self._spare_joins = {}
            # A row that died, or whose `finally` failed, may have left a
            # 30 s rotation interval behind: no row may start on it.
            self._on_each_cluster("put back a rotation interval a row left",
                                  self._restore_leaked_rotation_interval)

            for cluster in self._ipc_clusters():
                self._ipc_initial[cluster.get_name()] = (
                    self.ipc_is_pinned(cluster), self.ipc_get(cluster))
            self.log.info("{0} at setUp, (pinned, value) per cluster: "
                          "{1}".format(self.IPC_SETTING, self._ipc_initial))
            # The pin is restored as found, so a leaked one would otherwise
            # outlive this test without a word.
            pinned = sorted(name for name, (was_pinned, _)
                            in self._ipc_initial.items() if was_pinned)
            if pinned:
                self._log_warning(
                    "{0} is already pinned at setUp on {1}: it no longer "
                    "follows cluster compat there, and this test restores it "
                    "pinned. {2}".format(IPC_CONFIG_KEY, ", ".join(pinned),
                                         PINNED_HOW))

            state = self._input.param("client_cert_state", "hybrid")
            for cluster in self._ipc_clusters():
                if self.client_cert_state(cluster) != state:
                    self.set_client_cert_state(cluster, state)

            self._apply_ipc_param(self.src_cluster, self._input.param(
                "ipc_src", self.IPC_SRC_DEFAULT))
            self._apply_ipc_param(self.dest_cluster, self._input.param(
                "ipc_dest", self.IPC_DEST_DEFAULT))

            for cluster in self._ipc_clusters():
                self.assert_internal_certs_in_play(cluster)

            # The goxdcr log window starts here and covers the whole test
            # body. Establishing the baseline above (node encryption,
            # clientCertAuth) is outside it.
            for cluster in self._ipc_clusters():
                self.reset_p2p_log_window(cluster)
            self._test_started_utc = self._since_by_node[self.src_master.ip]

            # A refused peer certificate leaves no trace anywhere a test
            # looks: ns_server retries the replica stream about every 5 s
            # and only memcached.log says why. Two retries' worth of window
            # makes a refusal certain to have been logged.
            time.sleep(2 * REPLICA_RETRY_SECONDS + 2)
            self.assert_no_peer_cert_refusals()
        except Exception:
            # unittest skips tearDown when setUp raises: a setting left
            # pinned here would become the NEXT test's recorded baseline,
            # and an encrypted fleet fails the next test's cluster join.
            try:
                self._restore_ipc_settings()
            finally:
                self._restore_joinable_state()
            raise

    def tearDown(self):
        # Nested like XDCRCRLBase.tearDown: each step, and then the base
        # teardown, runs whatever the step before it raised.
        try:
            # First: the restores below go through the cluster. With a node
            # left at strict, or cut off from its peers by a blackhole
            # route, each would spend its timeout and fail, and the setting
            # would stay pinned into the next row.
            self._restore_network_state()
        finally:
            try:
                self._on_each_cluster(
                    "put clientCertAuth back to hybrid",
                    lambda cluster: self.set_client_cert_state(cluster,
                                                               "hybrid"))
            finally:
                try:
                    # The backstop to a test's own `finally`.
                    self._on_each_cluster(
                        "put back a rotation interval this test left",
                        self._restore_leaked_rotation_interval)
                finally:
                    try:
                        self._restore_ipc_settings()
                    finally:
                        try:
                            self._cleanup_temp_pem_files()
                        finally:
                            super(XDCRIPCBase, self).tearDown()

    def _restore_joinable_state(self):
        """XDCRCRLBase's, after _restore_network_state: that restore
        reaches a node only on its plain REST port, which
        clusterEncryptionLevel strict closes to this host, and joins need
        the nodes to reach each other. Each step runs whatever the one
        before it raised (see `_each_restore`)."""
        self._each_restore((
            ("restore the network between the nodes",
             self._restore_network_state),
            ("restore the CRL fixture's joinable state",
             super(XDCRIPCBase, self)._restore_joinable_state)))

    def _restore_network_state(self):
        """Best effort, on every node in the ini, before anything else is
        restored: blackhole routes left between them are removed (see
        _sweep_blackholes_if_due), then any node left at
        clusterEncryptionLevel strict is reopened, and Couchbase is started
        on any node a killed row left it stopped on. Runs before
        super().setUp() too, so it needs nothing but the ini and the
        log."""
        self._each_restore((
            ("remove stale blackhole routes", self._sweep_blackholes_if_due),
            ("reopen nodes left at strict or stopped",
             self._reopen_strict_nodes)))

    def _sweep_blackholes_if_due(self):
        """_remove_stale_blackholes, when it can find anything. setUp's
        call comes before setUp creates `self._blackholes`: this test has
        added nothing, but a run that died mid-partition may have, so every
        node is swept. A later call -- the top of tearDown, the CRL
        restore's at tearDown -- finds the record: empty, nothing of this
        test's is left and no connection is opened; not empty, a route of
        this test's was never seen removed, and every node is swept. The
        CRL fixture's own failure path runs before the record exists, so
        it sweeps every node again (a few SSH sessions, harmless)."""
        recorded = getattr(self, "_blackholes", None)
        if recorded is None or recorded:
            self._remove_stale_blackholes()

    def _reopen_strict_nodes(self):
        """Best effort, on every node in the ini: a node whose plain REST
        port takes no connection from this host while its TLS one does is
        set back to clusterEncryptionLevel all over HTTPS. RT-7 leaves C1 so
        when its own restore fails, or when the process dies inside the
        strict window, where no `finally` runs; then neither this test's
        tearDown nor any later setUp could reach C1. A node that takes no
        connection on either REST port gets Couchbase started instead
        (_start_if_stopped). Runs before super().setUp() too, so it needs
        nothing but the ini and the log. A failure is logged like the CRL
        restore's (see `_log_warning_unless_bug`), never raised; a bug in
        our own call is, once every node has been tried."""
        self._each_restore(
            ("check or reopen the plain REST port of {0}".format(
                getattr(server, "ip", server)),
             lambda server=server: self._reopen_if_strict(server))
            for server in TestInputSingleton.input.servers)

    def _reopen_if_strict(self, server):
        """_reopen_strict_nodes for one ini node."""
        plain = int(server.port or CbServer.port)
        tls = int(CbServer.ssl_port_map.get(str(plain), CbServer.ssl_port))
        # A node at strict refuses a plain connect from another host rather
        # than accepting it and refusing the request (8.5.0-1510: a C1 left
        # at strict by a killed RT-7 refused 8091 from the test host and took
        # 18091; the next setUp reopened it).
        if port_open(server.ip, plain):
            return
        if not port_open(server.ip, tls):
            self._start_if_stopped(server, plain, tls)
            return
        https_before = CbServer.use_https
        CbServer.use_https = True
        try:
            # A node at strict takes `all` over its TLS port while its
            # cluster peers are at strict too (8.5.0-1510: through node-1 of
            # a two-node C1, read back and 8091 open again within about 1 s;
            # the level is the cluster's, so node-2 needed nothing more).
            self._set_encryption_level_through(
                [server], "all", REOPEN_WAIT,
                "the cluster of {0}".format(server.ip))
        finally:
            CbServer.use_https = https_before
        deadline = time.time() + REOPEN_WAIT
        while not port_open(server.ip, plain) and time.time() < deadline:
            time.sleep(2)
        self._log_warning(
            "IPC-FACT RT-7: {0} took connections on {1} but not on {2}, "
            "so clusterEncryptionLevel was set back to all over HTTPS; {2} "
            "{3}".format(server.ip, tls, plain,
                         "accepts again" if port_open(server.ip, plain)
                         else "still refuses {0}s on".format(REOPEN_WAIT)))

    def _start_if_stopped(self, server, plain, tls):
        """The backstop to a stop's `finally`, which a killed row never
        ran: `server` takes no connection from this host on its REST ports
        `plain` and `tls`. When its SSH port does not answer either, it is
        left alone (logged). When Couchbase runs there (beam.smp), it is
        not started and nothing is waited for: an `IPC-FACT CB-STOPPED`
        warning says it was only slow to answer. Otherwise Couchbase is
        started there once over a fresh connection and a REST port waited
        for, COUCHBASE_START_WAIT s at most, with an `IPC-FACT CB-STOPPED`
        warning either way. When the process lived, the test's own
        `finally` ran before this (setUp's call follows the row before;
        tearDown's, the test body). Not _wait_couchbase_answering: it
        opens a shell of its own, with no way to fail softly, and waits up
        to 300 s. A failed start raises for the restore step to log
        (start_couchbase's sys.exit as a RuntimeError)."""
        # A node whose Couchbase is stopped refuses both REST ports at once,
        # rather than letting each connect time out (8.5.0-1510, run phase
        # 2b: after `systemctl stop` on node-2, node-1's plain probe and
        # node-2's two REST probes and SSH probe took 2.2 s together, less
        # than one PORT_PROBE_TIMEOUT; either way it reads as closed).
        if not self._ssh_port_open(server, "Couchbase is not started there, "
                                           "though it takes no connection on "
                                           "{0} or {1}".format(plain, tls)):
            return
        label = ("IPC-FACT CB-STOPPED: {0} took no connection on {1} or {2} "
                 "while its SSH port answered".format(server.ip, plain, tls))
        # start_couchbase does nothing where Couchbase runs: a node only slow
        # to answer is said to be so, not started.
        if on_fresh_shell(server, "check whether Couchbase runs",
                          lambda shell: shell.is_couchbase_running()):
            self._log_warning("{0}: Couchbase runs there (beam.smp), so it "
                              "was only slow to answer; not started".format(
                                  label))
            return
        started = time.time()
        try:
            self._start_couchbase_service(server)
        except Exception as error:
            self._log_warning("{0}: starting Couchbase there failed: {1}: "
                              "{2}".format(label, type(error).__name__,
                                           error))
            raise
        except SystemExit as error:
            self._log_warning("{0}: starting Couchbase there gave up: "
                              "{1}".format(label, error))
            raise RuntimeError("start_couchbase gave up on {0}: {1}".format(
                server.ip, error)) from error
        deadline = started + COUCHBASE_START_WAIT
        while time.time() < deadline:
            if port_open(server.ip, plain) or port_open(server.ip, tls):
                self._log_warning("{0}: Couchbase started there, a REST port "
                                  "accepting {1:.0f}s later".format(
                                      label, time.time() - started))
                return
            time.sleep(2)
        self._log_warning("{0}: Couchbase started there, but no REST port "
                          "accepts {1}s later".format(label,
                                                      COUCHBASE_START_WAIT))

    def _remove_stale_blackholes(self):
        """Best effort, on every node in the ini: any blackhole route to an
        address another ini node's name resolves to there is removed. A
        test removes its own routes in a `finally`; this catches the ones a
        run that died left, before the clusters are built again. Bounded:
        a node whose SSH port takes no connection within
        PORT_PROBE_TIMEOUT s is skipped with a warning, and every command
        has ROUTE_COMMAND_TIMEOUT. A failure is logged, a bug in our own
        call raised once every node has been tried."""
        servers = list(TestInputSingleton.input.servers)
        self._each_restore(
            ("remove stale blackhole routes on {0}".format(
                getattr(server, "ip", server)),
             lambda server=server: self._remove_stale_blackholes_on(
                 server, [other.ip for other in servers
                          if other.ip != server.ip]))
            for server in servers)

    def _remove_stale_blackholes_on(self, server, names):
        """_remove_stale_blackholes for `server`; `names`, the other ini
        nodes'. Resolving them is skipped when `server` has no blackhole
        route at all, the case when nothing is wrong. Routes it leaves in
        place -- to no address `names` resolve to there -- are warned."""
        if not self._ssh_port_open(server, "its blackhole routes are not "
                                           "swept"):
            return

        def sweep(shell):
            routes = self._listed_blackholes(shell, server)
            if not routes:
                return [], [], []
            # No other node: getent with no name would list every host.
            peers = set(self._resolve_on(shell, names)) if names else set()
            ours = [address for address in routes if address in peers]
            remaining = self._delete_blackhole_routes(shell, server, ours)
            return ([address for address in ours if address not in remaining],
                    [address for address in ours if address in remaining],
                    [address for address in routes if address not in peers])

        removed, stuck, left = on_fresh_shell(
            server, "remove stale blackhole routes", sweep)
        if removed:
            self._log_warning("removed blackhole route(s) to {0} on {1}, "
                              "left by an earlier test or run".format(
                                  removed, server.ip))
            # Before setUp there is no record yet.
            self._blackholes = [
                route for route in getattr(self, "_blackholes", [])
                if route[0].ip != server.ip or route[1] not in removed]
        if stuck:
            self._log_warning("{0} still lists blackhole route(s) to {1} "
                              "after deleting them".format(server.ip, stuck))
        if left:
            self._log_warning("{0} has blackhole route(s) to {1}, to no "
                              "address the other ini nodes' names resolve to "
                              "there: left in place".format(server.ip, left))

    def _ssh_port_open(self, server, consequence):
        """Whether `server` takes a TCP connection on SSH_PORT within
        PORT_PROBE_TIMEOUT s; when it does not, a warning says so and what
        that means (`consequence`)."""
        if port_open(server.ip, SSH_PORT):
            return True
        self._log_warning("{0} takes no connection on its SSH port {1} within "
                          "{2}s: {3}".format(server.ip, SSH_PORT,
                                             PORT_PROBE_TIMEOUT, consequence))
        return False

    def _listed_blackholes(self, shell, server):
        """The host blackhole routes `server` lists, IPv4 then IPv6. Each
        command runs under ROUTE_COMMAND_TIMEOUT and with no wait for its
        exit status (paramiko's has no timeout): a stalled one raises, the
        environment's failure. `ip -4` writing to stderr raises too, so a
        failed listing never reads as no route; `ip -6` is refused on a
        guest with IPv6 off and is only logged."""
        routes = []
        for family in ("-4", "-6"):
            command = "ip {0} route show type blackhole".format(family)
            output, error = shell.execute_command(
                command, timeout=ROUTE_COMMAND_TIMEOUT)
            if error and family == "-4":
                raise RuntimeError("{0}: `{1}` failed: {2}".format(
                    server.ip, command, error))
            if error:
                self.log.info("{0}: `{1}`: {2}".format(server.ip, command,
                                                       error))
            routes.extend(parse_blackhole_routes(output))
        return routes

    def _delete_blackhole_routes(self, shell, server, addresses):
        """`ip route del blackhole` each of `addresses` on `server`, then
        the set of them it still lists: removal is judged by the listing,
        not by an exit code (see _listed_blackholes)."""
        if not addresses:
            return set()
        for address in addresses:
            shell.execute_command(blackhole_route_command("del", address),
                                  timeout=ROUTE_COMMAND_TIMEOUT)
        return set(addresses) & set(self._listed_blackholes(shell, server))

    # ---- partitions -------------------------------------------------------

    @staticmethod
    def _resolve_on(shell, names):
        """Every address `names` resolve to on the node of `shell`, in
        order, IPv4 and IPv6. Through getent ahosts: the system resolver,
        which a connect by name goes through."""
        output, _ = shell.execute_command(
            "getent ahosts {0}".format(" ".join(shlex.quote(name)
                                                for name in names)),
            timeout=ROUTE_COMMAND_TIMEOUT)
        return parse_getent_addresses(output)

    def _resolve_each_on(self, server, names):
        """Every address `names` resolve to on `server`, in order and each
        once, over a fresh connection; fails the test naming every one of
        `names` that resolves to none there. One getent per name: from one
        getent for several, a name that resolves to nothing cannot be told
        apart. Judged by the output, a name with no address printed, not by
        getent's exit code: get_exit_code's wait for it has no bound."""
        resolved = on_fresh_shell(
            server, "resolve names",
            lambda shell: {name: self._resolve_on(shell, [name])
                           for name in names})
        unresolved = [name for name in names if not resolved[name]]
        if unresolved:
            self.fail("{0}: {1} resolve to no address there (getent ahosts "
                      "printed none): no blackhole route was added".format(
                          server.ip, unresolved))
        found = []
        for name in names:
            for address in resolved[name]:
                if address not in found:
                    found.append(address)
        return found

    def _run_checked(self, shell, server, command, what):
        """`command`'s output on `shell`, a connection to `server`; fails
        the test, naming `what`, when it exits non-zero. The timeout bounds
        the reads only: execute_command waits for the exit status first,
        and paramiko's wait for it has none."""
        output, error, code = shell.execute_command(
            command, get_exit_code=True, timeout=ROUTE_COMMAND_TIMEOUT)
        if code:
            self.fail("{0}: could not {1}: `{2}` exited {3}: {4}".format(
                server.ip, what, command, code, error))
        return output

    def _addresses_to_spare(self, shell, server):
        """The addresses no blackhole route on `server` may take: its own,
        this test host's as the SSH connection shows it, and its default
        gateways. A blackhole on any of them would cut the node off from
        this host, which must keep reaching every node."""
        spared = parse_own_addresses(self._run_checked(
            shell, server, "ip -o addr show", "list its addresses"))
        client = self._run_checked(shell, server, 'echo "$SSH_CONNECTION"',
                                   "read this host's address")
        fields = str(client[0]).split() if client else []
        host = _address(fields[0]) if fields else None
        if host is None:
            self.fail("{0}: no client address in SSH_CONNECTION ({1!r}), so "
                      "this host's address cannot be spared".format(
                          server.ip, client))
        spared.add(host)
        spared |= parse_gateways(self._run_checked(
            shell, server, "ip -4 route show default", "list its gateways"))
        # a guest with IPv6 off refuses this, and has no IPv6 gateway
        output, _ = shell.execute_command("ip -6 route show default",
                                          timeout=ROUTE_COMMAND_TIMEOUT)
        return spared | parse_gateways(output)

    def _blackhole_on(self, server, targets, addresses):
        """On `server`, a blackhole route for every one of `addresses`,
        what `targets`' names resolve to there (_resolve_each_on); each is
        recorded on the test, once, before it is added, so a route whose
        reply was lost is still removed. The add is `ip route replace`, so
        a transport retry of this whole action finds its own route and goes
        on."""
        names = [target.ip for target in targets]

        def add(shell):
            spared = self._addresses_to_spare(shell, server)
            unsafe = [address for address in addresses
                      if _address(address) in spared
                      or _address(address).is_loopback
                      or _address(address).is_link_local
                      or _address(address).is_multicast
                      or _address(address).is_unspecified]
            if unsafe:
                self.fail("{0}: {1} resolve there to {2}, of which {3} is the "
                          "node's own, this host's, a gateway's or no unicast "
                          "address: no blackhole route was added".format(
                              server.ip, names, addresses, unsafe))
            for address in addresses:
                if (server.ip, address) not in {
                        (host.ip, recorded)
                        for host, recorded in self._blackholes}:
                    self._blackholes.append((server, address))
                # `ip route replace blackhole` adds the route on the guests'
                # iproute2 (ROT-4, TOP-5). Over a route already there
                # (iproute2's documented replace): not exercised on
                # 8.5.0-1510.
                self._run_checked(shell, server,
                                  blackhole_route_command("replace", address),
                                  "add a blackhole route")
            return addresses

        added = on_fresh_shell(server, "add blackhole routes", add)
        self.log.info("blackhole route(s) on {0} to {1}: {2}".format(
            server.ip, names, added))

    def blackhole_between(self, node, peers):
        """Cut `node` off from `peers`, both ways, with blackhole routes
        (iproute2; the guests have no firewall tool): on `node` to every
        address each peer's name resolves to there, and on each peer to
        node's. The proof the block took is the same connects, on the p2p
        port, both ways, getting through before the routes and failing
        after them: a failure alone could be a refusal or a name that does
        not resolve. Returns those connects, (before, after). Undo with
        remove_blackhole_between in a `finally`; the restore path removes
        whatever is left."""
        before = self.assert_tcp_reachability(node, peers, reachable=True)
        # Every name resolved where it is routed before any route is added:
        # one that resolves to nothing fails the partition by name, rather
        # than leaving it half made for the connects to catch.
        cuts = [(node, peers)] + [(peer, [node]) for peer in peers]
        planned = [(server, targets, self._resolve_each_on(
                       server, [target.ip for target in targets]))
                   for server, targets in cuts]
        for server, targets, addresses in planned:
            self._blackhole_on(server, targets, addresses)
        after = self.assert_tcp_reachability(node, peers, reachable=False)
        self.assertEqual(sorted(before), sorted(after),
                         "the connects after the routes are not the ones "
                         "made before them")
        return before, after

    def remove_blackhole_between(self, node, peers):
        """Best effort: delete every route blackhole_between recorded on
        `node` and on `peers`, each whatever the others did. A route still
        listed after its delete is logged, not raised -- a bug in our own
        call is, once all have been tried -- and stays recorded, so the
        restore path at tearDown sweeps every node. Says nothing of
        whether the nodes connect again: assert_tcp_reachability does."""
        hosts = {server.ip: server for server in [node] + list(peers)}
        by_host = {}
        for server, address in self._blackholes:
            if server.ip in hosts:
                by_host.setdefault(server.ip, []).append(address)
        self._each_restore(
            ("remove the blackhole routes on {0}".format(ip),
             lambda ip=ip: self._delete_blackholes(hosts[ip], by_host[ip]))
            for ip in by_host)

    def _delete_blackholes(self, server, addresses):
        """remove_blackhole_between on `server`, for `addresses`: what the
        listing no longer shows leaves the record."""
        if not self._ssh_port_open(server, "its blackhole routes stay "
                                           "recorded for tearDown's sweep"):
            return
        remaining = on_fresh_shell(
            server, "remove blackhole routes",
            lambda shell: self._delete_blackhole_routes(shell, server,
                                                        addresses))
        gone = [address for address in addresses if address not in remaining]
        self._blackholes = [route for route in self._blackholes
                            if route[0].ip != server.ip
                            or route[1] not in gone]
        if gone:
            self.log.info("removed the blackhole route(s) to {0} on "
                          "{1}".format(gone, server.ip))
        if remaining:
            self._log_warning("{0} still lists blackhole route(s) to {1} "
                              "after deleting them".format(
                                  server.ip, sorted(remaining)))

    def tcp_connect(self, source, target, port):
        """(connected, exit code, milliseconds, stderr) of a TCP connect
        from `source` to `target`'s name on `port`, made on `source` over
        SSH (CONNECT_PROBE). Fails the test when the probe itself did not
        run, so a broken probe never reads as a blocked port."""
        output, error, code = on_fresh_shell(
            source, "probe a TCP connect",
            lambda shell: shell.execute_command(
                connect_probe_command(target.ip, port), get_exit_code=True,
                timeout=PARTITION_PROBE_TIMEOUT + ROUTE_COMMAND_TIMEOUT))
        if code not in (CONNECT_OPEN, CONNECT_FAILED, CONNECT_TIMED_OUT):
            self.fail("{0}: the TCP connect probe to {1}:{2} did not run "
                      "(exit {3}): {4} {5}".format(source.ip, target.ip, port,
                                                   code, output, error))
        took = str(output[-1]).strip() if output else ""
        return (code == CONNECT_OPEN, code,
                int(took) if took.isdigit() else None,
                " ".join(str(line) for line in error or []))

    def assert_tcp_reachability(self, node, peers, reachable):
        """Each of `peers` connects to `node` on the p2p port and `node` to
        each of them -- or, `reachable` False, none of those connects gets
        through. Returns {"<from> -> <to>:<port>": (exit code,
        milliseconds, stderr)}."""
        port = self.MGMT_SSL_PORT
        seen, wrong = {}, []
        for peer in peers:
            for source, target in ((peer, node), (node, peer)):
                connected, code, took, error = self.tcp_connect(
                    source, target, port)
                key = "{0} -> {1}:{2}".format(source.ip, target.ip, port)
                seen[key] = (code, took, error)
                if connected != reachable:
                    wrong.append("{0} exit {1} after {2} ms {3}".format(
                        key, code, took, error))
        self.assertFalse(
            wrong, "expected every connect to {0}, but: {1}".format(
                "get through" if reachable else "fail (the partition)",
                "; ".join(wrong)))
        self.log.info("TCP connects, (exit code, ms, stderr): {0}".format(
            seen))
        return seen

    def _ipc_clusters(self):
        return (self.src_cluster, self.dest_cluster)

    def _on_each_cluster(self, what, action):
        """Best-effort `action(cluster)` on both clusters: a failure on one
        is logged and the other still runs. A bug in our own call (see
        `_log_warning_unless_bug`) is re-raised, but only after both."""
        self._each_restore(
            ("{0} on {1}".format(what, cluster.get_name()),
             lambda cluster=cluster: action(cluster))
            for cluster in self._ipc_clusters())

    def _each_restore(self, steps):
        """Best effort, for a restore path: every `(what, step)` of `steps`
        runs, whatever the ones before it raised. A failure is logged as
        `could not <what>`, unless it is a bug in our own call (see
        `_log_warning_unless_bug`): the first such is raised once every
        step has run."""
        bug = None
        for what, step in steps:
            try:
                step()
            except Exception as error:
                try:
                    self._log_warning_unless_bug(
                        "could not {0}: {1}".format(what, error), error)
                except Exception as raised:
                    bug = bug or raised
        if bug is not None:
            raise bug

    def undo_after_test(self, failed, steps):
        """For a test's `finally`: every `(what, step)` of `steps` runs,
        whatever the ones before it raised. When the test had `failed`
        already, each error is logged, so that none can replace the test's
        own failure; otherwise the first is raised once every step has
        run, and any later one logged."""
        first = None
        for what, step in steps:
            try:
                step()
            except Exception as error:
                if failed or first is not None:
                    self.log.error("could not {0}{1}: {2}: {3}".format(
                        what, " after the test failed" if failed
                        else " either", type(error).__name__,
                        str(error)[:300]))
                else:
                    first = error
        if first is not None:
            raise first

    def _apply_ipc_param(self, cluster, value):
        if value not in IPC_PARAM_VALUES:
            self.fail("{0}: expected one of {1}, got {2!r}".format(
                cluster.get_name(), sorted(IPC_PARAM_VALUES), value))
        wanted = IPC_PARAM_VALUES[value]
        # A POST pins the key even when it writes the value already
        # reported (MB-74433), so only write when the value must change.
        if wanted is not None and self.ipc_get(cluster) != wanted:
            self.ipc_set(cluster, wanted)

    def _restore_ipc_settings(self):
        def restore(cluster):
            if cluster.get_name() in self._ipc_initial:
                self.ipc_restore(cluster)
        self._on_each_cluster("restore {0}".format(self.IPC_SETTING), restore)

    def _nodes_now(self, cluster, nodes=None):
        """{node.ip: that node's own clock, now} for `cluster`'s nodes, or
        for `nodes` -- per node, see `_read_node_started_utc`."""
        return {node.ip: self._read_node_started_utc(RestConnection(node))
                for node in (nodes if nodes is not None
                             else cluster.get_nodes())}

    def reset_p2p_log_window(self, cluster):
        """Restart this test's goxdcr log window on `cluster`'s nodes, now.

        For a test whose own action is expected to log p2p errors (a node
        going down): every later count on these nodes, the failure-marker
        scan included, then starts after that action.
        """
        self._since_by_node.update(self._nodes_now(cluster))

    def record_and_reset_p2p_log_window(self, cluster, measurement, what,
                                        judge_causes=True):
        """reset_p2p_log_window, after logging what the reset hides: each
        node's p2p failure-marker lines since its window began, and the
        distinct causes goxdcr names on its hidden checkpoint-pull lines
        (P2P_PULL_CAUSE_AFTER), trimmed, on `IPC-FACT <measurement>: <what>,
        ...` lines.

        A node whose goxdcr or Couchbase restarted logs that pair once, for
        goxdcr's start-up race (BENIGN_PULL_MERGE_CAUSES). The marker is
        generic and an authentication failure logs it too, so a hidden
        P2P_PULL_MERGE_FAILED line with any other cause fails the row, once
        every node is logged and the window reset. With
        judge_causes=False, for a window whose failed exchanges the test
        tolerates and bounds (RT-6's convergence after a clientCertAuth
        move, TOP-4's gap between a spare's add and its rebalance), every
        cause is still logged and none fails the row. The counts of the
        other markers are logged, not asserted.

        The new window's clocks are read first, and every count here ends
        there (`until`, which excludes a line at that instant, where the
        new window's `since` includes it): what the reset hides is exactly
        what was counted and judged, and a line logged while these reads
        run falls in the new window, where the next marker scan judges
        it."""
        now = self._nodes_now(cluster)
        unexplained = {}
        for node in cluster.get_nodes():
            since = self._since_for(node)
            counts = self.marker_counts(node, since, until=now[node.ip])
            causes = {marker: self._pull_causes(node, marker, since,
                                                until=now[node.ip])
                      for marker in P2P_PULL_CAUSE_AFTER if counts[marker]}
            self._fact(measurement, "{0}, {1} before its log window was "
                                    "reset, per failure marker: {2}; causes "
                                    "on the hidden checkpoint-pull lines: "
                                    "{3}".format(
                                        what, node.ip, counts,
                                        {marker: self._shown_causes(found)
                                         for marker, found in causes.items()}))
            other = {cause: lines for cause, lines in causes.get(
                         P2P_PULL_MERGE_FAILED, {}).items()
                     if not benign_pull_merge_cause(cause)}
            if other and judge_causes:
                unexplained[node.ip] = self._shown_causes(other)
        self._since_by_node.update(now)
        self.assertFalse(unexplained, "{0}, {1}: a `{2}` line the reset hid "
                                      "names a cause other than "
                                      "BENIGN_PULL_MERGE_CAUSES, which an "
                                      "authentication failure could be: "
                                      "{3}".format(measurement, what,
                                                   P2P_PULL_MERGE_FAILED,
                                                   unexplained))

    def _pull_causes(self, node, marker, since, until=None):
        """{cause: lines} of the `marker` lines (a P2P_PULL_CAUSE_AFTER key)
        `node` logged from `since`, before `until` if given, Prometheus
        scrape lines left out; a line with no readable cause counts under
        None."""
        causes = {}
        for line in goxdcr_log_count(node, marker, since=since, until=until,
                                     exclude=PROMETHEUS_SCRAPE_PATH,
                                     lines=True):
            cause = p2p_pull_cause(line, marker)
            causes[cause] = causes.get(cause, 0) + 1
        return causes

    def _shown_causes(self, causes):
        """{cause, trimmed for a log line: lines} of `causes` (from
        _pull_causes); a cause holding a PEM is withheld."""
        shown = {}
        for cause, lines in causes.items():
            text = ("<no cause in the line>" if cause is None else
                    self._loggable_error(cause)[:P2P_CAUSE_SHOWN])
            shown[text] = shown.get(text, 0) + lines
        return shown

    # ---- the setting -------------------------------------------------------

    def _ipc_values(self, cluster, nodes=None):
        """{node.ip: the setting as that node reports it}, for every node
        of `cluster` or for `nodes`."""
        return {node.ip: self.get_ipc_setting(rest=RestConnection(node))
                for node in (nodes if nodes is not None
                             else cluster.get_nodes())}

    def ipc_get(self, cluster):
        """The setting as `cluster` reports it, read on every node."""
        values = self._ipc_values(cluster)
        self.assertEqual(
            1, len(set(values.values())),
            "{0} disagrees across {1}'s nodes: {2}".format(
                self.IPC_SETTING, cluster.get_name(), values))
        return values[cluster.get_master_node().ip]

    def _wait_for_ipc_value(self, cluster, expected, timeout=30,
                            interval=2, nodes=None):
        """ns_config reaches a peer asynchronously, so a read straight after
        a write on the master can still see the old value there. Read on
        every node of `cluster`, or on `nodes`: a stopped node answers
        nothing."""
        deadline = time.time() + timeout
        while True:
            values = self._ipc_values(cluster, nodes)
            if all(value == expected for value in values.values()):
                return
            if time.time() >= deadline:
                self.fail("{0} on {1} did not settle at {2} within {3}s: "
                          "{4}".format(self.IPC_SETTING, cluster.get_name(),
                                       expected, timeout, values))
            time.sleep(interval)

    def ipc_set(self, cluster, enabled, nodes=None):
        """Write the setting through `cluster`'s master and wait until every
        node of `cluster`, or of `nodes`, reads it back."""
        self.set_ipc_setting(
            enabled, rest=RestConnection(cluster.get_master_node()))
        self._wait_for_ipc_value(cluster, enabled, nodes=nodes)
        self.log.info("{0}={1} on {2}".format(
            self.IPC_SETTING, enabled, cluster.get_name()))

    def _ns_config_search(self, cluster):
        """ns_config's raw answer for the key on `cluster`: `false`, or
        `{value,...}` when it is stored."""
        rest = RestConnection(cluster.get_master_node())
        status, content = rest.diag_eval(
            "ns_config:search(ns_config:latest(), {0}).".format(
                IPC_CONFIG_KEY), print_log=False)
        self.assertTrue(status, "diag/eval ns_config:search failed on {0}: "
                                "{1}".format(cluster.get_name(), content))
        return str(content).strip()

    def ipc_is_pinned(self, cluster):
        """True when the key is stored in ns_config. Unpinned, the value is
        derived from cluster compat on every read; GET /internalSettings
        cannot tell the two apart."""
        answer = self._ns_config_search(cluster)
        if answer == "false":
            return False
        if answer.startswith("{value,"):
            return True
        self.fail("unexpected ns_config:search answer for {0} on {1}: "
                  "{2!r}".format(IPC_CONFIG_KEY, cluster.get_name(), answer))

    def ipc_restore(self, cluster, initial=None):
        """Back to the state recorded in setUp, pinned or not; or, given
        `initial` ((pinned, value), as read from a StandaloneNode spare), to
        that.

        Unlike IPCMixin._restore_ipc_setting, which POSTs the old value back
        and so leaves the key pinned (MB-74433): an unpinned key is deleted
        from ns_config, the only way back to the derived default.
        """
        was_pinned, value = (self._ipc_initial[cluster.get_name()]
                             if initial is None else initial)
        if was_pinned:
            if (not self.ipc_is_pinned(cluster)
                    or self.ipc_get(cluster) != value):
                self.ipc_set(cluster, value)
            return
        if self.ipc_is_pinned(cluster):
            rest = RestConnection(cluster.get_master_node())
            status, content = rest.diag_eval(
                "ns_config:delete({0}).".format(IPC_CONFIG_KEY),
                print_log=False)
            self.assertTrue(status, "diag/eval ns_config:delete failed on "
                                    "{0}: {1}".format(cluster.get_name(),
                                                      content))
        self.assertFalse(
            self.ipc_is_pinned(cluster),
            "{0} is still pinned on {1} after deleting it".format(
                IPC_CONFIG_KEY, cluster.get_name()))
        # Unpinned at setUp, the recorded value WAS the derived one.
        self._wait_for_ipc_value(cluster, value)

    # ---- client certificates ------------------------------------------------

    def set_client_cert_state(self, cluster, state):
        self._enable_client_cert_auth(
            state=state, prefixes=CLIENT_CERT_PREFIXES,
            rest=RestConnection(cluster.get_master_node()))
        actual = self.client_cert_state(cluster)
        self.assertEqual(
            state, actual, "clientCertAuth on {0} reads back {1!r} after "
                           "setting {2!r}".format(cluster.get_name(), actual,
                                                  state))
        self.log.info("clientCertAuth={0} on {1}".format(
            state, cluster.get_name()))

    def require_hybrid(self, cluster, reason):
        """Fail unless `cluster` is at clientCertAuth hybrid, a test's own
        precondition: `reason` says why the test needs it, and the message
        names the conf value that gives it."""
        state = self.client_cert_state(cluster)
        if state != "hybrid":
            self.fail("clientCertAuth is {0!r} on {1}: {2} Run this test "
                      "with client_cert_state=hybrid.".format(
                          state, cluster.get_name(), reason))

    def internal_cert_paths(self, node):
        """PEM files of the internal client cert installed on `node`."""
        if node.ip not in self._internal_cert_paths:
            cert, key, _ = self.internal_certs[node.ip]
            self._internal_cert_paths[node.ip] = (
                self._write_temp_pem(self.crl.cert_to_pem(cert)),
                self._write_temp_pem(self.crl.key_to_pem(key)))
        return self._internal_cert_paths[node.ip]

    def forge_internal_cert(self, cluster, cn=None):
        """Internal SAN, signed by `cluster`'s own CA, under CN `cn`: by
        default an unrelated one mapped to no user."""
        if cn is None:
            return self.generate_forged_internal_cert(*self.ca_for(cluster))
        return self.generate_forged_internal_cert(*self.ca_for(cluster),
                                                  cn=cn)

    def p2p_probe(self, node, cert_path, key_path, auth=None, path=P2P_PATH):
        """POST `{}` to `path` on `node`'s TLS port; the default is
        /xdcr/p2pCommunications, the request goxdcr's P2PSend makes.
        auth=None presents the certificate alone."""
        return self.mtls_request(
            cert_path, key_path, path=path, server=node, auth=auth,
            method="POST", data="{}",
            headers={"Content-Type": "application/json"})

    def _p2p_probe_past_tls(self, node, cert_path, key_path, auth=None,
                            path=P2P_PATH):
        try:
            return self.p2p_probe(node, cert_path, key_path, auth=auth,
                                  path=path)
        except requests.exceptions.SSLError as error:
            self.fail(
                "{0} refused the certificate at TLS ({1}). The check under "
                "test is at the HTTP layer: a TLS refusal means the probe "
                "never reached it.".format(node.ip, error))

    def sweep_request(self, node, cert_path, key_path, method, path,
                      auth=None, data=None, session=None):
        """`method` `path` on `node`'s TLS port. POST and DELETE carry an
        empty body unless `data` is given: the sweep asks who gets past
        authentication, not what goxdcr makes of a request. cert_path=None
        presents no certificate. `session`: a requests.Session to send
        through (see IPCMixin.mtls_request); None, a connection per
        request."""
        if data is None and method != "GET":
            data = ""
        return self.mtls_request(
            cert_path, key_path, path=path, server=node, auth=auth,
            method=method, data=data, session=session)

    # ---- cluster encryption level -------------------------------------------

    def set_encryption_level(self, cluster, level, timeout=60):
        """Set `cluster`'s clusterEncryptionLevel to `level` through the
        first of its nodes, the master first, that takes it, and wait until
        that node reads it back; returns the node. The level is the
        cluster's, so any node will do -- which matters when it must go
        back and the master does not answer.

        Every RestConnection is built here, so it dials the port
        CbServer.use_https gives now: at `strict` the plain ports are
        closed to other hosts, and one built before the switch to HTTPS
        dials 8091."""
        master = cluster.get_master_node()
        return self._set_encryption_level_through(
            [master] + [other for other in cluster.get_nodes()
                        if other.ip != master.ip],
            level, timeout, cluster.get_name())

    def _set_encryption_level_through(self, nodes, level, timeout, where):
        """The first of `nodes` that takes clusterEncryptionLevel `level`,
        once it reads it back; fails, naming each node's refusal, when none
        does. `where` names the nodes' cluster in the messages."""
        refused = {}
        for node in nodes:
            try:
                rest = RestConnection(node)
                # a 2-tuple, see XDCRCRLBase._log_warning_unless_bug
                status, content = rest.set_node_encryption_level(level)
            except Exception as error:
                self._log_warning_unless_bug(
                    "clusterEncryptionLevel={0} through {1} failed: {2}"
                    .format(level, node.ip, error), error)
                refused[node.ip] = "{0}: {1}".format(type(error).__name__,
                                                     error)
                continue
            if not status:
                refused[node.ip] = content
                continue
            self._wait_for_encryption_level(rest, level, timeout)
            self.log.info("clusterEncryptionLevel={0} on {1}, set through "
                          "{2}".format(level, where, node.ip))
            return node
        self.fail("no node of {0} took clusterEncryptionLevel={1}: "
                  "{2}".format(where, level, refused))

    def _wait_for_encryption_level(self, rest, level, timeout):
        """Poll `rest`'s node until it reads clusterEncryptionLevel `level`.
        ns_server restarts its listeners on a change, so a read can fail
        for a moment; only the deadline fails. CRLUtils, not self.crl:
        _reopen_strict_nodes runs before setUp has made self.crl."""
        deadline = time.time() + timeout
        while True:
            status, content, _ = rest.get_security_settings()
            settings = CRLUtils.parse_content(content)
            read = (settings.get("clusterEncryptionLevel")
                    if status and isinstance(settings, dict) else None)
            if read == level:
                return
            if time.time() >= deadline:
                self.fail("{0} reads clusterEncryptionLevel {1!r}, not {2!r}, "
                          "{3}s after taking it".format(rest.ip, read, level,
                                                        timeout))
            time.sleep(2)

    # ---- assertions --------------------------------------------------------

    def assert_internal_certs_in_play(self, cluster,
                                      encryption_levels=("all",)):
        """The hot configuration: without it goxdcr presents no internal
        certificate on p2p and the setting has nothing to act on, so every
        test would pass while proving nothing. `encryption_levels`: see
        assert_crl_baseline."""
        self.assert_crl_baseline(
            cluster, client_cert_states=("hybrid", "mandatory"),
            encryption_levels=encryption_levels)
        pools = RestConnection(cluster.get_master_node()).get_pools_default()
        nodes = pools.get("nodes", [])
        self.assertEqual(
            len(cluster.get_nodes()), len(nodes),
            "pools/default on {0} lists {1} nodes, expected {2}".format(
                cluster.get_name(), len(nodes), len(cluster.get_nodes())))
        unencrypted = [n.get("hostname") for n in nodes
                       if n.get("nodeEncryption") is not True]
        self.assertFalse(
            unencrypted, "nodeEncryption is not on for {0} in {1}".format(
                unencrypted, cluster.get_name()))

    def assert_ipc_enforced(self, cluster):
        """The negative control, on the exact path goxdcr uses: each node's
        own internal certificate alone is refused with 401, and the same
        certificate with administrator credentials is not -- so the 401 is
        the setting, not a broken certificate."""
        for node in cluster.get_nodes():
            cert_path, key_path = self.internal_cert_paths(node)
            alone = self._p2p_probe_past_tls(node, cert_path, key_path)
            self.assertTrue(
                rejected_auth(alone),
                "{0}: the internal certificate alone got HTTP {1} on {2}, "
                "expected 401 with {3} on: {4}".format(
                    node.ip, alone.status_code, P2P_PATH, self.IPC_SETTING,
                    alone.text[:300]))
            with_admin = self._p2p_probe_past_tls(
                node, cert_path, key_path,
                auth=(node.rest_username, node.rest_password))
            self.assertTrue(
                past_auth(with_admin),
                "{0}: the internal certificate WITH administrator "
                "credentials got HTTP {1} on {2}, so the 401 above may not "
                "be the setting: {3}".format(
                    node.ip, with_admin.status_code, P2P_PATH,
                    with_admin.text[:300]))

    def assert_ipc_not_enforced(self, cluster):
        for node in cluster.get_nodes():
            cert_path, key_path = self.internal_cert_paths(node)
            alone = self._p2p_probe_past_tls(node, cert_path, key_path)
            self.assertTrue(
                past_auth(alone),
                "{0}: the internal certificate alone got HTTP {1} on {2} "
                "with {3} off: {4}".format(
                    node.ip, alone.status_code, P2P_PATH, self.IPC_SETTING,
                    alone.text[:300]))

    def assert_ipc_matches_setting(self, cluster):
        """The negative control for the value the setting has now, so one
        test body serves the ipc_src=on and ipc_src=off rows."""
        if self.ipc_get(cluster):
            self.assert_ipc_enforced(cluster)
        else:
            self.assert_ipc_not_enforced(cluster)

    def wait_for_ipc_enforcement(self, cluster, enforced, timeout=60,
                                 interval=2):
        """Poll until every node's own internal certificate alone is refused
        (`enforced`) or let through (not `enforced`). The setting reaches
        goxdcr's peer without a restart, so this is how long a flip takes to
        bite; the answer is the control for the new state. Returns the
        seconds it took."""
        started = time.time()
        deadline = started + timeout
        while True:
            responses = {}
            for node in cluster.get_nodes():
                cert_path, key_path = self.internal_cert_paths(node)
                responses[node.ip] = self._p2p_probe_past_tls(
                    node, cert_path, key_path)
            statuses = {ip: r.status_code for ip, r in responses.items()}
            settled = rejected_auth if enforced else past_auth
            if all(settled(r) for r in responses.values()):
                took = time.time() - started
                self.log.info("{0} enforced={1} on every node of {2} after "
                              "{3:.1f}s: {4}".format(
                                  self.IPC_SETTING, enforced,
                                  cluster.get_name(), took, statuses))
                return took
            if time.time() >= deadline:
                self.fail("{0} did not become enforced={1} on {2} within "
                          "{3}s; last status per node: {4}".format(
                              self.IPC_SETTING, enforced, cluster.get_name(),
                              timeout, statuses))
            time.sleep(interval)

    def assert_no_p2p_failure_markers(self, cluster, until=None):
        """No p2p failure marker in each node's log window. `until`
        ({node.ip: that node's clock}) ends the window per node: what a
        test did before a disruption of its own, scanned after it."""
        # goxdcr on a standalone or PRE-INIT node -- a spare before its
        # join -- refuses every Prometheus scrape and logs `Error
        # authenticating request ... GET /_prometheusMetrics` every 10 s
        # (measured on 8.5.0-1510: 627 on one spare in three hours, every one
        # a scrape; none on a member node across 57 rotations). It tracks the
        # node being standalone, not rotation and not the setting, and is
        # not p2p.
        found = []
        for node in cluster.get_nodes():
            exclude = ((PROMETHEUS_SCRAPE_PATH,)
                       + self._scan_excludes.get(node.ip, ()))
            for marker in P2P_FAILURE_MARKERS:
                count = self.count_new_goxdcr_lines(
                    node, marker, exclude=exclude,
                    until=None if until is None else until[node.ip])
                if count:
                    found.append("{0}: {1!r} x{2}".format(
                        node.ip, marker, count))
        self.assertFalse(
            found, "p2p failure markers in goxdcr.log during this test{0}: "
                   "{1}".format("" if until is None else
                                " before {0}".format(until),
                                "; ".join(found)))

    def assert_no_peer_cert_refusals(self):
        """Fixture health, on every node of both clusters: no memcached
        refused a client certificate in this test's window. Between nodes
        that client is ns_server opening the replica streams. Refused, no
        replica is built and no rebalance completes, while XDCR replicates
        and every other check passes -- an internal certificate whose SAN
        memcached could not map once did exactly that for every test of
        this fixture."""
        refused = {}
        for cluster in self._ipc_clusters():
            for node in cluster.get_nodes():
                count = goxdcr_log_count(
                    node, MEMCACHED_CERT_REFUSED, since=self._since_for(node),
                    log_name="memcached.log")
                if count:
                    refused[node.ip] = count
        self.assertFalse(
            refused, "memcached refused a peer's client certificate during "
                     "this test (lines per node: {0}): intra-cluster "
                     "replication between these nodes is being refused, so "
                     "no replica is built and no rebalance can "
                     "complete".format(refused))

    def assert_p2p_exchange(self, cluster):
        """Positive p2p signal: after a pipeline restart every node's VB
        master check reached every peer (logged by the peer) and every
        peer's reply reached the requester (logged by the requester), and
        nothing failed on the way.

        Absence of errors is not a pass -- a 401 on the response leg is
        dropped silently and the requester only logs once its 60s wait ends.
        """
        nodes = self._p2p_nodes(cluster)
        # The positive signals must postdate the restart, or the exchange
        # from replication creation would satisfy them. The marker scan
        # below keeps the whole-test window from setUp.
        since = self._nodes_now(cluster)
        self.restart_pipeline(cluster)
        missing = self._missing_vbcheck_line(nodes, since, 180)
        if missing is not None:
            self.fail("{0} never logged {1!r} within 180s of a pipeline "
                      "restart".format(missing[0].ip, missing[1]))
        self.assert_no_p2p_failure_markers(cluster)

    def wait_for_p2p_convergence(self, cluster,
                                 timeout=P2P_CONVERGENCE_TIMEOUT):
        """Seconds from now until a pipeline restart's VB master check gets
        through between every pair of `cluster`'s nodes, both ways -- the
        signals assert_p2p_exchange waits for -- restarting the pipeline
        again whenever one is not logged within P2P_CONVERGENCE_ROUND s.

        For a change p2p may follow only after a delay. The failed
        exchanges logged on the way are the caller's to clear, with
        reset_p2p_log_window (or record_and_reset_p2p_log_window with
        judge_causes=False), before
        assert_p2p_exchange. Fails when a round that did not get through
        ends `timeout` s or more after the first restart began, so a round
        that does get through can end later than that, and the seconds
        returned exceed `timeout` by up to one round: a caller that bounds
        them asserts that itself."""
        nodes = self._p2p_nodes(cluster)
        started = time.time()
        restarts = 0
        while True:
            since = self._nodes_now(cluster)
            self.restart_pipeline(cluster)
            restarts += 1
            missing = self._missing_vbcheck_line(nodes, since,
                                                 P2P_CONVERGENCE_ROUND)
            took = time.time() - started
            if missing is None:
                self.log.info("p2p on {0} converged after {1:.0f}s and {2} "
                              "pipeline restart(s)".format(
                                  cluster.get_name(), took, restarts))
                return took
            if took >= timeout:
                self.fail("p2p on {0} did not converge within {1}s: after "
                          "the last of {2} pipeline restarts {3} never "
                          "logged {4!r} within {5}s".format(
                              cluster.get_name(), timeout, restarts,
                              missing[0].ip, missing[1],
                              P2P_CONVERGENCE_ROUND))

    def _p2p_nodes(self, cluster):
        """`cluster`'s nodes, of which there must be two: with one there is
        no peer, no pair to check, and only the marker scan would be left
        to pass."""
        nodes = cluster.get_nodes()
        self.assertGreaterEqual(
            len(nodes), 2, "{0} has {1} node(s); p2p needs a peer".format(
                cluster.get_name(), len(nodes)))
        return nodes

    @staticmethod
    def vbcheck_lines(nodes):
        """(node, pattern) of each line a VB master check between two of
        `nodes` makes goxdcr log: for each requester and peer, the peer's
        record of the request, then the requester's of the peer's
        answer."""
        for requester in nodes:
            for peer in nodes:
                if peer.ip == requester.ip:
                    continue
                yield peer, "{0}.*{1}".format(P2P_VBCHECK_RECEIVED,
                                              host_pattern(requester))
                yield requester, "{0}.*{1}".format(P2P_VBCHECK_RESPONSES,
                                                   host_pattern(peer))

    def _missing_vbcheck_line(self, nodes, since, timeout):
        """None when every line of vbcheck_lines(nodes) was logged after
        `since` ({node.ip: that node's clock}); else the first (node,
        pattern) that was not, within `timeout` s of starting to wait for
        it. The lines are waited for one after another, so on success the
        whole wait is about the slowest line's."""
        for logger, pattern in self.vbcheck_lines(nodes):
            if not wait_for_goxdcr_phrase(logger, pattern, timeout=timeout,
                                          since=since[logger.ip]):
                return logger, pattern
        return None

    def fail_master_p2p_sends(self):
        """Make the source master's own p2p sends fail, on purpose: its
        internal client certificate revoked (the revocation shown to have
        taken), the pipeline restarted, and the master waited for until it
        logs P2P_SEND_FAILED, up to 300 s. The master's, not a peer's: on
        its own p2p dial the master is the TLS client, and only the client's
        certificate is checked (see test_local_revocation_p2p)."""
        self.revoke_internal_client_cert(self.src_cluster, [self.src_master])
        self._assert_revocation_took()
        self.restart_pipeline(self.src_cluster)
        self.assertGreater(
            self.wait_for_new_goxdcr_phrase(
                self.src_master, P2P_SEND_FAILED, timeout=300), 0,
            "{0} never logged {1!r} within 300s of a pipeline restart with "
            "its certificate revoked".format(self.src_master.ip,
                                             P2P_SEND_FAILED))

    def count_p2p_access_lines(self, node, status, user=None, until=None):
        """Lines of `node`'s HTTP_ACCESS_INTERNAL_LOG in this test's window,
        before `until` if given, for a POST to P2P_PATH answered `status`,
        by `user` when given."""
        return self.count_new_goxdcr_lines(
            node, p2p_access_pattern(status, user),
            log_name=HTTP_ACCESS_INTERNAL_LOG, until=until)

    def assert_p2p_access_log(self, cluster):
        """P2P-12: in this test's window every node of `cluster` refused no
        p2p POST (no 401) and served at least one (200) as the user the
        setting gives goxdcr's p2p: P2P_USER_PASSWORD with it on,
        P2P_USER_CERT, the certificate's identity, with it off. That the
        user changes with the setting is what shows the identity comes from
        the password once it is on. Returns {node.ip: the 401 lines}, for a
        caller's control that a refusal is seen at all.

        Only HTTP_ACCESS_INTERNAL_LOG is read: it already holds every
        http_access.log line. Call it before any certificate-only probe of
        this test, which writes a 401 line of its own."""
        enforced = self.ipc_get(cluster)
        user = P2P_USER_PASSWORD if enforced else P2P_USER_CERT
        rejected, wrong = {}, []
        for node in cluster.get_nodes():
            rejected[node.ip] = self.count_p2p_access_lines(node, 401)
            as_user = self.count_p2p_access_lines(node, 200, user)
            self._fact("P2P-12", "{0}={1}, {2}: p2p POSTs answered 401 x{3}, "
                                 "200 as {4} x{5}, 200 as anybody x{6}".format(
                                     self.IPC_SETTING, enforced, node.ip,
                                     rejected[node.ip], user, as_user,
                                     self.count_p2p_access_lines(node, 200)))
            if rejected[node.ip] or not as_user:
                wrong.append("{0}: 401 x{1}, 200 as {2} x{3}".format(
                    node.ip, rejected[node.ip], user, as_user))
        self.assertFalse(
            wrong, "{0}={1}: in {2}, expected no 401 and at least one 200 as "
                   "{3} for POST {4} on every node of {5}: {6}".format(
                       self.IPC_SETTING, enforced, HTTP_ACCESS_INTERNAL_LOG,
                       user, P2P_PATH, cluster.get_name(), "; ".join(wrong)))
        return rejected

    def assert_registered_by_name(self, cluster):
        """TOP-7: `cluster`'s pools/default registers each of its nodes
        under node.ip (hostname `<node.ip>:<port>`), and node.ip is a name,
        not an IP address. goxdcr's p2p credentials come from cbauth's node
        table, keyed on host and port as ns_server reports them, so p2p
        served as P2P_USER_PASSWORD on such a cluster is TOP-7's positive
        signal."""
        pools = RestConnection(cluster.get_master_node()).get_pools_default()
        # pools/default's `hostname` is `<node.ip>:<port>` for every node of
        # this fleet (8.5.0-1510).
        registered = sorted(member.get("hostname", "").rsplit(":", 1)[0]
                            for member in pools.get("nodes", []))
        expected = sorted(node.ip for node in cluster.get_nodes())
        self.assertEqual(
            expected, registered, "{0}'s pools/default registers its nodes "
                                  "as {1}, not as their names {2}".format(
                                      cluster.get_name(), registered,
                                      expected))
        addresses = [host for host in expected if is_ip_address(host)]
        self.assertFalse(
            addresses, "{0} registers {1} by IP address; TOP-7's "
                       "registration by name is not what this fleet "
                       "exercises".format(cluster.get_name(), addresses))

    # ---- replications --------------------------------------------------------

    def remove_replications(self, rest):
        """Delete every replication on `rest`'s cluster and wait until none
        is listed. The DELETE returns before goxdcr lets go: a create or a
        reference delete straight after it can still find the old one."""
        rest.remove_all_replications()
        self.assertTrue(
            self.wait_for_replications_to_clear(rest),
            "replications still listed on {0} after removing them"
            .format(rest.ip))

    def recreate_replications_through(self, node):
        """Remove every replication and create it again through `node`, so
        `node` is the one that shares the manifests with its source peers.
        Returns how many times `node` had logged P2P_MANIFESTS_SHARED before
        the create: only a rise past it says THIS create shared manifests,
        the setup replication having been created through the master."""
        rest = RestConnection(node)
        ref_name = self.src_cluster.get_remote_clusters()[0].get_name()
        self.remove_replications(rest)
        shared_before = self.count_new_goxdcr_lines(
            node, P2P_MANIFESTS_SHARED)
        for bucket in self.src_cluster.get_buckets():
            repl_id = rest.start_replication(
                REPLICATION_TYPE.CONTINUOUS, bucket.name, ref_name,
                toBucket=bucket.name)
            self.assertTrue(
                repl_id, "creating the replication of {0} through {1} "
                         "returned no id".format(bucket.name, node.ip))
        return shared_before

    # ---- internal password rotation ------------------------------------------

    def rotate_all_nodes(self, cluster, nodes=None):
        """Rotate the internal credentials on every node of `cluster`, or
        on `nodes` (a list taken before a topology change moves it).
        refresh_credentials rotates only on the node it is called on. The
        response is not logged: it is not known to be free of credentials."""
        for node in nodes if nodes is not None else cluster.get_nodes():
            status, _ = RestConnection(node).refresh_credentials()
            self.assertTrue(
                status, "rotateInternalCredentials failed on {0}".format(
                    node.ip))
            self.log.info("rotated the internal credentials on {0}".format(
                node.ip))

    def count_password_rotations(self, cluster, nodes=None,
                                 line=PASSWORD_ROTATION_FINISHED):
        """{node.ip: rotations that node has logged, all time}, for every
        node of `cluster` or for `nodes`. A rotation is proven by the node's
        own log line, not by a 200 or elapsed time. Only a count is read:
        those lines are not known to be free of secrets. line=
        PASSWORD_ROTATION_STARTED counts rotations started instead."""
        return {node.ip: goxdcr_log_count(node, line, log_name="info.log")
                for node in (nodes if nodes is not None
                             else cluster.get_nodes())}

    def wait_for_password_rotations(self, cluster, before, at_least=1,
                                    timeout=60, interval=5, nodes=None,
                                    line=PASSWORD_ROTATION_FINISHED):
        """Wait until every node (of `cluster`, or `nodes`) has logged
        `at_least` rotations beyond `before` (from count_password_rotations
        over the same nodes and `line`); returns the new counts."""
        deadline = time.time() + timeout
        while True:
            now = self.count_password_rotations(cluster, nodes, line=line)
            shrunk = {ip: (before[ip], now[ip]) for ip in now
                      if now[ip] < before[ip]}
            self.assertFalse(
                shrunk, "rotation count went DOWN on {0} (before, now): {1}"
                        " - info.log aged out, so nothing can be proven"
                        .format(cluster.get_name(), shrunk))
            short = {ip: (before[ip], now[ip]) for ip in now
                     if now[ip] < before[ip] + at_least}
            if not short:
                return now
            if time.time() >= deadline:
                self.fail(
                    "{0}: fewer than {1} new rotations within {2}s on {3} "
                    "(before, now)".format(cluster.get_name(), at_least,
                                           timeout, short))
            time.sleep(interval)

    def rotation_interval(self, cluster):
        """`cluster`'s internal credentials rotation interval, in ms, as its
        master reports it on GET /settings/security, or None when the
        answer has no such field. A failed read raises."""
        rest = RestConnection(cluster.get_master_node())
        status, content, _ = rest.get_security_settings()
        settings = CRLUtils.parse_content(content)
        if not status or not isinstance(settings, dict):
            raise RuntimeError("GET /settings/security on {0} failed: "
                               "{1}".format(rest.ip, str(content)[:200]))
        return settings.get(ROTATION_INTERVAL_KEY)

    @contextlib.contextmanager
    def rotating_every(self, clusters, interval=ROTATION_INTERVAL_MS):
        """Inside the `with`, each of `clusters` rotates its internal
        password every `interval` ms, set through its master; on the way
        out ROTATION_INTERVAL_DEFAULT goes back on each, every one tried
        whatever the others did (undo_after_test: when the body failed, a
        failed put-back is logged rather than raised over the body's
        error). The set is inside the `try`: a POST applied whose reply was
        lost must still be undone, or every later row runs at that
        interval. A killed row is the fixture's backstop's
        (_restore_leaked_rotation_interval)."""
        rests = [(cluster.get_name(),
                  RestConnection(cluster.get_master_node()))
                 for cluster in clusters]
        passed = False
        try:
            for _, rest in rests:
                rest.set_internal_password_rotation_interval(interval)
            yield
            passed = True
        finally:
            self.undo_after_test(not passed, [
                ("put intCredsRotationInterval back on {0}".format(name),
                 lambda put=rest.set_internal_password_rotation_interval:
                 put(ROTATION_INTERVAL_DEFAULT))
                for name, rest in rests])

    def _restore_leaked_rotation_interval(self, cluster):
        """The fixture's backstop to a test's own `finally` (setUp and
        tearDown, through _on_each_cluster, so a failed read or write is
        logged and never fails the row): when `cluster` rotates at one of
        ROTATION_INTERVALS_OURS, ROTATION_INTERVAL_DEFAULT goes back, with
        an `IPC-FACT` warning naming the cluster. The default and any value
        these tests never set are left alone."""
        interval = self.rotation_interval(cluster)
        if interval is None:
            self._log_warning("{0}: GET /settings/security has no {1}, so a "
                              "rotation interval a row left behind cannot be "
                              "seen".format(cluster.get_name(),
                                            ROTATION_INTERVAL_KEY))
            return
        # The answer may carry it as a string; compared as a number.
        try:
            interval = int(interval)
        except (TypeError, ValueError):
            self._log_warning("{0}: GET /settings/security reads {1} as "
                              "{2!r}, not a whole number of ms, so a "
                              "rotation interval a row left behind cannot be "
                              "seen".format(cluster.get_name(),
                                            ROTATION_INTERVAL_KEY, interval))
            return
        if interval not in ROTATION_INTERVALS_OURS:
            return
        RestConnection(cluster.get_master_node()) \
            .set_internal_password_rotation_interval(ROTATION_INTERVAL_DEFAULT)
        self._log_warning("IPC-FACT ROT-LEAK: {0} rotated its internal "
                          "credentials every {1} ms, an interval these tests "
                          "set and a row did not put back: set back to {2} "
                          "ms".format(cluster.get_name(), interval,
                                      ROTATION_INTERVAL_DEFAULT))

    # ---- work beside the test's own action ----------------------------------

    def run_beside(self, measurement, label, name, background, action):
        """Run `action()` while `background(stop)` runs on a thread named
        `name`, started just before it. Once `action` returns, `stop` (a
        threading.Event, which a looping `background` ends on) is set and
        the thread waited for. Returns whether the thread was still running
        when `action` returned: a caller whose claim is that the two
        overlapped asserts that, after any error of the thread's.

        A thread's exception is otherwise lost, and the test would pass on
        work that never happened: it is raised here, once the thread has
        ended. When `action` raises, its exception propagates once the
        thread has ended, and the thread's own, if any, is logged. When
        `action` returned and when the thread ended, in seconds from the
        thread's start, are logged as `IPC-FACT <measurement>: <label>:`
        lines."""
        caught = []
        finished = []
        stop = threading.Event()

        def run():
            try:
                background(stop)
            except BaseException as error:
                caught.append(error)
            finally:
                finished.append(time.time())

        worker = threading.Thread(target=run, name=name)
        started = time.time()
        worker.start()
        try:
            action()
            overlapped = worker.is_alive()
            self._fact(measurement, "{0}: the action done {1:.0f}s after {2} "
                                    "started".format(label,
                                                     time.time() - started,
                                                     name))
        except BaseException:
            # The action's own error propagates; one of the thread's would
            # otherwise vanish with it.
            stop.set()
            worker.join()
            if caught:
                self.log.error("{0} failed as well: {1}: {2}".format(
                    name, type(caught[0]).__name__, str(caught[0])[:300]))
            raise
        stop.set()
        worker.join()
        self._fact(measurement, "{0}: {1} done {2:.0f}s after it "
                                "started".format(label, name,
                                                 finished[0] - started))
        if caught:
            raise caught[0]
        return overlapped

    # ---- goxdcr process -----------------------------------------------------

    def goxdcr_pids(self, nodes):
        """{node.ip: goxdcr's pid} on each of `nodes`, every one found: a
        later read that differs means goxdcr restarted."""
        pids = {node.ip: goxdcr_pid(node) for node in nodes}
        self.assertFalse([ip for ip, pid in pids.items() if pid is None],
                         "no goxdcr pid on some nodes: {0}".format(pids))
        return pids

    def kill_goxdcr(self, node):
        """kill -9 goxdcr on `node`, over a fresh connection; fails when
        pkill found no goxdcr to kill. Not NodeHelper.kill_goxdcr: its
        `killall` (psmisc) may not be on the guests, and its exit code is
        never read. The IPC suite's one kill path. Whether goxdcr came back
        is wait_for_new_goxdcr_pid's, or a discovery line's, to show."""
        _, error, code = on_fresh_shell(
            node, "kill goxdcr",
            lambda shell: shell.execute_command(
                "pkill -9 -x goxdcr", get_exit_code=True,
                timeout=ROUTE_COMMAND_TIMEOUT))
        self.assertEqual(0, code, "{0}: `pkill -9 -x goxdcr` exited {1}: "
                                  "{2}".format(node.ip, code, error))

    def wait_for_new_goxdcr_pid(self, node, old_pid,
                                timeout=GOXDCR_RESTART_TIMEOUT, interval=5):
        """(the pid, seconds) once `node` runs a goxdcr whose pid is not
        `old_pid`. ns_server starts a killed goxdcr again by itself and
        nothing here starts it: a pid that never changes means the kill did
        not take or goxdcr did not come back, and fails the test."""
        started = time.time()
        while True:
            pid = goxdcr_pid(node)
            if pid is not None and pid != old_pid:
                return pid, time.time() - started
            if time.time() - started >= timeout:
                self.fail("{0}: goxdcr's pid is {1} {2}s after it was killed "
                          "(it was {3}): the kill did not take, or ns_server "
                          "did not start goxdcr again".format(
                              node.ip, pid, timeout, old_pid))
            time.sleep(interval)

    def restart_sign_counts(self, nodes):
        """{node.ip: {RESTART_SIGNS pattern: lines in this test's window}}
        for each of `nodes`."""
        return {node.ip: {pattern: self.count_new_goxdcr_lines(node, pattern)
                          for pattern in RESTART_SIGNS}
                for node in nodes}

    def goxdcr_resident_memory(self, cluster):
        """{node.ip: bytes} of goxdcr's resident set on each node of
        `cluster`: VmRSS of /proc/<pid>/status, read over SSH for the pid
        goxdcr_pid finds. Not through the stats API: no per-process goxdcr
        memory metric has been read by name and seen to move on 8.5.0-1510,
        and one that has would be the better source."""
        memory = {}
        nodes = cluster.get_nodes()
        pids = self.goxdcr_pids(nodes)
        for node in nodes:
            pid = pids[node.ip]
            command = "grep VmRSS /proc/{0}/status".format(pid)
            # Read-only: bounded by a timeout, no exit code asked for.
            output, _ = on_fresh_shell(
                node, "read goxdcr's resident memory",
                lambda shell: shell.execute_command(
                    command, timeout=ROUTE_COMMAND_TIMEOUT))
            memory[node.ip] = resident_bytes(output)
            # None (no such line) or 0: either way nothing to compare with.
            self.assertTrue(
                memory[node.ip], "{0}: no resident memory for goxdcr (pid "
                                 "{1}) in {2!r}".format(node.ip, pid, output))
        return memory

    # ---- the internal password ---------------------------------------------
    #
    # The value is held only in this process's memory, as a RedactedSecret.
    # It comes from the node in a diag/eval answer (print_log=False; the
    # expression cannot fail with the value in its error), goes back to the
    # same node only as the password of a TLS request made through
    # `requests` (which logs no header), and is searched for in log copies
    # here. It never reaches a command line, a file, a log line or an
    # assertion message: only counts, statuses and file names do.

    def internal_passwords(self, node):
        """[RedactedSecret] of each distinct value an INTERNAL_PASSWORD_CALLS
        expression gives on `node`, in that order. What each candidate gave
        is logged as an `IPC-FACT ROT-7:` line: whether a value came back,
        never the value."""
        rest = RestConnection(node)
        found = []
        for index, call in enumerate(INTERNAL_PASSWORD_CALLS):
            status, content = rest.diag_eval(secret_eval(call),
                                             print_log=False)
            secret = secret_from_diag(content) if status else None
            if secret is None:
                self._fact("ROT-7", "{0}: candidate {1} ({2}) gave no "
                                    "password: {3}".format(
                                        node.ip, index, call,
                                        diag_answer_shape(status, content)))
            elif secret not in found:
                found.append(secret)
        return found

    def internal_password_status(self, node, secret):
        """The HTTP status of GET /pools/default on `node`'s TLS port with
        `secret` as the password of P2P_USER_PASSWORD, the user goxdcr's
        p2p authenticates as (M5), and no client certificate. Through
        `requests`, which logs nothing of it: not RestConnection, whose
        failed request logs its credentials at ERROR."""
        return self.mtls_request(
            None, None, path="/pools/default", server=node,
            auth=(P2P_USER_PASSWORD, secret.reveal())).status_code

    def accepted_internal_passwords(self, nodes):
        """([every RedactedSecret internal_passwords gave on `nodes`],
        {node.ip: the one of its values the node accepts}). Each node must
        refuse a random password (401) and accept one of its values
        (200): otherwise a search for them would look for something that is
        not the password goxdcr sends."""
        found, accepted = [], {}
        wrong = RedactedSecret(os.urandom(16).hex())
        for node in nodes:
            values = self.internal_passwords(node)
            statuses = [self.internal_password_status(node, value)
                        for value in values]
            control = self.internal_password_status(node, wrong)
            self._fact("ROT-7", "{0}: GET /pools/default as {1}, per value "
                                "the candidates gave: {2}; with a random "
                                "password: {3}".format(
                                    node.ip, P2P_USER_PASSWORD, statuses,
                                    control))
            self.assertEqual(
                401, control, "{0} answered {1} to a random password for "
                              "{2}, so a 200 says nothing of the password "
                              "sent".format(node.ip, control,
                                            P2P_USER_PASSWORD))
            taken = [value for value, status in zip(values, statuses)
                     if status == 200]
            self.assertTrue(
                taken, "{0}: none of the {1} value(s) INTERNAL_PASSWORD_CALLS "
                       "gave is accepted as {2}'s password (statuses {3})"
                       .format(node.ip, len(values), P2P_USER_PASSWORD,
                               statuses))
            accepted[node.ip] = taken[0]
            found.extend(value for value in values if value not in found)
        return found, accepted

    def secret_scan_marks(self, node, controls):
        """{(log name, text): lines holding `text` in every `log name`* file
        on `node`, all time} for each of `controls`, plain texts that are
        no secret: they go on a command line. assert_secret_not_logged
        takes these as its `controls`."""
        return {(log_name, text): goxdcr_log_count(
                    node, bre_escape(text), log_name=log_name)
                for log_name, text in controls}

    def assert_secret_not_logged(self, node, secrets, controls):
        """No SECRET_SCAN_LOGS file on `node`, rotated and compressed ones
        included, all time, holds any of `secrets` (RedactedSecret) in any
        form secret_needles names, or AUTH_HEADER_TEXT.

        The files are brought to this host one at a time and searched
        here, in Python: a search on the node would put the value on a
        command line, which execute_command logs. A failure names the file
        and the count only.

        `controls` ({(log name, text): count}, from secret_scan_marks taken
        before the test acted) is what shows the read was not blind: every
        log searched has one, each text's lines must have grown since, and
        the read here must find each at least as often as zgrep on the
        node counts lines holding it -- the compressed files included."""
        unchecked = [name for name in SECRET_SCAN_LOGS
                     if name not in {log_name for log_name, _ in controls}]
        self.assertFalse(unchecked, "{0}: no control for {1}: a search of it "
                                    "could find nothing because it read "
                                    "nothing".format(node.ip, unchecked))
        grown = {}
        for (log_name, text), before in controls.items():
            now = wait_for_goxdcr_phrase(
                node, bre_escape(text), timeout=SECRET_CONTROL_WAIT,
                interval=5, at_least=before + 1, log_name=log_name)
            # All time, like count_password_rotations: a log that rotated
            # its oldest file away meanwhile can hold fewer lines than
            # before, and then nothing shows this test's own.
            self.assertGreater(
                now, before, "{0}: {1}* holds {2!r} on {3} line(s), {4} "
                             "before this test acted: {5}".format(
                                 node.ip, log_name, text, now, before,
                                 "the log rotated an old file away, rerun"
                                 if now < before else
                                 "the control of the search is missing"))
            grown[(log_name, text)] = now
        texts = [AUTH_HEADER_TEXT] + [text for _, text in controls]
        needles = [text.encode("utf-8") for text in texts]
        owners = [None] * len(needles)
        for index, secret in enumerate(secrets):
            for needle in secret_needles(secret):
                needles.append(needle)
                owners.append(index)
        found = self._search_logs(node, SECRET_SCAN_LOGS, needles)
        leaks = []
        for name, counts in sorted(found.items()):
            if counts[0]:
                leaks.append("{0} holds {1!r} {2} time(s)".format(
                    name, AUTH_HEADER_TEXT, counts[0]))
            for index in range(len(secrets)):
                hits = sum(count for owner, count in zip(owners, counts)
                           if owner == index)
                if hits:
                    leaks.append("{0} holds internal password #{1} {2} "
                                 "time(s)".format(name, index, hits))
        self.assertFalse(leaks, "{0}: {1}".format(node.ip, "; ".join(leaks)))
        for position, (log_name, text) in enumerate(controls, start=1):
            read = sum(counts[position] for name, counts in found.items()
                       if name.startswith(log_name))
            self.assertGreaterEqual(
                read, grown[(log_name, text)],
                "{0}: the search read {1!r} {2} time(s) in {3}*, where zgrep "
                "counts {4} line(s): some file went unread, so finding no "
                "secret there proves nothing".format(
                    node.ip, text, read, log_name, grown[(log_name, text)]))
        self._fact("ROT-7", "{0}: searched {1} file(s) for {2} password(s) "
                            "and {3!r}: none found; control lines read per "
                            "log: {4}".format(
                                node.ip, len(found), len(secrets),
                                AUTH_HEADER_TEXT, grown))

    def _search_logs(self, node, log_names, needles):
        """{file name: [occurrences of each of `needles`]} for every file in
        `node`'s log directory whose name starts with one of `log_names`.
        Each file is copied to a temporary directory on this host, searched
        and deleted before the next; the directory is deleted before this
        returns, on a failure too. Only the directory and file names go to
        the node."""
        log_dir = NodeHelper.get_goxdcr_log_dir(node)
        listing = "find {0} -maxdepth 1 -type f -printf '%s %f\\n'".format(
            shlex.quote(log_dir))
        workdir = tempfile.mkdtemp(prefix="ipc-log-search-")
        try:
            def search(shell):
                sizes = {}
                for line in self._run_checked(shell, node, listing,
                                              "list its logs"):
                    size, _, name = str(line).strip().partition(" ")
                    if size.isdigit() and any(name.startswith(log)
                                              for log in log_names):
                        sizes[name] = int(size)
                missing = [log for log in log_names
                           if not any(name.startswith(log)
                                      for name in sizes)]
                self.assertFalse(missing, "{0}: no {1} file in {2}".format(
                    node.ip, missing, log_dir))
                self.log.info("{0}: searching {1} log file(s), {2} bytes as "
                              "stored: {3}".format(node.ip, len(sizes),
                                                   sum(sizes.values()),
                                                   sorted(sizes)))
                found = {}
                for name, size in sorted(sizes.items()):
                    local = os.path.join(workdir, name)
                    shell.copy_file_remote_to_local(
                        "{0}/{1}".format(log_dir, name), local)
                    try:
                        copied = (os.path.getsize(local)
                                  if os.path.exists(local) else None)
                        if copied is None or copied < size:
                            self.fail("{0}: {1} came over with {2} of its {3} "
                                      "bytes".format(node.ip, name, copied,
                                                     size))
                        with open_log_copy(local) as stream:
                            found[name] = count_occurrences(stream, needles)
                    finally:
                        if os.path.exists(local):
                            os.remove(local)
                return found

            return on_fresh_shell(node, "bring logs over for a search",
                                  search)
        finally:
            try:
                shutil.rmtree(workdir)
            except OSError as error:
                self._log_warning("could not delete {0}, which may hold "
                                  "copies of logs: {1}".format(workdir,
                                                               error))

    # ---- data ----------------------------------------------------------------

    def _wait_for_items(self, bucket_name, at_least, cluster=None,
                        timeout=120, interval=5, required=True):
        """`cluster`'s (the source's by default) item count for
        `bucket_name` once it reads at least `at_least`. The counter
        `_wait_for_replication_to_catchup` compares, so the two agree on
        what was written. required=False returns the count read at the
        deadline instead of failing (STAT_UNAVAILABLE when that read
        failed): for a caller to which a count that never comes is an
        outcome it asserts on itself (_batch_to_target, for BL-4)."""
        cluster = cluster or self.src_cluster
        rest = RestConnection(cluster.get_master_node())
        deadline = time.time() + timeout
        while True:
            count = bucket_stat_total(rest, bucket_name, log=self.log)
            if count != STAT_UNAVAILABLE and count >= at_least:
                return count
            if time.time() >= deadline:
                if not required:
                    return count
                self.fail("{0} on {1} reads {2} items after {3}s, expected "
                          "at least {4}".format(
                              bucket_name, cluster.get_name(), count, timeout,
                              at_least))
            time.sleep(interval)

    def _source_item_counts(self):
        """{bucket name: the source's item count now}."""
        return {bucket.name: self._wait_for_items(bucket.name, 0)
                for bucket in self.src_cluster.get_buckets()}

    def _wait_for_batch(self, before, num_items):
        """Wait until every bucket of the source holds `num_items` more
        items than `before` (from _source_item_counts)."""
        for name, count in before.items():
            self._wait_for_items(name, count + num_items)

    def assert_replicates_new_data(self, key_prefix, num_items=100):
        """A second batch written after the event, so the count check cannot
        be satisfied by 0 == 0 -- and proven to have reached the source, so
        it cannot be satisfied by the first load's N == N either when
        `load_second_batch` silently writes nothing."""
        before = self._source_item_counts()
        self.load_second_batch(key_prefix, num_items=num_items)
        self._wait_for_batch(before, num_items)
        self.assert_replication_moving()

    # ---- topology ------------------------------------------------------------

    def cluster_of(self, name):
        """The cluster an `on_cluster` conf value names, C1 or C2."""
        if name not in ("C1", "C2"):
            self.fail("on_cluster: expected C1 or C2, got {0!r}".format(name))
        return self.get_cb_cluster_by_name(name)

    def provision_spare(self, cluster):
        """Reserve one spare for `cluster` and prepare it to join. Returns
        the spare; the cluster's next rebalance-in or swap rebalance adds
        it.

        A spare is in no cluster's get_nodes(), so `_build_pki` gave it
        nothing. In this fixture a join needs all of: the cluster's CA and
        an internal certificate of the spare's own signed by it, like every
        node; node encryption on the spare; and the generated CAs trusted
        both ways. The join dials the nodes' TLS distribution port, whose
        certificates the cluster's generated CA signs, so without the last
        it fails "The certificate is issued by unknown CA".

        The spare's certificate goes into `self.internal_certs`, so the
        probes cover it once it has joined, and its log window starts now
        (its logs still hold the tests it took part in before), so the join
        itself is scanned.

        Undoing this needs nothing of its own. `_restore_joinable_state`
        (tearDown, and a failed setUp) acts on every node in the ini, spares
        included: node encryption off, inbox wiped, and every trusted CA no
        certificate still uses deleted, the generated CAs loaded here
        included. The base teardown ejects a spare that joined.
        """
        spare = cluster.reserve_spare_nodes(1)[0]
        ca_cert, ca_key = self.ca_for(cluster)
        self._trust_ca(cluster, ca_cert, nodes=[spare])
        self._issue_internal_cert(spare, ca_cert, ca_key)
        spare_rest = RestConnection(spare)
        self._enable_node_encryption([spare_rest])
        self._trust_generated_cas(
            RestConnection(cluster.get_master_node()), [spare])
        self._trust_generated_cas(spare_rest, cluster.get_nodes())
        self._since_by_node[spare.ip] = self._read_node_started_utc(spare_rest)
        self.log.info("provisioned spare {0} to join {1}".format(
            spare.ip, cluster.get_name()))
        return spare

    def async_rebalance_in_spare(self, cluster):
        """Start rebalancing into `cluster` the spare `provision_spare`
        reserved for it, as a SPARE_SERVICES node: the spares' ini sections
        name no services. Returns the rebalance task; `.result()` waits for
        it and re-raises its failure. Without `provision_spare` first the
        cluster takes a free node nothing prepared, and the join fails on
        an unknown CA."""
        return cluster.async_rebalance_in(services=[SPARE_SERVICES])

    def _generated_ca_pems(self, rest):
        """The PEM of each generated CA `rest`'s node trusts; at least one,
        or the test fails."""
        pems = [ca["pem"] for ca in rest.get_trusted_CAs()
                if ca.get("type") == "generated"]
        self.assertTrue(pems, "{0} lists no generated CA".format(rest.ip))
        return pems

    def _trust_generated_cas(self, rest, nodes):
        """Make `nodes` trust every generated CA that `rest`'s node (and
        so its cluster) trusts."""
        pems = self._generated_ca_pems(rest)
        for node in nodes:
            for index, pem in enumerate(pems):
                # A file of its own, or it would replace the cluster CA's
                filename = "generated-{0}-{1}.pem".format(
                    rest.ip.split(".")[0], index)
                self.assertTrue(
                    install_ca_cert(node, pem, filename=filename),
                    "{0} did not load the generated CA {1} from {2}".format(
                        node.ip, index, rest.ip))

    def _wait_for_rebalance_running(self, cluster, task, timeout=180):
        """Return once ns_server on `cluster` reports `task`'s rebalance
        running. A rebalance-in first adds the node, which takes seconds."""
        rest = RestConnection(cluster.get_master_node())
        deadline = time.time() + timeout
        while rest._rebalance_progress_status() != "running":
            if task.done():
                task.result()
                self.fail("the rebalance on {0} finished before it was seen "
                          "running".format(cluster.get_name()))
            if time.time() >= deadline:
                self.fail("no rebalance running on {0} within {1}s of "
                          "starting one".format(cluster.get_name(), timeout))
            time.sleep(1)

    def rebalance_while_loading(self, cluster, kind, key_prefix, during=None,
                                measurement="TOP-1"):
        """Rebalance `cluster` -- `kind` is in, out or swap; in and swap add
        the spare `provision_spare` reserved -- while `self._num_items` new
        documents are written to the source, and wait for both. The load
        starts once the rebalance is running, not merely requested.
        `during()`, when given, runs once the rebalance is seen running and
        before the load starts; what it returns is returned (None without
        one). The timings go on an `IPC-FACT <measurement>:` line."""
        starts = {
            "in": lambda: self.async_rebalance_in_spare(cluster),
            "out": cluster.async_rebalance_out,
            "swap": lambda: cluster.async_swap_rebalance(
                services=[SPARE_SERVICES]),
        }
        before = self._source_item_counts()
        started = time.time()
        outcome = None
        rebalance = starts[kind]()
        try:
            self._wait_for_rebalance_running(cluster, rebalance)
            running_after = time.time() - started
            if during is not None:
                outcome = during()
            for load in self.load_second_batch(
                    key_prefix, num_items=self._num_items, wait=False):
                load.result()
            loaded_after = time.time() - started
        finally:
            rebalance.result()
        self._fact(measurement, "rebalance_kind={0} on {1}: running after "
                                "{2:.0f}s, load of {3} done after {4:.0f}s, "
                                "rebalance done after {5:.0f}s".format(
                                    kind, cluster.get_name(), running_after,
                                    self._num_items, loaded_after,
                                    time.time() - started))
        self._wait_for_batch(before, self._num_items)
        return outcome

    def rebalance_and_assert_ipc_holds(self, setup_replication,
                                       key_prefix="ipc-reb-",
                                       measurement="TOP-1",
                                       provisioned=None):
        """TOP-1's body, which REF-9 shares: `setup_replication()` builds the
        replication -- load_and_setup_xdcr for TOP-1, the full-encryption
        certificate reference for REF-9 -- and then `on_cluster` (C1 or C2)
        is rebalanced (`rebalance_kind`: in, out or swap) while new data is
        written, and assert_ipc_holds_after_topology_change checks it.
        `key_prefix` names the documents written after the rebalance; those
        written during it get `during-` after it. `measurement` labels the
        rebalance's IPC-FACT line. `provisioned(spare)`, when given, runs
        once an in or swap row's spare is provisioned, before the
        rebalance."""
        kind = self._input.param("rebalance_kind", "in")
        if kind not in REBALANCE_KINDS:
            self.fail("rebalance_kind: expected one of {0}, got {1!r}".format(
                REBALANCE_KINDS, kind))
        cluster = self.cluster_of(self._input.param("on_cluster", "C1"))
        setup_replication()
        self.assert_ipc_matches_setting(cluster)
        if kind in ("in", "swap"):
            spare = self.provision_spare(cluster)
            if provisioned is not None:
                provisioned(spare)
        self.rebalance_while_loading(cluster, kind, key_prefix + "during-",
                                     measurement=measurement)
        self.assert_ipc_holds_after_topology_change(cluster, key_prefix)

    def listed_members(self, cluster):
        """{host: clusterMembership} of every node `cluster`'s master lists
        in pools/default: MEMBER, or ADDED_NOT_REBALANCED for a node added
        and not yet rebalanced in. Fails when the master does not list
        itself, so that a read that failed cannot pass for a list that did
        not change."""
        master = cluster.get_master_node()
        pools = RestConnection(master).get_pools_default()
        listed = {node["hostname"].rsplit(":", 1)[0]:
                  node.get("clusterMembership")
                  for node in pools.get("nodes", [])}
        self.assertIn(master.ip, listed,
                      "pools/default on {0} does not list {1} itself: "
                      "{2}".format(cluster.get_name(), master.ip, listed))
        return listed

    def prepare_spare_for_cert_join(self, cluster, spare):
        """Put `spare`, provision_spare's and still standalone, in the state
        every join of it through the client-certificate path starts from,
        once per test, and return the record undo_spare_join works from:
        provisioned with the ini's administrator credentials, and on the
        spare itself clientCertAuth `hybrid` and the setting the row's
        `spare_ipc` names (on, the default, or off), each read back there.
        The spare, not `cluster`, authenticates the master's engage call
        (ENGAGE_PATH), so its own state is what a join meets.

        Provisioned because a node ejected from a cluster comes back
        without credentials (RebalanceTask and cleanup_cluster wait for its
        `pools` to empty), and such a node may let an anonymous request in
        as an administrator: a join, and every probe of the spare, would
        then show nothing. Its credentials are set as NodeInitializeTask
        sets a node's (RestConnection.init_cluster, the ini's username and
        password, which every other join and the restore path use), and
        _check_spare_before_join proves before each join that the spare
        refuses a request with neither certificate nor credentials. What
        the spare answered such a request before, provisioned or not, is
        logged first.

        The setting is written only when the spare reads otherwise, since a
        write pins it (MB-74433). A standalone node answers diag/eval from
        its own host only ("API is accessible from localhost only", P0's
        logs, 8.5.0-1510), which reading the pin, the spare's clock and its
        logs needs, so unless it already did, it is allowed from this host
        as the framework allows it on every cluster's master (init_cluster)
        and the spare's log window starts again on its own clock. Both are
        recorded first, and undo_spare_join puts them back when the spare
        never joined."""
        record = self._spare_joins.get(spare.ip)
        if record is not None:
            return record
        value = self._input.param("spare_ipc", "on")
        if value not in SPARE_IPC_VALUES:
            self.fail("spare_ipc: expected one of {0}, got {1!r}".format(
                sorted(SPARE_IPC_VALUES), value))
        view = StandaloneNode(spare)
        rest = RestConnection(spare)
        nonlocal_eval, _ = rest.diag_eval("1.", print_log=False)
        # Before anything is written, so the undo knows what to put back.
        record = {"cluster": cluster, "spare": spare,
                  "enabled": SPARE_IPC_VALUES[value], "initial": None,
                  "nonlocal_eval": nonlocal_eval, "joined": False}
        self._spare_joins[spare.ip] = record
        if not nonlocal_eval:
            self._allow_nonlocal_diag_eval(spare, True)
        self._since_by_node[spare.ip] = self._read_node_started_utc(rest)
        provisioned = self._provisioned(rest)
        # A node with no credentials answers an anonymous request as an
        # administrator (M13, 8.5.0-1510: the ejected spare got p2p 200 and
        # /whoami `{"roles":[{"role":"admin"}],"id":"","domain":
        # "anonymous"}`). This line records it per row; /whoami's body names
        # the roles an anonymous caller gets (an identity, no secret).
        whoami = self.mtls_request(None, None, path="/whoami", server=spare)
        self._fact("SPARE-JOIN", "{0} at first: provisioned {1}; with "
                                 "neither certificate nor credentials, POST "
                                 "{2} got HTTP {3} and GET /whoami HTTP {4} "
                                 "{5!r}; diag/eval from this host allowed "
                                 "{6}".format(
                                     spare.ip, provisioned, P2P_PATH,
                                     self._anonymous_probe(spare).status_code,
                                     whoami.status_code, whoami.text[:300],
                                     nonlocal_eval))
        if not provisioned:
            # A node given credentials this way is provisioned (anonymous
            # 401 after it) and is added by addNode as before (M13,
            # 8.5.0-1510). Left provisioned when it never joins: not
            # exercised on 8.5.0-1510.
            self.assertTrue(
                rest.init_cluster(spare.rest_username, spare.rest_password,
                                  spare.port),
                "{0} refused administrator credentials".format(spare.ip))
        record["initial"] = (self.ipc_is_pinned(view), self.ipc_get(view))
        self._fact("SPARE-JOIN", "{0} before a join through the "
                                 "client-certificate path: {1} (pinned, "
                                 "value) {2}, clientCertAuth {3!r}; "
                                 "spare_ipc={4}".format(
                                     spare.ip, self.IPC_SETTING,
                                     record["initial"],
                                     self.client_cert_state(view), value))
        self.set_client_cert_state(view, "hybrid")
        if record["initial"][1] != record["enabled"]:
            self.ipc_set(view, record["enabled"])
        return record

    @staticmethod
    def _provisioned(rest):
        """Whether `rest`'s node has administrator credentials: GET /pools
        lists a pool only then (RebalanceTask reads an empty list as a
        node left unprovisioned by its eject)."""
        return bool(rest.get_pools_info().get("pools"))

    def _anonymous_probe(self, node):
        """POST `{}` to P2P_PATH on `node`'s TLS port with neither a
        certificate nor credentials: ns_server answers 401 to any such
        /xdcr/ request on a node that authenticates."""
        return self._p2p_probe_past_tls(node, None, None)

    def _allow_nonlocal_diag_eval(self, node, allowed):
        """Allow diag/eval on `node` from other hosts than its own, or
        not, through its own host, as the framework does for every
        cluster's master (enable_diag_eval_on_non_local_hosts)."""
        output, _ = on_fresh_shell(
            node, "{0} diag/eval from this host".format(
                "allow" if allowed else "stop allowing"),
            lambda shell: shell.enable_diag_eval_on_non_local_hosts(
                state=allowed))
        self.assertTrue(output and "ok" in output,
                        "{0}: allow_nonlocal_eval={1} not set: {2}".format(
                            node.ip, allowed, output))

    def _check_spare_before_join(self, record):
        """Before each join of the spare: it is provisioned and refuses a
        request with neither certificate nor credentials (401), so that
        what follows can show something; its own setting reads what the
        row names, its clientCertAuth reads hybrid, and its own internal
        certificate alone is refused there with the setting on and let
        through with it off, the same certificate with administrator
        credentials let through either way (assert_ipc_matches_setting on
        the spare alone)."""
        spare = record["spare"]
        view = StandaloneNode(spare)
        anonymous = self._anonymous_probe(spare)
        provisioned = self._provisioned(RestConnection(spare))
        self.assertTrue(
            provisioned and rejected_auth(anonymous),
            "{0} is not provisioned or does not authenticate just before a "
            "join (provisioned {1}; a request with neither certificate nor "
            "credentials got HTTP {2}, expected 401), so neither the "
            "certificate probe nor the join would show anything".format(
                spare.ip, provisioned, anonymous.status_code))
        self.assertEqual(record["enabled"], self.ipc_get(view),
                         "{0} reads {1} otherwise than the row asks just "
                         "before a join".format(spare.ip, self.IPC_SETTING))
        self.assertEqual("hybrid", self.client_cert_state(view),
                         "{0}'s clientCertAuth just before a join".format(
                             spare.ip))
        # A standalone node enforces its own setting on its internal
        # certificate (M13, 8.5.0-1510, the setting on).
        self.assert_ipc_matches_setting(view)

    def add_spare_with_client_cert(self, cluster, spare, user, password):
        """addNode for `spare` on `cluster`'s master with clientCertAuth=true
        and `user` / `password` for the spare, addressed as the framework's
        own join addresses it (RebalanceTask.add_nodes), the spare put in
        the shared state first and checked (prepare_spare_for_cert_join,
        _check_spare_before_join). Returns the otpNode; raises
        AddNodeException when the join is refused."""
        record = self.prepare_spare_for_cert_join(cluster, spare)
        self._check_spare_before_join(record)
        # ns_server takes the client-certificate path for addNode on
        # clientCertAuth=true (TOP-3's spare_ipc=off row, 8.5.0-1510: with
        # empty credentials the join was accepted and the spare served the
        # engage call 200 as @internal).
        otp_node = RestConnection(cluster.get_master_node()).add_node(
            user, password, spare.cluster_ip, spare.port,
            services=[SPARE_SERVICES], client_cert_auth=True)
        record["joined"] = True
        return otp_node

    def try_spare_join(self, cluster, spare, user, password):
        """add_spare_with_client_cert, with a refusal returned rather than
        raised: None when the join was accepted, else what ns_server
        answered. Fails when add_node refused by itself and sent nothing
        (ADD_NODE_PRE_SEND): then ns_server never answered the join."""
        try:
            self.add_spare_with_client_cert(cluster, spare, user, password)
            return None
        except AddNodeException as error:
            answer = server_refusal(error)
            self.assertIsNotNone(
                answer, "add_node refused the join of {0} itself, sending "
                        "nothing ({1}): ns_server never answered it".format(
                            spare.ip, error))
            return answer

    def engage_answers(self, spare, since):
        """What the spare answered the master's engage calls from `since`
        (its own clock), by whom: access_answers of its
        HTTP_ACCESS_INTERNAL_LOG lines for ENGAGE_PATH, once one is logged
        or ENGAGE_LOG_WAIT s have passed. An empty answer means the spare
        logged none: the master did not call it."""
        if not wait_for_goxdcr_phrase(spare, ENGAGE_PATH,
                                      timeout=ENGAGE_LOG_WAIT, interval=5,
                                      since=since,
                                      log_name=HTTP_ACCESS_INTERNAL_LOG):
            return {}
        return access_answers(goxdcr_log_count(
            spare, ENGAGE_PATH, since=since,
            log_name=HTTP_ACCESS_INTERNAL_LOG, lines=True))

    def undo_spare_join(self, cluster, spare, failed):
        """For the `finally` of a test that joins `spare` to `cluster`
        through the client-certificate path: undo what
        prepare_spare_for_cert_join and a join left (_spare_join_undo_steps).
        Every step runs; with the test `failed`, none of their errors can
        replace its own (undo_after_test)."""
        record = self._spare_joins.pop(spare.ip, None)
        if record is not None:
            self.undo_after_test(failed, self._spare_join_undo_steps(record))

    def _spare_join_undo_steps(self, record):
        """(what, step) of undoing `record`'s spare join: first, a spare
        left added and not rebalanced in is ejected through its cluster's
        master (ejectNode), so it cannot be rebalanced into the cluster by
        a later setUp's init; then, when the spare never joined, its own
        setting goes back to what it read before the test, and diag/eval
        from this host is refused again if it was. Its credentials stay:
        nothing but a reset takes them off (see
        prepare_spare_for_cert_join)."""
        cluster, spare = record["cluster"], record["spare"]

        def cancel_add():
            if (self.listed_members(cluster).get(spare.ip)
                    != ADDED_NOT_REBALANCED):
                return
            # Listed as added, so ns_server took the join even if its
            # addNode reply was lost (the fix wave's TOP-3 off row): the
            # eject below resets the spare, which leaves the two steps
            # after this nothing to put back. A no-op where the reply came.
            record["joined"] = True
            master = cluster.get_master_node()
            rest = RestConnection(master)
            otp_nodes = [node.id for node in rest.node_statuses()
                         if node.id.endswith("@" + spare.ip)]
            self.assertEqual(1, len(otp_nodes),
                             "nodeStatuses names {0} {1} time(s)".format(
                                 spare.ip, len(otp_nodes)))
            # ejectNode removes a node added and not rebalanced in
            # (8.5.0-1510, the fix wave's TOP-3 off row after a stalled
            # addNode reply: `ejectNode successful`, then not listed; a
            # passing row never gets here). eject_node returns True when
            # ns_server takes it, and on most refusals raises TypeError (it
            # searches ns_server's bytes answer for a str); either way the
            # listing below is what tells.
            try:
                rest.eject_node(master.rest_username, master.rest_password,
                                otp_nodes[0])
            except TypeError as error:
                self.log.warning("ejectNode of {0} was refused ({1}): the "
                                 "listing decides".format(spare.ip, error))
            left = self.listed_members(cluster).get(spare.ip)
            self._fact("SPARE-JOIN", "ejected {0}, left added and not "
                                     "rebalanced in: {1} now lists it as "
                                     "{2!r}".format(spare.ip,
                                                    cluster.get_name(), left))
            self.assertIsNone(left, "{0} still lists {1} after ejectNode: "
                                    "tearDown's cleanup is the remover left"
                                    .format(cluster.get_name(), spare.ip))

        def never_joined():
            # A spare that joined took the cluster's config, which is not
            # its own to put back; ejected, ns_server resets it (8.5.0-1510:
            # after M13's join and eject the next SPARE-JOIN read it
            # unprovisioned, the setting unpinned, clientCertAuth disable).
            return not (record["joined"]
                        or spare.ip in self.listed_members(cluster))

        def put_setting_back():
            if record["initial"] is not None and never_joined():
                self.ipc_restore(StandaloneNode(spare),
                                 initial=record["initial"])

        def put_diag_eval_back():
            # After the setting: putting it back reads the pin by diag/eval.
            if not record["nonlocal_eval"] and never_joined():
                self._allow_nonlocal_diag_eval(spare, False)

        return (("cancel the add of {0} to {1}".format(spare.ip,
                                                        cluster.get_name()),
                 cancel_add),
                ("put {0}'s own {1} back".format(spare.ip, self.IPC_SETTING),
                 put_setting_back),
                ("refuse diag/eval on {0} from this host again".format(
                    spare.ip), put_diag_eval_back))

    def pre_add_spare(self, cluster, spare):
        """TOP-3's join, which TOP-4 shares: add `spare`, which
        provision_spare reserved for `cluster`, through the
        client-certificate path with the administrator's credentials, and
        do not rebalance. Fails unless the master then lists it
        ADDED_NOT_REBALANCED.

        From here until rebalance_in_pre_added the spare is added to
        `cluster` but in no cluster object's node list, so no probe or scan
        covers it. A test that fails in that gap leaves it so: its
        `finally` (undo_spare_join) ejects it (ejectNode). Behind that,
        XDCRNewBaseTest's cleanup of `cluster` starts at its master, which
        ejects in one rebalance every node nodeStatuses lists but itself
        (8.5.0-1510: that list holds an added node), at tearDown and again
        at the next setUp."""
        master = cluster.get_master_node()
        self.add_spare_with_client_cert(cluster, spare, master.rest_username,
                                        master.rest_password)
        listed = self.listed_members(cluster)
        self.assertEqual(
            ADDED_NOT_REBALANCED, listed.get(spare.ip),
            "{0} lists {1} as {2!r} after the join through the "
            "client-certificate path was accepted: {3}".format(
                cluster.get_name(), spare.ip, listed.get(spare.ip), listed))

    def rebalance_in_pre_added(self, cluster, spare, measurement):
        """Rebalance into `cluster` the spare pre_add_spare added, through
        async_rebalance_in_spare: its RebalanceTask adds the node again
        first, and passes over what ns_server answers the second add of an
        added node (8.5.0-1510: "already added to this cluster"). An
        AddNodeException there fails the row.

        async_rebalance_in appends the spare to the cluster object's node
        list before its task runs, so the probes, assert_p2p_exchange and
        tearDown's cleanup cover it. Fails unless the spare then is in that
        list once, the master lists it MEMBER, and the two lists agree,
        which an `IPC-FACT <measurement>:` line logs."""
        self.async_rebalance_in_spare(cluster).result()
        nodes = [node.ip for node in cluster.get_nodes()]
        listed = self.listed_members(cluster)
        self._fact(measurement, "rebalanced the pre-added {0} in; {1} lists "
                                "{2}".format(spare.ip, cluster.get_name(),
                                             listed))
        self.assertEqual(1, nodes.count(spare.ip),
                         "{0}'s node list holds {1} {2} time(s): {3}".format(
                             cluster.get_name(), spare.ip,
                             nodes.count(spare.ip), nodes))
        self.assertEqual(
            {ip: MEMBER for ip in nodes}, listed,
            "{0}'s node list {1} and what its master lists in pools/default "
            "disagree after the rebalance".format(cluster.get_name(), nodes))

    def assert_ipc_holds_after_topology_change(self, cluster, key_prefix,
                                               enforced=True):
        """The checks after a rebalance or failover on `cluster`, whose
        setting must be on: the hot configuration covers every node now in
        it, each node refuses its own internal certificate alone, p2p
        reaches every peer with nothing failing, and new data replicates.
        enforced=False, for a cluster whose setting is off: each node lets
        its own internal certificate alone through instead."""
        self.assert_no_peer_cert_refusals()
        self.assert_internal_certs_in_play(cluster)
        if enforced:
            self.assert_ipc_enforced(cluster)
        else:
            self.assert_ipc_not_enforced(cluster)
        source_restarted = False
        if len(cluster.get_nodes()) > 1:
            # restarts `cluster`'s pipelines
            self.assert_p2p_exchange(cluster)
            source_restarted = cluster is self.src_cluster
        else:
            self.log.info("{0} is down to one node, so p2p has no peer: "
                          "assert_p2p_exchange skipped, failure markers "
                          "still scanned".format(cluster.get_name()))
            self.assert_no_p2p_failure_markers(cluster)
        # A running pipeline does not stream the vbuckets its node gained:
        # goxdcr restarts it by itself only once the topology has been
        # stable for MaxTopologyStableCountBeforeRestart=30 checks at
        # TopologyChangeCheckInterval=10 s (MaxTopologyChangeCountBeforeRestart
        # =30; read on 8.5.0-1510), about five minutes after the rebalance --
        # longer than the data check waits. So the pipeline the checked data
        # goes through, the source's, is restarted here unless
        # assert_p2p_exchange just did.
        if not source_restarted:
            self.restart_pipeline(self.src_cluster)
        self.assert_replicates_new_data(key_prefix)

    def prepare_failover(self, cluster):
        """(victim, orchestrator, failed_over_since) for a failover on
        `cluster`, after checking everything logged so far.

        The victim is never the framework's master node: the cluster
        helpers make every call, the rebalance included, through the master
        node, which must stay a member that answers. Among the other nodes
        it is one that is not the orchestrator, when there is one, so that
        leadership stays put during the disruption; otherwise it is the
        orchestrator itself, and the fact line says so. On 8.5.0-1510,
        once the masters ran `index, kv, n1ql`, the kv-only second node
        took orchestration at every cluster build, so a two-node cluster
        had no other node to disrupt.
        A cluster with no node but its master fails the test.
        `failed_over_since` is the victim's own clock, read before the checks
        so that they overlap the span restart_window_after_add_back reports
        on. The checks cover every node up to now -- goxdcr failure markers
        and memcached peer-certificate refusals -- because a non-graceful
        failover moves the victim's window past its add-back."""
        orchestrator = self.get_orchestrator_node(cluster)
        master = cluster.get_master_node()
        candidates = [node for node in cluster.get_nodes()
                      if node.ip != master.ip]
        if not candidates:
            self.fail("{0} has no node other than its master node {1}: the "
                      "fixture does not meet this test's precondition".format(
                          cluster.get_name(), master.ip))
        victim = next((node for node in candidates
                       if node.ip != orchestrator.ip), candidates[0])
        self._fact("TOP-2", "{0}: orchestrator {1}, framework master {2}, "
                            "victim {3}{4}".format(
                                cluster.get_name(), orchestrator.ip,
                                master.ip, victim.ip,
                                "" if victim.ip != orchestrator.ip else
                                ", the orchestrator itself: the only node "
                                "other than the master"))
        failed_over_since = self._read_node_started_utc(RestConnection(victim))
        self.assert_no_p2p_failure_markers(cluster)
        self.assert_no_peer_cert_refusals()
        return victim, orchestrator, failed_over_since

    def wait_for_member(self, cluster, node, state, test, timeout, since):
        """Seconds from `since` (a time.time()) until `cluster`'s master node
        lists `node` with `test(member)` true; waits up to `timeout`.
        `state` names what is waited for."""
        rest = RestConnection(cluster.get_master_node())
        deadline = time.time() + timeout
        while True:
            if any(member.ip == node.ip and test(member)
                   for member in rest.get_nodes(get_all_nodes=True)):
                return time.time() - since
            if time.time() >= deadline:
                self.fail("{0} does not list {1} as {2} {3:.0f}s on".format(
                    cluster.get_name(), node.ip, state, time.time() - since))
            time.sleep(2)

    def wait_until_listed(self, cluster, node, status, timeout, since):
        """wait_for_member for `node` listed with `status`, ns_server's own
        word for it in pools/default (`healthy`, `unhealthy`), which also
        names the wait in its failure."""
        return self.wait_for_member(
            cluster, node, status, lambda member: member.status == status,
            timeout, since)

    def with_couchbase_stopped(self, nodes, while_stopped, before_stop=None):
        """Stop Couchbase on each of `nodes` in turn, each over a fresh
        connection, and call `while_stopped(stopped)`, `stopped` being
        time.time() once the last stop returned. Whatever happens, in a
        `finally`, Couchbase is started again on every one of `nodes`
        (_start_couchbase_again), each start attempted whatever the ones
        before it raised, and only then is each node whose start went
        through waited for until it answers (_wait_couchbase_answering): a
        node of a cluster stopped whole may not count itself ready while
        its peers are still down; when a start failed, no node is waited
        for. With one node that is its start, then its wait, as ever.
        Every failure but the one raised is logged; the one
        raised, once all were tried, is the first that is not an Exception
        (a Ctrl-C, start_couchbase's sys.exit), which also ends the waits,
        else the first. Like a start in a plain `finally`, it replaces an
        error the stops or while_stopped raised, which stays in its chain.
        `before_stop()`, when given, runs first inside the same `try`.
        Returns (stopped, seconds from `stopped` until the last wait
        returned, what while_stopped returned).

        A stop command sent proves nothing: `while_stopped` shows it took
        (the master lists the node unhealthy, or its REST port refuses).
        A process killed meanwhile runs no `finally`: the restore path at
        the next setUp starts Couchbase where it finds it stopped
        (_start_if_stopped).
        Not NodeHelper.do_a_warm_up nor restart_couchbase_on_all_nodes:
        they stop and start over one connection, whose death leaves a node
        stopped with no `finally` to start it."""
        stopped = None
        try:
            if before_stop is not None:
                before_stop()
            for node in nodes:
                on_fresh_shell(node, "stop Couchbase",
                               lambda shell: shell.stop_couchbase())
            stopped = time.time()
            outcome = while_stopped(stopped)
        finally:
            failures, started = [], []
            for node in nodes:
                try:
                    self._start_couchbase_again(node)
                    started.append(node)
                # Not only Exception: start_couchbase calls sys.exit when
                # Couchbase is not running after its tries, and the nodes
                # after this one must still be started.
                except BaseException as error:
                    failures.append((node, error))
            # A failed start is what is raised; with a peer of a cluster
            # stopped whole still down, waiting for the others would only
            # spend up to 300 s each.
            start_failed = bool(failures)
            for node in started:
                if start_failed or any(not isinstance(error, Exception)
                                       for _, error in failures):
                    break
                try:
                    self._wait_couchbase_answering(node)
                except BaseException as error:
                    failures.append((node, error))
            if failures:
                raised = next((error for _, error in failures
                               if not isinstance(error, Exception)),
                              failures[0][1])
                for node, error in failures:
                    if error is not raised:
                        self.log.error(
                            "starting Couchbase on {0}, or waiting for it, "
                            "failed too: {1}: {2}".format(
                                node.ip, type(error).__name__,
                                str(error)[:300]))
                raise raised
        return stopped, time.time() - stopped, outcome

    def with_node_partitioned(self, cluster, node, while_cut):
        """Cut `node` off from its peers in `cluster` with blackhole routes
        (blackhole_between: each connect on the p2p port, both ways, gets
        through before the routes and fails after them) and call
        `while_cut(cut)`, `cut` being time.time() once the routes are in.
        The cut then lasts until `cluster`'s master lists `node`
        `unhealthy` -- a wait on the listing, bounded by NODEDOWN_DETECTION
        s from the cut, never a sleep -- and the same connects are shown
        still failing, so the whole cut held. The routes are removed in a
        `finally` (when the test failed already, a failed removal is logged
        and the restore path at tearDown sweeps what is left); then the
        connects are shown getting through again and the master is waited
        for until it lists `node` healthy, within 120 s of the heal.

        Returns (seconds from the cut until the unhealthy listing was seen,
        which is read first once while_cut has returned, so it is the
        detection time only for a while_cut that returns at once; seconds
        the cut lasted, seconds from the heal until the healthy listing,
        what while_cut returned). `node` is not the framework's master
        (prepare_failover's choice), through which the listings are read;
        it may be the orchestrator."""
        peers = [other for other in cluster.get_nodes()
                 if other.ip != node.ip]
        passed = False
        try:
            self.blackhole_between(node, peers)
            cut = time.time()
            outcome = while_cut(cut)
            down = self.wait_until_listed(
                cluster, node, "unhealthy",
                max(0, cut + NODEDOWN_DETECTION - time.time()), cut)
            self.assert_tcp_reachability(node, peers, reachable=False)
            passed = True
        finally:
            self.undo_after_test(not passed, [(
                "remove the blackhole routes around {0}".format(node.ip),
                lambda: self.remove_blackhole_between(node, peers))])
        healed = time.time()
        self.assert_tcp_reachability(node, peers, reachable=True)
        healthy = self.wait_until_listed(cluster, node, "healthy", 120,
                                         healed)
        return down, healed - cut, healthy, outcome

    def _start_couchbase_service(self, node):
        """The start command alone, over a fresh connection, no wait after
        it: the one copy _start_couchbase_again and the restore path's
        _start_if_stopped share. start_couchbase does nothing when Couchbase
        runs already; it gives up with sys.exit when Couchbase is not
        running after its tries. Its commands read the exit status of none
        and keep execute_command's default read timeout (600 s)."""
        on_fresh_shell(node, "start Couchbase",
                       lambda shell: shell.start_couchbase())

    def _start_couchbase_again(self, node):
        """Start Couchbase on `node`, which this test stopped; no wait (see
        _wait_couchbase_answering). A new connection, not the one that
        stopped it: that transport may have died since (an EOFError, seen
        twice against 8.5.0-1510)."""
        try:
            self._start_couchbase_service(node)
        except Exception as error:
            raise RuntimeError(
                "Couchbase is STOPPED on {0}: this test stopped it and could "
                "not start it again ({1}: {2})".format(
                    node.ip, type(error).__name__, error)) from error

    def _wait_couchbase_answering(self, node):
        """Wait until `node`, where _start_couchbase_again started
        Couchbase, answers and reports itself healthy (nodes/self), 300 s
        at most."""
        try:
            NodeHelper.wait_node_restarted(node, self, wait_time=300,
                                           check_service=True)
        except Exception as error:
            raise RuntimeError(
                "Couchbase on {0} is not answering 300s after this test "
                "started it again (it had stopped it); it may still be "
                "stopped ({1}: {2})".format(
                    node.ip, type(error).__name__, error)) from error

    def restart_window_after_add_back(self, node, failed_over_since):
        """Restart `node`'s log window now that its add-back rebalance is
        done, after logging (not asserting) the p2p failure-marker lines and
        memcached peer-certificate refusals it logged from
        `failed_over_since` (see prepare_failover) until now. For a node
        failed over without handing its vbuckets over (hard, auto); every
        other node keeps its window.

        After a hard failover of a live node, goxdcr on it still holds its
        old vbuckets: its VB master check is answered "shows vbs ... as
        masters as well" by the peer that took them, and it logs
        `P2P PreReplicate Ckpt Pull and merge had errors` once -- identical
        with the setting off (hard + full, measured on 8.5.0-1510). No text
        exclusion like the Prometheus scrape's can drop it: that marker is
        generic and is logged for an authentication error too, so the
        node's own window moves instead. The memcached refusal check reads
        the same window for this node; that is accepted."""
        counts = self.marker_counts(node, failed_over_since)
        refused = goxdcr_log_count(node, MEMCACHED_CERT_REFUSED,
                                   since=failed_over_since,
                                   log_name="memcached.log")
        self._fact("TOP-2", "{0} logged while failed over, per failure "
                            "marker: {1}; memcached peer-certificate "
                            "refusals: {2}".format(node.ip, counts, refused))
        self._since_by_node[node.ip] = self._read_node_started_utc(
            RestConnection(node))

    # ---- run record ----------------------------------------------------------

    def marker_counts(self, node, since, until=None):
        """{marker: lines} of each p2p failure marker `node` logged from
        `since` (its own clock), before `until` if given; Prometheus scrape
        lines left out. Logged as a fact, never asserted."""
        return {marker: goxdcr_log_count(node, marker, since=since,
                                         until=until,
                                         exclude=PROMETHEUS_SCRAPE_PATH)
                for marker in P2P_FAILURE_MARKERS}

    def _fact(self, measurement, text):
        """A measured fact, on an `IPC-FACT <measurement>:` line, so one
        grep of the test log collects every fact of a run."""
        self.log.info("IPC-FACT {0}: {1}".format(measurement, text))

    @staticmethod
    def _loggable_error(text):
        """A refusal's body for the log, truncated. Withheld whole if it
        holds a PEM: the request it answers can carry a private key."""
        return "<withheld: holds a PEM>" if "BEGIN " in text else text[:300]
