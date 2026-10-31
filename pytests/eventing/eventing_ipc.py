"""
Internal-identity Password Check (IPC) under mTLS tests for Eventing -- MB-73874.

See IPCBase for the feature itself. In short: with the cluster setting
internalIdentityPasswordCheckUnderMtls enabled, a client certificate carrying
the reserved SAN <name>@internal.couchbase.com is still chain-validated at the
TLS layer but no longer establishes identity. The request must carry its own
credentials, and Eventing's own internal traffic (DCP, N1QL from handlers,
metadata) has to authenticate with the cluster's internal password instead of
leaning on the certificate.

P0 coverage, two angles:

Eventing's own HTTPS port (18096) -- the attacker's side:
  1. A forged certificate (trusted CA, unrelated subject, injected internal
     SAN) alone gets nothing with IPC on, and reproduces the bypass with IPC
     off -- the "before" evidence.
  2. A genuine internal certificate plus credentials gets exactly that
     account's permissions -- the certificate contributes no privilege.

Eventing's internal traffic -- the "did we break Eventing" side:
  3. Full function lifecycle with a N1QL handler (Eventing -> Query -> KV)
     under clientCertAuth + n2n encryption, IPC on vs off.
  4. Toggling IPC at runtime under load with a deployed function: no
     restart, no lost mutations, no auth errors.

P1 coverage:

Eventing's HTTPS port, more exploit angles:
  5. Every refusal must not leak the internal identity or certificate
     material in the response body (checked inside _assert_no_access, so it
     runs on every refusal in every test).
  6. Genuine certificate + bad credentials (wrong password, unknown user,
     locked user, empty Basic header): 401, never the certificate's identity.
  7. Keep-alive: identity is evaluated per request, not per connection.
  8. A connection opened with IPC off loses its certificate-derived access on
     the next request once IPC is turned on.

Eventing's internal traffic vs the internal password:
  9. Rotation (timed and on demand) under load -- no lost mutations.
 10. Eventing killed / node stopped across rotations -- resyncs and resumes.
 11. Eventing started for the first time on a node with IPC already on --
     picks up the internal password with no admin action.

Unlike the CRL suite, a rejection here must be an application-layer 401/403
AFTER a successful TLS handshake. A TLS-layer failure would mean the
certificate never reached the code under test, so it is treated as a failure.
"""
import base64
import http.client
import json
import re
import socket
import ssl
import time

import requests
import urllib3

from pytests.eventing.eventing_base import EventingBaseTest
from pytests.eventing.eventing_constants import HANDLER_CODE, HANDLER_CODE_FTS_QUERY_SUPPORT, HANDLER_CODE_ANALYTICS
from pytests.fts.fts_callable import FTSCallable
from pytests.security.ipc_base import IPCBase
from pytests.security.ntonencryptionBase import ntonencryptionBase
from lib.membase.api.rest_client import RestConnection
from lib.membase.helper.cluster_helper import ClusterOperationHelper
from lib.remote.remote_util import RemoteMachineShellConnection

import logging
log = logging.getLogger()

# Server verification is skipped on purpose (see IPCBase.mtls_request), so
# silence the per-request warning that would otherwise flood the logs.
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


class EventingIPC(IPCBase, EventingBaseTest):
    # Case-insensitive pattern for auth failures in eventing.log. Counted as a
    # delta across the test, so earlier noise in the same log does not count.
    AUTH_ERROR_PATTERN = "unauthori[sz]ed|authentication fail|auth fail|invalid credentials"
    # Must never appear in a refusal returned to an unauthenticated caller.
    LEAK_MARKERS = ("internal.couchbase.com", "@internal", "@eventing", "BEGIN CERTIFICATE", "PRIVATE KEY")
    DEFAULT_ROTATION_INTERVAL_MS = 1800000

    def setUp(self):
        super(EventingIPC, self).setUp()  # IPCBase: setting snapshot + CA trust; EventingBaseTest.setUp() via MRO
        self.eventing_ssl_port = self.input.param("eventing_ssl_port", 18096)
        self.client_cert_auth_state = self.input.param("client_cert_auth_state", "enable")
        self.ipc_enabled = self.input.param("ipc_enabled", True)
        self.enable_n2n = self.input.param("enable_n2n", False)
        self.ntonencrypt_level = self.input.param("ntonencrypt_level", "all")
        self.handler = self.input.param("handler", "bucket_op")
        self.rotation_rounds = self.input.param("rotation_rounds", 3)
        self.rotation_interval_ms = self.input.param("rotation_interval_ms", 60000)
        self.restart_mode = self.input.param("restart_mode", "kill_producer")
        self._n2n_enabled = False
        self._cert_auth_state = "disable"
        self._probe_certs = {}
        self._rotation_interval_changed = False
        self.admin_auth = (self.master.rest_username, self.master.rest_password)
        self.log.info("clientCertAuth state={0}, ipc_enabled={1}, enable_n2n={2}, ntonencrypt_level={3}, "
                      "eventing_ssl_port={4}".format(self.client_cert_auth_state, self.ipc_enabled,
                                                     self.enable_n2n, self.ntonencrypt_level, self.eventing_ssl_port))
        self.eventing_node = self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=False)
        # IPCBase pins self.rest to master; function calls (create/deploy) need the actual Eventing node.
        # test_eventing_service_added_to_new_node_with_ipc starts with no Eventing node and sets it later.
        if self.eventing_node:
            self.rest = RestConnection(self.eventing_node)

    def tearDown(self):
        if getattr(self, "_rotation_interval_changed", False):
            try:
                RestConnection(self.master).set_internal_password_rotation_interval(
                    self.DEFAULT_ROTATION_INTERVAL_MS)
            except Exception as exc:
                self.log.warning("Failed to restore internal password rotation interval: {0}".format(exc))
        if getattr(self, "_n2n_enabled", False):  # n2n encryption isn't touched by IPCBase.tearDown()
            try:
                ntonencryptionBase().disable_nton_cluster([self.master])
            except Exception as exc:
                self.log.warning("Failed to disable n2n encryption in tearDown: {0}".format(exc))
        self.log.info("Tearing down EventingIPC test")
        super(EventingIPC, self).tearDown()  # IPCBase: setting restore, clientCertAuth disable, CA/RBAC cleanup

    # -------------------------- Helper Functions --------------------------

    def _enable_n2n_encryption(self):
        """
        Cluster-wide n2n encryption -- same helper as eventing_security.py / eventing_crl.py.
        """
        self.log.info("Enabling n2n encryption cluster-wide (level={0})".format(self.ntonencrypt_level))
        # Only the nodes already in the cluster; a node rebalanced in later inherits the cluster setting
        ntonencryptionBase().setup_nton_cluster(self.servers[:self.nodes_init],
                                                clusterEncryptionLevel=self.ntonencrypt_level)
        self._n2n_enabled = True

    def _setup_cluster_security(self):
        """n2n (if asked for), then clientCertAuth, then the IPC setting -- in that order, so the
        setting is the last thing to change before the function starts processing."""
        if self.enable_n2n:
            self._enable_n2n_encryption()
        self.log.info("Setting clientCertAuth state -> {0}".format(self.client_cert_auth_state))
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        for node in self._eventing_nodes():
            self._wait_for_eventing_ssl_port(node=node)
        self._set_ipc_and_wait(self.ipc_enabled)

    def _enable_client_cert_auth(self, state="enable", prefixes=None):
        super(EventingIPC, self)._enable_client_cert_auth(state=state, prefixes=prefixes)
        self._cert_auth_state = state

    def _eventing_nodes(self):
        return self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=True) or []

    def _probe_cert(self, kind):
        """Cached probe certificates, both signed by the cluster's trusted CA.
        admin  -- subject CN = the administrator, no internal SAN: maps to the administrator through
                  the subject.cn prefix rule, so it only works once the listener asks for a
                  certificate, and IPC does not affect it.
        forged -- the injected internal SAN: 401 with IPC on, 200 with IPC off."""
        if kind not in self._probe_certs:
            if kind == "admin":
                cert, key, _ = self.crl_utils.generate_leaf_cert(self.ca_cert, self.ca_key, self.master.rest_username)
                self._probe_certs[kind] = (self._write_temp_pem(self.crl_utils.cert_to_pem(cert)),
                                           self._write_temp_pem(self.crl_utils.key_to_pem(key)))
            else:
                self._probe_certs[kind] = self.generate_forged_internal_cert()
        return self._probe_certs[kind]

    def _wait_for_eventing_ssl_port(self, timeout=180, interval=5, node=None):
        """Wait until Eventing's HTTPS listener runs with the current clientCertAuth state. A TCP connect
        or an admin-password request would also succeed on the old listener (restarting it can take up
        to 120s), and an old listener that never asks for a certificate turns every cert-only check into
        a false pass. So the probe only succeeds when the certificate is actually used:
          - GET /api/v1/functions with the admin-CN certificate and no credentials returns 200;
          - with clientCertAuth=mandatory, a connection without a certificate is refused at the handshake.
        `node` defaults to self.eventing_node."""
        node = node or self.eventing_node
        cert_path, key_path = self._probe_cert("admin")
        url = "https://{0}:{1}/api/v1/functions".format(node.ip, self.eventing_ssl_port)
        end_time = time.time() + timeout
        last = None
        while time.time() < end_time:
            try:
                resp = self._eventing_mtls_call(cert_path, key_path, "GET", "/api/v1/functions", node=node)
                cert_used = resp.status_code == 200
                last = "admin-CN certificate -> HTTP {0}".format(resp.status_code)
            except requests.exceptions.RequestException as exc:
                cert_used, last = False, "admin-CN certificate -> {0}".format(str(exc)[:120])
            no_cert_refused = True
            if cert_used and self._cert_auth_state == "mandatory":
                try:
                    requests.get(url, verify=False, timeout=10)
                    no_cert_refused, last = False, "mandatory, but a connection without a certificate was accepted"
                except (requests.exceptions.SSLError, requests.exceptions.ConnectionError):
                    pass
            if cert_used and no_cert_refused:
                self.log.info("Eventing on {0} is serving with clientCertAuth={1}".format(node.ip, self._cert_auth_state))
                return
            self.sleep(interval, "Waiting for Eventing on {0} to restart its listener ({1})".format(node.ip, last))
        self.fail("Eventing on {0} did not start using clientCertAuth={1} within {2}s; last: {3}".format(
            node.ip, self._cert_auth_state, timeout, last))

    def _wait_for_cert_only_status(self, cert_path, key_path, expected, node=None, timeout=60, interval=2):
        """Re-send GET /api/v1/functions with the certificate alone until it returns `expected`. Eventing
        learns the IPC setting through cbauth some time after ns_server stores it, and caches each
        certificate's identity until then. Returns the last status code."""
        end_time = time.time() + timeout
        code = None
        while True:
            try:
                code = self._eventing_mtls_call(cert_path, key_path, "GET", "/api/v1/functions", node=node).status_code
            except requests.exceptions.RequestException as exc:
                code = "error: {0}".format(str(exc)[:120])
            if code == expected or time.time() > end_time:
                return code
            time.sleep(interval)

    def _set_ipc_and_wait(self, enabled, nodes=None):
        """Write the IPC setting, then wait until every Eventing node enforces it: the forged
        certificate alone gets 401 with IPC on and 200 with IPC off."""
        self.set_ipc_setting(enabled)
        if self._cert_auth_state == "disable":
            return
        cert_path, key_path = self._probe_cert("forged")
        expected = 401 if enabled else 200
        for node in nodes or self._eventing_nodes():
            code = self._wait_for_cert_only_status(cert_path, key_path, expected, node=node)
            self.assertEqual(code, expected, "Eventing on {0} still answers {1} to the forged certificate alone "
                                             "60s after IPC was set to {2}".format(node.ip, code, enabled))
        self.log.info("IPC={0} is in effect on every Eventing node".format(enabled))

    def _function_scope_query_string(self):
        if not self.function_scope:
            return ""
        return "?bucket={0}&scope={1}".format(self.function_scope["bucket"], self.function_scope["scope"])

    def _eventing_mtls_call(self, cert_path, key_path, method, path, json_body=None, auth=None, headers=None,
                            node=None):
        """One HTTPS call to an Eventing node (default self.eventing_node) presenting a client cert.
        Leave `auth` as None to present the certificate ALONE -- any Authorization header would
        authenticate the request by password and hide what the certificate did or did not establish."""
        url = "https://{0}:{1}{2}".format((node or self.eventing_node).ip, self.eventing_ssl_port, path)
        return requests.request(method, url, cert=(cert_path, key_path), verify=False,
                                json=json_body, auth=auth, headers=headers, timeout=30)

    def _assert_no_access(self, cert_path, key_path, method, path, json_body=None, auth=None,
                          headers=None, expected_codes=(401, 403), node=None):
        """Assert the TLS handshake succeeds and Eventing still refuses the request (401/403).
        A TLS-layer failure is a test failure: the certificate is meant to stay valid for the
        connection and merely stop conferring an identity."""
        try:
            resp = self._eventing_mtls_call(cert_path, key_path, method, path, json_body, auth, headers, node=node)
        except requests.exceptions.SSLError as e:
            self.fail("{0} {1}: rejected at the TLS layer ({2}). Expected the handshake to succeed "
                      "and Eventing to refuse the request with 401/403.".format(method, path, e))
        self.assertIn(resp.status_code, expected_codes,
                      "{0} {1} should be refused with {2}, got HTTP {3}: {4}".format(
                          method, path, expected_codes, resp.status_code, resp.text[:300]))
        self._assert_no_identity_leak(resp.text, "{0} {1}".format(method, path))
        self.log.info("{0} {1} -> refused as expected (HTTP {2})".format(method, path, resp.status_code))
        return resp

    def _assert_no_identity_leak(self, body, what):
        """A refusal must not tell the caller which internal identity the certificate carried, or
        echo certificate material back."""
        leaked = [marker for marker in self.LEAK_MARKERS if marker.lower() in (body or "").lower()]
        self.assertFalse(leaked, "{0}: refusal body leaks {1}: {2}".format(what, leaked, (body or "")[:300]))

    def _assert_access(self, cert_path, key_path, method, path, json_body=None, auth=None):
        """Assert the request goes through (2xx)."""
        try:
            resp = self._eventing_mtls_call(cert_path, key_path, method, path, json_body, auth)
        except requests.exceptions.SSLError as e:
            self.fail("{0} {1}: rejected at the TLS layer ({2}), expected acceptance".format(method, path, e))
        self.assertTrue(resp.ok, "{0} {1} should be accepted, got HTTP {2}: {3}".format(
            method, path, resp.status_code, resp.text[:300]))
        self.log.info("{0} {1} -> accepted (HTTP {2})".format(method, path, resp.status_code))
        return resp

    def _function_path(self, appname, suffix=""):
        return "/api/v1/functions/{0}{1}{2}".format(appname, suffix, self._function_scope_query_string())

    def _settings_body(self, deployment_status, processing_status):
        return {"deployment_status": deployment_status, "processing_status": processing_status}

    def _function_names(self):
        """Names of every function the cluster knows about, fetched as the administrator."""
        return [fn["appname"] for fn in json.loads(self.rest.get_all_functions())]

    def _cleanup_function(self, name):
        """Used after a gated op that may or may not have actually landed."""
        try:
            self.rest.delete_single_function(name, self.function_scope)
        except Exception as exc:
            self.log.info("Cleanup delete for {0} skipped (already gone, or never created): {1}".format(name, exc))

    def _mark_eventing_logs(self):
        """Per-node clock reading ('YYYY-mm-ddTHH:MM:SS', the prefix eventing.log lines carry) taken
        right before the part of a test that must stay free of auth errors. Errors are later counted
        by timestamp, not as a before/after total, so log rotation (renaming, compressing or dropping
        eventing.log.N) cannot make the count move."""
        mark = {}
        for node in self._eventing_nodes():
            shell = RemoteMachineShellConnection(node)
            try:
                out, _ = shell.execute_command("date +%Y-%m-%dT%H:%M:%S")
                mark[node.ip] = (out[0] if isinstance(out, list) and out else str(out)).strip()
            finally:
                shell.disconnect()
        self.log.info("eventing.log mark: {0}".format(mark))
        return mark

    def _count_eventing_auth_errors(self, mark):
        """Auth-failure lines in eventing.log* (rotated and compressed files included) whose timestamp
        is at or after `mark` on each Eventing node. A node missing from `mark` (added after it was
        taken) is counted from the start of its log."""
        total = 0
        for node in self._eventing_nodes():
            shell = RemoteMachineShellConnection(node)
            try:
                _, dir_name = RestConnection(node).diag_eval(
                    'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
                eventing_log = str(dir_name).strip('"') + '/eventing.log*'
                cmd = ("zcat -f {0} 2>/dev/null | awk -v since='{1}' "
                       "'substr($0,1,19) >= since && $0 ~ /^[0-9][0-9][0-9][0-9]-/ && tolower($0) ~ /{2}/ "
                       "{{n++}} END {{print n+0}}'").format(eventing_log, mark.get(node.ip, ""),
                                                          self.AUTH_ERROR_PATTERN)
                out, _ = shell.execute_command(cmd)
                count = int(out[0]) if isinstance(out, list) and out else int(out or 0)
                self.log.info("eventing.log auth-error lines on {0} since {1}: {2}".format(
                    node.ip, mark.get(node.ip, "start of log"), count))
                total += count
            finally:
                shell.disconnect()
        return total

    def _open_mtls_connection(self, cert_path, key_path):
        """A single persistent TLS connection to Eventing presenting the client cert, so several
        requests can be sent over the same connection (requests.Session hides which socket it used)."""
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE  # same as IPCBase.mtls_request: client-side trust only
        context.load_cert_chain(cert_path, key_path)
        conn = http.client.HTTPSConnection(self.eventing_node.ip, self.eventing_ssl_port, context=context, timeout=30)
        conn.connect()
        return conn

    def _request_on_connection(self, conn, method, path, auth=None):
        """Send one request on `conn`. Returns (status, body, reused) where `reused` says whether it
        went over the already-open connection rather than a fresh one."""
        headers = {}
        if auth is not None:
            token = base64.b64encode("{0}:{1}".format(auth[0], auth[1]).encode()).decode()
            headers["Authorization"] = "Basic " + token
        reused = conn.sock is not None
        try:
            conn.request(method, path, headers=headers)
            resp = conn.getresponse()
        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
            # Server dropped the idle connection; the retry goes over a fresh one
            conn.close()
            reused = False
            conn.request(method, path, headers=headers)
            resp = conn.getresponse()
        body = resp.read().decode(errors="replace")
        self.log.info("{0} {1} (auth={2}, same connection={3}) -> HTTP {4}".format(
            method, path, auth[0] if auth else None, reused, resp.status))
        return resp.status, body, reused

    def _await_status_on_connection(self, conn, path, expected_status, what, timeout=15, interval=0.5):
        """Re-send GET `path` on `conn` until it answers `expected_status`. The setting reaches Eventing
        through cbauth asynchronously, so a request sent a millisecond after the write can still see
        the old value. Logs how long the change took to land; returns the last (status, body, reused)."""
        start = time.time()
        attempts = 0
        while True:
            attempts += 1
            status, body, reused = self._request_on_connection(conn, "GET", path)
            elapsed = time.time() - start
            if status == expected_status or elapsed >= timeout:
                self.log.info("{0}: HTTP {1} after {2:.1f}s ({3} request(s); expected {4})".format(
                    what, status, elapsed, attempts, expected_status))
                return status, body, reused
            time.sleep(interval)

    def _plain_https_call(self, method, path, auth=None, json_body=None):
        """Same request as _eventing_mtls_call but presenting NO client certificate -- the baseline
        a certificate-carrying request must match when the certificate adds nothing."""
        url = "https://{0}:{1}{2}".format(self.eventing_node.ip, self.eventing_ssl_port, path)
        return requests.request(method, url, verify=False, auth=auth, json=json_body, timeout=30)

    def _scoped_path(self, appname, bucket, scope, suffix=""):
        return "/api/v1/functions/{0}{1}?bucket={2}&scope={3}".format(appname, suffix, bucket, scope)

    def _get_internal_password(self):
        """The Eventing node's current internal ('@') password, read through diag/eval ON that node:
        internal passwords are per node and each node rotates its own, and Eventing checks against its
        own. Overridable with internal_password_eval. Fails (not skips) when it cannot be read, so a
        broken diag/eval shows up in scheduled runs."""
        candidates = [self.input.param("internal_password_eval", None),
                      "ns_config_auth:get_password(special)."]
        rest = RestConnection(self.eventing_node)
        for expr in [c for c in candidates if c]:
            try:
                status, content = rest.diag_eval(expr, print_log=False)  # never log the password
            except Exception:
                continue
            match = re.search(r'"([^"]+)"', str(content)) if status else None
            if match:
                self.log.info("Read the internal password via diag/eval (length {0})".format(len(match.group(1))))
                return match.group(1)
        self.fail("Could not read the internal password via diag/eval on {0}; set internal_password_eval "
                  "to the expression for this build".format(self.eventing_node.ip))

    def _set_rotation_interval(self, interval_ms):
        RestConnection(self.master).set_internal_password_rotation_interval(interval_ms)
        self._rotation_interval_changed = True
        self.log.info("Internal password rotation interval -> {0} ms".format(interval_ms))

    def _rotate_internal_credentials(self, attempts=3, retry_wait=30):
        """On-demand rotation via POST /node/controller/rotateInternalCredentials. Retried because
        back-to-back rotations may be held off by the protection sleep."""
        rest = RestConnection(self.master)
        for attempt in range(1, attempts + 1):
            status, content = rest.refresh_credentials()
            if status:
                self.log.info("Internal credentials rotated (attempt {0})".format(attempt))
                return
            self.log.info("Rotation attempt {0} refused: {1}".format(attempt, content))
            self.sleep(retry_wait, "Waiting out the rotation protection sleep")
        self.fail("rotateInternalCredentials failed {0} times in a row".format(attempts))

    def _wait_for_eventing_rest(self, timeout=300, interval=10):
        """After a producer kill or node restart Eventing answers 500 {"attributes": ["retry"]} while it
        bootstraps; wait until its status endpoint answers before checking function state."""
        end_time = time.time() + timeout
        while time.time() < end_time:
            try:
                self.rest.get_composite_eventing_status()
                return
            except Exception as exc:
                self.sleep(interval, "Eventing REST not ready yet: {0}".format(str(exc)[:120]))
        self.fail("Eventing REST on {0} did not come back within {1}s".format(self.eventing_node.ip, timeout))

    def _handler_code(self):
        return HANDLER_CODE.N1QL_INSERT_ON_UPDATE if self.handler == "n1ql" else HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE

    def _assert_no_new_auth_errors(self, mark):
        count = self._count_eventing_auth_errors(mark)
        self.assertEqual(count, 0,
                         "eventing.log gained {0} auth-error line(s) since {1} (pattern '{2}') -- "
                         "Eventing's internal traffic is failing to authenticate".format(
                             count, mark, self.AUTH_ERROR_PATTERN))

    # ------------------- Eventing HTTPS port: certificate only -------------------

    def test_forged_internal_cert_blocked_on_eventing_port(self):
        """
        The customer's bypass, aimed at Eventing's own HTTPS port.

        Steps:
            1. Enable clientCertAuth (client_cert_auth_state param) and forge a certificate:
               trusted CA, unrelated subject, injected internal@internal.couchbase.com SAN.
            2. Create a target function as the administrator.
            3. IPC on: the forged certificate ALONE is refused on read (functions list, stats)
               and on write (create, deploy, delete). Confirm as the administrator that nothing
               changed.
            4. IPC off: the same certificate is accepted -- the "before" evidence. Must fail
               loudly if it stops reproducing, or step 3 proves nothing.
            5. IPC on again: refused again, so the setting is what decides.
        """
        self.log.info(">>> test_forged_internal_cert_blocked_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_forged_internal_cert()

        target = self.function_name + "_target"
        self.create_save_function_body(target, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)  # saves the function
        forged_name = self.function_name + "_forged"
        forged_body = self.create_save_function_body(forged_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self._cleanup_function(forged_name)  # undo the administrator save done by create_save_function_body

        self.log.info("Step 3: IPC enabled -- forged certificate alone must be refused")
        self._set_ipc_and_wait(True)
        self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions", expected_codes=(401,))
        self._assert_no_access(cert_path, key_path, "GET", "/api/v1/stats", expected_codes=(401,))
        self._assert_no_access(cert_path, key_path, "POST", self._function_path(forged_name), forged_body,
                               expected_codes=(401,))
        self._assert_no_access(cert_path, key_path, "POST", self._function_path(target, "/settings"),
                               self._settings_body(True, True), expected_codes=(401,))
        self._assert_no_access(cert_path, key_path, "DELETE", self._function_path(target), expected_codes=(401,))
        names = self._function_names()
        self.assertNotIn(forged_name, names, "Function created through a refused request: {0}".format(names))
        self.assertIn(target, names, "Target function deleted through a refused request: {0}".format(names))
        self.wait_for_handler_state(target, "undeployed")

        self.log.info("Step 4: IPC disabled -- the same certificate must reproduce the bypass")
        self._set_ipc_and_wait(False)
        self._assert_access(cert_path, key_path, "GET", "/api/v1/functions")
        self._assert_access(cert_path, key_path, "GET", "/api/v1/stats")
        self._assert_access(cert_path, key_path, "POST", self._function_path(forged_name), forged_body)
        self.assertIn(forged_name, self._function_names(),
                      "With IPC disabled the forged certificate should have been able to create a function")
        self._cleanup_function(forged_name)

        self.log.info("Step 5: IPC re-enabled -- must be refused again")
        self._set_ipc_and_wait(True)
        self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions", expected_codes=(401,))
        self._assert_no_access(cert_path, key_path, "POST", self._function_path(forged_name), forged_body,
                               expected_codes=(401,))
        self.assertNotIn(forged_name, self._function_names())

        self._cleanup_function(target)
        self.log.info(">>> test_forged_internal_cert_blocked_on_eventing_port finished <<<")

    def test_genuine_internal_cert_needs_credentials_on_eventing_port(self):
        """
        With IPC on, the credentials decide identity and permissions; the certificate adds nothing.

        Steps:
            1. Enable clientCertAuth, issue a genuine internal certificate from the cluster's CA,
               enable IPC.
            2. Certificate alone: refused.
            3. Certificate + administrator credentials: full lifecycle (create, deploy, pause,
               resume, undeploy, delete) goes through, and /whoami names the administrator, not
               an internal '@' identity.
            4. Certificate + a scoped eventing_manage_functions user: can run the lifecycle for
               its own scope.
            5. Certificate + a user with no Eventing permissions (ro_admin): cannot create a
               function -- the case that would catch residual escalation.
        """
        self.log.info(">>> test_genuine_internal_cert_needs_credentials_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal")
        self._set_ipc_and_wait(True)

        self.log.info("Step 2: certificate alone must be refused")
        self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions", expected_codes=(401,))

        self.log.info("Step 3: certificate + administrator credentials")
        identity = self.whoami_via_mtls(cert_path, key_path, auth=self.admin_auth)
        self.log.info("/whoami with certificate + admin credentials: {0}".format(identity))
        self.assertEqual(identity.get("id"), self.master.rest_username,
                         "Identity must come from the credentials, not the certificate: {0}".format(identity))
        self._run_lifecycle_via_cert(self.function_name + "_admin", cert_path, key_path, self.admin_auth)

        self.log.info("Step 4: certificate + scoped eventing_manage_functions user")
        # Deploy also checks the owner's data permissions: DCP on the source, read/write on
        # metadata, write on the destination (same set as eventing_rbac_support.py).
        scoped_role = ("eventing_manage_functions[{0}:{1}],data_dcp_reader[{2}],data_reader[{3}],"
                       "data_writer[{3}],data_writer[{4}]").format(
            self.function_scope["bucket"], self.function_scope["scope"], self.src_bucket_name,
            self.metadata_bucket_name, self.dst_bucket_name)
        scoped_auth = self._create_rbac_test_user("ipc_evt_scoped_user", scoped_role)
        self._run_lifecycle_via_cert(self.function_name + "_scoped", cert_path, key_path, scoped_auth)

        self.log.info("Step 5: certificate + user without Eventing permissions")
        ro_auth = self._create_rbac_test_user("ipc_evt_ro_user", "ro_admin")
        denied_name = self.function_name + "_ro"
        denied_body = self.create_save_function_body(denied_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self._cleanup_function(denied_name)  # undo the administrator save done by create_save_function_body
        self._assert_no_access(cert_path, key_path, "POST", self._function_path(denied_name), denied_body,
                               auth=ro_auth, expected_codes=(403,))
        self.assertNotIn(denied_name, self._function_names(),
                         "A read-only user presenting an internal certificate created a function")
        self.log.info(">>> test_genuine_internal_cert_needs_credentials_on_eventing_port finished <<<")

    def _run_lifecycle_via_cert(self, appname, cert_path, key_path, auth):
        """Create, deploy, pause, resume, undeploy and delete `appname` through Eventing's HTTPS
        port with certificate + `auth`, waiting for each state as the administrator."""
        body = self.create_save_function_body(appname, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self._cleanup_function(appname)  # undo the administrator save so the create below is the real one
        self._assert_access(cert_path, key_path, "POST", self._function_path(appname), body, auth=auth)
        settings_path = self._function_path(appname, "/settings")
        for deployment_status, processing_status, state in [(True, True, "deployed"),
                                                            (True, False, "paused"),
                                                            (True, True, "deployed"),
                                                            (False, False, "undeployed")]:
            self._assert_access(cert_path, key_path, "POST", settings_path,
                                self._settings_body(deployment_status, processing_status), auth=auth)
            self.wait_for_handler_state(appname, state)
        self._assert_access(cert_path, key_path, "DELETE", self._function_path(appname), auth=auth)
        self.assertNotIn(appname, self._function_names())

    def test_genuine_internal_cert_with_bad_credentials_on_eventing_port(self):
        """
        Certificate + credentials that do not authenticate must be refused with 401 -- never fall
        back to the certificate's internal identity.

        Steps:
            1. Enable clientCertAuth, issue a genuine internal certificate, enable IPC.
            2. Wrong administrator password: 401 on read and on create.
            3. Credentials for a user that does not exist: 401.
            4. A locked administrator: works before the lock, 401 after it.
            5. An empty Basic Authorization header: 401.
            6. No function was created by any of the above; no refusal leaks the identity.
        """
        self.log.info(">>> test_genuine_internal_cert_with_bad_credentials_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal")
        self._set_ipc_and_wait(True)

        denied_name = self.function_name + "_badcreds"
        denied_body = self.create_save_function_body(denied_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self._cleanup_function(denied_name)  # undo the administrator save done by create_save_function_body

        locked_auth = self._create_rbac_test_user("ipc_evt_locked_user", "admin")
        self.log.info("Step 4 (before lock): the locked-to-be user must work with the certificate")
        self._assert_access(cert_path, key_path, "GET", "/api/v1/functions", auth=locked_auth)
        status, content, _ = RestConnection(self.master).set_unset_user_lock(locked_auth[0], "true")
        self.assertTrue(status, "Failed to lock user {0}: {1}".format(locked_auth[0], content))

        cases = [
            ("wrong administrator password", dict(auth=(self.master.rest_username, "not-the-password"))),
            ("user that does not exist", dict(auth=("ipc_evt_no_such_user", "Couchbase@1234"))),
            ("locked administrator", dict(auth=locked_auth)),
            ("empty Basic header", dict(headers={"Authorization": "Basic "})),
        ]
        for label, kwargs in cases:
            self.log.info("Certificate + {0}: must be refused with 401".format(label))
            self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions",
                                   expected_codes=(401,), **kwargs)
            self._assert_no_access(cert_path, key_path, "POST", self._function_path(denied_name), denied_body,
                                   expected_codes=(401,), **kwargs)
            self.assertNotIn(denied_name, self._function_names(),
                             "Certificate + {0} created a function".format(label))

        RestConnection(self.master).set_unset_user_lock(locked_auth[0], "false")
        self.log.info(">>> test_genuine_internal_cert_with_bad_credentials_on_eventing_port finished <<<")

    def test_identity_evaluated_per_request_on_eventing_port(self):
        """
        Keep-alive: one request carrying valid credentials must not authenticate the next request on
        the same TLS connection. Run for the genuine and the forged certificate.

        Steps (per certificate, IPC on):
            1. Open one persistent TLS connection presenting the certificate.
            2. Request with administrator credentials: 200.
            3. Same connection, no credentials: 401.
            4. Same connection, credentials again: 200 (no stuck state either way).
            5. Fresh connection, reverse order: no credentials 401, then credentials 200.
        """
        self.log.info(">>> test_identity_evaluated_per_request_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        certs = {
            "genuine": self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal"),
            "forged": self.generate_forged_internal_cert(),
        }
        self._set_ipc_and_wait(True)
        path = "/api/v1/functions"

        for label, (cert_path, key_path) in certs.items():
            self.log.info("{0} certificate: credentials first, then none, on one connection".format(label))
            conn = self._open_mtls_connection(cert_path, key_path)
            try:
                status, body, _ = self._request_on_connection(conn, "GET", path, auth=self.admin_auth)
                self.assertEqual(status, 200, "{0} cert + admin credentials refused: {1}".format(label, body[:300]))
                status, body, reused = self._request_on_connection(conn, "GET", path)
                self.assertTrue(reused, "Server closed the connection after the first request, so the "
                                        "keep-alive case was not exercised")
                self.assertEqual(status, 401, "{0} cert: a request with no credentials on a connection that "
                                              "authenticated earlier got HTTP {1}: {2}".format(label, status, body[:300]))
                self._assert_no_identity_leak(body, "{0} cert, keep-alive request".format(label))
                status, body, _ = self._request_on_connection(conn, "GET", path, auth=self.admin_auth)
                self.assertEqual(status, 200, "{0} cert + admin credentials refused after an "
                                              "unauthenticated request: {1}".format(label, body[:300]))
            finally:
                conn.close()

            self.log.info("{0} certificate: no credentials first, then credentials".format(label))
            conn = self._open_mtls_connection(cert_path, key_path)
            try:
                status, body, _ = self._request_on_connection(conn, "GET", path)
                self.assertEqual(status, 401, "{0} cert alone got HTTP {1}: {2}".format(label, status, body[:300]))
                status, body, _ = self._request_on_connection(conn, "GET", path, auth=self.admin_auth)
                self.assertEqual(status, 200, "{0} cert + admin credentials refused after an "
                                              "unauthenticated request: {1}".format(label, body[:300]))
            finally:
                conn.close()
        self.log.info(">>> test_identity_evaluated_per_request_on_eventing_port finished <<<")

    def test_open_connection_loses_access_when_ipc_enabled(self):
        """
        An attacker already holding an open connection, authenticated by the forged certificate
        alone, must lose that access on the very next request once IPC is enabled.

        Steps:
            1. IPC off. Open one persistent TLS connection with the forged certificate.
            2. No credentials: 200 -- the bypass, proving the connection had admin rights.
            3. Enable IPC. Same connection: GET 401 and create-function 401, nothing created.
            4. Disable IPC: access comes back (so the setting is what decides), then re-enable.
        """
        self.log.info(">>> test_open_connection_loses_access_when_ipc_enabled starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_forged_internal_cert()
        self._set_ipc_and_wait(False)
        path = "/api/v1/functions"
        denied_name = self.function_name + "_openconn"
        denied_body = self.create_save_function_body(denied_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self._cleanup_function(denied_name)  # undo the administrator save done by create_save_function_body

        conn = self._open_mtls_connection(cert_path, key_path)
        try:
            status, body, _ = self._request_on_connection(conn, "GET", path)
            self.assertEqual(status, 200, "With IPC off the forged certificate should reproduce the bypass, "
                                          "got HTTP {0}: {1}".format(status, body[:300]))

            self.log.info("Enabling IPC while the connection is open")
            self.set_ipc_setting(True)  # the open connection itself is what is measured
            status, body, reused = self._await_status_on_connection(conn, path, 401, "IPC enabled")
            self.log.info("Request after enabling IPC went over the {0} connection".format(
                "same" if reused else "a new (server closed the old one)"))
            self.assertEqual(status, 401, "Open connection kept certificate-derived access after IPC was "
                                          "enabled: HTTP {0}: {1}".format(status, body[:300]))
            self._assert_no_identity_leak(body, "open connection after IPC enabled")

            conn.request("POST", self._function_path(denied_name), body=json.dumps(denied_body),
                         headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            resp_body = resp.read().decode(errors="replace")
            self.assertEqual(resp.status, 401, "Create function on the open connection after IPC was "
                                               "enabled: HTTP {0}: {1}".format(resp.status, resp_body[:300]))
            self.assertNotIn(denied_name, self._function_names(),
                             "Open forged-certificate connection created a function after IPC was enabled")

            self.log.info("Disabling IPC: access must come back, then re-enable")
            self.set_ipc_setting(False)
            status, body, _ = self._await_status_on_connection(conn, path, 200, "IPC disabled")
            self.assertEqual(status, 200, "With IPC off again the bypass should reproduce, got HTTP {0}: {1}"
                             .format(status, body[:300]))
            self.set_ipc_setting(True)
            status, body, _ = self._await_status_on_connection(conn, path, 401, "IPC re-enabled")
            self.assertEqual(status, 401, "Re-enabled IPC did not take effect on the open connection: "
                                          "HTTP {0}: {1}".format(status, body[:300]))
        finally:
            conn.close()
            self._cleanup_function(denied_name)
        self.log.info(">>> test_open_connection_loses_access_when_ipc_enabled finished <<<")

    # ------------------------ Eventing internal traffic ------------------------

    def test_eventing_lifecycle_with_ipc(self):
        """
        Eventing keeps working when its internal traffic has to carry the internal password.

        N1QL handler, so a single mutation crosses Eventing -> Query -> KV as well as DCP.
        Run with ipc_enabled=True (the real check) and ipc_enabled=False (baseline).

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, then the IPC setting.
            2. Deploy, load num_docs, verify they all land in dst_bucket.
            3. Pause, load another num_docs, resume, verify 2 * num_docs.
            4. Undeploy and delete.
            5. No new auth errors in eventing.log.
        """
        self.log.info(">>> test_eventing_lifecycle_with_ipc starting <<<")
        self._setup_cluster_security()
        auth_mark = self._mark_eventing_logs()

        body = self.create_save_function_body(self.function_name, HANDLER_CODE.N1QL_INSERT_ON_UPDATE)
        self.deploy_function(body)
        self.load_data_to_collection(self.num_docs, "src_bucket._default._default")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs)

        self.pause_function(body)
        self.load_data_to_collection(self.num_docs * 2, "src_bucket._default._default")
        self.resume_function(body)
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * 2)

        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_eventing_lifecycle_with_ipc finished <<<")

    def test_toggle_ipc_with_deployed_function(self):
        """
        Flip IPC at runtime while a deployed function is processing a load -- no restart.

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, IPC explicitly off.
            2. Deploy, start loading num_docs, enable IPC mid-load, verify every mutation lands.
            3. Start loading another num_docs, disable IPC mid-load, verify 2 * num_docs.
            4. Function stayed deployed throughout and eventing.log gained no auth errors.
        """
        self.log.info(">>> test_toggle_ipc_with_deployed_function starting <<<")
        self.ipc_enabled = False
        self._setup_cluster_security()
        auth_mark = self._mark_eventing_logs()

        body = self.create_save_function_body(self.function_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self.deploy_function(body)

        for target_state, expected_docs in [(True, self.num_docs), (False, self.num_docs * 2)]:
            task = self.load_data_to_collection(expected_docs, "src_bucket._default._default",
                                                wait_for_loading=False)
            self.log.info("Setting IPC -> {0} while mutations are in flight".format(target_state))
            self._set_ipc_and_wait(target_state)
            task.result()
            self.verify_doc_count_collections("dst_bucket._default._default", expected_docs)
            self.wait_for_handler_state(body['appname'], "deployed")

        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_toggle_ipc_with_deployed_function finished <<<")

    # ------------------- Eventing internal traffic vs rotation -------------------

    def test_internal_password_rotation_under_load_with_ipc(self):
        """
        With IPC on, every outbound Eventing path (DCP, LCB bucket ops / N1QL, gocb metadata) holds
        the internal password instead of relying on the certificate. Rotate it repeatedly under load.

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, IPC on.
            2. Shorten the rotation interval (rotation_interval_ms) and deploy the handler
               (handler=bucket_op | n1ql).
            3. rotation_rounds times: load while triggering an on-demand rotation, verify every
               mutation landed, then idle across a timed rotation so the next round's traffic
               needs a password the function has never used.
            4. Function stayed deployed; eventing.log gained no auth errors.
        """
        self.log.info(">>> test_internal_password_rotation_under_load_with_ipc starting <<<")
        self._setup_cluster_security()
        auth_mark = self._mark_eventing_logs()
        self._set_rotation_interval(self.rotation_interval_ms)

        body = self.create_save_function_body(self.function_name, self._handler_code())
        self.deploy_function(body)

        for round_no in range(1, self.rotation_rounds + 1):
            expected_docs = self.num_docs * round_no
            self.log.info("Round {0}/{1}: load to {2} docs with an on-demand rotation in flight".format(
                round_no, self.rotation_rounds, expected_docs))
            task = self.load_data_to_collection(expected_docs, "src_bucket._default._default",
                                                wait_for_loading=False)
            self._rotate_internal_credentials()
            task.result()
            self.verify_doc_count_collections("dst_bucket._default._default", expected_docs)
            self.wait_for_handler_state(body['appname'], "deployed")
            if round_no < self.rotation_rounds:
                self.sleep(self.rotation_interval_ms // 1000 + 10, "Idling across a timed rotation")

        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_internal_password_rotation_under_load_with_ipc finished <<<")

    def test_eventing_restart_across_rotation_with_ipc(self):
        """
        Eventing must resynchronise the internal password after a restart instead of relying on a
        cached one that rotated away while it was down.

        restart_mode:
            kill_producer -- kill eventing-producer, rotate while it is coming back.
            restart_node  -- stop Couchbase on the Eventing node, rotate twice while it is down (so
                             its last password is no longer valid), load, then start it again.

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, IPC on.
            2. Deploy the bucket-op handler, load num_docs, verify.
            3. Restart per restart_mode with rotations in between; load to 2 * num_docs.
            4. Function returns to deployed and processes everything.
            5. One more rotation + load to 3 * num_docs, verify (steady state after the restart).
            6. No new auth errors in eventing.log.
        """
        self.log.info(">>> test_eventing_restart_across_rotation_with_ipc starting (restart_mode={0}) <<<"
                      .format(self.restart_mode))
        self._setup_cluster_security()
        auth_mark = self._mark_eventing_logs()

        body = self.create_save_function_body(self.function_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self.deploy_function(body)
        self.load_data_to_collection(self.num_docs, "src_bucket._default._default")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs)

        if self.restart_mode == "restart_node":
            # Stopping a node must not end in an auto-failover; that would fail the test for another reason
            # (the n2n setup already turns it off, plain runs do not)
            RestConnection(self.master).update_autofailover_settings(False, 120)
            shell = RemoteMachineShellConnection(self.eventing_node)
            try:
                self.log.info("Stopping Couchbase on Eventing node {0}".format(self.eventing_node.ip))
                shell.stop_couchbase()
                for _ in range(2):
                    self._rotate_internal_credentials()
                    self.sleep(30, "Spacing rotations so the stopped node's password ages out")
                self.load_data_to_collection(self.num_docs * 2, "src_bucket._default._default")
                self.log.info("Starting Couchbase on Eventing node {0}".format(self.eventing_node.ip))
                shell.start_couchbase()
            finally:
                shell.disconnect()
            ClusterOperationHelper.wait_for_ns_servers_or_assert([self.eventing_node], self, wait_if_warmup=True)
        elif self.restart_mode == "kill_producer":
            self.log.info("Killing eventing-producer on {0}".format(self.eventing_node.ip))
            self.kill_producer(self.eventing_node)
            self._rotate_internal_credentials()
            self.load_data_to_collection(self.num_docs * 2, "src_bucket._default._default")
        else:
            self.fail("Unknown restart_mode '{0}' (expected kill_producer or restart_node)".format(
                self.restart_mode))

        self._wait_for_eventing_rest()
        self.wait_for_handler_state(body['appname'], "deployed")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * 2)

        self.log.info("Steady state after the restart: rotate once more and load")
        self._rotate_internal_credentials()
        self.load_data_to_collection(self.num_docs * 3, "src_bucket._default._default")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * 3)

        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_eventing_restart_across_rotation_with_ipc finished <<<")

    def test_eventing_service_added_to_new_node_with_ipc(self):
        """
        Eventing started for the first time on a node, with IPC already on, must pick up the internal
        password with no administrator action.

        Needs nodes_init=1 with services_init that has no eventing, and a second server in the ini.

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, IPC on, one on-demand rotation.
            2. Rebalance in the second server with the eventing service only.
            3. Deploy the bucket-op handler on it, load num_docs, verify.
            4. Rotate, load to 2 * num_docs, verify.
            5. No auth errors in eventing.log on the new node.
        """
        self.log.info(">>> test_eventing_service_added_to_new_node_with_ipc starting <<<")
        self.assertIsNone(self.eventing_node, "Expected no Eventing node before the rebalance -- check "
                                              "nodes_init / services_init")
        self.assertGreater(len(self.servers), self.nodes_init, "Need a spare server in the ini to rebalance in")
        self._setup_cluster_security()
        self._rotate_internal_credentials()
        auth_mark = self._mark_eventing_logs()  # no Eventing node yet: the new node is checked from its first log line

        new_node = self.servers[self.nodes_init]
        self.log.info("Rebalancing in {0} with services=[eventing]".format(new_node.ip))
        rebalanced = self.cluster.rebalance(self.servers[:self.nodes_init], [new_node], [], services=["eventing"])
        self.assertTrue(rebalanced, "Rebalance-in of a new Eventing node failed with IPC on")
        self.eventing_node = new_node
        self.rest = RestConnection(new_node)
        self._wait_for_eventing_ssl_port(node=new_node)

        body = self.create_save_function_body(self.function_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self.deploy_function(body)
        self.load_data_to_collection(self.num_docs, "src_bucket._default._default")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs)

        self._rotate_internal_credentials()
        self.load_data_to_collection(self.num_docs * 2, "src_bucket._default._default")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * 2)

        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_eventing_service_added_to_new_node_with_ipc finished <<<")

    # ------------------- P1: RBAC through an internal-certificate connection -------------------

    def test_scoped_user_limited_to_its_scope_on_eventing_port(self):
        """
        Certificate + a user holding eventing_manage_functions on scope A only: the certificate must not
        widen that to other scopes or to admin endpoints.

        Steps:
            1. Enable clientCertAuth, genuine internal certificate, IPC on.
            2. Create a scoped user (eventing_manage_functions on the function scope + data roles).
            3. In scope A: create succeeds (sanity -- the user is real and usable).
            4. In scope B (dst_bucket._default): create is refused with 403 and nothing is created.
            5. Admin endpoint (POST /api/v1/config): refused with 403.
        """
        self.log.info(">>> test_scoped_user_limited_to_its_scope_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal")
        self._set_ipc_and_wait(True)

        scoped_role = ("eventing_manage_functions[{0}:{1}],data_dcp_reader[{2}],data_reader[{3}],"
                       "data_writer[{3}],data_writer[{4}]").format(
            self.function_scope["bucket"], self.function_scope["scope"], self.src_bucket_name,
            self.metadata_bucket_name, self.dst_bucket_name)
        scoped_auth = self._create_rbac_test_user("ipc_evt_scope_a_user", scoped_role)

        self.log.info("Scope A: create must succeed")
        own_name = self.function_name + "_scope_a"
        own_body = self.create_save_function_body(own_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self._cleanup_function(own_name)
        self._assert_access(cert_path, key_path, "POST", self._function_path(own_name), own_body, auth=scoped_auth)
        self.assertIn(own_name, self._function_names())

        self.log.info("Scope B: create must be refused with 403")
        other_scope = {"bucket": self.dst_bucket_name, "scope": "_default"}
        other_name = self.function_name + "_scope_b"
        other_body = dict(own_body, appname=other_name, function_scope=other_scope)
        self._assert_no_access(cert_path, key_path, "POST",
                               self._scoped_path(other_name, other_scope["bucket"], other_scope["scope"]),
                               other_body, auth=scoped_auth, expected_codes=(403,))
        self.assertNotIn(other_name, self._function_names(),
                         "Scoped user created a function outside its scope over an internal-certificate connection")

        self.log.info("Admin endpoint: must be refused with 403")
        self._assert_no_access(cert_path, key_path, "POST", "/api/v1/config", {"enable_debugger": False},
                               auth=scoped_auth, expected_codes=(403,))

        self._cleanup_function(own_name)
        self.log.info(">>> test_scoped_user_limited_to_its_scope_on_eventing_port finished <<<")

    def test_ro_admin_cannot_change_existing_function_on_eventing_port(self):
        """
        Certificate + ro_admin against a function the administrator already deployed: every state change
        and the delete must be refused, and the function must be left exactly as it was.

        Steps:
            1. Enable clientCertAuth, genuine internal certificate, IPC on.
            2. Administrator creates and deploys a function.
            3. ro_admin + certificate: pause, undeploy, update and delete are each refused (401/403).
            4. Function still exists and is still deployed.
        """
        self.log.info(">>> test_ro_admin_cannot_change_existing_function_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal")
        self._set_ipc_and_wait(True)

        body = self.create_save_function_body(self.function_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self.deploy_function(body)
        ro_auth = self._create_rbac_test_user("ipc_evt_ro_existing", "ro_admin")
        name = body['appname']
        settings_path = self._function_path(name, "/settings")

        for label, method, path, payload in [
                ("pause", "POST", settings_path, self._settings_body(True, False)),
                ("undeploy", "POST", settings_path, self._settings_body(False, False)),
                ("update", "POST", self._function_path(name), body),
                ("delete", "DELETE", self._function_path(name), None)]:
            self.log.info("ro_admin + certificate: {0} must be refused".format(label))
            self._assert_no_access(cert_path, key_path, method, path, payload, auth=ro_auth,
                                   expected_codes=(403,))

        self.assertIn(name, self._function_names(), "ro_admin deleted a function over an internal-certificate connection")
        self.wait_for_handler_state(name, "deployed")
        self.undeploy_and_delete_function(body)
        self.log.info(">>> test_ro_admin_cannot_change_existing_function_on_eventing_port finished <<<")

    def test_certificate_adds_nothing_for_same_user(self):
        """
        The same user must get the same answers with and without an internal certificate. Run with
        cert_type=genuine and cert_type=forged (the latter is the ticket's "exploit with partial
        credentials"). Needs clientCertAuth enable or hybrid -- mandatory refuses no-cert connections.

        Steps:
            1. Enable clientCertAuth, IPC on, build the certificate.
            2. For ro_admin and a scoped Eventing user: send the same read and admin requests with the
               certificate + credentials and with credentials only; status codes must match.
            3. /whoami on 18091 with certificate + credentials names the user, not an internal identity.
        """
        cert_type = self.input.param("cert_type", "genuine")
        self.log.info(">>> test_certificate_adds_nothing_for_same_user starting (cert_type={0}) <<<".format(cert_type))
        self.assertNotEqual(self.client_cert_auth_state, "mandatory",
                            "This comparison needs no-cert connections; run with enable or hybrid")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        if cert_type == "forged":
            cert_path, key_path = self.generate_forged_internal_cert()
        else:
            cert_path, key_path = self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal")
        self._set_ipc_and_wait(True)

        target = self.function_name + "_cmp"
        body = self.create_save_function_body(target, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        scoped_role = "eventing_manage_functions[{0}:{1}]".format(
            self.function_scope["bucket"], self.function_scope["scope"])
        users = [self._create_rbac_test_user("ipc_evt_cmp_ro", "ro_admin"),
                 self._create_rbac_test_user("ipc_evt_cmp_scoped", scoped_role)]
        probes = [("GET", "/api/v1/functions", None),
                  ("GET", "/api/v1/stats", None),
                  ("GET", self._function_path(target), None),
                  ("POST", "/api/v1/config", {"enable_debugger": False}),
                  ("POST", self._function_path(target, "/settings"), self._settings_body(False, False))]

        mismatches = []
        for auth in users:
            for method, path, payload in probes:
                with_cert = self._eventing_mtls_call(cert_path, key_path, method, path, payload, auth).status_code
                without_cert = self._plain_https_call(method, path, auth, payload).status_code
                self.log.info("{0} {1} as {2}: with cert {3}, without cert {4}".format(
                    method, path, auth[0], with_cert, without_cert))
                if with_cert != without_cert:
                    mismatches.append((auth[0], method, path, with_cert, without_cert))
            identity = self.whoami_via_mtls(cert_path, key_path, auth=auth)
            self.assertEqual(identity.get("id"), auth[0],
                             "{0} cert + {1}'s credentials resolved to {2}".format(cert_type, auth[0], identity))
        self.assertFalse(mismatches, "The {0} certificate changed what these users can do "
                                     "(user, method, path, with cert, without cert): {1}".format(cert_type, mismatches))
        self._cleanup_function(target)
        self.log.info(">>> test_certificate_adds_nothing_for_same_user finished <<<")

    # ------------------- P1: timers (gocb metadata path) under rotation -------------------

    def test_timer_handlers_across_rotation_with_ipc(self):
        """
        Timers live in the metadata bucket and are written/read through gocb -- the outbound path the
        dev note lists for checkpoints and metadata. Run a timer handler across rotations with IPC on.

        handler param: timer (doc timers, 30s) | cron (5s).

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, IPC on, short rotation interval.
            2. Deploy the timer handler, load num_docs, rotate while timers are pending.
            3. Every timer fires: dst_bucket reaches num_docs.
            4. Delete the source docs, rotate again; delete timers fire and dst_bucket drains to 0.
            5. No new auth errors in eventing.log.
        """
        handler_code = (HANDLER_CODE.BUCKET_OPS_WITH_CRON_TIMERS if self.handler == "cron"
                        else HANDLER_CODE.BUCKET_OPS_WITH_TIMERS)
        self.log.info(">>> test_timer_handlers_across_rotation_with_ipc starting (handler={0}) <<<".format(self.handler))
        self._setup_cluster_security()
        auth_mark = self._mark_eventing_logs()
        self._set_rotation_interval(self.rotation_interval_ms)

        body = self.create_save_function_body(self.function_name, handler_code)
        self.deploy_function(body)
        self.load_data_to_collection(self.num_docs, "src_bucket._default._default")
        self._rotate_internal_credentials()
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs)

        self.load_data_to_collection(self.num_docs, "src_bucket._default._default", is_delete=True)
        self._rotate_internal_credentials()
        self.verify_doc_count_collections("dst_bucket._default._default", 0)

        self.wait_for_handler_state(body['appname'], "deployed")
        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_timer_handlers_across_rotation_with_ipc finished <<<")

    # ------------------- P1 multi-node: two Eventing nodes, FTS / Analytics handlers -------------------

    def _wait_for_state_on_node(self, node, appname, state, timeout=900, interval=10):
        """Wait until `node`'s /api/v1/status reports `appname` in `state`. Status is aggregated across
        every Eventing node, so asking a node other than the one that took the request exercises the
        Eventing -> Eventing REST calls. Returns that app's status entry."""
        rest = RestConnection(node)
        end_time = time.time() + timeout
        app = None
        while time.time() < end_time:
            try:
                apps = rest.get_composite_eventing_status().get("apps") or []
                app = next((a for a in apps if a.get("name") == appname), None)
                if app and app.get("composite_status") == state:
                    self.log.info("{0}: {1} is {2} (status entry: {3})".format(node.ip, appname, state, app))
                    return app
            except Exception as exc:
                self.log.info("{0}: status not ready yet: {1}".format(node.ip, str(exc)[:120]))
            self.sleep(interval, "Waiting for {0} to be {1} as seen from {2}".format(appname, state, node.ip))
        self.fail("{0} did not report {1} as {2} within {3}s (last entry: {4})".format(
            node.ip, appname, state, timeout, app))

    def _assert_state_on_all_nodes(self, nodes, appname, state):
        for node in nodes:
            app = self._wait_for_state_on_node(node, appname, state)
            if state == "deployed" and "num_deployed_nodes" in app:
                self.assertEqual(app["num_deployed_nodes"], len(nodes),
                                 "{0} reports {1} deployed on {2} node(s), expected {3}".format(
                                     node.ip, appname, app["num_deployed_nodes"], len(nodes)))

    def _lifecycle_on_node(self, node, appname, operation):
        self.log.info("{0} {1} through {2}".format(operation, appname, node.ip))
        RestConnection(node).lifecycle_operation(appname, operation, self.function_scope)

    def test_two_eventing_nodes_with_ipc(self):
        """
        Two Eventing nodes split the vBuckets and talk to each other over REST (status, stats and
        lifecycle fan-out go through cbauth.SetRequestAuthVia). With IPC on, those node-to-node calls
        must carry the internal password; a request taken by one node must still reach the other.

        Needs two Eventing nodes, e.g. nodes_init=2, services_init=kv:n1ql:index:eventing-eventing.

        Steps:
            1. n2n encryption (enable_n2n param), clientCertAuth, IPC.
            2. With IPC on: a forged internal certificate alone is refused on BOTH Eventing nodes.
            3. Deploy through node A; both nodes report it deployed on both nodes.
            4. Load num_docs with an on-demand rotation in flight; verify (both nodes must process
               their vBuckets for every doc to land).
            5. Pause through node B, load to 2 * num_docs, resume through node A, verify; each state
               confirmed from both nodes.
            6. Stats readable from both nodes; rotate again, load to 3 * num_docs, verify.
            7. Undeploy through node B, delete; no new auth errors on either node.
        """
        self.log.info(">>> test_two_eventing_nodes_with_ipc starting <<<")
        eventing_nodes = self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=True) or []
        self.assertGreaterEqual(len(eventing_nodes), 2, "Need two Eventing nodes -- check nodes_init / "
                                                        "services_init (got {0})".format(len(eventing_nodes)))
        node_a, node_b = eventing_nodes[0], eventing_nodes[1]
        # Waits, on every Eventing node, for the listener to use the certificate and for IPC to be enforced
        self._setup_cluster_security()

        if self.ipc_enabled:
            cert_path, key_path = self.generate_forged_internal_cert()
            for node in (node_a, node_b):
                self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions",
                                       expected_codes=(401,), node=node)
        # After the deliberate 401s above, so they are not counted as internal-traffic failures
        auth_mark = self._mark_eventing_logs()

        self.rest = RestConnection(node_a)  # create_save_function_body saves through self.rest
        body = self.create_save_function_body(self.function_name, self._handler_code())
        appname = body['appname']
        self._lifecycle_on_node(node_a, appname, "deploy")
        self._assert_state_on_all_nodes(eventing_nodes, appname, "deployed")

        task = self.load_data_to_collection(self.num_docs, "src_bucket._default._default", wait_for_loading=False)
        self._rotate_internal_credentials()
        task.result()
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs)

        self._lifecycle_on_node(node_b, appname, "pause")
        self._assert_state_on_all_nodes(eventing_nodes, appname, "paused")
        self.load_data_to_collection(self.num_docs * 2, "src_bucket._default._default")
        self._lifecycle_on_node(node_a, appname, "resume")
        self._assert_state_on_all_nodes(eventing_nodes, appname, "deployed")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * 2)

        for node in eventing_nodes:
            stats = RestConnection(node).get_all_eventing_stats()
            self.assertIn(appname, json.dumps(stats), "Stats from {0} do not mention {1}".format(node.ip, appname))
            self.log.info("Stats readable from {0}".format(node.ip))

        self._rotate_internal_credentials()
        self.load_data_to_collection(self.num_docs * 3, "src_bucket._default._default")
        self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * 3)

        self._lifecycle_on_node(node_b, appname, "undeploy")
        self._assert_state_on_all_nodes(eventing_nodes, appname, "undeployed")
        self.rest.delete_single_function(appname, self.function_scope)
        self.assertNotIn(appname, self._function_names())
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_two_eventing_nodes_with_ipc finished <<<")

    def _setup_fts_for_handler(self):
        """travel-sample + the 'travel_sample_test' full-text index match_query.js queries (same setup
        as eventing_crl.py), waited on until fully indexed so an empty result means a failed query."""
        fts_index_name = "travel_sample_test"  # hardcoded inside match_query.js
        self.load_sample_buckets(self.server, "travel-sample")
        fts_callable = FTSCallable(nodes=self.servers, es_validate=False)
        fts_quota = self.input.param("fts_quota", 2048)
        self.assertTrue(self.rest.set_service_memoryQuota(service='ftsMemoryQuota', memoryQuota=fts_quota),
                        "Could not set ftsMemoryQuota={0}".format(fts_quota))
        fts_index = fts_callable.create_default_index(
            index_name=fts_index_name, bucket_name="travel-sample",
            plan_params={"indexPartitions": 1, "numReplicas": 0})
        fts_callable.wait_for_indexing_complete(item_count=self.input.param("fts_doc_count", 31500), idx=fts_index)

    def _setup_analytics_for_handler(self):
        """Analytics collection over travel-sample's airline docs (same as eventing_crl.py /
        eventing_analytics.py), polled until ingested."""
        self.load_sample_buckets(self.server, "travel-sample")
        cbas_rest = RestConnection(self.get_nodes_from_services_map(service_type="cbas", get_all_nodes=False))
        cbas_rest.execute_statement_on_cbas("CREATE DATAVERSE `travel-sample`.`inventory`", None)
        cbas_rest.execute_statement_on_cbas(
            "CREATE ANALYTICS COLLECTION `travel-sample`.`inventory`.`airline` "
            "ON `travel-sample`.`inventory`.`airline`", None)
        cbas_rest.execute_statement_on_cbas("CONNECT LINK Local", None)
        count = 0
        for _ in range(20):
            self.sleep(15, "Waiting for analytics to ingest travel-sample data")
            result = cbas_rest.execute_statement_on_cbas(
                "SELECT COUNT(*) AS cnt FROM `travel-sample`.`inventory`.`airline`", None)
            if isinstance(result, bytes):
                result = result.decode("utf-8")
            count = json.loads(result)["results"][0]["cnt"]
            if count > 0:
                break
        self.assertGreater(count, 0, "Analytics airline collection has 0 docs -- ingestion failed")

    def _count_failed_query_results(self):
        """Rows in dst_bucket whose handler query came back empty. Both handlers catch query errors,
        and match_query.js still writes a doc when the search returns nothing, so the doc count alone
        does not prove the query authenticated -- the content does."""
        query_rest = RestConnection(self.get_nodes_from_services_map(service_type="n1ql", get_all_nodes=False))
        query_rest.query_tool("CREATE PRIMARY INDEX IF NOT EXISTS ON `dst_bucket`._default._default")
        condition = ("ARRAY_LENGTH(d.ids) IS MISSING OR ARRAY_LENGTH(d.ids) = 0" if self.handler == "fts"
                     else "IFMISSINGORNULL(d.success, false) != true")
        result = query_rest.query_tool(
            "SELECT RAW COUNT(*) FROM `dst_bucket`._default._default d WHERE {0}".format(condition))
        self.assertTrue(isinstance(result, dict) and result.get("results"),
                        "Could not read dst_bucket through Query: {0}".format(str(result)[:300]))
        failed = result["results"][0]
        self.log.info("dst_bucket docs with an empty {0} result: {1}".format(self.handler, failed))
        return failed

    def test_fts_analytics_handlers_with_ipc(self):
        """
        Eventing's FTS and Analytics calls go through LCB (use_credentials_with_client_certificate),
        so with IPC on they must carry the internal password to the search / analytics node. The
        handlers swallow query errors, so the check is on the results they write, not just doc count.

        handler=fts       -- match_query.js against 'travel_sample_test';
                             needs fts on a node other than Eventing, e.g. services_init=kv:n1ql:index:eventing-fts
        handler=analytics -- analytics_basic_select.js against travel-sample.inventory.airline;
                             needs cbas on a node other than Eventing, e.g. services_init=kv:n1ql:index:eventing-cbas

        Steps:
            1. Load travel-sample and build the FTS index / Analytics collection.
            2. n2n encryption (enable_n2n param), clientCertAuth, IPC.
            3. Deploy, load num_docs with an on-demand rotation in flight, verify count, and that
               every written doc carries a non-empty query result.
            4. Rotate again, load to 2 * num_docs, same checks.
            5. Function stayed deployed; no new auth errors in eventing.log.
        """
        self.log.info(">>> test_fts_analytics_handlers_with_ipc starting (handler={0}) <<<".format(self.handler))
        service = {"fts": "fts", "analytics": "cbas"}.get(self.handler)
        self.assertIsNotNone(self.eventing_node, "No Eventing node in the cluster -- check nodes_init / "
                                                 "services_init against the number of servers in the ini")
        if service:
            self.assertTrue(self.get_nodes_from_services_map(service_type=service, get_all_nodes=False),
                            "No {0} node in the cluster -- check nodes_init / services_init".format(service))
        if self.handler == "fts":
            self._setup_fts_for_handler()
            handler_path = HANDLER_CODE_FTS_QUERY_SUPPORT.FTS_QUERY_SUPPORT_MATCH_QUERY
        elif self.handler == "analytics":
            self._setup_analytics_for_handler()
            handler_path = HANDLER_CODE_ANALYTICS.ANALYTICS_BASIC_SELECT
        else:
            self.fail("handler must be 'fts' or 'analytics' for this test, got {0}".format(self.handler))

        self._setup_cluster_security()
        auth_mark = self._mark_eventing_logs()

        body = self.create_save_function_body(self.function_name, handler_path, worker_count=1)
        self.deploy_function(body)

        for round_no in (1, 2):
            expected_docs = self.num_docs * round_no
            task = self.load_data_to_collection(expected_docs, "src_bucket._default._default",
                                                wait_for_loading=False)
            self._rotate_internal_credentials()
            task.result()
            self.verify_doc_count_collections("dst_bucket._default._default", expected_docs)
            self.assertEqual(self._count_failed_query_results(), 0,
                             "Round {0}: some {1} queries from the handler returned nothing -- Eventing's "
                             "{1} calls are failing under IPC".format(round_no, self.handler))
            self.wait_for_handler_state(body['appname'], "deployed")

        self.undeploy_and_delete_function(body)
        self._assert_no_new_auth_errors(auth_mark)
        self.log.info(">>> test_fts_analytics_handlers_with_ipc finished <<<")

    # ------------------- P2 -------------------

    def test_ipc_default_enabled_on_85(self):
        """
        On a fresh 8.5 cluster where nobody has written the setting, IPC is on and Eventing enforces it.
        Must run on a freshly initialised cluster (the suite re-initialises before every test).

        Steps:
            1. Read internalIdentityPasswordCheckUnderMtls without writing it: must be True.
            2. Enable clientCertAuth; forged certificate alone on 18096 gets 401.
        """
        self.log.info(">>> test_ipc_default_enabled_on_85 starting <<<")
        # GET /internalSettings returns the version default when the key is unset, so it cannot tell
        # "default" from "a previous test wrote True". Check ns_config directly first.
        status, content = RestConnection(self.master).diag_eval(
            "ns_config:search(internal_identity_password_check_under_mtls).")
        self.assertTrue(status, "diag/eval ns_config:search failed: {0}".format(content))
        self.assertEqual(str(content).strip(), "false",
                         "internal_identity_password_check_under_mtls is already in ns_config ({0}) -- an "
                         "earlier test wrote it, so this cluster cannot show the default. Run on a freshly "
                         "initialised cluster".format(content))
        self.assertTrue(self.get_ipc_setting(), "IPC is not on by default on this build")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_forged_internal_cert()
        self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions", expected_codes=(401,))
        self.log.info(">>> test_ipc_default_enabled_on_85 finished <<<")

    def test_internal_password_check_on_eventing_port(self):
        """
        Certificate + the internal user's own password: the current password authenticates as the
        internal user; a password two rotations old is refused (the protection window keeps only the
        previous one). Needs the internal password from diag/eval -- skipped if it cannot be read.

        Steps:
            1. Enable clientCertAuth, genuine internal certificate, IPC on.
            2. Certificate + (internal_user, current password): 200.
            3. Rotate twice (spaced by the protection sleep).
            4. Certificate + the original password: 401. Certificate + the new password: 200.
        """
        internal_user = self.input.param("internal_user", "@")
        self.log.info(">>> test_internal_password_check_on_eventing_port starting <<<")
        self._enable_client_cert_auth(state=self.client_cert_auth_state)
        self._wait_for_eventing_ssl_port()
        cert_path, key_path = self.generate_internal_client_cert(self.ca_cert, self.ca_key, name="internal")
        self._set_ipc_and_wait(True)

        original = self._get_internal_password()
        self._assert_access(cert_path, key_path, "GET", "/api/v1/functions", auth=(internal_user, original))
        for _ in range(2):
            self._rotate_internal_credentials()
            self.sleep(30, "Spacing rotations past the protection sleep")
        current = self._get_internal_password()
        self.assertNotEqual(current, original, "Internal password did not change after two rotations")
        self._assert_no_access(cert_path, key_path, "GET", "/api/v1/functions",
                               auth=(internal_user, original), expected_codes=(401,))
        self._assert_access(cert_path, key_path, "GET", "/api/v1/functions", auth=(internal_user, current))
        self.log.info(">>> test_internal_password_check_on_eventing_port finished <<<")

    def test_internal_password_not_in_eventing_log(self):
        """
        No internal password -- current or rotated away -- may appear in eventing.log after a function
        has run across rotations. Needs the internal password from diag/eval -- skipped if unreadable.

        Steps:
            1. clientCertAuth, IPC on; deploy a bucket-op handler.
            2. Collect the password, rotate, load, collect again (3 passwords in total).
            3. zgrep each password in eventing.log* on every Eventing node: zero hits.
        """
        self.log.info(">>> test_internal_password_not_in_eventing_log starting <<<")
        self._setup_cluster_security()
        body = self.create_save_function_body(self.function_name, HANDLER_CODE.DELETE_BUCKET_OP_ON_DELETE)
        self.deploy_function(body)

        passwords = [self._get_internal_password()]
        for round_no in range(1, 3):
            self._rotate_internal_credentials()
            self.load_data_to_collection(self.num_docs * round_no, "src_bucket._default._default")
            self.verify_doc_count_collections("dst_bucket._default._default", self.num_docs * round_no)
            passwords.append(self._get_internal_password())
            self.sleep(30, "Spacing rotations past the protection sleep")

        leaks = []
        for node in self.get_nodes_from_services_map(service_type="eventing", get_all_nodes=True) or []:
            shell = RemoteMachineShellConnection(node)
            try:
                _, log_dir = RestConnection(node).diag_eval(
                    'filename:absname(element(2, application:get_env(ns_server,error_logger_mf_dir))).')
                eventing_log = str(log_dir).strip('"') + '/eventing.log*'
                for index, password in enumerate(passwords):
                    # debug=False keeps the password out of the testrunner log
                    out, _ = shell.execute_command("zgrep -cF -- '{0}' {1} | awk -F: '{{s+=$NF}} END {{print s+0}}'"
                                                   .format(password, eventing_log), debug=False)
                    hits = int(out[0]) if isinstance(out, list) and out else 0
                    self.log.info("Password #{0} occurrences in eventing.log on {1}: {2}".format(index, node.ip, hits))
                    if hits:
                        leaks.append((node.ip, index, hits))
            finally:
                shell.disconnect()
        self.undeploy_and_delete_function(body)
        self.assertFalse(leaks, "Internal password found in eventing.log (node, password #, hits): {0}".format(leaks))
        self.log.info(">>> test_internal_password_not_in_eventing_log finished <<<")
