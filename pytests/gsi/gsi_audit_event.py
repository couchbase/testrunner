"""gsi_audit_event.py: These tests validate auditing of events for GSI

__author__ = "Hemant Rajput"
__maintainer = "Hemant Rajput"
__email__ = "Hemant.Rajput@couchbase.com"
__git_user__ = "hrajput89"
__created_on__ = "08/17/20 12:31 pm"

"""
import base64
import json
import socket
import struct
import time
import urllib.error
import urllib.parse
import urllib.request

from remote.remote_util import RemoteMachineShellConnection
from security.rbac_base import RbacBase
from security.audittest import auditTest

from .base_gsi import BaseSecondaryIndexingTests

# QueryPayload / sub-message field numbers (protobuf/query/query.proto), used by
# IndexScanPortClient below to drive the GSI indexer scan port (indexScan) with
# its wire protocol directly.
_FLD_VERSION = 1
_FLD_SCANALL_REQUEST = 5
_FLD_STREAM = 6
_FLD_STREAM_END = 10
_FLD_AUTH_REQUEST = 13
_FLD_AUTH_RESPONSE = 14
# AuthRequest / AuthResponse
_FLD_AUTH_USER = 1
_FLD_AUTH_PASS = 2
_FLD_AUTH_CLIENT_VERSION = 3
_FLD_AUTH_RESP_CODE = 1
# ScanAllRequest
_FLD_SCAN_DEFN_ID = 1
_FLD_SCAN_LIMIT = 2
_FLD_SCAN_CONS = 3
# ResponseStream / IndexEntry / Error
_FLD_STREAM_ENTRIES = 1
_FLD_STREAM_ERR = 2
_FLD_ENTRY_KEY = 1
_FLD_PRIMARY_KEY = 2
_FLD_ERROR_STRING = 1

_ENCODING_PROTOBUF = 0x10
_PROTOBUF_QUERY_VERSION = 1       # ProtobufDataPathMajorNum<<4 | MinorNum = 0<<4|1
_AUTH_CODE_SUCCESS = 1            # 1=success, 2=failure, 3=missing
_ANY_CONSISTENCY = 1
_CLIENT_VERSION = 7


class IndexScanPortClient(object):
    """Minimal, stdlib-only client for the indexer scan (queryport) protocol.

    Background (MB-76265): the indexer scan service authenticated every
    connection but did not authorize it -- after a successful login it returned
    AUTH_SUCCESS without checking whether the principal held any read privilege
    on the keyspace being scanned, so any valid login could read indexed data.

    This client speaks the documented wire format directly (a 6-byte
    length+flags frame followed by a length-delimited protobuf QueryPayload) so
    it can send an AuthRequest with arbitrary credentials and, if auth succeeds,
    a ScanAllRequest -- the exact sequence an unprivileged attacker would use.
    The admin tools (cbindex/cbindexperf) cannot exercise this because they open
    an internal cbauth session that itself requires admin privilege.
    """

    def __init__(self, host, scan_port, timeout=30):
        self.host = host
        self.scan_port = int(scan_port)
        self.timeout = timeout

    # ---- protobuf encode helpers ----
    @staticmethod
    def _varint(value):
        out = bytearray()
        value &= (1 << 64) - 1
        while True:
            b = value & 0x7F
            value >>= 7
            if value:
                out.append(b | 0x80)
            else:
                out.append(b)
                return bytes(out)

    @classmethod
    def _tag(cls, field_num, wire_type):
        return cls._varint((field_num << 3) | wire_type)

    @classmethod
    def _varint_field(cls, field_num, value):
        return cls._tag(field_num, 0) + cls._varint(value)

    @classmethod
    def _bytes_field(cls, field_num, raw):
        return cls._tag(field_num, 2) + cls._varint(len(raw)) + raw

    @classmethod
    def _string_field(cls, field_num, s):
        return cls._bytes_field(field_num, s.encode("utf-8"))

    @classmethod
    def _wrap_payload(cls, field_num, msg):
        return cls._varint_field(_FLD_VERSION, _PROTOBUF_QUERY_VERSION) + \
            cls._bytes_field(field_num, msg)

    @classmethod
    def _build_auth_request(cls, user, password):
        m = cls._string_field(_FLD_AUTH_USER, user) + \
            cls._string_field(_FLD_AUTH_PASS, password) + \
            cls._varint_field(_FLD_AUTH_CLIENT_VERSION, _CLIENT_VERSION)
        return cls._wrap_payload(_FLD_AUTH_REQUEST, m)

    @classmethod
    def _build_scanall_request(cls, defn_id, limit):
        m = cls._varint_field(_FLD_SCAN_DEFN_ID, defn_id) + \
            cls._varint_field(_FLD_SCAN_LIMIT, limit) + \
            cls._varint_field(_FLD_SCAN_CONS, _ANY_CONSISTENCY)
        return cls._wrap_payload(_FLD_SCANALL_REQUEST, m)

    # ---- framing ----
    @staticmethod
    def _checksum_of_len(len_be):
        c = len_be[3] & 0x0F
        c <<= 4
        c |= len_be[2] & 0x0F
        return c & 0x7F

    def _send_frame(self, conn, payload):
        len_be = struct.pack(">I", len(payload))
        flags = _ENCODING_PROTOBUF | (self._checksum_of_len(len_be) << 8)
        conn.sendall(len_be + struct.pack(">H", flags))
        if payload:
            conn.sendall(payload)

    @staticmethod
    def _read_exactly(conn, n):
        buf = b""
        while len(buf) < n:
            chunk = conn.recv(n - len(buf))
            if not chunk:
                raise EOFError("connection closed")
            buf += chunk
        return buf

    def _recv_frame(self, conn):
        """Return (payload, is_end_marker). Raises EOFError on close."""
        hdr = self._read_exactly(conn, 6)
        plen = struct.unpack(">I", hdr[0:4])[0]
        flags = struct.unpack(">H", hdr[4:6])[0]
        if plen == 0 and flags == 0:
            return None, True
        return self._read_exactly(conn, plen), False

    # ---- protobuf decode (flat; varint + length-delimited only) ----
    @classmethod
    def _parse_fields(cls, raw):
        fields = {}
        i = 0
        n = len(raw)
        while i < n:
            tag, i = cls._read_varint(raw, i)
            field_num = tag >> 3
            wire_type = tag & 0x7
            if wire_type == 0:
                val, i = cls._read_varint(raw, i)
            elif wire_type == 2:
                length, i = cls._read_varint(raw, i)
                val = raw[i:i + length]
                i += length
            elif wire_type == 5:
                val = raw[i:i + 4]
                i += 4
            elif wire_type == 1:
                val = raw[i:i + 8]
                i += 8
            else:
                raise ValueError("unsupported wire type %d" % wire_type)
            fields.setdefault(field_num, []).append(val)
        return fields

    @staticmethod
    def _read_varint(raw, i):
        result = 0
        shift = 0
        while True:
            b = raw[i]
            i += 1
            result |= (b & 0x7F) << shift
            if not (b & 0x80):
                return result, i
            shift += 7

    @classmethod
    def _err_string(cls, fields, field_num):
        msgs = fields.get(field_num)
        if not msgs:
            return ""
        inner = cls._parse_fields(msgs[0])
        s = inner.get(_FLD_ERROR_STRING)
        return s[0].decode("utf-8", "replace") if s else ""

    def authenticate_and_scan(self, user, password, defn_id, limit):
        """Connect to the scan port, authenticate, and (if accepted) scan.

        Returns (auth_code, rows) where auth_code is the AuthResponse code
        (1=success, 2=failure, 3=missing) and rows is a list of
        (entry_key, primary_key) strings (empty unless auth succeeded).
        """
        conn = socket.create_connection((self.host, self.scan_port), timeout=self.timeout)
        conn.settimeout(self.timeout)
        rows = []
        try:
            self._send_frame(conn, self._build_auth_request(user, password))
            payload, _ = self._recv_frame(conn)
            auth_msgs = self._parse_fields(payload).get(_FLD_AUTH_RESPONSE)
            if not auth_msgs:
                return 0, rows
            auth_fields = self._parse_fields(auth_msgs[0])
            code_list = auth_fields.get(_FLD_AUTH_RESP_CODE)
            auth_code = code_list[0] if code_list else 0
            if auth_code != _AUTH_CODE_SUCCESS:
                return auth_code, rows

            self._send_frame(conn, self._build_scanall_request(defn_id, limit))
            for _ in range(limit + 50):  # bounded so a misbehaving peer cannot hang us
                try:
                    payload, is_end = self._recv_frame(conn)
                except EOFError:
                    break
                if is_end:
                    continue
                fields = self._parse_fields(payload)
                stream_msgs = fields.get(_FLD_STREAM)
                if stream_msgs:
                    sf = self._parse_fields(stream_msgs[0])
                    if self._err_string(sf, _FLD_STREAM_ERR):
                        break
                    for entry_bytes in sf.get(_FLD_STREAM_ENTRIES, []):
                        ef = self._parse_fields(entry_bytes)
                        ek = ef.get(_FLD_ENTRY_KEY)
                        pk = ef.get(_FLD_PRIMARY_KEY)
                        rows.append((ek[0].decode("utf-8", "replace") if ek else "",
                                     pk[0].decode("utf-8", "replace") if pk else ""))
                    if len(rows) >= limit:
                        break
                    continue
                if fields.get(_FLD_STREAM_END):
                    break
            return auth_code, rows
        finally:
            conn.close()


class GSIAuditEvent(BaseSecondaryIndexingTests, auditTest):
    def setUp(self):
        super(GSIAuditEvent, self).setUp()
        self.log.info("==============  GSIAuditEvent setup has started ==============")
        self.rest.delete_all_buckets()
        self.bucket_params = self._create_bucket_params(server=self.master, size=self.bucket_size,
                                                        replicas=self.num_replicas, bucket_type=self.bucket_type,
                                                        enable_replica_index=self.enable_replica_index,
                                                        eviction_policy=self.eviction_policy, lww=self.lww)
        self.cluster.create_standard_bucket(name=self.test_bucket, port=11222,
                                            bucket_params=self.bucket_params)
        self.buckets = self.rest.get_buckets()
        self.audit_url = "http://%s:%s/settings/audit" % (self.master.ip, self.master.port)
        self.shell = RemoteMachineShellConnection(self.master)
        curl_output = self.shell.execute_command(f"curl -u Administrator:password -X POST "
                                                 f"-d 'auditdEnabled=true' {self.audit_url}")
        if "errors" in str(curl_output):
            self.log.error("Auditing settings were not set correctly")
        self.sleep(10)
        self.log.info("==============  GSIAuditEvent setup has completed ==============")

    def tearDown(self):
        self.log.info("==============  GSIAuditEvent tearDown has started ==============")
        super(GSIAuditEvent, self).tearDown()
        self.log.info("==============  GSIAuditEvent tearDown has completed ==============")

    def suite_tearDown(self):
        pass

    def suite_setUp(self):
        pass

    # ---- indexer scan-port authorization ----
    @staticmethod
    def _scanport_http_get(url, user, password):
        req = urllib.request.Request(url)
        token = base64.b64encode(("%s:%s" % (user, password)).encode()).decode()
        req.add_header("Authorization", "Basic %s" % token)
        return urllib.request.urlopen(req, timeout=60).read().decode("utf-8")

    def _scanport_node_service_addr(self, service_key):
        url = "http://%s:%s/pools/default/nodeServices" % (self.master.ip, self.master.port)
        data = json.loads(self._scanport_http_get(
            url, self.master.rest_username, self.master.rest_password))
        for node in data.get("nodesExt", []):
            services = node.get("services", {})
            if service_key in services:
                host = node.get("hostname") or self.master.ip
                return host, services[service_key]
        return None, None

    def test_unprivileged_scanport_scan_denied(self):
        """An unprivileged user (query_system_catalog only) must not read index
        data through the GSI indexer scan port.

        Buggy build: scan-port auth succeeds (code 1) and rows are returned.
        Fixed build: scan-port auth is rejected (code != 1) and no rows come back.
        """
        index_name = "idx_scanport_authz"
        index_field = "name"
        scan_limit = 10
        unpriv_user = "scanport_unpriv"
        unpriv_pass = "Authz-Test-1"
        test_bucket = self.buckets[0].name if self.buckets else self.test_bucket

        # Load a small, known dataset and build a GSI index over it.
        for i in range(1, scan_limit + 1):
            self.run_cbq_query(
                query='UPSERT INTO `%s` (KEY, VALUE) VALUES ("doc_%d", {"%s":"secret-name-%d"})'
                % (test_bucket, i, index_field, i))
        self.run_cbq_query(
            query='CREATE INDEX `%s` ON `%s`(`%s`) WITH {"defer_build": true}'
            % (index_name, test_bucket, index_field))
        self.run_cbq_query(query='BUILD INDEX ON `%s`(`%s`)' % (test_bucket, index_name))
        online = False
        deadline = time.time() + 120
        while time.time() < deadline:
            res = self.run_cbq_query(
                query='SELECT RAW state FROM system:indexes WHERE name = "%s"' % index_name)
            states = res.get("results", [])
            if states and all(s == "online" for s in states):
                online = True
                break
            self.sleep(3, "waiting for index %s to be online" % index_name)
        self.assertTrue(online, "index %s did not come online" % index_name)

        # Create the low-privilege attacker: query_system_catalog lists index
        # metadata but grants no data read on any keyspace.
        RbacBase().create_user_source(
            [{'id': unpriv_user, 'name': unpriv_user, 'password': unpriv_pass}], 'builtin', self.master)
        RbacBase().add_user_role(
            [{'id': unpriv_user, 'name': unpriv_user, 'roles': 'query_system_catalog'}], self.rest, 'builtin')
        try:
            host, index_http = self._scanport_node_service_addr("indexHttp")
            self.assertIsNotNone(index_http, "no indexHttp service advertised")
            status = json.loads(self._scanport_http_get(
                "http://%s:%s/getIndexStatus" % (host, index_http),
                self.master.rest_username, self.master.rest_password))
            defn_id = None
            for entry in status.get("status", []):
                if entry.get("name") == index_name and entry.get("bucket") == test_bucket:
                    defn_id = entry.get("defnId")
                    break
            self.assertIsNotNone(defn_id, "could not find defnId for index %s" % index_name)

            host, scan_port = self._scanport_node_service_addr("indexScan")
            self.assertIsNotNone(scan_port, "no indexScan service advertised")
            client = IndexScanPortClient(host, scan_port)

            # Baseline: the administrator must read back every loaded row. This
            # proves the protocol/index/defnId are correct, so a denied
            # unprivileged scan is genuinely authorization and not a broken
            # request, and guards against a vacuous pass.
            admin_code, admin_rows = client.authenticate_and_scan(
                self.master.rest_username, self.master.rest_password, defn_id, scan_limit)
            self.assertEqual(admin_code, _AUTH_CODE_SUCCESS,
                             "administrator scan-port auth failed (code=%s)" % admin_code)
            self.assertEqual(
                len(admin_rows), scan_limit,
                "administrator baseline scan via the scan port returned %d of %d loaded "
                "rows; the scan path/data is broken, so the authorization result cannot "
                "be trusted" % (len(admin_rows), scan_limit))
            self.log.info("baseline: administrator scan returned %d row(s)" % len(admin_rows))

            # Control: the attacker must genuinely lack data read. A normal N1QL
            # SELECT as this user must be *denied* -- rejected with HTTP 401/403 or
            # N1QL error 13014 (insufficient credentials), returning no rows. This
            # proves the user is truly unprivileged, so the denied scan below is
            # authorization and the guard cannot pass vacuously. The query endpoint
            # comes from RestConnection.query_baseUrl (correct host/port, SSL-aware)
            # -- hardcoding :8093 is wrong on clusters that advertise another port.
            req = urllib.request.Request(
                self.rest.query_baseUrl,
                data=urllib.parse.urlencode(
                    {"statement": 'SELECT `%s` FROM `%s` LIMIT 3' % (index_field, test_bucket)}).encode(),
                method="POST")
            req.add_header("Content-Type", "application/x-www-form-urlencoded")
            req.add_header("Authorization", "Basic %s" % base64.b64encode(
                ("%s:%s" % (unpriv_user, unpriv_pass)).encode()).decode())
            try:
                raw = urllib.request.urlopen(req, timeout=60).read().decode("utf-8")
                ctrl_status = 200
            except urllib.error.HTTPError as e:
                raw = e.read().decode("utf-8")
                ctrl_status = e.code
            try:
                ctrl_body = json.loads(raw)
            except ValueError:
                ctrl_body = {}
            ctrl_results = ctrl_body.get("results", [])
            ctrl_error_codes = [err.get("code") for err in ctrl_body.get("errors", [])]
            self.log.info("control: unprivileged N1QL SELECT http=%s results=%d errors=%s"
                          % (ctrl_status, len(ctrl_results), ctrl_error_codes))
            self.assertEqual(
                len(ctrl_results), 0,
                "control failed: unprivileged user '%s' read data via a normal N1QL "
                "SELECT; it is not actually unprivileged, so the scan-port test is "
                "meaningless" % unpriv_user)
            self.assertTrue(
                ctrl_status in (401, 403) or 13014 in ctrl_error_codes,
                "control failed: unprivileged user '%s' N1QL SELECT was not denied as "
                "expected (http=%s, errors=%s) -- the control did not reach an "
                "authorization decision, so the scan-port result cannot be trusted"
                % (unpriv_user, ctrl_status, ctrl_error_codes))

            # The attack: the unprivileged user scans the index via the scan port.
            unpriv_code, unpriv_rows = client.authenticate_and_scan(
                unpriv_user, unpriv_pass, defn_id, scan_limit)
            self.log.info("unprivileged scan: AuthResponse code=%s, rows=%d"
                          % (unpriv_code, len(unpriv_rows)))
            self.assertEqual(
                len(unpriv_rows), 0,
                "unprivileged user '%s' (query_system_catalog only, no data read) read %d "
                "index row(s) through the scan port (e.g. %s); the scan port is "
                "authenticating but not authorizing scan requests"
                % (unpriv_user, len(unpriv_rows), unpriv_rows[:1]))
            self.assertNotEqual(
                unpriv_code, _AUTH_CODE_SUCCESS,
                "unprivileged user '%s' was granted AUTH_SUCCESS on the indexer scan "
                "port despite holding no data-read privilege" % unpriv_user)
        finally:
            try:
                self.remove_user(unpriv_user, node=self.master)
            except Exception as e:
                self.log.warning("could not remove user %s: %s" % (unpriv_user, e))

    def test_audit_of_forbidden_access_denied_event(self):
        # create a cluster admin user
        user = [{'id': 'test', 'password': 'password', 'name': 'test'}]
        RbacBase().create_user_source(user, 'builtin', self.master)
        user_role_list = [{'id': 'test', 'name': 'test', 'roles': 'query_manage_index[*]'}]
        RbacBase().add_user_role(user_role_list, self.rest, 'builtin')

        shell = RemoteMachineShellConnection(self.master)
        curl_cmd = 'curl -u test:password http://localhost:9102/settings/storageMode'
        try:
            shell.execute_command(curl_cmd)
        except Exception as err:
            self.log.info(err)

        expected_results = {'description': 'The user does not have permission to access the requested resource',
                            'enabled': True, 'id': 49153, 'name': 'HTTP 403: Forbidden', 'sync': False,
                            'real_userid': {'domain': 'local', 'user': 'test'},
                            'method': 'request_handler::isAllowed',
                            'service': 'Index', 'url': '/settings/storageMode',
                            'message': 'Called by RequestHandler::handleIndexStorageModeRequest'}
        self.checkConfig(self.eventID, self.master, expected_results, n1ql_audit=False)

    def test_audit_of_unauthorised_access_denied_event(self):
        # create a cluster admin user
        user = [{'id': 'test', 'password': 'password', 'name': 'test'}]
        RbacBase().create_user_source(user, 'builtin', self.master)
        user_role_list = [{'id': 'test', 'name': 'test', 'roles': 'query_manage_index[*]'}]
        RbacBase().add_user_role(user_role_list, self.rest, 'builtin')

        shell = RemoteMachineShellConnection(self.master)
        curl_cmd = 'curl -u test:wrong_password http://localhost:9102/settings/storageMode'
        try:
            shell.execute_command(curl_cmd)
        except Exception as err:
            self.log.info(err)
        expected_results = {'description': 'Authentication is required to access the requested resource',
                            'enabled': True, 'id': 49152, 'name': 'HTTP 401: Unauthorized', 'sync': False,
                            'real_userid': {'domain': 'internal', 'user': 'unknown'},
                            'method': 'request_handler::doAuth',
                            'message': 'Called by RequestHandler::handleIndexStorageModeRequest',
                            'service': 'Index', 'url': '/settings/storageMode'}
        self.checkConfig(self.eventID, self.master, expected_results, n1ql_audit=False)
